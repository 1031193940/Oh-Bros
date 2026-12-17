"""Perforce detection, workspace-diff, and path-pruning regression suite."""

from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from oh_bros import hooks_cmd, mcp_server, native_verify
from oh_bros.contracts import AccessMode, ParsedFinding, TaskBrief
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality import blind_review, review_replay
from oh_bros.quality.blind_review import (
    _build_self_contained_context, _context_search_roots, _list_visible_snapshot_files,
    _p4_concrete_paths, _p4_delete_section, _p4_edit_section, _safe_walk_context_files,
    _workspace_diff_p4, _workspace_diff_snapshot, build_blind_review_pack,
    compute_live_workspace_diff_sha256, compute_patch_diff_sha256,
)
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import context_pack, isolation, perforce
from oh_bros.workspace.isolation import (
    WorkspaceSnapshotError, _snapshot_directory_hashes_fd, snapshot_directory_hashes,
)
from oh_bros.workspace.perforce import (
    P4OpenedEntry, P4WorkspaceInfo, detect_p4_repo, detect_p4_workspace,
    has_p4_workspace_hint, safe_p4_rel_path,
)

RUN = "r-p4-spec"
P4_ENV = ("P4CLIENT", "P4PORT", "P4CONFIG", "P4USER", "P4CHARSET", "P4IGNORE")


def _cp(args, rc, out, err=""):
    return subprocess.CompletedProcess(list(args), rc, out, err)


def _clear_p4(mp):
    for key in P4_ENV:
        mp.delenv(key, raising=False)


def _write(root: Path, rel: str, text: str | bytes) -> Path:
    path = root.joinpath(*rel.split("/"))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(text) if isinstance(text, bytes) else path.write_text(text, encoding="utf-8")
    return path


def _proj(tmp, hint=True):
    root = tmp / "ws"
    _write(root, "src/app.py", "VALUE = 1\n")
    _write(root, ".oh-bros.yaml", "version: 1\nhydration:\n  mode: none\n")
    if hint:
        _write(root, ".p4config", "P4CLIENT=cli\n")
    return root


class FakeP4:
    def __init__(self, root, client_root=None):
        self.root, self.client_root = root, client_root or root
        self.calls, self.info_rc, self.info_err, self.opened_rc = [], 0, "", 0
        self.info_out = f"... clientName cli\n... clientRoot {self.client_root}\n... serverAddress p4:1666\n"
        self.set_out, self.opened, self.opened_err, self.diff_text = "P4PORT=perforce:1666\n", "", "", ""
        self.where, self.fstat, self.raise_timeout, self.raise_missing = {}, {}, False, False

    def bind(self, rel):
        path = self.root.joinpath(*rel.split("/"))
        for key in (rel, f"//{rel}", f"//depot/{rel}", f"//cli/{rel}", f"./{rel}"):
            self.where[key] = path
        return path

    def __call__(self, cwd, args, *, stdin_text=None, timeout=10.0):
        self.calls.append((tuple(args), stdin_text))
        if self.raise_missing:
            raise FileNotFoundError("p4")
        if self.raise_timeout:
            raise subprocess.TimeoutExpired(cmd=["p4", *args], timeout=timeout)
        if "set" in args:
            return _cp(args, 0, self.set_out)
        if "info" in args:
            return _cp(args, self.info_rc, self.info_out, self.info_err)
        if "opened" in args:
            return _cp(args, self.opened_rc, self.opened, self.opened_err)
        if "where" in args or "fstat" in args:
            recs = []
            for spec in (stdin_text or "").splitlines():
                spec = spec.strip()
                rec = self.fstat.get(spec) or self.fstat.get(spec.removeprefix("./")) or {}
                local_path = self._local(spec)
                local = rec.get("path") or (str(local_path) if local_path else "")
                if not local and not rec:
                    continue
                depot = rec.get("depotFile", spec if "where" in args else "")
                client = rec.get("clientFile", spec if "where" in args else "")
                recs.append((f"... depotFile {depot}\n" if depot else "") + (f"... clientFile {client}\n" if client else "")
                            + f"... path {local}\n" + (f"... haveRev {rec['haveRev']}\n" if rec.get("haveRev") else ""))
            return _cp(args, 0, "\n".join(recs))
        return _cp(args, 0 if "diff" in args else 1, self._diff_output(stdin_text) if "diff" in args else "", "unhandled")

    def _diff_output(self, stdin_text):
        if not self.diff_text:
            return self.diff_text
        requested = []
        for line in (stdin_text or "").splitlines():
            spec = line.strip()
            if spec.startswith("./"):
                spec = spec[2:]
            if spec:
                requested.append(perforce.unescape_p4_path(spec))
        if not requested:
            return ""
        sections, current = [], []
        for line in self.diff_text.splitlines(keepends=True):
            if current and (line.startswith("====") or line.startswith("diff ")):
                sections.append("".join(current))
                current = [line]
            else:
                current.append(line)
        if current:
            sections.append("".join(current))
        wanted = []
        for rel in requested:
            norm = rel.replace("\\", "/")
            local = str(self.root.joinpath(*norm.split("/"))).replace("\\", "/")
            wanted.append((norm, local))
        kept = []
        for section in sections:
            lines = section.splitlines()
            header = (lines[0] if lines else "").replace("\\", "/")
            if any(local in header or f"/{norm}" in header or f" b/{norm}" in header or header.startswith(f"diff --git a/{norm} ")
                   for norm, local in wanted):
                kept.append(section)
        return "".join(kept)

    def _local(self, spec):
        raw = spec.removeprefix("./")
        hit = self.where.get(spec) or self.where.get(raw)
        if hit is not None:
            return hit
        cand = self.root.joinpath(*raw.replace("\\", "/").split("/"))
        return cand if cand.exists() else None


def _opened(rel, action, have="1", moved=None):
    blob = f"... depotFile //depot/{rel}\n... clientFile //cli/{rel}\n... action {action}\n... type text\n"
    blob += f"... haveRev {have}\n" if have else ""
    blob += f"... movedFile {moved}\n" if moved else ""
    return blob + "\n"


def _diff(local, old, new, note="", crlf=False):
    hdr = f"==== {local} - {local} ====" + (f" ({note})" if note else "")
    body = f"{hdr}\n--- {local}\n+++ {local}\n@@ -1 +1 @@\n-{old}\n+{new}\n"
    return body.replace("\n", "\r\n") if crlf else body


def _install(mp, fake):
    mp.setattr(perforce, "_run_p4", fake)
    mp.setattr(isolation, "detect_p4_workspace", perforce.detect_p4_workspace)
    mp.setattr(blind_review, "detect_p4_workspace", perforce.detect_p4_workspace)
    return fake


def _ledger(root, run_id=RUN):
    paths = resolve_paths()
    ensure_dirs(paths)
    db = Ledger(paths.db_path)
    db.ensure_run(run_id, str(root), objective="p4 review")
    return db, paths


def _spy(mp):
    seen, walk0, list0, open0 = set(), os.walk, os.listdir, os.open

    def walk(top, *a, **k):
        seen.add(str(top))
        yield from walk0(top, *a, **k)

    def listdir(path=".", *a, **k):
        seen.add(str(path)) if not isinstance(path, int) else None
        return list0(path, *a, **k)

    def open_(path, flags, *a, **k):
        seen.add(os.fsdecode(path)) if not isinstance(path, int) else None
        return open0(path, flags, *a, **k)

    mp.setattr(os, "walk", walk)
    mp.setattr(os, "listdir", listdir)
    mp.setattr(os, "open", open_)
    return seen


def _hit(seen, root, name):
    needle = os.path.normcase(str(root / name))
    # POSIX opens children relative to a directory descriptor using just the basename.
    return any(needle in os.path.normcase(x) or x == name or x.replace("\\", "/").endswith("/" + name) for x in seen)


@pytest.fixture
def p4_env(monkeypatch):
    _clear_p4(monkeypatch)


def test_detect_hints_set_probe_containment_and_failures(tmp_path, monkeypatch, p4_env):
    root = _proj(tmp_path, hint=False)
    child = tmp_path / "anc" / "sub"
    _write(tmp_path / "anc", ".p4config", "P4CLIENT=cli\n")
    child.mkdir(parents=True, exist_ok=True)
    assert has_p4_workspace_hint(child)
    cfg = _proj(tmp_path / "cfg", hint=False)
    _write(cfg, "custom.cfg", "P4CLIENT=cli\n")
    monkeypatch.setenv("P4CONFIG", "custom.cfg")
    assert has_p4_workspace_hint(cfg)
    monkeypatch.delenv("P4CONFIG")
    monkeypatch.setenv("P4CLIENT", "cli")
    assert has_p4_workspace_hint(root)
    _clear_p4(monkeypatch)
    monkeypatch.setattr(perforce.shutil, "which", lambda *_: "p4")
    fake = _install(monkeypatch, FakeP4(root))
    assert detect_p4_workspace(root).is_p4 is False
    assert any("set" in c[0] for c in fake.calls) and not any("info" in c[0] for c in fake.calls)
    hinted = _proj(tmp_path / "hinted")
    _install(monkeypatch, FakeP4(hinted))
    ok, _cr, name = detect_p4_repo(hinted)
    assert ok and name == "cli" and detect_p4_workspace(hinted / "src").is_p4
    outsider = tmp_path / "outside"
    _write(outsider, ".p4config", "P4CLIENT=cli\n")
    _install(monkeypatch, FakeP4(outsider, client_root=hinted))
    rejected = detect_p4_workspace(outsider)
    assert rejected.is_p4 is False and "outside clientRoot" in (rejected.error or "")
    monkeypatch.setattr(perforce, "_run_p4", perforce._DEFAULT_RUN_P4)
    monkeypatch.setattr(perforce.shutil, "which", lambda *_: None)
    assert detect_p4_workspace(root).is_p4 is False
    hinted2 = _proj(tmp_path / "to")
    boom, off, miss = FakeP4(hinted2), FakeP4(hinted2), FakeP4(hinted2)
    boom.raise_timeout, off.info_rc, off.info_err, miss.raise_missing = True, 1, "Connect to server failed", True
    _install(monkeypatch, boom)
    timed = detect_p4_workspace(hinted2)
    assert timed.is_p4 is False and timed.error
    _install(monkeypatch, off)
    assert detect_p4_workspace(hinted2).is_p4 is False
    _install(monkeypatch, miss)
    assert detect_p4_workspace(hinted2).error


def test_workspace_diff_p4_actions_filters_and_pack(tmp_path, monkeypatch, p4_env):
    root = _proj(tmp_path)
    local = root / "src" / "app.py"
    blob, flag = perforce._split_p4_diff(_diff(local, "old", "use binary search"), ["src/app.py"], root)["src/app.py"]
    assert flag is False and "binary search" in blob
    assert perforce._split_p4_diff(_diff(local, "old", "x", note="binary"), ["src/app.py"], root)["src/app.py"][1]
    files = {
        "src/app.py": "VALUE = 2\n", "src/new.py": "NEW = 1\n", "src/branched.py": "BR = 1\n",
        "src/integ.py": "IN = 1\n", "src/renamed.py": "REN = 1\n", "docs/keep.py": "KEEP = 1\n",
        "src/uni_文件.py": "U = 1\n", "src/foo@bar#x.py": "S = 1\n", "src/starX.py": "P = 1\n",
        "src/win.py": "W = 2\n", "src/secret_holder.py": 'password = "hunter2-secret"\n',
        ".env": "SECRET=1\n", "certs/a.pem": "pem\n", "certs/a.key": "key\n",
        "contracts.py": "P0 = 1\n", "docs/zzz.md": "Z" * 200 + "\n", "src/skip.py": "SKIP = 1\n",
        "src/old.py": "OLD = 1\n", "docs/from.py": "FROM = 1\n", "src/stolen.py": "STOLEN = 1\n",
        "src/pct%file.py": "PCT = 1\n",
    }
    for rel, text in files.items():
        _write(root, rel, text)
    _write(root, "src/bin.dat", b"\x00\x01BIN")
    fake = FakeP4(root)
    for rel in [*files, "src/bin.dat", "src/gone.py", "src/header_only.py"]:
        fake.bind(rel)
    fake.opened = "".join([
        _opened("src/app.py", "edit"), _opened("src/new.py", "add", have=None),
        _opened("src/gone.py", "delete"), _opened("src/header_only.py", "delete"),
        _opened("src/branched.py", "branch", have=None),
        _opened("src/old.py", "move/delete", moved="//depot/src/renamed.py"),
        _opened("src/renamed.py", "move/add", have=None, moved="//depot/src/old.py"),
        _opened("docs/from.py", "move/delete", moved="//depot/docs/keep.py"),
        _opened("docs/keep.py", "move/add", have=None, moved="//depot/docs/from.py"),
        _opened(".env", "move/delete", moved="//depot/src/stolen.py"),
        _opened("src/stolen.py", "move/add", have=None, moved="//depot/.env"),
        *[_opened(rel, "edit") for rel in (
            "src/integ.py", "src/uni_文件.py", "src/foo@bar#x.py", "src/starX.py", "src/pct%file.py",
            "src/win.py", "src/bin.dat", "src/secret_holder.py", ".env", "certs/a.pem", "certs/a.key",
            "contracts.py", "docs/zzz.md", "src/skip.py")],
    ])
    fake.opened = fake.opened.replace(_opened("src/integ.py", "edit"), _opened("src/integ.py", "integrate"))
    pairs = [
        ("src/app.py", "VALUE = 1", "VALUE = 2"), ("src/integ.py", "IN = 0", "IN = 1"),
        ("src/renamed.py", "REN = 0", "REN = 1"), ("docs/keep.py", "KEEP = 0", "KEEP = 1"),
        ("src/uni_文件.py", "U = 0", "U = 1"), ("src/foo@bar#x.py", "S = 0", "S = 1"),
        ("src/starX.py", "P = 0", "P = 1"), ("src/pct%file.py", "PCT = 0", "PCT = 1"),
        ("src/secret_holder.py", "x = 1", 'password = "hunter2-secret"'),
        ("contracts.py", "P0 = 0", "P0 = 1"), ("docs/zzz.md", "Z", "Y"),
        ("src/skip.py", "SKIP = 0", "SKIP = 1"), (".env", "A", "B"),
        ("certs/a.pem", "a", "b"), ("certs/a.key", "a", "b"),
    ]
    fake.diff_text = "".join(_diff(fake.bind(r), o, n) for r, o, n in pairs)
    fake.diff_text += _diff(root / "src" / "win.py", "W = 1", "W = 2", crlf=True)
    fake.diff_text += _diff(root / "src" / "bin.dat", "a", "b", note="binary")
    _install(monkeypatch, fake)

    def fake_print(project_root, spec, rev=None, *, max_bytes=None, timeout=10.0):
        return (b"deleted-line-one\ndeleted-line-two\n", False) if "gone.py" in spec.replace("\\", "/") else (None, False)

    monkeypatch.setattr(perforce, "print_p4_revision_bytes", fake_print)
    monkeypatch.setattr(blind_review, "print_p4_revision_bytes", fake_print)
    info = P4WorkspaceInfo(True, root, "cli")
    text, names = _workspace_diff_p4(root, None, info=info)
    assert {"src/app.py", "src/new.py", "src/gone.py", "src/header_only.py", "src/branched.py", "src/integ.py"} <= names
    assert "deleted-line-one" in text and "+++ /dev/null" in text and "new file mode" in text
    assert "diff --git a/src/header_only.py b/src/header_only.py" in text and "deleted file mode" in text.split("a/src/header_only.py", 1)[-1]
    assert "rename from src/old.py" in text and "rename to src/renamed.py" in text
    assert "rename from docs/from.py" in text and "docs/keep.py" in names
    assert "src/stolen.py" not in names and "rename from .env" not in text
    assert not {".env", "certs/a.pem", "certs/a.key"} & names
    assert {"src/uni_文件.py", "src/foo@bar#x.py", "src/pct%file.py", "src/win.py"} <= names
    assert "-W = 1\n+W = 2" in text
    assert "\r\n" not in text and f"sha256={hashlib.sha256(b'\x00\x01BIN').hexdigest()}" in text
    _write(root, "src/bin.dat", b"\x00\x01CHANGED")
    assert hashlib.sha256(b"\x00\x01CHANGED").hexdigest() in _workspace_diff_p4(root, None, info=info)[0]
    scoped, scoped_names = _workspace_diff_p4(root, ["src/app.py"], info=info)
    assert scoped_names == {"src/app.py"} and "src/skip.py" not in scoped
    assert "docs/keep.py" in _workspace_diff_p4(root, ["docs/keep.py"], info=info)[1]
    _write(root, "src/local_edit.py", "EDIT = 2\n"), _write(root, "src/local_add.py", "ADD = 1\n")
    fake.bind("src/local_edit.py"), fake.bind("src/local_add.py")
    fake.fstat["./src/local_edit.py"] = {"depotFile": "//depot/src/local_edit.py", "haveRev": "4",
                                         "path": str(root / "src" / "local_edit.py")}
    fake.diff_text = _diff(root / "src" / "local_edit.py", "EDIT = 1", "EDIT = 2")
    extra, extra_names = _workspace_diff_p4(root, ["src/local_edit.py", "src/local_add.py"], info=info)
    assert extra_names == {"src/local_edit.py", "src/local_add.py"} and "EDIT = 2" in extra
    assert perforce.escape_p4_path("a@b#c*d%e") == "a%40b%23c%2Ad%25e"
    db, paths = _ledger(root)
    fake.diff_text = "".join(_diff(fake.bind(r), o, n) for r, o, n in pairs)
    pack = build_blind_review_pack(RUN, target="workspace_diff", ledger=db, paths=paths)
    body = pack.pack_path.read_text(encoding="utf-8")
    assert "VALUE = 2" in body and "hunter2-secret" not in body and "[REDACTED_SECRET]" in body
    assert compute_live_workspace_diff_sha256(root, run_dir=paths.runs_dir / RUN) == pack.diff_sha256
    monkeypatch.setattr(blind_review, "_MAX_DIFF_CHARS", 180)
    tiny = build_blind_review_pack(RUN, target="workspace_diff", ledger=db, paths=paths)
    diff_body = tiny.pack_path.read_text(encoding="utf-8").split("```diff", 1)[-1]
    assert tiny.truncated and "P0 = 1" in diff_body
    assert "docs/zzz.md" in tiny.omitted_files or diff_body.find("contracts.py") < diff_body.find("docs/zzz.md")
    outside, link, created = tmp_path / "escape.txt", root / "src" / "escape.py", False
    outside.write_text("nope\n", encoding="utf-8")
    try:
        os.symlink(outside, link)
        created = True
    except OSError:
        if sys.platform == "win32":
            subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(tmp_path)], check=False, capture_output=True)
            created = link.exists()
    if created:
        assert safe_p4_rel_path(root, root.resolve(), link) is None
    assert safe_p4_rel_path(root, root.resolve(), Path("..") / "escape.txt") is None


def test_context_walk_and_self_contained_p4_bounds(tmp_path, monkeypatch, p4_env):
    root = _proj(tmp_path)
    for rel in ("src/pkg/mod.py", "tests/test_mod.py", "Assets/hero.py", "Content/x.py"):
        _write(root, rel, "def foo():\n    return 2\n")
    resolved = root.resolve()
    scoped = _safe_walk_context_files(root, resolved, search_roots=["src/pkg"])
    assert "src/pkg/mod.py" in scoped and "Assets/hero.py" not in scoped
    state: dict[str, bool] = {}
    _safe_walk_context_files(root, resolved, max_entries=1, state=state)
    assert state.get("truncated") is True
    ticks, tstate = {"n": 0}, {}

    def mono():
        ticks["n"] += 1
        return 0.0 if ticks["n"] < 2 else 10.0

    monkeypatch.setattr(blind_review.time, "monotonic", mono)
    _safe_walk_context_files(root, resolved, timeout_s=1.0, state=tstate)
    assert tstate.get("truncated") is True
    captured: dict[str, object] = {}
    real = blind_review._safe_walk_context_files

    def spy(*a, **k):
        captured["roots"] = k.get("search_roots")
        return real(*a, **k)

    monkeypatch.setattr(blind_review, "_safe_walk_context_files", spy)
    monkeypatch.setattr(blind_review, "detect_p4_workspace", lambda *_a, **_k: P4WorkspaceInfo(True, root, "cli"))
    patch = ("diff --git a/src/pkg/mod.py b/src/pkg/mod.py\n--- a/src/pkg/mod.py\n+++ b/src/pkg/mod.py\n"
             "@@ -1,2 +1,2 @@\n def foo():\n-    return 1\n+    return 2\n")
    body, *_rest = _build_self_contained_context(root, [("src/pkg/mod.py", patch)], include_callers_and_tests=True)
    roots = captured.get("roots") or []
    assert "src/pkg" in set(roots) and "src" not in set(roots)
    assert "src" in _context_search_roots(root, ["src/app.py"])
    assert not {"Assets", "Content"} & set(roots) and "Assets/hero.py" not in body
    for rel in ("Engine/Plugins/ML/mod.py", "Engine/Content/huge.py"):
        _write(root, rel, "def foo():\n    return 2\n")
    seen = _spy(monkeypatch)
    captured.clear()
    ml_patch = ("diff --git a/Engine/Plugins/ML/mod.py b/Engine/Plugins/ML/mod.py\n"
                "--- a/Engine/Plugins/ML/mod.py\n+++ b/Engine/Plugins/ML/mod.py\n"
                "@@ -1,2 +1,2 @@\n def foo():\n-    return 1\n+    return 2\n")
    ml_body, *_ml = _build_self_contained_context(
        root, [("Engine/Plugins/ML/mod.py", ml_patch)], include_callers_and_tests=True)
    ml_roots = set(captured.get("roots") or [])
    assert "Engine/Plugins/ML" in ml_roots and "Engine" not in ml_roots
    assert not _hit(seen, root, "Engine/Content") and "Engine/Content/huge.py" not in ml_body


def test_snapshot_and_workspace_diff_snapshot_pushdown(tmp_path, monkeypatch):
    root = tmp_path / "tree"
    for rel, text in {
        "src/app.py": "A = 1\n", "src/pkg/mod.py": "M = 1\n", "src/notes.txt": "n\n",
        "tests/test_app.py": "def test_ok():\n    assert True\n", "lib/test_util.py": "T = 1\n",
        "Assets/hero.uasset": "asset\n", "Content/level.bin": "lvl\n", "docs/readme.md": "hi\n",
    }.items():
        _write(root, rel, text)
    seen = _spy(monkeypatch)
    # Both the POSIX dir_fd walk and Windows path walk hash through os.read.
    reads, read = [], os.read

    def spy_read(fd, size):
        reads.append(os.fstat(fd))
        return read(fd, size)

    target = root / "src" / "app.py"
    with monkeypatch.context() as mp:
        mp.setattr(os, "read", spy_read)
        hashes = snapshot_directory_hashes(root, paths=["src/app.py"])
    assert hashes == {"src/app.py": hashlib.sha256(target.read_bytes()).hexdigest()}
    want = target.stat()
    assert reads and all(os.path.samestat(st, want) for st in reads)
    assert not _hit(seen, root, "Assets") and not _hit(seen, root, "Content")
    seen.clear()
    d = snapshot_directory_hashes(root, paths=["src"])
    assert "src/app.py" in d and "Assets/hero.uasset" not in d and not _hit(seen, root, "Assets")
    seen.clear()
    g = snapshot_directory_hashes(root, paths=["src/**/*.py"])
    assert "src/app.py" in g and "src/notes.txt" not in g and "Content/level.bin" not in g
    assert not _hit(seen, root, "Assets") and not _hit(seen, root, "Content")
    t = snapshot_directory_hashes(root, paths=["**/test_*.py"])
    assert {"tests/test_app.py", "lib/test_util.py"} <= set(t) and "src/app.py" not in t
    baseline = tmp_path / "base"
    for rel in ("src/app.py", "Assets/hero.uasset", "Content/level.bin"):
        _write(baseline, rel, root.joinpath(*rel.split("/")).read_bytes())
    _write(root, "src/app.py", "A = 2\n")
    seen.clear()
    diff, names = _workspace_diff_snapshot(root, baseline, ["src/app.py"])
    assert names == {"src/app.py"} and "A = 2" in diff and "Assets" not in diff
    assert not _hit(seen, root, "Assets") and not _hit(seen, baseline, "Content")


def test_hooks_mcp_replay_native_and_context_pack(tmp_path, monkeypatch, p4_env):
    root = _proj(tmp_path)
    _write(root, "src/app.py", "VALUE = 2\n")
    fake = FakeP4(root)
    fake.bind("src/app.py")
    fake.opened, fake.diff_text = _opened("src/app.py", "edit"), _diff(root / "src" / "app.py", "VALUE = 1", "VALUE = 2")
    _install(monkeypatch, fake)
    monkeypatch.setattr(hooks_cmd, "_is_git_workspace", lambda *_: False)
    monkeypatch.setattr(hooks_cmd, "_detect_p4_for_hooks", lambda *_: (True, root))
    dirty, ok = hooks_cmd._discover_dirty_core_files(str(root))
    assert ok and any(x.lower().endswith("app.py") for x in dirty)
    fake.opened_rc, fake.opened_err = 1, "p4 opened failed"
    assert hooks_cmd._discover_dirty_core_files(str(root)) == ([], False)
    fake.opened_rc, fake.opened_err = 0, ""
    monkeypatch.setattr(hooks_cmd, "_detect_p4_for_hooks", lambda *_: (False, None))
    assert hooks_cmd._discover_dirty_core_files(str(root)) == ([], True)
    monkeypatch.setattr(hooks_cmd, "_detect_p4_for_hooks", lambda *_: (True, root))
    assert hooks_cmd._count_git_changed_lines([str(root / "src" / "app.py")], str(root)) <= 50
    fake.diff_text = (f"==== {root / 'src' / 'app.py'} - {root / 'src' / 'app.py'} ====\n--- a\n+++ b\n"
                      "@@ -1,1 +1,60 @@\n-VALUE = 1\n" + "".join(f"+L{i}\n" for i in range(60)))
    assert hooks_cmd._count_git_changed_lines([str(root / "src" / "app.py")], str(root)) > 50
    fake.opened_rc = 1
    assert hooks_cmd._count_git_changed_lines([str(root / "src" / "app.py")], str(root)) == 51
    fake.opened_rc, calls = 0, {"n": 0}

    def cached(project_root, timeout=3.0):
        calls["n"] += 1
        return True, Path(project_root), "cli"

    mcp_server._p4_repo_cache.clear()
    monkeypatch.setattr(mcp_server, "detect_p4_repo", cached)
    assert mcp_server._detect_p4_repo_cached(root) == mcp_server._detect_p4_repo_cached(root) and calls["n"] == 1
    _write(root, ".p4config", "P4CLIENT=cli2\n")
    mcp_server._detect_p4_repo_cached(root)
    assert calls["n"] == 2
    monkeypatch.setattr(mcp_server, "detect_git_repo", lambda *_: (False, None, None))
    monkeypatch.setattr(mcp_server, "detect_p4_repo", lambda *_a, **_k: (True, root, "cli"))
    monkeypatch.setattr(mcp_server, "list_p4_opened", lambda *_a, **_k: (
        [P4OpenedEntry("//depot/src/app.py", "//cli/src/app.py", "edit", "1", rel_path="src/app.py")], True))
    monkeypatch.setattr(mcp_server, "inspect_p4_concrete_paths", lambda *_a, **_k: {})
    monkeypatch.setattr(mcp_server, "diff_p4_files", lambda *_a, **_k: {})
    verified = mcp_server._verify_self_edits(root, ["src/app.py"])
    assert verified.get("vcs") == "p4" and "src/app.py" in verified.get("p4_verified", [])
    cfg, script = Path(os.environ["OH_BROS_CONFIG_DIR"]), tmp_path / "review_agent.py"
    cfg.mkdir(parents=True, exist_ok=True)
    script.write_text("print('review')\n", encoding="utf-8")
    py, ag = str(sys.executable).replace("\\", "\\\\"), str(script).replace("\\", "\\\\")
    _write(cfg, "custom_agents.yaml", "agents:\n  review-bro:\n    display_name: review-bro\n    vendor: openai\n"
           f"    family: openai\n    command: \"{py}\"\n    args: [\"{ag}\"]\n    capabilities: [code_read, code_write]\n")
    fake.diff_text = _diff(root / "src" / "app.py", "VALUE = 1", "VALUE = 2")
    monkeypatch.setattr(mcp_server, "detect_p4_repo", perforce.detect_p4_repo)
    mcp_server._p4_repo_cache.clear()
    prepared = json.loads(mcp_server.oh_bros_prepare(
        run_id="r-p4-prep", request_id="rev-p4", project_root=str(root), goal="Review P4 workspace",
        role="verify_review", access="read_only", agent="review-bro", review_target="workspace_diff"))
    assert prepared.get("ok") is True, prepared
    assert "VALUE = 2" in Path(prepared["blind_review_pack"]).read_text(encoding="utf-8")
    db, paths = _ledger(root)
    live = compute_live_workspace_diff_sha256(root, run_dir=paths.runs_dir / RUN) or ""
    assert review_replay._staleness_reason(
        run_id=RUN, review_target="workspace_diff", ledger=db, project_root=root, paths=paths,
        meta_state="", meta_spec="", meta_diff=live) is None
    _write(root, "src/app.py", "VALUE = 9\n")
    fake.diff_text = _diff(root / "src" / "app.py", "VALUE = 1", "VALUE = 9")
    drifted = review_replay._staleness_reason(
        run_id=RUN, review_target="workspace_diff", ledger=db, project_root=root, paths=paths,
        meta_state="", meta_spec="", meta_diff=live)
    assert drifted and "does not match pack" in drifted
    _write(root, ".oh-bros.yaml", "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n"
           "  frozen_checks:\n    - id: gate\n      cmd: python -c \"raise SystemExit(0)\"\n")
    live2 = compute_live_workspace_diff_sha256(root, run_dir=paths.runs_dir / RUN) or ""

    def boom(_root):
        raise WorkspaceSnapshotError("snapshot exceeds safety limits")

    monkeypatch.setattr(review_replay, "_materialize_isolated_workspace", boom)
    receipts = review_replay.replay_cited_frozen_checks(
        run_id=RUN, review_target="workspace_diff", review_text="Verdict: fail\ngate broke at src/app.py:1.",
        findings=[ParsedFinding(severity="high", criterion_id="gate")], review_verdict="fail", ledger=db, paths=paths,
        review_meta={"diff_sha256": live2, "approved_checks": json.dumps({"gate": 'python -c "raise SystemExit(0)"'})},
        project_root=root)
    assert receipts and receipts[0].verdict == "inconclusive"
    assert "isolated workspace" in receipts[0].excerpt or "safety limits" in receipts[0].excerpt
    project, work = tmp_path / "native-proj", (tmp_path / "native-wt").resolve()
    for base in (project, work):
        _write(base, "src/app.py", "N = 1\n")
        _write(base, "Assets/hero.uasset", "a\n")
    _write(project, ".oh-bros.yaml", "version: 1\nhydration:\n  mode: none\n")
    ndb, npaths = _ledger(project, "r-p4-native")
    brief = TaskBrief(goal="native p4", access=AccessMode.WRITE, write_scope=["src/app.py"])
    row, _created = ndb.prepare_task(run_id="r-p4-native", request_id="native-p4", project_root=str(project), brief=brief,
                                     agent_id="native:self", family="openai", model=None, effort=None)
    task_id, run_dir = str(row["task_id"]), npaths.runs_dir / "r-p4-native"
    _write(run_dir / "baseline_snapshot", "src/app.py", "N = 1\n")
    _write(run_dir / "baseline_snapshot", "Assets/hero.uasset", "a\n")
    _write(project, "src/app.py", "N = 2\n")
    task_dir = run_dir / "tasks" / task_id
    meta = _write(task_dir, "native_workspace.json", json.dumps({"copied_env_files": [], "allowed_reparse": []}))
    ndb.set_task_paths(task_id, prompt_path=str(meta), worktree_path=str(work))
    hash_calls, real_hash = [], native_verify.snapshot_directory_hashes

    def spy_hash(path, *, paths=None):
        hash_calls.append(None if paths is None else list(paths))
        return real_hash(path, paths=paths)

    monkeypatch.setattr(native_verify, "snapshot_directory_hashes", spy_hash)
    native_verify.verify_native_write_submission(
        ndb.get_task(task_id), ndb.get_run("r-p4-native"), brief, attempt=1, raw_report="## Status\ndone\n## Summary\nedit\n",
        files_touched=["src/app.py"], duration_s=0.1, claimed_succeeded=True, ledger=ndb, paths=npaths)
    assert hash_calls and any(p is not None for p in hash_calls)
    assert all((p is not None and "src/app.py" in p) or p is None for p in hash_calls)
    tree = tmp_path / "pack-tree"
    for rel in ("src/app.py", "src/pkg/mod.py", "tests/test_app.py", "Assets/hero.py", "Content/x.py"):
        _write(tree, rel, "x = 1\n")
    seen = _spy(monkeypatch)
    walked = context_pack._safe_walk_files(tree, tree.resolve(), patterns=["src/**/*.py"])
    matched, _cache = context_pack._resolve_patterns(tree, tree.resolve(), ["src", "**/test_*.py"], None)
    assert "src/app.py" in walked and "Assets/hero.py" not in walked and not _hit(seen, tree, "Assets")
    assert not _hit(seen, tree, "Content") and {"src/app.py", "tests/test_app.py"} <= set(matched) and "Assets/hero.py" not in matched


def test_p4_unopened_local_delete_and_budget_skips_print(tmp_path, monkeypatch, p4_env):
    root = _proj(tmp_path)
    fake = FakeP4(root)
    fake.bind("src/local_gone.py")
    fake.fstat["./src/local_gone.py"] = {
        "depotFile": "//depot/src/local_gone.py", "haveRev": "3",
        "path": str(root / "src" / "local_gone.py"),
    }
    _install(monkeypatch, fake)
    printed: list[tuple[str, str | None]] = []

    def fake_print(project_root, spec, rev=None, *, max_bytes=None, timeout=10.0):
        printed.append((spec, rev))
        return b"gone-body\n", False

    monkeypatch.setattr(perforce, "print_p4_revision_bytes", fake_print)
    monkeypatch.setattr(blind_review, "print_p4_revision_bytes", fake_print)
    info = P4WorkspaceInfo(True, root, "cli")
    text, names = _workspace_diff_p4(root, ["src/local_gone.py"], info=info)
    assert "src/local_gone.py" in names and "deleted file mode" in text and "gone-body" in text
    assert printed and "local_gone.py" in printed[0][0]
    printed.clear()
    fake.bind("src/gone.py")
    fake.opened = _opened("src/gone.py", "delete")
    monkeypatch.setattr(blind_review, "_MAX_DIFF_CHARS", 0)
    text0, names0 = _workspace_diff_p4(root, None, info=info)
    assert printed == [] and "src/gone.py" in names0 and "deleted file mode" in text0
    assert "+++ /dev/null" in text0
    printed.clear()
    text_u, names_u = _workspace_diff_p4(root, ["src/local_gone.py"], info=info)
    assert printed == [] and "src/local_gone.py" in names_u and "deleted file mode" in text_u


def test_verify_self_edits_rejects_clean_p4_file(tmp_path, monkeypatch, p4_env):
    root = _proj(tmp_path)
    monkeypatch.setattr(mcp_server, "detect_git_repo", lambda *_: (False, None, None))
    monkeypatch.setattr(mcp_server, "detect_p4_repo", lambda *_a, **_k: (True, root, "cli"))
    monkeypatch.setattr(mcp_server, "list_p4_opened", lambda *_a, **_k: ([], True))
    monkeypatch.setattr(mcp_server, "inspect_p4_concrete_paths", lambda *_a, **_k: {
        "src/app.py": {"depotFile": "//depot/src/app.py", "haveRev": "1"},
    })
    monkeypatch.setattr(mcp_server, "diff_p4_files", lambda *_a, **_k: {"src/app.py": ("", False)})
    verified = mcp_server._verify_self_edits(root, ["src/app.py"])
    assert verified.get("vcs") == "p4"
    assert "src/app.py" not in verified.get("p4_verified", [])
    assert "src/app.py" in verified.get("unverified", [])


def test_posix_snapshot_fd_rejects_dotdot_traversal(monkeypatch):
    seen: list[object] = []
    fake_fd = {"n": 20}

    def fake_open(path, flags, dir_fd=None, **kwargs):
        seen.append(path)
        fake_fd["n"] += 1
        return fake_fd["n"]

    def fake_lstat(path, dir_fd=None, **kwargs):
        seen.append(path)
        return os.stat_result((stat.S_IFREG | 0o644, 0, 0, 1, 0, 0, 4, 0, 0, 0))

    monkeypatch.setattr(os, "open", fake_open)
    monkeypatch.setattr(os, "lstat", fake_lstat)
    monkeypatch.setattr(os, "listdir", lambda fd: [])
    monkeypatch.setattr(os, "close", lambda fd: None)
    monkeypatch.setattr(os, "fstat", lambda fd: os.stat_result((stat.S_IFREG | 0o644, 0, 0, 1, 0, 0, 4, 0, 0, 0)))
    monkeypatch.setattr(os, "read", lambda fd, n: b"")
    _snapshot_directory_hashes_fd(3, paths=["../secret.txt", "src/../../outside.txt", "./sub/ok.txt"])
    assert seen
    assert all(name != ".." and ".." not in str(name).replace("\\", "/").split("/") for name in seen)


def test_materialize_isolated_workspace_honors_snapshot_exclude(tmp_path):
    from oh_bros.quality.review_replay import _materialize_isolated_workspace

    root = tmp_path / "proj"
    _write(root, ".oh-bros.yaml", "version: 1\nhydration:\n  mode: none\nsnapshot_exclude:\n  - Assets/**\n")
    _write(root, "src/app.py", "VALUE = 1\n")
    _write(root, "Assets/huge.uasset", "HUGE\n")
    copied = _materialize_isolated_workspace(root)
    try:
        assert (copied / "src" / "app.py").read_text(encoding="utf-8") == "VALUE = 1\n"
        assert not (copied / "Assets" / "huge.uasset").exists()
    finally:
        shutil.rmtree(copied, ignore_errors=True)


def test_p4_edit_and_delete_section_preserve_hunk_fidelity():
    def blob(old, new, extra=""):
        return (
            "==== //depot/src/app.py - /ws/src/app.py ====\n"
            "--- /ws/src/app.py\n+++ /ws/src/app.py\n@@ -1 +1 @@\n"
            f"{old}\n{new}\n{extra}"
        )

    sec_a = _p4_edit_section("src/app.py", blob("--- comment A", "+++ comment B"), is_binary=False)
    sec_b = _p4_edit_section("src/app.py", blob("--- comment B", "+++ comment C"), is_binary=False)
    sec_eq = _p4_edit_section("src/app.py", blob("-==== old", "+==== new"), is_binary=False)
    assert "--- comment A" in sec_a and "+++ comment B" in sec_a
    assert "--- comment B" in sec_b and "+++ comment C" in sec_b
    assert "-==== old" in sec_eq and "+==== new" in sec_eq
    assert sec_a != sec_b
    assert compute_patch_diff_sha256(sec_a, ["src/app.py"]) != compute_patch_diff_sha256(sec_b, ["src/app.py"])
    with_nl = _p4_delete_section("src/a.py", b"a\n")
    no_nl = _p4_delete_section("src/a.py", b"a")
    none_ok = _p4_delete_section("src/a.py", None, truncated=False)
    none_trunc = _p4_delete_section("src/a.py", None, truncated=True)
    assert with_nl != no_nl and "\\ No newline at end of file" in no_nl
    assert "\\ No newline at end of file" not in with_nl
    assert none_ok != none_trunc and "+++ /dev/null" in none_trunc and "\\ (truncated)" in none_trunc


def test_p4_concrete_extensionless_dotfiles_skip_dirs(tmp_path, monkeypatch, p4_env):
    assert _p4_concrete_paths(
        ["Makefile", ".gitignore", "Dockerfile", "BUILD", "src", "src/", "src\\", "..", "a/../b", "src/*.py", "Makefile"]
    ) == ["Makefile", ".gitignore", "Dockerfile", "BUILD", "src"]
    root = _proj(tmp_path)
    _write(root, "Makefile", "all:\n")
    _write(root, ".gitignore", "*.pyc\n")
    fake = FakeP4(root)
    for rel in ("Makefile", ".gitignore", "src/app.py"):
        fake.bind(rel)
    fake.fstat["./Makefile"] = {"depotFile": "//depot/Makefile", "haveRev": "2", "path": str(root / "Makefile")}
    fake.fstat["./.gitignore"] = {"depotFile": "//depot/.gitignore", "haveRev": "1", "path": str(root / ".gitignore")}
    fake.diff_text = _diff(root / "Makefile", "old", "all:") + _diff(root / ".gitignore", "*.pyc", "*.pyo")
    _install(monkeypatch, fake)
    seen: list[str] = []
    real = blind_review.inspect_p4_concrete_paths

    def spy(project_root, rels, **kwargs):
        seen.extend(list(rels))
        return real(project_root, rels, **kwargs)

    monkeypatch.setattr(blind_review, "inspect_p4_concrete_paths", spy)
    info = P4WorkspaceInfo(True, root, "cli")
    text, names = _workspace_diff_p4(root, ["Makefile", ".gitignore", "src"], info=info)
    assert {"Makefile", ".gitignore"} <= names and "src" not in seen
    (root / "Makefile").unlink()
    text_del, names_del = _workspace_diff_p4(root, ["Makefile"], info=info)
    assert "Makefile" in names_del and "deleted file mode" in text_del


def test_live_workspace_diff_sha256_fails_closed_on_p4_errors(tmp_path, monkeypatch, p4_env):
    root = _proj(tmp_path)
    fake = FakeP4(root)
    fake.bind("src/app.py")
    fake.opened = _opened("src/app.py", "edit")
    fake.diff_text = _diff(root / "src" / "app.py", "VALUE = 1", "VALUE = 2")
    _install(monkeypatch, fake)
    monkeypatch.setattr(blind_review, "detect_git_repo", lambda *_: (False, None, None))
    fake.opened_rc = 1
    assert compute_live_workspace_diff_sha256(root) is None
    fake.opened_rc = 0

    def boom(cwd, args, *, stdin_text=None, timeout=10.0):
        if "diff" in args:
            raise subprocess.TimeoutExpired(cmd=["p4", *args], timeout=timeout)
        return fake(cwd, args, stdin_text=stdin_text, timeout=timeout)

    monkeypatch.setattr(perforce, "_run_p4", boom)
    assert compute_live_workspace_diff_sha256(root) is None
    with pytest.raises(subprocess.SubprocessError):
        perforce.diff_p4_files(root, ["src/app.py"], raise_on_error=True)


def test_list_visible_snapshot_files_glob_prunes_unrelated_trees(tmp_path, monkeypatch):
    root = tmp_path / "tree"
    for rel in ("src/app.py", "src/pkg/mod.py", "Assets/hero.py", "Content/x.py"):
        _write(root, rel, "x\n")
    seen = _spy(monkeypatch)
    found = _list_visible_snapshot_files(root, ["src/**/*.py"])
    assert "src/app.py" in found and "src/pkg/mod.py" in found
    assert "Assets/hero.py" not in found and "Content/x.py" not in found
    assert not _hit(seen, root, "Assets") and not _hit(seen, root, "Content")


def test_materialize_preflight_skips_nested_cache_dirs(tmp_path):
    root = tmp_path / "proj"
    _write(root, ".oh-bros.yaml", "version: 1\nhydration:\n  mode: none\nmax_snapshot_files: 8\n")
    _write(root, "src/app.py", "VALUE = 1\n")
    for i in range(20):
        _write(root, f"frontend/node_modules/pkg/f{i}.js", "x\n")
        _write(root, f".pytest_cache/v/cache/{i}", "c\n")
    copied = review_replay._materialize_isolated_workspace(root)
    try:
        assert (copied / "src" / "app.py").read_text(encoding="utf-8") == "VALUE = 1\n"
        assert not (copied / "frontend" / "node_modules").exists()
        assert not (copied / ".pytest_cache").exists()
    finally:
        shutil.rmtree(copied, ignore_errors=True)
    over = tmp_path / "over"
    _write(over, ".oh-bros.yaml", "version: 1\nhydration:\n  mode: none\nmax_snapshot_files: 3\n")
    for i in range(6):
        _write(over, f"src/f{i}.py", "x\n")
    with pytest.raises(WorkspaceSnapshotError):
        review_replay._materialize_isolated_workspace(over)


def test_unified_diff_hunk_counts_and_confirmed_p4_fail_closed(tmp_path, monkeypatch, p4_env):
    blob = (
        "--- a/notes.txt\n+++ b/notes.txt\n@@ -1,51 +1,2 @@\n"
        + "".join("--- comment\n" for _ in range(51))
        + "+++ expr\n+keep\n\\ No newline at end of file\n"
    )
    assert hooks_cmd._count_unified_diff_lines(blob) > 50
    root = _proj(tmp_path)
    _write(root, "src/app.py", "VALUE = 2\n")
    monkeypatch.setattr(hooks_cmd, "_is_git_workspace", lambda *_: False)
    fake = FakeP4(root)
    fake.bind("src/app.py")
    fake.opened = _opened("src/app.py", "edit")
    fake.diff_text = (f"==== {root / 'src' / 'app.py'} - {root / 'src' / 'app.py'} ====\n--- a\n+++ b\n"
                      "@@ -1,1 +1,60 @@\n-VALUE = 1\n" + "".join(f"+L{i}\n" for i in range(60)))
    _install(monkeypatch, fake)
    monkeypatch.setattr(hooks_cmd, "_detect_p4_for_hooks", lambda *_: (True, root))
    assert hooks_cmd._count_git_changed_lines([str(root / "src" / "app.py")], str(root)) >= 51
    monkeypatch.setattr(hooks_cmd, "_detect_p4_for_hooks", lambda *_: (False, None))
    assert hooks_cmd._count_p4_changed_lines([str(root / "src" / "app.py")], root, confirmed_p4=True) == 51
    assert hooks_cmd._discover_p4_dirty_core_files(root, confirmed_p4=True) == ([], False)
    assert hooks_cmd._discover_dirty_core_files(str(root), confirmed_p4=True) == ([], False)
    assert hooks_cmd._discover_p4_dirty_core_files(root) == ([], True)


def test_relative_hint_snapshot_escape_and_unmapped_secret_move(tmp_path, monkeypatch, p4_env):
    root = _proj(tmp_path, hint=False)
    sub = root / "src"
    _write(root, ".p4config", "P4CLIENT=cli\n")
    monkeypatch.chdir(sub)
    assert has_p4_workspace_hint(Path("."))
    _write(tmp_path / "outside", "leak.py", "LEAK = 1\n")
    seen = _spy(monkeypatch)
    assert _list_visible_snapshot_files(root, ["../outside"]) == set()
    assert not _hit(seen, tmp_path, "outside")
    _write(root, "src/stolen.py", "STOLEN = 1\n")
    listed = _list_visible_snapshot_files(root, ["src/"])
    assert "src/app.py" in listed and "src/stolen.py" in listed
    fake = FakeP4(root)
    fake.bind("src/stolen.py")
    fake.opened = _opened("src/stolen.py", "move/add", have=None, moved="//depot/.env")
    _install(monkeypatch, fake)
    text, names = _workspace_diff_p4(root, None, info=P4WorkspaceInfo(True, root, "cli"))
    assert "src/stolen.py" not in names and "STOLEN" not in text
    _write(root, "src/values.py", "VALUES = 1\n")
    fake.bind("src/values.py")
    fake.opened = _opened("src/values.py", "move/add", have=None, moved="//depot/.env.d/values.py")
    _install(monkeypatch, fake)
    text, names = _workspace_diff_p4(root, None, info=P4WorkspaceInfo(True, root, "cli"))
    assert "src/values.py" not in names and "VALUES" not in text


def test_final_fix_containment_print_hooks_and_section_regressions(tmp_path, monkeypatch, p4_env):
    root = _proj(tmp_path)
    client, outside = tmp_path / "client", tmp_path / "outside"
    _write(client, ".p4config", "P4CLIENT=cli\n")
    _write(outside, "src/app.py", "OUT = 1\n")
    link = client / "proj"
    created = False
    try:
        os.symlink(outside, link, target_is_directory=True)
        created = True
    except OSError:
        if sys.platform == "win32":
            subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(outside)], check=False, capture_output=True)
            created = link.exists()
    if created:
        _install(monkeypatch, FakeP4(link, client_root=client))
        rejected = detect_p4_workspace(link)
        assert rejected.is_p4 is False and perforce._inside(link, client, equal=True) is False

    fake = FakeP4(root)
    fake.bind("src/app.py")
    outside_local = tmp_path / "escape" / "src" / "app.py"
    _write(tmp_path / "escape", "src/app.py", "ESC = 1\n")
    fake.fstat["./src/app.py"] = {
        "path": str(outside_local), "depotFile": "//depot/src/app.py", "clientFile": "//cli/src/app.py",
    }
    _install(monkeypatch, fake)
    assert "src/app.py" not in perforce.inspect_p4_concrete_paths(root, ["src/app.py"])
    outside_hdr = f"==== //depot/src/app.py#1 - {outside_local} ====\n--- a\n+++ b\n@@ -1 +1 @@\n-a\n+b\n"
    assert "src/app.py" not in perforce._split_p4_diff(outside_hdr, ["src/app.py"], root)

    at_path = _write(root, "src/foo@bar.py", "AT = 1\n")
    escaped = str(at_path).replace("@", "%40")
    at_hdr = f"==== //depot/src/foo%40bar.py#1 - {escaped} ====\n--- a\n+++ b\n@@ -1 +1 @@\n-a\n+b\n"
    assert "src/foo@bar.py" in perforce._split_p4_diff(at_hdr, ["src/foo@bar.py"], root)
    dash = _write(root, "src/foo - bar.py", "D = 1\n")
    dash_hdr = f"==== //depot/src/foo - bar.py#1 - {dash} ====\n--- a\n+++ b\n@@ -1 +1 @@\n-a\n+b\n"
    assert "src/foo - bar.py" in perforce._split_p4_diff(dash_hdr, ["src/foo - bar.py"], root)

    class _Proc:
        def __init__(self, payload, rc=0):
            self.stdout, self.returncode, self._rc, self.killed = io.BytesIO(payload), None, rc, False

        def wait(self, timeout=None):
            self.returncode = -9 if self.killed else self._rc
            return self.returncode

        def kill(self):
            self.killed, self.returncode = True, -9

        def poll(self):
            return self.returncode

    hung = _Proc(b"abcdefghij")
    monkeypatch.setattr(perforce.subprocess, "Popen", lambda *a, **k: hung)
    data, trunc = perforce.print_p4_revision_bytes(root, "//depot/src/app.py", max_bytes=4, timeout=5)
    assert data == b"abcd" and trunc is True and hung.killed is True
    bad = _Proc(b"partial", rc=1)
    monkeypatch.setattr(perforce.subprocess, "Popen", lambda *a, **k: bad)
    assert perforce.print_p4_revision_bytes(root, "//depot/src/app.py", timeout=5) == (None, False)

    _write(root, "ok.txt", "ok\n")
    assert snapshot_directory_hashes(root, paths=["a\0b"]) == {}

    blob = ("==== //depot/src/app.py - /ws/src/app.py ====\n--- a\n+++ b\n@@ -1 +1 @@\n"
            "-old\n+new\n\\ No newline at end of file\n")
    assert "\\ No newline at end of file" in _p4_edit_section("src/app.py", blob, is_binary=False)
    trunc_bin = _p4_delete_section("src/a.bin", b"\x00abc", truncated=True)
    assert "prefix-sha256=" in trunc_bin and "truncated" in trunc_bin and "(sha256=" not in trunc_bin
    assert _list_visible_snapshot_files(root, []) == _list_visible_snapshot_files(root, None)
    assert _workspace_diff_snapshot(root, None, [])[1] == _workspace_diff_snapshot(root, None, None)[1]

    _write(root, "top.py", "def foo():\n    return 2\n")
    _write(root, "Assets/hero.py", "H = 1\n")
    captured: dict[str, object] = {}
    real_walk = blind_review._safe_walk_context_files

    def spy_walk(*a, **k):
        captured["roots"] = k.get("search_roots")
        return real_walk(*a, **k)

    monkeypatch.setattr(blind_review, "_safe_walk_context_files", spy_walk)
    monkeypatch.setattr(blind_review, "detect_p4_workspace", lambda *_a, **_k: P4WorkspaceInfo(True, root, "cli"))
    top_patch = ("diff --git a/top.py b/top.py\n--- a/top.py\n+++ b/top.py\n"
                 "@@ -1,2 +1,2 @@\n def foo():\n-    return 1\n+    return 2\n")
    _build_self_contained_context(root, [("top.py", top_patch)], include_callers_and_tests=True)
    assert captured.get("roots") is not None and "Assets" not in set(captured.get("roots") or [])

    scans = {"n": 0}

    def spy_discover(*_a, **_k):
        scans["n"] += 1
        return [str(root / "src" / "app.py")], True

    monkeypatch.setattr(hooks_cmd, "_is_git_workspace", lambda *_: False)
    monkeypatch.setattr(hooks_cmd, "_detect_p4_for_hooks", lambda *_: (True, root))
    monkeypatch.setattr(hooks_cmd, "_root_supports_dirty_scan", lambda *_a, **_k: True)
    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files_compat", spy_discover)
    conv = "p4-textless-then-explicit"
    hooks_cmd.handle_session_start({"conversationId": conv, "workspaceRoot": str(root)})
    assert scans["n"] == 0
    session = resolve_paths().data_dir / "hook_sessions" / f"{conv}.json"
    assert json.loads(session.read_text(encoding="utf-8")).get("dirty_snapshotted") is not True
    hooks_cmd.handle_pre_invocation({
        "conversationId": conv, "workspaceRoot": str(root), "lastUserInput": "/bros-orchestrate capture dirty",
    })
    after = json.loads(session.read_text(encoding="utf-8"))
    assert scans["n"] >= 1 and after.get("dirty_snapshotted") is True and after.get("preexisting_dirty")

    fake = FakeP4(root)
    fake.bind("src/app.py")
    fake.opened = _opened("src/app.py", "edit")
    fake.fstat["./src/app.py"] = {"depotFile": "//depot/src/app.py", "haveRev": "1", "path": str(root / "src" / "app.py")}
    _install(monkeypatch, fake)
    monkeypatch.setattr(hooks_cmd, "_detect_p4_for_hooks", lambda *_: (True, root))

    def boom_diff(cwd, args, *, stdin_text=None, timeout=10.0):
        if "diff" in args:
            raise subprocess.TimeoutExpired(cmd=["p4", *args], timeout=timeout)
        return fake(cwd, args, stdin_text=stdin_text, timeout=timeout)

    monkeypatch.setattr(perforce, "_run_p4", boom_diff)
    assert hooks_cmd._count_p4_changed_lines([str(root / "src" / "app.py")], root, confirmed_p4=True) == 51


def _native(local, body):
    return f"==== {local} - {local} ====\n{body}"


def _hunk(old="-old", new="+new", header="@@ -1 +1 @@"):
    return f"{header}\n{old}\n{new}\n"


def test_m1_native_unified_mixed_and_header_only(tmp_path):
    root = _proj(tmp_path)
    local = root / "src" / "app.py"
    other = root / "src" / "other.py"
    _write(root, "src/other.py", "OTHER = 1\n")
    rels = ["src/app.py", "src/other.py"]

    plain_a = f"--- {local}\n+++ {local}\n{_hunk('-A', '+B')}"
    plain_b = f"--- {other}\n+++ {other}\n{_hunk('-C', '+D')}"
    res = perforce._split_p4_diff_detailed(plain_a + plain_b, rels, root)
    assert set(res.sections) == set(rels) and not res.unparsed and not res.unterminated

    git_a = ("diff --git a/src/app.py b/src/app.py\nindex 111..222 100644\n"
             "--- a/src/app.py\n+++ b/src/app.py\n@@ -1 +1 @@\n-A\n+B\n")
    res_git = perforce._split_p4_diff_detailed(git_a, ["src/app.py"], root)
    assert "src/app.py" in res_git.sections and not res_git.unparsed and not res_git.unterminated

    mixed = _native(local, _hunk("-A", "+B")) + plain_b
    res_mixed = perforce._split_p4_diff_detailed(mixed, rels, root)
    assert set(res_mixed.sections) == set(rels) and not res_mixed.unparsed

    native_direct = _native(local, _hunk())
    res_direct = perforce._split_p4_diff_detailed(native_direct, ["src/app.py"], root)
    assert "src/app.py" in res_direct.sections and not res_direct.unparsed

    zero_hunk = f"--- {local}\n+++ {local}\n@@ -0,0 +0,0 @@\n"
    res_zero = perforce._split_p4_diff_detailed(zero_hunk, ["src/app.py"], root)
    assert "src/app.py" in res_zero.sections and not res_zero.unparsed and not res_zero.unterminated

    for header_only in (
        f"==== {local} - {local} ====\n",
        f"--- {local}\n+++ {local}\n",
        _native(local, f"--- {local}\n+++ {local}\n"),
    ):
        bad = perforce._split_p4_diff_detailed(header_only, ["src/app.py"], root)
        assert bad.unparsed is True and bad.sections == {}


def test_m1_binary_only_forms(tmp_path):
    root = _proj(tmp_path)
    local = root / "src" / "bin.dat"
    for text in (
        f"==== //depot/src/bin.dat#1 - {local} ==== (binary)\n",
        "Binary files a/src/bin.dat and b/src/bin.dat differ\n",
        f"**** {local} (binary)\n",
    ):
        res = perforce._split_p4_diff_detailed(text, ["src/bin.dat"], root)
        assert "src/bin.dat" in res.sections and res.sections["src/bin.dat"][1] is True
        assert not res.unparsed and not res.unterminated


def test_m1_header_ambiguity_spoof_and_duplicates(tmp_path):
    root = _proj(tmp_path)
    local = root / "src" / "app.py"
    _write(root, "q - r", "QR = 1\n")
    _write(root, "r", "R = 1\n")
    qr = root / "q - r"
    line = f"==== {qr} - {qr} ===="
    for header in (line, line + " (note)"):
        ambiguous = perforce._split_p4_diff_detailed(
            f"{header}\n@@ -1 +1 @@\n-a\n+b\n", ["q - r", "r"], root
        )
        assert ambiguous.sections == {}
        assert ambiguous.ambiguous_paths == {"q - r", "r"}
        unique = perforce._split_p4_diff_detailed(
            f"{header}\n@@ -1 +1 @@\n-a\n+b\n", ["q - r"], root
        )
        assert set(unique.sections) == {"q - r"} and not unique.unparsed
    copy_rel = "src/foo (copy)"
    _write(root, copy_rel, "COPY = 1\n")
    copy_local = root / "src" / "foo (copy)"
    for header in (f"==== //depot/src/foo (copy)#1 - {copy_local} ====",
                   f"==== //depot/src/foo (copy)#1 - {copy_local} ==== (note)"):
        res_copy = perforce._split_p4_diff_detailed(header + "\n--- a\n+++ b\n@@ -1 +1 @@\n-a\n+b\n", [copy_rel], root)
        assert set(res_copy.sections) == {copy_rel} and not res_copy.unparsed

    spoof = (
        f"==== //depot/src/other.py - {root / 'src' / 'other.py'} ====\n"
        "@@ -1,2 +1,2 @@\n line1\n"
        f"==== {local} - {local} ====\n"
        "@@ -1 +1 @@\n-a\n+b\n"
    )
    res_spoof = perforce._split_p4_diff_detailed(spoof, ["src/app.py"], root)
    assert res_spoof.sections == {} and res_spoof.unparsed is True
    assert "src/other.py" in res_spoof.unmatched_paths

    section = _native(local, _hunk())
    dup = perforce._split_p4_diff_detailed(section * 3, ["src/app.py"], root)
    assert dup.sections == {} and dup.duplicate_paths == {"src/app.py"}


def test_m1_hunk_count_errors_and_orphan_prelude(tmp_path):
    root = _proj(tmp_path)
    local = root / "src" / "app.py"
    pair = f"--- {local}\n+++ {local}\n"
    extra_minus = pair + "@@ -1 +1 @@\n-a\n-b\n+c\n"
    res_extra = perforce._split_p4_diff_detailed(extra_minus, ["src/app.py"], root)
    assert res_extra.unparsed is True
    short = pair + "@@ -1,2 +1,2 @@\n-a\n"
    res_short = perforce._split_p4_diff_detailed(short, ["src/app.py"], root)
    assert res_short.unterminated is True and res_short.sections == {}
    spacing = pair + "@@ -1,1 +1,2 @@\n-a\n+b\n+c\n"
    assert perforce._split_p4_diff_detailed(spacing, ["src/app.py"], root).unparsed is False

    prelude_only = "diff --git a/src/app.py b/src/app.py\nindex 1..2 100644\n"
    res_pre = perforce._split_p4_diff_detailed(prelude_only, ["src/app.py"], root)
    assert res_pre.unterminated is True and res_pre.sections == {}
    double = prelude_only + "diff --git a/x b/x\n"
    assert perforce._split_p4_diff_detailed(double, ["src/app.py"], root).unparsed is True
    orphan_index = perforce._split_p4_diff_detailed("index 1..2 100644\n", ["src/app.py"], root)
    assert orphan_index.unparsed is True


def test_m1_crlf_single_pass_and_raw_byte_cap(tmp_path, monkeypatch):
    root = _proj(tmp_path)
    local = root / "src" / "app.py"
    double_cr = _native(local, _hunk("-a", "+x"))[:-1] + "\r\r\n"
    res_double = perforce._split_p4_diff_detailed(double_cr, ["src/app.py"], root)
    blob_double = res_double.sections["src/app.py"][0]
    assert "+x\r\r\n" in blob_double
    assert "+x\r\n" in blob_double.replace("\r\n", "\n")
    normal_cr = _native(local, _hunk("-a", "+x"))[:-1] + "\r\n"
    blob_normal = perforce._split_p4_diff_detailed(normal_cr, ["src/app.py"], root).sections["src/app.py"][0]
    assert "+x\r\n" in blob_normal and "\r" not in blob_normal.replace("\r\n", "\n")

    raw = (f"==== {local} - {local} ====\r\n--- {local}\r\n+++ {local}\r\n"
           "@@ -1 +1 @@\r\n-old\r\n+new").encode("utf-8") + b"\x80\r\n"
    calls = []

    def stub(cwd, args, *, stdin_text=None, timeout=10.0):
        calls.append((tuple(args), stdin_text))
        return subprocess.CompletedProcess(list(args), 0, raw, b"")

    monkeypatch.setattr(perforce, "_run_p4", stub)
    exact = perforce.diff_p4_files(root, ["src/app.py"], max_bytes=len(raw))
    assert "src/app.py" in exact
    with pytest.raises(perforce.P4DiffParseError, match="truncated"):
        perforce.diff_p4_files(root, ["src/app.py"], max_bytes=len(raw) - 1, raise_on_error=True)
    assert perforce.diff_p4_files(root, ["src/app.py"], max_bytes=len(raw) - 1) == {}
    assert perforce.diff_p4_files(root, ["src/app.py"], max_bytes=-1) == {}
    with pytest.raises(perforce.P4DiffParseError):
        perforce.diff_p4_files(root, ["src/app.py"], max_bytes=-1, raise_on_error=True)
    assert calls

    other = root / "src" / "other.py"
    sec_a = _native(local, _hunk("-a", "+b")).encode("utf-8")
    sec_b = _native(other, _hunk("-c", "+d")).encode("utf-8")
    two = sec_a + sec_b
    cutoff = len(sec_a) + len(f"==== {other} - {other} ====\n") + 10
    two_calls = []

    def stub_two(cwd, args, *, stdin_text=None, timeout=10.0):
        two_calls.append(1)
        return subprocess.CompletedProcess(list(args), 0, two, b"")

    monkeypatch.setattr(perforce, "_run_p4", stub_two)
    partial = perforce.diff_p4_files(root, ["src/app.py", "src/other.py"], max_bytes=cutoff)
    assert set(partial) == {"src/app.py"}


def test_m1_env_scrub_and_default_bytes_runner(tmp_path, monkeypatch):
    root = _proj(tmp_path)
    seen = {}

    def fake_run(cmd, **kwargs):
        seen["cmd"] = list(cmd)
        seen["env"] = kwargs.get("env")
        seen["input"] = kwargs.get("input")
        seen["cwd"] = kwargs.get("cwd")
        seen["timeout"] = kwargs.get("timeout")
        return subprocess.CompletedProcess(cmd, 0, b"out", b"err")

    monkeypatch.setenv("P4DIFF", "evil")
    monkeypatch.setenv("p4diffunicode", "evil")
    monkeypatch.setenv("P4Pager", "evil")
    with monkeypatch.context() as mp:
        mp.setattr(perforce.subprocess, "run", fake_run)
        res = perforce._run_p4_diff_bytes(root, ["diff", "-du"], stdin_text="./src/app.py\n", timeout=3.5)
    assert res.stdout == b"out" and res.stderr == b"err"
    assert seen["cmd"] == ["p4", "diff", "-du"] and seen["input"] == b"./src/app.py\n"
    assert seen["cwd"] == str(root) and seen["timeout"] == 3.5
    env = seen["env"]
    assert env is not None
    assert all(k.upper() not in {"P4DIFF", "P4DIFFUNICODE", "P4PAGER"} for k in env)
    assert "P4DIFF" in os.environ and "p4diffunicode" in os.environ and "P4Pager" in os.environ

    captured = []

    def fake_bytes(project_root, args, *, stdin_text, timeout):
        captured.append((tuple(args), stdin_text, timeout))
        local = root / "src" / "app.py"
        text = _native(local, _hunk("-a", "+b"))
        return subprocess.CompletedProcess(["p4", *args], 0, text.encode("utf-8"), b"")

    monkeypatch.setattr(perforce, "_run_p4", perforce._DEFAULT_RUN_P4)
    monkeypatch.setattr(perforce, "_run_p4_diff_bytes", fake_bytes)
    assert "src/app.py" in perforce.diff_p4_files(root, ["src/app.py"])
    assert captured and captured[0][1] == "./src/app.py\n" and "-du" in captured[0][0]


def test_m1_concrete_paths_unicode_and_ambiguity(tmp_path, monkeypatch):
    root = _proj(tmp_path)
    for rel, allow in (("src/data[1].py", True), ("src/---x", True), ("src/a*b", True),
                       ("src/a?b", True), ("src/foo...bar.py", False), ("src/a:b", False),
                       ("../x", False), ("/abs", False), ("C:/x", False), ("a\0b", False)):
        assert (perforce._safe_rel(rel, allow_concrete=True) is not None) is allow, rel
    assert perforce._safe_rel("src/data[1].py") is None
    assert perforce._safe_rel("src/---x") is None
    assert perforce._safe_rel("src/a*b") is None

    calls = []

    def stub(cwd, args, *, stdin_text=None, timeout=10.0):
        calls.append((tuple(args), stdin_text))
        return subprocess.CompletedProcess(list(args), 0, b"", b"")

    monkeypatch.setattr(perforce, "_run_p4", stub)
    assert perforce.diff_p4_files(root, ["src/foo...bar.py"]) == {}
    with pytest.raises(perforce.P4DiffParseError, match="unsafe concrete"):
        perforce.diff_p4_files(root, ["src/foo...bar.py"], raise_on_error=True)
    assert not calls
    perforce.diff_p4_files(root, ["src/data[1].py", "src/---x", "src/a*b"], raise_on_error=False)
    assert calls and calls[-1][1] == "./src/data[1].py\n./src/---x\n./src/a%2Ab\n"

    _write(root, "src/foo%40bar.py", "P = 1\n")
    _write(root, "src/foo@bar.py", "A = 1\n")
    escaped_at = str(root / "src" / "foo@bar.py").replace("@", "%40")
    hdr = f"==== //depot/src/foo%40bar.py#1 - {escaped_at} ====\n--- a\n+++ b\n@@ -1 +1 @@\n-a\n+b\n"
    amb = perforce._split_p4_diff_detailed(hdr, ["src/foo%40bar.py", "src/foo@bar.py"], root)
    assert amb.sections == {} and amb.ambiguous_paths == {"src/foo%40bar.py", "src/foo@bar.py"}
    only_at = perforce._split_p4_diff_detailed(hdr, ["src/foo@bar.py"], root)
    assert set(only_at.sections) == {"src/foo@bar.py"}
    escaped_pct = perforce.escape_p4_path(str(root / "src" / "foo%40bar.py"))
    hdr2 = f"==== //depot/src/foo%2540bar.py#1 - {escaped_pct} ====\n--- a\n+++ b\n@@ -1 +1 @@\n-a\n+b\n"
    single = perforce._split_p4_diff_detailed(hdr2, ["src/foo%40bar.py", "src/foo@bar.py"], root)
    assert set(single.sections) == {"src/foo%40bar.py"} and not single.ambiguous_paths

    outside = tmp_path / "escape" / "src" / "app.py"
    _write(tmp_path / "escape", "src/app.py", "OUT = 1\n")
    depot_map = {"//depot/src/app.py": "src/app.py"}
    hdr_out = f"==== //depot/src/app.py#1 - {outside} ====\n--- a\n+++ b\n@@ -1 +1 @@\n-a\n+b\n"
    res_hdr = perforce._split_p4_diff_detailed(hdr_out, ["src/app.py"], root, depot_to_rel=depot_map)
    assert res_hdr.sections == {} and res_hdr.unmatched_paths
    uni_out = f"--- //depot/src/app.py#1\n+++ {outside}\n@@ -1 +1 @@\n-a\n+b\n"
    res_uni = perforce._split_p4_diff_detailed(uni_out, ["src/app.py"], root, depot_to_rel=depot_map)
    assert res_uni.sections == {} and res_uni.unmatched_paths

    _write(root, "src/caf\u00e9.py", "E = 1\n")
    quoted = ('--- "a/src/caf\\303\\251.py"\n+++ "b/src/caf\\303\\251.py"\n'
              "@@ -1 +1 @@\n-a\n+b\n")
    res_quoted = perforce._split_p4_diff_detailed(quoted, ["src/caf\u00e9.py"], root)
    assert set(res_quoted.sections) == {"src/caf\u00e9.py"} and not res_quoted.unparsed
    assert perforce._extract_unified_path(r'"src/caf\303\251.py"') == "src/caf\u00e9.py"
    assert perforce._extract_unified_path('"src/unclosed.py') is None
    assert perforce._extract_unified_path(r'"src/bad\q.py"') is None
    assert perforce._extract_unified_path('""') is None
    assert perforce._extract_unified_path("src/my file.py 2024-01-01 12:00:00 +0000") == "src/my file.py"
    assert perforce._extract_unified_path("src/my file.py") == "src/my file.py"
    assert perforce._extract_unified_path('"a/src/foo\\tbar.py"\t2024-01-01 12:00:00') == "a/src/foo\tbar.py"

    pair_prefix = ("--- a/src/app.py\n+++ b/src/app.py\n@@ -1 +1 @@\n-a\n+b\n")
    assert set(perforce._split_p4_diff_detailed(pair_prefix, ["src/app.py"], root).sections) == {"src/app.py"}
    non_pair = ("--- src/app.py\n+++ b/src/app.py\n@@ -1 +1 @@\n-a\n+b\n")
    res_nonpair = perforce._split_p4_diff_detailed(non_pair, ["src/app.py"], root)
    assert res_nonpair.sections == {} and res_nonpair.unmatched_paths
    amb_prefix = perforce._split_p4_diff_detailed(pair_prefix, ["src/app.py", "a/src/app.py"], root)
    assert amb_prefix.sections == {} and amb_prefix.ambiguous_paths == {"src/app.py", "a/src/app.py"}
    zero = _native(root / "src" / "app.py", _hunk())
    fold_amb = perforce._split_p4_diff_detailed(zero, ["src/App.py", "src/app.py"], root, case_insensitive=True)
    assert fold_amb.sections == {} and fold_amb.ambiguous_paths == {"src/App.py", "src/app.py"}

    unsafe_uni = ("--- a/src/new.py\n+++ b/src/new.py\n@@ -1 +1 @@\n-a\n+b\n")
    assert set(perforce._split_p4_diff_detailed(unsafe_uni, ["src/new.py"], root).sections) == {"src/new.py"}


def test_m1_depot_map_and_probe_local_path(tmp_path, monkeypatch):
    opened = [P4OpenedEntry("//depot/Src/App.py#3", "//cli/Src/App.py", "edit", rel_path="src/app.py")]
    inspected = {"src/app.py": {"depotFile": "//depot/src/app.py", "clientFile": "//cli/src/app.py"}}
    mapping = perforce.build_p4_depot_map(opened, inspected, ["src/App.py"], case_insensitive=True)
    folded = str.casefold
    assert mapping[folded("//depot/src/app.py")] == "src/App.py"
    assert mapping[folded("//cli/src/app.py")] == "src/App.py"
    assert folded("//depot/Src/App.py") in mapping
    assert perforce.build_p4_depot_map(
        [P4OpenedEntry("//depot/a", "//cli/a", "edit", rel_path="other.py")], {}, ["src/app.py"], case_insensitive=True
    ) == {}
    with pytest.raises(perforce.P4DiffParseError, match="ambiguous depot mapping"):
        perforce.build_p4_depot_map(
            [P4OpenedEntry("//depot/shared", "//cli/shared", "edit", rel_path="a.py"),
             P4OpenedEntry("//depot/shared", "//cli/shared", "edit", rel_path="b.py")],
            {}, ["a.py", "b.py"], case_insensitive=True,
        )
    with pytest.raises(perforce.P4DiffParseError, match="ambiguous depot mapping"):
        perforce.build_p4_depot_map(
            [P4OpenedEntry("//depot/x", "//cli/x", "edit", rel_path="APP.py")],
            {}, ["APP.py", "app.py"], case_insensitive=True,
        )

    root = tmp_path / "probe"
    _write(root, "src/app.py", "V = 1\n")
    (root / "src" / "sub").mkdir(parents=True, exist_ok=True)
    resolved = root.resolve()
    assert perforce.probe_p4_local_path(root, resolved, "src/app.py") == "regular"
    assert perforce.probe_p4_local_path(root, resolved, "src/missing.py") == "missing"
    assert perforce.probe_p4_local_path(root, resolved, "src/sub") == "directory"
    assert perforce.probe_p4_local_path(root, resolved, "src/app.py/more") == "missing"
    for bad in ("", "../x", "/abs", "C:/x", "a/../b", "a\0b", "a\rb", "a\nb"):
        assert perforce.probe_p4_local_path(root, resolved, bad) == "blocked", repr(bad)
    assert perforce.probe_p4_local_path(root, resolved, "src/app.py", is_blocked=lambda p: p == "src") == "blocked"
    link_target = root / "src" / "link.py"
    real_lstat = os.lstat

    def fake_lstat(path, *args, **kwargs):
        if os.fspath(path) == os.fspath(link_target):
            return os.stat_result((stat.S_IFLNK | 0o777, 0, 0, 1, 0, 0, 0, 0, 0, 0))
        return real_lstat(path, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(perforce.os, "lstat", fake_lstat)
        assert perforce.probe_p4_local_path(root, resolved, "src/link.py") == "blocked"

    denied = root / "src" / "denied.py"

    def denied_lstat(path, *args, **kwargs):
        if os.fspath(path) == os.fspath(denied):
            raise PermissionError("denied")
        return real_lstat(path, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(perforce.os, "lstat", denied_lstat)
        with pytest.raises(PermissionError):
            perforce.probe_p4_local_path(root, resolved, "src/denied.py")


def test_r1_h1_consecutive_binary_notices_stay_separate(tmp_path, monkeypatch):
    root = _proj(tmp_path)
    _write(root, "a.dat", "a")
    _write(root, "b.dat", "b")
    rels = ["a.dat", "b.dat"]
    depot_map = {"//depot/a.dat": "a.dat", "//depot/b.dat": "b.dat"}

    star = "**** a.dat (binary)\n**** b.dat (binary)\n"
    res_star = perforce._split_p4_diff_detailed(star, rels, root)
    assert set(res_star.sections) == set(rels)
    assert res_star.sections["a.dat"][1] is True and res_star.sections["b.dat"][1] is True
    assert not res_star.unparsed and not res_star.ambiguous_paths

    plain = "Binary files a.dat and a.dat differ\nBinary files b.dat and b.dat differ\n"
    res_plain = perforce._split_p4_diff_detailed(plain, rels, root)
    assert set(res_plain.sections) == set(rels) and not res_plain.unparsed

    depot = (
        "Binary files //depot/a.dat#1 and a.dat differ\n"
        "Binary files //depot/b.dat#1 and b.dat differ\n"
    )
    res_depot = perforce._split_p4_diff_detailed(depot, rels, root, depot_to_rel=depot_map)
    assert set(res_depot.sections) == set(rels) and not res_depot.unparsed
    assert set(perforce._split_p4_diff(depot, rels, root, depot_to_rel=depot_map)) == set(rels)

    local_a = root / "a.dat"
    attached = f"==== {local_a} - {local_a} ====\nBinary files {local_a} and {local_a} differ\n"
    res_attach = perforce._split_p4_diff_detailed(attached, ["a.dat"], root)
    assert set(res_attach.sections) == {"a.dat"} and res_attach.sections["a.dat"][1] is True
    assert not res_attach.unparsed and not res_attach.duplicate_paths

    split_off = f"==== {local_a} - {local_a} ====\n**** b.dat (binary)\n"
    res_split = perforce._split_p4_diff_detailed(split_off, rels, root)
    assert set(res_split.sections) == {"b.dat"} and res_split.sections["b.dat"][1] is True

    def stub(cwd, args, *, stdin_text=None, timeout=10.0):
        return _cp(args, 0, star)

    monkeypatch.setattr(perforce, "_run_p4", stub)
    assert set(perforce.diff_p4_files(root, rels, raise_on_error=True)) == set(rels)


def test_r1_h6_where_and_fstat_timeouts_fail_closed(tmp_path, monkeypatch):
    root = _proj(tmp_path)
    opened_out = (
        "... depotFile //depot/src/app.py\n"
        "... clientFile //cli/src/app.py\n"
        "... action edit\n"
        "... haveRev 1\n"
    )

    def boom(cwd, args, *, stdin_text=None, timeout=10.0):
        raise subprocess.TimeoutExpired(cmd=["p4", *args], timeout=timeout)

    monkeypatch.setattr(perforce, "_run_p4", boom)
    assert perforce.resolve_p4_where_paths(root, ["//depot/src/app.py"]) == {}
    with pytest.raises(perforce.P4DiffParseError, match="p4 where failed") as where_timeout:
        perforce.resolve_p4_where_paths(root, ["//depot/src/app.py"], raise_on_error=True)
    assert isinstance(where_timeout.value.__cause__, subprocess.TimeoutExpired)
    assert perforce.inspect_p4_concrete_paths(root, ["src/app.py"]) == {}
    with pytest.raises(perforce.P4DiffParseError, match="p4 fstat failed") as fstat_timeout:
        perforce.inspect_p4_concrete_paths(root, ["src/app.py"], raise_on_error=True)
    assert isinstance(fstat_timeout.value.__cause__, subprocess.TimeoutExpired)

    def opened_then_where_fail(cwd, args, *, stdin_text=None, timeout=10.0):
        if "where" in args:
            raise subprocess.TimeoutExpired(cmd=["p4", *args], timeout=timeout)
        if "opened" in args:
            return _cp(args, 0, opened_out)
        return _cp(args, 1, "", "unhandled")

    monkeypatch.setattr(perforce, "_run_p4", opened_then_where_fail)
    entries, ok = perforce.list_p4_opened(root)
    assert entries == [] and ok is False

    def where_rc(cwd, args, *, stdin_text=None, timeout=10.0):
        if "where" in args:
            return _cp(args, 1, "", "where failed")
        if "opened" in args:
            return _cp(args, 0, opened_out)
        return _cp(args, 1, "", "unhandled")

    monkeypatch.setattr(perforce, "_run_p4", where_rc)
    assert perforce.resolve_p4_where_paths(root, ["//cli/src/app.py"]) == {}
    with pytest.raises(perforce.P4DiffParseError, match="p4 where failed"):
        perforce.resolve_p4_where_paths(root, ["//cli/src/app.py"], raise_on_error=True)
    assert perforce.list_p4_opened(root) == ([], False)

    local = str(root / "src" / "app.py")

    def where_ok(cwd, args, *, stdin_text=None, timeout=10.0):
        if "opened" in args:
            return _cp(args, 0, opened_out)
        if "where" in args:
            spec = (stdin_text or "").strip()
            return _cp(args, 0, f"... clientFile {spec}\n... path {local}\n")
        return _cp(args, 1, "", "unhandled")

    monkeypatch.setattr(perforce, "_run_p4", where_ok)
    mapped, mapped_ok = perforce.list_p4_opened(root)
    assert mapped_ok is True and mapped and mapped[0].rel_path == "src/app.py"

    def fstat_missing(cwd, args, *, stdin_text=None, timeout=10.0):
        stdout = f"... depotFile //depot/src/app.py\n... path {local}\n... haveRev 3\n"
        return _cp(args, 1, stdout, "src/missing.py - no such file(s).")

    monkeypatch.setattr(perforce, "_run_p4", fstat_missing)
    found = perforce.inspect_p4_concrete_paths(root, ["src/app.py"], raise_on_error=True)
    assert found["src/app.py"]["haveRev"] == "3"

    def fstat_outside(cwd, args, *, stdin_text=None, timeout=10.0):
        return _cp(args, 1, "", "Path 'src/app.py' is not under client's root 'x'.")

    monkeypatch.setattr(perforce, "_run_p4", fstat_outside)
    assert perforce.inspect_p4_concrete_paths(root, ["src/app.py"], raise_on_error=True) == {}

    def fstat_bad(cwd, args, *, stdin_text=None, timeout=10.0):
        return _cp(args, 1, "", "Connect to server failed")

    monkeypatch.setattr(perforce, "_run_p4", fstat_bad)
    assert perforce.inspect_p4_concrete_paths(root, ["src/app.py"]) == {}
    with pytest.raises(perforce.P4DiffParseError, match="p4 fstat failed") as fstat_err:
        perforce.inspect_p4_concrete_paths(root, ["src/app.py"], raise_on_error=True)
    assert fstat_err.value.__cause__ is None

    def missing_p4(cwd, args, *, stdin_text=None, timeout=10.0):
        raise FileNotFoundError("p4")

    monkeypatch.setattr(perforce, "_run_p4", missing_p4)
    with pytest.raises(perforce.P4DiffParseError, match="p4 where failed") as missing_where:
        perforce.resolve_p4_where_paths(root, ["//depot/src/app.py"], raise_on_error=True)
    assert isinstance(missing_where.value.__cause__, FileNotFoundError)
    with pytest.raises(perforce.P4DiffParseError, match="p4 fstat failed") as missing_fstat:
        perforce.inspect_p4_concrete_paths(root, ["src/app.py"], raise_on_error=True)
    assert isinstance(missing_fstat.value.__cause__, FileNotFoundError)


def test_r1_h7_depot_header_and_aux_mismatch_fail_closed(tmp_path):
    root = _proj(tmp_path)
    _write(root, "a.dat", "a\n")
    _write(root, "b.dat", "b\n")
    _write(root, "c.dat", "c\n")
    local_a = root / "a.dat"
    local_b = root / "b.dat"
    depot_map = {"//depot/a.dat": "a.dat"}

    agreed = "==== //depot/a.dat#1 - a.dat ====\n@@ -1 +1 @@\n-a\n+b\n"
    res_ok = perforce._split_p4_diff_detailed(
        agreed, ["a.dat", "b.dat"], root, depot_to_rel=depot_map
    )
    assert set(res_ok.sections) == {"a.dat"} and not res_ok.unparsed and not res_ok.ambiguous_paths

    crossed = "==== //depot/a.dat#1 - b.dat ====\n@@ -1 +1 @@\n-a\n+b\n"
    res_cross = perforce._split_p4_diff_detailed(
        crossed, ["a.dat", "b.dat"], root, depot_to_rel=depot_map
    )
    assert res_cross.sections == {}
    assert res_cross.ambiguous_paths == {"a.dat", "b.dat"}

    elsewhere = "==== //depot/a.dat#1 - c.dat ====\n@@ -1 +1 @@\n-a\n+b\n"
    res_else = perforce._split_p4_diff_detailed(elsewhere, ["a.dat"], root, depot_to_rel=depot_map)
    assert res_else.sections == {} and "c.dat" in res_else.unmatched_paths

    conflict_map = {"//depot/shared#1": "a.dat", "//depot/shared#9": "b.dat"}
    conflicted = "==== //depot/shared#1 - a.dat ====\n@@ -1 +1 @@\n-a\n+b\n"
    res_conflict = perforce._split_p4_diff_detailed(
        conflicted, ["a.dat", "b.dat"], root, depot_to_rel=conflict_map
    )
    assert res_conflict.sections == {}
    assert {"a.dat", "b.dat"} <= res_conflict.ambiguous_paths

    aux = (
        f"==== {local_a} - {local_a} ====\n"
        f"--- {local_b}\n"
        "+++ /dev/null\n"
        "@@ -1 +0,0 @@\n"
        "-b\n"
    )
    res_aux = perforce._split_p4_diff_detailed(aux, ["a.dat", "b.dat"], root)
    assert res_aux.sections == {} and res_aux.unparsed is True
    assert {"a.dat", "b.dat"} <= res_aux.ambiguous_paths

    placeholder = f"==== {local_a} - {local_a} ====\n--- a\n+++ b\n@@ -1 +1 @@\n-old\n+new\n"
    res_ph = perforce._split_p4_diff_detailed(placeholder, ["a.dat"], root)
    assert set(res_ph.sections) == {"a.dat"} and not res_ph.unparsed and not res_ph.ambiguous_paths


def test_r1_l1_huge_hunk_count_marks_unparsed(tmp_path):
    root = _proj(tmp_path)
    _write(root, "a.dat", "a\n")
    huge = "9" * 4301
    text = f"--- a.dat\n+++ a.dat\n@@ -1,{huge} +1,{huge} @@\n-a\n"
    detailed = perforce._split_p4_diff_detailed(text, ["a.dat"], root)
    assert detailed.unparsed is True and detailed.sections == {}
    assert perforce._split_p4_diff(text, ["a.dat"], root) == {}
    one_sided = f"--- a.dat\n+++ a.dat\n@@ -1,{huge} +1 @@\n-a\n"
    assert perforce._split_p4_diff_detailed(one_sided, ["a.dat"], root).unparsed is True
