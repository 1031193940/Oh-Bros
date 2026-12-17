"""M4 Wave 2: Perforce diff producer wiring (native diffs, literal paths, fail-closed IO)."""

from __future__ import annotations

import subprocess
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality import blind_review
from oh_bros.quality.blind_review import (
    _p4_concrete_paths,
    _p4_edit_section,
    _p4_rel_ok,
    _workspace_diff_p4,
    build_blind_review_pack,
    compute_live_workspace_diff_sha256,
    compute_patch_diff_sha256,
)
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import perforce
from oh_bros.workspace.perforce import P4DiffParseError, P4WorkspaceInfo


def _write(root: Path, rel: str, text: str) -> Path:
    path = root.joinpath(*rel.split("/"))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _project(tmp_path: Path, name: str) -> Path:
    root = tmp_path / name
    _write(root, ".oh-bros.yaml", "version: 1\nhydration:\n  mode: none\n")
    _write(root, "src/app.py", "VALUE = 2\n")
    return root


class FakeP4:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.fstat: dict[str, dict[str, str]] = {}
        self.sections: dict[str, str] = {}
        self.calls: list[tuple[tuple[str, ...], str | None]] = []

    def __call__(
        self,
        cwd: Path,
        args: list[str],
        *,
        stdin_text: str | None = None,
        timeout: float = 10.0,
    ) -> subprocess.CompletedProcess[str]:
        self.calls.append((tuple(args), stdin_text))
        if "set" in args:
            return subprocess.CompletedProcess(args, 0, "P4PORT=perforce:1666\n", "")
        if "info" in args:
            return subprocess.CompletedProcess(
                args, 0,
                f"... clientName cli\n... clientRoot {self.root}\n... serverAddress p4:1666\n",
                "",
            )
        if "opened" in args:
            return subprocess.CompletedProcess(args, 0, "", "")
        if "where" in args or "fstat" in args:
            recs: list[str] = []
            for spec in (stdin_text or "").splitlines():
                rel = spec.strip().removeprefix("./")
                rec = self.fstat.get(rel)
                if not rec:
                    continue
                lines: list[str] = []
                for key in ("depotFile", "clientFile", "path", "haveRev"):
                    if rec.get(key):
                        lines.append(f"... {key} {rec[key]}")
                recs.append("\n".join(lines) + "\n")
            return subprocess.CompletedProcess(args, 0, "".join(recs), "")
        if "diff" in args:
            requested: list[str] = []
            for line in (stdin_text or "").splitlines():
                spec = line.strip()
                if spec.startswith("./"):
                    spec = spec[2:]
                if spec:
                    requested.append(perforce.unescape_p4_path(spec))
            return subprocess.CompletedProcess(
                args, 0, "".join(self.sections.get(rel, "") for rel in requested), ""
            )
        return subprocess.CompletedProcess(args, 0, "", "")


def _install(monkeypatch: pytest.MonkeyPatch, root: Path) -> FakeP4:
    fake = FakeP4(root)
    monkeypatch.setattr(perforce, "_run_p4", fake)
    monkeypatch.setattr(blind_review, "detect_git_repo", lambda *_: (False, None, None))
    monkeypatch.setattr(
        blind_review, "detect_p4_workspace", lambda *_a, **_k: P4WorkspaceInfo(True, root, "cli")
    )
    monkeypatch.setattr(blind_review, "print_p4_revision_bytes", lambda *_a, **_k: (None, False))
    return fake


def _ledger(root: Path, run_id: str) -> tuple[Ledger, Any]:
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    ledger.ensure_run(run_id, str(root))
    return ledger, paths


def _native(rel: str, old: str = "VALUE = 1", new: str = "VALUE = 2") -> str:
    return (
        f"--- //depot/{rel}#1\n+++ //depot/{rel}#2\n@@ -1 +1 @@\n"
        f"-{old}\n+{new}\n"
    )


def test_workspace_diff_p4_native_diff_pack_and_live_hash(tmp_path, monkeypatch):
    root = _project(tmp_path, "native")
    fake = _install(monkeypatch, root)
    fake.fstat["src/app.py"] = {
        "depotFile": "//depot/src/app.py",
        "haveRev": "2",
        "path": str(root / "src" / "app.py"),
    }
    fake.sections["src/app.py"] = _native("src/app.py")
    info = P4WorkspaceInfo(True, root, "cli")
    text, names = _workspace_diff_p4(root, ["src/app.py"], info=info)
    assert names == {"src/app.py"}
    assert "+VALUE = 2" in text
    assert "diff --git a/src/app.py b/src/app.py" in text

    run_id = "r-p4-m4-native"
    ledger, paths = _ledger(root, run_id)
    pack = build_blind_review_pack(
        run_id, target="workspace_diff", ledger=ledger, paths=paths,
        review_paths=["src/app.py"], include_context_pack=False,
    )
    body = pack.pack_path.read_text(encoding="utf-8")
    diff_block = body.split("## Observed Diff", 1)[1]
    assert "(empty diff)" not in diff_block and "+VALUE = 2" in diff_block
    assert len(pack.diff_sha256) == 64
    int(pack.diff_sha256, 16)
    live = compute_live_workspace_diff_sha256(
        root, run_dir=paths.runs_dir / run_id, review_paths=["src/app.py"]
    )
    assert live == pack.diff_sha256


def test_workspace_diff_p4_bracket_path_literal_and_glob_and_unsafe(tmp_path, monkeypatch):
    root = _project(tmp_path, "bracket")
    _write(root, "src/data[1].py", "VALUE = 2\n")
    _write(root, "src/foo...bar.py", "BAD = 1\n")
    fake = _install(monkeypatch, root)
    fake.fstat["src/data[1].py"] = {
        "depotFile": "//depot/src/data[1].py",
        "haveRev": "1",
        "path": str(root / "src" / "data[1].py"),
    }
    fake.sections["src/data[1].py"] = _native("src/data[1].py")
    info = P4WorkspaceInfo(True, root, "cli")
    assert _p4_concrete_paths(
        ["src/*.py", "src/data[1].py", "src/foo...bar.py", "*", "?"]
    ) == ["src/data[1].py", "src/foo...bar.py"]
    assert _p4_rel_ok("src/data[1].py", ["src/data[1].py"])
    assert _workspace_diff_p4(root, ["src/*.py"], info=info) == ("", set())

    run_id = "r-p4-m4-bracket"
    ledger, paths = _ledger(root, run_id)
    pack = build_blind_review_pack(
        run_id, target="workspace_diff", ledger=ledger, paths=paths,
        review_paths=["src/data[1].py"], include_context_pack=False,
    )
    body = pack.pack_path.read_text(encoding="utf-8")
    assert pack.target_diff_files == ["src/data[1].py"]
    assert "diff --git a/src/data[1].py b/src/data[1].py" in body
    assert "+VALUE = 2" in body.split("## Observed Diff", 1)[1]
    live = compute_live_workspace_diff_sha256(
        root, run_dir=paths.runs_dir / run_id, review_paths=["src/data[1].py"]
    )
    assert live == pack.diff_sha256

    with pytest.raises(P4DiffParseError):
        _workspace_diff_p4(root, ["src/foo...bar.py"], info=info)
    assert compute_live_workspace_diff_sha256(
        root, review_paths=["src/foo...bar.py"]
    ) is None


def test_p4_edit_section_single_pass_crlf_and_distinct_bare_cr():
    lf = "--- a/src/app.py\n+++ b/src/app.py\n@@ -1 +1 @@\n-old\n+new\n"
    crlf = "--- a/src/app.py\n+++ b/src/app.py\n@@ -1 +1 @@\n-old\r\n+new\r\n"
    bare = "--- a/src/app.py\n+++ b/src/app.py\n@@ -1 +1 @@\n-old\r\r\n+new\r\n"
    sec_lf = _p4_edit_section("src/app.py", lf, is_binary=False)
    sec_crlf = _p4_edit_section("src/app.py", crlf, is_binary=False)
    sec_bare = _p4_edit_section("src/app.py", bare, is_binary=False)
    assert sec_crlf == sec_lf
    assert "\r" not in sec_crlf
    assert sec_bare != sec_crlf
    assert "-old\r" in sec_bare
    assert compute_patch_diff_sha256(sec_bare, ["src/app.py"]) != compute_patch_diff_sha256(
        sec_crlf, ["src/app.py"]
    )


def test_p4_missing_delete_permission_unreadable_and_blocked(tmp_path, monkeypatch):
    root = _project(tmp_path, "io")
    fake = _install(monkeypatch, root)
    info = P4WorkspaceInfo(True, root, "cli")
    monkeypatch.setattr(blind_review, "print_p4_revision_bytes", lambda *_a, **_k: (b"gone\n", False))
    fake.fstat["src/gone.py"] = {
        "depotFile": "//depot/src/gone.py",
        "haveRev": "1",
        "path": str(root / "src" / "gone.py"),
    }
    text, names = _workspace_diff_p4(root, ["src/gone.py"], info=info)
    assert names == {"src/gone.py"}
    assert "deleted file mode" in text

    _write(root, "src/denied.py", "DENIED = 1\n")
    fake.fstat["src/denied.py"] = {
        "depotFile": "//depot/src/denied.py",
        "haveRev": "1",
        "path": str(root / "src" / "denied.py"),
    }
    real_probe = blind_review.probe_p4_local_path

    def denied_probe(project_root, project_resolved, rel, *, is_blocked=None):
        if rel == "src/denied.py":
            raise PermissionError("denied")
        return real_probe(project_root, project_resolved, rel, is_blocked=is_blocked)

    monkeypatch.setattr(blind_review, "probe_p4_local_path", denied_probe)
    with pytest.raises(PermissionError):
        _workspace_diff_p4(root, ["src/denied.py"], info=info)
    assert compute_live_workspace_diff_sha256(root, review_paths=["src/denied.py"]) is None
    monkeypatch.setattr(blind_review, "probe_p4_local_path", real_probe)

    _write(root, "src/unreadable.py", "UNREADABLE = 1\n")
    fake.fstat["src/unreadable.py"] = {
        "depotFile": "//depot/src/unreadable.py",
        "haveRev": "1",
        "path": str(root / "src" / "unreadable.py"),
    }
    real_open = blind_review._open_file_fd_safe

    @contextmanager
    def none_open(root_arg, resolved_arg, rel):
        if rel == "src/unreadable.py":
            yield None
            return
        with real_open(root_arg, resolved_arg, rel) as fd:
            yield fd

    monkeypatch.setattr(blind_review, "_open_file_fd_safe", none_open)
    with pytest.raises(OSError, match="unreadable regular p4 file"):
        _workspace_diff_p4(root, ["src/unreadable.py"], info=info)
    text_unreadable, names_unreadable = "", set()
    try:
        text_unreadable, names_unreadable = _workspace_diff_p4(
            root, ["src/unreadable.py"], info=info
        )
    except OSError:
        pass
    assert "deleted file mode" not in text_unreadable and "src/unreadable.py" not in names_unreadable
    monkeypatch.setattr(blind_review, "_open_file_fd_safe", real_open)

    _write(root, "src/link.py", "LINK = 1\n")
    fake.fstat["src/link.py"] = {
        "depotFile": "//depot/src/link.py",
        "haveRev": "1",
        "path": str(root / "src" / "link.py"),
    }

    def blocked_probe(project_root, project_resolved, rel, *, is_blocked=None):
        if rel == "src/link.py":
            return "blocked"
        return real_probe(project_root, project_resolved, rel, is_blocked=is_blocked)

    monkeypatch.setattr(blind_review, "probe_p4_local_path", blocked_probe)
    text_blocked, names_blocked = _workspace_diff_p4(root, ["src/link.py"], info=info)
    assert names_blocked == set()
    assert "deleted file mode" not in text_blocked


def test_workspace_diff_p4_fail_closed_opened_fstat_and_where(tmp_path, monkeypatch):
    root = _project(tmp_path, "failclosed")
    fake = _install(monkeypatch, root)
    info = P4WorkspaceInfo(True, root, "cli")

    def opened_fail(cwd, args, *, stdin_text=None, timeout=10.0):
        if "opened" in args:
            return subprocess.CompletedProcess(args, 1, "", "opened failed")
        return fake(cwd, args, stdin_text=stdin_text, timeout=timeout)

    monkeypatch.setattr(perforce, "_run_p4", opened_fail)
    with pytest.raises(subprocess.SubprocessError, match="p4 opened failed"):
        _workspace_diff_p4(root, ["src/app.py"], info=info)

    def fstat_fail(cwd, args, *, stdin_text=None, timeout=10.0):
        if "fstat" in args:
            return subprocess.CompletedProcess(args, 1, "", "fstat failed")
        return fake(cwd, args, stdin_text=stdin_text, timeout=timeout)

    monkeypatch.setattr(perforce, "_run_p4", fstat_fail)
    with pytest.raises(P4DiffParseError, match="p4 fstat failed"):
        _workspace_diff_p4(root, ["src/app.py"], info=info)

    entry = perforce.P4OpenedEntry(
        "//depot/src/old.py", "//cli/src/old.py", "move/delete", "1", "default", "text",
        "//depot/src/new.py",
    )
    entry.rel_path = "src/old.py"

    def where_fail(cwd, args, *, stdin_text=None, timeout=10.0):
        if "where" in args:
            return subprocess.CompletedProcess(args, 1, "", "where failed")
        return fake(cwd, args, stdin_text=stdin_text, timeout=timeout)

    monkeypatch.setattr(blind_review, "list_p4_opened", lambda *_a, **_k: ([entry], True))
    monkeypatch.setattr(perforce, "_run_p4", where_fail)
    with pytest.raises(P4DiffParseError, match="p4 where failed"):
        _workspace_diff_p4(root, None, info=info)


def test_p4_non_utf8_edit_digest_changes_diff_sha256(tmp_path, monkeypatch):
    root = _project(tmp_path, "nonutf8")
    fake = _install(monkeypatch, root)
    rel = "src/app.py"
    fake.fstat[rel] = {
        "depotFile": "//depot/src/app.py",
        "haveRev": "2",
        "path": str(root / "src" / "app.py"),
    }
    fake.sections[rel] = (
        "--- //depot/src/app.py#1\n+++ //depot/src/app.py#2\n@@ -1 +1 @@\n-\ufffd\n+\ufffd\n"
    )
    info = P4WorkspaceInfo(True, root, "cli")
    (root / "src" / "app.py").write_bytes(b"\x80")
    text_a, names_a = _workspace_diff_p4(root, [rel], info=info)
    (root / "src" / "app.py").write_bytes(b"\x81")
    text_b, names_b = _workspace_diff_p4(root, [rel], info=info)
    assert names_a == names_b == {rel}
    assert "\\ content-sha256 " in text_a and "\\ content-sha256 " in text_b
    assert text_a != text_b
    assert compute_patch_diff_sha256(text_a, [rel]) != compute_patch_diff_sha256(text_b, [rel])
