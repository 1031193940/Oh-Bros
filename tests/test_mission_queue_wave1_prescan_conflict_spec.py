"""Mission Queue Wave 1. Real Git trees, controlled P4 snapshots and SQLite CAS."""

from __future__ import annotations

import ast
import hashlib
import json
import subprocess
from pathlib import Path

import pytest

from oh_bros import queue
from oh_bros.queue import conflict, prescan
from oh_bros.queue.conflict import (
    WorkspaceConditions,
    baseline_includes_isolation,
    find_blockers,
    recheck_candidates,
    refresh_isolation_scopes,
    release_if_included,
    release_scope,
    scopes_conflict,
    unlock_blocker,
)
from oh_bros.queue.prescan import MeasurementError, measure_isolation_scopes, prescan_workspace_prompt
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, normalize_project_root

CODE = b"def first():\n    return 1\n\n\ndef second():\n    return 2\n"


def put(root, path, data):
    dest = root / path
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(data)


def git(root, *args, data=None):
    return subprocess.run(["git", *args], cwd=root, input=data, capture_output=True, check=True).stdout.strip().decode()


def revision(root, files, parent="", message="fixture"):
    """Populate a temporary repository with deterministic fast-import objects."""
    stream = [
        "commit refs/heads/main\ncommitter Fixture <fixture@example.invalid> 1700000000 +0000\n",
        f"data {len(message)}\n{message}\n",
    ]
    if parent:
        stream.append(f"from {parent}\n")
    payload = "".join(stream).encode()
    for name, data in files.items():
        put(root, name, data)
        payload += f"M 100644 inline {name}\ndata {len(data)}\n".encode() + data + b"\n"
    git(root, "fast-import", "--quiet", data=payload + b"\ndone\n")
    git(root, "read-tree", "HEAD")
    return git(root, "rev-parse", "HEAD")


def repo(root, files):
    root.mkdir(exist_ok=True)
    git(root, "init", "-q", "-b", "main")
    git(root, "config", "core.autocrlf", "false")
    return revision(root, files)


def snapshot(root, files):
    entries = []
    for name, data in files.items():
        put(root, name, data)
        put(root, ".baseline/" + name, data)
        entries.append(dict(relpath=name, depot_path="//depot/" + name, have_rev=1, sha256=hashlib.sha256(data).hexdigest()))
    raw = json.dumps({"client": "test", "files": entries}).encode()
    put(root, "base_manifest.json", raw)
    return hashlib.sha256(raw).hexdigest()


def spans(result, kind="symbol_span"):
    return [(s["relpath"], s["start_line"], s["end_line"]) for s in result.scopes if s["scope_kind"] == kind]


def keys(result, kind):
    return {s["symbol_key"] for s in result.scopes if s["scope_kind"] == kind}


def test_package_is_only_docstring_and_literals_and_registered_at_w():
    body = ast.parse(Path(queue.__file__).read_text(encoding="utf-8")).body
    assert isinstance(body[0], ast.Expr) and isinstance(ast.literal_eval(body[0].value), str)
    for stmt in body[1:]:
        assert isinstance(stmt, ast.Assign)
        ast.literal_eval(stmt.value)
    guards = Path(__file__).with_name("test_v08_p0_p1_arch_guards_spec.py")
    layers = next(n for n in ast.parse(guards.read_text(encoding="utf-8")).body
                  if isinstance(n, ast.Assign) and n.targets[0].id == "LAYERS")
    assert "queue" in ast.literal_eval(layers.value)["W"].split()


def test_git_index_includes_tests_qualified_reads_headers_and_subdir(tmp_path):
    api = b"import math\nLIMIT = 4\nclass Service:\n    def add(self, x):\n        return x + LIMIT\n"
    caller = b"from api import Service as S\ndef test_add():\n    assert S.add(None, 1)\n"
    base = repo(tmp_path, {"src/api.py": api, "tests/check.py": caller, "other/check.py": CODE})
    writer = prescan_workspace_prompt(tmp_path, "修改 src/api.py Service.add 参数")
    assert not writer.dirty and not writer.walk_truncated and writer.base_fingerprint == base
    assert spans(writer) == [("src/api.py", 4, 5)]
    assert keys(writer, "public_sig_write") == {"api.Service.add"}
    reader = prescan_workspace_prompt(tmp_path, "修复 check.py test_add", "tests")
    assert spans(reader) == [("tests/check.py", 2, 3)]
    assert "api.Service.add" in keys(reader, "public_sig_read")
    assert all(s["source"] == "estimated" for s in reader.scopes)
    for line, name in enumerate(("math", "LIMIT", "Service"), 1):
        assert spans(prescan_workspace_prompt(tmp_path, f"src/api.py {name}"), "module_header_span") == [
            ("src/api.py", line, line)
        ]
    put(tmp_path, "tests/untracked.py", b"def stray(): pass\n")
    unknown = prescan_workspace_prompt(tmp_path, "stray")
    assert unknown.dirty and unknown.reason and spans(unknown, "whole_repo")
    assert spans(prescan_workspace_prompt(tmp_path, "src/api.py unknown"), "whole_file")
    assert spans(prescan_workspace_prompt(tmp_path, "check.py unknown"), "whole_repo")


def test_snapshot_ts_and_text_and_no_isolatable_baseline(tmp_path):
    put(tmp_path, "lib.ts", b"export function sum(x: number) {\n return x + 1;\n}\n")
    put(tmp_path, "test.js", b"import { sum as add } from './lib';\nfunction probe() { return add(1); }\n")
    put(tmp_path, "guide.md", b"# Intro\ntext\n# Notes\nother\n")
    writer = prescan_workspace_prompt(tmp_path, "lib.ts sum signature", vcs="snapshot")
    assert writer.dirty and "baseline" in writer.reason and spans(writer) == [("lib.ts", 1, 3)]
    reader = prescan_workspace_prompt(tmp_path, "test.js probe", vcs="snapshot")
    assert "lib.sum" in keys(writer, "public_sig_write") & keys(reader, "public_sig_read")
    assert spans(prescan_workspace_prompt(tmp_path, "guide.md Notes", vcs="snapshot")) == [("guide.md", 3, 4)]


def test_5001st_tracked_file_is_caller(tmp_path):
    # Directly populate the Git index with the same empty blob for the padding entries.
    repo(tmp_path, {"api.py": CODE})
    oid = git(tmp_path, "hash-object", "-w", "--stdin", data=b"")
    entries = "".join(f"100644 {oid}\tpad/{i:04}.txt\n" for i in reversed(range(4999)))
    git(tmp_path, "update-index", "--index-info", data=entries.encode())
    exact = prescan_workspace_prompt(tmp_path, "api.py first signature")
    assert not exact.walk_truncated and keys(exact, "public_sig_write") == {"api.first"}
    put(tmp_path, "tests/zz.py", b"from api import first\nfirst()\n")
    git(tmp_path, "add", "tests/zz.py")
    over = prescan_workspace_prompt(tmp_path, "api.py first signature")
    assert over.walk_truncated and spans(over, "whole_repo") and over.reason
    assert spans(prescan_workspace_prompt(tmp_path, "api.py first")) == [("api.py", 1, 2)]


def test_p4_have_sorted_mapping_and_failure_closed(tmp_path, monkeypatch):
    put(tmp_path, "tests/a.py", CODE)
    put(tmp_path, "api.py", CODE)
    put(tmp_path, "not-mapped.py", b"def stray(): pass\n")
    rows = [
        f"... depotFile //d/{p}\n... haveRev 5\n... path {tmp_path / p}\n\n"
        for p in ("tests/a.py", "api.py")
    ]

    def run(root, args, **kwargs):
        return subprocess.CompletedProcess(args, 0, "".join(rows) if "have" in args else "", "")

    monkeypatch.setattr(prescan.perforce, "_run_p4", run)
    monkeypatch.setattr(prescan.perforce, "list_p4_opened", lambda root: ([], True))
    first = prescan_workspace_prompt(tmp_path, "tests/a.py first", vcs="p4")
    assert spans(first) == [("tests/a.py", 1, 2)] and not first.dirty
    rows.reverse()
    other = prescan_workspace_prompt(tmp_path, "stray", vcs="p4")
    assert first.base_fingerprint == other.base_fingerprint and spans(other, "whole_repo")
    rows.clear()
    failed = prescan_workspace_prompt(tmp_path, "api.py first", vcs="p4")
    assert failed.dirty and failed.reason and spans(failed, "whole_repo")


def span(start, end, path="api.py", kind="symbol_span", key=""):
    return dict(scope_kind=kind, relpath=path, symbol_key=key, start_line=start, end_line=end, source="estimated")


def test_symmetric_conflict_matrix_and_cross_baseline():
    a, b = span(20, 39), span(80, 93)
    header = span(18, 20, kind="module_header_span")
    read = span(None, None, "test.py", "public_sig_read", "api.add")
    write = span(None, None, "api.py", "public_sig_write", "api.add")
    whole = span(None, None, kind="whole_file")
    assert scopes_conflict(a, b, same_baseline=False)
    for left, right, expected in [
        (a, b, False), (a, span(39, 40), True), (a, header, True), (b, header, False), (header, header, True),
        (a, span(20, 39, "else.py"), False), (write, read, True), (write, {**write, "relpath": "b.py"}, True),
        (read, read, False), (write, {**read, "symbol_key": "other.add"}, False),
        (whole, write, True), (whole, read, False), (whole, a, True), (whole, header, True),
        (whole, {**read, "relpath": "api.py"}, True), (read, {"scope_kind": "whole_repo"}, True),
    ]:
        assert scopes_conflict(left, right) is expected
        assert scopes_conflict(right, left) is expected


def test_git_real_diff_from_original_oid_all_layers(tmp_path):
    base = repo(tmp_path, {
        "api.py": CODE, "stage.txt": b"a\nb\nc\nd\n", "gone.txt": b"1\n2\n", "old.txt": b"rename\n",
        "bin.dat": b"\0a", "head.py": b"import os\nLIMIT = 2\n",
    })
    empty = measure_isolation_scopes(tmp_path, base)
    assert empty.empty_diff and empty.scopes == []
    revision(tmp_path, {"api.py": CODE.replace(b"first()", b"first(x)")}, base)
    put(tmp_path, "stage.txt", b"a\nd\n")
    git(tmp_path, "add", "stage.txt")
    put(tmp_path, "head.py", b"import os\nLIMIT = 3\n")
    put(tmp_path, "bin.dat", b"\0changed")
    (tmp_path / "gone.txt").unlink()
    (tmp_path / "old.txt").rename(tmp_path / "new.txt")
    put(tmp_path, "tests/new.py", b"from api import first\nfirst(1)\n")
    diff = measure_isolation_scopes(tmp_path, base)
    assert not diff.empty_diff and all(s["source"] == "measured" for s in diff.scopes)
    assert {("api.py", 1, 1), ("stage.txt", 2, 3), ("gone.txt", 1, 2)} <= set(spans(diff))
    assert spans(diff, "module_header_span") == [("head.py", 2, 2), ("tests/new.py", 1, 1)]
    assert {"bin.dat", "old.txt", "new.txt", "gone.txt", "tests/new.py"} <= {s[0] for s in spans(diff, "whole_file")}
    assert keys(diff, "public_sig_write") == {"api.first"}
    assert "api.first" in keys(diff, "public_sig_read")
    for bad in ("", "0" * 40, "HEAD"):
        with pytest.raises(MeasurementError):
            measure_isolation_scopes(tmp_path, bad)


@pytest.mark.parametrize("backend", ["git", "p4"])
def test_insertion_anchor_and_measured_caller_dependency(tmp_path, backend):
    old = b"from api import first as f\ndef consumer():\n    value = f()\n    return value\n"
    base = (repo if backend == "git" else snapshot)(tmp_path, {"use.py": old})
    put(tmp_path, "use.py", old.replace(b"    return", b"    value += 1\n    return"))
    measured = measure_isolation_scopes(tmp_path, base)
    assert spans(measured) == [("use.py", 3, 3)]
    assert keys(measured, "public_sig_read") >= {"api.first"}
    assert not keys(measured, "public_sig_write")


def test_p4_originals_metadata_and_main_content_inclusion(tmp_path):
    isolated, main = tmp_path / "iso", tmp_path / "main"
    base = snapshot(isolated, {"api.py": CODE, "gone.txt": b"removed\n"})
    assert measure_isolation_scopes(isolated, base).empty_diff
    edited = CODE.replace(b"first()", b"first(x)")
    put(isolated, "api.py", edited)
    put(isolated, "new.txt", b"added\n")
    (isolated / "gone.txt").unlink()
    result = measure_isolation_scopes(isolated, base)
    assert keys(result, "public_sig_write") == {"api.first"}
    assert {s["relpath"] for s in result.scopes} == {"api.py", "new.txt", "gone.txt"}
    put(main, "api.py", edited)
    assert not baseline_includes_isolation(main, isolated, base)
    put(main, "new.txt", b"added\n")
    put(main, "gone.txt", b"removed\n")
    assert not baseline_includes_isolation(main, isolated, base)
    (main / "gone.txt").unlink()
    assert baseline_includes_isolation(main, isolated, base)
    put(main, "api.py", CODE)
    assert not baseline_includes_isolation(main, isolated, base)
    put(isolated, ".baseline/api.py", b"invalid")
    with pytest.raises(MeasurementError):
        measure_isolation_scopes(isolated, base)
    (isolated / "base_manifest.json").unlink()
    with pytest.raises(MeasurementError):
        measure_isolation_scopes(isolated, base)


def test_adjacent_headers_are_separate_and_ambiguous_change_expands(tmp_path):
    old = b"import os\nLIMIT = 2\nclass Box:\n    def run(self): pass\nclass Other:\n    def run(self): pass\n"
    base = snapshot(tmp_path, {"module.py": old})

    def scan(prompt):
        return prescan_workspace_prompt(tmp_path, prompt, vcs="snapshot")

    assert spans(scan("module.py imports"), "module_header_span") == [("module.py", 1, 1)]
    assert spans(scan("module.py run"), "whole_file")
    assert spans(scan("module.py run signature"), "whole_repo")
    assert spans(scan("module.py Box.run and all callers"), "whole_repo")
    assert spans(scan("module.py Box.run and missing.py"), "whole_repo")
    put(tmp_path, "module.py", old.replace(b"import os\nLIMIT = 2\nclass Box:", b"import sys\nLIMIT = 3\nclass Box(dict):"))
    diff = measure_isolation_scopes(tmp_path, base)
    assert spans(diff, "module_header_span") == [("module.py", i, i) for i in (1, 2, 3)]
    assert keys(diff, "public_sig_write") == {"module.Box"}


@pytest.mark.parametrize("bad", [b"{", b"[]", b"{}", b'{"files":[null]}', b'{"files":[]}'])
def test_invalid_or_incomplete_manifest_never_becomes_empty(tmp_path, bad):
    snapshot(tmp_path, {"a.py": CODE})
    put(tmp_path, "base_manifest.json", bad)
    with pytest.raises(MeasurementError):
        measure_isolation_scopes(tmp_path)


@pytest.fixture
def db(tmp_path):
    return Ledger(tmp_path / "queue.sqlite")


def card(db, name, scopes, *, root="project", base="same", state="queued", reason="", **fields):
    if state == "handed_off":
        fields["outcome"] = "review"
    if state == "running":
        fields.update(dispatch_gen=1, dispatch_token="dt-" + name, dispatch_phase="active", conversation_id=name)
    item = db.create_queue_item(
        item_id=name, norm_project_root=normalize_project_root(root), project_root=str(root), prompt=name,
        sort_key=1, state="deferred" if reason else state, defer_reason=reason, base_fingerprint=base, **fields,
    )
    db.replace_queue_item_scopes(name, scopes)
    return item


def test_active_only_same_root_and_stale_cas(db):
    a, b = span(20, 39), span(80, 93)
    card(db, "work", [a], state="running")
    card(db, "held", [a], state="handed_off")
    card(db, "released", [a], state="handed_off", scope_released=1)
    card(db, "other", [a], state="running", root="other")
    card(db, "deleted", [a], state="deleted")
    card(db, "queued", [a])
    card(db, "deferred", [a], reason="manual_hold")
    card(db, "B", [a], reason="waiting_conflict")
    card(db, "C", [b])
    card(db, "different", [b], base="other")
    assert find_blockers(db, "B") == find_blockers(db, "different") == ["held", "work"]
    assert find_blockers(db, "C") == []
    updated = unlock_blocker(db, "B", "work", expected_revision=0)
    assert updated["revision"] == 1 and updated["defer_reason"] == "waiting_conflict"
    with pytest.raises(ConflictError):
        unlock_blocker(db, "B", "held", expected_revision=0)
    again = unlock_blocker(db, "B", "work", expected_revision=1)
    assert json.loads(again["ignored_blockers_json"]) == ["work"]
    assert find_blockers(db, "B") == ["held"]
    with pytest.raises(ConflictError):
        release_scope(db, "work", expected_revision=0)
    with pytest.raises(ConflictError):
        release_scope(db, "held", expected_revision=1)


@pytest.mark.parametrize("auto", [False, True])
def test_unlock_b_only_then_global_release_after_full_inclusion(db, tmp_path, auto):
    main, isolated = tmp_path / "main", tmp_path / "iso"
    base = repo(main, {"api.py": CODE})
    assert repo(isolated, {"api.py": CODE}) == base
    first, second = span(1, 2), span(5, 6)
    a = card(db, "A", [first, second], root=main, base=base, state="handed_off", isolation_path=isolated)
    card(db, "B", [first], reason="waiting_conflict", root=main, base=base)
    c = card(db, "C", [second], reason="waiting_conflict", root=main, base=base)
    hold = card(db, "H", [first], reason="manual_hold", root=main, base=base)
    b = unlock_blocker(db, "B", "A", expected_revision=0)
    assert b["state"] == "queued" and b["revision"] == 1 and json.loads(b["ignored_blockers_json"]) == ["A"]
    assert db.get_queue_item("A") == a and db.get_queue_item("C") == c
    assert not release_if_included(db, "A", expected_revision=0)
    if auto:
        changed = {"api.py": CODE.replace(b"1", b"3").replace(b"2", b"4")}
        tip = revision(isolated, changed, base)
        assert not release_if_included(db, "A", expected_revision=0)
        assert revision(main, changed, base) == tip
        put(isolated, "residual.txt", b"not included")
        assert not release_if_included(db, "A", expected_revision=0)
        (isolated / "residual.txt").unlink()
        assert release_if_included(db, "A", expected_revision=0)
    else:
        release_scope(db, "A", expected_revision=0)
    assert db.get_queue_item("A")["scope_released"] == 1
    assert db.get_queue_item("H") == hold and db.get_queue_item("B") == b
    assert db.get_queue_item("C")["state"] == "queued"


def test_patch_equivalence_must_cover_every_commit(tmp_path):
    main, isolated = tmp_path / "main", tmp_path / "iso"

    def share_objects():
        pack = subprocess.run(["git", "pack-objects", "--all", "--stdout"], cwd=main, capture_output=True, check=True)
        git(isolated, "unpack-objects", data=pack.stdout)

    base = repo(main, {"api.py": CODE})
    repo(isolated, {"api.py": CODE})
    one, two = {"a.txt": b"one\n"}, {"b.txt": b"two\n"}
    tip = revision(isolated, one, base)
    revision(isolated, two, tip)
    other = revision(main, one, base, "cherry-one")
    share_objects()
    assert not baseline_includes_isolation(main, isolated, base)
    revision(main, two, other, "cherry-two")
    share_objects()
    assert baseline_includes_isolation(main, isolated, base)


def test_unlock_does_not_bypass_other_gates_or_reason_priority(db):
    block = [span(1, 2)]
    card(db, "A", block, state="handed_off")
    card(db, "B", block, reason="waiting_conflict")
    card(db, "C", block, reason="waiting_conflict")
    card(db, "H", block, reason="manual_hold")
    card(db, "L", block, reason="waiting_conflict", edit_lock_until="2999-01-01T00:00:00.000Z")
    for name in ("H", "L"):
        with pytest.raises(ConflictError):
            unlock_blocker(db, name, "A", expected_revision=0)
    db.update_queue_global_config(paused=1)
    with pytest.raises(ConflictError):
        unlock_blocker(db, "B", "A", expected_revision=0)
    db.update_queue_global_config(paused=0)
    root = normalize_project_root("project")
    db.upsert_queue_workspace_policy(root, "project", paused=1)
    with pytest.raises(ConflictError):
        unlock_blocker(db, "B", "A", expected_revision=0)
    db.upsert_queue_workspace_policy(root, "project", paused=0)
    gates = WorkspaceConditions(binding_available=False, dirty=True)
    b = unlock_blocker(db, "B", "A", expected_revision=0, conditions=gates)
    assert b["defer_reason"] == "missing_project_binding"
    release_scope(db, "A", expected_revision=0, conditions=gates)
    assert db.get_queue_item("C")["defer_reason"] == "missing_project_binding"
    recheck_candidates(db, root, conditions=WorkspaceConditions(binding_available=True, dirty=True))
    assert db.get_queue_item("B")["defer_reason"] == "waiting_dirty_workspace"
    recheck_candidates(db, root, conditions=WorkspaceConditions(binding_available=True, dirty=False))
    assert db.get_queue_item("B")["state"] == "queued" and db.get_queue_item("H")["defer_reason"] == "manual_hold"
    assert db.get_queue_item("L")["revision"] == 0


@pytest.mark.parametrize("backend", ["git", "p4"])
def test_atomic_handoff_narrows_then_refresh_expands_and_failure_retains(db, tmp_path, backend, monkeypatch):
    root = tmp_path / "iso"
    base = (repo if backend == "git" else snapshot)(root, {"api.py": CODE})
    card(db, "A", [span(1, 6)], state="running", base=base, isolation_path=root)
    card(db, "B", [span(1, 2)], reason="waiting_conflict", base=base)
    card(db, "C", [span(5, 6)], reason="waiting_conflict", base=base)
    put(root, "api.py", CODE.replace(b"1", b"3"))
    measured = refresh_isolation_scopes(db, "A", expected_revision=0, outcome="review")
    assert spans(measured) == [("api.py", 2, 2)]
    assert db.get_queue_item("A")["state"] == "handed_off"
    assert db.get_queue_item("B")["defer_reason"] == "waiting_conflict"
    assert db.get_queue_item("C")["state"] == "queued"
    put(root, "api.py", CODE.replace(b"1", b"3").replace(b"2", b"4"))
    refresh_isolation_scopes(db, "A", expected_revision=1)
    assert db.get_queue_item("C")["defer_reason"] == "waiting_conflict"
    before = db.list_queue_item_scopes("A")
    assert all(s["source"] == "measured" for s in before)
    if backend == "git":
        def fail(*args):
            raise subprocess.CalledProcessError(128, "git diff")

        monkeypatch.setattr(prescan, "_git", fail)
    else:
        (root / ".baseline/api.py").unlink()
    with pytest.raises(MeasurementError):
        refresh_isolation_scopes(db, "A", expected_revision=2)
    assert db.list_queue_item_scopes("A") == before and db.get_queue_item("A")["revision"] == 2


def test_empty_interruption_and_recheck_rollback(db, tmp_path, monkeypatch):
    root = tmp_path / "iso"
    base = snapshot(root, {"api.py": CODE})
    item = card(db, "A", [span(1, 6)], state="running", base=base, isolation_path=root)
    card(db, "B", [span(1, 2)], reason="waiting_conflict", base=base)
    with monkeypatch.context() as patch:
        def fail(*args):
            raise RuntimeError("recheck failure")

        patch.setattr(conflict._Recheck, "candidates", fail)
        with pytest.raises(RuntimeError, match="recheck failure"):
            refresh_isolation_scopes(db, "A", expected_revision=0, outcome="interrupted")
    assert db.get_queue_item("A") == item and db.list_queue_item_scopes("A")
    assert refresh_isolation_scopes(db, "A", expected_revision=0, outcome="interrupted").empty_diff
    assert db.get_queue_item("A")["scope_released"] == 1 and db.list_queue_item_scopes("A") == []
    assert db.get_queue_item("B")["state"] == "queued"


def test_stale_measurement_cannot_overwrite_newer_release(db, tmp_path, monkeypatch):
    root = tmp_path / "iso"
    base = snapshot(root, {"api.py": CODE})
    card(db, "A", [span(1, 6)], state="handed_off", base=base, isolation_path=root)
    before = db.list_queue_item_scopes("A")

    def measure(*args):
        result = measure_isolation_scopes(*args)
        release_scope(db, "A", expected_revision=0)
        return result

    monkeypatch.setattr(conflict, "measure_isolation_scopes", measure)
    with pytest.raises(ConflictError):
        refresh_isolation_scopes(db, "A", expected_revision=0)
    assert db.get_queue_item("A")["scope_released"] and db.list_queue_item_scopes("A") == before
