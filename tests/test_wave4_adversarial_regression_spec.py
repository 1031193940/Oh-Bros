"""Wave 4 hardening contracts for temporary repositories and ledgers."""

import errno
import hashlib
import json
import os
import sys
import tomllib
from pathlib import Path

import pytest

import test_wave2b_integrator_mcp_spec as flow
import test_wave3_audit_cli_spec as audit_rows
from oh_bros import __version__, audit, hooks_cmd, mcp_server
from oh_bros.contracts import AcceptanceCriterion, TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.quality.verifier import verify_with_frozen_overlay
from oh_bros.setup_cmd import clean_safe_worktrees
from oh_bros.ui import service
from oh_bros.workspace import integrator, isolation
from oh_bros.workspace.project_contract import load_project_contract

repo = flow.repo
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def isolated_environment(tmp_path, monkeypatch):
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    monkeypatch.delenv("OH_BROS_SUBAGENT", raising=False)


def ledger_task(project, key, family, **brief):
    row, _ = flow.db().prepare_task(
        run_id=flow.RUN, request_id=key, project_root=str(project), agent_id=key, family=family,
        brief=TaskBrief(goal=key, **brief), model=None, effort=None,
    )
    return row["task_id"]


def complete(task_id, **observed):
    flow.query("UPDATE tasks SET state='succeeded', result_json=? WHERE task_id=?",
               (json.dumps({"observed": observed}), task_id))


def gate():
    ledger = flow.db()
    return integrator._evaluate_release_gate(ledger.get_run(flow.RUN), flow.area().parent, ledger)


@pytest.mark.parametrize(("paths", "malformed", "allowed"), [
    ([], False, True), (["a.py"], False, False), ([], True, False),
], ids=["whole-review", "sharded-review", "unreadable-brief"])
def test_ac4_1_release_review_scope(tmp_path, paths, malformed, allowed):
    writer = ledger_task(tmp_path, "writer", "openai", access="write", write_scope=["a.py", "b.py"])
    flow.query("UPDATE tasks SET integrated=1, state='accepted' WHERE task_id=?", (writer,))
    snapshot = flow.area() / "snapshot"
    snapshot.mkdir(parents=True)
    (flow.area() / "manifest.json").write_text('{"files":{}}', encoding="utf-8")
    flow.db().set_run_integration_info(flow.RUN, worktree=str(snapshot))
    current = gate()
    assert current["strict"] and current["state_id"] and current["spec_digest"]
    flow.db().record_integration_verification(
        flow.RUN, integration_state_id=current["state_id"], spec_digest=current["spec_digest"],
        passed=True, checks=[],
    )
    rid = ledger_task(tmp_path, "reader", "deepseek", role="verify_review", review_target="integration",
                      review_paths=paths, upstream_refs=["blind-integration-full.md"])
    complete(rid, review_target="integration", review_verdict="pass", family="deepseek",
             review_coverage_ok=True, integration_state_id=current["state_id"], spec_digest=current["spec_digest"])
    if malformed:
        flow.query("UPDATE tasks SET brief_json=? WHERE task_id=?", ("{", rid))
    assert gate()["review_ok"] is allowed


@pytest.mark.parametrize("contents", ["{", "[]"], ids=["malformed-json", "non-object"])
def test_ac4_1_corrupt_integration_manifest_blocks_freeze(tmp_path, contents):
    project, run_dir = tmp_path / "project", tmp_path / "run"
    project.mkdir()
    (project / "spec.py").write_bytes(b"assert True\n")
    snapshot = run_dir / "integration" / "snapshot"
    snapshot.mkdir(parents=True)
    (snapshot.parent / "manifest.json").write_text(contents, encoding="utf-8")
    with pytest.raises(ValueError):
        integrator._resolve_integration_freeze_dir(run_dir, project_root=project, int_wt=snapshot,
                                                  base_commit=None, frozen_paths=["spec.py"])


@pytest.mark.parametrize("cmd", [None, "", " \t", "different", flow.VERIFY])
def test_ac4_1_review_requires_matching_nonblank_command(tmp_path, cmd):
    tid = ledger_task(tmp_path, "writer", "openai", access="write", write_scope=["value.txt"],
                      acceptance_criteria=[flow.CHECK])
    complete(tid, checks=[{"id": flow.CHECK["id"], "cmd": cmd, "passed": True}])
    reason = mcp_server._check_review_target_verified(flow.RUN, tid, tmp_path, flow.db(), resolve_paths())
    assert (reason is None) == (cmd == flow.VERIFY)


def test_ac4_2_walk_error_cannot_yield_a_clean_scan(tmp_path, monkeypatch):
    child = tmp_path / "unreadable"
    child.mkdir()

    def walk(top, topdown=True, onerror=None, followlinks=False):
        yield str(top), [child.name], []
        if onerror is not None:
            onerror(PermissionError(errno.EACCES, "access denied", str(child)))

    monkeypatch.setattr(os, "walk", walk)
    try:
        violations = isolation.scan_reparse_points(tmp_path)
    except OSError:
        return
    assert violations, "An unreadable directory must block a clean scan"


def test_ac4_2_lstat_only_treats_absent_paths_as_missing(tmp_path, monkeypatch):
    source = tmp_path / "entry"
    assert not isolation.is_reparse_or_symlink(source)
    source.touch()
    original = os.lstat

    def lstat(path, *args, **kwargs):
        if Path(path) == source:
            raise PermissionError(errno.EACCES, "access denied", str(source))
        return original(path, *args, **kwargs)

    monkeypatch.setattr(os, "lstat", lstat)
    with pytest.raises(OSError):
        isolation.is_reparse_or_symlink(source)


def test_ac4_2_copy_propagates_single_file_permission_error(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    source = project / "a.py"
    source.touch()
    original = isolation.shutil.copy2

    def copy(src, dst, **kwargs):
        if Path(src) == source:
            raise PermissionError(errno.EACCES, "access denied", str(source))
        return original(src, dst, **kwargs)

    monkeypatch.setattr(isolation.shutil, "copy2", copy)
    with pytest.raises(PermissionError):
        isolation.copy_tree_without_links(project, tmp_path / "copy")


def test_ac4_2_diff_digest_requires_readable_touched_file(tmp_path, monkeypatch):
    source = tmp_path / "a.py"
    source.touch()
    original = Path.read_bytes

    def read(path):
        if path == source:
            raise PermissionError(errno.EACCES, "access denied", str(source))
        return original(path)

    monkeypatch.setattr(Path, "read_bytes", read)
    with pytest.raises(OSError):
        isolation.compute_workspace_diff_sha256(tmp_path, [source.name])


@pytest.mark.parametrize("stale_probe", [False, True], ids=["reuse", "concurrent-baseline-creation"])
def test_ac4_2_reused_snapshot_keeps_first_baseline(tmp_path, monkeypatch, stale_probe):
    project, work = tmp_path / "project", tmp_path / "worker"
    project.mkdir()
    work.mkdir()
    (work / "a.py").write_bytes(b"original")
    args = dict(project_root=project, reuse_dir=work, run_id="reuse", task_id="worker", disposable=False)
    first = isolation.prepare_isolated_workspace(attempt=1, **args)
    (work / "a.py").write_bytes(b"candidate")
    (work / "new.py").touch()
    if stale_probe:
        # Model the last absence checks just before a peer publishes the original baseline.
        # Directory creation and file copies still see the real, populated destination.
        def stale_once(probe):
            pending = True

            def check(path, *args, **kwargs):
                nonlocal pending
                if pending and Path(path) == first.baseline_dir:
                    pending = False
                    return False
                return probe(path, *args, **kwargs)

            return check

        monkeypatch.setattr(Path, "is_dir", stale_once(Path.is_dir))
        monkeypatch.setattr(os.path, "lexists", stale_once(os.path.lexists))
    second = isolation.prepare_isolated_workspace(attempt=2, **args)
    assert first.mode == second.mode == "dir_snapshot"
    assert first.baseline_hashes == second.baseline_hashes == {"a.py": hashlib.sha256(b"original").hexdigest()}
    assert (second.baseline_dir / "a.py").read_bytes() == b"original"


def test_ac4_2_clean_skips_linked_cache_ancestor(tmp_path, monkeypatch):
    target, alias = tmp_path / "target", tmp_path / "alias"
    marker = target / "cache" / "wt" / "oh-bros--t-0123456789" / "keep"
    marker.parent.mkdir(parents=True)
    marker.write_bytes(b"retain")
    if sys.platform == "win32":
        import _winapi
        _winapi.CreateJunction(str(target), str(alias))
    else:
        alias.symlink_to(target, target_is_directory=True)
    monkeypatch.delenv("OH_BROS_WORKTREE_ROOT", raising=False)
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(alias / "cache"))
    result = clean_safe_worktrees(resolve_paths())
    assert result["ok"] and not result["removed"] and result["skipped"]
    assert marker.read_bytes() == b"retain"


def test_ac4_3_multiroot_stop_requires_review_of_edited_workspace(tmp_path, monkeypatch):
    a, b = tmp_path / "A", tmp_path / "B"
    a.mkdir()
    b.mkdir()
    payload = {
        "conversationId": "multiroot",
        "workspacePaths": [str(a), str(b)],
        "lastUserInput": "/bros-orchestrate guardrail test",
    }
    monkeypatch.setattr(hooks_cmd, "_utc_now_iso", lambda: "2025-01-01T00:00:00+00:00")
    for name in ("one.py", "two.py"):
        edited = b / name
        edited.touch()
        hooks_cmd.handle_post_tool({**payload, "toolCall": {"name": "edit_file", "args": {"AbsolutePath": str(edited)}}})
    tid = ledger_task(a, "reviewer", "openai", role="verify_review", review_target="workspace_diff")
    complete(tid, review_target="workspace_diff", review_verdict="pass")
    flow.query("UPDATE tasks SET created_at=? WHERE task_id=?", ("2025-01-02T00:00:00+00:00", tid))
    session = resolve_paths().data_dir / "hook_sessions" / "multiroot.json"
    assert hooks_cmd._has_fresh_passing_external_review(
        resolve_paths().db_path, os.path.normcase(str(a.resolve())), "2025-01-01T00:00:00+00:00", "google",
    )
    stop = hooks_cmd.handle_stop(payload)
    state = json.loads(session.read_text("utf-8"))
    assert state["edit_workspaces"] == [os.path.normcase(str(b.resolve()))]
    assert stop["decision"] == "continue" and "workspace_diff" in stop["reason"]


@pytest.mark.parametrize(("cmd", "expected"), [
    ("sh -c 'echo ok # examples: claude | codex'", "ask"),
    ("sh -c 'claude # comment'", "deny"), ('echo "#notcomment" && codex', "deny"),
])
def test_ac4_3_shell_comments(cmd, expected):
    reply = hooks_cmd.handle_pre_tool({"toolCall": {"name": "run_command", "args": {"CommandLine": cmd}}})
    assert reply["decision"] == expected


def test_ac4_3_audit_preserves_valid_rows_and_uppercase_verdict(tmp_path):
    ledger = flow.db()
    with ledger._tx() as conn:
        audit_rows._insert_run(conn, "audit", tmp_path)
        for verdict in ("pass", "FAIL"):
            audit_rows._add_task(conn, "audit", verdict, "succeeded", 1, role="verify_review",
                                 access="read_only", review_verdict=verdict)
        audit_rows._add_task(conn, "audit", "write", "failed", 1, last_failure_sig="diff_budget_exceeded",
                             failure_signature="  ")
        audit_rows._add_task(conn, "audit", "broken", "succeeded", 1, role="explore", access="read_only")
        conn.execute("UPDATE tasks SET result_json='not-json' WHERE task_id='broken'")
    report = audit.compute_audit_report(ledger.db_path)
    assert report["ok"], report["error"]
    metrics = report["metrics"]
    assert (metrics["total_review_tasks"], metrics["review_rejection_rate"]) == (2, 0.5)
    assert (metrics["total_write_tasks"], metrics["budget_exceeded_rate"]) == (1, 1.0)


def test_ac4_3_invalid_repo_before_db_probe(tmp_path, monkeypatch):
    def invalid_repo(repo):
        raise ValueError("invalid repo")

    db = tmp_path / "present.sqlite"
    db.touch()
    original = Path.is_file

    def check(path):
        assert path != db, "The audit must validate the repository before probing the ledger"
        return original(path)

    monkeypatch.setattr(Path, "is_file", check)
    monkeypatch.setattr(audit, "normalize_project_root", invalid_repo)
    report = audit.compute_audit_report(db, repo=tmp_path)
    assert (report["ok"], report["db_exists"]) == (False, False)


def test_ac4_4_removed_snapshot_invalidates_cached_gate(repo):
    ledger, paths = flow.db(), resolve_paths()
    ledger.ensure_run(flow.RUN, str(repo))
    tree = flow.area() / "snapshot"
    tree.mkdir(parents=True)
    (tree.parent / "manifest.json").write_text('{"files":{}}', encoding="utf-8")
    ledger.set_run_integration_info(flow.RUN, worktree=str(tree))

    def cached():
        return service.build_snapshot(flow.RUN, paths=paths)["selected_run"]["release_gate"]

    assert cached()["state_id"] is not None
    tree.rmdir()
    live = service.apply_preview(flow.RUN, paths=paths)["release_gate"]
    assert live["state_id"] is None
    assert cached() == live


def test_ac4_5_post_review_merge_invalidates_review_for_same_spec(repo, tmp_path):
    flow.init_git(repo)
    flow.land(repo)
    flow.complete_review(repo, "reader")
    before = gate()
    assert before["review_ok"] and before["proof_ok"]
    tree, side = flow.tree(), tmp_path / "side"
    flow.git(tree, "worktree", "add", "-b", "after-review", str(side), "HEAD")
    (side / "later.txt").write_bytes(b"new work\n")
    flow.git(side, "add", "later.txt")
    flow.git(side, "commit", "-m", "Additional work")
    flow.git(tree, "merge", "--no-ff", "-m", "Merge additional work", "after-review")
    state_id, digest = flow.binding()
    assert state_id != before["state_id"] and digest == before["spec_digest"]
    verified = verify_with_frozen_overlay(work_dir=tree, project_root=repo, contract=load_project_contract(repo),
                                          checks=[AcceptanceCriterion(**flow.CHECK)])
    assert verified.all_passed
    flow.db().record_integration_verification(flow.RUN, integration_state_id=state_id, spec_digest=digest,
                                              passed=True, checks=[
                                                  dict(c.model_dump(mode="json"), verification_version=integrator.VERIFICATION_VERSION)
                                                  for c in verified.checks
                                              ])
    after = gate()
    assert after["proof_ok"] and not after["review_ok"]
    reply = flow.apply()
    flow.denied(reply, "release_gate_blocked")
    assert "missing_independent_review" in reply["reasons"] and not (repo / "later.txt").exists()


def test_ac4_5_untracked_source_counts_against_line_budget(repo):
    flow.init_git(repo)
    task = flow.ok(flow.prepare(repo, "budget", agent="native:self", write_scope=["new.py"], max_changed_lines=2,
                                acceptance_criteria=[dict(flow.CHECK, check=f"{flow.PY} probe.py ok")]))
    (Path(task["worktree_path"]) / "new.py").write_bytes(b"x = 1\ny = 2\nz = 3\n")
    tid = task["task_id"]
    assert flow.submit(tid)["state"] == "failed"
    obs = flow.observed(tid)
    assert "new.py" in obs["untracked_files"] and obs["budget_violations"]
    assert "diff_budget_exceeded" in obs["failure_signature"]


def test_ac4_5_prepare_rejects_shadowed_project_command(repo):
    flow.contract(repo, frozen_checks=[{"id": flow.CHECK["id"], "cmd": flow.VERIFY, "mode": "must_pass"}])
    shadow = dict(flow.CHECK, check=f"{flow.PY} probe.py ok", mode="must_pass")
    flow.denied(flow.prepare(repo, "shadow", acceptance_criteria=[shadow]), "project_check_id_conflict: spec-green")
    flow.ok(flow.prepare(repo, "matching", acceptance_criteria=[dict(flow.CHECK, mode="must_pass")]))


def test_ac4_5_red_to_green_rejects_baseline_collection_error(repo):
    flow.contract(repo, baseline_required=True)
    (repo / "check.py").write_text(
        "from pathlib import Path\nraise SystemExit(0 if Path('value.txt').read_bytes().strip() == b'green' else 2)\n",
        encoding="utf-8",
    )
    flow.init_git(repo)
    ac = dict(flow.CHECK, check=f"{flow.PY} check.py", mode="red_to_green")
    task = flow.ok(flow.prepare(repo, "false-red", agent="native:self", acceptance_criteria=[ac]))
    (Path(task["worktree_path"]) / "value.txt").write_bytes(b"green\n")
    tid = task["task_id"]
    assert flow.submit(tid)["state"] == "failed"
    check, = flow.observed(tid)["checks"]
    assert (check["baseline_exit_code"], check["exit_code"], check["passed"]) == (2, 0, False)


def test_ac4_5_snapshot_apply_requires_independent_review(repo):
    flow.land(repo)
    assert flow.db().get_run(flow.RUN)["base_commit"] is None and gate()["proof_ok"]
    blocked = flow.apply()
    flow.denied(blocked, "release_gate_blocked")
    assert "missing_independent_review" in blocked["reasons"]
    assert (repo / "value.txt").read_bytes() == b"red\n"
    flow.complete_review(repo, "reader")
    flow.ok(flow.apply())
    assert (repo / "value.txt").read_bytes() == b"green\n"


def test_ac4_5_release_versions_agree():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text("utf-8"))
    plugin = json.loads((ROOT / "src/oh_bros/assets/plugin/plugin.json").read_text("utf-8"))
    assert project["project"]["version"] == __version__ == plugin["version"] == "0.18.1"
