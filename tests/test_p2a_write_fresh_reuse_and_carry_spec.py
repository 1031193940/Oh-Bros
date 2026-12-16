"""Write resumes must retain verified edits. Patch handoffs are single-use."""

import hashlib
import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from subprocess import CompletedProcess
from unittest.mock import patch

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import runner, task_ops
from oh_bros.contracts import (
    ClaimedReport, ContextBudgetConfig, FailureKind, ObservedReport, TaskBrief, TaskExecutionResult, TaskState,
)
from oh_bros.quality import handoff

isolated = phase1.isolated
lab = phase1.lab
worker = phase1.worker


@pytest.mark.parametrize(("evidence", "reason"), [
    ({"test_tampering_detected": True}, "tampering_recorded"),
    ({"failure_detail": runner._HOST_TAMPERING_DETAIL + "changed"}, "tampering_recorded"),
    ({"reparse_violations": ["link"]}, "reparse_violations_recorded"),
    ({"scope_violations": ["other"]}, "scope_violations_recorded"),
    ({"head_moved": True}, "head_moved_recorded"),
    ({"overlay_errors": ["error"]}, "overlay_unrestored"),
    ({"unrestored_artifacts": ["tests"]}, "overlay_unrestored"),
])
def test_takeover_recorded_faults(tmp_path, evidence, reason):
    assert runner._verify_write_fresh_reuse_takeover(
        str(tmp_path), is_read_only=False, prev_observed=evidence,
        paths=runner.resolve_paths(), task_row={"worktree_path": str(tmp_path)},
    ) == (False, reason)


def test_takeover_identity_and_selfcheck(tmp_path):
    paths = runner.resolve_paths()

    def verify(raw, read_only=False):
        return runner._verify_write_fresh_reuse_takeover(
            raw, is_read_only=read_only, prev_observed={}, paths=paths, task_row={"worktree_path": str(tmp_path)},
        )

    assert verify(None, True) == (False, "read_only_task")
    assert verify(" ") == (False, "worktree_missing")
    assert verify(str(tmp_path / "absent")) == (False, "worktree_missing")
    other = tmp_path / "other"
    other.mkdir()
    assert verify(str(other)) == (False, "worktree_binding_mismatch")
    with patch.object(runner, "is_reparse_or_symlink", return_value=True):
        assert verify(str(tmp_path)) == (False, "worktree_symlink_rejected")
        assert runner._write_context_summary(tmp_path, {}) is None
    guard = runner._acquire_runner_selfcheck_guard(tmp_path, paths=paths)
    assert guard is not None
    try:
        assert verify(str(tmp_path)) == (False, "selfcheck_active")
    finally:
        runner._release_runner_selfcheck_guard(tmp_path, guard, paths=paths)
    assert verify(str(tmp_path)) == (True, "")


def test_workspace_binding_is_read_only():
    outputs = ["abcd\n", " M file\0", "line\r\n"]
    with patch.object(runner, "_run_git", side_effect=[CompletedProcess([], 0, text) for text in outputs]) as git:
        binding = runner._compute_workspace_binding(Path("."), ws_mode="git_worktree")
        assert [call.args[1] for call in git.call_args_list] == [
            ["rev-parse", "HEAD"], ["status", "--porcelain=v1", "-z"], ["diff", "HEAD"],
        ]
    assert binding["head"] == "abcd"
    assert binding["diff_sha256"] == hashlib.sha256(b"abcd\0 M file\0\0line\r\n").hexdigest()
    with patch.object(runner, "_run_git", side_effect=OSError):
        assert not runner._compute_workspace_binding(Path("."), ws_mode="git_worktree")["diff_sha256"]


@pytest.mark.parametrize("precomputed", [False, True])
def test_discard_only_owned_patch_and_binding(tmp_path, precomputed):
    cpath = phase1.put(tmp_path, "carry.patch", "carry bytes")
    handoff.write_carry_patch_binding(cpath, task_id="writer", attempt=1)
    doc = phase1.put(tmp_path, "handoff.md", "handoff")
    task_ops._discard_handoff(handoff.RerouteHandoff(doc, "summary", str(cpath)), cpath if precomputed else None)
    assert not doc.exists()
    assert cpath.exists() == handoff.carry_patch_meta_path(cpath).exists() == precomputed


def _resume_writer(lab, tmp_path, monkeypatch, *, intent=False, fault=""):
    cfg = ContextBudgetConfig(mode="enforce")
    cfg.worker.allow_write_fresh_reuse = True
    monkeypatch.setattr(runner, "load_context_budget_config", lambda paths: cfg)
    task_id = phase1.task(
        lab, "writer", access="write", write_scope=["core.py"], session_mode="resume", resume_session_id="prior",
        frozen_paths=["core.py"] if fault == "frozen" else [],
    )
    pool = runner.WorktreePool(lab.db, lab.paths)
    pool.max_pool = 1
    worktree, _ = pool.acquire(
        repo_root=lab.repo, base_commit=lab.head, target_dir=tmp_path / "writer",
        task_id="other" if fault == "owner" else task_id, lease_mode="task",
    )
    (worktree / "core.py").write_text("answer = 42\n", encoding="utf-8")
    if fault == "scope":
        (worktree / "outside.py").write_text("unexpected", encoding="utf-8")
    previous = {"context": {"pressure_state": "normal" if intent else "high", "confidence": "reported_window"}}
    if fault == "recorded":
        previous["scope_violations"] = ["outside.py"]
    retained = str(tmp_path / "absent") if fault == "missing" else str(worktree)
    if fault == "empty":
        retained = None
    with closing(sqlite3.connect(lab.db.db_path)) as connection, connection:
        connection.execute(
            "UPDATE tasks SET result_json=?, worktree_path=?, attempt=1 WHERE task_id=?",
            (json.dumps({"observed": previous}), retained, task_id),
        )
    if intent:
        lab.db.append_intent_amendment(
            "phase1", run_dir=lab.paths.runs_dir / "phase1", source="user_explicit",
            action="add", text="Keep the existing edits",
        )
    return task_id, worktree


@pytest.mark.parametrize("intent", [False, True])
def test_write_fresh_epoch_preserves_dirty_workspace(lab, worker, tmp_path, monkeypatch, intent):
    task_id, worktree = _resume_writer(lab, tmp_path, monkeypatch, intent=intent)
    expected = runner._compute_workspace_binding(worktree, ws_mode="git_worktree")
    adapter = runner.get_adapter("codex", paths=lab.paths)
    with patch.object(type(adapter), "build_invocation", wraps=adapter.build_invocation) as invocation:
        result = runner.execute_task(task_id, paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert invocation.call_args.kwargs["resume_session_id"] is None
    context = result.observed.context
    assert context.workspace_reused and context.epoch_id == 1 and context.prompt_mode == "fresh_epoch"
    assert context.epoch_reason == ("intent_revision_changed" if intent else "context_pressure_high")
    assert Path(result.observed.cwd) == worktree
    assert (worktree / "core.py").read_text() == "answer = 42\n"
    _, prompt, attempt_dir = worker.turns[0]
    assert "Epoch Card" in prompt and "Workspace contains uncommitted edits" in prompt
    assert "## Resume Delta" not in prompt and f"workspace_binding=head:{lab.head}" in prompt
    assert expected["diff_sha256"][:16] in prompt
    summary = attempt_dir / "context_summary.json"
    assert Path(context.summary_ref) == summary
    assert json.loads(summary.read_text(encoding="utf-8"))["workspace_binding"] == expected


@pytest.mark.parametrize(("fault", "reason"), [
    ("missing", "worktree_missing"), ("empty", "worktree_missing"), ("active", "selfcheck_active"),
    ("recorded", "scope_violations_recorded"),
    ("owner", "workspace_not_reused"), ("scope", "workspace_observation_failed"),
    ("frozen", "workspace_observation_failed"), ("head", "workspace_observation_failed"),
    ("reparse", "workspace_observation_failed"),
])
def test_block_write_takeover_before_invocation(lab, worker, tmp_path, monkeypatch, fault, reason):
    task_id, worktree = _resume_writer(lab, tmp_path, monkeypatch, fault=fault)
    if fault == "active":
        monkeypatch.setattr(runner, "_is_selfcheck_worktree_active", lambda *args, **kwargs: True)
    if fault in ("head", "reparse"):
        observation = runner.WorkspaceObservation()
        observation.head_moved = fault == "head"
        observation.reparse_violations = ["link"] if fault == "reparse" else []
        monkeypatch.setattr(runner, "observe_workspace_changes", lambda *args, **kwargs: observation)
    result = runner.execute_task(task_id, paths=lab.paths)
    assert not worker.turns and result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.CANCELLED
    assert result.observed.context.requires_context_decision
    assert result.observed.context.epoch_reason == f"write_fresh_reuse_blocked:{reason}"
    assert (worktree / "core.py").read_text() == "answer = 42\n"


def _bound_patch(lab, tmp_path):
    cpath = tmp_path / "carry.patch"
    task_id = phase1.task(
        lab, "carry", access="write", write_scope=["core.py"], handoff_mode="carry_diff", carry_patch_path=str(cpath),
    )
    source = lab.repo / "core.py"
    original = source.read_bytes()
    try:
        source.write_text("answer = 42\n", encoding="utf-8")
        cpath.write_bytes(runner._run_git(lab.repo, ["diff", "HEAD"]).stdout.encode())
    finally:
        source.write_bytes(original)
    handoff.write_carry_patch_binding(cpath, task_id=task_id, attempt=0, author_families=["historical"])
    return task_id, cpath


@pytest.mark.parametrize("resume", [False, True])
def test_single_use_or_continue_existing_edits(lab, worker, tmp_path, resume):
    task_id, cpath = _bound_patch(lab, tmp_path)
    first = runner.execute_task(task_id, paths=lab.paths)
    assert first.state == TaskState.SUCCEEDED, first.observed.failure_detail
    assert "historical" in first.observed.author_families
    marker = handoff.carry_patch_consumed_path(cpath)
    assert json.loads(marker.read_text())["consumed_attempt"] == 1
    source = Path(first.observed.cwd) / "core.py"
    assert source.read_text() == "answer = 42\n"
    brief = TaskBrief.model_validate_json(lab.db.get_task(task_id)["brief_json"])
    if resume:
        brief.session_mode = "resume"
        brief.resume_session_id = "fixture-session"
    with closing(sqlite3.connect(lab.db.db_path)) as connection, connection:
        connection.execute("UPDATE tasks SET state='prepared', brief_json=? WHERE task_id=?",
                           (brief.model_dump_json(), task_id))
    second = runner.execute_task(task_id, paths=lab.paths)
    if resume:
        assert second.state == TaskState.SUCCEEDED, second.observed.failure_detail
        assert second.observed.cwd == first.observed.cwd and "historical" in second.observed.author_families
    else:
        assert second.state == TaskState.FAILED and len(worker.turns) == 1
        assert second.observed.failure_kind == FailureKind.PERMISSION_BLOCKED
        assert "carry_patch_already_consumed" in second.observed.failure_detail
    assert source.read_text() == "answer = 42\n"


@pytest.mark.parametrize(("fault", "reason"), [
    ("tamper", "carry_patch_hash_mismatch"), ("race", "carry_patch_hash_mismatch"),
    ("link", "carry_patch_symlink_rejected"), ("marker", "carry_patch_consume_failed"),
])
def test_reject_patch_before_spawn(lab, worker, tmp_path, monkeypatch, fault, reason):
    task_id, cpath = _bound_patch(lab, tmp_path)
    if fault == "tamper":
        cpath.write_bytes(b"changed")
    elif fault == "race":
        monkeypatch.setattr(runner, "_read_patch_bytes_nofollow", lambda path: b"changed")
    elif fault == "marker":
        def reject_marker(*args, **kwargs):
            raise OSError("unwritable")
        monkeypatch.setattr(runner, "mark_carry_patch_consumed", reject_marker)
    else:
        original = runner.is_reparse_or_symlink
        monkeypatch.setattr(runner, "is_reparse_or_symlink", lambda path: path == cpath or original(path))
    result = runner.execute_task(task_id, paths=lab.paths)
    assert not worker.turns and result.state == TaskState.FAILED
    assert result.observed.failure_kind == FailureKind.PERMISSION_BLOCKED
    assert reason in result.observed.failure_detail


@pytest.mark.parametrize("mode", ["unbound", "bound", "consumed", "linked", "tampered"])
def test_reroute_precomputed_patch(lab, tmp_path, monkeypatch, mode):
    task_id = phase1.task(lab, "prior", access="write", write_scope=["core.py"])
    args = dict(task_id=task_id, bucket_key="codex:default", pid=os.getpid())
    lab.db.enqueue_task_wait(**args)
    attempt, slot = lab.db.try_claim_queued_attempt(**args)
    failed = TaskExecutionResult(
        run_id="phase1", task_id=task_id, attempt=attempt, state=TaskState.FAILED,
        claimed=ClaimedReport(status="failed"),
        observed=ObservedReport(agent_id="codex", family="codex", cwd=str(lab.repo), exit_code=1, duration_s=1),
    )
    assert lab.db.commit_attempt_result(result=failed, slot_id=slot)
    cpath = phase1.put(tmp_path, "precomputed.patch", "verified bytes")
    if mode != "unbound":
        meta = handoff.write_carry_patch_binding(cpath, task_id=task_id, attempt=attempt, author_families=["prior"])
        if mode == "consumed":
            assert handoff.mark_carry_patch_consumed(
                cpath, task_id=task_id, attempt=attempt, patch_sha256=meta["patch_sha256"],
            )
        elif mode == "linked":
            original = task_ops._is_link
            monkeypatch.setattr(task_ops, "_is_link", lambda path: path == cpath or original(path))
        elif mode == "tampered":
            cpath.write_bytes(b"tampered")
    monkeypatch.setattr(task_ops, "_prepare_reroute_carry_patch", lambda *args, **kwargs: cpath)
    receipt = json.loads(task_ops.decide_task_operation(
        "phase1", task_id, lab.db.get_task(task_id)["revision"], "reroute",
        handoff_mode="carry_diff", reroute_agent="codex", paths=lab.paths,
    ))
    assert receipt["ok"], receipt
    brief = TaskBrief.model_validate_json(lab.db.get_task(task_id)["brief_json"])
    assert cpath.is_file()
    if mode in ("bound", "unbound"):
        assert brief.handoff_mode == "carry_diff" and brief.carry_patch_path == str(cpath)
        assert handoff.carry_patch_meta_path(cpath).is_file()
        assert brief.carried_author_families == (["codex", "prior"] if mode == "bound" else ["codex"])
    else:
        assert brief.handoff_mode == "clean_base" and not brief.carry_patch_path and not brief.carried_author_families
