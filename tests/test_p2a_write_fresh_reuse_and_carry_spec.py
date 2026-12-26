"""Write resumes must retain verified edits. Patch handoffs are single-use."""

import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import native_verify, runner, task_ops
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
            raw, is_read_only=read_only, prev_observed={"cwd": str(tmp_path)}, paths=paths,
            task_row={"worktree_path": raw},
        )

    assert verify(None, True) == (False, "read_only_task")
    assert verify(" ") == (False, "worktree_missing")
    assert verify(str(tmp_path / "absent")) == (False, "worktree_missing")
    other = tmp_path / "other"
    other.mkdir()
    assert verify(str(other)) == (False, "worktree_cwd_mismatch")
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


def test_workspace_binding_is_read_only(tmp_path):
    status = b"R  new\0?? old\0 C copy\0?? source\0?? nested/raw\0"
    raw = phase1.put(tmp_path, "nested/raw", "start")

    def binding(diff=b"\xff"):
        with patch.object(runner.snapshot_evidence, "_git", side_effect=[b"abcd\n", status, diff]) as git:
            result = runner._compute_workspace_binding(tmp_path, ws_mode="git_worktree")
            assert [call.args[1:] for call in git.call_args_list] == [
                ("rev-parse", "HEAD"), ("status", "--porcelain=v1", "-z", "--untracked-files=all"),
                ("diff", "--binary", "HEAD"),
            ]
            assert result["head"] == ("abcd" if result["diff_sha256"] else "")
            return result["diff_sha256"]

    raw.write_bytes(b"a" * 65536 + b"\xff")
    original = binding()
    assert original and original == binding() and original != binding(b"\xfe")
    raw.write_bytes(b"a" * 65536 + b"\xfe")
    assert original != binding()
    raw.unlink()
    assert not binding()
    with patch.object(runner, "is_reparse_or_symlink", return_value=True):
        assert binding() and binding() != original
    with patch.object(runner.snapshot_evidence, "_git", side_effect=OSError):
        assert not runner._compute_workspace_binding(Path("."), ws_mode="git_worktree")["diff_sha256"]


@pytest.mark.parametrize("precomputed", [False, True])
def test_discard_only_owned_patch_and_binding(tmp_path, precomputed):
    cpath = phase1.put(tmp_path, "carry.patch", "carry bytes")
    handoff.write_carry_patch_binding(cpath, task_id="writer", attempt=1)
    doc = phase1.put(tmp_path, "handoff.md", "handoff")
    task_ops._discard_handoff(handoff.RerouteHandoff(doc, "summary", str(cpath)), cpath if precomputed else None)
    assert not doc.exists()
    assert cpath.exists() == handoff.carry_patch_meta_path(cpath).exists() == precomputed


def _resume_writer(
    lab, tmp_path, monkeypatch, *, intent=False, fault="", opt_in=True, session_id="prior", epoch=0,
    checkpoint_digest=False,
):
    cfg = ContextBudgetConfig(mode="enforce")
    cfg.worker.allow_write_fresh_reuse = opt_in
    monkeypatch.setattr(runner, "load_context_budget_config", lambda paths: cfg)
    task_id = phase1.task(
        lab, "writer", access="write", write_scope=["core.py"], session_mode="resume", resume_session_id=session_id,
        frozen_paths=["core.py"] if fault == "frozen" else [],
    )
    pool = runner.WorktreePool(lab.db, lab.paths)
    pool.max_pool = 0 if fault in ("outside", "cwd", "shared", "dedicated", "ancestor") else 1
    root = tmp_path if fault == "outside" else runner.resolve_worktree_root(lab.repo, paths=lab.paths)
    worktree, _ = pool.acquire(
        repo_root=lab.repo, base_commit=lab.head, target_dir=root / "writer",
        task_id="other" if fault == "owner" else task_id, lease_mode="task",
    )
    (worktree / "core.py").write_text("answer = 42\n", encoding="utf-8")
    if fault == "scope":
        (worktree / "outside.py").write_text("unexpected", encoding="utf-8")
    previous = {"context": {"pressure_state": "normal" if intent else "high", "confidence": "reported_window",
                            "epoch_id": epoch}}
    previous["cwd"] = str(lab.repo if fault == "cwd" else worktree)
    if checkpoint_digest:
        previous["diff_sha256"] = runner.compute_workspace_diff_sha256(worktree, ["core.py"])
    if fault == "shared":
        other = phase1.task(lab, "other", access="write", write_scope=["other.py"])
        lab.db.set_task_paths(other, worktree_path=str(worktree))
    if fault == "ancestor":
        original = handoff._is_link
        monkeypatch.setattr(handoff, "_is_link", lambda path: path == root or original(path))
    if fault == "host":
        previous["failure_detail"] = runner._HOST_TAMPERING_DETAIL + "git:config"
    if fault == "tampering":
        previous["test_tampering_detected"] = True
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


@pytest.mark.parametrize(("variant", "reason"), [
    ("pressure", "context_pressure_high"), ("intent", "intent_revision_changed"), ("dedicated", "context_pressure_high"),
    ("missing_sid", "resume_unavailable"), ("unsupported", "resume_unavailable"),
])
def test_write_fresh_epoch_preserves_dirty_workspace(lab, worker, tmp_path, monkeypatch, variant, reason):
    phase1.put(lab.paths.config_dir, "preferences.yaml", "perf_rollout:\n  context_epoch_enforce: false\n")
    task_id, worktree = _resume_writer(
        lab, tmp_path, monkeypatch, intent=variant == "intent", opt_in=variant != "unsupported", fault=variant,
        session_id=None if variant == "missing_sid" else "prior",
    )
    if variant == "unsupported":
        monkeypatch.setattr(runner, "_adapter_supports_resume", lambda *args: False)
    expected = runner._compute_workspace_binding(worktree, ws_mode="git_worktree")
    adapter = runner.get_adapter("codex", paths=lab.paths)
    with patch.object(type(adapter), "build_invocation", wraps=adapter.build_invocation) as invocation:
        result = runner.execute_task(task_id, paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert invocation.call_args.kwargs["resume_session_id"] is None
    context = result.observed.context
    assert context.workspace_reused and context.epoch_id == 1 and context.prompt_mode == "fresh_epoch"
    assert context.epoch_reason == reason
    assert Path(result.observed.cwd) == worktree
    assert (worktree / "core.py").read_text() == "answer = 42\n"
    _, prompt, attempt_dir = worker.turns[0]
    assert "Epoch Card" in prompt and "Workspace contains uncommitted edits" in prompt
    assert "## Resume Delta" not in prompt and f"workspace_binding=head:{lab.head}" in prompt
    assert expected["diff_sha256"][:16] in prompt
    summary = attempt_dir / "context_summary.json"
    assert Path(context.summary_ref) == summary
    assert json.loads(summary.read_text(encoding="utf-8"))["workspace_binding"] == expected


@pytest.mark.parametrize("reason", ["resume_unavailable", "intent_revision_changed", "context_pressure_high"])
def test_write_takeover_fuse_preserves_dirty_workspace(lab, worker, tmp_path, monkeypatch, reason):
    limit = ContextBudgetConfig().worker.max_epochs_per_task
    intent = reason == "intent_revision_changed"
    task_id, worktree = _resume_writer(
        lab, tmp_path, monkeypatch, intent=intent, epoch=limit,
        session_id=None if reason == "resume_unavailable" else "prior",
    )
    result = runner.execute_task(task_id, paths=lab.paths)
    assert result.state == TaskState.NEEDS_DECISION and not worker.turns
    context = result.observed.context
    assert context.epoch_id == limit and context.epoch_reason == "epoch_fuse_exhausted"
    assert context.requires_context_decision and context.pressure_state == ("normal" if intent else "high")
    assert (worktree / "core.py").read_text() == "answer = 42\n"


def test_host_quarantine_precedes_unavailable_resume(lab, worker, tmp_path, monkeypatch):
    task_id, worktree = _resume_writer(lab, tmp_path, monkeypatch, fault="host", opt_in=False)
    with patch.object(runner, "get_adapter", side_effect=KeyError("unregistered")) as lookup:
        result = runner.execute_task(task_id, paths=lab.paths)
    lookup.assert_not_called()
    assert not worker.turns and result.state == TaskState.FAILED
    assert result.observed.failure_kind == FailureKind.PERMISSION_BLOCKED
    assert result.observed.failure_detail == runner._HOST_TAMPERING_DETAIL + "git:config"
    assert result.observed.cwd == str(worktree)


@pytest.mark.parametrize("error", [FileNotFoundError("readonly_view.json"), KeyError("version"),
                                   ValueError("broken JSON"), TypeError("wrong type")])
def test_invalid_readonly_view_after_worker(lab, worker, tmp_path, error):
    task_id = phase1.task(lab, "inspect", role="explore")
    workspace = runner.PreparedWorkspace

    def verify(**kwargs):
        if worker.turns:
            raise error

    with (
        patch.object(runner, "PreparedWorkspace", lambda **kw: workspace(readonly_manifest=tmp_path / "view", **kw)),
        patch.object(runner, "verify_readonly_integration_view", verify),
    ):
        result = runner.execute_task(task_id, paths=lab.paths)
    assert worker.turns and result.state == TaskState.FAILED
    assert result.observed.failure_kind == FailureKind.CRASH
    assert result.observed.failure_detail == f"Read-only integration view invalid: {error}"


@pytest.mark.parametrize("unavailable", [False, True])
@pytest.mark.parametrize(("fault", "reason"), [
    ("missing", "worktree_missing"), ("empty", "worktree_missing"), ("active", "selfcheck_active"),
    ("recorded", "scope_violations_recorded"),
    ("tampering", "tampering_recorded"), ("outside", "worktree_outside_root"),
    ("cwd", "worktree_cwd_mismatch"), ("shared", "worktree_owned_by_other_task"),
    ("ancestor", "worktree_symlink_rejected"),
    ("owner", "workspace_not_reused"), ("scope", "workspace_observation_failed"),
    ("frozen", "workspace_observation_failed"), ("head", "workspace_observation_failed"),
    ("reparse", "workspace_observation_failed"),
])
def test_block_write_takeover_before_invocation(lab, worker, tmp_path, monkeypatch, fault, reason, unavailable):
    task_id, worktree = _resume_writer(
        lab, tmp_path, monkeypatch, fault=fault, opt_in=not unavailable or fault in ("missing", "empty"),
    )
    if unavailable:
        monkeypatch.setattr(runner, "_adapter_supports_resume", lambda *args: False)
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


def test_summary_link_aborts_before_spawn(lab, worker, tmp_path, monkeypatch):
    task_id, _ = _resume_writer(lab, tmp_path, monkeypatch, opt_in=False, session_id=None, checkpoint_digest=True)
    summary = lab.paths.runs_dir / "phase1" / "tasks" / task_id / "a2" / "context_summary.json"
    summary.parent.mkdir(parents=True, exist_ok=True)
    target = phase1.put(tmp_path, "target", "unchanged")
    try:
        summary.symlink_to(target)
    except (OSError, NotImplementedError):
        original = runner.is_reparse_or_symlink
        monkeypatch.setattr(runner, "is_reparse_or_symlink", lambda path: path == summary or original(path))
    result = runner.execute_task(task_id, paths=lab.paths)
    assert not worker.turns and result.state == TaskState.INTERRUPTED
    assert result.observed.context.epoch_reason == "context_summary_write_failed"
    assert result.observed.context.requires_context_decision and target.read_text() == "unchanged"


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


def test_epoch_fuse_precedes_carry_claim(lab, worker, tmp_path, monkeypatch):
    task_id, cpath = _bound_patch(lab, tmp_path)
    cfg = ContextBudgetConfig(mode="enforce")
    monkeypatch.setattr(runner, "load_context_budget_config", lambda paths: cfg)
    previous = {"observed": {"context": {"epoch_id": cfg.worker.max_epochs_per_task}}}
    with closing(sqlite3.connect(lab.db.db_path)) as connection, connection:
        connection.execute("UPDATE tasks SET result_json=? WHERE task_id=?", (json.dumps(previous), task_id))
    lab.db.append_intent_amendment(
        "phase1", run_dir=lab.paths.runs_dir / "phase1", source="user_explicit", action="add", text="Review carry",
    )
    result = _retry_carry(lab, task_id)
    assert not worker.turns and result.state == TaskState.NEEDS_DECISION
    assert result.observed.context.epoch_reason == "epoch_fuse_exhausted"
    assert not handoff.carry_patch_consumed_path(cpath).exists()


def test_reuse_skips_only_absent_patch_and_marker(tmp_path, monkeypatch):
    cpath = tmp_path / "missing.patch"
    marker = handoff.carry_patch_consumed_path(cpath)

    def check():
        return runner._check_reused_carry_patch(cpath, task_id="t", worktree=tmp_path, boundary=tmp_path)

    assert check() == ([], "")
    with monkeypatch.context() as scoped:
        scoped.setattr(handoff, "_is_link", lambda path: path == handoff.carry_patch_meta_path(cpath))
        assert check() == ([], "carry_patch_meta_symlink_rejected")
    for link in (cpath, marker):
        with monkeypatch.context() as scoped:
            scoped.setattr(handoff, "_is_link", lambda path, target=link: path == target)
            assert check() == ([], "carry_patch_symlink_rejected")
    marker.write_bytes(b"{}")
    assert check() == ([], "carry_patch_consumed_corrupt")


def _retry_carry(lab, task_id, resume=True):
    brief = TaskBrief.model_validate_json(lab.db.get_task(task_id)["brief_json"])
    if resume:
        brief.session_mode = "resume"
        brief.resume_session_id = "fixture-session"
    with closing(sqlite3.connect(lab.db.db_path)) as connection, connection:
        connection.execute("UPDATE tasks SET state='prepared', brief_json=? WHERE task_id=?",
                           (brief.model_dump_json(), task_id))
    return runner.execute_task(task_id, paths=lab.paths)


@pytest.mark.parametrize("fault", ["meta_missing", "apply"])
def test_failed_carry_cannot_resume_retained_worktree(lab, worker, tmp_path, fault):
    task_id, cpath = _bound_patch(lab, tmp_path)
    marker = handoff.carry_patch_consumed_path(cpath)
    if fault == "meta_missing":
        handoff.carry_patch_meta_path(cpath).unlink()
    else:
        cpath.write_bytes(b"invalid git patch")
        handoff.write_carry_patch_binding(cpath, task_id=task_id, attempt=0)
    first = runner.execute_task(task_id, paths=lab.paths)
    assert first.state == TaskState.FAILED
    if fault == "meta_missing":
        assert "carry_patch_meta_missing" in first.observed.failure_detail and not marker.exists()
    else:
        assert "failed to apply" in first.observed.failure_detail
        assert json.loads(marker.read_bytes())["applied"] is False
        cpath.unlink()  # A remaining claim still requires verification.
    second = _retry_carry(lab, task_id)
    assert not worker.turns and second.state == TaskState.FAILED
    assert second.observed.cwd == first.observed.cwd
    assert second.observed.failure_kind == FailureKind.PERMISSION_BLOCKED
    assert "carry_patch_not_applied" in second.observed.failure_detail


@pytest.mark.parametrize("resume", [False, True])
def test_single_use_or_continue_existing_edits(lab, worker, tmp_path, resume):
    task_id, cpath = _bound_patch(lab, tmp_path)
    first = runner.execute_task(task_id, paths=lab.paths)
    assert first.state == TaskState.SUCCEEDED, first.observed.failure_detail
    assert "historical" in first.observed.author_families
    marker = json.loads(handoff.carry_patch_consumed_path(cpath).read_bytes())
    assert marker["consumed_attempt"] == 1 and marker["applied"] is True
    assert marker["worktree_path"] == first.observed.cwd
    source = Path(first.observed.cwd) / "core.py"
    assert source.read_text() == "answer = 42\n"
    second = _retry_carry(lab, task_id, resume)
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
    ("unbound", "carry_patch_meta_missing"),
])
def test_reject_patch_before_spawn(lab, worker, tmp_path, monkeypatch, fault, reason):
    task_id, cpath = _bound_patch(lab, tmp_path)
    if fault == "unbound":
        handoff.carry_patch_meta_path(cpath).unlink()
    elif fault == "tamper":
        cpath.write_bytes(b"changed")
    elif fault == "race":
        claim = handoff.mark_carry_patch_consumed

        def swap_after_claim(path, **kwargs):
            claimed = claim(path, **kwargs)
            path.write_bytes(b"changed")
            return claimed

        monkeypatch.setattr(handoff, "mark_carry_patch_consumed", swap_after_claim)
    elif fault == "marker":
        def reject_marker(*args, **kwargs):
            raise OSError("unwritable")
        monkeypatch.setattr(handoff, "mark_carry_patch_consumed", reject_marker)
    else:
        original = handoff._is_link
        monkeypatch.setattr(handoff, "_is_link", lambda path: path == cpath or original(path))
    result = runner.execute_task(task_id, paths=lab.paths)
    assert not worker.turns and result.state == TaskState.FAILED
    assert result.observed.failure_kind == FailureKind.PERMISSION_BLOCKED
    assert reason in result.observed.failure_detail


@pytest.mark.parametrize("native", [True, False])
def test_apply_uses_verified_bytes_after_path_swap(lab, worker, tmp_path, monkeypatch, native):
    task_id, cpath = _bound_patch(lab, tmp_path)
    row = lab.db.get_task(task_id)
    brief = TaskBrief.model_validate_json(row["brief_json"])

    def swap_after_consume(*args, **kwargs):
        result = handoff.consume_carry_patch_bytes(*args, **kwargs)
        cpath.write_bytes(b"invalid patch")
        return result

    monkeypatch.setattr(native_verify if native else runner, "consume_carry_patch_bytes", swap_after_consume)
    if native:
        def prepare():
            return native_verify.prepare_native_write_workspace(
                row, lab.db.get_run("phase1"), brief, ledger=lab.db, paths=lab.paths,
            )

        prepared = prepare()
        cwd = prepared["worktree_path"]
        assert json.loads(Path(prepared["prompt_path"]).read_text())["carried_author_families"] == ["historical"]
        with pytest.raises(RuntimeError, match="carry_patch_already_consumed"):
            prepare()
    else:
        result = runner.execute_task(task_id, paths=lab.paths)
        assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
        cwd = result.observed.cwd
    assert (Path(cwd) / "core.py").read_text() == "answer = 42\n"
    assert handoff.is_carry_patch_applied_to_worktree(cpath, task_id=task_id, worktree_path=cwd) == (True, "")


@pytest.mark.parametrize("fault", ["missing", "meta_missing", "hash_mismatch"])
def test_native_rejects_invalid_patch_and_cleans_up(lab, tmp_path, fault):
    task_id, cpath = _bound_patch(lab, tmp_path)
    if fault == "missing":
        cpath.unlink()
    elif fault == "meta_missing":
        handoff.carry_patch_meta_path(cpath).unlink()
    else:
        cpath.write_bytes(b"tampered")
    row = lab.db.get_task(task_id)
    with patch.object(native_verify, "cleanup_workspace", wraps=native_verify.cleanup_workspace) as cleanup:
        with pytest.raises(RuntimeError, match=f"carry_patch_{fault}"):
            native_verify.prepare_native_write_workspace(
                row, lab.db.get_run("phase1"), TaskBrief.model_validate_json(row["brief_json"]),
                ledger=lab.db, paths=lab.paths,
            )
        cleanup.assert_called_once()
    assert not handoff.carry_patch_consumed_path(cpath).exists()


@pytest.mark.parametrize("mode", [
    "unbound", "bound", "consumed", "linked", "tampered", "lost_cas", "invalid_preflight", "invalid_postbuild",
])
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
    if mode in ("lost_cas", "invalid_preflight", "invalid_postbuild"):
        materialize = task_ops._prepare_reroute_carry_patch
        created = []

        def prepare(*args, **kwargs):
            kwargs["verified_bytes"] = b"verified bytes"
            created.append(materialize(*args, **kwargs))
            return created[-1]

        def lose_cas(*args, **kwargs):
            assert created[0].is_file() and handoff.carry_patch_meta_path(created[0]).is_file()
            raise task_ops.ConflictError("lost CAS")

        monkeypatch.setattr(task_ops, "_prepare_reroute_carry_patch", prepare)
        if mode == "lost_cas":
            monkeypatch.setattr(type(lab.db), "record_decision", lose_cas)
        else:
            bind = task_ops._reroute_carry_binding
            calls = []

            def reject_binding(path, row):
                binding = bind(path, row)
                assert binding is not None and handoff.carry_patch_meta_path(path).is_file()
                calls.append(path)
                return binding if mode == "invalid_postbuild" and len(calls) == 1 else None

            monkeypatch.setattr(task_ops, "_reroute_carry_binding", reject_binding)
        receipt = task_ops.decide_task_operation(
            "phase1", task_id, lab.db.get_task(task_id)["revision"], "reroute",
            handoff_mode="carry_diff", reroute_agent="codex", paths=lab.paths,
        )
        if mode == "lost_cas":
            assert "lost CAS" in receipt
        else:
            assert json.loads(receipt)["ok"]
            assert len(calls) == (2 if mode == "invalid_postbuild" else 1)
            brief = TaskBrief.model_validate_json(lab.db.get_task(task_id)["brief_json"])
            assert brief.handoff_mode == "clean_base" and not brief.carry_patch_path
        assert not created[0].exists()
        assert not handoff.carry_patch_meta_path(created[0]).exists()
        return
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
        assert handoff.carry_patch_meta_path(cpath).is_file()
