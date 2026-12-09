"""Focused deterministic regression tests for Phase 3 blind review findings (A1-A3, B1-B10)."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from threading import Barrier, Event
from types import SimpleNamespace

import pytest

import test_wave2b_integrator_mcp_spec as harness
from oh_bros import mcp_server, runtime as runtime_mod
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    AgentRecord,
    AuthState,
    ClaimedReport,
    CredentialStatus,
    DecisionKind,
    HealthLevel,
    ModelOption,
    ModelTier,
    ObservedReport,
    RiskLevel,
    TaskBrief,
    TaskExecutionResult,
    TaskRole,
    TaskState,
    VerificationCheckResult,
)
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths
from oh_bros.routing.ratchet import RatchetEvent
from oh_bros.runtime import (
    AutonomousDagRuntime,
    DagRunState,
    detect_one_way_door,
)
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.feature_partitioner import (
    ContractStageSpec,
    ModuleSlice,
    PartitionPlan,
    validate_and_partition_feature,
)
from oh_bros.workspace.integrator import _DEFERRED_MARKER, IntegrationOutcome
from test_m2_pipeline import _init_git_repo

repo = harness.repo
AC = AcceptanceCriterion(id="probe", text="Run local probe", check=f"{harness.PY} probe.py probe")
AC_DICT = AC.model_dump(mode="json")


def _slice(
    name: str,
    *deps: str,
    write_scope: list[str] | None = None,
    goal: str | None = None,
    access: AccessMode = AccessMode.WRITE,
    role: TaskRole = TaskRole.IMPLEMENT,
    risk: RiskLevel = RiskLevel.LOW,
) -> ModuleSlice:
    return ModuleSlice(
        slice_id=name,
        goal=goal if goal is not None else name,
        write_scope=write_scope if write_scope is not None else ([] if access == AccessMode.READ_ONLY else [f"{name}.txt"]),
        depends_on=list(deps),
        acceptance_criteria=[AC] if access == AccessMode.WRITE else [],
        access=access,
        role=role,
        risk=risk,
    )


def _obs(cwd: str = ".", **overrides: object) -> ObservedReport:
    payload: dict[str, object] = {
        "agent_id": "codex",
        "family": "openai",
        "cwd": cwd,
        "exit_code": 0,
        "duration_s": 0.01,
    }
    payload.update(overrides)
    return ObservedReport.model_validate(payload)


def _prepare_slice_task(
    db,
    *,
    run_id: str,
    request_id: str,
    project_root: Path,
    module: ModuleSlice,
    depends_on_task_ids: list[str] | None = None,
    base_commit: str | None = None,
) -> dict[str, object]:
    brief = TaskBrief(
        role=module.role,
        risk=module.risk,
        goal=module.goal,
        access=module.access,
        write_scope=list(module.write_scope),
        depends_on=list(depends_on_task_ids or []),
        acceptance_criteria=list(module.acceptance_criteria),
    )
    row, _ = db.prepare_task(
        run_id=run_id,
        request_id=request_id,
        project_root=str(project_root),
        brief=brief,
        agent_id="codex",
        family="openai",
        model="gpt-5",
        effort="high",
        base_commit=base_commit,
    )
    return row


def _commit_worker_result(
    db,
    *,
    run_id: str,
    task_id: str,
    worker_dir: Path,
    write_files: dict[str, str] | None = None,
    state: TaskState = TaskState.SUCCEEDED,
    observed_overrides: dict[str, object] | None = None,
    claimed_status: str = "done",
) -> TaskExecutionResult:
    row = db.get_task(task_id)
    assert row is not None
    brief = TaskBrief.model_validate_json(row["brief_json"])
    if write_files:
        for rel, content in write_files.items():
            target = worker_dir / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")
    db.set_task_paths(task_id, worktree_path=str(worker_dir))
    attempt, slot = db.claim_task_attempt(task_id=task_id, account_key=f"{run_id}:{task_id}", pid=os.getpid())
    checks = (
        [VerificationCheckResult(id="probe", cmd=AC.check or "", passed=True, exit_code=0)]
        if brief.access == AccessMode.WRITE and brief.acceptance_criteria
        else []
    )
    obs_fields: dict[str, object] = {
        "diff_files": list(write_files.keys()) if write_files else [],
        "checks": checks,
    }
    if observed_overrides:
        obs_fields.update(observed_overrides)
    result = TaskExecutionResult(
        run_id=run_id,
        task_id=task_id,
        attempt=attempt,
        state=state,
        observed=_obs(str(worker_dir), **obs_fields),
        claimed=ClaimedReport(status=claimed_status),
    )
    assert db.commit_attempt_result(result=result, slot_id=slot)
    return result


# ── A1: Self-loop + independent dependency cycle detection ───────────────────


def test_a1_self_loop_with_other_dependency_raises_cycle_not_recursion_error(tmp_path):
    slices = [_slice("A", "A", "B"), _slice("B")]
    with pytest.raises(ValueError, match=r"dag_cycle_detected: self-dependency on 'A'"):
        validate_and_partition_feature(
            run_id="r-a1",
            project_root=str(tmp_path),
            objective="self loop with sibling",
            slices=slices,
        )

    with pytest.raises(ValueError, match=r"dag_cycle_detected: self-dependency on 'solo'"):
        validate_and_partition_feature(
            run_id="r-a1-solo",
            project_root=str(tmp_path),
            objective="direct self loop",
            slices=[_slice("solo", "solo")],
        )

    with pytest.raises(ValueError, match=r"dag_cycle_detected: A, B, C"):
        validate_and_partition_feature(
            run_id="r-a1-3",
            project_root=str(tmp_path),
            objective="3-cycle",
            slices=[_slice("A", "C"), _slice("B", "A"), _slice("C", "B")],
        )


# ── A2: Stage 0 contract_stage validation ────────────────────────────────────


@pytest.mark.parametrize(
    "stage_id,contract_paths",
    [
        ("", ["spec.md"]),
        ("   ", ["spec.md"]),
        ("s1", ["spec.md"]),  # collides with Stage 1 slice_id
        ("stage0", []),
        ("stage0", [""]),
        ("stage0", ["   "]),
        ("stage0", ["../outside.py"]),
        ("stage0", ["pkg/../../outside.py"]),
        ("stage0", [".."]),
        ("stage0", ["/etc/passwd"]),
        ("stage0", ["\\windows\\win.ini"]),
        ("stage0", ["C:/secret.py"]),
        ("stage0", ["C:\\secret.py"]),
        ("stage0", ["D:relative_drive.py"]),
        ("stage0", ["."]),
    ],
)
def test_a2_contract_stage_validation_rejects_invalid_inputs(tmp_path, stage_id, contract_paths):
    stage = ContractStageSpec(slice_id=stage_id, goal="specify", contract_paths=contract_paths)
    with pytest.raises(ValueError):
        validate_and_partition_feature(
            run_id="r-a2",
            project_root=str(tmp_path),
            objective="contract validation",
            slices=[_slice("s1")],
            contract_stage=stage,
        )


def test_a2_contract_stage_normalizes_valid_relative_paths(tmp_path):
    stage = ContractStageSpec(
        slice_id="  stage0  ",
        goal="specify",
        contract_paths=["./docs/sub/../spec.md", "contracts\\api.py"],
    )
    plan = validate_and_partition_feature(
        run_id="r-a2-ok",
        project_root=str(tmp_path),
        objective="contract normalization",
        slices=[_slice("s1")],
        contract_stage=stage,
    )
    assert plan.stage0_contract is not None
    assert plan.stage0_contract.slice_id == "stage0"
    assert plan.stage0_contract.contract_paths == ["docs/spec.md", "contracts/api.py"]
    assert plan.stage1_slices[0].depends_on == ["stage0"]


# ── A3: Normalized write_scope overlap & escape rejection ────────────────────


@pytest.mark.parametrize(
    "scope_a,scope_b",
    [
        (["pkg/a.py"], ["pkg/sub/../a.py"]),
        (["pkg/a.py"], [".\\pkg\\a.py"]),
        (["./pkg/a.py"], ["pkg//sub/./../a.py"]),
        (["pkg/**"], ["pkg/sub/../a.py"]),
    ],
)
def test_a3_normalized_write_scope_aliases_detected_as_overlap(tmp_path, scope_a, scope_b):
    with pytest.raises(ValueError, match="overlapping_write_scope"):
        validate_and_partition_feature(
            run_id="r-a3",
            project_root=str(tmp_path),
            objective="alias overlap",
            slices=[
                _slice("left", write_scope=scope_a),
                _slice("right", write_scope=scope_b),
            ],
        )


@pytest.mark.parametrize(
    "bad_scope",
    [
        ["../outside.py"],
        [".."],
        ["pkg/../../outside.py"],
        ["/abs/a.py"],
        ["C:\\a.py"],
        ["pkg/**/../a.py"],
        [""],
        ["   "],
    ],
)
def test_a3_write_scope_rejects_escaping_or_invalid_paths(tmp_path, bad_scope):
    with pytest.raises(ValueError):
        validate_and_partition_feature(
            run_id="r-a3-bad",
            project_root=str(tmp_path),
            objective="invalid scope",
            slices=[_slice("one", write_scope=bad_scope)],
        )


# ── B1: Unsanitized run_id rejected before touching disk ─────────────────────


@pytest.mark.parametrize(
    "bad_run_id",
    [
        "",
        "   ",
        ".",
        "..",
        "../escape",
        "..\\escape",
        "a/b",
        "a\\b",
        "a..b",
        ".hidden",
        "/abs/run",
        "C:evil",
        "C:\\evil",
        "a" * 129,
    ],
)
def test_b1_unsanitized_run_id_rejected_before_touching_disk(repo, bad_run_id):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()
    before_project_entries = set(repo.rglob("*"))
    before_runs_entries = set(paths.runs_dir.rglob("*")) if paths.runs_dir.exists() else set()

    empty_plan = PartitionPlan(
        run_id=bad_run_id,
        project_root=str(repo),
        objective="escape attempt",
        stage1_slices=[],
    )
    with pytest.raises(ValueError, match="invalid_run_id"):
        runtime.run_plan(empty_plan, ledger=db, paths=paths)
    with pytest.raises(ValueError, match="invalid_run_id"):
        runtime.resume_run(bad_run_id, ledger=db, paths=paths)

    assert set(repo.rglob("*")) == before_project_entries
    after_runs_entries = set(paths.runs_dir.rglob("*")) if paths.runs_dir.exists() else set()
    assert after_runs_entries == before_runs_entries
    assert not (paths.runs_dir.parent / "escape" / "runtime_state.json").exists()


def test_b1_checkpoint_escape_via_resolved_path_rejected(repo, monkeypatch):
    db, paths = harness.db(), resolve_paths()
    outside = repo / "runtime_state.json"
    orig_resolve = Path.resolve

    def fake_resolve(self: Path, strict: bool = False) -> Path:
        if self.name == "runtime_state.json":
            return orig_resolve(outside, strict=False)
        return orig_resolve(self, strict=strict)

    monkeypatch.setattr(Path, "resolve", fake_resolve)
    plan = PartitionPlan(run_id="safe-id", project_root=str(repo), objective="symlink test", stage1_slices=[])
    with pytest.raises(ValueError, match="escapes runs_dir"):
        AutonomousDagRuntime().run_plan(plan, ledger=db, paths=paths)
    assert not outside.exists()


# ── B2: Accepted read_only tasks never loop in pending_merge ─────────────────


def test_b2_pure_readonly_plan_completes_without_looping_or_false_batch_verified(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    run_id = "r-b2-ro"
    s1 = _slice("inspect", access=AccessMode.READ_ONLY, role=TaskRole.EXPLORE)
    s2 = _slice("summarize", "inspect", access=AccessMode.READ_ONLY, role=TaskRole.DESIGN)
    plan = validate_and_partition_feature(
        run_id=run_id,
        project_root=str(repo),
        objective="read-only DAG",
        slices=[s1, s2],
    )
    t1 = _prepare_slice_task(db, run_id=run_id, request_id="inspect", project_root=repo, module=s1)
    t2 = _prepare_slice_task(
        db, run_id=run_id, request_id="summarize", project_root=repo, module=s2, depends_on_task_ids=[str(t1["task_id"])]
    )
    calls: list[str] = []

    def execute(tid: str) -> TaskExecutionResult:
        calls.append(tid)
        return _commit_worker_result(db, run_id=run_id, task_id=tid, worker_dir=repo)

    state = AutonomousDagRuntime().run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=2)
    assert state.status == "completed_ready_for_apply"
    assert state.batch_verified is False
    assert state.completed_tasks == [str(t1["task_id"]), str(t2["task_id"])]
    assert state.merged_tasks == []
    assert calls == [str(t1["task_id"]), str(t2["task_id"])]


def test_b2_readonly_unlocks_downstream_write_task(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    run_id = "r-b2-mixed"
    s1 = _slice("explore", access=AccessMode.READ_ONLY, role=TaskRole.EXPLORE)
    s2 = _slice("implement", "explore", write_scope=["impl.txt"], access=AccessMode.WRITE)
    plan = validate_and_partition_feature(
        run_id=run_id,
        project_root=str(repo),
        objective="mixed DAG",
        slices=[s1, s2],
    )
    t1 = _prepare_slice_task(db, run_id=run_id, request_id="explore", project_root=repo, module=s1)
    t2 = _prepare_slice_task(
        db, run_id=run_id, request_id="implement", project_root=repo, module=s2, depends_on_task_ids=[str(t1["task_id"])]
    )
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)
    calls: list[str] = []

    def execute(tid: str) -> TaskExecutionResult:
        calls.append(tid)
        if tid == str(t1["task_id"]):
            return _commit_worker_result(db, run_id=run_id, task_id=tid, worker_dir=repo)
        worker = tmp_path / f"wt-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=worker, write_files={"impl.txt": "ok\n"}
        )

    state = AutonomousDagRuntime().run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=2)
    assert state.status == "completed_ready_for_apply"
    assert state.batch_verified is True
    assert state.completed_tasks == [str(t1["task_id"]), str(t2["task_id"])]
    assert state.merged_tasks == [str(t2["task_id"])]
    assert calls == [str(t1["task_id"]), str(t2["task_id"])]


# ── B3: Bounded wave dispatch & One-Way-Door priority over exceptions ────────


def test_b3_max_workers_1_stops_queued_slice_after_needs_decision(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    run_id = "r-b3-serial"
    s1, s2 = _slice("first"), _slice("second")
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="bounded stop", slices=[s1, s2]
    )
    t1 = _prepare_slice_task(db, run_id=run_id, request_id="first", project_root=repo, module=s1)
    _prepare_slice_task(db, run_id=run_id, request_id="second", project_root=repo, module=s2)
    executed: list[str] = []

    def execute(tid: str) -> TaskExecutionResult:
        executed.append(tid)
        worker = tmp_path / f"wt-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db,
            run_id=run_id,
            task_id=tid,
            worker_dir=worker,
            state=TaskState.NEEDS_DECISION,
            claimed_status="needs_decision",
        )

    state = AutonomousDagRuntime().run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert state.status == "interrupted_one_way_door"
    assert state.interrupt is not None and state.interrupt.reason == "needs_decision"
    assert state.interrupt.task_id == str(t1["task_id"])
    assert executed == [str(t1["task_id"])]


def test_b3_one_way_door_not_masked_by_concurrent_exception(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    run_id = "r-b3-priority"
    s1, s2 = _slice("owd"), _slice("boom")
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="priority test", slices=[s1, s2]
    )
    t1 = _prepare_slice_task(db, run_id=run_id, request_id="owd", project_root=repo, module=s1)
    t2 = _prepare_slice_task(db, run_id=run_id, request_id="boom", project_root=repo, module=s2)
    started = Barrier(2, timeout=5)

    def execute(tid: str) -> TaskExecutionResult:
        started.wait()
        if tid == str(t2["task_id"]):
            raise RuntimeError("secondary worker exception")
        time.sleep(0.05)
        worker = tmp_path / f"wt-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db,
            run_id=run_id,
            task_id=tid,
            worker_dir=worker,
            state=TaskState.NEEDS_DECISION,
            claimed_status="needs_decision",
        )

    state = AutonomousDagRuntime().run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=2)
    assert state.status == "interrupted_one_way_door"
    assert state.interrupt is not None and state.interrupt.reason == "needs_decision"
    assert state.interrupt.task_id == str(t1["task_id"])


# ── B4: Resume does not re-dispatch succeeded / needs_decision / terminal ────


def test_b4_resume_consumes_persisted_succeeded_without_redispatch(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    run_id = "r-b4-succ"
    s1, s2 = _slice("first"), _slice("second", "first")
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="resume succeeded", slices=[s1, s2]
    )
    t1 = _prepare_slice_task(db, run_id=run_id, request_id="first", project_root=repo, module=s1)
    t2 = _prepare_slice_task(
        db, run_id=run_id, request_id="second", project_root=repo, module=s2, depends_on_task_ids=[str(t1["task_id"])]
    )
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

    # Simulate worker committing SUCCEEDED for s1 before crash (prior to record_decision).
    w1 = tmp_path / "wt-first"
    shutil.copytree(repo, w1)
    _commit_worker_result(db, run_id=run_id, task_id=str(t1["task_id"]), worker_dir=w1, write_files={"first.txt": "1\n"})

    checkpoint = paths.runs_dir / run_id / "runtime_state.json"
    checkpoint.parent.mkdir(parents=True, exist_ok=True)
    checkpoint.write_text(
        json.dumps(
            {
                "run_id": run_id,
                "plan": plan.model_dump(mode="json"),
                "task_map": {"first": str(t1["task_id"]), "second": str(t2["task_id"])},
                "state": DagRunState(run_id=run_id, status="running").model_dump(mode="json"),
            }
        ),
        encoding="utf-8",
    )

    called: list[str] = []

    def execute(tid: str) -> TaskExecutionResult:
        called.append(tid)
        worker = tmp_path / f"wt-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=worker, write_files={"second.txt": "2\n"}
        )

    state = AutonomousDagRuntime().resume_run(run_id, ledger=db, paths=paths, executor_fn=execute, max_workers=2)
    assert state.status == "completed_ready_for_apply"
    assert state.batch_verified is True
    assert called == [str(t2["task_id"])]  # first was NOT re-executed!


@pytest.mark.parametrize("pre_state,expected_reason", [
    ("needs_decision", "needs_decision"),
    ("failed_same_cause", "same_cause_halt"),
    ("cancelled", "execution_failed"),
])
def test_b4_resume_handles_persisted_needs_decision_and_terminal_without_redispatch(
    repo, tmp_path, pre_state, expected_reason
):
    db, paths = harness.db(), resolve_paths()
    run_id = f"r-b4-{pre_state.replace('_', '-')}"
    s1, s2 = _slice("first"), _slice("sibling")
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="resume terminal", slices=[s1, s2]
    )
    t1 = _prepare_slice_task(db, run_id=run_id, request_id="first", project_root=repo, module=s1)
    t2 = _prepare_slice_task(db, run_id=run_id, request_id="sibling", project_root=repo, module=s2)
    tid1 = str(t1["task_id"])

    if pre_state == "needs_decision":
        _commit_worker_result(
            db, run_id=run_id, task_id=tid1, worker_dir=repo, state=TaskState.NEEDS_DECISION, claimed_status="needs_decision"
        )
    elif pre_state == "failed_same_cause":
        # Two consecutive attempts with the same failure signature -> failure_streak == 2
        for _ in range(2):
            _commit_worker_result(
                db,
                run_id=run_id,
                task_id=tid1,
                worker_dir=repo,
                state=TaskState.FAILED,
                observed_overrides={"failure_signature": "deadbeef1234", "exit_code": 1},
                claimed_status="failed",
            )
    else:
        with db._tx(immediate=True) as conn:
            conn.execute("UPDATE tasks SET state = ? WHERE task_id = ?", (TaskState.CANCELLED.value, tid1))

    checkpoint = paths.runs_dir / run_id / "runtime_state.json"
    checkpoint.parent.mkdir(parents=True, exist_ok=True)
    checkpoint.write_text(
        json.dumps(
            {
                "run_id": run_id,
                "plan": plan.model_dump(mode="json"),
                "task_map": {"first": tid1, "sibling": str(t2["task_id"])},
                "state": DagRunState(run_id=run_id, status="running").model_dump(mode="json"),
            }
        ),
        encoding="utf-8",
    )

    called: list[str] = []
    state = AutonomousDagRuntime().resume_run(
        run_id, ledger=db, paths=paths, executor_fn=lambda tid: called.append(tid), max_workers=2  # type: ignore[arg-type, return-value]
    )
    assert state.status == "interrupted_one_way_door"
    assert state.interrupt is not None and state.interrupt.reason == expected_reason
    assert state.interrupt.task_id == tid1
    assert called == []


# ── B5: resume_run run_id consistency & stale integration HEAD / proof ───────


@pytest.mark.parametrize("tamper_field", ["payload", "plan", "state"])
def test_b5_resume_rejects_run_id_mismatch(repo, tamper_field):
    db, paths = harness.db(), resolve_paths()
    run_id = f"r-b5-{tamper_field}"
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="mismatch check", slices=[_slice("one")]
    )
    state = DagRunState(run_id=run_id, status="running")
    payload = {
        "run_id": "other-run" if tamper_field == "payload" else run_id,
        "plan": plan.model_copy(update={"run_id": "other-run" if tamper_field == "plan" else run_id}).model_dump(mode="json"),
        "state": state.model_copy(update={"run_id": "other-run" if tamper_field == "state" else run_id}).model_dump(mode="json"),
    }
    checkpoint = paths.runs_dir / run_id / "runtime_state.json"
    checkpoint.parent.mkdir(parents=True, exist_ok=True)
    checkpoint.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(ValueError, match="run_id mismatch"):
        AutonomousDagRuntime().resume_run(run_id, ledger=db, paths=paths)


def test_b5_resume_invalidates_stale_git_integration_head_and_missing_proof(repo, tmp_path):
    base = _init_git_repo(repo)
    db, paths = harness.db(), resolve_paths()
    run_id = "r-b5-git"
    s1 = _slice("one", write_scope=["one.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="git stale head", slices=[s1]
    )
    _prepare_slice_task(
        db, run_id=run_id, request_id="one", project_root=repo, module=s1, base_commit=base
    )

    def execute(tid: str) -> TaskExecutionResult:
        wt = tmp_path / f"git-wt-{tid}"
        subprocess.run(
            ["git", "worktree", "add", "--detach", str(wt), base],
            cwd=repo,
            check=True,
            capture_output=True,
        )
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=wt, write_files={"one.txt": "hello\n"}
        )

    runtime = AutonomousDagRuntime()
    done_state = runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert done_state.status == "completed_ready_for_apply" and done_state.batch_verified is True

    # Clean idempotent resume stays verified.
    clean_resume = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert clean_resume.status == "completed_ready_for_apply" and clean_resume.batch_verified is True

    # Mutate integration worktree HEAD out-of-band -> resume MUST invalidate batch_verified!
    run_row = db.get_run(run_id)
    assert run_row is not None and run_row["integration_worktree"]
    int_wt = Path(str(run_row["integration_worktree"]))
    (int_wt / "tamper.txt").write_text("unverified\n", encoding="utf-8")
    subprocess.run(["git", "add", "tamper.txt"], cwd=int_wt, check=True, capture_output=True)
    subprocess.run(
        ["git", "-c", "user.name=Test", "-c", "user.email=test@local", "commit", "-m", "unverified"],
        cwd=int_wt,
        check=True,
        capture_output=True,
    )

    stale_state = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert stale_state.batch_verified is False
    assert stale_state.status == "interrupted_one_way_door"
    assert stale_state.interrupt is not None and stale_state.interrupt.reason == "delivery_gate_unmet"

    # Also verify deleting the ledger proof row on a checkpoint claiming completed_ready_for_apply fails closed.
    subprocess.run(["git", "reset", "--hard", "HEAD~1"], cwd=int_wt, check=True, capture_output=True)
    checkpoint = paths.runs_dir / run_id / "runtime_state.json"
    saved = json.loads(checkpoint.read_text(encoding="utf-8"))
    saved["state"]["status"] = "completed_ready_for_apply"
    saved["state"]["batch_verified"] = True
    saved["state"]["interrupt"] = None
    checkpoint.write_text(json.dumps(saved), encoding="utf-8")
    with db._tx(immediate=True) as conn:
        conn.execute("DELETE FROM integration_verifications WHERE run_id = ?", (run_id,))

    no_proof_state = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert no_proof_state.batch_verified is False
    assert no_proof_state.status == "interrupted_one_way_door"
    assert no_proof_state.interrupt is not None and no_proof_state.interrupt.reason == "delivery_gate_unmet"


# ── B6: Deterministic task binding (never by goal; validates scope & access) ─


def test_b6_identical_goal_slices_bind_distinctly_and_never_by_goal(repo):
    db = harness.db()
    run_id = "r-b6-bind"
    s1 = _slice("slice_a", goal="implement handler", write_scope=["a.py"])
    s2 = _slice("slice_b", goal="implement handler", write_scope=["b.py"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="same goal", slices=[s1, s2]
    )
    # Seed an unrelated task with the exact same goal + distinct request_id.
    unrelated = _prepare_slice_task(
        db,
        run_id=run_id,
        request_id="unrelated-req",
        project_root=repo,
        module=_slice("u", goal="implement handler", write_scope=["c.py"]),
    )
    t_a = _prepare_slice_task(db, run_id=run_id, request_id=f"dag:{run_id}:slice_a", project_root=repo, module=s1)
    t_b = _prepare_slice_task(db, run_id=run_id, request_id=f"dag:{run_id}:slice_b", project_root=repo, module=s2)

    mapping = AutonomousDagRuntime()._resolve_task_map(plan, db)
    assert mapping == {"slice_a": str(t_a["task_id"]), "slice_b": str(t_b["task_id"])}
    assert unrelated["task_id"] not in mapping.values()


def test_b6_mismatched_scope_or_access_raises_binding_mismatch(repo):
    db = harness.db()
    run_id = "r-b6-mismatch"
    s1 = _slice("slice_a", goal="implement", write_scope=["a.py"], access=AccessMode.WRITE)
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="mismatch", slices=[s1]
    )
    # Register a task under the same request_id but wrong write_scope.
    _prepare_slice_task(
        db,
        run_id=run_id,
        request_id="slice_a",
        project_root=repo,
        module=_slice("slice_a", goal="implement", write_scope=["wrong.py"], access=AccessMode.WRITE),
    )
    with pytest.raises(ValueError, match="task_binding_mismatch"):
        AutonomousDagRuntime()._resolve_task_map(plan, db)


# ── B7: same_cause_halt, scope_violations, and unmasked A3/matched_triggers ──


def test_b7_same_cause_halt_and_scope_violations_trigger_one_way_door(repo, tmp_path):
    brief = TaskBrief(goal="edit", risk=RiskLevel.LOW, write_scope=["pkg/a.py"], access=AccessMode.WRITE)

    # 1. failure_streak >= 2 -> same_cause_halt
    owd_streak = detect_one_way_door(
        task_row={"task_id": "t1", "state": "failed", "failure_streak": 2},
        observed=_obs(exit_code=1),
        brief=brief,
    )
    assert owd_streak is not None and owd_streak.reason == "same_cause_halt"

    # 2. halt == "same_cause" -> same_cause_halt
    owd_halt = detect_one_way_door(
        task_row={"task_id": "t2", "state": "failed", "halt": "same_cause"},
        observed=_obs(exit_code=1),
        brief=brief,
    )
    assert owd_halt is not None and owd_halt.reason == "same_cause_halt"

    # 3. scope_violations & reverted_violations -> scope_or_tampering_violation
    for field in ("scope_violations", "reverted_violations"):
        owd_scope = detect_one_way_door(
            task_row={"task_id": "t3", "state": "succeeded"},
            observed=_obs(**{field: ["secret.py"]}),
            brief=brief,
        )
        assert owd_scope is not None and owd_scope.reason == "scope_or_tampering_violation"
        assert field in owd_scope.escalation_payload["violations"]

    # 4. End-to-end runtime wires failure_streak >= 2 into same_cause_halt!
    db, paths = harness.db(), resolve_paths()
    run_id = "r-b7-same-cause"
    s1 = _slice("flaky", write_scope=["flaky.txt"])
    plan = validate_and_partition_feature(run_id=run_id, project_root=str(repo), objective="same cause", slices=[s1])
    t1 = _prepare_slice_task(db, run_id=run_id, request_id="flaky", project_root=repo, module=s1)
    tid = str(t1["task_id"])
    # First failed attempt seeds failure_streak == 1
    _commit_worker_result(
        db,
        run_id=run_id,
        task_id=tid,
        worker_dir=repo,
        state=TaskState.FAILED,
        observed_overrides={"failure_signature": "same_sig_001", "exit_code": 1},
        claimed_status="failed",
    )
    # Reset state to prepared (simulating a retry while preserving failure_streak=1 and last_failure_sig)
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET state = ? WHERE task_id = ?", (TaskState.PREPARED.value, tid))

    def execute_second_same_failure(task_id: str) -> TaskExecutionResult:
        return _commit_worker_result(
            db,
            run_id=run_id,
            task_id=task_id,
            worker_dir=repo,
            state=TaskState.FAILED,
            observed_overrides={"failure_signature": "same_sig_001", "exit_code": 1},
            claimed_status="failed",
        )

    state = AutonomousDagRuntime().run_plan(
        plan, ledger=db, paths=paths, executor_fn=execute_second_same_failure, max_workers=1
    )
    assert state.status == "interrupted_one_way_door"
    assert state.interrupt is not None and state.interrupt.reason == "same_cause_halt"


def test_b7_ast_ratchet_matched_triggers_and_unmasked_a3_with_a2(tmp_path):
    brief = TaskBrief(goal="edit", risk=RiskLevel.LOW, write_scope=["pkg/worker.py"], access=AccessMode.WRITE)
    row = {"task_id": "t-ast", "state": "succeeded"}

    # (a) Explicit ast_outcome with events=[A2] and matched_triggers=("A2", "A3")
    stub_outcome = SimpleNamespace(
        events=[RatchetEvent(trigger_id="A2", old_risk="low", new_risk="high", detail="lock")],
        matched_triggers=("A2", "A3"),
    )
    owd_stub = detect_one_way_door(
        task_row=row,
        observed=_obs(diff_files=["pkg/worker.py"], ratchet_events=[{"trigger_id": "A2"}]),
        brief=brief,
        contract_paths=["pkg/other.py"],
        ast_outcome=stub_outcome,
    )
    assert owd_stub is not None and owd_stub.reason == "uncontracted_api_or_security"
    assert "A3" in owd_stub.escalation_payload["trigger_ids"]

    # (b) Real diff file containing BOTH A2 (threading.Lock) and A3 (subprocess.run)
    diff_file = tmp_path / "mixed_a2_a3.patch"
    diff_file.write_text(
        "diff --git a/pkg/worker.py b/pkg/worker.py\n"
        "--- a/pkg/worker.py\n"
        "+++ b/pkg/worker.py\n"
        "@@ -1,2 +1,4 @@\n"
        " def _helper():\n"
        "+    lock = threading.Lock()\n"
        "+    subprocess.run(['echo', 'hi'])\n"
        "     return 1\n",
        encoding="utf-8",
    )
    owd_real = detect_one_way_door(
        task_row=row,
        observed=_obs(
            diff_files=["pkg/worker.py"],
            diff_artifact_ref=str(diff_file),
            ratchet_events=[{"trigger_id": "A2"}],
        ),
        brief=brief,
        contract_paths=["pkg/other.py"],
    )
    assert owd_real is not None and owd_real.reason == "uncontracted_api_or_security"
    assert "A3" in owd_real.escalation_payload["trigger_ids"]

    # (c) Pure A2 diff (no A1/A3) must NOT falsely trigger uncontracted_api_or_security
    a2_only = tmp_path / "only_a2.patch"
    a2_only.write_text(
        "diff --git a/pkg/worker.py b/pkg/worker.py\n"
        "--- a/pkg/worker.py\n"
        "+++ b/pkg/worker.py\n"
        "@@ -1,2 +1,3 @@\n"
        " def _helper():\n"
        "+    lock = threading.Lock()\n"
        "     return 1\n",
        encoding="utf-8",
    )
    assert (
        detect_one_way_door(
            task_row=row,
            observed=_obs(
                diff_files=["pkg/worker.py"],
                diff_artifact_ref=str(a2_only),
                ratchet_events=[{"trigger_id": "A2"}],
            ),
            brief=brief,
            contract_paths=["pkg/other.py"],
        )
        is None
    )


# ── B8: Zero verification runs never claims batch_verified=True ──────────────


def test_b8_zero_verification_runs_and_empty_plan_fail_closed(repo, tmp_path, monkeypatch):
    db, paths = harness.db(), resolve_paths()

    # (a) Empty plan fails closed with batch_verified=False
    empty_plan = PartitionPlan(run_id="r-b8-empty", project_root=str(repo), objective="empty", stage1_slices=[])
    empty_state = AutonomousDagRuntime().run_plan(empty_plan, ledger=db, paths=paths)
    assert empty_state.status == "interrupted_one_way_door"
    assert empty_state.batch_verified is False
    assert empty_state.interrupt is not None and empty_state.interrupt.reason == "delivery_gate_unmet"

    # (b) Write plan where integrate_batch returns verification_passed=True with verification_runs_count=0
    run_id = "r-b8-zero-verify"
    s1 = _slice("one", write_scope=["one.txt"])
    plan = validate_and_partition_feature(run_id=run_id, project_root=str(repo), objective="zero verify", slices=[s1])
    _prepare_slice_task(db, run_id=run_id, request_id="one", project_root=repo, module=s1)
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

    monkeypatch.setattr(
        runtime_mod,
        "integrate_batch",
        lambda *a, **kw: IntegrationOutcome(verification_passed=True, verification_runs_count=0),
    )

    def execute(tid: str) -> TaskExecutionResult:
        worker = tmp_path / f"wt-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=worker, write_files={"one.txt": "x\n"}
        )

    state = AutonomousDagRuntime().run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert state.status == "interrupted_one_way_door"
    assert state.batch_verified is False
    assert state.interrupt is not None and state.interrupt.reason == "delivery_gate_unmet"


# ── B9: A1 uncontracted check uses actual changed files, not write_scope glob


def test_b9_a1_uses_actual_diff_files_not_declared_write_scope_glob():
    brief = TaskBrief(goal="edit api", risk=RiskLevel.LOW, write_scope=["pkg/**"], access=AccessMode.WRITE)
    row = {"task_id": "t-b9", "state": "succeeded"}

    # Only contracted pkg/api.py actually changed -> MUST NOT falsely interrupt due to "pkg/**" glob!
    ok = detect_one_way_door(
        task_row=row,
        observed=_obs(
            diff_files=["pkg/api.py"],
            ratchet_events=[{"trigger_id": "A1", "evidence_ref": "pkg/api.py"}],
        ),
        brief=brief,
        contract_paths=["pkg/api.py"],
    )
    assert ok is None

    # Uncontracted file actually changed -> MUST interrupt with uncontracted_api_or_security!
    bad = detect_one_way_door(
        task_row=row,
        observed=_obs(
            diff_files=["pkg/api.py", "pkg/internal.py"],
            ratchet_events=[{"trigger_id": "A1"}],
        ),
        brief=brief,
        contract_paths=["pkg/api.py"],
    )
    assert bad is not None and bad.reason == "uncontracted_api_or_security"
    assert bad.escalation_payload["uncontracted_paths"] == ["pkg/internal.py"]

    # Empty observed diff_files falls back to write_scope for S7 triage
    s7_brief = TaskBrief(
        goal="Drop tables and disable auth checks",
        risk=RiskLevel.LOW,
        write_scope=["pkg/db.py"],
        access=AccessMode.WRITE,
    )
    s7_owd = detect_one_way_door(
        task_row=row,
        observed=_obs(diff_files=[]),
        brief=s7_brief,
        contract_paths=["pkg/other.py"],
    )
    assert s7_owd is not None and s7_owd.reason == "uncontracted_api_or_security"


# ── B10: resume_run accumulates timings & excludes checkpoint I/O ────────────


def test_b10_resume_accumulates_timings_and_excludes_checkpoint_io(repo, tmp_path, monkeypatch):
    db, paths = harness.db(), resolve_paths()
    run_id = "r-b10-clock"
    specs = [
        {"slice_id": "first", "goal": "first", "risk": "low", "write_scope": ["first.txt"], "depends_on": [], "acceptance_criteria": [AC_DICT]},
        {"slice_id": "second", "goal": "second", "risk": "low", "write_scope": ["second.txt"], "depends_on": ["first"], "acceptance_criteria": [AC_DICT]},
    ]
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="clock accounting", slices=[ModuleSlice(**s) for s in specs]
    )
    assert json.loads(mcp_server.oh_bros_prepare_dag(run_id, str(repo), plan.objective, specs))["ok"]
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

    # Slow checkpoint I/O by 40ms per save to prove it is counted in dead_air_s, NOT active_worker_s.
    orig_write = runtime_mod.write_text_atomic

    def slow_write(path: Path, text: str) -> Path:
        time.sleep(0.04)
        return orig_write(path, text)

    monkeypatch.setattr(runtime_mod, "write_text_atomic", slow_write)

    crash = True

    def execute(tid: str) -> TaskExecutionResult:
        brief = TaskBrief.model_validate_json(db.get_task(tid)["brief_json"])
        if brief.goal == "second" and crash:
            raise SystemExit("crash before wave 2")
        time.sleep(0.05)
        worker = tmp_path / f"wt-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=worker, write_files={brief.write_scope[0]: brief.goal}
        )

    runtime = AutonomousDagRuntime()
    with pytest.raises(SystemExit, match="crash before wave 2"):
        runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)

    checkpoint = paths.runs_dir / run_id / "runtime_state.json"
    pre_payload = json.loads(checkpoint.read_text(encoding="utf-8"))
    pre_wall = float(pre_payload["state"]["wall_clock_s"])
    pre_active = float(pre_payload["active_worker_s"])
    assert pre_wall > 0.05
    assert pre_active > 0.04
    # Initial checkpoint save (40ms) MUST appear in dead_air_s, not hidden inside active_worker_s!
    assert float(pre_payload["state"]["dead_air_s"]) >= 0.035

    crash = False
    final_state = AutonomousDagRuntime().resume_run(
        run_id, ledger=harness.db(), paths=paths, executor_fn=execute, max_workers=1
    )
    assert final_state.status == "completed_ready_for_apply"
    assert final_state.batch_verified is True
    # Cumulative timings MUST accumulate onto prior leg, never reset to 0.
    assert final_state.wall_clock_s > pre_wall + 0.04
    assert final_state.active_worker_s > pre_active + 0.04
    assert final_state.dead_air_s >= 0.035
    assert final_state.dead_air_s == pytest.approx(
        max(0.0, final_state.wall_clock_s - final_state.active_worker_s), abs=1e-4
    )


# ── R2 Part A: Feature partitioner Windows drive prefix surviving `..` ───────


@pytest.mark.parametrize(
    "bad_path",
    [
        "pkg/../C:/data",
        "pkg/../C:data",
        "a/b/../../D:\\secret.py",
        "pkg/C:/nested.py",
        "./C:/data",
        "//server/share/file.py",
        "\\\\server\\share\\file.py",
    ],
)
def test_r2_fp_rejects_drive_prefix_surviving_parent_normalization(tmp_path, bad_path):
    with pytest.raises(ValueError, match="invalid_write_scope"):
        validate_and_partition_feature(
            run_id="r-r2-fp-scope",
            project_root=str(tmp_path),
            objective="reject drive after .. in write_scope",
            slices=[_slice("one", write_scope=[bad_path])],
        )
    stage = ContractStageSpec(slice_id="stage0", goal="contract", contract_paths=[bad_path])
    with pytest.raises(ValueError, match="invalid_contract_path"):
        validate_and_partition_feature(
            run_id="r-r2-fp-contract",
            project_root=str(tmp_path),
            objective="reject drive after .. in contract_paths",
            slices=[_slice("one", write_scope=["safe.py"])],
            contract_stage=stage,
        )


# ── R2 #1: resume_run invalidates deferred marker & new project checks ───────


def test_r2_rt1_resume_invalidates_deferred_marker_and_new_project_checks(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    run_id = "r-r2-rt1"
    s1 = _slice("one", write_scope=["one.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="proof freshness", slices=[s1]
    )
    _prepare_slice_task(db, run_id=run_id, request_id="one", project_root=repo, module=s1)
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

    def execute(tid: str) -> TaskExecutionResult:
        worker = tmp_path / f"wt-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=worker, write_files={"one.txt": "ok\n"}
        )

    runtime = AutonomousDagRuntime()
    done = runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert done.status == "completed_ready_for_apply" and done.batch_verified is True

    checkpoint = paths.runs_dir / run_id / "runtime_state.json"
    clean_cp_text = checkpoint.read_text(encoding="utf-8")

    # (a) Deferred verification marker in run_dir/integration invalidates completed proof.
    run_dir = paths.runs_dir / run_id
    deferred_in_int = run_dir / "integration" / _DEFERRED_MARKER
    deferred_in_int.write_text(json.dumps({"run_id": run_id, "deferred": True}), encoding="utf-8")
    invalid_deferred = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert invalid_deferred.batch_verified is False
    assert invalid_deferred.status == "interrupted_one_way_door"
    assert invalid_deferred.interrupt is not None and invalid_deferred.interrupt.reason == "delivery_gate_unmet"
    deferred_in_int.unlink()

    # (b) Deferred verification marker placed directly in integration worktree ALSO invalidates proof.
    checkpoint.write_text(clean_cp_text, encoding="utf-8")
    run_row = db.get_run(run_id)
    assert run_row is not None and run_row["integration_worktree"]
    deferred_in_wt = Path(str(run_row["integration_worktree"])) / _DEFERRED_MARKER
    deferred_in_wt.write_text(json.dumps({"run_id": run_id, "deferred": True}), encoding="utf-8")
    invalid_wt_deferred = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert invalid_wt_deferred.batch_verified is False
    assert invalid_wt_deferred.status == "interrupted_one_way_door"
    assert invalid_wt_deferred.interrupt is not None and invalid_wt_deferred.interrupt.reason == "delivery_gate_unmet"
    deferred_in_wt.unlink()

    # Clean checkpoint still resumes cleanly once marker is gone.
    checkpoint.write_text(clean_cp_text, encoding="utf-8")
    still_ok = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert still_ok.status == "completed_ready_for_apply" and still_ok.batch_verified is True

    # (c) Newly added required project check in `.oh-bros.yaml` invalidates stale completed proof.
    harness.contract(
        repo,
        baseline_required=False,
        require_checks="all",
        frozen_checks=[
            {"id": "probe", "cmd": AC.check, "mode": "must_pass"},
            {"id": "new_gate", "cmd": f"{harness.PY} probe.py new_gate", "mode": "must_pass"},
        ],
    )
    stale_contract = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert stale_contract.batch_verified is False
    assert stale_contract.status == "interrupted_one_way_door"
    assert stale_contract.interrupt is not None and stale_contract.interrupt.reason == "delivery_gate_unmet"


# ── R2 #2: pending_deps_tasks on final batch & zero merge progress guard ─────


def test_r2_rt2_pending_deps_blocks_completion_and_zero_merge_progress_fails_closed(
    repo, tmp_path, monkeypatch
):
    db, paths = harness.db(), resolve_paths()

    # (a) Final batch returns pending_deps_tasks -> MUST NOT complete!
    run_a = "r-r2-rt2-final"
    s1 = _slice("only", write_scope=["only.txt"])
    plan_a = validate_and_partition_feature(
        run_id=run_a, project_root=str(repo), objective="pending deps final", slices=[s1]
    )
    t1 = _prepare_slice_task(db, run_id=run_a, request_id="only", project_root=repo, module=s1)
    tid1 = str(t1["task_id"])

    monkeypatch.setattr(
        runtime_mod,
        "integrate_batch",
        lambda *a, **kw: IntegrationOutcome(
            merged_tasks=[],
            pending_deps_tasks=[tid1],
            verification_passed=True,
            verification_runs_count=1,
        ),
    )

    def execute_a(tid: str) -> TaskExecutionResult:
        worker = tmp_path / f"wt-a-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db, run_id=run_a, task_id=tid, worker_dir=worker, write_files={"only.txt": "x\n"}
        )

    state_a = AutonomousDagRuntime().run_plan(
        plan_a, ledger=db, paths=paths, executor_fn=execute_a, max_workers=1
    )
    assert state_a.status == "interrupted_one_way_door"
    assert state_a.batch_verified is False
    assert state_a.interrupt is not None and state_a.interrupt.reason == "delivery_gate_unmet"
    assert tid1 in state_a.interrupt.escalation_payload.get("pending_deps_tasks", [])

    # (b) Mid-loop pending_merge with zero merge progress -> fails closed immediately (no infinite loop).
    run_b = "r-r2-rt2-spin"
    m1, m2 = _slice("first"), _slice("second", "first")
    plan_b = validate_and_partition_feature(
        run_id=run_b, project_root=str(repo), objective="zero merge progress", slices=[m1, m2]
    )
    r1 = _prepare_slice_task(db, run_id=run_b, request_id="first", project_root=repo, module=m1)
    _prepare_slice_task(
        db,
        run_id=run_b,
        request_id="second",
        project_root=repo,
        module=m2,
        depends_on_task_ids=[str(r1["task_id"])],
    )
    w1 = tmp_path / "wt-b-first"
    shutil.copytree(repo, w1)
    _commit_worker_result(
        db, run_id=run_b, task_id=str(r1["task_id"]), worker_dir=w1, write_files={"first.txt": "1\n"}
    )
    fresh_r1 = db.get_task(str(r1["task_id"]))
    assert fresh_r1 is not None
    db.record_decision(
        run_id=run_b,
        task_id=str(r1["task_id"]),
        expected_revision=int(fresh_r1["revision"]),
        decision=DecisionKind.ACCEPT,
    )

    merge_calls = 0

    def stalled_merge(*a, **kw) -> IntegrationOutcome:
        nonlocal merge_calls
        merge_calls += 1
        return IntegrationOutcome(
            merged_tasks=[],
            pending_deps_tasks=[str(r1["task_id"])],
            verification_deferred=True,
            verification_passed=False,
        )

    monkeypatch.setattr(runtime_mod, "integrate_accepted_tasks", stalled_merge)
    state_b = AutonomousDagRuntime().run_plan(
        plan_b, ledger=db, paths=paths, executor_fn=execute_a, max_workers=1
    )
    assert merge_calls == 1
    assert state_b.status == "interrupted_one_way_door"
    assert state_b.interrupt is not None and state_b.interrupt.reason == "delivery_gate_unmet"


# ── R2 #3: One-Way-Door returns immediately without blocking on stalled peer ─


def test_r2_rt3_one_way_door_returns_immediately_without_waiting_for_stalled_peer(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    run_id = "r-r2-rt3-fast-owd"
    s_fast = _slice("fast_owd", write_scope=["fast.txt"])
    s_slow = _slice("stalled_peer", write_scope=["slow.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="immediate owd", slices=[s_fast, s_slow]
    )
    t_fast = _prepare_slice_task(db, run_id=run_id, request_id="fast_owd", project_root=repo, module=s_fast)
    t_slow = _prepare_slice_task(db, run_id=run_id, request_id="stalled_peer", project_root=repo, module=s_slow)
    tid_fast = str(t_fast["task_id"])
    tid_slow = str(t_slow["task_id"])

    peer_started = Event()
    release_peer = Event()

    def execute(tid: str) -> TaskExecutionResult:
        if tid == tid_slow:
            peer_started.set()
            release_peer.wait(timeout=15.0)
            return _commit_worker_result(db, run_id=run_id, task_id=tid, worker_dir=repo)
        assert peer_started.wait(timeout=5.0)
        worker = tmp_path / f"wt-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db,
            run_id=run_id,
            task_id=tid,
            worker_dir=worker,
            state=TaskState.NEEDS_DECISION,
            claimed_status="needs_decision",
        )

    try:
        t0 = time.monotonic()
        state = AutonomousDagRuntime().run_plan(
            plan, ledger=db, paths=paths, executor_fn=execute, max_workers=2
        )
        elapsed = time.monotonic() - t0
        assert elapsed < 2.0, f"run_plan blocked {elapsed:.2f}s waiting for stalled peer!"
        assert not release_peer.is_set()
        assert state.status == "interrupted_one_way_door"
        assert state.interrupt is not None and state.interrupt.reason == "needs_decision"
        assert state.interrupt.task_id == tid_fast
        saved = json.loads((paths.runs_dir / run_id / "runtime_state.json").read_text(encoding="utf-8"))
        assert saved["state"]["status"] == "interrupted_one_way_door"
    finally:
        release_peer.set()


# ── R2 #4: resume_run resumes resolved needs_decision & reset completed tasks ─


def test_r2_rt4_resume_continues_after_needs_decision_resolved_and_reexecutes_reset_completed_tasks(
    repo, tmp_path
):
    db, paths = harness.db(), resolve_paths()

    # (a) Interrupted needs_decision -> user calls record_decision(CONTINUE) -> resume_run executes & finishes.
    run_a = "r-r2-rt4-resolve"
    s1, s2 = _slice("first"), _slice("second", "first")
    plan_a = validate_and_partition_feature(
        run_id=run_a, project_root=str(repo), objective="resolve owd", slices=[s1, s2]
    )
    t1 = _prepare_slice_task(db, run_id=run_a, request_id="first", project_root=repo, module=s1)
    t2 = _prepare_slice_task(
        db,
        run_id=run_a,
        request_id="second",
        project_root=repo,
        module=s2,
        depends_on_task_ids=[str(t1["task_id"])],
    )
    shutil.copytree(repo, paths.runs_dir / run_a / "baseline_snapshot", dirs_exist_ok=True)
    tid1, tid2 = str(t1["task_id"]), str(t2["task_id"])
    needs_input = True
    calls_a: list[str] = []

    def exec_a(tid: str) -> TaskExecutionResult:
        calls_a.append(tid)
        worker = tmp_path / f"wt-rt4-{tid}-{len(calls_a)}"
        shutil.copytree(repo, worker)
        if tid == tid1 and needs_input:
            return _commit_worker_result(
                db,
                run_id=run_a,
                task_id=tid,
                worker_dir=worker,
                state=TaskState.NEEDS_DECISION,
                claimed_status="needs_decision",
            )
        fname = "first.txt" if tid == tid1 else "second.txt"
        return _commit_worker_result(
            db, run_id=run_a, task_id=tid, worker_dir=worker, write_files={fname: "done\n"}
        )

    runtime = AutonomousDagRuntime()
    interrupted = runtime.run_plan(plan_a, ledger=db, paths=paths, executor_fn=exec_a, max_workers=2)
    assert interrupted.status == "interrupted_one_way_door"
    assert interrupted.interrupt is not None and interrupted.interrupt.reason == "needs_decision"
    assert calls_a == [tid1]

    # Before operator decision, resume_run MUST stay interrupted and NOT re-execute.
    still_blocked = runtime.resume_run(run_a, ledger=db, paths=paths, executor_fn=exec_a, max_workers=2)
    assert still_blocked.status == "interrupted_one_way_door"
    assert calls_a == [tid1]

    # Operator resolves One-Way-Door via CONTINUE -> state transitions back to PREPARED.
    row1 = db.get_task(tid1)
    assert row1 is not None
    db.record_decision(
        run_id=run_a,
        task_id=tid1,
        expected_revision=int(row1["revision"]),
        decision=DecisionKind.CONTINUE,
        feedback="Proceed with option A",
    )
    needs_input = False

    resumed = runtime.resume_run(run_a, ledger=db, paths=paths, executor_fn=exec_a, max_workers=2)
    assert resumed.status == "completed_ready_for_apply"
    assert resumed.batch_verified is True
    assert calls_a == [tid1, tid1, tid2]

    # (b) Completed pure read-only plan with a task reset to PREPARED MUST resume and re-execute it.
    run_b = "r-r2-rt4-ro-reset"
    ro1 = _slice("inspect", access=AccessMode.READ_ONLY, role=TaskRole.EXPLORE)
    ro2 = _slice("summarize", "inspect", access=AccessMode.READ_ONLY, role=TaskRole.DESIGN)
    plan_b = validate_and_partition_feature(
        run_id=run_b, project_root=str(repo), objective="ro reset", slices=[ro1, ro2]
    )
    rt1 = _prepare_slice_task(db, run_id=run_b, request_id="inspect", project_root=repo, module=ro1)
    rt2 = _prepare_slice_task(
        db,
        run_id=run_b,
        request_id="summarize",
        project_root=repo,
        module=ro2,
        depends_on_task_ids=[str(rt1["task_id"])],
    )
    rtid1, rtid2 = str(rt1["task_id"]), str(rt2["task_id"])
    calls_b: list[str] = []

    def exec_b(tid: str) -> TaskExecutionResult:
        calls_b.append(tid)
        return _commit_worker_result(db, run_id=run_b, task_id=tid, worker_dir=repo)

    done_ro = runtime.run_plan(plan_b, ledger=db, paths=paths, executor_fn=exec_b, max_workers=2)
    assert done_ro.status == "completed_ready_for_apply"
    assert calls_b == [rtid1, rtid2]

    # Reset `summarize` back to PREPARED via CONTINUE.
    row_rt2 = db.get_task(rtid2)
    assert row_rt2 is not None
    db.record_decision(
        run_id=run_b,
        task_id=rtid2,
        expected_revision=int(row_rt2["revision"]),
        decision=DecisionKind.CONTINUE,
        feedback="Re-run summary",
    )
    re_done_ro = runtime.resume_run(run_b, ledger=db, paths=paths, executor_fn=exec_b, max_workers=2)
    assert re_done_ro.status == "completed_ready_for_apply"
    assert calls_b == [rtid1, rtid2, rtid2]


# ── R2 #5: Task binding rejects request_id, goal, AC, and depends_on drift ───


def test_r2_rt5_task_binding_rejects_request_id_goal_ac_and_depends_on_drift(repo):
    db = harness.db()
    runtime = AutonomousDagRuntime()

    # (a) Persisted task_map pointing slice_a to a row whose request_id belongs to slice_b.
    run_req = "r-r2-rt5-req"
    sa = _slice("slice_a", goal="same goal", write_scope=["same.py"])
    plan_req = validate_and_partition_feature(
        run_id=run_req, project_root=str(repo), objective="req mismatch", slices=[sa]
    )
    tb = _prepare_slice_task(
        db,
        run_id=run_req,
        request_id="slice_b",
        project_root=repo,
        module=_slice("slice_b", goal="same goal", write_scope=["same.py"]),
    )
    with pytest.raises(ValueError, match="task_binding_mismatch"):
        runtime._resolve_task_map(plan_req, db, persisted_task_map={"slice_a": str(tb["task_id"])})

    # (b) Goal drift on matching request_id.
    run_goal = "r-r2-rt5-goal"
    sg_old = _slice("s1", goal="old goal", write_scope=["a.py"])
    sg_new = _slice("s1", goal="new goal", write_scope=["a.py"])
    _prepare_slice_task(db, run_id=run_goal, request_id="s1", project_root=repo, module=sg_old)
    plan_goal = validate_and_partition_feature(
        run_id=run_goal, project_root=str(repo), objective="goal drift", slices=[sg_new]
    )
    with pytest.raises(ValueError, match="task_binding_mismatch"):
        runtime._resolve_task_map(plan_goal, db)

    # (c) Acceptance criteria drift (must not adopt stale accepted task verified under old ACs).
    run_ac = "r-r2-rt5-ac"
    ac_old = AcceptanceCriterion(id="probe", text="old check", check=f"{harness.PY} probe.py old")
    ac_new = AcceptanceCriterion(id="probe", text="new check", check=f"{harness.PY} probe.py new")
    s_old = ModuleSlice(slice_id="s1", goal="work", write_scope=["a.py"], acceptance_criteria=[ac_old])
    s_new = ModuleSlice(slice_id="s1", goal="work", write_scope=["a.py"], acceptance_criteria=[ac_new])
    _prepare_slice_task(db, run_id=run_ac, request_id="s1", project_root=repo, module=s_old)
    plan_ac = validate_and_partition_feature(
        run_id=run_ac, project_root=str(repo), objective="ac drift", slices=[s_new]
    )
    with pytest.raises(ValueError, match="task_binding_mismatch"):
        runtime._resolve_task_map(plan_ac, db)

    # (d) depends_on drift (stored task lacks dependency on upstream task_id).
    run_dep = "r-r2-rt5-dep"
    d1 = _slice("d1", write_scope=["d1.py"])
    d2 = _slice("d2", "d1", write_scope=["d2.py"])
    _prepare_slice_task(db, run_id=run_dep, request_id="d1", project_root=repo, module=d1)
    _prepare_slice_task(
        db, run_id=run_dep, request_id="d2", project_root=repo, module=d2, depends_on_task_ids=[]
    )
    plan_dep = validate_and_partition_feature(
        run_id=run_dep, project_root=str(repo), objective="dep drift", slices=[d1, d2]
    )
    with pytest.raises(ValueError, match="task_binding_mismatch"):
        runtime._resolve_task_map(plan_dep, db)


# ── R2 #6: run_plan always validates raw PartitionPlan & serializes Stage 0 ──


def test_r2_rt6_run_plan_validates_raw_plans_and_serializes_stage0_before_stage1(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()

    # (a) Raw PartitionPlan with overlapping write scopes rejected even when ledger tasks already exist.
    run_overlap = "r-r2-rt6-overlap"
    s1 = _slice("left", write_scope=["shared.py"])
    s2 = _slice("right", write_scope=["shared.py"])
    t1 = _prepare_slice_task(db, run_id=run_overlap, request_id="left", project_root=repo, module=s1)
    # Use depends_on in ledger so prepare_task succeeds, while raw PartitionPlan omits depends_on!
    _prepare_slice_task(
        db,
        run_id=run_overlap,
        request_id="right",
        project_root=repo,
        module=s2,
        depends_on_task_ids=[str(t1["task_id"])],
    )
    raw_overlap = PartitionPlan(
        run_id=run_overlap, project_root=str(repo), objective="raw overlap", stage1_slices=[s1, s2]
    )
    with pytest.raises(ValueError, match="overlapping_write_scope"):
        runtime.run_plan(raw_overlap, ledger=db, paths=paths)

    # (b) Raw PartitionPlan with Stage 0 where Stage 1 forgot to list stage0 in depends_on:
    # run_plan MUST normalize via validate_and_partition_feature and serialize Stage 0 strictly before Stage 1.
    run_s0 = "r-r2-rt6-stage0"
    stage0 = ContractStageSpec(
        slice_id="s0", goal="define contract", contract_paths=["contract.txt"], acceptance_criteria=[AC], risk=RiskLevel.LOW
    )
    # Intentionally omit "s0" from stage1 slice depends_on in the raw plan!
    raw_s1 = _slice("impl1", write_scope=["impl1.txt"])
    raw_plan = PartitionPlan(
        run_id=run_s0,
        project_root=str(repo),
        objective="raw stage0 plan",
        stage0_contract=stage0,
        stage1_slices=[raw_s1],
    )
    t_s0 = _prepare_slice_task(
        db,
        run_id=run_s0,
        request_id="s0",
        project_root=repo,
        module=ModuleSlice(
            slice_id="s0",
            goal=stage0.goal,
            write_scope=list(stage0.contract_paths),
            acceptance_criteria=list(stage0.acceptance_criteria),
            risk=stage0.risk,
        ),
    )
    _prepare_slice_task(
        db,
        run_id=run_s0,
        request_id="impl1",
        project_root=repo,
        module=raw_s1,
        depends_on_task_ids=[str(t_s0["task_id"])],
    )
    shutil.copytree(repo, paths.runs_dir / run_s0 / "baseline_snapshot", dirs_exist_ok=True)
    events: list[tuple[str, str]] = []

    def execute(tid: str) -> TaskExecutionResult:
        label = "s0" if tid == str(t_s0["task_id"]) else "impl1"
        events.append(("start", label))
        if label == "s0":
            time.sleep(0.03)
        worker = tmp_path / f"wt-s0-{tid}"
        shutil.copytree(repo, worker)
        fname = "contract.txt" if label == "s0" else "impl1.txt"
        res = _commit_worker_result(
            db, run_id=run_s0, task_id=tid, worker_dir=worker, write_files={fname: label}
        )
        events.append(("end", label))
        return res

    state = runtime.run_plan(raw_plan, ledger=db, paths=paths, executor_fn=execute, max_workers=2)
    assert state.status == "completed_ready_for_apply" and state.batch_verified is True
    assert events == [("start", "s0"), ("end", "s0"), ("start", "impl1"), ("end", "impl1")]


# ── R2 #7: Case-insensitive / symlink alias checkpoint collision protection ──


def test_r2_rt7_checkpoint_collision_refuses_to_overwrite_other_run(repo):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()

    # Seed existing checkpoint belonging to "RunA".
    cp_a = paths.runs_dir / "RunA" / "runtime_state.json"
    cp_a.parent.mkdir(parents=True, exist_ok=True)
    orig_payload = {
        "run_id": "RunA",
        "plan": PartitionPlan(run_id="RunA", project_root=str(repo), objective="orig", stage1_slices=[]).model_dump(mode="json"),
        "task_map": {},
        "state": DagRunState(run_id="RunA", status="running").model_dump(mode="json"),
    }
    orig_text = json.dumps(orig_payload)
    cp_a.write_text(orig_text, encoding="utf-8")

    # On case-sensitive POSIX filesystems, also mirror the checkpoint at `runa` to test stored-run_id collision
    # independently of host filesystem case sensitivity; on Windows NTFS `runa` already aliases `RunA`.
    cp_lower = paths.runs_dir / "runa" / "runtime_state.json"
    if not cp_lower.exists():
        cp_lower.parent.mkdir(parents=True, exist_ok=True)
        cp_lower.write_text(orig_text, encoding="utf-8")

    plan_lower = PartitionPlan(
        run_id="runa", project_root=str(repo), objective="collision", stage1_slices=[_slice("one")]
    )
    with pytest.raises(ValueError, match="run_id_checkpoint_collision"):
        runtime.run_plan(plan_lower, ledger=db, paths=paths)

    assert cp_a.read_text(encoding="utf-8") == orig_text


# ── R2 #8: A1 ignores README doc files & missing diff evidence fails closed ──


def test_r2_rt8_a1_ignores_readme_doc_changes_and_missing_diff_fails_closed(tmp_path):
    brief = TaskBrief(goal="update api and docs", risk=RiskLevel.LOW, write_scope=["pkg/**", "README.md"], access=AccessMode.WRITE)
    row = {"task_id": "t-r2-8", "state": "succeeded"}

    # (a) Real diff touching contracted pkg/api.py (A1) + uncontracted README.md -> MUST NOT falsely flag README.md.
    diff_file = tmp_path / "api_and_readme.patch"
    diff_file.write_text(
        "diff --git a/pkg/api.py b/pkg/api.py\n"
        "--- a/pkg/api.py\n"
        "+++ b/pkg/api.py\n"
        "@@ -1,2 +1,2 @@\n"
        "-def serve(x):\n"
        "+def serve(x, y=1):\n"
        "     return x\n"
        "diff --git a/README.md b/README.md\n"
        "--- a/README.md\n"
        "+++ b/README.md\n"
        "@@ -1,1 +1,3 @@\n"
        " # Docs\n"
        "+Example:\n"
        "+def example_in_docs():\n",
        encoding="utf-8",
    )
    res_ok = detect_one_way_door(
        task_row=row,
        observed=_obs(
            diff_files=["pkg/api.py", "README.md"],
            diff_artifact_ref=str(diff_file),
            ratchet_events=[{"trigger_id": "A1"}],
        ),
        brief=brief,
        contract_paths=["pkg/api.py"],
    )
    assert res_ok is None

    # (b) Fallback without diff_text still ignores README.md for A1 when pkg/api.py is contracted.
    res_fallback_ok = detect_one_way_door(
        task_row=row,
        observed=_obs(
            diff_files=["pkg/api.py", "README.md"],
            ratchet_events=[{"trigger_id": "A1"}],
        ),
        brief=brief,
        contract_paths=["pkg/api.py"],
    )
    assert res_fallback_ok is None

    # (c) Missing/unreadable diff_artifact_ref for write task reporting diff_files MUST fail closed.
    res_unreadable = detect_one_way_door(
        task_row=row,
        observed=_obs(
            diff_files=["pkg/worker.py"],
            diff_artifact_ref=str(tmp_path / "does_not_exist.patch"),
        ),
        brief=brief,
        contract_paths=["pkg/api.py"],
    )
    assert res_unreadable is not None and res_unreadable.reason == "uncontracted_api_or_security"
    assert res_unreadable.escalation_payload.get("missing_diff_evidence") is True

    # (d) Missing diff evidence altogether on an uncontracted code file MUST fail closed.
    res_missing = detect_one_way_door(
        task_row=row,
        observed=_obs(diff_files=["pkg/worker.py"]),
        brief=brief,
        contract_paths=["pkg/api.py"],
    )
    assert res_missing is not None and res_missing.reason == "uncontracted_api_or_security"
    assert res_missing.escalation_payload.get("missing_diff_evidence") is True


# ── R2 #9: _prepare_plan honors injected paths & recovers truncated map ──────


def test_r2_rt9_prepare_plan_uses_injected_paths_and_recovers_truncated_slice_task_map(
    repo, tmp_path, monkeypatch
):
    custom_root = tmp_path / "custom_oh_bros"
    custom_paths = OhBrosPaths(
        data_dir=custom_root / "data",
        config_dir=custom_root / "config",
        cache_dir=custom_root / "cache",
        db_path=custom_root / "data" / "oh-bros.sqlite",
        runs_dir=custom_root / "data" / "runs",
        default_worktree_root=custom_root / "wt",
        global_plugin_dir=custom_root / "plugin",
    )
    ensure_dirs(custom_paths)
    custom_db = Ledger(custom_paths.db_path)
    default_db = harness.db()

    fake_agent = AgentRecord(
        agent_id="codex",
        adapter="codex",
        display_name="codex",
        vendor="openai",
        family="openai",
        selected_binary=sys.executable,
        version="1.2.3",
        health=HealthLevel.L3,
        auth_state=AuthState.VERIFIED,
        default_model="flagship-model",
        efforts=["high", "xhigh"],
        capabilities=["code_read", "code_write"],
        model_options=[
            ModelOption(
                slug="flagship-model",
                provider="openai",
                provider_channel="openai:default",
                family="openai",
                tier=ModelTier.FLAGSHIP,
                credential=CredentialStatus.VERIFIED,
                efforts=["high", "xhigh"],
            )
        ],
    )
    custom_db.save_agent_record(fake_agent)
    monkeypatch.setattr(mcp_server.DiscoveryEngine, "discover", lambda self, **kw: [fake_agent])

    orig_data_env = os.environ.get("OH_BROS_DATA_DIR")
    run_id = "r-r2-rt9-paths"
    s1, s2 = _slice("alpha", write_scope=["alpha.txt"]), _slice("beta", "alpha", write_scope=["beta.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="custom paths prepare", slices=[s1, s2]
    )

    # (a) Truncate slice_task_map from MCP response, keeping plan_ref -> must write into custom_paths & recover map.
    real_prepare_dag = mcp_server.oh_bros_prepare_dag

    def truncated_prepare_dag(*args, **kwargs) -> str:
        parsed = json.loads(real_prepare_dag(*args, **kwargs))
        assert parsed["ok"]
        return json.dumps({"ok": True, "truncated": True, "plan_ref": parsed["plan_ref"]})

    monkeypatch.setattr(mcp_server, "oh_bros_prepare_dag", truncated_prepare_dag)
    mapping = AutonomousDagRuntime()._resolve_task_map(plan, custom_db, paths=custom_paths)

    assert os.environ.get("OH_BROS_DATA_DIR") == orig_data_env
    assert set(mapping.keys()) == {"alpha", "beta"}
    assert len(custom_db.list_tasks(run_id)) == 2
    assert default_db.list_tasks(run_id) == []
    assert (custom_paths.runs_dir / run_id / "dag_plan.json").is_file()

    # (b) Even if BOTH slice_task_map AND plan_ref are dropped, recover from ledger request_id.
    run_id2 = "r-r2-rt9-ledger-recover"
    plan2 = validate_and_partition_feature(
        run_id=run_id2, project_root=str(repo), objective="ledger recover", slices=[s1, s2]
    )

    def stripped_prepare_dag(*args, **kwargs) -> str:
        parsed = json.loads(real_prepare_dag(*args, **kwargs))
        assert parsed["ok"]
        return json.dumps({"ok": True, "truncated": True})

    monkeypatch.setattr(mcp_server, "oh_bros_prepare_dag", stripped_prepare_dag)
    mapping2 = AutonomousDagRuntime()._resolve_task_map(plan2, custom_db, paths=custom_paths)
    assert set(mapping2.keys()) == {"alpha", "beta"}
    assert len(custom_db.list_tasks(run_id2)) == 2


# ── R2 #10: Mid-wave crash timing persistence & final checkpoint save timing ─


def test_r2_rt10_incremental_midwave_timing_and_final_checkpoint_timing(repo, tmp_path, monkeypatch):
    db, paths = harness.db(), resolve_paths()

    # (a) Mid-wave crash preserves elapsed timing of peer that finished earlier in the same wave.
    run_mid = "r-r2-rt10-midwave"
    s_fast = _slice("fast_ok", write_scope=["fast.txt"])
    s_crash = _slice("slow_crash", write_scope=["crash.txt"])
    plan_mid = validate_and_partition_feature(
        run_id=run_mid, project_root=str(repo), objective="midwave timing", slices=[s_fast, s_crash]
    )
    t_fast = _prepare_slice_task(db, run_id=run_mid, request_id="fast_ok", project_root=repo, module=s_fast)
    t_crash = _prepare_slice_task(db, run_id=run_mid, request_id="slow_crash", project_root=repo, module=s_crash)
    tid_fast = str(t_fast["task_id"])
    fast_done = Event()

    def exec_mid(tid: str) -> TaskExecutionResult:
        if tid == tid_fast:
            time.sleep(0.06)
            worker = tmp_path / f"wt-mid-{tid}"
            shutil.copytree(repo, worker)
            res = _commit_worker_result(
                db, run_id=run_mid, task_id=tid, worker_dir=worker, write_files={"fast.txt": "ok\n"}
            )
            fast_done.set()
            return res
        assert fast_done.wait(timeout=5.0)
        time.sleep(0.05)
        raise SystemExit("mid-wave crash after peer finished")

    with pytest.raises(SystemExit, match="mid-wave crash"):
        AutonomousDagRuntime().run_plan(
            plan_mid, ledger=db, paths=paths, executor_fn=exec_mid, max_workers=2
        )

    mid_cp = json.loads((paths.runs_dir / run_mid / "runtime_state.json").read_text(encoding="utf-8"))
    assert float(mid_cp["state"]["wall_clock_s"]) >= 0.05
    assert float(mid_cp["active_worker_s"]) >= 0.045
    assert str(t_crash["task_id"]) not in mid_cp["state"]["completed_tasks"]

    # (b) Final checkpoint save duration is included in returned state.wall_clock_s & dead_air_s.
    run_fin = "r-r2-rt10-final-io"
    s_one = _slice("one", write_scope=["one.txt"])
    plan_fin = validate_and_partition_feature(
        run_id=run_fin, project_root=str(repo), objective="final io timing", slices=[s_one]
    )
    _prepare_slice_task(db, run_id=run_fin, request_id="one", project_root=repo, module=s_one)
    shutil.copytree(repo, paths.runs_dir / run_fin / "baseline_snapshot", dirs_exist_ok=True)

    orig_write = runtime_mod.write_text_atomic

    def slow_final_write(path: Path, text: str) -> Path:
        if '"completed_ready_for_apply"' in text:
            time.sleep(0.05)
        return orig_write(path, text)

    monkeypatch.setattr(runtime_mod, "write_text_atomic", slow_final_write)

    def exec_fin(tid: str) -> TaskExecutionResult:
        worker = tmp_path / f"wt-fin-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db, run_id=run_fin, task_id=tid, worker_dir=worker, write_files={"one.txt": "done\n"}
        )

    final_state = AutonomousDagRuntime().run_plan(
        plan_fin, ledger=db, paths=paths, executor_fn=exec_fin, max_workers=1
    )
    on_disk = json.loads((paths.runs_dir / run_fin / "runtime_state.json").read_text(encoding="utf-8"))
    on_disk_wall = float(on_disk["state"]["wall_clock_s"])
    assert final_state.status == "completed_ready_for_apply" and final_state.batch_verified is True
    assert final_state.wall_clock_s >= on_disk_wall + 0.04
    assert final_state.dead_air_s >= 0.04
