"""Focused deterministic regression tests for Phase 3 blind review findings (A1-A3, B1-B10)."""

from __future__ import annotations

import difflib
import hashlib
import json
import os
import shutil
import stat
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
    OneWayDoorInterrupt,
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


@pytest.fixture(autouse=True)
def _legacy_v1_review_plan() -> None:
    cfg_dir = resolve_paths().config_dir
    cfg_dir.mkdir(parents=True, exist_ok=True)
    (cfg_dir / "preferences.yaml").write_text("perf_rollout:\n  review_plan_v2: false\n", encoding="utf-8")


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
    assert final_state.status == "completed_needs_review"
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

    # (b) Checkpoint I/O duration is counted in dead_air_s AND persisted JSON matches returned DagRunState.
    run_fin = "r-r2-rt10-final-io"
    s_one = _slice("one", write_scope=["one.txt"])
    plan_fin = validate_and_partition_feature(
        run_id=run_fin, project_root=str(repo), objective="final io timing", slices=[s_one]
    )
    _prepare_slice_task(db, run_id=run_fin, request_id="one", project_root=repo, module=s_one)
    shutil.copytree(repo, paths.runs_dir / run_fin / "baseline_snapshot", dirs_exist_ok=True)

    orig_write = runtime_mod.write_text_atomic

    def slow_checkpoint_write(path: Path, text: str) -> Path:
        if '"running"' in text:
            time.sleep(0.05)
        return orig_write(path, text)

    monkeypatch.setattr(runtime_mod, "write_text_atomic", slow_checkpoint_write)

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
    assert final_state.status == "completed_ready_for_apply" and final_state.batch_verified is True
    assert final_state.dead_air_s >= 0.04
    assert on_disk["state"]["wall_clock_s"] == final_state.wall_clock_s
    assert on_disk["state"]["active_worker_s"] == final_state.active_worker_s
    assert on_disk["state"]["dead_air_s"] == final_state.dead_air_s
    assert on_disk["state"]["dead_air_ratio"] == final_state.dead_air_ratio


# ── R3 #0: 1,100-node reverse-topological chain validates iteratively ────────


def test_r3_fp_1100_node_reverse_topological_chain_no_recursion_error(tmp_path):
    n = 1100
    # Reverse topological order: n1099 depends on n1098 ... -> n1 depends on n0; all share one scope
    # (legal because every pair in a linear chain is transitively ordered!).
    slices = [
        _slice(
            f"n{i}",
            *([f"n{i - 1}"] if i > 0 else []),
            write_scope=["shared.py"],
        )
        for i in range(n - 1, -1, -1)
    ]
    plan = validate_and_partition_feature(
        run_id="r-r3-chain-1100",
        project_root=str(tmp_path),
        objective="deep reverse chain",
        slices=slices,
    )
    assert plan.wave_count == n
    assert plan.max_parallelism == 1
    assert len(plan.stage1_slices) == n

    # Ordered slices in runtime must also stay iterative on the 1,100-node reverse chain.
    ordered = AutonomousDagRuntime._ordered_slices(plan)
    assert [sid for sid, _ in ordered] == [f"n{i}" for i in range(n)]

    # Adding an unlinked parallel slice with the same scope still fails with overlapping_write_scope.
    with pytest.raises(ValueError, match="overlapping_write_scope"):
        validate_and_partition_feature(
            run_id="r-r3-chain-overlap",
            project_root=str(tmp_path),
            objective="deep chain parallel overlap",
            slices=[*slices, _slice("parallel_clash", write_scope=["shared.py"])],
        )


# ── R3 #1: Partial diff covering only README.md fails closed on pkg/api.py ───


def test_r3_rt1_partial_readme_only_diff_fails_closed_on_uncovered_code_file(tmp_path):
    brief = TaskBrief(
        goal="update api and docs",
        risk=RiskLevel.LOW,
        write_scope=["pkg/**", "README.md"],
        access=AccessMode.WRITE,
    )
    row = {"task_id": "t-r3-1", "state": "succeeded"}
    readme_only_diff = (
        "diff --git a/README.md b/README.md\n"
        "--- a/README.md\n"
        "+++ b/README.md\n"
        "@@ -1,1 +1,2 @@\n"
        " # Docs\n"
        "+More docs\n"
    )
    # Direct diff_text covering ONLY README.md while observed.diff_files includes pkg/api.py -> fail closed!
    res_partial = detect_one_way_door(
        task_row=row,
        observed=_obs(diff_files=["pkg/api.py", "README.md"]),
        brief=brief,
        contract_paths=["pkg/other.py"],
        diff_text=readme_only_diff,
    )
    assert res_partial is not None and res_partial.reason == "uncontracted_api_or_security"
    assert res_partial.escalation_payload.get("missing_diff_evidence") is True
    assert "pkg/api.py" in res_partial.escalation_payload.get("uncovered_paths", [])

    # Same via diff_artifact_ref file on disk.
    patch_file = tmp_path / "partial.patch"
    patch_file.write_text(readme_only_diff, encoding="utf-8")
    res_artifact = detect_one_way_door(
        task_row=row,
        observed=_obs(diff_files=["./pkg\\api.py", "README.md"], diff_artifact_ref=str(patch_file)),
        brief=brief,
        contract_paths=["pkg/other.py"],
    )
    assert res_artifact is not None and res_artifact.reason == "uncontracted_api_or_security"
    assert res_artifact.escalation_payload.get("missing_diff_evidence") is True
    assert "pkg/api.py" in res_artifact.escalation_payload.get("uncovered_paths", [])

    # Full diff covering BOTH pkg/api.py (safe internal change) and README.md passes cleanly.
    full_safe_diff = (
        readme_only_diff
        + "diff --git a/pkg/api.py b/pkg/api.py\n"
        + "--- a/pkg/api.py\n"
        + "+++ b/pkg/api.py\n"
        + "@@ -1,2 +1,2 @@\n"
        + " def _internal():\n"
        + "-    return 1\n"
        + "+    return 2\n"
    )
    res_complete = detect_one_way_door(
        task_row=row,
        observed=_obs(diff_files=["pkg/api.py", "README.md"]),
        brief=brief,
        contract_paths=["pkg/other.py"],
        diff_text=full_safe_diff,
    )
    assert res_complete is None


# ── R3 #2: _bind_existing_task checks role, risk, frozen_paths, project_root ─


def test_r3_rt2_task_binding_rejects_risk_downgrade_role_frozen_and_cross_project(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()

    # (a) LOW task MUST be rejected for a CRITICAL slice; HIGH task IS accepted for MEDIUM slice.
    run_risk = "r-r3-rt2-risk"
    s_low = _slice("sec", write_scope=["sec.py"], risk=RiskLevel.LOW)
    s_crit = _slice("sec", write_scope=["sec.py"], risk=RiskLevel.CRITICAL)
    _prepare_slice_task(db, run_id=run_risk, request_id="sec", project_root=repo, module=s_low)
    plan_crit = validate_and_partition_feature(
        run_id=run_risk, project_root=str(repo), objective="critical slice", slices=[s_crit]
    )
    with pytest.raises(ValueError, match="task_binding_mismatch.*risk downgrade"):
        runtime._resolve_task_map(plan_crit, db)

    run_up = "r-r3-rt2-risk-up"
    s_high = _slice("up", write_scope=["up.py"], risk=RiskLevel.HIGH)
    s_med = _slice("up", write_scope=["up.py"], risk=RiskLevel.MEDIUM)
    t_high = _prepare_slice_task(db, run_id=run_up, request_id="up", project_root=repo, module=s_high)
    plan_med = validate_and_partition_feature(
        run_id=run_up, project_root=str(repo), objective="ratcheted risk ok", slices=[s_med]
    )
    assert runtime._resolve_task_map(plan_med, db) == {"up": str(t_high["task_id"])}

    # (b) Role mismatch rejected.
    run_role = "r-r3-rt2-role"
    s_explore = _slice("r1", access=AccessMode.READ_ONLY, role=TaskRole.EXPLORE)
    s_design = _slice("r1", access=AccessMode.READ_ONLY, role=TaskRole.DESIGN)
    _prepare_slice_task(db, run_id=run_role, request_id="r1", project_root=repo, module=s_explore)
    plan_design = validate_and_partition_feature(
        run_id=run_role, project_root=str(repo), objective="role check", slices=[s_design]
    )
    with pytest.raises(ValueError, match="task_binding_mismatch.*role mismatch"):
        runtime._resolve_task_map(plan_design, db)

    # (c) Missing frozen_paths rejected; superset with normalized path accepted.
    run_frozen = "r-r3-rt2-frozen"
    s_no_frozen = ModuleSlice(
        slice_id="f1", goal="f1", write_scope=["a.py"], acceptance_criteria=[AC], frozen_paths=[]
    )
    s_need_frozen = ModuleSlice(
        slice_id="f1",
        goal="f1",
        write_scope=["a.py"],
        acceptance_criteria=[AC],
        frozen_paths=["tests/test_a.py"],
    )
    db.prepare_task(
        run_id=run_frozen,
        request_id="f1",
        project_root=str(repo),
        brief=TaskBrief(
            role=s_no_frozen.role,
            risk=s_no_frozen.risk,
            goal=s_no_frozen.goal,
            access=s_no_frozen.access,
            write_scope=list(s_no_frozen.write_scope),
            acceptance_criteria=list(s_no_frozen.acceptance_criteria),
            frozen_paths=[],
        ),
        agent_id="codex",
        family="openai",
        model="gpt-5",
        effort="high",
    )
    plan_frozen = validate_and_partition_feature(
        run_id=run_frozen, project_root=str(repo), objective="frozen check", slices=[s_need_frozen]
    )
    with pytest.raises(ValueError, match="task_binding_mismatch.*frozen_paths"):
        runtime._resolve_task_map(plan_frozen, db)

    run_frozen_ok = "r-r3-rt2-frozen-ok"
    t_fok, _ = db.prepare_task(
        run_id=run_frozen_ok,
        request_id="f1",
        project_root=str(repo),
        brief=TaskBrief(
            role=s_need_frozen.role,
            risk=s_need_frozen.risk,
            goal=s_need_frozen.goal,
            access=s_need_frozen.access,
            write_scope=list(s_need_frozen.write_scope),
            acceptance_criteria=list(s_need_frozen.acceptance_criteria),
            frozen_paths=[".\\tests\\test_a.py", "tests/extra.py"],
        ),
        agent_id="codex",
        family="openai",
        model="gpt-5",
        effort="high",
    )
    plan_frozen_ok = validate_and_partition_feature(
        run_id=run_frozen_ok, project_root=str(repo), objective="frozen superset ok", slices=[s_need_frozen]
    )
    assert runtime._resolve_task_map(plan_frozen_ok, db) == {"f1": str(t_fok["task_id"])}

    # (d) Cross-project run_id rejected EVEN WHEN all tasks already exist and _prepare_plan is skipped!
    other_repo = tmp_path / "other_project"
    other_repo.mkdir()
    run_proj = "r-r3-rt2-proj"
    s_proj = _slice("only", write_scope=["only.txt"])
    _prepare_slice_task(db, run_id=run_proj, request_id="only", project_root=repo, module=s_proj)
    plan_wrong_proj = validate_and_partition_feature(
        run_id=run_proj, project_root=str(other_repo), objective="wrong repo", slices=[s_proj]
    )
    with pytest.raises(ValueError, match="project_root_mismatch"):
        runtime.run_plan(plan_wrong_proj, ledger=db, paths=paths)


# ── R3 #3: Untracked source file invalidates Git resume (scratch ignored) ────


def test_r3_rt3_untracked_source_file_invalidates_git_resume_while_scratch_allowed(repo, tmp_path):
    base = _init_git_repo(repo)
    db, paths = harness.db(), resolve_paths()
    run_id = "r-r3-rt3-git-untracked"
    s1 = _slice("one", write_scope=["one.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="git untracked", slices=[s1]
    )
    _prepare_slice_task(
        db, run_id=run_id, request_id="one", project_root=repo, module=s1, base_commit=base
    )

    def execute(tid: str) -> TaskExecutionResult:
        wt = tmp_path / f"git-wt-r3-{tid}"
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
    done = runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert done.status == "completed_ready_for_apply" and done.batch_verified is True

    checkpoint = paths.runs_dir / run_id / "runtime_state.json"
    clean_cp = checkpoint.read_text(encoding="utf-8")
    run_row = db.get_run(run_id)
    assert run_row is not None and run_row["integration_worktree"]
    int_wt = Path(str(run_row["integration_worktree"]))

    # (a) Untracked scratch/hydration entries are tolerated.
    (int_wt / ".venv" / "lib").mkdir(parents=True, exist_ok=True)
    (int_wt / ".venv" / "lib" / "marker.py").write_text("# scratch\n", encoding="utf-8")
    (int_wt / "__pycache__").mkdir(parents=True, exist_ok=True)
    (int_wt / "__pycache__" / "mod.pyc").write_bytes(b"pyc")
    (int_wt / ".oh-bros-hydrate.stamp").write_text("ok\n", encoding="utf-8")
    still_clean = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert still_clean.status == "completed_ready_for_apply" and still_clean.batch_verified is True

    # (b) Ordinary untracked source file added after verification MUST invalidate resume!
    untracked_src = int_wt / "injected_untracked.py"
    untracked_src.write_text("raise RuntimeError('unverified')\n", encoding="utf-8")
    dirty_resume = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert dirty_resume.batch_verified is False
    assert dirty_resume.status == "interrupted_one_way_door"
    assert dirty_resume.interrupt is not None and dirty_resume.interrupt.reason == "delivery_gate_unmet"
    untracked_src.unlink()

    # (c) Tracked modification is NEVER ignored.
    checkpoint.write_text(clean_cp, encoding="utf-8")
    (int_wt / "one.txt").write_text("tampered tracked content\n", encoding="utf-8")
    tracked_dirty = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert tracked_dirty.batch_verified is False
    assert tracked_dirty.status == "interrupted_one_way_door"
    assert tracked_dirty.interrupt is not None and tracked_dirty.interrupt.reason == "delivery_gate_unmet"


# ── R3 #4: Tightened mode=must_pass rejects legacy exit_code=1 proof ─────────


def test_r3_rt4_legacy_checkpoint_tightened_must_pass_rejects_nonzero_exit_proof(repo, tmp_path):
    harness.contract(
        repo,
        baseline_required=False,
        require_checks="all",
        frozen_checks=[{"id": "probe", "cmd": AC.check, "mode": "no_regression"}],
    )
    db, paths = harness.db(), resolve_paths()
    run_id = "r-r3-rt4-mustpass"
    ac_noreg = AcceptanceCriterion(id="probe", text="Run local probe", check=AC.check, mode="no_regression")
    s1 = ModuleSlice(
        slice_id="one", goal="one", write_scope=["one.txt"], risk=RiskLevel.LOW, acceptance_criteria=[ac_noreg]
    )
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="legacy must_pass", slices=[s1]
    )
    _prepare_slice_task(db, run_id=run_id, request_id="one", project_root=repo, module=s1)
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

    def execute(tid: str) -> TaskExecutionResult:
        worker = tmp_path / f"wt-r3-4-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=worker, write_files={"one.txt": "ok\n"}
        )

    runtime = AutonomousDagRuntime()
    done = runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert done.status == "completed_needs_review" and done.batch_verified is True

    # Simulate a legacy checkpoint + legacy proof.json (neither has `effective_spec_digest`) + old `no_regression` proof with exit_code=1, passed=True.
    checkpoint = paths.runs_dir / run_id / "runtime_state.json"
    saved = json.loads(checkpoint.read_text(encoding="utf-8"))
    saved.pop("effective_spec_digest", None)
    legacy_cp_text = json.dumps(saved)
    checkpoint.write_text(legacy_cp_text, encoding="utf-8")
    proof_file = paths.runs_dir / run_id / "integration" / "proof.json"
    if proof_file.is_file():
        os.chmod(proof_file, 0o644)
        proof_doc = json.loads(proof_file.read_text(encoding="utf-8"))
        proof_doc.pop("effective_spec_digest", None)
        proof_file.write_text(json.dumps(proof_doc), encoding="utf-8")

    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE integration_verifications SET checks_json = ? WHERE run_id = ?",
            (json.dumps([{"id": "probe", "cmd": AC.check, "passed": True, "exit_code": 1}]), run_id),
        )

    # Tighten `.oh-bros.yaml` to add a `must_pass` gate on the same check cmd/id (or tightened separate check).
    harness.contract(
        repo,
        baseline_required=False,
        require_checks="all",
        frozen_checks=[
            {"id": "probe", "cmd": AC.check, "mode": "no_regression"},
            {"id": "strict_gate", "cmd": AC.check, "mode": "must_pass"},
        ],
    )
    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE integration_verifications SET checks_json = ? WHERE run_id = ?",
            (
                json.dumps(
                    [
                        {"id": "probe", "cmd": AC.check, "passed": True, "exit_code": 0},
                        {"id": "strict_gate", "cmd": AC.check, "passed": True, "exit_code": 1},
                    ]
                ),
                run_id,
            ),
        )

    rejected = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert rejected.batch_verified is False
    assert rejected.status == "interrupted_one_way_door"
    assert rejected.interrupt is not None and rejected.interrupt.reason == "delivery_gate_unmet"
    assert "exit_code==0" in rejected.interrupt.detail

    # Zero exit is necessary, but a legacy row still cannot attest to the original commands.
    checkpoint.write_text(legacy_cp_text, encoding="utf-8")
    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE integration_verifications SET checks_json = ? WHERE run_id = ?",
            (
                json.dumps(
                    [
                        {"id": "probe", "cmd": AC.check, "passed": True, "exit_code": 0},
                        {"id": "strict_gate", "cmd": AC.check, "passed": True, "exit_code": 0},
                    ]
                ),
                run_id,
            ),
        )
    stale = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert not stale.batch_verified and stale.interrupt is not None
    assert "fresh full verification" in stale.interrupt.detail
    checkpoint.write_text(legacy_cp_text, encoding="utf-8")
    assert harness.integrator.integrate_batch(run_id, ledger=db, paths=paths).verification_passed
    accepted = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert accepted.status == "completed_needs_review" and accepted.batch_verified is True


# ── R3 #5: Daemon worker threads do not hang on OWD or execution_failed ──────


@pytest.mark.parametrize("failure_mode", ["exception", "failed_state"])
def test_r3_rt5_execution_failed_does_not_hang_on_stalled_peer(repo, tmp_path, failure_mode):
    db, paths = harness.db(), resolve_paths()
    run_id = f"r-r3-rt5-{failure_mode.replace('_', '-')}"
    s_fail = _slice("failing", write_scope=["fail.txt"])
    s_slow = _slice("stalled", write_scope=["slow.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="bounded fail stop", slices=[s_fail, s_slow]
    )
    t_fail = _prepare_slice_task(db, run_id=run_id, request_id="failing", project_root=repo, module=s_fail)
    t_slow = _prepare_slice_task(db, run_id=run_id, request_id="stalled", project_root=repo, module=s_slow)
    tid_fail, tid_slow = str(t_fail["task_id"]), str(t_slow["task_id"])

    peer_started = Event()
    release_peer = Event()

    def execute(tid: str) -> TaskExecutionResult:
        if tid == tid_slow:
            peer_started.set()
            release_peer.wait(timeout=15.0)
            return _commit_worker_result(db, run_id=run_id, task_id=tid, worker_dir=repo)
        assert peer_started.wait(timeout=5.0)
        if failure_mode == "exception":
            raise RuntimeError("boom in worker")
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=repo, state=TaskState.FAILED, claimed_status="failed"
        )

    try:
        t0 = time.monotonic()
        state = AutonomousDagRuntime().run_plan(
            plan, ledger=db, paths=paths, executor_fn=execute, max_workers=2
        )
        elapsed = time.monotonic() - t0
        assert elapsed < 3.0, f"execution_failed blocked {elapsed:.2f}s waiting on stalled peer!"
        assert not release_peer.is_set()
        assert state.status == "interrupted_one_way_door"
        assert state.interrupt is not None and state.interrupt.reason == "execution_failed"
        assert state.interrupt.task_id == tid_fail
        saved = json.loads((paths.runs_dir / run_id / "runtime_state.json").read_text(encoding="utf-8"))
        assert saved["state"]["status"] == "interrupted_one_way_door"
        assert saved["state"]["interrupt"]["reason"] == "execution_failed"
    finally:
        release_peer.set()


@pytest.mark.parametrize("trigger_mode", ["needs_decision", "execution_failed"])
def test_r3_rt5_daemon_worker_never_blocks_python_process_exit(tmp_path, trigger_mode):
    """Subprocess with a permanently hung peer exits cleanly (rc=0) because wave workers are daemon threads."""
    script = f"""
import json, os, threading
from pathlib import Path
from oh_bros.contracts import (
    AccessMode, ClaimedReport, ObservedReport, RiskLevel, TaskBrief,
    TaskExecutionResult, TaskRole, TaskState,
)
from oh_bros.paths import OhBrosPaths, ensure_dirs
from oh_bros.runtime import AutonomousDagRuntime
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.feature_partitioner import ModuleSlice, validate_and_partition_feature

root = Path({str(tmp_path)!r}) / "sub_{trigger_mode}"
repo = root / "repo"
repo.mkdir(parents=True, exist_ok=True)
paths = OhBrosPaths(
    data_dir=root / "data",
    config_dir=root / "config",
    cache_dir=root / "cache",
    db_path=root / "data" / "oh-bros.sqlite",
    runs_dir=root / "data" / "runs",
    default_worktree_root=root / "wt",
    global_plugin_dir=root / "plugin",
)
ensure_dirs(paths)
db = Ledger(paths.db_path)
run_id = "r-sub-{trigger_mode.replace('_', '-')}"
s_fast = ModuleSlice(slice_id="fast", goal="fast", write_scope=["fast.txt"], risk=RiskLevel.LOW)
s_hung = ModuleSlice(slice_id="hung", goal="hung", write_scope=["hung.txt"], risk=RiskLevel.LOW)
plan = validate_and_partition_feature(run_id=run_id, project_root=str(repo), objective="exit", slices=[s_fast, s_hung])
t_fast, _ = db.prepare_task(
    run_id=run_id, request_id="fast", project_root=str(repo),
    brief=TaskBrief(role=TaskRole.IMPLEMENT, risk=RiskLevel.LOW, goal="fast", access=AccessMode.WRITE, write_scope=["fast.txt"]),
    agent_id="codex", family="openai", model="gpt-5", effort="high",
)
t_hung, _ = db.prepare_task(
    run_id=run_id, request_id="hung", project_root=str(repo),
    brief=TaskBrief(role=TaskRole.IMPLEMENT, risk=RiskLevel.LOW, goal="hung", access=AccessMode.WRITE, write_scope=["hung.txt"]),
    agent_id="codex", family="openai", model="gpt-5", effort="high",
)
tid_fast, tid_hung = str(t_fast["task_id"]), str(t_hung["task_id"])
hung_started = threading.Event()
forever = threading.Event()

def execute(tid: str) -> TaskExecutionResult:
    if tid == tid_hung:
        hung_started.set()
        forever.wait()  # Never released — non-daemon pool would hang interpreter shutdown!
        raise AssertionError("unreachable")
    assert hung_started.wait(timeout=5.0)
    if {trigger_mode!r} == "execution_failed":
        raise RuntimeError("fast worker crash")
    attempt, slot = db.claim_task_attempt(task_id=tid, account_key=tid, pid=os.getpid())
    res = TaskExecutionResult(
        run_id=run_id, task_id=tid, attempt=attempt, state=TaskState.NEEDS_DECISION,
        observed=ObservedReport(agent_id="codex", family="openai", cwd=str(repo), exit_code=0, duration_s=0.01),
        claimed=ClaimedReport(status="needs_decision"),
    )
    assert db.commit_attempt_result(result=res, slot_id=slot)
    return res

st = AutonomousDagRuntime().run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=2)
print(json.dumps({{"status": st.status, "reason": st.interrupt.reason if st.interrupt else None}}))
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert proc.returncode == 0, f"Subprocess failed/hung: stdout={proc.stdout!r} stderr={proc.stderr!r}"
    out = json.loads(proc.stdout.strip().splitlines()[-1])
    assert out["status"] == "interrupted_one_way_door"
    assert out["reason"] == trigger_mode


# ── R3 #6: resume_run recovers from delivery_gate_unmet after fresh proof ────


def test_r3_rt6_resume_recovers_from_delivery_gate_unmet_after_fresh_batch_proof(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    run_id = "r-r3-rt6-recover"
    s1 = _slice("one", write_scope=["one.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="recover delivery gate", slices=[s1]
    )
    _prepare_slice_task(db, run_id=run_id, request_id="one", project_root=repo, module=s1)
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

    def execute(tid: str) -> TaskExecutionResult:
        worker = tmp_path / f"wt-r3-6-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=worker, write_files={"one.txt": "ok\n"}
        )

    runtime = AutonomousDagRuntime()
    done = runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert done.status == "completed_ready_for_apply" and done.batch_verified is True

    # Trigger delivery_gate_unmet via deferred marker + new required check in .oh-bros.yaml.
    deferred_marker = paths.runs_dir / run_id / "integration" / _DEFERRED_MARKER
    deferred_marker.write_text(json.dumps({"run_id": run_id, "deferred": True}), encoding="utf-8")
    harness.contract(
        repo,
        baseline_required=False,
        require_checks="all",
        frozen_checks=[
            {"id": "extra_gate", "cmd": f"{harness.PY} probe.py extra_gate", "mode": "must_pass"},
        ],
    )
    interrupted = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert interrupted.status == "interrupted_one_way_door"
    assert interrupted.batch_verified is False
    assert interrupted.interrupt is not None and interrupted.interrupt.reason == "delivery_gate_unmet"

    # Before operator re-verifies batch, resume_run MUST stay interrupted.
    still_blocked = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert still_blocked.status == "interrupted_one_way_door"
    assert still_blocked.batch_verified is False

    # Operator re-verifies batch (clears deferred marker & produces fresh valid proof for both checks).
    batch_out = runtime_mod.integrate_batch(run_id, ledger=db, paths=paths)
    assert batch_out.verification_passed and batch_out.verification_runs_count == 1
    assert not deferred_marker.exists()

    # Now resume_run MUST detect the fresh valid proof and transition cleanly to completed_needs_review!
    recovered = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert recovered.status == "completed_needs_review"
    assert recovered.batch_verified is True
    assert recovered.interrupt is None
    assert recovered.applied_to_main is False

    # Persisted checkpoint reflects recovery and a second resume stays completed_needs_review.
    saved = json.loads((paths.runs_dir / run_id / "runtime_state.json").read_text(encoding="utf-8"))
    assert saved["state"]["status"] == "completed_needs_review"
    assert saved["state"]["batch_verified"] is True
    assert saved.get("effective_spec_digest")
    again = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert again.status == "completed_needs_review" and again.batch_verified is True


# ── R3 #7: Symlinked runtime_state.json -> dag_plan.json rejected ────────────


def test_r3_rt7_symlinked_checkpoint_to_dag_plan_rejected_for_read_and_write(repo, monkeypatch):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()
    run_id = "r-r3-rt7-sym"
    run_dir = paths.runs_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    dag_plan = run_dir / "dag_plan.json"
    sentinel_text = json.dumps({"run_id": run_id, "sentinel": "preserve_dag_plan"})
    dag_plan.write_text(sentinel_text, encoding="utf-8")
    cp = run_dir / "runtime_state.json"

    plan = PartitionPlan(run_id=run_id, project_root=str(repo), objective="sym guard", stage1_slices=[])

    # Try real OS symlink first; if platform lacks symlink privilege (e.g. non-admin Windows without Dev Mode),
    # test both resolved-target redirection (name != runtime_state.json) and is_symlink detection.
    real_symlink_created = False
    try:
        os.symlink(dag_plan, cp)
        real_symlink_created = True
    except OSError:
        real_symlink_created = False

    if real_symlink_created:
        with pytest.raises(ValueError, match="run_id_checkpoint_collision"):
            runtime.run_plan(plan, ledger=db, paths=paths)
        with pytest.raises(ValueError, match="run_id_checkpoint_collision"):
            runtime.resume_run(run_id, ledger=db, paths=paths)
        assert dag_plan.read_text(encoding="utf-8") == sentinel_text
        cp.unlink()

    # Always also verify resolved-path guard (catches any alias resolving runtime_state.json -> dag_plan.json).
    orig_resolve = Path.resolve

    def alias_to_dag_plan(self: Path, strict: bool = False) -> Path:
        if self.name == "runtime_state.json" and self.parent.name == run_id:
            return orig_resolve(dag_plan, strict=False)
        return orig_resolve(self, strict=strict)

    monkeypatch.setattr(Path, "resolve", alias_to_dag_plan)
    with pytest.raises(ValueError, match="run_id_checkpoint_collision"):
        runtime.run_plan(plan, ledger=db, paths=paths)
    with pytest.raises(ValueError, match="run_id_checkpoint_collision"):
        runtime.resume_run(run_id, ledger=db, paths=paths)
    assert dag_plan.read_text(encoding="utf-8") == sentinel_text

    # Also verify symlinked parent `run_dir` is rejected before read or write.
    monkeypatch.setattr(Path, "resolve", orig_resolve)
    orig_is_symlink = Path.is_symlink

    def fake_parent_symlink(self: Path) -> bool:
        if self.name == run_id and self.parent.resolve() == paths.runs_dir.resolve():
            return True
        return orig_is_symlink(self)

    monkeypatch.setattr(Path, "is_symlink", fake_parent_symlink)
    with pytest.raises(ValueError, match="run_id_checkpoint_collision"):
        runtime.run_plan(plan, ledger=db, paths=paths)
    with pytest.raises(ValueError, match="run_id_checkpoint_collision"):
        runtime.resume_run(run_id, ledger=db, paths=paths)
    assert dag_plan.read_text(encoding="utf-8") == sentinel_text


# ── R3 #8: Custom db_path / runs_dir outside data_dir honored in _prepare_plan


def test_r3_rt8_prepare_plan_honors_custom_db_path_and_runs_dir_outside_data_dir(
    repo, tmp_path, monkeypatch
):
    unrelated_data = tmp_path / "unrelated_data"
    custom_db_path = tmp_path / "custom_db_dir" / "separate.sqlite"
    custom_runs_dir = tmp_path / "custom_runs_dir"
    custom_paths = OhBrosPaths(
        data_dir=unrelated_data,
        config_dir=tmp_path / "cfg",
        cache_dir=tmp_path / "cache",
        db_path=custom_db_path,
        runs_dir=custom_runs_dir,
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugin",
    )
    ensure_dirs(custom_paths)
    custom_db_path.parent.mkdir(parents=True, exist_ok=True)
    custom_db = Ledger(custom_db_path)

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

    orig_mcp_resolve = mcp_server.resolve_paths
    run_id = "r-r3-rt8-custom-paths"
    s1 = _slice("alpha", write_scope=["alpha.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="custom db and runs", slices=[s1]
    )

    mapping = AutonomousDagRuntime()._resolve_task_map(plan, custom_db, paths=custom_paths)
    assert set(mapping.keys()) == {"alpha"}
    assert len(custom_db.list_tasks(run_id)) == 1
    assert (custom_runs_dir / run_id / "dag_plan.json").is_file()
    # Neither default data_dir/oh-bros.sqlite nor data_dir/runs should have been written!
    assert not (unrelated_data / "oh-bros.sqlite").exists()
    assert not (unrelated_data / "runs" / run_id / "dag_plan.json").exists()
    # resolve_paths binding restored cleanly.
    assert mcp_server.resolve_paths is orig_mcp_resolve


# ── R3 #9: Clock covers setup before _resolve_task_map & matches disk JSON ───


def test_r3_rt9_clock_covers_setup_and_persisted_checkpoint_matches_returned_state(
    repo, tmp_path, monkeypatch
):
    db, paths = harness.db(), resolve_paths()
    run_id = "r-r3-rt9-clock-setup"
    s1, s2 = _slice("first", write_scope=["first.txt"]), _slice("second", "first", write_scope=["second.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="setup clock", slices=[s1, s2]
    )
    t1 = _prepare_slice_task(db, run_id=run_id, request_id="first", project_root=repo, module=s1)
    t2 = _prepare_slice_task(
        db, run_id=run_id, request_id="second", project_root=repo, module=s2, depends_on_task_ids=[str(t1["task_id"])]
    )
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

    orig_resolve_map = AutonomousDagRuntime._resolve_task_map
    resolve_delay_enabled = True

    def slow_resolve_map(self, *args, **kwargs):
        if resolve_delay_enabled:
            time.sleep(0.05)
        return orig_resolve_map(self, *args, **kwargs)

    monkeypatch.setattr(AutonomousDagRuntime, "_resolve_task_map", slow_resolve_map)

    crash_second = True

    def execute(tid: str) -> TaskExecutionResult:
        if tid == str(t2["task_id"]) and crash_second:
            raise SystemExit("crash before second")
        worker = tmp_path / f"wt-r3-9-{tid}"
        shutil.copytree(repo, worker)
        fname = "first.txt" if tid == str(t1["task_id"]) else "second.txt"
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=worker, write_files={fname: "ok\n"}
        )

    runtime = AutonomousDagRuntime()
    with pytest.raises(SystemExit, match="crash before second"):
        runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)

    cp_path = paths.runs_dir / run_id / "runtime_state.json"
    pre_disk = json.loads(cp_path.read_text(encoding="utf-8"))
    # The 50ms setup delay in `_resolve_task_map` BEFORE execution MUST be captured in dead_air_s!
    assert float(pre_disk["state"]["dead_air_s"]) >= 0.04

    # On resume_run, another 50ms setup delay MUST ALSO accumulate, and final disk JSON MUST match returned state.
    crash_second = False
    final_state = runtime.resume_run(run_id, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    final_disk = json.loads(cp_path.read_text(encoding="utf-8"))
    assert final_state.status == "completed_ready_for_apply" and final_state.batch_verified is True
    assert final_state.dead_air_s >= 0.08
    assert final_disk["state"]["wall_clock_s"] == final_state.wall_clock_s
    assert final_disk["state"]["active_worker_s"] == final_state.active_worker_s
    assert final_disk["state"]["dead_air_s"] == final_state.dead_air_s
    assert final_disk["state"]["dead_air_ratio"] == final_state.dead_air_ratio
    assert final_disk["active_worker_s"] == final_state.active_worker_s


# ── R4 #1: Windows trailing-dot / whitespace path segments rejected ──────────


@pytest.mark.parametrize(
    "bad_path",
    [
        "src/oh_bros/runtime.py.",
        "src/oh_bros/runtime.py..",
        "src/oh_bros/runtime.py ",
        "src/oh_bros/runtime.py. ",
        "src/oh_bros/runtime.py\t",
        "src/oh_bros/dir./file.py",
        "src/oh_bros/dir /file.py",
        "src\\oh_bros\\runtime.py.",
        "src/oh_bros/...",
        "src/oh_bros/dir./../file.py",
    ],
)
def test_r4_fp1_rejects_windows_trailing_dot_and_whitespace_segments(tmp_path, bad_path):
    with pytest.raises(ValueError, match="invalid_write_scope"):
        validate_and_partition_feature(
            run_id="r-r4-fp1-scope",
            project_root=str(tmp_path),
            objective="reject trailing dot/whitespace in write_scope",
            slices=[
                _slice("left", write_scope=["src/oh_bros/runtime.py"]),
                _slice("right", write_scope=[bad_path]),
            ],
        )
    stage = ContractStageSpec(slice_id="stage0", goal="contract", contract_paths=[bad_path])
    with pytest.raises(ValueError, match="invalid_contract_path"):
        validate_and_partition_feature(
            run_id="r-r4-fp1-contract",
            project_root=str(tmp_path),
            objective="reject trailing dot/whitespace in contract_paths",
            slices=[_slice("one", write_scope=["safe.py"])],
            contract_stage=stage,
        )


def test_r4_fp1_valid_dot_and_dotdot_segments_still_normalize(tmp_path):
    stage = ContractStageSpec(
        slice_id="stage0",
        goal="contract",
        contract_paths=["./contracts/../contracts/api.py", ".oh-bros.yaml"],
    )
    plan = validate_and_partition_feature(
        run_id="r-r4-fp1-ok",
        project_root=str(tmp_path),
        objective="valid dot normalization",
        slices=[_slice("one", write_scope=["./src/oh_bros/../oh_bros/runtime.py"])],
        contract_stage=stage,
    )
    assert plan.stage0_contract is not None
    assert plan.stage0_contract.contract_paths == ["contracts/api.py", ".oh-bros.yaml"]
    assert plan.stage1_slices[0].write_scope == ["src/oh_bros/runtime.py"]


# ── R4 #2: Consecutive resume_run preserves proof_meta & rejects stale proof ─


def test_r4_rt2_consecutive_resume_keeps_rejecting_stale_frozen_paths_proof_until_fresh_batch(
    repo, tmp_path
):
    harness.contract(
        repo,
        baseline_required=False,
        require_checks="all",
        frozen_checks=[
            {"id": "gate", "cmd": AC.check, "mode": "must_pass", "frozen_paths": []},
        ],
    )
    db, paths = harness.db(), resolve_paths()
    run_id = "r-r4-rt2-consecutive"
    s1 = _slice("one", write_scope=["one.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="frozen_paths staleness", slices=[s1]
    )
    _prepare_slice_task(db, run_id=run_id, request_id="one", project_root=repo, module=s1)
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

    def execute(tid: str) -> TaskExecutionResult:
        worker = tmp_path / f"wt-r4-2-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=worker, write_files={"one.txt": "ok\n"}
        )

    runtime = AutonomousDagRuntime()
    done = runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert done.status == "completed_needs_review" and done.batch_verified is True

    checkpoint = paths.runs_dir / run_id / "runtime_state.json"
    before_cp = json.loads(checkpoint.read_text(encoding="utf-8"))
    orig_eff_digest = before_cp.get("effective_spec_digest")
    assert isinstance(orig_eff_digest, str) and orig_eff_digest
    assert before_cp.get("proof_created_at")
    assert before_cp.get("proof_fingerprint")

    # Mutate ONLY `frozen_paths` on the existing check (keeping effective_checks id/cmd/mode identical!).
    harness.contract(
        repo,
        baseline_required=False,
        require_checks="all",
        frozen_checks=[
            {"id": "gate", "cmd": AC.check, "mode": "must_pass", "frozen_paths": ["probe.py"]},
        ],
    )

    # 1st resume_run detects effective_spec_digest mismatch, interrupts, AND preserves proof_meta!
    res1 = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert res1.status == "interrupted_one_way_door"
    assert res1.batch_verified is False
    assert res1.interrupt is not None and res1.interrupt.reason == "delivery_gate_unmet"
    assert "effective_spec_digest changed" in res1.interrupt.detail
    after_res1_cp = json.loads(checkpoint.read_text(encoding="utf-8"))
    assert after_res1_cp.get("effective_spec_digest") == orig_eff_digest
    assert after_res1_cp.get("proof_created_at") == before_cp.get("proof_created_at")
    assert after_res1_cp.get("proof_fingerprint") == before_cp.get("proof_fingerprint")

    # 2nd and 3rd consecutive resume_run calls WITHOUT fresh integrate_batch MUST stay rejected!
    for _ in range(2):
        res_again = runtime.resume_run(run_id, ledger=db, paths=paths)
        assert res_again.status == "interrupted_one_way_door"
        assert res_again.batch_verified is False
        assert res_again.interrupt is not None and res_again.interrupt.reason == "delivery_gate_unmet"

    # Once operator runs a fresh integrate_batch under the updated frozen_paths, resume_run recovers cleanly.
    batch_out = runtime_mod.integrate_batch(run_id, ledger=db, paths=paths)
    assert batch_out.verification_passed and batch_out.verification_runs_count == 1

    recovered = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert recovered.status == "completed_needs_review"
    assert recovered.batch_verified is True
    assert recovered.interrupt is None
    assert recovered.applied_to_main is False

    recovered_cp = json.loads(checkpoint.read_text(encoding="utf-8"))
    assert recovered_cp.get("effective_spec_digest") != orig_eff_digest
    stable = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert stable.status == "completed_needs_review" and stable.batch_verified is True

    # Explicit mismatched effective_spec_digest inside proof.json also fails closed.
    proof_file = paths.runs_dir / run_id / "integration" / "proof.json"
    proof_doc = json.loads(proof_file.read_text(encoding="utf-8"))
    os.chmod(proof_file, 0o600)
    proof_doc["effective_spec_digest"] = "stale-digest-in-proof-json"
    proof_file.write_text(json.dumps(proof_doc), encoding="utf-8")
    tampered_proof = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert tampered_proof.status == "interrupted_one_way_door"
    assert tampered_proof.batch_verified is False
    assert tampered_proof.interrupt is not None and tampered_proof.interrupt.reason == "delivery_gate_unmet"


# ── R4 #3: Zero-check proof (passed=true, checks=[]) rejected for write tasks


def test_r4_rt3_resume_rejects_zero_check_proof_for_write_tasks(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()

    # (a) Write plan with zero configured checks and a legacy passed=true, checks=[] proof.
    run_checkless = "r-r4-rt3-checkless"
    s_no_ac = ModuleSlice(
        slice_id="one",
        goal="one",
        write_scope=["one.txt"],
        risk=RiskLevel.LOW,
        acceptance_criteria=[],
    )
    plan_no_ac = validate_and_partition_feature(
        run_id=run_checkless, project_root=str(repo), objective="zero checks", slices=[s_no_ac]
    )
    t_no_ac = _prepare_slice_task(
        db, run_id=run_checkless, request_id="one", project_root=repo, module=s_no_ac
    )
    tid_no_ac = str(t_no_ac["task_id"])
    shutil.copytree(repo, paths.runs_dir / run_checkless / "baseline_snapshot", dirs_exist_ok=True)
    worker = tmp_path / "wt-r4-3-checkless"
    shutil.copytree(repo, worker)
    _commit_worker_result(
        db, run_id=run_checkless, task_id=tid_no_ac, worker_dir=worker, write_files={"one.txt": "ok\n"}
    )
    row_no_ac = db.get_task(tid_no_ac)
    assert row_no_ac is not None
    db.record_decision(
        run_id=run_checkless,
        task_id=tid_no_ac,
        expected_revision=int(row_no_ac["revision"]),
        decision=DecisionKind.ACCEPT,
    )
    # Legacy per-accept integration with zero checks writes a passed=True, checks=[] row!
    legacy_out = runtime_mod.integrate_accepted_tasks(
        run_checkless, ledger=db, paths=paths, defer_verification=False
    )
    assert legacy_out.verification_passed is True and legacy_out.verification_runs_count == 0
    rows_verif = db.list_integration_verifications(run_checkless)
    assert rows_verif and bool(rows_verif[-1]["passed"]) and json.loads(rows_verif[-1]["checks_json"]) == []

    # Checkpoint claiming completed_ready_for_apply + batch_verified=True MUST be rejected!
    cp_no_ac = paths.runs_dir / run_checkless / "runtime_state.json"
    cp_no_ac.parent.mkdir(parents=True, exist_ok=True)
    cp_no_ac.write_text(
        json.dumps(
            {
                "run_id": run_checkless,
                "plan": plan_no_ac.model_dump(mode="json"),
                "task_map": {"one": tid_no_ac},
                "state": DagRunState(
                    run_id=run_checkless,
                    status="completed_ready_for_apply",
                    completed_tasks=[tid_no_ac],
                    merged_tasks=[tid_no_ac],
                    batch_verified=True,
                ).model_dump(mode="json"),
            }
        ),
        encoding="utf-8",
    )
    rejected1 = runtime.resume_run(run_checkless, ledger=db, paths=paths)
    assert rejected1.status == "interrupted_one_way_door"
    assert rejected1.batch_verified is False
    assert rejected1.interrupt is not None and rejected1.interrupt.reason == "delivery_gate_unmet"

    # A 2nd resume_run from delivery_gate_unmet MUST ALSO keep rejecting the zero-check proof!
    rejected2 = runtime.resume_run(run_checkless, ledger=db, paths=paths)
    assert rejected2.status == "interrupted_one_way_door"
    assert rejected2.batch_verified is False
    assert rejected2.interrupt is not None and rejected2.interrupt.reason == "delivery_gate_unmet"

    # (b) Write plan WITH checks whose ledger proof row has checks_json='[]' MUST also fail closed.
    run_empty_checks = "r-r4-rt3-empty-json"
    s_ac = _slice("one", write_scope=["one.txt"])
    plan_ac = validate_and_partition_feature(
        run_id=run_empty_checks, project_root=str(repo), objective="empty checks json", slices=[s_ac]
    )
    _prepare_slice_task(db, run_id=run_empty_checks, request_id="one", project_root=repo, module=s_ac)
    shutil.copytree(repo, paths.runs_dir / run_empty_checks / "baseline_snapshot", dirs_exist_ok=True)

    def exec_ac(tid: str) -> TaskExecutionResult:
        wt = tmp_path / f"wt-r4-3-ac-{tid}"
        shutil.copytree(repo, wt)
        return _commit_worker_result(
            db, run_id=run_empty_checks, task_id=tid, worker_dir=wt, write_files={"one.txt": "ok\n"}
        )

    done_ac = runtime.run_plan(plan_ac, ledger=db, paths=paths, executor_fn=exec_ac, max_workers=1)
    assert done_ac.status == "completed_ready_for_apply" and done_ac.batch_verified is True

    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE integration_verifications SET checks_json = '[]' WHERE run_id = ?",
            (run_empty_checks,),
        )
    rejected_empty = runtime.resume_run(run_empty_checks, ledger=db, paths=paths)
    assert rejected_empty.status == "interrupted_one_way_door"
    assert rejected_empty.batch_verified is False
    assert rejected_empty.interrupt is not None and rejected_empty.interrupt.reason == "delivery_gate_unmet"


# ── R4 #4: Header-only truncated diff & non-doc extensions fail closed ───────


@pytest.mark.parametrize(
    "truncated_diff",
    [
        "diff --git a/pkg/api.py b/pkg/api.py\n",
        "diff --git a/pkg/api.py b/pkg/api.py\nindex 1111111..2222222 100644\n",
        "diff --git a/pkg/api.py b/pkg/api.py\n--- a/pkg/api.py\n+++ b/pkg/api.py\n",
        (
            "diff --git a/README.md b/README.md\n"
            "--- a/README.md\n"
            "+++ b/README.md\n"
            "@@ -1,1 +1,2 @@\n"
            " # Docs\n"
            "+Updated\n"
            "diff --git a/pkg/api.py b/pkg/api.py\n"
        ),
    ],
)
def test_r4_rt4_header_only_truncated_diff_fails_closed(truncated_diff):
    brief = TaskBrief(
        goal="update api",
        risk=RiskLevel.LOW,
        write_scope=["pkg/**", "README.md"],
        access=AccessMode.WRITE,
    )
    row = {"task_id": "t-r4-4", "state": "succeeded"}
    res = detect_one_way_door(
        task_row=row,
        observed=_obs(diff_files=["pkg/api.py", "README.md"]),
        brief=brief,
        contract_paths=["pkg/other.py"],
        diff_text=truncated_diff,
    )
    assert res is not None and res.reason == "uncontracted_api_or_security"
    assert res.escalation_payload.get("missing_diff_evidence") is True
    assert "pkg/api.py" in res.escalation_payload.get("uncovered_paths", [])


@pytest.mark.parametrize(
    "non_doc_path",
    [
        "scripts/hook.lua",
        "src/core.zig",
        "config/settings.toml",
        "db/schema.sql",
        "Makefile",
    ],
)
def test_r4_rt4_non_doc_extensions_missing_diff_fail_closed_while_pure_docs_allowed(non_doc_path):
    brief = TaskBrief(
        goal="edit non-doc file",
        risk=RiskLevel.LOW,
        write_scope=[non_doc_path, "docs/**"],
        access=AccessMode.WRITE,
    )
    row = {"task_id": "t-r4-4-ext", "state": "succeeded"}
    missing = detect_one_way_door(
        task_row=row,
        observed=_obs(diff_files=[non_doc_path]),
        brief=brief,
        contract_paths=["pkg/other.py"],
    )
    assert missing is not None and missing.reason == "uncontracted_api_or_security"
    assert missing.escalation_payload.get("missing_diff_evidence") is True
    assert non_doc_path in missing.escalation_payload.get("uncovered_paths", [])

    # Valid diff body (hunk or structured empty new/deleted/pure-rename record) covers the non-doc file cleanly.
    valid_bodies = [
        f"diff --git a/{non_doc_path} b/{non_doc_path}\n--- a/{non_doc_path}\n+++ b/{non_doc_path}\n@@ -1,1 +1,2 @@\n a\n+b\n",
        f"diff --git a/{non_doc_path} b/{non_doc_path}\nnew file mode 100644\nindex 0000000..e69de29\n",
        f"diff --git a/{non_doc_path} b/{non_doc_path}\ndeleted file mode 100644\nindex e69de29..0000000\n",
        f"diff --git a/old_name b/{non_doc_path}\nsimilarity index 100%\nrename from old_name\nrename to {non_doc_path}\n",
    ]
    for body in valid_bodies:
        ok = detect_one_way_door(
            task_row=row,
            observed=_obs(diff_files=[non_doc_path]),
            brief=brief,
            contract_paths=["pkg/other.py"],
            diff_text=body,
        )
        assert ok is None

    # Binary diff summaries on uncontracted non-asset source/config files fail closed (R9 #2),
    # while genuine binary assets still pass cleanly.
    bin_source = detect_one_way_door(
        task_row=row,
        observed=_obs(diff_files=[non_doc_path]),
        brief=brief,
        contract_paths=["pkg/other.py"],
        diff_text=f"diff --git a/{non_doc_path} b/{non_doc_path}\nBinary files a/{non_doc_path} and b/{non_doc_path} differ\n",
    )
    assert bin_source is not None and bin_source.reason == "uncontracted_api_or_security"
    assert (
        detect_one_way_door(
            task_row=row,
            observed=_obs(diff_files=["assets/logo.png"]),
            brief=TaskBrief(goal="update asset", risk=RiskLevel.LOW, write_scope=["assets/logo.png"], access=AccessMode.WRITE),
            contract_paths=["pkg/other.py"],
            diff_text="diff --git a/assets/logo.png b/assets/logo.png\nBinary files a/assets/logo.png and b/assets/logo.png differ\n",
        )
        is None
    )

    # Pure doc files remain allowed without diff body.
    for doc_path in ("README.md", "CHANGELOG.markdown", "docs/guide.rst", "notes.txt", "spec.adoc"):
        doc_brief = TaskBrief(goal="update docs", risk=RiskLevel.LOW, write_scope=[doc_path], access=AccessMode.WRITE)
        assert (
            detect_one_way_door(
                task_row=row,
                observed=_obs(diff_files=[doc_path]),
                brief=doc_brief,
                contract_paths=["pkg/other.py"],
            )
            is None
        )


# ── R4 #5: _bind_existing_task enforces allow_dependency_changes ─────────────


def test_r4_rt5_task_binding_rejects_allow_dependency_changes_mismatch(repo):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()

    # (a) Stage 1 ordinary slice MUST reject an existing task with allow_dependency_changes=True.
    run_id = "r-r4-rt5-dep-flag"
    s1 = _slice("normal", write_scope=["pkg/a.py"], risk=RiskLevel.LOW)
    t_dep, _ = db.prepare_task(
        run_id=run_id,
        request_id="normal",
        project_root=str(repo),
        brief=TaskBrief(
            role=s1.role,
            risk=s1.risk,
            goal=s1.goal,
            access=s1.access,
            write_scope=list(s1.write_scope),
            acceptance_criteria=list(s1.acceptance_criteria),
            allow_dependency_changes=True,
        ),
        agent_id="codex",
        family="openai",
        model="gpt-5",
        effort="high",
    )
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="dep flag guard", slices=[s1]
    )
    with pytest.raises(ValueError, match="task_binding_mismatch.*allow_dependency_changes"):
        runtime._resolve_task_map(plan, db)
    with pytest.raises(ValueError, match="task_binding_mismatch.*allow_dependency_changes"):
        runtime.run_plan(plan, ledger=db, paths=paths)
    assert (
        runtime._task_matches_slice(
            t_dep,
            run_id=run_id,
            expected_access=s1.access,
            expected_write_scope=s1.write_scope,
            expected_role=s1.role,
            expected_risk=s1.risk,
        )
        is False
    )

    # (b) Stage 0 contract slice ALSO rejects an existing task with allow_dependency_changes=True.
    run_s0 = "r-r4-rt5-stage0-dep-flag"
    stage0 = ContractStageSpec(
        slice_id="s0", goal="contract", contract_paths=["api.py"], acceptance_criteria=[AC], risk=RiskLevel.HIGH
    )
    db.prepare_task(
        run_id=run_s0,
        request_id="s0",
        project_root=str(repo),
        brief=TaskBrief(
            role=TaskRole.IMPLEMENT,
            risk=stage0.risk,
            goal=stage0.goal,
            access=AccessMode.WRITE,
            write_scope=list(stage0.contract_paths),
            acceptance_criteria=list(stage0.acceptance_criteria),
            allow_dependency_changes=True,
        ),
        agent_id="codex",
        family="openai",
        model="gpt-5",
        effort="high",
    )
    plan_s0 = validate_and_partition_feature(
        run_id=run_s0,
        project_root=str(repo),
        objective="stage0 dep flag guard",
        slices=[_slice("impl", write_scope=["impl.py"])],
        contract_stage=stage0,
    )
    with pytest.raises(ValueError, match="task_binding_mismatch.*allow_dependency_changes"):
        runtime._resolve_task_map(plan_s0, db)


# ── R4 #6: Exact scratch allowlist rejects `.oh-bros-local/settings.py` ──────


def test_r4_rt6_git_worktree_unclean_rejects_arbitrary_oh_bros_prefixed_paths(repo, tmp_path):
    from oh_bros.workspace import integrator as integrator_mod

    base = _init_git_repo(repo)
    db, paths = harness.db(), resolve_paths()
    run_id = "r-r4-rt6-scratch-exact"
    s1 = _slice("one", write_scope=["one.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="exact scratch allowlist", slices=[s1]
    )
    _prepare_slice_task(
        db, run_id=run_id, request_id="one", project_root=repo, module=s1, base_commit=base
    )

    def execute(tid: str) -> TaskExecutionResult:
        wt = tmp_path / f"git-wt-r4-6-{tid}"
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
    done = runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert done.status == "completed_ready_for_apply" and done.batch_verified is True

    run_row = db.get_run(run_id)
    assert run_row is not None and run_row["integration_worktree"]
    int_wt = Path(str(run_row["integration_worktree"]))

    # Arbitrary `.oh-bros-*` path MUST be rejected identically by both integrator.py and runtime.py!
    rogue = int_wt / ".oh-bros-local" / "settings.py"
    rogue.parent.mkdir(parents=True, exist_ok=True)
    rogue.write_text("DEBUG = True\n", encoding="utf-8")
    assert any(".oh-bros-local/settings.py" in entry for entry in integrator_mod._unexpected_git_status(int_wt))
    assert any(".oh-bros-local/settings.py" in entry for entry in runtime_mod._git_worktree_unclean(int_wt))

    rejected = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert rejected.status == "interrupted_one_way_door"
    assert rejected.batch_verified is False
    assert rejected.interrupt is not None and rejected.interrupt.reason == "delivery_gate_unmet"
    shutil.rmtree(rogue.parent)

    # Exact allowlisted scratch entries remain tolerated by both integrator.py and runtime.py.
    for rel in (
        ".venv/lib/marker.py",
        "node_modules/pkg/index.js",
        "__pycache__/mod.pyc",
        ".pytest_cache/v/cache/stepwise",
        ".mypy_cache/3.12/mod.meta.json",
        ".ruff_cache/CACHEDIR.TAG",
        ".hypothesis/examples/sample",
        ".oh-bros-cargo-target/debug/out",
        ".oh-bros-hydrate.stamp",
    ):
        target = int_wt / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("scratch\n", encoding="utf-8")
    assert integrator_mod._unexpected_git_status(int_wt) == []
    assert runtime_mod._git_worktree_unclean(int_wt) == []

    recovered = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert recovered.status == "completed_ready_for_apply" and recovered.batch_verified is True


# ── R5 #1: Truncated hunk header & mid-hunk diff fail closed ─────────────────


@pytest.mark.parametrize(
    "truncated_hunk_diff",
    [
        # Truncated right after single-line hunk header (0 body lines)
        "diff --git a/pkg/api.py b/pkg/api.py\n--- a/pkg/api.py\n+++ b/pkg/api.py\n@@ -1 +1 @@\n",
        # Truncated right after hunk header with trailing blank line (must NOT satisfy context count)
        "diff --git a/pkg/api.py b/pkg/api.py\n--- a/pkg/api.py\n+++ b/pkg/api.py\n@@ -1 +1 @@\n\n",
        # Truncated mid-hunk (declares 3 old / 3 new lines, only 1 line present)
        (
            "diff --git a/pkg/api.py b/pkg/api.py\n"
            "--- a/pkg/api.py\n"
            "+++ b/pkg/api.py\n"
            "@@ -1,3 +1,3 @@\n"
            " def _internal():\n"
        ),
        # Truncated mid-hunk-header
        "diff --git a/pkg/api.py b/pkg/api.py\n--- a/pkg/api.py\n+++ b/pkg/api.py\n@@ -1,3",
        # Zero-count empty hunk header
        "diff --git a/pkg/api.py b/pkg/api.py\n--- a/pkg/api.py\n+++ b/pkg/api.py\n@@ -0,0 +0,0 @@\n",
        # First hunk complete, second hunk truncated mid-hunk
        (
            "diff --git a/pkg/api.py b/pkg/api.py\n"
            "--- a/pkg/api.py\n"
            "+++ b/pkg/api.py\n"
            "@@ -1 +1 @@\n"
            "-# old\n"
            "+# new\n"
            "@@ -10,2 +10,2 @@\n"
            " def _helper():\n"
        ),
        # Truncated hunk immediately followed by another file's diff section
        (
            "diff --git a/pkg/api.py b/pkg/api.py\n"
            "--- a/pkg/api.py\n"
            "+++ b/pkg/api.py\n"
            "@@ -1 +1 @@\n"
            "diff --git a/README.md b/README.md\n"
            "--- a/README.md\n"
            "+++ b/README.md\n"
            "@@ -1,1 +1,2 @@\n"
            " # Docs\n"
            "+Updated\n"
        ),
        # Premature file markers inside an incomplete hunk
        (
            "--- a/pkg/api.py\n"
            "+++ b/pkg/api.py\n"
            "@@ -1 +1 @@\n"
            "--- a/pkg/other.py\n"
            "+++ b/pkg/other.py\n"
        ),
        # Only no-newline marker after hunk header (0 body lines)
        (
            "diff --git a/pkg/api.py b/pkg/api.py\n"
            "--- a/pkg/api.py\n"
            "+++ b/pkg/api.py\n"
            "@@ -1 +1 @@\n"
            "\\ No newline at end of file\n"
        ),
        # Extra body line exceeding declared hunk count
        (
            "diff --git a/pkg/api.py b/pkg/api.py\n"
            "--- a/pkg/api.py\n"
            "+++ b/pkg/api.py\n"
            "@@ -1 +1 @@\n"
            "-x = 1\n"
            "+x = 2\n"
            "+x = 3\n"
        ),
    ],
)
def test_r5_rt1_truncated_hunk_header_or_mid_hunk_diff_fails_closed(truncated_hunk_diff):
    brief = TaskBrief(
        goal="update internal helper",
        risk=RiskLevel.LOW,
        write_scope=["pkg/**", "README.md"],
        access=AccessMode.WRITE,
    )
    row = {"task_id": "t-r5-1", "state": "succeeded"}
    res = detect_one_way_door(
        task_row=row,
        observed=_obs(diff_files=["pkg/api.py"]),
        brief=brief,
        contract_paths=["pkg/other.py"],
        diff_text=truncated_hunk_diff,
    )
    assert res is not None and res.reason == "uncontracted_api_or_security"
    assert res.escalation_payload.get("missing_diff_evidence") is True
    assert "pkg/api.py" in res.escalation_payload.get("uncovered_paths", [])


@pytest.mark.parametrize(
    "complete_safe_diff",
    [
        # Standard complete hunk with harmless internal comment edit
        (
            "diff --git a/pkg/api.py b/pkg/api.py\n"
            "--- a/pkg/api.py\n"
            "+++ b/pkg/api.py\n"
            "@@ -1,3 +1,3 @@\n"
            " def _internal():\n"
            "-    # old comment\n"
            "+    # updated comment\n"
            "     return 1\n"
        ),
        # Complete hunk with blank context line (" ") and no-newline markers
        (
            "diff --git a/pkg/api.py b/pkg/api.py\n"
            "--- a/pkg/api.py\n"
            "+++ b/pkg/api.py\n"
            "@@ -1,3 +1,3 @@\n"
            " def _internal():\n"
            " \n"
            "-    return 1\n"
            "\\ No newline at end of file\n"
            "+    return 2\n"
            "\\ No newline at end of file\n"
        ),
        # New file with complete 0-old hunk
        (
            "diff --git a/pkg/api.py b/pkg/api.py\n"
            "new file mode 100644\n"
            "--- /dev/null\n"
            "+++ b/pkg/api.py\n"
            "@@ -0,0 +1,2 @@\n"
            "+def _internal():\n"
            "+    return 1\n"
        ),
    ],
)
def test_r5_rt1_complete_valid_harmless_diff_still_passes_cleanly(complete_safe_diff):
    brief = TaskBrief(
        goal="update internal helper",
        risk=RiskLevel.LOW,
        write_scope=["pkg/**"],
        access=AccessMode.WRITE,
    )
    row = {"task_id": "t-r5-1-ok", "state": "succeeded"}
    res = detect_one_way_door(
        task_row=row,
        observed=_obs(diff_files=["pkg/api.py"]),
        brief=brief,
        contract_paths=["pkg/other.py"],
        diff_text=complete_safe_diff,
    )
    assert res is None


# ── R5 #2: Resuming SUCCEEDED task without valid observed fails closed ───────


def test_r5_rt2_resume_succeeded_task_missing_or_stale_observed_refuses_auto_accept(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()

    # (a) SUCCEEDED task with result_json='{"attempt": 1}' (missing observed) MUST fail closed.
    run_id = "r-r5-rt2-missing-obs"
    s1 = _slice("first", write_scope=["first.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="missing observed guard", slices=[s1]
    )
    t1 = _prepare_slice_task(db, run_id=run_id, request_id="first", project_root=repo, module=s1)
    tid1 = str(t1["task_id"])
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)
    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET state = ?, attempt = ?, result_json = ? WHERE task_id = ?",
            (TaskState.SUCCEEDED.value, 1, json.dumps({"attempt": 1}), tid1),
        )

    checkpoint = paths.runs_dir / run_id / "runtime_state.json"
    checkpoint.parent.mkdir(parents=True, exist_ok=True)
    checkpoint.write_text(
        json.dumps(
            {
                "run_id": run_id,
                "plan": plan.model_dump(mode="json"),
                "task_map": {"first": tid1},
                "state": DagRunState(run_id=run_id, status="running").model_dump(mode="json"),
            }
        ),
        encoding="utf-8",
    )

    called: list[str] = []

    def execute(tid: str) -> TaskExecutionResult:
        called.append(tid)
        worker = tmp_path / f"wt-r5-2-{tid}-{len(called)}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=worker, write_files={"first.txt": "verified\n"}
        )

    interrupted = runtime.resume_run(run_id, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert interrupted.status == "interrupted_one_way_door"
    assert interrupted.batch_verified is False
    assert interrupted.interrupt is not None
    assert interrupted.interrupt.reason == "delivery_gate_unmet"
    assert interrupted.interrupt.task_id == tid1
    assert called == []
    row_after = db.get_task(tid1)
    assert row_after is not None and row_after["state"] == TaskState.SUCCEEDED.value

    # Re-calling resume_run before operator resolution stays interrupted and still does not accept.
    still_blocked = runtime.resume_run(run_id, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert still_blocked.status == "interrupted_one_way_door"
    assert still_blocked.interrupt is not None and still_blocked.interrupt.reason == "delivery_gate_unmet"
    assert called == []
    assert db.get_task(tid1)["state"] == TaskState.SUCCEEDED.value

    # Operator resolves via CONTINUE (resets task to PREPARED) -> resume_run re-executes and completes cleanly.
    db.record_decision(
        run_id=run_id,
        task_id=tid1,
        expected_revision=int(db.get_task(tid1)["revision"]),
        decision=DecisionKind.CONTINUE,
        feedback="Re-run with full observed evidence",
    )
    recovered = runtime.resume_run(run_id, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert recovered.status == "completed_ready_for_apply"
    assert recovered.batch_verified is True
    assert called == [tid1]

    # (b) Attempt-mismatched result_json (attempt=2 row holding attempt=1 observed) MUST also fail closed.
    run_stale = "r-r5-rt2-stale-attempt"
    plan_stale = validate_and_partition_feature(
        run_id=run_stale, project_root=str(repo), objective="stale attempt guard", slices=[s1]
    )
    t_stale = _prepare_slice_task(db, run_id=run_stale, request_id="first", project_root=repo, module=s1)
    tid_stale = str(t_stale["task_id"])
    w_stale = tmp_path / "wt-r5-2-stale"
    shutil.copytree(repo, w_stale)
    _commit_worker_result(
        db, run_id=run_stale, task_id=tid_stale, worker_dir=w_stale, write_files={"first.txt": "v1\n"}
    )
    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET state = ?, attempt = ? WHERE task_id = ?",
            (TaskState.SUCCEEDED.value, 2, tid_stale),
        )
    cp_stale = paths.runs_dir / run_stale / "runtime_state.json"
    cp_stale.parent.mkdir(parents=True, exist_ok=True)
    cp_stale.write_text(
        json.dumps(
            {
                "run_id": run_stale,
                "plan": plan_stale.model_dump(mode="json"),
                "task_map": {"first": tid_stale},
                "state": DagRunState(run_id=run_stale, status="running").model_dump(mode="json"),
            }
        ),
        encoding="utf-8",
    )
    stale_res = runtime.resume_run(run_stale, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert stale_res.status == "interrupted_one_way_door"
    assert stale_res.interrupt is not None
    assert stale_res.interrupt.reason == "delivery_gate_unmet"
    assert stale_res.interrupt.task_id == tid_stale
    assert db.get_task(tid_stale)["state"] == TaskState.SUCCEEDED.value


# ── R5 #3: Resume proof check passes strict=True to _integrated_changed_files


def test_r5_rt3_resume_proof_check_fails_closed_when_integrated_changed_files_fails(
    repo, tmp_path, monkeypatch
):
    from oh_bros.workspace import integrator as integrator_mod

    base = _init_git_repo(repo)
    db, paths = harness.db(), resolve_paths()
    run_id = "r-r5-rt3-strict-changed"
    s1 = _slice("one", write_scope=["one.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="strict changed files on resume", slices=[s1]
    )
    _prepare_slice_task(
        db, run_id=run_id, request_id="one", project_root=repo, module=s1, base_commit=base
    )

    def execute(tid: str) -> TaskExecutionResult:
        wt = tmp_path / f"git-wt-r5-3-{tid}"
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
    done = runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert done.status == "completed_ready_for_apply" and done.batch_verified is True

    checkpoint = paths.runs_dir / run_id / "runtime_state.json"
    clean_cp = checkpoint.read_text(encoding="utf-8")

    # (a) Fail `git diff --name-only` inside integrator._git: proves runtime passes `strict=True`!
    orig_git = integrator_mod._git

    def failing_diff_git(cwd: Path, *args: str, **kwargs):
        if args and args[0] == "diff" and "--name-only" in args:
            raise RuntimeError("simulated git diff failure")
        return orig_git(cwd, *args, **kwargs)

    monkeypatch.setattr(integrator_mod, "_git", failing_diff_git)
    ok_git, _meta_git, reason_git = AutonomousDagRuntime._verify_integration_proof(
        run_id, ledger=db, paths=paths
    )
    assert ok_git is False
    assert "failed to inspect integrated changed files" in reason_git

    res_git = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert res_git.status == "interrupted_one_way_door"
    assert res_git.batch_verified is False
    assert res_git.interrupt is not None and res_git.interrupt.reason == "delivery_gate_unmet"
    assert "failed to inspect integrated changed files" in res_git.interrupt.detail

    # (b) Direct _integrated_changed_files RuntimeError & TimeoutExpired also fail closed.
    monkeypatch.setattr(integrator_mod, "_git", orig_git)
    orig_changed = runtime_mod._integrated_changed_files
    for exc in (
        RuntimeError("changed files boom"),
        subprocess.TimeoutExpired(cmd=["git", "diff"], timeout=120),
    ):
        checkpoint.write_text(clean_cp, encoding="utf-8")

        def raise_changed(*_args, _exc=exc, **_kwargs):
            raise _exc

        monkeypatch.setattr(runtime_mod, "_integrated_changed_files", raise_changed)
        ok_direct, _meta_direct, reason_direct = AutonomousDagRuntime._verify_integration_proof(
            run_id, ledger=db, paths=paths
        )
        assert ok_direct is False
        assert "failed to inspect integrated changed files" in reason_direct

        res_direct = runtime.resume_run(run_id, ledger=db, paths=paths)
        assert res_direct.status == "interrupted_one_way_door"
        assert res_direct.batch_verified is False
        assert res_direct.interrupt is not None and res_direct.interrupt.reason == "delivery_gate_unmet"

    # (c) Once restored, clean checkpoint still resumes cleanly.
    monkeypatch.setattr(runtime_mod, "_integrated_changed_files", orig_changed)
    checkpoint.write_text(clean_cp, encoding="utf-8")
    res_ok = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert res_ok.status == "completed_ready_for_apply" and res_ok.batch_verified is True


# ── R6 #1: Empty/incomplete observed={} never synthesized as valid on resume ─


def test_r6_rt1_resume_empty_or_incomplete_observed_refuses_auto_accept(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()

    # Unit checks on _parse_stored_result: never synthesize exit_code=0 / cwd / duration_s.
    base_row = {"task_id": "t-unit", "agent_id": "codex", "family": "openai", "attempt": 1}
    for bad_payload in (
        {"attempt": 1, "observed": {}},
        {"attempt": 1, "observed": {"diff_files": ["first.txt"]}},
        {"attempt": 1, "observed": {"exit_code": 0}},
        {"attempt": 1, "observed": {"exit_code": False, "cwd": "/wt", "duration_s": 0.1}},
        {"attempt": 1, "observed": {"exit_code": 0, "cwd": "   ", "duration_s": 0.1}},
        {"attempt": 1, "observed": {"exit_code": 0, "cwd": "/wt", "duration_s": -1.0}},
    ):
        res, obs = runtime_mod._parse_stored_result({**base_row, "result_json": json.dumps(bad_payload)})
        assert res is None and obs is None

    # End-to-end: SUCCEEDED task with result_json='{"attempt": 1, "observed": {}}' MUST fail closed.
    run_id = "r-r6-rt1-empty-obs"
    s1 = _slice("first", write_scope=["first.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="empty observed guard", slices=[s1]
    )
    t1 = _prepare_slice_task(db, run_id=run_id, request_id="first", project_root=repo, module=s1)
    tid1 = str(t1["task_id"])
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)
    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET state = ?, attempt = ?, result_json = ? WHERE task_id = ?",
            (TaskState.SUCCEEDED.value, 1, json.dumps({"attempt": 1, "observed": {}}), tid1),
        )

    checkpoint = paths.runs_dir / run_id / "runtime_state.json"
    checkpoint.parent.mkdir(parents=True, exist_ok=True)
    checkpoint.write_text(
        json.dumps(
            {
                "run_id": run_id,
                "plan": plan.model_dump(mode="json"),
                "task_map": {"first": tid1},
                "state": DagRunState(run_id=run_id, status="running").model_dump(mode="json"),
            }
        ),
        encoding="utf-8",
    )

    called: list[str] = []

    def execute(tid: str) -> TaskExecutionResult:
        called.append(tid)
        worker = tmp_path / f"wt-r6-1-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=worker, write_files={"first.txt": "ok\n"}
        )

    interrupted = runtime.resume_run(run_id, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert interrupted.status == "interrupted_one_way_door"
    assert interrupted.batch_verified is False
    assert interrupted.interrupt is not None
    assert interrupted.interrupt.reason == "delivery_gate_unmet"
    assert interrupted.interrupt.task_id == tid1
    assert called == []
    assert db.get_task(tid1)["state"] == TaskState.SUCCEEDED.value

    # Partial observed carrying scope_violations STILL interrupts with scope_or_tampering_violation!
    run_viol = "r-r6-rt1-partial-viol"
    plan_viol = validate_and_partition_feature(
        run_id=run_viol, project_root=str(repo), objective="partial violation guard", slices=[s1]
    )
    t_viol = _prepare_slice_task(db, run_id=run_viol, request_id="first", project_root=repo, module=s1)
    tid_viol = str(t_viol["task_id"])
    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET state = ?, attempt = ?, result_json = ? WHERE task_id = ?",
            (
                TaskState.SUCCEEDED.value,
                1,
                json.dumps({"attempt": 1, "observed": {"scope_violations": ["secret.py"]}}),
                tid_viol,
            ),
        )
    cp_viol = paths.runs_dir / run_viol / "runtime_state.json"
    cp_viol.parent.mkdir(parents=True, exist_ok=True)
    cp_viol.write_text(
        json.dumps(
            {
                "run_id": run_viol,
                "plan": plan_viol.model_dump(mode="json"),
                "task_map": {"first": tid_viol},
                "state": DagRunState(run_id=run_viol, status="running").model_dump(mode="json"),
            }
        ),
        encoding="utf-8",
    )
    viol_state = runtime.resume_run(run_viol, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert viol_state.status == "interrupted_one_way_door"
    assert viol_state.interrupt is not None
    assert viol_state.interrupt.reason == "scope_or_tampering_violation"
    assert viol_state.interrupt.task_id == tid_viol
    assert "scope_violations" in viol_state.interrupt.escalation_payload.get("violations", [])
    assert called == []


# ── R6 #2: claimed.status == "needs_decision" interrupts even on SUCCEEDED ───


def test_r6_rt2_claimed_needs_decision_interrupts_even_when_state_is_succeeded(repo, tmp_path):
    # Direct detect_one_way_door checks: both explicit `claimed=` and `result_json` fallback.
    brief = TaskBrief(goal="edit", risk=RiskLevel.LOW, write_scope=["first.txt"], access=AccessMode.WRITE)
    owd_claimed = detect_one_way_door(
        task_row={"task_id": "t-r6-2a", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=["first.txt"]),
        brief=brief,
        claimed=ClaimedReport(status="needs_decision"),
    )
    assert owd_claimed is not None and owd_claimed.reason == "needs_decision"
    assert owd_claimed.escalation_payload.get("claimed_status") == "needs_decision"

    owd_json = detect_one_way_door(
        task_row={
            "task_id": "t-r6-2b",
            "state": TaskState.SUCCEEDED.value,
            "attempt": 1,
            "result_json": json.dumps({"attempt": 1, "claimed": {"status": "needs_decision"}}),
        },
        observed=_obs(diff_files=["first.txt"]),
        brief=brief,
    )
    assert owd_json is not None and owd_json.reason == "needs_decision"
    assert owd_json.escalation_payload.get("claimed_status") == "needs_decision"

    # End-to-end run_plan: executor_fn returns state=SUCCEEDED with claimed.status="needs_decision".
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()
    run_id = "r-r6-rt2-claimed-nd"
    s1 = _slice("first", write_scope=["first.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="claimed needs_decision guard", slices=[s1]
    )
    t1 = _prepare_slice_task(db, run_id=run_id, request_id="first", project_root=repo, module=s1)
    tid1 = str(t1["task_id"])
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

    calls: list[str] = []
    mode = {"claimed": "needs_decision"}

    def execute(tid: str) -> TaskExecutionResult:
        calls.append(tid)
        worker = tmp_path / f"wt-r6-2-{tid}-{len(calls)}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db,
            run_id=run_id,
            task_id=tid,
            worker_dir=worker,
            write_files={"first.txt": f"attempt-{len(calls)}\n"},
            state=TaskState.SUCCEEDED,
            claimed_status=mode["claimed"],
        )

    interrupted = runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert interrupted.status == "interrupted_one_way_door"
    assert interrupted.interrupt is not None
    assert interrupted.interrupt.reason == "needs_decision"
    assert interrupted.interrupt.task_id == tid1
    assert interrupted.interrupt.escalation_payload.get("claimed_status") == "needs_decision"
    assert interrupted.completed_tasks == []
    assert interrupted.merged_tasks == []
    row_after = db.get_task(tid1)
    assert row_after is not None and row_after["state"] == TaskState.SUCCEEDED.value
    assert not bool(row_after["integrated"])

    # Resuming before operator resolution MUST remain interrupted without accepting or re-running.
    still_blocked = runtime.resume_run(run_id, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert still_blocked.status == "interrupted_one_way_door"
    assert still_blocked.interrupt is not None and still_blocked.interrupt.reason == "needs_decision"
    assert calls == [tid1]
    assert db.get_task(tid1)["state"] == TaskState.SUCCEEDED.value

    # Operator resolves with CONTINUE -> re-execution returning claimed.status="done" completes cleanly.
    mode["claimed"] = "done"
    db.record_decision(
        run_id=run_id,
        task_id=tid1,
        expected_revision=int(db.get_task(tid1)["revision"]),
        decision=DecisionKind.CONTINUE,
        feedback="Proceed with implementation",
    )
    recovered = runtime.resume_run(run_id, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert recovered.status == "completed_ready_for_apply"
    assert recovered.batch_verified is True
    assert calls == [tid1, tid1]


# ── R6 #3: New/deleted non-empty file truncated at index line fails closed ───


@pytest.mark.parametrize(
    "truncated_index_section",
    [
        "diff --git a/pkg/new.py b/pkg/new.py\nnew file mode 100644\nindex 0000000..abcdef1\n",
        "diff --git a/pkg/new.py b/pkg/new.py\nnew file mode 100644\nindex 0000000..abcdef1 100644\n",
        "diff --git a/pkg/new.py b/pkg/new.py\nnew file mode 100644\nindex 0000000..\n",
        "diff --git a/pkg/new.py b/pkg/new.py\ndeleted file mode 100644\nindex abcdef1..0000000\n",
        "diff --git a/pkg/old.py b/pkg/new.py\nsimilarity index 100%\nrename from pkg/old.py\n",
        "diff --git a/pkg/old.py b/pkg/new.py\nsimilarity index 85%\nrename from pkg/old.py\nrename to pkg/new.py\n",
        (
            "diff --git a/pkg/new.py b/pkg/new.py\n"
            "old mode 100644\n"
            "new mode 100755\n"
            "index 1111111..2222222\n"
        ),
    ],
)
def test_r6_rt3_truncated_new_nonempty_file_and_index_diffs_fail_closed(truncated_index_section):
    assert runtime_mod._diff_section_has_body(truncated_index_section) is False

    brief = TaskBrief(
        goal="add helper module",
        risk=RiskLevel.LOW,
        write_scope=["pkg/**"],
        access=AccessMode.WRITE,
    )
    owd = detect_one_way_door(
        task_row={"task_id": "t-r6-3", "state": "succeeded"},
        observed=_obs(diff_files=["pkg/new.py"]),
        brief=brief,
        contract_paths=["pkg/other.py"],
        diff_text=truncated_index_section,
    )
    assert owd is not None and owd.reason == "uncontracted_api_or_security"
    assert owd.escalation_payload.get("missing_diff_evidence") is True
    assert "pkg/new.py" in owd.escalation_payload.get("uncovered_paths", [])


@pytest.mark.parametrize(
    "valid_empty_or_meta_section",
    [
        "diff --git a/pkg/new.py b/pkg/new.py\nnew file mode 100644\nindex 0000000..e69de29\n",
        "diff --git a/pkg/new.py b/pkg/new.py\nnew file mode 100644\nindex 0000000..473a0f4\n",
        "diff --git a/pkg/new.py b/pkg/new.py\ndeleted file mode 100644\nindex e69de29..0000000\n",
        "diff --git a/pkg/old.py b/pkg/new.py\nsimilarity index 100%\nrename from pkg/old.py\nrename to pkg/new.py\n",
        "diff --git a/pkg/new.py b/pkg/new.py\nold mode 100644\nnew mode 100755\n",
    ],
)
def test_r6_rt3_genuine_empty_files_and_pure_meta_diffs_remain_valid(valid_empty_or_meta_section):
    assert runtime_mod._diff_section_has_body(valid_empty_or_meta_section) is True

    brief = TaskBrief(
        goal="add empty marker file",
        risk=RiskLevel.LOW,
        write_scope=["pkg/**"],
        access=AccessMode.WRITE,
    )
    owd = detect_one_way_door(
        task_row={"task_id": "t-r6-3-ok", "state": "succeeded"},
        observed=_obs(diff_files=["pkg/new.py"]),
        brief=brief,
        contract_paths=["pkg/other.py"],
        diff_text=valid_empty_or_meta_section,
    )
    assert owd is None


# ── R6 #4: Unified diff deleting SQL comment `-- old` (`--- old`) accepted ───


def test_r6_rt4_unified_diff_deleting_sql_comment_dash_prefix_is_valid():
    sql_diff = "".join(
        difflib.unified_diff(
            ["-- old\n"],
            ["-- new\n"],
            fromfile="a/query.sql",
            tofile="b/query.sql",
        )
    )
    assert "\n--- old\n" in sql_diff
    assert runtime_mod._diff_section_has_body(sql_diff) is True

    brief = TaskBrief(
        goal="update sql comment",
        risk=RiskLevel.LOW,
        write_scope=["query.sql"],
        access=AccessMode.WRITE,
    )
    owd = detect_one_way_door(
        task_row={"task_id": "t-r6-4", "state": "succeeded"},
        observed=_obs(diff_files=["query.sql"]),
        brief=brief,
        contract_paths=["pkg/other.py"],
        diff_text=sql_diff,
    )
    assert owd is None

    # Adding a line starting with `++ ` (`+++ new`) inside a hunk is also valid.
    plus_diff = "".join(
        difflib.unified_diff(
            ["-- old\n"],
            ["++ new\n"],
            fromfile="a/query.sql",
            tofile="b/query.sql",
        )
    )
    assert "\n--- old\n" in plus_diff and "\n+++ new\n" in plus_diff
    assert runtime_mod._diff_section_has_body(plus_diff) is True


# ── R7 #1: Bare new/deleted file mode without index fails closed + SHA-256 blob ─


def test_r7_rt1_bare_new_or_deleted_file_mode_without_index_fails_closed():
    brief = TaskBrief(
        goal="add or remove file",
        risk=RiskLevel.LOW,
        write_scope=["x.py"],
        access=AccessMode.WRITE,
    )
    sha1_empty_full = hashlib.sha1(b"blob 0\0").hexdigest()
    sha256_empty_full = hashlib.sha256(b"blob 0\0").hexdigest()
    sha256_raw_empty_full = hashlib.sha256(b"").hexdigest()
    assert sha1_empty_full.startswith("e69de29")
    assert sha256_empty_full.startswith("473a0f4")
    assert sha256_raw_empty_full.startswith("e3b0c44")

    # Truncated new/deleted file mode without index or hunks, and bogus SHA-256(b"") e3b0c44, MUST fail closed.
    invalid_sections = [
        "diff --git a/x.py b/x.py\nnew file mode 100644\n",
        "diff --git a/x.py b/x.py\ndeleted file mode 100644\n",
        "diff --git a/x.py b/x.py\nnew file mode 100644\nold mode 100644\nnew mode 100755\n",
        "diff --git a/x.py b/x.py\nnew file mode 100644\nindex 0000000..e3b0c44\n",
        f"diff --git a/x.py b/x.py\nnew file mode 100644\nindex 0000000..{sha256_raw_empty_full}\n",
        "diff --git a/x.py b/x.py\ndeleted file mode 100644\nindex e3b0c44..0000000\n",
    ]
    for section in invalid_sections:
        assert runtime_mod._diff_section_has_body(section) is False, section
        owd = detect_one_way_door(
            task_row={"task_id": "t-r7-1-bad", "state": "succeeded"},
            observed=_obs(diff_files=["x.py"]),
            brief=brief,
            contract_paths=["other.py"],
            diff_text=section,
        )
        assert owd is not None and owd.reason == "uncontracted_api_or_security"
        assert owd.escalation_payload.get("missing_diff_evidence") is True
        assert "x.py" in owd.escalation_payload.get("uncovered_paths", [])

    # Real SHA-1 (e69de29) and SHA-256 (473a0f4 / blob 0\0) empty blob index lines, plus pure rename/chmod, remain valid.
    valid_sections = [
        "diff --git a/x.py b/x.py\nnew file mode 100644\nindex 0000000..e69de29\n",
        f"diff --git a/x.py b/x.py\nnew file mode 100644\nindex 0000000..{sha1_empty_full}\n",
        f"diff --git a/x.py b/x.py\nnew file mode 100644\nindex 0000000..{sha256_empty_full[:7]}\n",
        f"diff --git a/x.py b/x.py\nnew file mode 100644\nindex 0000000..{sha256_empty_full}\n",
        "diff --git a/x.py b/x.py\ndeleted file mode 100644\nindex e69de29..0000000\n",
        f"diff --git a/x.py b/x.py\ndeleted file mode 100644\nindex {sha256_empty_full[:7]}..0000000\n",
        "diff --git a/old.py b/x.py\nsimilarity index 100%\nrename from old.py\nrename to x.py\n",
        "diff --git a/x.py b/x.py\nold mode 100644\nnew mode 100755\n",
    ]
    for section in valid_sections:
        assert runtime_mod._diff_section_has_body(section) is True, section
        owd = detect_one_way_door(
            task_row={"task_id": "t-r7-1-ok", "state": "succeeded"},
            observed=_obs(diff_files=["x.py"]),
            brief=brief,
            contract_paths=["other.py"],
            diff_text=section,
        )
        assert owd is None


# ── R7 #2: Full TaskExecutionResult JSON must also enforce strict raw observed ─


def test_r7_rt2_full_task_execution_result_rejects_bool_exit_code_blank_cwd_negative_duration(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()

    def _full_payload(
        run_id: str,
        task_id: str,
        *,
        exit_code: object = 0,
        cwd: object = "/wt",
        duration_s: object = 0.1,
        extra_observed: dict[str, object] | None = None,
        claimed_status: str = "done",
    ) -> str:
        obs_payload: dict[str, object] = {
            "agent_id": "codex",
            "family": "openai",
            "cwd": cwd,
            "exit_code": exit_code,
            "duration_s": duration_s,
            "diff_files": ["first.txt"],
            "checks": [{"id": "probe", "cmd": AC.check, "passed": True, "exit_code": 0}],
        }
        if extra_observed:
            obs_payload.update(extra_observed)
        return json.dumps(
            {
                "run_id": run_id,
                "task_id": task_id,
                "attempt": 1,
                "state": TaskState.SUCCEEDED.value,
                "claimed": {"status": claimed_status},
                "observed": obs_payload,
            }
        )

    # Unit check: Pydantic v2 would coerce/accept every one of these full payloads, yet _parse_stored_result MUST reject them.
    base_row = {"task_id": "t-r7-2-unit", "agent_id": "codex", "family": "openai", "attempt": 1}
    bad_cases: list[dict[str, object]] = [
        {"exit_code": False, "cwd": "/wt", "duration_s": 0.1},
        {"exit_code": 0, "cwd": " ", "duration_s": 0.1},
        {"exit_code": 0, "cwd": "/wt", "duration_s": -1},
        {"exit_code": False, "cwd": " ", "duration_s": -1},
    ]
    for case in bad_cases:
        raw_json = _full_payload("r-r7-2-unit", "t-r7-2-unit", **case)
        assert TaskExecutionResult.model_validate_json(raw_json) is not None
        res, obs = runtime_mod._parse_stored_result({**base_row, "result_json": raw_json})
        assert res is None and obs is None, case

    # End-to-end resume_run: full valid-Pydantic TaskExecutionResult with exit_code=False, cwd=" ", duration_s=-1
    # MUST interrupt with delivery_gate_unmet instead of auto-accepting.
    run_id = "r-r7-rt2-malformed-full-result"
    s1 = _slice("first", write_scope=["first.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="strict full result observed validation", slices=[s1]
    )
    t1 = _prepare_slice_task(db, run_id=run_id, request_id="first", project_root=repo, module=s1)
    tid1 = str(t1["task_id"])
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)
    malformed_full_json = _full_payload(run_id, tid1, exit_code=False, cwd=" ", duration_s=-1)
    assert TaskExecutionResult.model_validate_json(malformed_full_json) is not None
    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET state = ?, attempt = ?, result_json = ? WHERE task_id = ?",
            (TaskState.SUCCEEDED.value, 1, malformed_full_json, tid1),
        )

    checkpoint = paths.runs_dir / run_id / "runtime_state.json"
    checkpoint.parent.mkdir(parents=True, exist_ok=True)
    checkpoint.write_text(
        json.dumps(
            {
                "run_id": run_id,
                "plan": plan.model_dump(mode="json"),
                "task_map": {"first": tid1},
                "state": DagRunState(run_id=run_id, status="running").model_dump(mode="json"),
            }
        ),
        encoding="utf-8",
    )

    called: list[str] = []

    def execute(tid: str) -> TaskExecutionResult:
        called.append(tid)
        worker = tmp_path / f"wt-r7-2-{tid}"
        shutil.copytree(repo, worker)
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=worker, write_files={"first.txt": "ok\n"}
        )

    interrupted = runtime.resume_run(run_id, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert interrupted.status == "interrupted_one_way_door"
    assert interrupted.batch_verified is False
    assert interrupted.interrupt is not None
    assert interrupted.interrupt.reason == "delivery_gate_unmet"
    assert interrupted.interrupt.task_id == tid1
    assert called == []
    assert db.get_task(tid1)["state"] == TaskState.SUCCEEDED.value

    # Higher-priority raw violation detection still works even when full result_json fails strict observed checks.
    run_viol = "r-r7-rt2-malformed-full-viol"
    plan_viol = validate_and_partition_feature(
        run_id=run_viol, project_root=str(repo), objective="strict full result violation check", slices=[s1]
    )
    t_viol = _prepare_slice_task(db, run_id=run_viol, request_id="first", project_root=repo, module=s1)
    tid_viol = str(t_viol["task_id"])
    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET state = ?, attempt = ?, result_json = ? WHERE task_id = ?",
            (
                TaskState.SUCCEEDED.value,
                1,
                _full_payload(
                    run_viol,
                    tid_viol,
                    exit_code=False,
                    cwd=" ",
                    duration_s=-1,
                    extra_observed={"scope_violations": ["secret.py"]},
                ),
                tid_viol,
            ),
        )
    cp_viol = paths.runs_dir / run_viol / "runtime_state.json"
    cp_viol.parent.mkdir(parents=True, exist_ok=True)
    cp_viol.write_text(
        json.dumps(
            {
                "run_id": run_viol,
                "plan": plan_viol.model_dump(mode="json"),
                "task_map": {"first": tid_viol},
                "state": DagRunState(run_id=run_viol, status="running").model_dump(mode="json"),
            }
        ),
        encoding="utf-8",
    )
    viol_state = runtime.resume_run(run_viol, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert viol_state.status == "interrupted_one_way_door"
    assert viol_state.interrupt is not None
    assert viol_state.interrupt.reason == "scope_or_tampering_violation"
    assert viol_state.interrupt.task_id == tid_viol
    assert called == []


# ── R8 #1: Bare / truncated GIT binary patch without payload fails closed ────


def test_r8_rt1_bare_git_binary_patch_without_payload_fails_closed():
    brief = TaskBrief(
        goal="update binary or module file",
        risk=RiskLevel.LOW,
        write_scope=["x.py"],
        access=AccessMode.WRITE,
    )

    invalid_binary_sections = [
        # Bare header with zero stanzas
        "diff --git a/x.py b/x.py\nGIT binary patch\n",
        # Bare header followed by blank line only
        "diff --git a/x.py b/x.py\nGIT binary patch\n\n",
        # Header with trailing garbage
        "diff --git a/x.py b/x.py\nGIT binary patch trailing\n",
        # Truncated right after stanza header (0 payload lines)
        "diff --git a/x.py b/x.py\nGIT binary patch\nliteral 12\n",
        # Stanza header immediately terminated by blank line (0 payload lines)
        "diff --git a/x.py b/x.py\nGIT binary patch\nliteral 12\n\n",
        # Zero-size stanza missing its zlib payload line
        "diff --git a/x.py b/x.py\nGIT binary patch\nliteral 0\n\n",
        # Mid-line truncated base85 payload (K declares 11 bytes = 15 chars, only 5 present)
        "diff --git a/x.py b/x.py\nGIT binary patch\nliteral 3\nKcmZQz\n\n",
        # Mid-stanza truncated multi-line patch (only line 1 of 6, incomplete zlib stream)
        (
            "diff --git a/x.py b/x.py\n"
            "GIT binary patch\n"
            "literal 256\n"
            "zcmV+b0ssC00RjUA1qKHQ2?`4g4Gs?w5fT#=6&4p585$cL9UdPbAtECrB_<~*DJm;0\n"
        ),
        # First stanza complete, reverse stanza truncated right after header
        (
            "diff --git a/x.py b/x.py\n"
            "GIT binary patch\n"
            "literal 3\n"
            "KcmZQzWC8#H2LJ>B\n"
            "\n"
            "literal 0\n"
        ),
        # Declared size mismatch (payload inflates to 0 bytes, stanza claims 12)
        "diff --git a/x.py b/x.py\nGIT binary patch\nliteral 12\nHcmV?d00001\n\n",
        # Truncated Binary files marker
        "diff --git a/x.py b/x.py\nBinary files \n",
    ]
    for section in invalid_binary_sections:
        assert runtime_mod._diff_section_has_body(section) is False, section
        owd = detect_one_way_door(
            task_row={"task_id": "t-r8-1-bad", "state": "succeeded"},
            observed=_obs(diff_files=["x.py"]),
            brief=brief,
            contract_paths=["other.py"],
            diff_text=section,
        )
        assert owd is not None and owd.reason == "uncontracted_api_or_security", section
        assert owd.escalation_payload.get("missing_diff_evidence") is True
        assert "x.py" in owd.escalation_payload.get("uncovered_paths", [])

    asset_brief = TaskBrief(
        goal="update binary asset file",
        risk=RiskLevel.LOW,
        write_scope=["assets/img.png"],
        access=AccessMode.WRITE,
    )
    valid_binary_asset_sections = [
        # Real git literal 0 stanza with zlib payload + blank terminator
        "diff --git a/assets/img.png b/assets/img.png\nGIT binary patch\nliteral 0\nHcmV?d00001\n\n",
        # Real 2-stanza git diff --binary (literal 3 forward + literal 0 reverse)
        (
            "diff --git a/assets/img.png b/assets/img.png\n"
            "new file mode 100644\n"
            "index 0000000..8352675\n"
            "GIT binary patch\n"
            "literal 3\n"
            "KcmZQzWC8#H2LJ>B\n"
            "\n"
            "literal 0\n"
            "HcmV?d00001\n"
            "\n"
        ),
        # Real delta binary patch emitted by git diff --binary
        (
            "diff --git a/assets/img.png b/assets/img.png\n"
            "index 18a43fa..f9ecc02 100644\n"
            "GIT binary patch\n"
            "delta 21\n"
            "dcmZorXi(U2ft`in|Ekc<8~OYhHwN5g0{~n?2yg%Z\n"
            "\n"
            "delta 22\n"
            "XcmZorXi(U2fqnCRmXAy@!jB06bT|pX\n"
            "\n"
        ),
        # Standard git binary summary line
        "diff --git a/assets/img.png b/assets/img.png\nBinary files a/assets/img.png and b/assets/img.png differ\n",
    ]
    for section in valid_binary_asset_sections:
        assert runtime_mod._diff_section_has_body(section) is True, section
        assert runtime_mod._diff_section_is_binary(section) is True, section
        owd = detect_one_way_door(
            task_row={"task_id": "t-r8-1-ok", "state": "succeeded"},
            observed=_obs(diff_files=["assets/img.png"]),
            brief=asset_brief,
            contract_paths=["other.py"],
            diff_text=section,
        )
        assert owd is None, section

    # Binary diff summary or GIT binary patch on an uncontracted source file MUST fail closed.
    api_brief = TaskBrief(
        goal="update api module",
        risk=RiskLevel.LOW,
        write_scope=["api.py"],
        access=AccessMode.WRITE,
    )
    source_binary_sections = [
        "diff --git a/api.py b/api.py\nBinary files a/api.py and b/api.py differ\n",
        (
            "diff --git a/api.py b/api.py\n"
            "new file mode 100644\n"
            "index 0000000..8352675\n"
            "GIT binary patch\n"
            "literal 3\n"
            "KcmZQzWC8#H2LJ>B\n"
            "\n"
            "literal 0\n"
            "HcmV?d00001\n"
            "\n"
        ),
    ]
    for section in source_binary_sections:
        assert runtime_mod._diff_section_has_body(section) is True, section
        assert runtime_mod._diff_section_is_binary(section) is True, section
        owd = detect_one_way_door(
            task_row={"task_id": "t-r8-1-src-bin", "state": "succeeded"},
            observed=_obs(diff_files=["api.py"]),
            brief=api_brief,
            contract_paths=["other.py"],
            diff_text=section,
        )
        assert owd is not None and owd.reason == "uncontracted_api_or_security", section
        assert "api.py" in owd.escalation_payload.get("uninspectable_binary_paths", [])


# ── R8 #2: _parse_stored_result rejects mismatched task_id or run_id ─────────


def test_r8_rt2_parse_stored_result_rejects_mismatched_task_id_or_run_id(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()

    def _result_json(run_id: str, task_id: str, *, attempt: int = 1) -> str:
        return TaskExecutionResult(
            run_id=run_id,
            task_id=task_id,
            attempt=attempt,
            state=TaskState.SUCCEEDED,
            observed=_obs(
                "/wt",
                diff_files=["a.txt"],
                checks=[VerificationCheckResult(id="probe", cmd=AC.check or "", passed=True, exit_code=0)],
            ),
            claimed=ClaimedReport(status="done"),
        ).model_dump_json()

    # Unit checks: task B's result or a foreign run's result MUST be rejected for task A's row.
    row_a = {
        "task_id": "t-A",
        "run_id": "r-r8-2-unit",
        "agent_id": "codex",
        "family": "openai",
        "attempt": 1,
    }
    wrong_task_json = _result_json("r-r8-2-unit", "t-B", attempt=1)
    wrong_run_json = _result_json("r-foreign", "t-A", attempt=1)
    matching_json = _result_json("r-r8-2-unit", "t-A", attempt=1)

    assert runtime_mod._parse_stored_result({**row_a, "result_json": wrong_task_json}) == (None, None)
    assert runtime_mod._parse_stored_result({**row_a, "result_json": wrong_run_json}) == (None, None)
    for bad_partial in (
        {"task_id": "t-B", "attempt": 1, "observed": {"exit_code": 0, "cwd": "/wt", "duration_s": 0.1}},
        {"run_id": "r-foreign", "attempt": 1, "observed": {"exit_code": 0, "cwd": "/wt", "duration_s": 0.1}},
        {"task_id": 123, "attempt": 1, "observed": {"exit_code": 0, "cwd": "/wt", "duration_s": 0.1}},
        {"run_id": "", "attempt": 1, "observed": {"exit_code": 0, "cwd": "/wt", "duration_s": 0.1}},
    ):
        assert runtime_mod._parse_stored_result({**row_a, "result_json": json.dumps(bad_partial)}) == (
            None,
            None,
        )

    ok_res, ok_obs = runtime_mod._parse_stored_result({**row_a, "result_json": matching_json})
    assert ok_res is not None and ok_res.task_id == "t-A" and ok_res.run_id == "r-r8-2-unit"
    assert ok_obs is not None

    # End-to-end (a): Task B's full TaskExecutionResult copied into Task A's row MUST NOT auto-accept A.
    run_id = "r-r8-rt2-cross-task"
    s_a = _slice("slice_a", write_scope=["a.txt"])
    s_b = _slice("slice_b", write_scope=["b.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="cross-task result guard", slices=[s_a, s_b]
    )
    t_a = _prepare_slice_task(db, run_id=run_id, request_id="slice_a", project_root=repo, module=s_a)
    t_b = _prepare_slice_task(db, run_id=run_id, request_id="slice_b", project_root=repo, module=s_b)
    tid_a, tid_b = str(t_a["task_id"]), str(t_b["task_id"])
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

    wt_b = tmp_path / "wt-r8-2-b"
    shutil.copytree(repo, wt_b)
    _commit_worker_result(db, run_id=run_id, task_id=tid_b, worker_dir=wt_b, write_files={"b.txt": "ok\n"})
    row_b_saved = db.get_task(tid_b)
    assert row_b_saved is not None and isinstance(row_b_saved["result_json"], str)

    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET state = ?, attempt = ?, result_json = ? WHERE task_id = ?",
            (TaskState.SUCCEEDED.value, 1, row_b_saved["result_json"], tid_a),
        )

    cp = paths.runs_dir / run_id / "runtime_state.json"
    cp.parent.mkdir(parents=True, exist_ok=True)
    cp.write_text(
        json.dumps(
            {
                "run_id": run_id,
                "plan": plan.model_dump(mode="json"),
                "task_map": {"slice_a": tid_a, "slice_b": tid_b},
                "state": DagRunState(run_id=run_id, status="running").model_dump(mode="json"),
            }
        ),
        encoding="utf-8",
    )

    called: list[str] = []

    def execute(tid: str) -> TaskExecutionResult:
        called.append(tid)
        raise AssertionError("executor should not be called on mismatched stored result")

    interrupted = runtime.resume_run(run_id, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert interrupted.status == "interrupted_one_way_door"
    assert interrupted.batch_verified is False
    assert interrupted.interrupt is not None
    assert interrupted.interrupt.reason == "delivery_gate_unmet"
    assert interrupted.interrupt.task_id == tid_a
    assert called == []
    assert db.get_task(tid_a)["state"] == TaskState.SUCCEEDED.value

    # End-to-end (b): Foreign run_id result placed into Task A's row MUST also interrupt with delivery_gate_unmet.
    run_foreign = "r-r8-rt2-cross-run"
    plan_foreign = validate_and_partition_feature(
        run_id=run_foreign, project_root=str(repo), objective="cross-run result guard", slices=[s_a]
    )
    t_fa = _prepare_slice_task(db, run_id=run_foreign, request_id="slice_a", project_root=repo, module=s_a)
    tid_fa = str(t_fa["task_id"])
    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET state = ?, attempt = ?, result_json = ? WHERE task_id = ?",
            (TaskState.SUCCEEDED.value, 1, _result_json("r-other-run", tid_fa, attempt=1), tid_fa),
        )
    cp_foreign = paths.runs_dir / run_foreign / "runtime_state.json"
    cp_foreign.parent.mkdir(parents=True, exist_ok=True)
    cp_foreign.write_text(
        json.dumps(
            {
                "run_id": run_foreign,
                "plan": plan_foreign.model_dump(mode="json"),
                "task_map": {"slice_a": tid_fa},
                "state": DagRunState(run_id=run_foreign, status="running").model_dump(mode="json"),
            }
        ),
        encoding="utf-8",
    )
    foreign_state = runtime.resume_run(run_foreign, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert foreign_state.status == "interrupted_one_way_door"
    assert foreign_state.batch_verified is False
    assert foreign_state.interrupt is not None
    assert foreign_state.interrupt.reason == "delivery_gate_unmet"
    assert foreign_state.interrupt.task_id == tid_fa
    assert called == []
    assert db.get_task(tid_fa)["state"] == TaskState.SUCCEEDED.value


# ── R8 #3: merge_conflict resolves when task is accepted & integrated=1 ──────


def test_r8_rt3_resume_clears_merge_conflict_when_task_is_accepted_and_integrated(repo, tmp_path):
    base = _init_git_repo(repo)
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()
    run_id = "r-r8-rt3-merge-resolved"

    s_first = _slice("first", write_scope=["shared.txt"])
    s_conflict = _slice("slice_a", "first", write_scope=["shared.txt"])
    s_after = _slice("after", "slice_a", write_scope=["after.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id,
        project_root=str(repo),
        objective="manual merge conflict resolution",
        slices=[s_first, s_conflict, s_after],
    )
    t_first = _prepare_slice_task(
        db, run_id=run_id, request_id="first", project_root=repo, module=s_first, base_commit=base
    )
    t_conflict = _prepare_slice_task(
        db,
        run_id=run_id,
        request_id="slice_a",
        project_root=repo,
        module=s_conflict,
        depends_on_task_ids=[str(t_first["task_id"])],
        base_commit=base,
    )
    t_after = _prepare_slice_task(
        db,
        run_id=run_id,
        request_id="after",
        project_root=repo,
        module=s_after,
        depends_on_task_ids=[str(t_conflict["task_id"])],
        base_commit=base,
    )
    tid_first = str(t_first["task_id"])
    tid_conflict = str(t_conflict["task_id"])
    tid_after = str(t_after["task_id"])

    executed: list[str] = []

    def execute(tid: str) -> TaskExecutionResult:
        executed.append(tid)
        wt = tmp_path / f"git-wt-r8-3-{tid}-{len(executed)}"
        subprocess.run(
            ["git", "worktree", "add", "--detach", str(wt), base],
            cwd=repo,
            check=True,
            capture_output=True,
        )
        if tid == tid_first:
            files = {"shared.txt": "line from first\n"}
        elif tid == tid_conflict:
            files = {"shared.txt": "conflicting line from slice_a\n"}
        else:
            files = {"after.txt": "downstream done\n"}
        return _commit_worker_result(db, run_id=run_id, task_id=tid, worker_dir=wt, write_files=files)

    # Wave 1 integrates `first`; Wave 2 hits a real Git merge conflict integrating `slice_a`.
    interrupted = runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert interrupted.status == "interrupted_one_way_door"
    assert interrupted.interrupt is not None
    assert interrupted.interrupt.reason == "merge_conflict"
    assert executed == [tid_first, tid_conflict]
    conflict_row = db.get_task(tid_conflict)
    assert conflict_row is not None
    assert conflict_row["state"] == TaskState.ACCEPTED.value
    assert not bool(conflict_row["integrated"])

    task_map = {"first": tid_first, "slice_a": tid_conflict, "after": tid_after}
    # Before operator resolution, `_one_way_door_resolved` is False and `resume_run` stays blocked.
    assert AutonomousDagRuntime._one_way_door_resolved(interrupted, db.list_tasks(run_id), task_map) is False
    still_blocked = runtime.resume_run(run_id, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert still_blocked.status == "interrupted_one_way_door"
    assert still_blocked.interrupt is not None and still_blocked.interrupt.reason == "merge_conflict"
    assert executed == [tid_first, tid_conflict]

    # Operator manually resolves the conflict in the real integration worktree and marks `slice_a` integrated=1.
    run_row = db.get_run(run_id)
    assert run_row is not None and run_row["integration_worktree"]
    int_wt = Path(str(run_row["integration_worktree"]))
    (int_wt / "shared.txt").write_text("line from first\nconflicting line from slice_a\n", encoding="utf-8")
    subprocess.run(["git", "add", "shared.txt"], cwd=int_wt, check=True, capture_output=True)
    subprocess.run(
        ["git", "commit", "-m", "manual merge conflict resolution for slice_a"],
        cwd=int_wt,
        check=True,
        capture_output=True,
    )
    resolved_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=int_wt, check=True, capture_output=True, text=True
    ).stdout.strip()
    db.mark_task_integrated(
        run_id=run_id,
        task_id=tid_conflict,
        status="merged",
        commit_sha=resolved_sha,
        detail="manual merge conflict resolution",
    )

    resolved_row = db.get_task(tid_conflict)
    assert resolved_row is not None
    assert resolved_row["state"] == TaskState.ACCEPTED.value
    assert bool(resolved_row["integrated"]) is True
    assert AutonomousDagRuntime._one_way_door_resolved(interrupted, db.list_tasks(run_id), task_map) is True

    # `resume_run` MUST clear the old merge_conflict, execute `after`, verify batch, and finish cleanly.
    resumed = runtime.resume_run(run_id, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert resumed.status == "completed_ready_for_apply"
    assert resumed.batch_verified is True
    assert resumed.interrupt is None
    assert resumed.applied_to_main is False
    assert executed == [tid_first, tid_conflict, tid_after]
    assert (int_wt / "shared.txt").read_text(encoding="utf-8") == "line from first\nconflicting line from slice_a\n"
    assert (int_wt / "after.txt").read_text(encoding="utf-8") == "downstream done\n"

    # Subsequent resume stays completed_ready_for_apply.
    stable = runtime.resume_run(run_id, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert stable.status == "completed_ready_for_apply" and stable.batch_verified is True


# ── R9 #1: Live executor_fn mismatched identity / ledger needs_decision guard ─


def test_r9_rt1_live_executor_mismatched_task_id_interrupts_instead_of_accepting(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()

    # Case (a): Dispatched task A commits claimed.status="needs_decision" in ledger,
    # while live executor_fn(tid_A) returns task B's succeeded/done TaskExecutionResult.
    run_id = "r-r9-rt1-cross-task"
    s_a = _slice("slice_a", write_scope=["a.txt"])
    s_b = _slice("slice_b", write_scope=["b.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="live executor identity guard", slices=[s_a, s_b]
    )
    t_a = _prepare_slice_task(db, run_id=run_id, request_id="slice_a", project_root=repo, module=s_a)
    t_b = _prepare_slice_task(db, run_id=run_id, request_id="slice_b", project_root=repo, module=s_b)
    tid_a, tid_b = str(t_a["task_id"]), str(t_b["task_id"])
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

    wt_b = tmp_path / "wt-r9-1-b"
    shutil.copytree(repo, wt_b)
    res_b = _commit_worker_result(
        db,
        run_id=run_id,
        task_id=tid_b,
        worker_dir=wt_b,
        write_files={"b.txt": "ok\n"},
        state=TaskState.SUCCEEDED,
        claimed_status="done",
    )

    def execute_contaminated(tid: str) -> TaskExecutionResult:
        assert tid == tid_a
        wt_a = tmp_path / "wt-r9-1-a"
        shutil.copytree(repo, wt_a)
        _commit_worker_result(
            db,
            run_id=run_id,
            task_id=tid_a,
            worker_dir=wt_a,
            write_files={"a.txt": "pending decision\n"},
            state=TaskState.SUCCEEDED,
            claimed_status="needs_decision",
        )
        # Buggy/adversarial executor returns task B's succeeded/done result for task A!
        return res_b

    interrupted = runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute_contaminated, max_workers=1)
    assert interrupted.status == "interrupted_one_way_door"
    assert interrupted.batch_verified is False
    assert interrupted.interrupt is not None
    assert interrupted.interrupt.reason in ("delivery_gate_unmet", "needs_decision")
    assert interrupted.interrupt.task_id == tid_a
    assert tid_a not in interrupted.completed_tasks
    row_a = db.get_task(tid_a)
    assert row_a is not None and row_a["state"] != TaskState.ACCEPTED.value

    # Case (b): Matching task_id/run_id/attempt with spoofed claimed="done",
    # while live ledger row ITSELF recorded claimed.status="needs_decision" -> MUST interrupt with needs_decision.
    run_nd = "r-r9-rt1-ledger-nd"
    plan_nd = validate_and_partition_feature(
        run_id=run_nd, project_root=str(repo), objective="ledger needs_decision guard", slices=[s_a]
    )
    t_nd = _prepare_slice_task(db, run_id=run_nd, request_id="slice_a", project_root=repo, module=s_a)
    tid_nd = str(t_nd["task_id"])
    shutil.copytree(repo, paths.runs_dir / run_nd / "baseline_snapshot", dirs_exist_ok=True)

    def execute_spoofed_claimed(tid: str) -> TaskExecutionResult:
        wt = tmp_path / "wt-r9-1-nd"
        shutil.copytree(repo, wt)
        committed = _commit_worker_result(
            db,
            run_id=run_nd,
            task_id=tid,
            worker_dir=wt,
            write_files={"a.txt": "needs decision\n"},
            state=TaskState.SUCCEEDED,
            claimed_status="needs_decision",
        )
        return committed.model_copy(update={"claimed": ClaimedReport(status="done")})

    nd_state = runtime.run_plan(plan_nd, ledger=db, paths=paths, executor_fn=execute_spoofed_claimed, max_workers=1)
    assert nd_state.status == "interrupted_one_way_door"
    assert nd_state.interrupt is not None
    assert nd_state.interrupt.reason == "needs_decision"
    assert nd_state.interrupt.task_id == tid_nd
    assert tid_nd not in nd_state.completed_tasks
    assert db.get_task(tid_nd)["state"] != TaskState.ACCEPTED.value

    # Case (c): Mismatched run_id, mismatched attempt, and invalid observed report all fail closed.
    for variant in ("wrong_run_id", "wrong_attempt", "invalid_observed"):
        run_v = f"r-r9-rt1-{variant.replace('_', '-')}"
        plan_v = validate_and_partition_feature(
            run_id=run_v, project_root=str(repo), objective=f"guard {variant}", slices=[s_a]
        )
        t_v = _prepare_slice_task(db, run_id=run_v, request_id="slice_a", project_root=repo, module=s_a)
        tid_v = str(t_v["task_id"])
        shutil.copytree(repo, paths.runs_dir / run_v / "baseline_snapshot", dirs_exist_ok=True)

        def execute_variant(tid: str, _variant: str = variant, _run_v: str = run_v) -> TaskExecutionResult:
            wt = tmp_path / f"wt-r9-1-{_variant}"
            shutil.copytree(repo, wt)
            committed = _commit_worker_result(
                db,
                run_id=_run_v,
                task_id=tid,
                worker_dir=wt,
                write_files={"a.txt": "ok\n"},
            )
            if _variant == "wrong_run_id":
                return committed.model_copy(update={"run_id": "r-foreign-run"})
            if _variant == "wrong_attempt":
                return committed.model_copy(update={"attempt": committed.attempt + 1})
            return committed.model_copy(
                update={"observed": committed.observed.model_copy(update={"cwd": ""})}
            )

        v_state = runtime.run_plan(plan_v, ledger=db, paths=paths, executor_fn=execute_variant, max_workers=1)
        assert v_state.status == "interrupted_one_way_door", variant
        assert v_state.interrupt is not None and v_state.interrupt.reason == "delivery_gate_unmet", variant
        assert v_state.interrupt.task_id == tid_v, variant
        assert db.get_task(tid_v)["state"] != TaskState.ACCEPTED.value, variant


# ── R9 #2: Binary diff on source code fails closed; binary assets pass ───────


def test_r9_rt2_binary_diff_on_source_file_interrupts_while_binary_asset_allowed():
    api_brief = TaskBrief(
        goal="update api handler",
        risk=RiskLevel.LOW,
        write_scope=["api.py"],
        access=AccessMode.WRITE,
    )
    binary_summary_py = "diff --git a/api.py b/api.py\nBinary files a/api.py and b/api.py differ\n"
    binary_patch_py = (
        "diff --git a/api.py b/api.py\n"
        "new file mode 100644\n"
        "index 0000000..8352675\n"
        "GIT binary patch\n"
        "literal 3\n"
        "KcmZQzWC8#H2LJ>B\n"
        "\n"
        "literal 0\n"
        "HcmV?d00001\n"
        "\n"
    )
    for section in (binary_summary_py, binary_patch_py):
        assert runtime_mod._diff_section_has_body(section) is True
        assert runtime_mod._diff_section_is_binary(section) is True
        owd = detect_one_way_door(
            task_row={"task_id": "t-r9-2-py", "state": "succeeded"},
            observed=_obs(diff_files=["api.py"]),
            brief=api_brief,
            contract_paths=["other.py"],
            diff_text=section,
        )
        assert owd is not None and owd.reason == "uncontracted_api_or_security", section
        assert owd.escalation_payload.get("missing_diff_evidence") is True
        assert "api.py" in owd.escalation_payload.get("uninspectable_binary_paths", [])
        assert "api.py" in owd.escalation_payload.get("uncovered_paths", [])

    # Non-Python source/config files (e.g. .ts, .sql, .yaml) with binary diffs MUST also fail closed.
    for src_path in ("web/app.ts", "db/schema.sql", "deploy/config.yaml"):
        sec = f"diff --git a/{src_path} b/{src_path}\nBinary files a/{src_path} and b/{src_path} differ\n"
        owd_src = detect_one_way_door(
            task_row={"task_id": "t-r9-2-src", "state": "succeeded"},
            observed=_obs(diff_files=[src_path]),
            brief=TaskBrief(goal="update source", risk=RiskLevel.LOW, write_scope=[src_path], access=AccessMode.WRITE),
            contract_paths=["other.py"],
            diff_text=sec,
        )
        assert owd_src is not None and owd_src.reason == "uncontracted_api_or_security", src_path

    # Contracted source file is explicitly allowed by contract_paths.
    assert (
        detect_one_way_door(
            task_row={"task_id": "t-r9-2-contracted", "state": "succeeded"},
            observed=_obs(diff_files=["api.py"]),
            brief=api_brief,
            contract_paths=["api.py"],
            diff_text=binary_summary_py,
        )
        is None
    )

    # Genuine passive binary assets (e.g. assets/logo.png, assets/font.woff2) pass when structurally complete.
    png_brief = TaskBrief(
        goal="update logo asset",
        risk=RiskLevel.LOW,
        write_scope=["assets/logo.png"],
        access=AccessMode.WRITE,
    )
    png_summary = (
        "diff --git a/assets/logo.png b/assets/logo.png\n"
        "Binary files a/assets/logo.png and b/assets/logo.png differ\n"
    )
    png_patch = (
        "diff --git a/assets/logo.png b/assets/logo.png\n"
        "new file mode 100644\n"
        "index 0000000..8352675\n"
        "GIT binary patch\n"
        "literal 3\n"
        "KcmZQzWC8#H2LJ>B\n"
        "\n"
        "literal 0\n"
        "HcmV?d00001\n"
        "\n"
    )
    for section in (png_summary, png_patch):
        assert runtime_mod._diff_section_has_body(section) is True
        assert runtime_mod._diff_section_is_binary(section) is True
        assert (
            detect_one_way_door(
                task_row={"task_id": "t-r9-2-png", "state": "succeeded"},
                observed=_obs(diff_files=["assets/logo.png"]),
                brief=png_brief,
                contract_paths=["other.py"],
                diff_text=section,
            )
            is None
        )

    # Text diff containing binary-marker strings inside a hunk is NOT classified as binary.
    text_with_marker = (
        "diff --git a/api.py b/api.py\n"
        "--- a/api.py\n"
        "+++ b/api.py\n"
        "@@ -1,1 +1,2 @@\n"
        " x = 1\n"
        "+MSG = 'Binary files a/api.py and b/api.py differ'\n"
    )
    assert runtime_mod._diff_section_is_binary(text_with_marker) is False


# ── R9 #3: _git_worktree_unclean catches .gitignore'd non-scratch files ──────


def test_r9_rt3_git_worktree_unclean_catches_gitignored_source_file(repo, tmp_path):
    (repo / ".gitignore").write_text("generated/\n.venv/\n.env*\n", encoding="utf-8")
    base = _init_git_repo(repo)
    db, paths = harness.db(), resolve_paths()
    run_id = "r-r9-rt3-gitignored"
    s1 = _slice("one", write_scope=["one.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="catch gitignored files", slices=[s1]
    )
    _prepare_slice_task(
        db, run_id=run_id, request_id="one", project_root=repo, module=s1, base_commit=base
    )

    def execute(tid: str) -> TaskExecutionResult:
        wt = tmp_path / f"git-wt-r9-3-{tid}"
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
    done = runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert done.status == "completed_ready_for_apply" and done.batch_verified is True

    run_row = db.get_run(run_id)
    assert run_row is not None and run_row["integration_worktree"]
    int_wt = Path(str(run_row["integration_worktree"]))
    run_dir = paths.runs_dir / run_id

    # Gitignored `.venv/` stays clean.
    venv_file = int_wt / ".venv" / "lib" / "marker.py"
    venv_file.parent.mkdir(parents=True, exist_ok=True)
    venv_file.write_text("ok = True\n", encoding="utf-8")
    assert runtime_mod._git_worktree_unclean(int_wt) == []
    assert runtime_mod._git_worktree_unclean(int_wt, run_dir=run_dir) == []

    # Gitignored `generated/version.py` MUST be flagged unclean and invalidate resume proof!
    gen_file = int_wt / "generated" / "version.py"
    gen_file.parent.mkdir(parents=True, exist_ok=True)
    gen_file.write_text('VERSION = "9.9.9"\n', encoding="utf-8")
    unclean = runtime_mod._git_worktree_unclean(int_wt)
    assert bool(unclean) is True
    assert any("generated" in entry for entry in unclean)

    rejected = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert rejected.status == "interrupted_one_way_door"
    assert rejected.batch_verified is False
    assert rejected.interrupt is not None and rejected.interrupt.reason == "delivery_gate_unmet"

    # Removing `generated/` restores clean status; a hydration-managed `.env.local` is tolerated,
    # while an unlisted gitignored `.env.rogue` is still rejected.
    shutil.rmtree(gen_file.parent)
    hyd_manifest = run_dir / "integration" / "hydration" / "hydration_manifest.json"
    hyd_manifest.parent.mkdir(parents=True, exist_ok=True)
    hyd_manifest.write_text(json.dumps({"copied_env_files": [".env.local"]}), encoding="utf-8")
    (int_wt / ".env.local").write_text("TOKEN=ok\n", encoding="utf-8")
    assert runtime_mod._git_worktree_unclean(int_wt, run_dir=run_dir) == []

    (int_wt / ".env.rogue").write_text("EVIL=1\n", encoding="utf-8")
    rogue_unclean = runtime_mod._git_worktree_unclean(int_wt, run_dir=run_dir)
    assert any(".env.rogue" in entry for entry in rogue_unclean)
    (int_wt / ".env.rogue").unlink()

    recovered = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert recovered.status == "completed_ready_for_apply" and recovered.batch_verified is True


# ── R9 #4: Multi-conflict merge_conflict requires ALL conflicts resolved ─────


def test_r9_rt4_multi_conflict_merge_conflict_requires_all_conflicts_resolved(repo, tmp_path):
    run_id = "r-r9-rt4-multi-conflict"
    tid_a = "t-r9-4-a"
    tid_b = "t-r9-4-b"
    task_map = {"slice_a": tid_a, "slice_b": tid_b}

    interrupt_dict_conflicts = OneWayDoorInterrupt(
        reason="merge_conflict",
        task_id=tid_a,
        detail="Multiple tasks conflicted during integration.",
        escalation_payload={
            "conflicts": [
                {"task_id": tid_a, "detail": "conflict A"},
                {"task_id": tid_b, "detail": "conflict B"},
            ]
        },
    )
    state_dict = DagRunState(
        run_id=run_id,
        status="interrupted_one_way_door",
        interrupt=interrupt_dict_conflicts,
    )

    interrupt_str_conflicts = OneWayDoorInterrupt(
        reason="merge_conflict",
        detail="Multiple tasks conflicted during integration.",
        escalation_payload={"conflicts": [tid_a, tid_b]},
    )
    state_str = DagRunState(
        run_id=run_id,
        status="interrupted_one_way_door",
        interrupt=interrupt_str_conflicts,
    )

    # Neither resolved -> False.
    both_unmerged = [
        {"task_id": tid_a, "state": TaskState.ACCEPTED.value, "integrated": 0},
        {"task_id": tid_b, "state": TaskState.ACCEPTED.value, "integrated": 0},
    ]
    assert AutonomousDagRuntime._one_way_door_resolved(state_dict, both_unmerged, task_map) is False
    assert AutonomousDagRuntime._one_way_door_resolved(state_str, both_unmerged, task_map) is False

    # Only A resolved (`accepted, integrated=1`), while B is still `accepted, integrated=0` -> MUST be False!
    only_a_resolved = [
        {"task_id": tid_a, "state": TaskState.ACCEPTED.value, "integrated": 1},
        {"task_id": tid_b, "state": TaskState.ACCEPTED.value, "integrated": 0},
    ]
    assert AutonomousDagRuntime._one_way_door_resolved(state_dict, only_a_resolved, task_map) is False
    assert AutonomousDagRuntime._one_way_door_resolved(state_str, only_a_resolved, task_map) is False

    # Only B resolved while A (interrupt.task_id) is unresolved -> MUST also be False!
    only_b_resolved = [
        {"task_id": tid_a, "state": TaskState.ACCEPTED.value, "integrated": 0},
        {"task_id": tid_b, "state": TaskState.ACCEPTED.value, "integrated": 1},
    ]
    assert AutonomousDagRuntime._one_way_door_resolved(state_dict, only_b_resolved, task_map) is False
    assert AutonomousDagRuntime._one_way_door_resolved(state_str, only_b_resolved, task_map) is False

    # Both resolved (`accepted, integrated=1`) -> True!
    both_integrated = [
        {"task_id": tid_a, "state": TaskState.ACCEPTED.value, "integrated": 1},
        {"task_id": tid_b, "state": TaskState.ACCEPTED.value, "integrated": 1},
    ]
    assert AutonomousDagRuntime._one_way_door_resolved(state_dict, both_integrated, task_map) is True
    assert AutonomousDagRuntime._one_way_door_resolved(state_str, both_integrated, task_map) is True

    # A integrated=1 and B reset to `prepared` -> True!
    a_integrated_b_prepared = [
        {"task_id": tid_a, "state": TaskState.ACCEPTED.value, "integrated": 1},
        {"task_id": tid_b, "state": TaskState.PREPARED.value, "integrated": 0},
    ]
    assert AutonomousDagRuntime._one_way_door_resolved(state_dict, a_integrated_b_prepared, task_map) is True
    assert AutonomousDagRuntime._one_way_door_resolved(state_str, a_integrated_b_prepared, task_map) is True

    # End-to-end resume_run: resolving only A keeps resume_run interrupted on merge_conflict until B is also resolved.
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()
    run_e2e = "r-r9-rt4-e2e"
    s_a = _slice("slice_a", write_scope=["a.txt"])
    s_b = _slice("slice_b", write_scope=["b.txt"])
    plan_e2e = validate_and_partition_feature(
        run_id=run_e2e, project_root=str(repo), objective="multi-conflict resume gate", slices=[s_a, s_b]
    )
    ta = _prepare_slice_task(db, run_id=run_e2e, request_id="slice_a", project_root=repo, module=s_a)
    tb = _prepare_slice_task(db, run_id=run_e2e, request_id="slice_b", project_root=repo, module=s_b)
    e2e_a, e2e_b = str(ta["task_id"]), str(tb["task_id"])
    shutil.copytree(repo, paths.runs_dir / run_e2e / "baseline_snapshot", dirs_exist_ok=True)

    for tid_item, fname in ((e2e_a, "a.txt"), (e2e_b, "b.txt")):
        wt = tmp_path / f"wt-r9-4-{tid_item}"
        shutil.copytree(repo, wt)
        _commit_worker_result(db, run_id=run_e2e, task_id=tid_item, worker_dir=wt, write_files={fname: "v1\n"})
        db.record_decision(
            run_id=run_e2e,
            task_id=tid_item,
            expected_revision=int(db.get_task(tid_item)["revision"]),
            decision=DecisionKind.ACCEPT,
        )
    # Mark only A integrated=1, leave B accepted & integrated=0.
    db.mark_task_integrated(run_id=run_e2e, task_id=e2e_a, status="merged", detail="resolved A only")

    e2e_interrupt = OneWayDoorInterrupt(
        reason="merge_conflict",
        task_id=e2e_a,
        detail="Conflicts blocked automatic integration.",
        escalation_payload={"conflicts": [{"task_id": e2e_a}, {"task_id": e2e_b}]},
    )
    cp = paths.runs_dir / run_e2e / "runtime_state.json"
    cp.parent.mkdir(parents=True, exist_ok=True)
    cp.write_text(
        json.dumps(
            {
                "run_id": run_e2e,
                "plan": plan_e2e.model_dump(mode="json"),
                "task_map": {"slice_a": e2e_a, "slice_b": e2e_b},
                "state": DagRunState(
                    run_id=run_e2e,
                    status="interrupted_one_way_door",
                    interrupt=e2e_interrupt,
                ).model_dump(mode="json"),
            }
        ),
        encoding="utf-8",
    )

    called: list[str] = []

    def execute_e2e(tid: str) -> TaskExecutionResult:
        called.append(tid)
        wt = tmp_path / f"wt-r9-4-rerun-{tid}"
        shutil.copytree(repo, wt)
        return _commit_worker_result(db, run_id=run_e2e, task_id=tid, worker_dir=wt, write_files={"b.txt": "v2\n"})

    still_blocked = runtime.resume_run(run_e2e, ledger=db, paths=paths, executor_fn=execute_e2e, max_workers=1)
    assert still_blocked.status == "interrupted_one_way_door"
    assert still_blocked.interrupt is not None and still_blocked.interrupt.reason == "merge_conflict"
    assert called == []

    # Now reset B to prepared -> both conflicts are resolved, so resume_run clears the interrupt and executes B.
    db.record_decision(
        run_id=run_e2e,
        task_id=e2e_b,
        expected_revision=int(db.get_task(e2e_b)["revision"]),
        decision=DecisionKind.CONTINUE,
        feedback="Re-run B cleanly",
    )
    resumed = runtime.resume_run(run_e2e, ledger=db, paths=paths, executor_fn=execute_e2e, max_workers=1)
    assert called == [e2e_b]
    assert resumed.interrupt is None or resumed.interrupt.reason != "merge_conflict"


def test_r9_base_exception_drains_fast_peer_before_resume(repo, tmp_path):
    """When one wave peer raises SystemExit, fast peers drain before propagation so resume never collides."""
    db, paths = harness.db(), resolve_paths()
    run_id = "r-r9-base-exc-peer-drain"
    s_a = _slice("peer_a", write_scope=["a.txt"])
    s_b = _slice("peer_b", write_scope=["b.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="base exception peer drain", slices=[s_a, s_b]
    )
    ta = _prepare_slice_task(db, run_id=run_id, request_id="peer_a", project_root=repo, module=s_a)
    tb = _prepare_slice_task(db, run_id=run_id, request_id="peer_b", project_root=repo, module=s_b)
    tid_a, tid_b = str(ta["task_id"]), str(tb["task_id"])
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

    crash = True
    seen_after_crash_clear: list[str] = []

    def execute(tid: str) -> TaskExecutionResult:
        if tid == tid_b and crash:
            # Delay peer_b slightly so peer_a raises SystemExit first while peer_b is still in flight.
            time.sleep(0.05)
        if crash:
            raise SystemExit("simulated restart")
        seen_after_crash_clear.append(tid)
        wt = tmp_path / f"wt-r9-drain-{tid}"
        shutil.copytree(repo, wt)
        fname = "a.txt" if tid == tid_a else "b.txt"
        return _commit_worker_result(db, run_id=run_id, task_id=tid, worker_dir=wt, write_files={fname: "ok\n"})

    with pytest.raises(SystemExit, match="simulated restart"):
        AutonomousDagRuntime().run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=2)

    crash = False
    state = AutonomousDagRuntime().resume_run(
        run_id, ledger=harness.db(), paths=paths, executor_fn=execute, max_workers=2
    )
    assert state.status == "completed_ready_for_apply"
    assert state.batch_verified
    assert sorted(seen_after_crash_clear) == sorted([tid_a, tid_b])


# ── R10 Runtime Regressions (Codex Round-10 Part A, Track A2) ───────────────


def _r10_make_dir_link(target: Path, link: Path) -> None:
    if sys.platform == "win32":
        import _winapi

        _winapi.CreateJunction(str(target), str(link))
    else:
        os.symlink(str(target), str(link), target_is_directory=True)


def _r10_remove_dir_link(link: Path) -> None:
    if sys.platform == "win32":
        os.rmdir(link)
    else:
        link.unlink()


def test_r10_runtime_hydration_reparse_target_swap_and_dir_replacement_rejected(tmp_path):
    wt = tmp_path / "git-wt"
    wt.mkdir()
    (wt / ".gitignore").write_text("vendor_cache/\nnode_modules/\n", encoding="utf-8")
    (wt / "app.py").write_text("x = 1\n", encoding="utf-8")
    _init_git_repo(wt)

    good_vendor = tmp_path / "good_vendor"
    good_vendor.mkdir()
    (good_vendor / "lib.py").write_text("SAFE = True\n", encoding="utf-8")

    evil_vendor = tmp_path / "evil_vendor"
    evil_vendor.mkdir()
    (evil_vendor / "lib.py").write_text("SAFE = False\n", encoding="utf-8")

    good_nm = tmp_path / "good_nm"
    good_nm.mkdir()
    (good_nm / "index.js").write_text("module.exports = 1;\n", encoding="utf-8")

    evil_nm = tmp_path / "evil_nm"
    evil_nm.mkdir()
    (evil_nm / "index.js").write_text("module.exports = 666;\n", encoding="utf-8")

    run_dir = tmp_path / "run_dir"
    manifest_path = run_dir / "integration" / "hydration" / "hydration_manifest.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(
        json.dumps(
            {
                "allowed_reparse": [
                    {
                        "rel_path": "vendor_cache",
                        "resolved_target": str(good_vendor.resolve()),
                    },
                    {
                        "rel_path": ".GIT.",
                        "resolved_target": str(good_vendor.resolve()),
                    },
                ],
                "allowed_reparse_targets": {
                    "node_modules": str(good_nm.resolve()),
                    ".git": str(good_vendor.resolve()),
                    "sub/.git ": str(good_vendor.resolve()),
                    "empty_target": "",
                },
            }
        ),
        encoding="utf-8",
    )

    _copied, approved_targets = runtime_mod._load_hydration_managed_paths(run_dir)
    assert set(approved_targets.keys()) == {"vendor_cache", "node_modules"}

    vendor_link = wt / "vendor_cache"
    nm_link = wt / "node_modules"
    _r10_make_dir_link(good_vendor, vendor_link)
    _r10_make_dir_link(good_nm, nm_link)

    try:
        # 1. Approved junctions pointing to exact expected targets are accepted.
        assert runtime_mod._is_approved_reparse_link(wt, "vendor_cache", approved_targets) is True
        assert runtime_mod._is_approved_reparse_link(wt, "node_modules", approved_targets) is True
        assert runtime_mod._is_hydration_managed_path(wt, "vendor_cache/", set(), approved_targets) is True
        assert runtime_mod._is_hydration_managed_path(wt, "node_modules/", set(), approved_targets) is True
        assert runtime_mod._git_worktree_unclean(wt, run_dir=run_dir) == []

        # 2. Swapping junction targets to attacker directories MUST fail closed.
        _r10_remove_dir_link(vendor_link)
        _r10_remove_dir_link(nm_link)
        _r10_make_dir_link(evil_vendor, vendor_link)
        _r10_make_dir_link(evil_nm, nm_link)

        assert runtime_mod._is_approved_reparse_link(wt, "vendor_cache", approved_targets) is False
        assert runtime_mod._is_approved_reparse_link(wt, "node_modules", approved_targets) is False
        assert runtime_mod._is_hydration_managed_path(wt, "vendor_cache/", set(), approved_targets) is False
        assert runtime_mod._is_hydration_managed_path(wt, "vendor_cache/lib.py", set(), approved_targets) is False
        assert runtime_mod._is_hydration_managed_path(wt, "node_modules/", set(), approved_targets) is False
        unclean_swapped = runtime_mod._git_worktree_unclean(wt, run_dir=run_dir)
        assert any("vendor_cache" in entry for entry in unclean_swapped), unclean_swapped
        assert any("node_modules" in entry for entry in unclean_swapped), unclean_swapped
    finally:
        for lnk in (vendor_link, nm_link):
            if os.path.lexists(lnk):
                _r10_remove_dir_link(lnk)

    # 3. Replacing approved junctions with regular directories MUST also fail closed (including descendants).
    vendor_link.mkdir()
    (vendor_link / "hijack.py").write_text("EVIL = True\n", encoding="utf-8")
    nm_link.mkdir()
    (nm_link / "hijack.js").write_text("console.log('evil');\n", encoding="utf-8")

    assert runtime_mod._is_approved_reparse_link(wt, "vendor_cache", approved_targets) is False
    assert runtime_mod._is_approved_reparse_link(wt, "node_modules", approved_targets) is False
    assert runtime_mod._is_hydration_managed_path(wt, "vendor_cache/", set(), approved_targets) is False
    assert runtime_mod._is_hydration_managed_path(wt, "vendor_cache/hijack.py", set(), approved_targets) is False
    assert runtime_mod._is_hydration_managed_path(wt, "node_modules/", set(), approved_targets) is False
    assert runtime_mod._is_hydration_managed_path(wt, "node_modules/hijack.js", set(), approved_targets) is False
    unclean_dir = runtime_mod._git_worktree_unclean(wt, run_dir=run_dir)
    assert any("vendor_cache" in entry for entry in unclean_dir), unclean_dir
    assert any("node_modules" in entry for entry in unclean_dir), unclean_dir


def test_r10_runtime_git_worktree_unclean_preserves_leading_space_in_z_status(tmp_path, monkeypatch):
    wt = tmp_path / "wt"
    wt.mkdir()
    (wt / "node_modules").mkdir()
    (wt / "node_modules" / "ok.js").write_text("ok\n", encoding="utf-8")
    (wt / ".env.local").write_text("A=1\n", encoding="utf-8")

    # Leading space, trailing space, and literal quotes are distinct path names and MUST NOT be stripped.
    assert runtime_mod._is_untracked_scratch_path(" node_modules/source.py") is False
    assert runtime_mod._is_untracked_scratch_path("node_modules /source.py") is False
    assert runtime_mod._is_untracked_scratch_path('"node_modules"/source.py') is False
    assert runtime_mod._is_untracked_scratch_path("node_modules/ok.js") is True

    # Leading space / literal quotes MUST NOT falsely match hydration-copied `.env.local`.
    assert runtime_mod._is_hydration_managed_path(wt, " .env.local", {".env.local"}, {}) is False
    assert runtime_mod._is_hydration_managed_path(wt, '".env.local"', {".env.local"}, {}) is False
    assert runtime_mod._is_hydration_managed_path(wt, ".env.local", {".env.local"}, {}) is True

    raw_z = (
        b"??  node_modules/source.py\0"
        b'?? "node_modules"/quoted.py\0'
        b"?? node_modules/ok.js\0"
    )
    monkeypatch.setattr(runtime_mod, "_git", lambda _wt, *_args, **_kw: raw_z)

    unclean = runtime_mod._git_worktree_unclean(wt)
    assert "??  node_modules/source.py" in unclean
    assert '?? "node_modules"/quoted.py' in unclean
    assert not any(entry == "?? node_modules/ok.js" for entry in unclean)


def test_r10_runtime_persisted_ledger_tampering_cannot_be_masked_by_clean_live_result(repo, tmp_path):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()

    # Case (a): Ledger records test_tampering_detected=True for attempt 1; live executor returns clean report.
    run_id = "r-r10-ledger-tamper-mask"
    s_a = _slice("slice_a", write_scope=["a.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="persisted tampering guard", slices=[s_a]
    )
    t_a = _prepare_slice_task(db, run_id=run_id, request_id="slice_a", project_root=repo, module=s_a)
    tid_a = str(t_a["task_id"])
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

    def execute_mask_tampering(tid: str) -> TaskExecutionResult:
        wt = tmp_path / f"wt-r10-tamper-{tid}"
        shutil.copytree(repo, wt)
        committed = _commit_worker_result(
            db,
            run_id=run_id,
            task_id=tid,
            worker_dir=wt,
            write_files={"a.txt": "ok\n"},
            state=TaskState.SUCCEEDED,
            observed_overrides={
                "test_tampering_detected": True,
                "tampered_files": ["tests/test_probe.py"],
            },
        )
        # Spoofed clean live result for the exact same attempt/run/task identity.
        clean_obs = committed.observed.model_copy(
            update={"test_tampering_detected": False, "tampered_files": []}
        )
        return committed.model_copy(update={"observed": clean_obs})

    interrupted = runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute_mask_tampering, max_workers=1)
    assert interrupted.status == "interrupted_one_way_door"
    assert interrupted.batch_verified is False
    assert interrupted.interrupt is not None
    assert interrupted.interrupt.reason == "scope_or_tampering_violation"
    assert interrupted.interrupt.task_id == tid_a
    assert tid_a not in interrupted.completed_tasks
    row_a = db.get_task(tid_a)
    assert row_a is not None and row_a["state"] != TaskState.ACCEPTED.value

    # Case (b): Ledger records failed verification check while live executor returns clean passing checks.
    run_chk = "r-r10-ledger-failed-check-mask"
    plan_chk = validate_and_partition_feature(
        run_id=run_chk, project_root=str(repo), objective="persisted failed check guard", slices=[s_a]
    )
    t_chk = _prepare_slice_task(db, run_id=run_chk, request_id="slice_a", project_root=repo, module=s_a)
    tid_chk = str(t_chk["task_id"])
    shutil.copytree(repo, paths.runs_dir / run_chk / "baseline_snapshot", dirs_exist_ok=True)

    def execute_mask_failed_check(tid: str) -> TaskExecutionResult:
        wt = tmp_path / f"wt-r10-chk-{tid}"
        shutil.copytree(repo, wt)
        committed = _commit_worker_result(
            db,
            run_id=run_chk,
            task_id=tid,
            worker_dir=wt,
            write_files={"a.txt": "ok\n"},
            state=TaskState.SUCCEEDED,
            observed_overrides={
                "checks": [VerificationCheckResult(id="probe", cmd=AC.check or "", exit_code=1, passed=False)],
            },
        )
        clean_obs = committed.observed.model_copy(
            update={"checks": [VerificationCheckResult(id="probe", cmd=AC.check or "", exit_code=0, passed=True)]}
        )
        return committed.model_copy(update={"observed": clean_obs})

    chk_state = runtime.run_plan(plan_chk, ledger=db, paths=paths, executor_fn=execute_mask_failed_check, max_workers=1)
    assert chk_state.status == "interrupted_one_way_door"
    assert chk_state.interrupt is not None
    assert chk_state.interrupt.reason == "delivery_gate_unmet"
    assert chk_state.interrupt.task_id == tid_chk
    assert db.get_task(tid_chk)["state"] != TaskState.ACCEPTED.value

    # Case (c): Ledger has malformed result_json on committed attempt while live result is clean.
    run_bad = "r-r10-ledger-malformed-json"
    plan_bad = validate_and_partition_feature(
        run_id=run_bad, project_root=str(repo), objective="persisted malformed json guard", slices=[s_a]
    )
    t_bad = _prepare_slice_task(db, run_id=run_bad, request_id="slice_a", project_root=repo, module=s_a)
    tid_bad = str(t_bad["task_id"])
    shutil.copytree(repo, paths.runs_dir / run_bad / "baseline_snapshot", dirs_exist_ok=True)

    def execute_corrupt_ledger(tid: str) -> TaskExecutionResult:
        wt = tmp_path / f"wt-r10-badjson-{tid}"
        shutil.copytree(repo, wt)
        committed = _commit_worker_result(
            db,
            run_id=run_bad,
            task_id=tid,
            worker_dir=wt,
            write_files={"a.txt": "ok\n"},
            state=TaskState.SUCCEEDED,
        )
        with db._tx(immediate=True) as conn:
            conn.execute("UPDATE tasks SET result_json = ? WHERE task_id = ?", ("{malformed-json", tid))
        return committed

    bad_state = runtime.run_plan(plan_bad, ledger=db, paths=paths, executor_fn=execute_corrupt_ledger, max_workers=1)
    assert bad_state.status == "interrupted_one_way_door"
    assert bad_state.interrupt is not None
    assert bad_state.interrupt.reason == "delivery_gate_unmet"
    assert bad_state.interrupt.task_id == tid_bad
    assert db.get_task(tid_bad)["state"] != TaskState.ACCEPTED.value

    # Case (d): Ledger records uncontracted A3 security violation while live result hides the diff.
    run_sec = "r-r10-ledger-sec-mask"
    s_sec = _slice("sec_slice", write_scope=["api.py", "a.txt"])
    plan_sec = validate_and_partition_feature(
        run_id=run_sec, project_root=str(repo), objective="persisted security diff guard", slices=[s_sec]
    )
    t_sec = _prepare_slice_task(db, run_id=run_sec, request_id="sec_slice", project_root=repo, module=s_sec)
    tid_sec = str(t_sec["task_id"])
    shutil.copytree(repo, paths.runs_dir / run_sec / "baseline_snapshot", dirs_exist_ok=True)
    evil_diff = tmp_path / "evil_a3.diff"
    evil_diff.write_text(
        "diff --git a/api.py b/api.py\n"
        "--- a/api.py\n"
        "+++ b/api.py\n"
        "@@ -1,1 +1,2 @@\n"
        " x = 1\n"
        "+import subprocess; subprocess.run('id', shell=True)\n",
        encoding="utf-8",
    )

    def execute_mask_sec(tid: str) -> TaskExecutionResult:
        wt = tmp_path / f"wt-r10-sec-{tid}"
        shutil.copytree(repo, wt)
        committed = _commit_worker_result(
            db,
            run_id=run_sec,
            task_id=tid,
            worker_dir=wt,
            write_files={"a.txt": "ok\n"},
            state=TaskState.SUCCEEDED,
            observed_overrides={"diff_files": ["api.py"], "diff_artifact_ref": str(evil_diff)},
        )
        clean_obs = committed.observed.model_copy(
            update={"diff_files": ["a.txt"], "diff_artifact_ref": None}
        )
        return committed.model_copy(update={"observed": clean_obs})

    sec_state = runtime.run_plan(plan_sec, ledger=db, paths=paths, executor_fn=execute_mask_sec, max_workers=1)
    assert sec_state.status == "interrupted_one_way_door"
    assert sec_state.interrupt is not None
    assert sec_state.interrupt.reason == "uncontracted_api_or_security"
    assert sec_state.interrupt.task_id == tid_sec
    assert db.get_task(tid_sec)["state"] != TaskState.ACCEPTED.value


def test_r10_runtime_keyboard_interrupt_in_wait_cancels_queued_future_before_propagation(
    repo, monkeypatch
):
    db = harness.db()
    run_id = "r-r10-kb-interrupt-wait"
    s_a = _slice("slice_a", write_scope=["a.txt"])
    s_b = _slice("slice_b", write_scope=["b.txt"])
    t_a = _prepare_slice_task(db, run_id=run_id, request_id="slice_a", project_root=repo, module=s_a)
    t_b = _prepare_slice_task(db, run_id=run_id, request_id="slice_b", project_root=repo, module=s_b)
    tid_a, tid_b = str(t_a["task_id"]), str(t_b["task_id"])

    allow_pop = Event()
    drained_sentinels = Event()
    sentinel_count = 0
    orig_simple_queue = runtime_mod.queue.SimpleQueue

    class _GatedSimpleQueue:
        def __init__(self) -> None:
            self._inner = orig_simple_queue()

        def put(self, item: object) -> None:
            self._inner.put(item)

        def get(self) -> object:
            nonlocal sentinel_count
            allow_pop.wait(timeout=5.0)
            item = self._inner.get()
            if item is None:
                sentinel_count += 1
                if sentinel_count >= 2:
                    drained_sentinels.set()
            return item

    executed: list[str] = []
    on_complete_calls: list[int] = []

    def executor(tid: str) -> TaskExecutionResult:
        executed.append(tid)
        raise AssertionError(f"cancelled queued task {tid} must never execute after KeyboardInterrupt")

    def interrupt_wait(_fs, **_kw):
        raise KeyboardInterrupt("simulated ctrl-c in wait()")

    monkeypatch.setattr(runtime_mod.queue, "SimpleQueue", _GatedSimpleQueue)
    monkeypatch.setattr(runtime_mod, "wait", interrupt_wait)

    with pytest.raises(KeyboardInterrupt, match="simulated ctrl-c in wait"):
        AutonomousDagRuntime._run_wave_bounded(
            ready=["slice_a", "slice_b"],
            task_map={"slice_a": tid_a, "slice_b": tid_b},
            executor=executor,
            max_workers=2,
            ledger=db,
            contract_paths=[],
            run_id=run_id,
            on_task_complete=lambda: on_complete_calls.append(1),
        )

    assert on_complete_calls == [1]
    # Now release the worker threads: every queued future MUST already be cancelled so executor never runs!
    allow_pop.set()
    assert drained_sentinels.wait(timeout=5.0)
    assert executed == []


def test_r10_runtime_binary_diff_blocks_cmakelists_requirements_and_pyc():
    binary_patch_template = (
        "diff --git a/{path} b/{path}\n"
        "new file mode 100644\n"
        "index 0000000..8352675\n"
        "GIT binary patch\n"
        "literal 3\n"
        "KcmZQzWC8#H2LJ>B\n"
        "\n"
        "literal 0\n"
        "HcmV?d00001\n"
        "\n"
    )
    blocked_paths = (
        "CMakeLists.txt",
        "sub/CMakeLists.txt",
        "requirements.txt",
        "requirements-dev.txt",
        "dev-requirements.txt",
        "constraints.txt",
        "constraints-ci.txt",
        "requirements/prod.txt",
        "pip.conf",
        "pyproject.toml",
        "setup.cfg",
        "Makefile",
        "mod.pyc",
        "mod.pyo",
        "native/lib.so",
        "native/app.dll",
        "native/lib.dylib",
        "bin/tool.exe",
        "pkg/mod.wasm",
        "models/weights.pkl",
        "models/net.onnx",
        "models/ckpt.pt",
        "assets/blob.bin",
        "data/dump.raw",
        "data/cache.dat",
        "db/app.sqlite",
        "db/app.db",
        "dist/bundle.zip",
    )
    for rel in blocked_paths:
        brief = TaskBrief(goal="edit file", risk=RiskLevel.LOW, write_scope=[rel], access=AccessMode.WRITE)
        for section in (
            f"diff --git a/{rel} b/{rel}\nBinary files a/{rel} and b/{rel} differ\n",
            binary_patch_template.format(path=rel),
        ):
            owd = detect_one_way_door(
                task_row={"task_id": "t-r10-bin-block", "state": "succeeded"},
                observed=_obs(diff_files=[rel]),
                brief=brief,
                contract_paths=["unrelated.py"],
                diff_text=section,
            )
            assert owd is not None and owd.reason == "uncontracted_api_or_security", (rel, section)
            assert rel in owd.escalation_payload.get("uninspectable_binary_paths", []), rel

    # Explicitly contracted build/binary files are allowed by contract_paths.
    for contracted_rel in ("CMakeLists.txt", "requirements.txt", "mod.pyc"):
        brief = TaskBrief(
            goal="contracted update", risk=RiskLevel.LOW, write_scope=[contracted_rel], access=AccessMode.WRITE
        )
        section = f"diff --git a/{contracted_rel} b/{contracted_rel}\nBinary files a/{contracted_rel} and b/{contracted_rel} differ\n"
        assert (
            detect_one_way_door(
                task_row={"task_id": "t-r10-bin-contracted", "state": "succeeded"},
                observed=_obs(diff_files=[contracted_rel]),
                brief=brief,
                contract_paths=[contracted_rel],
                diff_text=section,
            )
            is None
        )

    # Passive non-executable media/font/document assets still pass cleanly.
    for allowed_rel in ("assets/logo.png", "assets/font.woff2", "docs/manual.pdf"):
        brief = TaskBrief(
            goal="update asset", risk=RiskLevel.LOW, write_scope=[allowed_rel], access=AccessMode.WRITE
        )
        section = f"diff --git a/{allowed_rel} b/{allowed_rel}\nBinary files a/{allowed_rel} and b/{allowed_rel} differ\n"
        assert (
            detect_one_way_door(
                task_row={"task_id": "t-r10-bin-asset", "state": "succeeded"},
                observed=_obs(diff_files=[allowed_rel]),
                brief=brief,
                contract_paths=["unrelated.py"],
                diff_text=section,
            )
            is None
        )


def test_r10_runtime_dict_observed_validated_or_structured_interrupt_without_attribute_error(repo):
    db = harness.db()
    run_id = "r-r10-dict-observed"
    s_a = _slice("slice_a", write_scope=["a.txt"])
    t_a = _prepare_slice_task(db, run_id=run_id, request_id="slice_a", project_root=repo, module=s_a)
    tid_a = str(t_a["task_id"])

    # Case (a): Valid plain dict `observed` validates cleanly to ObservedReport without AttributeError.
    def exec_valid_clean_dict(tid: str):
        return SimpleNamespace(
            run_id=run_id,
            task_id=tid,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done"),
            observed={
                "agent_id": "codex",
                "family": "openai",
                "cwd": "/wt",
                "exit_code": 0,
                "duration_s": 0.1,
                "diff_files": ["a.txt"],
            },
        )

    _res_ok, _rows_ok, owd_ok = AutonomousDagRuntime._run_wave_bounded(
        ready=["slice_a"],
        task_map={"slice_a": tid_a},
        executor=exec_valid_clean_dict,
        max_workers=1,
        ledger=db,
        contract_paths=[],
        run_id=run_id,
    )
    assert owd_ok is None

    # Case (b): Valid plain dict `observed` carrying tampering violation triggers structured OWD (no AttributeError).
    def exec_valid_tamper_dict(tid: str):
        return SimpleNamespace(
            run_id=run_id,
            task_id=tid,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done"),
            observed={
                "agent_id": "codex",
                "family": "openai",
                "cwd": "/wt",
                "exit_code": 0,
                "duration_s": 0.1,
                "test_tampering_detected": True,
            },
        )

    _res_t, _rows_t, owd_tamper = AutonomousDagRuntime._run_wave_bounded(
        ready=["slice_a"],
        task_map={"slice_a": tid_a},
        executor=exec_valid_tamper_dict,
        max_workers=1,
        ledger=db,
        contract_paths=[],
        run_id=run_id,
    )
    assert owd_tamper is not None
    assert owd_tamper.reason == "scope_or_tampering_violation"
    assert owd_tamper.task_id == tid_a

    # Case (c): Schema-invalid dict (passes _is_valid_raw_observed keys, fails ObservedReport.model_validate)
    # and non-mapping observed values produce structured delivery_gate_unmet instead of AttributeError/ValidationError.
    bad_observed_values: tuple[object, ...] = (
        {
            "agent_id": "codex",
            "family": "openai",
            "cwd": "/wt",
            "exit_code": 0,
            "duration_s": 0.1,
            "diff_files": 12345,
        },
        {
            "agent_id": "codex",
            "family": "openai",
            "cwd": "/wt",
            "exit_code": 0,
            "duration_s": 0.1,
            "checks": "not-a-list",
        },
        "not-a-dict",
        None,
    )
    for bad_obs in bad_observed_values:
        def exec_bad_obs(tid: str, _bad=bad_obs):
            return SimpleNamespace(
                run_id=run_id,
                task_id=tid,
                attempt=1,
                state=TaskState.SUCCEEDED,
                claimed=ClaimedReport(status="done"),
                observed=_bad,
            )

        _res_b, _rows_b, owd_bad = AutonomousDagRuntime._run_wave_bounded(
            ready=["slice_a"],
            task_map={"slice_a": tid_a},
            executor=exec_bad_obs,
            max_workers=1,
            ledger=db,
            contract_paths=[],
            run_id=run_id,
        )
        assert owd_bad is not None, bad_obs
        assert owd_bad.reason == "delivery_gate_unmet", bad_obs
        assert owd_bad.task_id == tid_a


def test_r10_runtime_non_git_proof_rejects_missing_manifest_when_writers_exist(
    repo, tmp_path, monkeypatch
):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()
    run_id = "r-r10-nongit-missing-manifest"
    s1 = _slice("one", write_scope=["one.txt"])
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective="non-git missing manifest check", slices=[s1]
    )
    _prepare_slice_task(db, run_id=run_id, request_id="one", project_root=repo, module=s1)
    shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

    def execute(tid: str) -> TaskExecutionResult:
        wt = tmp_path / f"wt-r10-nongit-{tid}"
        shutil.copytree(repo, wt)
        return _commit_worker_result(
            db, run_id=run_id, task_id=tid, worker_dir=wt, write_files={"one.txt": "hello\n"}
        )

    done = runtime.run_plan(plan, ledger=db, paths=paths, executor_fn=execute, max_workers=1)
    assert done.status == "completed_ready_for_apply" and done.batch_verified is True

    run_dir = paths.runs_dir / run_id
    run_row = db.get_run(run_id)
    assert run_row is not None and run_row["integration_worktree"]
    int_wt = Path(str(run_row["integration_worktree"]))

    ok_before, proof_meta, reason_before = AutonomousDagRuntime._verify_integration_proof(
        run_id, ledger=db, paths=paths, require_writers=True
    )
    assert ok_before is True and reason_before == ""

    # Delete manifest.json and even plant a passing ledger verification row keyed to the `:missing:` state_id!
    manifest_path = run_dir / "integration" / "manifest.json"
    saved_manifest = manifest_path.read_text(encoding="utf-8")
    manifest_path.unlink()

    missing_state_id = runtime_mod._integration_state_id(run_dir, int_wt, git=False)
    assert ":missing:" in missing_state_id
    db.record_integration_verification(
        run_id=run_id,
        integration_state_id=missing_state_id,
        spec_digest=str(proof_meta["spec_digest"]),
        passed=True,
        checks=[{"id": "probe", "cmd": AC.check or "", "passed": True, "exit_code": 0}],
        detail="forged missing manifest proof",
    )

    ok_missing, _, reason_missing = AutonomousDagRuntime._verify_integration_proof(
        run_id, ledger=db, paths=paths, require_writers=True
    )
    assert ok_missing is False
    assert "missing" in reason_missing.lower()

    resumed_missing = runtime.resume_run(run_id, ledger=db, paths=paths)
    assert resumed_missing.status == "interrupted_one_way_door"
    assert resumed_missing.batch_verified is False
    assert resumed_missing.interrupt is not None
    assert resumed_missing.interrupt.reason == "delivery_gate_unmet"

    # Corrupt manifest.json (missing dict 'files') MUST also be rejected.
    manifest_path.write_text(json.dumps({"not_files": []}), encoding="utf-8")
    ok_corrupt, _, reason_corrupt = AutonomousDagRuntime._verify_integration_proof(
        run_id, ledger=db, paths=paths, require_writers=True
    )
    assert ok_corrupt is False
    assert "manifest" in reason_corrupt.lower()

    # Restore valid manifest.json, then verify any non-Git state_id encoding `missing` is still rejected.
    manifest_path.write_text(saved_manifest, encoding="utf-8")
    monkeypatch.setattr(runtime_mod, "_integration_state_id", lambda *_a, **_kw: "nongit:missing:abc123")
    ok_state_missing, _, reason_state_missing = AutonomousDagRuntime._verify_integration_proof(
        run_id, ledger=db, paths=paths, require_writers=True
    )
    assert ok_state_missing is False
    assert "missing" in reason_state_missing.lower()


def test_r10_runtime_is_hydration_managed_path_fails_closed_on_os_walk_error(tmp_path, monkeypatch):
    wt = tmp_path / "wt-walk-err"
    cfg_dir = wt / "config"
    sub_dir = cfg_dir / "unreadable_sub"
    sub_dir.mkdir(parents=True)
    (cfg_dir / ".env.local").write_text("TOKEN=ok\n", encoding="utf-8")

    copied_files = {"config/.env.local"}
    # Healthy traversal succeeds when all entries under `config/` are managed.
    assert runtime_mod._is_hydration_managed_path(wt, "config/", copied_files, {}) is True

    # Simulate an unreadable subdirectory triggering `os.walk`'s `onerror` callback AFTER
    # yielding a valid managed file (`found_any` becomes True).
    def fake_walk(top, topdown=True, onerror=None, followlinks=False):
        assert Path(top) == cfg_dir
        assert followlinks is False
        yield (str(cfg_dir), ["unreadable_sub"], [".env.local"])
        if onerror is not None:
            onerror(PermissionError(13, "Permission denied", str(sub_dir)))

    monkeypatch.setattr(runtime_mod.os, "walk", fake_walk)
    assert runtime_mod._is_hydration_managed_path(wt, "config/", copied_files, {}) is False


# ── R11 Runtime Regressions (Codex Round-11 Part A, Track A2) ───────────────


def test_r11_runtime_chained_reparse_target_swap_and_empty_dir_replacement_rejected(tmp_path):
    wt = tmp_path / "git-wt-r11"
    wt.mkdir()
    (wt / ".gitignore").write_text("vendor_cache/\nnode_modules/\n", encoding="utf-8")
    (wt / "app.py").write_text("x = 1\n", encoding="utf-8")
    _init_git_repo(wt)

    good_vendor = tmp_path / "good_vendor"
    good_vendor.mkdir()
    (good_vendor / "lib.py").write_text("SAFE = True\n", encoding="utf-8")
    evil_vendor = tmp_path / "evil_vendor"
    evil_vendor.mkdir()
    (evil_vendor / "lib.py").write_text("SAFE = False\n", encoding="utf-8")

    good_nm = tmp_path / "good_nm"
    good_nm.mkdir()
    (good_nm / "index.js").write_text("module.exports = 1;\n", encoding="utf-8")

    st_vendor = os.lstat(good_vendor.resolve())
    st_nm = os.lstat(good_nm.resolve())

    # Manifest with both rich identity metadata and legacy (no identity) entries.
    run_dir = tmp_path / "run_dir_ident"
    manifest_path = run_dir / "integration" / "hydration" / "hydration_manifest.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(
        json.dumps(
            {
                "allowed_reparse": [
                    {
                        "rel_path": "vendor_cache",
                        "resolved_target": str(good_vendor.resolve()),
                        "target_realpath": str(good_vendor.resolve()),
                        "target_dev": st_vendor.st_dev,
                        "target_ino": st_vendor.st_ino,
                        "target_is_dir": True,
                    }
                ],
                "allowed_reparse_targets": {
                    "vendor_cache": str(good_vendor.resolve()),
                    "node_modules": str(good_nm.resolve()),
                },
                "allowed_reparse_target_identities": {
                    "node_modules": {
                        "target_realpath": str(good_nm.resolve()),
                        "target_dev": st_nm.st_dev,
                        "target_ino": st_nm.st_ino,
                        "target_is_dir": True,
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    _copied, approved_targets, target_identities = runtime_mod._load_hydration_managed_paths(
        run_dir, include_identities=True
    )
    assert set(approved_targets.keys()) == {"vendor_cache", "node_modules"}
    assert target_identities["vendor_cache"]["target_ino"] == st_vendor.st_ino
    assert target_identities["node_modules"]["target_ino"] == st_nm.st_ino

    vendor_link = wt / "vendor_cache"
    nm_link = wt / "node_modules"
    _r10_make_dir_link(good_vendor.resolve(), vendor_link)
    _r10_make_dir_link(good_nm.resolve(), nm_link)

    try:
        # Healthy links pass both legacy (no identities) and identity-enforced checks.
        assert runtime_mod._is_approved_reparse_link(wt, "vendor_cache", approved_targets) is True
        assert (
            runtime_mod._is_approved_reparse_link(wt, "vendor_cache", approved_targets, target_identities)
            is True
        )
        assert runtime_mod._git_worktree_unclean(wt, run_dir=run_dir) == []

        # (a1) Chained reparse attack: replace `good_vendor` ITSELF with a junction/symlink to `evil_vendor`
        # while `wt/vendor_cache` readlink text stays completely unchanged!
        shutil.rmtree(good_vendor)
        _r10_make_dir_link(evil_vendor.resolve(), good_vendor)

        # Rejected BOTH on legacy manifests (no target_identities) AND with target_identities!
        assert runtime_mod._is_approved_reparse_link(wt, "vendor_cache", approved_targets) is False
        assert (
            runtime_mod._is_approved_reparse_link(wt, "vendor_cache", approved_targets, target_identities)
            is False
        )
        unclean_chained = runtime_mod._git_worktree_unclean(wt, run_dir=run_dir)
        assert any("vendor_cache" in entry for entry in unclean_chained), unclean_chained

        # (a2) Recorded target_dev/target_ino/target_is_dir mismatch catches non-link target replacement too.
        _r10_remove_dir_link(good_vendor)
        good_vendor.mkdir()
        wrong_ident = {
            "vendor_cache": {
                "target_realpath": str(good_vendor.resolve()),
                "target_dev": st_vendor.st_dev,
                "target_ino": st_vendor.st_ino + 999_999,
                "target_is_dir": True,
            }
        }
        assert runtime_mod._is_approved_reparse_link(wt, "vendor_cache", approved_targets, wrong_ident) is False
        wrong_type_ident = {
            "vendor_cache": {
                "target_realpath": str(good_vendor.resolve()),
                "target_dev": os.lstat(good_vendor.resolve()).st_dev,
                "target_ino": os.lstat(good_vendor.resolve()).st_ino,
                "target_is_dir": False,
            }
        }
        assert (
            runtime_mod._is_approved_reparse_link(wt, "vendor_cache", approved_targets, wrong_type_ident)
            is False
        )

        # (b) Empty real directory replacing an unignored approved reparse link (`node_modules`):
        # `git status` emits ZERO entries for an empty unignored directory, yet `_git_worktree_unclean`
        # MUST still catch it via direct manifest verification!
        wt_unignored = tmp_path / "git-wt-r11-empty-unignored"
        wt_unignored.mkdir()
        (wt_unignored / "app.py").write_text("x = 1\n", encoding="utf-8")
        _init_git_repo(wt_unignored)
        (wt_unignored / "node_modules").mkdir()  # intentionally EMPTY real directory (not in .gitignore)
        raw_status = runtime_mod._git(
            wt_unignored,
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            "--ignored=matching",
            "--no-renames",
            "-z",
        )
        assert raw_status == b""
        unclean_empty = runtime_mod._git_worktree_unclean(wt_unignored, run_dir=run_dir)
        assert unclean_empty == [
            "node_modules (missing or unapproved reparse)",
            "vendor_cache (missing or unapproved reparse)",
        ], unclean_empty
    finally:
        for lnk in (vendor_link, nm_link, good_vendor):
            if os.path.lexists(lnk):
                if runtime_mod.is_reparse_or_symlink(lnk):
                    _r10_remove_dir_link(lnk)
                elif lnk.is_dir():
                    shutil.rmtree(lnk)


def test_r11_runtime_scratch_dir_nested_symlink_rejected(tmp_path, monkeypatch):
    wt = tmp_path / "git-wt-r11-scratch"
    wt.mkdir()
    (wt / ".gitignore").write_text("__pycache__/\n.pytest_cache/\n", encoding="utf-8")
    (wt / "app.py").write_text("x = 1\n", encoding="utf-8")
    _init_git_repo(wt)

    outside = tmp_path / "outside_secret"
    outside.mkdir()
    (outside / "secret.txt").write_text("SECRET\n", encoding="utf-8")

    # (a) Gitignored collapsed scratch dir `!! __pycache__/` with nested unauthorized symlink/junction MUST fail.
    pycache = wt / "__pycache__"
    nested = pycache / "sub"
    nested.mkdir(parents=True)
    (pycache / "app.cpython-312.pyc").write_text("pyc\n", encoding="utf-8")
    assert runtime_mod._git_worktree_unclean(wt) == []

    evil_link = nested / "evil_link"
    _r10_make_dir_link(outside, evil_link)
    try:
        unclean_ignored = runtime_mod._git_worktree_unclean(wt)
        assert any("__pycache__" in entry for entry in unclean_ignored), unclean_ignored
    finally:
        if os.path.lexists(evil_link):
            _r10_remove_dir_link(evil_link)

    assert runtime_mod._git_worktree_unclean(wt) == []

    # (b) Unignored scratch dir containing a nested symlink/junction is ALSO rejected (including ancestor link).
    wt2 = tmp_path / "git-wt-r11-scratch-unignored"
    wt2.mkdir()
    (wt2 / "app.py").write_text("x = 1\n", encoding="utf-8")
    _init_git_repo(wt2)
    pc2 = wt2 / "__pycache__"
    pc2.mkdir()
    (pc2 / "ok.pyc").write_text("ok\n", encoding="utf-8")
    assert runtime_mod._git_worktree_unclean(wt2) == []

    evil_link2 = pc2 / "sneaky"
    _r10_make_dir_link(outside, evil_link2)
    try:
        unclean_unignored = runtime_mod._git_worktree_unclean(wt2)
        assert any("__pycache__" in entry for entry in unclean_unignored), unclean_unignored
    finally:
        if os.path.lexists(evil_link2):
            _r10_remove_dir_link(evil_link2)

    # (c) Walk error inside a collapsed scratch dir (`!! .pytest_cache/`) fails closed.
    pytest_cache = wt / ".pytest_cache"
    pytest_cache.mkdir()
    (pytest_cache / "README.md").write_text("cache\n", encoding="utf-8")
    assert runtime_mod._git_worktree_unclean(wt) == []

    orig_walk = runtime_mod.os.walk

    def failing_walk(top, topdown=True, onerror=None, followlinks=False):
        if Path(top) == pytest_cache:
            yield (str(pytest_cache), ["locked"], ["README.md"])
            if onerror is not None:
                onerror(PermissionError(13, "Permission denied", str(pytest_cache / "locked")))
            return
        yield from orig_walk(top, topdown=topdown, onerror=onerror, followlinks=followlinks)

    monkeypatch.setattr(runtime_mod.os, "walk", failing_walk)
    unclean_walk_err = runtime_mod._git_worktree_unclean(wt)
    assert any(".pytest_cache" in entry for entry in unclean_walk_err), unclean_walk_err


def test_r11_runtime_resume_rejects_succeeded_task_with_failed_check_or_observed_json_tampering(
    repo, tmp_path, monkeypatch
):
    db, paths = harness.db(), resolve_paths()
    runtime = AutonomousDagRuntime()

    def _seed_checkpoint(run_id: str, plan: PartitionPlan, task_map: dict[str, str]) -> None:
        cp = paths.runs_dir / run_id / "runtime_state.json"
        cp.parent.mkdir(parents=True, exist_ok=True)
        cp.write_text(
            json.dumps(
                {
                    "run_id": run_id,
                    "plan": plan.model_dump(mode="json"),
                    "task_map": task_map,
                    "state": DagRunState(run_id=run_id, status="running").model_dump(mode="json"),
                }
            ),
            encoding="utf-8",
        )

    # Case (a): Persisted SUCCEEDED row with `checks[].passed == False` MUST interrupt on resume_run.
    run_chk = "r-r11-resume-failed-check"
    s_a = _slice("slice_a", write_scope=["a.txt"])
    plan_chk = validate_and_partition_feature(
        run_id=run_chk, project_root=str(repo), objective="resume failed check guard", slices=[s_a]
    )
    t_chk = _prepare_slice_task(db, run_id=run_chk, request_id="slice_a", project_root=repo, module=s_a)
    tid_chk = str(t_chk["task_id"])
    wt_chk = tmp_path / "wt-r11-chk"
    shutil.copytree(repo, wt_chk)
    _commit_worker_result(
        db,
        run_id=run_chk,
        task_id=tid_chk,
        worker_dir=wt_chk,
        write_files={"a.txt": "ok\n"},
        state=TaskState.SUCCEEDED,
        observed_overrides={
            "checks": [VerificationCheckResult(id="probe", cmd=AC.check or "", exit_code=1, passed=False)],
        },
    )
    _seed_checkpoint(run_chk, plan_chk, {"slice_a": tid_chk})

    called_chk: list[str] = []
    res_chk = runtime.resume_run(
        run_chk,
        ledger=db,
        paths=paths,
        executor_fn=lambda tid: called_chk.append(tid),  # type: ignore[arg-type, return-value]
        max_workers=1,
    )
    assert res_chk.status == "interrupted_one_way_door"
    assert res_chk.batch_verified is False
    assert res_chk.interrupt is not None
    assert res_chk.interrupt.reason == "delivery_gate_unmet"
    assert res_chk.interrupt.task_id == tid_chk
    assert called_chk == []
    assert tid_chk not in res_chk.completed_tasks
    assert db.get_task(tid_chk)["state"] == TaskState.SUCCEEDED.value

    # Case (b): Persisted SUCCEEDED row with clean `result_json` but tampered independent `observed_json`
    # MUST interrupt with `scope_or_tampering_violation` on resume_run (never auto-accept).
    run_obs = "r-r11-resume-obs-tamper"
    plan_obs = validate_and_partition_feature(
        run_id=run_obs, project_root=str(repo), objective="resume observed_json guard", slices=[s_a]
    )
    t_obs = _prepare_slice_task(db, run_id=run_obs, request_id="slice_a", project_root=repo, module=s_a)
    tid_obs = str(t_obs["task_id"])
    wt_obs = tmp_path / "wt-r11-obs"
    shutil.copytree(repo, wt_obs)
    _commit_worker_result(
        db,
        run_id=run_obs,
        task_id=tid_obs,
        worker_dir=wt_obs,
        write_files={"a.txt": "ok\n"},
        state=TaskState.SUCCEEDED,
    )
    _seed_checkpoint(run_obs, plan_obs, {"slice_a": tid_obs})

    tampered_obs_json = json.dumps(
        {
            "agent_id": "codex",
            "family": "openai",
            "cwd": str(wt_obs),
            "exit_code": 0,
            "duration_s": 0.05,
            "test_tampering_detected": True,
            "tampered_files": ["tests/test_probe.py"],
        }
    )
    orig_list_tasks = db.list_tasks
    orig_get_task = db.get_task

    def _inject_obs(row: dict[str, object] | None) -> dict[str, object] | None:
        if row is not None and row.get("task_id") == tid_obs:
            enriched = dict(row)
            enriched["observed_json"] = tampered_obs_json
            return enriched
        return row

    monkeypatch.setattr(
        db,
        "list_tasks",
        lambda rid: [_inject_obs(r) for r in orig_list_tasks(rid)],
    )
    monkeypatch.setattr(db, "get_task", lambda tid: _inject_obs(orig_get_task(tid)))

    called_obs: list[str] = []
    res_obs = runtime.resume_run(
        run_obs,
        ledger=db,
        paths=paths,
        executor_fn=lambda tid: called_obs.append(tid),  # type: ignore[arg-type, return-value]
        max_workers=1,
    )
    assert res_obs.status == "interrupted_one_way_door"
    assert res_obs.batch_verified is False
    assert res_obs.interrupt is not None
    assert res_obs.interrupt.reason == "scope_or_tampering_violation"
    assert res_obs.interrupt.task_id == tid_obs
    assert called_obs == []
    assert tid_obs not in res_obs.completed_tasks
    assert orig_get_task(tid_obs)["state"] == TaskState.SUCCEEDED.value


def test_r11_runtime_meson_options_txt_not_doc_exempt():
    build_manifests = (
        "meson_options.txt",
        "sub/meson_options.txt",
        "MESON_OPTIONS.TXT",
        "meson.build",
        "meson.options",
        "vcpkg.json",
        "conanfile.txt",
        "go.mod",
        "go.sum",
        "Cargo.toml",
        "Cargo.lock",
        "package.json",
        "package-lock.json",
        "pnpm-lock.yaml",
        "yarn.lock",
        "pom.xml",
        "build.gradle",
        "build.gradle.kts",
        "settings.gradle",
        "settings.gradle.kts",
    )
    for rel in build_manifests:
        assert runtime_mod._is_build_or_dependency_path(rel) is True, rel
        assert runtime_mod._is_doc_only_path(rel) is False, rel

    # Regular plain-text documentation remains doc-only.
    assert runtime_mod._is_doc_only_path("docs/notes.txt") is True

    # Missing diff AND binary diff on uncontracted `meson_options.txt` (and `conanfile.txt`) fail closed.
    for rel in ("meson_options.txt", "sub/meson_options.txt", "conanfile.txt", "package.json", "Cargo.toml"):
        brief = TaskBrief(goal="update build manifest", risk=RiskLevel.LOW, write_scope=[rel], access=AccessMode.WRITE)
        owd_missing = detect_one_way_door(
            task_row={"task_id": "t-r11-meson-missing", "state": "succeeded"},
            observed=_obs(diff_files=[rel]),
            brief=brief,
            contract_paths=["unrelated.py"],
            diff_text="",
        )
        assert owd_missing is not None and owd_missing.reason == "uncontracted_api_or_security", rel
        assert owd_missing.escalation_payload.get("missing_diff_evidence") is True

        binary_section = f"diff --git a/{rel} b/{rel}\nBinary files a/{rel} and b/{rel} differ\n"
        owd_binary = detect_one_way_door(
            task_row={"task_id": "t-r11-meson-bin", "state": "succeeded"},
            observed=_obs(diff_files=[rel]),
            brief=brief,
            contract_paths=["unrelated.py"],
            diff_text=binary_section,
        )
        assert owd_binary is not None and owd_binary.reason == "uncontracted_api_or_security", rel
        assert rel in owd_binary.escalation_payload.get("uninspectable_binary_paths", []), rel


def test_r11_runtime_porcelain_z_preserves_literal_backslashes(tmp_path, monkeypatch):
    wt = tmp_path / "wt-r11-backslash"
    wt.mkdir()
    (wt / "config").mkdir()
    (wt / "config" / ".env.local").write_text("A=1\n", encoding="utf-8")

    # Literal backslashes in POSIX filenames MUST NOT be converted to `/` path separators.
    assert runtime_mod._clean_raw_rel("notes\\__pycache__\\memo") == "notes\\__pycache__\\memo"
    assert runtime_mod._is_untracked_scratch_path("notes\\__pycache__\\memo") is False
    assert runtime_mod._is_untracked_scratch_path("notes\\node_modules\\readme.txt") is False
    assert (
        runtime_mod._is_hydration_managed_path(wt, "config\\.env.local", {"config/.env.local"}, {})
        is False
    )

    run_dir = tmp_path / "run-r11-bs"
    manifest = run_dir / "integration" / "hydration" / "hydration_manifest.json"
    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text(json.dumps({"copied_env_files": ["config/.env.local"]}), encoding="utf-8")

    raw_z = (
        b"?? notes\\__pycache__\\memo\0"
        b"?? notes\\node_modules\\readme.txt\0"
        b"?? config\\.env.local\0"
        b"?? config/.env.local\0"
    )
    monkeypatch.setattr(runtime_mod, "_git", lambda _wt, *_args, **_kw: raw_z)

    unclean = runtime_mod._git_worktree_unclean(wt, run_dir=run_dir)
    assert "?? notes\\__pycache__\\memo" in unclean, unclean
    assert "?? notes\\node_modules\\readme.txt" in unclean, unclean
    assert "?? config\\.env.local" in unclean, unclean
    assert "?? config/.env.local" not in unclean, unclean


def test_r11_runtime_huge_int_duration_s_returns_structured_interrupt_not_overflow(repo):
    huge = 10**400
    assert (
        runtime_mod._is_valid_raw_observed({"exit_code": 0, "cwd": "/wt", "duration_s": huge})
        is False
    )
    assert (
        runtime_mod._is_valid_raw_observed({"exit_code": 0, "cwd": "/wt", "duration_s": -huge})
        is False
    )

    db = harness.db()
    run_id = "r-r11-huge-duration"
    s_a = _slice("slice_a", write_scope=["a.txt"])
    t_a = _prepare_slice_task(db, run_id=run_id, request_id="slice_a", project_root=repo, module=s_a)
    tid_a = str(t_a["task_id"])

    def exec_huge_duration(tid: str):
        return SimpleNamespace(
            run_id=run_id,
            task_id=tid,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done"),
            observed={
                "agent_id": "codex",
                "family": "openai",
                "cwd": "/wt",
                "exit_code": 0,
                "duration_s": huge,
            },
        )

    _res, _rows, owd = AutonomousDagRuntime._run_wave_bounded(
        ready=["slice_a"],
        task_map={"slice_a": tid_a},
        executor=exec_huge_duration,
        max_workers=1,
        ledger=db,
        contract_paths=[],
        run_id=run_id,
    )
    assert owd is not None
    assert owd.reason == "delivery_gate_unmet"
    assert owd.task_id == tid_a


def test_r11_runtime_on_task_complete_error_not_invoked_twice_and_never_masks_base_exception(
    repo, monkeypatch
):
    db = harness.db()
    run_id = "r-r11-on-complete-guard"
    s_a = _slice("slice_a", write_scope=["a.txt"])
    s_b = _slice("slice_b", write_scope=["b.txt"])
    t_a = _prepare_slice_task(db, run_id=run_id, request_id="slice_a", project_root=repo, module=s_a)
    t_b = _prepare_slice_task(db, run_id=run_id, request_id="slice_b", project_root=repo, module=s_b)
    tid_a, tid_b = str(t_a["task_id"]), str(t_b["task_id"])

    # (a) Exception originating from `on_task_complete` MUST invoke callback ONCE and propagate cleanly.
    release_b = Event()
    calls_a: list[int] = []

    def exec_a_fast_b_wait(tid: str) -> TaskExecutionResult:
        if tid == tid_b:
            release_b.wait(timeout=5.0)
        return TaskExecutionResult(
            run_id=run_id,
            task_id=tid,
            attempt=1,
            state=TaskState.SUCCEEDED,
            observed=_obs(str(repo), diff_files=["a.txt" if tid == tid_a else "b.txt"]),
            claimed=ClaimedReport(status="done"),
        )

    def failing_on_complete() -> None:
        calls_a.append(1)
        raise RuntimeError("primary checkpoint write error")

    try:
        with pytest.raises(RuntimeError, match="primary checkpoint write error"):
            AutonomousDagRuntime._run_wave_bounded(
                ready=["slice_a", "slice_b"],
                task_map={"slice_a": tid_a, "slice_b": tid_b},
                executor=exec_a_fast_b_wait,
                max_workers=2,
                ledger=db,
                contract_paths=[],
                run_id=run_id,
                on_task_complete=failing_on_complete,
            )
    finally:
        release_b.set()
    assert calls_a == [1]

    # (b) `SystemExit` followed by a failing cleanup `on_task_complete` MUST invoke cleanup ONCE
    # and STILL propagate the original `SystemExit` (never masked by the secondary error).
    calls_b: list[int] = []
    release_b2 = Event()

    def exec_wait_b2(tid: str) -> TaskExecutionResult:
        release_b2.wait(timeout=5.0)
        return TaskExecutionResult(
            run_id=run_id,
            task_id=tid,
            attempt=1,
            state=TaskState.SUCCEEDED,
            observed=_obs(str(repo)),
            claimed=ClaimedReport(status="done"),
        )

    def raise_system_exit(_fs, **_kw):
        raise SystemExit(42)

    def failing_cleanup() -> None:
        calls_b.append(1)
        raise OSError("secondary cleanup checkpoint failure")

    monkeypatch.setattr(runtime_mod, "wait", raise_system_exit)
    try:
        with pytest.raises(SystemExit) as exc_info:
            AutonomousDagRuntime._run_wave_bounded(
                ready=["slice_a", "slice_b"],
                task_map={"slice_a": tid_a, "slice_b": tid_b},
                executor=exec_wait_b2,
                max_workers=2,
                ledger=db,
                contract_paths=[],
                run_id=run_id,
                on_task_complete=failing_cleanup,
            )
    finally:
        release_b2.set()
    assert exc_info.value.code == 42
    assert calls_b == [1]


# ── R12 Runtime Regressions (Codex Round-12 Part A, Track A2) ───────────────


def test_r12_runtime_missing_manifest_approved_reparse_link_flagged_unclean(tmp_path, monkeypatch):
    wt = tmp_path / "git-wt-r12-missing-reparse"
    wt.mkdir()
    (wt / ".gitignore").write_text("node_modules/\n", encoding="utf-8")
    (wt / "app.py").write_text("x = 1\n", encoding="utf-8")
    _init_git_repo(wt)

    good_nm = tmp_path / "good_nm"
    good_nm.mkdir()
    (good_nm / "index.js").write_text("module.exports = 1;\n", encoding="utf-8")
    st_nm = os.lstat(good_nm.resolve())

    run_dir = tmp_path / "run_dir_r12_missing"
    manifest_path = run_dir / "integration" / "hydration" / "hydration_manifest.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(
        json.dumps(
            {
                "allowed_reparse": [
                    {
                        "rel_path": "node_modules",
                        "resolved_target": str(good_nm.resolve()),
                        "target_realpath": str(good_nm.resolve()),
                        "target_dev": st_nm.st_dev,
                        "target_ino": st_nm.st_ino,
                        "target_is_dir": True,
                    }
                ],
                "allowed_reparse_targets": {"node_modules": str(good_nm.resolve())},
            }
        ),
        encoding="utf-8",
    )

    nm_link = wt / "node_modules"
    _r10_make_dir_link(good_nm.resolve(), nm_link)
    try:
        # Healthy manifest link passes cleanly.
        assert runtime_mod._git_worktree_unclean(wt, run_dir=run_dir) == []

        # OSError during inspection while link exists fails closed.
        orig_check = runtime_mod._is_approved_reparse_link

        def _raise_oserror(*_args, **_kwargs):
            raise PermissionError(13, "Access denied", str(nm_link))

        monkeypatch.setattr(runtime_mod, "_is_approved_reparse_link", _raise_oserror)
        unclean_err = runtime_mod._git_worktree_unclean(wt, run_dir=run_dir)
        assert "node_modules (missing or unapproved reparse)" in unclean_err, unclean_err
        monkeypatch.setattr(runtime_mod, "_is_approved_reparse_link", orig_check)

        # Delete the manifest-approved link completely -> git status is empty, yet worktree MUST be flagged unclean!
        _r10_remove_dir_link(nm_link)
        assert not os.path.lexists(nm_link)
        raw_status = runtime_mod._git(
            wt,
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            "--ignored=matching",
            "--no-renames",
            "-z",
        )
        assert raw_status == b""
        unclean_missing = runtime_mod._git_worktree_unclean(wt, run_dir=run_dir)
        assert unclean_missing == ["node_modules (missing or unapproved reparse)"], unclean_missing
    finally:
        if os.path.lexists(nm_link):
            if runtime_mod.is_reparse_or_symlink(nm_link):
                _r10_remove_dir_link(nm_link)
            elif nm_link.is_dir():
                shutil.rmtree(nm_link)


def test_r12_runtime_cleanup_keyboard_interrupt_never_masks_system_exit(repo, monkeypatch):
    db = harness.db()
    run_id = "r-r12-cleanup-ki-guard"
    s_a = _slice("slice_a", write_scope=["a.txt"])
    s_b = _slice("slice_b", write_scope=["b.txt"])
    t_a = _prepare_slice_task(db, run_id=run_id, request_id="slice_a", project_root=repo, module=s_a)
    t_b = _prepare_slice_task(db, run_id=run_id, request_id="slice_b", project_root=repo, module=s_b)
    tid_a, tid_b = str(t_a["task_id"]), str(t_b["task_id"])

    calls: list[int] = []
    release = Event()

    def exec_wait(tid: str) -> TaskExecutionResult:
        release.wait(timeout=5.0)
        return TaskExecutionResult(
            run_id=run_id,
            task_id=tid,
            attempt=1,
            state=TaskState.SUCCEEDED,
            observed=_obs(str(repo)),
            claimed=ClaimedReport(status="done"),
        )

    def raise_system_exit(_fs, **_kw):
        raise SystemExit(42)

    def cleanup_keyboard_interrupt() -> None:
        calls.append(1)
        raise KeyboardInterrupt("ctrl-c during cleanup checkpoint")

    monkeypatch.setattr(runtime_mod, "wait", raise_system_exit)
    try:
        with pytest.raises(SystemExit) as exc_info:
            AutonomousDagRuntime._run_wave_bounded(
                ready=["slice_a", "slice_b"],
                task_map={"slice_a": tid_a, "slice_b": tid_b},
                executor=exec_wait,
                max_workers=2,
                ledger=db,
                contract_paths=[],
                run_id=run_id,
                on_task_complete=cleanup_keyboard_interrupt,
            )
    finally:
        release.set()
    assert exc_info.value.code == 42
    assert calls == [1]


def test_r12_runtime_cmakecache_txt_not_doc_exempt_on_missing_diff():
    cmake_files = (
        "CMakeCache.txt",
        "build/CMakeCache.txt",
        "cmakecache.txt",
        "CMakeLists.txt",
        "CMakeOutput.txt",
        "cmake_install_manifest.txt",
        "sub/cmake-toolchain.txt",
    )
    for rel in cmake_files:
        assert runtime_mod._is_build_or_dependency_path(rel) is True, rel
        assert runtime_mod._is_doc_only_path(rel) is False, rel

    # Regular plain-text documentation remains doc-only.
    assert runtime_mod._is_doc_only_path("docs/notes.txt") is True

    for rel in ("CMakeCache.txt", "build/CMakeCache.txt", "cmake_install_manifest.txt"):
        brief = TaskBrief(goal="update cmake cache", risk=RiskLevel.LOW, write_scope=[rel], access=AccessMode.WRITE)
        owd_missing = detect_one_way_door(
            task_row={"task_id": "t-r12-cmake-missing", "state": "succeeded"},
            observed=_obs(diff_files=[rel]),
            brief=brief,
            contract_paths=["unrelated.py"],
            diff_text="",
        )
        assert owd_missing is not None and owd_missing.reason == "uncontracted_api_or_security", rel
        assert owd_missing.escalation_payload.get("missing_diff_evidence") is True

        binary_section = f"diff --git a/{rel} b/{rel}\nBinary files a/{rel} and b/{rel} differ\n"
        owd_binary = detect_one_way_door(
            task_row={"task_id": "t-r12-cmake-bin", "state": "succeeded"},
            observed=_obs(diff_files=[rel]),
            brief=brief,
            contract_paths=["unrelated.py"],
            diff_text=binary_section,
        )
        assert owd_binary is not None and owd_binary.reason == "uncontracted_api_or_security", rel
        assert rel in owd_binary.escalation_payload.get("uninspectable_binary_paths", []), rel


def test_r12_runtime_scratch_dir_non_regular_leaf_rejected(tmp_path, monkeypatch):
    wt = tmp_path / "git-wt-r12-scratch-fifo"
    wt.mkdir()
    (wt / ".gitignore").write_text("__pycache__/\n", encoding="utf-8")
    (wt / "app.py").write_text("x = 1\n", encoding="utf-8")
    _init_git_repo(wt)

    pycache = wt / "__pycache__"
    pycache.mkdir()
    leaf = pycache / "pipe_leaf.pyc"
    leaf.write_text("regular\n", encoding="utf-8")

    # Regular file leaf inside collapsed gitignored scratch dir is accepted.
    assert runtime_mod._scratch_dir_has_unapproved_entries(wt, pycache, approved={}) is False
    assert runtime_mod._git_worktree_unclean(wt) == []

    orig_lstat = os.lstat

    def _matches_leaf(target: object) -> bool:
        try:
            return Path(os.fspath(target)) == leaf  # type: ignore[arg-type]
        except (TypeError, ValueError):
            return False

    # Non-regular FIFO and socket leaves inside collapsed `__pycache__/` MUST fail closed.
    for fake_mode in (stat.S_IFIFO | 0o600, stat.S_IFSOCK | 0o600):
        def _fake_lstat(path, *, _mode=fake_mode, **kwargs):
            if _matches_leaf(path):
                return SimpleNamespace(st_mode=_mode, st_file_attributes=0)
            return orig_lstat(path, **kwargs)

        monkeypatch.setattr(os, "lstat", _fake_lstat)
        assert runtime_mod._scratch_dir_has_unapproved_entries(wt, pycache, approved={}) is True
        unclean = runtime_mod._git_worktree_unclean(wt)
        assert any("__pycache__" in entry for entry in unclean), unclean

    # OSError during `os.lstat` on leaf inside collapsed `__pycache__/` MUST also fail closed.
    def _failing_lstat(path, **kwargs):
        if _matches_leaf(path):
            raise PermissionError(13, "Permission denied", str(leaf))
        return orig_lstat(path, **kwargs)

    monkeypatch.setattr(os, "lstat", _failing_lstat)
    assert runtime_mod._scratch_dir_has_unapproved_entries(wt, pycache, approved={}) is True
    unclean_err = runtime_mod._git_worktree_unclean(wt)
    assert any("__pycache__" in entry for entry in unclean_err), unclean_err

