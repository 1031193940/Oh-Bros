"""S6a cancellation and release-gate regressions using real ledger attempts."""

from __future__ import annotations

import json
import os
import shutil
import threading
from time import monotonic

import pytest

import test_v05_phase3_review_regressions_b as dag
from oh_bros import runtime
from oh_bros.contracts import AccessMode, RiskLevel, TaskBrief, TaskRole, TaskState
from oh_bros.paths import resolve_paths
from oh_bros.workspace.feature_partitioner import validate_and_partition_feature

repo = dag.repo
RUN = "r-wave-shutdown"


def _prepare(db, repo, module):
    row = dag._prepare_slice_task(
        db, run_id=RUN, request_id=module.slice_id, project_root=repo, module=module
    )
    return row["task_id"]


@pytest.mark.parametrize("trigger", ["needs_decision", "exception", "keyboard", "stalled"])
def test_wave_cancels_only_its_peer_and_closes_attempt(repo, trigger, monkeypatch):
    db = dag.harness.db()
    mapping = {name: _prepare(db, repo, dag._slice(name)) for name in ("peer", "stop", "queued")}
    unrelated = _prepare(db, repo, dag._slice("unrelated"))
    db.claim_task_attempt(task_id=unrelated, account_key=unrelated, pid=os.getpid())
    other_span = db.record_span(RUN, "agent_exec", monotonic(), task_id=unrelated, attempt=1)
    ready, release, stopped = threading.Event(), threading.Event(), threading.Event()
    cancellation = threading.Event()
    threads = set(threading.enumerate())
    launched = []
    if trigger == "stalled":
        monkeypatch.setattr(runtime, "_WAVE_JOIN_S", 0.1)

    def execute(tid, *, cancel_event):
        launched.append(tid)
        assert cancel_event is cancellation
        if tid == mapping["peer"]:
            attempt, _ = db.try_claim_attempt_fence(task_id=tid, pid=os.getpid())
            assert db.try_acquire_channel_lease(
                task_id=tid, attempt=attempt, bucket_key="peer", pid=os.getpid()
            )
            db.record_span(RUN, "queue_wait", monotonic(), task_id=tid)
            db.record_span(RUN, "agent_exec", monotonic(), task_id=tid, attempt=attempt)
            ready.set()
            try:
                assert cancel_event.wait(5)
                if trigger == "stalled":
                    release.wait(5)
                raise RuntimeError("cancelled")
            finally:
                stopped.set()
        assert ready.wait(5)
        if trigger == "keyboard":
            raise KeyboardInterrupt
        if trigger == "exception":
            raise RuntimeError("worker failed")
        return dag._commit_worker_result(
            db, run_id=RUN, task_id=tid, worker_dir=repo,
            state=TaskState.NEEDS_DECISION, claimed_status="needs_decision",
        )

    def wave():
        return runtime.AutonomousDagRuntime._run_wave_bounded(
            list(mapping), mapping, execute, 2, ledger=db, contract_paths=[],
            cancel_event=cancellation, run_id=RUN,
        )

    started = monotonic()
    try:
        if trigger == "keyboard":
            with pytest.raises(KeyboardInterrupt):
                wave()
        else:
            _, _, interrupt = wave()
            assert interrupt.reason == ("execution_failed" if trigger == "exception" else "needs_decision")
        assert cancellation.is_set() and mapping["queued"] not in launched
        if trigger == "stalled":
            assert monotonic() - started < 2 and not stopped.is_set()
        else:
            assert stopped.is_set()
            assert not any(t.name.startswith("oh-bros-dag-worker") for t in set(threading.enumerate()) - threads)
        assert db.get_task(mapping["peer"])["state"] == "interrupted"
        assert db.get_task(mapping["queued"])["state"] == "prepared"
        assert {lease["task_id"] for lease in db.list_active_leases()} == {unrelated}
        spans = db.list_spans(RUN)
        assert [s["span_id"] for s in spans if s["end_s"] is None] == [other_span]
        assert sum(s["outcome"] == "interrupted" for s in spans) == 2
    finally:
        release.set()
        assert stopped.wait(5)


def test_executor_without_cancel_kwarg_observes_lease_loss_during_join(repo, monkeypatch):
    from oh_bros import runner

    db = dag.harness.db()
    mapping = {name: _prepare(db, repo, dag._slice(name)) for name in ("peer", "stop")}
    ready, stopped = threading.Event(), threading.Event()
    monkeypatch.setattr(runner, "HEARTBEAT_INTERVAL_S", 0.02)

    def execute(tid):
        if tid == mapping["stop"]:
            assert ready.wait(5)
            raise KeyboardInterrupt
        attempt, slot = db.try_claim_attempt_fence(task_id=tid, pid=os.getpid())
        stop, heartbeat, lost = runner._start_heartbeat(db, slot)
        try:
            ready.set()
            assert lost.wait(5)
            # A final span opened during shutdown must be closed by the second sweep.
            db.record_span(RUN, "verify", monotonic(), task_id=tid, attempt=attempt)
            stopped.set()
            raise RuntimeError("lease revoked")
        finally:
            stop.set()
            heartbeat.join(timeout=1)

    with pytest.raises(KeyboardInterrupt):
        runtime.AutonomousDagRuntime._run_wave_bounded(
            list(mapping), mapping, execute, 2, ledger=db, contract_paths=[], run_id=RUN,
        )
    assert stopped.is_set() and not db.list_active_leases()
    assert db.get_task(mapping["peer"])["state"] == "interrupted"
    assert [s["outcome"] for s in db.list_spans(RUN)] == ["interrupted"]


def _run_single_slice(repo, tmp_path, monkeypatch, kind, *, frozen_update=False):
    # Leave room for SQLite's hashed lock name and journal suffix on Windows.
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "d"))
    db, paths = dag.harness.db(), resolve_paths()
    if kind == "read":
        module = dag._slice("inspect", access=AccessMode.READ_ONLY, role=TaskRole.EXPLORE)
    else:
        module = dag._slice("write", risk=RiskLevel(kind))
    plan = validate_and_partition_feature(
        run_id=RUN, project_root=str(repo), objective="check delivery", slices=[module]
    )
    if frozen_update:
        (repo / "write.txt").write_text("before\n")
        db.prepare_task(
            run_id=RUN, request_id=module.slice_id, project_root=str(repo),
            agent_id="codex", family="openai", model="gpt-5", effort="high",
            brief=TaskBrief(
                goal=module.goal, role=module.role, risk=module.risk, access=module.access,
                write_scope=module.write_scope, acceptance_criteria=module.acceptance_criteria,
                frozen_paths=["*.txt"], allow_frozen_path_updates=["write.txt"],
                override_reason="Update frozen fixture",
            ),
        )
    else:
        _prepare(db, repo, module)
    directory = paths.runs_dir / RUN
    shutil.copytree(repo, directory / "baseline_snapshot", dirs_exist_ok=True)

    def execute(tid):
        worker = tmp_path / tid
        shutil.copytree(repo, worker)
        return dag._commit_worker_result(
            db, run_id=RUN, task_id=tid, worker_dir=worker,
            write_files=None if kind == "read" else {"write.txt": "ok\n"},
        )

    engine = runtime.AutonomousDagRuntime()
    state = engine.run_plan(plan, ledger=db, paths=paths, executor_fn=execute)
    return engine, db, paths, state


def test_resume_accepts_proof_with_frozen_update(repo, tmp_path, monkeypatch):
    engine, db, paths, state = _run_single_slice(repo, tmp_path, monkeypatch, "low", frozen_update=True)
    directory = paths.runs_dir / RUN
    proof = json.loads((directory / "integration" / "proof.json").read_bytes())
    assert proof["effective_spec_digest"] != runtime.compute_effective_spec_digest([dag.AC], proof["frozen_paths"])
    assert state.batch_verified, state.interrupt
    resumed = engine.resume_run(RUN, ledger=db, paths=paths)
    assert resumed.batch_verified and resumed.interrupt is None
    checkpoint = json.loads((directory / "runtime_state.json").read_bytes())
    assert checkpoint["effective_spec_digest"] == proof["effective_spec_digest"]


def test_mixed_release_blockers_interrupt(repo, tmp_path, monkeypatch):
    engine, db, paths, state = _run_single_slice(repo, tmp_path, monkeypatch, "medium")
    assert state.status == "completed_needs_review"
    reasons = ["missing_independent_review", "missing_integration_verification"]
    decision = {"allowed": False, "blocking_reasons": reasons}
    monkeypatch.setattr(runtime, "_evaluate_release_gate", lambda *args: {"release_gate": decision})
    blocked = engine.resume_run(RUN, ledger=db, paths=paths)
    assert blocked.interrupt is not None
    assert blocked.interrupt.reason == "delivery_gate_unmet"
    assert blocked.interrupt.escalation_payload["blocking_reasons"] == reasons
    assert not blocked.batch_verified and blocked.next_step is None


@pytest.mark.parametrize("kind", ["read", "low", "medium"])
def test_dag_gate(repo, tmp_path, kind, monkeypatch):
    if kind == "low":
        cfg_dir = resolve_paths().config_dir
        cfg_dir.mkdir(parents=True, exist_ok=True)
        (cfg_dir / "preferences.yaml").write_text("perf_rollout:\n  review_plan_v2: false\n", encoding="utf-8")
    engine, db, paths, state = _run_single_slice(repo, tmp_path, monkeypatch, kind)
    directory = paths.runs_dir / RUN
    if kind != "medium":
        assert state.status == "completed_ready_for_apply" and state.next_step is None
        return
    assert state.status == "completed_needs_review" and state.batch_verified
    assert "missing_independent_review" in state.next_step
    assert "cross-family blind review" in state.next_step and "oh-bros apply --mode apply" in state.next_step
    checkpoint = directory / "runtime_state.json"
    assert json.loads(checkpoint.read_bytes())["state"]["next_step"] == state.next_step

    def resume_with(*reasons):
        decision = {"allowed": not reasons, "blocking_reasons": list(reasons)}
        monkeypatch.setattr(runtime, "_evaluate_release_gate", lambda *args: {"release_gate": decision})
        return engine.resume_run(RUN, ledger=db, paths=paths)

    ready = resume_with()
    assert ready.status == "completed_ready_for_apply" and ready.batch_verified and ready.next_step is None
    for reason in ("review_pending", "non_passing_review_verdict", "insufficient_independent_reviews"):
        pending = resume_with(reason)
        assert pending.status == "completed_needs_review" and reason in pending.next_step
    blocked = resume_with("base_moved")
    assert blocked.interrupt.reason == "delivery_gate_unmet" and blocked.next_step is None
