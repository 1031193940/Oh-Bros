"""P2-4 serial blind review and run retry receipts."""

import json
import shutil
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

import test_v091_p1_runtime_dag_spec as dag_spec
from oh_bros import runtime, task_ops
from oh_bros.contracts import RiskLevel
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import ConflictError
from oh_bros.workspace.feature_partitioner import validate_and_partition_feature

repo = dag_spec.repo
dag = dag_spec.dag
RUN = dag_spec.RUN
MISSING = "missing_independent_review"


def _gate(*reasons):
    return {"release_gate": {"allowed": not reasons, "blocking_reasons": list(reasons)}}


def _finish(hook, gates, rounds=1, *, ledger=None):
    engine = runtime.AutonomousDagRuntime()
    state = runtime.DagRunState(run_id=RUN, status="running")
    plan = SimpleNamespace(run_id=RUN, stage0_contract=object())
    paths = SimpleNamespace(runs_dir=Path("runs"))
    if ledger is None:
        ledger = Mock()
        ledger.get_run.return_value = {}
    with (
        patch.object(engine, "_stamp_and_save") as save,
        patch.object(runtime, "_evaluate_release_gate", side_effect=gates),
    ):
        result = engine._finish_verified(
            state, plan, {}, paths, runtime._RuntimeClock(), ledger, {"proof_fingerprint": "valid"},
            verified_checkpoint=None, serial_review_hook=hook, max_review_rounds=rounds,
        )
        save.assert_called_once()
        assert save.call_args.kwargs["proof_meta"] == {"proof_fingerprint": "valid"}
        return result


def test_legacy_checkpoint_and_pending_resume(repo, tmp_path, monkeypatch):
    initial = runtime.DagRunState(run_id=RUN, status="running")
    assert not initial.verification_passed and not initial.review_passed
    engine, db, paths, pending = dag_spec._run_single_slice(repo, tmp_path, monkeypatch, "medium")
    assert pending.status == "completed_needs_review"
    assert pending.verification_passed and not pending.review_passed
    assert MISSING in pending.next_step
    checkpoint = paths.runs_dir / RUN / "runtime_state.json"
    legacy = json.loads(checkpoint.read_bytes())
    del legacy["state"]["verification_passed"], legacy["state"]["review_passed"]
    checkpoint.write_text(json.dumps(legacy), encoding="utf-8")
    loaded = runtime.DagRunState.model_validate(legacy["state"])
    assert not loaded.verification_passed and not loaded.review_passed
    hook = Mock(return_value=" review-1 ")
    with patch.object(runtime, "_evaluate_release_gate", side_effect=[_gate(MISSING), _gate(), _gate()]):
        ready = engine.resume_run(RUN, ledger=db, paths=paths, serial_review_hook=hook)
        assert ready.status == "completed_ready_for_apply" and ready.next_step is None
        assert ready.verification_passed and ready.review_passed and ready.batch_verified
        assert json.loads(checkpoint.read_bytes())["state"]["review_tasks"] == ["review-1"]
        with patch.object(engine, "_stamp_and_save") as save:
            engine.resume_run(RUN, ledger=db, paths=paths, serial_review_hook=hook)
            save.assert_not_called()
    hook.assert_called_once()


def test_read_only_flags(repo, tmp_path, monkeypatch):
    _, _, _, state = dag_spec._run_single_slice(repo, tmp_path, monkeypatch, "read")
    assert state.verification_passed == state.batch_verified
    assert not state.review_passed


def test_serial_review_follows_full_proof_and_passes_on_second_round(repo, tmp_path, monkeypatch):
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "d"))
    db, paths = dag.harness.db(), resolve_paths()
    module = dag._slice("write", risk=RiskLevel.MEDIUM)
    plan = validate_and_partition_feature(
        run_id=RUN, project_root=str(repo), objective="review delivery", slices=[module]
    )
    dag_spec._prepare(db, repo, module)
    shutil.copytree(repo, paths.runs_dir / RUN / "baseline_snapshot", dirs_exist_ok=True)
    engine = runtime.AutonomousDagRuntime()
    events = []

    def execute(task_id):
        worker = tmp_path / task_id
        shutil.copytree(repo, worker)
        return dag._commit_worker_result(
            db, run_id=RUN, task_id=task_id, worker_dir=worker, write_files={"write.txt": "ok\n"},
        )

    integrate = runtime.integrate_batch
    verify = engine._verify_integration_proof

    def batch(*args, **kwargs):
        assert kwargs["parallel_hook"] is None
        outcome = integrate(*args, **kwargs)
        assert outcome.verification_passed and outcome.verification_runs_count > 0
        events.append("batch")
        return outcome

    def proof(*args, **kwargs):
        result = verify(*args, **kwargs)
        assert result[0]
        events.append("proof")
        return result

    def review(run_id, worktree, reasons, round_idx):
        assert run_id == RUN
        integration_path = db.get_run(RUN).get("integration_worktree")
        assert worktree == (Path(integration_path) if integration_path else None)
        events.append((round_idx, reasons))
        return " r1 " if round_idx == 1 else ["r1", " r2", "r2 "]

    monkeypatch.setattr(runtime, "integrate_batch", batch)
    monkeypatch.setattr(engine, "_verify_integration_proof", proof)
    gates = [_gate(MISSING), _gate("review_pending"), _gate()]
    with patch.object(runtime, "_evaluate_release_gate", side_effect=gates):
        state = engine.run_plan(
            plan, ledger=db, paths=paths, executor_fn=execute, serial_review_hook=review, max_review_rounds=2,
        )
    assert events == ["batch", "proof", (1, [MISSING]), (2, ["review_pending"])]
    assert state.status == "completed_ready_for_apply" and state.next_step is None
    assert state.review_passed and state.verification_passed and not state.applied_to_main
    assert state.review_tasks == ["r1", "r2"]


def test_exhausted_rounds_preserve_order_and_refresh_worktree():
    ledger = Mock()
    ledger.get_run.side_effect = [{}, {"integration_worktree": " changed "}, {}]
    hook = Mock(side_effect=[(" t2 ", "t2"), {" t3", "t1", "t2"}])
    state = _finish(hook, [_gate(MISSING), _gate("review_pending"), _gate(MISSING)], 2, ledger=ledger)
    assert hook.call_args_list[0].args == (RUN, None, [MISSING], 1)
    assert hook.call_args_list[1].args == (RUN, Path("changed"), ["review_pending"], 2)
    assert state.status == "completed_needs_review" and MISSING in state.next_step
    assert state.verification_passed and state.batch_verified and not state.review_passed
    assert state.review_tasks == ["t2", "t1", "t3"]


def test_missing_run_after_review_interrupts():
    ledger = Mock()
    ledger.get_run.side_effect = [{}, None]
    state = _finish(Mock(return_value="review"), [_gate(MISSING)], ledger=ledger)
    assert state.interrupt.reason == "delivery_gate_unmet"
    assert "Missing run for release gate" in state.interrupt.detail
    assert state.review_tasks == ["review"] and not state.review_passed


@pytest.mark.parametrize("exhausted", [True, False])
def test_review_errors_interrupt(exhausted):
    error = ConflictError("run_retry_budget_exhausted: limit") if exhausted else RuntimeError("failed")
    state = _finish(Mock(side_effect=error), [_gate(MISSING)])
    assert state.verification_passed and not state.review_passed
    assert state.interrupt.reason == "delivery_gate_unmet"
    expected = {"blocking_reasons": [MISSING], "round": 1}
    if exhausted:
        expected["run_retry_budget_exhausted"] = True
        assert state.interrupt.detail == str(error)
    else:
        assert state.interrupt.detail == "Serial review hook failed (round 1): RuntimeError: failed"
    assert state.interrupt.escalation_payload == expected


@pytest.mark.parametrize("returned", [" ", ["valid", 1], {"task_id": "task"}, ("",)])
def test_invalid_hook_results_interrupt_without_partial_ids(returned):
    state = _finish(Mock(return_value=returned), [_gate(MISSING)])
    assert state.interrupt.reason == "delivery_gate_unmet"
    assert "TypeError: serial_review_hook must return" in state.interrupt.detail
    assert not state.review_tasks


@pytest.mark.parametrize("after_hook", [True, False])
def test_non_review_blocker_invalidates_proof(after_hook):
    blocked = _gate("missing_integration_verification", MISSING)
    (blocked["release_gate"] if after_hook else blocked)["proof_ok"] = False
    hook = Mock(return_value=None)
    state = _finish(hook, [_gate(MISSING), blocked] if after_hook else [blocked], 2)
    assert hook.call_count == int(after_hook)
    assert not state.verification_passed and not state.batch_verified and not state.review_passed
    assert state.interrupt.reason == "delivery_gate_unmet"
    assert state.interrupt.escalation_payload.get("round") == (1 if after_hook else None)


@pytest.mark.parametrize("rounds", [0, -1, True])
def test_reject_invalid_rounds_before_io(rounds):
    engine = runtime.AutonomousDagRuntime()
    with pytest.raises(ValueError, match="max_review_rounds"):
        engine.run_plan(None, ledger=None, max_review_rounds=rounds)
    with pytest.raises(ValueError, match="max_review_rounds"):
        engine.resume_run(RUN, ledger=None, max_review_rounds=rounds)
    with pytest.raises(ValueError, match="max_review_rounds"):
        _finish(None, [], rounds)


@pytest.mark.parametrize("limit", [0, 1])
@pytest.mark.parametrize("decision", ["continue", "reroute"])
def test_retry_receipt_and_run_budget_exhaustion(repo, tmp_path, monkeypatch, limit, decision):
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "d"))
    db, paths = dag.harness.db(), resolve_paths()
    first, second = [dag_spec._prepare(db, repo, dag._slice(name)) for name in ("first", "second")]
    db.set_run_max_retries(RUN, limit)
    router = Mock()
    router.return_value.route.return_value = SimpleNamespace(
        selected_agent=SimpleNamespace(agent_id="reader", family="deepseek", model_options=[], account_fingerprint=None),
        selected_model="deepseek", selected_effort="high", policy_override=False, degraded_reason=None,
    )
    services = task_ops.DecideServices(router=router, discovery=Mock())

    def retry(task_id):
        return json.loads(task_ops.decide_task_operation(
            RUN, task_id, db.get_task(task_id)["revision"], decision, paths=paths, services=services,
        ))

    response = retry(first)
    assert response["ok"], response
    if limit == 0:
        assert "run_retry_budget" not in response
        return
    budget = {"retry_count": 1, "max_run_retries": 1, "remaining": 0}
    assert response["run_retry_budget"] == budget
    denied = retry(second)
    assert not denied["ok"] and denied["error_code"] == "run_retry_budget_exhausted"
    assert denied["run_retry_budget"] == budget
