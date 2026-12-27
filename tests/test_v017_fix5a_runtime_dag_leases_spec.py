"""DAG terminal decisions and fenced runtime checkpoints."""

import json
from threading import Event

import pytest

import test_v05_phase3_review_regressions_b as dag
from oh_bros import runtime
from oh_bros.contracts import AccessMode, DecisionKind, TaskRole
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import ConflictError
from oh_bros.workspace.feature_partitioner import validate_and_partition_feature

repo = dag.repo
RUN = "r-dag-lease"


def _seed(repo, *, write=False):
    db = dag.harness.db()
    module = dag._slice("one") if write else dag._slice("one", access=AccessMode.READ_ONLY, role=TaskRole.EXPLORE)
    plan = validate_and_partition_feature(
        run_id=RUN, project_root=str(repo), objective="terminal slice", slices=[module],
    )
    row = dag._prepare_slice_task(db, run_id=RUN, request_id="one", project_root=repo, module=module)
    return db, plan, row["task_id"], resolve_paths().runs_dir / RUN / "runtime_state.json"


def _decide(db, tid, decision, **kwargs):
    db.record_decision(run_id=RUN, task_id=tid, expected_revision=db.get_task(tid)["revision"],
                       decision=decision, **kwargs)


def _unexpected(tid):
    pytest.fail(f"terminal task dispatched: {tid}")


@pytest.mark.parametrize("write", [False, True])
def test_findings_are_only_completion_for_read_slices(repo, write):
    db, plan, tid, checkpoint = _seed(repo, write=write)
    _decide(db, tid, DecisionKind.ACKNOWLEDGE_FINDINGS)
    engine = runtime.AutonomousDagRuntime()
    state = engine.run_plan(plan, ledger=db, executor_fn=_unexpected)
    for result in (state, engine.resume_run(RUN, ledger=db, executor_fn=_unexpected)):
        if write:
            assert result.interrupt and result.interrupt.reason == "delivery_gate_unmet"
            assert result.interrupt.task_id == tid and not result.completed_tasks
        else:
            assert result.status == "completed_ready_for_apply"
            assert result.completed_tasks == [tid]
    assert json.loads(checkpoint.read_bytes())["task_revisions"] == {tid: db.get_task(tid)["revision"]}
    assert db.get_run_lease(RUN, include_expired=True) is None


@pytest.mark.parametrize(("replacement", "reason"), [
    ("valid", None), ("none", None), ("wrong_goal", None), ("cycle", None),
    ("valid", "merge_conflict"), ("none", "merge_conflict"),
    ("valid", "delivery_gate_unmet"), ("none", "delivery_gate_unmet"),
])
def test_legacy_resume_rebinds_only_matching_live_replacements(repo, replacement, reason):
    db, plan, tid, checkpoint = _seed(repo)
    old = runtime.DagRunState(run_id=RUN, status="completed_ready_for_apply", completed_tasks=[tid],
                              batch_verified=True, verification_passed=True, review_passed=True)
    if reason:
        old.status = "interrupted_one_way_door"
        old.interrupt = runtime.OneWayDoorInterrupt(
            reason=reason, task_id="", escalation_payload={"conflicts": [tid]} if reason == "merge_conflict" else {},
        )
    checkpoint.parent.mkdir(parents=True, exist_ok=True)
    checkpoint.write_text(json.dumps({
        "run_id": RUN, "plan": plan.model_dump(mode="json"), "state": old.model_dump(),
        "task_map": {"one": tid}, "proof_fingerprint": "stale",
    }), encoding="utf-8")
    new = None
    if replacement != "none":
        module = plan.stage1_slices[0]
        if replacement == "wrong_goal":
            module = module.model_copy(update={"goal": "another contract"})
        new = dag._prepare_slice_task(
            db, run_id=RUN, request_id=f"dag:{RUN}:one", project_root=repo, module=module,
        )["task_id"]
    _decide(db, tid, DecisionKind.SUPERSEDE, superseded_by=new)
    if replacement == "cycle":
        with db._tx(immediate=True) as conn:
            conn.execute("UPDATE tasks SET state='superseded', superseded_by=? WHERE task_id=?", (tid, new))

    dispatched = []

    def execute(current):
        dispatched.append(current)
        assert current == new
        saved = json.loads(checkpoint.read_bytes())
        assert saved["task_map"] == {"one": current} and "proof_fingerprint" not in saved
        assert not any(saved["state"][k] for k in (
            "completed_tasks", "batch_verified", "verification_passed", "review_passed",
        ))
        return dag._commit_worker_result(db, run_id=RUN, task_id=current, worker_dir=repo)

    result = runtime.AutonomousDagRuntime().resume_run(
        RUN, ledger=db, executor_fn=execute if replacement == "valid" else _unexpected,
    )
    if replacement == "valid":
        assert dispatched == result.completed_tasks == [new] and result.status == "completed_ready_for_apply"
    else:
        assert result.interrupt and result.interrupt.reason == "task_superseded"
        assert result.interrupt.task_id == tid and not result.completed_tasks
    saved = json.loads(checkpoint.read_bytes())
    assert 0 < saved["ledger_context_seq"] <= db.latest_context_change_seq(RUN)
    for key in ("intent_revision", "integration_verify_gen"):
        assert saved[key] == db.get_run(RUN)[key]
    bound = new if replacement == "valid" else tid
    assert saved["task_map"] == {"one": bound}
    assert saved["task_revisions"] == {bound: db.get_task(bound)["revision"]}
    if replacement != "valid":
        fresh = runtime.AutonomousDagRuntime().run_plan(plan, ledger=db, executor_fn=_unexpected)
        assert fresh.interrupt == result.interrupt


@pytest.mark.parametrize("entry", ["run_plan", "resume_run", "advance", "wrong_goal"])
def test_prepared_child_still_depends_on_superseded_parent(repo, entry):
    db, plan, first, checkpoint = _seed(repo)
    parent = plan.stage1_slices[0]
    child = dag._slice("two", "one", access=AccessMode.READ_ONLY, role=TaskRole.EXPLORE)
    plan = validate_and_partition_feature(
        run_id=RUN, project_root=str(repo), objective=plan.objective, slices=[parent, child],
    )
    second = dag._prepare_slice_task(
        db, run_id=RUN, request_id="two", project_root=repo, depends_on_task_ids=[first],
        module=child.model_copy(update={"goal": "unrelated"}) if entry == "wrong_goal" else child,
    )["task_id"]
    engine = runtime.AutonomousDagRuntime()
    paths = resolve_paths()
    original_map = {"one": first, "two": second}

    def retire_parent():
        replacement = dag._prepare_slice_task(
            db, run_id=RUN, request_id=f"dag:{RUN}:one", project_root=repo, module=parent,
        )["task_id"]
        _decide(db, first, DecisionKind.SUPERSEDE, superseded_by=replacement)

    if entry in {"resume_run", "advance"}:
        with runtime._dag_lease(db, RUN, lambda: plan) as lease:
            clock = runtime._RuntimeClock(lease=lease)
            state = runtime.DagRunState(run_id=RUN, status="running")
            engine._stamp_and_save(state, plan, original_map, paths, clock)
            retire_parent()
            if entry == "advance":
                result = engine._advance(
                    plan, original_map.copy(), state, ledger=db, paths=paths, clock=clock,
                    executor_fn=_unexpected, max_workers=1, parallel_review_hook=None,
                )
        if entry == "resume_run":
            result = engine.resume_run(RUN, ledger=db, executor_fn=_unexpected)
    else:
        retire_parent()
        if entry == "wrong_goal":
            with pytest.raises(ValueError, match="task_binding_mismatch: goal mismatch"):
                engine.run_plan(plan, ledger=db, executor_fn=_unexpected)
            assert db.get_run_lease(RUN, include_expired=True) is None
            return
        result = engine.run_plan(plan, ledger=db, executor_fn=_unexpected)

    assert result.status == "interrupted_one_way_door"
    assert result.interrupt == runtime.OneWayDoorInterrupt(reason="task_superseded", task_id=first)
    saved = json.loads(checkpoint.read_bytes())
    assert saved["state"] == result.model_dump(mode="json")
    assert saved["task_map"] == original_map
    assert saved["task_revisions"] == {tid: db.get_task(tid)["revision"] for tid in original_map.values()}
    assert db.get_run_lease(RUN, include_expired=True) is None


def test_superseded_parent_interrupt_is_independent_of_child_order(repo):
    db, plan, first, checkpoint = _seed(repo)
    parent = plan.stage1_slices[0]
    replacement = dag._prepare_slice_task(
        db, run_id=RUN, request_id=f"dag:{RUN}:one", project_root=repo, module=parent,
    )["task_id"]
    children = [dag._slice(name, "one", access=AccessMode.READ_ONLY, role=TaskRole.EXPLORE)
                for name in ("old_child", "new_child")]
    for child, dependency in zip(children, (first, replacement), strict=True):
        dag._prepare_slice_task(db, run_id=RUN, request_id=child.slice_id, project_root=repo,
                                module=child, depends_on_task_ids=[dependency])
    _decide(db, first, DecisionKind.SUPERSEDE, superseded_by=replacement)
    for order in (children, children[::-1]):
        mixed = validate_and_partition_feature(
            run_id=RUN, project_root=str(repo), objective=plan.objective, slices=[parent, *order],
        )
        result = runtime.AutonomousDagRuntime().run_plan(mixed, ledger=db, executor_fn=_unexpected)
        assert result.interrupt == runtime.OneWayDoorInterrupt(reason="task_superseded", task_id=first)
        assert json.loads(checkpoint.read_bytes())["task_map"]["one"] == first
        assert db.get_run_lease(RUN, include_expired=True) is None


def test_waiting_slice_rebound_between_waves(repo):
    db, plan, first, checkpoint = _seed(repo)
    child = dag._slice("two", "one", access=AccessMode.READ_ONLY, role=TaskRole.EXPLORE)
    plan = validate_and_partition_feature(
        run_id=RUN, project_root=str(repo), objective=plan.objective, slices=[*plan.stage1_slices, child],
    )

    def prepare(request_id):
        return dag._prepare_slice_task(
            db, run_id=RUN, request_id=request_id, project_root=repo, module=child, depends_on_task_ids=[first],
        )["task_id"]

    old = prepare("two")
    calls = []

    def execute(current):
        calls.append(current)
        if current == first:
            _decide(db, old, DecisionKind.SUPERSEDE, superseded_by=prepare(f"dag:{RUN}:two"))
        return dag._commit_worker_result(db, run_id=RUN, task_id=current, worker_dir=repo)

    state = runtime.AutonomousDagRuntime().run_plan(plan, ledger=db, executor_fn=execute)
    new = db.get_task(old)["superseded_by"]
    assert calls == [first, new] == state.completed_tasks
    assert json.loads(checkpoint.read_bytes())["task_map"]["two"] == new


def test_runtime_renews_and_excludes_competing_entry_points(repo, monkeypatch):
    db, plan, tid, checkpoint = _seed(repo)
    renewed = Event()
    renew = db.renew_run_lease

    def observe(*args, **kwargs):
        result = renew(*args, **kwargs)
        renewed.set()
        return result

    monkeypatch.setattr(db, "renew_run_lease", observe)
    monkeypatch.setattr(runtime, "_RUN_LEASE_TTL_S", 3)

    def execute(current):
        assert renewed.wait(5)
        active = db.get_run_lease(RUN)
        assert active["holder_kind"] == "dag_runtime" and active["heartbeat_at"] != active["acquired_at"]
        before = checkpoint.read_bytes()
        peer = runtime.AutonomousDagRuntime()
        other = dag.harness.db()
        with pytest.raises(ConflictError, match="^run_lease_held$"):
            peer.run_plan(plan, ledger=other, executor_fn=_unexpected)
        with pytest.raises(ConflictError, match="^run_lease_held$"):
            peer.resume_run(RUN, ledger=other, executor_fn=_unexpected)
        assert checkpoint.read_bytes() == before
        return dag._commit_worker_result(db, run_id=RUN, task_id=current, worker_dir=repo)

    state = runtime.AutonomousDagRuntime().run_plan(plan, ledger=db, executor_fn=execute)
    assert state.completed_tasks == [tid], state.interrupt
    assert db.get_run_lease(RUN, include_expired=True) is None


def test_lost_lease_cannot_publish_or_release_successor(repo):
    db, plan, tid, checkpoint = _seed(repo)
    before = []

    def execute(current):
        before.append(checkpoint.read_bytes())
        db.acquire_run_lease(RUN, owner_id="operator", force=True, takeover_reason="test takeover")
        return dag._commit_worker_result(db, run_id=RUN, task_id=current, worker_dir=repo)

    with pytest.raises(ConflictError, match="^run_lease_lost$"):
        runtime.AutonomousDagRuntime().run_plan(plan, ledger=db, executor_fn=execute)
    assert before == [checkpoint.read_bytes()]
    assert db.get_run_lease(RUN)["owner_id"] == "operator"
