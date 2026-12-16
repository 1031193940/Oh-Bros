"""Recovery must reconcile operator decisions against the original DAG contract."""

import json
import shutil
import sqlite3
from contextlib import closing

import pytest

import test_v05_phase3_review_regressions_b as harness
from oh_bros.contracts import TaskState
from oh_bros.paths import resolve_paths
from oh_bros.runtime import AutonomousDagRuntime
from oh_bros.storage.mission_view import build_human_decisions_projection, update_mission_file
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.task_ops import decide_task_operation
from oh_bros.workspace.feature_partitioner import validate_and_partition_feature

repo = harness.repo
RUN_ID = "r-recovery"


def _needs_decision(ledger, project, task_id):
    return harness._commit_worker_result(
        ledger, run_id=RUN_ID, task_id=task_id, worker_dir=project,
        state=TaskState.NEEDS_DECISION, claimed_status="needs_decision",
    )


def _unexpected_dispatch(task_id):
    pytest.fail(f"unexpected dispatch of {task_id}")


def _paused_run(project, *others):
    ledger = Ledger(resolve_paths().db_path)
    plan = validate_and_partition_feature(
        run_id=RUN_ID, project_root=str(project), objective="resume operator decision",
        slices=[harness._slice("first", write_scope=["a.py"]), *others],
    )
    task_map = {}
    for module in plan.stage1_slices:
        task = harness._prepare_slice_task(
            ledger, run_id=RUN_ID, request_id=module.slice_id, project_root=project,
            module=module, depends_on_task_ids=[task_map[parent] for parent in module.depends_on],
        )
        task_map[module.slice_id] = task["task_id"]
    _needs_decision(ledger, project, task_map["first"])
    paused = AutonomousDagRuntime().run_plan(plan, ledger=ledger, executor_fn=_unexpected_dispatch)
    assert paused.interrupt and paused.interrupt.reason == "needs_decision"
    return ledger, task_map, paused


def _decide(ledger, task_id, decision, additions=None):
    receipt = json.loads(decide_task_operation(
        RUN_ID, task_id, ledger.get_task(task_id)["revision"], decision, expand_write_scope=additions,
    ))
    assert receipt["ok"], receipt


@pytest.mark.parametrize("twice", [False, True])
def test_a4_resume_authorized_expansions_through_completion(repo, tmp_path, twice):
    ledger, task_map, _ = _paused_run(repo)
    task_id = task_map["first"]
    run_dir = resolve_paths().runs_dir / RUN_ID
    shutil.copytree(repo, run_dir / "baseline_snapshot")
    runtime = AutonomousDagRuntime()
    _decide(ledger, task_id, "continue", ["b.py"])
    if twice:
        paused = runtime.resume_run(
            RUN_ID, ledger=ledger, executor_fn=lambda current: _needs_decision(ledger, repo, current),
        )
        assert paused.interrupt and paused.interrupt.reason == "needs_decision"
        _decide(ledger, task_id, "continue", ["b.py", "c.py"])

    def execute(current):
        assert current == task_id
        worker = shutil.copytree(repo, tmp_path / "worker")
        return harness._commit_worker_result(
            ledger, run_id=RUN_ID, task_id=current, worker_dir=worker,
            write_files={"c.py" if twice else "b.py": "value = 1\n"},
        )

    completed = runtime.resume_run(RUN_ID, ledger=ledger, executor_fn=execute)
    assert completed.status == "completed_ready_for_apply", completed.interrupt
    assert completed.batch_verified and completed.completed_tasks == [task_id]
    assert runtime.resume_run(RUN_ID, ledger=ledger, executor_fn=_unexpected_dispatch).batch_verified
    additions = ["b.py", "c.py"] if twice else ["b.py"]
    assert ledger.list_authorized_scope_expansions(RUN_ID, task_id) == additions
    audit = ledger.list_decisions(RUN_ID, task_id)
    assert audit[0]["expanded_write_scope_json"] is None  # accept
    assert [json.loads(row["expanded_write_scope_json"]) for row in reversed(audit[1:])] == [
        [path] for path in additions
    ]
    checkpoint = json.loads((run_dir / "runtime_state.json").read_text(encoding="utf-8"))
    assert checkpoint["plan"]["stage1_slices"][0]["write_scope"] == ["a.py"]


@pytest.mark.parametrize("added, tampered", [
    (None, ["a.py", "b.py"]),
    (["b.py"], ["b.py"]),
    (["b.py"], ["a.py", "b.py", "extra.py"]),
])
def test_a4_rejects_unauthorized_or_shrunk_scope(repo, added, tampered):
    ledger, task_map, _ = _paused_run(repo)
    task_id = task_map["first"]
    _decide(ledger, task_id, "continue", added)
    brief = json.loads(ledger.get_task(task_id)["brief_json"])
    brief["write_scope"] = tampered
    with ledger._tx(immediate=True) as connection:
        connection.execute("UPDATE tasks SET brief_json = ? WHERE task_id = ?", (json.dumps(brief), task_id))
    with pytest.raises(ValueError, match="task_binding_mismatch.*write_scope mismatch"):
        AutonomousDagRuntime().resume_run(RUN_ID, ledger=ledger, executor_fn=_unexpected_dispatch)


@pytest.mark.parametrize("expand_peer", [False, True])
def test_a4_rechecks_parallel_scope_even_after_peer_releases_lease(repo, expand_peer):
    peer = harness._slice("peer", write_scope=["peer.py" if expand_peer else "b.py"])
    ledger, task_map, _ = _paused_run(repo, peer)
    if expand_peer:
        _decide(ledger, task_map["peer"], "continue", ["b.py"])
    _decide(ledger, task_map["peer"], "cancel")
    _decide(ledger, task_map["first"], "continue", ["b.py"])
    with pytest.raises(ValueError, match="task_binding_mismatch: write_scope overlap after expansion"):
        AutonomousDagRuntime().resume_run(RUN_ID, ledger=ledger, executor_fn=_unexpected_dispatch)


def test_a4_transitively_ordered_writes_may_overlap(repo):
    ledger, task_map, _ = _paused_run(
        repo, harness._slice("middle", "first"), harness._slice("last", "middle", write_scope=["b.py"]),
    )
    _decide(ledger, task_map["first"], "continue", ["b.py"])
    resumed = AutonomousDagRuntime().resume_run(
        RUN_ID, ledger=ledger, executor_fn=lambda current: _needs_decision(ledger, repo, current),
    )
    assert resumed.interrupt and resumed.interrupt.task_id == task_map["first"]
    assert resumed.interrupt.reason == "needs_decision"


def test_a5_cancel_clears_old_claim_and_halts_before_peer_or_dependent(repo):
    ledger, task_map, paused = _paused_run(repo, harness._slice("peer"), harness._slice("child", "first"))
    task_id = task_map["first"]
    runtime = AutonomousDagRuntime()
    _decide(ledger, task_id, "cancel")
    run = ledger.get_run(RUN_ID)
    tasks = ledger.list_tasks(RUN_ID)
    run_dir = resolve_paths().runs_dir / RUN_ID

    def pending():
        checkpoint = json.loads((run_dir / "runtime_state.json").read_text(encoding="utf-8"))
        return build_human_decisions_projection(
            run=run, tasks=tasks, runtime_checkpoint=checkpoint,
        )["pending_human_decisions"]

    assert pending() == []
    assert runtime._one_way_door_resolved(paused, tasks, task_map)
    for _ in range(2):
        halted = runtime.resume_run(RUN_ID, ledger=ledger, executor_fn=_unexpected_dispatch)
        assert halted.status == "interrupted_one_way_door" and not halted.batch_verified
        assert halted.interrupt and halted.interrupt.reason == "execution_failed"
        assert halted.interrupt.task_id == task_id
    assert ledger.list_tasks(RUN_ID) == tasks
    [failure] = pending()
    assert failure["task_id"] == task_id and failure["reason"] == "execution_failed"
    mission = update_mission_file(run_dir, run=run, tasks=tasks).read_text(encoding="utf-8")
    assert "execution_failed" in mission and halted.interrupt.detail in mission


def test_legacy_decisions_migrate_idempotently_without_granting_scope(tmp_path):
    database = tmp_path / "legacy.db"
    with closing(sqlite3.connect(database)) as connection:
        connection.executescript("""
            CREATE TABLE decisions (
                id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, task_id TEXT, revision INTEGER,
                decision TEXT, feedback TEXT, created_at TEXT
            );
            INSERT INTO decisions VALUES (1, 'run', 'task', 1, 'continue', 'add b.py', 'old');
        """)
    for _ in range(2):
        ledger = Ledger(database)
        assert ledger.list_decisions("run", "task")[0]["expanded_write_scope_json"] is None
        assert ledger.list_authorized_scope_expansions("run", "task") == []
