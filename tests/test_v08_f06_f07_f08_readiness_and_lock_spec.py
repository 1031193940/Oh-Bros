"""P2 readiness, claim-time revalidation, prepare compensation and shared primitives."""
from __future__ import annotations

import io
import json
import multiprocessing
import os
from datetime import datetime, timedelta, timezone
from itertools import product
from pathlib import Path
from unittest.mock import patch

import pytest

from oh_bros import check_rules, hooks_cmd, mcp_server, runner, runtime, setup_cmd, task_ops
from oh_bros.contracts import AccessMode, AgentRecord, DecisionKind, ModelOption, TaskBrief, TaskState
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.execution import acp_bridge
from oh_bros.paths import resolve_paths
from oh_bros.routing import ratchet
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger
from oh_bros.workspace.feature_partitioner import ModuleSlice, validate_and_partition_feature


def _task(ledger, key, parents=(), run="run"):
    row, _ = ledger.prepare_task(run_id=run, request_id=key, project_root=str(Path.cwd()),
                                 brief=TaskBrief(goal=key, depends_on=list(parents)), agent_id="worker",
                                 family="local", model=None, effort=None)
    return row["task_id"]


def test_readiness_state_matrix():
    ledger = Ledger(resolve_paths().db_path)
    parent = _task(ledger, "parent")
    children = {}
    cases = list(product(TaskState, AccessMode, (0, 1)))
    for i, (state, access, integrated) in enumerate(cases):
        tid = _task(ledger, str(i), [parent])
        children[tid] = state
        with ledger._tx() as conn:
            conn.execute("UPDATE tasks SET state=?, access=?, integrated=? WHERE task_id=?", (state, access, integrated, tid))
    dag = runtime.AutonomousDagRuntime()
    count = 0
    for parent_state, access, integrated in cases:
        with ledger._tx() as conn:
            conn.execute("UPDATE tasks SET state=?, access=?, integrated=? WHERE task_id=?",
                         (parent_state, access, integrated, parent))
        rows = {r["task_id"]: r for r in ledger.list_tasks("run")}
        ready = set(mcp_server._compute_ready_tasks(list(rows.values())))
        allowed = parent_state == TaskState.ACCEPTED and (access == AccessMode.READ_ONLY or bool(integrated))
        for child, state in children.items():
            context = (rows[child]["state"], rows[child]["access"], rows[child]["integrated"], parent_state, access, integrated)
            assert ledger.get_unmet_dependencies(child) == ([] if allowed else [parent]), context
            assert (child in ready) == (allowed and state == TaskState.PREPARED), context
            assert dag._is_ready("c", {"c": ["p"]}, rows, {"c": child, "p": parent}) == (
                allowed and state != TaskState.ACCEPTED), context
            count += 1
    assert count == 1936


def test_diamond_reopen_and_claim_race():
    ledger = Ledger(resolve_paths().db_path)
    a = _task(ledger, "A")
    b, d = (_task(ledger, key, [a]) for key in ("B", "D"))
    c = _task(ledger, "C", [b, d, b])
    foreign = _task(ledger, "X", run="foreign")
    with ledger._tx() as conn:
        conn.execute("UPDATE tasks SET state='accepted', integrated=1, access='write' WHERE task_id != ?", (c,))

    def check(blockers):
        rows = {r["task_id"]: r for r in ledger.list_tasks("run")}
        assert ledger.get_unmet_dependencies(c) == blockers
        assert (c in mcp_server._compute_ready_tasks(list(rows.values()))) == (not blockers)
        assert runtime.AutonomousDagRuntime()._is_ready(
            "C", {"C": ["B", "D"]}, rows, {"C": c, "B": b, "D": d}) == (not blockers)

    check([])
    for state, integrated, unmet in [("prepared", 0, [a]), ("accepted", 0, [a]), ("accepted", 1, [])]:
        with ledger._tx() as conn:
            conn.execute("UPDATE tasks SET state=?, integrated=? WHERE task_id=?", (state, integrated, a))
        check(unmet)
    for parents, unmet in [([c], [f"<cycle:{c}>"]), (["unknown"], ["unknown"]),
                           ([foreign], [f"<cross_run:{foreign}>"]), ([], [])]:
        with ledger._tx() as conn:
            conn.execute("UPDATE tasks SET depends_on_json=? WHERE task_id=?", (json.dumps(parents), a))
        check(unmet)
    ledger.enqueue_task_wait(task_id=c, bucket_key="local", pid=os.getpid())
    ledger.record_decision(run_id="run", task_id=a, expected_revision=1, decision=DecisionKind.CONTINUE)
    with pytest.raises(ConflictError, match="unmet dependencies"):
        ledger.try_claim_queued_attempt(task_id=c, bucket_key="local", pid=os.getpid(), max_global=4, max_bucket=2)
    assert ledger.get_task(c)["state"] == "queued"
    assert not ledger.list_active_leases()


def test_legacy_projection_is_opt_in_and_only_for_absent_accepted_metadata():
    parent = dict(task_id="p", state="accepted", access="read_only")
    child = dict(task_id="c", state="prepared", depends_on_json='["p"]')
    rows = [parent, child]
    assert mcp_server._compute_ready_tasks(rows) == ["c"]
    assert not check_rules.compute_ready_task_ids(rows, allow_legacy_accepted_projection=False)
    assert check_rules.parse_task_dependency_ids(child | {"state": "prepared", "depends_on_json": "[]"}) == ([], None)
    assert check_rules.parse_task_dependency_ids({"state": "prepared"}, allow_legacy_accepted_projection=True)[1]
    for raw in (None, "", "null", "{", "{}", "1", '["valid",2]'):
        assert not mcp_server._compute_ready_tasks([parent | {"depends_on_json": raw}, child])
    parent.update(depends_on_json="[]", access="?", brief_json='{"access":"read_only"}')
    assert mcp_server._compute_ready_tasks(rows) == ["c"]
    for raw in ("{}", "null", "{", '{"access":"?"}'):
        parent["brief_json"] = raw
        assert not mcp_server._compute_ready_tasks(rows)
    assert check_rules.unmet_transitive_dependencies({}, "c") == ["<missing_task:c>"]


# Each spawned interpreter owns its own recursion depth, sqlite connections and Python locks.
def _prepare_process(dag, via_mcp, root, pipe, release, acquiring):
    project = str(root)
    specs = [dict(slice_id=s, goal=s, risk="low", role="explore", access="read_only", write_scope=[])
             for s in ("existing", "first", "fail")]
    agent = AgentRecord(agent_id="reader", display_name="Reader", vendor="example", family="example",
                        selected_binary="reader", health="L3", capabilities=["code_read"],
                        model_options=[ModelOption(slug="reader", family="example", tier="flagship",
                                                   credential="verified", efforts=["high", "xhigh"])])
    def single(run, key):
        kwargs = dict(role="explore", access="read_only", risk="low")
        if via_mcp:
            return json.loads(mcp_server.oh_bros_prepare(run, key, project, key, **kwargs))
        return json.loads(task_ops.prepare_task_operation(run, key, project, TaskBrief(goal=key, **kwargs)))

    with patch.object(DiscoveryEngine, "discover", return_value=[agent]):
        if dag:
            existing = single("run", "existing")
            assert existing["ok"], existing
            create = Ledger.prepare_task
            def fail_after_first(ledger, **kwargs):
                if kwargs["request_id"] == "fail":
                    first = ledger.find_task_by_request("run", "first")
                    pipe.send((existing["task_id"], first["task_id"]))
                    assert release.wait(30)
                    raise ValueError("injected second slice failure")
                return create(ledger, **kwargs)
            with patch.object(Ledger, "prepare_task", fail_after_first):
                if via_mcp:
                    raw = mcp_server.oh_bros_prepare_dag("run", project, "objective", specs)
                else:
                    plan = validate_and_partition_feature(run_id="run", project_root=project, objective="objective",
                                                          slices=[ModuleSlice(**s) for s in specs])
                    raw = task_ops.prepare_dag_operation(plan.model_dump(mode="json"), [s["slice_id"] for s in specs])
                pipe.send(json.loads(raw))
        else:
            pipe.send(single("other", "parallel"))
            original_lock = task_ops._run_prepare_lock
            def observed_lock(run_id, paths, **kwargs):
                acquiring.set()
                return original_lock(run_id, paths, **kwargs)
            with patch.object(task_ops, "_run_prepare_lock", observed_lock):
                pipe.send(single("run", "first"))


@pytest.mark.parametrize("dag_via_mcp", [False, True])
def test_process_prepare_rollback_barrier(dag_via_mcp, tmp_path):
    ctx = multiprocessing.get_context("spawn")
    release, acquiring = ctx.Event(), ctx.Event()
    batch, batch_child = ctx.Pipe()
    single, single_child = ctx.Pipe()
    processes = []
    try:
        for is_dag, via_mcp, channel in [(True, dag_via_mcp, batch_child), (False, not dag_via_mcp, single_child)]:
            proc = ctx.Process(target=_prepare_process, args=(is_dag, via_mcp, tmp_path, channel, release, acquiring))
            proc.start()
            processes.append(proc)
            if is_dag:
                assert batch.poll(30)
                existing_id, rolled_back_id = batch.recv()
        assert single.poll(30) and single.recv()["ok"]
        assert acquiring.wait(10) and not single.poll(0.2)
        release.set()
        assert batch.poll(30) and "injected second slice failure" in batch.recv()["error"]
        assert single.poll(30)
        result = single.recv()
        assert result["created"] and result["task_id"] != rolled_back_id
        ledger = Ledger(resolve_paths().db_path)
        assert {r["task_id"] for r in ledger.list_tasks("run")} == {existing_id, result["task_id"]}
        assert not (resolve_paths().runs_dir / "run" / "dag_plan.json").exists()
        for proc in processes:
            proc.join(10)
            assert proc.exitcode == 0
    finally:
        release.set()
        for proc in processes:
            if proc.is_alive():
                proc.terminate()
            proc.join(10)
        for channel in (batch, batch_child, single, single_child):
            channel.close()


def test_shared_chunk_comment_and_utc_parsers(tmp_path):
    assert runner._read_chunk is acp_bridge._read_chunk
    assert runner._read_chunk(io.BufferedReader(io.BytesIO(b"abc")), 2) == b"ab"
    file = tmp_path / "bytes"
    file.write_bytes(b"abc")
    with file.open("rb", buffering=0) as stream:
        assert runner._read_chunk(stream, 2) == b"ab"
    assert runner._read_chunk(io.BytesIO(b"z")) == b"z"
    assert runner._read_chunk(io.StringIO("text")) == b""
    assert runtime._strip_inline_comment is ratchet._strip_inline_comment
    for quoted in ('"#"', "'#'", r'"a\"#b"'):
        assert runtime._strip_inline_comment(quoted + " # tail") == quoted + " "
    assert hooks_cmd._parse_utc_dt is setup_cmd._parse_utc_iso
    utc = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for raw in (utc.isoformat(), " 2026-01-01T00:00:00Z ", "2026-01-01"):
        assert hooks_cmd._parse_utc_dt(raw) == utc
    assert hooks_cmd._parse_utc_dt("2026-01-01T02:00:00+03:00") == utc - timedelta(hours=1)
    for raw in (None, 0, "", "bad"):
        assert hooks_cmd._parse_utc_dt(raw) is None
