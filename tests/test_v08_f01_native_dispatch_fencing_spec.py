"""F1: only the dispatcher holding this attempt's grant can publish its result."""

from __future__ import annotations

import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path
from threading import Barrier

import pytest

from oh_bros import mcp_server as mcp
from oh_bros.contracts import ClaimedReport, DecisionKind, ObservedReport, TaskBrief, TaskExecutionResult, TaskState
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger


def prepare(ledger, run="run", request="work", *, writer=False):
    brief = TaskBrief(goal=request, access="write" if writer else "read_only", write_scope=["a.py"] if writer else [])
    return ledger.prepare_task(run_id=run, request_id=request, project_root=str(Path.cwd()), brief=brief,
                               agent_id="native:self" if writer else "native:research", family="google",
                               model=None, effort=None)[0]


def credentials(receipt):
    return {k: receipt[k] for k in ("lease_token", "expected_attempt", "expected_revision")}


def result(row):
    return TaskExecutionResult(run_id=row["run_id"], task_id=row["task_id"], attempt=row["expected_attempt"],
                               state=TaskState.SUCCEEDED, claimed=ClaimedReport(status="done"),
                               observed=ObservedReport(agent_id=row["agent_id"], family=row["family"],
                                                       cwd=".", exit_code=0, duration_s=1))


def snapshot(ledger):
    with ledger._tx() as conn:
        return {table: [tuple(r) for r in conn.execute(f"SELECT * FROM {table} ORDER BY rowid")] for table in (
            "runs", "tasks", "leases", "scope_leases", "native_dispatch_grants", "telemetry", "attempt_phases",
            "check_runs", "decisions", "finding_patterns",
        )}


@pytest.mark.parametrize("change", ["continue", "reroute", "cancel", "ack"])
@pytest.mark.parametrize("running", [False, True])
def test_late_worker_cannot_touch_successor(change, running, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    prep = prepare(ledger, writer=True)
    tid = prep["task_id"]
    if running and change == "ack":
        # The late caller kept the original prepare grant while the real worker claimed it.
        old = prep
    elif running:
        old = ledger.ack_native_task("run", tid, **credentials(prep))
    else:
        old = prep
    gate = Barrier(2, timeout=15)
    ready = Barrier(2, timeout=15)

    def late_submit():
        ready.wait()
        gate.wait()
        return json.loads(mcp.oh_bros_report_submit("run", tid, "late", lease_token=old["lease_token"]))

    run_dir = paths.runs_dir / "run"
    report = run_dir / "tasks" / tid / "a1" / "report.md"
    report.parent.mkdir(parents=True)
    report.write_text("original")
    mission = run_dir / "MISSION.md"
    mission.write_text("original mission")
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(late_submit)
        ready.wait()
        if change == "ack":
            current = ledger.ack_native_task("run", tid, **credentials(prep))
            if running:
                ledger.ack_native_task("run", tid, **credentials(current))
        else:
            current = ledger.record_decision(
                run_id="run", task_id=tid, expected_revision=old["expected_revision"], decision=DecisionKind(change),
                new_agent_id="native:browser" if change == "reroute" else None,
            )
        if change in ("continue", "reroute"):
            assert current["lease_token"] != old["lease_token"]
            assert current["expected_attempt"] == current["attempt"] + 1
            assert current["expected_revision"] == current["revision"]
        for name in ("_refresh_native_worktree_on_ack", "verify_native_write_submission", "update_mission_file"):
            monkeypatch.setattr(mcp, name, lambda *a, **kw: pytest.fail("stale dispatch reached filesystem work"))
        before = snapshot(ledger)
        gate.wait()
        reply = pending.result(timeout=15)
    assert not reply["ok"] and "stale_native_dispatch_grant" in reply["error"]
    assert snapshot(ledger) == before
    assert report.read_text() == "original" and mission.read_text() == "original mission"
    assert list(report.parent.parent.iterdir()) == [report.parent]


def test_prepare_decide_ack_and_replay_end_to_end():
    paths = resolve_paths()
    root = Path.cwd()
    args = dict(run_id="run", request_id="one", project_root=str(root), goal="inspect", role="explore",
                access="read_only", agent="native:research")
    prep = json.loads(mcp.oh_bros_prepare(**args))
    assert prep["ok"], prep
    tid = prep["task_id"]
    assert prep["expected_attempt"] == prep["expected_revision"] == 1
    assert "lease_token" not in json.loads(mcp.oh_bros_prepare(**args))
    continued = json.loads(mcp.oh_bros_decide("run", tid, prep["revision"], "continue", feedback="retry"))
    assert continued["ok"], continued
    assert continued["lease_token"] != prep["lease_token"]
    assert not json.loads(mcp.oh_bros_native_ack("run", tid, **credentials(prep)))["ok"]
    ack = json.loads(mcp.oh_bros_native_ack("run", tid, **credentials(continued)))
    assert ack["ok"], ack
    assert ack["lease_token"] != continued["lease_token"]
    assert ack["expected_attempt"] == continued["expected_attempt"]
    assert ack["expected_revision"] == continued["expected_revision"] + 1
    assert "lease_token" not in json.loads(mcp.oh_bros_prepare(**args))
    heartbeat = json.loads(mcp.oh_bros_native_ack("run", tid, **credentials(ack)))
    assert credentials(heartbeat) == credentials(ack)

    def submit(text, **kwargs):
        return json.loads(mcp.oh_bros_report_submit("run", tid, text, **credentials(ack), **kwargs))

    first = submit("original", files_touched=["a.py"])
    assert first["ok"], first
    ledger = Ledger(paths.db_path)
    newer = ledger.record_decision(run_id="run", task_id=tid, expected_revision=first["revision"],
                                   decision=DecisionKind.CONTINUE)
    assert newer["expected_attempt"] == first["attempt"] + 1
    before = snapshot(ledger)
    report = Path(first["report_ref"])
    report.write_text("sentinel")
    mission = paths.runs_dir / "run" / "MISSION.md"
    mission.write_text("sentinel")
    assert submit("original", files_touched=["a.py"]) == {**first, "idempotent_replay": True}
    for text, kwargs in [("different", {"files_touched": ["a.py"]}), ("original", {}),
                         ("original", {"files_touched": ["a.py"], "succeeded": False})]:
        rejected = submit(text, **kwargs)
        assert not rejected["ok"] and "native_grant_payload_mismatch" in rejected["error"]
    assert snapshot(ledger) == before
    assert report.read_text() == mission.read_text() == "sentinel"


@pytest.mark.parametrize("running", [False, True])
def test_missing_grant_requires_redispatch(running):
    ledger = Ledger(resolve_paths().db_path)
    row = prepare(ledger)
    tid = row["task_id"]
    if running:
        row = ledger.ack_native_task("run", tid, **credentials(row))
    before = snapshot(ledger)
    for raw in (mcp.oh_bros_native_ack("run", tid), mcp.oh_bros_report_submit("run", tid, "late")):
        reply = json.loads(raw)
        assert not reply["ok"] and "missing_native_dispatch_grant" in reply["error"]
        assert "re-dispatch" in reply["error"]
    assert snapshot(ledger) == before


def test_ledger_validates_result_attempt_on_prepared_successor():
    ledger = Ledger(resolve_paths().db_path)
    row = prepare(ledger)
    running = ledger.ack_native_task("run", row["task_id"], **credentials(row))
    next_row = ledger.record_decision(run_id="run", task_id=row["task_id"], expected_revision=running["revision"],
                                      decision=DecisionKind.CONTINUE)
    assert (next_row["state"], next_row["attempt"]) == ("prepared", 2)
    with pytest.raises(ConflictError, match="native attempt fencing mismatch"):
        ledger.submit_native_result(result(row), **credentials(next_row))
    assert ledger.submit_native_result(result(next_row), **credentials(next_row))["attempt"] == 3


def test_cross_task_run_attempt_revision_agent_and_expiry():
    ledger = Ledger(resolve_paths().db_path)
    row = prepare(ledger)
    other = prepare(ledger, request="two")
    foreign = prepare(ledger, run="other")
    for changes in ({"lease_token": other["lease_token"]}, {"lease_token": foreign["lease_token"]},
                    {"lease_token": "unknown"}, {"expected_attempt": 2}, {"expected_revision": 0}):
        with pytest.raises(ConflictError, match="stale_native_dispatch_grant"):
            ledger.submit_native_result(result(row), **(credentials(row) | changes))
    wrong_agent = result(row)
    wrong_agent.observed.agent_id = "native:browser"
    with pytest.raises(ConflictError, match="stale_native_dispatch_grant"):
        ledger.submit_native_result(wrong_agent, **credentials(row))
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE native_dispatch_grants SET expires_at = '2000-01-01' WHERE task_id = ?", (row["task_id"],))
    before = snapshot(ledger)
    with pytest.raises(ConflictError, match="stale_native_dispatch_grant"):
        ledger.ack_native_task("run", row["task_id"], **credentials(row))
    with pytest.raises(ConflictError, match="stale_native_dispatch_grant"):
        ledger.submit_native_result(result(row), **credentials(row))
    assert snapshot(ledger) == before


def test_atomic_same_payload_replay_and_hashed_storage():
    ledger = Ledger(resolve_paths().db_path)
    row = prepare(ledger)
    ready = Barrier(2, timeout=10)

    def submit():
        ready.wait()
        return ledger.submit_native_result(result(row), **credentials(row))

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(submit) for _ in range(2)]
        a, b = sorted((f.result() for f in futures), key=lambda r: r.get("idempotent_replay", False))
    assert b == {**a, "idempotent_replay": True}
    db = snapshot(ledger)
    assert len(db["telemetry"]) == len(db["attempt_phases"]) == len(db["native_dispatch_grants"]) == 1
    assert row["lease_token"] not in repr(db)
    assert db["native_dispatch_grants"][0][0] == hashlib.sha256(row["lease_token"].encode()).hexdigest()


def test_failed_publication_replays_original_diagnostic(monkeypatch):
    ledger = Ledger(resolve_paths().db_path)
    row = prepare(ledger)

    def fail_write(*args, **kwargs):
        raise OSError("test publication failure")

    monkeypatch.setattr(mcp, "write_text_atomic", fail_write)
    args = ("run", row["task_id"], "done")
    first = json.loads(mcp.oh_bros_report_submit(*args, **credentials(row)))
    assert first["ok"] and first["report_write_error"] == "test publication failure"
    before = snapshot(ledger)
    replay = json.loads(mcp.oh_bros_report_submit(*args, **credentials(row)))
    assert replay == {**first, "idempotent_replay": True}
    assert snapshot(ledger) == before


def test_failed_post_ack_refresh_can_retry_without_releasing_a_newer_claim():
    ledger = Ledger(resolve_paths().db_path)
    prep = prepare(ledger)
    tid = prep["task_id"]
    ack = ledger.ack_native_task("run", tid, **credentials(prep))
    retry = ledger.release_native_ack_claim("run", tid, ack)
    assert retry["expected_attempt"] == 2
    newer = ledger.ack_native_task("run", tid, **credentials(retry))
    before = snapshot(ledger)
    assert ledger.release_native_ack_claim("run", tid, ack) == {}
    with pytest.raises(ConflictError, match="stale_native_dispatch_grant"):
        ledger.submit_native_result(result(ack), **credentials(ack))
    assert snapshot(ledger) == before
    assert ledger.submit_native_result(result(newer), **credentials(newer))["attempt"] == 2


def test_existing_v6_database_adds_table_without_minting_legacy_grants():
    path = resolve_paths().db_path
    old = Ledger(path)
    row = prepare(old)
    with old._tx(immediate=True) as conn:
        conn.execute("DROP TABLE native_dispatch_grants")
    upgraded = Ledger(path)
    with upgraded._tx() as conn:
        assert conn.execute("SELECT value FROM schema_meta WHERE key='version'").fetchone()[0] == "6"
        assert conn.execute("SELECT count(*) FROM native_dispatch_grants").fetchone()[0] == 0
    assert "lease_token" not in prepare(upgraded)
    with pytest.raises(ConflictError, match="missing_native_dispatch_grant"):
        upgraded.submit_native_result(result(row))
    new = upgraded.record_decision(run_id="run", task_id=row["task_id"], expected_revision=1,
                                   decision=DecisionKind.CONTINUE)
    assert upgraded.submit_native_result(result(new), **credentials(new))["attempt"] == 1


def test_native_dag_returns_credentials_only_in_dispatch_receipt(monkeypatch):
    monkeypatch.setattr(mcp, "oh_bros_prepare", partial(mcp.oh_bros_prepare, agent="native:research"))
    spec = {"slice_id": "inspect", "goal": "inspect", "role": "explore", "access": "read_only",
            "risk": "low", "write_scope": []}
    reply = json.loads(mcp.oh_bros_prepare_dag("dag", str(Path.cwd()), "inspect", [spec]))
    assert reply["ok"], reply
    task, = reply["tasks"]
    assert task["expected_attempt"] == task["expected_revision"] == 1
    assert task["lease_token"] not in Path(reply["plan_ref"]).read_text(encoding="utf-8")
    tid = task["task_id"]
    ack = json.loads(mcp.oh_bros_native_ack("dag", tid, **credentials(task)))
    assert ack["ok"], ack
    submitted = json.loads(mcp.oh_bros_report_submit("dag", tid, "done", **credentials(ack)))
    assert submitted["ok"] and submitted["state"] == "succeeded"


def test_large_dag_preserves_native_grants_after_dropping_task_list():
    native = {"slice_id": "inspect", "task_id": "t-native", "lease_token": "opaque",
              "expected_attempt": 1, "expected_revision": 1}
    cli = [{"slice_id": f"slice-{n}", "task_id": f"t-{n}"} for n in range(200)]
    compact = mcp._fit_prepare_dag_payload({"ok": True, "plan_ref": "dag_plan.json", "tasks": [native, *cli]})
    assert "tasks" not in compact
    assert compact["native_credentials"] == {"t-native": credentials(native)}
    assert len(mcp.cap_mcp_json(compact).encode()) <= mcp.MCP_MAX_BYTES
