"""Decision side effects, integration fences and replacement lineage under schema v7."""

import json
import sqlite3
from pathlib import Path

import pytest

from oh_bros.contracts import ClaimedReport, DecisionKind, ObservedReport, TaskBrief, TaskExecutionResult, TaskState
from oh_bros.mcp_server import oh_bros_decide, oh_bros_native_ack, oh_bros_prepare, oh_bros_report_submit
from oh_bros.paths import resolve_paths
from oh_bros.routing.circuit_breaker import CircuitBreakerManager
from oh_bros.storage import sqlite_ledger
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger


@pytest.fixture
def db():
    return Ledger(resolve_paths().db_path)


def prepare(db, name, run="r", **fields):
    task, created = db.prepare_task(
        run_id=run, request_id=name, project_root=str(Path.cwd()), agent_id="codex", family="openai",
        model=None, effort=None, brief=TaskBrief(goal=name, **fields),
    )
    assert created
    return task["task_id"]


def supersede(db, old, replacement=None, **kwargs):
    return db.record_decision(
        run_id="r", task_id=old, expected_revision=db.get_task(old)["revision"],
        decision=DecisionKind.SUPERSEDE, superseded_by=replacement, **kwargs,
    )


def test_side_effects_use_one_immediate_transaction(db, monkeypatch):
    task_id = prepare(db, "one")
    statements = []
    connect = Ledger._connect

    def trace(ledger):
        conn = connect(ledger)
        conn.set_trace_callback(statements.append)
        return conn

    with monkeypatch.context() as patch:
        patch.setattr(Ledger, "_connect", trace)
        db.record_decision(
            run_id="r", task_id=task_id, expected_revision=1, decision=DecisionKind.CANCEL,
            adjudications=[dict(finding_key="x", disposition="deferred", rationale="later")],
            risk_ratchet_events=[dict(trigger_id="scope", old_risk="medium", new_risk="high")],
            liveness_strike={"key": "liveness:test"},
        )
    assert [s for s in statements if s.startswith(("BEGIN", "COMMIT"))] == ["BEGIN IMMEDIATE", "COMMIT"]
    assert db.list_finding_adjudications("r")[0]["finding_key"] == "x"
    assert db.get_risk_ratchet(task_id)[0]["new_risk"] == "high"
    assert db.get_breaker("liveness:test").distinct_task_ids == [task_id]


@pytest.mark.parametrize("fail_insert", [False, True])
def test_cancel_hang_strike_is_atomic_through_mcp(db, monkeypatch, fail_insert):
    task_id = prepare(db, "hang", access="write", write_scope=["a.py"])
    before = db.get_task(task_id)
    seq = db.latest_context_change_seq("r")
    if fail_insert:
        with db._tx() as conn:
            conn.execute("""CREATE TRIGGER fail_strike AFTER INSERT ON circuit_breakers
                            BEGIN SELECT RAISE(ABORT, 'strike failed'); END""")

    traces, strikes = [], []
    connect = Ledger._connect
    record = CircuitBreakerManager.record_liveness_strike

    def trace(ledger):
        conn = connect(ledger)
        statements = []
        traces.append(statements)
        conn.set_trace_callback(statements.append)
        return conn

    def spy(manager, key, struck_task, /, **kwargs):
        strikes.append((key, struck_task))
        return record(manager, key, struck_task, **kwargs)

    def cancel():
        return oh_bros_decide("r", task_id, 1, decision="cancel", failure_attribution="hang")

    with monkeypatch.context() as patch:
        patch.setattr(Ledger, "_connect", trace)
        patch.setattr(CircuitBreakerManager, "record_liveness_strike", spy)
        if fail_insert:
            with pytest.raises(sqlite3.IntegrityError, match="strike failed"):
                cancel()
        else:
            assert json.loads(cancel())["ok"]

    # Exclude unrelated connections used for telemetry and schema checks.
    def insert_trace(table):
        matches = [sql for sql in traces if any(f"INSERT INTO {table}" in s for s in sql)]
        assert len(matches) == 1
        return matches[0]

    writes = insert_trace("decisions")
    assert insert_trace("circuit_breakers") is writes
    assert [s for s in writes if s.startswith(("BEGIN", "COMMIT", "ROLLBACK"))] == [
        "BEGIN IMMEDIATE", "ROLLBACK" if fail_insert else "COMMIT",
    ]
    assert len(strikes) == 1
    key, struck_task = strikes[0]
    assert struck_task == task_id
    if fail_insert:
        assert db.get_task(task_id) == before
        assert db.latest_context_change_seq("r") == seq
        assert not db.list_decisions("r") and not db.list_breakers()
        with db._tx() as conn:
            assert conn.execute("SELECT 1 FROM scope_leases WHERE task_id=?", (task_id,)).fetchone()
    else:
        assert db.get_task(task_id)["state"] == "cancelled"
        assert db.get_breaker(key).distinct_task_ids == [task_id]


@pytest.mark.parametrize("table", ["finding_adjudications", "risk_ratchet", "circuit_breakers"])
def test_failed_side_effect_rolls_back_entire_decision(db, table):
    old = prepare(db, "old", access="write", write_scope=["a.py"])
    new = prepare(db, "new", access="write", write_scope=["b.py"])
    before = db.list_tasks("r")
    seq = db.latest_context_change_seq("r")
    with db._tx() as conn:
        conn.execute(f"""CREATE TRIGGER inject_failure AFTER INSERT ON {table}
                         BEGIN SELECT RAISE(ABORT, 'injected failure'); END""")
    with pytest.raises(sqlite3.IntegrityError, match="injected failure"):
        supersede(
            db, old, new,
            adjudications=[dict(finding_key="x", disposition="deferred", rationale="later")],
            risk_ratchet_events=[dict(trigger_id="scope", old_risk="medium", new_risk="high")],
            liveness_strike={"key": "liveness:test"},
        )
    assert db.list_tasks("r") == before
    assert db.latest_context_change_seq("r") == seq
    assert not db.list_decisions("r")
    assert not db.list_finding_adjudications("r")
    assert not db.get_risk_ratchet(old)
    assert not db.list_breakers()
    with db._tx() as conn:
        assert conn.execute("SELECT 1 FROM scope_leases WHERE task_id=?", (old,)).fetchone()


@pytest.mark.parametrize("state", ["integrated", "queued", "claimed", "merging", "verifying"])
def test_supersede_cannot_revoke_integration(db, state):
    old = prepare(db, "old", access="write", write_scope=["a.py"])
    with db._tx() as conn:
        conn.execute("UPDATE tasks SET state='succeeded'")
    if state == "integrated":
        with db._tx() as conn:
            conn.execute("UPDATE tasks SET integrated=1")
    else:
        db.register_feature_capability("async_integration")
        db.record_decision(run_id="r", task_id=old, expected_revision=1, decision=DecisionKind.ACCEPT,
                           override_reason="fixture", async_request=("key", "digest", "auto"))
        with db._tx() as conn:
            conn.execute("UPDATE integration_jobs SET state=?", (state,))
    before = db.get_task(old)
    with pytest.raises(ConflictError, match="cannot_supersede_integrated_task"):
        supersede(db, old, override_reason="cannot bypass")
    assert db.get_task(old) == before
    if state != "integrated":
        with db._tx() as conn:
            assert conn.execute("SELECT state FROM integration_jobs").fetchone()[0] == state
            assert conn.execute("SELECT 1 FROM pending_merge WHERE task_id=?", (old,)).fetchone()


def test_lineage_and_context_changes_through_mcp(db):
    a, b, c = [prepare(db, name) for name in ("a", "b", "c")]
    prepare(db, "dependent", depends_on=[a])
    seq = db.latest_context_change_seq("r")
    receipt = json.loads(oh_bros_decide("r", a, 1, "supersede", superseded_by=b))
    assert receipt["ok"] and receipt["superseded_by"] == b
    assert db.get_task(a)["superseded_by"] == db.list_decisions("r", a)[0]["superseded_by"] == b
    assert db.get_task(b)["supersedes_task_id"] == a
    assert receipt["replacement_revision"] == db.get_task(b)["revision"] == 2
    changes = db.list_context_changes("r", after_seq=seq)
    assert {(row["entity_id"], row["revision"]) for row in changes} == {(a, 2), (b, 2)}
    with pytest.raises(ConflictError, match="supersede_replacement_in_use"):
        supersede(db, c, b)
    supersede(db, b, c)
    with pytest.raises(ConflictError, match="supersede_cycle_detected"):
        supersede(db, c, a)
    assert db.get_task(c)["superseded_by"] == ""
    assert db.get_task(c)["revision"] == 2


def test_supersede_without_replacement_through_mcp(db):
    old = prepare(db, "old")
    receipt = json.loads(oh_bros_decide("r", old, 1, "supersede"))
    assert receipt["ok"]
    assert "superseded_by" not in receipt and "replacement_revision" not in receipt


def credentials(row):
    return {key: row[key] for key in ("lease_token", "expected_attempt", "expected_revision")}


@pytest.mark.parametrize("state", ["prepared", "running"])
def test_native_replacement_revision_through_mcp(state):
    def prepare_native(name):
        receipt = json.loads(oh_bros_prepare(
            run_id="r", request_id=name, project_root=str(Path.cwd()), goal=name,
            role="explore", access="read_only", agent="native:research",
        ))
        assert receipt["ok"], receipt
        return receipt

    old, task = prepare_native("old"), prepare_native("new")
    new = task["task_id"]
    if state == "running":
        task = json.loads(oh_bros_native_ack("r", new, **credentials(task)))
        assert task["ok"], task
    receipt = json.loads(oh_bros_decide("r", old["task_id"], old["revision"], "supersede", superseded_by=new))
    assert receipt["ok"] and receipt["superseded_by"] == new
    assert receipt["replacement_revision"] == task["expected_revision"] + 1
    grant = credentials(task)
    grant["expected_revision"] = receipt["replacement_revision"]
    ack = json.loads(oh_bros_native_ack("r", new, **grant))
    assert ack["ok"], ack
    report = json.loads(oh_bros_report_submit("r", new, "done", **credentials(ack)))
    assert report["ok"] and report["state"] == "succeeded", report


@pytest.mark.parametrize("state", ["prepared", "running"])
def test_native_replacement_keeps_dispatch_grant(db, state):
    old = prepare(db, "old")
    task, _ = db.prepare_task(
        run_id="r", request_id="new", project_root=str(Path.cwd()), agent_id="native:worker", family="openai",
        model=None, effort=None, brief=TaskBrief(goal="new"),
    )
    new = task["task_id"]

    if state == "running":
        task = db.ack_native_task("r", new, **credentials(task))
    assert task["state"] == state
    receipt = supersede(db, old, new)
    grant = credentials(task)
    grant["expected_revision"] += 1
    assert db.check_native_dispatch("r", new, **grant) is None
    assert receipt["replacement_revision"] == grant["expected_revision"]
    claimed = db.ack_native_task("r", new, **grant)
    result = TaskExecutionResult(
        run_id="r", task_id=new, attempt=claimed["attempt"], state=TaskState.SUCCEEDED, claimed=ClaimedReport(),
        observed=ObservedReport(agent_id=claimed["agent_id"], family="openai", cwd=".", exit_code=0, duration_s=1),
    )
    assert db.submit_native_result(result, **credentials(claimed))["state"] == "succeeded"


@pytest.mark.parametrize("transitive", [False, True])
def test_replacement_cannot_depend_on_retired_task(db, transitive):
    a = prepare(db, "a")
    b = prepare(db, "b", depends_on=[a])
    replacement = prepare(db, "c", depends_on=[b]) if transitive else b
    before = db.list_tasks("r")
    with pytest.raises(ConflictError, match="^supersede_replacement_depends_on_task$"):
        supersede(db, a, replacement)
    assert db.list_tasks("r") == before
    assert not db.list_decisions("r")


def test_replacement_validation(db):
    old = prepare(db, "old")
    cancelled = prepare(db, "cancelled")
    db.record_decision(run_id="r", task_id=cancelled, expected_revision=1, decision=DecisionKind.CANCEL)
    with pytest.raises(ValueError, match="superseded_by"):
        db.record_decision(run_id="r", task_id=old, expected_revision=1,
                           decision=DecisionKind.CANCEL, superseded_by=cancelled)
    for invalid in (old, cancelled, "missing", prepare(db, "other", run="other"),
                    prepare(db, "role", role="explore"), prepare(db, "access", access="write", write_scope=["a"])):
        with pytest.raises(ConflictError):
            supersede(db, old, invalid)
    assert db.get_task(old)["revision"] == 1


@pytest.mark.parametrize("state", ["prepared", "accepted", "cancelled", "superseded", "findings_logged"])
def test_dependents_require_replacement_or_override(db, state):
    old = prepare(db, "old")
    child = prepare(db, "child", depends_on=[old])
    with db._tx() as conn:
        conn.execute("UPDATE tasks SET state=? WHERE task_id=?", (state, child))
    if state in ("prepared", "accepted"):
        with pytest.raises(ConflictError, match="supersede_breaks_dependents"):
            supersede(db, old, "", override_reason="  ")
        assert db.get_task(old)["revision"] == 1
        supersede(db, old, override_reason="replan")
        assert db.list_decisions("r")[0]["override_reason"] == "replan"
    else:
        assert supersede(db, old)["state"] == "superseded"


def test_legacy_v7_additive_migration(tmp_path, monkeypatch):
    path = tmp_path / "legacy.db"
    with monkeypatch.context() as patch:
        legacy = tuple(m for m in sqlite_ledger._COLUMN_MIGRATIONS
                       if m[1] not in ("superseded_by", "supersedes_task_id"))
        patch.setattr(sqlite_ledger, "_COLUMN_MIGRATIONS", legacy)
        db = Ledger(path)
        old = prepare(db, "legacy")
        with db._tx() as conn:
            conn.execute("""INSERT INTO decisions(run_id,task_id,revision,decision,created_at)
                            VALUES ('r',?,1,'continue','then')""", (old,))
    assert sqlite_ledger.SCHEMA_VERSION == 7
    for _ in range(2):
        db = Ledger(path)
        task = db.get_task(old)
        assert task["superseded_by"] == task["supersedes_task_id"] == ""
        assert db.list_decisions("r")[0]["superseded_by"] == ""
        with db._tx() as conn:
            assert conn.execute("SELECT value FROM schema_meta WHERE key='version'").fetchone()[0] == "7"
        db.register_feature_capability("atomic_lineage_v2_1")
        assert db.is_feature_capability_compatible("atomic_lineage_v2_1")
