import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from oh_bros.check_rules import compute_critical_path_breakdown
from oh_bros.contracts import AccessMode, ClaimedReport, DecisionKind, ObservedReport, TaskBrief, TaskExecutionResult, TaskRole, TaskState
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger


@pytest.fixture
def db(tmp_path):
    return Ledger(tmp_path / "ledger.db")


def prepare(db, run="run", agent="codex"):
    task, _ = db.prepare_task(run_id=run, request_id="one", project_root=".", agent_id=agent, family="family",
                              model=None, effort=None, brief=TaskBrief(role=TaskRole.EXPLORE, goal="inspect",
                                                                        access=AccessMode.READ_ONLY))
    return task


def claim(db, task):
    return db.claim_task_attempt(task_id=task["task_id"], account_key="account", pid=os.getpid())


def result(task, attempt, **usage):
    return TaskExecutionResult(run_id=task["run_id"], task_id=task["task_id"], attempt=attempt,
                               state=TaskState.SUCCEEDED, claimed=ClaimedReport(status="done", summary="ok"),
                               observed=ObservedReport(agent_id=task["agent_id"], family="family", cwd=".",
                                                       exit_code=0, duration_s=2, **usage))


def record(db, task, attempt, **usage):
    db.record_telemetry(task_id=task["task_id"], run_id=task["run_id"], attempt=attempt,
                        agent_id=task["agent_id"], family="family", role="explore", **usage)


def query(db, sql, args=()):
    with db._tx() as conn:
        return [dict(row) for row in conn.execute(sql, args)]


def span(key, phase, start, end, *waits, parent=None):
    return dict(span_id=key, phase=phase, start_s=start, end_s=end, waits_on=list(waits), parent_id=parent)


def example():
    return [span("host", "host_prepare", 0, 2), span("q", "queue", 2, 5, parent="host"),
            span("agent", "agent_exec", 5, 13, "q"), span("tool", "tool", 8, 10, parent="agent"),
            span("other", "human_wait", 6, 12, "q"), span("done", "integrate", 13, 15, "other", "agent")]


def test_span_roundtrip_and_worked_example(db):
    for s in reversed(example()):
        key = s.pop("span_id")
        assert db.record_span("run", span_id=key, **s) == key
    db.record_span("other-run", "human_wait", 0, end_s=99)
    rows = db.list_spans("run")
    assert len(rows) == 6
    assert all(row["clock_domain"].startswith("host_mono") for row in rows)
    assert compute_critical_path_breakdown(rows) == dict(
        wall_clock_s=15, orchestration_s=4, queue_wait_s=3, model_wait_s=6, tool_s=2, unknown_s=0, human_wait_s=0,
        orchestration_ratio=4/15, queue_ratio=3/15, orchestration_plus_queue_ratio=7/15,
        breakdown_determinable=True, end_to_end_determinable=True, incomplete_spans=0)


def test_overlap_union_and_noncritical_tools_are_exclusive():
    spans = example() + [span("tool2", "tool", 9, 11, parent="agent"), span("tool3", "tool", 7, 12, parent="other"),
                         span("unrelated", "tool", 16, 44)]
    answer = compute_critical_path_breakdown(spans)
    assert (answer["wall_clock_s"], answer["tool_s"], answer["model_wait_s"], answer["human_wait_s"]) == (15, 3, 5, 0)
    assert answer == compute_critical_path_breakdown(list(reversed(spans)))


def test_gaps_and_coarse_measurement_stay_unknown():
    spans = [s for s in example() if s["span_id"] != "tool"]
    report = compute_critical_path_breakdown(spans)
    assert report["unknown_s"] == 8 and report["model_wait_s"] == 0
    assert report["end_to_end_determinable"] and not report["breakdown_determinable"]
    spans = [span("i", "intake", 0, 1), span("h", "human_wait", 2, 5, "i"), span("d", "delivery", 5, 6, "h")]
    report = compute_critical_path_breakdown(spans)
    assert (report["unknown_s"], report["human_wait_s"], report["orchestration_s"]) == (1, 3, 2)


def test_missing_host_broken_links_open_spans_and_clock_domains(db):
    for spans in (example()[1:], example() + [span("open", "tool", 14, None)],
                  [s | {"clock_domain": "foreign" if s["span_id"] == "tool" else "host_mono"} for s in example()],
                  [span("i", "intake", 0, 2), span("d", "delivery", 2, 5, "i", "lost")], []):
        answer = compute_critical_path_breakdown(spans)
        assert not answer["end_to_end_determinable"]
        assert all(answer[key] is None for key in ("orchestration_ratio", "queue_ratio", "orchestration_plus_queue_ratio"))
    key = db.record_span("run", "agent_exec", 10, task_id="t", attempt=3)
    assert compute_critical_path_breakdown(Ledger(db.db_path).list_spans("run"))["incomplete_spans"] == 1
    assert not db.finish_span(key, 9)
    assert db.finish_span(key, 13, outcome="crash")
    assert not db.finish_span(key, 20)
    row, = db.list_spans("run")
    assert (row["end_s"], row["outcome"], row["task_id"], row["attempt"]) == (13, "crash", "t", 3)


def test_late_usage_preserves_successor_and_rejects_fence_only_number(db):
    task = prepare(db)
    first, _ = claim(db, task)
    running = db.get_task(task["task_id"])
    db.record_decision(run_id="run", task_id=task["task_id"], expected_revision=running["revision"],
                       decision=DecisionKind.CONTINUE)
    third, live_slot = claim(db, task)
    assert (first, third) == (1, 3)
    before = db.get_task(task["task_id"]), query(db, "SELECT * FROM leases")
    late = result(task, first, input_tokens=120, rounds_total=2, rounds_missing_usage=1, missing_fields=["output_tokens"])
    for _ in range(2):
        assert not db.commit_attempt_result(result=late, slot_id=live_slot)
    late.observed.cost_usd = 0.25
    assert not db.commit_attempt_result(result=late, slot_id=live_slot)
    assert not db.commit_attempt_result(result=result(task, 2, input_tokens=10), slot_id=live_slot)
    with pytest.raises(ConflictError):
        record(db, task, 2, input_tokens=10)
    assert before == (db.get_task(task["task_id"]), query(db, "SELECT * FROM leases"))
    row, = query(db, "SELECT * FROM telemetry")
    assert (row["attempt"], row["input_tokens"], row["rounds_total"], row["rounds_missing_usage"]) == (1, 120, 2, 1)
    assert row["cost_usd"] == 0.25
    assert json.loads(row["missing_fields_json"]) == ["output_tokens"]


@pytest.mark.parametrize("record_first", [False, True])
def test_cross_call_replay_backfill_and_conflict_audit(db, record_first):
    task = prepare(db)
    attempt, slot = claim(db, task)
    commit = result(task, attempt, input_tokens=100, cached_input_tokens=0)
    if record_first:
        record(db, task, attempt, input_tokens=100)
    assert db.commit_attempt_result(result=commit, slot_id=slot)
    before = db.get_task(task["task_id"])
    # Reuse the caller-supplied slot as an adversarial input; replay cannot release another lease.
    new_task = prepare(db, run="other")
    _, other_slot = claim(db, new_task)
    leases = query(db, "SELECT * FROM leases")
    assert db.commit_attempt_result(result=commit, slot_id=other_slot)
    for _ in range(2):
        record(db, task, attempt, input_tokens=101, cached_input_tokens=8, output_tokens=22,
               reasoning_output_tokens=7, cost_usd=0.5, rounds_total=1, rounds_missing_usage=0, missing_fields=[])
    row, = query(db, "SELECT * FROM telemetry")
    assert row["succeeded"] and (row["input_tokens"], row["output_tokens"], row["cached_input_tokens"]) == (100, 22, 0)
    assert (row["cost_usd"], row["reasoning_output_tokens"], row["rounds_total"], row["rounds_missing_usage"]) == (.5, 7, 1, 0)
    assert json.loads(row["usage_conflict_json"]) == {"input_tokens": [100, 101], "cached_input_tokens": [0, 8]}
    assert db.get_task(task["task_id"]) == before and query(db, "SELECT * FROM leases") == leases


def test_run_ownership_and_issuance_precede_writes(db):
    task = prepare(db)
    prepare(db, run="other")
    attempt, slot = claim(db, task)
    before = db.get_task(task["task_id"]), query(db, "SELECT * FROM leases")
    for wrong, number in [(task | {"run_id": "other"}, attempt), (task | {"task_id": "missing"}, attempt),
                          (task, 0), (task, attempt + 1)]:
        assert not db.commit_attempt_result(result=result(wrong, number, input_tokens=7), slot_id=slot)
        with pytest.raises(ConflictError):
            record(db, wrong, number, input_tokens=7)
    assert not query(db, "SELECT * FROM telemetry")
    assert before == (db.get_task(task["task_id"]), query(db, "SELECT * FROM leases"))


def test_concurrent_commit_and_record(db):
    task = prepare(db)
    attempt, _ = claim(db, task)
    res = result(task, attempt, input_tokens=100)
    gate = Barrier(3, timeout=10)

    def submit(i):
        gate.wait()
        if i == 0:
            record(db, task, attempt, output_tokens=12)
        else:
            assert db.commit_attempt_result(result=res)

    rev = db.get_task(task["task_id"])["revision"]
    with ThreadPoolExecutor(3) as pool:
        list(pool.map(submit, range(3)))
    assert db.get_task(task["task_id"])["revision"] == rev + 1
    assert query(db, "SELECT input_tokens,output_tokens FROM telemetry") == [dict(input_tokens=100, output_tokens=12)]


@pytest.mark.parametrize("ack", [False, True])
def test_native_direct_and_claimed_replay_share_worker_identity(db, ack):
    task = prepare(db, agent="native:research")
    if ack:
        task = db.ack_native_task("run", task["task_id"], lease_token=task["lease_token"])
        record(db, task, 1, cached_input_tokens=5)
    token = task["lease_token"]
    res = result(task, 1, input_tokens=50)
    for bad in (res.model_copy(update={"run_id": "other"}), res.model_copy(update={"attempt": 2})):
        with pytest.raises((ConflictError, KeyError)):
            db.submit_native_result(bad, lease_token=token)
    assert len(query(db, "SELECT * FROM telemetry")) == int(ack)
    first = db.submit_native_result(res, lease_token=token)
    assert db.submit_native_result(res, lease_token=token) == dict(first, idempotent_replay=True)
    record(db, task, 1, cached_input_tokens=5)
    row, = query(db, "SELECT * FROM telemetry")
    assert (row["input_tokens"], row["cached_input_tokens"], row["succeeded"]) == (50, 5, 1)


def test_host_usage_per_run_and_call_preserves_known_subtotals(db):
    for _ in range(2):
        db.record_host_usage("run", "call", input_tokens=11, cached_input_tokens=8, source="host",
                             outcome="failed", attribution="planning")
        db.record_host_usage("run", "call", input_tokens=99, output_tokens=7, reasoning_output_tokens=3, cost_usd=0)
    db.record_host_usage("other", "call", input_tokens=10)
    assert db.list_host_usage("other") == []  # A replay cannot charge another run.
    db.record_host_usage("other", "other-call", input_tokens=10)
    row, = db.list_host_usage("run")
    assert (row["input_tokens"], row["cached_input_tokens"], row["output_tokens"], row["reasoning_output_tokens"],
            row["cost_usd"], row["outcome"], row["attribution"], row["source"]) == (11, 8, 7, 3, 0, "failed", "planning", "host")
    assert len(db.list_host_usage("other")) == 1 and db.list_host_usage("absent") == []


@pytest.mark.parametrize("nullable", [False, True])
def test_legacy_v6_migration_archives_before_dedup_and_keeps_anonymous(db, nullable):
    task = prepare(db)
    claim(db, task)
    tid = task["task_id"]
    with db._tx(immediate=True) as conn:
        conn.execute("DROP INDEX idx_telemetry_task_attempt")
        conn.execute("DROP TABLE telemetry")
        decl = "TEXT" if nullable else "TEXT NOT NULL DEFAULT ''"
        conn.execute(f"""CREATE TABLE telemetry (
            id INTEGER PRIMARY KEY AUTOINCREMENT, agent_id TEXT, family TEXT, role TEXT, model TEXT, effort TEXT,
            attempt INTEGER, succeeded INTEGER, scope_violated INTEGER, tool_degraded INTEGER, failure_kind TEXT,
            duration_s REAL, created_at TEXT, task_id {decl}, run_id TEXT, input_tokens INTEGER, output_tokens INTEGER)""")
        anon = None if nullable else ""
        conn.executemany("""INSERT INTO telemetry(task_id,attempt,input_tokens,output_tokens,run_id,agent_id)
                            VALUES(?,?,?,?, 'run','codex')""",
                         [(tid, 1, 10, None), (tid, 1, 11, 5), (anon, 1, 4, None), (anon, 1, 4, None),
                          ("orphan", 1, 4, None)])
        # Force an interruption after raw rows were archived but before index publication.
        conn.execute("CREATE TRIGGER interrupt BEFORE DELETE ON telemetry BEGIN SELECT RAISE(ABORT,'interrupt'); END")
    with pytest.raises(sqlite3.IntegrityError, match="interrupt"):
        Ledger(db.db_path)
    assert len(query(db, "SELECT * FROM telemetry")) == 5
    assert not query(db, "SELECT * FROM telemetry_legacy_archive")
    with db._tx(immediate=True) as conn:
        conn.execute("DROP TRIGGER interrupt")
    for _ in range(2):
        Ledger(db.db_path)
        archived = query(db, "SELECT row_json FROM telemetry_legacy_archive ORDER BY original_id")
        assert [json.loads(r["row_json"])["input_tokens"] for r in archived] == [10, 11]
        row, = query(db, "SELECT * FROM telemetry WHERE task_id=?", (tid,))
        assert (row["input_tokens"], row["output_tokens"], row["attribution_status"]) == (10, 5, "unknown")
        assert json.loads(row["usage_conflict_json"]) == {"input_tokens": [10, 11]}
        assert query(db, "SELECT id,task_id,input_tokens FROM telemetry WHERE task_id IS NULL OR task_id = '' ORDER BY id") == [
            dict(id=3, task_id=anon, input_tokens=4), dict(id=4, task_id=anon, input_tokens=4)]
        assert query(db, "SELECT attribution_status FROM telemetry WHERE task_id='orphan'") == [{"attribution_status": "unknown"}]
        assert query(db, "SELECT value FROM schema_meta WHERE key='version'") == [{"value": "6"}]
        with db._tx() as conn, pytest.raises(sqlite3.IntegrityError):
            conn.execute("INSERT INTO telemetry(task_id,attempt) VALUES(?,1)", (tid,))
    for task_id in (None, ""):
        db.record_telemetry(agent_id="x", family="f", role="explore", attempt=1, task_id=task_id)
    assert len(query(db, "SELECT * FROM telemetry WHERE task_id IS NULL OR task_id = ''")) == 4


def test_existing_v6_index_upgrades_without_merging_anonymous_rows(db):
    db.record_telemetry(agent_id="old", family="f", role="explore", attempt=1)
    with db._tx(immediate=True) as conn:
        conn.execute("DROP INDEX idx_telemetry_task_attempt")
        conn.execute("""CREATE UNIQUE INDEX idx_telemetry_task_attempt ON telemetry(task_id, attempt)
                        WHERE task_id IS NOT NULL AND attempt IS NOT NULL""")
    reopened = Ledger(db.db_path)
    for task_id in (None, ""):
        reopened.record_telemetry(agent_id="new", family="f", role="explore", attempt=1, task_id=task_id)
    assert [row["agent_id"] for row in query(reopened, "SELECT agent_id FROM telemetry ORDER BY id")] == ["old", "new", "new"]


def test_provable_legacy_replays_stay_attributable(db):
    task = prepare(db)
    attempt, _ = claim(db, task)
    record(db, task, attempt, input_tokens=100)
    with db._tx(immediate=True) as conn:
        conn.execute("DROP INDEX idx_telemetry_task_attempt")
        conn.execute("DELETE FROM issued_attempts")
        conn.execute("UPDATE telemetry SET attribution_status=NULL")
        fields = ", ".join(row["name"] for row in conn.execute("PRAGMA table_info(telemetry)") if row["name"] != "id")
        conn.execute(f"INSERT INTO telemetry({fields}) SELECT {fields} FROM telemetry")
    reopened = Ledger(db.db_path)
    record(reopened, task, attempt, output_tokens=10)
    assert query(db, "SELECT input_tokens,output_tokens,attribution_status FROM telemetry") == [
        dict(input_tokens=100, output_tokens=10, attribution_status="known")]
    assert len(query(db, "SELECT * FROM telemetry_legacy_archive")) == 2
