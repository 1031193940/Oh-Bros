"""Wave 2 S3 regression coverage for native dispatch, F14/F15 and breaker persistence."""

import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from threading import Barrier

import pytest

from oh_bros.audit import compute_run_critical_path, compute_run_token_kpis
from oh_bros.contracts import (
    BreakerState, CircuitBreakerRecord, ClaimedReport, FailureKind, ObservedReport, TaskBrief,
    TaskExecutionResult, TaskState,
)
from oh_bros.routing.circuit_breaker import CircuitBreakerManager
from oh_bros.storage import sqlite_ledger
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, host_monotonic_clock_domain


@pytest.fixture
def db(tmp_path):
    return Ledger(tmp_path / "s3.db")


def prepare(db, run="run", request="one", *, write=False, timeout=900):
    brief = TaskBrief(goal="check", timeout_s=timeout, access="write" if write else "read_only",
                      write_scope=["a.py", "b.py"] if write else [])
    return db.prepare_task(run_id=run, request_id=request, project_root=".", brief=brief, family="native",
                           agent_id="native:self" if write else "native:research", model=None, effort=None)[0]


def credentials(task):
    return {k: task[k] for k in ("lease_token", "expected_attempt", "expected_revision")}


@pytest.mark.parametrize(("timeout", "ttl"), [(900, 3600), (3000, 6000)])
def test_native_without_heartbeat_can_submit_until_deadline(db, monkeypatch, timeout, ttl):
    start = sqlite_ledger._now()
    monkeypatch.setattr(sqlite_ledger, "_now", lambda: start)
    task = prepare(db, timeout=timeout)
    tid = task["task_id"]
    running = db.ack_native_task("run", tid, **credentials(task))
    lease, = db.list_active_leases()
    deadline = start + timedelta(seconds=ttl)
    assert datetime.fromisoformat(lease["expires_at"]) == deadline
    monkeypatch.setattr(sqlite_ledger, "_now", lambda: deadline - timedelta(seconds=1))
    db.recover_zombie_tasks()
    result = TaskExecutionResult(
        run_id="run", task_id=tid, attempt=running["attempt"], state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done"),
        observed=ObservedReport(agent_id=task["agent_id"], family="native", cwd=".", exit_code=0, duration_s=ttl - 1),
    )
    assert db.submit_native_result(result, **credentials(running))["state"] == "succeeded"


def test_unreadable_brief_falls_back_to_one_hour_on_heartbeat(db, monkeypatch):
    task = prepare(db, timeout=3000)
    running = db.ack_native_task("run", task["task_id"], **credentials(task))
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET brief_json='invalid'")
    now = sqlite_ledger._now()
    monkeypatch.setattr(sqlite_ledger, "_now", lambda: now)
    db.ack_native_task("run", task["task_id"], **credentials(running))
    lease, = db.list_active_leases()
    assert datetime.fromisoformat(lease["expires_at"]) == now + timedelta(hours=1)


@pytest.mark.parametrize(("lease", "grant", "expected"), [(1, None, 3600), (5000, None, 5000), (300, 1, 1)])
def test_native_lease_and_grant_are_independent_on_claim_and_renewal(db, monkeypatch, lease, grant, expected):
    now = sqlite_ledger._now()
    monkeypatch.setattr(sqlite_ledger, "_now", lambda: now)
    task = prepare(db)
    tid = task["task_id"]
    for _ in range(2):
        task = db.ack_native_task("run", tid, **credentials(task), lease_ttl_s=lease, grant_ttl_s=grant)
        slot, = db.list_active_leases()
        assert datetime.fromisoformat(slot["expires_at"]) == now + timedelta(seconds=lease)
        with db._tx() as conn:
            expiry, = conn.execute("SELECT expires_at FROM native_dispatch_grants WHERE purpose='running'").fetchone()
        assert datetime.fromisoformat(expiry) == now + timedelta(seconds=expected)
        now += timedelta(milliseconds=500)
    now += timedelta(seconds=expected - 1)
    assert db.check_native_dispatch("run", tid, **credentials(task)) is None
    now += timedelta(milliseconds=500)
    with pytest.raises(ConflictError, match="stale_native_dispatch_grant"):
        db.check_native_dispatch("run", tid, **credentials(task))


def test_refused_heartbeat_commits_reaping_and_only_closes_zombie_spans(db, monkeypatch):
    task = prepare(db)
    tid = task["task_id"]
    running = db.ack_native_task("run", tid, **credentials(task), lease_ttl_s=1)
    opened = [db.record_span("run", phase, 0, task_id=tid) for phase in ("native_exec", "tool")]
    opened.append(db.record_span("run", "tool", 0, task_id=tid, attempt=running["attempt"]))
    unrelated = db.record_span("run", "tool", 0, task_id=tid, attempt=running["attempt"] + 1)
    closed = db.record_span("run", "prepare", 0, task_id=tid, end_s=1)
    other = db.record_span("run", "native_exec", 0, task_id="other")
    later = sqlite_ledger._now() + timedelta(seconds=3)
    monkeypatch.setattr(sqlite_ledger, "_now", lambda: later)
    start = time.monotonic()
    with pytest.raises(ConflictError, match="stale_native_dispatch_grant"):
        db.ack_native_task("run", tid, **credentials(running))
    assert db.get_task(tid)["state"] == "interrupted"
    with db._tx() as conn:
        assert not conn.execute("SELECT 1 FROM leases").fetchone()
    spans = {s["span_id"]: s for s in db.list_spans("run")}
    for key in opened:
        assert start <= spans[key]["end_s"] <= time.monotonic()
        assert spans[key]["outcome"] == "interrupted"
    assert spans[closed]["end_s"] == 1 and spans[closed]["outcome"] == "ok"
    assert spans[other]["end_s"] is None
    assert spans[unrelated]["end_s"] is None


def test_applied_cleanup_and_legacy_overlap_filter(db):
    for run in ("run", "legacy", "cancelled", "active"):
        prepare(db, run=run, write=True)
    db.set_run_applied("run", applied_state="branch_ready")
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE runs SET status='cancelled' WHERE run_id='cancelled'")
        conn.execute("UPDATE runs SET applied_state='applied' WHERE run_id='legacy'")

    def warnings():
        return {r["run_id"] for r in db.find_cross_run_scope_overlaps(
            run_id="other", project_root=".", write_scope=["a.py"])}

    assert warnings() == {"run", "active"}
    assert len(db.list_scope_leases("run")) == 2
    db.set_run_applied("run", applied_state="applied")
    assert db.list_scope_leases("run") == []
    assert len(db.list_scope_leases("legacy")) == 2
    assert warnings() == {"active"}


def test_clock_domain_stable_across_processes_and_explicit_domain_preserved(db):
    domain = host_monotonic_clock_domain()
    if sys.platform in ("win32", "linux"):
        assert domain.startswith("host_mono:") and domain.split(":")[1]
    same_boot = subprocess.check_output(
        [sys.executable, "-c", "from oh_bros.storage.sqlite_ledger import host_monotonic_clock_domain as d; print(d())"],
        text=True,
    ).strip()
    assert same_boot == domain
    first = db.record_span("run", "intake", 0, end_s=1)
    db.record_span("run", "apply", 1, end_s=2, waits_on=[first], clock_domain="host_mono:other")
    assert [s["clock_domain"] for s in db.list_spans("run")] == [domain, "host_mono:other"]
    assert not compute_run_critical_path(db, "run")["end_to_end_determinable"]


@pytest.mark.parametrize("success", [True, False])
def test_only_successful_delivery_beats_integration_and_explicit_phases_are_measured(db, success):
    phases = ["intake", "worktree", "native_exec", "agent_model_only", "agent_wrapup", "decide", "integrate"]
    if success:
        phases.append("apply")
    prev = None
    for i, phase in enumerate(phases):
        prev = db.record_span("run", phase, i, end_s=i + 1, parent_id=prev)
    for outcome in ("failed", "blocked"):
        db.record_span("run", "apply", 20, end_s=30, outcome=outcome)
    report = compute_run_critical_path(db, "run")
    assert report["wall_clock_s"] == len(phases)
    assert report["model_wait_s"] == 3 and report["orchestration_s"] == len(phases) - 3
    assert report["breakdown_determinable"] and report["end_to_end_determinable"]


def test_failed_apply_without_integration_is_not_delivery(db):
    intake = db.record_span("run", "intake", 0, end_s=1)
    db.record_span("run", "apply", 1, end_s=2, parent_id=intake, outcome="blocked")
    report = compute_run_critical_path(db, "run")
    assert report["wall_clock_s"] == 2
    assert not report["end_to_end_determinable"]


def test_verified_manual_delivery_still_requires_latest_full_proof(db):
    prepare(db, write=True)
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET state='accepted', integrated=1")
    db.set_run_applied("run", applied_state="branch_ready")
    branch = compute_run_token_kpis(db, "run")
    assert branch["branch_ready_runs"] == 1 and branch["unique_successful_deliveries"] == 0

    def deliveries(ref):
        db.set_run_applied("run", applied_state="applied", rollback_ref=ref)
        report = compute_run_token_kpis(db, "run")
        assert report["branch_ready_runs"] == 0
        return report["unique_successful_deliveries"]

    assert deliveries("manual-verified:abc") == 0
    db.record_integration_verification("run", integration_state_id="tree", spec_digest="spec", checks=[], passed=True)
    for ref in ("manual:non_git", "manual:abc", "manual-override:abc"):
        assert deliveries(ref) == 0
    assert deliveries("base") == deliveries("manual-verified:abc") == 1
    db.record_integration_verification("run", integration_state_id="new", spec_digest="spec", checks=[], passed=False)
    assert deliveries("manual-verified:abc") == 0


def test_read_only_completed_includes_unaccepted_success_but_not_review_or_write(db):
    for idx, state in enumerate(("succeeded", "accepted", "findings_logged", "failed", "succeeded", "accepted")):
        task = prepare(db, request=str(idx), write=idx == 5)
        with db._tx(immediate=True) as conn:
            conn.execute("UPDATE tasks SET state=?, role=? WHERE task_id=?",
                         (state, "verify_review" if idx == 4 else "explore", task["task_id"]))
    report = compute_run_token_kpis(db, "run")
    assert report["read_only_accepted_reports"] == 2
    assert report["read_only_completed_reports"] == 3


@pytest.mark.parametrize(("inputs", "outputs", "missing", "known"), [
    (3, 2, 1, 16), (None, 2, 0, 13), (3, -1, 0, 14), (3, 1.5, 0, 14),
])
def test_incomplete_worker_usage_remains_a_lower_bound(db, inputs, outputs, missing, known):
    db.record_host_usage("run", "host", input_tokens=10, output_tokens=0)
    assert not compute_run_token_kpis(db, "run")["end_to_end_determinable"]
    for i, o, n in [(1, 0, 0), (inputs, outputs, missing)]:
        db.record_telemetry(run_id="run", agent_id="agent", family="family", role="implement", input_tokens=i,
                            output_tokens=o, rounds_total=2, rounds_missing_usage=n)
    report = compute_run_token_kpis(db, "run", unique_successful_deliveries=1)
    assert report["host_usage_status"] == "available"
    assert report["known_lower_bound_tokens"] == known
    assert not report["end_to_end_determinable"]
    assert report["end_to_end_total_tokens"] is report["end_to_end_kpi"] is None


def test_host_status_and_complete_token_kpis(db):
    db.record_telemetry(run_id="run", agent_id="agent", family="family", role="implement",
                        input_tokens=10, output_tokens=0, rounds_total=1, rounds_missing_usage=0)
    assert compute_run_token_kpis(db, "run")["host_usage_status"] == "unavailable"
    db.record_host_usage("run", "host", input_tokens=4)
    partial = compute_run_token_kpis(db, "run")
    assert partial["host_usage_status"] == "partial" and not partial["end_to_end_determinable"]
    db.record_host_usage("run", "host", output_tokens=2)
    report = compute_run_token_kpis(db, "run", unique_successful_deliveries=2)
    assert report["host_usage_status"] == "available" and report["end_to_end_determinable"]
    assert report["end_to_end_total_tokens"] == 16 and report["end_to_end_kpi"] == 8


def race(action):
    gate = Barrier(6, timeout=15)

    def contend(i):
        gate.wait()
        return action(str(i))

    with ThreadPoolExecutor(max_workers=6) as pool:
        return list(pool.map(contend, range(6)))


def test_atomic_failure_retry_counts_and_stale_success(db):
    manager = CircuitBreakerManager(db)
    key = "channel:test"

    def fail(reason):
        return manager.record_failure(key=key, failure_kind=FailureKind.RATE_LIMITED, reason=reason).retry_count

    assert sorted(race(fail)) == list(range(1, 7))
    fresh = db.get_breaker(key)
    assert fresh.retry_count == 6 and fresh.state == BreakerState.OPEN
    old = (datetime.fromisoformat(fresh.opened_at) - timedelta(seconds=1)).isoformat()
    assert manager.record_success(key, expected_opened_at=old) == fresh == db.get_breaker(key)
    assert manager.record_success(key, expected_opened_at="2000-01-01") == fresh
    assert manager.record_success(key, expected_opened_at=fresh.opened_at).state == BreakerState.CLOSED
    fail("again")
    assert manager.record_success(key).state == BreakerState.CLOSED


def test_half_open_only_one_probe_and_owner_checked_release(db):
    manager = CircuitBreakerManager(db)
    key = "channel:test"
    assert not manager.try_acquire_half_open_probe(key, "early")
    opened = manager.record_failure(key=key, failure_kind=FailureKind.RATE_LIMITED, reason="429")
    assert not manager.try_acquire_half_open_probe(key, "early")
    db.save_breaker(opened.model_copy(update={"cooldown_until": "2000-01-01T00:00:00+00:00"}))
    assert manager.evaluate(key).state == BreakerState.HALF_OPEN
    winners = race(lambda owner: manager.try_acquire_half_open_probe(key, owner))
    assert sum(winners) == 1 and db.list_active_leases() == []
    other = CircuitBreakerManager(Ledger(db.db_path))
    other.release_half_open_probe(key, "outsider")
    assert not other.try_acquire_half_open_probe(key, "outsider")
    other.release_half_open_probe(key, str(winners.index(True)))
    assert other.try_acquire_half_open_probe(key, "second")
    assert manager.record_success(key).state == BreakerState.CLOSED
    assert not other.try_acquire_half_open_probe(key, "third")
    with db._tx() as conn:
        assert not conn.execute("SELECT 1 FROM half_open_probes").fetchone()


def test_probe_expiry_late_release_reopen_and_reset(db, monkeypatch):
    manager = CircuitBreakerManager(db)
    key = "model:test"
    half = CircuitBreakerRecord(key=key, state=BreakerState.HALF_OPEN)
    db.save_breaker(half)
    now = time.time()
    monkeypatch.setattr(time, "time", lambda: now)
    assert manager.try_acquire_half_open_probe(key, "first", ttl_s=1)
    now += 1
    assert manager.try_acquire_half_open_probe(key, "second")
    manager.release_half_open_probe(key, "first")
    assert not manager.try_acquire_half_open_probe(key, "third")
    assert manager.record_failure(key=key, failure_kind=FailureKind.CRASH, reason="probe").state == BreakerState.OPEN
    db.save_breaker(half)
    assert manager.try_acquire_half_open_probe(key, "third")
    manager.reset(key)
    db.save_breaker(half)
    assert manager.try_acquire_half_open_probe(key, "fourth")


def test_snapshot_recovery_only_releases_unchanged_half_open_probes(db):
    manager = CircuitBreakerManager(db)
    keys = ["channel:stable", "channel:changed"]
    for key in keys:
        db.save_breaker(CircuitBreakerRecord(key=key, state=BreakerState.HALF_OPEN))
        assert manager.try_acquire_half_open_probe(key, "first")
    snapshot = db.breaker_snapshot(keys)
    db.save_breaker(CircuitBreakerRecord(key=keys[1], state=BreakerState.HALF_OPEN, reason="new"))
    db.close_unchanged_breakers(snapshot)
    assert db.get_breaker(keys[0]).state == BreakerState.CLOSED
    assert db.get_breaker(keys[1]).state == BreakerState.HALF_OPEN
    with db._tx() as conn:
        assert dict(conn.execute("SELECT breaker_key, owner FROM half_open_probes")) == {keys[1]: "first"}
