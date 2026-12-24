"""Fault injection for durable async decisions, write reservations and drain takeover."""
import json
import sqlite3
from pathlib import Path

import pytest

from oh_bros.contracts import DecisionKind, TaskBrief
from oh_bros.execution import integration_jobs as jobs
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, ScopeConflictError
from oh_bros.task_ops import _same_run_scope_conflicts, decide_task_operation


@pytest.fixture
def setup(tmp_path, monkeypatch):
    db = Ledger(resolve_paths().db_path)
    brief = TaskBrief(goal="change", access="write", write_scope=["src/**"], competing_group="race")
    args = dict(project_root=str(tmp_path / "main"), brief=brief, agent_id="a", family="b", model=None, effort=None)
    row, _ = db.prepare_task(run_id="r", request_id="first", **args)
    tid = row["task_id"]
    (tmp_path / "main").mkdir()
    (tmp_path / "work/src").mkdir(parents=True)
    (tmp_path / "work/src/x").write_text("new")
    (resolve_paths().runs_dir / "r/baseline_snapshot").mkdir(parents=True)
    with db._tx() as conn:
        conn.execute("UPDATE tasks SET state='succeeded', worktree_path=?", (str(tmp_path / "work"),))
    monkeypatch.setattr(jobs.subprocess, "Popen", lambda *a, **k: (_ for _ in ()).throw(OSError("spawn failed")))

    def accept(**kwargs):
        return decide_task_operation("r", tid, 1, "accept", integration_mode="async", idempotency_key="k",
                                     override_reason="fixture", _guard=lambda: None, **kwargs)
    return db, tid, args, accept


def test_replay_before_revision_and_atomic_rollback(setup):
    db, tid, _, accept = setup
    before = db.latest_context_change_seq("r")
    with db._tx() as conn:
        conn.execute("CREATE TRIGGER fault BEFORE INSERT ON decision_idempotency BEGIN SELECT RAISE(ABORT,'fault'); END")
    with pytest.raises(sqlite3.IntegrityError):
        accept()
    assert db.get_task(tid)["revision"] == 1 and not db.list_pending_merges("r")
    assert db.latest_context_change_seq("r") == before
    with db._tx() as conn:
        conn.execute("DROP TRIGGER fault")
    receipt = accept()
    assert receipt == accept()
    assert json.loads(accept(verify_scope="full"))["error"] == "idempotency_payload_mismatch"
    assert db.get_integration_job(json.loads(receipt)["job_id"])["state"] == "queued"
    assert db.latest_context_change_seq("r") == json.loads(receipt)["after_seq"]


def test_pending_conflicts_and_queued_reopen(setup):
    db, tid, args, accept = setup
    other, _ = db.prepare_task(run_id="other", request_id="other", **args)
    jid = json.loads(accept())["job_id"]
    assert _same_run_scope_conflicts(db, "r", args["brief"])[0]["task_id"] == tid
    for rid in ("r", "other"):
        with pytest.raises(ScopeConflictError):
            db.prepare_task(run_id=rid, request_id="bad", **args)
    assert db.find_cross_run_scope_overlaps(run_id="other", project_root=args["project_root"], write_scope=["src/x"])[0]["task_id"] == tid
    with pytest.raises(ConflictError, match="pending_merge"):
        db.try_claim_attempt_fence(task_id=other["task_id"], pid=1)
    db.record_decision(run_id="r", task_id=tid, expected_revision=2, decision=DecisionKind.CONTINUE)
    job = db.get_integration_job(jid)
    assert job["fence"] == 1 and job["state"] == "cancelled"
    assert not db.list_pending_merges("r") and db.list_scope_leases("r")


def expire(db):
    with db._tx() as conn:
        conn.execute("UPDATE integration_jobs SET lease_until='2000-01-01'")


@pytest.mark.parametrize("decision", [DecisionKind.CANCEL, DecisionKind.CONTINUE, DecisionKind.REROUTE])
def test_reclaim_and_fence(setup, decision):
    db, tid, _, accept = setup
    accept()
    job = db.claim_integration_job("r", "a")
    assert db.renew_integration_job(job) and db.claim_integration_job("r", "b") is None
    job = db.transition_integration_job(job, "merging")
    with pytest.raises(ConflictError, match="integration_job_in_flight"):
        db.record_decision(run_id="r", task_id=tid, expected_revision=2, decision=decision)
    expire(db)
    assert not db.renew_integration_job(job)
    assert db.claim_integration_job("r", "b")["fence"] == job["fence"] + 1
    with pytest.raises(ConflictError, match="lease_lost"):
        db.transition_integration_job(job, "verifying")


def test_reclaim_changed_candidate_is_stale(setup, monkeypatch):
    db, _, _, accept = setup
    jid = json.loads(accept())["job_id"]
    with monkeypatch.context() as patch:
        patch.setattr(jobs.integration, "_integrate_non_git_task", lambda *a: (_ for _ in ()).throw(KeyboardInterrupt()))
        with pytest.raises(KeyboardInterrupt):
            jobs.drain_integration_jobs("r", ledger=db)
    expire(db)
    Path("work/src/x").write_text("drift")
    assert jobs.drain_integration_jobs("r", ledger=db) == 1
    assert db.get_integration_job(jid)["state"] == "stale"
    assert db.list_pending_merges("r") and not db.list_integrations("r")


def test_reconcile_crash_before_verification(setup, monkeypatch):
    db, tid, _, accept = setup
    jid = json.loads(accept())["job_id"]
    with monkeypatch.context() as patch:
        patch.setattr(jobs.integration, "_verify_integration", lambda *a, **k: (_ for _ in ()).throw(KeyboardInterrupt()))
        with pytest.raises(KeyboardInterrupt):
            jobs.drain_integration_jobs("r", ledger=db)
    assert db.get_task(tid)["integrated"] and not db.list_pending_merges("r")
    assert db.get_integration_job(jid)["state"] == "verifying"
    with pytest.raises(ConflictError, match="integration_job_in_flight"):
        db.record_decision(run_id="r", task_id=tid, expected_revision=2, decision=DecisionKind.CANCEL)
    expire(db)
    assert jobs.drain_integration_jobs("r", ledger=db) == 0
    assert db.get_integration_job(jid)["state"] == "passed"
    assert len(db.list_integrations("r")) == 1
    assert Path(resolve_paths().data_dir / "runtime/integration.wake").exists()
