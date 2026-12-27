"""Fault injection for durable async decisions, write reservations and drain takeover."""
import json
import sqlite3
from pathlib import Path

import pytest

from oh_bros.contracts import DecisionKind, TaskBrief, load_perf_rollout_config
from oh_bros.execution import integration_jobs as jobs
from oh_bros.paths import resolve_paths
from oh_bros.quality.blind_review import compute_contract_sha256
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, ScopeConflictError
from oh_bros.task_ops import _same_run_scope_conflicts, decide_task_operation


def write_rollout(enabled):
    config = resolve_paths().config_dir
    config.mkdir(parents=True, exist_ok=True)
    (config / "preferences.yaml").write_text(
        f"perf_rollout:\n  async_integration: {str(enabled).lower()}\n", encoding="utf-8",
    )


@pytest.fixture
def setup(tmp_path, monkeypatch):
    write_rollout(True)
    db = Ledger(resolve_paths().db_path)
    db.register_feature_capability("async_integration")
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


def assert_no_enqueue(db, tid):
    assert db.get_task(tid)["revision"] == 1
    with db._tx() as conn:
        for table in ("pending_merge", "integration_jobs", "decision_idempotency"):
            assert conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0


@pytest.mark.parametrize(("preferences", "detail"), [
    ("disabled", "PerfRolloutConfig.async_integration is false."),
    ("malformed", "preferences.yaml perf_rollout: ParserError"),
])
def test_rollout_fails_closed(setup, monkeypatch, preferences, detail):
    db, tid, _, accept = setup
    monkeypatch.setattr(jobs, "spawn_integration_drain", lambda *a, **kw: pytest.fail("unexpected drain"))
    path = resolve_paths().config_dir / "preferences.yaml"
    if preferences == "disabled":
        write_rollout(False)
    else:
        path.write_text("perf_rollout: [", encoding="utf-8")
    result = json.loads(accept())
    assert result["error"] == "async_integration_disabled"
    assert result["detail"] == detail
    assert_no_enqueue(db, tid)


def test_missing_preferences_defaults_to_async_with_capability(setup):
    db, tid, _, accept = setup
    (resolve_paths().config_dir / "preferences.yaml").unlink()
    assert load_perf_rollout_config().async_integration is True
    result = json.loads(accept())
    assert result["ok"], result
    assert db.get_integration_job(result["job_id"])["state"] == "queued"
    assert [row["task_id"] for row in db.list_pending_merges("r")] == [tid]


def test_explicit_capability_registration(tmp_path):
    db = Ledger(tmp_path / "empty.db")
    assert db.get_feature_capability("async_integration") is None
    db = Ledger(db.db_path)
    assert not db.is_feature_capability_compatible("async_integration")
    row = db.register_feature_capability("async_integration")
    expected = {"pending_merge_fenced": True, "mode": "one_shot_drain"}
    assert row["version"] == 1 and json.loads(row["capabilities_json"]) == expected
    assert db.register_feature_capability("async_integration", version=1, capabilities=expected) == row
    assert Ledger(db.db_path).is_feature_capability_compatible("async_integration")
    with pytest.raises(ConflictError, match="feature_capability_version_conflict"):
        db.register_feature_capability("async_integration", capabilities={})
    db.register_feature_capability("unknown", version=1, capabilities=expected)
    assert not db.is_feature_capability_compatible("unknown")


@pytest.mark.parametrize("fault", ["deleted", "version", "corrupt", "mismatched", "numeric"])
def test_incompatible_capability_blocks_decision_enqueue_and_claim(setup, monkeypatch, fault):
    db, tid, _, accept = setup
    monkeypatch.setattr(jobs, "spawn_integration_drain", lambda *a, **kw: pytest.fail("unexpected drain"))
    with db._tx() as conn:
        if fault == "deleted":
            conn.execute("DELETE FROM feature_capabilities")
        elif fault == "version":
            conn.execute("UPDATE feature_capabilities SET version=2")
        else:
            raw = {"corrupt": "{", "mismatched": "{}", "numeric": '{"mode":"one_shot_drain","pending_merge_fenced":1}'}
            conn.execute("UPDATE feature_capabilities SET capabilities_json=?", (raw[fault],))
    db = Ledger(db.db_path)
    row = db.get_feature_capability("async_integration")
    if fault == "deleted":
        assert row is None
    else:
        with pytest.raises(ConflictError, match="feature_capability_version_conflict"):
            db.register_feature_capability("async_integration")
        assert db.get_feature_capability("async_integration") == row
    assert not db.is_feature_capability_compatible("async_integration")
    result = json.loads(accept())
    assert result["error"] == "async_integration_capability_mismatch"
    assert result["detail"] == "feature_capabilities entry for async_integration is missing or incompatible."
    with pytest.raises(ConflictError, match="async_integration_capability_mismatch"):
        db.record_decision(run_id="r", task_id=tid, expected_revision=1, decision=DecisionKind.ACCEPT,
                           override_reason="fixture", async_request=("k", "digest", "auto"))
    with pytest.raises(ConflictError, match="async_integration_capability_mismatch"):
        db.claim_integration_job("r", "worker")
    assert_no_enqueue(db, tid)


def test_enqueue_rechecks_capability_in_decision_transaction(setup):
    db, tid, _, accept = setup
    with db._tx() as conn:
        conn.execute("""CREATE TRIGGER revoke AFTER UPDATE OF state ON tasks WHEN NEW.state='accepted'
                        BEGIN DELETE FROM feature_capabilities; END""")
    assert json.loads(accept())["error"] == "async_integration_capability_mismatch"
    assert_no_enqueue(db, tid)
    assert db.is_feature_capability_compatible("async_integration")


def test_revoked_capability_preserves_queued_job_and_replay(setup):
    db, _, _, accept = setup
    receipt = accept()
    jid = json.loads(receipt)["job_id"]
    before = db.get_integration_job(jid)
    with db._tx() as conn:
        conn.execute("DELETE FROM feature_capabilities")
    assert accept() == receipt
    with pytest.raises(ConflictError, match="async_integration_capability_mismatch"):
        Ledger(db.db_path).claim_integration_job("r", "worker")
    assert db.get_integration_job(jid) == before and db.list_pending_merges("r")


def test_rollout_toggle_preserves_contract(tmp_path):
    (tmp_path / ".oh-bros.yaml").write_text("version: 1\n", encoding="utf-8")
    digest = compute_contract_sha256(tmp_path)
    assert len(digest) == 64
    for enabled in (False, True, False):
        write_rollout(enabled)
        assert load_perf_rollout_config().async_integration is enabled
        assert compute_contract_sha256(tmp_path) == digest


def test_rollout_rollback_replays_and_drains_only_existing_jobs(setup, monkeypatch):
    db, tid, args, accept = setup
    other, _ = db.prepare_task(run_id="other", request_id="second", **args)
    with db._tx() as conn:
        conn.execute("UPDATE tasks SET state='succeeded' WHERE task_id=?", (other["task_id"],))
    receipt = accept()
    jid = json.loads(receipt)["job_id"]
    write_rollout(False)
    monkeypatch.setattr(jobs, "spawn_integration_drain", lambda *a, **kw: pytest.fail("unexpected drain"))
    assert accept() == receipt
    result = decide_task_operation("other", other["task_id"], 1, "accept", integration_mode="async",
                                   idempotency_key="new", override_reason="fixture", _guard=lambda: None)
    assert json.loads(result)["error"] == "async_integration_disabled"
    assert db.get_task(other["task_id"])["revision"] == 1 and not db.list_pending_merges("other")
    assert jobs.drain_integration_jobs("r", ledger=db) == 0
    assert db.get_integration_job(jid)["state"] == "passed"
    assert db.get_task(tid)["integrated"] and not db.list_pending_merges("r")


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
