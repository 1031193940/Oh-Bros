"""CLI receipts, interrupted attempts and recovery against the real SQLite ledger."""

import json
import os
import sqlite3
from functools import wraps

import pytest

from oh_bros import cli, runner
from oh_bros.contracts import DecisionKind, TaskState
from oh_bros.storage.live_state import read_live_state
from oh_bros.storage.sqlite_ledger import Ledger
import test_wave2b_integrator_mcp_spec as wave
from test_wave2b_integrator_mcp_spec import repo as repo


@pytest.fixture
def writer(repo):
    return wave.ok(wave.prepare(repo, "cli", acceptance_criteria=[wave.CHECK]))["task_id"]


@pytest.mark.parametrize("decision", [DecisionKind.CANCEL, DecisionKind.CONTINUE])
def test_exec_rejects_stale_success_without_touching_successor(writer, monkeypatch, capsys, decision):
    commit = Ledger.commit_attempt_result
    snapshots = []

    def snapshot(db):
        return db.get_task(writer), db.list_active_leases(), db.list_lease_queue()

    @wraps(commit)
    def decide_first(self, *, result, **kwargs):
        assert result.state == TaskState.SUCCEEDED
        other = wave.db()
        other.record_decision(run_id=wave.RUN, task_id=writer, expected_revision=other.get_task(writer)["revision"],
                              decision=decision)
        if decision == DecisionKind.CONTINUE:
            attempt, _ = other.try_claim_attempt_fence(task_id=writer, pid=os.getpid())
            assert other.try_acquire_channel_lease(task_id=writer, attempt=attempt, bucket_key="busy",
                                                   pid=os.getpid(), max_global=0) is None
        snapshots.append(snapshot(other))
        return commit(self, result=result, **kwargs)

    monkeypatch.setattr(Ledger, "commit_attempt_result", decide_first)
    rc = cli.main(["exec", writer])
    out, err = capsys.readouterr()
    assert snapshots == [snapshot(wave.db())]
    assert rc != 0 and "state=succeeded" not in out
    assert json.loads(err)["error"] == "conflict"
    live = read_live_state(wave.area().parent / "tasks" / writer / "a1")
    assert live["phase"] == "finished" and "succeeded" not in live["activity"]


@pytest.mark.parametrize("signal", [KeyboardInterrupt, SystemExit])
def test_interrupted_cli_commit_is_retryable_and_preserves_scope(writer, monkeypatch, signal):
    commit = Ledger.commit_attempt_result

    @wraps(commit)
    def interrupt_first(self, *, result, **kwargs):
        if result.state == TaskState.SUCCEEDED:
            raise signal("interrupted by host")
        return commit(self, result=result, **kwargs)

    with monkeypatch.context() as m:
        m.setattr(Ledger, "commit_attempt_result", interrupt_first)
        with pytest.raises(signal, match="interrupted by host"):
            cli.main(["exec", writer])
    db = wave.db()
    assert db.get_task(writer)["state"] == "interrupted"
    assert wave.observed(writer)["failure_kind"] == "cancelled"
    assert not db.list_active_leases() and not db.list_lease_queue()
    assert [r["task_id"] for r in db.list_scope_leases(wave.RUN)] == [writer]
    assert cli.main(["exec", writer]) == 0
    assert db.get_task(writer)["state"] == "succeeded"


def test_repair_write_failure_does_not_lose_the_last_fence(writer, monkeypatch):
    def abort(**kwargs):
        raise RuntimeError("worker failed")

    def unavailable(*args, **kwargs):
        raise sqlite3.OperationalError("busy")

    monkeypatch.setattr(runner, "_run_claimed_attempt", abort)
    monkeypatch.setattr(Ledger, "commit_attempt_result", unavailable)
    with pytest.raises(RuntimeError, match="worker failed"):
        cli.main(["exec", writer])
    db = wave.db()
    if db.get_task(writer)["state"] == "running":
        assert [lease["task_id"] for lease in db.list_active_leases()] == [writer]
        wave.query("UPDATE leases SET expires_at='2000-01-01' WHERE task_id=?", (writer,))
    db.recover_zombie_tasks()
    assert db.get_task(writer)["state"] == "interrupted"


def test_recover_legacy_cli_orphan_once_and_clear_its_wait_ticket(writer):
    db = wave.db()
    attempt, slot = db.try_claim_attempt_fence(task_id=writer, pid=os.getpid())
    before = db.get_task(writer)
    assert db.try_acquire_channel_lease(task_id=writer, attempt=attempt, bucket_key="busy",
                                        pid=os.getpid(), max_global=0) is None
    db.release_lease(slot)  # Old CLI finally block removed the last lease even on Ctrl+C.
    db = wave.db()
    db.recover_zombie_tasks()
    after = db.get_task(writer)
    assert after["state"] == "interrupted"
    assert (after["attempt"], after["revision"]) == (attempt + 1, before["revision"] + 1)
    assert not db.list_lease_queue()
    db.recover_zombie_tasks()
    assert db.get_task(writer) == after
    assert db.try_claim_attempt_fence(task_id=writer, pid=os.getpid())[0] == attempt + 2


def test_recovery_spares_running_native_and_leased_cli_tasks(repo, writer):
    db = wave.db()
    db.try_claim_attempt_fence(task_id=writer, pid=os.getpid())
    native = wave.ok(wave.prepare(repo, "native", agent="native:research", access="read_only", write_scope=[], role="explore"))
    tid = native["task_id"]
    db.ack_native_task(wave.RUN, tid, lease_token=native["lease_token"])
    wave.query("DELETE FROM leases WHERE task_id=?", (tid,))
    before = db.list_tasks(wave.RUN), db.list_active_leases()
    db.recover_zombie_tasks()
    assert (db.list_tasks(wave.RUN), db.list_active_leases()) == before
