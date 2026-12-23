"""Run retry accounting and ownership on fresh and existing v6 ledgers."""

import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from oh_bros.contracts import DecisionKind, TaskBrief
from oh_bros.storage import sqlite_ledger
from oh_bros.storage.sqlite_ledger import SCHEMA_VERSION, ConflictError, Ledger


class TestRunPolicies(TestCase):
    def setUp(self):
        directory = self.enterContext(TemporaryDirectory())
        self.path = Path(directory) / "ledger.sqlite"
        self.ledger = Ledger(self.path)
        self.ledger.ensure_run("run", ".", objective="Keep this objective")
        self.start_seq = self.ledger.latest_context_change_seq("run")
        self.start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.clock = self.enterContext(patch.object(sqlite_ledger, "_now", return_value=self.start))

    def prepare(self, request_id="first"):
        task, _ = self.ledger.prepare_task(
            run_id="run", request_id=request_id, project_root=".", brief=TaskBrief(goal="Inspect retry behavior"),
            agent_id="worker", family="test", model=None, effort=None,
        )
        return task

    def decide(self, task, decision, **options):
        return self.ledger.record_decision(
            run_id="run", task_id=task["task_id"], expected_revision=task["revision"], decision=decision, **options,
        )

    def assert_run_changes(self, *kinds):
        changes = self.ledger.list_context_changes("run", after_seq=self.start_seq)
        self.assertEqual([change["change_kind"] for change in changes], list(kinds))
        for change in changes:
            self.assertEqual((change["entity_kind"], change["entity_id"]), ("run", "run"))
            self.assertEqual((change["revision"], change["attempt"]), (0, 0))

    def test_existing_v6_upgrades_in_place_and_reopens(self):
        self.assertEqual(SCHEMA_VERSION, 7)
        with self.ledger._tx(immediate=True) as conn:
            conn.execute("DROP TABLE run_leases")
            conn.execute("ALTER TABLE runs DROP COLUMN retry_count")
            conn.execute("ALTER TABLE runs DROP COLUMN max_run_retries")
            self.assertEqual(conn.execute("SELECT value FROM schema_meta WHERE key = 'version'").fetchone()[0], "7")
        upgraded = Ledger(self.path)
        self.assertEqual(upgraded.get_run("run")["objective"], "Keep this objective")
        self.assertEqual(upgraded.get_run_retry_budget("run"), {
            "retry_count": 0, "max_run_retries": 0, "remaining": None,
        })
        upgraded.set_run_max_retries("run", 3)
        lease = upgraded.acquire_run_lease("run", owner_id="host")
        reopened = Ledger(self.path)
        self.assertEqual(reopened.get_run_retry_budget("run")["remaining"], 3)
        self.assertEqual(reopened.get_run_lease("run"), lease)

    def test_budget_validation_and_audit(self):
        for invalid in (True, False, -1, 1.5, "2"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                self.ledger.set_run_max_retries("run", invalid)
        with self.assertRaises(KeyError):
            self.ledger.get_run_retry_budget("missing")
        with self.assertRaises(KeyError):
            self.ledger.set_run_max_retries("missing", 1)
        self.assertEqual(self.ledger.set_run_max_retries("run", 2), {"retry_count": 0, "max_run_retries": 2})
        self.assert_run_changes("run_retry_budget_updated")
        change = self.ledger.list_context_changes("run")[-1]
        self.assertEqual(self.ledger.get_run("run")["updated_at"], change["created_at"])

    def test_unlimited_retries_survive_task_resets_and_limit_changes(self):
        task = self.prepare()
        self.assertEqual(self.ledger.get_run_retry_budget("run"), {
            "retry_count": 0, "max_run_retries": 0, "remaining": None,
        })
        for count, (decision, options) in enumerate([
            (DecisionKind.CONTINUE, {}),
            (DecisionKind.REROUTE, {"spec_changed": True}),
            (DecisionKind.CONTINUE, {"spec_changed": True}),
            (DecisionKind.REROUTE, {}),
            (DecisionKind.CONTINUE, {"override_reason": "rework"}),
        ], start=1):
            task = self.decide(task, decision, **options)
            self.assertEqual(self.ledger.get_run_retry_budget("run")["retry_count"], count)
        self.assertEqual(self.ledger.set_run_max_retries("run", 3), {"retry_count": 5, "max_run_retries": 3})
        self.assertEqual(self.ledger.get_run_retry_budget("run")["remaining"], 0)
        self.ledger.set_run_max_retries("run", 0)
        self.decide(task, DecisionKind.REROUTE)
        self.assertEqual(self.ledger.get_run_retry_budget("run")["retry_count"], 6)

    def test_budget_shared_across_tasks_and_override_still_charged(self):
        first, second = self.prepare(), self.prepare("second")
        self.ledger.set_run_max_retries("run", 1)
        self.decide(first, DecisionKind.CONTINUE)
        before = self.ledger.latest_context_change_seq("run")
        for decision in (DecisionKind.CONTINUE, DecisionKind.REROUTE):
            with self.assertRaisesRegex(ConflictError, "run_retry_budget_exhausted: run 'run' reached 1/1 retries"):
                self.decide(second, decision, spec_changed=True, override_reason="  ")
        self.assertEqual(self.ledger.latest_context_change_seq("run"), before)
        self.assertEqual(self.ledger.get_task(second["task_id"])["revision"], second["revision"])
        second = self.decide(second, DecisionKind.REROUTE, override_reason="new approach")
        self.decide(second, DecisionKind.CONTINUE, override_reason="finish the fix")
        self.assertEqual(self.ledger.get_run_retry_budget("run"), {
            "retry_count": 3, "max_run_retries": 1, "remaining": 0,
        })

    def test_failed_charge_rolls_back_decision_and_audit(self):
        task = self.prepare()
        before = self.ledger.latest_context_change_seq("run")
        with self.ledger._tx(immediate=True) as conn:
            conn.execute(
                """CREATE TRIGGER reject_charge AFTER UPDATE OF retry_count ON runs
                   BEGIN SELECT RAISE(ABORT, 'charge failed'); END"""
            )
        with self.assertRaisesRegex(sqlite3.IntegrityError, "charge failed"):
            self.decide(task, DecisionKind.CONTINUE)
        self.assertEqual(self.ledger.get_run_retry_budget("run")["retry_count"], 0)
        self.assertEqual(self.ledger.get_task(task["task_id"])["revision"], task["revision"])
        self.assertEqual(self.ledger.latest_context_change_seq("run"), before)
        with self.ledger._tx() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM decisions").fetchone()[0], 0)

    def test_task_limits_take_precedence(self):
        self.ledger.set_run_max_retries("run", 2)
        task = self.decide(self.prepare(), DecisionKind.CONTINUE)
        task = self.decide(task, DecisionKind.CONTINUE)
        with self.assertRaisesRegex(ConflictError, "max_continues_reached"):
            self.decide(task, DecisionKind.CONTINUE)
        with self.ledger._tx(immediate=True) as conn:
            conn.execute("UPDATE tasks SET failure_streak = 2 WHERE task_id = ?", (task["task_id"],))
        for decision in (DecisionKind.CONTINUE, DecisionKind.REROUTE):
            with self.assertRaisesRegex(ConflictError, "same_root_cause_x2"):
                self.decide(task, decision)
        self.assertEqual(self.ledger.get_run_retry_budget("run")["retry_count"], 2)

    def test_terminal_decisions_do_not_consume_retries_at_limit(self):
        self.ledger.set_run_max_retries("run", 1)
        self.decide(self.prepare(), DecisionKind.CONTINUE)
        for decision in (DecisionKind.ACCEPT, DecisionKind.CANCEL,
                         DecisionKind.ACKNOWLEDGE_FINDINGS, DecisionKind.SUPERSEDE):
            task = self.prepare(decision.value)
            if decision == DecisionKind.ACCEPT:
                with self.ledger._tx(immediate=True) as conn:
                    conn.execute("UPDATE tasks SET state = 'succeeded' WHERE task_id = ?", (task["task_id"],))
            self.decide(task, decision)
            self.assertEqual(self.ledger.get_run_retry_budget("run")["retry_count"], 1)

    def test_lease_validation(self):
        with self.assertRaises(KeyError):
            self.ledger.acquire_run_lease("missing", owner_id="a")
        for method in (self.ledger.acquire_run_lease, self.ledger.renew_run_lease):
            with self.assertRaises(ValueError):
                method("run", owner_id="  ")
            for invalid in (True, False, 0, -1, 1.5, 604801):
                with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                    method("run", owner_id="a", ttl_s=invalid)
        for kind in (" ", "worker"):
            with self.assertRaises(ValueError):
                self.ledger.acquire_run_lease("run", owner_id="a", holder_kind=kind)
        self.assertIsNone(self.ledger.get_run_lease("run", include_expired=True))
        with self.assertRaisesRegex(ConflictError, "run_lease_not_held"):
            self.ledger.renew_run_lease("run", owner_id="a")
        self.assert_run_changes()

    def test_same_owner_and_heartbeat_are_quiet(self):
        first = self.ledger.acquire_run_lease("run", owner_id=" a ", holder_kind=" runtime ")
        self.assertEqual(first, {
            "run_id": "run", "owner_id": "a", "holder_kind": "runtime", "expired": False,
            "acquired_at": self.start.isoformat(), "heartbeat_at": self.start.isoformat(),
            "expires_at": (self.start + timedelta(seconds=1800)).isoformat(), "takeover_reason": "",
        })
        self.clock.return_value = self.start + timedelta(seconds=10)
        again = self.ledger.acquire_run_lease("run", owner_id="a", holder_kind="runtime", ttl_s=60)
        self.assertEqual(again["acquired_at"], first["acquired_at"])
        self.assertEqual(again["heartbeat_at"], self.clock.return_value.isoformat())
        self.assertEqual(again["expires_at"], (self.start + timedelta(seconds=70)).isoformat())
        self.clock.return_value += timedelta(seconds=10)
        renewed = self.ledger.renew_run_lease("run", owner_id=" a ", ttl_s=604800)
        self.assertEqual(renewed["heartbeat_at"], self.clock.return_value.isoformat())
        self.assertEqual(renewed["expires_at"], (self.clock.return_value + timedelta(days=7)).isoformat())
        self.assertEqual(renewed["acquired_at"], first["acquired_at"])
        self.assertEqual(self.ledger.get_run_lease("run"), renewed)
        self.assert_run_changes("run_lease_acquired")

    def test_active_conflicts_and_forced_takeover(self):
        first = self.ledger.acquire_run_lease("run", owner_id="a")
        self.clock.return_value += timedelta(seconds=1)
        with self.assertRaisesRegex(ConflictError, "run_lease_held: run 'run' is leased by 'a'"):
            self.ledger.acquire_run_lease("run", owner_id="b", takeover_reason="reason alone")
        with self.assertRaisesRegex(ConflictError, "run_lease_not_held"):
            self.ledger.renew_run_lease("run", owner_id="b")
        with self.assertRaisesRegex(ConflictError, "run_lease_held"):
            self.ledger.release_run_lease("run", owner_id="b")
        with self.assertRaisesRegex(ValueError, "takeover_reason is required"):
            self.ledger.acquire_run_lease("run", owner_id="b", force=True, takeover_reason="  ")
        self.assertEqual(self.ledger.get_run_lease("run"), first)
        taken = self.ledger.acquire_run_lease(
            "run", owner_id="b", force=True, holder_kind="cli", takeover_reason=" recovery ",
        )
        self.assertEqual(taken["acquired_at"], self.clock.return_value.isoformat())
        self.assertEqual(taken["takeover_reason"], "recovery")
        self.assertEqual(self.ledger.get_run_lease("run"), taken)
        self.assertEqual(self.ledger.acquire_run_lease("run", owner_id="b")["takeover_reason"], "recovery")
        self.assertEqual(self.ledger.renew_run_lease("run", owner_id="b")["takeover_reason"], "recovery")
        self.assertTrue(self.ledger.release_run_lease("run", owner_id="a", force=True))
        self.assertFalse(self.ledger.release_run_lease("run", owner_id="a"))
        self.assert_run_changes("run_lease_acquired", "run_lease_taken_over", "run_lease_released")

    def test_failed_audit_rolls_back_budget_and_ownership_changes(self):
        original = self.ledger.acquire_run_lease("run", owner_id="a")
        with self.ledger._tx(immediate=True) as conn:
            conn.execute(
                """CREATE TRIGGER reject_audit BEFORE INSERT ON context_changes
                   BEGIN SELECT RAISE(ABORT, 'audit failed'); END"""
            )
        with self.assertRaisesRegex(sqlite3.IntegrityError, "audit failed"):
            self.ledger.set_run_max_retries("run", 5)
        with self.assertRaisesRegex(sqlite3.IntegrityError, "audit failed"):
            self.ledger.acquire_run_lease("run", owner_id="b", force=True, takeover_reason="recover")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "audit failed"):
            self.ledger.release_run_lease("run", owner_id="a")
        self.assertEqual(self.ledger.get_run_retry_budget("run")["max_run_retries"], 0)
        self.assertEqual(self.ledger.get_run_lease("run"), original)
        self.assert_run_changes("run_lease_acquired")

    def test_expiry_boundary_and_reacquisition(self):
        self.ledger.acquire_run_lease("run", owner_id="a", ttl_s=1)
        self.clock.return_value += timedelta(seconds=1)
        self.assertIsNone(self.ledger.get_run_lease("run"))
        self.assertTrue(self.ledger.get_run_lease("run", include_expired=True)["expired"])
        with self.assertRaisesRegex(ConflictError, "run_lease_not_held"):
            self.ledger.renew_run_lease("run", owner_id="a")
        lease = self.ledger.acquire_run_lease("run", owner_id="b", ttl_s=1, takeover_reason="ignored")
        self.assertEqual(lease["acquired_at"], self.clock.return_value.isoformat())
        self.assertEqual(lease["takeover_reason"], "")
        self.clock.return_value += timedelta(seconds=1)
        again = self.ledger.acquire_run_lease("run", owner_id="b", ttl_s=1)
        self.assertEqual(again["acquired_at"], self.clock.return_value.isoformat())
        self.clock.return_value += timedelta(seconds=1)
        self.assertTrue(self.ledger.release_run_lease("run", owner_id="a"))
        self.assert_run_changes("run_lease_acquired", "run_lease_acquired", "run_lease_acquired", "run_lease_released")

    def test_utc_forms_release_and_cascade(self):
        self.ledger.acquire_run_lease("run", owner_id="a")
        for suffix in ("Z", "+00:00", ""):
            with self.ledger._tx(immediate=True) as conn:
                conn.execute("UPDATE run_leases SET expires_at = ?", ("2026-01-01T00:00:01" + suffix,))
            self.assertFalse(self.ledger.get_run_lease("run")["expired"])
        self.assertTrue(self.ledger.release_run_lease("run", owner_id="a"))
        self.assertIsNone(self.ledger.get_run_lease("run"))
        self.ledger.acquire_run_lease("run", owner_id="b")
        with self.ledger._tx(immediate=True) as conn:
            self.assertEqual(conn.execute("PRAGMA foreign_keys").fetchone()[0], 1)
            conn.execute("DELETE FROM runs WHERE run_id = 'run'")
        self.assertIsNone(self.ledger.get_run_lease("run", include_expired=True))
