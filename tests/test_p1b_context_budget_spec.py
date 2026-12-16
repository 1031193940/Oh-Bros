import subprocess
import sys
import unittest
from dataclasses import FrozenInstanceError
from itertools import product

from oh_bros.contracts import ContextBudgetConfig
from oh_bros.execution.context_budget import (
    ContextBudgetMachine,
    ContinuationPlan,
    can_inner_heal_same_session,
    decide_continuation,
    evaluate_host_pressure_band,
    evaluate_pressure_with_hysteresis,
    fresh_epoch_exhausted,
)


class PressureTests(unittest.TestCase):
    def setUp(self):
        self.cfg = ContextBudgetConfig(mode="enforce")
        self.machine = ContextBudgetMachine(self.cfg)

    def observe(self, peak, *, confidence="reported_window", history=0, read_only=True, **options):
        return self.machine.observe(
            peak_input_tokens=peak,
            context_size=100,
            confidence=confidence,
            visible_history_bytes=history,
            is_read_only=read_only,
            **options,
        )

    def test_token_boundaries_hysteresis_and_epoch_reset(self):
        self.assertEqual((self.machine.state, self.machine.epoch_id), ("unknown", 0))
        for peak, expected in [
            (59, "normal"), (60, "soft"), (74, "soft"), (75, "high"), (84, "high"),
            (85, "critical"), (65, "high"), (50, "high"), (49, "normal"), (65, "soft"),
        ]:
            with self.subTest(peak=peak):
                decision = self.observe(peak)
                self.assertEqual(decision.pressure_state, expected)
                self.assertEqual(self.machine.last_usable_remaining, 100 - peak)
        self.observe(85)
        self.assertEqual(self.machine.epoch_id, 0)
        self.machine.reset_for_fresh_epoch()
        self.assertEqual((self.machine.state, self.machine.epoch_id), ("unknown", 1))
        self.assertIsNone(self.machine.last_usable_remaining)
        self.assertEqual(self.observe(65).pressure_state, "soft")
        self.machine.reset_for_fresh_epoch(next_epoch_id=0)
        self.assertEqual(self.machine.epoch_id, 0)

    def test_reservation_only_affects_remaining(self):
        decision = self.observe(60, reserved_output_tokens=45)
        self.assertEqual((decision.pressure_state, decision.usable_remaining), ("soft", -5))
        self.assertEqual(self.observe(60, reserved_output_tokens=-5).usable_remaining, 40)

    def test_incomplete_window_or_unknown_source_does_not_fall_back_to_bytes(self):
        for peak, size, confidence in [
            (None, 100, "reported_window"), (90, None, "per_step_total"),
            (90, 0, "reported_window"), (90, -1, "per_step_total"), (95, 100, "none"),
        ]:
            with self.subTest(peak=peak, size=size, confidence=confidence):
                self.assertEqual(
                    evaluate_pressure_with_hysteresis(
                        self.cfg, previous_state="high", peak_input_tokens=peak, context_size=size,
                        confidence=confidence, visible_history_bytes=10**9,
                    ),
                    ("unknown", None),
                )

    def test_proxy_latch_and_confidence_isolation(self):
        soft = self.cfg.proxy_history_bytes.soft
        high = self.cfg.proxy_history_bytes.high
        self.assertTrue(self.observe(99).allow_abort)
        for history, expected in [
            (soft, "soft"), (high - 1, "soft"), (high, "high"), (10**12, "high"),
            (soft, "high"), (soft - 1, "normal"),
        ]:
            with self.subTest(history=history):
                decision = self.observe(99, confidence="proxy_bytes", history=history)
                self.assertEqual(decision.pressure_state, expected)
                self.assertIsNone(decision.usable_remaining)
                self.assertIsNone(self.machine.last_usable_remaining)
                self.assertFalse(decision.allow_abort)
                self.assertTrue(decision.allow_same_session_heal)
                self.assertEqual(decision.prefer_fresh_epoch, expected == "high")
                self.assertEqual(decision.epoch_action, "fresh_epoch" if expected == "high" else "none")

        self.cfg.worker.allow_write_fresh_reuse = True
        write = self.observe(99, confidence="proxy_bytes", history=high, read_only=False)
        self.assertFalse(write.prefer_fresh_epoch)
        self.assertFalse(write.requires_context_decision)
        self.assertEqual(write.epoch_action, "none")

    def test_heal_matrix(self):
        for mode, state, confidence in product(
            ("off", "shadow", "enforce"),
            ("unknown", "normal", "soft", "high", "critical"),
            ("none", "proxy_bytes", "reported_window", "per_step_total"),
        ):
            with self.subTest(mode=mode, state=state, confidence=confidence):
                self.cfg.mode = mode
                blocked = (
                    mode == "enforce" and state in ("high", "critical")
                    and confidence in ("reported_window", "per_step_total")
                )
                self.assertEqual(can_inner_heal_same_session(self.cfg, state, confidence), not blocked)

    def test_write_critical_requires_decision_even_with_fresh_reuse(self):
        for confidence, reuse in product(("reported_window", "per_step_total"), (False, True)):
            with self.subTest(confidence=confidence, reuse=reuse):
                self.cfg.worker.allow_write_fresh_reuse = reuse
                high = self.observe(75, confidence=confidence, read_only=False)
                self.assertFalse(high.allow_abort)
                self.assertFalse(high.requires_context_decision)
                self.assertTrue(high.prefer_fresh_epoch)
                critical = self.observe(85, confidence=confidence, read_only=False, is_resume_full=True)
                self.assertTrue(critical.allow_abort)
                self.assertFalse(critical.allow_same_session_heal)
                self.assertTrue(critical.requires_context_decision)
                self.assertEqual(critical.epoch_action, "fresh_epoch" if reuse else "resume_full")

    def test_read_only_fuse_and_action_priority(self):
        self.cfg.worker.max_epochs_per_task = 1
        self.assertFalse(self.machine.fuse_tripped())
        critical = self.observe(90, is_resume_delta=True)
        self.assertTrue(critical.allow_abort)
        self.assertFalse(critical.requires_context_decision)
        self.assertEqual(critical.epoch_action, "fresh_epoch")
        self.machine.reset_for_fresh_epoch(next_epoch_id=1)
        self.assertTrue(self.machine.fuse_tripped())
        high = self.observe(75, is_resume_delta=True, is_resume_full=True)
        self.assertTrue(high.prefer_fresh_epoch)
        self.assertTrue(high.requires_context_decision)
        self.assertEqual(high.epoch_action, "resume_delta")
        self.assertFalse(self.observe(75, read_only=False).requires_context_decision)
        self.cfg.worker.max_epochs_per_task = 0
        self.assertTrue(fresh_epoch_exhausted(0, self.cfg))

    def test_shadow_and_off_do_not_enforce(self):
        for mode, state, action in [
            ("shadow", "critical", "shadow_would_cut"), ("off", "unknown", "resume_full"),
        ]:
            with self.subTest(mode=mode):
                self.cfg.mode = mode
                decision = self.observe(99, read_only=False, is_resume_full=True)
                self.assertEqual((decision.pressure_state, decision.epoch_action), (state, action))
                self.assertEqual(decision.usable_remaining, 1 if mode == "shadow" else None)
                self.assertTrue(decision.allow_same_session_heal)
                self.assertFalse(decision.allow_abort)
                self.assertFalse(decision.prefer_fresh_epoch)
                self.assertFalse(decision.requires_context_decision)

    def test_decisions_are_immutable(self):
        decision = self.observe(75)
        with self.assertRaises(FrozenInstanceError):
            decision.allow_abort = True


class ContinuationTests(unittest.TestCase):
    def setUp(self):
        self.cfg = ContextBudgetConfig(mode="enforce")

    def plan(self, **overrides):
        options = {
            "session_mode": "resume", "is_read_only": True, "is_blind_review": False,
            "adapter_supports_resume": True, "resume_sid": "session", "delta_fits": True,
            "previous_pressure_state": "high", "previous_confidence": "reported_window",
            "worktree_exists": True,
        }
        options.update(overrides)
        return decide_continuation(self.cfg, **options)

    def test_read_only_pressure_and_fuse(self):
        self.cfg.worker.max_epochs_per_task = 2
        for confidence in ("reported_window", "per_step_total", "proxy_bytes"):
            with self.subTest(confidence=confidence):
                self.assertEqual(
                    self.plan(previous_confidence=confidence, previous_epoch_id=1),
                    ContinuationPlan("fresh", "new_clean", "fresh_epoch", "context_pressure_high"),
                )
                self.assertEqual(
                    self.plan(previous_confidence=confidence, previous_epoch_id=2, delta_fits=False),
                    ContinuationPlan("resume", "new_clean", "resume_full_brief", "epoch_fuse_exhausted", True),
                )

    def test_write_reuse_config_override_and_fuse(self):
        resume = ContinuationPlan("resume", "reuse_verified", "resume_delta", "resume_delta")
        fresh = ContinuationPlan("fresh", "reuse_verified", "fresh_epoch", "context_pressure_high")
        self.assertEqual(self.plan(is_read_only=False), resume)
        self.assertEqual(self.plan(is_read_only=False, allow_write_fresh_reuse=True), fresh)
        self.cfg.worker.allow_write_fresh_reuse = True
        self.assertEqual(self.plan(is_read_only=False), fresh)
        self.assertEqual(self.plan(is_read_only=False, allow_write_fresh_reuse=False), resume)
        self.assertEqual(self.plan(is_read_only=False, previous_confidence="proxy_bytes"), resume)
        self.assertEqual(
            self.plan(is_read_only=False, worktree_exists=False, previous_pressure_state="critical"),
            ContinuationPlan("fresh", "new_clean", "fresh_epoch", "context_pressure_critical"),
        )
        self.assertEqual(
            self.plan(is_read_only=False, previous_epoch_id=4),
            ContinuationPlan("resume", "reuse_verified", "resume_delta", "epoch_fuse_exhausted", True),
        )

    def test_revised_intent_precedes_availability_and_budget(self):
        for mode in ("off", "shadow", "enforce"):
            with self.subTest(mode=mode):
                self.cfg.mode = mode
                self.assertEqual(
                    self.plan(is_read_only=False, intent_changed=True, previous_epoch_id=10, resume_sid=None),
                    ContinuationPlan("fresh", "new_clean", "fresh_epoch", "intent_revision_changed"),
                )
                self.assertEqual(
                    self.plan(is_read_only=False, intent_changed=True, allow_write_fresh_reuse=True),
                    ContinuationPlan("fresh", "reuse_verified", "fresh_epoch", "intent_revision_changed"),
                )

    def test_blind_review_always_clean(self):
        for revised, supported, session, reason in [
            (False, True, "resume", "blind_review"),
            (False, False, "fresh", "blind_review"),
            (True, True, "fresh", "blind_review_intent_changed"),
        ]:
            with self.subTest(revised=revised, supported=supported):
                self.assertEqual(
                    self.plan(is_blind_review=True, is_read_only=False, intent_changed=revised,
                              adapter_supports_resume=supported, allow_write_fresh_reuse=True),
                    ContinuationPlan(session, "new_clean", "blind_review", reason),
                )

    def test_unavailable_session_preserves_requested_write_workspace(self):
        for options in ({"adapter_supports_resume": False}, {"resume_sid": None}, {"resume_sid": "  "}):
            with self.subTest(options=options):
                self.assertEqual(
                    self.plan(is_read_only=False, **options),
                    ContinuationPlan("fresh", "reuse_verified", "resume_full_brief", "resume_unavailable"),
                )
        self.assertEqual(
            self.plan(is_read_only=False, session_mode="fresh", allow_write_fresh_reuse=True),
            ContinuationPlan("fresh", "new_clean", "fresh_full", "fresh_start"),
        )

    def test_default_resume_paths(self):
        resume = ContinuationPlan("resume", "new_clean", "resume_delta", "resume_delta")
        self.assertEqual(self.plan(previous_confidence="none"), resume)
        self.assertEqual(self.plan(previous_pressure_state="soft"), resume)
        for mode in ("off", "shadow"):
            self.cfg.mode = mode
            self.assertEqual(self.plan(intent_changed=True, intent_substantial=False), resume)
            self.assertEqual(
                self.plan(delta_fits=False),
                ContinuationPlan("resume", "new_clean", "resume_full_brief", "resume_full_brief"),
            )
        with self.assertRaises(FrozenInstanceError):
            resume.reason = "changed"


class HostAndLayerTests(unittest.TestCase):
    def test_host_bands(self):
        cfg = ContextBudgetConfig(mode="shadow")
        cfg.host.compact_ceiling_tokens = 100
        cfg.host.soft_ratio = 0.4
        cfg.host.high_ratio = 0.8
        for total, expected in [(-1, None), (0, None), (39, None), (40, "soft"), (79, "soft"), (80, "high")]:
            with self.subTest(total=total):
                self.assertEqual(evaluate_host_pressure_band(cfg, last_input_total=total), expected)
        cfg.mode = "off"
        self.assertIsNone(evaluate_host_pressure_band(cfg, last_input_total=100))
        cfg.mode = "enforce"
        cfg.host.compact_ceiling_tokens = 0
        self.assertIsNone(evaluate_host_pressure_band(cfg, last_input_total=100))

    def test_cold_import_does_not_load_runner(self):
        result = subprocess.run(
            [sys.executable, "-B", "-"],
            input=(
                "import sys\n"
                "sys.path.insert(0, 'src')\n"
                "import oh_bros.execution.context_budget\n"
                "sys.exit(int('oh_bros.runner' in sys.modules))\n"
            ),
            text=True, capture_output=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
