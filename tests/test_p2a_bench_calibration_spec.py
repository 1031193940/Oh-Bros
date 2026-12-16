"""Offline controls for context calibration and paired promotion."""

import json
import sqlite3
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

from oh_bros.bench import (
    CONTEXT_GOVERNANCE_ARMS,
    CONTEXT_GOVERNANCE_ARM_DESCRIPTIONS,
    calibrate_context_budget_thresholds,
    evaluate_context_governance_promotion,
    extract_context_governance_report,
    summarize_context_governance_ablation,
    summarize_paired_experiment,
)


class CalibrationTests(unittest.TestCase):
    def test_missing_ledger(self):
        path = Path(__file__).resolve().with_name("nonexistent-context-ledger.sqlite")
        self.assertEqual(calibrate_context_budget_thresholds(path), {
            "ok": True, "total_observations": 0, "adapters": {},
            "recommended_default_mode": "shadow", "note": "ledger_missing",
        })
        self.assertFalse(path.exists())

    def test_invalid_ledger_and_parameters(self):
        path = Path(__file__).resolve()
        report = calibrate_context_budget_thresholds(path)
        self.assertFalse(report["ok"])
        self.assertEqual(report["recommended_default_mode"], "shadow")
        for kwargs in ({"min_samples_per_adapter": 0}, {"shadow_cut_rate_warn": 1.01},
                       {"target_quantiles": True}, {"target_quantiles": float("nan")},
                       {"target_quantiles": (0, .5, .7, .9)}, {"target_quantiles": (.4, .8, .7, .9)}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                calibrate_context_budget_thresholds(path, **kwargs)
        for value in (True, False, float("nan"), float("inf"), float("-inf"), "1"):
            with self.subTest(rate=value), self.assertRaises(ValueError):
                calibrate_context_budget_thresholds(path, shadow_cut_rate_warn=value)
            with self.subTest(quantile=value), self.assertRaises(ValueError):
                calibrate_context_budget_thresholds(path, target_quantiles=(.4, .5, .7, value))

    def test_confidence_isolation_and_read_only_query(self):
        database = sqlite3.connect(":memory:")
        database.execute("CREATE TABLE tasks(agent_id TEXT, result_json TEXT)")
        database.executemany("INSERT INTO tasks VALUES ('bad', ?)", [
            (None,), ("{",), ("[]",), ("{}",), ('{"observed":{"context":[]}}',),
        ])

        def record(adapter, confidence, source, **fields):
            context = {"confidence": confidence, "peak_source": source, **fields}
            raw = json.dumps({"observed": {"context": context}})
            database.execute("INSERT INTO tasks VALUES (?, ?)", (adapter, raw))

        for index in range(10):
            record("shared", "reported_window", "claude_assistant", peak_ratio=0 if index < 6 else 1.2,
                   epoch_action="shadow_would_cut" if index < 4 else "none")
            record("shared", "proxy_bytes", "history_bytes", peak_ratio=.99, visible_history_bytes=index * 160,
                   epoch_action="shadow_would_cut" if index < 3 else "none")
            record("shared", "per_step_total", "dsh_step", peak_input_tokens=25, context_size=100)
        for source in ("codex_turn", "cursor_result", "history_bytes", "proxy_bytes", "none"):
            record("shared", "reported_window", source, peak_ratio=999, peak_input_tokens=99, context_size=100)
        for source in ("acp_context_used", "omp_message", "host_transcript"):
            record("second", "reported_window", source, peak_ratio=.8)
        record("second", "reported_window", "host_transcript", peak_ratio=float("inf"))
        record("second", "reported_window", "host_transcript", peak_ratio=-.1, peak_input_tokens=4, context_size=10)
        record("second", "reported_window", "host_transcript", peak_input_tokens=4, context_size=0)
        record("  ", "none", "none", peak_ratio=.5)

        path = Path("fixture/ledger #1?.sqlite")
        with (
            patch.object(Path, "is_file", return_value=True),
            patch.object(sqlite3, "connect", return_value=database) as connect,
        ):
            report = calibrate_context_budget_thresholds(path, min_samples_per_adapter=10)
        connect.assert_called_once_with(f"{path.resolve().as_uri()}?mode=ro", uri=True)
        self.assertTrue(report["ok"])
        self.assertEqual(report["recommended_default_mode"], "shadow")
        self.assertEqual(report["total_observations"], 34)
        adapters = report["adapters"]
        window = adapters["shared"]["reported_window"]
        self.assertEqual(window["sample_count"], 10)
        self.assertEqual(window["peak_ratio"], {"p50": 0, "p90": 1.2, "max": 1.2})
        self.assertTrue(window["ready"])
        self.assertEqual(window["reason"], "ok")
        self.assertEqual(window["shadow_would_cut_count"], 4)
        self.assertEqual(window["shadow_would_cut_rate"], .4)
        self.assertTrue(window["shadow_cut_rate_warning"])
        ratios = window["recommended_pressure_ratio"]
        self.assertEqual(ratios["recovery"], .05)
        self.assertAlmostEqual(ratios["soft"], .48)
        self.assertEqual(ratios["critical"], .98)
        self.assertEqual([ratios[key] for key in ("recovery", "soft", "high", "critical")], sorted(ratios.values()))
        self.assertEqual(adapters["shared"]["per_step_total"]["recommended_pressure_ratio"]["critical"], .25)
        proxy = adapters["shared"]["proxy_bytes"]
        self.assertFalse(proxy["shadow_cut_rate_warning"])
        self.assertNotIn("peak_ratio", proxy)
        self.assertNotIn("recommended_pressure_ratio", proxy)
        self.assertEqual(proxy["visible_history_bytes"]["p50"], 720)
        self.assertEqual(proxy["recommended_proxy_history_bytes"], {"soft": 1024, "high": 1080})
        small = adapters["second"]["reported_window"]
        self.assertEqual(small["sample_count"], 3)
        self.assertFalse(small["ready"])
        self.assertEqual(small["reason"], "insufficient_samples")
        self.assertNotIn("recommended_pressure_ratio", small)
        self.assertNotIn("peak_ratio", adapters["unknown"]["none"])


class PromotionTests(unittest.TestCase):
    def setUp(self):
        self.report = {
            "pair_count": 20, "strict_end_to_end_complete": True,
            "host_status_bytes_reduction": .70, "peak_input_tokens_p90_reduction": .25,
            "wall_time_overhead_ratio": .03, "security_gate_regressions": 0,
            "blocker_critical_leak_delta": 0,
            "pair_outcomes": [{"baseline_ok": True, "candidate_ok": True}] * 20,
        }

    def test_paired_summary_drives_promotion(self):
        pairs = []
        for index in range(20):
            unit = str(index)
            trial = {
                "attempts": [{"delivery_unit_id": unit, "agent_tokens": 5, "host_tokens": 1,
                              "access": "read_only", "report_state": "accepted"}],
                "wall_s": 10, "orchestration_s": 1, "wall_clock_s": 10, "host_status_bytes": 100,
                "peak_input_tokens": 100, "security_gate_regressions": 0, "blocker_critical_leaks": 1,
            }
            pairs.append({
                "pair_id": unit, "delivery_unit_id": unit, "kind": "report", "stratum": "cold",
                "baseline": trial, "candidate": dict(trial, host_status_bytes=30, blocker_critical_leaks=0,
                                                    peak_input_tokens=500 if index == 0 else 75),
            })
        summary = summarize_paired_experiment(pairs, bootstrap_samples=2)
        report = extract_context_governance_report(summary)
        self.assertEqual(report["pair_outcomes"], self.report["pair_outcomes"])
        self.assertEqual(report["peak_input_tokens_p90_reduction"], .25)
        self.assertEqual(report["blocker_critical_leak_delta"], -20)
        self.assertEqual(evaluate_context_governance_promotion(summary)["recommended_mode"], "enforce")
        first = summary["pairs"][0]
        first["kind"] = "code"
        first["baseline"]["unique_successes"] = 1
        first["candidate"]["unique_successes"] = 0
        self.assertEqual(evaluate_context_governance_promotion(summary)["recommended_mode"], "shadow")
        del pairs[0]["candidate"]["wall_clock_s"]
        incomplete = summarize_paired_experiment(pairs, bootstrap_samples=2)
        self.assertEqual(evaluate_context_governance_promotion(incomplete)["blocking_reasons"], [
            "wall_time_overhead_ratio",
        ])
        for pair in pairs:
            for name in ("baseline", "candidate"):
                pair[name] = {"attempts": pair[name]["attempts"]}
        offline = summarize_paired_experiment(pairs, bootstrap_samples=2)
        self.assertNotIn("host_status_bytes", offline["candidate"])
        self.assertEqual(evaluate_context_governance_promotion(offline)["recommended_mode"], "shadow")

    def test_passing_boundaries_and_nested_pairs(self):
        result = evaluate_context_governance_promotion(self.report)
        self.assertTrue(result["promote_to_enforce"])
        self.assertEqual(result["recommended_mode"], "enforce")
        self.assertEqual(result["success_rate_ci95_lower"], 0)
        self.assertEqual(result["blocking_reasons"], [])
        del self.report["pair_count"], self.report["pair_outcomes"]
        self.report["pairs"] = [{"baseline": {"succeeded": False}, "candidate": {"succeeded": True}}] * 20
        result = evaluate_context_governance_promotion(self.report)
        self.assertEqual(result["pair_count"], 20)
        self.assertEqual(result["success_rate_delta"], 1)
        self.assertTrue(result["promote_to_enforce"])
        self.report["pairs"][0] = {"baseline": {}, "candidate": {"succeeded": True}}
        self.assertEqual(evaluate_context_governance_promotion(self.report)["recommended_mode"], "shadow")

    def test_each_gate_fails_closed(self):
        for key, invalid in {
            "pair_count": [20.0, True],
            "strict_end_to_end_complete": [False, 1],
            "host_status_bytes_reduction": [.6999, float("nan"), True, "0.75"],
            "peak_input_tokens_p90_reduction": [.249, float("inf")],
            "wall_time_overhead_ratio": [.031, -float("inf")],
            "security_gate_regressions": [1, False, 0.0],
            "blocker_critical_leak_delta": [1, False, -1.0],
            "pair_outcomes": [[(True, True)] * 19, [(1, True)] * 20, [(True, 1)] * 20],
        }.items():
            missing = self.report.copy()
            del missing[key]
            cases = [missing] + [{**self.report, key: value} for value in [None, *invalid]]
            for case in cases:
                with self.subTest(key=key, value=case.get(key)):
                    result = evaluate_context_governance_promotion(case, bootstrap_samples=100)
                    self.assertEqual(result["recommended_mode"], "shadow")
                    self.assertFalse(result["promote_to_enforce"])
                    self.assertIn("min_pairs" if key == "pair_count" else key, result["blocking_reasons"])
        self.report.update(pair_count=19, pair_outcomes=[(True, True)] * 19)
        self.assertEqual(evaluate_context_governance_promotion(self.report)["blocking_reasons"], ["min_pairs"])
        with self.assertRaises(ValueError):
            evaluate_context_governance_promotion(self.report, arm="F")

    def test_bootstrap_rejects_uncertain_tie(self):
        self.report["pair_outcomes"] = [(True, True)] * 18 + [(False, True), (True, False)]
        result = evaluate_context_governance_promotion(self.report, seed=17)
        self.assertEqual(result, evaluate_context_governance_promotion(self.report, seed=17))
        self.assertEqual(result["success_rate_delta"], 0)
        self.assertLess(result["success_rate_ci95_lower"], -.02)
        self.assertEqual(result["blocking_reasons"], ["success_rate_ci95_lower"])
        self.assertEqual(result["recommended_mode"], "shadow")

    def test_paired_bound_at_non_inferiority_margin(self):
        self.report.update(pair_count=150, pair_outcomes=[(True, True)] * 149 + [(True, False)])
        result = evaluate_context_governance_promotion(self.report)
        self.assertEqual(result["success_rate_ci95_lower"], -.02)
        self.assertTrue(result["promote_to_enforce"])
        self.report.update(security_gate_regressions=1, blocker_critical_leak_delta=1)
        failed = evaluate_context_governance_promotion(self.report, max_success_rate_drop=.019)
        self.assertEqual(set(failed["blocking_reasons"]), {
            "security_gate_regressions", "blocker_critical_leak_delta", "success_rate_ci95_lower",
        })

    def test_ablation_requires_baseline_and_passing_target(self):
        self.assertEqual(CONTEXT_GOVERNANCE_ARMS, tuple("ABCDE"))
        self.assertEqual(set(CONTEXT_GOVERNANCE_ARM_DESCRIPTIONS), set("ABCDE"))
        reports = {"A": {}, "B": {}, "C": {}, "D": self.report, "E": self.report}
        result = summarize_context_governance_ablation(reports)
        self.assertEqual(set(result["arms"]), set("BCDE"))
        self.assertTrue(result["baseline_present"])
        self.assertEqual(result["overall_recommended_mode"], "enforce")
        for incomplete in ({"E": self.report}, {"A": {}, "D": self.report}, {**reports, "E": {}}):
            self.assertEqual(summarize_context_governance_ablation(incomplete)["overall_recommended_mode"], "shadow")
        result = summarize_context_governance_ablation(reports, target_arm="D", min_pairs=21)
        self.assertEqual(result["overall_recommended_mode"], "shadow")

    def test_bench_cold_start(self):
        subprocess.run([sys.executable, "-B", "-"], check=True, text=True,
                       cwd=str(Path(__file__).resolve().parents[1]), input="""
import sys
sys.path.insert(0, "src")
import oh_bros.bench
for name in ("cli", "hooks_cmd", "mcp_server", "ui.live_state"):
    assert f"oh_bros.{name}" not in sys.modules, name
""")
