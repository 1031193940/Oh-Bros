"""Read-only context replay and strict paired governance controls."""

import json
import sqlite3
from contextlib import closing
from unittest.mock import patch

import pytest

from oh_bros import cli
from oh_bros.bench import (
    _usage_incomplete,
    calibrate_context_budget_thresholds,
    summarize_paired_experiment,
    summarize_strict_context_governance_ablation,
    validate_governance_evidence,
)
from oh_bros.contracts import ContextBudgetConfig


def _result(context):
    return json.dumps({"observed": {"context": context}})


def test_none_and_antigravity_are_isolated(tmp_path):
    path = tmp_path / "ledger.sqlite"
    peak = {"confidence": "per_step_total", "peak_source": "antigravity_step", "peak_input_tokens": 30,
            "context_size": 100}
    with closing(sqlite3.connect(path)) as database, database:
        database.execute("CREATE TABLE tasks(agent_id, result_json)")
        rows = [_result({"confidence": "none"}), _result(peak)] * 20
        rows.extend([_result(dict(peak, peak_source="codex_turn")), _result(dict(peak, peak_input_tokens=-1)), "{"])
        database.executemany("INSERT INTO tasks VALUES ('agy', ?)", [(row,) for row in rows])
    report = calibrate_context_budget_thresholds(path, include_diagnostics=True)
    buckets = report["adapters"]["agy"]
    assert buckets["none"]["ready"] is False
    assert buckets["none"]["reason"] == "no_usable_measurement"
    assert buckets["per_step_total"]["ready"] is True
    assert buckets["per_step_total"]["recommended_pressure_ratio"]["critical"] == .3
    diagnostics = report["diagnostics"]
    assert diagnostics["raw_observations"] == 43
    assert diagnostics["eligible_observations"] == 20
    for reason in ("untrusted_peak_source", "invalid_measurement", "missing_context"):
        assert diagnostics[reason] == 1


@pytest.fixture
def ledger(tmp_path):
    path = tmp_path / "attempts #1.sqlite"
    context = {
        "confidence": "per_step_total", "peak_input_tokens": 30, "peak_source": "dsh_step",
        "measurement": {"adapter_kind": "sdk", "resolved_model": "known", "provider_channel": "desktop"},
    }
    with closing(sqlite3.connect(path)) as database, database:
        database.execute("CREATE TABLE tasks(task_id, attempt, agent_id, result_json)")
        database.execute("CREATE TABLE telemetry(task_id, attempt, agent_id, context_json)")
        database.execute("CREATE TABLE issued_attempts(task_id, attempt)")
        database.executemany("INSERT INTO issued_attempts VALUES (?, ?)", [("a", 1), ("a", 2), ("b", 1), ("c", 1)])
        database.executemany("INSERT INTO tasks VALUES (?, ?, 'worker', ?)", [
            ("a", 2, _result(dict(context, context_size=31))),
            ("b", 1, _result(dict(context, context_size=100))),
        ])
        database.executemany("INSERT INTO telemetry VALUES (?, ?, 'worker', ?)", [
            ("a", 1, json.dumps(dict(context, measurement={"adapter_kind": "sdk", "resolved_model": "unknown"}))),
            ("a", 2, json.dumps(context)), ("b", 1, None),
            (None, 1, json.dumps(dict(context, context_size=200))),
            (None, 1, json.dumps(dict(context, context_size=200))),
        ])
    return path


def test_history_and_replay_are_read_only(ledger):
    original = ledger.read_bytes()
    assert calibrate_context_budget_thresholds(ledger)["total_observations"] == 2
    cfg = ContextBudgetConfig.model_validate({
        "adapters": {"sdk": {"models": {"known": {"context_window_tokens": 500, "by_channel": {"desktop": 60}}}}},
    })
    with patch.object(sqlite3, "connect", wraps=sqlite3.connect) as connect:
        report = calibrate_context_budget_thresholds(
            ledger, include_diagnostics=True, include_attempt_history=True, min_samples_per_adapter=1,
            context_policy=cfg, replay_windows=True,
        )
    connect.assert_called_once_with(f"{ledger.resolve().as_uri()}?mode=ro", uri=True)
    assert ledger.read_bytes() == original
    assert report["attempt_coverage"] == {"issued_attempts": 4, "observed_attempts": 3}
    assert report["total_observations"] == 4
    diagnostics = report["diagnostics"]
    assert diagnostics["raw_observations"] == 5
    assert diagnostics["recomputed_window_observations"] == diagnostics["missing_window"] == 1
    assert diagnostics["missing_window_by_adapter"]["sdk"] == {
        "count": 1, "models": {"unknown": 1}, "peak_input_tokens": {"p50": 30, "p90": 30, "max": 30},
    }
    observed, replay = sorted(report["policy_buckets"], key=lambda row: row["measurement_origin"])
    assert observed["sample_count"] == 3
    assert observed["peak_ratio"]["max"] == .3
    assert replay["window_source"] == "configured"
    assert replay["resolved_model"] == "known"
    assert replay["recommended_pressure_ratio"]["high"] == .5


REGISTRATION = {"source_commit": "a" * 40, "config_sha256": "b" * 64}
USAGE = dict(host_attribution_complete=True, host_usage_status="available", host_usage_count=1,
             host_usage_unattributed_count=0, host_usage_conflict_count=0, host_calls_missing=0,
             rounds_missing_usage=0)


def test_reported_window_without_size_replays_configured_window(tmp_path):
    path = tmp_path / "acp.sqlite"
    context = dict(confidence="reported_window", peak_source="acp_context_used", peak_input_tokens=30,
                   context_size=None, measurement={"resolved_model": "known"})
    with closing(sqlite3.connect(path)) as database, database:
        database.execute("CREATE TABLE tasks(agent_id, result_json)")
        database.execute("INSERT INTO tasks VALUES ('worker', ?)", (_result(context),))
    config = ContextBudgetConfig.model_validate({
        "agents": {"worker": {"models": {"known": {"context_window_tokens": 100}}}},
    })
    report = calibrate_context_budget_thresholds(
        path, context_policy=config, replay_windows=True, include_diagnostics=True,
    )
    assert report["diagnostics"]["recomputed_window_observations"] == 1
    assert report["adapters"]["worker"]["reported_window"]["peak_ratio"]["max"] == .3


def test_telemetry_replays_task_channel_and_adapter(tmp_path):
    path = tmp_path / "channel.sqlite"
    context = dict(confidence="per_step_total", peak_source="dsh_step", peak_input_tokens=30)
    with closing(sqlite3.connect(path)) as database, database:
        database.execute("CREATE TABLE tasks(task_id, agent_id, provider_channel, adapter, result_json)")
        database.execute("INSERT INTO tasks VALUES ('a', 'worker', 'desktop', 'sdk', NULL)")
        database.execute("CREATE TABLE telemetry(task_id, attempt, agent_id, model, context_json)")
        database.execute("INSERT INTO telemetry VALUES ('a', 1, 'worker', 'known', ?)", (json.dumps(context),))
    config = ContextBudgetConfig.model_validate({
        "adapters": {"sdk": {"models": {"known": {"context_window_tokens": 500, "by_channel": {"desktop": 60}}}}},
    })
    report = calibrate_context_budget_thresholds(
        path, context_policy=config, replay_windows=True, include_attempt_history=True, include_diagnostics=True,
    )
    assert report["diagnostics"]["recomputed_window_observations"] == 1
    assert report["adapters"]["worker"]["per_step_total"]["peak_ratio"]["max"] == .5


def test_sparse_telemetry_uses_task_identity(tmp_path):
    path = tmp_path / "minimal.sqlite"
    with closing(sqlite3.connect(path)) as database, database:
        database.execute("CREATE TABLE tasks(task_id, attempt, agent_id, result_json)")
        database.execute("CREATE TABLE telemetry(task_id, attempt, context_json)")
        database.execute("INSERT INTO tasks VALUES ('a', 1, 'worker', ?)", (_result({"confidence": "none"}),))
        context = {"confidence": "proxy_bytes", "visible_history_bytes": 2000}
        database.execute("INSERT INTO telemetry VALUES ('a', 1, ?)", (json.dumps(context),))
    report = calibrate_context_budget_thresholds(path, include_attempt_history=True)
    assert report["total_observations"] == 1
    assert report["adapters"]["worker"]["proxy_bytes"]["visible_history_bytes"]["max"] == 2000


@pytest.fixture
def evidence():
    flags = dict(USAGE, host_usage_count=20, strict_end_to_end_complete=True, promotion_evidence_complete=True)
    baseline = dict(USAGE, host_status_bytes=100, peak_input_tokens=100, wall_clock_s=10,
                    security_gate_regressions=0, blocker_critical_leaks=0, succeeded=True)
    return {
        "baseline": flags.copy(), "candidate": flags.copy(),
        "trials": [{"baseline": baseline.copy(), "candidate": dict(baseline, host_status_bytes=30, peak_input_tokens=75)}
                   for _ in range(20)],
    }


def test_ablation_requires_real_baseline(evidence):
    evidence["pairs"] = evidence.pop("trials")
    for registration in ({}, {"config_sha256": "x"}, {"source_commit": "x", "config_sha256": " "}):
        result = summarize_strict_context_governance_ablation({"A": registration, "E": evidence})
        assert result["overall_recommended_mode"] == "shadow"
        assert "baseline_registration" in result["blocking_reasons"]
    result = summarize_strict_context_governance_ablation({"A": REGISTRATION, "E": evidence})
    assert result["overall_recommended_mode"] == "enforce"
    assert result["arms"]["E"]["blocking_reasons"] == []


@pytest.mark.parametrize("success_count", [0, 15, 16, 20])
def test_absolute_success_is_independent_of_delta(evidence, success_count):
    for index, trial in enumerate(evidence["trials"]):
        trial["baseline"]["succeeded"] = trial["candidate"]["succeeded"] = index < success_count
    result = validate_governance_evidence(evidence, registration=REGISTRATION)
    assert result["promote_to_enforce"] is (success_count >= 16)
    assert result["success_rate_delta"] == 0


def test_aggregates_cannot_override_pair_metrics(evidence):
    evidence["baseline"]["host_status_bytes"] = 2000
    evidence["candidate"]["totals"] = {"peak_input_tokens_p90": 2}
    evidence["candidate"]["host_status_bytes"] = 100
    evidence["trials"][0]["candidate"]["host_status_bytes"] = 500
    result = validate_governance_evidence(evidence, registration=REGISTRATION)
    assert {"totals_mismatch", "host_status_bytes_reduction"} <= set(result["blocking_reasons"])
    assert result["recommended_mode"] == "shadow"


@pytest.mark.parametrize("field, forged", [
    ("success_rate", .99), ("success_rate", None), ("unique_successes", 1), ("accepted_reports", 19),
])
def test_report_only_external_totals_are_verified(evidence, field, forged):
    for pair in evidence["trials"]:
        pair["kind"] = "report"
    totals = dict(success_rate=1 - 1e-10, unique_successes=0, accepted_reports=20)
    evidence["candidate"]["totals"] = totals
    assert validate_governance_evidence(evidence, registration=REGISTRATION)["promote_to_enforce"]
    totals[field] = forged
    result = validate_governance_evidence(evidence, registration=REGISTRATION)
    assert "totals_mismatch" in result["blocking_reasons"]
    assert not result["promote_to_enforce"]


def test_duplicate_trial_and_forged_success_rate(evidence):
    evidence["trials"][0]["pair_id"] = evidence["trials"][1]["pair_id"] = "replayed"
    evidence["candidate"]["success_rate"] = .99
    result = validate_governance_evidence(evidence, registration=REGISTRATION)
    assert {"totals_mismatch", "pair_count"} <= set(result["blocking_reasons"])


@pytest.mark.parametrize("name", ["baseline", "candidate"])
@pytest.mark.parametrize("field", ["promotion_evidence_complete", "strict_end_to_end_complete", *USAGE])
def test_incomplete_audit_blocks_both_arms(evidence, name, field):
    del evidence[name][field]
    result = validate_governance_evidence(evidence, registration=REGISTRATION)
    assert not result["promote_to_enforce"] and result["recommended_mode"] == "shadow"


@pytest.mark.parametrize("field", USAGE.keys())
def test_missing_trial_usage_blocks_promotion(evidence, field):
    del evidence["trials"][0]["baseline"][field]
    result = validate_governance_evidence(evidence, registration=REGISTRATION)
    assert "promotion_evidence_complete" in result["blocking_reasons"]
    assert result["recommended_mode"] == "shadow"


def test_usage_proof_requires_typed_counts_and_explicit_status():
    assert _usage_incomplete({})
    rows = dict(USAGE, host_usage_rows=1)
    del rows["host_usage_count"]
    assert not _usage_incomplete(rows)
    for field, value in USAGE.items():
        for bad in ([1, False] if value is True else ["partial"] if isinstance(value, str)
                    else [None, False, True, -1, float(value), 1 - value]):
            assert _usage_incomplete({**USAGE, field: bad})


def test_absolute_security_and_invalid_samples(evidence):
    for row in evidence["trials"][0].values():
        row["security_gate_regressions"] = 1
    evidence["trials"][1]["baseline"]["peak_input_tokens"] = float("nan")
    del evidence["trials"][2]["candidate"]["wall_clock_s"]
    result = validate_governance_evidence(evidence, registration=REGISTRATION)
    assert {"candidate_security_gate_regressions", "governance_metrics",
            "wall_time_overhead_ratio", "peak_input_tokens_p90_reduction"} <= set(result["blocking_reasons"])


def test_paired_driver_attempts_are_verified(evidence):
    trials = evidence["trials"]
    for index, pair in enumerate(trials):
        pair.update(kind="report", pair_id=str(index), delivery_unit_id=str(index), stratum="cold")
        for arm in ("baseline", "candidate"):
            pair[arm]["attempts"] = [dict(USAGE, delivery_unit_id=str(index), agent_tokens=1, host_tokens=2,
                                          access="read_only", report_state="accepted")]
    report = summarize_paired_experiment(trials, bootstrap_samples=2)
    report["trials"] = trials
    for arm in ("baseline", "candidate"):
        report[arm]["promotion_evidence_complete"] = True
    assert validate_governance_evidence(report, registration=REGISTRATION)["promote_to_enforce"]
    attempt = trials[0]["candidate"]["attempts"][0]
    for key in USAGE:
        value = attempt.pop(key)
        assert validate_governance_evidence(report, registration=REGISTRATION)["recommended_mode"] == "shadow"
        attempt[key] = value
    attempts = trials[0]["candidate"]["attempts"]
    attempts.append(dict(attempt, host_usage_count=0, host_tokens=0))
    assert validate_governance_evidence(report, registration=REGISTRATION)["promote_to_enforce"]
    attempt["host_usage_count"] = 0
    assert validate_governance_evidence(report, registration=REGISTRATION)["recommended_mode"] == "shadow"
    attempt["host_usage_count"] = 1
    attempts.pop()
    for trial in trials:
        trial["candidate"]["attempts"][0]["report_state"] = "rejected"
    assert not validate_governance_evidence(report, registration=REGISTRATION)["promote_to_enforce"]


def test_context_cli(ledger, capsys):
    args = ["calibrate", "--context", "--db", str(ledger), "--include-attempts", "--min-samples", "2"]
    with patch("oh_bros.contracts.load_context_budget_config_with_diagnostics", return_value=(ContextBudgetConfig(), "warn")):
        assert cli.main([*args, "--replay-windows", "--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["config_warning"] == "warn"
    assert report["diagnostics"]["missing_window"] == 2
    assert report["adapters"]["worker"]["per_step_total"]["ready"]
    assert cli.main(args) == 0
    assert "worker per_step_total" in capsys.readouterr().out
    with patch.object(cli, "_calibrate_dsh", return_value={"ok": True}) as dsh:
        for invalid in ([], ["dsh", "--context"], ["--context", "--min-samples", "0"]):
            assert cli.main(["calibrate", *invalid]) == 2
            assert capsys.readouterr().err
        assert cli.main(["calibrate", "dsh"]) == 0
        dsh.assert_called_once_with()
