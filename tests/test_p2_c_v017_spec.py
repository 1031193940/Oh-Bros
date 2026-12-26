"""Synthetic meter and ledger fixtures exercise decisions only. They are not performance evidence."""

import json
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from oh_bros import audit, bench
from oh_bros.contracts import PerfRolloutConfig
from oh_bros.storage.sqlite_ledger import SCHEMA_SQL

README = Path("README.md").read_text(encoding="utf-8")


@pytest.fixture
def experiment():
    db = sqlite3.connect(":memory:")
    db.executescript(SCHEMA_SQL)
    pairs = []
    for i in range(3):
        pair = {}
        for j, name in enumerate(("baseline", "candidate")):
            scale = 2 - j
            lid = f"{name}-{i}"
            runs = [f"{lid}-{n}" for n in range(9)]
            pair[name] = dict(
                lifecycle_id=lid, provenance="measured", run_ids=runs, started_at=(2*i + (j ^ (i % 2))) * 100_000,
                tasks=["write", "review"], inputs="v1", hardware="machine", dependencies="lock", family="a",
                model="m", budget="fixed", cache_state="cold", human_boundaries="approval",
                business_outputs=["report", "fix"], failures=["retry"], cancellations=["abandoned"],
                reopens=["review"], deliveries=["one", "two"], ac_coverage={"A": 2, "B": 1}, delivery_gate_passed=True,
                W=632 * scale, foreground_minutes=630 * scale, background_minutes=2 * scale,
                T=210_000_000 * scale, N=9_090_000 * scale, event_counts={"host": 5, "worker": 5},
            )
            for n in range(10):
                # The last event shares a run but has a distinct provider identity.
                db.execute("""INSERT INTO usage_events (
                    lifecycle_id, phase_id, run_id, source, adapter, session_key, counter_epoch, counter_stream,
                    event_id, counter_scope, completeness, raw_json, created_at, input_tokens, cached_input_tokens,
                    output_tokens, total_tokens, net_tokens)
                    VALUES (?, 'P05', ?, ?, 'codex', ?, 0, 'usage', ?, 'turn_delta', 'complete', '{}', '', ?, ?, ?, ?, ?)""",
                    (lid, runs[n % 9], "host" if n < 5 else "worker", lid, str(n), 20_900_000 * scale,
                     20_091_000 * scale, 100_000 * scale, 21_000_000 * scale, 909_000 * scale))
        pairs.append(pair)
    yield db, pairs
    db.close()


def test_exact_thresholds_and_raw_pairs(experiment):
    db, pairs = experiment
    report = bench.run_benchmark_lifecycle_suite(ledger=db, pairs=pairs)
    assert report["certified"] and report["status"] == "certified" and report["ok"]
    assert [p["order"][0] for p in report["pairs"]] == ["baseline", "candidate", "baseline"]
    for pair in report["pairs"]:
        assert pair["savings"] == dict(W=632, T=210_000_000, N=9_090_000)
        assert pair["net_reduction"] == dict(W=0.5, T=0.5, N=0.5)
        for name, scale in (("baseline", 2), ("candidate", 1)):
            arm = pair[name]
            assert arm["deduplicated_event_count"] == 10
            assert arm["host"] == arm["worker"] == dict(
                U=4_045_000 * scale, R=100_455_000 * scale, O=500_000 * scale, event_count=5)
            assert arm["unattributed_residual"] == dict(W=0, T=0, N=0)


@pytest.mark.parametrize("gate", ["W", "T", "N"])
@pytest.mark.parametrize("absolute", [True, False])
def test_independent_gates_even_on_last_pair(experiment, gate, absolute):
    db, pairs = experiment
    for name, delta in (("baseline", 2), ("candidate", 1)) if absolute else (("baseline", -1),):
        arm = pairs[-1][name]
        arm[gate] += delta
        if gate == "W":
            arm["foreground_minutes"] += delta
        else:
            total = "total_tokens" if gate == "T" else "net_tokens"
            db.execute(f"""UPDATE usage_events SET {total}={total}+?, cached_input_tokens=cached_input_tokens+?,
                        input_tokens=input_tokens+? WHERE lifecycle_id=? AND event_id='0'""",
                       (delta, delta if gate == "T" else -delta, delta if gate == "T" else 0, arm["lifecycle_id"]))
    report = audit._evaluate_lifecycle_pairs(db, pairs)
    assert report["pairs"][-1]["errors"] == [f"{gate} gate"]
    assert not report["certified"] and report["status"] == "failed"


@pytest.mark.parametrize("field,value", [
    ("tasks", ["write"]), ("inputs", "v2"), ("dependencies", "v2"), ("hardware", "other"), ("model", "other"),
    ("family", "b"), ("cache_state", "hot"), ("budget", "larger"), ("human_boundaries", "none"),
    ("business_outputs", ["fix"]), ("deliveries", ["one"]), ("failures", []), ("cancellations", []), ("reopens", []),
    ("background_minutes", 0), ("event_counts", {"host": 4, "worker": 5}), ("ac_coverage", {"A": 1, "B": 2}),
    ("ac_coverage", {"A": 3}), ("delivery_gate_passed", False), ("run_ids", ["only"]), ("T", True),
    ("W", float("nan")), ("provenance", "offline"), ("N", 1), ("lifecycle_id", "candidate-0"),
])
def test_ineligible_samples(experiment, field, value):
    db, pairs = experiment
    pairs[1]["candidate"][field] = value
    result = audit._evaluate_lifecycle_pairs(db, pairs)
    assert not result["certified"] and result["status"] in {"failed", "unverified"}


def test_missing_and_non_alternating(experiment):
    db, pairs = experiment
    assert audit._evaluate_lifecycle_pairs(db, pairs[:2])["status"] == "unverified"
    a, b = pairs[1].values()
    a["started_at"], b["started_at"] = b["started_at"], a["started_at"]
    assert "non-alternating order" in audit._evaluate_lifecycle_pairs(db, pairs)["pairs"][1]["errors"]
    del b["human_boundaries"]
    assert audit._evaluate_lifecycle_pairs(db, pairs)["status"] == "unverified"


def test_no_ledger_or_leaked_run_usage(experiment):
    db, pairs = experiment
    assert not audit._evaluate_lifecycle_pairs(None, pairs)["certified"]
    db.execute("""INSERT INTO usage_events (
        lifecycle_id, phase_id, run_id, source, adapter, session_key, counter_epoch, counter_stream,
        event_id, counter_scope, completeness, raw_json, created_at)
        VALUES ('other', 'P05', 'candidate-2-0', 'host', 'codex', 'extra', 0, 'usage',
                'lost', 'turn_delta', 'partial', '{}', '')""")
    report = audit._evaluate_lifecycle_pairs(db, pairs)
    assert not report["certified"]
    assert "usage split across lifecycles" in report["pairs"][-1]["candidate"]["errors"]


@pytest.mark.parametrize("change", ["input_tokens=NULL", "counter_scope='unknown'", "completeness='partial'",
                                     "isolation_reason='leak'", "net_tokens=0", "cached_input_tokens=0"])
def test_incomplete_or_inconsistent_usage(experiment, change):
    db, pairs = experiment
    db.execute(f"UPDATE usage_events SET {change} WHERE id=1")
    assert not audit._evaluate_lifecycle_pairs(db, pairs)["certified"]


@pytest.mark.parametrize("clean", [True, False])
def test_controls_are_mandatory(experiment, monkeypatch, clean):
    db, pairs = experiment
    faults = {str(i): i != 0 or not clean for i in range(6)}
    monkeypatch.setattr(bench, "_lifecycle_faults", lambda root: (faults, clean))
    result = bench.run_benchmark_lifecycle_suite(ledger=db, pairs=pairs)
    assert result["status"] == "failed" and not result["certified"] and not result["ok"]


def test_light_parser_and_offline_suite():
    script = """
import sys
from oh_bros.cli import build_parser, main
args = ['bench', '--suite', 'benchmark_lifecycle', '--json']
assert build_parser().parse_args(args).suite == 'benchmark_lifecycle'
assert not {'oh_bros.bench', 'oh_bros.mcp_server'} & sys.modules.keys()
raise SystemExit(main(args))
"""
    run = subprocess.run([sys.executable, "-c", script], check=True, capture_output=True, text=True, timeout=90)
    section = json.loads(run.stdout)["suites"]["benchmark_lifecycle"]
    assert section["ok"] and section["clean_control"] and section["intercepted"] == 6
    assert section["faults"] == dict.fromkeys(("omitted_p0_p1", "cross_shard_lock_order", "skipped_red_case",
                                               "overlay_tamper", "stale_proof", "concurrent_reopen"), True)
    assert not section["certified"] and section["status"] == "unverified"


def test_readme_rollout_compatibility():
    for anchor in ("Schema v7", "additive", "no Schema v8 bump", 'integration_mode="sync"', "preferences.yaml",
                   "PerfRolloutConfig", "independent of `contract_sha256`", "VerificationConfig.shareable_pytest_subsets",
                   "bound to `contract_sha256`", "drain active jobs", "pending reservations and proofs", "rollback"):
        assert anchor in README
    defaults = PerfRolloutConfig().model_dump()
    assert len(defaults) == 9
    for name, default in defaults.items():
        assert f"  {name}: {str(default).lower()}" in README
