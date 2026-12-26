import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from oh_bros.contracts import (
    AdapterUsageSemantics, AttemptPhaseTimings, NormalizedEvent, PerfRolloutConfig, ProjectContract,
    UsageEvent, VerificationBinding, VerificationCheckResult, load_perf_rollout_config,
    load_perf_rollout_config_with_diagnostics,
)
from oh_bros.quality.blind_review import compute_contract_sha256
from oh_bros.storage.sqlite_ledger import SCHEMA_VERSION, ConflictError, Ledger


def test_binding_is_complete_typed_and_canonical():
    digests = ("spec_digest", "effective_spec_digest", "contract_sha256", "review_policy_digest",
               "diff_sha256", "tree_fingerprint", "frozen_dir_digest", "environment_digest")
    data = dict(run_id="run", state_id="git:" + "a"*40, intent_revision=0,
                **dict.fromkeys(digests, "b"*64), verification_version=2, verify_gen=1)
    assert tuple(VerificationBinding.model_fields) == tuple(data)
    proof = VerificationBinding(**dict(reversed(data.items())))
    encoded = json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
    assert proof.binding_sha256 == hashlib.sha256(encoded).hexdigest()
    with pytest.raises(ValidationError):
        proof.verify_gen = 2
    for key, value in data.items():
        with pytest.raises(ValidationError):
            VerificationBinding(**{k: v for k, v in data.items() if k != key})
        if key in digests:
            other, invalid = "c"*64, ["a"*63, "z"*64]
        elif isinstance(value, int):
            other, invalid = value + 1, [False, -1]
        else:
            other, invalid = ("new" if key == "run_id" else "git:" + "c"*40), [" ", "../invalid"]
        assert VerificationBinding(**{**data, key: other}).binding_sha256 != proof.binding_sha256
        for bad in invalid:
            with pytest.raises(ValidationError):
                VerificationBinding(**{**data, key: bad})
    manifest = "manifest-sha256:" + "a"*64 + ":tree-sha256:" + "b"*64
    assert VerificationBinding(**{**data, "state_id": manifest})
    for invalid in ("git:deadbeef", "unknown", manifest + ":links-sha256:" + "a"*64):
        with pytest.raises(ValidationError):
            _ = proof.model_copy(update={"state_id": invalid}).binding_sha256


def test_rollout_flags_are_independent(tmp_path):
    paths = SimpleNamespace(config_dir=tmp_path)
    path = tmp_path / "preferences.yaml"
    (tmp_path / ".oh-bros.yaml").write_text("version: 1\n", encoding="utf-8")
    sha = compute_contract_sha256(tmp_path)
    assert sha and "perf_rollout" not in ProjectContract.model_fields
    assert load_perf_rollout_config_with_diagnostics(paths) == (PerfRolloutConfig(), None)
    defaults = PerfRolloutConfig().model_dump()
    assert defaults == {
        "usage_v2": True,
        "async_integration": False,
        "resource_scheduler": False,
        "exact_check_sharing": True,
        "review_observation_reuse": False,
        "review_plan_v2": False,
        "selfcheck_receipts": False,
        "evidence_delivery": True,
        "context_epoch_enforce": True,
    }
    for key, default in defaults.items():
        toggled = not default
        path.write_text(f"perf_rollout:\n  {key}: {str(toggled).lower()}\n", encoding="utf-8")
        assert load_perf_rollout_config(paths).model_dump() == {**defaults, key: toggled}
        assert compute_contract_sha256(tmp_path) == sha
    for bad in ("[", "[]", "null", "{usage_v2: true, typo: true}", "{usage_v2: 1}", '{usage_v2: "true"}'):
        path.write_text("perf_rollout: " + bad, encoding="utf-8")
        cfg, error = load_perf_rollout_config_with_diagnostics(paths)
        assert cfg == PerfRolloutConfig() and "perf_rollout" in error


TABLES = {"usage_events", "usage_watermarks", "integration_jobs", "decision_idempotency",
          "pending_merge", "integration_observations", "feature_capabilities"}


def test_empty_legacy_rollback_and_reopen(tmp_path, monkeypatch):
    ledger = Ledger(tmp_path / "v7.db")
    assert SCHEMA_VERSION == 7
    assert NormalizedEvent("final").cache_write_tokens is None
    assert VerificationCheckResult(id="c", cmd="x", exit_code=0, passed=True).execution_id == ""
    assert ledger.ensure_run("r", str(tmp_path))["lifecycle_id"] == ""
    ledger.record_attempt_phases("r", "t", 1, AttemptPhaseTimings(total_s=9))
    with ledger._tx(immediate=True) as conn:
        for table in TABLES:
            assert not conn.execute(f"SELECT * FROM {table}").fetchall()
            conn.execute(f"DROP TABLE {table}")
        conn.execute("DROP INDEX idx_runs_lifecycle")
        conn.execute("ALTER TABLE runs DROP COLUMN lifecycle_id")
        conn.execute("ALTER TABLE attempt_phases DROP COLUMN replay_s")

    def fault(conn):
        assert conn.in_transaction
        conn.execute("SELECT lifecycle_id FROM runs INDEXED BY idx_runs_lifecycle")
        raise RuntimeError("injected")

    with monkeypatch.context() as patch:
        patch.setattr(Ledger, "_backfill_norm_project_roots", staticmethod(fault))
        with pytest.raises(RuntimeError, match="injected"):
            Ledger(ledger.db_path)
    with ledger._tx() as conn:
        assert TABLES.isdisjoint(row[0] for row in conn.execute("SELECT name FROM sqlite_master"))
        assert "lifecycle_id" not in ledger.get_run("r")
        assert "replay_s" not in ledger.get_attempt_phases("t")[0]
    for _ in range(2):
        ledger = Ledger(ledger.db_path)
        with ledger._tx() as conn:
            assert conn.execute("SELECT value FROM schema_meta WHERE key='version'").fetchone()[0] == "7"
            assert TABLES.issubset(row[0] for row in conn.execute("SELECT name FROM sqlite_master"))
        phase, = ledger.get_attempt_phases("t")
        assert phase["replay_s"] == 0 and phase["total_s"] == 9 and not ledger.list_usage_events()
    ledger.set_run_lifecycle_id("r", "life")
    assert ledger.get_run("r")["lifecycle_id"] == "life"
    with pytest.raises(ConflictError):
        ledger.set_run_lifecycle_id("r", "other")
    ledger.record_attempt_phases("r", "t", 1, {"replay_s": 3, "checks_s": 2, "integration_s": 4})
    phase, = ledger.get_attempt_phases("t")
    assert (phase["checks_s"], phase["replay_s"], phase["integration_s"]) == (2, 3, 4)


def event(n, **overrides):
    data = dict(lifecycle_id="life", phase_id="p", run_id="r", task_id="t", attempt=n, source="worker",
                adapter="codex", session_key="s", sequence=n, event_id=str(n), new_session=n == 1,
                counter_scope="session_cumulative", input_tokens=n*100, cached_input_tokens=n*80, output_tokens=n*40,
                semantics=AdapterUsageSemantics(input_includes_cache_read=True, input_includes_cache_write=True,
                                                output_includes_reasoning=True))
    return UsageEvent(**{**data, **overrides})


def test_resume_three_times_and_atomic_failure(tmp_path):
    ledger = Ledger(tmp_path / "usage.db")
    record = ledger.record_usage_event_with_watermark
    assert record(event(1))
    with ledger._tx(immediate=True) as conn:
        conn.execute("""CREATE TRIGGER fault BEFORE UPDATE ON usage_watermarks
                        BEGIN SELECT RAISE(ABORT, 'injected'); END""")
    with pytest.raises(sqlite3.IntegrityError, match="injected"):
        record(event(2))
    assert len(ledger.list_usage_events("r")) == 1
    key = ("worker", "codex", "s")
    assert ledger.get_usage_watermark(*key)["sequence"] == 1
    with ledger._tx(immediate=True) as conn:
        conn.execute("DROP TRIGGER fault")
    for n in (2, 3, 4):
        ledger = Ledger(ledger.db_path)
        record = ledger.record_usage_event_with_watermark
        assert not record(event(n-1, attempt=n))
        assert record(event(n)) and not record(event(n))
    rows = ledger.list_usage_events(lifecycle_id="life")
    assert [(r["total_tokens"], r["net_tokens"]) for r in rows] == [(140, 60)]*4
    assert json.loads(rows[-1]["raw_json"])["input_tokens"] == 400
    for bad in (event(5, cached_input_tokens=310), event(6, sequence=2), event(7, completeness="partial"),
                event(8, session_key="missing"), event(9, source="unknown"), event(10, input_tokens=None),
                event(11, semantics=None), event(12, counter_scope="partial_steps"), event(13, sequence=None)):
        assert record(bad)
        row = ledger.list_usage_events()[-1]
        assert row["isolation_reason"] and row["total_tokens"] is None
        assert ledger.get_usage_watermark(*key)["sequence"] == 4
    assert record(event(14)) and ledger.list_usage_events()[-1]["total_tokens"] == 10*140
    for other in (event(1, source="host"), event(1, counter_stream="other"), event(1, counter_epoch=1)):
        assert record(other) and ledger.list_usage_events()[-1]["total_tokens"] == 140


def test_concurrent_duplicates_and_corrupt_watermark(tmp_path):
    ledger = Ledger(tmp_path / "usage.db")
    with ThreadPoolExecutor(max_workers=4) as workers:
        assert sum(workers.map(ledger.record_usage_event_with_watermark, [event(1)]*4)) == 1
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE usage_watermarks SET raw_json='{}'")
    assert ledger.record_usage_event_with_watermark(event(2))
    first, isolated = ledger.list_usage_events()
    assert first["total_tokens"] == 140
    assert isolated["isolation_reason"] == "invalid_watermark" and isolated["net_tokens"] is None
    assert ledger.get_usage_watermark("worker", "codex", "s")["sequence"] == 1


@pytest.mark.parametrize("adapter,i,r,w,o,reasoning,total,net", [
    ("claude_code", 10, 30, 5, 7, None, 52, 22), ("antigravity", 19, 43, None, 9, 3, 71, 28),
])
def test_turn_deltas(tmp_path, adapter, i, r, w, o, reasoning, total, net):
    ledger = Ledger(tmp_path / "usage.db")
    semantics = AdapterUsageSemantics(input_includes_cache_read=False, input_includes_cache_write=w is None,
                                      output_includes_reasoning=True)
    turn = event(2, adapter=adapter, semantics=semantics, input_tokens=i, cached_input_tokens=r,
                 cache_write_tokens=w, output_tokens=o, reasoning_output_tokens=reasoning, counter_scope="turn_delta")
    assert ledger.record_usage_event_with_watermark(turn)
    assert not ledger.record_usage_event_with_watermark(turn)
    row, = ledger.list_usage_events()
    assert (row["total_tokens"], row["net_tokens"], row["cache_write_tokens"]) == (total, net, w)
