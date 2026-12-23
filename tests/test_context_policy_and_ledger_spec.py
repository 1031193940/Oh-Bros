import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError
from threading import Barrier
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from oh_bros.contracts import (
    AccessMode, ClaimedReport, ContextBudgetConfig, ContextMeasurement, ContextObservation,
    DecisionKind, ObservedReport, TaskBrief, TaskExecutionResult, TaskRole, TaskState,
    load_context_budget_config, load_context_budget_config_with_diagnostics, resolve_effective_context_policy,
)
from oh_bros.storage.sqlite_ledger import SCHEMA_VERSION, ConflictError, Ledger


def test_preferences_modes_and_missing_file(tmp_path):
    paths = SimpleNamespace(config_dir=tmp_path)
    assert load_context_budget_config_with_diagnostics(paths) == (ContextBudgetConfig(), None)
    (tmp_path / "preferences.yaml").write_text("""
context_budget:
  mode: off
  adapters: {sdk: {mode: off, models: {m: {mode: off}}}}
  agents: {a: {mode: off, models: {m: {mode: off, context_window_tokens: null}}}}
""", encoding="utf-8")
    cfg, diagnostic = load_context_budget_config_with_diagnostics(paths)
    assert diagnostic is None and load_context_budget_config(paths) == cfg
    for scope in (cfg.adapters["sdk"], cfg.agents["a"]):
        assert cfg.mode == scope.mode == scope.models["m"].mode == "off"
    assert "context_window_tokens" in cfg.agents["a"].models["m"].model_fields_set
    assert "context_window_tokens" not in cfg.adapters["sdk"].models["m"].model_fields_set


@pytest.mark.parametrize("section", [
    "[", "[]", "{mode: wrong}", "{agents: {a: {typo: 1}}}",
    "{adapters: {sdk: {models: {m: {window: 42}}}}}",
    "{agents: {a: {models: {m: {context_window_tokens: true}}}}}",
    "{agents: {a: {models: {m: {by_channel: {c: 0}}}}}}",
    "{rollout: {bad: []}}", "{rollout: {enforce: [{agent_id: ' '}]}}",
    "{rollout: {enforce: [{agent_id: a, extra: 1}]}}",
])
def test_invalid_preferences_have_diagnostics(tmp_path, section):
    paths = SimpleNamespace(config_dir=tmp_path)
    (tmp_path / "preferences.yaml").write_text(f"context_budget: {section}", encoding="utf-8")
    cfg, error = load_context_budget_config_with_diagnostics(paths)
    assert error and "preferences.yaml" in error
    assert cfg == load_context_budget_config(paths) == ContextBudgetConfig()


def test_overrides_and_policy_snapshot():
    cfg = ContextBudgetConfig.model_validate({
        "mode": "enforce",
        "adapters": {"sdk": {
            "mode": "shadow", "max_epochs_per_task": 4, "pressure_ratio": {"high": .78},
            "models": {"m": {"max_epochs_per_task": 5, "proxy_history_bytes": {"soft": 25}}},
        }},
        "agents": {"a": {
            "mode": "enforce", "max_epochs_per_task": 6, "allow_write_fresh_reuse": True,
            "models": {"m": {"pressure_ratio": {"high": .81}, "allow_write_fresh_reuse": False}},
        }},
    })
    assert resolve_effective_context_policy(cfg).threshold_scope == "global"
    adapter = resolve_effective_context_policy(cfg, adapter_kind="sdk")
    assert (adapter.max_epochs_per_task, adapter.pressure_ratio.high, adapter.effective_mode) == (4, .78, "shadow")
    model = resolve_effective_context_policy(cfg, adapter_kind="sdk", resolved_model="m")
    assert model.max_epochs_per_task == 5 and model.proxy_history_bytes.soft == 25
    params = dict(agent_id="a", adapter_kind="sdk", resolved_model="m", access="write")
    policy = resolve_effective_context_policy(cfg, **params)
    assert policy.effective_mode == "enforce" and policy.threshold_scope == "agent_model"
    assert policy.pressure_ratio.high == .81 and policy.proxy_history_bytes.soft == 25
    assert policy.max_epochs_per_task == 6 and not policy.allow_write_fresh_reuse
    assert len(policy.policy_sha256) == 64 and policy == resolve_effective_context_policy(cfg, **params)
    assert policy.policy_sha256 != resolve_effective_context_policy(cfg, **params, reported_window=7).policy_sha256
    with pytest.raises(FrozenInstanceError):
        policy.access = "read_only"
    derived = policy.to_budget_config(cfg)
    assert derived.mode == policy.effective_mode and derived.pressure_ratio == policy.pressure_ratio
    assert derived.worker.max_epochs_per_task == 6 and cfg.worker.max_epochs_per_task == 3
    derived.proxy_history_bytes.soft = 15
    assert policy.proxy_history_bytes.soft == 25


@pytest.mark.parametrize(("agent_model", "channel", "reported", "window", "source"), [
    ({}, None, None, 100, "configured"), ({}, "c", False, 200, "configured"),
    ({"context_window_tokens": 300}, "c", 0, 300, "configured"),
    ({"context_window_tokens": None}, "c", -1, None, "unknown"),
    ({"context_window_tokens": 300, "by_channel": {"c": None}}, "c", True, None, "unknown"),
    ({"context_window_tokens": None, "by_channel": {"c": 400}}, "c", 1.5, 400, "configured"),
    ({"by_channel": {"c": None}}, "c", 500, 500, "reported"),
])
def test_window_resolution(agent_model, channel, reported, window, source):
    cfg = ContextBudgetConfig.model_validate({
        "adapters": {"sdk": {"models": {"m": {"context_window_tokens": 100, "by_channel": {"c": 200}}}}},
        "agents": {"a": {"models": {"m": agent_model}}},
    })
    policy = resolve_effective_context_policy(cfg, agent_id="a", adapter_kind="sdk", resolved_model="m",
                                              provider_channel=channel, reported_window=reported)
    assert (policy.context_window_tokens, policy.window_source) == (window, source)


@pytest.mark.parametrize("model", [None, "", "auto", "default", "unlisted"])
def test_unresolved_model_never_infers_a_window(model):
    models = {key: {"context_window_tokens": 100, "max_epochs_per_task": 5} for key in ("", "auto", "default")}
    cfg = ContextBudgetConfig.model_validate({"agents": {"a": {"models": models}}})
    policy = resolve_effective_context_policy(cfg, agent_id="a", resolved_model=model)
    assert policy.window_source == "unknown" and policy.context_window_tokens is None
    assert policy.max_epochs_per_task == 3


def test_rollout_and_global_rollback():
    writer = dict(agent_id="a", model="m", access="write", provider_channel="c")
    rollout = {"enforce": [{"agent_id": "a"}, writer], "write_fresh_reuse": [writer]}

    def resolve(mode="enforce", rules=rollout, **changes):
        cfg = ContextBudgetConfig.model_validate({
            "mode": mode, "rollout": rules, "agents": {"a": {"mode": "enforce"}},
            "worker": {"allow_write_fresh_reuse": True},
        })
        params = dict(agent_id="a", resolved_model="m", access="write", provider_channel="c")
        policy = resolve_effective_context_policy(cfg, **(params | changes))
        return policy.effective_mode, policy.allow_write_fresh_reuse

    assert resolve("off") == ("off", False)
    assert resolve("shadow") == ("shadow", False)
    assert resolve(rules=None) == resolve() == ("enforce", True)
    assert resolve(rules={}) == resolve(rules={"enforce": []}) == ("shadow", False)
    assert resolve(rules={"enforce": [writer]}) == ("enforce", False)
    assert resolve(rules={"write_fresh_reuse": [writer]}) == ("shadow", False)
    assert resolve(access="read_only", resolved_model="other") == ("enforce", False)
    for key in ("agent_id", "resolved_model", "provider_channel"):
        assert resolve(**{key: "other"}) == ("shadow", False)


@pytest.mark.parametrize("local_mode", ["off", "shadow"])
def test_allowlist_does_not_promote_local_mode(local_mode):
    cfg = ContextBudgetConfig.model_validate({
        "mode": "enforce", "agents": {"a": {"mode": local_mode}},
        "rollout": {"enforce": [{"agent_id": "a"}]},
    })
    policy = resolve_effective_context_policy(cfg, agent_id="a", reported_window=512)
    assert policy.effective_mode == policy.to_budget_config(cfg).mode == local_mode
    assert policy.window_source == "reported" and policy.context_window_tokens == 512


def test_optional_measurement_round_trip():
    context = ContextObservation(peak_source="antigravity_step")
    for mode in ("python", "json"):
        assert "measurement" not in context.model_dump(mode=mode)
    assert "measurement" not in json.loads(context.model_dump_json())
    context.measurement = ContextMeasurement(adapter_kind="sdk", measurement_status="missing_window", report_bytes=32)
    assert context.model_dump()["measurement"] == context.measurement.model_dump()
    assert ContextObservation.model_validate_json(context.model_dump_json()) == context
    with pytest.raises(ValidationError):
        ContextMeasurement.model_validate({"measurement_status": "guessed"})


@pytest.fixture
def ledger(tmp_path):
    return Ledger(tmp_path / "ledger.db")


def test_v6_context_column_upgrade(ledger):
    ledger.record_telemetry(agent_id="a", family="f", role="explore", input_tokens=10)
    with ledger._tx(immediate=True) as conn:
        conn.execute("ALTER TABLE telemetry DROP COLUMN context_json")
    assert SCHEMA_VERSION == 7
    for _ in range(2):
        reopened = Ledger(ledger.db_path)
        row, = reopened.list_telemetry_summary()["recent"]
        assert row["context_json"] is None and row["input_tokens"] == 10
        with reopened._tx() as conn:
            assert conn.execute("SELECT value FROM schema_meta WHERE key='version'").fetchone()[0] == "7"


def prepare(ledger, agent_id):
    return ledger.prepare_task(
        run_id="run", request_id="request", project_root=".", agent_id=agent_id, family="family",
        model=None, effort=None, brief=TaskBrief(goal="inspect", role=TaskRole.EXPLORE, access=AccessMode.READ_ONLY),
    )[0]


def result(task, attempt, context):
    return TaskExecutionResult(
        run_id="run", task_id=task["task_id"], attempt=attempt, state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done"), observed=ObservedReport(
            agent_id=task["agent_id"], family="family", cwd=".", exit_code=0, duration_s=1, context=context,
        ),
    )


def test_worker_attempts_merge_latest_non_null_context(ledger):
    task = prepare(ledger, "worker")
    key = dict(task_id=task["task_id"], agent_id="worker", family="family", role="explore", run_id="run")
    for number in (1, 2):
        attempt, slot = ledger.claim_task_attempt(task_id=task["task_id"], account_key="a", pid=os.getpid())
        assert attempt == number
        ledger.record_telemetry(**key, attempt=attempt, context_json='{"epoch_id":0}', input_tokens=10)
        context = ContextObservation(epoch_id=attempt)
        assert ledger.commit_attempt_result(result=result(task, attempt, context), slot_id=slot)
        ledger.record_telemetry(**key, attempt=attempt, output_tokens=2)
        if number == 1:
            ledger.record_decision(run_id="run", task_id=task["task_id"], decision=DecisionKind.CONTINUE,
                                   expected_revision=ledger.get_task(task["task_id"])["revision"])
    rows = Ledger(ledger.db_path).list_telemetry_summary()["recent"]
    assert [(row["attempt"], json.loads(row["context_json"])["epoch_id"]) for row in rows] == [(2, 2), (1, 1)]
    assert all(row["input_tokens"] == 10 and row["output_tokens"] == 2 for row in rows)
    ledger.record_telemetry(**key, attempt=1, context_json='{"epoch_id":3}')
    ledger.record_telemetry(**key, attempt=1)
    assert ledger.list_telemetry_summary()["recent"][1]["context_json"] == '{"epoch_id":3}'


@pytest.mark.parametrize("automatic", [True, False])
def test_native_context_atomicity_and_replay(ledger, automatic):
    task = prepare(ledger, "native:research")
    context = ContextObservation(measurement=ContextMeasurement(dispatch_bytes=80))
    submission = result(task, 1, context if automatic else None)
    options = dict(lease_token=task["lease_token"], context_json=None if automatic else context.model_dump_json())
    with ledger._tx(immediate=True) as conn:
        conn.execute("CREATE TRIGGER stop BEFORE INSERT ON telemetry BEGIN SELECT RAISE(ABORT,'stop'); END")
    before = ledger.get_task(task["task_id"])
    with pytest.raises(sqlite3.IntegrityError, match="stop"):
        ledger.submit_native_result(submission, **options)
    assert ledger.get_task(task["task_id"]) == before and not ledger.list_telemetry_summary()["recent"]
    with ledger._tx(immediate=True) as conn:
        conn.execute("DROP TRIGGER stop")
    ledger.submit_native_result(submission, **options)
    assert ledger.submit_native_result(submission, **options)["idempotent_replay"]
    if not automatic:
        with pytest.raises(ConflictError, match="native_grant_payload_mismatch"):
            ledger.submit_native_result(submission, lease_token=task["lease_token"], context_json="{}")
    row, = ledger.list_telemetry_summary()["recent"]
    assert json.loads(row["context_json"]) == context.model_dump(mode="json")


def test_host_usage_race_preserves_first_run_and_same_run_merge(ledger):
    assert ledger.find_host_call_run_id("call") is None
    gate = Barrier(2, timeout=10)

    def charge(run_id):
        gate.wait()
        return ledger.record_host_usage_checked(run_id, "call", input_tokens=0)

    with ThreadPoolExecutor(2) as pool:
        results = dict(zip(("a", "b"), pool.map(charge, ("a", "b"))))
    owner = ledger.find_host_call_run_id("call")
    other, = set(results) - {owner}
    assert results[owner] == {"recorded": True, "duplicate_run_id": None, "conflict": False}
    assert results[other] == {"recorded": False, "duplicate_run_id": owner, "conflict": True}
    assert ledger.record_host_usage(owner, "call", input_tokens=20, output_tokens=3) is None
    ledger.record_host_usage(other, "call", input_tokens=40)
    row, = ledger.list_host_usage(owner)
    assert (row["input_tokens"], row["output_tokens"]) == (0, 3)
    assert not ledger.list_host_usage(other) and ledger.list_host_usage_cross_run_conflicts(owner) == 0


def test_legacy_duplicate_calls_are_counted_once_and_can_still_merge(ledger):
    with ledger._tx(immediate=True) as conn:
        conn.executemany("INSERT INTO host_usage(run_id,host_call_id,created_at) VALUES(?,'call','')",
                         [("first",), ("second",), ("third",)])
    assert ledger.find_host_call_run_id("call") == "first"
    assert ledger.list_host_usage_cross_run_conflicts("second") == 1
    status = ledger.record_host_usage_checked("second", "call", output_tokens=8)
    assert status["recorded"] and status["conflict"]
    assert ledger.list_host_usage("second")[0]["output_tokens"] == 8


def test_active_run_leases_by_owner_and_expiry(ledger):
    for run_id in ("a", "b"):
        ledger.ensure_run(run_id, ".")
    first = ledger.acquire_run_lease("a", owner_id="one", ttl_s=30)
    second = ledger.acquire_run_lease("b", owner_id="two", ttl_s=300)
    assert ledger.list_active_run_leases() == [first, second]
    assert ledger.list_active_run_leases(owner_id="one") == [first]
    assert ledger.list_active_run_leases(now_iso=first["expires_at"]) == [second]
    assert ledger.list_active_run_leases(now_iso=second["expires_at"]) == []
    assert ledger.get_run_lease("a") == first
