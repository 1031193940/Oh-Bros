"""Offline regression tests for Crucible discovery, attribution and execution."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
import time
from contextlib import closing
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest
from test_bros_crucible_skill_spec import (
    _ARENA_GROUP, _commit, _decide, _install_arena_codex, _make_agent, _pin_candidates, _prep,
    _run_pinned_judge, _setup_env, _v4_ok, _verify_revealed_pins,
)
from test_output_contract_spec import BACKSTAGE
from test_recovery_projection_spec import _convergence, _gate, _raw_rounds, _review_row

from oh_bros import check_rules, hooks_cmd, mcp_server, runner, task_ops
from oh_bros.adapters.base import InvocationSpec
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.adapters.generic_cli import GenericCLIAdapter
from oh_bros.adapters.omp import OmpAdapter
from oh_bros.contracts import (
    AgentRecord, BinaryCandidate, BreakerState, CircuitBreakerRecord, ClaimedReport, CredentialStatus, ExecutorKind,
    FailureKind, HostStateSnapshot, LanePlan, ModelTier, ObservedReport, RiskLevel, TaskBrief, TaskExecutionResult,
    TaskState,
)
from oh_bros.discovery import engine
from oh_bros.host_family import resolve_host_native_family, resolve_host_native_family_status
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths
from oh_bros.quality import blind_review, bugfix, bugfix_review, review_orchestrator, review_replay
from oh_bros.quality.review_orchestrator import review_evidence_trusted
from oh_bros.queue import dispatcher
from oh_bros.routing.ratchet import evaluate_release_gate_policy
from oh_bros.runtime_primitives import (
    account_breaker_key, channel_breaker_key, liveness_breaker_key, mode_breaker_key, model_breaker_key,
)
from oh_bros.storage import mission_view, sqlite_ledger
from oh_bros.storage.host_state import load_host_state_readonly, save_host_state
from oh_bros.storage.sqlite_ledger import Ledger, normalize_project_root
from oh_bros.workspace import integrator


@pytest.mark.parametrize(("source", "model", "verified", "family", "trusted"), [
    ("default", "", None, "google", False),
    ("machine.yaml", " OpenAI ", None, "openai", True),
    ("machine.yaml", "mistral", None, "mistral", True),
    ("env", "claude-opus-4-6", None, "anthropic", True),
    ("env", "unrecognized-engine", None, "unknown", False),
    ("host_model.json", "gemini-4-neon-xhigh", None, "google", True),
    ("host_model.json", "gpt-5.4", True, "openai", True),
    ("host_model.json", "gpt-5.4", False, "openai", False),
    ("host_model.json", "unrecognized-engine", True, "unknown", False),
])
def test_host_family_evidence(
    monkeypatch: pytest.MonkeyPatch, source: str, model: str, verified: bool | None, family: str, trusted: bool,
) -> None:
    paths = resolve_paths()
    ensure_dirs(paths)
    if source == "machine.yaml":
        (paths.config_dir / source).write_text(f"host_model_family: {model}\n", encoding="utf-8")
    elif source == "env":
        monkeypatch.setenv("OH_BROS_HOST_MODEL", model)
    elif source == "host_model.json":
        data: dict[str, Any] = {"modelName": model}
        if verified is not None:
            data["verified"] = verified
        (paths.data_dir / source).write_text(json.dumps(data), encoding="utf-8")
    assert resolve_host_native_family_status(paths) == (family, source, trusted, ())


@pytest.mark.parametrize("configured", ["none", "NuLL", "DEFAULT", "unknown"])
def test_host_sentinels_preserve_precedence_without_verification_or_conflicts(
    monkeypatch: pytest.MonkeyPatch, configured: str,
) -> None:
    paths = resolve_paths()
    ensure_dirs(paths)
    machine = paths.config_dir / "machine.yaml"
    machine.write_text(f'host_model_family: " {configured} "\n', encoding="utf-8")
    expected = (configured.casefold(), "machine.yaml")
    assert resolve_host_native_family(paths) == expected
    assert resolve_host_native_family_status(paths) == (*expected, False, ())
    monkeypatch.setenv("OH_BROS_HOST_MODEL", "gpt-5.4")
    (paths.data_dir / "host_model.json").write_text('{"modelName":"gpt-5.4","verified":false}', encoding="utf-8")
    assert resolve_host_native_family(paths) == expected
    assert resolve_host_native_family_status(paths) == (*expected, False, ())
    machine.write_text("host_model_family: Auto\n", encoding="utf-8")
    assert resolve_host_native_family_status(paths) == ("openai", "env", True, ())
    monkeypatch.delenv("OH_BROS_HOST_MODEL")
    assert resolve_host_native_family_status(paths) == ("openai", "host_model.json", False, ())


def test_conflicting_sources_retain_precedence_but_withhold_verification(monkeypatch: pytest.MonkeyPatch) -> None:
    paths = resolve_paths()
    ensure_dirs(paths)
    (paths.config_dir / "machine.yaml").write_text("host_model_family: google\n", encoding="utf-8")
    monkeypatch.setenv("OH_BROS_HOST_MODEL", "gpt-5.4")
    (paths.data_dir / "host_model.json").write_text('{"modelName":"claude-opus-4-6"}', encoding="utf-8")
    assert resolve_host_native_family_status(paths) == (
        "google", "machine.yaml", False, ("env=openai", "host_model.json=anthropic", "machine.yaml=google"),
    )


def _isolate_discovery(monkeypatch: pytest.MonkeyPatch) -> Mock:
    # Exercise the real discovery loop without locating user binaries or reading local model catalogs.
    for locator in ("locate_claude_code", "locate_codex", "_quick_windows_codex_candidates", "locate_antigravity",
                    "locate_cursor_agent", "locate_kimi_code", "locate_omp", "locate_deepseek_harness"):
        monkeypatch.setattr(engine, locator, lambda *args: [])
    monkeypatch.setattr(engine, "locate_custom_cli", lambda cmd: [BinaryCandidate(path=cmd, source="user_config")])
    monkeypatch.setattr(engine, "_inspect_local_models", lambda *a, **kw: ([], None, "fixture", None))
    probes = Mock(side_effect=AssertionError("unexpected live probe"))
    monkeypatch.setattr(engine.DiscoveryEngine, "_run_l3_probes", probes)
    return probes


def _custom(paths: OhBrosPaths, adapter: str, **extra: Any) -> None:
    config = {"adapter": adapter, "command": sys.executable, "family": "openai", "model": "gpt-5.4",
              "read_only_args": ["--read-only"], **extra}
    (paths.config_dir / "custom_agents.yaml").write_text(json.dumps({"agents": {"proxy": config}}), encoding="utf-8")


def _discover(repo: Path, *, refresh: bool = False) -> dict[str, Any]:
    result = json.loads(mcp_server.oh_bros_discover(project_root=str(repo), refresh=refresh))
    assert result["ok"] and result["mode"] == "quick", result
    return result


def _roster(result: dict[str, Any], repo: Path) -> dict[str, Any]:
    root = normalize_project_root(str(repo))
    sha12 = hashlib.sha256(root.encode()).hexdigest()[:12]
    ref, digest = result["roster_ref"], result["roster_sha256"]
    assert Path(ref).name == f"_roster_full_{sha12}.json"
    assert hashlib.sha256(Path(ref).read_bytes()).hexdigest() == digest
    offset = 0
    parts = []
    while True:
        page = json.loads(mcp_server.oh_bros_artifact(ref, offset=offset, limit=2048, expected_sha256=digest))
        assert page["ok"] and page["sha256"] == digest, page
        parts.append(page["content"])
        if page["next_offset"] is None:
            break
        assert page["next_offset"] > offset
        offset = page["next_offset"]
    roster = json.loads("".join(parts))
    assert roster["project_root"] == root
    return roster


def _by_id(roster: dict[str, Any], agent_id: str) -> dict[str, Any]:
    return next(item for item in roster["agents"] if item["agent_id"] == agent_id)


def test_s0_missing_db_project_rosters_and_failed_rewrite(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    paths = resolve_paths()
    probes = _isolate_discovery(monkeypatch)
    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()
    assert not paths.db_path.exists()
    first = _discover(a)
    assert not paths.db_path.exists()
    second = _discover(b)
    assert first["roster_ref"] != second["roster_ref"]
    for result, root in ((first, a), (second, b)):
        assert _roster(result, root)["host"]["verified"] is False
    monkeypatch.setattr(mcp_server, "write_text_atomic", Mock(side_effect=OSError("disk full")))
    failed = _discover(a)
    assert failed["roster_ref"] is None and failed["roster_sha256"] is None and failed["roster_write_error"] is True
    assert Path(first["roster_ref"]).is_file()
    probes.assert_not_called()


def test_s0_changed_credentials_expired_breaker_no_sqlite_writes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    paths = resolve_paths()
    ensure_dirs(paths)
    probes = _isolate_discovery(monkeypatch)
    _custom(paths, "codex", provider="openai")
    ledger = Ledger(paths.db_path)
    cached = _make_agent("proxy", "openai", "gpt-5.4")
    cached.selected_binary, cached.adapter = sys.executable, "codex"
    ledger.save_agent_record(cached)
    key = channel_breaker_key("openai:default")
    ledger.save_breaker(CircuitBreakerRecord(key=key, state=BreakerState.OPEN, failure_kind=FailureKind.TIMEOUT,
                                            cooldown_until="2000-01-01T00:00:00+00:00"))
    with closing(sqlite3.connect(paths.db_path)) as conn:
        def snapshot() -> dict[str, list[tuple[Any, ...]]]:
            return {table: conn.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()
                    for table in ("runs", "tasks", "circuit_breakers", "agents_cache", "half_open_probes")}

        before = snapshot()
        version = conn.execute("PRAGMA data_version").fetchone()
        result = _discover(tmp_path, refresh=True)
        assert conn.execute("PRAGMA data_version").fetchone() == version
        assert snapshot() == before
    probes.assert_not_called()
    live = _by_id(_roster(result, tmp_path), "proxy")
    assert live["selected_binary"] == cached.selected_binary
    assert live["provider_channel"] != cached.provider_channel and not live["mode_probes"]
    assert live["s0_preflight"]["breakers"]["states"][key] == BreakerState.OPEN


@pytest.mark.parametrize("scope", ["account", "channel", "model", "liveness", "mode", "busy", "healthy"])
def test_s0_breaker_scope_and_live_probe_lease(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, scope: str,
) -> None:
    agent = _make_agent("codex", "openai", "gpt-5.4")
    paths, ledger, _ = _setup_env(monkeypatch, [agent])
    keys = {
        "account": account_breaker_key(agent.vendor, agent.account_fingerprint),
        "channel": channel_breaker_key(agent.provider_channel),
        "model": model_breaker_key(agent.provider_channel, "gpt-5.4"),
        "liveness": liveness_breaker_key("codex", agent.version, "gpt-5.4", "xhigh"),
        "mode": mode_breaker_key("codex", "1.0.0", "read_only"),
    }
    if scope in keys:
        state = BreakerState.HALF_OPEN if scope == "mode" else BreakerState.OPEN
        ledger.save_breaker(CircuitBreakerRecord(key=keys[scope], state=state))
    elif scope == "busy":
        # Isolate the lease predicate from OPEN/HALF_OPEN state.
        ledger.save_breaker(CircuitBreakerRecord(key=keys["channel"], state=BreakerState.CLOSED))
        with closing(sqlite3.connect(paths.db_path)) as conn, conn:
            conn.execute("INSERT INTO half_open_probes VALUES (?, ?, ?)", (keys["channel"], "owner", time.time() + 600))
    item = _by_id(_roster(_discover(tmp_path), tmp_path), "codex")
    assert item["read_only_offline_enforced"] is item["s0_preflight"]["offline_enforced"] is True
    breakers = item["s0_preflight"]["breakers"]
    assert set(keys.values()) <= breakers["states"].keys()
    if scope in keys:
        assert breakers["states"][keys[scope]] == state
    assert breakers["half_open_probe_busy"] is (scope == "busy")
    assert breakers["healthy"] is (scope == "healthy")


@pytest.mark.parametrize("tier", [ModelTier.FAST, ModelTier.WORKHORSE])
def test_s0_option_and_effort_breakers_are_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tier: ModelTier,
) -> None:
    agent = _make_agent("codex", "openai", "primary")
    primary = agent.model_options[0]
    primary.efforts = ["low", "high", "xhigh"]
    agent.model_options.append(primary.model_copy(update={
        "slug": "secondary", "provider_channel": "alt:default", "tier": tier,
    }))
    paths, ledger, _ = _setup_env(monkeypatch, [agent])
    low = liveness_breaker_key(agent.agent_id, agent.version, primary.slug, "low")
    secondary = model_breaker_key("alt:default", "secondary")
    for key in (low, secondary):
        ledger.save_breaker(CircuitBreakerRecord(key=key, state=BreakerState.OPEN))
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.executemany("INSERT INTO half_open_probes VALUES (?, ?, ?)",
                         [(key, "owner", time.time() + 600) for key in (low, secondary)])

    def snapshot() -> dict[str, Any]:
        return _by_id(_roster(_discover(tmp_path), tmp_path), agent.agent_id)["s0_preflight"]["breakers"]

    breakers = snapshot()
    assert breakers["healthy"] and breakers["half_open_probe_busy"]
    assert breakers["occupied_keys"] == sorted([low, secondary])
    options = breakers["by_option"]
    assert options["codex:default#primary"] == {
        "slug": "primary", "provider_channel": "codex:default", "tier": "flagship", "family": "openai",
        "credential": "verified", "healthy": True, "half_open_probe_busy": True, "occupied_keys": [low],
        "efforts": {"low": False, "high": True, "xhigh": True},
    }
    assert not options["alt:default#secondary"]["healthy"]
    assert options["alt:default#secondary"]["occupied_keys"] == [secondary]
    account = account_breaker_key(agent.vendor, agent.account_fingerprint)
    ledger.save_breaker(CircuitBreakerRecord(key=account, state=BreakerState.OPEN))
    blocked = snapshot()
    assert not blocked["healthy"] and not any(opt["healthy"] for opt in blocked["by_option"].values())


@pytest.mark.parametrize("credential", [CredentialStatus.UNKNOWN, CredentialStatus.MISSING, CredentialStatus.INVALID])
def test_s0_only_usable_flagships_take_priority(credential: CredentialStatus) -> None:
    agent = _make_agent("codex", "openai", "primary")
    primary = agent.model_options[0]
    fallback = primary.model_copy(update={"slug": "fallback", "tier": ModelTier.WORKHORSE})
    primary.credential = credential

    def healthy(*down: str) -> bool:
        states = {model_breaker_key(agent.provider_channel, slug): BreakerState.OPEN.value for slug in down}
        item = mcp_server._roster_agent(agent, resolve_paths(), None, states, set())
        return item["s0_preflight"]["breakers"]["healthy"]

    assert not healthy()
    agent.model_options.append(fallback)
    assert healthy("primary")
    assert not healthy("fallback")
    primary.credential = CredentialStatus.VERIFIED
    assert not healthy("primary")
    agent.model_options.append(primary.model_copy(update={"slug": "second-flagship"}))
    assert healthy("primary")


def test_s0_empty_strict_alias_and_denied_catalog_are_unhealthy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    alias = _make_agent("custom", "google", "gemini-4-neon-xhigh")
    alias.adapter, alias.model_options = "antigravity", []
    denied = _make_agent("codex", "openai", "gpt-5.4")
    _setup_env(monkeypatch, [alias, denied])
    policy = mcp_server.RoutingPolicy(denied_models=["gpt-*"])
    monkeypatch.setattr(mcp_server, "load_routing_policy_safe", lambda paths: (policy, {}, None))
    roster = _roster(_discover(tmp_path), tmp_path)
    for agent in (alias, denied):
        breakers = _by_id(roster, agent.agent_id)["s0_preflight"]["breakers"]
        assert not breakers["healthy"] and breakers["by_option"] == {}


@pytest.mark.parametrize("scope", ["model", "liveness"])
def test_s0_synthetic_default_breakers_are_queried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, scope: str,
) -> None:
    agent = _make_agent("codex", "openai", "old")
    agent.default_model, agent.model_options, agent.models = None, [], ["old"]
    _, ledger, _ = _setup_env(monkeypatch, [agent])
    key = (model_breaker_key(agent.provider_channel, "default") if scope == "model"
           else liveness_breaker_key(agent.agent_id, agent.version, "default", "high"))
    ledger.save_breaker(CircuitBreakerRecord(key=key, state=BreakerState.OPEN))
    breakers = _by_id(_roster(_discover(tmp_path), tmp_path), agent.agent_id)["s0_preflight"]["breakers"]
    assert breakers["states"][key] == BreakerState.OPEN
    assert model_breaker_key(agent.provider_channel, "old") in breakers["states"]
    assert not breakers["healthy"] and not breakers["by_option"]["codex:default#default"]["healthy"]


def test_s0_offline_config_refusals(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _make_agent("proxy", "xai", "grok-4.7")
    proxy.adapter = "cursor-agent"
    paths, _, _ = _setup_env(monkeypatch, [proxy, _make_agent("omp", "openai", "gpt-5.4"),
                                           _make_agent("generic_cli", "openai", "gpt-5.4")])
    _custom(paths, "cursor-agent", env={"CURSOR_CONFIG_DIR": "custom"})
    (tmp_path / ".omp" / "extensions").mkdir(parents=True)
    roster = _roster(_discover(tmp_path), tmp_path)
    cursor = _by_id(roster, "proxy")["s0_preflight"]
    assert cursor["cursor_offline_config_blocked"] and "CURSOR_CONFIG_DIR" in cursor["cursor_offline_config_reason"]
    omp = _by_id(roster, "omp")["s0_preflight"]
    assert omp["project_config_blocked"] and "extensions" in omp["project_config_reason"]
    assert _by_id(roster, "generic_cli")["read_only_offline_enforced"] is False


@pytest.mark.parametrize("access", ["write", "read_only"])
@pytest.mark.parametrize("handoff", ["clean_base", "carry_diff"])
def test_routed_and_agent_authorship_survives_reroute(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, access: str, handoff: str,
) -> None:
    first = _make_agent("omp", "openai", "claude-opus-4-6")
    first.model_options[0].family = "anthropic"
    second = _make_agent("codex", "zhipu", "gemini-4-neon-xhigh")
    second.model_options[0].family = "google"
    paths, ledger, _ = _setup_env(monkeypatch, [first, second])
    repo = tmp_path / "repo"
    repo.mkdir()
    options: dict[str, Any] = {"competing_group": _ARENA_GROUP}
    if access == "write":
        options = {"role": "implement", "write_scope": ["x.py"], "acceptance_criteria": [
            {"id": "AC1", "text": "Valid Python syntax", "check": "python -m py_compile x.py"},
        ]}
    run = "union"
    receipt = _prep(run, "first", repo, "Compare", access=access, agent="omp", **options)
    assert receipt["ok"], receipt
    tid = receipt["task_id"]
    prior = ["anthropic", "openai"]
    assert json.loads(ledger.get_task(tid)["author_families_json"]) == prior
    _commit(ledger, run, tid, paths=paths, state=TaskState.FAILED, failure_kind=FailureKind.TIMEOUT)
    if handoff == "carry_diff":
        # Supply the exported patch at the worktree boundary, keeping binding and handoff validation real.
        patch = paths.runs_dir / run / "tasks" / tid / "a1" / "carry.patch"
        patch.write_bytes(b"diff --git a/x.py b/x.py\n--- a/x.py\n+++ b/x.py\n@@ -1 +1 @@\n-old\n+new\n")
        monkeypatch.setattr(task_ops, "_prepare_reroute_carry_patch", lambda *a, **kw: patch)
    retry = _decide(ledger, run, tid, "reroute", reroute_agent="codex", handoff_mode=handoff, feedback="retry")
    assert retry["ok"], retry
    row = ledger.get_task(tid)
    assert TaskBrief.model_validate_json(row["brief_json"]).handoff_mode == handoff
    expected = ["google", "zhipu"] + (prior if handoff == "carry_diff" else [])
    assert row["family"] == "google" and json.loads(row["author_families_json"]) == sorted(expected)


@pytest.mark.parametrize(("gateway", "stamp"), [
    ("google", "degraded"), ("openai", "degraded"), ("moonshot", "independent"),
])
def test_stamp_rechecks_gateway_against_live_host_and_exclusions(
    monkeypatch: pytest.MonkeyPatch, gateway: str, stamp: str,
) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    monkeypatch.setenv("OH_BROS_HOST_MODEL", "gemini-4-neon-xhigh")
    brief = TaskBrief(goal="Check", role="verify_review", review_target="workspace_diff", exclude_families=["openai"])
    obs = ObservedReport(agent_id="omp", family="anthropic", cwd=".", exit_code=0, duration_s=0.1)
    runner._stamp_review_independence(ledger, {"run_id": "check", "family": "anthropic"}, brief, obs, paths,
                                      agent_family=gateway)
    assert obs.review_independence == stamp


def test_stop_hook_requires_external_union_and_trusted_evidence(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    repo = tmp_path / "repo"
    repo.mkdir()
    run = "proof"
    prepared = _prep(run, "review", repo, "Check", role="verify_review", agent="codex")
    assert prepared["ok"], prepared
    tid = prepared["task_id"]
    _commit(ledger, run, tid, paths=paths)
    row = ledger.get_task(tid)
    brief = TaskBrief.model_validate_json(row["brief_json"]).model_copy(update={"review_target": "workspace_diff"})
    result = json.loads(row["result_json"])
    obs = result["observed"]
    obs.update(review_target="workspace_diff", review_coverage_ok=True, review_verdict="pass")
    for authors, stamp, accepted in ((["openai"], "independent", True), (["openai", " Google "], "independent", False),
                                     (["openai"], "degraded", False)):
        obs.update(author_families=authors, review_independence=stamp)
        with closing(sqlite3.connect(paths.db_path)) as conn, conn:
            conn.execute("UPDATE tasks SET brief_json=?, result_json=? WHERE task_id=?",
                         (brief.model_dump_json(), json.dumps(result), tid))
        trusted, reason = review_evidence_trusted(brief=brief, task_row=row, observed=obs, run_row=ledger.get_run(run))
        assert trusted is (stamp == "independent")
        if not trusted:
            assert reason == "degraded"
        assert hooks_cmd._has_fresh_passing_external_review(
            paths.db_path, normalize_project_root(repo), "2000-01-01T00:00:00+00:00", "google",
        ) is accepted


def _offline_spawns(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    spawns: list[list[str]] = []
    spawn = runner.spawn_managed_process
    report = "## Status\ndone\n## Summary\nComplete design.\n## Findings\n- none\n## Open Questions\n- none\n"

    def local(argv: list[str], **kwargs: Any) -> Any:
        spawns.append(argv)
        return spawn([sys.executable, "-I", "-c", f"import sys; sys.stdin.buffer.read(); print({report!r})"], **kwargs)

    monkeypatch.setattr(runner, "spawn_managed_process", local)
    return spawns


@pytest.mark.parametrize("replacement", ["generic_cli", "omp", None])
def test_offline_exec_rechecks_adapter_after_discovery_refresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, replacement: str | None,
) -> None:
    agent = _make_agent("proxy", "openai", "gpt-5.4")
    agent.adapter = "codex"
    repo = tmp_path / "repo"
    repo.mkdir()
    with monkeypatch.context() as initial:
        paths, ledger, _ = _setup_env(initial, [agent])
        _custom(paths, "codex")
        prepared = _prep("drift", "initial", repo, "Check", agent="proxy")
    assert prepared["ok"], prepared
    tid = prepared["task_id"]
    assert TaskBrief.model_validate_json(ledger.get_task(tid)["brief_json"]).prepared_adapter == "codex"
    probes = _isolate_discovery(monkeypatch)
    _custom(paths, replacement or "codex")
    engine.DiscoveryEngine(ledger, paths=paths).discover(mode="quick")
    assert ledger.get_agent_record("proxy").adapter == (replacement or "codex")
    if replacement is None:
        # Keep the last discovery record but remove the live configuration before exec.
        (paths.config_dir / "custom_agents.yaml").write_text("agents: {}", encoding="utf-8")
    spawns = _offline_spawns(monkeypatch)
    result = runner.execute_task(tid, paths=paths)
    probes.assert_not_called()
    assert result.state == TaskState.FAILED and result.observed.failure_kind == FailureKind.PERMISSION_BLOCKED
    assert "Offline read-only adapter" in result.observed.failure_detail and not spawns


@pytest.mark.parametrize("adapter", ["deepseek-harness", "generic_cli"])
def test_web_read_only_does_not_apply_offline_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, adapter: str,
) -> None:
    agent = _make_agent("proxy" if adapter == "generic_cli" else adapter, "deepseek", "deepseek-v4-pro")
    agent.adapter = adapter
    paths, _, _ = _setup_env(monkeypatch, [agent])
    if adapter == "generic_cli":
        _custom(paths, adapter, model=agent.default_model, family=agent.family)
    repo = tmp_path / "repo"
    repo.mkdir()
    prepared = _prep("web", "web", repo, "Check", agent=agent.agent_id, network_policy="web")
    assert prepared["ok"], prepared
    spawns = _offline_spawns(monkeypatch)
    result = runner.execute_task(prepared["task_id"], paths=paths)
    assert spawns and result.observed.failure_kind != FailureKind.PERMISSION_BLOCKED, result.observed.failure_detail


@pytest.mark.parametrize(("supported", "expected"), [(["high"], "high"), (["high", "max"], "max")])
def test_omp_reports_emitted_effort(tmp_path: Path, supported: list[str], expected: str) -> None:
    agent = _make_agent("omp", "openai", "gpt-5.4")
    agent.model_options[0].efforts = supported
    spec = OmpAdapter().build_invocation(agent=agent, brief=TaskBrief(goal="Check"), prompt_text="Check",
                                         cwd=tmp_path, attempt_dir=tmp_path, model=agent.default_model, effort="xhigh",
                                         resume_session_id=None, fallback_write_sandbox=False)
    assert spec.effective_effort == expected
    assert [arg for arg in spec.argv if arg.startswith("--thinking=")] == [f"--thinking={expected}"]


@pytest.mark.parametrize("risk", [RiskLevel.HIGH, RiskLevel.CRITICAL])
def test_runner_uses_emitted_effort_and_blocks_critical_clamp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, risk: RiskLevel,
) -> None:
    agent = _make_agent("omp", "openai", "gpt-5.4")
    paths, ledger, _ = _setup_env(monkeypatch, [agent])
    repo = tmp_path / "repo"
    repo.mkdir()
    prepared = _prep("effort", "effort", repo, "Check", agent="omp", risk=risk, effort="xhigh")
    assert prepared["ok"] and prepared["effort"] == "xhigh", prepared
    assert runner._wrapup_effort(agent, agent.default_model, "xhigh", risk=risk) == (
        "xhigh" if risk == RiskLevel.CRITICAL else "medium"
    )
    agent.model_options[0].efforts = ["medium", "high"]
    ledger.save_agent_record(agent)
    spawns = _offline_spawns(monkeypatch)
    result = runner.execute_task(prepared["task_id"], paths=paths)
    assert result.observed.effort == "high", result.observed.failure_detail
    if risk == RiskLevel.CRITICAL:
        assert not spawns and result.state == TaskState.FAILED
        assert result.observed.failure_kind == FailureKind.PERMISSION_BLOCKED
        assert "CRITICAL requires at least xhigh" in result.observed.failure_detail
    else:
        assert len(spawns) == 1 and "--thinking=high" in spawns[0]
        assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail


def _panel() -> list[AgentRecord]:
    return [_make_agent("claude-code", "anthropic", "claude-opus-4-6"),
            _make_agent("antigravity", "google", "gemini-4-neon-xhigh"),
            _make_agent("codex", "openai", "gpt-5.4")]


def _judge(run: str, repo: Path, rubric: str, excluded: list[str]) -> dict[str, Any]:
    receipt = _prep(run, "judge", repo, "Compare", role="verify_review", background=rubric,
                    review_target=f"competing_group:{_ARENA_GROUP}", exclude_families=excluded)
    assert receipt["ok"] and receipt["agent"] == "codex", receipt
    return receipt


def _redaction_candidates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, objective: str,
) -> tuple[OhBrosPaths, Ledger, str, Path]:
    paths, ledger, agents = _setup_env(monkeypatch, _panel())
    run, repo = "redaction", tmp_path / "repo"
    repo.mkdir()
    for agent in agents[:2]:
        candidate = _prep(run, agent.agent_id, repo, "Design", agent=agent.agent_id, model=agent.default_model,
                          run_objective=objective, competing_group=_ARENA_GROUP)
        assert candidate["ok"], candidate
        # Candidate body redaction alone does not count as a specification change.
        _commit(ledger, run, candidate["task_id"], paths=paths,
                report_text="## Status\ndone\n## Summary\nUse google for storage.\n")
    return paths, ledger, run, repo


@pytest.mark.parametrize(("objective", "rubric", "redacted"), [
    ("Compare latency", "Cost", False),
    ("Compare antigravity latency", "Cost", True),
    ("Compare latency", "Cost on google", True),
    ("Compare\n\n## Candidate Criteria\nUse google", "Cost", True),
    ("Compare", "Cost\n\n## Candidate Criteria\nUse antigravity", True),
    ("Literal [redacted-identity]", "Keep [redacted-identity]", False),
])
def test_spec_redaction_frozen_snapshot_replay_and_rebind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, objective: str, rubric: str, redacted: bool,
) -> None:
    paths, ledger, run, repo = _redaction_candidates(tmp_path, monkeypatch, objective)
    excluded = ["anthropic", "google"]
    initial = _judge(run, repo, rubric, excluded)
    assert initial["spec_redacted"] is redacted
    meta = Path(initial["arena_meta_ref"])
    frozen = meta.read_bytes()
    flag = meta.with_name("spec_redaction.json")
    assert json.loads(flag.read_bytes()) == {
        "schema_version": 1, "arena_binding_sha256": meta.parent.name, "spec_redacted": redacted,
    }
    assert json.loads(mcp_server.oh_bros_artifact(str(flag)))["error"] == "Access denied: artifact is host-sealed."
    assert blind_review.pack_spec_redacted(initial["blind_review_pack"]) is redacted
    pack, same_meta = blind_review.build_competing_group_blind_pack(
        run, group_name=_ARENA_GROUP, ledger=ledger, paths=paths, rubric=rubric,
    )
    assert pack.spec_redacted is redacted and same_meta == meta and meta.read_bytes() == frozen
    assert "[redacted-identity]" in pack.pack_path.read_text(encoding="utf-8")
    tid = initial["task_id"]
    # Recover the same request after the failed attempt, before issuing a reroute.
    _commit(ledger, run, tid, paths=paths, state=TaskState.FAILED, failure_kind=FailureKind.CRASH)
    replay = _judge(run, repo, rubric, excluded)
    assert not replay["created"] and replay["task_id"] == tid and replay["spec_redacted"] is redacted
    assert replay["arena_meta_ref"] == str(meta) and len(ledger.list_tasks(run)) == 3
    retry = _decide(ledger, run, tid, "reroute", reroute_agent="codex", feedback="Rescore")
    assert retry["ok"] and retry["spec_redacted"] is redacted, retry
    assert meta.read_bytes() == frozen


@pytest.mark.parametrize(("objective", "changed", "expected"), [
    ("Use google", "Compare", True),
    ("Compare", "Use google", False),
])
def test_redaction_replay_uses_sealed_flag_after_objective_overwrite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, objective: str, changed: str, expected: bool,
) -> None:
    paths, ledger, run, repo = _redaction_candidates(tmp_path, monkeypatch, objective)
    excluded = ["anthropic", "google"]
    initial = _judge(run, repo, "Cost", excluded)
    _commit(ledger, run, initial["task_id"], paths=paths, state=TaskState.FAILED, failure_kind=FailureKind.CRASH)
    ledger.set_run_objective(run, changed, overwrite=True)
    replay = _judge(run, repo, "Cost", excluded)
    assert not replay["created"] and replay["arena_meta_ref"] == initial["arena_meta_ref"]
    assert replay["spec_redacted"] is expected


@pytest.mark.parametrize(("objective", "rubric", "expected"), [
    ("Compare\n\n## Candidate A\nUse google", "Cost", True),
    ("Compare", "Cost\n\n## Candidate Criteria\nUse google", True),
    ("Keep [redacted-identity]", "Cost", False),
])
def test_legacy_redaction_replay_with_amendments_never_backfills_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, objective: str, rubric: str, expected: bool,
) -> None:
    paths, ledger, run, repo = _redaction_candidates(tmp_path, monkeypatch, objective)
    ledger.append_intent_amendment(run, run_dir=paths.runs_dir / run, source="user_explicit",
                                   action="add", text="Consider google support.")
    prepare_review = mcp_server._prepare_targeted_review

    def legacy_review(*args: Any, **kwargs: Any) -> Any:
        reviewed = prepare_review(*args, **kwargs)
        assert not isinstance(reviewed, str), reviewed
        _, info = reviewed
        info.pop("spec_redacted")
        Path(info["arena_meta_ref"]).with_name("spec_redaction.json").unlink()
        return reviewed

    monkeypatch.setattr(mcp_server, "_prepare_targeted_review", legacy_review)
    excluded = ["anthropic", "google"]
    initial = _judge(run, repo, rubric, excluded)
    assert initial["spec_redacted"] is expected
    meta = Path(initial["arena_meta_ref"])
    flag = meta.with_name("spec_redaction.json")
    assert "## Active Intent Amendments" in meta.with_name("pack.md").read_text(encoding="utf-8")
    rebuilt, same_meta = blind_review.build_competing_group_blind_pack(
        run, group_name=_ARENA_GROUP, ledger=ledger, paths=paths, rubric=rubric,
    )
    assert same_meta == meta and rebuilt.spec_redacted is expected
    assert blind_review.pack_spec_redacted(rebuilt.pack_path, objective=objective) is expected
    if rubric == "Cost":
        assert not blind_review.pack_spec_redacted(rebuilt.pack_path, objective="Different google objective")
    _commit(ledger, run, initial["task_id"], paths=paths, state=TaskState.FAILED, failure_kind=FailureKind.CRASH)
    replay = _judge(run, repo, rubric, excluded)
    assert not replay["created"] and replay["spec_redacted"] is expected
    assert not flag.exists()


def _single_family_slots(roster: dict[str, Any]) -> dict[str, AgentRecord]:
    # Host policy for this fixture: each eligible CLI offers one model from its own distinct family.
    slots = {}
    for item in roster["agents"]:
        checks = item["s0_preflight"]
        if (item["executor"] != "cli" or item["agent_id"].startswith("native:")
                or not item["read_only_offline_enforced"] or not checks["breakers"]["healthy"]
                or checks["project_config_blocked"] or checks["cursor_offline_config_blocked"]):
            continue
        agent = AgentRecord.model_validate(item)
        option, = agent.model_options
        assert agent.health == "L3" and option.tier == "flagship" and option.family == agent.family
        assert agent.family not in slots
        slots[agent.family] = agent
    return slots


def _s2_coverage(planned: int, completed: set[str], *, full_scope: bool) -> str:
    return "Complete" if full_scope and len(completed) == planned else "Partial"


@pytest.mark.parametrize(("has_host_cli", "planned"), [(False, 2), (True, 2), (True, 3)])
def test_two_external_families_s0_through_interrogation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, has_host_cli: bool, planned: int,
) -> None:
    monkeypatch.setenv("OH_BROS_HOST_MODEL", "gemini-4-neon-xhigh")
    panel = _panel()
    if not has_host_cli:
        panel[1] = _make_agent("native:self", "google", "gemini-4-neon-xhigh", executor=ExecutorKind.NATIVE)
    paths, ledger, _ = _setup_env(monkeypatch, panel)
    repo, run = tmp_path / "repo", "parity"
    repo.mkdir()
    run_dir = paths.runs_dir / run
    roster = _roster(_discover(repo), repo)
    assert roster["host"]["verified"] is True
    host = roster["host"]["family"]
    slots = _single_family_slots(roster)
    external = set(slots) - {host}
    assert external == {"anthropic", "openai"}
    if len(external) < 3 and not (len(external) == 2 and host in slots):
        assert not has_host_cli
        assert ledger.list_runs() == [] and ledger.list_tasks(run) == []
        assert load_host_state_readonly(run_dir) is None
        return

    assert has_host_cli
    reports = {}
    occupied: set[str] = set()
    for family in ("anthropic", host):
        agent = slots[family]
        receipt = _prep(run, family, repo, "Design", agent=agent.agent_id, model=agent.default_model, pin_mode="strict",
                        competing_group=_ARENA_GROUP, run_objective="Compare storage", risk="high")
        assert receipt["ok"], receipt
        if not occupied:
            save_host_state(run_dir, HostStateSnapshot(run_id=run, skill="crucible", payload={"stage": "S0"}))
        tid = receipt["task_id"]
        row = ledger.get_task(tid)
        brief = TaskBrief.model_validate_json(row["brief_json"])
        policy: dict[str, Any] = dict(host_family=host, occupied_families=occupied, stage="s1_candidate",
                                     f_ext=len(external), offline_enforced=brief.network_policy == "offline",
                                     fresh_session=brief.session_mode == "fresh" and brief.resume_session_id is None)
        assert _v4_ok(receipt, row, agent, **policy)
        reports[tid] = _commit(ledger, run, tid, paths=paths)
        observed = json.loads(ledger.get_task(tid)["result_json"])["observed"]
        assert _v4_ok(receipt, row, agent, observed=observed, **policy)
        occupied.update(json.loads(row["author_families_json"]))

    pins = _pin_candidates(ledger, reports)
    excluded = sorted(occupied | {host})
    assert excluded == ["anthropic", "google"]
    judge = _judge(run, repo, "Cost", excluded)
    jid = judge["task_id"]
    assert _v4_ok(judge, ledger.get_task(jid), slots["openai"], host_family=host, occupied_families=occupied,
                  stage="s1_judge")
    with monkeypatch.context() as judge_env:
        _install_arena_codex(judge_env, paths)
        binding = _run_pinned_judge(paths, run, judge)
    assert _decide(ledger, run, jid, "acknowledge_findings")["ok"]
    reveal = json.loads(mcp_server.oh_bros_arena_result(run, _ARENA_GROUP, task_id=jid, binding_sha256=binding))
    _verify_revealed_pins(reveal, binding, pins)
    winner = next(item for item in reveal["candidates"] if item["label"] == "Candidate A")
    for tid in reports:
        assert _decide(ledger, run, tid, "acknowledge_findings")["ok"]

    completed: set[str] = set()
    for index in range(planned):
        adversary = _prep(run, f"review-{index}", repo, "Challenge the synthesis", role="verify_review",
                          exclude_families=sorted({host} | completed), risk="high")
        if index == 2:
            assert not adversary["ok"] and completed == external
            break
        assert adversary["ok"] and adversary["family"] in external - completed, adversary
        tid = adversary["task_id"]
        row = ledger.get_task(tid)
        brief = TaskBrief.model_validate_json(row["brief_json"])
        assert not brief.review_target and not brief.competing_group
        _commit(ledger, run, tid, paths=paths)
        observed = json.loads(ledger.get_task(tid)["result_json"])["observed"]
        assert _v4_ok(adversary, row, slots[adversary["family"]], host_family=host, occupied_families=completed,
                      stage="s2", observed=observed)
        assert _decide(ledger, run, tid, "acknowledge_findings")["ok"]
        completed.add(observed["family"])

    assert completed == external
    coverage = _s2_coverage(planned, completed, full_scope=True)
    assert coverage == ("Complete" if planned == 2 else "Partial")
    assert _s2_coverage(planned, completed, full_scope=False) == "Partial"
    audit = {
        "host_cli_used": host in occupied, "host_cli_stage": "s1_candidate", "host_cli_agent_id": slots[host].agent_id,
        "host_cli_won_base": ledger.get_task(winner["task_id"])["family"] == host,
        "f_ext_count": len(external), "h_cli_count": int(host in slots), "f_tot_count": len(slots),
        "judge_excluded_families": excluded, "s2_non_host_completed": len(completed),
        "s2_unseen_external_count": len(completed - occupied), "depth_clamped_reason": None,
        "spec_redacted": judge["spec_redacted"],
    }
    assert len(audit) == 12 and audit.keys() <= set(BACKSTAGE)
    assert audit["host_cli_used"] and audit["f_tot_count"] == 3 and audit["s2_unseen_external_count"] == 1
    state = HostStateSnapshot(run_id=run, skill="crucible", version=2, status="blocked" if coverage == "Partial" else "active",
                              payload={"stage": "S2", "coverage": coverage, "audit": audit})
    save_host_state(run_dir, state)
    assert load_host_state_readonly(run_dir) == state


# MF-01: the adapter is an execution pin, not part of the caller's request.
def test_prepare_replays_unexecuted_adapter_pin(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    caller = TaskBrief(goal="Compare", role="design", agent="codex", network_policy="offline", prepared_adapter="omp")
    original = caller.model_dump()

    def prepare(brief: TaskBrief) -> dict[str, Any]:
        return json.loads(task_ops.prepare_task_operation("pin", "req", str(tmp_path), brief, paths=paths))

    first = prepare(caller)
    assert first["ok"] and first["created"], first
    assert caller.model_dump() == original
    row = ledger.get_task(first["task_id"])
    assert row["state"] == "prepared" and row["revision"] == 1
    stored = TaskBrief.model_validate_json(row["brief_json"])
    assert stored.prepared_adapter == "codex"
    unpinned = caller.model_copy(update={"prepared_adapter": None})
    replay = prepare(unpinned)
    assert replay["ok"] and not replay["created"] and replay["task_id"] == row["task_id"], replay
    assert "prepared_adapter" not in task_ops._spec_view(stored)
    assert task_ops._spec_view(stored) == task_ops._spec_view(unpinned)
    assert not task_ops._reroute_spec_changed(row, caller, new_tier=None, rework_reason="", escalated_from=None)
    for change in ({"timeout_s": caller.timeout_s + 1}, {"goal": "Different"}):
        conflict = prepare(unpinned.model_copy(update=change))
        assert not conflict["ok"] and "Idempotency conflict" in conflict["error"], conflict
    assert ledger.get_task(row["task_id"])["brief_json"] == row["brief_json"]


def test_ledger_concurrent_auto_route_keeps_winning_pin(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "ledger.db")
    brief = TaskBrief(goal="Compare", role="design", prepared_adapter="codex")

    def insert(agent: str, request: TaskBrief) -> tuple[dict[str, Any], bool]:
        return ledger.prepare_task(run_id="race", request_id="same", project_root=str(tmp_path), brief=request,
                                   agent_id=agent, family="openai", model=None, effort=None)

    winner, created = insert("codex", brief)
    assert created and winner["brief_json"] == brief.model_dump_json()
    for pin in (None, "omp"):
        assert insert("omp", brief.model_copy(update={"prepared_adapter": pin})) == (winner, False)
    with pytest.raises(sqlite_ledger.ConflictError, match="Idempotency conflict"):
        insert("omp", brief.model_copy(update={"timeout_s": 1234}))
    assert ledger.get_task(winner["task_id"])["brief_json"] == winner["brief_json"]


@pytest.mark.parametrize("container", [list, tuple, set, frozenset])
def test_reviewer_family_containers(container: type) -> None:
    validate = check_rules.validate_reviewer_families
    assert validate(None) == validate(container()) == (frozenset(), True)
    families, valid = validate(container([" Google ", "google", "OPENAI"]))
    assert valid and isinstance(families, frozenset) and families == {"google", "openai"}


@pytest.mark.parametrize("invalid", ["openai", {}, {"google": 1}, 1, [1], [None], [""], [" \t"], ["unknown"],
                                     ["openai", " None "], ["NULL"]])
def test_invalid_reviewer_union_is_not_partially_trusted(invalid: object) -> None:
    assert check_rules.validate_reviewer_families(invalid) == (frozenset(), False)


@pytest.mark.parametrize(("stamp", "extra", "authors", "reason"), [
    ("degraded", ["unknown"], [], "degraded"),
    ("independent", ["unknown"], [], "unknown_family"),
    ("independent", ["xai"], [], "missing_authors"),
    ("independent", frozenset({" XAI "}), ["xai"], "author_family"),
    ("independent", frozenset({"xai"}), ["anthropic"], "family_mismatch"),
])
def test_independence_reason_precedence(stamp: str, extra: object, authors: list[str], reason: str) -> None:
    verdict = check_rules.evaluate_reviewer_independence(
        task_family=" OpenAI ", observed_family="google", author_families=authors, observed_independence=stamp,
        reviewer_families=extra, require_non_empty_authors=True,
    )
    assert verdict == (False, reason, "openai")


@pytest.mark.parametrize(("observed", "strict", "authors", "reason"), [
    (None, False, [], ""), (None, True, [], "unknown_family"), ("", False, [], "unknown_family"),
    ("openai", True, [], ""), ("openai", True, ["google"], "unknown_family"),
])
def test_legacy_observation_and_targetless_gateway(
    observed: str | None, strict: bool, authors: list[str], reason: str,
) -> None:
    assert check_rules.evaluate_reviewer_independence(
        task_family="openai", observed_family=observed, agent_family="unknown", author_families=authors,
        strict_family_match=strict, reviewer_families=frozenset({"openai"}),
    ) == (not reason, reason, "openai")


@pytest.mark.parametrize(("unions", "count"), [
    ([frozenset(), frozenset()], 0), ([None, {"unknown", "a"}, "b", ["c"]], 1),
    ([{"a", "b"}], 1), ([{"a", "b"}, {"a"}], 1), ([{"a", "b"}, {"a"}, {"b"}], 2),
    ([{"a"}, {"b"}, {"c"}], 3), ([{"a", "b"}, {"b", "c"}, {"a", "c"}], 1),
])
def test_maximum_disjoint_reviewer_count(unions: list[object], count: int) -> None:
    assert check_rules.max_disjoint_review_families(unions) == count


@pytest.mark.parametrize("cached", [True, False])
def test_native_review_persists_only_known_gateway_families(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cached: bool,
) -> None:
    _, ledger, _ = _setup_env(monkeypatch)
    if cached:
        ledger.save_agent_record(_make_agent("native:research", "google", "gemini-3-pro", executor=ExecutorKind.NATIVE))
    row, _ = ledger.prepare_task(
        run_id="native-union", request_id="review", project_root=str(tmp_path), agent_id="native:research",
        brief=TaskBrief(goal="Check", role="verify_review", exclude_families=["anthropic"]),
        family="openai", model=None, effort=None,
    )
    result = json.loads(mcp_server.oh_bros_report_submit(
        row["run_id"], row["task_id"], "## Status\ndone\n## Summary\nChecked.\n",
        lease_token=row["lease_token"], expected_attempt=row["expected_attempt"], expected_revision=row["expected_revision"],
    ))
    assert result["ok"], result
    obs = json.loads(ledger.get_task(row["task_id"])["result_json"])["observed"]
    assert obs["author_families"] == (["google", "openai"] if cached else ["openai"])
    assert obs["review_independence"] == "independent"


@pytest.mark.parametrize(("target", "gateway", "extra", "expected"), [
    ("workspace_diff", "xai", ["openai", "google"], "degraded"),
    ("workspace_diff", "xai", ["openai", "unknown"], "degraded"),
    ("workspace_diff", "xai", ["openai", "xai"], "independent"),
    (None, "unknown", ["openai", "unknown"], "independent"),
])
def test_cli_review_stamp_checks_observed_union(
    monkeypatch: pytest.MonkeyPatch, target: str | None, gateway: str, extra: list[str], expected: str,
) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    monkeypatch.setenv("OH_BROS_HOST_MODEL", "gemini-4-neon-xhigh")
    brief = TaskBrief(goal="Check", role="verify_review", review_target=target)
    obs = ObservedReport(agent_id="omp", family="openai", author_families=extra, cwd=".", exit_code=0, duration_s=0)
    runner._stamp_review_independence(ledger, {"run_id": "stamp", "family": "openai"}, brief, obs, paths,
                                      agent_family=gateway)
    assert obs.review_independence == expected


def _deep_dispatch(agents: list[AgentRecord], authors: list[str]) -> review_orchestrator.ReviewDispatchPlan:
    lane = LanePlan(lane="deep", risk_effective="critical", min_review_families=2, blocking_review_families=2,
                    hedged_second_family=False, allow_explore_fanout=1, iq_floor={})
    return review_orchestrator.plan_review_dispatch(
        lane_plan=lane, risk_effective=RiskLevel.CRITICAL, author_families=authors, available_agents=agents,
        observed_latencies_s={"omp": 1, "codex": 2, "antigravity": 3},
    )


@pytest.mark.parametrize(("gateway", "routed", "authors"), [
    ("google", "openai", [" Google "]), ("openai", " \t", []), ("openai", "unknown", []),
    ("unknown", "openai", []),
])
def test_dispatch_excludes_author_or_unidentified_gateway(gateway: str, routed: str, authors: list[str]) -> None:
    agent = _make_agent("omp", gateway, "gpt-5.4")
    agent.model_options[0].family = routed
    plan = _deep_dispatch([agent], authors)
    assert not plan.slots and plan.degraded_reason


def test_critical_dispatch_skips_fastest_bridge_to_fill_both_slots() -> None:
    bridge = _make_agent("omp", "google", "gpt-5.4")
    bridge.model_options[0].family = "openai"
    plan = _deep_dispatch([_make_agent("antigravity", "google", "gemini-3-pro"), bridge,
                           _make_agent("codex", "openai", "gpt-5.4")], ["anthropic"])
    assert plan.degraded_reason is None
    assert [(s.agent_id, s.family, s.blocking) for s in plan.slots] == [
        ("codex", "openai", True), ("antigravity", "google", True),
    ]


def test_critical_early_stop_requires_two_disjoint_verified_passes() -> None:
    evidence = review_orchestrator.ReviewEvidenceCheck(
        raw_verdict="pass", effective_verdict="pass", evidence_ok=True, has_concrete_high_or_blocker=False,
    )
    outcomes = [review_orchestrator.ReviewerOutcome(agent_id=f, family=f, evidence=evidence)
                for f in ("openai", "google")]
    assert all(o.reviewer_families == () for o in outcomes)
    assert review_orchestrator.evaluate_early_stop(outcomes, risk_effective=RiskLevel.CRITICAL).action == "approve"
    for outcome in outcomes:
        outcome.reviewer_families = (outcome.family, "moonshot")
    decision = review_orchestrator.evaluate_early_stop(outcomes, risk_effective=RiskLevel.CRITICAL)
    assert decision.action == "continue" and "have 1" in decision.reason


def _at(second: int) -> str:
    return f"2026-01-01T00:00:{second:02d}+00:00"


def _evidence_row(
    ledger: Ledger, repo: Path, second: int, family: str, *, target: str | None = "integration",
    extra: tuple[str, ...] = (), run: str = "union", **observed: Any,
) -> dict[str, Any]:
    """Persist an ordered, completed attempt without triggering auto-close during fixture construction."""
    writer = target is None
    brief = (TaskBrief(goal="Implement", access="write", risk="critical", write_scope=["app.py"]) if writer else
             TaskBrief(goal="Check", role="verify_review", review_target=target,
                       upstream_refs=["blind-integration-full.md"] if target == "integration" else []))
    row, created = ledger.prepare_task(
        run_id=run, request_id=f"task-{second}", project_root=str(repo), brief=brief, agent_id=f"agent-{second}",
        family=family, model=None, effort="xhigh", tier="flagship",
    )
    assert created
    fields = {} if writer else dict(review_target=target, review_verdict="pass", review_coverage_ok=True,
                                    integration_state_id="tree", spec_digest="spec", review_policy_digest="policy",
                                    contract_sha256="contract")
    fields.update(observed)
    result = TaskExecutionResult(
        run_id=run, task_id=row["task_id"], attempt=1, state=TaskState.ACCEPTED if writer else TaskState.SUCCEEDED,
        completed_at=_at(second), claimed=ClaimedReport(status="done"),
        observed=ObservedReport(agent_id=row["agent_id"], family=family, cwd=".", exit_code=0, duration_s=0,
                                author_families=list(extra), **fields),
    )
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET integrated=?, state=?, attempt=1, result_json=?, created_at=?, updated_at=? "
                     "WHERE task_id=?", (writer, result.state.value, result.model_dump_json(), _at(second),
                                         _at(second), row["task_id"]))
    saved = ledger.get_task(row["task_id"])
    assert saved is not None
    return saved


@pytest.mark.parametrize("applied", [True, False])
def test_stop_hook_checks_applied_and_earlier_same_run_gateway_authors(tmp_path: Path, applied: bool) -> None:
    ledger = Ledger(tmp_path / "ledger.db")
    run = "prior" if applied else "union"
    _evidence_row(ledger, tmp_path, 1, "anthropic", target=None, run=run)
    if applied:
        with ledger._tx(immediate=True) as conn:
            conn.execute("UPDATE runs SET applied_state='applied' WHERE run_id='prior'")
    row = _evidence_row(ledger, tmp_path, 2, "openai", target="workspace_diff")
    result = json.loads(row["result_json"])

    def accepted(**changes: Any) -> bool:
        obs = dict(result["observed"])
        obs.pop("family")
        obs.update(changes)
        with ledger._tx(immediate=True) as conn:
            conn.execute("UPDATE tasks SET result_json=? WHERE task_id=?",
                         (json.dumps({**result, "observed": obs}), row["task_id"]))
        return hooks_cmd._has_fresh_passing_external_review(
            ledger.db_path, normalize_project_root(tmp_path), _at(0), "google",
        )

    assert accepted()  # Legacy observation without a family key.
    assert accepted(family="openai", author_families=["openai", "moonshot"])
    for invalid in ("", None, False, 0):
        assert not accepted(family=invalid)
    for gateway in (" Anthropic ", "unknown"):
        assert not accepted(family="openai", author_families=["openai", gateway])


@pytest.mark.parametrize("pinned", [False, True])
@pytest.mark.parametrize("conflict", ["primary", "gateway"])
def test_queue_revalidates_same_run_authors_for_live_and_pinned_proof(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pinned: bool, conflict: str,
) -> None:
    ledger = Ledger(tmp_path / "ledger.db")
    writer = _evidence_row(ledger, tmp_path, 1, "anthropic", target=None)
    review = _evidence_row(ledger, tmp_path, 2, "openai", target="workspace_diff", diff_sha256="diff",
                           extra=("openai", "moonshot"))
    runs = [dict(ledger.get_run("union"), tasks=[writer, review])]
    item = dict(item_id="item", dispatch_gen=1, isolation_path=str(tmp_path), base_fingerprint="base")
    monkeypatch.setenv("OH_BROS_HOST_MODEL", "gemini-4-neon-xhigh")
    diff = Mock(return_value="diff")
    monkeypatch.setattr(dispatcher, "compute_live_workspace_diff_sha256", diff)
    monkeypatch.setattr(dispatcher, "_git", lambda *args: b"app.py\0")
    monkeypatch.setattr(dispatcher, "isolation_fingerprint", lambda item: "current")

    def covered() -> bool:
        return dispatcher._workspace_review(ledger, item, runs, "current") is not None

    if pinned:
        assert covered()
        diff.assert_called_once()
        diff.reset_mock()
        assert covered()
        diff.assert_not_called()
    # An updated writer attribution must invalidate even a byte-identical pinned proof.
    writer["author_families_json"] = json.dumps(["openai" if conflict == "primary" else "moonshot"])
    assert not covered()
    writer["author_families_json"] = "[]"
    assert covered()
    assert diff.call_count == (0 if pinned else 1)


def _auto_close(ledger: Ledger, current: dict[str, Any], times: list[int]) -> list[int]:
    assert ledger.record_integration_verification(
        "union", integration_state_id="tree", spec_digest="spec", passed=True, checks=[],
    )
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE integration_verifications SET created_at=? WHERE run_id='union'", (_at(2),))
        conn.executemany(
            "INSERT INTO review_findings (finding_id,run_id,round_index,source_task_id,severity,kind,location,"
            "evidence_json,created_at,updated_at) VALUES (?, 'union', 1, 'old', 'high', 'bug', 'app.py:1', ?, ?, ?)",
            [(str(t), '{"state_id":"previous"}', _at(1), _at(t)) for t in times],
        )
        changed = sqlite_ledger._autoresolve_prior_review_findings_in_tx(
            conn, task_row=current, brief=TaskBrief.model_validate_json(current["brief_json"]),
            result=TaskExecutionResult.model_validate_json(current["result_json"]), now=_at(59),
        )
    rows = ledger.list_review_findings("union")
    resolved = sorted(int(r["finding_id"]) for r in rows if r["status"] == "resolved")
    assert len(rows) == len(times) and changed == len(resolved)
    return resolved


@pytest.mark.parametrize(("verdict", "coverage", "expected"), [
    ("fail", True, []), ("pass", False, []), ("pass", True, [5]),
])
def test_newer_unidentified_veto_cannot_resurrect_an_older_pass(
    tmp_path: Path, verdict: str, coverage: bool, expected: list[int],
) -> None:
    ledger = Ledger(tmp_path / "ledger.db")
    _evidence_row(ledger, tmp_path, 1, "anthropic", target=None)
    _evidence_row(ledger, tmp_path, 10, "google")
    _evidence_row(ledger, tmp_path, 20, "google", extra=("unknown",), review_verdict=verdict,
                  review_coverage_ok=coverage)
    current = _evidence_row(ledger, tmp_path, 30, "openai")
    assert _auto_close(ledger, current, [5]) == expected


@pytest.mark.parametrize(("bridge_time", "others", "expected"), [
    (30, [(20, "google", ())], []),
    (30, [(10, "openai", ()), (20, "google", ())], [9, 10]),
    (10, [(20, "openai", ()), (30, "google", ())], [9, 10]),
    (40, [(10, "openai", ()), (20, "google", ()), (30, "xai", ("openai",))], [9, 10, 11, 20]),
])
def test_critical_auto_close_cutoff_uses_best_disjoint_pair_capped_by_current_review(
    tmp_path: Path, bridge_time: int, others: list[tuple[int, str, tuple[str, ...]]], expected: list[int],
) -> None:
    ledger = Ledger(tmp_path / "ledger.db")
    _evidence_row(ledger, tmp_path, 1, "anthropic", target=None)
    for second, family, extra in others:
        _evidence_row(ledger, tmp_path, second, family, extra=extra)
    # A distinct routed key keeps the bridge and both singletons in latest_by_family.
    routed = "openai" if len(others) == 1 else "moonshot"
    current = _evidence_row(ledger, tmp_path, bridge_time, routed, extra=("openai", "google"))
    assert _auto_close(ledger, current, [9, 10, 11, 20, 21, 30]) == expected



def _verified_gate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> tuple[Ledger, dict[str, Any], dict[str, Any]]:
    ledger = Ledger(tmp_path / "ledger.db")
    _evidence_row(ledger, tmp_path, 1, "anthropic", target=None)
    run = dict(ledger.get_run("union"), base_commit="base", integration_worktree=str(tmp_path))
    monkeypatch.setattr(integrator, "_integration_state_id", lambda *args, **kwargs: "tree")
    monkeypatch.setattr(integrator, "_integrated_changed_files", lambda *args, **kwargs: ["app.py"])
    monkeypatch.setattr(integrator, "detect_git_repo", lambda root: (False, None, None))
    initial = integrator.collect_release_gate_evidence(run, tmp_path, ledger)
    binding = {k: initial[k] for k in ("spec_digest", "review_policy_digest", "contract_sha256")}
    ledger.record_integration_verification("union", integration_state_id="tree", spec_digest=binding["spec_digest"],
                                           passed=True, checks=[])
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE integration_verifications SET created_at=? WHERE run_id='union'", (_at(2),))
    _evidence_row(ledger, tmp_path, 10, "google", **binding)
    _evidence_row(ledger, tmp_path, 20, "openai", extra=(" XAI ", "openai"), **binding)
    return ledger, run, binding


def test_integrator_exports_positionally_bound_json_unions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ledger, run, binding = _verified_gate(tmp_path, monkeypatch)
    _evidence_row(ledger, tmp_path, 30, "moonshot", extra=("anthropic",), **binding)
    evidence = integrator.collect_release_gate_evidence(run, tmp_path, ledger)
    assert evidence["delivered_review_families"] == ["openai", "google"]
    assert evidence["delivered_review_family_unions"] == [["openai", "xai"], ["google"]]
    assert evaluate_release_gate_policy(json.loads(json.dumps(evidence)))["review_ok"]


@pytest.mark.parametrize("unions", [None, [], [[]], [["google"]], [["openai"], ["google"]], [["openai", "unknown"]]])
def test_release_gate_rejects_malformed_explicit_unions(unions: object) -> None:
    proof = dict(proof_ok=True, strict=True, risk_effective_final="high", review_task_id="r",
                 delivered_review_families=["openai"], review_verdicts=["pass"], author_families=["anthropic"])
    assert evaluate_release_gate_policy(proof)["allowed"]
    result = evaluate_release_gate_policy({**proof, "delivered_review_family_unions": unions})
    assert not result["allowed"] and not result["review_ok"]
    assert "invalid_review_family_unions" in result["blocking_reasons"]


@pytest.mark.parametrize(("risk", "unions", "count", "allowed"), [
    ("critical", [["openai", "google"], ["google"]], 1, False),
    ("critical", [frozenset({"openai", "xai"}), frozenset({"google"})], 2, True),
    ("high", [["openai", "anthropic"], ["google"]], 1, True),
    ("high", [["openai", "anthropic"], ["google", "anthropic"]], 0, False),
])
def test_release_gate_counts_disjoint_non_author_slots(risk: str, unions: object, count: int, allowed: bool) -> None:
    proof = dict(proof_ok=True, strict=True, risk_effective_final=risk, review_task_id="r",
                 delivered_review_families=["openai", "google"], review_verdicts=["pass", "pass"],
                 delivered_review_family_unions=unions, author_families=["anthropic"])
    result = evaluate_release_gate_policy(proof)
    assert result["allowed"] is result["review_ok"] is allowed
    assert result["delivery_gate"]["delivered_review_families"] == count
    assert "invalid_review_family_unions" not in result["blocking_reasons"]
    # JSON preserves list order. Only unordered frozensets need a sorted representation.
    canonical = json.dumps(proof, sort_keys=True, separators=(",", ":"), default=sorted)
    assert result["input_digest"] == hashlib.sha256(canonical.encode()).hexdigest()


@pytest.mark.parametrize(("gateway", "qualified", "expected"), [
    ("moonshot", True, "Pass"), ("google", True, "Unverified"), ("anthropic", False, "Unverified"),
])
def test_bugfix_forwards_gateway_union_to_critical_review(
    tmp_path: Path, gateway: str, qualified: bool, expected: str,
) -> None:
    ledger = Ledger(tmp_path / "ledger.db")
    writer = _evidence_row(ledger, tmp_path, 1, "anthropic", target=None)
    target = writer["task_id"]
    first = _evidence_row(ledger, tmp_path, 10, "openai", target=target, extra=(gateway,), diff_sha256="diff")
    second = _evidence_row(ledger, tmp_path, 20, "google", target=target, diff_sha256="diff")
    reviews, rounds = bugfix._reviews(
        [writer, first, second], TaskExecutionResult.model_validate_json(writer["result_json"]),
        run_row=ledger.get_run("union"), digest="candidate", review_digest="diff", spec_digest="spec",
        contract_digest="contract", policy_digest="policy", decisions={}, lineage_ids={target},
    )
    assert rounds == 2 and [r["reviewer_families"] for r in reviews] == [[gateway], []]
    assert [r["coverage_ok"] for r in reviews] == [qualified, True]
    result = bugfix_review.evaluate_bugfix_review(
        candidate_id="candidate", risk="critical", authors=["anthropic"], reviews=reviews,
        changes={"app.py": ["Fix validation"]}, changed_files=["app.py"], checks_passed=True,
        verification={"candidate_id": "candidate", "passed": ["reproduction"]}, round_count=rounds,
    )
    assert result["review"] == expected, result
    assert result["action"] == ("deliver" if expected == "Pass" else "review")


@pytest.mark.parametrize("change", [
    {"review_verdict": "fail"}, {"review_coverage_ok": False}, {"review_independence": "degraded"},
    {"family": ""}, {"family": None}, {"family": "unknown"},
])
def test_projection_legacy_shadow_veto_keeps_latest_row_visible(change: dict[str, Any]) -> None:
    gate = _gate()
    older = _review_row("old", created_at=_at(1))
    newer = _review_row("new", created_at=_at(2), observed_changes=change)
    assert mission_view._latest_reviews_by_family(gate, [older]) == {
        "reviewer": {"task_id": "old", "verdict": "pass", "coverage_ok": True, "passed": True},
    }  # Legacy rows have no review_independence stamp.
    rows = [newer, older]
    latest = mission_view._latest_reviews_by_family(gate, rows, strict_contract=False)
    assert latest["reviewer"]["task_id"] == "new"
    assert not mission_view._strict_independent_review_ok(gate, rows)
    assert mission_view.project_review_convergence(_convergence(), gate, rows, raw_rounds=_raw_rounds()) == _convergence()


@pytest.mark.parametrize("strict", [True, False])
def test_projection_ignores_author_gateway_even_for_legacy_veto(strict: bool) -> None:
    older = _review_row("old", created_at=_at(1))
    newer = _review_row("new", created_at=_at(2), observed_changes={
        "author_families": [" Author "], "review_verdict": "fail",
    })
    latest = mission_view._latest_reviews_by_family(_gate(), [older, newer], strict_contract=strict)
    assert latest == {"reviewer": {"task_id": "old", "verdict": "pass", "coverage_ok": True, "passed": True}}


def test_projection_requires_aligned_and_authentic_gate_unions() -> None:
    latest = mission_view._latest_reviews_by_family(_gate(), [_review_row()])
    unions = {"reviewer": frozenset({"reviewer", "google"})}
    gate = _gate(delivered_review_families=["reviewer"], review_verdicts=["pass"])
    consistent = mission_view._gate_review_lists_consistent
    assert consistent(gate, latest, unions)
    assert consistent(dict(gate, delivered_review_family_unions=[["google", "reviewer"]]), latest, unions)
    for malformed in (None, [], [[]], [["google"]], [["reviewer"]], [["reviewer", "xai"]]):
        assert not consistent(dict(gate, delivered_review_family_unions=malformed), latest, unions)
        assert not consistent(_gate(delivered_review_family_unions=malformed), latest, unions)


@pytest.mark.parametrize("overlap", [True, False])
def test_critical_projection_distinguishes_partial_quorum_from_completed_review(overlap: bool) -> None:
    gateway = "google" if overlap else "xai"
    tasks = [_review_row("a", "openai", observed_changes={"author_families": [gateway]}),
             _review_row("b", "google")]
    gate = _gate(required_review_families=2, delivered_review_families=["openai", "google"],
                 review_verdicts=["pass", "pass"], delivered_review_family_unions=[["openai", gateway], ["google"]])
    assert mission_view._strict_independent_review_ok(gate, tasks) is (not overlap)
    # A verified round and an incomplete but clean quorum both suppress a stale cap. With
    # review_ok=False only the partial-quorum exception can suppress it.
    assert mission_view.project_review_convergence(_convergence(), gate, tasks, raw_rounds=_raw_rounds()) is None
    gate["review_ok"] = False
    projected = mission_view.project_review_convergence(_convergence(), gate, tasks, raw_rounds=_raw_rounds())
    assert projected == (None if overlap else _convergence())


@pytest.mark.parametrize(("change", "veto"), [
    ({}, False), ({"review_verdict": "fail"}, True), ({"review_coverage_ok": False}, True),
    ({"review_verdict": "unverified"}, True), ({"review_coverage_ok": None}, False),
])
def test_degraded_shadow_keeps_release_and_projection_aligned(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: dict[str, Any], veto: bool,
) -> None:
    ledger, run, binding = _verified_gate(tmp_path, monkeypatch)
    _evidence_row(ledger, tmp_path, 25, "moonshot", **binding)
    _evidence_row(ledger, tmp_path, 30, "moonshot", review_independence="degraded", **binding, **change)
    _evidence_row(ledger, tmp_path, 40, "google", review_independence="degraded", review_verdict="fail",
                  extra=(" Anthropic ",), **binding)
    evidence = integrator.collect_release_gate_evidence(run, tmp_path, ledger)
    assert evidence["delivered_review_families"] == ["openai", "google"]
    assert evidence["delivered_review_family_unions"] == [["openai", "xai"], ["google"]]
    assert evidence["review_verdicts"] == ["pass", "pass"]
    assert evidence["active_failures"].count("non_independent_review_failed") == int(veto)
    policy = evaluate_release_gate_policy(evidence)
    assert policy["review_ok"] is not veto
    rows = ledger.list_tasks("union")
    gate = _gate(**{**evidence, "required_review_families": 2, "review_ok": True, "active_failures": []})
    latest = mission_view._latest_reviews_by_family(gate, rows)
    assert list(latest) == ["openai", "google"] and evidence["review_task_id"] == latest["openai"]["task_id"]
    assert mission_view._strict_independent_review_ok(gate, rows) is not veto


@pytest.mark.parametrize(("family", "observed", "verdict"), [
    ("", "", "fail"), ("xai", "google", "fail"), ("xai", "unknown", "pass"),
])
def test_ineligible_extras_never_consume_slots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, family: str, observed: str, verdict: str,
) -> None:
    ledger, run, binding = _verified_gate(tmp_path, monkeypatch)
    row = _evidence_row(ledger, tmp_path, 30, "xai", review_verdict=verdict, **binding)
    payload = json.loads(row["result_json"])
    payload["observed"]["family"] = observed
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET family=?, result_json=? WHERE task_id=?", (family, json.dumps(payload), row["task_id"]))
    evidence = integrator.collect_release_gate_evidence(run, tmp_path, ledger)
    assert evidence["review_verdicts"] == ["pass", "pass"]
    assert evaluate_release_gate_policy(evidence)["review_ok"] is (verdict == "pass")
    extra = _review_row("extra", family, observed_family=observed, observed_changes={"review_verdict": verdict})
    assert not mission_view._strict_independent_review_ok(_gate(), [_review_row(), extra])


@pytest.mark.parametrize(("config", "requested", "wire", "canonical"), [
    ({"effort_map": {"XHIGH": " HiGh "}}, "XHigh", "HiGh", "high"),
    ({"effort_map": {"XHIGH": "vendor"}}, "xhigh", "vendor", "xhigh"),
    ({"effort_map": {"fast": "vendor"}}, "fast", "vendor", None),
    ({"effort_map": {"high": "vendor"}}, "xhigh", "vendor", "high"),
    ({"effort_map": {"high": "MAX"}}, "xhigh", "MAX", "max"),
    ({"effort_map": {"high": None}}, "xhigh", None, None),
    ({"effort_map": {"high": " "}}, "high", None, None),
    ({"efforts": ["HIGH"]}, "xhigh", "HIGH", "high"),
    ({"efforts": ["HIGH"]}, "vendor", None, None),
    ({"efforts": ["Vendor"]}, "vendor", "Vendor", None),
    ({"default_effort": "MAX"}, "default", "MAX", "max"),
    ({}, "Custom", "Custom", None), ({}, " XHIGH ", "XHIGH", "xhigh"),
])
def test_generic_wire_and_canonical_efforts(
    tmp_path: Path, config: dict[str, Any], requested: str, wire: str | None, canonical: str | None,
) -> None:
    agent = _make_agent("proxy", "openai", "gpt-5.4")
    agent.efforts = []
    adapter = GenericCLIAdapter("proxy", dict(config, effort_flag="--level="))
    resolved, notes = adapter._resolve_effort(requested, agent)
    assert resolved == wire
    spec = adapter.build_invocation(agent=agent, brief=TaskBrief(goal="Check"), prompt_text="", cwd=tmp_path,
                                    attempt_dir=tmp_path, model=None, effort=requested, resume_session_id=None,
                                    fallback_write_sandbox=False)
    assert spec.notes == notes and spec.effort_reported and spec.effective_effort == canonical
    assert spec.argv == [agent.selected_binary, *([f"--level={wire}"] if wire else [])]


def test_effort_requires_delivery_and_honors_aliases(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    agent = _make_agent("proxy", "openai", "gpt-5.4")
    kwargs: dict[str, Any] = dict(agent=agent, brief=TaskBrief(goal="Check"), prompt_text="", cwd=tmp_path,
                                  attempt_dir=tmp_path, model=None, resume_session_id=None, fallback_write_sandbox=False)
    for value, expected in [(" XHIGH ", "xhigh"), (" DEFAULT ", None), (" ", None), (None, None)]:
        spec = OmpAdapter().build_invocation(**kwargs, effort=value)
        assert spec.effort_reported and spec.effective_effort == expected
        assert [a for a in spec.argv if a.startswith("--thinking=")] == (["--thinking=xhigh"] if expected else [])
    key = "OB_TEST_EFFORT"
    monkeypatch.delenv(key, raising=False)
    for config in ({}, {"effort_env": "PATH"}, {"effort_flag": " "}):
        spec = GenericCLIAdapter("proxy", config).build_invocation(**kwargs, effort="xhigh")
        assert spec.effort_reported and spec.effective_effort is None
    adapter = GenericCLIAdapter("proxy", {"effort_env": key})
    for overrides in ({}, {key: "xhigh"}, {key: "high"}, {key.lower(): "xhigh"}):
        spec = adapter.build_invocation(**kwargs, effort="xhigh", env_overrides=overrides)
        delivered = not overrides or runner._env_lookup_case_aware(overrides, key) == "xhigh"
        assert (spec.effective_effort, spec.effort_env_key, spec.effort_env_value) == (
            ("xhigh", key, "xhigh") if delivered else (None, None, None)
        )
    adapter.config["effort_flag"] = "--level"
    spec = adapter.build_invocation(**kwargs, effort="xhigh", env_overrides={key: "low"})
    assert spec.effective_effort == "xhigh" and spec.effort_env_key is spec.effort_env_value is None
    env = {key: "xhigh"}
    runner._update_env_case_aware(env, {key.lower(): "low"})
    assert env == ({key.lower(): "low"} if os.name == "nt" else {key: "xhigh", key.lower(): "low"})


@pytest.mark.parametrize("wrapup", [False, True])
def test_critical_checks_final_env_before_each_spawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, wrapup: bool,
) -> None:
    paths, _, _ = _setup_env(monkeypatch, [_make_agent("codex", "openai", "gpt-5.4")])
    repo = tmp_path / "repo"
    repo.mkdir()
    prepared = _prep("floor", "floor", repo, "Check", agent="codex", risk=RiskLevel.CRITICAL, effort="xhigh",
                     role="explore", tool_budget_mode="strict", max_tool_calls=1, timeout_s=300)
    assert prepared["ok"], prepared
    key = "OB_TEST_LEVEL"
    hydration = runner.HydrationResult(extra_env={key.lower() if os.name == "nt" else key: "low"})
    monkeypatch.setattr(runner, "HydrationResult", lambda **kw: hydration)
    monkeypatch.setattr(runner, "hydrate_workspace", lambda **kw: hydration)
    events = [{"type": "thread.started", "thread_id": "session"},
              {"type": "item.completed", "item": {"type": "agent_message", "text": "raw notes"}},
              {"type": "item.started", "item": {"type": "command_execution", "id": "call-0"}}]
    script = "".join(f"print({json.dumps(event)!r}, flush=True)\n" for event in events) + "import time; time.sleep(10)"

    def build(self: CodexAdapter, *, cwd: Path, attempt_dir: Path, **kw: Any) -> InvocationSpec:
        env_only = not wrapup or attempt_dir.name == "wrapup"
        return InvocationSpec([sys.executable, "-I", "-c", script], cwd, {**os.environ, key: "xhigh"}, b"",
                              effective_effort=" XHIGH ", effort_reported=True,
                              effort_env_key=key if env_only else None, effort_env_value="xhigh" if env_only else None)

    monkeypatch.setattr(CodexAdapter, "build_invocation", build)
    spawn = Mock(wraps=runner.spawn_managed_process)
    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    result = runner.execute_task(prepared["task_id"], paths=paths)
    obs = result.observed
    assert spawn.call_count == int(wrapup)
    if wrapup:
        assert obs.effort == "xhigh" and obs.rounds_total == obs.rounds_missing_usage == 1
        assert obs.tool_budget and obs.tool_budget.wrapup_failure_reason == "build_error"
        assert "selected 'none'" in (obs.tool_budget.wrapup_failure_detail or "")
    else:
        assert obs.effort is None and obs.failure_kind == FailureKind.PERMISSION_BLOCKED
        assert "selected 'none'" in obs.failure_detail


def test_redaction_corrupt_flag_never_falls_back_or_rewrites(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    paths, ledger, run, _ = _redaction_candidates(tmp_path, monkeypatch, "Compare")
    pack, meta = blind_review.build_competing_group_blind_pack(run, group_name=_ARENA_GROUP, ledger=ledger, paths=paths)
    flag = meta.with_name("spec_redaction.json")
    valid = json.loads(flag.read_bytes())
    assert not pack.spec_redacted and not blind_review.pack_spec_redacted(pack.pack_path)
    raw = json.dumps(valid)
    for bad in [
        "{", "[]", "{}", raw + " " * 4096, raw[:-1] + ', "spec_redacted": false}',
        raw[:-1] + ', "extra": NaN}', raw[:-1] + ', "extra": Infinity}',
        *(json.dumps(dict(valid, schema_version=v)) for v in (True, 0, 1.0, "1")),
        *(json.dumps(dict(valid, spec_redacted=v)) for v in (None, 0, "false")),
        json.dumps(dict(valid, arena_binding_sha256="0" * 64)),
    ]:
        flag.write_text(bad, encoding="utf-8")
        assert blind_review.pack_spec_redacted(pack.pack_path, objective="Compare"), bad
    rebuilt, same_meta = blind_review.build_competing_group_blind_pack(run, group_name=_ARENA_GROUP, ledger=ledger, paths=paths)
    assert rebuilt.spec_redacted and same_meta == meta and flag.read_text(encoding="utf-8") == bad


def test_redaction_requires_safe_snapshot_and_sidecar(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ref = tmp_path / "reviews" / "pack.md"
    ref.parent.mkdir()
    sidecar = blind_review.pack_manifest_path(ref)
    binding = "a" * 64
    assert not blind_review.pack_spec_redacted(ref)
    assert not blind_review.pack_spec_redacted(None, run_dir=tmp_path, binding="invalid")
    sidecar.write_text("{", encoding="utf-8")
    assert blind_review.pack_spec_redacted(ref)
    sidecar.write_text(json.dumps({"arena_binding_sha256": binding}), encoding="utf-8")
    assert blind_review.pack_spec_redacted(ref)
    snapshot = tmp_path / "arena" / "snapshots" / binding
    snapshot.mkdir(parents=True)
    assert blind_review.pack_spec_redacted(ref)  # Missing legacy metadata.
    flag = snapshot / "spec_redaction.json"
    flag.write_text(json.dumps(dict(schema_version=1, arena_binding_sha256=binding, spec_redacted=False)), encoding="utf-8")
    assert not blind_review.pack_spec_redacted(ref)
    for linked in (tmp_path, ref.parent, snapshot.parent.parent, snapshot.parent, snapshot):
        monkeypatch.setattr(blind_review, "_is_link_fail_closed", lambda path: path == linked)
        assert blind_review.pack_spec_redacted(ref)
    monkeypatch.setattr(blind_review, "_is_link_fail_closed", lambda path: False)
    original = Path.lstat

    def denied(path: Path) -> os.stat_result:
        if path == sidecar:
            raise PermissionError
        return original(path)

    monkeypatch.setattr(Path, "lstat", denied)
    with pytest.raises(ValueError, match="arena_binding_lost"):
        blind_review.arena_ref_binding(tmp_path, ref)
    assert blind_review.pack_spec_redacted(ref)


@pytest.mark.parametrize(("raw", "expected"), [
    (" ./src/a.py:2,9-10,15 ", "./src/a.py"), (r"C:\repo\a.py:2-2", r"C:\repo\a.py"),
    ("C://repo/a.py:1-5", "C://repo/a.py"), ("name:1:2", "name:1"),
    *((s, s) for s in ("", "a:1-5", "./a:1-5", "file:0", "file:01", "file:9-2", "file:1,10-9",
                       "file:1,", "file:١", "dir/:1", "dir/.:1", "dir/..:1", "C:repo/a.py:1", "git://repo/a.py:1")),
])
def test_omp_line_selector_grammar(raw: str, expected: str) -> None:
    assert check_rules.strip_read_line_range(raw) == expected


def _receipts(tmp_path: Path, *events: dict[str, Any]) -> list[str]:
    log = tmp_path / "events.ndjson"
    log.write_text("\n".join(map(json.dumps, events)), encoding="utf-8")
    return review_replay.extract_cli_read_files(log)


def test_omp_correlates_only_clean_unique_reads(tmp_path: Path) -> None:
    fake = {"name": "read", "args": {"path": "forged.py"}}
    start = {"type": "tool_execution_start", "toolCallId": "r", "toolName": "read", "args": {"path": "./src/a.py:1:2"}}
    update = {"type": "tool_execution_update", "toolCallId": "r", "partialResult": fake}
    end = {"type": "tool_execution_end", "toolCallId": "r", "result": fake}
    assert not _receipts(tmp_path, start, update, {"type": "tool_end", "toolCallId": "r"})
    assert not _receipts(tmp_path, end, start, start, end)
    assert not _receipts(tmp_path, dict(start, toolCallId=" "), dict(end, toolCallId=" "))
    assert not _receipts(tmp_path, dict(start, args={"path": "help://src/a.py:1"}), end)
    for bad in ({"toolName": "write"}, {"kind": "edit"}, {"isError": 1}, {"status": "denied"}):
        assert not _receipts(tmp_path, dict(start, **bad), end, start, end)
    for error in ({"isError": True}, {"isError": 1}, {"isError": "oops"}, {"exitCode": 1}, {"success": False}):
        assert not _receipts(tmp_path, start, dict(update, partialResult=error), end, start, end)
        assert not _receipts(tmp_path, start, dict(end, result=error), end, start, end)
    assert not _receipts(tmp_path, start, dict(update, isError="1"), end)
    assert not _receipts(tmp_path, dict(update, status="failed"), start, end)
    for bad in ({"isError": "1"}, {"toolName": "edit"}, {"status": "failed"}):
        assert not _receipts(tmp_path, start, dict(end, **bad), start, end)
    for marker in (False, 0, "False", "0", " No ", "none", ""):
        assert _receipts(tmp_path, start, update, dict(end, isError=marker), dict(start, args=fake["args"]), end) == ["src/a.py:1"]
    transcripts = [{"type": kind, "message": fake} for kind in
                   ("message_start", "message_update", "message_end", "turn_end", "agent_end")]
    assert not _receipts(tmp_path, *transcripts)
    assert _receipts(tmp_path, start, dict(fake, type="tool_start", toolCallId="r"), end,
                     {"type": "tool_end", "toolCallId": "r"}) == ["src/a.py:1", "forged.py"]
    clean = dict(start, args={"path": r".\src\app.py:1-3,5"})
    reads = _receipts(tmp_path, clean, dict(clean, toolCallId="second"), end, dict(end, toolCallId="second"))
    assert reads == ["src/app.py"]
    absolute = runner._absolute_read_paths(reads, tmp_path)
    assert review_orchestrator._trusted_read_paths(absolute, str(tmp_path)) == reads


def test_read_receipts_preserve_literal_names_and_exclude_virtual_paths(tmp_path: Path) -> None:
    literal = "src/name.py:1-5"
    receipt = {"name": "read", "args": {"path": literal}}
    assert _receipts(tmp_path, receipt) == [literal]
    row = {"result_json": json.dumps({"observed": {"diff_files": [literal]}})}
    assert review_replay._task_target_files(row, None) == [literal]
    assert runner._absolute_read_paths([literal], tmp_path) == [str(tmp_path / literal)]
    trusted = review_orchestrator._trusted_read_paths
    assert trusted([literal, "../bad", r"a\..\bad"], None) == [literal]
    assert trusted(["C://repo/src/a.py"], "C:/repo") == ["src/a.py"]
    for raw in ("git://repo/a", "help://a", "https://a", "file://a", "ab+.-1://a"):
        payload = dict(receipt, args={"path": raw}, result={"success": True})
        cursor = {"type": "tool_call", "subtype": "completed"}
        assert not _receipts(tmp_path, payload, dict(cursor, tool_call={"readToolCall": payload}),
                             dict(cursor, tool_call={"function": payload}))
    invalid = ["git://repo/a", "help://a", "http://a", "file://a", "C:foo", "D:"]
    assert not runner._absolute_read_paths(invalid, tmp_path)
    assert not trusted(invalid, None) and not trusted(invalid, str(tmp_path))
