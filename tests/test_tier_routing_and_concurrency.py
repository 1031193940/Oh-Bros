"""Wave 2 Track 3 suite: multi-model tier routing, provider-channel isolation, elastic FIFO concurrency,
cross-run safety, Player-Coach `workspace_diff` blind review, and MCP server hardening (<=4 KiB budgets).

All tests are hermetic (tmp_path data/config/cache/worktree roots, built-in CLI locators stubbed out, cwd moved
into tmp_path), deterministic (breakers/leases are written explicitly, no live model calls) and Windows-safe.
Cross-track interfaces (Track 1 router/discovery, Track 2 ledger/runner/integrator) are imported lazily inside the
tests so a missing symbol fails only the test that needs it instead of the whole module.
"""

from __future__ import annotations

import inspect
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest
import yaml

from oh_bros import cli, mcp_server
from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AuthState,
    BreakerState,
    CircuitBreakerRecord,
    CredentialStatus,
    DecisionKind,
    ExecutorKind,
    FailureKind,
    HealthLevel,
    ModelOption,
    ModelTier,
    RiskLevel,
    TaskBrief,
    TaskRole,
    TaskState,
    utc_now_iso,
)
from oh_bros.discovery import engine as engine_mod
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths
from oh_bros.routing.circuit_breaker import CircuitBreakerManager
from oh_bros.routing.router import Router
from oh_bros.storage.artifacts import ARTIFACT_MAX_BYTES, MCP_MAX_BYTES
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger

IS_WINDOWS = os.name == "nt"
HAS_GIT = shutil.which("git") is not None
FAR_FUTURE = "2999-01-01T00:00:00+00:00"


# ─────────────────────────────────────────────────────────────────────────────
# Shared fixtures & helpers
# ─────────────────────────────────────────────────────────────────────────────


@pytest.fixture()
def oh_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> OhBrosPaths:
    """Hermetic Oh-Bros environment; built-in CLI locators return nothing (no real agents leak in)."""
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(tmp_path / "wt"))
    monkeypatch.setenv("DSH_HOME", str(tmp_path / "dsh_home"))
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex_home"))
    monkeypatch.delenv("OH_BROS_DEPTH", raising=False)
    monkeypatch.delenv("OH_BROS_ALLOW_WORKTREE_HOST", raising=False)
    monkeypatch.delenv("PLUGIN_DATA", raising=False)
    for name in (
        "locate_claude_code", "locate_codex", "locate_deepseek_harness",
        "locate_kimi_code", "locate_cursor_agent", "locate_antigravity", "locate_omp",
    ):
        monkeypatch.setattr(engine_mod, name, lambda *_a, **_k: [])
    monkeypatch.chdir(tmp_path)
    paths = resolve_paths()
    ensure_dirs(paths)
    return paths


def _nbytes(raw: str) -> int:
    return len(raw.encode("utf-8"))


def _opt(
    slug: str,
    *,
    provider: str,
    channel: str,
    family: str,
    tier: ModelTier,
    credential: CredentialStatus = CredentialStatus.PRESENT,
    tier_src: str = "rule",
) -> ModelOption:
    return ModelOption(
        slug=slug,
        provider=provider,
        provider_channel=channel,
        family=family,
        tier=tier,
        tier_src=tier_src,
        credential=credential,
        efforts=["low", "medium", "high"],
    )


def _agent(
    agent_id: str,
    family: str,
    options: list[ModelOption],
    *,
    vendor: str | None = None,
    executor: ExecutorKind = ExecutorKind.CLI,
    caps: tuple[str, ...] = ("code_read", "code_write"),
    default_model: str | None = None,
) -> AgentRecord:
    return AgentRecord(
        agent_id=agent_id,
        display_name=agent_id,
        vendor=vendor or family,
        family=family,
        executor=executor,
        capabilities=list(caps),
        selected_binary=sys.executable,
        selected_entry_type="exe",
        version="1.0.0",
        health=HealthLevel.L3,
        auth_state=AuthState.VERIFIED,
        provider_channel=options[0].provider_channel,
        default_model=default_model or options[0].slug,
        models=[o.slug for o in options],
        model_options=options,
        efforts=["low", "medium", "high"],
    )


def _tri_agent(agent_id: str = "tri", family: str = "anthropic", channel: str = "anthropic:default") -> AgentRecord:
    provider = channel.split(":", 1)[0]
    return _agent(
        agent_id,
        family,
        [
            _opt("claude-opus-9-9", provider=provider, channel=channel, family=family, tier=ModelTier.FLAGSHIP),
            _opt("claude-sonnet-9-9", provider=provider, channel=channel, family=family, tier=ModelTier.WORKHORSE),
            _opt("claude-haiku-9-9", provider=provider, channel=channel, family=family, tier=ModelTier.FAST),
        ],
    )


def _dsh_multi_provider() -> AgentRecord:
    return _agent(
        "deepseek-harness",
        "deepseek",
        [
            _opt("claude-opus-5.5", provider="github-copilot", channel="github-copilot:default",
                 family="anthropic", tier=ModelTier.FLAGSHIP),
            _opt("deepseek-reasoner", provider="deepseek-official", channel="deepseek-official:default",
                 family="deepseek", tier=ModelTier.FLAGSHIP),
            _opt("gpt-9.1-sol", provider="openai-compat", channel="openai-compat:default",
                 family="openai", tier=ModelTier.WORKHORSE, credential=CredentialStatus.MISSING),
        ],
        vendor="deepseek",
        default_model="deepseek-reasoner",
    )


def _channel_key(channel: str, agent_id: str = "deepseek-harness") -> str:
    from oh_bros.routing import circuit_breaker as cb

    fn = cb.channel_breaker_key
    if len(inspect.signature(fn).parameters) >= 2:
        return str(fn(agent_id, channel))
    return str(fn(channel))


def _open_breaker(ledger: Ledger, key: str, kind: FailureKind = FailureKind.QUOTA_EXHAUSTED) -> None:
    ledger.save_breaker(
        CircuitBreakerRecord(
            key=key,
            state=BreakerState.OPEN,
            failure_kind=kind,
            reason=f"{kind.value}: simulated outage",
            opened_at=utc_now_iso(),
            cooldown_until=FAR_FUTURE,
        )
    )


def _brief(
    role: TaskRole = TaskRole.IMPLEMENT,
    risk: RiskLevel = RiskLevel.MEDIUM,
    *,
    access: AccessMode = AccessMode.READ_ONLY,
    **kw: Any,
) -> TaskBrief:
    return TaskBrief(role=role, risk=risk, goal="tier routing goal", access=access, **kw)


def _write_yaml(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data, allow_unicode=True, sort_keys=False), encoding="utf-8")


def _custom_agents(paths: OhBrosPaths, agents: dict[str, dict[str, Any]]) -> None:
    _write_yaml(paths.config_dir / "custom_agents.yaml", {"agents": agents})


def _mock_cli(family: str, *, models: list[str] | None = None, vendor: str = "mock") -> dict[str, Any]:
    cfg: dict[str, Any] = {
        "display_name": f"Mock {family}",
        "vendor": vendor,
        "family": family,
        "command": sys.executable,
        "args": ["-c", "print('## Status\\ndone\\n## Summary\\nok')"],
        "capabilities": ["code_read", "code_write"],
    }
    if models:
        cfg["models"] = models
    return cfg


def _prep_row(
    ledger: Ledger,
    run_id: str,
    request_id: str,
    *,
    agent_id: str = "native:research",
    family: str = "google",
    project_root: str | None = None,
    **brief_kw: Any,
) -> dict[str, Any]:
    brief_kw.setdefault("role", TaskRole.EXPLORE)
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id=request_id,
        project_root=project_root or str(Path.cwd()),
        brief=TaskBrief(goal=f"goal {request_id}", **brief_kw),
        agent_id=agent_id,
        family=family,
        model=None,
        effort=None,
    )
    return row


def _prep(ledger: Ledger, run_id: str, request_id: str, **kwargs: Any) -> str:
    return str(_prep_row(ledger, run_id, request_id, **kwargs)["task_id"])


def _git(cwd: Path, *args: str) -> str:
    res = subprocess.run(
        ["git", "-c", "user.name=Test", "-c", "user.email=test@example.com", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    return res.stdout


# ─────────────────────────────────────────────────────────────────────────────
# 1. 4 KiB discover budget torture test + roster_ref pagination
# ─────────────────────────────────────────────────────────────────────────────


def _torture_roster() -> list[AgentRecord]:
    summarize = getattr(engine_mod, "summarize_models_by_tier", None)
    long_tail = "-preview-2031-12-31-extended-context-ultra"
    codex_opts = []
    for i in range(14):
        tier = (ModelTier.FLAGSHIP, ModelTier.WORKHORSE, ModelTier.FAST)[i % 3]
        word = {ModelTier.FLAGSHIP: "max", ModelTier.WORKHORSE: "sol", ModelTier.FAST: "mini"}[tier]
        codex_opts.append(
            _opt(f"gpt-9.{i}-{word}{long_tail}-{i:02d}", provider="openai", channel="openai:default",
                 family="openai", tier=tier)
        )
    dsh_opts = [
        _opt("claude-opus-5.5" + long_tail, provider="github-copilot", channel="github-copilot:default",
             family="anthropic", tier=ModelTier.FLAGSHIP),
        _opt("gpt-9.1-sol" + long_tail, provider="github-copilot", channel="github-copilot:default",
             family="openai", tier=ModelTier.WORKHORSE),
        _opt("deepseek-reasoner" + long_tail, provider="deepseek-official", channel="deepseek-official:default",
             family="deepseek", tier=ModelTier.FLAGSHIP),
        _opt("deepseek-flash" + long_tail, provider="deepseek-official", channel="deepseek-official:default",
             family="deepseek", tier=ModelTier.FAST),
        _opt("claude-sonnet-5" + long_tail, provider="bedrock", channel="bedrock:work",
             family="anthropic", tier=ModelTier.WORKHORSE),
    ]
    claude_opts = [
        _opt(f"claude-{name}-9-9{long_tail}", provider="anthropic", channel="anthropic:default",
             family="anthropic", tier=tier)
        for name, tier in (("opus", ModelTier.FLAGSHIP), ("sonnet", ModelTier.WORKHORSE), ("haiku", ModelTier.FAST))
    ]
    cjk_score = {
        role: {"passed": 7, "total": 9, "备注": "中文评分说明" * 6, "avg_duration_s": 12.5}
        for role in ("explore", "design", "implement", "verify_review")
    }
    records = [
        _agent("codex", "openai", codex_opts),
        _agent("deepseek-harness", "deepseek", dsh_opts, default_model=dsh_opts[2].slug),
        _agent("claude-code", "anthropic", claude_opts),
        _agent("自定义-中文-agent", "openai", [codex_opts[1]]),
        _agent("native:research", "google",
               [_opt("host-default", provider="google", channel="google:default", family="google",
                     tier=ModelTier.WORKHORSE, credential=CredentialStatus.VERIFIED)],
               executor=ExecutorKind.NATIVE, caps=("code_read", "web")),
        _agent("native:self", "google",
               [_opt("host-default", provider="google", channel="google:default", family="google",
                     tier=ModelTier.WORKHORSE, credential=CredentialStatus.VERIFIED)],
               executor=ExecutorKind.NATIVE),
    ]
    for rec in records:
        rec.display_name = f"{rec.agent_id} 显示名称" * 5
        rec.notes = ["中文备注：这是一个很长的说明，用于压力测试。" * 8]
        rec.scorecard = cjk_score
        rec.capabilities = [*rec.capabilities, "shell", "resume", "office", "python", "node", "sandbox"]
        rec.env_keys = ["OPENAI_API_KEY"] if rec.agent_id == "codex" else []
        if summarize is not None:
            rec.models_by_tier = summarize(rec.model_options)
    records[2].breaker = CircuitBreakerRecord(
        key="account:anthropic:default",
        state=BreakerState.OPEN,
        failure_kind=FailureKind.AUTH_EXPIRED,
        reason="401 unauthorized",
        remediation="请重新运行 `claude login` 并刷新 Bedrock 凭据。" * 10,
        cooldown_until=None,
    )
    return records


def test_discover_4kib_budget_torture_and_roster_pagination(
    oh_env: OhBrosPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    records = _torture_roster()
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **_kw: [r.model_copy(deep=True) for r in records])

    raw = mcp_server.oh_bros_discover()
    assert _nbytes(raw) <= MCP_MAX_BYTES, _nbytes(raw)
    data = json.loads(raw)
    assert data["ok"] is True and data["count"] == 6
    assert "_truncated" not in data, "cap_mcp_json had to drop agents: the degradation ladder is insufficient"
    assert data.get("truncated") is True
    ids = [a["id"] for a in data["agents"]]
    assert ids == [r.agent_id for r in records]

    by_id = {a["id"]: a for a in data["agents"]}
    assert set(by_id["codex"]["tiers"]) == {"flagship", "workhorse", "fast"}
    assert set(by_id["claude-code"]["tiers"]) == {"flagship", "workhorse", "fast"}
    assert {"flagship", "fast"} <= set(by_id["deepseek-harness"]["tiers"])
    for agent in data["agents"]:
        assert agent["health"] and agent["channels"], agent
        assert "score" not in agent and "caps" not in agent and "probes" not in agent
    assert set(by_id["deepseek-harness"]["channels"]) >= {"github-copilot:default", "deepseek-official:default"}
    # Breaker-open claude-code is never advertised as a healthy route
    assert by_id["claude-code"]["channels"]["anthropic:default"] != "ok"

    fam = data["fam"]
    assert any(ref.startswith("deepseek-harness@github-copilot") for ref in fam["anthropic"])
    assert any(ref.startswith("deepseek-harness@deepseek-official") for ref in fam["deepseek"])
    assert not any(ref.startswith("claude-code@") for ref in fam.get("anthropic", []))
    assert "google" in fam

    roster_ref = data["roster_ref"]
    assert roster_ref and Path(roster_ref).is_file()
    full = json.loads(Path(roster_ref).read_text(encoding="utf-8"))
    codex_full = next(a for a in full["agents"] if a["agent_id"] == "codex")
    assert len(codex_full["model_options"]) == 14
    assert "credential_fingerprint" not in codex_full and codex_full["env_keys"] == ["OPENAI_API_KEY"]

    # Paginate the FULL roster through the guarded artifact tool
    offset: int | None = 0
    chunks: list[str] = []
    seen = pages = 0
    while offset is not None and pages < 300:
        page_raw = mcp_server.oh_bros_artifact(roster_ref, offset=offset, limit=3200)
        assert _nbytes(page_raw) <= MCP_MAX_BYTES
        page = json.loads(page_raw)
        assert page["ok"] is True and page["exists"] is True and page["bytes_read"] > 0
        chunks.append(page["content"])
        seen += page["bytes_read"]
        pages += 1
        offset = page["next_offset"]
    assert seen == Path(roster_ref).stat().st_size and pages > 1
    assert records[0].model_options[-1].slug in "".join(chunks)


def test_discover_probe_and_reset_are_recursion_guarded(
    oh_env: OhBrosPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    called: list[str] = []
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kw: called.append(kw.get("mode")) or [])
    monkeypatch.setenv("OH_BROS_DEPTH", "1")
    for kwargs in ({"probe": True}, {"reset_breaker": "all"}):
        data = json.loads(mcp_server.oh_bros_discover(**kwargs))
        assert data["ok"] is False and "Recursion" in data["error"]
    assert called == []
    # Plain quick discovery stays read-only and allowed inside workers
    assert json.loads(mcp_server.oh_bros_discover())["ok"] is True


# ─────────────────────────────────────────────────────────────────────────────
# 2. 3-layer version-agnostic tier classifier
# ─────────────────────────────────────────────────────────────────────────────


def test_tier_classifier_explicit_rule_inferred_layers() -> None:
    from oh_bros.discovery.engine import classify_model_tier

    prefs = {"model_tiers": {"claude-opus-9-9": "fast"}}
    assert classify_model_tier("claude-opus-9-9", preferences=prefs) == (ModelTier.FAST, "explicit")

    expected = {
        "claude-opus-9-9": ModelTier.FLAGSHIP,
        "gpt-9.1-sol": ModelTier.WORKHORSE,
        "gemini-5-flash": ModelTier.FAST,
        "deepseek-reasoner": ModelTier.FLAGSHIP,
        "gpt-7-mini": ModelTier.FAST,
        "claude-haiku-12": ModelTier.FAST,
    }
    for slug, tier in expected.items():
        assert classify_model_tier(slug) == (tier, "rule"), slug
        # Explicit overrides for OTHER slugs never leak onto rule-classified slugs
        if slug not in prefs["model_tiers"]:
            assert classify_model_tier(slug, preferences=prefs) == (tier, "rule"), slug

    assert classify_model_tier("acme-quantum-coder-7") == (ModelTier.WORKHORSE, "inferred")


# ─────────────────────────────────────────────────────────────────────────────
# 3. role x risk tier routing, pin semantics, escalation
# ─────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "role, risk, expected",
    [
        (TaskRole.EXPLORE, RiskLevel.LOW, ModelTier.WORKHORSE),
        (TaskRole.EXPLORE, RiskLevel.MEDIUM, ModelTier.WORKHORSE),
        (TaskRole.EXPLORE, RiskLevel.HIGH, ModelTier.FLAGSHIP),
        (TaskRole.DESIGN, RiskLevel.LOW, ModelTier.FLAGSHIP),
        (TaskRole.IMPLEMENT, RiskLevel.MEDIUM, ModelTier.FLAGSHIP),
        (TaskRole.IMPLEMENT, RiskLevel.HIGH, ModelTier.FLAGSHIP),
    ],
)
def test_role_risk_tier_matrix(oh_env: OhBrosPaths, role: TaskRole, risk: RiskLevel, expected: ModelTier) -> None:
    router = Router(Ledger(oh_env.db_path), paths=oh_env)
    decision = router.route(_brief(role, risk), [_tri_agent()])
    assert decision.selected_agent is not None, decision.degraded_reason
    assert decision.selected_tier == expected.value
    tier_slug = {ModelTier.FLAGSHIP: "opus", ModelTier.WORKHORSE: "sonnet", ModelTier.FAST: "haiku"}[expected]
    assert tier_slug in (decision.selected_model or "")
    assert decision.selected_provider_channel == "anthropic:default"


def test_pin_strict_vs_prefer_on_unavailable_model_and_open_breaker(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    router = Router(ledger, paths=oh_env)
    tri = _tri_agent()
    alt = _tri_agent("alt", family="openai", channel="openai:default")
    agents = [tri, alt]

    strict = router.route(_brief(agent="tri", model="no-such-model-1", pin_mode="strict"), agents)
    assert strict.selected_agent is None and strict.degraded_reason

    prefer = router.route(_brief(agent="tri", model="no-such-model-1", pin_mode="prefer"), agents)
    assert prefer.selected_agent is not None and prefer.degraded_reason

    pinned_ok = router.route(_brief(agent="tri", model="claude-haiku-9-9"), agents)
    assert pinned_ok.selected_agent is not None and pinned_ok.selected_model == "claude-haiku-9-9"

    _open_breaker(ledger, _channel_key("anthropic:default", "tri"))
    strict_open = router.route(_brief(agent="tri", pin_mode="strict"), agents)
    assert strict_open.selected_agent is None
    prefer_open = router.route(_brief(agent="tri", pin_mode="prefer"), agents)
    assert prefer_open.selected_agent is not None and prefer_open.selected_agent.agent_id == "alt"
    assert prefer_open.degraded_reason


def test_high_risk_refuses_silent_tier_downgrade(oh_env: OhBrosPaths) -> None:
    router = Router(Ledger(oh_env.db_path), paths=oh_env)
    mid = _agent(
        "mid",
        "openai",
        [
            _opt("gpt-9.1-sol", provider="openai", channel="openai:default", family="openai", tier=ModelTier.WORKHORSE),
            _opt("gpt-7-mini", provider="openai", channel="openai:default", family="openai", tier=ModelTier.FAST),
        ],
    )
    refused = router.route(_brief(TaskRole.IMPLEMENT, RiskLevel.HIGH), [mid])
    assert refused.selected_agent is None and "allow_tier_downgrade" in (refused.degraded_reason or "")

    allowed = router.route(_brief(TaskRole.IMPLEMENT, RiskLevel.HIGH, allow_tier_downgrade=True), [mid])
    assert allowed.selected_agent is not None and allowed.selected_tier == ModelTier.WORKHORSE.value
    assert allowed.degraded_reason  # downgrade is never silent

    medium = router.route(_brief(TaskRole.DESIGN, RiskLevel.MEDIUM), [mid])
    assert medium.selected_agent is None
    downgraded = router.route(
        _brief(TaskRole.DESIGN, RiskLevel.MEDIUM, allow_tier_downgrade=True), [mid],
    )
    assert downgraded.selected_agent is not None and downgraded.degraded_reason


def test_escalate_tier_ladder_and_lease_timeout_never_trips_breakers(oh_env: OhBrosPaths) -> None:
    from oh_bros.routing.router import escalate_tier

    assert escalate_tier("fast") == ModelTier.WORKHORSE
    assert escalate_tier(ModelTier.WORKHORSE) == ModelTier.FLAGSHIP
    assert escalate_tier("flagship") == ModelTier.FLAGSHIP

    ledger = Ledger(oh_env.db_path)
    breakers = CircuitBreakerManager(ledger)
    keys = [_channel_key("deepseek-official:default"), "account:deepseek:default", "mode:x:1.0:write"]
    for key in keys:
        for _ in range(4):
            breakers.record_failure(key=key, failure_kind=FailureKind.LEASE_TIMEOUT, reason="lease wait timeout")
        assert breakers.evaluate(key).state == BreakerState.CLOSED, key
    assert [b for b in ledger.list_breakers() if b.state == BreakerState.OPEN] == []


# ─────────────────────────────────────────────────────────────────────────────
# 4. DSH multi-provider: family vs channel isolation
# ─────────────────────────────────────────────────────────────────────────────


def test_dsh_family_exclusion_routes_to_true_deepseek_channel(oh_env: OhBrosPaths) -> None:
    router = Router(Ledger(oh_env.db_path), paths=oh_env)
    dsh = _dsh_multi_provider()
    decision = router.route(_brief(TaskRole.VERIFY_REVIEW, exclude_families=["anthropic", "google"]), [dsh])
    assert decision.selected_agent is not None and decision.selected_agent.agent_id == "deepseek-harness"
    assert decision.selected_model == "deepseek-reasoner"
    assert decision.selected_provider_channel == "deepseek-official:default"
    assert decision.selected_family == "deepseek"


def test_dsh_channel_breaker_isolation_and_missing_credentials(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    router = Router(ledger, paths=oh_env)
    dsh = _dsh_multi_provider()

    # Explicit workhorse tier: the only workhorse option has credential=missing -> skipped, never selected
    wh = router.route(_brief(tier="workhorse"), [dsh])
    assert wh.selected_agent is not None and wh.selected_model != "gpt-9.1-sol"
    assert any("gpt-9.1-sol" in k and "missing" in v for k, v in wh.filtered_out.items()), wh.filtered_out

    _open_breaker(ledger, _channel_key("deepseek-official:default"))
    healthy = router.route(_brief(TaskRole.DESIGN, RiskLevel.LOW), [dsh])
    assert healthy.selected_agent is not None
    assert healthy.selected_provider_channel == "github-copilot:default"
    assert healthy.selected_model == "claude-opus-5.5" and healthy.selected_family == "anthropic"

    # With the deepseek channel down and anthropic excluded, nothing independent remains
    blocked = router.route(_brief(TaskRole.VERIFY_REVIEW, exclude_families=["anthropic"]), [dsh])
    assert blocked.selected_agent is None


@pytest.mark.parametrize("case, kind", [
    ("recover", FailureKind.QUOTA_EXHAUSTED),
    ("recover", FailureKind.RATE_LIMITED),
    ("recover", FailureKind.AUTH_EXPIRED),
    ("no_account", FailureKind.QUOTA_EXHAUSTED),
    ("multi_channel", FailureKind.QUOTA_EXHAUSTED),
    ("multi_default", FailureKind.QUOTA_EXHAUSTED),
    ("reopened", FailureKind.QUOTA_EXHAUSTED),
    ("raw_default", FailureKind.QUOTA_EXHAUSTED),
    ("alias", FailureKind.QUOTA_EXHAUSTED),
    ("other_failure", FailureKind.RATE_LIMITED),
    ("other_account", FailureKind.QUOTA_EXHAUSTED),
])
def test_runner_success_recovers_only_matching_half_open_breakers(oh_env, tmp_path, monkeypatch, case, kind):
    from oh_bros import runner
    from test_windows_sandbox_policy import _RecordedWorker

    ledger = Ledger(oh_env.db_path)
    agent = _dsh_multi_provider()
    active = agent.model_options[1]
    sibling = _channel_key(agent.provider_channel)
    if case not in ("multi_channel", "multi_default"):
        agent.provider_channel = active.provider_channel
        agent.model_options = [active, active.model_copy(update={"slug": "deepseek-flash"})]
    if case == "raw_default":
        # Older records kept the default placeholder in both the catalog and the task.
        agent.provider_channel = "default"
        for option in agent.model_options:
            option.provider_channel = "default"
        active = Router(ledger, oh_env)._options(agent, {})[0]
    ledger.save_agent_record(agent)
    project = tmp_path / "project"
    project.mkdir()
    row, _ = ledger.prepare_task(
        run_id="recovery", request_id="inspect", project_root=str(project), brief=_brief(TaskRole.EXPLORE),
        agent_id=agent.agent_id, family=agent.family, model=active.slug, effort="high",
        provider=active.provider, provider_channel="default" if case in ("raw_default", "multi_default") else active.provider_channel,
        account_fingerprint="other" if case == "other_account" else agent.account_fingerprint,
    )
    channel = _channel_key(active.provider_channel)
    account = "account:deepseek:default"
    half = CircuitBreakerRecord(key=channel, state=BreakerState.HALF_OPEN, failure_kind=kind, retry_count=2)
    if case != "alias":
        ledger.save_breaker(half)
    account_half = half.model_copy(update={"key": account})
    if case == "other_failure":
        account_half.failure_kind = FailureKind.QUOTA_EXHAUSTED
    if case != "no_account":
        ledger.save_breaker(account_half)
    if case in ("multi_channel", "multi_default", "alias"):
        ledger.save_breaker(half.model_copy(update={"key": sibling}))

    def spawn(*args, **kwargs):
        if case == "reopened":
            # Another request failed while this one was in flight.
            _open_breaker(ledger, channel)
            _open_breaker(ledger, account)
        return _RecordedWorker([{"type": "message", "text": "## Status\ndone"}])

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    result = runner.execute_task(row["task_id"], paths=oh_env)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    if case == "reopened":
        assert ledger.get_breaker(channel).state == ledger.get_breaker(account).state == BreakerState.OPEN
        return
    assert ledger.get_breaker(channel) == (None if case == "alias" else CircuitBreakerRecord(key=channel))
    if case in ("recover", "raw_default"):
        assert ledger.get_breaker(account) == CircuitBreakerRecord(key=account)
    elif case == "no_account":
        assert not any(b.key.startswith("account:") for b in ledger.list_breakers())
    else:
        assert ledger.get_breaker(account) == account_half
    if case in ("multi_channel", "multi_default", "alias"):
        assert ledger.get_breaker(sibling) == half.model_copy(update={"key": sibling})


@pytest.mark.parametrize("matching", [True, False])
def test_probe_success_only_recovers_account_with_corresponding_channel(oh_env, tmp_path, monkeypatch, matching):
    from oh_bros.contracts import ModeProbeResult
    from oh_bros.discovery.engine import DiscoveryEngine

    ledger = Ledger(oh_env.db_path)
    engine = DiscoveryEngine(ledger, paths=oh_env)
    agent = _dsh_multi_provider()
    sibling = _channel_key(agent.provider_channel)
    active = agent.model_options[1]
    agent.provider_channel, agent.model_options = active.provider_channel, [active]
    account = "account:deepseek:default"
    _open_breaker(ledger, account)
    _open_breaker(ledger, sibling)
    if matching:
        _open_breaker(ledger, _channel_key(active.provider_channel))

    def probe(adapter, rec, mode, *args):
        return ModeProbeResult(mode=mode.value, passed=True, shell_passed=True)

    monkeypatch.setattr(engine, "_probe_mode", probe)
    engine._run_l3_probes(agent, cwd=tmp_path)
    assert ledger.get_breaker(account).state == (BreakerState.CLOSED if matching else BreakerState.OPEN)
    assert ledger.get_breaker(sibling).state == BreakerState.OPEN


def test_breaker_recovery_compares_rows_even_when_timestamps_match(oh_env, monkeypatch):
    from oh_bros.storage import sqlite_ledger

    ledger = Ledger(oh_env.db_path)
    now = utc_now_iso()
    monkeypatch.setattr(sqlite_ledger, "utc_now_iso", lambda: now)
    keys = ["channel:a:default", "mode:a:1:write", "account:a:default", "liveness:a:1:m:low"]
    for key in keys[:3]:
        ledger.save_breaker(CircuitBreakerRecord(key=key, state=BreakerState.HALF_OPEN))
    snapshot = ledger.breaker_snapshot(keys)
    _open_breaker(ledger, keys[1])
    ledger.delete_breaker(keys[2])
    _open_breaker(ledger, keys[3])
    ledger.close_unchanged_breakers(snapshot)
    assert ledger.get_breaker(keys[0]) == CircuitBreakerRecord(key=keys[0])
    assert ledger.get_breaker(keys[1]).state == ledger.get_breaker(keys[3]).state == BreakerState.OPEN
    assert ledger.get_breaker(keys[2]) is None


def test_model_breaker_blocks_only_that_slug_on_shared_channel(oh_env: OhBrosPaths) -> None:
    from oh_bros.routing.circuit_breaker import model_breaker_key

    ledger = Ledger(oh_env.db_path)
    router = Router(ledger, paths=oh_env)
    agent = _agent(
        "codex",
        "openai",
        [
            _opt("gpt-bad-1-sol", provider="openai", channel="openai:default", family="openai", tier=ModelTier.FLAGSHIP),
            _opt("gpt-9.1-sol", provider="openai", channel="openai:default", family="openai", tier=ModelTier.FLAGSHIP),
        ],
    )
    ledger.save_breaker(
        CircuitBreakerRecord(
            key=model_breaker_key("openai:default", "gpt-bad-1-sol"),
            state=BreakerState.OPEN,
            failure_kind=FailureKind.CRASH,
            reason="model not found",
            opened_at=utc_now_iso(),
            cooldown_until=FAR_FUTURE,
        )
    )
    auto = router.route(_brief(), [agent])
    assert auto.selected_model == "gpt-9.1-sol" and auto.selected_provider_channel == "openai:default"
    pinned_bad = router.route(_brief(agent="codex", model="gpt-bad-1-sol"), [agent])
    assert pinned_bad.selected_agent is None
    pinned_good = router.route(_brief(agent="codex", model="gpt-9.1-sol"), [agent])
    assert pinned_good.selected_model == "gpt-9.1-sol"


def test_fallback_chain_accepts_agent_at_provider_expressions(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    dsh = _dsh_multi_provider()
    prefs = oh_env.config_dir / "preferences.yaml"

    _write_yaml(prefs, {"fallback_chains": {"design": ["deepseek-harness@deepseek-official"]}})
    via_provider = Router(ledger, paths=oh_env).route(_brief(TaskRole.DESIGN, RiskLevel.LOW), [dsh])
    assert via_provider.selected_provider_channel == "deepseek-official:default"
    assert via_provider.selected_model == "deepseek-reasoner"

    _write_yaml(prefs, {"fallback_chains": {"design": ["deepseek-harness@github-copilot"]}})
    via_copilot = Router(ledger, paths=oh_env).route(_brief(TaskRole.DESIGN, RiskLevel.LOW), [dsh])
    assert via_copilot.selected_provider_channel == "github-copilot:default"

    _write_yaml(prefs, {"fallback_chains": {"design": ["deepseek-harness"]}})
    plain = Router(ledger, paths=oh_env).route(_brief(TaskRole.DESIGN, RiskLevel.LOW), [dsh])
    assert plain.selected_agent is not None and plain.selected_agent.agent_id == "deepseek-harness"
    assert plain.selected_tier == ModelTier.FLAGSHIP.value


# ─────────────────────────────────────────────────────────────────────────────
# 4b. Custom agent adapter reuse, anti-shadow-account, model_catalog
# ─────────────────────────────────────────────────────────────────────────────


def test_custom_agent_adapter_reuse_env_safety_and_fail_closed_credentials(
    oh_env: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.adapters.base import apply_safe_env_overrides
    from oh_bros.adapters.claude_code import ClaudeCodeAdapter
    from oh_bros.adapters.generic_cli import GenericCLIAdapter
    from oh_bros.adapters.registry import get_adapter

    # A fake HOME with a valid ~/.claude login that must NEVER be borrowed by the bound custom agent
    fake_home = tmp_path / "home"
    (fake_home / ".claude").mkdir(parents=True)
    (fake_home / ".claude" / ".credentials.json").write_text("{}", encoding="utf-8")
    (fake_home / ".claude" / "settings.json").write_text('{"model": "home-leak-opus-model"}', encoding="utf-8")
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setenv("USERPROFILE", str(fake_home))
    monkeypatch.setenv("MY_CUSTOM_VAR", "resolved-at-spawn-time")

    cfg_dir = tmp_path / "claude-work-cfg"
    cfg_dir.mkdir()
    secret = "sk-literal-SECRET-123"
    _custom_agents(
        oh_env,
        {
            "claude-work": {
                "adapter": "claude-code",
                "command": sys.executable,
                "vendor": "anthropic",
                "family": "anthropic",
                "provider_channel": "bedrock:work",
                "max_concurrency": 1,
                "capabilities": ["code_read", "code_write"],
                "credential_paths": [str(cfg_dir / ".credentials.json")],  # declared but missing
                "env": {
                    "CLAUDE_CONFIG_DIR": str(cfg_dir),
                    "MY_SECRET_TOKEN": "${env:MY_CUSTOM_VAR}",
                    "LITERAL_TOKEN": secret,
                },
            }
        },
    )

    adapter = get_adapter("claude-work", oh_env)
    assert isinstance(adapter, ClaudeCodeAdapter) and not isinstance(adapter, GenericCLIAdapter)

    env = apply_safe_env_overrides(
        {"PATH": "/orig/path", "PYTHONUTF8": "1", "OH_BROS_DATA_DIR": "leak"},
        {"OH_BROS_DEPTH": "0", "PATH": "/evil", "PYTHONUTF8": "0", "MY_SECRET_TOKEN": "${env:MY_CUSTOM_VAR}"},
    )
    assert env["OH_BROS_DEPTH"] == "1" and env["PATH"] == "/orig/path" and env["PYTHONUTF8"] == "1"
    assert env["MY_SECRET_TOKEN"] == "resolved-at-spawn-time"
    assert "OH_BROS_DATA_DIR" not in env

    ledger = Ledger(oh_env.db_path)
    records = DiscoveryEngine(ledger, paths=oh_env).discover(mode="quick")
    rec = next(r for r in records if r.agent_id == "claude-work")
    assert rec.adapter == "claude-code" and rec.max_concurrency == 1
    assert rec.provider_channel == "bedrock:work"
    assert rec.model_options, "custom agent must expose at least its default model option"
    assert all(o.credential == CredentialStatus.MISSING for o in rec.model_options)
    assert rec.auth_state == AuthState.REQUIRED
    assert "home-leak-opus-model" not in rec.models
    assert set(rec.env_keys) == {"CLAUDE_CONFIG_DIR", "MY_SECRET_TOKEN", "LITERAL_TOKEN"}
    for blob in (rec.model_dump_json(), (ledger.get_agent_record("claude-work") or rec).model_dump_json()):
        assert secret not in blob and "resolved-at-spawn-time" not in blob

    # Auto-routing never selects a fail-closed channel
    decision = Router(ledger, paths=oh_env).route(_brief(TaskRole.IMPLEMENT, RiskLevel.MEDIUM), [rec])
    assert decision.selected_agent is None

    # The persisted full roster is secret-free as well
    data = json.loads(mcp_server.oh_bros_discover())
    roster_text = Path(data["roster_ref"]).read_text(encoding="utf-8")
    assert "claude-work" in roster_text and secret not in roster_text and "resolved-at-spawn-time" not in roster_text


def test_model_catalog_user_slug_is_supplemented(oh_env: OhBrosPaths) -> None:
    _custom_agents(oh_env, {"mock-cat": _mock_cli("mockfam", vendor="mock")})
    _write_yaml(
        oh_env.config_dir / "preferences.yaml",
        {"model_catalog": {"mock-cat": {"mock": ["my-custom-slug-9-flash"]}}},
    )
    records = DiscoveryEngine(Ledger(oh_env.db_path), paths=oh_env).discover(mode="quick")
    rec = next(r for r in records if r.agent_id == "mock-cat")
    user = [o for o in rec.model_options if o.slug == "my-custom-slug-9-flash"]
    assert len(user) == 1 and user[0].catalog_src == "user"
    assert user[0].tier == ModelTier.FAST and user[0].tier_src == "rule"
    assert "fast" in rec.models_by_tier


# ─────────────────────────────────────────────────────────────────────────────
# 5. Atomic FIFO lease_queue shared-pool concurrency
# ─────────────────────────────────────────────────────────────────────────────


def test_concurrency_config_defaults_and_overrides(oh_env: OhBrosPaths) -> None:
    from oh_bros.runner import load_concurrency_config

    defaults = load_concurrency_config(oh_env)
    assert defaults["max_global"] == 6 and defaults["max_per_account"] == 2

    _write_yaml(
        oh_env.config_dir / "preferences.yaml",
        {"concurrency": {"max_global": 3, "max_per_account": 1, "per_channel": {"my-provider:default": 5}}},
    )
    cfg = load_concurrency_config(oh_env)
    assert cfg["max_global"] == 3 and cfg["max_per_account"] == 1
    assert cfg["per_channel"]["my-provider:default"] == 5

    # effective bucket limit = min(max_global, channel_limit): 3 claims, the 4th waits on the GLOBAL cap
    ledger = Ledger(oh_env.db_path)
    tids = [_prep(ledger, "r-cfg", f"c{i}") for i in range(4)]
    claims = [
        ledger.try_claim_queued_attempt(
            task_id=t, bucket_key="my-provider:default", pid=os.getpid(), max_global=3, max_bucket=5
        )
        for t in tids
    ]
    assert [c is not None for c in claims] == [True, True, True, False]


def test_fifo_queue_bucket_isolation_head_of_line_and_stale_pruning(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    pid = os.getpid()
    a1, a2, a3, b1 = (_prep(ledger, "r-fifo", name) for name in ("a1", "a2", "a3", "b1"))

    def claim(tid: str, bucket: str) -> tuple[int, str] | None:
        return ledger.try_claim_queued_attempt(task_id=tid, bucket_key=bucket, pid=pid, max_global=6, max_bucket=1)

    held_a1 = claim(a1, "A")
    assert held_a1 is not None
    t2 = ledger.enqueue_task_wait(task_id=a2, bucket_key="A", pid=pid)
    t3 = ledger.enqueue_task_wait(task_id=a3, bucket_key="A", pid=pid)
    assert t2 < t3
    assert (ledger.get_task(a2) or {})["state"] == TaskState.QUEUED.value
    assert ledger.get_queue_status(a2) is not None and ledger.get_queue_status(a3) is not None

    assert claim(a2, "A") is None and claim(a3, "A") is None  # bucket A full
    assert claim(b1, "B") is not None  # bucket A saturation never starves bucket B

    ledger.release_lease(held_a1[1])
    assert claim(a3, "A") is None  # not head-of-bucket: FIFO order is preserved
    held_a2 = claim(a2, "A")
    assert held_a2 is not None and ledger.get_queue_status(a2) is None
    assert (ledger.get_task(a2) or {})["state"] == TaskState.RUNNING.value
    ledger.release_lease(held_a2[1])
    assert claim(a3, "A") is not None

    # A crashed waiter (expired queue heartbeat) never blocks the bucket
    c1, c2 = _prep(ledger, "r-fifo", "c1"), _prep(ledger, "r-fifo", "c2")
    ledger.enqueue_task_wait(task_id=c1, bucket_key="C", pid=999_999, ttl_s=0)
    time.sleep(0.02)
    ledger.enqueue_task_wait(task_id=c2, bucket_key="C", pid=pid)
    assert ledger.try_claim_queued_attempt(task_id=c2, bucket_key="C", pid=pid, max_bucket=1) is not None
    assert ledger.get_queue_status(c1) is None

    ledger.dequeue_task(a3)
    assert ledger.get_queue_status(a3) is None


def test_cancel_vs_claim_is_atomic(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    pid = os.getpid()
    holder = _prep(ledger, "r-cancel", "holder")
    waiter = _prep(ledger, "r-cancel", "waiter")
    held = ledger.try_claim_queued_attempt(task_id=holder, bucket_key="X", pid=pid, max_bucket=1)
    assert held is not None
    ledger.enqueue_task_wait(task_id=waiter, bucket_key="X", pid=pid)
    row = ledger.get_task(waiter)
    assert row is not None and row["state"] == TaskState.QUEUED.value
    ledger.record_decision(
        run_id="r-cancel", task_id=waiter, expected_revision=int(row["revision"]), decision=DecisionKind.CANCEL
    )
    ledger.release_lease(held[1])
    try:
        claimed = ledger.try_claim_queued_attempt(task_id=waiter, bucket_key="X", pid=pid, max_bucket=1)
    except ConflictError:
        claimed = None
    assert claimed is None
    row = ledger.get_task(waiter)
    assert row is not None and row["state"] == TaskState.CANCELLED.value
    con = sqlite3.connect(str(oh_env.db_path))
    try:
        assert con.execute("SELECT COUNT(*) FROM leases WHERE task_id = ?", (waiter,)).fetchone()[0] == 0
    finally:
        con.close()
    assert ledger.get_queue_status(waiter) is None


def test_same_harness_two_workers_same_channel_different_tiers(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    router = Router(ledger, paths=oh_env)
    channel = "my-provider:default"
    dsh = _agent(
        "deepseek-harness",
        "deepseek",
        [
            _opt("deepseek-reasoner", provider="my-provider", channel=channel, family="deepseek", tier=ModelTier.FLAGSHIP),
            _opt("deepseek-chat", provider="my-provider", channel=channel, family="deepseek", tier=ModelTier.WORKHORSE),
        ],
        vendor="deepseek",
    )
    d_flag = router.route(_brief(TaskRole.DESIGN, RiskLevel.LOW), [dsh])
    d_work = router.route(_brief(TaskRole.EXPLORE, RiskLevel.LOW), [dsh])
    d_third = router.route(_brief(TaskRole.EXPLORE, RiskLevel.LOW), [dsh])
    assert (d_flag.selected_tier, d_work.selected_tier) == ("flagship", "workhorse")
    assert d_flag.selected_model != d_work.selected_model
    assert d_flag.selected_provider_channel == d_work.selected_provider_channel == channel

    try:
        from oh_bros.runner import load_concurrency_config

        max_bucket = int(load_concurrency_config(oh_env).get("max_per_account", 2))
    except ImportError:
        max_bucket = 2
    assert max_bucket == 2

    tids = []
    for i, dec in enumerate((d_flag, d_work, d_third)):
        row, _ = ledger.prepare_task(
            run_id="r-same-harness",
            request_id=f"w{i}",
            project_root=str(Path.cwd()),
            brief=TaskBrief(goal=f"worker {i}"),
            agent_id="deepseek-harness",
            family=dec.selected_family or "deepseek",
            model=dec.selected_model,
            effort=dec.selected_effort,
            provider=dec.selected_provider,
            provider_channel=dec.selected_provider_channel,
            tier=dec.selected_tier,
        )
        tids.append(str(row["task_id"]))
    pid = os.getpid()
    first = ledger.try_claim_queued_attempt(task_id=tids[0], bucket_key=channel, pid=pid, max_bucket=max_bucket)
    second = ledger.try_claim_queued_attempt(task_id=tids[1], bucket_key=channel, pid=pid, max_bucket=max_bucket)
    assert first is not None and second is not None  # two concurrent workers on ONE harness + ONE channel
    ledger.enqueue_task_wait(task_id=tids[2], bucket_key=channel, pid=pid)
    assert ledger.try_claim_queued_attempt(task_id=tids[2], bucket_key=channel, pid=pid, max_bucket=max_bucket) is None
    third = ledger.get_task(tids[2])
    assert third is not None and third["state"] == TaskState.QUEUED.value
    models = {(ledger.get_task(t) or {}).get("model") for t in tids[:2]}
    assert models == {"deepseek-reasoner", "deepseek-chat"}


def test_runner_lease_timeout_is_interrupted_without_breaker_or_worktree(
    oh_env: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.runner import execute_task
    from oh_bros.storage.sqlite_ledger import LeaseUnavailableError

    proj = tmp_path / "proj"
    proj.mkdir()
    (proj / "hello.txt").write_text("hi\n", encoding="utf-8")
    (proj / ".oh-bros.yaml").write_text("version: 1\nhydration:\n  mode: none\n", encoding="utf-8")
    _custom_agents(oh_env, {"mock-q": _mock_cli("mockfam")})
    _write_yaml(oh_env.config_dir / "preferences.yaml", {"concurrency": {"max_global": 1, "max_per_account": 1}})
    monkeypatch.setenv("OH_BROS_LEASE_WAIT_TIMEOUT_S", "1")

    ledger = Ledger(oh_env.db_path)
    ledger.save_agent_record(
        AgentRecord(
            agent_id="mock-q",
            display_name="mock-q",
            vendor="mock",
            family="mockfam",
            selected_binary=sys.executable,
            version="1.0.0",
            health=HealthLevel.L2,
            auth_state=AuthState.VERIFIED,
            capabilities=["code_read", "code_write"],
        )
    )
    blocker = _prep(ledger, "r-lease", "blocker", project_root=str(proj))
    ledger.claim_task_attempt(task_id=blocker, account_key="blocker:default", pid=os.getpid(), max_global=6, max_per_account=6)
    tid = _prep(ledger, "r-lease", "victim", agent_id="mock-q", family="mockfam", project_root=str(proj))

    started = time.monotonic()
    try:
        execute_task(tid, paths=oh_env)
    except LeaseUnavailableError:
        pass
    assert time.monotonic() - started < 60

    row = ledger.get_task(tid)
    assert row is not None and row["state"] == TaskState.INTERRUPTED.value, row["state"]
    result = json.loads(row["result_json"] or "{}")
    assert result["observed"]["failure_kind"] == FailureKind.LEASE_TIMEOUT.value
    assert [b.key for b in ledger.list_breakers() if b.state == BreakerState.OPEN] == []
    assert not row.get("worktree_path")
    wt_root = oh_env.default_worktree_root
    assert not wt_root.exists() or not any(p.is_file() for p in wt_root.rglob("*"))


# ─────────────────────────────────────────────────────────────────────────────
# 6. Cross-run warning + apply cross-process lock
# ─────────────────────────────────────────────────────────────────────────────


def test_cross_run_warning_and_apply_lock(oh_env: OhBrosPaths, tmp_path: Path) -> None:
    from oh_bros.storage.sqlite_ledger import normalize_project_root
    from oh_bros.workspace.integrator import apply_run_to_main

    proj = tmp_path / "Shared Proj"
    (proj / "src").mkdir(parents=True)
    (proj / "src" / "a.py").write_text("A = 1\n", encoding="utf-8")
    _custom_agents(oh_env, {"mock-w": _mock_cli("mockfam")})

    variant = str(proj).replace("\\", "/")
    if IS_WINDOWS:
        variant = variant.swapcase()
    assert normalize_project_root(variant) == normalize_project_root(proj)

    first = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-x1", request_id="w1", project_root=str(proj), goal="edit a",
            risk="low", access="write", agent="mock-w", write_scope=["src/a.py"],
        )
    )
    assert first["ok"] is True, first
    assert "cross_run_warning" not in first
    second = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-x2", request_id="w1", project_root=variant, goal="edit src",
            risk="low", access="write", agent="mock-w", write_scope=["src/"],
        )
    )
    assert second["ok"] is True, second  # isolated worktrees: never blocked across runs
    warnings = second.get("cross_run_warning")
    assert warnings and warnings[0]["run_id"] == "run-x1" and warnings[0]["task_id"] == first["task_id"]

    ledger = Ledger(oh_env.db_path)
    before = {p.name: p.read_bytes() for p in (proj / "src").iterdir()}
    assert ledger.acquire_apply_lock(proj, "run-x1", pid=os.getpid()) is True
    assert ledger.acquire_apply_lock(variant, "run-x2", pid=os.getpid()) is False
    busy = apply_run_to_main("run-x2", mode="apply", ledger=ledger, paths=oh_env)
    assert busy["ok"] is False and "apply_lock_busy" in json.dumps(busy), busy
    assert {p.name: p.read_bytes() for p in (proj / "src").iterdir()} == before
    ledger.release_apply_lock(proj, "run-x1")
    assert ledger.acquire_apply_lock(variant, "run-x2", pid=os.getpid()) is True
    ledger.release_apply_lock(variant, "run-x2")


# ─────────────────────────────────────────────────────────────────────────────
# 7. Player-Coach `review_target="workspace_diff"` blind review
# ─────────────────────────────────────────────────────────────────────────────


@pytest.mark.skipif(not HAS_GIT, reason="git is required for workspace_diff")
def test_workspace_diff_blind_review_on_brand_new_run(oh_env: OhBrosPaths, tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    (repo / "src").mkdir(parents=True)
    _git(repo, "init", "-q")
    (repo / "src" / "app.py").write_text("def main():\n    return 1\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-q", "-m", "init")
    # Antigravity edits the workspace directly (tracked modification + untracked new source file)
    (repo / "src" / "app.py").write_text(
        "def main():\n    # MODIFIED_TRACKED_MARKER written by Claude Code\n    return 2\n", encoding="utf-8"
    )
    (repo / "src" / "new_module.py").write_text("NEW_UNTRACKED_MARKER = 1\n", encoding="utf-8")
    _custom_agents(oh_env, {"review-bro": _mock_cli("openai", models=["gpt-9.1-sol"], vendor="openai")})

    raw = mcp_server.oh_bros_prepare(
        run_id="run-ws-review",
        request_id="rev-1",
        project_root=str(repo),
        goal="Blind review direct workspace edits",
        role="verify_review",
        access="read_only",
        agent="review-bro",
        review_target="workspace_diff",
    )
    assert _nbytes(raw) <= MCP_MAX_BYTES
    data = json.loads(raw)
    assert data["ok"] is True, data
    assert data["family"] not in ("google", "unknown")

    ledger = Ledger(oh_env.db_path)
    assert ledger.get_run("run-ws-review") is not None
    row = ledger.get_task(data["task_id"])
    assert row is not None
    brief = TaskBrief.model_validate_json(row["brief_json"])
    assert "google" in brief.exclude_families
    assert data["blind_review_pack"] in brief.upstream_refs

    pack = Path(data["blind_review_pack"]).read_text(encoding="utf-8")
    assert "MODIFIED_TRACKED_MARKER" in pack
    assert "new_module.py" in pack
    assert "claude code" not in pack.lower()
    assert "review-bro" not in pack


# ─────────────────────────────────────────────────────────────────────────────
# 8. MCP hardening: recursion guard, run_id validation, enums, artifacts, report_submit, decide CAS
# ─────────────────────────────────────────────────────────────────────────────


def test_recursion_guard_blocks_cwd_inside_worker_worktree(
    oh_env: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OH_BROS_DEPTH", "0")
    assert mcp_server._check_recursion_guard() is None

    named = tmp_path / ".oh-bros-wt" / "r1-abcdef-a1"
    named.mkdir(parents=True)
    monkeypatch.chdir(named)
    assert "Recursion" in (mcp_server._check_recursion_guard() or "")
    for raw in (
        mcp_server.oh_bros_prepare(run_id="r-cwd", request_id="q", project_root=str(tmp_path), goal="nested"),
        mcp_server.oh_bros_decide(run_id="r-cwd", task_id="t-0000000000", revision=1, decision="cancel"),
        mcp_server.oh_bros_report_submit(run_id="r-cwd", task_id="t-0000000000", raw_report="x"),
        mcp_server.oh_bros_discover(probe=True),
    ):
        data = json.loads(raw)
        assert data["ok"] is False and "Recursion" in data["error"], data
    assert Ledger(oh_env.db_path).get_run("r-cwd") is None

    inside_root = oh_env.default_worktree_root / "task-1"
    inside_root.mkdir(parents=True)
    monkeypatch.chdir(inside_root)
    assert mcp_server._check_recursion_guard() is not None

    monkeypatch.setenv("OH_BROS_ALLOW_WORKTREE_HOST", "1")
    assert mcp_server._check_recursion_guard() is None
    monkeypatch.setenv("OH_BROS_DEPTH", "1")
    assert mcp_server._check_recursion_guard() is not None  # depth is never overridable


@pytest.mark.parametrize("evil", ["../../escape-run", "..", "a/b", "a\\b", "C:\\evil", "", "x" * 300])
def test_run_id_validation_on_every_tool(oh_env: OhBrosPaths, tmp_path: Path, evil: str) -> None:
    for raw in (
        mcp_server.oh_bros_prepare(run_id=evil, request_id="q", project_root=str(tmp_path), goal="g"),
        mcp_server.oh_bros_status(evil),
        mcp_server.oh_bros_decide(run_id=evil, task_id="t-0000000000", revision=1, decision="cancel"),
        mcp_server.oh_bros_report_submit(run_id=evil, task_id="t-0000000000", raw_report="pwned"),
    ):
        assert _nbytes(raw) <= MCP_MAX_BYTES
        data = json.loads(raw)
        assert data["ok"] is False and "run_id" in data["error"], data
    assert not (tmp_path / "escape-run").exists()


def test_enum_and_option_validation_returns_json_errors(oh_env: OhBrosPaths, tmp_path: Path) -> None:
    base = {"run_id": "r-enum", "request_id": "q", "project_root": str(tmp_path), "goal": "g"}
    for bad in ({"role": "wizard"}, {"risk": "extreme"}, {"access": "admin"}, {"pin_mode": "maybe"}, {"tier": "ultra"}):
        data = json.loads(mcp_server.oh_bros_prepare(**base, **bad))
        assert data["ok"] is False and "Invalid" in data["error"], (bad, data)
    ledger = Ledger(oh_env.db_path)
    assert ledger.get_run("r-enum") is None
    tid = _prep(ledger, "r-enum2", "d1")
    data = json.loads(mcp_server.oh_bros_decide(run_id="r-enum2", task_id=tid, revision=1, decision="approve"))
    assert data["ok"] is False and "decision" in data["error"]
    stale = json.loads(mcp_server.oh_bros_decide(run_id="r-enum2", task_id=tid, revision=7, decision="cancel"))
    assert stale["ok"] is False and "Revision mismatch" in stale["error"]


def test_prepare_auto_routes_tier_and_persists_channel(oh_env: OhBrosPaths, tmp_path: Path) -> None:
    data = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="r-tier", request_id="q1", project_root=str(tmp_path), goal="explore docs",
            role="explore", risk="low", access="read_only",
        )
    )
    assert data["ok"] is True, data
    assert data["executor"] == "native" and data["family"] == "google"
    assert data["provider_channel"] and data["tier"] in ("flagship", "workhorse", "fast")
    row = Ledger(oh_env.db_path).get_task(data["task_id"])
    assert row is not None and row.get("provider_channel") == data["provider_channel"]


def test_artifact_blocks_sensitive_files_and_keeps_escape_heavy_pages(oh_env: OhBrosPaths) -> None:
    db_like = [oh_env.db_path, oh_env.data_dir / "oh_bros.db"]
    attempt = oh_env.runs_dir / "r-art" / "tasks" / "t-0000000001" / "a1"
    attempt.mkdir(parents=True)
    overlay = attempt / "dsh_overlay.yml"
    overlay.write_text("- id: llm-pi-ai\n  config:\n    apiKey: sk-SECRET\n", encoding="utf-8")
    sqlite_in_runs = oh_env.runs_dir / "r-art" / "copy.sqlite"
    sqlite_in_runs.write_bytes(b"SQLite format 3\x00")
    for target in (*db_like, overlay, sqlite_in_runs):
        if not target.exists():
            target.write_bytes(b"secret")
        raw = mcp_server.oh_bros_artifact(str(target))
        data = json.loads(raw)
        assert data["ok"] is False and "Access denied" in data["error"], target
        assert "sk-SECRET" not in raw

    heavy = attempt / "events.ndjson"
    heavy.write_bytes(b'"\\' * 2500)
    offset: int | None = 0
    seen = 0
    while offset is not None:
        raw = mcp_server.oh_bros_artifact(str(heavy), offset=offset, limit=3200)
        assert _nbytes(raw) <= ARTIFACT_MAX_BYTES
        page = json.loads(raw)
        assert page["ok"] is True and page["content"], page
        seen += page["bytes_read"]
        offset = page["next_offset"]
    assert seen == 5000


def test_report_submit_validation_happens_before_any_write(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    receipt = _prep_row(ledger, "r-rs", "n1")
    tid = receipt["task_id"]
    report = oh_env.runs_dir / "r-rs" / "tasks" / tid / "a1" / "report.md"
    for bad in (float("nan"), float("inf"), -1.0):
        data = json.loads(mcp_server.oh_bros_report_submit(run_id="r-rs", task_id=tid, raw_report="x", duration_s=bad))
        assert data == {"ok": False, "error": "Invalid duration_s"}
    assert not report.exists()
    row = ledger.get_task(tid)
    assert row is not None and row["state"] == "prepared" and row["attempt"] == 0

    cancelled = _prep(ledger, "r-rs", "n2")
    ledger.record_decision(run_id="r-rs", task_id=cancelled, expected_revision=1, decision=DecisionKind.CANCEL)
    data = json.loads(mcp_server.oh_bros_report_submit(run_id="r-rs", task_id=cancelled, raw_report="late"))
    assert data["ok"] is False and (ledger.get_task(cancelled) or {})["state"] == "cancelled"
    assert not (oh_env.runs_dir / "r-rs" / "tasks" / cancelled).exists()

    cli_task = _prep(ledger, "r-rs", "c1", agent_id="codex", family="openai")
    data = json.loads(mcp_server.oh_bros_report_submit(run_id="r-rs", task_id=cli_task, raw_report="fake"))
    assert data["ok"] is False and (ledger.get_task(cli_task) or {})["attempt"] == 0

    ok = json.loads(mcp_server.oh_bros_report_submit(run_id="r-rs", task_id=tid, raw_report="## Status\ndone", duration_s=2, lease_token=receipt["lease_token"]))
    assert ok["ok"] is True and ok["attempt"] == 1 and Path(ok["report_ref"]).is_file()
    again = json.loads(mcp_server.oh_bros_report_submit(run_id="r-rs", task_id=tid, raw_report="dup", lease_token=receipt["lease_token"]))
    assert again["ok"] is False
    assert Path(ok["report_ref"]).read_text(encoding="utf-8") == "## Status\ndone"


def test_decide_reroute_cas_loss_cleans_handoff_and_accept_integration_error_is_ok(
    oh_env: OhBrosPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = Ledger(oh_env.db_path)
    receipt = _prep_row(ledger, "r-cas", "e1")
    tid = receipt["task_id"]
    original_record_decision = Ledger.record_decision

    def _lose_cas(self: Ledger, **_kw: Any) -> dict[str, Any]:
        raise ConflictError("Revision mismatch (simulated concurrent decision)")

    monkeypatch.setattr(Ledger, "record_decision", _lose_cas)
    data = json.loads(
        mcp_server.oh_bros_decide(run_id="r-cas", task_id=tid, revision=1, decision="reroute", reroute_agent="native:research")
    )
    assert data["ok"] is False and "Revision mismatch" in data["error"]
    handoffs = oh_env.runs_dir / "r-cas" / "handoffs"
    assert not handoffs.exists() or not any(handoffs.iterdir())
    # Restore only this patch (never `monkeypatch.undo()`: it would also revert the hermetic oh_env fixture)
    monkeypatch.setattr(Ledger, "record_decision", original_record_decision)
    row = ledger.get_task(tid)
    assert row is not None and row["state"] == "prepared" and row["revision"] == 1

    submitted = json.loads(mcp_server.oh_bros_report_submit(run_id="r-cas", task_id=tid, raw_report="## Status\ndone", lease_token=receipt["lease_token"]))
    assert submitted["ok"] is True

    def _boom(*_a: Any, **_k: Any) -> Any:
        raise RuntimeError("integration worktree exploded")

    monkeypatch.setattr(mcp_server, "integrate_accepted_tasks", _boom)
    accepted = json.loads(
        mcp_server.oh_bros_decide(run_id="r-cas", task_id=tid, revision=submitted["revision"], decision="accept")
    )
    assert accepted["ok"] is True and accepted["state"] == "accepted"
    assert "exploded" in accepted["integration_error"]
    assert (ledger.get_task(tid) or {})["state"] == "accepted"


# ─────────────────────────────────────────────────────────────────────────────
# 9. CLI & hooks polish
# ─────────────────────────────────────────────────────────────────────────────


def test_cli_hook_choices_exec_errors_and_doctor_tiers(
    oh_env: OhBrosPaths, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from oh_bros.storage.sqlite_ledger import LeaseUnavailableError

    parser = cli.build_parser()
    for event in ("session-start", "pre-tool", "post-tool", "pre-invocation", "stop"):
        assert parser.parse_args(["hook", event]).event == event

    assert cli.main(["exec", "t-0000000000"]) == 1
    err = json.loads(capsys.readouterr().err.strip().splitlines()[-1])
    assert err["ok"] is False and err["retryable"] is False and err["task_id"] == "t-0000000000"

    def _full(*_a: Any, **_k: Any) -> Any:
        raise LeaseUnavailableError("Global concurrency limit reached (6/6).")

    monkeypatch.setattr(cli, "execute_task", _full)
    assert cli.main(["exec", "t-0000000001"]) == 2
    err = json.loads(capsys.readouterr().err.strip().splitlines()[-1])
    assert err["error"] == "lease_unavailable" and err["retryable"] is True

    cli._print_doctor_table(
        {
            "git": "git",
            "uv": "uv",
            "data_dir": "d",
            "config_dir": "c",
            "agents": [
                {
                    "agent_id": "codex",
                    "family": "openai",
                    "health": "L2",
                    "auth": "verified",
                    "version": "0.100.0",
                    "probes": {},
                    "notes": [],
                    "models_by_tier": {
                        "flagship": {"rep": "gpt-9.1-max", "count": 3},
                        "fast": {"rep": "gpt-7-mini", "count": 1},
                    },
                }
            ],
        }
    )
    out = capsys.readouterr().out
    assert "tiers: flagship=gpt-9.1-max(3) fast=gpt-7-mini" in out


def test_cli_wrap_cmd_shim_survives_spaced_path() -> None:
    line = cli._wrap_cmd_shim(r"C:\Users\John Smith\bin\dsh.cmd", ["--patch", r"C:\a b\o.yml", "-"])
    assert ' /d /s /c ""C:\\Users\\John Smith\\bin\\dsh.cmd" --patch "C:\\a b\\o.yml" -"' in line


def test_stop_hook_ignores_reviews_from_previous_sessions(oh_env: OhBrosPaths, tmp_path: Path) -> None:
    from oh_bros.hooks_cmd import handle_post_tool, handle_stop

    def edit(target: str) -> dict[str, Any]:
        return {
            "conversationId": "conv-stop",
            "cwd": str(tmp_path),
            "lastUserInput": "/bros-orchestrate guardrail test",
            "toolCall": {"name": "write_file", "args": {"Path": target}},
        }

    handle_post_tool(edit("src/first.py"))
    handle_post_tool(edit("src/second.py"))
    ledger = Ledger(oh_env.db_path)

    def review(request_id: str, created_at: str | None) -> None:
        row, _ = ledger.prepare_task(
            run_id="run-reviews",
            request_id=request_id,
            project_root=str(tmp_path),
            brief=TaskBrief(goal="review", role=TaskRole.VERIFY_REVIEW),
            agent_id="codex",
            family="openai",
            model=None,
            effort=None,
        )
        result_json = json.dumps(
            {
                "run_id": "run-reviews",
                "task_id": row["task_id"],
                "attempt": 1,
                "state": "succeeded",
                "observed": {
                    "agent_id": "codex",
                    "family": "openai",
                    "review_verdict": "pass",
                    "review_target": "workspace_diff",
                },
                "claimed": {"summary": "pass"},
            }
        )
        con = sqlite3.connect(str(oh_env.db_path))
        try:
            with con:
                con.execute(
                    "UPDATE tasks SET state = 'succeeded', created_at = COALESCE(?, created_at), "
                    "result_json = ? WHERE task_id = ?",
                    (created_at, result_json, row["task_id"]),
                )
        finally:
            con.close()

    review("yesterday", "2000-01-01T00:00:00+00:00")
    assert handle_stop({"conversationId": "conv-stop", "cwd": str(tmp_path)})["decision"] == "continue"
    review("today", None)
    assert handle_stop({"conversationId": "conv-stop", "cwd": str(tmp_path)})["decision"] == "allow"
