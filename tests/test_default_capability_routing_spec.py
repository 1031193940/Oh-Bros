"""Default capability-ordered routing and adapter-slot inheritance."""

from __future__ import annotations

import pytest

from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AuthState,
    CredentialStatus,
    ExecutorKind,
    HealthLevel,
    ModelOption,
    ModelTier,
    RiskLevel,
    TaskBrief,
    TaskRole,
)
from oh_bros.discovery.engine import load_priors
from oh_bros.paths import ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.routing.router import Router, _expand_fallback_chain
from oh_bros.storage.sqlite_ledger import Ledger

_HIGH = ["low", "medium", "high", "xhigh"]


def _opt(
    slug: str,
    *,
    provider: str,
    family: str,
    tier: ModelTier = ModelTier.FLAGSHIP,
    efforts: list[str] | None = None,
) -> ModelOption:
    return ModelOption(
        slug=slug,
        provider=provider,
        provider_channel=f"{provider}:default",
        family=family,
        tier=tier,
        tier_src="explicit",
        efforts=list(efforts or _HIGH),
        credential=CredentialStatus.VERIFIED,
    )


def _agent(
    agent_id: str,
    family: str,
    options: list[ModelOption],
    *,
    adapter: str | None = None,
    native: bool = False,
    caps: list[str] | None = None,
    vendor: str | None = None,
) -> AgentRecord:
    return AgentRecord(
        agent_id=agent_id,
        display_name=agent_id,
        vendor=vendor or family,
        family=family,
        executor=ExecutorKind.NATIVE if native else ExecutorKind.CLI,
        adapter=adapter,
        capabilities=caps or ["code_read", "code_write", "shell"],
        selected_binary="native" if native else agent_id,
        health=HealthLevel.L3,
        auth_state=AuthState.VERIFIED,
        provider_channel=options[0].provider_channel,
        default_model=options[0].slug,
        model_options=options,
        efforts=list(options[0].efforts),
    )


def _claude() -> AgentRecord:
    return _agent("claude-code", "anthropic", [
        _opt("claude-opus-5-5", provider="anthropic", family="anthropic"),
        _opt("claude-sonnet-5-5", provider="anthropic", family="anthropic", tier=ModelTier.WORKHORSE),
    ])


def _codex() -> AgentRecord:
    return _agent("codex", "openai", [_opt("gpt-5.4", provider="openai", family="openai")])


def _cursor() -> AgentRecord:
    return _agent(
        "cursor-agent", "xai",
        [_opt("grok-4.7", provider="cursor", family="xai")],
        adapter="cursor-agent", vendor="cursor",
    )


def _native_self() -> AgentRecord:
    return _agent(
        "native:self", "google",
        [_opt("host-default", provider="google", family="google", efforts=["default"])],
        native=True,
    )


def _omp(*, providers: tuple[str, ...] = ("deepseek", "zhipu-coding-plan", "openrouter")) -> AgentRecord:
    catalog = {
        "deepseek": _opt("deepseek-v4-pro", provider="deepseek", family="deepseek"),
        "zhipu-coding-plan": _opt("glm-5.4", provider="zhipu-coding-plan", family="zhipu"),
        "openrouter": _opt("openrouter-flagship", provider="openrouter", family="openrouter"),
    }
    return _agent("omp", "zhipu", [catalog[name] for name in providers], adapter="omp", vendor="omp")


def _dsh(*, providers: tuple[str, ...] = ("github-copilot", "deepseek-official", "deepseek-account")) -> AgentRecord:
    catalog = {
        "github-copilot": _opt("claude-opus-copilot", provider="github-copilot", family="anthropic"),
        "deepseek-official": _opt("deepseek-reasoner", provider="deepseek-official", family="deepseek"),
        "deepseek-account": _opt("deepseek-account-pro", provider="deepseek-account", family="deepseek"),
    }
    return _agent("deepseek-harness", "deepseek", [catalog[name] for name in providers], vendor="deepseek")


def _kimi() -> AgentRecord:
    return _agent("kimi-code", "moonshot", [_opt("kimi-for-coding", provider="moonshot", family="moonshot")])


def _research() -> AgentRecord:
    return _agent(
        "native:research", "google",
        [_opt("research-default", provider="google", family="google", tier=ModelTier.WORKHORSE, efforts=["default"])],
        native=True, caps=["code_read", "web"],
    )


def _browser() -> AgentRecord:
    return _agent(
        "native:browser", "google",
        [_opt("browser-default", provider="google", family="google", efforts=["default"])],
        native=True, caps=["browser", "ui_verify"],
    )


def _grok_build() -> AgentRecord:
    return _agent(
        "grok-build", "xai",
        [_opt("grok-4.7", provider="cursor", family="xai")],
        adapter="cursor-agent", vendor="xai",
    )


def _omp_work(*, providers: tuple[str, ...] = ("deepseek", "zhipu-coding-plan", "openrouter")) -> AgentRecord:
    catalog = {
        "deepseek": _opt("deepseek-v4-pro", provider="deepseek", family="deepseek"),
        "zhipu-coding-plan": _opt("glm-5.4", provider="zhipu-coding-plan", family="zhipu"),
        "openrouter": _opt("openrouter-flagship", provider="openrouter", family="openrouter"),
    }
    return _agent("omp-work", "zhipu", [catalog[name] for name in providers], adapter="omp", vendor="omp")


def _generic() -> AgentRecord:
    return _agent(
        "custom-cli", "custom",
        [_opt("custom-flagship", provider="custom", family="custom")],
        adapter="generic_cli",
    )


def _full_roster() -> list[AgentRecord]:
    return [
        _claude(), _codex(), _cursor(), _native_self(), _omp(), _dsh(), _research(), _kimi(), _browser(),
    ]


@pytest.fixture
def router() -> Router:
    paths = resolve_paths()
    ensure_dirs(paths)
    save_yaml_file(paths.config_dir / "preferences.yaml", {})
    return Router(Ledger(paths.db_path), paths)


def _route(router: Router, role: TaskRole, agents: list[AgentRecord], **kwargs: object):
    access = AccessMode.WRITE if role == TaskRole.IMPLEMENT else AccessMode.READ_ONLY
    brief = TaskBrief(goal="capability routing", role=role, access=access, **kwargs)
    return router.route(brief, agents)


def _selected(decision) -> tuple[str, str | None]:
    assert decision.selected_agent is not None, decision
    return decision.selected_agent.agent_id, decision.selected_provider


def test_shipped_priors_keep_non_chain_sections() -> None:
    priors = load_priors()
    assert set(priors) >= {
        "agents", "fallback_chains", "tier_rules", "role_risk_tier_matrix", "tier_effort_map", "effort_ladder",
    }
    assert "cursor-agent" in priors["agents"]
    assert priors["fallback_chains"]["verify_ui"] == ["native:browser"]


@pytest.mark.parametrize(("role", "risk", "expected"), [
    (TaskRole.DESIGN, RiskLevel.MEDIUM, ("claude-code", "anthropic")),
    (TaskRole.VERIFY_REVIEW, RiskLevel.MEDIUM, ("claude-code", "anthropic")),
    (TaskRole.IMPLEMENT, RiskLevel.MEDIUM, ("claude-code", "anthropic")),
    (TaskRole.EXPLORE, RiskLevel.MEDIUM, ("claude-code", "anthropic")),
    (TaskRole.EXPLORE, RiskLevel.HIGH, ("claude-code", "anthropic")),
    (TaskRole.VERIFY_UI, RiskLevel.MEDIUM, ("native:browser", "google")),
])
def test_default_capability_order_with_empty_preferences(
    router: Router, role: TaskRole, risk: RiskLevel, expected: tuple[str, str],
) -> None:
    decision = _route(router, role, _full_roster(), risk=risk)
    assert _selected(decision) == expected
    if role == TaskRole.EXPLORE and risk == RiskLevel.MEDIUM:
        assert decision.selected_tier == ModelTier.WORKHORSE.value
        assert decision.selected_model == "claude-sonnet-5-5"
    if role == TaskRole.EXPLORE and risk == RiskLevel.HIGH:
        assert decision.selected_tier == ModelTier.FLAGSHIP.value
        assert decision.selected_model == "claude-opus-5-5"


@pytest.mark.parametrize(("role", "without", "expected"), [
    (TaskRole.DESIGN, {"claude-code"}, ("codex", "openai")),
    (TaskRole.DESIGN, {"claude-code", "codex"}, ("cursor-agent", "cursor")),
    (TaskRole.DESIGN, {"claude-code", "codex", "cursor-agent"}, ("native:self", "google")),
    (TaskRole.VERIFY_REVIEW, {"claude-code", "codex", "cursor-agent", "native:self"}, ("omp", "deepseek")),
    (TaskRole.IMPLEMENT, {"claude-code", "codex", "cursor-agent"}, ("deepseek-harness", "deepseek-official")),
    (TaskRole.EXPLORE, {"claude-code", "codex", "cursor-agent"}, ("native:research", "google")),
])
def test_default_chain_falls_through_absent_leaders(
    router: Router, role: TaskRole, without: set[str], expected: tuple[str, str],
) -> None:
    roster = [agent for agent in _full_roster() if agent.agent_id not in without]
    assert _selected(_route(router, role, roster)) == expected


def test_explore_high_prefers_flagship_copilot_over_workhorse_research(router: Router) -> None:
    roster = [agent for agent in _full_roster() if agent.agent_id not in {"claude-code", "codex", "cursor-agent"}]
    decision = _route(router, TaskRole.EXPLORE, roster, risk=RiskLevel.HIGH)
    assert _selected(decision) == ("deepseek-harness", "github-copilot")
    assert decision.selected_tier == ModelTier.FLAGSHIP.value


@pytest.mark.parametrize(("role", "omp_providers", "dsh_providers", "expected"), [
    (TaskRole.DESIGN, ("deepseek", "zhipu-coding-plan"), ("deepseek-official",), ("omp", "deepseek")),
    (TaskRole.DESIGN, ("zhipu-coding-plan",), ("deepseek-official",), ("deepseek-harness", "deepseek-official")),
    (TaskRole.DESIGN, ("zhipu-coding-plan",), (), ("omp", "zhipu-coding-plan")),
    (TaskRole.VERIFY_REVIEW, ("deepseek", "zhipu-coding-plan"), ("deepseek-official",), ("omp", "deepseek")),
    (TaskRole.VERIFY_REVIEW, ("zhipu-coding-plan",), ("deepseek-official",), ("deepseek-harness", "deepseek-official")),
    (TaskRole.IMPLEMENT, ("deepseek", "zhipu-coding-plan"), ("deepseek-official",), ("deepseek-harness", "deepseek-official")),
    (TaskRole.IMPLEMENT, ("deepseek", "zhipu-coding-plan"), (), ("omp", "deepseek")),
    (TaskRole.IMPLEMENT, ("zhipu-coding-plan",), (), ("omp", "zhipu-coding-plan")),
])
def test_provider_qualified_default_order(
    router: Router,
    role: TaskRole,
    omp_providers: tuple[str, ...],
    dsh_providers: tuple[str, ...],
    expected: tuple[str, str],
) -> None:
    agents = [_omp(providers=omp_providers)]
    if dsh_providers:
        agents.append(_dsh(providers=dsh_providers))
    if role == TaskRole.IMPLEMENT:
        agents.append(_native_self())
    assert _selected(_route(router, role, agents)) == expected


def test_implement_falls_through_to_native_self_after_omp_and_dsh(router: Router) -> None:
    assert _selected(_route(router, TaskRole.IMPLEMENT, [_native_self()])) == ("native:self", "google")


@pytest.mark.parametrize("role", [TaskRole.DESIGN, TaskRole.VERIFY_REVIEW, TaskRole.IMPLEMENT])
def test_bare_omp_and_dsh_catch_unlisted_providers(router: Router, role: TaskRole) -> None:
    omp_only = _route(router, role, [_omp(providers=("openrouter",))])
    assert _selected(omp_only) == ("omp", "openrouter")
    dsh_only = _route(router, role, [_dsh(providers=("deepseek-account",))])
    assert _selected(dsh_only) == ("deepseek-harness", "deepseek-account")


def test_expand_fallback_chain_inherits_adapter_slots_and_trails_generic() -> None:
    by_id = {
        agent.agent_id: agent
        for agent in [_codex(), _cursor(), _grok_build(), _omp(), _omp_work(), _generic()]
    }
    expanded = _expand_fallback_chain(
        ["codex", "cursor-agent", "omp@deepseek", "omp@zhipu-coding-plan", "omp"],
        by_id,
    )
    assert expanded == [
        ("codex",),
        ("cursor-agent",),
        ("grok-build",),
        ("omp", "deepseek"),
        ("omp-work", "deepseek"),
        ("omp", "zhipu-coding-plan"),
        ("omp-work", "zhipu-coding-plan"),
        ("omp",),
        ("omp-work",),
        ("custom-cli",),
    ]


def test_grok_build_inherits_cursor_agent_slot(router: Router) -> None:
    absent = [_codex(), _grok_build(), _native_self()]
    assert _selected(_route(router, TaskRole.DESIGN, absent)) == ("codex", "openai")
    assert _selected(_route(
        router, TaskRole.DESIGN, absent, exclude_families=["openai"],
    )) == ("grok-build", "cursor")

    save_yaml_file(router.paths.config_dir / "preferences.yaml", {"disabled_agents": ["cursor-agent"]})
    disabled = [_codex(), _cursor(), _grok_build(), _native_self()]
    assert _selected(_route(
        router, TaskRole.VERIFY_REVIEW, disabled, exclude_families=["openai"],
    )) == ("grok-build", "cursor")

    save_yaml_file(router.paths.config_dir / "preferences.yaml", {})
    healthy = [_codex(), _cursor(), _grok_build(), _native_self()]
    decision = _route(router, TaskRole.VERIFY_REVIEW, healthy, exclude_families=["openai"])
    assert _selected(decision) == ("cursor-agent", "cursor")
    assert decision.alternatives[0] == "grok-build"


def test_omp_work_inherits_qualified_and_bare_omp_slots(router: Router) -> None:
    assert _selected(_route(router, TaskRole.DESIGN, [_omp_work()])) == ("omp-work", "deepseek")
    assert _selected(_route(
        router, TaskRole.DESIGN, [_omp_work(providers=("zhipu-coding-plan", "openrouter"))],
    )) == ("omp-work", "zhipu-coding-plan")
    assert _selected(_route(
        router, TaskRole.IMPLEMENT, [_omp_work(providers=("openrouter",))],
    )) == ("omp-work", "openrouter")


def test_explicit_custom_ids_keep_position_without_duplication(router: Router) -> None:
    save_yaml_file(router.paths.config_dir / "preferences.yaml", {
        "fallback_chains": {"design": ["grok-build", "claude-code", "cursor-agent"]},
    })
    agents = [_claude(), _cursor(), _grok_build()]
    decision = _route(router, TaskRole.DESIGN, agents)
    assert _selected(decision) == ("grok-build", "cursor")
    expanded = _expand_fallback_chain(
        ["grok-build", "claude-code", "cursor-agent"],
        {agent.agent_id: agent for agent in agents},
    )
    assert [entry[0] for entry in expanded].count("grok-build") == 1
    assert expanded[0] == ("grok-build",)


def test_generic_cli_custom_agents_still_trail(router: Router) -> None:
    agents = [_kimi(), _generic()]
    assert _selected(_route(router, TaskRole.DESIGN, agents)) == ("kimi-code", "moonshot")
    assert _selected(_route(router, TaskRole.DESIGN, [_generic()])) == ("custom-cli", "custom")


def test_critical_review_without_local_chains_routes_to_grok_build(router: Router) -> None:
    roster = [_codex(), _grok_build(), _omp(), _dsh(), _kimi(), _native_self()]
    decision = _route(
        router,
        TaskRole.VERIFY_REVIEW,
        roster,
        risk=RiskLevel.CRITICAL,
        exclude_families=["openai"],
    )
    assert _selected(decision) == ("grok-build", "cursor")
    assert decision.selected_family == "xai"
    assert decision.selected_agent is not None and decision.selected_agent.adapter == "cursor-agent"
