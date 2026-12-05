"""Deterministic routing across worker harnesses, provider channels and model tiers."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AuthState,
    BreakerState,
    CredentialStatus,
    FailureKind,
    HealthLevel,
    ModelOption,
    ModelTier,
    RiskLevel,
    TaskBrief,
    TaskRole,
)
from oh_bros.discovery.engine import classify_model_tier, load_priors
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, get_configured_agent_sandbox_mode
from oh_bros.paths import OhBrosPaths, load_yaml_file, resolve_paths
from oh_bros.routing.circuit_breaker import (
    CircuitBreakerManager,
    account_breaker_key,
    channel_breaker_key,
    mode_breaker_key,
    model_breaker_key,
    resolve_channel_key,
)
from oh_bros.storage.sqlite_ledger import Ledger

_TIER_ORDER = (ModelTier.FAST, ModelTier.WORKHORSE, ModelTier.FLAGSHIP)


@dataclass
class RouteDecision:
    selected_agent: AgentRecord | None
    selected_model: str | None
    selected_effort: str | None
    alternatives: list[str] = field(default_factory=list)
    filtered_out: dict[str, str] = field(default_factory=dict)
    degraded_reason: str | None = None
    selected_provider: str | None = None
    selected_provider_channel: str | None = None
    selected_account_fingerprint: str = "default"
    selected_tier: str | None = None
    selected_family: str | None = None


def escalate_tier(current_tier: str | ModelTier) -> ModelTier:
    index = _TIER_ORDER.index(ModelTier(current_tier))
    return _TIER_ORDER[min(index + 1, len(_TIER_ORDER) - 1)]


def desired_tier(brief: TaskBrief, priors: dict[str, Any]) -> ModelTier:
    if brief.tier in _TIER_ORDER:
        return ModelTier(brief.tier)
    if brief.risk == RiskLevel.HIGH:
        return ModelTier.FLAGSHIP
    role_matrix = priors.get("role_risk_tier_matrix", {}).get(brief.role.value, {})
    return ModelTier(role_matrix.get(brief.risk.value, ModelTier.WORKHORSE))


def _required_capability(brief: TaskBrief) -> str:
    if brief.role == TaskRole.VERIFY_UI:
        return "ui_verify"
    return "code_write" if brief.access == AccessMode.WRITE else "code_read"


def _matches_provider(option: ModelOption, provider: str) -> bool:
    provider = provider.strip().lower()
    return option.provider.lower() == provider or option.provider_channel.startswith(f"{provider}:")


def _native_dsh_file_only(agent: AgentRecord, access: AccessMode, sandbox_mode: str) -> bool:
    probe = agent.mode_probes.get("write")
    return (
        agent.agent_id == "deepseek-harness" and access == AccessMode.WRITE and sandbox_mode == SANDBOX_NATIVE
        and probe is not None and probe.sandbox_mode == SANDBOX_NATIVE
        and probe.llm_passed is True and probe.shell_passed is False
    )


class Router:
    def __init__(self, ledger: Ledger, paths: OhBrosPaths | None = None) -> None:
        self.ledger = ledger
        self.paths = paths or resolve_paths()
        self.breakers = CircuitBreakerManager(ledger)
        self.priors = load_priors()

    def _fallback_chain(self, role: TaskRole, preferences: dict[str, Any]) -> list[str]:
        chains = preferences.get("fallback_chains")
        override = chains.get(role.value) if isinstance(chains, dict) else None
        if isinstance(override, list):
            return [entry for entry in override if isinstance(entry, str)]
        return list(self.priors.get("fallback_chains", {}).get(role.value, []))

    def _options(self, agent: AgentRecord, preferences: dict[str, Any]) -> list[ModelOption]:
        if agent.model_options:
            options = []
            record_channel = resolve_channel_key(
                agent.vendor, agent.account_fingerprint,
                agent.provider_channel if agent.provider_channel != "default" else None,
            )
            record_provider = record_channel.split(":", 1)[0]
            for option in agent.model_options:
                raw_channel = option.provider_channel if option.provider_channel != "default" else None
                provider = option.provider or (
                    raw_channel.split(":", 1)[0] if raw_channel and ":" in raw_channel else record_provider
                )
                account = option.account_fingerprint
                if not raw_channel and account == "default":
                    account = agent.account_fingerprint
                    if provider.lower() == record_provider:
                        raw_channel = record_channel
                channel = resolve_channel_key(provider, account, raw_channel)
                options.append(option.model_copy(update={
                    "provider": provider, "provider_channel": channel, "account_fingerprint": account,
                }))
            return options

        status = {
            AuthState.VERIFIED: CredentialStatus.VERIFIED,
            AuthState.UNKNOWN: CredentialStatus.PRESENT,
        }.get(agent.auth_state, CredentialStatus.MISSING)
        slug = agent.default_model or "default"
        tier, tier_source = classify_model_tier(slug, preferences=preferences, priors=self.priors)
        channel = resolve_channel_key(
            agent.vendor, agent.account_fingerprint, agent.provider_channel if agent.provider_channel != "default" else None,
        )
        return [ModelOption(
            slug=slug,
            provider=channel.split(":", 1)[0],
            provider_channel=channel,
            account_fingerprint=agent.account_fingerprint,
            family=agent.family,
            tier=tier,
            tier_src=tier_source,
            efforts=agent.efforts,
            credential=status,
        )]

    def _pick_effort(self, agent: AgentRecord, option: ModelOption, brief: TaskBrief) -> str | None:
        allowed = option.efforts or agent.efforts
        tier_effort = self.priors.get("tier_effort_map", {}).get(option.tier.value)
        ladder = self.priors.get("effort_ladder", {}).get(brief.role.value, {})
        if not allowed:
            return brief.effort
        for effort in (brief.effort, tier_effort, ladder.get(brief.risk.value)):
            if effort in allowed:
                return effort
        return allowed[-1]

    def _harness_rejection(self, agent: AgentRecord, brief: TaskBrief, disabled: set[str]) -> str | None:
        if agent.agent_id in disabled:
            return "disabled in preferences.yaml"
        if agent.health == HealthLevel.ABSENT or not agent.selected_binary:
            return "not installed / absent"
        if not agent.model_options and agent.auth_state in (AuthState.FAILED, AuthState.REQUIRED):
            return f"auth={agent.auth_state.value}"

        version = agent.version or "unknown"
        mode = brief.access.value
        sandbox_mode = (
            get_configured_agent_sandbox_mode(agent.agent_id, paths=self.paths)
            if brief.access == AccessMode.WRITE else SANDBOX_NATIVE
        )
        breaker = self.breakers.evaluate(mode_breaker_key(agent.agent_id, version, mode, sandbox_mode=sandbox_mode))
        if breaker.state == BreakerState.OPEN and not (
            breaker.failure_kind == FailureKind.SANDBOX_BROKEN and _native_dsh_file_only(agent, brief.access, sandbox_mode)
        ):
            return f"mode '{mode}' circuit-broken on v{version}: {breaker.reason[:60]}"

        required = _required_capability(brief)
        if required not in agent.capabilities:
            return f"missing capabilities: {required}"
        return None

    def _option_rejection(
        self,
        agent: AgentRecord,
        option: ModelOption,
        brief: TaskBrief,
        *,
        multi_channel: bool,
        allow_unknown: bool,
    ) -> str | None:
        if option.credential in (CredentialStatus.MISSING, CredentialStatus.INVALID):
            return f"credential={option.credential.value}"
        if option.credential == CredentialStatus.UNKNOWN and not allow_unknown:
            return "credential=unknown (channel requires verification)"
        family = option.family.lower()
        if family in {name.lower() for name in brief.exclude_families}:
            return f"excluded family '{option.family}' (cross-family independence)"
        if brief.role == TaskRole.VERIFY_REVIEW and brief.exclude_families and family == "unknown":
            return "unknown family (cross-family independence cannot be verified)"

        channel = option.provider_channel
        keys = [("channel", channel_breaker_key(channel)), ("model", model_breaker_key(channel, option.slug))]
        if not multi_channel:
            keys.append(("account", account_breaker_key(agent.vendor, agent.account_fingerprint)))
        for scope, key in keys:
            breaker = self.breakers.evaluate(key, current_cred_fingerprint=agent.credential_fingerprint)
            if breaker.state == BreakerState.OPEN:
                return f"{scope} circuit_open({breaker.failure_kind.value}): {breaker.reason[:80]}"
        return None

    def route(self, brief: TaskBrief, agents: list[AgentRecord]) -> RouteDecision:
        preferences = load_yaml_file(self.paths.config_dir / "preferences.yaml")
        disabled_ids = preferences.get("disabled_agents")
        disabled = {str(agent_id) for agent_id in disabled_ids} if isinstance(disabled_ids, list) else set()
        by_id = {agent.agent_id: agent for agent in agents}
        chain = [tuple(entry.split("@", 1)) for entry in self._fallback_chain(brief.role, preferences)]
        ordered_ids = {entry[0] for entry in chain}
        chain.extend((agent_id,) for agent_id in by_id if agent_id not in ordered_ids)
        options_by_id = {agent_id: self._options(agent, preferences) for agent_id, agent in by_id.items()}
        filtered: dict[str, str] = {}

        def candidates(
            entries: list[tuple[str, ...]], *, pinned: bool = False, use_selectors: bool = False,
        ) -> list[tuple[AgentRecord, ModelOption]]:
            eligible = []
            seen: set[tuple[str, str, str]] = set()
            for agent_id, *providers in entries:
                agent = by_id.get(agent_id)
                if agent is None:
                    continue
                options = options_by_id[agent_id]
                multi_channel = len({option.provider_channel for option in options}) > 1
                rejection = self._harness_rejection(agent, brief, disabled)
                for option in options:
                    if providers and not _matches_provider(option, providers[0]):
                        continue
                    if use_selectors and brief.provider and not _matches_provider(option, brief.provider):
                        continue
                    if use_selectors and brief.provider_channel:
                        requested_channel = resolve_channel_key(option.provider, option.account_fingerprint, brief.provider_channel)
                        if requested_channel != option.provider_channel:
                            continue
                    if pinned and brief.model and brief.model.casefold() != option.slug.casefold():
                        continue
                    identity = (agent_id, option.provider_channel, option.slug.casefold())
                    if identity in seen:
                        continue
                    seen.add(identity)
                    reason = rejection or self._option_rejection(
                        agent, option, brief, multi_channel=multi_channel,
                        allow_unknown=pinned or not agent.model_options,
                    )
                    if reason:
                        label = agent_id if len(options) == 1 else f"{agent_id}@{option.provider_channel}#{option.slug}"
                        filtered[label] = reason
                    else:
                        eligible.append((agent, option))
            return eligible

        def decision(
            selection: tuple[AgentRecord, ModelOption],
            remaining: list[tuple[AgentRecord, ModelOption]],
            degraded: str | None = None,
        ) -> RouteDecision:
            agent, option = selection
            alternatives = list(dict.fromkeys(other.agent_id for other, _ in remaining if other.agent_id != agent.agent_id))
            return RouteDecision(
                selected_agent=agent,
                selected_model=option.slug,
                selected_effort=self._pick_effort(agent, option, brief),
                alternatives=alternatives[:3],
                filtered_out=filtered,
                degraded_reason=degraded,
                selected_provider=option.provider,
                selected_provider_channel=option.provider_channel,
                selected_account_fingerprint=option.account_fingerprint,
                selected_tier=option.tier.value,
                selected_family=option.family,
            )

        pinned_agent = brief.agent if brief.agent and brief.agent != "auto" else None

        def shell_broken(agent: AgentRecord) -> bool:
            probe = agent.mode_probes.get("write")
            return (
                brief.access == AccessMode.WRITE and probe is not None and probe.shell_passed is False
                and probe.sandbox_mode == get_configured_agent_sandbox_mode(agent.agent_id, paths=self.paths)
            )

        pin_failure = None
        if pinned_agent or brief.model:
            pinned_entries = [(pinned_agent,)] if pinned_agent else list(dict.fromkeys((entry[0],) for entry in chain))
            pinned_options = candidates(pinned_entries, pinned=True, use_selectors=True)
            if pinned_options:
                if pinned_agent:
                    pinned_options.sort(key=lambda pair: (
                        pair[1].provider_channel != pair[0].provider_channel, pair[1].slug != pair[0].default_model,
                    ))
                else:
                    pinned_options.sort(key=lambda pair: shell_broken(pair[0]))
                return decision(pinned_options[0], pinned_options[1:])
            request = pinned_agent or brief.model
            if pinned_agent and pinned_agent not in by_id:
                filtered[pinned_agent] = "unknown agent_id"
            if not filtered:
                filtered[request] = "no matching model or provider channel in the catalog"
            pin_failure = f"Requested pin '{request}' unavailable ({next(iter(filtered.values()))})."
            if brief.pin_mode == "strict":
                return RouteDecision(None, None, None, filtered_out=filtered, degraded_reason=pin_failure)

        eligible = candidates(chain, use_selectors=not pin_failure)
        target = desired_tier(brief, self.priors)
        if not eligible:
            return RouteDecision(
                None, None, None, filtered_out=filtered,
                degraded_reason=f"{pin_failure or ''} No eligible agent available for role '{brief.role.value}'.".strip(),
            )
        target_index = _TIER_ORDER.index(target)
        tier_order = (target, *_TIER_ORDER[target_index + 1:], *reversed(_TIER_ORDER[:target_index]))
        eligible.sort(key=lambda pair: (
            tier_order.index(pair[1].tier), shell_broken(pair[0]), pair[1].tier_src == "inferred",
        ))
        agent, option = eligible[0]
        downgraded = _TIER_ORDER.index(option.tier) < target_index
        if downgraded and brief.risk == RiskLevel.HIGH and target == ModelTier.FLAGSHIP and not brief.allow_tier_downgrade:
            for agent, option in eligible:
                filtered[f"{agent.agent_id}@{option.provider_channel}#{option.slug}"] = (
                    f"{option.tier.value} is below required flagship tier"
                )
            return RouteDecision(
                None, None, None, filtered_out=filtered,
                degraded_reason="No eligible flagship model for high-risk task. Set allow_tier_downgrade=True to use a lower tier.",
            )
        reasons = [pin_failure] if pin_failure else []
        if downgraded:
            reasons.append(f"Tier downgraded from {target.value} to {option.tier.value}.")
        return decision((agent, option), eligible[1:], " ".join(reasons) or None)

