"""Deterministic routing across worker harnesses, provider channels and model tiers."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from oh_bros.adapters.antigravity import is_gemini_model
from oh_bros.adapters.base import is_offline_network_policy
from oh_bros.adapters.cursor_agent import is_grok_model
from oh_bros.adapters.registry import agent_adapter_supports_read_only_offline
from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AuthState,
    BreakerState,
    CredentialStatus,
    ExecutorKind,
    FailureKind,
    HealthLevel,
    ModeProbeResult,
    ModelOption,
    ModelTier,
    RiskLevel,
    TaskBrief,
    TaskRole,
)
from oh_bros.discovery.engine import classify_model_tier, load_priors
from oh_bros.sandbox_rules import (
    SANDBOX_NATIVE,
    SANDBOX_WORKTREE_UNCONFINED,
    get_configured_agent_sandbox_mode,
)
from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.quality.independence import normalize_family
from oh_bros.routing.circuit_breaker import (
    CircuitBreakerManager,
    account_breaker_key,
    channel_breaker_key,
    liveness_breaker_key,
    mode_breaker_key,
    model_breaker_key,
    resolve_channel_key,
)
from oh_bros.routing.policy import (
    EFFORT_RANK, RoutingPolicy, RoutingPolicyError, load_routing_policy_safe, resolve_effort_for_option,
)
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.runtime_primitives import resolve_model_binding

_TIER_ORDER = (ModelTier.FAST, ModelTier.WORKHORSE, ModelTier.FLAGSHIP)
_DELIVERABLE_ROLES = frozenset({TaskRole.DESIGN, TaskRole.IMPLEMENT, TaskRole.VERIFY_REVIEW})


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
    policy_override: bool = False
    review_independence: str = "independent"


@dataclass
class _Candidate:
    agent: AgentRecord
    option: ModelOption
    effort: str | None
    effort_met: bool
    entry_index: int = 0


def _role_preferred_model(preferences: dict[str, Any], role: TaskRole, agent_id: str) -> str | None:
    role_models = preferences.get("role_models")
    if not isinstance(role_models, dict):
        return None
    per_agent = role_models.get(role.value)
    if not isinstance(per_agent, dict):
        return None
    preferred = per_agent.get(agent_id)
    if not isinstance(preferred, str):
        return None
    preferred = preferred.strip()
    return preferred or None


def escalate_tier(current_tier: str | ModelTier) -> ModelTier:
    index = _TIER_ORDER.index(ModelTier(current_tier))
    return _TIER_ORDER[min(index + 1, len(_TIER_ORDER) - 1)]


def _configured_lower_tier(policy: RoutingPolicy, role: TaskRole, risk: RiskLevel) -> bool:
    """True when preferences explicitly lower this role/risk below the flagship tier floor."""
    configured = policy.role_risk_tier_matrix.get(role, {}).get(risk)
    if configured is None:
        return False
    try:
        return _TIER_ORDER.index(ModelTier(configured)) < _TIER_ORDER.index(ModelTier.FLAGSHIP)
    except ValueError:
        return False


def _configured_lower_effort(policy: RoutingPolicy, role: TaskRole, risk: RiskLevel) -> bool:
    """True when preferences explicitly configure a sub-`high` effort floor for this role/risk.

    An explicit global (or per-role) `min_effort >= high` wins over any lower ladder entry: the R-IQ
    hard floor must stay active so the operator's explicit minimum is never waived by a matrix row.
    """
    effective = policy.effective_min_effort(role)
    if effective is not None and EFFORT_RANK.get(effective, -1) >= EFFORT_RANK["high"]:
        return False
    role_override = policy.per_role.get(role)
    if role_override is not None and role_override.min_effort is not None:
        return EFFORT_RANK.get(role_override.min_effort, -1) < EFFORT_RANK["high"]
    configured = policy.effort_ladder.get(role, {}).get(risk)
    return configured is not None and EFFORT_RANK.get(configured, -1) < EFFORT_RANK["high"]


def _deliverable_tier_floor(brief: TaskBrief, policy: RoutingPolicy) -> bool:
    """R-IQ flagship tier floor for automatically routed deliverable roles (all risks)."""
    if brief.role not in _DELIVERABLE_ROLES:
        return False
    if brief.allow_tier_downgrade or (brief.override_reason or "").strip():
        return False
    if brief.tier in _TIER_ORDER or brief.model:
        return False
    return not _configured_lower_tier(policy, brief.role, brief.risk)


def _deliverable_effort_floor(brief: TaskBrief, policy: RoutingPolicy) -> bool:
    """R-IQ `>= high` effort floor for automatically routed deliverable roles (all risks).

    The floor applies whenever the effective required effort is `>= high`, whether it comes from
    R-IQ or from an explicit `policy.min_effort >= high`; only an explicitly configured sub-`high`
    per-role/ladder effort lowers it.
    """
    if brief.role not in _DELIVERABLE_ROLES:
        return False
    if brief.allow_tier_downgrade or (brief.override_reason or "").strip():
        return False
    return not _configured_lower_effort(policy, brief.role, brief.risk)


def desired_tier(brief: TaskBrief, priors: dict[str, Any], policy: RoutingPolicy | None = None) -> ModelTier:
    policy = policy or RoutingPolicy()
    if brief.risk == RiskLevel.CRITICAL:
        # R-IQ hard floor: CRITICAL is never downgradable by any policy/matrix override.
        return ModelTier.FLAGSHIP
    floor = policy.effective_min_tier(brief.role)
    if brief.tier in _TIER_ORDER:
        target = ModelTier(brief.tier)
        if (brief.override_reason or "").strip():
            return target
        if _TIER_ORDER.index(target) < _TIER_ORDER.index(floor) and brief.pin_mode == "strict":
            raise RoutingPolicyError(f"Requested tier '{target}' is below min_tier '{floor}'. Supply an override_reason.")
    else:
        row = {
            **priors.get("role_risk_tier_matrix", {}).get(brief.role, {}),
            **policy.role_risk_tier_matrix.get(brief.role, {}),
        }
        default = (
            ModelTier.FLAGSHIP
            if brief.role in _DELIVERABLE_ROLES or brief.risk in (RiskLevel.HIGH, RiskLevel.CRITICAL)
            else ModelTier.WORKHORSE
        )
        target = ModelTier(row.get(brief.risk, default))
    return max(target, floor, key=_TIER_ORDER.index)


def _required_capability(brief: TaskBrief) -> str:
    if brief.role == TaskRole.VERIFY_UI:
        return "ui_verify"
    return "code_write" if brief.access == AccessMode.WRITE else "code_read"


def _matches_provider(option: ModelOption, provider: str) -> bool:
    provider = provider.strip().lower()
    return option.provider.lower() == provider or option.provider_channel.startswith(f"{provider}:")


def _matches_selectors(option: ModelOption, brief: TaskBrief) -> bool:
    if brief.provider and not _matches_provider(option, brief.provider):
        return False
    return not brief.provider_channel or option.provider_channel == resolve_channel_key(
        option.provider, option.account_fingerprint, brief.provider_channel,
    )


def _family_rejection(option: ModelOption, brief: TaskBrief, *, agent_family: str | None = None) -> str | None:
    if not brief.exclude_families:
        return None
    excluded = set(map(normalize_family, brief.exclude_families))
    for raw in (option.family, agent_family) if agent_family is not None else (option.family,):
        family = normalize_family(raw)
        if not family:
            return "unknown family (cross-family independence cannot be verified)"
        if family in excluded:
            return f"excluded family '{raw}' (cross-family independence)"
    return None


def _review_safety_override(brief: TaskBrief) -> bool:
    return (brief.role == TaskRole.VERIFY_REVIEW and brief.risk != RiskLevel.CRITICAL
            and bool((brief.safety_override_reason or "").strip()))


def _is_timeout_probe(probe: ModeProbeResult | None) -> bool:
    if probe is None:
        return False
    reason = (probe.reason or "").strip().lower()
    return reason.startswith((f"{FailureKind.IDLE_TIMEOUT.value}:", f"{FailureKind.TIMEOUT.value}:"))


def _native_dsh_file_only(agent: AgentRecord, access: AccessMode, sandbox_mode: str) -> bool:
    probe = agent.mode_probes.get("write")
    return (
        agent.agent_id == "deepseek-harness" and access == AccessMode.WRITE and sandbox_mode == SANDBOX_NATIVE
        and probe is not None and probe.sandbox_mode == SANDBOX_NATIVE
        and probe.llm_passed is True and probe.shell_passed is False
        and not _is_timeout_probe(probe)
    )


def _expand_fallback_chain(raw_chain: Sequence[str], by_id: Mapping[str, AgentRecord]) -> list[tuple[str, ...]]:
    """Expand a fallback chain so custom agents inherit their adapter's default slots."""
    base_entries = [tuple(entry.split("@", 1)) for entry in raw_chain]
    explicit_ids = {entry[0] for entry in base_entries}
    adapter_followers: dict[str, list[str]] = {}
    trailing: list[str] = []
    for agent_id, agent in by_id.items():
        if agent_id in explicit_ids:
            continue
        if agent.adapter and agent.adapter in explicit_ids:
            adapter_followers.setdefault(agent.adapter, []).append(agent_id)
        else:
            trailing.append(agent_id)
    expanded: list[tuple[str, ...]] = []
    for entry_agent, *providers in base_entries:
        expanded.append((entry_agent, *providers))
        for follower_id in adapter_followers.get(entry_agent, ()):
            expanded.append((follower_id, *providers))
    for agent_id in trailing:
        expanded.append((agent_id,))
    return expanded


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
        cursor = agent.agent_id == "cursor-agent" or agent.adapter == "cursor-agent"
        antigravity = agent.agent_id == "antigravity" or agent.adapter == "antigravity"
        if agent.model_options:
            options = []
            for option in agent.model_options:
                if (cursor and not is_grok_model(option.slug)) or (antigravity and not is_gemini_model(option.slug)):
                    continue  # Persisted records may predate the model restrictions.
                provider, channel, account = resolve_model_binding(agent, option)
                options.append(option.model_copy(update={
                    "provider": provider, "provider_channel": channel, "account_fingerprint": account,
                }))
            return options

        if cursor or antigravity:
            # These adapters require an explicit eligible model.
            return []

        status = {
            AuthState.VERIFIED: CredentialStatus.VERIFIED,
            AuthState.UNKNOWN: CredentialStatus.PRESENT,
        }.get(agent.auth_state, CredentialStatus.MISSING)
        slug = agent.default_model or "default"
        metadata = self.priors.get("agents", {}).get(agent.agent_id, {}) if agent.executor == ExecutorKind.NATIVE else {}
        tier, tier_source = classify_model_tier(
            slug, preferences=preferences, priors=self.priors, default_tier=metadata.get("default_tier"),
        )
        provider, channel, account = resolve_model_binding(agent)
        return [ModelOption(
            slug=slug,
            provider=provider,
            provider_channel=channel,
            account_fingerprint=account,
            family=agent.family,
            tier=tier,
            tier_src=tier_source,
            efforts=agent.efforts,
            credential=status,
        )]

    def _harness_rejection(self, agent: AgentRecord, brief: TaskBrief, disabled: set[str]) -> str | None:
        if brief.access == AccessMode.READ_ONLY:
            if agent.agent_id == "native:self":
                return "read-only tasks cannot route to native:self (inherits write/shell tools without read-only isolation)"
            if is_offline_network_policy(brief) and not agent_adapter_supports_read_only_offline(agent.agent_id, agent.adapter):
                return f"network_policy '{brief.network_policy}' requires verified tool-level offline enforcement"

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

        if (
            (agent.agent_id == "cursor-agent" or agent.adapter == "cursor-agent")
            and brief.access == AccessMode.READ_ONLY
            and brief.requires_shell
        ):
            return "cursor-agent read-only mode denies Shell(*)"

        if (
            (agent.agent_id == "antigravity" or agent.adapter == "antigravity")
            and brief.access == AccessMode.READ_ONLY and brief.requires_shell
        ):
            return "antigravity read-only mode denies command(*)"

        if (
            (agent.agent_id == "kimi-code" or agent.adapter == "kimi-code")
            and brief.access == AccessMode.WRITE
            and brief.requires_shell
            and sandbox_mode != SANDBOX_WORKTREE_UNCONFINED
        ):
            return "kimi-code shell tools require worktree_unconfined in write mode"

        if (
            (agent.agent_id == "omp" or agent.adapter == "omp")
            and brief.access == AccessMode.WRITE
            and brief.requires_shell
            and sandbox_mode != SANDBOX_WORKTREE_UNCONFINED
        ):
            return "omp shell tools require worktree_unconfined in write mode"

        probe = agent.mode_probes.get(mode)
        if (
            brief.requires_shell
            and probe
            and probe.sandbox_mode == sandbox_mode
            and probe.shell_passed is False
            and not _is_timeout_probe(probe)
        ):
            return f"shell unavailable in {mode} mode"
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
        if (reason := _family_rejection(option, brief, agent_family=agent.family)) and not _review_safety_override(brief):
            return reason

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
        policy, preferences, error = load_routing_policy_safe(self.paths)
        if error:
            return RouteDecision(None, None, None, degraded_reason=error)
        # The unsharded integration gate consumes this reason to authorize another round.
        # Preserve it for audit and replay without granting a second, unrelated routing waiver.
        convergence_override = (
            brief.role == TaskRole.VERIFY_REVIEW
            and brief.review_target == "integration"
            and not brief.review_paths
            and bool((brief.override_reason or "").strip())
        )
        if convergence_override:
            brief = brief.model_copy(update={"override_reason": None, "allow_tier_downgrade": False})
        is_critical = brief.risk == RiskLevel.CRITICAL
        strict_floors = is_critical or convergence_override
        hard_tier_floor = _deliverable_tier_floor(brief, policy)
        hard_effort_floor = convergence_override or _deliverable_effort_floor(brief, policy)
        # LOW deliverables fail closed even when the catalog lacks a flagship (Round-1 contract);
        # higher risks gate on actual flagship availability below so a flagship-less catalog still
        # gets an explicitly-degraded fallback instead of a false "no eligible agent".
        min_tier = (
            ModelTier.FLAGSHIP
            if strict_floors or (hard_tier_floor and brief.risk == RiskLevel.LOW)
            else policy.effective_min_tier(brief.role)
        )
        min_effort = "xhigh" if is_critical else policy.effective_min_effort(brief.role)
        if hard_effort_floor and (
            min_effort is None or EFFORT_RANK.get(min_effort, -1) < EFFORT_RANK["high"]
        ):
            min_effort = "high"
        requested_effort = "xhigh" if is_critical else (None if brief.effort == "default" else brief.effort)
        if requested_effort and requested_effort not in EFFORT_RANK and not is_critical:
            return RouteDecision(None, None, None, degraded_reason=f"Unknown effort '{requested_effort}'.")
        try:
            target = ModelTier.FLAGSHIP if strict_floors else desired_tier(brief, self.priors, policy)
        except RoutingPolicyError as error:
            return RouteDecision(None, None, None, degraded_reason=str(error))
        override = (brief.override_reason or "").strip()
        tier_conflict = brief.tier in _TIER_ORDER and _TIER_ORDER.index(brief.tier) < _TIER_ORDER.index(min_tier)
        effort_conflict = bool(requested_effort and min_effort and EFFORT_RANK[requested_effort] < EFFORT_RANK[min_effort])
        notes = []
        for conflict, axis, requested, floor in (
            (tier_conflict, "tier", brief.tier, min_tier), (effort_conflict, "effort", brief.effort, min_effort),
        ):
            if conflict:
                detail = f"Requested {axis} '{requested}' is below min_{axis} '{floor}'."
                # The R-IQ effort floor is a safety clamp, not a pin failure: a caller that asked
                # for `low` on a deliverable task is raised to `high` with an explicit note instead
                # of failing the whole route (which would also break resuming stored briefs).
                riq_clamp = axis == "effort" and hard_effort_floor and not is_critical
                if not override and brief.pin_mode == "strict" and not is_critical and not riq_clamp:
                    if not convergence_override:
                        detail += " Supply an override_reason."
                    return RouteDecision(None, None, None, degraded_reason=detail)
                notes.append(detail if override or is_critical else f"{detail} Clamped to '{floor}'.")
        tier_efforts = {**self.priors.get("tier_effort_map", {}), **policy.tier_effort_map}
        ladder = {**self.priors.get("effort_ladder", {}).get(brief.role, {}), **policy.effort_ladder.get(brief.role, {})}
        tier_action = "fail" if is_critical else policy.effective_on_tier_floor_unmet(brief.role)
        effort_action = "strict" if strict_floors else policy.effective_on_effort_floor_unmet(brief.role)
        effort_floor = min_effort
        if effort_conflict and override and not is_critical:
            effort_floor = requested_effort

        def pick_effort(agent: AgentRecord, option: ModelOption) -> tuple[str | None, bool]:
            allowed = option.efforts or agent.efforts
            if not allowed and min_effort is None:
                return requested_effort, True
            effort_target = requested_effort or max(
                (tier_efforts.get(option.tier), ladder.get(brief.risk)),
                key=lambda name: EFFORT_RANK.get(name, -1) if name is not None else -1,
            )
            if is_critical:
                native_exempt = (
                    agent.agent_id == "native:self" and agent.executor == ExecutorKind.NATIVE
                    and policy.native_critical_eligible
                )
            else:
                native_exempt = not convergence_override and policy.is_native_effort_exempt(agent.agent_id, agent.executor)
            return resolve_effort_for_option(allowed, effort_target, effort_floor, native_exempt=native_exempt)

        disabled_ids = preferences.get("disabled_agents")
        disabled = {str(agent_id) for agent_id in disabled_ids} if isinstance(disabled_ids, list) else set()
        by_id = {agent.agent_id: agent for agent in agents}
        chain = _expand_fallback_chain(self._fallback_chain(brief.role, preferences), by_id)
        options_by_id = {agent_id: self._options(agent, preferences) for agent_id, agent in by_id.items()}
        filtered: dict[str, str] = {}

        channel_load = Counter(row["account_key"] for row in self.ledger.list_active_leases())

        def flagship_hint() -> str:
            if target != ModelTier.FLAGSHIP:
                return ""
            flagships = [
                option for agent_id, options in options_by_id.items()
                if self._harness_rejection(by_id[agent_id], brief, disabled) is None
                for option in options if option.tier == ModelTier.FLAGSHIP
                and _matches_selectors(option, brief)
                and _family_rejection(option, brief, agent_family=by_id[agent_id].family) is None
            ]
            if not flagships:
                return "No flagship models in the catalog."
            if all(option.credential == CredentialStatus.UNKNOWN for option in flagships):
                return "Flagship models exist only on credential=unknown channels. Verify the channel credentials."
            return ""

        def candidates(
            entries: Sequence[tuple[str, ...]], *, pinned: bool = False, use_selectors: bool = False,
        ) -> list[_Candidate]:
            eligible: list[_Candidate] = []
            below_candidates: list[_Candidate] = []
            seen: set[tuple[str, str, str]] = set()
            below_counts: Counter[str] = Counter()
            risk_rejections: Counter[str] = Counter()
            fallback_rejections: dict[str, str] = {}
            floor = min_tier if is_critical else (
                target if tier_conflict and override and not brief.model else min_tier
            )
            # R-IQ: non-pinned deliverables must not drop to `workhorse` merely because no
            # flagship currently survives policy/credential filtering.  Explicit downgrade paths
            # (`allow_tier_downgrade`/`override_reason`/configured matrix) already disable the
            # hard floor; otherwise fail closed rather than silently lowering the tier.
            if hard_tier_floor and not pinned:
                floor = ModelTier.FLAGSHIP
            pin_override = bool(pinned and brief.model and override)
            # A non-pinned deliverable under the R-IQ hard tier floor must fail closed: the generic
            # `on_tier_floor_unmet="fallback"` action may never silently waive that floor.  Pinned
            # requests and non-deliverable roles keep the legacy fallback behavior.
            fallback = (not strict_floors and not brief.model and not (hard_tier_floor and not pinned) and (
                tier_action == "fallback" or (brief.allow_tier_downgrade and bool(override))
            ) and (brief.risk != RiskLevel.HIGH or brief.allow_tier_downgrade))
            for entry_index, (agent_id, *providers) in enumerate(entries):
                agent = by_id.get(agent_id)
                if agent is None:
                    continue
                options = options_by_id[agent_id]
                multi_channel = len({option.provider_channel for option in options}) > 1
                rejection = self._harness_rejection(agent, brief, disabled)
                for option in options:
                    if providers and not _matches_provider(option, providers[0]):
                        continue
                    if use_selectors and not _matches_selectors(option, brief):
                        continue
                    if pinned and brief.model and brief.model.casefold() != option.slug.casefold():
                        continue
                    identity = (agent_id, option.provider_channel, option.slug.casefold())
                    if identity in seen:
                        continue
                    seen.add(identity)
                    label = agent_id if len(options) == 1 else f"{agent_id}@{option.provider_channel}#{option.slug}"
                    # Harness rejections (shell-broken, circuit-broken, absent, auth-failed) are
                    # recorded BEFORE tier/effort filtering so they remain visible even when the
                    # option is also below the tier floor.
                    if rejection:
                        filtered[label] = rejection
                        continue
                    exempt = (
                        not strict_floors
                        and policy.is_native_tier_exempt(agent_id, agent.executor)
                        and not (hard_tier_floor and not pinned and policy.native_policy != "exempt_all")
                    )
                    below = not exempt and _TIER_ORDER.index(option.tier) < _TIER_ORDER.index(floor)
                    group = f"{agent_id}@{option.provider_channel}"
                    if below and (is_critical or not (pin_override or fallback)):
                        below_counts[group] += 1
                        continue
                    if not pinned and not exempt and brief.risk in (RiskLevel.HIGH, RiskLevel.CRITICAL) and (
                        target == ModelTier.FLAGSHIP and option.tier != target and not brief.allow_tier_downgrade
                    ):
                        risk_rejections[group] += 1
                        continue
                    reason = rejection or self._option_rejection(
                        agent, option, brief, multi_channel=multi_channel,
                        allow_unknown=pinned or not agent.model_options,
                    )
                    if not reason and convergence_override and option.family.strip().casefold() in ("", "unknown"):
                        reason = "cannot verify the reviewer's family"
                    denied = policy.is_model_denied(option.slug)
                    if not reason and denied and not pin_override:
                        reason = f"'{option.slug}' is in denied_models"
                    if not reason:
                        effort, effort_met = pick_effort(agent, option)
                        # R-IQ: never silently accept a known sub-`high` maximum via clamp_max for
                        # a non-native deliverable option.  An explicit override_reason or an
                        # explicitly lowered per_role/effort_ladder disables `hard_effort_floor`;
                        # an agent that declares no efforts at all keeps legacy clamp semantics.
                        declared_efforts = option.efforts or agent.efforts
                        known_effort_ranks = [
                            EFFORT_RANK[effort] for effort in declared_efforts if effort in EFFORT_RANK
                        ]
                        is_cursor_agent = agent.agent_id == "cursor-agent" or agent.adapter == "cursor-agent"
                        is_antigravity = agent.agent_id == "antigravity" or agent.adapter == "antigravity"
                        if hard_effort_floor and not is_critical and (
                            (known_effort_ranks and max(known_effort_ranks) < EFFORT_RANK["high"])
                            or (
                                (not pinned or is_cursor_agent or is_antigravity)
                                and agent.executor != ExecutorKind.NATIVE
                                and declared_efforts
                                and not known_effort_ranks
                            )
                        ):
                            reason = f"cannot meet min_effort '{effort_floor}'"
                        elif effort_met or effort_action == "clamp_max":
                            lbreaker = self.breakers.evaluate(
                                liveness_breaker_key(agent.agent_id, agent.version, option.slug, effort)
                            )
                            if lbreaker.state == BreakerState.OPEN:
                                reason = f"liveness circuit_open({lbreaker.failure_kind.value}): {lbreaker.reason[:80]}"
                            else:
                                pool = below_candidates if below else eligible
                                pool.append(_Candidate(agent, option, effort, effort_met, entry_index))
                                continue
                        else:
                            reason = f"cannot meet min_effort '{effort_floor}'"
                            if is_critical and agent_id == "native:self":
                                reason += (
                                    " (declare a verified flagship xhigh host in host_model.json or set "
                                    "routing.native_critical_eligible: true in preferences.yaml)"
                                )
                    rejections = fallback_rejections if below and fallback else filtered
                    rejections[label] = reason
            if _review_safety_override(brief):
                independent = [
                    item for item in eligible + below_candidates
                    if not _family_rejection(item.option, brief, agent_family=item.agent.family)
                ]
                if independent:
                    eligible = [item for item in eligible if item in independent]
                    below_candidates = [item for item in below_candidates if item in independent]
            if eligible:
                below_counts.update(f"{item.agent.agent_id}@{item.option.provider_channel}" for item in below_candidates)
            filtered.update(fallback_rejections)
            for group, count in below_counts.items():
                filtered[group] = f"{count} models below min_tier '{floor}'"
            for group, count in risk_rejections.items():
                reason = f"{count} models below required flagship tier. Set allow_tier_downgrade=True to use a lower tier."
                filtered[group] = " ".join(filter(None, (filtered.get(group), reason)))
            return eligible or below_candidates

        def decision(
            selection: _Candidate,
            remaining: list[_Candidate],
            degraded: str | None = None,
        ) -> RouteDecision:
            agent, option = selection.agent, selection.option
            alternatives = list(dict.fromkeys(other.agent.agent_id for other in remaining if other.agent.agent_id != agent.agent_id))
            if degraded:
                notes.append(degraded)
            below_min_tier = (
                (is_critical or not policy.is_native_tier_exempt(agent.agent_id, agent.executor))
                and _TIER_ORDER.index(option.tier) < _TIER_ORDER.index(min_tier)
            )
            below_min_effort = (
                min_effort is not None and not policy.is_native_effort_exempt(agent.agent_id, agent.executor)
                and (EFFORT_RANK.get(selection.effort, -1) if selection.effort is not None else -1) < EFFORT_RANK[min_effort]
            )
            denied = policy.is_model_denied(option.slug)
            if below_min_tier:
                notes.append(f"Selected {option.tier} below min_tier '{min_tier}'.")
            if denied:
                notes.append(f"Pinned '{option.slug}' matches denied_models.")
            if not selection.effort_met:
                notes.append(f"Clamped effort to {selection.effort!r} below min_effort '{effort_floor}'.")
            overridden = bool(override and (below_min_tier or (effort_conflict and below_min_effort) or denied))
            if overridden:
                notes.append(f"Policy override_reason: {override}")
            return RouteDecision(
                selected_agent=agent,
                selected_model=option.slug,
                selected_effort=selection.effort,
                alternatives=alternatives[:3],
                filtered_out=filtered,
                degraded_reason=" ".join(notes) or None,
                policy_override=overridden,
                selected_provider=option.provider,
                selected_provider_channel=option.provider_channel,
                selected_account_fingerprint=option.account_fingerprint,
                selected_tier=option.tier.value,
                selected_family=option.family,
                review_independence=(
                    "degraded" if _family_rejection(option, brief, agent_family=agent.family) else "independent"
                ),
            )

        pinned_agent = brief.agent if brief.agent and brief.agent != "auto" else None

        def shell_broken(agent: AgentRecord) -> bool:
            probe = agent.mode_probes.get("write")
            return (
                brief.access == AccessMode.WRITE and probe is not None and probe.shell_passed is False
                and probe.sandbox_mode == get_configured_agent_sandbox_mode(agent.agent_id, paths=self.paths)
            )

        def role_model_rank(pair: _Candidate) -> tuple[bool, bool]:
            preferred = _role_preferred_model(preferences, brief.role, pair.agent.agent_id)
            return (
                preferred is None or pair.option.slug.casefold() != preferred.casefold(),
                pair.option.slug != pair.agent.default_model,
            )

        pin_failure = None
        missing_pin: dict[str, str] = {}
        if pinned_agent or brief.model:
            pinned_entries = [(pinned_agent,)] if pinned_agent else list(dict.fromkeys((entry[0],) for entry in chain))
            pinned_options = candidates(pinned_entries, pinned=True, use_selectors=True)
            if pinned_options:
                if pinned_agent:
                    pinned_tier = brief.tier if brief.tier in _TIER_ORDER else None
                    target_tier_idx = _TIER_ORDER.index(pinned_tier or target)
                    pinned_options.sort(key=lambda pair: (
                        not pair.effort_met,
                        abs(_TIER_ORDER.index(pair.option.tier) - target_tier_idx) if pinned_tier else 0,
                        not brief.model and pair.option.credential not in ("verified", "present"),
                        abs(_TIER_ORDER.index(pair.option.tier) - target_tier_idx) if not pinned_tier and not brief.model else 0,
                        channel_load[pair.option.provider_channel],
                        role_model_rank(pair)[0],
                        pair.option.provider_channel != pair.agent.provider_channel,
                        pair.option.slug != pair.agent.default_model,
                    ))
                else:
                    pinned_options.sort(key=lambda pair: (not pair.effort_met, shell_broken(pair.agent), channel_load[pair.option.provider_channel]))
                return decision(pinned_options[0], pinned_options[1:])
            request = pinned_agent if pinned_agent is not None else (brief.model or "")
            if not filtered:
                missing_pin[request] = (
                    "unknown agent_id" if pinned_agent and pinned_agent not in by_id
                    else "no matching model or provider channel in the catalog"
                )
                filtered.update(missing_pin)
            pin_failure = f"Requested pin '{request}' unavailable ({next(iter(filtered.values()))})."
            if brief.pin_mode == "strict":
                return RouteDecision(None, None, None, filtered_out=filtered, degraded_reason=f"{pin_failure} {flagship_hint()}".strip())
            filtered.clear()

        eligible = candidates(chain, use_selectors=not pin_failure)
        for label, reason in missing_pin.items():
            filtered.setdefault(label, reason)
        if not eligible:
            detail = next(iter(filtered.values()), "")
            if not convergence_override and any("below min_tier" in reason for reason in filtered.values()):
                if tier_action == "fail":
                    detail += f" Bypassing min_tier '{min_tier}' requires both allow_tier_downgrade and an override_reason."
                elif brief.risk == RiskLevel.HIGH and not brief.allow_tier_downgrade:
                    detail += " Set allow_tier_downgrade=True for high-risk fallback."
            return RouteDecision(
                None, None, None, filtered_out=filtered,
                degraded_reason=" ".join(filter(None, (pin_failure, f"No eligible agent for '{brief.role}'.", detail, flagship_hint()))),
            )
        target_index = _TIER_ORDER.index(target)
        tier_order = (target, *_TIER_ORDER[target_index + 1:], *reversed(_TIER_ORDER[:target_index]))

        def effective_tier_rank(pair: _Candidate) -> int:
            if not is_critical and policy.is_native_tier_exempt(pair.agent.agent_id, pair.agent.executor) and (
                brief.role == TaskRole.VERIFY_REVIEW
                or (
                    brief.role in (TaskRole.EXPLORE, TaskRole.VERIFY_UI)
                    and target == ModelTier.FLAGSHIP
                    and brief.tier is None
                )
            ):
                return 0
            return tier_order.index(pair.option.tier)

        prefer_chain_order = brief.role == TaskRole.VERIFY_REVIEW
        eligible.sort(key=lambda pair: (
            not pair.effort_met,
            effective_tier_rank(pair),
            shell_broken(pair.agent),
            pair.option.tier_src == "inferred",
            pair.entry_index if prefer_chain_order else channel_load[pair.option.provider_channel],
            channel_load[pair.option.provider_channel] if prefer_chain_order else pair.entry_index,
            *role_model_rank(pair),
        ))
        best = eligible[0]
        reasons = [pin_failure] if pin_failure else []
        if _TIER_ORDER.index(best.option.tier) < target_index and not policy.is_native_tier_exempt(best.agent.agent_id, best.agent.executor):
            reasons.append(f"Tier downgraded from {target} to {best.option.tier}. {flagship_hint()}".strip())
        return decision(best, eligible[1:], " ".join(reasons) or None)

