"""Core typed contracts for Oh-Bros."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import StrEnum
from typing import Annotated, Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def normalize_task_summary(value: Any, max_bytes: int = 192) -> str:
    """Return a single line that fits the dashboard's UTF-8 byte budget."""
    if value is None or max_bytes <= 0:
        return ""
    line = " ".join(str(value).split())
    return line.encode("utf-8", errors="replace")[:max_bytes].decode("utf-8", errors="ignore").rstrip()


def validate_replay_paths(value: list[str]) -> list[str]:
    """Validate and normalize repo-relative replay path patterns."""
    if not isinstance(value, list):
        raise ValueError("replay_paths must be a list of strings")
    normalized: list[str] = []
    for raw in value:
        if not isinstance(raw, str):
            raise ValueError("replay_paths entries must be strings")
        stripped = raw.strip()
        if not stripped or any(ch in raw for ch in ("\x00", "\r", "\n")):
            raise ValueError(f"invalid replay path: {raw!r}")
        if stripped[0] in ("/", "\\"):
            raise ValueError(f"replay path must be repo-relative: {raw!r}")
        item = stripped.replace("\\", "/")
        while item.startswith("./"):
            item = item[2:]
        item = re.sub(r"/{2,}", "/", item)
        if not item or item == "." or item.startswith("/"):
            raise ValueError(f"invalid replay path: {raw!r}")
        if len(item) >= 2 and item[1] == ":":
            raise ValueError(f"replay path must not contain a drive prefix: {raw!r}")
        if any(segment == ".." for segment in item.split("/")):
            raise ValueError(f"replay path must not contain '..': {raw!r}")
        normalized.append(item)
    return list(dict.fromkeys(normalized))


class ExecutorKind(StrEnum):
    CLI = "cli"
    NATIVE = "native"
    ACP = "acp"
    HTTP = "http"


class AuthState(StrEnum):
    VERIFIED = "verified"
    UNKNOWN = "unknown"
    REQUIRED = "required"
    FAILED = "failed"


class HealthLevel(StrEnum):
    ABSENT = "absent"
    L0 = "L0"  # Binary found & accessible
    L1 = "L1"  # --version parsed & within tested range (or degraded)
    L2 = "L2"  # Auth & models checked
    L3 = "L3"  # Compatibility probe passed


class BreakerState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class ModelTier(StrEnum):
    FLAGSHIP = "flagship"
    WORKHORSE = "workhorse"
    FAST = "fast"


class CredentialStatus(StrEnum):
    VERIFIED = "verified"
    PRESENT = "present"
    MISSING = "missing"
    INVALID = "invalid"
    UNKNOWN = "unknown"


class FailureKind(StrEnum):
    NONE = "none"
    UNINSTALLED = "uninstalled"
    AUTH_EXPIRED = "auth_expired"
    QUOTA_EXHAUSTED = "quota_exhausted"
    RATE_LIMITED = "rate_limited"
    SANDBOX_BROKEN = "sandbox_broken"
    TOOL_DEGRADED = "tool_degraded"
    PERMISSION_BLOCKED = "permission_blocked"
    TIMEOUT = "timeout"
    IDLE_TIMEOUT = "idle_timeout"
    LEASE_TIMEOUT = "lease_timeout"
    CANCELLED = "cancelled"
    TRANSIENT_ERROR = "transient_error"
    CRASH = "crash"


class TaskRole(StrEnum):
    EXPLORE = "explore"
    DESIGN = "design"
    IMPLEMENT = "implement"
    VERIFY_REVIEW = "verify_review"
    VERIFY_UI = "verify_ui"


class TaskProfile(StrEnum):
    """Canonical task profiles.

    ``TaskBrief.task_profile`` intentionally stays a free-form ``str`` so custom profiles such as
    ``backend-heavy`` or ``core`` remain valid; this enum only names the aliases the host normalizes.
    """

    DEFAULT = "default"
    BUGFIX = "bugfix"
    REFACTOR = "refactor"
    PERF = "perf"
    INVESTIGATION = "investigation"


_PROFILE_SEPARATORS_RE = re.compile(r"[\s_-]+")
_TASK_PROFILE_ALIASES: dict[str, str] = {
    "bugfix": TaskProfile.BUGFIX.value,
    "bug-fix": TaskProfile.BUGFIX.value,
    "fix-bug": TaskProfile.BUGFIX.value,
    "refactor": TaskProfile.REFACTOR.value,
    "refactoring": TaskProfile.REFACTOR.value,
    "perf": TaskProfile.PERF.value,
    "performance": TaskProfile.PERF.value,
    "perf-issue": TaskProfile.PERF.value,
    "hillclimb": TaskProfile.PERF.value,
    "investigation": TaskProfile.INVESTIGATION.value,
    "investigate": TaskProfile.INVESTIGATION.value,
    "forensics": TaskProfile.INVESTIGATION.value,
    "default": TaskProfile.DEFAULT.value,
}


def normalize_task_profile(raw: str | None) -> str | None:
    """Canonicalize known task-profile aliases without narrowing custom free-form profiles.

    Matching is case-insensitive and collapses ``-``, ``_`` and whitespace runs to a single ``-``,
    so ``bugfix`` / ``bug-fix`` / ``BUG_FIX`` / ``bug fix`` all normalize to ``bugfix`` while
    malformed strings such as ``p-erf`` never collide with a canonical alias. Leading/trailing
    separators are preserved and never trimmed after collapsing, so legacy custom profiles such as
    ``-bugfix-`` or ``_bugfix_`` pass through unchanged instead of colliding with ``bugfix``.
    Unknown/custom profiles (for example ``backend-heavy`` or ``core``) are returned trimmed and
    unchanged; blank input normalizes to ``None``.
    """
    if raw is None:
        return None
    stripped = raw.strip()
    if not stripped:
        return None
    key = _PROFILE_SEPARATORS_RE.sub("-", stripped.casefold())
    return _TASK_PROFILE_ALIASES.get(key, stripped)


class RiskLevel(StrEnum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class AccessMode(StrEnum):
    READ_ONLY = "read_only"
    WRITE = "write"


class TaskState(StrEnum):
    PREPARED = "prepared"
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    INTERRUPTED = "interrupted"
    CANCELLED = "cancelled"
    ACCEPTED = "accepted"
    # Healthy worker paused on an architecture / one-way-door question: releases its execution lease, keeps its
    # write-scope lease, and must be resolved via `decide(continue|reroute|cancel)` (or an explicit override).
    NEEDS_DECISION = "needs_decision"
    # Explicit terminal outcomes: acknowledged findings are a completed review/explore result, while a
    # superseded task was terminally replaced by another task. Both release every lease and are immutable.
    FINDINGS_LOGGED = "findings_logged"
    SUPERSEDED = "superseded"


class ProcessLane(StrEnum):
    FAST = "fast"
    STANDARD = "standard"
    DEEP = "deep"


class FrictionRemoval(BaseModel):
    activity: str
    subsumed_by: str
    proof: str


class LanePlan(BaseModel):
    lane: ProcessLane
    risk_effective: RiskLevel
    min_review_families: int
    blocking_review_families: int
    hedged_second_family: bool
    allow_explore_fanout: int
    require_full_verify_before_apply: bool = True
    require_cross_family_review: bool = True
    friction_removed: list[FrictionRemoval] = Field(default_factory=list)
    iq_floor: dict[str, str]


class DecisionKind(StrEnum):
    ACCEPT = "accept"
    CONTINUE = "continue"
    REROUTE = "reroute"
    CANCEL = "cancel"
    ACKNOWLEDGE_FINDINGS = "acknowledge_findings"
    SUPERSEDE = "supersede"


class BinaryCandidate(BaseModel):
    path: str
    source: str  # user_config | path | msix | localappdata | registry | known | native
    entry_type: str = "exe"  # exe | cmd | script | native
    version: str | None = None
    accessible: bool = True
    error: str | None = None


class ModeProbeResult(BaseModel):
    mode: str  # read_only | write
    passed: bool
    reason: str | None = None
    tool_degraded: bool = False
    duration_s: float = 0.0
    checked_at: str = Field(default_factory=utc_now_iso)
    # L3 split verdicts: `llm_passed` = model answered; `shell_passed` = a real shell tool call completed
    # (None when the shell is intentionally disabled, e.g. read-only mode or not probed).
    llm_passed: bool | None = None
    shell_passed: bool | None = None
    sandbox_mode: str = "native"  # native | worktree_unconfined
    remediation: str = ""
    recovered_shell_failures: int = 0
    provider_failure: FailureKind | None = None
    sandbox_error_tag: str | None = None


class CredentialFingerprint(BaseModel):
    """Metadata-only fingerprint of local auth files (NEVER stores secret content)."""

    paths: list[str] = Field(default_factory=list)
    digest: str = ""
    identity_digest: str | None = None
    captured_at: str = Field(default_factory=utc_now_iso)
    legacy_digest: str | None = Field(default=None, exclude=True, repr=False)

    def matches(self, digest: str) -> bool:
        return digest == self.digest or digest == self.legacy_digest


class CircuitBreakerRecord(BaseModel):
    key: str  # "<vendor>:<account_fingerprint>" or "<agent_id>:<version>:<mode>"
    state: BreakerState = BreakerState.CLOSED
    failure_kind: FailureKind = FailureKind.NONE
    reason: str = ""
    remediation: str = ""
    opened_at: str | None = None
    cooldown_until: str | None = None
    retry_count: int = 0
    credential_digest: str = ""
    distinct_task_ids: list[str] = Field(default_factory=list)


class ModelOption(BaseModel):
    """Orthogonal model capability unit decoupling true model `family` from quota/breaker `provider_channel`."""

    slug: str
    provider: str = ""
    provider_channel: str = "default"
    account_fingerprint: str = "default"
    family: str = "unknown"
    tier: ModelTier = ModelTier.WORKHORSE
    tier_src: str = "inferred"  # explicit | rule | metadata | inferred
    catalog_src: str = "discovered"  # discovered | user
    efforts: list[str] = Field(default_factory=list)
    credential: CredentialStatus = CredentialStatus.UNKNOWN


class AgentRecord(BaseModel):
    agent_id: str
    display_name: str
    vendor: str
    family: str  # anthropic | openai | deepseek | google | custom
    executor: ExecutorKind = ExecutorKind.CLI
    adapter: str | None = None  # built-in adapter reuse (claude-code|codex|deepseek-harness|generic_cli)
    account_fingerprint: str = "default"
    provider_channel: str = "default"
    max_concurrency: int | None = None
    env_keys: list[str] = Field(default_factory=list)
    capabilities: list[str] = Field(default_factory=list)
    candidates: list[BinaryCandidate] = Field(default_factory=list)
    selected_binary: str | None = None
    selected_entry_type: str = "exe"
    version: str | None = None
    version_degraded: bool = False
    health: HealthLevel = HealthLevel.ABSENT
    auth_state: AuthState = AuthState.UNKNOWN
    models: list[str] = Field(default_factory=list)
    models_source: str = "unknown"
    default_model: str | None = None
    model_options: list[ModelOption] = Field(default_factory=list)
    models_by_tier: dict[str, dict[str, Any]] = Field(default_factory=dict)
    efforts: list[str] = Field(default_factory=list)
    mode_probes: dict[str, ModeProbeResult] = Field(default_factory=dict)
    breaker: CircuitBreakerRecord | None = None
    credential_fingerprint: CredentialFingerprint = Field(default_factory=CredentialFingerprint)
    scorecard: dict[str, Any] = Field(default_factory=dict)
    notes: list[str] = Field(default_factory=list)
    checked_at: str = Field(default_factory=utc_now_iso)


CheckMode = Literal["must_pass", "red_to_green", "expect_red", "no_regression"]
CheckKind = Literal["behavioral", "static"]
ObservedCheckKind = Literal["behavioral", "static", "vacuous", "unclassified", ""]
NetworkPolicy = Literal["offline", "scoped", "web"]
HostStateStatus = Literal["active", "finalized", "blocked", "pivoted"]


def _reject_bool(value: Any) -> Any:
    if isinstance(value, bool):
        raise ValueError("expected an integer, got a boolean")
    return value


class HostStateSnapshot(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["v1"] = "v1"
    skill: str = ""
    run_id: str
    version: int = Field(default=1, ge=1)
    round: int = Field(default=0, ge=0)
    max_rounds: int = Field(default=2, ge=1, le=10)
    status: HostStateStatus = "active"
    source_policy: NetworkPolicy = "offline"
    direction: str = ""
    summary: str = ""
    updated_at: str = Field(default_factory=utc_now_iso)
    payload: dict[str, Any] = Field(default_factory=dict)

    _validate_counters = field_validator("version", "round", "max_rounds", mode="before")(_reject_bool)

    @field_validator("summary")
    @classmethod
    def _normalize_summary(cls, value: str) -> str:
        return normalize_task_summary(value, max_bytes=500)

    @model_validator(mode="after")
    def _validate_round_cap(self) -> Self:
        if self.round > self.max_rounds:
            raise ValueError(f"round_cap_exceeded: round {self.round} exceeds max_rounds {self.max_rounds}")
        return self


class AcceptanceCriterion(BaseModel):
    id: str
    text: str
    check: str | None = None
    mode: CheckMode | None = None
    kind: CheckKind | None = None


class TaskBrief(BaseModel):
    role: TaskRole = TaskRole.IMPLEMENT
    risk: RiskLevel = RiskLevel.MEDIUM
    goal: str
    summary: str = ""
    background: str = ""
    files: list[str] = Field(default_factory=list)
    upstream_refs: list[str] = Field(default_factory=list)
    acceptance_criteria: list[AcceptanceCriterion] = Field(default_factory=list)
    non_goals: list[str] = Field(default_factory=list)
    access: AccessMode = AccessMode.READ_ONLY
    network_policy: NetworkPolicy | None = None
    stage_round: int | None = Field(default=None, ge=1)
    write_scope: list[str] = Field(default_factory=list)
    max_changed_lines: int = 500
    max_changed_files: int | None = None
    max_tool_calls: int | None = None  # Wave 2 guard; 0 disables the guard.
    tool_budget_mode: Literal["adaptive", "strict", "disabled"] | None = None
    allow_frozen_path_updates: list[str] = Field(default_factory=list)
    max_inner_heal: int = 0
    allow_dependency_changes: bool = False
    agent: str = "auto"  # "auto" or explicit agent_id
    model: str | None = None
    effort: str | None = None
    tier: str | None = None  # flagship | workhorse | fast | auto | None
    pin_mode: Literal["strict", "prefer"] = "strict"
    allow_tier_downgrade: bool = False
    provider: str | None = None
    provider_channel: str | None = None
    exclude_families: list[str] = Field(default_factory=list)
    override_reason: str | None = None
    safety_override_reason: str | None = None
    depends_on: list[str] = Field(default_factory=list)
    session_mode: Literal["fresh", "resume"] = "fresh"
    resume_session_id: str | None = None
    timeout_s: int = 900
    tool_idle_timeout_s: int = 300
    reasoning_timeout_s: int = 420
    extra_instructions: str = ""
    # M2 fields
    review_target: str | None = None  # "integration" | "workspace_diff" | task_id
    frozen_paths: list[str] = Field(default_factory=list)
    handoff_mode: Literal["clean_base", "carry_diff"] = "clean_base"
    carry_patch_path: str | None = None
    task_profile: str | None = None
    requires_shell: bool | None = None
    competing_group: str | None = None
    review_paths: list[str] = Field(default_factory=list)
    # M2 Wave 1: timeout salvage and cross-attempt author-family attribution.
    salvage_on_timeout: bool = True
    carried_author_families: list[str] = Field(default_factory=list)

    _validate_stage_round = field_validator("stage_round", mode="before")(_reject_bool)

    @field_validator("summary", mode="before")
    @classmethod
    def _normalize_summary(cls, value: Any) -> str:
        return normalize_task_summary(value)

    @field_validator("max_tool_calls")
    @classmethod
    def _validate_max_tool_calls(cls, value: int | None) -> int | None:
        if value is not None and value < 0:
            raise ValueError("max_tool_calls must be >= 0")
        return value


# Per-attempt tool-budget/timeout knobs of `TaskBrief` that a DAG slice may pin. `None` means "inherit
# the DAG-level default", so `0` / `False` overrides are never swallowed. Shared by the slice specs
# and the DAG materializer, hence defined at the contract layer.
TOOL_BUDGET_FIELDS: tuple[str, ...] = (
    "max_tool_calls",
    "timeout_s",
    "tool_idle_timeout_s",
    "reasoning_timeout_s",
    "task_profile",
    "salvage_on_timeout",
)


class ParsedFinding(BaseModel):
    severity: str = "info"
    kind: str = "note"
    location: str = ""
    detail: str = ""
    criterion_id: str | None = None


class ClaimedReport(BaseModel):
    status: str = "unknown"  # done | partial | blocked | needs_decision | failed | unknown
    summary: str = ""
    findings: list[ParsedFinding] = Field(default_factory=list)
    open_questions: list[str] = Field(default_factory=list)
    raw_excerpt: str = ""
    parse_mode: str = "markdown"  # markdown | json | raw_fallback


class VerificationCheckResult(BaseModel):
    id: str
    cmd: str
    exit_code: int
    passed: bool
    excerpt: str = ""
    mode: CheckMode | Literal[""] = ""
    baseline_exit_code: int | None = None
    duration_s: float = 0.0
    kind: ObservedCheckKind = ""
    base_patch_replayed: bool = False
    red_case_ids: list[str] = Field(default_factory=list)


class ReviewReplayReceipt(BaseModel):
    """Host-observed evidence that a review criterion was independently replayed."""

    criterion_id: str
    cmd: str
    verdict: Literal["reproduced", "contradicted", "inconclusive"]
    exit_code: int | None = None
    excerpt: str = ""
    state_id: str = ""
    spec_digest: str = ""
    diff_sha256: str = ""


class AttemptPhaseTimings(BaseModel):
    prepare_s: float = 0.0
    worktree_s: float = 0.0
    hydrate_s: float = 0.0
    ttft_s: float = 0.0
    agent_exec_s: float = 0.0
    checks_s: float = 0.0
    integration_s: float = 0.0
    total_s: float = 0.0
    dead_air_s: float = 0.0
    process_warm_hit: bool = False
    session_resume_hit: bool = False
    baseline_s: float = 0.0
    spawn_s: float = 0.0
    output_buffered: bool = False
    agent_transport: str = ""
    pool_miss_reason: str = ""


class ToolBudgetObservation(BaseModel):
    """Backward-compatible tool-budget telemetry attached to an observed report."""

    mode: str = "legacy"
    source: str = "role"
    base_limit: int = 0
    step_limit: int = 0
    raw_limit: int = 0
    raw_calls: int = 0
    work_quarters: int = 0
    complexity_score: int = 0
    repo_scale: str = "auto"
    context_coverage: str = "full"
    enforcement: str = "live"
    soft_reached: bool = False
    live_aborted: bool = False
    abort_reason: str | None = None
    shadow_would_abort_at: str | None = None
    discarded_round_calls: int = 0
    wrapup_attempted: bool = False
    wrapup_completed: bool = False
    wrapup_tool_calls: int = 0
    wrapup_failure_reason: str | None = None
    replay_bytes_used: int = 0
    replay_bytes_limit: int = 0
    wrapup_exit_code: int | None = None
    wrapup_failure_detail: str | None = None
    requires_budget_decision: bool = False


class FileDelivery(BaseModel):
    path: str = ""
    content_sha256: str | None = None
    representation: Literal["full", "ranges", "outline", "unavailable", "omitted"] = "omitted"
    rendered_bytes: int = 0
    reason: str | None = None


class ContextObservation(BaseModel):
    prompt_bytes: int | None = None
    prompt_mode: Literal["fresh_full", "resume_delta", "resume_full_brief", "fresh_epoch", "blind_review"] | None = None
    # Single-step window peak only. Cumulative billing totals cannot establish this value.
    peak_input_tokens: int | None = None
    context_size: int | None = None
    peak_ratio: float | None = None
    peak_source: Literal[
        "claude_assistant", "dsh_step", "acp_context_used", "omp_message", "host_transcript", "history_bytes", "none"
    ] = "none"
    confidence: Literal["reported_window", "per_step_total", "proxy_bytes", "none"] = "none"
    visible_history_bytes: int = 0
    tool_output_bytes: int = 0
    model_requests_observed: int | None = None
    pressure_state: Literal["normal", "soft", "high", "critical", "unknown"] = "unknown"
    epoch_id: int = 0
    epoch_action: Literal["none", "resume_delta", "resume_full", "fresh_epoch", "shadow_would_cut"] = "none"
    epoch_reason: str | None = None
    workspace_reused: bool = False
    requires_context_decision: bool = False
    summary_ref: str | None = None


class ObservedReport(BaseModel):
    agent_id: str
    family: str
    model: str | None = None
    effort: str | None = None
    provider: str | None = None
    provider_channel: str | None = None
    queue_waited_s: float = 0.0
    binary_path: str | None = None
    binary_version: str | None = None
    session_id: str | None = None
    cwd: str
    exit_code: int
    duration_s: float
    failure_kind: FailureKind = FailureKind.NONE
    failure_detail: str = ""
    tool_degraded: bool = False
    tool_use_count: int = 0
    tool_budget: ToolBudgetObservation | None = None
    diff_files: list[str] = Field(default_factory=list)
    untracked_files: list[str] = Field(default_factory=list)
    added_lines: int = 0
    removed_lines: int = 0
    diff_sha256: str = ""
    budget_violations: list[str] = Field(default_factory=list)
    inner_heal_rounds: int = 0
    scope_violations: list[str] = Field(default_factory=list)
    reverted_violations: list[str] = Field(default_factory=list)
    revert_failures: list[str] = Field(default_factory=list)
    reverted_patch_ref: str | None = None
    reparse_violations: list[str] = Field(default_factory=list)
    head_moved: bool = False
    preexisting_failures: list[str] = Field(default_factory=list)
    newly_failed_cases: list[str] = Field(default_factory=list)
    test_tampering_detected: bool = False
    tampered_files: list[str] = Field(default_factory=list)
    overlay_errors: list[str] = Field(default_factory=list)
    hidden_added_files: list[str] = Field(default_factory=list)
    unrestored_artifacts: list[str] = Field(default_factory=list)
    hydration_manifest_ref: str | None = None
    checks: list[VerificationCheckResult] = Field(default_factory=list)
    diff_artifact_ref: str | None = None
    report_artifact_ref: str | None = None
    events_artifact_ref: str | None = None
    stderr_artifact_ref: str | None = None
    # Deterministic root-cause fingerprint ("" for success / infra / transient failures).
    failure_signature: str = ""
    # Effective worker sandbox after the hard policy guard: native | worktree_unconfined.
    sandbox_mode_used: str = "native"
    input_tokens: int | None = None
    cached_input_tokens: int | None = None
    output_tokens: int | None = None
    reasoning_output_tokens: int | None = None
    cost_usd: float | None = None
    rounds_total: int | None = None
    rounds_missing_usage: int | None = None
    missing_fields: list[str] | None = None
    review_independence: str = "independent"
    review_verdict: str = ""
    review_target: str | None = None
    integration_state_id: str | None = None
    spec_digest: str = ""
    # M3 Wave 2A: pack-pinned contract digest and review-policy digest (both default "" so every
    # pre-M3 caller/report remains byte-compatible).
    contract_sha256: str = ""
    review_policy_digest: str = ""
    liveness_diagnostics: dict[str, Any] = Field(default_factory=dict)
    phase_timings: dict[str, Any] = Field(default_factory=dict)
    context_pack_ref: str | None = None
    context_pack_cache_hit: bool = False
    risk_effective: str = ""
    ratchet_events: list[dict[str, Any]] = Field(default_factory=list)
    matched_ratchet_triggers: list[str] = Field(default_factory=list)
    gate_erosion_signals: list[dict[str, Any]] = Field(default_factory=list)
    ac_delivery_digest: str = ""  # Host-confirmed full AC delivery for a clipped summary.
    review_coverage_ok: bool | None = None
    uncovered_diff_files: list[str] = Field(default_factory=list)
    review_read_files: list[str] = Field(default_factory=list)
    replay_receipts: list[ReviewReplayReceipt] = Field(default_factory=list)
    # M2 Wave 1: host-salvaged timeout result plus the author families that produced the diff.
    salvaged_from_timeout: bool = False
    author_families: list[str] = Field(default_factory=list)
    # M4 Wave 1A: host-counted changed lines outside test files (`None` for pre-M4 reports).
    non_test_changed_lines: int | None = None
    context: ContextObservation | None = None


class TaskExecutionResult(BaseModel):
    run_id: str
    task_id: str
    attempt: int
    state: TaskState
    claimed: ClaimedReport
    observed: ObservedReport
    digest: str = ""
    completed_at: str = Field(default_factory=utc_now_iso)


@dataclass
class NormalizedEvent:
    kind: str  # session_started | tool_start | tool_end | message | error | final | other
    session_id: str | None = None
    text: str | None = None
    tool_name: str | None = None
    raw: dict[str, Any] | None = None
    # Tool-call correlation (L3 shell/read probes): vendor call id and, for shell commands, the exit code.
    call_id: str | None = None
    exit_code: int | None = None
    input_tokens: int | None = None
    cached_input_tokens: int | None = None
    output_tokens: int | None = None
    reasoning_output_tokens: int | None = None
    cost_usd: float | None = None
    transport_error: bool = False


ThreatModel = Literal["local_trusted_host", "shared_host", "multi_tenant_untrusted"]

DEFAULT_PROTECTED_PATHS = [
    "uv.lock",
    "pnpm-lock.yaml",
    "package-lock.json",
    "yarn.lock",
    "Cargo.lock",
    "poetry.lock",
    ".github/workflows/**",
]


class PythonHydrationConfig(BaseModel):
    strategy: Literal["auto", "uv_sync", "none"] = "auto"
    extra_args: list[str] = Field(default_factory=lambda: ["--frozen"])
    verify_editable_root: bool = True
    package_import_name: str | None = None


class NodeHydrationConfig(BaseModel):
    strategy: Literal["auto", "pnpm_offline", "npm_ci", "none"] = "auto"
    readonly_junction: bool = True


class RustHydrationConfig(BaseModel):
    isolated_target_dir: bool = True


class HydrationConfig(BaseModel):
    mode: Literal["auto", "custom", "none"] = "auto"
    python: PythonHydrationConfig = Field(default_factory=PythonHydrationConfig)
    node: NodeHydrationConfig = Field(default_factory=NodeHydrationConfig)
    rust: RustHydrationConfig = Field(default_factory=RustHydrationConfig)
    custom_commands: list[str] = Field(default_factory=list)


class FrozenCheckSpec(BaseModel):
    id: str
    cmd: str
    frozen_paths: list[str] = Field(default_factory=list)
    mode: CheckMode | None = None
    kind: CheckKind | None = None
    replay_paths: list[str] = Field(default_factory=list)

    @field_validator("replay_paths", mode="before")
    @classmethod
    def _validate_replay_paths(cls, value: Any) -> list[str]:
        return validate_replay_paths(value)


class PathGateSpec(BaseModel):
    id: str
    paths: list[str] = Field(default_factory=list)
    cmd: str
    frozen_paths: list[str] = Field(default_factory=list)
    mode: CheckMode | None = None
    kind: CheckKind | None = None
    replay_paths: list[str] = Field(default_factory=list)

    @field_validator("replay_paths", mode="before")
    @classmethod
    def _validate_replay_paths(cls, value: Any) -> list[str]:
        return validate_replay_paths(value)


class VerificationConfig(BaseModel):
    baseline_required: bool = True
    frozen_checks: list[FrozenCheckSpec] = Field(default_factory=list)
    path_gates: list[PathGateSpec] = Field(default_factory=list)
    env_allowlist: list[str] = Field(default_factory=list)
    require_checks: Literal["medium_high", "all", "none"] = "medium_high"
    regression_test_paths: list[str] = Field(
        default_factory=lambda: [
            "tests/**",
            "test/**",
            "**/*_test.py",
            "**/test_*.py",
            "**/*.test.*",
            "**/*.spec.*",
        ]
    )
    max_parallel_writers: int | None = None
    replay_paths: list[str] = Field(default_factory=list)

    @field_validator("replay_paths", mode="before")
    @classmethod
    def _validate_replay_paths(cls, value: Any) -> list[str]:
        return validate_replay_paths(value)


class ReviewContractConfig(BaseModel):
    threat_model: ThreatModel = "local_trusted_host"
    out_of_scope_assumptions: list[str] = Field(default_factory=list)


class ToolBudgetConfig(BaseModel):
    mode: Literal["adaptive", "shadow", "legacy"] = "adaptive"
    repo_scale: Literal["auto", "small", "large"] = "auto"
    max_tool_calls: int | None = None
    by_role: dict[TaskRole, int] = Field(default_factory=dict)

    @field_validator("max_tool_calls", mode="before")
    @classmethod
    def _reject_bool_max_tool_calls(cls, value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError("max_tool_calls must be an integer, not a boolean")
        return value

    @field_validator("max_tool_calls")
    @classmethod
    def _reject_negative_max_tool_calls(cls, value: int | None) -> int | None:
        if value is not None and value < 0:
            raise ValueError("max_tool_calls must be >= 0")
        return value

    @field_validator("by_role", mode="before")
    @classmethod
    def _validate_by_role(cls, value: Any) -> Any:
        if value is None:
            return {}
        if not isinstance(value, Mapping):
            raise ValueError("by_role must be a mapping of task roles to call limits")
        validated: dict[TaskRole, int] = {}
        for raw_key, raw_count in value.items():
            key_text = str(getattr(raw_key, "value", raw_key)).strip()
            try:
                role = TaskRole(key_text)
            except ValueError as exc:
                raise ValueError(f"invalid tool_budget.by_role role: {raw_key!r}") from exc
            if (
                isinstance(raw_count, bool)
                or not isinstance(raw_count, int)
                or raw_count < 0
            ):
                raise ValueError(
                    "tool_budget.by_role counts must be non-negative integers"
                )
            validated[role] = raw_count
        return validated


_BudgetLimit = Annotated[int, Field(strict=True, gt=0)]
_PressureRatio = Annotated[float, Field(strict=True, gt=0, le=1)]


class ContextPressureRatios(BaseModel):
    recovery: _PressureRatio = 0.50
    soft: _PressureRatio = 0.60
    high: _PressureRatio = 0.75
    critical: _PressureRatio = 0.85

    @model_validator(mode="after")
    def _validate_order(self) -> Self:
        if not self.recovery <= self.soft <= self.high <= self.critical:
            raise ValueError("pressure ratios must satisfy recovery <= soft <= high <= critical")
        return self


class ContextProxyHistoryBytes(BaseModel):
    soft: _BudgetLimit = 262_144
    high: _BudgetLimit = 524_288

    @model_validator(mode="after")
    def _validate_order(self) -> Self:
        if self.soft > self.high:
            raise ValueError("proxy history bytes must satisfy soft <= high")
        return self


class WorkerContextBudgetConfig(BaseModel):
    prompt_bytes_by_role: dict[str, _BudgetLimit] = Field(
        default_factory=lambda: {
            "explore": 32_768,
            "design": 49_152,
            "implement": 65_536,
            "verify_review": 131_072,
            "verify_ui": 49_152,
        }
    )
    pack_stream_hard_bytes: _BudgetLimit = 2_097_152
    p0_p1_omitted_prompt_cap: _BudgetLimit = 50
    epoch_card_max_chars: _BudgetLimit = 4_000
    max_epochs_per_task: _BudgetLimit = 3
    allow_write_fresh_reuse: bool = False


class HostContextBudgetConfig(BaseModel):
    transcript_polling: bool = True
    compact_ceiling_tokens: _BudgetLimit = 500_000
    soft_ratio: _PressureRatio = 0.60
    high_ratio: _PressureRatio = 0.75
    artifact_default_view: Literal["raw", "index"] = "index"

    @model_validator(mode="after")
    def _validate_order(self) -> Self:
        if self.soft_ratio > self.high_ratio:
            raise ValueError("host ratios must satisfy soft_ratio <= high_ratio")
        return self


class ContextBudgetConfig(BaseModel):
    mode: Literal["off", "shadow", "enforce"] = "shadow"
    shadow_cut_rate_warn: float = Field(default=0.30, strict=True, ge=0, le=1)
    pressure_ratio: ContextPressureRatios = Field(default_factory=ContextPressureRatios)
    proxy_history_bytes: ContextProxyHistoryBytes = Field(default_factory=ContextProxyHistoryBytes)
    worker: WorkerContextBudgetConfig = Field(default_factory=WorkerContextBudgetConfig)
    host: HostContextBudgetConfig = Field(default_factory=HostContextBudgetConfig)


def load_context_budget_config(paths: Any = None) -> ContextBudgetConfig:
    """Read user preferences independently of the project contract and its digest."""
    from oh_bros.paths import load_yaml_file, resolve_paths

    try:
        preferences = load_yaml_file((paths or resolve_paths()).config_dir / "preferences.yaml")
        section = preferences.get("context_budget")
        if isinstance(section, Mapping):
            data = dict(section)
            if data.get("mode") is False:  # YAML 1.1 parses unquoted off as False.
                data["mode"] = "off"
            return ContextBudgetConfig.model_validate(data)
    except (OSError, ValueError, RuntimeError):
        pass
    return ContextBudgetConfig()


class ProjectContract(BaseModel):
    version: int = 1
    hydration: HydrationConfig = Field(default_factory=HydrationConfig)
    verification: VerificationConfig = Field(default_factory=VerificationConfig)
    review: ReviewContractConfig = Field(default_factory=ReviewContractConfig)
    tool_budget: ToolBudgetConfig = Field(default_factory=ToolBudgetConfig)
    env_files_copy_allowlist: list[str] = Field(default_factory=list)
    protected_paths: list[str] = Field(default_factory=lambda: list(DEFAULT_PROTECTED_PATHS))
    snapshot_exclude: list[str] = Field(default_factory=list)
    max_snapshot_bytes: int | None = None
    max_snapshot_files: int | None = None
    source_path: str | None = None
