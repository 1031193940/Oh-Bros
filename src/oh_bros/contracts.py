"""Core typed contracts for Oh-Bros."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from typing import Annotated, Any, Literal, Self

from pydantic import (
    BaseModel, ConfigDict, Field, SerializerFunctionWrapHandler, StrictInt, field_validator, model_serializer, model_validator,
)


VERIFICATION_VERSION = 2
_UPSTREAM_CLOSE_RE = re.compile(r"<\s*/\s*upstream\s*>", re.IGNORECASE)

# Canonical run-id contract shared with the MCP server and CLI. Leading `_` is allowed (`_run`);
# a leading `.`, trailing `.`/whitespace, path separators, `:` and `..` are all rejected.
_RUN_ID_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9._-]{0,127}")
_RUN_ID_RESERVED_RE = re.compile(r"^(?:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])(?:\..*)?$", re.IGNORECASE)


def _escape_upstream_close(text: str) -> str:
    return _UPSTREAM_CLOSE_RE.sub("&lt;/upstream&gt;", text)


def validate_run_id(run_id: str) -> str:
    """Validate a run_id that is joined into filesystem paths (`runs_dir / run_id`).

    One canonical contract is shared by the ledger, the MCP server and the CLI: no leading/trailing
    dot, no trailing whitespace, no Windows reserved device names (with or without extensions), no
    path separators/`:`/`..`, and at most 128 characters of `[A-Za-z0-9._-]` starting with an
    alphanumeric or `_`.
    """
    if not isinstance(run_id, str):
        raise ValueError(f"Invalid run_id: {run_id!r}")
    if run_id.rstrip(". ") != run_id:
        raise ValueError(f"Invalid run_id {run_id!r}: trailing '.' or whitespace is not allowed.")
    if (
        not _RUN_ID_RE.fullmatch(run_id)
        or ".." in run_id
        or "/" in run_id
        or "\\" in run_id
        or ":" in run_id
        or _RUN_ID_RESERVED_RE.fullmatch(run_id)
    ):
        raise ValueError(
            f"Invalid run_id {run_id!r}: use 1-128 chars of [A-Za-z0-9._-] starting with an "
            "alphanumeric or '_', with no '..', path separators, drive prefix, trailing dot/whitespace, "
            "or Windows reserved device name."
        )
    return run_id


def validate_competing_group_name(raw: str) -> str:
    """Validate a group used as a filename stem, including on Windows."""
    if (
        not isinstance(raw, str)
        or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", raw)
        or raw.endswith(".")
        or _RUN_ID_RESERVED_RE.fullmatch(raw)
    ):
        raise ValueError("Invalid competing_group name.")
    return raw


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


BRIEF_IDEMPOTENCY_EXCLUDE: frozenset[str] = frozenset({"summary", "prepared_adapter"})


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
    prepared_adapter: str | None = None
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
    # Phase 1 R2-02: task-level native dispatch protocol version ("" = legacy compat, "native_ack_v2" = mandatory ACK).
    protocol_version: str = ""

    _validate_stage_round = field_validator("stage_round", mode="before")(_reject_bool)

    def idempotency_view(self) -> dict[str, Any]:
        return self.model_dump(mode="json", exclude=set(BRIEF_IDEMPOTENCY_EXCLUDE))

    @field_validator("competing_group")
    @classmethod
    def _validate_competing_group(cls, value: str | None) -> str | None:
        if value is None:
            return None
        normalized = value.strip()
        if not normalized:
            return None
        return validate_competing_group_name(normalized)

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
NATIVE_PROTOCOL_ACK_V2 = "native_ack_v2"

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
    criterion_parse_anomalies: list[str] = Field(default_factory=list)
    open_questions: list[str] = Field(default_factory=list)
    raw_excerpt: str = ""
    parse_mode: str = "markdown"  # markdown | json | raw_fallback


_FullDigest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
_Counter = Annotated[int, Field(ge=0, le=2**63 - 1)]
_Identifier = Annotated[str, Field(pattern=r"^\S+$")]


class VerificationBinding(BaseModel):
    """Trusted proof inputs. Only complete, link-free manifest identities qualify."""

    model_config = ConfigDict(frozen=True, strict=True, extra="forbid", revalidate_instances="always")
    run_id: _Identifier
    state_id: str = Field(pattern=(
        r"^(git:[0-9a-f]{40}([0-9a-f]{24})?|manifest-sha256:[0-9a-f]{64}:tree-sha256:[0-9a-f]{64})$"
    ))
    intent_revision: _Counter
    spec_digest: _FullDigest
    effective_spec_digest: _FullDigest
    contract_sha256: _FullDigest
    review_policy_digest: _FullDigest
    diff_sha256: _FullDigest
    tree_fingerprint: _FullDigest
    frozen_dir_digest: _FullDigest
    environment_digest: _FullDigest
    verification_version: int = Field(gt=0)
    verify_gen: _Counter

    @field_validator("run_id")
    @classmethod
    def _check_run_id(cls, value: str) -> str:
        return validate_run_id(value)

    @property
    def binding_sha256(self) -> str:
        # model_copy(update=...) bypasses normal validation. Recheck before issuing a digest.
        data = type(self).model_validate(self).model_dump()
        return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


class LogicalCheck(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    task_id: _Identifier
    original_id: str
    ordinal: _Counter
    cmd: str
    original_mode: CheckMode
    resolved_mode: CheckMode
    kind: ObservedCheckKind
    baseline_ref: str | None = None
    required_case_ids: tuple[str, ...] = ()
    logical_id: _Identifier


class PhysicalExecution(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    execution_id: _Identifier
    key_digest: _FullDigest
    representative: LogicalCheck
    aliases: tuple[LogicalCheck, ...] = Field(min_length=1)
    require_cases: bool
    pytest_differential: bool


class IntegrationObservationRecord(BaseModel):
    model_config = ConfigDict(frozen=True, strict=True, extra="forbid")
    run_id: _Identifier
    state_id: _Identifier
    spec_digest: _Identifier
    verify_gen: _Counter
    logical_id: _Identifier
    execution_id: _Identifier
    binding_json: str
    result_json: str
    evidence_digest: _Identifier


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
    execution_id: str = ""


class ReviewReplayReceipt(BaseModel):
    """Host evidence from a replay or an equivalent integration observation."""

    source: str = "replay"
    criterion_id: str
    logical_id: str = ""
    execution_id: str = ""
    binding_sha256: str = ""
    verdict: Literal["reproduced", "contradicted", "inconclusive"]
    passed: bool | None = None
    exit_code: int | None = None
    evidence_digest: str = ""
    detail: str = ""
    cmd: str = ""
    excerpt: str = ""
    state_id: str = ""
    spec_digest: str = ""
    diff_sha256: str = ""


class SelfCheckReceipt(BaseModel):
    """Host snapshot of one self-check, including evidence needed for re-evaluation."""

    model_config = ConfigDict(frozen=True, strict=True, extra="forbid", revalidate_instances="always")
    task_id: _Identifier
    attempt: _Counter
    seq: _Counter
    fence: _Identifier | _Counter
    input_digest: _Identifier
    binding_sha256: _Identifier
    candidate_fingerprint: _Identifier
    summary_json: str
    checks_json: str
    preexisting_failures: list[str] = Field(default_factory=list)
    newly_failed_cases: list[str] = Field(default_factory=list)
    overlay_errors: list[str] = Field(default_factory=list)
    hidden_added_files: list[str] = Field(default_factory=list)
    unrestored_artifacts: list[str] = Field(default_factory=list)
    tamper: bool = False
    red_case_ids: list[str] = Field(default_factory=list)
    base_patch_replayed: bool = False
    kind: str = ""
    log_ref: str = ""


class AttemptPhaseTimings(BaseModel):
    prepare_s: float = 0.0
    worktree_s: float = 0.0
    hydrate_s: float = 0.0
    ttft_s: float = 0.0
    agent_exec_s: float = 0.0
    checks_s: float = 0.0
    replay_s: float = 0.0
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


_ContextMode = Literal["off", "shadow", "enforce"]
_WindowSource = Literal["reported", "configured", "unknown"]


class ContextMeasurement(BaseModel):
    adapter_kind: str | None = None
    resolved_model: str | None = None
    provider_channel: str | None = None
    window_source: _WindowSource = "unknown"
    measurement_status: Literal[
        "valid", "missing_window", "missing_peak", "invalid_usage", "ambiguous_model", "unavailable"
    ] = "unavailable"
    effective_mode: _ContextMode | None = None
    policy_sha256: str | None = None
    dispatch_bytes: int | None = None
    report_bytes: int | None = None


class ContextObservation(BaseModel):
    prompt_bytes: int | None = None
    prompt_mode: Literal["fresh_full", "resume_delta", "resume_full_brief", "fresh_epoch", "blind_review"] | None = None
    # Single-step window peak only. Cumulative billing totals cannot establish this value.
    peak_input_tokens: int | None = None
    context_size: int | None = None
    peak_ratio: float | None = None
    peak_source: Literal[
        "claude_assistant", "dsh_step", "acp_context_used", "omp_message", "host_transcript", "history_bytes",
        "antigravity_step", "none"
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
    measurement: ContextMeasurement | None = None

    @model_serializer(mode="wrap")
    def _serialize(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data = handler(self)
        if self.measurement is None:
            data.pop("measurement", None)
        return data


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
    arena_coverage_version: StrictInt = 0
    arena_binding_sha256: str = ""
    arena_delivery_digest: str = ""
    arena_delivery_mode: str = ""
    arena_candidates_total: int = 0
    arena_candidates_covered: int = 0
    arena_missing_labels: list[str] = Field(default_factory=list)
    arena_coverage_reasons: list[str] = Field(default_factory=list)
    arena_rubric_complete: bool = False
    arena_rubric_missing: list[str] = Field(default_factory=list)
    arena_raw_verdict: str = ""
    uncovered_diff_files: list[str] = Field(default_factory=list)
    review_read_files: list[str] = Field(default_factory=list)
    replay_receipts: list[ReviewReplayReceipt] = Field(default_factory=list)
    # M2 Wave 1: host-salvaged timeout result plus the author families that produced the diff.
    salvaged_from_timeout: bool = False
    author_families: list[str] = Field(default_factory=list)
    # M4 Wave 1A: host-counted changed lines outside test files (`None` for pre-M4 reports).
    non_test_changed_lines: int | None = None
    context: ContextObservation | None = None


TASK_DIGEST_MAX_BYTES = 512


class TaskExecutionResult(BaseModel):
    run_id: str
    task_id: str
    attempt: int
    state: TaskState
    claimed: ClaimedReport
    observed: ObservedReport
    digest: str = ""
    completed_at: str = Field(default_factory=utc_now_iso)


@dataclass(frozen=True)
class ArenaChunk:
    index: int
    label: str
    relative_path: str
    start_byte: int
    end_byte: int
    utf8_bytes: int
    line_count: int
    sha256: str


@dataclass(frozen=True)
class ArenaReadReceipt:
    delivery_id: str
    round_id: str
    session_id: str
    call_id: str
    chunk_index: int
    path: str
    arguments_complete: bool
    result_ok: bool
    returned_bytes: int
    returned_sha256: str
    proof_kind: str


@dataclass(frozen=True)
class ArenaDeliveryPlan:
    run_id: str
    task_id: str
    attempt: int
    delivery_id: str
    round_id: str
    pack_sha256: str
    prompt_sha256: str
    mode: Literal["full_inline", "chunks", "unavailable"]
    transport: str
    view_id: str
    chunks: Sequence[ArenaChunk] = ()
    round_robin_order: Sequence[int] = ()
    binding_sha256: str = ""
    candidates: Mapping[str, tuple[int, str]] = field(default_factory=dict)
    inline_verified: bool = False
    admission_reason: str = ""
    window_source: str = ""

    @property
    def attempt_key(self) -> tuple[str, str, int]:
        return self.run_id, self.task_id, self.attempt

    @property
    def delivery_key(self) -> tuple[str, str, int, str]:
        return *self.attempt_key, self.delivery_id

    @property
    def round_key(self) -> tuple[str, str, int, str, str]:
        return *self.delivery_key, self.round_id


@dataclass(frozen=True)
class ArenaDeliveryEvaluation:
    coverage_ok: bool
    delivery_mode: str
    delivery_digest: str
    candidates_total: int
    candidates_covered: int
    missing_labels: list[str]
    reasons: list[str]
    receipts: list[ArenaReadReceipt]
    delivered_sha256: str


@dataclass(frozen=True)
class ArenaAdmission:
    allowed: bool
    window_source: str
    reason: str = ""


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
    cache_write_tokens: int | None = None


class AdapterUsageSemantics(BaseModel):
    """Inclusion rules for the reported counters, after any adapter-side aggregation."""

    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)
    input_includes_cache_read: bool
    input_includes_cache_write: bool
    output_includes_reasoning: bool


class UsageEvent(BaseModel):
    """One undifferenced provider snapshot. Event identity survives attempt changes."""

    model_config = ConfigDict(strict=True, extra="forbid", frozen=True, revalidate_instances="always")
    lifecycle_id: _Identifier
    phase_id: _Identifier
    run_id: _Identifier
    task_id: str | None = None
    attempt: _Counter | None = None
    source: Literal["host", "worker", "unknown"]
    adapter: _Identifier
    session_key: _Identifier
    counter_epoch: _Counter = 0
    counter_stream: _Identifier = "usage"
    sequence: _Counter | None = None
    event_id: _Identifier
    counter_scope: Literal["session_cumulative", "turn_delta", "partial_steps", "unknown"]
    completeness: Literal["complete", "partial", "unknown"] = "complete"
    new_session: bool = False
    semantics: AdapterUsageSemantics | None = None
    input_tokens: _Counter | None = None
    cached_input_tokens: _Counter | None = None
    cache_write_tokens: _Counter | None = None
    output_tokens: _Counter | None = None
    reasoning_output_tokens: _Counter | None = None
    cost_usd: float | None = Field(default=None, ge=0, allow_inf_nan=False)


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
    shareable_pytest_subsets: bool = Field(default=False, strict=True)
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
    arena_inline_prompt_bytes: _BudgetLimit = 131_072
    arena_unknown_window_inline_bytes: _BudgetLimit = 16_384
    arena_chunk_bytes: _BudgetLimit = 65_536
    arena_chunk_lines: _BudgetLimit = 512
    p0_p1_omitted_prompt_cap: _BudgetLimit = 50
    epoch_card_max_chars: _BudgetLimit = 4_000
    max_epochs_per_task: _BudgetLimit = 3
    allow_write_fresh_reuse: bool = False

    @model_validator(mode="after")
    def _validate_arena_limit(self) -> Self:
        if self.arena_inline_prompt_bytes > self.pack_stream_hard_bytes:
            raise ValueError("arena_inline_prompt_bytes must not exceed pack_stream_hard_bytes")
        return self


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


class _ContextOptions(BaseModel, extra="forbid"):
    pressure_ratio: ContextPressureRatios | None = None
    proxy_history_bytes: ContextProxyHistoryBytes | None = None
    mode: _ContextMode | None = None
    allow_write_fresh_reuse: bool | None = None
    max_epochs_per_task: _BudgetLimit | None = None


class ContextModelBudgetOverride(_ContextOptions):
    context_window_tokens: _BudgetLimit | None = None
    by_channel: dict[str, _BudgetLimit | None] = Field(default_factory=dict)


class ContextScopeBudgetOverride(_ContextOptions):
    models: dict[str, ContextModelBudgetOverride] = Field(default_factory=dict)


class ContextRolloutRule(BaseModel, extra="forbid"):
    agent_id: str = Field(pattern=r"\S")
    model: str | None = None
    access: Literal["read_only", "write"] = "read_only"
    provider_channel: str | None = None


class ContextRolloutConfig(BaseModel, extra="forbid"):
    enforce: list[ContextRolloutRule] = Field(default_factory=list)
    write_fresh_reuse: list[ContextRolloutRule] = Field(default_factory=list)


class ContextBudgetConfig(BaseModel):
    mode: _ContextMode = "shadow"
    shadow_cut_rate_warn: float = Field(default=0.30, strict=True, ge=0, le=1)
    pressure_ratio: ContextPressureRatios = Field(default_factory=ContextPressureRatios)
    proxy_history_bytes: ContextProxyHistoryBytes = Field(default_factory=ContextProxyHistoryBytes)
    worker: WorkerContextBudgetConfig = Field(default_factory=WorkerContextBudgetConfig)
    host: HostContextBudgetConfig = Field(default_factory=HostContextBudgetConfig)
    adapters: dict[str, ContextScopeBudgetOverride] = Field(default_factory=dict)
    agents: dict[str, ContextScopeBudgetOverride] = Field(default_factory=dict)
    rollout: ContextRolloutConfig | None = None


class PerfRolloutConfig(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    usage_v2: bool = True
    async_integration: bool = True
    resource_scheduler: bool = True
    exact_check_sharing: bool = True
    review_observation_reuse: bool = True
    review_plan_v2: bool = True
    selfcheck_receipts: bool = True
    evidence_delivery: bool = True
    context_epoch_enforce: bool = True


class CodeIndexingConfig(BaseModel):
    """Independent top-level `code_indexing:` section in `preferences.yaml`.

    Strict isolation invariant (R2-08 / S2-11): `PerfRolloutConfig` stays frozen at 9 fields,
    and validation diagnostics in `code_indexing:` NEVER pollute `PerfRolloutConfig` or disable
    `async_integration`.
    """

    model_config = ConfigDict(strict=True, extra="forbid")
    code_index: bool = True
    context_pack_v5: bool = True
    prefix_cache: bool = True
    micro_coalescing: bool = False

    @field_validator("micro_coalescing")
    @classmethod
    def _reserved_switch(cls, value: bool) -> bool:
        if value:
            raise ValueError("micro_coalescing is reserved and unsupported")
        return value

    @classmethod
    def disabled(cls) -> Self:
        return cls(code_index=False, context_pack_v5=False, prefix_cache=False, micro_coalescing=False)


def load_code_indexing_config_with_diagnostics(paths: Any = None) -> tuple[CodeIndexingConfig, str | None]:
    """Load `preferences.yaml`'s independent `code_indexing:` section; fail closed to all-False on error."""
    import stat

    import yaml
    from oh_bros.paths import resolve_paths

    try:
        pref_path = (paths or resolve_paths()).config_dir / "preferences.yaml"
        try:
            mode = pref_path.lstat().st_mode
        except FileNotFoundError:
            return CodeIndexingConfig(), None
        if not stat.S_ISREG(mode):
            raise ValueError("preferences.yaml is not a regular file")
        loader = yaml.SafeLoader(pref_path.read_text(encoding="utf-8-sig"))
        try:
            node = loader.get_single_node()
            if node is None:
                return CodeIndexingConfig(), None
            raw = loader.construct_document(node)
        finally:
            loader.dispose()
    except Exception as exc:
        return CodeIndexingConfig.disabled(), f"code_indexing_yaml_error: {exc}"
    if not isinstance(raw, dict) or not isinstance(node, yaml.MappingNode):
        return CodeIndexingConfig.disabled(), "code_indexing_preferences_not_mapping"
    # SafeLoader collapses duplicate keys. Compare only the two mappings we consume.
    if len(node.value) != len(raw):
        return CodeIndexingConfig.disabled(), "code_indexing_duplicate_preferences_key"
    if "code_indexing" not in raw:
        return CodeIndexingConfig(), None
    section = raw["code_indexing"]
    if not isinstance(section, dict):
        return CodeIndexingConfig.disabled(), "code_indexing_section_not_mapping"
    if any(k.value == "code_indexing" and len(v.value) != len(section) for k, v in node.value):
        return CodeIndexingConfig.disabled(), "code_indexing_duplicate_section_key"
    try:
        return CodeIndexingConfig.model_validate(section), None
    except Exception as exc:
        return CodeIndexingConfig.disabled(), f"code_indexing_invalid: {exc}"


def load_code_indexing_config(paths: Any = None) -> CodeIndexingConfig:
    return load_code_indexing_config_with_diagnostics(paths)[0]


def load_perf_rollout_config_with_diagnostics(paths: Any = None) -> tuple[PerfRolloutConfig, str | None]:
    import yaml

    from oh_bros.paths import resolve_paths

    try:
        path = (paths or resolve_paths()).config_dir / "preferences.yaml"
        preferences = yaml.safe_load(path.read_text(encoding="utf-8"))
        if preferences is None:
            return PerfRolloutConfig(), None
        if not isinstance(preferences, dict):
            raise ValueError("preferences must be a mapping")
        return PerfRolloutConfig.model_validate(preferences.get("perf_rollout", {})), None
    except FileNotFoundError:
        return PerfRolloutConfig(), None
    except (yaml.YAMLError, OSError, ValueError, RuntimeError, TypeError) as exc:
        return PerfRolloutConfig(), f"preferences.yaml perf_rollout: {type(exc).__name__}"


def load_perf_rollout_config(paths: Any = None) -> PerfRolloutConfig:
    return load_perf_rollout_config_with_diagnostics(paths)[0]


def _normalize_context_modes(section: Any) -> None:
    if not isinstance(section, dict):
        return
    if section.get("mode") is False:  # YAML 1.1 parses unquoted off as False.
        section["mode"] = "off"
    for key in ("adapters", "agents", "models"):
        children = section.get(key)
        if isinstance(children, dict):
            for child in children.values():
                _normalize_context_modes(child)


def load_context_budget_config_with_diagnostics(paths: Any = None) -> tuple[ContextBudgetConfig, str | None]:
    """Read preferences independently of the project contract and its digest."""
    import yaml

    from oh_bros.paths import load_yaml_file, resolve_paths

    try:
        path = (paths or resolve_paths()).config_dir / "preferences.yaml"
        preferences = load_yaml_file(path)
        if not preferences and path.exists():
            # The shared loader also returns {} for parse and I/O failures.
            loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
            if loaded is not None and not isinstance(loaded, dict):
                raise ValueError("preferences must be a mapping")
            preferences = loaded or {}
        section = preferences.get("context_budget", {})
        _normalize_context_modes(section)
        return ContextBudgetConfig.model_validate(section), None
    except FileNotFoundError:
        return ContextBudgetConfig(), None
    except yaml.YAMLError as exc:
        # Do not echo potentially unrelated preferences from the YAML source line.
        return ContextBudgetConfig(), f"preferences.yaml: {getattr(exc, 'problem', None) or 'invalid YAML'}"
    except (OSError, ValueError, RuntimeError) as exc:
        return ContextBudgetConfig(), f"preferences.yaml context_budget: {type(exc).__name__}: {exc}"


def load_context_budget_config(paths: Any = None) -> ContextBudgetConfig:
    return load_context_budget_config_with_diagnostics(paths)[0]


@dataclass(frozen=True)
class EffectiveContextPolicy:
    agent_id: str
    adapter_kind: str
    resolved_model: str | None
    provider_channel: str | None
    access: str
    context_window_tokens: int | None
    window_source: _WindowSource
    pressure_ratio: ContextPressureRatios
    proxy_history_bytes: ContextProxyHistoryBytes
    effective_mode: _ContextMode
    allow_write_fresh_reuse: bool
    max_epochs_per_task: int
    threshold_scope: str
    policy_sha256: str = field(init=False)

    def __post_init__(self) -> None:
        payload = {**vars(self), "pressure_ratio": self.pressure_ratio.model_dump(),
                   "proxy_history_bytes": self.proxy_history_bytes.model_dump()}
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        object.__setattr__(self, "policy_sha256", hashlib.sha256(canonical.encode()).hexdigest())

    def to_budget_config(self, base_cfg: ContextBudgetConfig) -> ContextBudgetConfig:
        worker = base_cfg.worker.model_copy(update={
            "max_epochs_per_task": self.max_epochs_per_task,
            "allow_write_fresh_reuse": self.allow_write_fresh_reuse,
        })
        return base_cfg.model_copy(update={
            "mode": self.effective_mode, "worker": worker,
            "pressure_ratio": self.pressure_ratio.model_copy(),
            "proxy_history_bytes": self.proxy_history_bytes.model_copy(),
        })


def resolve_effective_context_policy(
    cfg: ContextBudgetConfig, *, agent_id: str = "", adapter_kind: str = "",
    resolved_model: str | None = None, provider_channel: str | None = None,
    access: str = "read_only", reported_window: int | None = None,
) -> EffectiveContextPolicy:
    model = resolved_model if resolved_model and resolved_model.strip().lower() not in ("", "auto", "default") else None
    mode = cfg.mode
    reuse = cfg.worker.allow_write_fresh_reuse
    epochs = cfg.worker.max_epochs_per_task
    ratios, history = cfg.pressure_ratio, cfg.proxy_history_bytes
    threshold_scope = "global"
    window: int | None = None
    for name, scope in (("adapter", cfg.adapters.get(adapter_kind)), ("agent", cfg.agents.get(agent_id))):
        if scope is None:
            continue
        override = scope.models.get(model) if model else None
        for label, options in ((name, scope), (f"{name}_model", override)):
            if options is None:
                continue
            if options.pressure_ratio or options.proxy_history_bytes:
                threshold_scope = label
                ratios = options.pressure_ratio or ratios
                history = options.proxy_history_bytes or history
            mode = options.mode or mode
            epochs = options.max_epochs_per_task or epochs
            if options.allow_write_fresh_reuse is not None:
                reuse = options.allow_write_fresh_reuse
        if override is not None:
            if provider_channel is not None and provider_channel in override.by_channel:
                window = override.by_channel[provider_channel]
            elif "context_window_tokens" in override.model_fields_set:
                window = override.context_window_tokens
    source: _WindowSource = "configured" if window is not None else "unknown"
    if type(reported_window) is int and reported_window > 0:
        window, source = reported_window, "reported"

    def matches(rules: list[ContextRolloutRule]) -> bool:
        return any(
            rule.agent_id == agent_id and rule.access == access
            and (rule.model is None or rule.model == model)
            and (rule.provider_channel is None or rule.provider_channel == provider_channel)
            for rule in rules
        )

    if cfg.mode != "enforce":
        mode = cfg.mode
    elif cfg.rollout is not None:
        if mode == "enforce" and not matches(cfg.rollout.enforce):
            mode = "shadow"
        reuse = reuse and access == "write" and matches(cfg.rollout.write_fresh_reuse)
    return EffectiveContextPolicy(
        agent_id=agent_id, adapter_kind=adapter_kind, resolved_model=resolved_model,
        provider_channel=provider_channel, access=access, context_window_tokens=window, window_source=source,
        pressure_ratio=ratios.model_copy(), proxy_history_bytes=history.model_copy(),
        effective_mode=mode, allow_write_fresh_reuse=mode == "enforce" and reuse,
        max_epochs_per_task=epochs, threshold_scope=threshold_scope,
    )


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
