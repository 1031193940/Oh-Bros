"""High-speed, high-catch blind review orchestration (v0.5 Phase 2, AC-P2.4).

The orchestrator is deliberately deterministic and provider-agnostic: it plans dispatch across
independent model *families*, enforces an evidence floor on reviewer verdicts, and decides when a
running review cohort may be cancelled or approved.  A shallow ``pass`` (no inspected path, or a
truncated diff with zero tool use on an event-reporting adapter) is downgraded to ``unverified`` and can never approve a
task or cancel a peer reviewer.
"""

from __future__ import annotations

import json
import math
import os
import posixpath
import re
import sqlite3
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from oh_bros.check_rules import _is_build_or_dependency_path, is_virtual_read_uri, is_windows_drive_relative
from oh_bros.contracts import (
    AgentRecord,
    CredentialStatus,
    FailureKind,
    LanePlan,
    ProcessLane,
    ModelOption,
    ModelTier,
    ObservedReport,
    ParsedFinding,
    RiskLevel,
    TaskBrief,
    TaskExecutionResult,
    TaskState,
)
from oh_bros.quality.independence import (
    disjoint_review_pairs, evaluate_reviewer_independence, max_disjoint_review_families,
    normalize_family as _normalized_family, reviewer_family_union,
)
from oh_bros.quality.review_pack_meta import (
    build_delta_rereview_pack as build_delta_rereview_pack,
    is_safe_criterion_id,
)
from oh_bros.quality.report_parser import (
    _SECTION_RE, _extract_sections, _finding_criterion, _mask_fenced_blocks, extract_review_verdict, parse_claimed_report,
)
from oh_bros.routing.ratchet import evaluate_diff_ast_ratchet
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.isolation import _run_git
from oh_bros.workspace.scope_lock import path_matches_any


def _arena_frozen_observed(
    raw: Any, task_id: str, run_id: str, attempt: Any,
) -> dict[str, Any] | None:
    try:
        parsed = (TaskExecutionResult.model_validate_json(raw) if isinstance(raw, (str, bytes, bytearray))
                  else TaskExecutionResult.model_validate(raw))
        if (parsed.state != TaskState.SUCCEEDED or not task_id or parsed.task_id != task_id
                or not run_id or parsed.run_id != run_id or parsed.attempt < 1
                or parsed.attempt != int(attempt or 0)
                or parsed.claimed.status != "done" or parsed.observed.failure_kind != FailureKind.NONE):
            return None
        return parsed.observed.model_dump()
    except (ValueError, TypeError, OverflowError):
        return None


def review_evidence_trusted(
    *, brief: TaskBrief, task_row: Mapping[str, Any], observed: Mapping[str, Any],
    run_row: Mapping[str, Any], ledger: Any = None, run_dir: Path | None = None,
    allow_historical_binding: bool = False,
) -> tuple[bool, str]:
    from oh_bros.quality.blind_review import (
        is_arena_binding, live_candidate_set_sha256, parse_competing_group_target,
        read_arena_snapshot, resolve_latest_arena_binding,
    )

    if observed.get("review_independence") == "degraded":
        return False, "degraded"
    group = parse_competing_group_target(brief.review_target)
    if group is None:
        return observed.get("review_coverage_ok") is True, "coverage"
    if (ledger is None) != (run_dir is None):
        return False, "arena_snapshot_invalid"
    state = task_row.get("state")
    if state not in ("succeeded", "accepted", "findings_logged"):
        return False, "arena_task_not_succeeded"
    archived = state != "succeeded"
    if archived and ledger is None:
        return False, "arena_closure_unverified"
    judge_tid = str(task_row.get("task_id") or "")
    run_id = str(run_row.get("run_id") or (run_dir.name if run_dir else ""))
    results = [task_row.get("result_json")]
    if ledger is not None and run_dir is not None:
        try:
            closure = ledger.arena_closure_snapshot(
                run_dir.name, task_ids=[judge_tid] if judge_tid else (), competing_group=group,
            )
            live = closure["tasks_by_id"].get(judge_tid)
            if run_id != run_dir.name or (archived and live is None):
                return False, "arena_closure_unverified"
            if live is not None:
                if any(live[key] != task_row.get(key) for key in ("state", "revision", "attempt")):
                    return False, "arena_attempt_reopened"
                # A caller may supply a decoded result. Check both copies if they differ.
                if live.get("result_json") != results[0]:
                    results.append(live.get("result_json"))
            if archived:
                proven, reason = closure["proven_closures"].get(judge_tid, (False, "arena_closure_unverified"))
                if proven is not True:
                    return False, reason
        except (OSError, RuntimeError, TypeError, ValueError, KeyError, AttributeError, OverflowError, sqlite3.Error):
            return False, "arena_snapshot_invalid"
    for raw in results:
        if not archived and raw in (None, "", b""):
            continue
        frozen = _arena_frozen_observed(raw, judge_tid, run_id, task_row.get("attempt"))
        if frozen is None:
            return False, "arena_task_not_succeeded"
        if any(type(observed.get(key)) is not type(frozen[key]) or observed.get(key) != frozen[key] for key in (
            "arena_coverage_version", "arena_binding_sha256", "review_coverage_ok", "review_verdict", "review_independence",
        )):
            return False, "arena_snapshot_invalid"
        observed = frozen
        if not is_arena_binding(observed["arena_binding_sha256"]):
            return False, "arena_invalid_binding"
    try:
        version = int(observed.get("arena_coverage_version") or 0)
    except (ValueError, TypeError, OverflowError):
        version = 0
    if version < 2:
        return False, "arena_legacy_v1"
    try:
        reviewed = int(task_row.get("last_intent_revision") or 0)
        current = int(run_row.get("intent_revision") or 0)
        stopping = int(run_row.get("last_stopping_intent_revision") or 0)
    except (ValueError, TypeError, OverflowError):
        return False, "arena_intent_stale"
    if reviewed < stopping or (current > 0 and reviewed != current):
        return False, "arena_intent_stale"
    if ledger is not None and run_dir is not None:
        binding = observed.get("arena_binding_sha256")
        if not is_arena_binding(binding):
            return False, "arena_invalid_binding"
        try:
            marker = run_dir / "arena" / "snapshots" / binding / "superseded.json"
            if os.path.lexists(marker):
                return False, "arena_snapshot_superseded"
            snapshot = read_arena_snapshot(run_dir, group, binding)
            if live_candidate_set_sha256(
                ledger, run_dir, snapshot, group_tasks=closure["group_tasks"], proven_closures=closure["proven_closures"],
            ) != snapshot["candidate_set_sha256"]:
                return False, "arena_candidate_set_changed"
            if not allow_historical_binding and binding != resolve_latest_arena_binding(run_dir, group):
                return False, "arena_binding_stale"
        except (OSError, RuntimeError, TypeError, ValueError, KeyError, AttributeError, OverflowError, sqlite3.Error):
            return False, "arena_snapshot_invalid"
    if observed.get("review_coverage_ok") is not True:
        return False, "coverage"
    if observed.get("review_verdict") != "pass":
        return False, "arena_verdict"
    if observed.get("review_independence") != "independent":
        return False, "arena_independence"
    return True, "coverage"


_SLOW_API_LATENCY_S = 180.0
_DEFAULT_UNKNOWN_LATENCY_S = 120.0
_BAD_HEALTH = frozenset({"", "absent", "broken", "down"})
_HIGH_AST_TRIGGERS = frozenset({"A1", "A2", "A3", "A5", "A7", "A8"})
_DELTA_MAX_LOC = 60
_DELTA_MAX_FINDINGS = 3
_DELTA_SENSITIVE_FILENAMES = frozenset({".oh-bros.yaml", ".oh-bros.yml", "uv.lock", "poetry.lock", "setup.py"})
_DELTA_SENSITIVE_DIFF_META_RE = re.compile(
    r"(?m)^(?:Binary files |GIT binary patch\r?$|new file mode |old mode |new mode |rename from )"
)
_DELTA_BOUNDARY_START = r"(?:^|\\r\\n|\\n|\\t|[^A-Za-z0-9]|(?<=[a-z])(?=[A-Z]))"
_DELTA_BOUNDARY_END = r"(?=$|[^A-Za-z0-9]|(?<=[a-z])(?=[A-Z])|(?=[A-Z][a-z]))"
_DELTA_AUTH_NOT_AUTHOR = (
    r"(?!(?:(?<=[a-z])or(?:s|ed|ing|ship)?|(?<=[A-Z])OR(?:S|ED|ING|SHIP)?)"
    r"(?=$|[^A-Za-z0-9]|(?<=[a-z])(?=[A-Z])))"
)
_DELTA_SENSITIVE_RE = re.compile(
    r"(?i:rollback|savepoint)"
    rf"|{_DELTA_BOUNDARY_START}(?:"
    rf"(?:(?i:(?:un|re|de|pre|non|no)?auth){_DELTA_AUTH_NOT_AUTHOR}|(?i:oauth))[A-Za-z0-9]*"
    rf"|(?i:permissions?|privileges?|acls?|tx|transactions?|commits?|begin|contracts?|schemas?)"
    rf"{_DELTA_BOUNDARY_END}"
    r")"
)
_ROUND_LIMIT_LOW_MEDIUM = 5
_ROUND_LIMIT_HIGH_CRITICAL = 8
_REPAIR_GROWTH_CHECKPOINT = 500
_DEFAULT_TEST_PATH_PATTERNS = (
    "tests/**",
    "test/**",
    "**/*_test.py",
    "**/test_*.py",
    "**/*.test.*",
    "**/*.spec.*",
)
_CONVERGENCE_OPTIONS = (
    "A. Simplify or revert the local optimization inflating the file, then re-run the checks.",
    "B. Record explicit `finding_adjudications` for the remaining findings and proceed.",
    "C. Explicitly approve one additional review round with a recorded rationale.",
)

_CODE_SUFFIXES = frozenset({
    "py", "pyi", "ts", "tsx", "js", "jsx", "go", "rs", "java", "c", "h", "cc", "cpp", "hpp", "cs",
    "rb", "php", "sql", "sh", "ps1", "yaml", "yml", "toml", "json", "md", "lock", "txt", "cfg",
    "ini", "xml", "html", "css",
})
_PATH_RE = re.compile(
    r"(?<![\w./\\-])((?:[A-Za-z]:)?[/\\]?(?:[\w.\\-]+[/\\])*[\w.-]+\.[A-Za-z][A-Za-z0-9]{0,7})(?::(\d+))?"
)
_VERDICT_RE = re.compile(r"(?im)\bverdict\b\s*[:=]\s*[*_`\"']*\s*([A-Za-z][A-Za-z _-]*)")
_CRITERION_TOKEN = r"[^\s\[\]`\"'<>]+"
_CRITERION_MARKER_RE = re.compile(
    rf"(?i)(?<![\w./\\-])(?:criterion_id|criterion)\s*[:=]\s*[`\"']?({_CRITERION_TOKEN})"
    rf"|\[ac:\s*[`\"']?({_CRITERION_TOKEN})[`\"']?\]"
)
_SEVERITY_RE = re.compile(r"\[\s*(?:blocker|high)\s*\]", re.IGNORECASE)
_LIST_PREFIX_RE = re.compile(r"^\s*(?:[-*+]|\d+[.)])\s*")
_TAG_RE = re.compile(r"(?<![A-Za-z0-9_])\[\s*[A-Za-z][A-Za-z0-9 _-]{0,32}\s*\]")
_EDGE_PUNCT_RE = re.compile(r"^[\s\-—–:|`*_.,;()]+|[\s\-—–:|`*_.,;()]+$")
_EVIDENCE_KEYWORD_RE = re.compile(
    r"(?i)(counter[- ]?example|expected|actual|returns?|raises?|repro\w*|traceback|assert\w*"
    r"|fails?|failed|crash\w*|regression|instead|should\s+be|off[- ]by|bypass\w*|leak\w*"
    r"|overflow\w*|race|deadlock|missing|wrong|invalid|unsafe|uncaught|allows?|accepts?"
    r"|permits?|ignores?|violat\w*)"
)
_PASS_RAW = frozenset({"pass", "approve", "approved", "lgtm"})
_FAIL_RAW = frozenset({"fail", "request_changes", "changes_requested", "reject", "rejected", "needs_fix"})


class ReviewSlot(BaseModel):
    agent_id: str
    family: str
    model: str
    tier: str = "flagship"
    effort: str = "high"
    blocking: bool = True
    delay_s: float = 0.0
    estimated_latency_s: float | None = None


class ReviewDispatchPlan(BaseModel):
    lane: ProcessLane
    risk_effective: RiskLevel
    primary: ReviewSlot | None = None
    secondary: ReviewSlot | None = None
    slots: list[ReviewSlot] = Field(default_factory=list)
    excluded_families: list[str] = Field(default_factory=list)
    degraded_reason: str | None = None


class ReviewEvidenceCheck(BaseModel):
    raw_verdict: str
    effective_verdict: Literal["pass", "fail", "unverified"]
    evidence_ok: bool
    has_concrete_high_or_blocker: bool
    cited_paths: list[str] = Field(default_factory=list)
    reasons: list[str] = Field(default_factory=list)
    coverage_ok: bool = True
    uncovered_diff_files: list[str] = Field(default_factory=list)


class ReviewerOutcome(BaseModel):
    agent_id: str
    family: str
    reviewer_families: tuple[str, ...] = ()
    blocking: bool = True
    completed: bool = True
    review_text: str = ""
    diff_truncated: bool = False
    tool_use_count: int = 0
    evidence: ReviewEvidenceCheck | None = None
    target_diff_files: list[str] | None = None
    omitted_files: list[str] | None = None
    read_files: list[str] | None = None
    expected_root: str | None = None
    supports_tool_events: bool = True


class EarlyStopDecision(BaseModel):
    action: Literal["continue", "cancel_peers_and_fix", "approve"]
    reason: str
    trigger_family: str | None = None
    verified_pass_families: list[str] = Field(default_factory=list)
    unverified_families: list[str] = Field(default_factory=list)


class ConvergenceDecision(BaseModel):
    should_halt: bool = False
    trigger: Literal[
        "none",
        "checkpoint",
        "simplify",
        "round_cap_low_medium",
        "round_cap_high_critical",
        "file_growth_oscillation",
    ] = "none"
    reason: str = ""
    round_count: int = 0
    round_limit: int = _ROUND_LIMIT_HIGH_CRITICAL
    oscillating_files: list[str] = Field(default_factory=list)
    recommended_options: list[str] = Field(default_factory=list)


class DeltaRereviewDecision(BaseModel):
    eligible: bool
    session_mode: Literal["fresh_stateless", "full_cumulative_review"]
    escalation_reason: str = ""
    require_different_family: bool = False
    triggered_ast_signals: list[str] = Field(default_factory=list)


def review_plan_page(ledger: Ledger, run_id: str, plan_id: str, start: int = 0) -> dict[str, Any]:
    """Bound delivery independently of coverage. A cursor can replay the same immutable page."""
    plan = ledger.get_review_plan(run_id, plan_id)
    shards = json.loads(plan["shards_json"])
    page = shards[start:start + 6]
    while len(page) > 1 and len(json.dumps(page)) > 1500:
        page.pop()
    end = start + len(page)
    ledger.advance_review_plan(run_id, plan_id, start, end)
    return {"plan_id": plan_id, "suggested_shards": page, "cursor_idx": end, "shard_count": len(shards),
            "cross_domain_shard": json.loads(plan["cross_domain_shard_json"]),
            "next_cursor": f"review:{plan_id}:{end}" if end < len(shards) else None}


def should_dispatch_blind_review(observed: ObservedReport) -> tuple[bool, str]:
    """Shift-left pre-gate: refuse blind review when observed evidence is already unsafe."""
    failed = [str(check.id) for check in observed.checks if not check.passed]
    if failed:
        return False, f"verification checks failed: {', '.join(failed[:8])}"
    if observed.scope_violations:
        return False, f"scope violations observed: {', '.join(observed.scope_violations[:5])}"
    if observed.reverted_violations:
        return False, f"reverted violations observed: {', '.join(observed.reverted_violations[:5])}"
    if observed.head_moved:
        return False, "workspace HEAD moved during execution; review evidence is stale"
    if observed.test_tampering_detected:
        return False, "test tampering detected; refusing blind review"
    if observed.reparse_violations:
        return False, f"reparse violations observed: {', '.join(observed.reparse_violations[:5])}"
    return True, ""


def _health_ok(agent: AgentRecord) -> bool:
    raw: Any = getattr(agent.health, "value", agent.health)
    return str(raw or "").strip().lower() not in _BAD_HEALTH


def _option_family(agent: AgentRecord, option: ModelOption) -> str:
    return _normalized_family(option.family or agent.family)


def _flagship_options(agent: AgentRecord) -> list[ModelOption]:
    return [
        option
        for option in agent.model_options
        if option.tier == ModelTier.FLAGSHIP and option.credential == CredentialStatus.VERIFIED
    ]


def _observed_latency(agent_id: str, latencies: Mapping[str, float] | None) -> float | None:
    if latencies is None:
        return None
    raw = latencies.get(agent_id)
    if raw is None:
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(value) or value < 0.0:
        return None
    return value


def _latency_order_key(
    agent: AgentRecord, latency: float | None,
) -> tuple[int, int, float, str]:
    """Known latencies first, then slow (>=180s) APIs strictly behind faster flagships."""
    if latency is None:
        return (1, 0, _DEFAULT_UNKNOWN_LATENCY_S, agent.agent_id)
    slow = 1 if latency >= _SLOW_API_LATENCY_S else 0
    return (0, slow, latency, agent.agent_id)


def _slot_for(
    agent: AgentRecord,
    option: ModelOption,
    *,
    family: str,
    effort: str,
    blocking: bool,
    delay_s: float,
    latency: float | None,
) -> ReviewSlot:
    return ReviewSlot(
        agent_id=agent.agent_id,
        family=family,
        model=option.slug,
        tier="flagship",
        effort=effort,
        blocking=blocking,
        delay_s=delay_s,
        estimated_latency_s=latency,
    )


def plan_review_dispatch(
    *,
    lane_plan: LanePlan,
    risk_effective: RiskLevel,
    author_families: Sequence[str],
    available_agents: Sequence[AgentRecord],
    hedge_delay_s: float = 15.0,
    observed_latencies_s: Mapping[str, float] | None = None,
) -> ReviewDispatchPlan:
    """Plan the synchronous primary + optional cross-family secondary review slots."""
    risk = RiskLevel(risk_effective)
    authors = {_normalized_family(family) for family in author_families}
    effort = "xhigh" if risk == RiskLevel.CRITICAL else "high"
    excluded: set[str] = {family for family in authors if family}

    eligible: list[tuple[AgentRecord, ModelOption, str, float | None, frozenset[str]]] = []
    for agent in available_agents:
        agent_family = _normalized_family(agent.family)
        options = _flagship_options(agent)
        if not options:
            excluded.add(agent_family or "unknown")
            continue
        agent_ok = _health_ok(agent) and bool((agent.selected_binary or "").strip())
        latency = _observed_latency(agent.agent_id, observed_latencies_s)
        for option in options:
            opt_family = _option_family(agent, option)
            verdict = evaluate_reviewer_independence(
                task_family=opt_family, observed_family=opt_family, author_families=authors, agent_family=agent_family,
            )
            if not agent_ok or not agent_family or not opt_family or not verdict.independent:
                excluded.add(opt_family or "unknown")
                continue
            eligible.append((agent, option, opt_family, latency, frozenset({agent_family, opt_family})))

    eligible.sort(key=lambda item: (_latency_order_key(item[0], item[3]), item[2], item[1].slug))

    primary: ReviewSlot | None = None
    secondary: ReviewSlot | None = None
    lane = lane_plan.lane
    if eligible:
        pairs = [] if lane is ProcessLane.FAST else disjoint_review_pairs([item[4] for item in eligible])
        first, second = pairs[0] if pairs else (0, None)
        agent, option, opt_family, latency, _ = eligible[first]
        primary = _slot_for(
            agent, option, family=opt_family, effort=effort, blocking=True, delay_s=0.0, latency=latency,
        )

        if second is not None:
            agent, option, opt_family, latency, _ = eligible[second]
            blocking = lane is ProcessLane.DEEP
            secondary = _slot_for(
                agent,
                option,
                family=opt_family,
                effort=effort,
                blocking=blocking,
                delay_s=0.0 if blocking else float(hedge_delay_s),
                latency=latency,
            )

    slots = [slot for slot in (primary, secondary) if slot is not None]
    degraded_reasons: list[str] = []
    if primary is None:
        degraded_reasons.append("no eligible healthy flagship reviewer outside author families")
    if lane is not ProcessLane.FAST and primary is not None and secondary is None:
        degraded_reasons.append(
            f"lane {lane.value} requires a second reviewer from a distinct family"
        )

    return ReviewDispatchPlan(
        lane=lane,
        risk_effective=risk,
        primary=primary,
        secondary=secondary,
        slots=slots,
        excluded_families=sorted(excluded),
        degraded_reason="; ".join(degraded_reasons) if degraded_reasons else None,
    )


def _looks_like_path(candidate: str) -> bool:
    normalized = candidate.replace("\\", "/")
    if "/" in normalized:
        return True
    if normalized.lower() in {"e.g", "i.e", "etc"}:
        return False
    suffix = normalized.rsplit(".", 1)[-1].lower()
    return suffix in _CODE_SUFFIXES


def _cited_paths(review_text: str) -> list[str]:
    seen: list[str] = []
    for match in _PATH_RE.finditer(review_text):
        candidate = match.group(1)
        if not _looks_like_path(candidate):
            continue
        if candidate not in seen:
            seen.append(candidate)
    return seen


def _has_substantive_evidence(line: str) -> bool:
    residue = _LIST_PREFIX_RE.sub("", line)
    residue = _SEVERITY_RE.sub(" ", residue)
    residue = _TAG_RE.sub(" ", residue)
    residue = _PATH_RE.sub(" ", residue)
    residue = _EDGE_PUNCT_RE.sub("", residue).strip()
    if not residue:
        return False
    if _EVIDENCE_KEYWORD_RE.search(residue):
        return True
    if re.search(r"\d", residue) and len(residue) >= 8:
        return True
    return bool(re.search(r"==|!=|<=|>=|->", residue))


def _concrete_high_or_blocker(review_text: str) -> bool:
    for line in review_text.splitlines():
        if not _SEVERITY_RE.search(line):
            continue
        has_path_line = any(match.group(2) for match in _PATH_RE.finditer(line))
        if not has_path_line:
            continue
        if _has_substantive_evidence(line):
            return True
    for finding in parse_claimed_report(review_text).findings:
        if finding.severity.casefold() in {"blocker", "high"}:
            evidence = f"{finding.location} {finding.detail}"
            # Parsed findings already bind the severity to this bullet's own description.
            # Accept prose in the reviewer's language, excluding bare paths and field labels.
            description = _PATH_RE.sub("", finding.detail)
            description = re.sub(r"\b(?:location|path|evidence)\s*:", "", description, flags=re.I)
            if _cited_paths(evidence) and re.search(r"[^\W\d_]", description):
                return True
    return False


def _parse_raw_verdict(review_text: str) -> str:
    extracted = extract_review_verdict(review_text)
    if extracted in ("pass", "fail", "unverified"):
        return extracted
    masked = _mask_fenced_blocks(review_text or "")
    matches = list(_VERDICT_RE.finditer(masked))
    if not matches:
        return "unknown"
    token = matches[-1].group(1).strip().lower()
    return re.sub(r"[\s-]+", "_", token).strip("_") or "unknown"


def _normalize_evidence_path(raw: str) -> str:
    text = str(raw).strip().replace("\\", "/")
    while text.startswith("./"):
        text = text[2:]
    return text.lstrip("/")


def _comparison_path(raw: str) -> str:
    normalized = _normalize_evidence_path(raw)
    return normalized.casefold() if os.name == "nt" else normalized


def _path_matches_target(candidate: str, target: str) -> bool:
    """Match an inspected path against a target-relative path (basename-only matches excluded)."""
    cand = _comparison_path(candidate)
    tgt = _comparison_path(target)
    if not cand or not tgt:
        return False
    return cand == tgt or cand.endswith("/" + tgt)


def _target_suffix_matches(candidate: str, target: str) -> bool:
    cand = _comparison_path(candidate)
    tgt = _comparison_path(target)
    return bool(cand) and bool(tgt) and tgt.endswith("/" + cand)


def _matches_any_target(candidate: str, targets: Sequence[str]) -> bool:
    if any(_path_matches_target(candidate, target) for target in targets):
        return True
    # A short citation (e.g. `foo.py` or `pkg/foo.py`) is accepted only when it uniquely
    # identifies one target; a generic basename shared by several files never counts.
    return sum(1 for target in targets if _target_suffix_matches(candidate, target)) == 1


def _normalized_unique(raw_values: Sequence[str] | None) -> list[str]:
    normalized: list[str] = []
    if raw_values is None:
        return normalized
    seen: set[str] = set()
    for raw in raw_values:
        value = _normalize_evidence_path(raw)
        if value and value not in seen:
            seen.add(value)
            normalized.append(value)
    return normalized


_ABSOLUTE_READ_PATH_RE = re.compile(r"^(?:/|[A-Za-z]:/)")


def _normalized_absolute_read_path(raw: str) -> str | None:
    text = str(raw).strip().replace("\\", "/")
    if not _ABSOLUTE_READ_PATH_RE.match(text):
        return None
    normalized = posixpath.normpath(text)
    return normalized.casefold() if os.name == "nt" else normalized


def _normalized_expected_roots(expected_root: str | Sequence[str] | None) -> list[str]:
    if expected_root is None:
        return []
    raw_values: Sequence[str] = [expected_root] if isinstance(expected_root, str) else expected_root
    roots: list[str] = []
    for raw in raw_values:
        if not isinstance(raw, str):
            continue
        text = raw.strip().replace("\\", "/")
        if not text:
            continue
        normalized = posixpath.normpath(text).rstrip("/") or "/"
        if os.name == "nt":
            normalized = normalized.casefold()
        if normalized not in roots:
            roots.append(normalized)
    return roots


def _has_parent_traversal(raw: str) -> bool:
    """True when a relative read receipt contains a `..` segment (an attempt to escape the root)."""
    return any(segment == ".." for segment in str(raw).strip().replace("\\", "/").split("/"))


def _relative_path_inside_roots(path: str, roots: Sequence[str]) -> str | None:
    """Relativize a normalized absolute path to its deepest matching expected root, else `None`.

    Relativizing (rather than matching by suffix) is what keeps `/repo/vendor/src/auth.py` from
    satisfying an omitted `src/auth.py` while `/repo/src/auth.py` still does.
    """
    norm = path.rstrip("/") or "/"
    best_root = ""
    best_relative: str | None = None
    for root in roots:
        if root == "/":
            relative = norm.lstrip("/")
        elif norm == root:
            relative = ""
        elif norm.startswith(root + "/"):
            relative = norm[len(root) + 1 :]
        else:
            continue
        if best_relative is None or len(root) > len(best_root):
            best_root = root
            best_relative = relative
    return best_relative


def _trusted_read_paths(
    read_files: Sequence[str] | None,
    expected_root: str | Sequence[str] | None,
) -> list[str]:
    """Normalize read receipts into expected-root-relative paths.

    When a root is given, absolute receipts are relativized to the deepest matching root (never
    compared by string suffix), and both out-of-root absolutes and relative `..` traversal are
    dropped. Unbound receipts also reject parent traversal.
    """
    if read_files is None:
        return []
    roots = _normalized_expected_roots(expected_root)
    bind_root = expected_root is not None
    if bind_root and not roots:
        # An explicitly bound but EMPTY root set can never verify any receipt: fail closed.
        return []
    trusted: list[str] = []
    seen: set[str] = set()
    for raw in read_files:
        text = str(raw).strip()
        if not text or is_virtual_read_uri(text) or is_windows_drive_relative(text):
            continue
        if not bind_root and _has_parent_traversal(text):
            continue
        absolute = _normalized_absolute_read_path(text)
        if absolute is not None:
            if bind_root:
                relative = _relative_path_inside_roots(absolute, roots)
                if relative is None:
                    continue
                normalized = _normalize_evidence_path(relative)
            else:
                normalized = _normalize_evidence_path(text)
        else:
            if bind_root:
                # A bare relative receipt cannot be proven to belong to the reviewed tree (the
                # reviewer's own base worktree could be its source), so it is never trusted.
                continue
            normalized = _normalize_evidence_path(text)
        if normalized and normalized not in seen:
            seen.add(normalized)
            trusted.append(normalized)
    return trusted


def _read_covers_omitted(read_paths: Sequence[str], target: str, *, exact: bool) -> bool:
    """Whether a trusted receipt covers one omitted diff file.

    Under an explicit expected root the receipt was already relativized, so only an exact path may
    satisfy the omission; legacy callers keep the historical suffix-matching semantics.
    """
    if exact:
        expected = _comparison_path(target)
        return any(_comparison_path(read_path) == expected for read_path in read_paths)
    return any(_path_matches_target(read_path, target) for read_path in read_paths)


def _observed_cwd_from_row(task_row: Any) -> str:
    """Best-effort `observed.cwd` for a stored task row (empty when unavailable/unreadable)."""
    if not isinstance(task_row, Mapping):
        return ""
    raw = task_row.get("result_json")
    if not isinstance(raw, str) or not raw:
        return ""
    try:
        decoded = json.loads(raw)
    except (TypeError, ValueError, RecursionError):
        return ""
    if not isinstance(decoded, Mapping):
        return ""
    observed = decoded.get("observed")
    if not isinstance(observed, Mapping):
        return ""
    cwd = observed.get("cwd")
    return cwd.strip() if isinstance(cwd, str) else ""


def resolve_expected_read_roots(
    *,
    review_target: str,
    run_row: Mapping[str, Any] | None,
    project_root: Path | str,
    target_row: Mapping[str, Any] | None = None,
    reviewer_worktree: Path | None = None,
    reviewer_base_commit: str | None = None,
    integration_state_id: str | None = None,
    readonly_source_binding: Mapping[str, Any] | None = None,
) -> list[str]:
    """Expected tree roots that host-observed read receipts must resolve inside.

    Binding receipts to the EXACT reviewed tree is what stops a reviewer's own base-commit worktree
    (or the live project root) from spoofing a read of the integration/target worktree:

    - ``workspace_diff`` (and legacy empty targets) -> the live ``project_root`` only;
    - ``competing_group:`` -> only the reviewer's worktree, when available;
    - ``integration`` -> integration worktree and a verified checkout of the same commit;
    - a task id -> that task's ``worktree_path``, else its host-observed ``cwd``, only;
    - ``readonly_source`` -> included ONLY when cryptographically bound via a non-empty
      ``review_binding_proof`` matching the target state digest (ordinary explore views never count).
    """
    target = str(review_target or "").strip()

    def _verified_readonly_source_root(expected_proof: str) -> str | None:
        if not isinstance(readonly_source_binding, Mapping):
            return None
        if readonly_source_binding.get("view_kind") != "readonly_source":
            return None
        proof = str(readonly_source_binding.get("review_binding_proof") or "").strip()
        work = str(readonly_source_binding.get("worktree_path") or "").strip()
        if not proof or not work or not expected_proof:
            return None
        if not Path(work).name.startswith("readonly-src-"):
            return None
        return work if proof == expected_proof else None

    if target.startswith("competing_group:"):
        return [str(reviewer_worktree)] if reviewer_worktree is not None else []
    if target == "integration":
        integration_worktree = str((run_row or {}).get("integration_worktree") or "").strip()
        project = Path(project_root).resolve()
        roots = [integration_worktree] if integration_worktree and Path(integration_worktree).resolve() != project else []
        if (reviewer_worktree is not None and reviewer_base_commit
                and integration_state_id == f"git:{reviewer_base_commit}"
                and re.fullmatch(r"[0-9a-f]{40}(?:[0-9a-f]{24})?", reviewer_base_commit)
                and reviewer_worktree.resolve() != project):
            head = _run_git(reviewer_worktree, ["rev-parse", "--show-toplevel", "HEAD"])
            if head.returncode == 0:
                top, _, sha = head.stdout.strip().partition("\n")
                if Path(top).resolve() == reviewer_worktree.resolve() and sha.strip() == reviewer_base_commit:
                    roots.append(str(reviewer_worktree))
        if integration_state_id:
            if bound_ro := _verified_readonly_source_root(integration_state_id):
                roots.append(bound_ro)
        return list(dict.fromkeys(roots))
    if target and target != "workspace_diff":
        if target_row is None:
            return []
        roots = []
        worktree = str(target_row.get("worktree_path") or "").strip()
        if worktree:
            roots.append(worktree)
        else:
            observed_cwd = _observed_cwd_from_row(target_row)
            if observed_cwd:
                roots.append(observed_cwd)
        target_state = str(target_row.get("diff_sha256") or target_row.get("state_digest") or "").strip()
        if target_state:
            if bound_ro := _verified_readonly_source_root(target_state):
                roots.append(bound_ro)
        return list(dict.fromkeys(roots))
    roots = [str(project_root)]
    if integration_state_id:
        if bound_ro := _verified_readonly_source_root(integration_state_id):
            roots.append(bound_ro)
    return list(dict.fromkeys(roots))


def evaluate_review_evidence(
    review_text: str,
    *,
    diff_truncated: bool,
    tool_use_count: int = 0,
    target_diff_files: Sequence[str] | None = None,
    omitted_files: Sequence[str] | None = None,
    read_files: Sequence[str] | None = None,
    expected_root: str | Sequence[str] | None = None,
    supports_tool_events: bool = True,
    spec_truncated: bool = False,
    ac_delivery_verified: bool = False,
    ac_catalog: Sequence[Mapping[str, Any]] = (),
) -> ReviewEvidenceCheck:
    """Parse a reviewer verdict and enforce inspected-path, coverage and diff-visibility floors."""
    raw_verdict = _parse_raw_verdict(review_text)
    cited_paths = _cited_paths(review_text)
    concrete = _concrete_high_or_blocker(review_text)
    reasons: list[str] = []
    coverage_ok = True
    uncovered_diff_files: list[str] = []
    norm_targets = _normalized_unique(target_diff_files)
    trusted_reads = _trusted_read_paths(read_files, expected_root)

    if spec_truncated:
        cited_criteria = set(extract_coverage_criterion_ids(review_text, require_path=True))
        required = {str(entry.get("id") or "") for entry in ac_catalog}
        if not ac_delivery_verified or not required <= cited_criteria:
            coverage_ok = False
            reasons.append("full acceptance criteria delivery or per-criterion path evidence is missing")
    if concrete:
        reasons.append("concrete high/blocker finding cites a path with substantive evidence")
        effective: Literal["pass", "fail", "unverified"] = "fail"
        evidence_ok = True
    elif raw_verdict in _PASS_RAW:
        if not cited_paths:
            reasons.append("pass verdict cites no concrete inspected path")
        if (
            norm_targets
            and cited_paths
            and not any(_matches_any_target(path, norm_targets) for path in cited_paths)
        ):
            coverage_ok = False
            uncovered_diff_files = sorted(norm_targets)
            reasons.append("pass verdict cites no file from target_diff_files")
        if diff_truncated:
            norm_omitted = _normalized_unique(omitted_files)
            if omitted_files is not None and norm_omitted:
                missing_omitted = [
                    name
                    for name in norm_omitted
                    if not _read_covers_omitted(trusted_reads, name, exact=expected_root is not None)
                ]
                if missing_omitted and (read_files is not None or tool_use_count == 0):
                    coverage_ok = False
                    uncovered_diff_files = sorted(set(uncovered_diff_files) | set(missing_omitted))
                    reasons.append("pass verdict on truncated diff did not read required omitted files")
            elif supports_tool_events and tool_use_count == 0 and not trusted_reads:
                # Legacy callers (`omitted_files is None`) and truncated-only-on-P2/P3 packs keep
                # the original zero-evidence guard: a pass on a clipped diff needs some evidence.
                # The root-filtered receipts are used so an out-of-root host read can never pose as
                # evidence for the reviewed tree.
                reasons.append("pass verdict on a truncated diff without any reviewer tool use")
        if reasons:
            effective = "unverified"
            evidence_ok = False
        else:
            effective = "pass"
            evidence_ok = True
    elif raw_verdict in _FAIL_RAW:
        effective = "fail"
        evidence_ok = bool(cited_paths)
        if not evidence_ok:
            reasons.append("fail verdict cites no concrete path supporting the finding")
    else:
        effective = "unverified"
        evidence_ok = False
        reasons.append(f"no recognized verdict in review text (raw={raw_verdict!r})")

    return ReviewEvidenceCheck(
        raw_verdict=raw_verdict,
        effective_verdict=effective,
        evidence_ok=evidence_ok,
        has_concrete_high_or_blocker=concrete,
        cited_paths=cited_paths,
        reasons=reasons,
        coverage_ok=coverage_ok,
        uncovered_diff_files=uncovered_diff_files,
    )


def _coverage_text(text: str) -> str:
    if text.lstrip().startswith("{"):
        try:
            obj = json.loads(text)
            return "\n".join(_mask_fenced_blocks(v) for k, value in obj.items() if k != "findings"
                             for v in (value if isinstance(value, list) else [value]) if isinstance(v, str))
        except (ValueError, AttributeError, RecursionError):
            return ""
    masked = _mask_fenced_blocks(text)
    first = _SECTION_RE.search(masked)
    return "\n".join([masked[:first.start()] if first else masked,
                      *(body for name, _, body in _extract_sections(text) if name != "findings")])


def extract_coverage_criterion_ids(review_text: str, *, require_path: bool = False) -> list[str]:
    text = _coverage_text(review_text)
    if require_path:
        return list(dict.fromkeys(cid for line in text.splitlines() if _cited_paths(line)
                                  for cid in extract_cited_criterion_ids(line)))
    return extract_cited_criterion_ids(text)


class ArenaReplayReceipt(BaseModel):
    raw_verdict: str
    verdict: Literal["pass", "fail", "unverified"]
    coverage_ok: bool
    rubric_complete: bool
    missing_ids: list[str]
    missing_labels: list[str]
    reasons: list[str]


_ARENA_INCOMPLETE_RE = re.compile(
    r"(?<!未)(?<!没有)(?<!无)(?<!没有被)(?<!未被)截断|未见全文|未看到全文|无法完整比较|无法完整对比"
    r"|(?<!not )(?<!no )\btruncat(?:ed|ion)\b(?!\s*[:=]\s*false)"
    r"|\b(?:cannot|can't|could not|couldn't|unable to) (?:fully compare|compare fully)"
    r"|\b(?:did not|didn't|could not|couldn't|cannot|can't|unable to) (?:see|read|access) (?:the )?full\b",
    re.IGNORECASE,
)


def replay_arena_evidence(
    *, raw_report: str, rubric_ids: Sequence[str] = (), rubric_lines: Sequence[str] = (),
    pack_truncated: bool = False, delivery_verified: bool = True,
    expected_labels: Sequence[str] = (), pack_present: bool = True,
) -> ArenaReplayReceipt:
    """Evaluate a static comparison without executing checks or requiring source paths."""
    raw_verdict = _parse_raw_verdict(raw_report)
    cited = set(extract_coverage_criterion_ids(raw_report, require_path=False))
    missing_ids = [cid for cid in rubric_ids if cid not in cited]
    coverage = " ".join(_coverage_text(raw_report).split()).casefold()
    rubric_complete = not missing_ids
    if not rubric_ids and rubric_lines:
        rubric_complete = "rubric coverage: free-text acknowledged" in coverage or all(
            " ".join(line.split()).casefold() in coverage for line in rubric_lines
        )
    missing_labels = [
        label for label in expected_labels
        if not re.search(rf"(?<!\w){re.escape(label)}(?!\w)", coverage, re.IGNORECASE)
    ]
    reasons = []
    if not pack_present:
        reasons.append("arena_binding_lost")
    if pack_truncated and not delivery_verified:
        reasons.append("arena_pack_truncated")
    if not rubric_complete:
        reasons.append("arena_rubric_incomplete")
    if missing_labels:
        reasons.append("arena_candidates_missing")
    if raw_verdict not in ("pass", "fail"):
        reasons.append("arena_verdict_unverified")
    if _ARENA_INCOMPLETE_RE.search(_mask_fenced_blocks(raw_report)):
        reasons.append("arena_report_incomplete")

    verdict: Literal["pass", "fail", "unverified"] = "unverified"
    if raw_verdict == "fail" and (not reasons or _concrete_high_or_blocker(raw_report)):
        verdict = "fail"
    elif raw_verdict == "pass" and not reasons:
        verdict = "pass"
    return ArenaReplayReceipt(
        raw_verdict=raw_verdict, verdict=verdict, coverage_ok=not reasons, rubric_complete=rubric_complete,
        missing_ids=missing_ids, missing_labels=missing_labels, reasons=reasons,
    )


def extract_failing_finding_criterion_ids(findings: Sequence[Any]) -> tuple[list[str], bool]:
    """Sort stably within each severity. A partial mapping cannot narrow replay."""
    levels = {level: i for i, level in enumerate(("blocker", "high", "medium", "low", "info"))}
    ranked = []
    complete = bool(findings)
    for item in findings:
        try:
            finding = ParsedFinding.model_validate(item)
        except ValueError:
            complete = False
            continue
        cid = _finding_criterion(finding.criterion_id, 0, [])
        level = finding.severity.lower()
        detail = _CRITERION_MARKER_RE.sub("", _mask_fenced_blocks(finding.detail)).strip(" \t\n\x60")
        if (not cid or level not in levels or not finding.kind.strip() or not finding.location.strip() or not detail
                or re.search(r"(?i)\bunmapped\b", detail) or any(other != cid for other in extract_cited_criterion_ids(finding.detail))):
            complete = False
        if cid:
            ranked.append((levels.get(level, len(levels)), cid))
    return list(dict.fromkeys(cid for _, cid in sorted(ranked, key=lambda pair: pair[0]))), complete


def _complete_finding_parse(text: str, findings: Sequence[ParsedFinding]) -> bool:
    """Account for dropped entries, duplicate fields/sections and mixed legacy syntax."""
    parsed = parse_claimed_report(text)
    if parsed.findings != list(findings) or parsed.criterion_parse_anomalies:
        return False
    if parsed.parse_mode == "json":
        def unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
            if len(dict(pairs)) != len(pairs):
                raise ValueError("duplicate field")
            return dict(pairs)
        try:
            items = json.loads(text, object_pairs_hook=unique)["findings"]
        except (ValueError, RecursionError):
            return False
        return len(items) == len(findings) and all(
            all(isinstance(item.get(k), str) for k in ("kind", "severity", "detail", "location"))
            and not extract_cited_criterion_ids(item["detail"]) for item in items
        )
    sections = [body for name, _, body in _extract_sections(text) if name == "findings"]
    if len(sections) != 1:
        return False
    lines = [line for line in sections[0].splitlines() if line.strip()]
    bullet = re.compile(r"^\s*(?:[-*+]|\d+[.)])\s*\[\w+\]\s*\[[\w-]+\]")
    return (sum(bool(bullet.match(line)) for line in lines) == len(findings)
            and all(line[0].isspace() or bullet.match(line) for line in lines)
            and len(list(_CRITERION_MARKER_RE.finditer(sections[0]))) == len(findings))


def extract_cited_criterion_ids(review_text: str, findings: Sequence[Any] = ()) -> list[str]:
    """Collect acceptance-criterion IDs from parsed findings and explicit review-text markers."""
    ids: list[str] = []

    def add(raw: Any) -> None:
        if not isinstance(raw, str):
            return
        value = raw.strip()
        if value and value not in ids:
            ids.append(value)

    for finding in findings:
        if isinstance(finding, Mapping):
            add(finding.get("criterion_id"))
        else:
            add(getattr(finding, "criterion_id", None))
    masked = _mask_fenced_blocks(review_text or "")
    if masked.lstrip().startswith("{"):
        # Decode escaped newlines before masking fences. Preserve duplicate JSON fields for fallback.
        parts = []

        def collect_fields(pairs: list[tuple[str, Any]]) -> None:
            for name, value in pairs:
                for v in value if isinstance(value, list) else [value]:
                    if isinstance(v, str):
                        parts.append(f"criterion_id={v}" if name == "criterion_id" else _mask_fenced_blocks(v))
        try:
            json.loads(masked, object_pairs_hook=collect_fields)
            masked = "\n".join(parts)
        except (ValueError, RecursionError):
            masked = re.sub(r'"criterion_id"\s*:\s*"', ' criterion_id="', masked)
    for match in _CRITERION_MARKER_RE.finditer(masked):
        raw_token = match.group(1) or match.group(2) or ""
        token = raw_token.strip()
        if len(token) >= 2 and token[0] == token[-1] and token[0] in "`\"'":
            token = token[1:-1].strip()
        token = token.rstrip(".,;):")
        if not token or not is_safe_criterion_id(token) or not _finding_criterion(token, 0, []):
            continue
        line_ref = re.search(r":\d+$", raw_token) is not None or re.search(r":\d+$", token) is not None
        base = re.sub(r":\d+$", "", token) if line_ref else token
        path_match = _PATH_RE.fullmatch(token) or (_PATH_RE.fullmatch(base) if line_ref else None)
        if path_match is not None:
            normalized = path_match.group(1).replace("\\", "/")
            suffix = normalized.rsplit(".", 1)[-1].lower()
            if suffix in _CODE_SUFFIXES:
                continue
        if "/" in token and line_ref:
            continue
        add(token)
    return ids



def _outcome_evidence(outcome: ReviewerOutcome) -> ReviewEvidenceCheck:
    if outcome.evidence is not None:
        return outcome.evidence
    if (
        outcome.diff_truncated
        and outcome.target_diff_files is None
        and outcome.omitted_files is None
    ):
        # A truncated diff without either precomputed evidence or an explicit coverage context can
        # never be approved by silently downgrading to the coverage-less evidence path.  Concrete
        # findings are still surfaced first so peers can be cancelled for a real bug.
        base = evaluate_review_evidence(
            outcome.review_text,
            diff_truncated=True,
            tool_use_count=outcome.tool_use_count,
            supports_tool_events=outcome.supports_tool_events,
        )
        if base.effective_verdict == "pass":
            return base.model_copy(update={
                "effective_verdict": "unverified",
                "evidence_ok": False,
                "coverage_ok": False,
                "reasons": [*base.reasons, "missing_coverage_context_for_truncated_diff"],
            })
        return base
    return evaluate_review_evidence(
        outcome.review_text,
        diff_truncated=outcome.diff_truncated,
        tool_use_count=outcome.tool_use_count,
        target_diff_files=outcome.target_diff_files,
        omitted_files=outcome.omitted_files,
        read_files=outcome.read_files,
        expected_root=outcome.expected_root,
        supports_tool_events=outcome.supports_tool_events,
    )


CompletedCheck = tuple[ReviewerOutcome, ReviewEvidenceCheck]


def evaluate_early_stop(
    outcomes: Sequence[ReviewerOutcome],
    *,
    risk_effective: RiskLevel,
) -> EarlyStopDecision:
    """Approve only on enough distinct verified passes; cancel peers only on concrete high findings."""
    risk = RiskLevel(risk_effective)
    completed: list[CompletedCheck] = [
        (outcome, _outcome_evidence(outcome)) for outcome in outcomes if outcome.completed
    ]

    for outcome, check in completed:
        if check.has_concrete_high_or_blocker:
            norm_fam = _normalized_family(outcome.family)
            return EarlyStopDecision(
                action="cancel_peers_and_fix",
                reason=(
                    f"concrete high/blocker finding from family "
                    f"{norm_fam or 'unknown'}"
                ),
                trigger_family=norm_fam or None,
                verified_pass_families=_verified_pass_families(completed)[0],
                unverified_families=_unverified_families(completed),
            )

    verified, unions = _verified_pass_families(completed)
    independent_count = max_disjoint_review_families(unions)
    unverified = _unverified_families(completed)
    required = 2 if risk == RiskLevel.CRITICAL else 1
    incomplete_blocking = [outcome for outcome in outcomes if outcome.blocking and not outcome.completed]
    completed_failures = [outcome for outcome, check in completed if check.effective_verdict == "fail"]

    if independent_count < required:
        return EarlyStopDecision(
            action="continue",
            reason=f"requires {required} distinct verified passing families, have {independent_count}",
            verified_pass_families=verified,
            unverified_families=unverified,
        )
    if incomplete_blocking:
        return EarlyStopDecision(
            action="continue",
            reason=f"{len(incomplete_blocking)} blocking reviewer(s) still running",
            verified_pass_families=verified,
            unverified_families=unverified,
        )
    if completed_failures:
        return EarlyStopDecision(
            action="continue",
            reason=f"{len(completed_failures)} completed reviewer(s) reported failure",
            verified_pass_families=verified,
            unverified_families=unverified,
        )
    return EarlyStopDecision(
        action="approve",
        reason=f"{independent_count} distinct verified passing families satisfy the {required}-family floor",
        verified_pass_families=verified,
        unverified_families=unverified,
    )


def _verified_pass_families(completed: Sequence[CompletedCheck]) -> tuple[list[str], list[frozenset[str]]]:
    families: list[str] = []
    unions = []
    for outcome, check in completed:
        if check.effective_verdict != "pass" or not check.evidence_ok:
            continue
        union, reason = reviewer_family_union(
            task_family=outcome.family, observed_family=outcome.family,
            reviewer_families=outcome.reviewer_families or None,
        )
        if reason:
            continue
        unions.append(union)
        family = _normalized_family(outcome.family)
        if family not in families:
            families.append(family)
    return families, unions


def _unverified_families(completed: Sequence[CompletedCheck]) -> list[str]:
    families: list[str] = []
    for outcome, check in completed:
        family = _normalized_family(outcome.family)
        if not family or check.effective_verdict != "unverified":
            continue
        if family not in families:
            families.append(family)
    return families


def evaluate_review_convergence(
    *,
    risk_effective: RiskLevel,
    round_count: int,
    wave1_source_additions: Mapping[str, int] | None = None,
    current_source_additions: Mapping[str, int] | None = None,
    recent_rounds_high_files: Sequence[Sequence[str]] = (),
    repair_net_lines: int = 0,
    growth_multiplier: float = 2.5,
    test_path_patterns: Sequence[str] | None = None,
) -> ConvergenceDecision:
    """Halt open-ended review loops: tiered round caps plus non-test file-growth oscillation."""
    risk = RiskLevel(risk_effective)
    low_medium = risk in (RiskLevel.LOW, RiskLevel.MEDIUM)
    round_limit = _ROUND_LIMIT_LOW_MEDIUM if low_medium else _ROUND_LIMIT_HIGH_CRITICAL
    patterns = (
        list(test_path_patterns)
        if test_path_patterns is not None
        else list(_DEFAULT_TEST_PATH_PATTERNS)
    )

    wave1: dict[str, int] = {}
    for raw_path, count in (wave1_source_additions or {}).items():
        path = _normalize_repo_path(str(raw_path))
        if path:
            wave1[path] = wave1.get(path, 0) + int(count)
    current: dict[str, int] = {}
    for raw_path, count in (current_source_additions or {}).items():
        path = _normalize_repo_path(str(raw_path))
        if path:
            current[path] = current.get(path, 0) + int(count)
    recent = [
        {_normalize_repo_path(str(path)) for path in round_files if str(path).strip()}
        for round_files in recent_rounds_high_files
    ]

    oscillating_files: list[str] = []
    if len(recent) >= 2:
        last_two = recent[-2:]
        oscillating_files = sorted(
            path
            for path, wave1_add in wave1.items()
            if wave1_add > 0
            and current.get(path, 0) > wave1_add * growth_multiplier
            and not path_matches_any(path, patterns)
            and path in last_two[0]
            and path in last_two[1]
        )

    if round_count >= round_limit:
        trigger: Literal[
            "round_cap_low_medium", "round_cap_high_critical"
        ] = "round_cap_low_medium" if low_medium else "round_cap_high_critical"
        growth_note = (
            f"; oscillating non-test files: {', '.join(oscillating_files)}"
            if oscillating_files
            else ""
        )
        return ConvergenceDecision(
            should_halt=True,
            trigger=trigger,
            reason=(
                f"review round cap reached ({round_count}/{round_limit}) "
                f"for {risk.value} risk{growth_note}"
            ),
            round_count=round_count,
            round_limit=round_limit,
            oscillating_files=oscillating_files,
            recommended_options=list(_CONVERGENCE_OPTIONS),
        )
    if oscillating_files:
        return ConvergenceDecision(
            should_halt=True,
            trigger="file_growth_oscillation",
            reason=(
                "non-test source files exceeded "
                f"{growth_multiplier:g}x their Wave-1 additions across the last two rounds: "
                f"{', '.join(oscillating_files)}"
            ),
            round_count=round_count,
            round_limit=round_limit,
            oscillating_files=oscillating_files,
            recommended_options=list(_CONVERGENCE_OPTIONS),
        )
    decision = ConvergenceDecision(round_count=round_count, round_limit=round_limit)
    if repair_net_lines > _REPAIR_GROWTH_CHECKPOINT:
        decision.trigger = "simplify"
        decision.reason = (f"Repairs added {repair_net_lines} net lines. Delete, replace or merge redundant "
                           "code before adding more. Preserve required checks.")
    elif round_count >= (2 if low_medium else 3):
        decision.trigger = "checkpoint"
        decision.reason = "Focus on open findings and regressions. Fix only verified in-scope defects."
    return decision




def _normalize_repo_path(raw: str) -> str:
    text = str(raw).strip().replace("\\", "/")
    while text.startswith("./"):
        text = text[2:]
    return text.lstrip("/")


def _clean_unified_diff_path(raw: str, *, side: Literal["old", "new", "any"] = "any") -> str:
    token = raw.split("\t", 1)[0].strip()
    if len(token) >= 2 and token[0] == '"' and token[-1] == '"':
        token = token[1:-1]
    token = token.replace("\\", "/")
    if token == "/dev/null":
        return ""
    if side == "old":
        if token.startswith("a/"):
            token = token[2:]
    elif side == "new":
        if token.startswith("b/"):
            token = token[2:]
    elif token.startswith(("a/", "b/")):
        token = token[2:]
    while token.startswith("./"):
        token = token[2:]
    return token.lstrip("/")


def _parse_git_diff_header_paths(line: str, delta_files: Sequence[str]) -> tuple[str, str]:
    """Extract `(old_path, new_path)` from `diff --git ...` without breaking on spaces."""
    rest = line[len("diff --git ") :].strip()
    if not rest:
        return "", ""
    if rest.startswith('"'):
        parts: list[str] = []
        idx = 0
        while idx < len(rest) and len(parts) < 2:
            while idx < len(rest) and rest[idx].isspace():
                idx += 1
            if idx >= len(rest):
                break
            if rest[idx] == '"':
                end = idx + 1
                while end < len(rest):
                    if rest[end] == "\\" and end + 1 < len(rest):
                        end += 2
                        continue
                    if rest[end] == '"':
                        end += 1
                        break
                    end += 1
                parts.append(rest[idx:end])
                idx = end
            else:
                end = idx
                while end < len(rest) and not rest[end].isspace():
                    end += 1
                parts.append(rest[idx:end])
                idx = end
        if len(parts) == 2:
            return (
                _clean_unified_diff_path(parts[0], side="old"),
                _clean_unified_diff_path(parts[1], side="new"),
            )
    if rest.startswith("a/"):
        if len(rest) >= 5 and (len(rest) - 1) % 2 == 0:
            half = (len(rest) - 1) // 2
            if rest[half] == " " and rest[half + 1 : half + 3] == "b/" and rest[2:half] == rest[half + 3 :]:
                clean = _normalize_repo_path(rest[2:half])
                return clean, clean
        for candidate in delta_files:
            norm = _normalize_repo_path(candidate)
            suffix = f" b/{norm}"
            if norm and rest.endswith(suffix):
                old = _clean_unified_diff_path(rest[: -len(suffix)], side="old")
                return old or norm, norm
        split_at = rest.rfind(" b/")
        if split_at != -1:
            return (
                _clean_unified_diff_path(rest[:split_at], side="old"),
                _clean_unified_diff_path(rest[split_at + 1 :], side="new"),
            )
    tokens = rest.split()
    if len(tokens) >= 2:
        return (
            _clean_unified_diff_path(tokens[0], side="old"),
            _clean_unified_diff_path(tokens[-1], side="new"),
        )
    return "", ""


def _normalize_diff_for_ast_ratchet(diff_text: str, delta_files: Sequence[str]) -> str:
    """Normalize diff headers to canonical `--- a/<path>` / `+++ b/<path>` preserving spaces."""
    if not diff_text:
        return ""
    lines = diff_text.splitlines()
    out: list[str] = []
    saw_any_header = False
    pending_git: tuple[str, str] | None = None
    idx = 0
    while idx < len(lines):
        line = lines[idx]
        if line.startswith("diff --git "):
            if pending_git is not None:
                p_old, p_new = pending_git
                if p_old or p_new:
                    out.append(f"--- a/{p_old}" if p_old else "--- /dev/null")
                    out.append(f"+++ b/{p_new}" if p_new else "+++ /dev/null")
            saw_any_header = True
            pending_git = _parse_git_diff_header_paths(line, delta_files)
            idx += 1
            continue
        if line.startswith("--- ") and idx + 1 < len(lines) and lines[idx + 1].startswith("+++ "):
            next_line = lines[idx + 1]
            saw_any_header = True
            pending_git = None
            old_path = _clean_unified_diff_path(line[4:], side="old")
            new_path = _clean_unified_diff_path(next_line[4:], side="new")
            out.append(f"--- a/{old_path}" if old_path else "--- /dev/null")
            out.append(f"+++ b/{new_path}" if new_path else "+++ /dev/null")
            idx += 2
            continue
        if line.startswith(("@@ ", "Binary files ")) and pending_git is not None:
            p_old, p_new = pending_git
            if p_old or p_new:
                out.append(f"--- a/{p_old}" if p_old else "--- /dev/null")
                out.append(f"+++ b/{p_new}" if p_new else "+++ /dev/null")
            pending_git = None
        out.append(line)
        idx += 1
    if pending_git is not None:
        p_old, p_new = pending_git
        if p_old or p_new:
            out.append(f"--- a/{p_old}" if p_old else "--- /dev/null")
            out.append(f"+++ b/{p_new}" if p_new else "+++ /dev/null")
    if not saw_any_header and len(delta_files) == 1:
        single = _normalize_repo_path(str(delta_files[0]))
        if single:
            out.insert(0, f"+++ b/{single}")
            out.insert(0, f"--- a/{single}")
    return "\n".join(out)


def _is_sensitive_delta_path(path: str) -> bool:
    """Return True when a repo-relative path matches narrow auth/tx/schema/contract tokens."""
    return bool(_DELTA_SENSITIVE_RE.search(_normalize_repo_path(path)))


def _is_unified_diff_header_pair(
    old_line: str,
    new_line: str,
    *,
    delta_file_set: set[str],
    has_git_header: bool,
    in_hunk: bool,
) -> bool:
    """Identify a unified `--- ` / `+++ ` file header pair without hiding in-hunk code lines."""
    if not (old_line.startswith("--- ") and new_line.startswith("+++ ")):
        return False
    if in_hunk and has_git_header:
        return False
    old_raw = old_line[4:].split("\t", 1)[0].strip()
    new_raw = new_line[4:].split("\t", 1)[0].strip()
    if not old_raw or not new_raw:
        return False
    old_unquoted = old_raw[1:-1] if len(old_raw) >= 2 and old_raw[0] == '"' and old_raw[-1] == '"' else old_raw
    new_unquoted = new_raw[1:-1] if len(new_raw) >= 2 and new_raw[0] == '"' and new_raw[-1] == '"' else new_raw
    old_norm_raw = old_unquoted.replace("\\", "/")
    new_norm_raw = new_unquoted.replace("\\", "/")
    old_path = _clean_unified_diff_path(old_line[4:], side="old")
    new_path = _clean_unified_diff_path(new_line[4:], side="new")
    git_prefixed = (
        (old_norm_raw == "/dev/null" or old_norm_raw.startswith("a/"))
        and (new_norm_raw == "/dev/null" or new_norm_raw.startswith("b/"))
        and bool(old_path or new_path)
    )
    if delta_file_set:
        old_ok = old_norm_raw == "/dev/null" or old_path in delta_file_set
        new_ok = new_norm_raw == "/dev/null" or new_path in delta_file_set
        return old_ok and new_ok and (old_path in delta_file_set or new_path in delta_file_set)
    return git_prefixed


def _iter_delta_diff_content_lines(
    diff_text: str,
    delta_files: Sequence[str] = (),
) -> list[str]:
    """Extract added/removed diff content lines while skipping unified file header pairs."""
    if not diff_text:
        return []
    delta_file_set = {norm for raw in delta_files if (norm := _normalize_repo_path(raw))}
    lines = diff_text.splitlines()
    content_lines: list[str] = []
    has_git_header = False
    in_hunk = False
    idx = 0
    while idx < len(lines):
        line = lines[idx]
        if line.startswith("diff --git "):
            has_git_header = True
            in_hunk = False
            idx += 1
            continue
        if line.startswith("@@ "):
            in_hunk = True
            idx += 1
            continue
        if (
            idx + 1 < len(lines)
            and _is_unified_diff_header_pair(
                line,
                lines[idx + 1],
                delta_file_set=delta_file_set,
                has_git_header=has_git_header,
                in_hunk=in_hunk,
            )
            and (
                (has_git_header and not in_hunk)
                or (idx + 2 < len(lines) and lines[idx + 2].startswith("@@ "))
            )
        ):
            in_hunk = False
            idx += 2
            continue
        if line.startswith(("+", "-")):
            content_lines.append(line[1:])
        idx += 1
    return content_lines


def _is_sensitive_delta_diff_line(content: str) -> bool:
    """Return True when a changed diff content line touches sensitive auth/tx/schema/contract tokens."""
    return bool(_DELTA_SENSITIVE_RE.search(content))


def check_delta_rereview_eligibility(
    *,
    round_index: int,
    prev_spec_digest: str,
    cur_spec_digest: str,
    prev_files: Sequence[str],
    delta_files: Sequence[str],
    delta_loc: int,
    prev_findings_count: int,
    prev_was_full_unsharded: bool,
    delta_diff_text: str,
    prev_risk: RiskLevel,
    new_high_or_blocker_in_delta: bool = False,
    project_root: Path | None = None,
    prev_contract_spec_digest: str | None = None,
    cur_contract_spec_digest: str | None = None,
    protected_paths: Sequence[str] = (),
) -> DeltaRereviewDecision:
    """Decide whether a narrow delta re-review is safe, or a full cumulative review is required."""
    normalized_delta_files = [_normalize_repo_path(path) for path in delta_files]
    normalized_diff = _normalize_diff_for_ast_ratchet(delta_diff_text, normalized_delta_files)
    scan = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=normalized_diff,
        project_root=project_root,
        changed_files=normalized_delta_files,
    )
    # `matched_triggers` is authoritative even when the risk floor was already reached: a
    # MEDIUM-targeted A7 or an A8 masked by an earlier HIGH floor emits no raising event, yet it
    # must still block a narrow delta re-review.
    triggered = sorted(
        (
            set(scan.matched_triggers)
            | {event.trigger_id for event in scan.events}
        )
        & _HIGH_AST_TRIGGERS
    )

    problems: list[str] = []
    if round_index != 1:
        problems.append(f"round_index={round_index} (only round 1 delta is allowed)")
    spec_changed = prev_spec_digest != cur_spec_digest
    contract_spec_changed = False
    if prev_contract_spec_digest is not None or cur_contract_spec_digest is not None:
        eff_prev_spec = (
            prev_contract_spec_digest
            if prev_contract_spec_digest is not None
            else prev_spec_digest
        )
        eff_cur_spec = (
            cur_contract_spec_digest
            if cur_contract_spec_digest is not None
            else cur_spec_digest
        )
        contract_spec_changed = eff_prev_spec != eff_cur_spec
    if spec_changed or contract_spec_changed:
        problems.append("spec digest changed since the prior review")
    if not set(delta_files) <= set(prev_files):
        problems.append("delta touches files outside the previously reviewed set")

    if any(
        _is_build_or_dependency_path(p)
        or path_matches_any(p, list(protected_paths), basename_fallback=True)
        or Path(p).name.lower() in _DELTA_SENSITIVE_FILENAMES
        or _is_sensitive_delta_path(p)
        for p in normalized_delta_files
    ):
        problems.append("protected, dependency or shared contract change")
    if _DELTA_SENSITIVE_DIFF_META_RE.search(delta_diff_text) or any(
        _is_sensitive_delta_diff_line(content)
        for content in _iter_delta_diff_content_lines(delta_diff_text, normalized_delta_files)
    ):
        problems.append("new file, binary, permissions or transaction change")
    if delta_loc > _DELTA_MAX_LOC:
        problems.append(f"delta_loc={delta_loc} exceeds {_DELTA_MAX_LOC}")
    if prev_was_full_unsharded is not True:
        problems.append("prior review was not full and unsharded")
    if prev_findings_count > _DELTA_MAX_FINDINGS:
        problems.append(f"prev_findings_count={prev_findings_count} exceeds {_DELTA_MAX_FINDINGS}")
    if RiskLevel(prev_risk) == RiskLevel.CRITICAL:
        problems.append("prior effective risk was CRITICAL")
    if triggered:
        problems.append(f"delta AST ratchet emitted high/critical triggers: {', '.join(triggered)}")
    if new_high_or_blocker_in_delta:
        problems.append("a new high/blocker finding exists in the delta")

    eligible = not problems
    return DeltaRereviewDecision(
        eligible=eligible,
        session_mode="fresh_stateless" if eligible else "full_cumulative_review",
        escalation_reason="" if eligible else "; ".join(problems),
        require_different_family=bool(round_index >= 2 or new_high_or_blocker_in_delta),
        triggered_ast_signals=triggered,
    )


__all__ = [
    "ArenaReplayReceipt",
    "ConvergenceDecision",
    "DeltaRereviewDecision",
    "EarlyStopDecision",
    "ReviewDispatchPlan",
    "ReviewEvidenceCheck",
    "ReviewerOutcome",
    "ReviewSlot",
    "build_delta_rereview_pack",
    "check_delta_rereview_eligibility",
    "evaluate_early_stop",
    "evaluate_review_convergence",
    "evaluate_review_evidence",
    "extract_cited_criterion_ids",
    "extract_coverage_criterion_ids",
    "extract_failing_finding_criterion_ids",
    "plan_review_dispatch",
    "replay_arena_evidence",
    "resolve_expected_read_roots",
    "should_dispatch_blind_review",
]
