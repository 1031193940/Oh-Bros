"""Pure, transport-agnostic tool-call budget policy, repo probing, and stream tracking."""

from __future__ import annotations

import json
import logging
import os
import posixpath
import re
import subprocess
import threading
import time
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Literal

from oh_bros.adapters.base import NormalizedEvent
from oh_bros.contracts import (
    AccessMode, ContextBudgetConfig, TaskBrief, TaskRole, ToolBudgetObservation, normalize_task_profile,
)
from oh_bros.workspace.project_contract import ProjectContract

logger = logging.getLogger(__name__)
BudgetMode = Literal["disabled", "strict", "legacy", "shadow", "adaptive"]
BudgetPhase = Literal["running", "soft", "draining", "abort"]
FILE_INSPECTION_TOOLS = frozenset({"read", "grep", "glob"})
ROLE_TOOL_CALL_DEFAULTS: dict[str, int] = {
    "verify_review": 35, "verify_ui": 35, "explore": 45, "design": 45, "implement": 75,
}
_FALLBACK_ROLE_LIMIT = 75
_READ_BATCH_MAX = 5
_READ_STALE_S = 180.0
_MAX_INT = (1 << 63) - 1
_REPO_SCALE_CACHE: dict[tuple[str, str], tuple[str, int | None]] = {}
_REPO_SCALE_CACHE_LOCK = threading.Lock()


def _probe_repo_scale(project_root: Path, *, timeout_s: float, max_bytes: int) -> tuple[str, int | None]:
    timeout = min(float(timeout_s), 1.0)
    if timeout <= 0 or max_bytes <= 0:
        return "unknown", None
    try:
        done = subprocess.run(
            ["git", "-C", str(project_root), "ls-files", "-z", "--cached"],
            capture_output=True, timeout=timeout, check=False,
        )
    except (OSError, subprocess.TimeoutExpired, ValueError):
        return "unknown", None
    output = done.stdout or b""
    if done.returncode != 0 or len(output) > max_bytes:
        return "unknown", None
    count = output.count(b"\0")
    scale = "small" if count <= 1000 else "medium" if count <= 10000 else "large"
    return scale, count


def probe_repo_scale_cached(
    project_root: Path, *, base_commit: str | None = None, timeout_s: float = 1.0,
    max_bytes: int = 16 * 1024 * 1024,
) -> tuple[str, int | None]:
    """Return ``(scale, file_count)`` for a git worktree, with a bounded process-wide cache."""
    try:
        key = (str(project_root.resolve()), base_commit or "")
    except OSError:
        key = (str(project_root), base_commit or "")
    with _REPO_SCALE_CACHE_LOCK:
        if key in _REPO_SCALE_CACHE:
            return _REPO_SCALE_CACHE[key]
    result = _probe_repo_scale(project_root, timeout_s=timeout_s, max_bytes=max_bytes)
    with _REPO_SCALE_CACHE_LOCK:
        if key not in _REPO_SCALE_CACHE and len(_REPO_SCALE_CACHE) >= 128:
            _REPO_SCALE_CACHE.pop(next(iter(_REPO_SCALE_CACHE)))
        _REPO_SCALE_CACHE[key] = result
    return result


def _normalize_budget_path(value: object) -> str:
    text = str(value).strip().replace("\\", "/").lstrip("/")
    return "/".join(part for part in text.split("/") if part not in ("", "."))


_KIMI_PATH_KEYS = frozenset({"file_path", "filepath", "path", "target", "target_file", "target_path"})
_WINDOWS_DRIVE_RE = re.compile(r"^[A-Za-z]:/")


def _normalize_kimi_prompt_path(value: str) -> str:
    text = posixpath.normpath(value.strip().replace("\\", "/"))
    if text == ".":
        return ""
    if _WINDOWS_DRIVE_RE.match(text):
        return text.casefold()
    return text


def _extract_kimi_prompt_paths(raw: object) -> list[str]:
    paths: list[str] = []

    def walk(value: object) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                key_text = str(key).strip().lower()
                if key_text in _KIMI_PATH_KEYS and isinstance(item, str):
                    paths.append(item)
                elif key_text in ("arguments", "input") and isinstance(item, str):
                    try:
                        parsed = json.loads(item)
                    except (json.JSONDecodeError, ValueError, RecursionError):
                        continue
                    walk(parsed)
                else:
                    walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)

    walk(raw)
    return paths


def build_budget_target_paths(
    *, files: Iterable[str] | None = (), write_scope: Iterable[str] | None = (),
    review_paths: Iterable[str] | None = (), included_files: Iterable[str] | None = (),
    review_diff_files: Iterable[str] | None = None,
) -> tuple[str, ...]:
    """Union every host-visible path source into sorted POSIX relative targets."""
    paths: set[str] = set()
    for group in (files, write_scope, review_paths, included_files, review_diff_files):
        if group is None:
            continue
        paths.update(normalized for item in group if (normalized := _normalize_budget_path(item)))
    return tuple(sorted(paths))


def compute_context_gap(
    *, role: str, use_resume_delta: bool, has_context_pack: bool,
    context_pack_included_count: int, context_pack_truncated: bool, review_pack_truncated: bool,
) -> int:
    """Return 1 when a real pre-hydration coverage gap exists, else 0."""
    if use_resume_delta:
        return 0
    normalized_role = str(getattr(role, "value", role)).strip().lower()
    if normalized_role in ("explore", "design") and (
        not has_context_pack or context_pack_included_count == 0
    ):
        return 1
    if has_context_pack and context_pack_truncated:
        return 1
    return 1 if normalized_role == "verify_review" and review_pack_truncated else 0


@dataclass
class ToolBudgetContext:
    role: str
    access: str = AccessMode.READ_ONLY.value
    risk_effective: str = "medium"
    task_profile: str | None = None
    target_paths: tuple[str, ...] = ()
    has_context_pack: bool = False
    context_pack_included_count: int | None = None
    context_pack_truncated: bool = False
    review_pack_truncated: bool = False
    use_resume_delta: bool = False
    is_read_only: bool = True
    project_root: Path | None = None
    base_commit: str | None = None
    timeout_s: float = 900.0
    adapter_kind: str = ""
    prompt_char_len: int = 0
    kimi_prompt_file_path: str | None = None


@dataclass(frozen=True)
class ToolBudgetPlan:
    mode: BudgetMode
    source: str
    enabled: bool
    base_limit: int
    step_limit: int
    work_limit_quarters: int
    raw_limit: int
    effective_raw_limit: int
    strict_limit: int
    replay_limit_quarter_bytes: int
    soft_ratio: float = 0.75
    drain_window_s: float = 0.0
    complexity_score: int = 0
    repo_scale: str = "auto"
    context_coverage: str = "full"
    is_read_only: bool = True
    timeout_s: float = 900.0

    def render_prompt_guidance(
        self, *, used_work_quarters: int = 0, used_raw_calls: int = 0,
        remaining_wall_s: float | None = None, compact: bool = False,
    ) -> str:
        wall = f"{max(0.0, remaining_wall_s):.0f}s wall remaining" if remaining_wall_s is not None else "wall timeout still applies"
        if self.mode == "disabled":
            return f"Tool-call limit is disabled for this run; {wall}."
        if self.mode in ("strict", "legacy", "shadow"):
            limit, used = self.strict_limit, max(0, used_raw_calls)
            remaining = max(0, limit - used)
            if compact:
                return f"Budget: {remaining}/{limit} calls left; {wall}."
            return (
                f"Tool-call budget (hard limit): {limit} calls maximum; {used} used, {remaining} remaining. "
                f"Wrap up and emit the required final report before hitting the hard limit ({wall})."
            )
        total = self.step_limit
        used_units = max(0, used_work_quarters) / 4.0
        remaining_units = max(0.0, total - used_units)
        soft = int(self.soft_ratio * total)
        raw_remaining = max(0, self.raw_limit - max(0, used_raw_calls))
        replay = f"replay ceiling {self.replay_limit_quarter_bytes // 4} bytes"
        if compact:
            return f"Budget: {remaining_units:.1f}/{total} work units, {raw_remaining}/{self.raw_limit} calls, {replay}, {wall}."
        return (
            f"Execution budget: {total} work units (S={total}; 75% soft target = {soft} units, floor(0.75*S)); "
            f"{used_units:.1f} used, {remaining_units:.1f} remaining. Raw ceiling: {self.raw_limit} calls "
            f"(H={self.raw_limit}; {raw_remaining} remaining; {replay}; {wall}). Prefer parallel targeted "
            "`read`/`grep`/`glob` calls over dumping whole files. At the soft target, stop broad divergent "
            "scanning and shift to focused verification & wrap-up — never skip required checks. If required "
            "coverage cannot be completed safely, report `status: needs_decision` with concrete gaps."
        )


def _coerce_task_role(role: str) -> TaskRole | None:
    return TaskRole(role) if role in {item.value for item in TaskRole} else None


def _role_key(key: object) -> str:
    return str(getattr(key, "value", key)).strip().lower()


def _context_coverage(role: str, context: ToolBudgetContext | None) -> str:
    if context is None:
        return "full"
    if context.use_resume_delta:
        return "resume_delta"
    if context.has_context_pack and context.context_pack_truncated:
        return "truncated"
    if role == "verify_review" and context.review_pack_truncated:
        return "truncated"
    return "absent" if role in ("explore", "design") and not context.has_context_pack else "full"


def _effective_risk(brief: TaskBrief, context: ToolBudgetContext | None) -> str:
    if context is not None and context.risk_effective.strip():
        return context.risk_effective.strip().lower()
    return str(getattr(brief.risk, "value", brief.risk)).strip().lower()


def _make_plan(
    mode: BudgetMode, source: str, base: int, *, step: int = 0, work: int = 0, raw: int = 0,
    effective: int = 0, strict: int = 0, replay: int = 0, soft_ratio: float = 0.75,
    drain: float = 0.0, complexity: int = 0, repo: str = "auto", coverage: str = "full",
    read_only: bool = True, timeout_s: float = 900.0,
) -> ToolBudgetPlan:
    return ToolBudgetPlan(
        mode=mode, source=source, enabled=mode != "disabled", base_limit=base, step_limit=step,
        work_limit_quarters=work, raw_limit=raw, effective_raw_limit=effective, strict_limit=strict,
        replay_limit_quarter_bytes=replay, soft_ratio=soft_ratio, drain_window_s=drain,
        complexity_score=complexity, repo_scale=repo, context_coverage=coverage,
        is_read_only=read_only, timeout_s=timeout_s,
    )


def _scope_score(contract: ProjectContract, context: ToolBudgetContext | None) -> tuple[int, str]:
    configured = contract.tool_budget.repo_scale
    if configured == "small":
        return 0, "small"
    if configured == "large":
        return 2, "large"
    target_paths = tuple(p for p in (tuple(_normalize_budget_path(p) for p in context.target_paths) if context else ()) if p)
    top_level = {path.split("/", 1)[0] for path in target_paths if "/" in path}
    if len(target_paths) >= 16 or len(top_level) >= 4:
        score = 2
    elif 8 <= len(target_paths) <= 15:
        score = 1
    else:
        score = 0
    probe_scale = "auto"
    if context is not None and context.project_root is not None and score < 2:
        probe_scale, _count = probe_repo_scale_cached(context.project_root, base_commit=context.base_commit)
        if probe_scale == "large":
            score = max(score, 2)
        elif probe_scale == "medium":
            score = max(score, 1)
    return score, probe_scale


def resolve_tool_budget(
    brief: TaskBrief, *, environ: Mapping[str, str] | None = None,
    contract: ProjectContract | None = None, context: ToolBudgetContext | None = None,
) -> ToolBudgetPlan:
    """Resolve the five-tier budget precedence without ever treating zero as unset."""
    effective_contract = contract if contract is not None else ProjectContract()
    role = str(getattr(brief.role, "value", brief.role)).strip().lower()
    base = ROLE_TOOL_CALL_DEFAULTS.get(role, _FALLBACK_ROLE_LIMIT)
    repo_scale = effective_contract.tool_budget.repo_scale
    coverage = _context_coverage(role, context)
    read_only = context.is_read_only if context is not None else brief.access == AccessMode.READ_ONLY
    timeout_s = float(context.timeout_s) if context is not None else float(brief.timeout_s)
    common: dict[str, Any] = dict(repo=repo_scale, coverage=coverage, read_only=read_only, timeout_s=timeout_s)

    def disabled(source: str) -> ToolBudgetPlan:
        return _make_plan("disabled", source, base, **common)

    def strict(source: str, limit: int) -> ToolBudgetPlan:
        return _make_plan("strict", source, base, step=limit, raw=limit, effective=limit, strict=limit, **common)

    def adaptive(source: str, step: int, *, complexity: int = 0, shadow: bool = False) -> ToolBudgetPlan:
        prompt_bytes = max(0, context.prompt_char_len * 2) if context else 0
        return _make_plan(
            "shadow" if shadow else "adaptive", source, base, step=step, work=4 * step, raw=2 * step,
            effective=base if shadow else 2 * step, strict=base if shadow else 0,
            replay=4 * (step * 256 * 1024 + prompt_bytes), drain=0.0 if shadow else (20.0 if read_only else 10.0),
            complexity=complexity, **common,
        )

    def configured(source: str, limit: int) -> ToolBudgetPlan:
        if limit == 0:
            return disabled(source)
        return adaptive(source, limit) if brief.tool_budget_mode == "adaptive" else strict(source, limit)

    mode = effective_contract.tool_budget.mode
    if brief.tool_budget_mode == "disabled" or brief.max_tool_calls == 0:
        return disabled("brief")
    if brief.tool_budget_mode == "strict":
        return strict("brief", brief.max_tool_calls if brief.max_tool_calls and brief.max_tool_calls > 0 else base)
    if brief.max_tool_calls is not None:
        if brief.max_tool_calls > 0:
            if mode == "adaptive":
                return adaptive("brief_adaptive", brief.max_tool_calls)
            return strict("brief", brief.max_tool_calls)
        logger.warning("Ignoring negative TaskBrief.max_tool_calls=%r", brief.max_tool_calls)
    env = os.environ if environ is None else environ
    raw_env = str(env.get("OH_BROS_MAX_TOOL_CALLS", "")).strip()
    if raw_env:
        try:
            env_limit = int(raw_env)
        except ValueError:
            env_limit = -1
        if env_limit < 0:
            logger.warning("Ignoring invalid OH_BROS_MAX_TOOL_CALLS=%r; expected a non-negative integer", raw_env)
        else:
            return configured("env", env_limit)

    by_role = effective_contract.tool_budget.by_role
    role_enum = _coerce_task_role(role)
    role_limit = by_role.get(role_enum) if role_enum is not None else None
    if role_limit is None:
        role_limit = next((value for key, value in by_role.items() if _role_key(key) == role), None)
    if role_limit is not None:
        return configured("contract_by_role", role_limit)

    global_limit = effective_contract.tool_budget.max_tool_calls
    if global_limit is not None:
        return configured("contract_global", global_limit)

    if mode == "legacy" and brief.tool_budget_mode != "adaptive":
        return _make_plan("legacy", "contract_mode", base, step=base, raw=base, effective=base, strict=base, **common)

    scope_score, resolved_scale = _scope_score(effective_contract, context)
    profile = normalize_task_profile(brief.task_profile)
    profile_score = 1 if profile in {"investigation", "refactor", "perf"} else 0
    risk_score = 1 if _effective_risk(brief, context) in {"high", "critical"} else 0
    context_gap = 0
    if context is not None:
        included = context.context_pack_included_count
        if included is None:
            included = 1 if context.has_context_pack else 0
        context_gap = compute_context_gap(
            role=role, use_resume_delta=context.use_resume_delta, has_context_pack=context.has_context_pack,
            context_pack_included_count=included, context_pack_truncated=context.context_pack_truncated,
            review_pack_truncated=context.review_pack_truncated,
        )
    complexity = min(4, scope_score + profile_score + risk_score + context_gap)
    step = (base * (4 + complexity) + 3) // 4
    common["repo"] = resolved_scale
    return adaptive("role_adaptive", step, complexity=complexity, shadow=mode == "shadow" and brief.tool_budget_mode is None)


@dataclass(frozen=True)
class ToolBudgetDecision:
    phase: BudgetPhase
    should_abort: bool
    reason: str | None = None
    entered_soft: bool = False
    entered_draining: bool = False


@dataclass
class ExecutionBudget:
    """One read-only attempt, shared across transport changes and retries."""

    MIN_WRAPUP_S = 1.0
    timeout_s: float
    new_token_limit: int | None = None
    new_tokens: int = 0
    wrapup_claimed: bool = False

    def evaluate(self, *, elapsed_s: float, tool_budget: ToolBudgetDecision | None = None) -> str | None:
        if elapsed_s >= self.timeout_s:
            return "hard_timeout"
        if elapsed_s >= 0.88 * self.timeout_s:
            return "soft_wall_timeout"
        if self.new_token_limit is not None and self.new_tokens >= self.new_token_limit:
            return "new_token_limit"
        return tool_budget.reason if tool_budget and tool_budget.should_abort else None

    def claim_wrapup(self, *, remaining_s: float, lease_valid: bool) -> bool:
        if self.wrapup_claimed or not lease_valid or not remaining_s >= self.MIN_WRAPUP_S:
            return False
        self.wrapup_claimed = True
        return True


def _add_saturated(current: int, delta: int) -> int:
    return current if delta <= 0 else min(_MAX_INT, current + delta)


def evaluate_context_pressure(
    cfg: ContextBudgetConfig, *, peak_input_tokens: int | None, context_size: int | None,
    confidence: str, visible_history_bytes: int, is_resume_delta: bool = False, is_resume_full: bool = False,
) -> tuple[str, str]:
    """Classify context evidence without changing the execution budget."""
    if cfg.mode == "off":
        return "unknown", "none"

    state = "unknown"
    if (confidence in ("reported_window", "per_step_total") and peak_input_tokens is not None
            and context_size is not None and context_size > 0):
        ratio = peak_input_tokens / context_size
        if ratio >= cfg.pressure_ratio.critical:
            state = "critical"
        elif ratio >= cfg.pressure_ratio.high:
            state = "high"
        elif ratio >= cfg.pressure_ratio.soft:
            state = "soft"
        else:
            state = "normal"
    elif confidence == "proxy_bytes":
        if visible_history_bytes >= cfg.proxy_history_bytes.high:
            state = "high"
        elif visible_history_bytes >= cfg.proxy_history_bytes.soft:
            state = "soft"
        else:
            state = "normal"

    if cfg.mode == "shadow" and state in ("high", "critical"):
        return state, "shadow_would_cut"
    if is_resume_delta:
        return state, "resume_delta"
    return state, "resume_full" if is_resume_full else "none"


@dataclass(frozen=True)
class ToolBudgetSimStep:
    result_bytes: int = 0
    quarters: int = 4
    kimi_prompt_read: bool = False


@dataclass(frozen=True)
class ToolBudgetSimState:
    """Replay history excludes tool arguments, unlike the visible context counter."""

    history_bytes: int = 0
    raw_calls: int = 0
    work_quarters: int = 0
    extra_replay_quarter_bytes: int = 0
    kimi_prompt_read_exempted: bool = False

    def start(self, plan: ToolBudgetPlan, quarters: int, *, kimi_prompt_read: bool = False) -> ToolBudgetSimState:
        if kimi_prompt_read and not self.kimi_prompt_read_exempted:
            return replace(self, kimi_prompt_read_exempted=True)
        calls = _add_saturated(self.raw_calls, 1)
        replay = quarters * self.history_bytes if calls > plan.base_limit else 0
        return ToolBudgetSimState(
            self.history_bytes, calls, _add_saturated(self.work_quarters, quarters),
            _add_saturated(self.extra_replay_quarter_bytes, replay), self.kimi_prompt_read_exempted,
        )

    def append(self, size: int) -> ToolBudgetSimState:
        return replace(self, history_bytes=_add_saturated(self.history_bytes, size))

    def limits(self, plan: ToolBudgetPlan) -> tuple[str | None, str | None]:
        """Return the enforced boundary and the shadow-only warning at this instant."""
        if not plan.enabled or plan.mode == "disabled":
            return None, None
        strict = "strict_raw_limit" if self.raw_calls >= plan.strict_limit else None
        if plan.mode in ("strict", "legacy"):
            return strict, None
        adaptive = None
        if self.raw_calls >= plan.raw_limit:
            adaptive = "adaptive_raw_limit"
        elif 0 < plan.replay_limit_quarter_bytes <= self.extra_replay_quarter_bytes:
            adaptive = "adaptive_replay_limit"
        elif 0 < plan.work_limit_quarters <= self.work_quarters:
            adaptive = "adaptive_work_limit"
        return (strict, adaptive) if plan.mode == "shadow" else (adaptive, None)


@dataclass(frozen=True)
class ToolBudgetSimResult:
    state: ToolBudgetSimState
    reason: str | None = None
    blocked_step: int | None = None
    shadow_would_abort_at: str | None = None

    @property
    def feasible(self) -> bool:
        return self.reason is None


def simulate_tool_budget_sequence(
    plan: ToolBudgetPlan, *, prompt_text: str, steps: Sequence[ToolBudgetSimStep], adapter_kind: str = "",
) -> ToolBudgetSimResult:
    """Stop at the first start that would drain or abort, before receiving its result."""
    state = ToolBudgetSimState(history_bytes=len(prompt_text.encode("utf-8")))
    armed = "kimi" in adapter_kind.lower() and len(prompt_text) > 12_000
    warning = None
    for index, step in enumerate(steps, 1):
        if step.quarters <= 0 or step.result_bytes < 0:
            raise ValueError("invalid tool budget simulation step")
        state = state.start(plan, step.quarters, kimi_prompt_read=armed and step.kimi_prompt_read)
        reason, shadow = state.limits(plan)
        warning = warning or shadow
        if reason:
            return ToolBudgetSimResult(state, reason, index, warning)
        state = state.append(step.result_bytes)
    return ToolBudgetSimResult(state, shadow_would_abort_at=warning)


class ToolBudgetTracker:
    """Thread-safe live/replay tracker for one worker turn."""
    def __init__(
        self, plan: ToolBudgetPlan, abort_event: threading.Event | None = None, role: str = "",
        deny_all_tools: bool = False,
    ) -> None:
        self.plan = plan
        self.execution_budget: ExecutionBudget | None = None
        self.role = role
        self.abort_event = abort_event if abort_event is not None else threading.Event()
        self.deny_all_tools = bool(deny_all_tools)
        self._lock = threading.Lock()
        self._state = ToolBudgetSimState()
        self.visible_history_bytes = self.tool_output_bytes = self.largest_tool_result_bytes = 0
        self.seen_call_ids: set[str] = set()
        self.active_read_calls: dict[str, float] = {}
        self.active_batch_read_count = 0
        self.phase: BudgetPhase = "running"
        self.soft_reached = self.live_aborted = False
        self.draining_started_at: float | None = None
        self.abort_reason: str | None = None
        self.shadow_would_abort_at: str | None = None
        self.discarded_round_calls = self.wrapup_tool_calls = self.prompt_char_len = 0
        self.wrapup_attempted = self.wrapup_completed = self._kimi_prompt_armed = False
        self.wrapup_failure_reason: str | None = None
        self.adapter_kind = ""
        self._kimi_prompt_file: str | None = None

    @property
    def raw_calls(self) -> int:
        return self._state.raw_calls

    @property
    def work_quarters(self) -> int:
        return self._state.work_quarters

    @property
    def extra_replay_quarter_bytes(self) -> int:
        return self._state.extra_replay_quarter_bytes

    @property
    def kimi_prompt_read_exempted(self) -> bool:
        return self._state.kimi_prompt_read_exempted

    def seed_initial_prompt(
        self, prompt_text: str, *, adapter_kind: str = "", kimi_prompt_file: str | None = None,
    ) -> None:
        with self._lock:
            self.prompt_char_len = len(prompt_text)
            self.adapter_kind = adapter_kind
            self.visible_history_bytes = len(prompt_text.encode("utf-8", errors="ignore"))
            self._state = replace(self._state, history_bytes=self.visible_history_bytes)
            self._kimi_prompt_file = kimi_prompt_file
            self._kimi_prompt_armed = "kimi" in adapter_kind.lower() and len(prompt_text) > 12_000

    def context_byte_counters(self) -> tuple[int, int, int]:
        with self._lock:
            return self.visible_history_bytes, self.tool_output_bytes, self.largest_tool_result_bytes

    def _add_history_locked(self, text: str | None, *, tool_result: bool = False) -> None:
        if text:
            size = len(text.encode("utf-8", errors="ignore"))
            self.visible_history_bytes = _add_saturated(self.visible_history_bytes, size)
            # Replay has always charged only the prompt, tool results and assistant text.
            self._state = self._state.append(size)
            if tool_result:
                self.tool_output_bytes = _add_saturated(self.tool_output_bytes, size)
                self.largest_tool_result_bytes = max(self.largest_tool_result_bytes, size)

    def _evict_stale_reads_locked(self, now: float) -> None:
        for call_id in [key for key, started in self.active_read_calls.items() if now - started > _READ_STALE_S]:
            self.active_read_calls.pop(call_id, None)
        if not self.active_read_calls:
            self.active_batch_read_count = 0

    def _charge_locked(self, quarters: int) -> None:
        self._state = self._state.start(self.plan, quarters)

    def _is_kimi_prompt_read_locked(self, event: NormalizedEvent, tool_name: str) -> bool:
        if not self._kimi_prompt_armed or self.kimi_prompt_read_exempted or tool_name != "read":
            return False
        target = (
            _normalize_kimi_prompt_path(self._kimi_prompt_file)
            if self._kimi_prompt_file
            else ""
        )
        for candidate in _extract_kimi_prompt_paths(event.raw):
            normalized = _normalize_kimi_prompt_path(candidate)
            if not normalized:
                continue
            if target:
                if normalized == target:
                    return True
            elif normalized == "prompt_in/task_prompt.md" or normalized.endswith(
                "/prompt_in/task_prompt.md"
            ):
                return True
        return False

    def _abort_locked(self, reason: str) -> None:
        if self.phase == "abort" or (not self.plan.enabled and not self.deny_all_tools and not self.execution_budget):
            return
        if reason in ("soft_wall_timeout", "new_token_limit"):
            self.soft_reached = True
        self.phase = "abort"
        self.live_aborted = True
        self.abort_reason = reason
        self.abort_event.set()

    def _evaluate_locked(
        self, now: float, *, elapsed_s: float = 0.0, remaining_wall_s: float | None = None,
    ) -> ToolBudgetDecision:
        if self.phase == "abort":
            return ToolBudgetDecision(phase="abort", should_abort=True, reason=self.abort_reason)
        limit, shadow = self._state.limits(self.plan)
        self.shadow_would_abort_at = self.shadow_would_abort_at or shadow
        if limit in ("strict_raw_limit", "adaptive_raw_limit"):
            self._abort_locked(limit)
            return ToolBudgetDecision(phase="abort", should_abort=True, reason=self.abort_reason)
        if not self.plan.enabled or self.plan.mode != "adaptive":
            return ToolBudgetDecision(phase="running", should_abort=False)
        replay_limit = self.plan.replay_limit_quarter_bytes
        work_limit = self.plan.work_limit_quarters
        ratio = self.plan.soft_ratio
        entered_soft = self.phase == "running" and (
            (replay_limit > 0 and self.extra_replay_quarter_bytes >= ratio * replay_limit)
            or (work_limit > 0 and self.work_quarters >= int(ratio * work_limit))
            or (self.plan.timeout_s > 0 and elapsed_s >= ratio * self.plan.timeout_s)
        )
        if entered_soft:
            self.phase, self.soft_reached = "soft", True
        if limit and self.phase != "draining":
            self.phase, self.draining_started_at = "draining", now
            return ToolBudgetDecision(phase="draining", should_abort=False, entered_soft=entered_soft, entered_draining=True)
        if self.phase == "draining" and self.draining_started_at is not None:
            window = self.plan.drain_window_s
            if remaining_wall_s is not None:
                window = min(window, max(0.0, remaining_wall_s))
            if now - self.draining_started_at >= window:
                self._abort_locked("adaptive_replay_limit" if limit == "adaptive_replay_limit" else "drain_deadline")
                return ToolBudgetDecision(phase="abort", should_abort=True, reason=self.abort_reason)
        return ToolBudgetDecision(phase=self.phase, should_abort=False, entered_soft=entered_soft)

    def observe_frame(
        self, events: Sequence[NormalizedEvent], *, adapter_kind: str = "",
        buffers_tool_start: bool = False, now: float | None = None,
    ) -> ToolBudgetDecision:
        with self._lock:
            moment = time.monotonic() if now is None else now
            if "kimi" in adapter_kind.lower() and self.prompt_char_len > 12_000:
                self._kimi_prompt_armed = True
            was_draining, saw_tool_start = self.phase == "draining", False
            frame_open, frame_count = False, 0
            last_call_frame = None
            for event in events:
                kind = str(event.kind or "").strip().lower()
                call_id = str(event.call_id).strip() if event.call_id else ""
                if self.deny_all_tools and kind in ("tool_start", "tool_end"):
                    # A dropped start frame must not let a wrap-up tool escape the fence.
                    if not call_id or call_id not in self.seen_call_ids:
                        self.wrapup_tool_calls += 1
                        if call_id:
                            self.seen_call_ids.add(call_id)
                    self._abort_locked("wrapup_tool_violation")
                    continue
                if kind == "tool_start":
                    name = str(event.tool_name or "").strip().lower()
                    if call_id and call_id in self.seen_call_ids:
                        continue
                    # Most adapters expose calls only in raw. Claude shares one frame across tool blocks.
                    call_text = event.text
                    if not call_text and event.raw and event.raw is not last_call_frame:
                        last_call_frame = event.raw
                        try:
                            call_text = json.dumps(event.raw, ensure_ascii=False, separators=(",", ":"))
                        except (TypeError, ValueError, RecursionError):
                            pass
                    if call_text:
                        self.visible_history_bytes = _add_saturated(
                            self.visible_history_bytes, len(call_text.encode("utf-8", errors="ignore"))
                        )
                    saw_tool_start = True
                    if self._is_kimi_prompt_read_locked(event, name):
                        self._state = self._state.start(self.plan, 4, kimi_prompt_read=True)
                        if call_id:
                            self.seen_call_ids.add(call_id)
                        continue
                    if name in FILE_INSPECTION_TOOLS:
                        if buffers_tool_start:
                            if not frame_open:
                                self._charge_locked(4)
                                frame_open, frame_count = True, 1
                            elif frame_count < _READ_BATCH_MAX:
                                self._charge_locked(1)
                                frame_count += 1
                            else:
                                self._charge_locked(4)
                                frame_count = 1
                            if call_id:
                                self.seen_call_ids.add(call_id)
                            continue
                        self._evict_stale_reads_locked(moment)
                        if call_id:
                            if self.active_read_calls and self.active_batch_read_count < _READ_BATCH_MAX:
                                self._charge_locked(1)
                                self.active_batch_read_count += 1
                            else:
                                self._charge_locked(4)
                                self.active_batch_read_count = 1
                            self.active_read_calls[call_id] = moment
                            self.seen_call_ids.add(call_id)
                        else:
                            if not frame_open:
                                self._charge_locked(4)
                                frame_open, frame_count = True, 1
                            elif frame_count < _READ_BATCH_MAX:
                                self._charge_locked(1)
                                frame_count += 1
                            else:
                                self._charge_locked(4)
                                frame_count = 1
                            self.active_read_calls.clear()
                            self.active_batch_read_count = 0
                        continue
                    if call_id:
                        self.seen_call_ids.add(call_id)
                    self._charge_locked(4)
                    frame_open, frame_count = False, 0
                    self.active_read_calls.clear()
                    self.active_batch_read_count = 0
                elif kind == "tool_end":
                    frame_open, frame_count = False, 0
                    self._add_history_locked(event.text, tool_result=True)
                    if call_id:
                        self.active_read_calls.pop(call_id, None)
                        if not self.active_read_calls:
                            self.active_batch_read_count = 0
                elif kind in ("message", "thinking_delta", "final", "turn_end"):
                    frame_open, frame_count = False, 0
                    if kind in ("message", "final"):
                        self._add_history_locked(event.text)
                    self.active_read_calls.clear()
                    self.active_batch_read_count = 0
            if was_draining and saw_tool_start:
                self._abort_locked("tool_started_while_draining")
            return self._evaluate_locked(moment)

    def evaluate(
        self, *, now: float | None = None, elapsed_s: float = 0.0, remaining_wall_s: float | None = None,
    ) -> ToolBudgetDecision:
        with self._lock:
            decision = self._evaluate_locked(
                time.monotonic() if now is None else now, elapsed_s=elapsed_s, remaining_wall_s=remaining_wall_s
            )
            if self.execution_budget and self.plan.is_read_only:
                if remaining_wall_s is not None:
                    elapsed_s = max(elapsed_s, self.execution_budget.timeout_s - remaining_wall_s)
                reason = self.execution_budget.evaluate(elapsed_s=elapsed_s, tool_budget=decision)
                if reason:
                    self._abort_locked(reason)
                    return ToolBudgetDecision(phase="abort", should_abort=True, reason=reason)
            return decision

    def is_draining(self) -> bool:
        with self._lock:
            return self.phase == "draining"

    def has_remaining_capacity(self) -> bool:
        with self._lock:
            if self.deny_all_tools or self.phase in ("abort", "draining") or self.live_aborted:
                return False
            if not self.plan.enabled:
                return True
            if self.plan.mode == "adaptive":
                return self.raw_calls < self.plan.raw_limit and self.work_quarters < self.plan.work_limit_quarters
            return self.raw_calls < self.plan.strict_limit

    def remaining_work_units(self) -> float:
        with self._lock:
            if not self.plan.enabled:
                return float("inf")
            if self.plan.mode in ("strict", "legacy", "shadow"):
                return float(max(0, self.plan.strict_limit - self.raw_calls))
            return max(0.0, (self.plan.work_limit_quarters - self.work_quarters) / 4.0)

    def should_deny_new_permission(self) -> bool:
        with self._lock:
            if self.deny_all_tools:
                return True
            return self.phase in ("draining", "abort")

    def begin_round(self) -> None:
        """Start a new spawn round while preserving all cumulative budget counters."""
        with self._lock:
            self.seen_call_ids.clear()
            self.active_read_calls.clear()
            self.active_batch_read_count = 0
            self.wrapup_failure_reason = None

    def mark_live_abort(self, reason: str) -> None:
        with self._lock:
            self._abort_locked(reason)

    def reset_for_clean_fallback(self) -> None:
        with self._lock:
            self.discarded_round_calls += self.raw_calls
            self.__dict__.update({
                "_state": ToolBudgetSimState(), "visible_history_bytes": 0, "tool_output_bytes": 0, "largest_tool_result_bytes": 0,
                "active_batch_read_count": 0, "phase": "running", "soft_reached": False, "draining_started_at": None,
                "live_aborted": False, "abort_reason": None, "shadow_would_abort_at": None,
                "wrapup_attempted": False, "wrapup_completed": False, "wrapup_tool_calls": 0,
                "wrapup_failure_reason": None,
                "prompt_char_len": 0, "adapter_kind": "", "_kimi_prompt_armed": False, "_kimi_prompt_file": None,
            })
            self.seen_call_ids.clear()
            self.active_read_calls.clear()
            self.abort_event.clear()

    def format_abort_detail(self, role: str) -> str:
        with self._lock:
            ceiling = self.plan.effective_raw_limit or self.plan.strict_limit or self.plan.raw_limit
            return (
                f"tool_call_budget_exceeded: role={role or self.role or 'worker'} mode={self.plan.mode} "
                f"reason={self.abort_reason or 'unknown'} raw_calls={self.raw_calls}/{ceiling} "
                f"work_quarters={self.work_quarters}/{self.plan.work_limit_quarters}"
            )

    def format_digest_tag(self) -> str:
        with self._lock:
            if not self.plan.enabled:
                return ""
            if self.plan.mode == "adaptive":
                return (
                    f"budget=work:{self.work_quarters / 4:.1f}/{self.plan.step_limit} raw:{self.raw_calls}/{self.plan.raw_limit}"
                )
            return f"budget=strict:{self.raw_calls}/{self.plan.strict_limit}"

    def to_observation(
        self, *, enforcement: str = "live", requires_budget_decision: bool = False,
    ) -> ToolBudgetObservation:
        with self._lock:
            return ToolBudgetObservation(
                mode=self.plan.mode, source=self.plan.source, base_limit=self.plan.base_limit,
                step_limit=self.plan.step_limit, raw_limit=self.plan.raw_limit, raw_calls=self.raw_calls,
                work_quarters=self.work_quarters, complexity_score=self.plan.complexity_score,
                replay_bytes_used=self.extra_replay_quarter_bytes // 4,
                replay_bytes_limit=self.plan.replay_limit_quarter_bytes // 4,
                repo_scale=self.plan.repo_scale, context_coverage=self.plan.context_coverage, enforcement=enforcement,
                soft_reached=self.soft_reached, live_aborted=self.live_aborted, abort_reason=self.abort_reason,
                shadow_would_abort_at=self.shadow_would_abort_at, discarded_round_calls=self.discarded_round_calls,
                wrapup_attempted=self.wrapup_attempted, wrapup_completed=self.wrapup_completed,
                wrapup_tool_calls=self.wrapup_tool_calls, wrapup_failure_reason=self.wrapup_failure_reason,
                requires_budget_decision=requires_budget_decision,
            )
