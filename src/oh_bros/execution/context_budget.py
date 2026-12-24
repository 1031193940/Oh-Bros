"""Context pressure and continuation policy, independent of execution and storage."""

import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Literal

from oh_bros.contracts import ContextBudgetConfig

HIGH_CONFIDENCE_SOURCES = frozenset({"reported_window", "per_step_total"})
PressureState = Literal["normal", "soft", "high", "critical", "unknown"]
EpochAction = Literal["none", "resume_delta", "resume_full", "fresh_epoch", "shadow_would_cut"]


def build_fresh_epoch_card(
    *, objective: str, remaining_goal: str, original_evidence_refs: Sequence[str],
    verified_evidence_refs: Sequence[str], recoverable_checkpoint: bool,
) -> str:
    """Only carry original references independently verified against the retained workspace."""
    if recoverable_checkpoint is not True:
        raise ValueError("unrecoverable_checkpoint")
    if isinstance(original_evidence_refs, str) or isinstance(verified_evidence_refs, str):
        raise ValueError("unbound_evidence")
    refs = tuple(original_evidence_refs)
    if not refs or refs != tuple(verified_evidence_refs) or not all(
        isinstance(item, str) and item.strip() for item in (objective, remaining_goal, *refs)
    ):
        raise ValueError("unbound_epoch_card")
    card = json.dumps({
        "objective": objective, "remaining_goal": remaining_goal, "original_evidence_refs": refs,
        "workspace": "Workspace contains uncommitted edits. Preserve them.",
    }, ensure_ascii=False, separators=(",", ":"))
    if len(card.encode("utf-8")) > 4096:
        raise ValueError("epoch_card_too_large")
    return card


def audit_fresh_epoch_cold_start(pre_uncached: int, post_uncached: int) -> dict[str, int]:
    """Measure cumulative U across the first turn. Never infer savings from a reset."""
    if type(pre_uncached) is not int or type(post_uncached) is not int or not 0 <= pre_uncached <= post_uncached:
        raise ValueError("invalid_uncached_counters")
    return {"pre_uncached": pre_uncached, "post_uncached": post_uncached,
            "delta_u": post_uncached - pre_uncached, "preset_n_savings": 0}


@dataclass(frozen=True)
class ContinuationPlan:
    session_action: Literal["resume", "fresh"]
    workspace_action: Literal["reuse_verified", "new_clean", "new_with_verified_patch"]
    prompt_mode: Literal["fresh_full", "resume_delta", "resume_full_brief", "fresh_epoch", "blind_review"]
    reason: str
    epoch_fuse_tripped: bool = False


@dataclass(frozen=True)
class ContextBudgetDecision:
    pressure_state: PressureState
    epoch_action: EpochAction
    reason: str
    usable_remaining: int | None
    allow_same_session_heal: bool
    allow_abort: bool
    prefer_fresh_epoch: bool
    requires_context_decision: bool


def evaluate_pressure_with_hysteresis(
    cfg: ContextBudgetConfig,
    *,
    previous_state: str = "unknown",
    peak_input_tokens: int | None,
    context_size: int | None,
    confidence: str,
    visible_history_bytes: int,
    reserved_output_tokens: int = 0,
) -> tuple[PressureState, int | None]:
    """Latch high pressure until recovery. Only a measured window can be critical."""
    if cfg.mode == "off":
        return "unknown", None

    if confidence in HIGH_CONFIDENCE_SOURCES:
        if peak_input_tokens is None or context_size is None or context_size <= 0:
            return "unknown", None
        remaining = context_size - peak_input_tokens - max(0, reserved_output_tokens)
        ratio = peak_input_tokens / context_size
        thresholds = cfg.pressure_ratio
        if ratio >= thresholds.critical:
            return "critical", remaining
        if ratio >= thresholds.high or (previous_state in ("high", "critical") and ratio >= thresholds.recovery):
            return "high", remaining
        if ratio >= thresholds.soft:
            return "soft", remaining
        return "normal", remaining

    if confidence == "proxy_bytes":
        history = cfg.proxy_history_bytes
        if visible_history_bytes >= history.high:
            return "high", None
        if visible_history_bytes >= history.soft:
            return ("high" if previous_state == "high" else "soft"), None
        return "normal", None

    return "unknown", None


def can_inner_heal_same_session(cfg: ContextBudgetConfig, pressure_state: str, confidence: str) -> bool:
    return not (
        cfg.mode == "enforce"
        and confidence in HIGH_CONFIDENCE_SOURCES
        and pressure_state in ("high", "critical")
    )


def fresh_epoch_exhausted(epoch_id: int, cfg: ContextBudgetConfig) -> bool:
    limit = cfg.worker.max_epochs_per_task
    return limit <= 0 or epoch_id >= limit


@dataclass
class ContextBudgetMachine:
    """Track pressure for one worker, advancing the epoch only on explicit reset."""

    cfg: ContextBudgetConfig
    state: PressureState = field(default="unknown", init=False)
    epoch_id: int = 0
    last_usable_remaining: int | None = field(default=None, init=False)

    def reset_for_fresh_epoch(self, *, next_epoch_id: int | None = None) -> None:
        self.state = "unknown"
        self.last_usable_remaining = None
        self.epoch_id = self.epoch_id + 1 if next_epoch_id is None else next_epoch_id

    def fuse_tripped(self) -> bool:
        return fresh_epoch_exhausted(self.epoch_id, self.cfg)

    def observe(
        self,
        *,
        peak_input_tokens: int | None,
        context_size: int | None,
        confidence: str,
        visible_history_bytes: int,
        is_read_only: bool,
        is_resume_delta: bool = False,
        is_resume_full: bool = False,
        reserved_output_tokens: int = 0,
    ) -> ContextBudgetDecision:
        self.state, self.last_usable_remaining = evaluate_pressure_with_hysteresis(
            self.cfg,
            previous_state=self.state,
            peak_input_tokens=peak_input_tokens,
            context_size=context_size,
            confidence=confidence,
            visible_history_bytes=visible_history_bytes,
            reserved_output_tokens=reserved_output_tokens,
        )
        elevated = self.state in ("high", "critical")
        measured = confidence in HIGH_CONFIDENCE_SOURCES
        enforce = self.cfg.mode == "enforce"
        allow_abort = enforce and measured and self.state == "critical"
        prefer_fresh = enforce and elevated and (is_read_only or measured)
        exhausted = self.fuse_tripped()

        action: EpochAction = "none"
        if self.cfg.mode == "shadow" and elevated:
            action = "shadow_would_cut"
        elif prefer_fresh and not exhausted and (is_read_only or self.cfg.worker.allow_write_fresh_reuse):
            action = "fresh_epoch"
        elif is_resume_delta:
            action = "resume_delta"
        elif is_resume_full:
            action = "resume_full"

        return ContextBudgetDecision(
            pressure_state=self.state,
            epoch_action=action,
            reason=f"context_pressure_{self.state}",
            usable_remaining=self.last_usable_remaining,
            allow_same_session_heal=can_inner_heal_same_session(self.cfg, self.state, confidence),
            allow_abort=allow_abort,
            prefer_fresh_epoch=prefer_fresh,
            requires_context_decision=(
                (allow_abort and not is_read_only) or (prefer_fresh and exhausted and is_read_only)
            ),
        )


def decide_continuation(
    cfg: ContextBudgetConfig,
    *,
    session_mode: str,
    is_read_only: bool,
    is_blind_review: bool,
    adapter_supports_resume: bool,
    resume_sid: str | None,
    delta_fits: bool,
    previous_pressure_state: str = "unknown",
    previous_confidence: str = "none",
    previous_epoch_id: int = 0,
    intent_changed: bool = False,
    intent_substantial: bool = True,
    worktree_exists: bool = False,
    allow_write_fresh_reuse: bool | None = None,
) -> ContinuationPlan:
    """Choose session, workspace and prompt independently, with intent taking priority."""
    write_reuse_fresh = cfg.worker.allow_write_fresh_reuse if allow_write_fresh_reuse is None else allow_write_fresh_reuse
    can_resume = session_mode == "resume" and bool((resume_sid or "").strip()) and adapter_supports_resume
    ws_resume: Literal["reuse_verified", "new_clean"] = (
        "reuse_verified" if not is_read_only and worktree_exists else "new_clean"
    )
    ws_fresh: Literal["reuse_verified", "new_clean"] = ws_resume if write_reuse_fresh else "new_clean"
    revised = intent_changed and intent_substantial
    if is_blind_review:
        return ContinuationPlan(
            "resume" if can_resume and not revised else "fresh",
            "new_clean",
            "blind_review",
            "blind_review_intent_changed" if revised else "blind_review",
        )
    if session_mode == "resume" and revised:
        return ContinuationPlan("fresh", ws_fresh, "fresh_epoch", "intent_revision_changed")

    if not can_resume:
        # A requested write resume can retain its verified worktree even without a session.
        if session_mode == "resume":
            return ContinuationPlan("fresh", ws_resume, "resume_full_brief", "resume_unavailable")
        return ContinuationPlan("fresh", "new_clean", "fresh_full", "fresh_start")

    prompt: Literal["resume_delta", "resume_full_brief"] = "resume_delta" if delta_fits else "resume_full_brief"
    if cfg.mode == "enforce" and previous_pressure_state in ("high", "critical"):
        measured = previous_confidence in HIGH_CONFIDENCE_SOURCES
        if (is_read_only and (measured or previous_confidence == "proxy_bytes")) or (
            not is_read_only and write_reuse_fresh and measured
        ):
            if fresh_epoch_exhausted(previous_epoch_id, cfg):
                return ContinuationPlan("resume", ws_resume, prompt, "epoch_fuse_exhausted", epoch_fuse_tripped=True)
            return ContinuationPlan("fresh", ws_fresh, "fresh_epoch", f"context_pressure_{previous_pressure_state}")
    return ContinuationPlan("resume", ws_resume, prompt, prompt)


def evaluate_host_pressure_band(cfg: ContextBudgetConfig, *, last_input_total: int) -> Literal["soft", "high"] | None:
    host = cfg.host
    if cfg.mode == "off" or host.compact_ceiling_tokens <= 0 or last_input_total <= 0:
        return None
    ratio = last_input_total / host.compact_ceiling_tokens
    if ratio >= host.high_ratio:
        return "high"
    if ratio >= host.soft_ratio:
        return "soft"
    return None
