"""4-tier stratified liveness watchdog distinguishing reasoning vs tool-execution phases.

Tiers:
- T0: Hard total wall-clock deadline (`total_deadline`)
- T1: Semantic stdout/protocol activity (`mark_event`, `mark_stdout_activity`)
- T2: Local work proof (`record_sample` CPU/IO/process/worktree deltas + deduplicated `mark_stderr`)
- T3: Remote TCP `ESTABLISHED` socket check (MODEL_WAIT only; strictly disabled in TOOL_WAIT)
"""

from __future__ import annotations

import math
import re
import time
from collections import deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from oh_bros.execution.liveness import ProcessLivenessSample

_SPINNER_RE = re.compile(r"[\u2800-\u28ff]+")
_STDERR_NORM_RE = re.compile(
    r"\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?\b"
    r"|\b\d{2}:\d{2}:\d{2}(?:\.\d+)?\b"
    r"|\b0x[0-9a-fA-F]+\b"
    r"|\b\d+(?:\.\d+)?\b"
)


def _now() -> float:
    return time.monotonic()


def _normalize_stderr_line(line: str) -> str:
    stripped = _SPINNER_RE.sub("", line)
    return " ".join(_STDERR_NORM_RE.sub("#", stripped).split())


@dataclass
class ActivityWatchdog:
    total_timeout_s: float
    tool_idle_timeout_s: float = 300.0
    reasoning_timeout_s: float = 420.0
    started_at: float = field(default_factory=_now)
    last_event_at: float = field(default_factory=_now)
    in_tool_call: bool = False
    tool_started_at: float | None = None
    active_call_ids: set[str] = field(default_factory=set)
    effort: str = field(default="high", kw_only=True)
    dead_tool_idle_s: float = field(default=90.0, kw_only=True)
    dead_reasoning_idle_s: float = field(default=120.0, kw_only=True)
    tool_active_ceiling_s: float = field(default=480.0, kw_only=True)
    buffered_active_ceiling_s: float = field(default=540.0, kw_only=True)
    remote_wait_ceiling_s: float | None = field(default=None, kw_only=True)
    suspect_window_s: float = field(default=10.0, kw_only=True)
    buffers_tool_start: bool = field(default=False, kw_only=True)
    spin_budget_s: float = field(default=90.0, kw_only=True)

    def __post_init__(self) -> None:
        self.last_t2_at: float = self.last_event_at
        self.verdict: str | None = None
        self.attribution: str | None = None
        self.state: str = "active"
        self.suspect_since: float | None = None
        self.spin_started_at: float | None = None
        self.last_tcp_established: bool | None = None
        self._last_sample: ProcessLivenessSample | None = None
        self._last_worktree_sig: tuple[int, int, int] | None = None
        self._last_cpu_delta_s: float = 0.0
        self._last_io_delta_bytes: int = 0
        self._stderr_seen: deque[str] = deque(maxlen=64)
        self._dup_stderr_bytes: int = 0
        self._t2_active_since_t1: bool = False
        self._triggered: bool = False
        self._terminal_reason: str = ""
        self._terminal_phase: str | None = None
        self._terminal_diag: dict[str, Any] | None = None

    @property
    def phase(self) -> str:
        if self._terminal_phase is not None:
            return self._terminal_phase
        return "tool_wait" if (self.in_tool_call and not self.buffers_tool_start) else "model_wait"

    def _effective_remote_wait_ceiling(self) -> float:
        if self.remote_wait_ceiling_s is not None:
            return float(self.remote_wait_ceiling_s)
        effort_key = (self.effort or "high").strip().lower()
        if effort_key in ("xhigh", "max"):
            return max(660.0, float(self.reasoning_timeout_s))
        if effort_key == "high":
            return max(540.0, float(self.reasoning_timeout_s))
        return max(360.0, float(self.reasoning_timeout_s))

    def sampling_cadence_s(self) -> float:
        """Return steady 10s sampling cadence, tightening to 5s past 75% warning or during SUSPECT."""
        if self.state == "suspect":
            return 5.0
        now = time.monotonic()
        elapsed = now - self.started_at
        if self.total_timeout_s > 0 and elapsed >= 0.75 * self.total_timeout_s:
            return 5.0
        silent_s = now - self.last_event_at
        if self.phase == "tool_wait":
            threshold = min(self.dead_tool_idle_s, self.tool_idle_timeout_s)
        elif self.last_tcp_established is False:
            threshold = min(self.dead_reasoning_idle_s, self.reasoning_timeout_s)
        else:
            threshold = self._effective_remote_wait_ceiling()
        if threshold > 0 and silent_s >= 0.75 * threshold:
            return 5.0
        return 10.0

    def mark_stdout_activity(self) -> None:
        """Register partial stdout bytes before a full JSONL newline delimiter arrives."""
        if self._triggered:
            return
        now = time.monotonic()
        # Windows `time.monotonic()` uses GetTickCount64 (~15.6ms resolution); advance by 1 ULP
        # when partial bytes arrive within the same tick so observers see monotonic progress.
        self.last_event_at = now if now > self.last_event_at else math.nextafter(self.last_event_at, math.inf)
        self.last_t2_at = max(self.last_t2_at, self.last_event_at)
        self._t2_active_since_t1 = False
        self.suspect_since = None
        self.spin_started_at = None
        self.state = "active"

    def mark_event(self, *, event_type: str = "other", call_id: str | None = None) -> None:
        if self._triggered:
            return
        now = time.monotonic()
        self.last_event_at = now
        self.last_t2_at = max(self.last_t2_at, now)
        self._t2_active_since_t1 = False
        self.suspect_since = None
        self.spin_started_at = None
        self.state = "active"
        if event_type == "tool_start":
            if call_id:
                self.active_call_ids.add(call_id)
            self.in_tool_call = True
            if self.tool_started_at is None or not self.active_call_ids:
                self.tool_started_at = now
        elif event_type in ("tool_end", "message", "final", "turn_end"):
            if event_type in ("final", "turn_end"):
                self.active_call_ids.clear()
            elif event_type == "tool_end":
                if call_id:
                    self.active_call_ids.discard(call_id)
                else:
                    self.active_call_ids.clear()
            # `message` clears stale anonymous `in_tool_call` (when `active_call_ids` is empty) while
            # preserving tracked concurrent tool calls (contract: `test_wave1b_execution_breaker_spec.py:370`).
            self.in_tool_call = bool(self.active_call_ids)
            if not self.in_tool_call:
                self.tool_started_at = None

    def mark_stderr(self, text: str) -> None:
        """Deduplicated stderr tap: only novel normalized non-empty lines advance T2 local work."""
        if self._triggered or not text:
            return
        now = time.monotonic()
        for raw_line in text.splitlines(keepends=True):
            normalized = _normalize_stderr_line(raw_line)
            if not normalized or normalized in self._stderr_seen:
                # Account for suppressed/duplicate stderr bytes so OS `tree_io_bytes` cannot bypass dedup.
                self._dup_stderr_bytes += len(raw_line.encode("utf-8", errors="ignore"))
                continue
            self._stderr_seen.append(normalized)
            self.last_t2_at = now
            self._t2_active_since_t1 = True
            self.suspect_since = None
            self.spin_started_at = None
            self.state = "active"

    def record_sample(self, sample: ProcessLivenessSample) -> None:
        """Ingest an OS process-tree/socket/worktree sample and update T2 + spin trackers."""
        if self._triggered:
            return
        now = time.monotonic()
        self.last_tcp_established = sample.tcp_established

        worktree_changed = False
        if sample.worktree_sig is not None:
            if self._last_worktree_sig is not None and sample.worktree_sig != self._last_worktree_sig:
                worktree_changed = True
            self._last_worktree_sig = sample.worktree_sig

        delta_tree_cpu_s = 0.0
        delta_root_cpu_s = 0.0
        delta_descendant_cpu_s = 0.0
        delta_tree_io_bytes = 0
        delta_total_processes = 0

        if sample.reliable:
            dup_bytes = self._dup_stderr_bytes
            self._dup_stderr_bytes = 0
            prev = self._last_sample
            if prev is not None:
                delta_tree_cpu_s = max(0.0, sample.tree_cpu_s - prev.tree_cpu_s)
                delta_root_cpu_s = max(0.0, sample.root_cpu_s - prev.root_cpu_s)
                prev_desc = max(0.0, prev.tree_cpu_s - prev.root_cpu_s)
                cur_desc = max(0.0, sample.tree_cpu_s - sample.root_cpu_s)
                delta_descendant_cpu_s = max(0.0, cur_desc - prev_desc)
                raw_io_delta = max(0, sample.tree_io_bytes - prev.tree_io_bytes)
                delta_tree_io_bytes = max(0, raw_io_delta - dup_bytes)
                delta_total_processes = max(0, sample.total_processes - prev.total_processes)
            self._last_sample = sample

        self._last_cpu_delta_s = delta_tree_cpu_s
        self._last_io_delta_bytes = delta_tree_io_bytes

        is_root_spin = (
            sample.reliable
            and self.in_tool_call
            and not self.buffers_tool_start
            and delta_root_cpu_s >= 0.25
            and delta_descendant_cpu_s < 0.05
            and delta_tree_io_bytes < 4096
            and delta_total_processes < 1
            and not worktree_changed
        )
        if is_root_spin:
            if self.spin_started_at is None:
                self.spin_started_at = now
        else:
            self.spin_started_at = None
            t2_progress = (
                delta_tree_cpu_s >= 0.25
                or delta_tree_io_bytes >= 65536
                or delta_total_processes >= 1
                or worktree_changed
            )
            if t2_progress:
                self.last_t2_at = now
                self._t2_active_since_t1 = True
                self.suspect_since = None
                self.state = "active"

    def _build_diagnostics(self, now: float) -> dict[str, Any]:
        return {
            "verdict": self.verdict,
            "attribution": self.attribution,
            "phase": self.phase,
            "state": self.state,
            "silent_s": round(max(0.0, now - self.last_event_at), 2),
            "tcp_established": self.last_tcp_established,
            "cpu_delta_s": round(self._last_cpu_delta_s, 4),
            "io_delta_bytes": int(self._last_io_delta_bytes),
            "cpu_active": self._last_cpu_delta_s >= 0.25,
        }

    def _trigger(self, now: float, verdict: str, attribution: str, reason: str) -> tuple[bool, str]:
        self.verdict = verdict
        self.attribution = attribution
        self.state = "stalled"
        self._terminal_phase = self.phase
        self._terminal_reason = reason
        self._terminal_diag = self._build_diagnostics(now)
        self._triggered = True
        return True, reason

    def _enter_or_fire_suspect(self, now: float, verdict: str, attribution: str) -> tuple[bool, str]:
        if self.suspect_window_s <= 0:
            return self._trigger(now, verdict, attribution, "idle_timeout")
        if self.suspect_since is None:
            self.suspect_since = now
            self.state = "suspect"
            return False, ""
        if now - self.suspect_since >= self.suspect_window_s:
            return self._trigger(now, verdict, attribution, "idle_timeout")
        self.state = "suspect"
        return False, ""

    def check(self) -> tuple[bool, str]:
        """Return `(timed_out, reason_code)` where reason is `timeout` or `idle_timeout`."""
        if self._triggered:
            return True, self._terminal_reason

        now = time.monotonic()
        if now - self.started_at >= self.total_timeout_s:
            return self._trigger(now, "total_deadline", "task_budget", "timeout")

        silent_s = now - self.last_event_at
        t2_silent_s = now - max(self.last_event_at, self.last_t2_at)

        if self.phase == "tool_wait":
            # T3 TCP is strictly disabled in TOOL_WAIT.
            if silent_s >= self.tool_active_ceiling_s:
                return self._trigger(now, "active_work_ceiling", "agent_tool", "idle_timeout")
            if self.spin_started_at is not None:
                if (now - self.spin_started_at) >= self.spin_budget_s:
                    return self._trigger(now, "tool_spin", "agent_behavior", "idle_timeout")
                # Root CPU is actively spinning; do not misclassify as zero-CPU `dead_tool_hang`.
                self.suspect_since = None
                self.state = "quiet" if (silent_s >= 15.0 and t2_silent_s >= 15.0) else "active"
                return False, ""
            dead_tool_s = min(self.dead_tool_idle_s, self.tool_idle_timeout_s)
            if silent_s >= dead_tool_s and t2_silent_s >= dead_tool_s:
                return self._enter_or_fire_suspect(now, "dead_tool_hang", "agent_tool")
            self.suspect_since = None
            self.state = "quiet" if (silent_s >= 15.0 and t2_silent_s >= 15.0) else "active"
            return False, ""

        # MODEL_WAIT (not in_tool_call or buffers_tool_start)
        dead_reasoning_s = min(self.dead_reasoning_idle_s, self.reasoning_timeout_s)
        remote_ceiling_s = self._effective_remote_wait_ceiling()
        t2_active = self._t2_active_since_t1 and t2_silent_s < dead_reasoning_s

        if t2_active:
            if silent_s >= self.buffered_active_ceiling_s:
                attr = "agent_tool" if self.in_tool_call else "agent_environment"
                return self._trigger(now, "active_work_ceiling", attr, "idle_timeout")
            self.suspect_since = None
            self.state = "active"
            return False, ""

        if self.last_tcp_established is False:
            if silent_s >= dead_reasoning_s and t2_silent_s >= dead_reasoning_s:
                return self._enter_or_fire_suspect(now, "dead_reasoning_hang", "agent_environment")
        elif silent_s >= remote_ceiling_s:
            return self._enter_or_fire_suspect(now, "model_wait_no_progress", "environment")

        self.suspect_since = None
        self.state = "quiet" if (silent_s >= 15.0 and t2_silent_s >= 15.0) else "active"
        return False, ""

    def diagnostics(self) -> dict[str, Any]:
        if self._terminal_diag is not None:
            return dict(self._terminal_diag)
        return self._build_diagnostics(time.monotonic())
