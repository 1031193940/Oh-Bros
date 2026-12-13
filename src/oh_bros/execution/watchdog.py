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
    buffered_active_ceiling_s: float | None = field(default=None, kw_only=True)
    remote_wait_ceiling_s: float | None = field(default=None, kw_only=True)
    suspect_window_s: float = field(default=10.0, kw_only=True)
    buffers_tool_start: bool = field(default=False, kw_only=True)
    spin_budget_s: float = field(default=90.0, kw_only=True)
    sandbox_hang_s: float = field(default=180.0, kw_only=True)

    def __post_init__(self) -> None:
        self.last_t2_at: float = self.last_event_at
        self._last_progress_at: float = self.last_event_at
        self.verdict: str | None = None
        self.attribution: str | None = None
        self.state: str = "active"
        self.suspect_since: float | None = None
        self.spin_started_at: float | None = None
        self.last_tcp_established: bool | None = None
        self._last_sample: ProcessLivenessSample | None = None
        self._last_valid_root_baseline: tuple[str, float, float] | None = None
        self._last_worktree_sig: tuple[int, int, int] | None = None
        self._last_cpu_delta_s: float = 0.0
        self._last_io_delta_bytes: int = 0
        self._last_counters_complete: bool = True
        self._last_pids_complete: bool = True
        self._last_root_stats_ok: bool = True
        self._last_other_io_delta_bytes: int = 0
        self._last_escaped_processes: int = 0
        self._stderr_seen: deque[str] = deque(maxlen=64)
        self._dup_stderr_bytes: int = 0
        self._t2_active_since_t1: bool = False
        self._sandbox_errors_observed: bool = False
        self._sandbox_error_at: float | None = None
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

    def _effective_buffered_active_ceiling(self) -> float:
        if self.buffered_active_ceiling_s is not None:
            return float(self.buffered_active_ceiling_s)
        return max(540.0, self._effective_remote_wait_ceiling())

    def _advance_progress_ts(self, now: float) -> float:
        """Return a timestamp strictly after any observed sandbox-error anchor."""
        if self._sandbox_error_at is not None:
            anchor = max(self.last_event_at, self._last_progress_at, self._sandbox_error_at)
            return now if now > anchor else math.nextafter(anchor, math.inf)
        return now

    def sampling_cadence_s(self) -> float:
        """Return steady 10s sampling cadence, tightening to 5s past 75% warning or during SUSPECT."""
        if self.state == "suspect":
            return 5.0
        now = time.monotonic()
        if self.total_timeout_s > 0 and now >= self.started_at + 0.75 * self.total_timeout_s:
            return 5.0
        if self.phase == "tool_wait":
            threshold = min(self.dead_tool_idle_s, self.tool_idle_timeout_s)
        else:
            dead_reasoning_s = min(self.dead_reasoning_idle_s, self.reasoning_timeout_s)
            t2_anchor = max(self.last_event_at, self.last_t2_at)
            t2_active = self._t2_active_since_t1 and now < t2_anchor + dead_reasoning_s
            if t2_active:
                threshold = self._effective_buffered_active_ceiling()
            elif self.last_tcp_established is False and self._last_counters_complete and self._last_pids_complete:
                threshold = dead_reasoning_s
            else:
                threshold = self._effective_remote_wait_ceiling()
        if threshold > 0 and now >= self.last_event_at + 0.75 * threshold:
            return 5.0
        return 10.0

    def mark_stdout_activity(self) -> None:
        """Register partial stdout bytes before a full JSONL newline delimiter arrives."""
        if self._triggered:
            return
        now = time.monotonic()
        # Windows `time.monotonic()` uses GetTickCount64 (~15.6ms resolution); advance by 1 ULP
        # when partial bytes arrive within the same tick so observers see monotonic progress.
        if self._sandbox_error_at is not None:
            self.last_event_at = self._advance_progress_ts(now)
        else:
            self.last_event_at = now if now > self.last_event_at else math.nextafter(self.last_event_at, math.inf)
        self._last_progress_at = self.last_event_at
        self.last_t2_at = max(self.last_t2_at, self.last_event_at)
        self._t2_active_since_t1 = False
        self.suspect_since = None
        self.spin_started_at = None
        self.state = "active"

    def mark_event(self, *, event_type: str = "other", call_id: str | None = None) -> None:
        if self._triggered:
            return
        now = time.monotonic()
        # A healthy event arriving within the same ~15.6ms Windows tick as `record_sandbox_error()`
        # must still land strictly after `_sandbox_error_at`, so it reliably disarms the silent cutoff.
        # Without an observed sandbox error, keep the plain event timestamp (no needless ULP drift).
        self.last_event_at = self._advance_progress_ts(now)
        self._last_progress_at = self.last_event_at
        self.last_t2_at = max(self.last_t2_at, self.last_event_at)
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
            if not self._sandbox_hang_active():
                self.suspect_since = None
                self.spin_started_at = None
                self.state = "active"

    def record_sandbox_error(self, *, suppressed_bytes: int = 0) -> None:
        """Signal an observed Windows sandbox spawn error.

        The error itself must never refresh T2 liveness (callers skip `mark_stderr`); instead it arms a
        shorter `sandbox_hang` cutoff that only fires while counters stay incomplete and the process either
        has no ESTABLISHED remote socket or produced no stdout/event/worktree progress since the error.

        `suppressed_bytes` (optional) accounts for the stderr bytes the caller withheld from `mark_stderr`,
        so their writes can never fabricate T2 local work from OS `tree_io_bytes` churn.
        """
        if self._triggered:
            return
        self._sandbox_errors_observed = True
        self._sandbox_error_at = max(time.monotonic(), self.last_event_at, self._last_progress_at)
        if suppressed_bytes > 0:
            self._dup_stderr_bytes += suppressed_bytes

    def record_suppressed_stderr_bytes(self, count: int) -> None:
        """Account for mirrored stderr bytes that never reach `mark_stderr` (e.g. after a good shell)."""
        if count > 0:
            self._dup_stderr_bytes += count

    def _sandbox_hang_active(self) -> bool:
        silent_since_sandbox_error = (
            self._sandbox_errors_observed
            and self._sandbox_error_at is not None
            and self.last_event_at <= self._sandbox_error_at
            and self._last_progress_at <= self._sandbox_error_at
        )
        # Never cut healthy TCP-established remote reasoning just because counters are incomplete. A shorter
        # `sandbox_hang` cutoff requires an observed sandbox spawn error AND incomplete counters, and either a
        # dead (non-ESTABLISHED) remote socket or zero subsequent stdout/event/worktree progress.
        return (
            not self._last_counters_complete
            and self._sandbox_errors_observed
            and self._sandbox_error_at is not None
            and (self.last_tcp_established is False or silent_since_sandbox_error)
        )

    def record_sample(self, sample: ProcessLivenessSample) -> None:
        """Ingest an OS process-tree/socket/worktree sample and update T2 + spin trackers."""
        if self._triggered:
            return
        now = time.monotonic()
        self.last_tcp_established = sample.tcp_established
        self._last_counters_complete = sample.reliable and bool(getattr(sample, "counters_complete", True))
        self._last_pids_complete = sample.reliable and bool(getattr(sample, "pids_complete", True))
        self._last_root_stats_ok = sample.reliable and bool(getattr(sample, "root_stats_ok", True))
        self._last_escaped_processes = int(getattr(sample, "escaped_processes", 0)) if sample.reliable else 0

        worktree_changed = False
        if sample.worktree_sig is not None:
            if self._last_worktree_sig is not None and sample.worktree_sig != self._last_worktree_sig:
                worktree_changed = True
            self._last_worktree_sig = sample.worktree_sig

        delta_tree_cpu_s = 0.0
        delta_root_cpu_s = 0.0
        delta_descendant_cpu_s = 0.0
        delta_tree_io_bytes = 0
        delta_other_io_bytes = 0
        delta_total_processes = 0

        if sample.reliable:
            dup_bytes = self._dup_stderr_bytes
            self._dup_stderr_bytes = 0
            prev = self._last_sample
            cur_desc = max(0.0, sample.tree_cpu_s - sample.root_cpu_s)
            # A source switch (`win32_job` <-> `win32_snapshot`) changes the accounting domain;
            # treat the transition sample as a fresh baseline instead of a phantom T2 spike.
            if prev is not None and prev.source == sample.source:
                delta_tree_cpu_s = max(0.0, sample.tree_cpu_s - prev.tree_cpu_s)
                base = self._last_valid_root_baseline
                if self._last_root_stats_ok and base is not None and base[0] == sample.source:
                    # Root AND descendant deltas must share the exact `[S_last_valid, S_cur]`
                    # interval: pairing a stale root baseline with `prev_desc` fabricated +5s
                    # root-CPU / 0s descendant spin when stats recovered after a transient miss.
                    delta_root_cpu_s = max(0.0, sample.root_cpu_s - base[1])
                    delta_descendant_cpu_s = max(0.0, cur_desc - base[2])
                raw_io_delta = max(0, sample.tree_io_bytes - prev.tree_io_bytes)
                delta_tree_io_bytes = max(0, raw_io_delta - dup_bytes)
                delta_other_io_bytes = max(
                    0,
                    int(getattr(sample, "tree_other_io_bytes", 0))
                    - int(getattr(prev, "tree_other_io_bytes", 0)),
                )
                delta_total_processes = max(0, sample.total_processes - prev.total_processes)
            elif prev is not None:
                # Source switch: all deltas stay 0 and the baseline moves to the new domain.
                self._last_valid_root_baseline = (
                    (sample.source, sample.root_cpu_s, cur_desc) if self._last_root_stats_ok else None
                )
            self._last_sample = sample
            if self._last_root_stats_ok:
                self._last_valid_root_baseline = (sample.source, sample.root_cpu_s, cur_desc)

        self._last_cpu_delta_s = delta_tree_cpu_s
        self._last_io_delta_bytes = delta_tree_io_bytes
        # `tree_other_io_bytes` is diagnostic-only: it must never re-arm T2 local work.
        self._last_other_io_delta_bytes = delta_other_io_bytes

        is_root_spin = (
            sample.reliable
            and self._last_root_stats_ok
            and self._last_counters_complete
            and self._last_pids_complete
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
            # Always drop stale spin evidence: an incomplete sample after a spin sample must never
            # inherit `spin_started_at` and fabricate a `tool_spin` verdict.
            self.spin_started_at = None
            t2_progress = (
                delta_tree_cpu_s >= 0.25
                or delta_tree_io_bytes >= 65536
                or delta_total_processes >= 1
                or worktree_changed
            )
            if t2_progress:
                self.last_t2_at = now
                real_progress = delta_tree_cpu_s >= 0.25 or worktree_changed
                if real_progress:
                    # Only real CPU/worktree work disarms a pending sandbox hang; stderr and ambiguous
                    # IO/process-counter churn still count as T2 but never as sandbox progress.
                    self._last_progress_at = self._advance_progress_ts(now)
                self._t2_active_since_t1 = True
            else:
                real_progress = False
            if real_progress or not self._sandbox_hang_active():
                if t2_progress:
                    self.suspect_since = None
                    self.state = "active"

    def _build_diagnostics(self, now: float) -> dict[str, Any]:
        dead_reasoning_s = min(self.dead_reasoning_idle_s, self.reasoning_timeout_s)
        t2_anchor = max(self.last_event_at, self.last_t2_at)
        t2_active = self._t2_active_since_t1 and now < t2_anchor + dead_reasoning_s
        if self.phase == "tool_wait":
            effective_ceiling_s = float(self.tool_active_ceiling_s)
        elif t2_active:
            effective_ceiling_s = self._effective_buffered_active_ceiling()
        else:
            effective_ceiling_s = self._effective_remote_wait_ceiling()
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
            "other_io_delta_bytes": int(self._last_other_io_delta_bytes),
            "escaped_processes": int(self._last_escaped_processes),
            "counters_complete": self._last_counters_complete,
            "pids_complete": self._last_pids_complete,
            "root_stats_ok": self._last_root_stats_ok,
            "effective_ceiling_s": effective_ceiling_s,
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
        if now >= self.suspect_since + self.suspect_window_s:
            return self._trigger(now, verdict, attribution, "idle_timeout")
        self.state = "suspect"
        return False, ""

    def check(self) -> tuple[bool, str]:
        """Return `(timed_out, reason_code)` where reason is `timeout` or `idle_timeout`."""
        if self._triggered:
            return True, self._terminal_reason

        now = time.monotonic()
        if now >= self.started_at + self.total_timeout_s:
            return self._trigger(now, "total_deadline", "task_budget", "timeout")

        t2_anchor = max(self.last_event_at, self.last_t2_at)
        is_quiet = now >= self.last_event_at + 15.0 and now >= t2_anchor + 15.0

        # Sandbox hang backstop applies in BOTH phases: a sandboxed shell can hang in TOOL_WAIT after a
        # sandbox spawn error, where the normal dead-tool cutoff would otherwise win. It is evaluated before
        # stderr-backed T2 activity so a benign stderr line cannot suppress the sandbox cutoff.
        if self._sandbox_hang_active():
            progress_anchor = max(self.last_event_at, self._last_progress_at)
            if now >= progress_anchor + self.sandbox_hang_s:
                attr = "agent_tool" if self.phase == "tool_wait" else "agent_environment"
                return self._enter_or_fire_suspect(now, "sandbox_hang", attr)

        if self.phase == "tool_wait":
            # T3 TCP is strictly disabled in TOOL_WAIT.
            if now >= self.last_event_at + self.tool_active_ceiling_s:
                return self._trigger(now, "active_work_ceiling", "agent_tool", "idle_timeout")
            if self.spin_started_at is not None:
                if now >= self.spin_started_at + self.spin_budget_s:
                    return self._trigger(now, "tool_spin", "agent_behavior", "idle_timeout")
                # Root CPU is actively spinning; do not misclassify as zero-CPU `dead_tool_hang`.
                self.suspect_since = None
                self.state = "quiet" if is_quiet else "active"
                return False, ""
            dead_tool_s = min(self.dead_tool_idle_s, self.tool_idle_timeout_s)
            if now >= self.last_event_at + dead_tool_s and now >= t2_anchor + dead_tool_s:
                return self._enter_or_fire_suspect(now, "dead_tool_hang", "agent_tool")
            self.suspect_since = None
            self.state = "quiet" if is_quiet else "active"
            return False, ""

        # MODEL_WAIT (not in_tool_call or buffers_tool_start)
        dead_reasoning_s = min(self.dead_reasoning_idle_s, self.reasoning_timeout_s)
        remote_ceiling_s = self._effective_remote_wait_ceiling()
        t2_active = self._t2_active_since_t1 and now < t2_anchor + dead_reasoning_s

        if t2_active:
            if now >= self.last_event_at + self._effective_buffered_active_ceiling():
                attr = "agent_tool" if self.in_tool_call else "agent_environment"
                return self._trigger(now, "active_work_ceiling", attr, "idle_timeout")
            self.suspect_since = None
            self.state = "active"
            return False, ""

        if self.last_tcp_established is False and self._last_counters_complete and self._last_pids_complete:
            if now >= self.last_event_at + dead_reasoning_s and now >= t2_anchor + dead_reasoning_s:
                return self._enter_or_fire_suspect(now, "dead_reasoning_hang", "agent_environment")
        elif now >= self.last_event_at + remote_ceiling_s:
            return self._enter_or_fire_suspect(now, "model_wait_no_progress", "environment")

        self.suspect_since = None
        self.state = "quiet" if is_quiet else "active"
        return False, ""

    def diagnostics(self) -> dict[str, Any]:
        if self._terminal_diag is not None:
            return dict(self._terminal_diag)
        return self._build_diagnostics(time.monotonic())
