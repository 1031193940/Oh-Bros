"""Event-activity watchdog distinguishing reasoning vs tool-execution phases."""

from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass
class ActivityWatchdog:
    total_timeout_s: float
    tool_idle_timeout_s: float
    reasoning_timeout_s: float
    started_at: float = field(default_factory=time.monotonic)
    last_event_at: float = field(default_factory=time.monotonic)
    in_tool_call: bool = False
    tool_started_at: float | None = None
    active_call_ids: set[str] = field(default_factory=set)

    def mark_event(self, *, event_type: str = "other", call_id: str | None = None) -> None:
        now = time.monotonic()
        self.last_event_at = now
        if event_type == "tool_start":
            if call_id:
                self.active_call_ids.add(call_id)
            self.in_tool_call = True
            if self.tool_started_at is None or not self.active_call_ids:
                self.tool_started_at = now
        elif event_type in ("tool_end", "message", "final"):
            if event_type == "final":
                self.active_call_ids.clear()
            elif event_type == "tool_end" and call_id:
                self.active_call_ids.discard(call_id)
            self.in_tool_call = bool(self.active_call_ids)
            if not self.in_tool_call:
                self.tool_started_at = None

    def check(self) -> tuple[bool, str]:
        """Return `(timed_out, reason_code)` where reason is `timeout` or `idle_timeout`."""
        now = time.monotonic()
        if now - self.started_at >= self.total_timeout_s:
            return True, "timeout"
        if self.in_tool_call:
            if now - self.last_event_at >= self.tool_idle_timeout_s:
                return True, "idle_timeout"
        elif now - self.last_event_at >= self.reasoning_timeout_s:
            return True, "idle_timeout"
        return False, ""
