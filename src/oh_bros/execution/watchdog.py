"""Compatibility exports for the execution watchdog."""

import time as time

from oh_bros import runtime_primitives
from oh_bros.ports import share_legacy_bindings
from oh_bros.runtime_primitives import (
    ActivityWatchdog as ActivityWatchdog, _normalize_stderr_line as _normalize_stderr_line, _now as _now,
)


share_legacy_bindings(__name__, runtime_primitives, {"time": "watchdog_time"})
