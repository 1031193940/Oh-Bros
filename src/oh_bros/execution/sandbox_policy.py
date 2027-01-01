"""Public execution path for the shared sandbox rules."""

import sys as sys
import tempfile as tempfile

from oh_bros import sandbox_rules
from oh_bros.ports import share_legacy_bindings
from oh_bros.sandbox_rules import (
    SANDBOX_ERROR_PATTERNS, SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED, VALID_SANDBOX_MODES,
    agent_has_vendor_os_sandbox, detect_sandbox_error_signature, diff_critical_host_metadata,
    get_configured_agent_sandbox_mode, read_stop_dispatch_record, resolve_sandbox_mode,
    snapshot_critical_host_metadata, verify_isolated_worktree_cwd,
)

__all__ = [
    "SANDBOX_ERROR_PATTERNS", "SANDBOX_NATIVE", "SANDBOX_WORKTREE_UNCONFINED", "VALID_SANDBOX_MODES",
    "agent_has_vendor_os_sandbox", "detect_sandbox_error_signature", "diff_critical_host_metadata",
    "get_configured_agent_sandbox_mode", "read_stop_dispatch_record", "resolve_sandbox_mode",
    "snapshot_critical_host_metadata", "verify_isolated_worktree_cwd",
]

share_legacy_bindings(__name__, sandbox_rules, ("sys", "tempfile"))
