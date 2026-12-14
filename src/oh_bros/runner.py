"""Zero-daemon task execution runner (`oh-bros exec <task_id>`) — M2 full quality pipeline.

Pipeline:
1. Enforce `depends_on` gate, then wait in the FIFO shared-pool `lease_queue` for a concurrency lease
   (Lock Order Iron Law: lease FIRST, worktree SECOND). A background heartbeat keeps the lease alive.
2. Verify binary exists (targeted re-discovery self-heal on ENOENT/MSIX upgrade)
3. Acquire isolated workspace (pre-warmed WorktreePool — based on the integrated upstream tip for dependants —
   or a non-Git worker copy derived from the run's atomic baseline snapshot)
4. Run `.oh-bros.yaml` dependency Hydration (with Python false-green guard + reparse manifest)
5. Snapshot frozen tests (`frozen_paths`) + run/fetch cached baseline verification (`base_commit`)
6. Optional `carry_diff` patch apply (only if explicitly requested on reroute; AFTER freeze/baseline)
7. Spawn worker inside OS Process-Tree Job Object with UTF-8 stdin & event activity watchdog
8. Observe workspace -> archive & auto-revert out-of-scope/protected edits -> re-observe clean diff
9. Run frozen-overlay verification (anti-test-tampering + differential baseline + allowlisted `.env`)
10. Update per-channel circuit breakers, commit observed truth via CAS, update MISSION.md, emit <=512B digest!

Any exception after the lease claim commits an INTERRUPTED attempt, so a task is never stranded in RUNNING.
"""

from __future__ import annotations

import errno
import hashlib
import inspect
import io
import json
import logging
import math
import os
import random
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import uuid
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import ExitStack, closing, contextmanager, suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from oh_bros.adapters.base import NormalizedEvent, apply_safe_env_overrides
from oh_bros.adapters.codex import _codex_home
from oh_bros.adapters.generic_cli import GenericCLIAdapter
from oh_bros.adapters.registry import (
    adapter_declares_direct_read_only,
    adapter_declares_resume,
    adapter_retained_access_label,
    adapter_uses_text_stdout,
    get_adapter,
)
from oh_bros.contracts import (
    AccessMode,
    AcceptanceCriterion,
    AgentRecord,
    AttemptPhaseTimings,
    BreakerState,
    ClaimedReport,
    FailureKind,
    ObservedReport,
    ReviewReplayReceipt,
    RiskLevel,
    TaskBrief,
    TaskExecutionResult,
    TaskRole,
    TaskState,
    ToolBudgetObservation,
    VerificationCheckResult,
)
from oh_bros.discovery.credentials import capture_credential_fingerprint
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.execution.acp_bridge import ACPTurnResult, run_acp_turn
from oh_bros.execution.liveness import sample_process_tree
from oh_bros.execution.process_tree import IS_WINDOWS, spawn_managed_process
from oh_bros.execution.tool_budget import (
    FILE_INSPECTION_TOOLS as _FILE_INSPECTION_TOOLS,
    ToolBudgetContext,
    ToolBudgetPlan,
    ToolBudgetTracker,
    build_budget_target_paths,
    compute_context_gap,
    probe_repo_scale_cached,
    resolve_tool_budget,
)
from oh_bros.execution.sandbox_policy import (
    SANDBOX_NATIVE,
    SANDBOX_WORKTREE_UNCONFINED,
    detect_sandbox_error_signature,
    diff_critical_host_metadata,
    resolve_sandbox_mode,
    snapshot_critical_host_metadata,
)
from oh_bros.execution.watchdog import ActivityWatchdog
from oh_bros.paths import OhBrosPaths, ensure_dirs, load_yaml_file, resolve_paths, resolve_worktree_root
from oh_bros.quality.baseline import (
    compute_frozen_dir_digest,
    ensure_baseline,
    filter_prespawn_baseline_checks,
    is_launch_failure,
)
from oh_bros.quality.blind_review import (
    BLIND_REVIEW_MAX_DIFF_CHARS,
    build_blind_review_pack,
    compute_contract_sha256,
    compute_spec_digest,
    parse_blind_review_pack_metadata,
    render_blind_pack_for_prompt,
    sanitize_blind_review_text,
)
from oh_bros.quality.report_parser import (
    _escape_upstream_close,
    detect_tool_degraded,
    is_valid_structured_report,
    parse_claimed_report,
    render_worker_prompt,
)
from oh_bros.quality.review_orchestrator import evaluate_review_evidence, resolve_expected_read_roots
from oh_bros.quality.review_replay import extract_cli_read_files, parse_pack_file_list, replay_cited_frozen_checks
from oh_bros.quality.selfcheck_portal import SELFCHECK_REQUEST_NAME, SelfCheckPortal
from oh_bros.quality.verifier import freeze_test_paths, is_clean_red_exit, merge_effective_checks, verify_with_frozen_overlay
from oh_bros.routing import circuit_breaker as _cb
from oh_bros.routing.circuit_breaker import (
    CircuitBreakerManager,
    account_breaker_key,
    classify_failure,
    liveness_breaker_key,
    mode_breaker_key,
)
from oh_bros.routing.policy import EFFORT_RANK, load_routing_policy_safe
from oh_bros.routing.ratchet import (
    RatchetEvent,
    _parse_diff,
    evaluate_diff_ast_ratchet,
    evaluate_runtime_ratchet,
    persist_ratchet_events,
)
from oh_bros.routing.router import _native_dsh_file_only
from oh_bros.storage.artifacts import write_bytes_atomic, write_text_atomic
from oh_bros.storage.mission_view import build_run_task_risk_meta, update_mission_file
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, extract_task_author_families
from oh_bros.ui.live_state import LiveActivityTracker
from oh_bros.workspace.context_pack import ContextPack, _extract_check_referenced_files, build_context_pack
from oh_bros.workspace.hydrate import HydrationResult, hydrate_workspace, resolve_inside
from oh_bros.workspace.isolation import (
    DEFAULT_MAX_SNAPSHOT_BYTES,
    DEFAULT_MAX_SNAPSHOT_FILES,
    PreparedWorkspace,
    WorkspaceObservation,
    WorkspaceSnapshotError,
    _diff_line_counts,
    _env_int,
    _is_excluded,
    _normalize_excludes,
    _run_git,
    _win32_final_path_for_fd,
    cleanup_workspace,
    compute_diff_budget_stats,
    compute_workspace_diff_sha256,
    copy_tree_without_links,
    detect_git_repo,
    is_reparse_or_symlink,
    observe_workspace_changes,
    preflight_snapshot_budget,
    prepare_direct_workspace,
    prepare_isolated_workspace,
    scan_reparse_points,
    snapshot_directory_hashes,
)
from oh_bros.workspace.integrator import export_task_patch_git
from oh_bros.workspace.project_contract import (
    ProjectContract,
    compute_review_policy_digest,
    load_project_contract,
)
from oh_bros.workspace.scope_guard import enforce_and_revert_out_of_scope
from oh_bros.workspace.scope_lock import path_matches_any, path_matches_pattern
from oh_bros.workspace.worktree_pool import (
    WorktreePool,
    acquire_selfcheck_worktree_guard,
    is_worktree_busy_in_selfcheck,
    release_selfcheck_worktree_guard,
)

try:  # Track 1 (custom agents): optional until available
    from oh_bros.adapters.registry import resolve_custom_env_overrides as _resolve_custom_env_overrides
except ImportError:  # pragma: no cover - depends on peer track
    _resolve_custom_env_overrides = None  # type: ignore[assignment]

_resolve_channel_key: Callable[..., str] | None = getattr(_cb, "resolve_channel_key", None)
_channel_breaker_key: Callable[..., str] | None = getattr(_cb, "channel_breaker_key", None)
_model_breaker_key: Callable[..., str] | None = getattr(_cb, "model_breaker_key", None)
_is_model_catalog_error: Callable[[str], bool] | None = getattr(_cb, "is_model_catalog_error", None)

logger = logging.getLogger(__name__)

_EMPTY_DIFF_SHA256 = hashlib.sha256(b"").hexdigest()

HEARTBEAT_INTERVAL_S = 15.0
LEASE_TTL_S = 120
QUEUE_TTL_S = 60
_ACTIVE_SELFCHECK_WORKTREES_LOCK = threading.Lock()
_ACTIVE_SELFCHECK_WORKTREES: set[Path] = set()
_ACTIVE_SELFCHECK_REFCOUNTS: dict[Path, int] = {}
_HOST_TAMPERING_DETAIL = "Critical host metadata modified under worktree_unconfined: "
_SHELL_TOOLS = frozenset({"command_execution", "pwsh", "bash", "shell"})
# CLI stream phases: startup/protocol frames prove the process is alive, while content frames are what a
# user actually sees. Keeping them apart makes `spawn_s` (process start -> protocol) honest and lets
# `ttft_s` measure the first real content frame instead of a silent handshake.
_PROTOCOL_EVENT_KINDS = frozenset({"session_started", "other"})
_CONTENT_EVENT_KINDS = frozenset({"message", "tool_start", "tool_end", "thinking_delta", "final"})
_NON_GIT_BASELINE_SKIP_DIRS = frozenset({".git", ".venv", "node_modules", ".oh-bros-cargo-target", "__pycache__"})
_NON_GIT_INTEGRATION_EXCLUDES: tuple[str, ...] = (
    ".oh-bros-verify-deferred.json",
    ".oh-bros-proof.json",
    ".oh-bros-failed.json",
    ".oh-bros-hydrate.stamp",
)

CONCURRENCY_DEFAULTS: dict[str, Any] = {
    "max_global": 6,
    "max_per_account": 2,
    "max_worktree_pool": 4,
    "lease_wait_timeout_s": 300,
    "per_channel": {},
}

_INTERRUPT_KINDS = (
    FailureKind.AUTH_EXPIRED,
    FailureKind.QUOTA_EXHAUSTED,
    FailureKind.RATE_LIMITED,
    FailureKind.IDLE_TIMEOUT,
    FailureKind.TIMEOUT,
    FailureKind.PERMISSION_BLOCKED,
    FailureKind.LEASE_TIMEOUT,
)


# Infrastructure / transient kinds never count toward the same-root-cause circuit breaker.
_NON_ROOT_CAUSE_KINDS = (
    FailureKind.TRANSIENT_ERROR,
    FailureKind.RATE_LIMITED,
    FailureKind.QUOTA_EXHAUSTED,
    FailureKind.AUTH_EXPIRED,
    FailureKind.IDLE_TIMEOUT,
    FailureKind.TIMEOUT,
    FailureKind.LEASE_TIMEOUT,
    FailureKind.CANCELLED,
    FailureKind.UNINSTALLED,
)

_MAX_LINE_BYTES = 16 * 1024 * 1024  # 16 MiB bounded line buffer
_AUTO_RESUME_PROMPT = (
    "Previous tool call stalled with zero CPU/IO and was terminated; "
    "do not run interactive commands, continue the task."
)
_BUDGET_WRAPUP_PROMPT = (
    "TOOL BUDGET EXHAUSTED. Do NOT call or invoke any tools; any tool call is a violation and will be aborted. "
    "Using ONLY the conversation context already in this session, synthesize your final report now with the "
    "required Markdown headings: `## Status`, `## Summary`, `## Findings`, and `## Open Questions`."
)
_BUDGET_WRAPUP_NOTE = (
    "\n\n> [oh-bros] Tool budget exhausted; synthesized from 1-turn read-only wrap-up.\n"
)
_MODE_LIVENESS_VERDICTS = frozenset({"dead_tool_hang", "tool_spin"})
_WINDOWS_SANDBOX_SPAWN_RE = re.compile(
    r"CreateProcessAsUserW\s+failed|windows\s+sandbox\s+failed", re.IGNORECASE
)


class _WrapupSkipped(Exception):
    """Internal flow break: the wrap-up lease/time budget vanished before spawn."""


def _synthesize_reverted_untracked_diffs(
    attempt_dir: Path,
    reverted_files: Sequence[str],
    *,
    existing_diff_text: str = "",
    max_file_bytes: int = 4 * 1024 * 1024,
    max_total_bytes: int = 8 * 1024 * 1024,
) -> tuple[str, bool]:
    """Synthesize unified add-file diff sections for backed-up reverted untracked `.py` files.

    Returns `(diff_text, truncated)`. If any backed-up `.py` file is missing, exceeds the read
    cap, or cannot be read cleanly, `truncated=True` so the caller can conservatively escalate
    risk to `HIGH`.
    """
    if not reverted_files:
        return "", False
    existing_paths = {
        p.replace("\\", "/").lstrip("/")
        for p in _parse_diff(existing_diff_text).files
        if p
    }
    pending_py = sorted(
        {
            rel
            for raw_rel in reverted_files
            if (rel := str(raw_rel).replace("\\", "/").lstrip("/"))
            and "\n" not in rel
            and "\r" not in rel
            and rel.lower().endswith(".py")
            and rel not in existing_paths
        }
    )
    if not pending_py:
        return "", False
    backup_dir = attempt_dir / "reverted_untracked"
    try:
        backup_dir_ok = backup_dir.is_dir() and not is_reparse_or_symlink(backup_dir)
    except OSError:
        backup_dir_ok = False
    if not backup_dir_ok:
        return "", True
    sections: list[str] = []
    total_bytes = 0
    truncated = False
    for rel in pending_py:
        backed = resolve_inside(backup_dir, rel)
        try:
            backed_ok = backed is not None and not is_reparse_or_symlink(backed) and backed.is_file()
        except OSError:
            backed_ok = False
        if not backed_ok or backed is None:
            truncated = True
            continue
        remaining_total = max_total_bytes - total_bytes
        if remaining_total <= 0:
            truncated = True
            break
        read_limit = min(max_file_bytes, remaining_total)
        buf = bytearray()
        file_truncated = False
        try:
            with backed.open("rb") as fh:
                while len(buf) <= read_limit:
                    chunk = fh.read(min(65_536, read_limit - len(buf) + 1))
                    if not chunk:
                        break
                    buf.extend(chunk)
                if len(buf) > read_limit:
                    file_truncated = True
                    del buf[read_limit:]
        except OSError:
            truncated = True
            continue
        if file_truncated:
            truncated = True
        raw = bytes(buf)
        if b"\x00" in raw:
            truncated = True
            continue
        total_bytes += len(raw)
        body = raw.decode("utf-8", errors="replace")
        lines = body.splitlines()
        if " " in rel:
            header = f"--- /dev/null\n+++ b/{rel}\n@@ -0,0 +1,{len(lines)} @@"
        else:
            header = f"diff --git a/{rel} b/{rel}\n--- /dev/null\n+++ b/{rel}\n@@ -0,0 +1,{len(lines)} @@"
        if lines:
            sections.append(header + "\n" + "\n".join(f"+{line}" for line in lines))
        else:
            sections.append(header)
    return "\n".join(sections), truncated


def _read_chunk(stream: Any, size: int = 8192) -> bytes:
    """Read an available chunk from a pipe/stream without waiting for a newline."""
    read1 = getattr(stream, "read1", None)
    if callable(read1):
        chunk = read1(size)
        if isinstance(chunk, (bytes, bytearray)):
            return bytes(chunk)
    fileno = getattr(stream, "fileno", None)
    if callable(fileno):
        try:
            return os.read(fileno(), size)
        except (OSError, ValueError, io.UnsupportedOperation):
            pass
    chunk = stream.read(size)
    return bytes(chunk) if isinstance(chunk, (bytes, bytearray)) else b""


def _drain_stream_chunks(
    stream: Any,
    *,
    on_chunk: Callable[[], None] | None,
    on_line: Callable[[bytes], None],
    stop_event: threading.Event | None = None,
    split_cr: bool = False,
    on_raw_skip: Callable[[bytes], None] | None = None,
) -> None:
    """Chunk-level reader splitting on `\\n` (and `\\r` when `split_cr=True`) with a bounded 16 MiB line buffer."""
    buf = bytearray()
    oversized = False
    prev_was_cr = False
    while True:
        if stop_event is not None and stop_event.is_set():
            break
        try:
            chunk = _read_chunk(stream, 8192)
        except (OSError, ValueError):
            break
        if not chunk:
            break
        if stop_event is not None and stop_event.is_set():
            break
        if on_chunk is not None:
            on_chunk()
        start = 0
        if split_cr and prev_was_cr:
            prev_was_cr = False
            if chunk[0:1] == b"\n":
                if on_raw_skip is not None:
                    on_raw_skip(b"\n")
                start = 1
        while start < len(chunk):
            if stop_event is not None and stop_event.is_set():
                return
            nl = chunk.find(b"\n", start)
            cr = chunk.find(b"\r", start) if split_cr else -1
            if nl == -1 and cr == -1:
                rem = chunk[start:]
                if not oversized:
                    if len(buf) + len(rem) > _MAX_LINE_BYTES:
                        buf.extend(rem[: max(0, _MAX_LINE_BYTES - len(buf))])
                        oversized = True
                    else:
                        buf.extend(rem)
                break
            if cr != -1 and (nl == -1 or cr < nl):
                if cr + 1 < len(chunk) and chunk[cr + 1 : cr + 2] == b"\n":
                    end = cr + 2
                    delim = b"\r\n"
                else:
                    end = cr + 1
                    delim = b"\r"
                    if end == len(chunk):
                        prev_was_cr = True
            else:
                end = nl + 1
                delim = b"\n"
            body = chunk[start : end - len(delim)]
            start = end
            if not oversized:
                if len(buf) + len(body) > _MAX_LINE_BYTES:
                    buf.extend(body[: max(0, _MAX_LINE_BYTES - len(buf))])
                else:
                    buf.extend(body)
            buf.extend(delim)
            raw_line = bytes(buf)
            buf.clear()
            oversized = False
            on_line(raw_line)
    if buf and (stop_event is None or not stop_event.is_set()):
        on_line(bytes(buf))


@dataclass
class _RoundIOState:
    """Isolated per-round stream reader state so late threads from round N never mutate round N+1."""

    mp: Any
    adapter: Any
    watchdog: Any
    tracker: LiveActivityTracker
    events_file: Path
    stderr_file: Path
    append_logs: bool
    sandbox_mode: str
    session_id: str | None = None
    stop_delivery: threading.Event = field(default_factory=threading.Event)
    delivery_lock: threading.Lock = field(default_factory=threading.Lock)
    events: list[NormalizedEvent] = field(default_factory=list)
    event_errors: list[str] = field(default_factory=list)
    tool_outputs: list[str] = field(default_factory=list)
    tool_calls: dict[str, str] = field(default_factory=dict)
    seen_tool_call_ids: set[str] = field(default_factory=set)
    budget_tracker: ToolBudgetTracker | None = None
    adapter_kind: str = ""
    buffers_tool_start: bool = False
    stdout_chunks: list[str] = field(default_factory=list)
    stderr_chunks: list[str] = field(default_factory=list)
    tool_use_count: int = 0
    successful_tool_calls: int = 0
    consecutive_sandbox_failures: int = 0
    last_sandbox_signature: str = ""
    sandbox_abort: bool = False
    unrecovered_sandbox_streak: int = 0
    successful_shell_count: int = 0
    stderr_sandbox_hits: int = 0
    sandbox_error_tag: str | None = None
    sandbox_spawn_error_seen: bool = False
    first_event_ts: float | None = None
    first_protocol_ts: float | None = None
    first_content_ts: float | None = None


def _normalize_parsed_events(parsed: Any) -> list[NormalizedEvent]:
    """Normalize a single event, a list of events, or `None` from `adapter.parse_event_line`."""
    if isinstance(parsed, list):
        return [item for item in parsed if isinstance(item, NormalizedEvent)]
    if isinstance(parsed, NormalizedEvent):
        return [parsed]
    return []


def _observe_tool_health(io_state: _RoundIOState, ev: NormalizedEvent) -> bool:
    """Track sandbox-failure strikes; return True when the event is a known sandbox failure.

    A 3-strike run with zero successful tool calls means the sandbox cannot execute anything at all:
    continuing only burns tokens until the wall timeout, so the main poll loop terminates it early.

    Only a NATIVE-mode tool call that genuinely failed may strike. A `exit_code == 0` output that merely
    quotes a sandbox signature (`rg`/`git diff`/`pytest` matching the diagnostic pattern) and a clean
    file read are healthy calls, never sandbox failures.
    """
    if ev.kind != "tool_end":
        return False
    name = (ev.tool_name or io_state.tool_calls.get(ev.call_id or "", "")).lower()
    clean_file_read = name in _FILE_INSPECTION_TOOLS and ev.exit_code in (None, 0)
    tag = (
        detect_sandbox_error_signature(ev.text or "")
        if io_state.sandbox_mode == SANDBOX_NATIVE and ev.exit_code != 0 and not clean_file_read
        else None
    )
    if tag:
        if io_state.successful_tool_calls == 0:
            io_state.consecutive_sandbox_failures += 1
            io_state.last_sandbox_signature = tag
            if io_state.consecutive_sandbox_failures >= 3:
                io_state.sandbox_abort = True
        return True
    if ev.exit_code in (None, 0):
        io_state.successful_tool_calls += 1
        io_state.consecutive_sandbox_failures = 0
    return False


def _run_stdout_reader(io_state: _RoundIOState) -> None:
    stream = io_state.mp.popen.stdout
    assert stream is not None
    mark_stdout = getattr(io_state.watchdog, "mark_stdout_activity", None)

    def _on_chunk() -> None:
        with io_state.delivery_lock:
            if io_state.stop_delivery.is_set():
                return
            if callable(mark_stdout):
                mark_stdout()

    with io_state.events_file.open("ab" if io_state.append_logs else "wb") as ef:
        def _on_line(raw_line: bytes) -> None:
            text_line = raw_line.decode("utf-8", errors="replace")
            try:
                parsed: Any = io_state.adapter.parse_event_line(text_line)
            except Exception:  # hostile/malformed lines never kill the reader
                parsed = None
            ev_list = _normalize_parsed_events(parsed)

            with io_state.delivery_lock:
                if io_state.stop_delivery.is_set():
                    return
                try:
                    ef.write(raw_line)
                    ef.flush()
                except OSError:
                    pass
                io_state.stdout_chunks.append(text_line)
                if ev_list:
                    event_ts = time.monotonic()
                    if io_state.first_event_ts is None:
                        io_state.first_event_ts = event_ts
                    for ev in ev_list:
                        if ev.kind in _PROTOCOL_EVENT_KINDS and io_state.first_protocol_ts is None:
                            io_state.first_protocol_ts = event_ts
                        if ev.kind in _CONTENT_EVENT_KINDS and io_state.first_content_ts is None:
                            io_state.first_content_ts = event_ts
                        io_state.events.append(ev)
                        if ev.session_id and not io_state.session_id:
                            io_state.session_id = ev.session_id
                        if ev.kind == "tool_start":
                            call_id = str(ev.call_id).strip() if ev.call_id else ""
                            if call_id:
                                if call_id not in io_state.seen_tool_call_ids:
                                    io_state.seen_tool_call_ids.add(call_id)
                                    io_state.tool_use_count += 1
                            else:
                                io_state.tool_use_count += 1
                            if ev.call_id and ev.tool_name:
                                io_state.tool_calls[ev.call_id] = ev.tool_name
                        sandbox_record_pending = False
                        if io_state.sandbox_mode == SANDBOX_NATIVE and ev.kind == "tool_end":
                            name = (ev.tool_name or io_state.tool_calls.get(ev.call_id or "", "")).lower()
                            if name in _SHELL_TOOLS:
                                if ev.exit_code == 0:
                                    # A successful shell self-heals the round even when it printed nothing.
                                    io_state.successful_shell_count += 1
                                    io_state.unrecovered_sandbox_streak = 0
                                elif ev.text:
                                    tag = detect_sandbox_error_signature(ev.text)
                                    if tag:
                                        is_spawn = tag == "windows_sandbox_spawn_error" or bool(
                                            _WINDOWS_SANDBOX_SPAWN_RE.search(ev.text)
                                        )
                                        if is_spawn:
                                            io_state.sandbox_spawn_error_seen = True
                                            io_state.sandbox_error_tag = "windows_sandbox_spawn_error"
                                        elif io_state.sandbox_error_tag != "windows_sandbox_spawn_error":
                                            io_state.sandbox_error_tag = tag
                                        io_state.unrecovered_sandbox_streak += 1
                                        sandbox_record_pending = True
                            # A shell that fails to start may have no exit code.
                            if ev.text and (
                                (name in _SHELL_TOOLS and ev.exit_code != 0)
                                or (name not in _FILE_INSPECTION_TOOLS and ev.exit_code not in (None, 0))
                            ):
                                io_state.tool_outputs.append(ev.text)
                        if ev.kind == "error" and ev.text:
                            io_state.event_errors.append(str(ev.text)[:2000])
                            if (
                                io_state.sandbox_mode == SANDBOX_NATIVE
                                and _WINDOWS_SANDBOX_SPAWN_RE.search(str(ev.text))
                            ):
                                io_state.sandbox_spawn_error_seen = True
                                io_state.sandbox_error_tag = "windows_sandbox_spawn_error"
                        sandbox_failure = _observe_tool_health(io_state, ev)
                        # ALWAYS close the watchdog's active call id, even for a non-shell sandbox
                        # failure: leaking it would keep `in_tool_call` stuck forever.
                        io_state.watchdog.mark_event(event_type=ev.kind, call_id=ev.call_id)
                        if sandbox_record_pending or sandbox_failure:
                            # Arm AFTER the event so mirrored stderr+stdout and stdout-only errors anchor
                            # the cutoff strictly at/after the failed tool event.
                            record_error = getattr(io_state.watchdog, "record_sandbox_error", None)
                            if callable(record_error):
                                record_error()
                        io_state.tracker.record_event(
                            ev, tool_name_fallback=io_state.tool_calls.get(ev.call_id or "")
                        )
                    if io_state.budget_tracker is not None:
                        io_state.budget_tracker.observe_frame(
                            ev_list,
                            adapter_kind=io_state.adapter_kind,
                            buffers_tool_start=io_state.buffers_tool_start,
                        )
                else:
                    io_state.watchdog.mark_event(event_type="other")

        _drain_stream_chunks(
            stream,
            on_chunk=_on_chunk,
            on_line=_on_line,
            stop_event=io_state.stop_delivery,
        )


def _run_stderr_reader(io_state: _RoundIOState) -> None:
    stream = io_state.mp.popen.stderr
    assert stream is not None
    mark_err = getattr(io_state.watchdog, "mark_stderr", None)
    with io_state.stderr_file.open("ab" if io_state.append_logs else "wb") as sf:
        def _on_raw_skip(raw_bytes: bytes) -> None:
            with io_state.delivery_lock:
                if io_state.stop_delivery.is_set():
                    return
                try:
                    sf.write(raw_bytes)
                    sf.flush()
                except OSError:
                    pass
                io_state.stderr_chunks.append(raw_bytes.decode("utf-8", errors="replace"))

        def _on_line(raw_line: bytes) -> None:
            text_line = raw_line.decode("utf-8", errors="replace")
            with io_state.delivery_lock:
                if io_state.stop_delivery.is_set():
                    return
                try:
                    sf.write(raw_line)
                    sf.flush()
                except OSError:
                    pass
                io_state.stderr_chunks.append(text_line)
                sandbox_tag = detect_sandbox_error_signature(text_line)
                if io_state.sandbox_mode == SANDBOX_NATIVE and sandbox_tag:
                    # Sandbox spawn errors are the runaway signal: they must never refresh T2 liveness.
                    is_spawn = sandbox_tag == "windows_sandbox_spawn_error" or bool(
                        _WINDOWS_SANDBOX_SPAWN_RE.search(text_line)
                    )
                    if is_spawn:
                        io_state.sandbox_spawn_error_seen = True
                        io_state.sandbox_error_tag = "windows_sandbox_spawn_error"
                    elif io_state.sandbox_error_tag != "windows_sandbox_spawn_error":
                        io_state.sandbox_error_tag = sandbox_tag
                    suppressed_bytes = len(text_line.encode("utf-8", errors="ignore"))
                    if io_state.successful_shell_count == 0:
                        io_state.stderr_sandbox_hits += 1
                        record_error = getattr(io_state.watchdog, "record_sandbox_error", None)
                        if callable(record_error):
                            try:
                                record_error(suppressed_bytes=suppressed_bytes)
                            except TypeError:  # simple test doubles without the keyword
                                record_error()
                    else:
                        # A mirrored error after a successful shell must not re-arm the sandbox cutoff,
                        # but its bytes still have to be deduplicated from OS `tree_io_bytes` accounting.
                        record_suppressed = getattr(
                            io_state.watchdog, "record_suppressed_stderr_bytes", None
                        )
                        if callable(record_suppressed):
                            record_suppressed(suppressed_bytes)
                    return
                if callable(mark_err):
                    mark_err(text_line)

        _drain_stream_chunks(
            stream,
            on_chunk=None,
            on_line=_on_line,
            stop_event=io_state.stop_delivery,
            split_cr=True,
            on_raw_skip=_on_raw_skip,
        )


def _unrecovered_native_tool_outputs(
    events: list[NormalizedEvent],
    tool_outputs: list[str],
    *,
    sandbox_mode: str,
    exit_code: int,
    event_errors: list[str],
) -> list[str]:
    """Drop failed shell outputs that a later successful shell command superseded.

    Codex can self-heal an initial WindowsApps ``pwsh.exe`` spawn rejection by retrying through
    ``cmd.exe``. Those transient failures must not classify an otherwise successful native run as
    ``SANDBOX_BROKEN``; failures after the last successful shell (or without one) remain fatal.
    """
    if (
        sandbox_mode != SANDBOX_NATIVE
        or exit_code != 0
        or event_errors
        or not tool_outputs
    ):
        return list(tool_outputs)
    tool_calls: dict[str, str] = {}
    last_ok_shell_idx = -1
    failed_shell_entries: list[tuple[int, str]] = []
    for idx, ev in enumerate(events):
        if ev.kind == "tool_start":
            if ev.call_id and ev.tool_name:
                tool_calls[ev.call_id] = ev.tool_name
        elif ev.kind == "tool_end":
            name = (ev.tool_name or tool_calls.get(ev.call_id or "", "")).lower()
            if name in _SHELL_TOOLS and ev.exit_code == 0:
                last_ok_shell_idx = idx
            elif name in _SHELL_TOOLS and ev.exit_code != 0 and ev.text:
                failed_shell_entries.append((idx, ev.text))
    if last_ok_shell_idx < 0 or not failed_shell_entries:
        return list(tool_outputs)
    recovered = Counter(text for idx, text in failed_shell_entries if idx < last_ok_shell_idx)
    remaining: list[str] = []
    for text in tool_outputs:
        if recovered[text] > 0:
            recovered[text] -= 1
        else:
            remaining.append(text)
    return remaining


def _round_is_fresh_unmodified(
    *,
    lease_lost: bool,
    inner_heal_rounds: int,
    auto_resume_count: int,
    codex_unelevated_fallback_used: bool,
) -> bool:
    return (
        not lease_lost
        and inner_heal_rounds == 0
        and auto_resume_count == 0
        and not codex_unelevated_fallback_used
    )


def _round_append_logs(
    *,
    inner_heal_rounds: int,
    auto_resume_count: int,
    fresh_fallback_round: bool,
) -> bool:
    """A session-less fallback opens a NEW events file even after auto-resume/inner-heal rounds."""
    return bool((inner_heal_rounds or auto_resume_count) and not fresh_fallback_round)


def _codex_spawn_fallback_breaker_skipped(
    *,
    agent_id: str,
    sandbox_mode: str,
    failure_kind: FailureKind,
    failure_detail: str,
    spawn_error_seen: bool,
    fallback_used: bool,
    fallback_active: bool,
    workspace_refused: bool,
    use_resume_delta: bool = False,
) -> bool:
    """True when a spawn-error fallback was skipped only for budget/lease/selfcheck, not workspace safety."""
    return (
        IS_WINDOWS
        and agent_id == "codex"
        and sandbox_mode == SANDBOX_NATIVE
        and failure_kind == FailureKind.SANDBOX_BROKEN
        and (failure_detail.startswith("windows_sandbox:windows_sandbox_spawn_error") or spawn_error_seen)
        and not fallback_used
        and not fallback_active
        and not workspace_refused
        and not use_resume_delta
    )


def _codex_unelevated_configured(env: Mapping[str, str]) -> bool:
    codex_home = _codex_home(env)
    try:
        with (codex_home / "config.toml").open("rb") as stream:
            config = tomllib.load(stream)
    except (OSError, ValueError):
        return False
    windows = config.get("windows")
    if not isinstance(windows, dict):
        return False
    setting = windows.get("sandbox")
    return isinstance(setting, str) and setting.strip().casefold() == "unelevated"


def compute_failure_signature(
    *,
    failure_kind: FailureKind,
    checks: list[VerificationCheckResult],
    newly_failed_cases: list[str],
    test_tampering: bool,
    scope_violations: list[str],
    revert_failures: list[str],
    reparse_violations: list[str],
    head_moved: bool,
) -> str:
    """Deterministic 12-char root-cause fingerprint of an attempt ("" for success / infra / transient failures).

    Two attempts with the same signature failed for the same observable reason (same failure kind, same failed
    checks / test cases, same guard violations); free-text details (timings, paths, PIDs) are deliberately excluded.
    """
    if failure_kind in _NON_ROOT_CAUSE_KINDS:
        return ""
    failed_checks = sorted({str(c.id) for c in (checks or []) if not c.passed})
    if (
        failure_kind == FailureKind.NONE
        and not failed_checks
        and not test_tampering
        and not revert_failures
        and not reparse_violations
        and not head_moved
    ):
        return ""
    payload = [
        failure_kind.value,
        failed_checks,
        sorted(str(c) for c in (newly_failed_cases or []))[:8],
        bool(test_tampering),
        sorted(str(v) for v in (scope_violations or []))[:8],
        sorted(str(v) for v in (revert_failures or []))[:8],
        bool(reparse_violations),
        bool(head_moved),
    ]
    canonical_payload = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    return hashlib.sha1(canonical_payload.encode("utf-8")).hexdigest()[:12]


# ── Feature detection helpers (peer tracks may land independently) ─────────────


def _supported_kwargs(fn: Callable[..., Any], **candidates: Any) -> dict[str, Any]:
    """Keep only keyword arguments `fn` accepts (all of them if it takes `**kwargs`)."""
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return {}
    if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return dict(candidates)
    return {k: v for k, v in candidates.items() if k in params}


def _observed(**fields: Any) -> ObservedReport:
    """Build an ObservedReport, dropping fields an older contract does not know about."""
    known = getattr(ObservedReport, "model_fields", {})
    return ObservedReport(**{k: v for k, v in fields.items() if not known or k in known})


def _is_snapshot_disk_full(exc: OSError) -> bool:
    """True for disk-full / quota-exhausted OS errors on POSIX and Windows."""
    return exc.errno in (errno.ENOSPC, errno.EDQUOT) or getattr(exc, "winerror", None) in (39, 112, 1295)


def _make_snapshot_staging_dir(parent: Path, prefix: str) -> Path:
    """Create a staging directory, translating disk-full errors into `WorkspaceSnapshotError`."""
    try:
        return Path(tempfile.mkdtemp(prefix=prefix, dir=str(parent)))
    except OSError as exc:
        if _is_snapshot_disk_full(exc):
            raise WorkspaceSnapshotError(
                f"Disk full while preparing baseline staging in '{parent}': {exc}"
            ) from exc
        raise


def _positive_int(value: Any, default: int) -> int:
    try:
        val = int(value)
    except (TypeError, ValueError):
        return default
    return val if val > 0 else default


def load_concurrency_config(paths: OhBrosPaths) -> dict[str, Any]:
    """Read `preferences.yaml` `concurrency:` with safe defaults (env `OH_BROS_LEASE_WAIT_TIMEOUT_S` wins)."""
    try:
        prefs = load_yaml_file(paths.config_dir / "preferences.yaml")
    except Exception:  # corrupt preferences never block execution
        prefs = {}
    raw = prefs.get("concurrency") if isinstance(prefs, dict) else None
    raw = raw if isinstance(raw, dict) else {}
    cfg: dict[str, Any] = dict(CONCURRENCY_DEFAULTS)
    cfg["max_global"] = _positive_int(raw.get("max_global"), CONCURRENCY_DEFAULTS["max_global"])
    cfg["max_per_account"] = _positive_int(raw.get("max_per_account"), CONCURRENCY_DEFAULTS["max_per_account"])
    cfg["max_worktree_pool"] = _positive_int(raw.get("max_worktree_pool"), CONCURRENCY_DEFAULTS["max_worktree_pool"])
    try:
        cfg["lease_wait_timeout_s"] = max(0.0, float(raw.get("lease_wait_timeout_s", CONCURRENCY_DEFAULTS["lease_wait_timeout_s"])))
    except (TypeError, ValueError):
        cfg["lease_wait_timeout_s"] = float(CONCURRENCY_DEFAULTS["lease_wait_timeout_s"])
    per_channel: dict[str, int] = {}
    if isinstance(raw.get("per_channel"), dict):
        for key, val in raw["per_channel"].items():
            limit = _positive_int(val, 0)
            if isinstance(key, str) and limit > 0:
                per_channel[key] = limit
    cfg["per_channel"] = per_channel
    env_timeout = os.environ.get("OH_BROS_LEASE_WAIT_TIMEOUT_S")
    if env_timeout is not None and env_timeout.strip() != "":
        try:
            cfg["lease_wait_timeout_s"] = max(0.0, float(env_timeout))
        except ValueError:
            pass
    cfg["max_per_account"] = min(cfg["max_global"], cfg["max_per_account"])
    return cfg


def effective_channel_limit(cfg: dict[str, Any], bucket_key: str, agent_max: int | None = None) -> int:
    """`min(max_global, *declared limits)`; falls back to `max_per_account` when nothing is declared."""
    declared: list[int] = []
    if agent_max and int(agent_max) > 0:
        declared.append(int(agent_max))
    per_channel = cfg.get("per_channel") or {}
    if bucket_key in per_channel:
        declared.append(int(per_channel[bucket_key]))
    if not declared:
        declared.append(int(cfg["max_per_account"]))
    return max(1, min(int(cfg["max_global"]), *declared))


def resolve_bucket_key(task_row: dict[str, Any], agent: AgentRecord | None, agent_id: str) -> str:
    """THE canonical channel key shared by the FIFO lease queue and the channel circuit breaker."""
    stored = task_row.get("provider_channel")
    if stored:
        return str(stored)
    provider = task_row.get("provider") or (agent.vendor if agent else agent_id)
    account_fp = task_row.get("account_fingerprint") or (agent.account_fingerprint if agent else "default") or "default"
    raw_channel = agent.provider_channel if (agent and agent.provider_channel not in (None, "", "default")) else None
    if _resolve_channel_key is not None:
        try:
            return str(_resolve_channel_key(str(provider), str(account_fp), raw_channel))
        except Exception:
            pass
    return raw_channel or f"{provider}:{account_fp}"


def _channel_key_for(bucket_key: str, agent: AgentRecord) -> str:
    if _channel_breaker_key is not None:
        try:
            n_required = sum(
                1 for p in inspect.signature(_channel_breaker_key).parameters.values()
                if p.default is inspect.Parameter.empty
                and p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            )
            if n_required <= 1:
                return _channel_breaker_key(bucket_key)
            return _channel_breaker_key(agent.agent_id, bucket_key, agent.account_fingerprint)
        except Exception:
            pass
    return account_breaker_key(agent.vendor, agent.account_fingerprint)


# ── Small helpers ─────────────────────────────────────────────────────────────


def _build_digest(result: TaskExecutionResult) -> str:
    obs = result.observed
    checks_part = ""
    if obs.checks:
        passed = sum(1 for c in obs.checks if c.passed)
        checks_part = f" checks={passed}/{len(obs.checks)}"
    files_n = len(set(obs.diff_files) | set(obs.untracked_files))
    viol_part = f" REVERTED={len(obs.reverted_violations)}" if obs.reverted_violations else ""
    tamp_part = " TEST_TAMPERING!" if obs.test_tampering_detected else ""
    fail_part = f" fail={obs.failure_kind.value}" if obs.failure_kind != FailureKind.NONE else ""
    cs = " ".join(str(result.claimed.status or "").split())[:24]
    cs_part = f" cs={cs}" if cs and cs not in ("done", "unknown") else ""
    budget_part = ""
    tool_budget = obs.tool_budget
    if tool_budget is not None and tool_budget.mode != "disabled":
        if tool_budget.mode == "adaptive":
            budget_part = (
                f" budget=work:{tool_budget.work_quarters / 4:.1f}/{tool_budget.step_limit}"
                f" raw:{tool_budget.raw_calls}/{tool_budget.raw_limit}"
            )
        else:
            budget_part = f" budget=strict:{tool_budget.raw_calls}/{tool_budget.raw_limit}"
    summary = " ".join((result.claimed.summary or obs.failure_detail or "").split())[:150]
    line = (
        f"[oh-bros] task={result.task_id} attempt={result.attempt} agent={obs.agent_id} "
        f"state={result.state.value} dur={obs.duration_s:.1f}s files={files_n}"
        f"{checks_part}{viol_part}{tamp_part}{fail_part}{cs_part}{budget_part} | {summary}"
    )
    encoded = line.encode("utf-8")
    if len(encoded) > 512:
        line = encoded[:508].decode("utf-8", errors="ignore") + "..."
    return line


def _collect_all_checks_and_frozen(brief: TaskBrief, contract: ProjectContract) -> tuple[list[AcceptanceCriterion], list[str]]:
    checks, paths = merge_effective_checks(brief.acceptance_criteria, contract, scope_paths=brief.write_scope,
                                           include_project_checks=brief.access != AccessMode.READ_ONLY)
    return checks, list(dict.fromkeys([*brief.frozen_paths, *paths]))


def _review_pack_has_diff(review_meta: Mapping[str, str]) -> bool:
    """Skip fallback unless the metadata positively identifies an empty blind pack."""
    return not (
        review_meta.get("diff_sha256", "") == _EMPTY_DIFF_SHA256
        and review_meta.get("context_chars", "0").strip() in ("", "0")
        and review_meta.get("truncated", "false").strip().lower() in ("", "false")
        and review_meta.get("diff_truncated", "false").strip().lower() in ("", "false")
        and review_meta.get("omitted_files", "[]").strip() in ("", "[]")
    )


def _prepare_context_pack_brief(
    brief: TaskBrief, *, review_meta: Mapping[str, str], all_checks: Sequence[AcceptanceCriterion],
    work_dir: Path,
) -> TaskBrief | None:
    if brief.role != TaskRole.VERIFY_REVIEW:
        return brief
    if brief.review_target and _review_pack_has_diff(review_meta):
        return None
    if brief.files or brief.write_scope:
        return brief
    if brief.review_paths:
        return brief.model_copy(update={"files": list(brief.review_paths)})
    if not any((c.check or "").strip() for c in all_checks):
        return None
    # Only checks that actually reference a repo file can supply pack content; a prose-only review
    # check (e.g. `python -c ...`) has nothing to pack.
    resolved = work_dir.resolve()
    return brief if _extract_check_referenced_files(
        work_dir, resolved, all_checks, exclude=set(), allowed_paths=[]
    ) else None


def _budget_violations(brief: TaskBrief, stats: tuple[int, int, int]) -> list[str]:
    limits = (brief.max_changed_lines, 2 * brief.max_changed_lines, brief.max_changed_files)
    return [f"{name}={actual} exceeds {limit}" for name, actual, limit in
            zip(("non_test_lines", "total_lines", "total_files"), stats, limits) if limit is not None and actual > limit]


@contextmanager
def _file_mutex(lock_file: Path) -> Iterator[None]:
    """Cross-process mutex released automatically if the holder dies."""
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(str(lock_file), timeout=300)) as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield
        finally:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass


def _read_link_target(path: Path) -> str:
    try:
        target = os.readlink(path)
        return target if target else "<reparse>"
    except OSError:
        return "<reparse>"


def _capture_baseline_symlinks(
    project_root: Path,
    extra_excludes: Iterable[str] | None = None,
) -> dict[str, str]:
    """Capture pre-existing symlinks/junctions in `project_root` (`{rel_posix: target_or_reparse}`)."""
    symlinks: dict[str, str] = {}
    if not project_root.is_dir():
        return symlinks
    exclude_patterns = [
        str(pat).replace("\\", "/").strip().removeprefix("./").strip("/")
        for pat in (extra_excludes or ())
        if str(pat).strip()
    ]
    for dirpath, dirnames, filenames in os.walk(project_root, followlinks=False):
        directory = Path(dirpath)
        for name in list(dirnames):
            name_cmp = name.casefold() if IS_WINDOWS else name
            if name_cmp in _NON_GIT_BASELINE_SKIP_DIRS:
                dirnames.remove(name)
                continue
            full = directory / name
            rel = full.relative_to(project_root).as_posix()
            if exclude_patterns and path_matches_any(rel, exclude_patterns, basename_fallback=True):
                dirnames.remove(name)
                continue
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                is_link = False
            if is_link:
                dirnames.remove(name)
                symlinks[rel] = _read_link_target(full)
        for name in filenames:
            full = directory / name
            rel = full.relative_to(project_root).as_posix()
            if exclude_patterns and path_matches_any(rel, exclude_patterns, basename_fallback=True):
                continue
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                is_link = False
            if is_link:
                symlinks[rel] = _read_link_target(full)
    return dict(sorted(symlinks.items()))


def _ensure_run_baseline_snapshot(
    run_dir: Path,
    project_root: Path,
    *,
    paths: OhBrosPaths | None = None,
    extra_excludes: Iterable[str] | None = None,
    max_bytes: int | None = None,
    max_files: int | None = None,
    min_free_bytes: int | None = None,
) -> Path:
    """Atomically create the run's immutable non-Git baseline (cross-process locked + preflight guarded)."""
    try:
        run_resolved = run_dir.resolve()
        project_resolved = project_root.resolve()
    except OSError as exc:
        raise WorkspaceSnapshotError(
            f"Refusing baseline snapshot with unresolvable run/project path: {exc}"
        ) from exc
    if (
        run_resolved == project_resolved
        or run_resolved.is_relative_to(project_resolved)
        or project_resolved.is_relative_to(run_resolved)
    ):
        raise WorkspaceSnapshotError(
            f"Refusing baseline snapshot: run directory '{run_dir}' overlaps project root '{project_root}'."
        )
    baseline = run_dir / "baseline_snapshot"
    if baseline.is_dir():
        return baseline
    lock_file = (
        paths.data_dir / "workspace_locks" / f"baseline-{run_dir.name}.sqlite"
        if paths is not None
        else run_dir / ".baseline.lock.sqlite"
    )
    try:
        with _file_mutex(lock_file):
            if baseline.is_dir():
                return baseline
            preflight_snapshot_budget(
                project_root,
                run_dir,
                extra_excludes=extra_excludes,
                max_bytes=max_bytes,
                max_files=max_files,
                min_free_bytes=min_free_bytes,
                copies=1,
            )
            try:
                run_dir.mkdir(parents=True, exist_ok=True)
            except OSError as exc:
                if _is_snapshot_disk_full(exc):
                    raise WorkspaceSnapshotError(
                        f"Disk full while creating run directory '{run_dir}': {exc}"
                    ) from exc
                raise
            tmp = run_dir / f".baseline_snapshot.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
            try:
                copy_tree_without_links(
                    project_root,
                    tmp,
                    extra_excludes=extra_excludes,
                    max_bytes=max_bytes,
                    max_files=max_files,
                )
                symlinks_map = _capture_baseline_symlinks(project_root, extra_excludes=extra_excludes)
                symlinks_file = run_dir / "baseline_symlinks.json"
                try:
                    write_text_atomic(
                        symlinks_file,
                        json.dumps(symlinks_map, ensure_ascii=False, sort_keys=True),
                    )
                except OSError as exc:
                    if _is_snapshot_disk_full(exc):
                        raise WorkspaceSnapshotError(
                            f"Disk full while publishing baseline symlinks '{symlinks_file}': {exc}"
                        ) from exc
                    raise
                try:
                    os.rename(tmp, baseline)
                except OSError as exc:
                    if _is_snapshot_disk_full(exc):
                        raise WorkspaceSnapshotError(
                            f"Disk full while publishing baseline snapshot '{baseline}': {exc}"
                        ) from exc
                    if not baseline.is_dir():
                        raise
            finally:
                if tmp.exists():
                    shutil.rmtree(tmp, ignore_errors=True)
    except sqlite3.OperationalError as exc:
        raise WorkspaceSnapshotError(
            f"Timed out or failed acquiring baseline snapshot lock '{lock_file}': {exc}"
        ) from exc
    return baseline


def _adapter_supports_direct_read_only(agent: AgentRecord, paths: OhBrosPaths) -> tuple[bool, str]:
    """True when the resolved CLI adapter enforces read-only mode without an isolated directory copy.

    Capability is declared by the adapter instance (`capabilities.direct_read_only`), including custom
    aliases that wrap a built-in adapter. Custom `generic_cli` agents qualify only when
    `read_only_args` is a non-empty list of non-blank strings; unsandboxed custom CLIs stay fail-closed.
    """
    kind = str(agent.adapter or agent.agent_id)
    try:
        adapter = get_adapter(
            agent.agent_id, paths=paths, **_supported_kwargs(get_adapter, adapter_kind=agent.adapter),
        )
    except KeyError:
        return False, f"unsupported_adapter:{kind}"
    if isinstance(adapter, GenericCLIAdapter):
        if adapter_declares_direct_read_only(adapter):
            return True, "generic_cli_explicit_read_only_args"
        return False, "generic_cli_without_read_only_args"
    adapter_id = str(getattr(adapter, "agent_id", "") or "").strip() or kind
    if not adapter_declares_direct_read_only(adapter):
        return False, f"unsupported_adapter:{kind}"
    if kind == adapter_id:
        return True, f"builtin_readonly_sandbox:{adapter_id}"
    return True, f"custom_builtin_readonly_sandbox:{adapter_id}"


def _expand_dependency_ancestors(
    ledger: Ledger, run_id: str, direct_deps: Sequence[str]
) -> list[str]:
    """Expand `direct_deps` transitively across same-run ancestor tasks (cycle-safe, order-preserving)."""
    ordered: list[str] = []
    visited: set[str] = set()
    queue: list[str] = [str(dep) for dep in direct_deps if isinstance(dep, str) and dep]
    get_task = getattr(ledger, "get_task", None)
    idx = 0
    while idx < len(queue):
        dep_id = queue[idx]
        idx += 1
        if dep_id in visited:
            continue
        visited.add(dep_id)
        ordered.append(dep_id)
        if not callable(get_task):
            continue
        try:
            dep_row = get_task(dep_id)
        except Exception:
            continue
        if not isinstance(dep_row, dict):
            continue
        dep_run_id = dep_row.get("run_id")
        if run_id and dep_run_id is not None and str(dep_run_id) != run_id:
            continue
        parent_deps: Any = None
        raw_deps = dep_row.get("depends_on_json")
        if isinstance(raw_deps, (str, bytes, bytearray)):
            try:
                parent_deps = json.loads(raw_deps)
            except (TypeError, ValueError):
                parent_deps = None
        elif isinstance(raw_deps, list):
            parent_deps = raw_deps
        if not isinstance(parent_deps, list):
            raw_brief = dep_row.get("brief_json")
            if isinstance(raw_brief, (str, bytes, bytearray)):
                try:
                    parsed_brief = json.loads(raw_brief)
                    if isinstance(parsed_brief, dict) and isinstance(parsed_brief.get("depends_on"), list):
                        parent_deps = parsed_brief["depends_on"]
                except (TypeError, ValueError):
                    parent_deps = None
        if isinstance(parent_deps, list):
            for parent_id in parent_deps:
                if isinstance(parent_id, str) and parent_id and parent_id not in visited:
                    queue.append(parent_id)
    return ordered


def _non_git_integration_budget_excludes(
    contract: ProjectContract, *, is_read_only: bool
) -> list[str]:
    if is_read_only:
        return list(_NON_GIT_INTEGRATION_EXCLUDES)
    excludes = list(contract.snapshot_exclude)
    for marker in _NON_GIT_INTEGRATION_EXCLUDES:
        if marker not in excludes:
            excludes.append(marker)
    return excludes


def _matches_excluded_snapshot_entry(
    name: str,
    rel_posix: str,
    patterns: tuple[str, ...],
    *,
    is_top: bool,
    is_dir: bool,
) -> bool:
    if is_dir:
        name_cmp = name.casefold() if IS_WINDOWS else name
        if name_cmp in _NON_GIT_BASELINE_SKIP_DIRS:
            return True
    if _is_excluded(name, rel_posix, patterns, is_top=is_top):
        return True
    if is_dir:
        for pat in patterns:
            if pat.endswith("/**"):
                prefix = pat[:-3].rstrip("/")
                if prefix and path_matches_pattern(rel_posix, prefix):
                    return True
    return False


def _sha256_regular_file_nofollow_bounded(
    path: Path,
    root_resolved: Path,
    *,
    max_remaining_bytes: int,
    root_for_error: Path,
    eff_max_bytes: int,
) -> tuple[str, int]:
    """Hash a regular file via nofollow/handle-bound open while enforcing a byte budget during reads."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    if sys.platform != "win32":
        flags |= getattr(os, "O_NONBLOCK", 0)
    fd = os.open(path, flags)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(errno.EINVAL, "not a regular file", os.fspath(path))
        if sys.platform == "win32":
            final_path = _win32_final_path_for_fd(fd)
            if not final_path:
                raise OSError(errno.EPERM, "cannot resolve the open handle path", os.fspath(path))
            try:
                contained = Path(final_path).resolve().is_relative_to(root_resolved)
            except (OSError, ValueError):
                contained = False
            if not contained:
                raise OSError(errno.EPERM, "file escapes the snapshot root", os.fspath(path))
            if not os.path.samestat(st, os.lstat(path)):
                raise OSError(errno.EPERM, "descriptor no longer matches the path", os.fspath(path))
        digest = hashlib.sha256()
        read_total = 0
        while True:
            remaining = max_remaining_bytes - read_total
            chunk_size = min(1024 * 1024, max(1, remaining + 1))
            chunk = os.read(fd, chunk_size)
            if not chunk:
                break
            read_total += len(chunk)
            if read_total > max_remaining_bytes:
                raise WorkspaceSnapshotError(
                    f"Aborted non-Git snapshot hash of '{root_for_error}': size exceeded limit "
                    f"({eff_max_bytes} bytes)."
                )
            digest.update(chunk)
        return digest.hexdigest(), read_total
    finally:
        os.close(fd)


def _bounded_filtered_snapshot_hashes_posix(
    root: Path,
    patterns: tuple[str, ...],
    *,
    eff_max_files: int,
    eff_max_bytes: int,
) -> dict[str, str]:
    hashes: dict[str, str] = {}
    o_nofollow = getattr(os, "O_NOFOLLOW", 0)
    o_directory = getattr(os, "O_DIRECTORY", 0)
    o_cloexec = getattr(os, "O_CLOEXEC", 0)
    o_nonblock = getattr(os, "O_NONBLOCK", 0)
    dir_flags = os.O_RDONLY | o_directory | o_nofollow | o_cloexec
    file_flags = os.O_RDONLY | o_nofollow | o_nonblock | o_cloexec
    scandir_fn: Any = os.scandir
    file_count = 0
    total_bytes = 0

    def _walk_fd(dir_fd: int, rel_prefix: str, *, is_top: bool) -> None:
        nonlocal file_count, total_bytes
        with scandir_fn(dir_fd) as it:
            names = sorted(entry.name for entry in it)
        for name in names:
            rel = f"{rel_prefix}/{name}" if rel_prefix else name
            st = os.lstat(name, dir_fd=dir_fd)
            if stat.S_ISLNK(st.st_mode):
                continue
            if stat.S_ISDIR(st.st_mode):
                if _matches_excluded_snapshot_entry(name, rel, patterns, is_top=is_top, is_dir=True):
                    continue
                child_fd = os.open(name, dir_flags, dir_fd=dir_fd)
                try:
                    _walk_fd(child_fd, rel, is_top=False)
                finally:
                    os.close(child_fd)
            elif stat.S_ISREG(st.st_mode):
                if _matches_excluded_snapshot_entry(name, rel, patterns, is_top=is_top, is_dir=False):
                    continue
                file_count += 1
                if file_count > eff_max_files:
                    raise WorkspaceSnapshotError(
                        f"Aborted non-Git snapshot hash of '{root}': file count exceeded limit "
                        f"({eff_max_files} files)."
                    )
                if total_bytes + int(st.st_size) > eff_max_bytes:
                    raise WorkspaceSnapshotError(
                        f"Aborted non-Git snapshot hash of '{root}': size exceeded limit "
                        f"({eff_max_bytes} bytes)."
                    )
                fd = os.open(name, file_flags, dir_fd=dir_fd)
                try:
                    fst = os.fstat(fd)
                    if not stat.S_ISREG(fst.st_mode):
                        continue
                    digest = hashlib.sha256()
                    while True:
                        remaining = eff_max_bytes - total_bytes
                        chunk_size = min(1024 * 1024, max(1, remaining + 1))
                        chunk = os.read(fd, chunk_size)
                        if not chunk:
                            break
                        total_bytes += len(chunk)
                        if total_bytes > eff_max_bytes:
                            raise WorkspaceSnapshotError(
                                f"Aborted non-Git snapshot hash of '{root}': size exceeded limit "
                                f"({eff_max_bytes} bytes)."
                            )
                        digest.update(chunk)
                    hashes[rel] = digest.hexdigest()
                finally:
                    os.close(fd)

    root_fd = os.open(root, dir_flags)
    try:
        _walk_fd(root_fd, "", is_top=True)
    finally:
        os.close(root_fd)
    return hashes


def _bounded_filtered_snapshot_hashes_windows(
    root: Path,
    patterns: tuple[str, ...],
    *,
    eff_max_files: int,
    eff_max_bytes: int,
    strict_root: bool = False,
) -> dict[str, str]:
    hashes: dict[str, str] = {}
    if is_reparse_or_symlink(root):
        if strict_root:
            raise WorkspaceSnapshotError(f"Refusing symlink/reparse snapshot directory '{root}'.")
        return hashes
    root_resolved = root.resolve(strict=True)
    file_count = 0
    total_bytes = 0
    stack: list[tuple[Path, str, bool]] = [(root, "", True)]

    while stack:
        cur_dir, rel_prefix, is_top = stack.pop()
        with os.scandir(cur_dir) as it:
            items = sorted(((entry.name, Path(entry.path)) for entry in it), key=lambda pair: pair[0])
        subdirs: list[tuple[Path, str, bool]] = []
        for name, entry_path in items:
            rel = f"{rel_prefix}/{name}" if rel_prefix else name
            if is_reparse_or_symlink(entry_path):
                continue
            st = os.lstat(entry_path)
            if stat.S_ISLNK(st.st_mode):
                continue
            if stat.S_ISDIR(st.st_mode):
                if _matches_excluded_snapshot_entry(name, rel, patterns, is_top=is_top, is_dir=True):
                    continue
                if not entry_path.resolve(strict=True).is_relative_to(root_resolved):
                    raise OSError(errno.EPERM, "directory escapes snapshot root", os.fspath(entry_path))
                subdirs.append((entry_path, rel, False))
            elif stat.S_ISREG(st.st_mode):
                if _matches_excluded_snapshot_entry(name, rel, patterns, is_top=is_top, is_dir=False):
                    continue
                if not entry_path.resolve(strict=True).is_relative_to(root_resolved):
                    raise OSError(errno.EPERM, "file escapes snapshot root", os.fspath(entry_path))
                file_count += 1
                if file_count > eff_max_files:
                    raise WorkspaceSnapshotError(
                        f"Aborted non-Git snapshot hash of '{root}': file count exceeded limit "
                        f"({eff_max_files} files)."
                    )
                if total_bytes + int(st.st_size) > eff_max_bytes:
                    raise WorkspaceSnapshotError(
                        f"Aborted non-Git snapshot hash of '{root}': size exceeded limit "
                        f"({eff_max_bytes} bytes)."
                    )
                file_hash, read_bytes = _sha256_regular_file_nofollow_bounded(
                    entry_path,
                    root_resolved,
                    max_remaining_bytes=eff_max_bytes - total_bytes,
                    root_for_error=root,
                    eff_max_bytes=eff_max_bytes,
                )
                total_bytes += read_bytes
                hashes[rel] = file_hash
        for sub in reversed(subdirs):
            stack.append(sub)
    return hashes


def _bounded_filtered_snapshot_hashes(
    root: Path,
    *,
    exclude_patterns: Sequence[str] = (),
    max_files: int | None = None,
    max_bytes: int | None = None,
    strict_root: bool = False,
) -> dict[str, str]:
    """Hash non-excluded regular files under `root` while enforcing file-count and byte-read budgets."""
    if is_reparse_or_symlink(root):
        if strict_root:
            raise WorkspaceSnapshotError(f"Refusing symlink/reparse snapshot directory '{root}'.")
        return {}
    if not os.path.lexists(root) or not root.is_dir():
        if strict_root:
            raise WorkspaceSnapshotError(f"Missing or invalid snapshot directory '{root}'.")
        return {}
    eff_max_files = (
        max_files
        if (max_files is not None and max_files > 0)
        else _env_int("OH_BROS_MAX_SNAPSHOT_FILES", DEFAULT_MAX_SNAPSHOT_FILES, minimum=1)
    )
    eff_max_bytes = (
        max_bytes
        if (max_bytes is not None and max_bytes > 0)
        else _env_int("OH_BROS_MAX_SNAPSHOT_BYTES", DEFAULT_MAX_SNAPSHOT_BYTES, minimum=1)
    )
    patterns = _normalize_excludes(exclude_patterns)
    if (
        sys.platform != "win32"
        and os.name != "nt"
        and hasattr(os, "O_NOFOLLOW")
        and hasattr(os, "O_DIRECTORY")
    ):
        return _bounded_filtered_snapshot_hashes_posix(
            root,
            patterns,
            eff_max_files=eff_max_files,
            eff_max_bytes=eff_max_bytes,
        )
    return _bounded_filtered_snapshot_hashes_windows(
        root,
        patterns,
        eff_max_files=eff_max_files,
        eff_max_bytes=eff_max_bytes,
        strict_root=strict_root,
    )


def _merge_integration_snapshot_excludes(exclude_patterns: Sequence[str]) -> list[str]:
    effective = list(exclude_patterns)
    for marker in _NON_GIT_INTEGRATION_EXCLUDES:
        if marker not in effective:
            effective.append(marker)
    return effective


_DEFAULT_MAX_MANIFEST_BYTES = 16 * 1024 * 1024


def _read_bounded_manifest_bytes(
    manifest_path: Path, *, max_bytes: int = _DEFAULT_MAX_MANIFEST_BYTES
) -> bytes:
    """Read `integration/manifest.json` via nofollow/handle-bound open with a hard byte cap."""
    if max_bytes < 1:
        raise ValueError("max_bytes must be positive")
    if is_reparse_or_symlink(manifest_path):
        raise WorkspaceSnapshotError(
            f"Refusing symlink/reparse integration manifest '{manifest_path}'."
        )
    st_pre = os.lstat(manifest_path)
    if stat.S_ISLNK(st_pre.st_mode):
        raise WorkspaceSnapshotError(
            f"Refusing symlink/reparse integration manifest '{manifest_path}'."
        )
    if not stat.S_ISREG(st_pre.st_mode):
        raise WorkspaceSnapshotError(
            f"Refusing non-regular integration manifest '{manifest_path}'."
        )
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    if sys.platform != "win32":
        flags |= getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_CLOEXEC", 0)
    try:
        fd = os.open(manifest_path, flags)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise WorkspaceSnapshotError(
                f"Refusing symlink/reparse integration manifest '{manifest_path}'."
            ) from exc
        raise
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise WorkspaceSnapshotError(
                f"Refusing non-regular integration manifest '{manifest_path}'."
            )
        if sys.platform == "win32":
            if is_reparse_or_symlink(manifest_path) or not os.path.samestat(st, os.lstat(manifest_path)):
                raise WorkspaceSnapshotError(
                    f"Refusing symlink/reparse integration manifest '{manifest_path}'."
                )
        if int(st.st_size) > max_bytes:
            raise WorkspaceSnapshotError(
                f"integration manifest exceeds size budget ({max_bytes} bytes): {manifest_path}"
            )
        chunks: list[bytes] = []
        total = 0
        while True:
            remaining = max_bytes - total
            chunk_size = min(1024 * 1024, remaining + 1)
            chunk = os.read(fd, chunk_size)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise WorkspaceSnapshotError(
                    f"integration manifest exceeds size budget ({max_bytes} bytes): {manifest_path}"
                )
            chunks.append(chunk)
        return b"".join(chunks)
    finally:
        os.close(fd)


def _normalize_bounded_rel(rel: str) -> str:
    norm = rel.replace("\\", "/") if (IS_WINDOWS and os.name == "nt") else rel
    while norm.startswith("./") or norm.startswith("/"):
        norm = norm[2:] if norm.startswith("./") else norm[1:]
    return norm.rstrip("/")


def _read_regular_file_bytes_bounded(
    root: Path,
    rel: str,
    *,
    max_remaining_bytes: int,
    eff_max_bytes: int,
) -> tuple[bytes | None, int]:
    """Read a regular non-symlink file beneath `root` via bounded chunks, enforcing `max_remaining_bytes`."""
    norm = _normalize_bounded_rel(rel)
    if not norm:
        return None, 0
    parts = norm.split("/")
    if any(p in ("", ".", "..") for p in parts):
        return None, 0
    if max_remaining_bytes < 0:
        raise WorkspaceSnapshotError(
            f"Aborted non-Git workspace diff read of '{root}': size exceeded limit ({eff_max_bytes} bytes)."
        )

    use_posix_dir_fd = (
        sys.platform != "win32"
        and os.name != "nt"
        and hasattr(os, "O_NOFOLLOW")
        and hasattr(os, "O_DIRECTORY")
    )
    fd: int | None = None
    full: Path | None = None
    root_resolved: Path | None = None
    if use_posix_dir_fd:
        dir_flags = (
            os.O_RDONLY
            | getattr(os, "O_DIRECTORY", 0)
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_CLOEXEC", 0)
        )
        file_flags = (
            os.O_RDONLY
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_NONBLOCK", 0)
            | getattr(os, "O_CLOEXEC", 0)
        )
        try:
            cur_fd = os.open(root, dir_flags)
        except (FileNotFoundError, NotADirectoryError):
            return None, 0
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                return None, 0
            raise
        try:
            for part in parts[:-1]:
                try:
                    next_fd = os.open(part, dir_flags, dir_fd=cur_fd)
                except (FileNotFoundError, NotADirectoryError):
                    return None, 0
                except OSError as exc:
                    if exc.errno == errno.ELOOP:
                        return None, 0
                    raise
                os.close(cur_fd)
                cur_fd = next_fd
            try:
                st_leaf = os.lstat(parts[-1], dir_fd=cur_fd)
            except (FileNotFoundError, NotADirectoryError):
                return None, 0
            if stat.S_ISLNK(st_leaf.st_mode) or not stat.S_ISREG(st_leaf.st_mode):
                return None, 0
            if int(st_leaf.st_size) > max_remaining_bytes:
                raise WorkspaceSnapshotError(
                    f"Aborted non-Git workspace diff read of '{root}': size exceeded limit ({eff_max_bytes} bytes)."
                )
            try:
                fd = os.open(parts[-1], file_flags, dir_fd=cur_fd)
            except (FileNotFoundError, NotADirectoryError):
                return None, 0
            except OSError as exc:
                if exc.errno == errno.ELOOP:
                    return None, 0
                raise
        finally:
            os.close(cur_fd)
    else:
        try:
            root_resolved = root.resolve(strict=True)
        except OSError:
            return None, 0
        cur = root
        for part in parts[:-1]:
            cur = cur / part
            try:
                st = os.lstat(cur)
            except (FileNotFoundError, NotADirectoryError):
                return None, 0
            if is_reparse_or_symlink(cur) or not stat.S_ISDIR(st.st_mode):
                return None, 0
        full = cur / parts[-1]
        try:
            st = os.lstat(full)
        except (FileNotFoundError, NotADirectoryError):
            return None, 0
        if is_reparse_or_symlink(full) or not stat.S_ISREG(st.st_mode):
            return None, 0
        if int(st.st_size) > max_remaining_bytes:
            raise WorkspaceSnapshotError(
                f"Aborted non-Git workspace diff read of '{root}': size exceeded limit ({eff_max_bytes} bytes)."
            )
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
        if sys.platform != "win32":
            flags |= getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_CLOEXEC", 0)
        try:
            fd = os.open(full, flags)
        except (FileNotFoundError, NotADirectoryError):
            return None, 0
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                return None, 0
            raise

    assert fd is not None
    try:
        fst = os.fstat(fd)
        if not stat.S_ISREG(fst.st_mode):
            return None, 0
        if sys.platform == "win32" and full is not None and root_resolved is not None:
            final_path = _win32_final_path_for_fd(fd)
            if not final_path:
                raise OSError(errno.EPERM, "cannot resolve the open handle path", os.fspath(full))
            try:
                contained = Path(final_path).resolve().is_relative_to(root_resolved)
            except (OSError, ValueError):
                contained = False
            if not contained:
                raise OSError(errno.EPERM, "file escapes the snapshot root", os.fspath(full))
            if not os.path.samestat(fst, os.lstat(full)):
                raise OSError(errno.EPERM, "descriptor no longer matches the path", os.fspath(full))
        if int(fst.st_size) > max_remaining_bytes:
            raise WorkspaceSnapshotError(
                f"Aborted non-Git workspace diff read of '{root}': size exceeded limit ({eff_max_bytes} bytes)."
            )
        chunks: list[bytes] = []
        total = 0
        while True:
            remaining = max_remaining_bytes - total
            chunk_size = min(1024 * 1024, max(1, remaining + 1))
            chunk = os.read(fd, chunk_size)
            if not chunk:
                break
            total += len(chunk)
            if total > max_remaining_bytes:
                raise WorkspaceSnapshotError(
                    f"Aborted non-Git workspace diff read of '{root}': size exceeded limit ({eff_max_bytes} bytes)."
                )
            chunks.append(chunk)
        return b"".join(chunks), total
    finally:
        os.close(fd)


def _absolute_read_paths(read_paths: Sequence[str], work_dir: Path) -> list[str]:
    """Resolve relative CLI read receipts against the reviewer's own worktree.

    A relative receipt is only meaningful inside the tree the CLI actually ran in. Converting it to
    an absolute path BEFORE evidence evaluation lets the reviewed-tree `expected_root` reject reads
    that physically belong to the reviewer's base-commit worktree rather than the reviewed
    integration/target worktree.
    """
    resolved: list[str] = []
    for raw in read_paths:
        text = str(raw).strip()
        if not text:
            continue
        candidate = Path(os.path.expanduser(text))
        if not candidate.is_absolute():
            candidate = Path(work_dir) / candidate
        resolved.append(os.path.abspath(str(candidate)))
    return resolved


def _compute_bounded_workspace_diff_sha256(
    work_dir: Path,
    digest_paths: Sequence[str],
    *,
    hashed_files: dict[str, str],
    reparse_violations: set[str],
    remaining_bytes: int,
    eff_max_bytes: int,
) -> str:
    """Compute canonical `compute_workspace_diff_sha256` format without unbounded `read_bytes()`."""
    hasher = hashlib.sha256()
    norm_paths = sorted({_normalize_bounded_rel(p) for p in digest_paths if _normalize_bounded_rel(p)})
    rem = remaining_bytes
    for rel in norm_paths:
        parts = rel.split("/")
        if not rel or any(p in ("", ".", "..") for p in parts):
            kind, token = "invalid", "<invalid>"
        elif rel in reparse_violations:
            kind, token = "reparse", "<reparse>"
        elif rel in hashed_files:
            kind, token = "file", hashed_files[rel]
        else:
            cur = work_dir
            kind = ""
            token = ""
            for part in parts[:-1]:
                cur = cur / part
                try:
                    os.lstat(cur)
                except (FileNotFoundError, NotADirectoryError):
                    kind, token = "deleted", "<deleted>"
                    break
                if is_reparse_or_symlink(cur):
                    kind, token = "reparse", "<reparse>"
                    break
            if not kind:
                full = cur / parts[-1]
                try:
                    st = os.lstat(full)
                except (FileNotFoundError, NotADirectoryError):
                    kind, token = "deleted", "<deleted>"
                else:
                    if is_reparse_or_symlink(full):
                        kind, token = "reparse", "<reparse>"
                    elif stat.S_ISREG(st.st_mode):
                        raw, nbytes = _read_regular_file_bytes_bounded(
                            work_dir, rel, max_remaining_bytes=rem, eff_max_bytes=eff_max_bytes
                        )
                        rem -= nbytes
                        if raw is None:
                            kind, token = "deleted", "<deleted>"
                        else:
                            kind, token = "file", hashlib.sha256(raw).hexdigest()
                    elif stat.S_ISDIR(st.st_mode):
                        kind, token = "dir", "<dir>"
                    else:
                        kind, token = "other", "<other>"
        rel_bytes = rel.encode("utf-8")
        hasher.update(f"{len(rel_bytes)}:".encode("ascii"))
        hasher.update(rel_bytes)
        hasher.update(b"\0")
        hasher.update(kind.encode("ascii"))
        hasher.update(b"\0")
        hasher.update(token.encode("ascii"))
        hasher.update(b"\n")
    return hasher.hexdigest()


def _observe_bounded_non_git_workspace(
    ws: PreparedWorkspace,
    *,
    read_only: bool,
    write_scope: list[str],
    exclude_patterns: Sequence[str],
    max_files: int | None,
    max_bytes: int | None,
    preflight_dest_parent: Path,
) -> WorkspaceObservation:
    """Observe changes in a resumed non-Git workspace using the exact same exclude rules & budget."""
    eff_max_bytes = (
        max_bytes
        if (max_bytes is not None and max_bytes > 0)
        else _env_int("OH_BROS_MAX_SNAPSHOT_BYTES", DEFAULT_MAX_SNAPSHOT_BYTES, minimum=1)
    )
    obs = WorkspaceObservation()
    obs.reparse_violations = scan_reparse_points(
        ws.work_dir,
        ws.allowed_reparse,
        allowed_targets=dict(ws.allowed_reparse_targets),
        allowed_identities=ws.allowed_reparse_target_identities or None,
    )
    preflight_snapshot_budget(
        ws.work_dir,
        preflight_dest_parent,
        extra_excludes=exclude_patterns,
        max_bytes=max_bytes,
        max_files=max_files,
        copies=1,
        min_free_bytes=0,
    )
    after = _bounded_filtered_snapshot_hashes(
        ws.work_dir,
        exclude_patterns=exclude_patterns,
        max_files=max_files,
        max_bytes=max_bytes,
    )
    before = ws.baseline_hashes
    eff_baseline_dir = ws.baseline_dir
    remaining_diff_bytes = eff_max_bytes
    for rel, h in after.items():
        if rel not in before:
            obs.untracked_files.append(rel)
            after_bytes, an = _read_regular_file_bytes_bounded(
                ws.work_dir,
                rel,
                max_remaining_bytes=remaining_diff_bytes,
                eff_max_bytes=eff_max_bytes,
            )
            remaining_diff_bytes -= an
            add_n, rem_n = _diff_line_counts(None, after_bytes)
            obs.added_lines += add_n
            obs.removed_lines += rem_n
        elif before[rel] != h:
            obs.diff_files.append(rel)
            if eff_baseline_dir is not None:
                before_bytes, bn = _read_regular_file_bytes_bounded(
                    eff_baseline_dir,
                    rel,
                    max_remaining_bytes=remaining_diff_bytes,
                    eff_max_bytes=eff_max_bytes,
                )
                remaining_diff_bytes -= bn
                after_bytes, an = _read_regular_file_bytes_bounded(
                    ws.work_dir,
                    rel,
                    max_remaining_bytes=remaining_diff_bytes,
                    eff_max_bytes=eff_max_bytes,
                )
                remaining_diff_bytes -= an
                add_n, rem_n = _diff_line_counts(before_bytes, after_bytes)
                obs.added_lines += add_n
                obs.removed_lines += rem_n
    for rel in before:
        if rel not in after:
            obs.diff_files.append(rel)
            if eff_baseline_dir is not None:
                before_bytes, bn = _read_regular_file_bytes_bounded(
                    eff_baseline_dir,
                    rel,
                    max_remaining_bytes=remaining_diff_bytes,
                    eff_max_bytes=eff_max_bytes,
                )
                remaining_diff_bytes -= bn
                add_n, rem_n = _diff_line_counts(before_bytes, None)
                obs.added_lines += add_n
                obs.removed_lines += rem_n

    all_touched = sorted(set(obs.diff_files) | set(obs.untracked_files))
    digest_paths = sorted(set(all_touched) | set(obs.reparse_violations))
    obs.diff_sha256 = _compute_bounded_workspace_diff_sha256(
        ws.work_dir,
        digest_paths,
        hashed_files=after,
        reparse_violations={_normalize_bounded_rel(p) for p in obs.reparse_violations},
        remaining_bytes=remaining_diff_bytes,
        eff_max_bytes=eff_max_bytes,
    )
    if read_only:
        obs.scope_violations = all_touched
    elif write_scope:
        obs.scope_violations = [
            p for p in all_touched if not any(path_matches_pattern(p, pat) for pat in write_scope)
        ]
    return obs


def _non_git_integration_snapshot_digest(
    run_dir: Path,
    int_snap: Path,
    *,
    exclude_patterns: Sequence[str] = (),
    max_files: int | None = None,
    max_bytes: int | None = None,
) -> str:
    """Compute a deterministic digest of a non-Git integration snapshot and its manifest."""
    digest = hashlib.sha256()
    manifest_path = run_dir / "integration" / "manifest.json"
    try:
        st: os.stat_result | None = os.lstat(manifest_path)
    except FileNotFoundError:
        st = None
    except OSError as exc:
        raise WorkspaceSnapshotError(
            f"Unable to stat integration manifest '{manifest_path}': {exc}"
        ) from exc
    if st is not None:
        if stat.S_ISLNK(st.st_mode) or is_reparse_or_symlink(manifest_path):
            raise WorkspaceSnapshotError(
                f"Refusing symlink/reparse integration manifest '{manifest_path}'."
            )
        if not stat.S_ISREG(st.st_mode):
            raise WorkspaceSnapshotError(
                f"Refusing non-regular integration manifest '{manifest_path}'."
            )
        try:
            manifest_bytes = _read_bounded_manifest_bytes(manifest_path)
        except FileNotFoundError:
            manifest_bytes = None
        except WorkspaceSnapshotError:
            raise
        except OSError as exc:
            raise WorkspaceSnapshotError(
                f"Unable to read integration manifest '{manifest_path}': {exc}"
            ) from exc
        if manifest_bytes is not None:
            digest.update(b"manifest\x00")
            digest.update(manifest_bytes)
            digest.update(b"\x00")
    effective_excludes = _merge_integration_snapshot_excludes(exclude_patterns)
    hashes = _bounded_filtered_snapshot_hashes(
        int_snap,
        exclude_patterns=effective_excludes,
        max_files=max_files,
        max_bytes=max_bytes,
    )
    for rel in sorted(hashes):
        if rel in _NON_GIT_INTEGRATION_EXCLUDES:
            continue
        digest.update(rel.encode("utf-8", "surrogateescape"))
        digest.update(b"\x00")
        digest.update(hashes[rel].encode("utf-8", "surrogateescape"))
        digest.update(b"\n")
    return digest.hexdigest()


def _pre_upgrade_baseline_matches_integration(
    run_dir: Path,
    fresh_int_snap: Path,
    resume_baseline: Path,
    *,
    exclude_patterns: Sequence[str] = (),
    max_files: int | None = None,
    max_bytes: int | None = None,
    preflight_dest_parent: Path | None = None,
    out_resume_hashes: dict[str, str] | None = None,
) -> bool:
    """True when a pre-upgrade (no digest file) non-Git baseline matches the current integration state.

    Tolerates extra files created solely in `resume_baseline` by custom hydration (e.g. `generated.txt`),
    while failing closed on any upstream addition, modification, or deletion in `fresh_int_snap` or
    `run_dir / "integration" / "manifest.json"`.
    """
    effective_excludes = _merge_integration_snapshot_excludes(exclude_patterns)
    dest_parent = preflight_dest_parent if preflight_dest_parent is not None else resume_baseline.parent
    preflight_snapshot_budget(
        resume_baseline,
        dest_parent,
        extra_excludes=effective_excludes,
        max_bytes=max_bytes,
        max_files=max_files,
        copies=1,
        min_free_bytes=0,
    )
    int_hashes = _bounded_filtered_snapshot_hashes(
        fresh_int_snap,
        exclude_patterns=effective_excludes,
        max_files=max_files,
        max_bytes=max_bytes,
    )
    resume_hashes = _bounded_filtered_snapshot_hashes(
        resume_baseline,
        exclude_patterns=effective_excludes,
        max_files=max_files,
        max_bytes=max_bytes,
    )
    if out_resume_hashes is not None:
        out_resume_hashes.clear()
        out_resume_hashes.update(resume_hashes)
    if not all(resume_hashes.get(rel) == digest for rel, digest in int_hashes.items()):
        return False

    manifest_path = run_dir / "integration" / "manifest.json"
    try:
        st: os.stat_result | None = os.lstat(manifest_path)
    except FileNotFoundError:
        st = None
    except OSError as exc:
        raise WorkspaceSnapshotError(
            f"Unable to stat integration manifest '{manifest_path}': {exc}"
        ) from exc
    if st is not None:
        if stat.S_ISLNK(st.st_mode) or is_reparse_or_symlink(manifest_path):
            raise WorkspaceSnapshotError(
                f"Refusing symlink/reparse integration manifest '{manifest_path}'."
            )
        if not stat.S_ISREG(st.st_mode):
            raise WorkspaceSnapshotError(
                f"Refusing non-regular integration manifest '{manifest_path}'."
            )
        try:
            manifest_bytes = _read_bounded_manifest_bytes(manifest_path)
        except FileNotFoundError:
            manifest_bytes = None
        except WorkspaceSnapshotError:
            raise
        except OSError as exc:
            raise WorkspaceSnapshotError(
                f"Unable to read integration manifest '{manifest_path}': {exc}"
            ) from exc
        if manifest_bytes is not None:
            try:
                manifest = json.loads(manifest_bytes.decode("utf-8"))
            except ValueError:
                return False
            if not isinstance(manifest, dict):
                return False
            files_map = manifest.get("files")
            if not isinstance(files_map, dict):
                return False
            for raw_rel, info in files_map.items():
                if not isinstance(raw_rel, str) or not isinstance(info, dict) or "new_sha256" not in info:
                    return False
                if (
                    not raw_rel
                    or raw_rel.startswith("/")
                    or (IS_WINDOWS and raw_rel.startswith("\\"))
                    or Path(raw_rel).is_absolute()
                ):
                    return False
                rel = _normalize_bounded_rel(raw_rel)
                expected_sha = info.get("new_sha256")
                if expected_sha is None:
                    if rel in resume_hashes or rel in int_hashes:
                        return False
                elif resume_hashes.get(rel) != expected_sha or int_hashes.get(rel) != expected_sha:
                    return False

    run_baseline = run_dir / "baseline_snapshot"
    if run_baseline.is_dir() and not is_reparse_or_symlink(run_baseline):
        preflight_snapshot_budget(
            run_baseline,
            dest_parent,
            extra_excludes=effective_excludes,
            max_bytes=max_bytes,
            max_files=max_files,
            copies=1,
            min_free_bytes=0,
        )
        baseline_hashes = _bounded_filtered_snapshot_hashes(
            run_baseline,
            exclude_patterns=effective_excludes,
            max_files=max_files,
            max_bytes=max_bytes,
        )
        for rel in baseline_hashes:
            if rel in _NON_GIT_INTEGRATION_EXCLUDES:
                continue
            if rel not in int_hashes and rel in resume_hashes:
                return False

    return True


def _integrated_upstream_tip(
    ledger: Ledger, run_row: dict[str, Any], brief: TaskBrief, toplevel: Path
) -> str | None:
    """Tip of the run's integration branch when any transitive upstream write dependency is integrated."""
    if not brief.depends_on or not run_row.get("integration_branch"):
        return None
    getter = getattr(ledger, "get_latest_integrated_commit", None)
    run_id = str(run_row["run_id"])
    all_ancestors = _expand_dependency_ancestors(ledger, run_id, brief.depends_on)
    upstream = getter(run_id, all_ancestors) if callable(getter) else None
    if not upstream:
        return None
    branch = str(run_row["integration_branch"])
    res = _run_git(toplevel, ["rev-parse", "--verify", "--quiet", f"refs/heads/{branch}^{{commit}}"])
    tip = res.stdout.strip() if res.returncode == 0 else ""
    return tip or upstream


def _cli_spec_emits_resume_args(adapter: Any, spec: Any, resume_sid: str | None) -> bool:
    """True iff the launched CLI invocation actually encodes `resume_sid` as a resume argument."""
    sid = (resume_sid or "").strip() if isinstance(resume_sid, str) else ""
    if not sid or isinstance(adapter, GenericCLIAdapter) or adapter_declares_resume(adapter) is False:
        return False
    argv = getattr(spec, "argv", None)
    if isinstance(argv, (list, tuple)):
        tokens = [str(tok) for tok in argv]
        i = 0
        while i < len(tokens):
            tok = tokens[i]
            # Kimi passes `-p <prompt>` whereas Claude passes `-p --output-format ...` (flag next).
            if tok == "-p" and i + 1 < len(tokens) and not tokens[i + 1].startswith("-"):
                i += 2
                continue
            if tok == sid or tok.endswith(f"={sid}"):
                return True
            i += 1
        return False
    if isinstance(argv, str):
        return f'"{sid}"' in argv or f" {sid} " in f" {argv} " or f"={sid}" in argv
    return False


def _resolve_non_git_integration_snapshot(
    run_row: dict[str, Any],
    run_dir: Path,
    *,
    paths: OhBrosPaths | None = None,
) -> Path | None:
    """Validate and return the run's non-Git `integration/snapshot` directory, or `None` if unset.

    Fails closed (`WorkspaceSnapshotError`, a `RuntimeError` subclass) whenever `integration_worktree`
    is set on the run but is missing, is a symlink/reparse point (including `run_dir` itself), is not
    a directory, or resolves outside `(run_dir / "integration" / "snapshot").resolve()`.
    """
    raw_int_wt = run_row.get("integration_worktree")
    if raw_int_wt is None:
        return None
    raw_str = str(raw_int_wt).strip()
    if not raw_str:
        return None
    int_wt_path = Path(raw_str)
    integration_dir = run_dir / "integration"
    expected_snapshot = integration_dir / "snapshot"
    link_candidates: list[Path] = [run_dir, integration_dir, expected_snapshot, int_wt_path, int_wt_path.parent]
    if int_wt_path.parent.parent != int_wt_path.parent:
        link_candidates.append(int_wt_path.parent.parent)
    try:
        has_link = any(is_reparse_or_symlink(candidate) for candidate in link_candidates)
    except OSError as exc:
        raise WorkspaceSnapshotError(
            f"Unable to inspect non-Git integration_worktree '{int_wt_path}': {exc}"
        ) from exc
    if has_link:
        raise WorkspaceSnapshotError(
            f"Refusing non-Git integration_worktree '{int_wt_path}': path or parent is a symlink/reparse point."
        )
    if paths is not None:
        run_id = str(run_row.get("run_id") or "").strip()
        if not run_id or run_id in (".", "..") or "/" in run_id or "\\" in run_id:
            raise WorkspaceSnapshotError(
                f"Refusing non-Git integration_worktree '{int_wt_path}': invalid run_id '{run_id}'."
            )
        try:
            resolved_run_dir = run_dir.resolve(strict=False)
            expected_run_dir = paths.runs_dir.resolve(strict=False) / run_id
        except OSError as exc:
            raise WorkspaceSnapshotError(
                f"Unable to resolve run_dir '{run_dir}' for non-Git integration_worktree: {exc}"
            ) from exc
        if Path(os.path.normcase(str(resolved_run_dir))) != Path(os.path.normcase(str(expected_run_dir))):
            raise WorkspaceSnapshotError(
                f"Refusing non-Git integration_worktree '{int_wt_path}': run_dir '{run_dir}' resolves to "
                f"'{resolved_run_dir}' instead of '{expected_run_dir}'."
            )
    if not int_wt_path.is_dir():
        raise WorkspaceSnapshotError(
            f"Missing non-Git integration_worktree directory '{int_wt_path}'; refusing fallback to stale baseline_snapshot."
        )
    try:
        resolved_int = int_wt_path.resolve(strict=True)
        resolved_expected = expected_snapshot.resolve(strict=False)
    except OSError as exc:
        raise WorkspaceSnapshotError(
            f"Unable to resolve non-Git integration_worktree '{int_wt_path}': {exc}"
        ) from exc
    if Path(os.path.normcase(str(resolved_int))) != Path(os.path.normcase(str(resolved_expected))):
        raise WorkspaceSnapshotError(
            f"Refusing non-Git integration_worktree '{int_wt_path}': resolved path '{resolved_int}' "
            f"does not match run snapshot '{resolved_expected}'."
        )
    if not resolved_expected.is_dir():
        raise WorkspaceSnapshotError(
            f"Missing non-Git integration snapshot directory '{resolved_expected}'."
        )
    return expected_snapshot


def _emitted_session_ids(events: Sequence[NormalizedEvent]) -> list[str]:
    """Return non-empty session IDs emitted by `session_started` or `final` events."""
    emitted: list[str] = []
    for ev in events:
        if ev.kind in ("session_started", "final") and isinstance(ev.session_id, str):
            stripped = ev.session_id.strip()
            if stripped:
                emitted.append(stripped)
    return emitted


def _has_valid_resumed_session_event(events: Sequence[NormalizedEvent], resume_sid: str | None) -> bool:
    """True iff the CLI stream explicitly confirmed resuming `resume_sid` with no conflicting session ID."""
    sid = (resume_sid or "").strip() if isinstance(resume_sid, str) else ""
    if not sid:
        return False
    emitted = _emitted_session_ids(events)
    if not emitted or any(esid != sid for esid in emitted):
        return False
    return sid in emitted


def _start_heartbeat(
    ledger: Ledger,
    slot_id: str,
    *,
    extra_slot_getter: Callable[[], str | None] | None = None,
) -> tuple[threading.Event, threading.Thread, threading.Event]:
    """Keep the attempt fence (and any active channel lease) alive. Returns `(stop, thread, lease_lost)`.

    `lease_lost` is set as soon as `refresh_lease` reports the lease row is gone (expired and reclaimed, or
    fenced out by a cancel/reroute decision). The runner must then kill its worker process tree immediately.
    """
    stop = threading.Event()
    lease_lost = threading.Event()

    def _beat() -> None:
        while not stop.wait(HEARTBEAT_INTERVAL_S):
            try:
                alive = ledger.refresh_lease(slot_id, lease_ttl_s=LEASE_TTL_S)
            except Exception:  # a transient SQLite busy must never kill the heartbeat
                continue
            if alive is False:
                lease_lost.set()
                return
            if extra_slot_getter is not None:
                extra_slot = extra_slot_getter()
                if extra_slot:
                    try:
                        extra_alive = ledger.refresh_lease(extra_slot, lease_ttl_s=LEASE_TTL_S)
                    except Exception:
                        continue
                    if extra_alive is False and extra_slot_getter() == extra_slot:
                        lease_lost.set()
                        return

    t = threading.Thread(target=_beat, name=f"oh-bros-hb-{slot_id}", daemon=True)
    t.start()
    return stop, t, lease_lost


def _wait_for_attempt_fence(
    ledger: Ledger, *, task_id: str, timeout_s: float, max_parallel_writers: int | None = None,
) -> tuple[tuple[int, str] | None, float]:
    """Wait for the per-attempt execution fence (respects `max_parallel_writers`, consumes zero channel quota)."""
    pid, started, delay = os.getpid(), time.monotonic(), 0.15
    deadline = started + max(0.0, timeout_s)
    while True:
        claim = ledger.try_claim_attempt_fence(
            task_id=task_id, pid=pid, lease_ttl_s=LEASE_TTL_S, max_parallel_writers=max_parallel_writers,
        )
        now = time.monotonic()
        if claim is not None or now >= deadline:
            return claim, round(now - started, 3)
        time.sleep(max(0.05, min(delay + random.uniform(0.0, delay * 0.5), 1.0, max(0.0, deadline - now))))
        delay = min(1.0, delay * 1.6)


def _wait_for_channel_lease(
    ledger: Ledger, *, task_id: str, attempt: int, bucket_key: str,
    max_global: int, max_bucket: int, timeout_s: float, lease_lost: threading.Event,
    max_parallel_writers: int | None = None,
) -> tuple[str | None, float]:
    """FIFO wait for a scarce model-channel quota slot on an already-fenced `RUNNING` attempt."""
    pid, started, delay = os.getpid(), time.monotonic(), 0.15
    deadline = started + max(0.0, timeout_s)
    while True:
        if lease_lost.is_set():
            ledger.dequeue_task(task_id, **_supported_kwargs(ledger.dequeue_task, attempt=attempt, pid=pid))
            return None, round(time.monotonic() - started, 3)
        try:
            chan_slot = ledger.try_acquire_channel_lease(
                task_id=task_id, attempt=attempt, bucket_key=bucket_key, pid=pid,
                max_global=max_global, max_bucket=max_bucket, lease_ttl_s=LEASE_TTL_S, queue_ttl_s=QUEUE_TTL_S,
                **_supported_kwargs(ledger.try_acquire_channel_lease, max_parallel_writers=max_parallel_writers),
            )
        except ConflictError:
            lease_lost.set()
            return None, round(time.monotonic() - started, 3)
        now = time.monotonic()
        if chan_slot is not None:
            return chan_slot, round(now - started, 3)
        if now >= deadline:
            ledger.dequeue_task(task_id, **_supported_kwargs(ledger.dequeue_task, attempt=attempt, pid=pid))
            return None, round(now - started, 3)
        time.sleep(max(0.05, min(delay + random.uniform(0.0, delay * 0.5), 1.0, max(0.0, deadline - now))))
        delay = min(1.0, delay * 1.6)


def _wait_for_lease(
    ledger: Ledger,
    *,
    task_id: str,
    bucket_key: str,
    max_global: int,
    max_bucket: int,
    timeout_s: float,
    max_parallel_writers: int | None = None,
) -> tuple[tuple[int, str] | None, float]:
    """FIFO wait for a lease. Backoff + jitter sleeps happen OUTSIDE any SQLite transaction."""
    pid = os.getpid()
    started = time.monotonic()
    deadline = started + max(0.0, timeout_s)
    ledger.enqueue_task_wait(task_id=task_id, bucket_key=bucket_key, pid=pid, ttl_s=QUEUE_TTL_S)
    delay = 0.15
    while True:
        claim = ledger.try_claim_queued_attempt(
            task_id=task_id,
            bucket_key=bucket_key,
            pid=pid,
            max_global=max_global,
            max_bucket=max_bucket,
            lease_ttl_s=LEASE_TTL_S,
            queue_ttl_s=QUEUE_TTL_S,
            max_parallel_writers=max_parallel_writers,
        )
        now = time.monotonic()
        if claim is not None:
            return claim, round(now - started, 3)
        if now >= deadline:
            return None, round(now - started, 3)
        sleep_for = min(delay + random.uniform(0.0, delay * 0.5), 1.0, max(0.0, deadline - now))
        time.sleep(max(0.05, sleep_for))
        delay = min(1.0, delay * 1.6)


def _non_neg_s(value: float) -> float:
    if not math.isfinite(value) or value <= 0.0:
        return 0.0
    return round(float(value), 4)


def _resolve_worktree_guard_key(path: Path) -> Path:
    try:
        return path.resolve()
    except OSError:
        return Path(os.path.abspath(os.fspath(path)))


def _acquire_runner_selfcheck_guard(
    work_dir: Path,
    *,
    paths: OhBrosPaths | None = None,
    task_id: str | None = None,
    generation: str | None = None,
) -> Path | None:
    guard_key = _resolve_worktree_guard_key(work_dir)
    if not acquire_selfcheck_worktree_guard(
        work_dir,
        **_supported_kwargs(
            acquire_selfcheck_worktree_guard,
            paths=paths,
            task_id=task_id,
            generation=generation,
        ),
    ):
        return None
    with _ACTIVE_SELFCHECK_WORKTREES_LOCK:
        _ACTIVE_SELFCHECK_REFCOUNTS[guard_key] = _ACTIVE_SELFCHECK_REFCOUNTS.get(guard_key, 0) + 1
        _ACTIVE_SELFCHECK_WORKTREES.add(guard_key)
    return guard_key


def _release_runner_selfcheck_guard(
    work_dir: Path, guard_key: Path, *, paths: OhBrosPaths | None = None
) -> None:
    try:
        release_selfcheck_worktree_guard(work_dir, paths=paths)
    finally:
        with _ACTIVE_SELFCHECK_WORKTREES_LOCK:
            remaining = _ACTIVE_SELFCHECK_REFCOUNTS.get(guard_key, 0) - 1
            if remaining > 0:
                _ACTIVE_SELFCHECK_REFCOUNTS[guard_key] = remaining
            else:
                _ACTIVE_SELFCHECK_REFCOUNTS.pop(guard_key, None)
                _ACTIVE_SELFCHECK_WORKTREES.discard(guard_key)


def _is_selfcheck_worktree_active(path: Path, *, paths: OhBrosPaths | None = None) -> bool:
    key = _resolve_worktree_guard_key(path)
    with _ACTIVE_SELFCHECK_WORKTREES_LOCK:
        if key in _ACTIVE_SELFCHECK_WORKTREES:
            return True
    return is_worktree_busy_in_selfcheck(path, paths=paths)


def _selfcheck_join_timeout_s(brief_timeout_s: float, elapsed_s: float) -> float:
    return max(0.0, float(brief_timeout_s) - max(0.0, float(elapsed_s)))


def _timeout_salvage_eligible(
    *,
    is_read_only: bool,
    salvage_on_timeout: bool,
    failure_kind: FailureKind,
    tool_budget_aborted: bool,
    sandbox_fast_fail: bool,
    sandbox_aborted: bool,
    touched: Sequence[str],
    portal_tampered: bool,
    observed_scope_violations: Sequence[str],
    revert_failures: Sequence[str],
    budget_violations: Sequence[str],
    reparse_violations: Sequence[str],
    head_moved: bool,
) -> bool:
    """Fail-closed gate for host-salvaging a timed-out write attempt.

    Only a clean, in-scope, non-empty diff may be salvaged. Any tampering, scope/revert/reparse
    failure, budget abort or sandbox fail-fast keeps the attempt interrupted/failed.
    """
    return bool(
        not is_read_only
        and salvage_on_timeout
        and failure_kind in (FailureKind.TIMEOUT, FailureKind.IDLE_TIMEOUT)
        and not tool_budget_aborted
        and not sandbox_fast_fail
        and not sandbox_aborted
        and bool(touched)
        and not portal_tampered
        and not observed_scope_violations
        and not revert_failures
        and not budget_violations
        and not reparse_violations
        and not head_moved
    )


def _build_phase_timings(
    *,
    start_ts: float,
    prepare_s: float = 0.0,
    worktree_s: float = 0.0,
    hydrate_s: float = 0.0,
    ttft_s: float = 0.0,
    agent_exec_s: float = 0.0,
    checks_s: float = 0.0,
    integration_s: float = 0.0,
    baseline_s: float = 0.0,
    spawn_s: float = 0.0,
    output_buffered: bool = False,
    agent_transport: str = "",
    pool_miss_reason: str = "",
    process_warm_hit: bool = False,
    session_resume_hit: bool = False,
) -> dict[str, Any]:
    raw_total = _non_neg_s(time.monotonic() - start_ts)
    p_prepare = _non_neg_s(prepare_s)
    p_worktree = _non_neg_s(worktree_s)
    p_hydrate = _non_neg_s(hydrate_s)
    p_ttft = _non_neg_s(ttft_s)
    p_exec = _non_neg_s(agent_exec_s)
    p_checks = _non_neg_s(checks_s)
    p_integration = _non_neg_s(integration_s)
    # Pre-spawn baseline work is real work: account for it explicitly instead of dropping it into dead air.
    p_baseline = _non_neg_s(baseline_s)
    p_spawn = _non_neg_s(spawn_s)
    active_sum = p_prepare + p_worktree + p_hydrate + p_baseline + p_exec + p_checks + p_integration
    p_dead_air = _non_neg_s(raw_total - active_sum)
    p_total = max(
        raw_total, p_prepare, p_worktree, p_hydrate, p_ttft, p_baseline, p_spawn,
        p_exec, p_checks, p_integration, p_dead_air,
    )
    return AttemptPhaseTimings(
        prepare_s=p_prepare,
        worktree_s=p_worktree,
        hydrate_s=p_hydrate,
        ttft_s=p_ttft,
        agent_exec_s=p_exec,
        checks_s=p_checks,
        integration_s=p_integration,
        total_s=p_total,
        dead_air_s=p_dead_air,
        baseline_s=p_baseline,
        spawn_s=p_spawn,
        output_buffered=bool(output_buffered),
        agent_transport=str(agent_transport or "").strip()[:64],
        pool_miss_reason=str(pool_miss_reason or "").strip()[:64],
        process_warm_hit=bool(process_warm_hit),
        session_resume_hit=bool(session_resume_hit),
    ).model_dump()


def _extract_round_usage(
    events: list[NormalizedEvent],
    *,
    adapter_kind: str,
) -> tuple[int | None, int | None, int | None, int | None, float | None]:
    """Return `(input, cached_input, output, reasoning_output, cost)` for one round.

    DSH step usage can be incomplete (an interrupted or partial step stream). When a final aggregate
    exists too, use `max(step_sum, final_value)` per metric so absent steps never undercount total tokens.
    """
    in_tok: int | None = None
    cached_tok: int | None = None
    out_tok: int | None = None
    reasoning_tok: int | None = None
    cost_usd: float | None = None

    def _usage_int(usage: Any, key: str) -> int | None:
        value = usage.get(key) if isinstance(usage, dict) else None
        return value if isinstance(value, int) and not isinstance(value, bool) else None

    if adapter_kind == "codex":
        for ev in events:
            if (
                ev.input_tokens is not None
                or ev.cached_input_tokens is not None
                or ev.output_tokens is not None
                or ev.reasoning_output_tokens is not None
                or ev.cost_usd is not None
            ):
                if ev.input_tokens is not None:
                    in_tok = ev.input_tokens
                if ev.cached_input_tokens is not None:
                    cached_tok = ev.cached_input_tokens
                if ev.output_tokens is not None:
                    out_tok = ev.output_tokens
                if ev.reasoning_output_tokens is not None:
                    reasoning_tok = ev.reasoning_output_tokens
                if ev.cost_usd is not None:
                    cost_usd = ev.cost_usd
                continue
            raw = ev.raw or {}
            if raw.get("type") not in ("turn.completed", "result", "turn_end"):
                continue
            usage = raw.get("usage")
            if isinstance(usage, dict):
                value = _usage_int(usage, "input_tokens")
                if value is not None:
                    in_tok = value
                value = _usage_int(usage, "cached_input_tokens")
                if value is not None:
                    cached_tok = value
                value = _usage_int(usage, "output_tokens")
                if value is not None:
                    out_tok = value
                value = _usage_int(usage, "reasoning_output_tokens")
                if value is not None:
                    reasoning_tok = value
                rc = raw.get("total_cost_usd", usage.get("cost_usd"))
                if isinstance(rc, (int, float)) and not isinstance(rc, bool):
                    cost_usd = float(rc)
        return in_tok, cached_tok, out_tok, reasoning_tok, cost_usd

    if adapter_kind == "claude-code":
        # The adapter is stateless and always emits `result` usage, so round-level dedup lives here:
        # if ANY non-final assistant frame reported usage, `result` is an aggregate duplicate.
        def _has_normalized(ev: NormalizedEvent) -> bool:
            return any(
                value is not None
                for value in (
                    ev.input_tokens,
                    ev.cached_input_tokens,
                    ev.output_tokens,
                    ev.reasoning_output_tokens,
                )
            )

        assistant_usage_seen = any(
            ev.kind not in ("final", "error")
            and (ev.raw or {}).get("type") != "result"
            and _has_normalized(ev)
            for ev in events
        )
        for ev in events:
            raw = ev.raw or {}
            is_result = raw.get("type") == "result" or ev.kind in ("final", "error")
            if is_result and assistant_usage_seen:
                continue
            if _has_normalized(ev):
                if ev.input_tokens is not None:
                    in_tok = (in_tok or 0) + ev.input_tokens
                if ev.cached_input_tokens is not None:
                    cached_tok = (cached_tok or 0) + ev.cached_input_tokens
                if ev.output_tokens is not None:
                    out_tok = (out_tok or 0) + ev.output_tokens
                if ev.reasoning_output_tokens is not None:
                    reasoning_tok = (reasoning_tok or 0) + ev.reasoning_output_tokens
                if ev.cost_usd is not None:
                    cost_usd = (cost_usd or 0.0) + ev.cost_usd
                continue
            if not is_result:
                continue
            usage = raw.get("usage")
            if isinstance(usage, dict):
                ri = _usage_int(usage, "input_tokens")
                rcached = _usage_int(usage, "cached_input_tokens")
                ro = _usage_int(usage, "output_tokens")
                rreason = _usage_int(usage, "reasoning_output_tokens")
                if ri is not None:
                    in_tok = (in_tok or 0) + ri
                if rcached is not None:
                    cached_tok = (cached_tok or 0) + rcached
                if ro is not None:
                    out_tok = (out_tok or 0) + ro
                if rreason is not None:
                    reasoning_tok = (reasoning_tok or 0) + rreason
                rc = raw.get("total_cost_usd", usage.get("cost_usd"))
                if isinstance(rc, (int, float)) and not isinstance(rc, bool):
                    cost_usd = (cost_usd or 0.0) + float(rc)
        return in_tok, cached_tok, out_tok, reasoning_tok, cost_usd

    if adapter_kind == "deepseek-harness":
        step_in: list[int] = []
        step_cached: list[int] = []
        step_out: list[int] = []
        step_reasoning: list[int] = []
        step_cost: list[float] = []
        final_in: int | None = None
        final_cached: int | None = None
        final_out: int | None = None
        final_reasoning: int | None = None
        final_cost: float | None = None
        for ev in events:
            raw = ev.raw or {}
            raw_type = str(raw.get("type") or raw.get("event") or "").lower()
            raw_phase = str(raw.get("phase") or "").lower()
            if ev.kind == "final" or raw_type == "final":
                if ev.input_tokens is not None:
                    final_in = ev.input_tokens
                if ev.cached_input_tokens is not None:
                    final_cached = ev.cached_input_tokens
                if ev.output_tokens is not None:
                    final_out = ev.output_tokens
                if ev.reasoning_output_tokens is not None:
                    final_reasoning = ev.reasoning_output_tokens
                if ev.cost_usd is not None:
                    final_cost = ev.cost_usd
            elif raw_type == "status" and raw_phase == "step_end":
                if ev.input_tokens is not None:
                    step_in.append(ev.input_tokens)
                if ev.cached_input_tokens is not None:
                    step_cached.append(ev.cached_input_tokens)
                if ev.output_tokens is not None:
                    step_out.append(ev.output_tokens)
                if ev.reasoning_output_tokens is not None:
                    step_reasoning.append(ev.reasoning_output_tokens)
                if ev.cost_usd is not None:
                    step_cost.append(ev.cost_usd)
            else:
                if ev.input_tokens is not None:
                    step_in.append(ev.input_tokens)
                if ev.cached_input_tokens is not None:
                    step_cached.append(ev.cached_input_tokens)
                if ev.output_tokens is not None:
                    step_out.append(ev.output_tokens)
                if ev.reasoning_output_tokens is not None:
                    step_reasoning.append(ev.reasoning_output_tokens)
                if ev.cost_usd is not None:
                    step_cost.append(ev.cost_usd)

        def _step_or_final(step_values: list[int], final_value: int | None) -> int | None:
            step_sum = sum(step_values) if step_values else None
            if step_sum is None:
                return final_value
            return max(step_sum, final_value) if final_value is not None else step_sum

        in_tok = _step_or_final(step_in, final_in)
        cached_tok = _step_or_final(step_cached, final_cached)
        out_tok = _step_or_final(step_out, final_out)
        reasoning_tok = _step_or_final(step_reasoning, final_reasoning)
        cost_step_sum = sum(step_cost) if step_cost else None
        if cost_step_sum is None:
            cost_usd = final_cost
        else:
            cost_usd = max(cost_step_sum, final_cost) if final_cost is not None else cost_step_sum
        return in_tok, cached_tok, out_tok, reasoning_tok, cost_usd

    for ev in events:
        if (
            ev.input_tokens is not None
            or ev.cached_input_tokens is not None
            or ev.output_tokens is not None
            or ev.reasoning_output_tokens is not None
            or ev.cost_usd is not None
        ):
            if ev.input_tokens is not None:
                in_tok = (in_tok or 0) + ev.input_tokens
            if ev.cached_input_tokens is not None:
                cached_tok = (cached_tok or 0) + ev.cached_input_tokens
            if ev.output_tokens is not None:
                out_tok = (out_tok or 0) + ev.output_tokens
            if ev.reasoning_output_tokens is not None:
                reasoning_tok = (reasoning_tok or 0) + ev.reasoning_output_tokens
            if ev.cost_usd is not None:
                cost_usd = (cost_usd or 0.0) + ev.cost_usd
            continue
        raw = ev.raw or {}
        if raw.get("type") not in ("turn.completed", "result", "turn_end"):
            continue
        usage = raw.get("usage")
        if isinstance(usage, dict):
            ri = _usage_int(usage, "input_tokens")
            rcached = _usage_int(usage, "cached_input_tokens")
            ro = _usage_int(usage, "output_tokens")
            rreason = _usage_int(usage, "reasoning_output_tokens")
            rc = raw.get("total_cost_usd", usage.get("cost_usd"))
            if ri is not None:
                in_tok = (in_tok or 0) + ri
            if rcached is not None:
                cached_tok = (cached_tok or 0) + rcached
            if ro is not None:
                out_tok = (out_tok or 0) + ro
            if rreason is not None:
                reasoning_tok = (reasoning_tok or 0) + rreason
            if isinstance(rc, (int, float)) and not isinstance(rc, bool):
                cost_usd = (cost_usd or 0.0) + float(rc)
    return in_tok, cached_tok, out_tok, reasoning_tok, cost_usd


_ROLE_TOOL_CALL_DEFAULTS: dict[str, int] = {
    TaskRole.VERIFY_REVIEW.value: 35,
    TaskRole.VERIFY_UI.value: 35,
    TaskRole.EXPLORE.value: 45,
    TaskRole.DESIGN.value: 45,
    TaskRole.IMPLEMENT.value: 75,
}


def _effective_max_tool_calls(
    brief: TaskBrief,
    *,
    environ: Mapping[str, str] | None = None,
) -> int:
    """Resolve the tool-call budget: explicit brief -> env -> role default. `0` disables the guard."""
    if brief.max_tool_calls is not None:
        return max(0, int(brief.max_tool_calls))
    env = os.environ if environ is None else environ
    raw_env = str(env.get("OH_BROS_MAX_TOOL_CALLS", "")).strip()
    if raw_env:
        try:
            parsed = int(raw_env)
        except ValueError:
            parsed = -1
        if parsed >= 0:
            return parsed
    role = str(getattr(brief.role, "value", brief.role)).strip().lower()
    return _ROLE_TOOL_CALL_DEFAULTS.get(role, 75)


def _post_exit_tool_budget_abort(
    *,
    live_guard_aborted: bool,
    exit_code: int,
    completed_turn: bool,
    tool_use_count: int,
    max_tool_calls: int,
) -> bool:
    """Reconcile a budget abort after the child exits: only a LIVE guard kill counts.

    A worker that exits cleanly with a completed turn has finished its work; reaching
    `max_tool_calls` in that case must never rewrite a healthy attempt into a budget failure.
    Post-exit counts (and unrelated non-zero exits) are never proof of a budget kill.
    """
    if live_guard_aborted:
        return True
    return False


def _latest_feedback_block(extra_instructions: str) -> str:
    """Return the text of the LAST `\\n\\n[Feedback]\\n...` block, if any."""
    text = extra_instructions or ""
    marker = "\n\n[Feedback]\n"
    index = text.rfind(marker)
    if index >= 0:
        return text[index + len(marker):].strip()
    stripped = text.strip()
    prefix = "[Feedback]\n"
    if stripped.startswith(prefix):
        return stripped[len(prefix):].strip()
    return ""


def _resolve_resume_feedback(
    *,
    feedback: str,
    brief: TaskBrief,
    ledger: Ledger,
    run_id: str,
    task_id: str,
) -> str:
    """Resolve the feedback a resumed turn must deliver: kwarg -> brief block -> latest continue decision."""
    resolved = (feedback or "").strip()
    if resolved:
        return resolved
    resolved = _latest_feedback_block(brief.extra_instructions)
    if resolved:
        return resolved
    try:
        decisions = ledger.list_decisions(run_id, task_id=task_id, limit=50)
    except Exception:
        return ""
    for decision in decisions:
        if str(decision.get("decision") or "").strip().lower() != "continue":
            continue
        candidate = str(decision.get("feedback") or "").strip()
        if candidate:
            return candidate
    return ""


def _adapter_supports_resume(adapter: Any, agent: AgentRecord, resume_sid: str | None) -> bool:
    """True when this adapter can genuinely continue `resume_sid` inside the same session transcript."""
    if not isinstance(resume_sid, str) or not resume_sid.strip():
        return False
    declared = adapter_declares_resume(adapter)
    if isinstance(declared, bool):
        return declared
    if isinstance(adapter, GenericCLIAdapter):
        return False
    return "resume" in {str(cap).strip().lower() for cap in agent.capabilities}


def _render_resume_delta_prompt(
    brief: TaskBrief,
    *,
    feedback: str,
    task_id: str,
    attempt: int,
    budget_guidance: str = "",
) -> str:
    """Render the <=4 KB outer-`continue` delta instead of re-sending the whole original brief/pack."""
    scope = ", ".join(brief.write_scope) if brief.write_scope else "(read-only / no write scope)"
    header = [
        f"## Resume Delta (`task={task_id}`, `attempt={attempt}`)",
        "",
        f"- **Task**: {brief.goal}",
        f"- **Task ID**: `{task_id}`",
        f"- **Access**: `{str(getattr(brief.access, 'value', brief.access))}`",
        f"- **Write scope**: {scope}",
    ]
    if budget_guidance.strip():
        header.append(f"- **Budget**: {budget_guidance.strip()}")
    fixed_tail = [
        "",
        "The full brief/pack is already in the resumed session transcript; do not re-read or restate it.",
        "",
        "## Latest Orchestrator Feedback",
    ]
    closing = [
        "",
        "Continue from the existing session state. Do not repeat completed investigation, and report only the new work.",
    ]
    feedback_text = feedback.strip() or "(No new feedback; continue the remaining work from the prior turn.)"
    prefix = "\n".join(header + fixed_tail)
    suffix = "\n".join(closing)
    # Preserve the Task/Access/Scope/Budget lines and the feedback block under the hard 4096-char cap.
    available = 4096 - len(prefix) - len(suffix) - 2
    if available < 64:
        return "\n".join(header + fixed_tail + [feedback_text] + closing)[:4096]
    if len(feedback_text) > available:
        feedback_text = feedback_text[: max(0, available - 1)] + "…"
    return f"{prefix}\n{feedback_text}{suffix}"[:4096]


def _live_review_target_state(
    *,
    run_id: str,
    target: str,
    ledger: Ledger,
    paths: OhBrosPaths,
) -> tuple[str, str]:
    """Best-effort live `(integration_state_id, spec_digest)` for validating a cached blind pack."""
    run_row = ledger.get_run(run_id) or {}
    tasks = ledger.list_tasks(run_id)
    selected: list[dict[str, Any]] = []
    state_id = ""
    if target in ("integration", "workspace_diff"):
        for task in tasks:
            try:
                task_brief = TaskBrief.model_validate_json(task["brief_json"])
            except (KeyError, ValueError):
                continue
            if bool(task.get("integrated")) and task_brief.access == AccessMode.WRITE:
                selected.append(task)
        if target == "integration":
            raw_int_wt = str(run_row.get("integration_worktree") or "").strip()
            if raw_int_wt and Path(raw_int_wt).is_dir():
                from oh_bros.workspace.integrator import _integration_state_id

                try:
                    state_id = _integration_state_id(
                        paths.runs_dir / run_id,
                        Path(raw_int_wt),
                        git=bool(run_row.get("base_commit")),
                    )
                except (OSError, ValueError, RuntimeError):
                    state_id = ""
    else:
        selected = [task for task in tasks if str(task.get("task_id")) == target]
    briefs: list[TaskBrief] = []
    for task in selected:
        try:
            briefs.append(TaskBrief.model_validate_json(task["brief_json"]))
        except (KeyError, ValueError):
            continue
    return state_id, compute_spec_digest(briefs)


def _is_review_pack_truncated(review_meta: Mapping[str, str]) -> bool:
    """Fail-closed truncation check shared by pack selection and review-evidence evaluation."""
    return any(
        str(review_meta.get(key) or "").strip().lower() == "true"
        for key in ("diff_truncated", "truncated")
    )


def _has_valid_string_list_header(meta: Mapping[str, str], key: str) -> bool:
    """True iff `meta[key]` exists and parses as a JSON list of strings (including `[]`)."""
    raw = meta.get(key)
    if raw is None:
        return False
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError, RecursionError):
        return False
    return isinstance(parsed, list) and all(isinstance(item, str) for item in parsed)


def _task_target_has_unexecuted_row(*, run_id: str, target: str, ledger: Ledger) -> bool:
    """True strictly when `target` exists in the ledger with `result_json is None` (pre-execution)."""
    list_tasks = getattr(ledger, "list_tasks", None)
    if not callable(list_tasks):
        return False
    try:
        tasks = list_tasks(run_id)
    except Exception:
        return False
    for task in tasks:
        if str(task.get("task_id")) == target:
            return "result_json" in task and task["result_json"] is None
    return False


def _prior_integration_pack_state_mismatched(
    refs: Sequence[Path], *, run_dir: Path, expected_state: str
) -> bool:
    """True when a caller-pinned integration pack proves an older state than the live target."""
    reviews_dir = run_dir / "reviews"
    for ref in refs:
        if ref.parent != reviews_dir or not ref.name.startswith("blind-"):
            continue
        try:
            meta = parse_blind_review_pack_metadata(ref)
        except OSError:
            continue
        if (meta.get("review_target") or "").strip() != "integration":
            continue
        prior_state = (meta.get("integration_state_id") or "").strip()
        if prior_state and prior_state != (expected_state or "").strip():
            return True
    return False


def _select_blind_review_pack(
    refs: Sequence[Path],
    *,
    run_id: str,
    run_dir: Path,
    brief: TaskBrief,
    ledger: Ledger,
    paths: OhBrosPaths,
) -> tuple[Path | None, dict[str, str]]:
    """Pick the newest upstream blind pack whose state/spec/metadata still matches the live target."""
    if brief.role != TaskRole.VERIFY_REVIEW or not brief.review_target:
        return None, {}
    target = str(brief.review_target)
    try:
        expected_state, expected_spec = _live_review_target_state(
            run_id=run_id, target=target, ledger=ledger, paths=paths
        )
    except Exception:
        return None, {}
    # Executed task targets always rebuild so fresh diff, file lists, and check PASS/FAIL evidence
    # are never shadowed by a stale pack; only an existing unexecuted row (`result_json is None`)
    # preserves a caller-pinned pack.
    if target not in ("integration", "workspace_diff") and not _task_target_has_unexecuted_row(
        run_id=run_id, target=target, ledger=ledger
    ):
        return None, {}
    # Packs pin the review threat model + finding adjudications. A pack built under an older policy
    # must never satisfy a review of the live policy; legacy packs without the key compare as "".
    live_policy_digest: str | None = None
    live_contract_sha256: str | None = None
    get_run = getattr(ledger, "get_run", None)
    run_row = get_run(run_id) if callable(get_run) else None
    raw_project_root = run_row.get("project_root") if isinstance(run_row, Mapping) else None
    project_root = (
        str(raw_project_root)
        if isinstance(raw_project_root, (str, Path)) and str(raw_project_root).strip()
        else ""
    )
    if project_root:
        list_adjudications = getattr(ledger, "list_finding_adjudications", None)
        adjudications = list_adjudications(run_id) if callable(list_adjudications) else []
        try:
            live_policy_digest = compute_review_policy_digest(
                load_project_contract(Path(project_root)), adjudications
            )
        except (OSError, ValueError):
            live_policy_digest = None
        try:
            live_contract_sha256 = compute_contract_sha256(Path(project_root)) or "none"
        except (OSError, ValueError):
            live_contract_sha256 = None
    for ref in reversed(list(refs)):
        if ref.parent != run_dir / "reviews" or not ref.name.startswith("blind-") or not ref.is_file():
            continue
        try:
            meta = parse_blind_review_pack_metadata(ref)
        except OSError:
            continue
        if not meta or meta.get("review_target") != target:
            continue
        if live_policy_digest is not None and (
            str(meta.get("review_policy_digest") or "") != live_policy_digest
        ):
            continue
        pack_contract_sha256 = str(meta.get("contract_sha256") or "").strip()
        if (
            live_contract_sha256 is not None
            and pack_contract_sha256
            and pack_contract_sha256 != live_contract_sha256
        ):
            continue
        if (meta.get("integration_state_id") or "") != (expected_state or ""):
            continue
        pack_spec = (meta.get("spec_digest") or "").strip()
        if pack_spec and expected_spec and pack_spec != expected_spec:
            continue
        if _is_review_pack_truncated(meta) and (
            (meta.get("diff_sha256") or "").strip() != _EMPTY_DIFF_SHA256
            and not (
                _has_valid_string_list_header(meta, "p0_p1_omitted_files")
                and _has_valid_string_list_header(meta, "target_diff_files")
            )
        ):
            continue
        return ref, meta
    return None, {}


_FAILURE_REPORT_MAX_BYTES = 16_384


def _is_raw_ndjson_line(line: str) -> bool:
    """True for a line that is (or strongly resembles) a raw JSON/NDJSON stream frame."""
    stripped = line.strip()
    if not stripped.startswith("{"):
        return False
    try:
        if isinstance(json.loads(stripped), dict):
            return True
    except (ValueError, RecursionError):
        pass
    # Fail closed for malformed frames: a brace-delimited line carrying stream keys is still raw noise.
    return stripped.endswith("}") and ('"type"' in stripped or '"kind"' in stripped)


def _bounded_report_excerpt(text: str, *, max_chars: int, tail: bool = False) -> str:
    """Strip raw NDJSON frames and bound a human-readable excerpt."""
    kept: list[str] = []
    for raw_line in (text or "").splitlines():
        if _is_raw_ndjson_line(raw_line):
            continue
        line = raw_line.rstrip()
        if not line.strip():
            if kept and kept[-1] != "":
                kept.append("")
            continue
        if len(line) > 1_000:
            line = line[:1_000] + "…"
        # Never let an excerpt forge a top-level report section (`## Status` / `## Summary`).
        line = re.sub(r"^(\s*)(#{1,6})(\s)", r"\1\\\2\3", line)
        kept.append(line)
    excerpt = "\n".join(kept).strip()
    if len(excerpt) > max_chars:
        excerpt = excerpt[-max_chars:] if tail else excerpt[:max_chars]
    return excerpt.strip()


def _truncate_utf8_bytes(text: str, max_bytes: int) -> str:
    """Hard-cap UTF-8 encoded size without splitting a code point."""
    if max_bytes <= 0:
        return ""
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    marker = "\n\n… [truncated]"
    marker_bytes = marker.encode("utf-8")
    if max_bytes <= len(marker_bytes):
        return encoded[:max_bytes].decode("utf-8", errors="ignore")
    head = encoded[: max_bytes - len(marker_bytes)].decode("utf-8", errors="ignore")
    return head + marker


def _format_bounded_failure_report(
    *,
    final_text: str,
    events: list[NormalizedEvent],
    stdout_text: str,
    stderr_text: str,
    failure_kind: FailureKind,
    failure_detail: str,
    timed_out_reason: str | None,
    exit_code: int | None,
    max_bytes: int = _FAILURE_REPORT_MAX_BYTES,
    tool_budget: ToolBudgetObservation | None = None,
) -> str:
    """Return a <= ``max_bytes`` parsed failure summary, never a raw NDJSON/stdout dump.

    Successful runs with an adapter-extracted final message are returned byte-for-byte unchanged.
    Timeout / crash / empty-final-text runs get a concise Markdown summary built only from parsed
    event text plus non-JSON stderr/stdout tails.
    """
    if failure_kind == FailureKind.NONE and not timed_out_reason and final_text:
        return final_text
    status = "failed" if (failure_kind != FailureKind.NONE or timed_out_reason) else "unknown"
    lines: list[str] = ["## Status", status, "", "## Summary"]
    header: list[str] = []
    if failure_kind != FailureKind.NONE:
        header.append(f"failure_kind: {failure_kind.value}")
    if timed_out_reason:
        header.append(f"timeout: {timed_out_reason}")
    header.append(f"exit_code: {exit_code if exit_code is not None else 'unknown'}")
    detail_excerpt = _bounded_report_excerpt(failure_detail, max_chars=600)
    if detail_excerpt:
        header.append(f"detail: {detail_excerpt}")
    lines.extend(header)
    assistant_snippets: list[str] = []
    for ev in events:
        if ev.kind in ("final", "message") and ev.text:
            snippet = _bounded_report_excerpt(ev.text, max_chars=1_200)
            if snippet:
                assistant_snippets.append(snippet)
    if not assistant_snippets and final_text:
        snippet = _bounded_report_excerpt(final_text, max_chars=1_200)
        if snippet:
            assistant_snippets.append(snippet)
    if assistant_snippets:
        lines.extend(["", "### Latest assistant message", ""])
        for snippet in assistant_snippets[-2:]:
            lines.extend([snippet, ""])
    tool_lines: list[str] = []
    for ev in events:
        if ev.kind == "error":
            snippet = _bounded_report_excerpt(ev.text or "", max_chars=300)
            tool_lines.append(f"- error: {snippet}" if snippet else "- error")
        elif ev.kind == "tool_end":
            name = ev.tool_name or "tool"
            exit_part = f" (exit {ev.exit_code})" if ev.exit_code is not None else ""
            snippet = _bounded_report_excerpt(ev.text or "", max_chars=200)
            tool_lines.append(f"- {name}{exit_part}" + (f": {snippet}" if snippet else ""))
        elif ev.kind == "tool_start":
            tool_lines.append(f"- tool_start: {ev.tool_name or 'tool'}")
    if tool_lines:
        lines.extend(["", "### Recent tool calls / errors", ""])
        lines.extend(tool_lines[-6:])
    stderr_excerpt = _bounded_report_excerpt(stderr_text, max_chars=2_000, tail=True)
    if stderr_excerpt:
        lines.extend(["", "### stderr tail", "", "```text", stderr_excerpt, "```"])
    # With zero parsed events, a generic CLI's stdout may be the only human signal. Keep only
    # non-JSON lines so a raw NDJSON stream can never leak into report.md.
    if not events:
        stdout_excerpt = _bounded_report_excerpt(stdout_text, max_chars=3_000, tail=True)
        if stdout_excerpt:
            lines.extend(["", "### stdout tail (non-JSON)", "", "```text", stdout_excerpt, "```"])
    if tool_budget is not None and (tool_budget.live_aborted or tool_budget.soft_reached):
        lines.extend(
            [
                "",
                "### Tool budget",
                "",
                (
                    f"- mode: {tool_budget.mode} (source: {tool_budget.source}, "
                    f"enforcement: {tool_budget.enforcement})"
                ),
                (
                    f"- calls: {tool_budget.raw_calls}/{tool_budget.raw_limit}; "
                    f"work: {tool_budget.work_quarters / 4:.1f}/{tool_budget.step_limit}"
                ),
                (
                    f"- abort_reason: {tool_budget.abort_reason or 'none'}; "
                    f"soft_reached: {tool_budget.soft_reached}; live_aborted: {tool_budget.live_aborted}"
                ),
                (
                    f"- wrapup: attempted={tool_budget.wrapup_attempted} "
                    f"completed={tool_budget.wrapup_completed} tool_calls={tool_budget.wrapup_tool_calls}"
                ),
            ]
        )
    report = "\n".join(lines).strip() + "\n"
    return _truncate_utf8_bytes(report, max_bytes)


def _finish(
    ledger: Ledger, *, task_row: dict[str, Any], attempt: int, state: TaskState, obs: ObservedReport,
    slot_id: str, claimed: ClaimedReport | None = None, tracker: LiveActivityTracker | None = None,
    cache_hits: dict[str, bool] | None = None,
) -> TaskExecutionResult:
    if state == TaskState.FAILED and not getattr(obs, "failure_signature", ""):
        # Early deterministic failures (hydration / carry_diff / env resolution) still feed the root-cause streak.
        sig = compute_failure_signature(
            failure_kind=obs.failure_kind,
            checks=list(obs.checks),
            newly_failed_cases=list(obs.newly_failed_cases),
            test_tampering=bool(obs.test_tampering_detected),
            scope_violations=list(obs.scope_violations),
            revert_failures=list(obs.revert_failures),
            reparse_violations=list(obs.reparse_violations),
            head_moved=bool(obs.head_moved),
        )
        if sig:
            obs = obs.model_copy(update={"failure_signature": sig})
    res = TaskExecutionResult(
        run_id=task_row["run_id"],
        task_id=task_row["task_id"],
        attempt=attempt,
        state=state,
        claimed=claimed or ClaimedReport(status="failed", summary=obs.failure_detail),
        observed=obs,
    )
    res.digest = _build_digest(res)
    commit_extra = _supported_kwargs(
        ledger.commit_attempt_result,
        phase_timings=obs.phase_timings or None,
        checks=list(obs.checks) if obs.checks else None,
        cache_hits=cache_hits,
    )
    committed = ledger.commit_attempt_result(result=res, slot_id=slot_id, **commit_extra)
    if committed:
        if "phase_timings" not in commit_extra and obs.phase_timings and hasattr(ledger, "record_attempt_phases"):
            ledger.record_attempt_phases(
                run_id=task_row["run_id"],
                task_id=task_row["task_id"],
                attempt=attempt,
                timings=obs.phase_timings,
                **_supported_kwargs(ledger.record_attempt_phases, agent_id=obs.agent_id),
            )
        if "checks" not in commit_extra and obs.checks and hasattr(ledger, "record_check_runs"):
            ledger.record_check_runs(
                run_id=task_row["run_id"],
                task_id=task_row["task_id"],
                attempt=attempt,
                checks=list(obs.checks),
                **_supported_kwargs(ledger.record_check_runs, cache_hits=cache_hits),
            )
    if tracker is not None:
        tracker.finish(state=state.value, summary=res.claimed.summary or obs.failure_detail,
                       files=obs.diff_files + obs.untracked_files)
    return res


# ── Main entry point ──────────────────────────────────────────────────────────


def execute_task(
    task_id: str,
    *,
    paths: OhBrosPaths | None = None,
    feedback: str = "",
) -> TaskExecutionResult:
    """Run one attempt of a prepared task and commit observed truth to SQLite."""
    paths = paths or resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    breakers = CircuitBreakerManager(ledger)
    discovery = DiscoveryEngine(ledger, paths=paths)
    pool = WorktreePool(ledger=ledger, paths=paths)

    task_row = ledger.get_task(task_id)
    if task_row is None:
        raise KeyError(f"Task '{task_id}' not found in ledger.")
    run_row = ledger.get_run(task_row["run_id"])
    if run_row is None:
        raise KeyError(f"Run '{task_row['run_id']}' not found.")

    # Enforce depends_on prerequisite gate before queueing for a concurrency lease
    unmet = ledger.get_unmet_dependencies(task_id)
    if unmet:
        raise ConflictError(
            f"Task '{task_id}' cannot start yet; unmet dependencies (must be accepted and integrated first): {unmet}"
        )

    brief = TaskBrief.model_validate_json(task_row["brief_json"])
    agent_id = str(task_row["agent_id"])
    project_root = Path(run_row["project_root"])

    # Best-effort drain of any previously locked worktrees
    pool.drain_cleanup_queue(repo_root=project_root)

    # Fetch agent record; verify binary exists & self-heal on MSIX move / uninstall
    agent = ledger.get_agent_record(agent_id)
    if agent is None or (
        agent.selected_binary
        and agent.selected_binary != "native"
        and not Path(agent.selected_binary).exists()
    ):
        discovery.discover(mode="full")
        agent = ledger.get_agent_record(agent_id)

    # ── Step 1: Per-attempt execution fence (decoupled from model-channel quota) ─
    initial_attempt = int(task_row.get("attempt") or 0)
    cfg = load_concurrency_config(paths)
    bucket_key = resolve_bucket_key(task_row, agent, agent_id)
    chan_limit = effective_channel_limit(cfg, bucket_key, agent.max_concurrency if agent else None)
    max_writers = load_project_contract(project_root).verification.max_parallel_writers
    use_decoupled_leases = hasattr(ledger, "try_claim_attempt_fence") and hasattr(ledger, "try_acquire_channel_lease")
    if use_decoupled_leases:
        claim, waited_s = _wait_for_attempt_fence(
            ledger,
            task_id=task_id,
            timeout_s=float(cfg["lease_wait_timeout_s"]),
            max_parallel_writers=max_writers,
        )
    else:
        claim, waited_s = _wait_for_lease(
            ledger,
            task_id=task_id,
            bucket_key=bucket_key,
            max_global=int(cfg["max_global"]),
            max_bucket=chan_limit,
            timeout_s=float(cfg["lease_wait_timeout_s"]),
            max_parallel_writers=max_writers,
        )
    if claim is None:
        if not use_decoupled_leases:
            ledger.dequeue_task(
                task_id,
                **_supported_kwargs(
                    ledger.dequeue_task,
                    attempt=initial_attempt,
                    pid=os.getpid(),
                ),
            )
        obs = _observed(
            agent_id=agent.agent_id if agent else agent_id,
            family=agent.family if agent else str(task_row["family"]),
            model=task_row.get("model"),
            effort=task_row.get("effort"),
            provider=task_row.get("provider"),
            provider_channel=bucket_key,
            queue_waited_s=waited_s,
            cwd=str(project_root),
            exit_code=-1,
            duration_s=waited_s,
            failure_kind=FailureKind.LEASE_TIMEOUT,
            sandbox_mode_used=SANDBOX_NATIVE,
            failure_detail=(
                f"No concurrency lease for channel '{bucket_key}' within {cfg['lease_wait_timeout_s']}s "
                f"(limit {chan_limit}, global {cfg['max_global']}); task re-queueable."
            ),
        )
        res = TaskExecutionResult(
            run_id=task_row["run_id"],
            task_id=task_id,
            attempt=initial_attempt,
            state=TaskState.INTERRUPTED,
            claimed=ClaimedReport(status="failed", summary=obs.failure_detail),
            observed=obs,
        )
        res.digest = _build_digest(res)
        ledger.commit_queue_timeout(res, queue_waited_s=waited_s)  # never trips a circuit breaker
        return res

    attempt, slot_id = claim
    channel_slot_lock = threading.Lock()
    active_channel_slot: list[str | None] = [None]

    def _get_channel_slot() -> str | None:
        with channel_slot_lock:
            return active_channel_slot[0]

    def _set_channel_slot(new_slot: str | None) -> str | None:
        with channel_slot_lock:
            prev = active_channel_slot[0]
            active_channel_slot[0] = new_slot
            return prev

    def _release_channel_slot() -> None:
        prev = _set_channel_slot(None)
        if prev:
            ledger.release_lease(prev)

    stop_hb, hb_thread, lease_lost = _start_heartbeat(ledger, slot_id, extra_slot_getter=_get_channel_slot)
    start_ts = time.monotonic()
    attempt_cleanup = ExitStack()
    attempt_cleanup.callback(_release_channel_slot)
    crash_context = {"sandbox_mode_used": SANDBOX_NATIVE, "cwd": str(project_root)}
    phase_state: dict[str, Any] = {}
    try:
        # A decision (e.g. `reroute`) may have changed brief/agent/model while we waited in the queue:
        # everything below must use the POST-claim row, never the pre-queue snapshot.
        fresh_row = ledger.get_task(task_id)
        if fresh_row is not None:
            task_row = fresh_row
            brief = TaskBrief.model_validate_json(task_row["brief_json"])
            new_agent_id = str(task_row["agent_id"])
            if new_agent_id != agent_id:
                agent_id = new_agent_id
                agent = ledger.get_agent_record(agent_id)
            bucket_key = resolve_bucket_key(task_row, agent, agent_id)
            chan_limit = effective_channel_limit(cfg, bucket_key, agent.max_concurrency if agent else None)
        fresh_run = ledger.get_run(task_row["run_id"])
        if fresh_run is not None:
            run_row = fresh_run
        # Re-check transitive dependencies AFTER claiming the attempt fence/lease: an ancestor may have
        # been reopened (e.g. via `continue`) while this task waited for a concurrency/writer slot.
        post_claim_unmet = ledger.get_unmet_dependencies(task_id)
        if post_claim_unmet:
            obs = _observed(
                agent_id=agent.agent_id if agent else agent_id,
                family=agent.family if agent else str(task_row["family"]),
                model=task_row.get("model"),
                effort=task_row.get("effort"),
                provider=task_row.get("provider"),
                provider_channel=bucket_key,
                queue_waited_s=waited_s,
                cwd=str(project_root),
                exit_code=-1,
                duration_s=round(time.monotonic() - start_ts, 2),
                failure_kind=FailureKind.CANCELLED,
                sandbox_mode_used=SANDBOX_NATIVE,
                failure_detail=(
                    f"Task '{task_id}' aborted after lease claim; unmet dependencies "
                    f"(must be accepted and integrated first): {post_claim_unmet}"
                ),
                phase_timings=_build_phase_timings(start_ts=start_ts),
            )
            return _finish(
                ledger,
                task_row=task_row,
                attempt=attempt,
                state=TaskState.INTERRUPTED,
                obs=obs,
                slot_id=slot_id,
            )
        return _run_claimed_attempt(
            ledger=ledger,
            breakers=breakers,
            discovery=discovery,
            pool=pool,
            paths=paths,
            task_row=task_row,
            run_row=run_row,
            brief=brief,
            agent=agent,
            agent_id=agent_id,
            attempt=attempt,
            slot_id=slot_id,
            bucket_key=bucket_key,
            waited_s=waited_s,
            feedback=feedback,
            start_ts=start_ts,
            lease_lost=lease_lost,
            attempt_cleanup=attempt_cleanup,
            crash_context=crash_context,
            phase_state=phase_state,
            use_decoupled_leases=use_decoupled_leases,
            max_global=int(cfg["max_global"]),
            chan_limit=chan_limit,
            max_parallel_writers=max_writers,
            lease_wait_timeout_s=float(cfg["lease_wait_timeout_s"]),
            set_channel_slot=_set_channel_slot,
            release_channel_slot=_release_channel_slot,
        )
    except Exception as exc:
        # Crash-safe state machine: never strand the task in RUNNING with no live runner.
        try:
            current = ledger.get_task(task_id)
            # Only repair an attempt that is still ours and uncommitted (a decision may have fenced it out).
            if current is not None and current["state"] == TaskState.RUNNING.value and int(current["attempt"]) == attempt:
                now_crash = time.monotonic()
                wt_s = float(phase_state.get("worktree_s", 0.0))
                if "_wt_start" in phase_state:
                    wt_s = _non_neg_s(now_crash - float(phase_state["_wt_start"]))
                hyd_s = float(phase_state.get("hydrate_s", 0.0))
                if "_hyd_start" in phase_state:
                    hyd_s = _non_neg_s(now_crash - float(phase_state["_hyd_start"]))
                crash_timings = _build_phase_timings(
                    start_ts=start_ts,
                    worktree_s=wt_s,
                    hydrate_s=hyd_s,
                    ttft_s=float(phase_state.get("ttft_s", 0.0)),
                    agent_exec_s=float(phase_state.get("agent_exec_s", 0.0)),
                    checks_s=float(phase_state.get("checks_s", 0.0)),
                    baseline_s=float(phase_state.get("baseline_s", 0.0)),
                    spawn_s=float(phase_state.get("spawn_s", 0.0)),
                    output_buffered=bool(phase_state.get("output_buffered", False)),
                    agent_transport=str(phase_state.get("agent_transport", "")),
                    pool_miss_reason=str(phase_state.get("pool_miss_reason", "")),
                    process_warm_hit=bool(phase_state.get("process_warm_hit", False)),
                    session_resume_hit=bool(phase_state.get("session_resume_hit", False)),
                )
                obs = _observed(
                    agent_id=agent.agent_id if agent else agent_id,
                    family=agent.family if agent else str(task_row["family"]),
                    model=task_row.get("model"),
                    effort=task_row.get("effort"),
                    provider=task_row.get("provider"),
                    provider_channel=bucket_key,
                    queue_waited_s=waited_s,
                    exit_code=-1,
                    duration_s=round(time.monotonic() - start_ts, 2),
                    failure_kind=FailureKind.CRASH,
                    **crash_context,
                    failure_detail=f"Runner crashed: {type(exc).__name__}: {exc}"[:600],
                    phase_timings=crash_timings,
                )
                _finish(
                    ledger, task_row=task_row, attempt=attempt, state=TaskState.INTERRUPTED, obs=obs, slot_id=slot_id
                )
        except Exception:  # surfacing the original error matters more
            pass
        raise
    finally:
        try:
            attempt_cleanup.close()
        finally:
            stop_hb.set()
            hb_thread.join(timeout=2.0)
            _release_channel_slot()
            ledger.release_lease(slot_id)


def kimi_project_config_preflight(
    work_dir: Path, *, paths: OhBrosPaths | None = None, machine_cfg: dict[str, Any] | None = None,
    agent_id: str = "kimi-code",
) -> tuple[FailureKind, str] | None:
    if agent_id != "kimi-code":
        return None
    root = work_dir / ".kimi-code"
    if not ((root / "mcp.json").exists() or (root / "agents").is_dir()):
        return None
    if machine_cfg is None:
        machine_cfg = load_yaml_file((paths or resolve_paths()).config_dir / "machine.yaml")
    config = machine_cfg.get("kimi")
    if isinstance(config, dict) and config.get("allow_project_config") is True:
        return None
    return FailureKind.PERMISSION_BLOCKED, "Repository Kimi agents or MCP config require kimi.allow_project_config in machine.yaml."


def omp_project_config_preflight(
    work_dir: Path, *, paths: OhBrosPaths | None = None, machine_cfg: dict[str, Any] | None = None,
    agent_id: str = "omp",
) -> tuple[FailureKind, str] | None:
    if agent_id != "omp":
        return None
    root = work_dir / ".omp"
    if not ((root / "mcp.json").exists() or (root / "extensions").is_dir()):
        return None
    if machine_cfg is None:
        machine_cfg = load_yaml_file((paths or resolve_paths()).config_dir / "machine.yaml")
    config = machine_cfg.get("omp")
    if isinstance(config, dict) and config.get("allow_project_config") is True:
        return None
    return (
        FailureKind.PERMISSION_BLOCKED,
        "Repository omp extensions or MCP config require omp.allow_project_config in machine.yaml.",
    )


def cursor_agent_project_config_preflight(
    work_dir: Path, *, paths: OhBrosPaths | None = None, machine_cfg: dict[str, Any] | None = None,
    agent_id: str = "cursor-agent",
) -> tuple[FailureKind, str] | None:
    if agent_id != "cursor-agent":
        return None
    root = work_dir / ".cursor"
    if not ((root / "mcp.json").exists() or (root / "hooks.json").exists()):
        return None
    if machine_cfg is None:
        machine_cfg = load_yaml_file((paths or resolve_paths()).config_dir / "machine.yaml")
    config = machine_cfg.get("cursor_agent")
    if isinstance(config, dict) and config.get("allow_project_config") is True:
        return None
    return (
        FailureKind.PERMISSION_BLOCKED,
        "Repository Cursor Agent hooks or MCP config require cursor_agent.allow_project_config in machine.yaml.",
    )


def _session_has_write_provenance(ledger: Ledger, task_row: dict[str, Any], session_id: str) -> bool:
    """Return True if `task_row` or any ledger task bound to `session_id` ran with WRITE access (fail-closed)."""
    if task_row.get("worktree_path"):
        return True
    try:
        conn = ledger._connect()
    except sqlite3.Error:
        return True
    try:
        rows = conn.execute(
            "SELECT access, worktree_path, brief_json FROM tasks WHERE session_id = ?",
            (session_id,),
        ).fetchall()
    except sqlite3.Error:
        return True
    finally:
        try:
            conn.close()
        except sqlite3.Error:
            pass
    for row in rows:
        if row["worktree_path"]:
            return True
        if str(row["access"] or "").strip().lower() == AccessMode.WRITE.value:
            return True
        raw_brief = row["brief_json"]
        if isinstance(raw_brief, str) and raw_brief:
            try:
                parsed = json.loads(raw_brief)
            except (ValueError, RecursionError):
                parsed = None
            if isinstance(parsed, dict) and str(parsed.get("access") or "").strip().lower() == AccessMode.WRITE.value:
                return True
    return False


def _run_claimed_attempt(
    *,
    ledger: Ledger,
    breakers: CircuitBreakerManager,
    discovery: DiscoveryEngine,
    pool: WorktreePool,
    paths: OhBrosPaths,
    task_row: dict[str, Any],
    run_row: dict[str, Any],
    brief: TaskBrief,
    agent: AgentRecord | None,
    agent_id: str,
    attempt: int,
    slot_id: str,
    bucket_key: str,
    waited_s: float,
    feedback: str,
    start_ts: float,
    attempt_cleanup: ExitStack,
    crash_context: dict[str, str],
    lease_lost: threading.Event | None = None,
    phase_state: dict[str, Any] | None = None,
    use_decoupled_leases: bool = False,
    max_global: int = 6,
    chan_limit: int = 2,
    max_parallel_writers: int | None = None,
    lease_wait_timeout_s: float = 300.0,
    set_channel_slot: Callable[[str | None], str | None] | None = None,
    release_channel_slot: Callable[[], None] | None = None,
) -> TaskExecutionResult:
    lease_lost = lease_lost or threading.Event()
    phase_state = phase_state if phase_state is not None else {}
    task_id = str(task_row["task_id"])
    project_root = Path(run_row["project_root"])
    run_dir = paths.runs_dir / task_row["run_id"]
    attempt_dir = run_dir / "tasks" / task_id / f"a{attempt}"
    prompt_file = attempt_dir / "prompt.md"
    ws: PreparedWorkspace | None = None
    selfcheck_lock = threading.Lock()
    selfcheck_thread: threading.Thread | None = None

    def _selfcheck_is_alive() -> bool:
        with selfcheck_lock:
            worker_t = selfcheck_thread
        return worker_t is not None and worker_t.is_alive()

    def _clear_active_selfcheck_worktree_path() -> None:
        if ws is None:
            return
        try:
            ledger.clear_task_worktree_path(
                task_id,
                attempt=attempt,
                expected_worktree_path=str(ws.work_dir),
            )
        except Exception:
            pass

    tracker = LiveActivityTracker(
        attempt_dir, run_id=task_row["run_id"], task_id=task_row["task_id"], attempt=attempt,
        agent_id=agent_id, family=task_row["family"], model=task_row.get("model"),
        effort=task_row.get("effort"), tier=task_row.get("tier"),
    )
    # An exception before a result is committed must still close the attempt's live view.
    attempt_cleanup.callback(tracker.finish, state=TaskState.INTERRUPTED.value)
    tracker.set_phase("worktree", "Preparing workspace")

    def _current_phase_timings() -> dict[str, Any]:
        return _build_phase_timings(
            start_ts=start_ts,
            worktree_s=float(phase_state.get("worktree_s", 0.0)),
            hydrate_s=float(phase_state.get("hydrate_s", 0.0)),
            ttft_s=float(phase_state.get("ttft_s", 0.0)),
            agent_exec_s=float(phase_state.get("agent_exec_s", 0.0)),
            checks_s=float(phase_state.get("checks_s", 0.0)),
            baseline_s=float(phase_state.get("baseline_s", 0.0)),
            spawn_s=float(phase_state.get("spawn_s", 0.0)),
            output_buffered=bool(phase_state.get("output_buffered", False)),
            agent_transport=str(phase_state.get("agent_transport", "")),
            pool_miss_reason=str(phase_state.get("pool_miss_reason", "")),
            process_warm_hit=bool(phase_state.get("process_warm_hit", False)),
            session_resume_hit=bool(phase_state.get("session_resume_hit", False)),
        )

    def finish_attempt(
        *,
        state: TaskState,
        obs: ObservedReport,
        claimed: ClaimedReport | None = None,
        cache_hits: dict[str, bool] | None = None,
    ) -> TaskExecutionResult:
        if _selfcheck_is_alive():
            _clear_active_selfcheck_worktree_path()
        if not obs.phase_timings:
            obs = obs.model_copy(update={"phase_timings": _current_phase_timings()})
        return _finish(
            ledger,
            task_row=task_row,
            attempt=attempt,
            state=state,
            obs=obs,
            slot_id=slot_id,
            claimed=claimed,
            tracker=tracker,
            cache_hits=cache_hits,
        )
    contract = load_project_contract(project_root)
    attempt_dir.mkdir(parents=True, exist_ok=True)
    events_file = attempt_dir / "events.ndjson"
    stderr_file = attempt_dir / "stderr.log"
    report_file = attempt_dir / "report.md"
    diff_file = attempt_dir / "diff.patch"
    provider = task_row.get("provider") or (agent.vendor if agent else None)
    common_obs: dict[str, Any] = {
        "model": task_row.get("model"),
        "effort": task_row.get("effort"),
        "provider": provider,
        "provider_channel": bucket_key,
        "queue_waited_s": waited_s,
        "sandbox_mode_used": SANDBOX_NATIVE,
    }

    if agent is None or not agent.selected_binary:
        obs = _observed(
            agent_id=agent_id,
            family=str(task_row["family"]),
            cwd=str(project_root),
            exit_code=127,
            duration_s=0.0,
            failure_kind=FailureKind.UNINSTALLED,
            failure_detail=f"Agent '{agent_id}' executable is no longer installed on this machine.",
            **common_obs,
        )
        return finish_attempt(state=TaskState.INTERRUPTED, obs=obs)

    # ── Step 3: isolated workspace (lease already held) ─────────────────────
    worktree_s = 0.0
    hydrate_s = 0.0
    baseline_s = 0.0
    ttft_s = 0.0
    ttft_recorded = False
    spawn_s = 0.0
    spawn_recorded = False
    output_buffered = False
    agent_transport = ""
    pool_miss_reason = ""
    agent_exec_s = 0.0
    checks_s = 0.0
    is_read_only = brief.access == AccessMode.READ_ONLY
    reuse_dir = (
        Path(task_row["worktree_path"])
        if (not is_read_only and brief.session_mode == "resume" and task_row.get("worktree_path"))
        else None
    )
    if reuse_dir and task_row.get("result_json"):
        previous = json.loads(task_row["result_json"]).get("observed", {})
        if previous.get("cwd") == str(reuse_dir) and str(previous.get("failure_detail", "")).startswith(
            _HOST_TAMPERING_DETAIL
        ):
            obs = _observed(
                agent_id=agent.agent_id, family=agent.family, cwd=str(reuse_dir), exit_code=-1,
                duration_s=round(time.monotonic() - start_ts, 2),
                failure_kind=FailureKind.PERMISSION_BLOCKED, failure_detail=previous["failure_detail"],
                **common_obs,
            )
            return finish_attempt(state=TaskState.FAILED, obs=obs)
    if reuse_dir is not None and _is_selfcheck_worktree_active(reuse_dir, paths=paths):
        # Never reuse a worktree while an older attempt's background SelfCheckPortal thread is still running on it.
        reuse_dir = None
    is_git, toplevel, head_commit = detect_git_repo(project_root)
    host_root = toplevel or project_root
    base_commit = run_row.get("base_commit") or head_commit

    task_dir = attempt_dir.parent
    slot_generation: str | None = None
    prep_non_git_int_digest: str | None = None
    resumed_non_git_excludes: list[str] | None = None
    wt_start = time.monotonic()
    phase_state["_wt_start"] = wt_start
    if reuse_dir and reuse_dir.exists():
        resume_baseline = task_dir / "baselines" / reuse_dir.name
        if not resume_baseline.is_dir() or is_reparse_or_symlink(resume_baseline):
            sibling_baseline = reuse_dir.parent / f"{reuse_dir.name}.baseline"
            if sibling_baseline.is_dir() and not is_reparse_or_symlink(sibling_baseline):
                resume_baseline = sibling_baseline
            else:
                resume_baseline = run_dir / "baseline_snapshot"
        ws_base_commit = (task_row.get("base_commit_used") or base_commit) if is_git else base_commit
        reused_resume_hashes: dict[str, str] = {}
        has_reused_resume_hashes = False
        resume_budget_excludes = (
            [] if is_git else _non_git_integration_budget_excludes(contract, is_read_only=is_read_only)
        )
        wt_root_preflight = resolve_worktree_root(project_root, paths=paths)
        if brief.depends_on:
            fresh_run_row = ledger.get_run(task_row["run_id"]) or run_row
            if is_git:
                git_root = toplevel or project_root
                latest_upstream_tip = _integrated_upstream_tip(ledger, fresh_run_row, brief, git_root)
                if latest_upstream_tip and latest_upstream_tip != ws_base_commit:
                    phase_state.pop("_wt_start", None)
                    phase_state["worktree_s"] = _non_neg_s(time.monotonic() - wt_start)
                    old_short = (ws_base_commit or "none")[:12]
                    obs = _observed(
                        agent_id=agent.agent_id,
                        family=agent.family,
                        cwd=str(reuse_dir),
                        exit_code=-1,
                        duration_s=round(time.monotonic() - start_ts, 2),
                        failure_kind=FailureKind.CANCELLED,
                        failure_detail=(
                            f"Task '{task_id}' aborted before resume; upstream integration "
                            f"advanced from {old_short} to {latest_upstream_tip[:12]} before resume."
                        ),
                        **common_obs,
                    )
                    return finish_attempt(state=TaskState.INTERRUPTED, obs=obs)
            else:
                try:
                    fresh_int_snap = _resolve_non_git_integration_snapshot(fresh_run_row, run_dir, paths=paths)
                    if fresh_int_snap is not None:
                        preflight_snapshot_budget(
                            fresh_int_snap,
                            wt_root_preflight,
                            extra_excludes=resume_budget_excludes,
                            max_bytes=contract.max_snapshot_bytes,
                            max_files=contract.max_snapshot_files,
                            copies=1,
                            min_free_bytes=0,
                        )
                    current_digest = (
                        _non_git_integration_snapshot_digest(
                            run_dir,
                            fresh_int_snap,
                            exclude_patterns=resume_budget_excludes,
                            max_files=contract.max_snapshot_files,
                            max_bytes=contract.max_snapshot_bytes,
                        )
                        if fresh_int_snap is not None
                        else None
                    )
                    digest_file = task_dir / "upstream_snapshot_digest.txt"
                    if is_reparse_or_symlink(digest_file):
                        raise WorkspaceSnapshotError(
                            f"Refusing symlink/reparse upstream snapshot digest file '{digest_file}'."
                        )
                    if digest_file.is_file():
                        raw_saved = digest_file.read_text(encoding="utf-8").strip()
                        saved_digest: str | None = raw_saved or None
                    elif (
                        fresh_int_snap is not None
                        and resume_baseline.is_dir()
                        and not is_reparse_or_symlink(resume_baseline)
                    ):
                        if _pre_upgrade_baseline_matches_integration(
                            run_dir,
                            fresh_int_snap,
                            resume_baseline,
                            exclude_patterns=resume_budget_excludes,
                            max_files=contract.max_snapshot_files,
                            max_bytes=contract.max_snapshot_bytes,
                            preflight_dest_parent=wt_root_preflight,
                            out_resume_hashes=reused_resume_hashes,
                        ):
                            saved_digest = current_digest
                            has_reused_resume_hashes = True
                        else:
                            saved_digest = _non_git_integration_snapshot_digest(
                                run_dir,
                                resume_baseline,
                                exclude_patterns=resume_budget_excludes,
                                max_files=contract.max_snapshot_files,
                                max_bytes=contract.max_snapshot_bytes,
                            )
                            if saved_digest == current_digest:
                                saved_digest = "pre-upgrade-mismatch"
                    else:
                        saved_digest = None
                except (WorkspaceSnapshotError, OSError, ValueError) as exc:
                    phase_state.pop("_wt_start", None)
                    phase_state["worktree_s"] = _non_neg_s(time.monotonic() - wt_start)
                    obs = _observed(
                        agent_id=agent.agent_id,
                        family=agent.family,
                        cwd=str(project_root),
                        exit_code=-1,
                        duration_s=round(time.monotonic() - start_ts, 2),
                        failure_kind=FailureKind.CRASH,
                        failure_detail=str(exc)[:600],
                        **common_obs,
                    )
                    return finish_attempt(state=TaskState.FAILED, obs=obs)
                prep_non_git_int_digest = saved_digest
                if current_digest != saved_digest:
                    phase_state.pop("_wt_start", None)
                    phase_state["worktree_s"] = _non_neg_s(time.monotonic() - wt_start)
                    old_short = (saved_digest or "none")[:12]
                    new_short = (current_digest or "none")[:12]
                    obs = _observed(
                        agent_id=agent.agent_id,
                        family=agent.family,
                        cwd=str(reuse_dir),
                        exit_code=-1,
                        duration_s=round(time.monotonic() - start_ts, 2),
                        failure_kind=FailureKind.CANCELLED,
                        failure_detail=(
                            f"Task '{task_id}' aborted before resume; upstream non-Git integration "
                            f"snapshot advanced from {old_short} to {new_short} before resume."
                        ),
                        **common_obs,
                    )
                    return finish_attempt(state=TaskState.INTERRUPTED, obs=obs)
        if not is_git:
            if not has_reused_resume_hashes:
                try:
                    if is_reparse_or_symlink(resume_baseline):
                        raise WorkspaceSnapshotError(
                            f"Refusing symlink/reparse resume baseline '{resume_baseline}'."
                        )
                    if not resume_baseline.is_dir():
                        raise WorkspaceSnapshotError(
                            f"Missing or invalid non-Git resume baseline directory '{resume_baseline}'; "
                            "refusing to resume worker without a valid baseline."
                        )
                    preflight_snapshot_budget(
                        resume_baseline,
                        wt_root_preflight,
                        extra_excludes=resume_budget_excludes,
                        max_bytes=contract.max_snapshot_bytes,
                        max_files=contract.max_snapshot_files,
                        copies=1,
                        min_free_bytes=0,
                    )
                    reused_resume_hashes = _bounded_filtered_snapshot_hashes(
                        resume_baseline,
                        exclude_patterns=resume_budget_excludes,
                        max_files=contract.max_snapshot_files,
                        max_bytes=contract.max_snapshot_bytes,
                        strict_root=True,
                    )
                    has_reused_resume_hashes = True
                except (WorkspaceSnapshotError, OSError, ValueError) as exc:
                    phase_state.pop("_wt_start", None)
                    phase_state["worktree_s"] = _non_neg_s(time.monotonic() - wt_start)
                    obs = _observed(
                        agent_id=agent.agent_id,
                        family=agent.family,
                        cwd=str(project_root),
                        exit_code=-1,
                        duration_s=round(time.monotonic() - start_ts, 2),
                        failure_kind=FailureKind.CRASH,
                        failure_detail=str(exc)[:600],
                        **common_obs,
                    )
                    return finish_attempt(state=TaskState.FAILED, obs=obs)
            resumed_non_git_excludes = resume_budget_excludes
        ws = PreparedWorkspace(
            mode="git_worktree" if is_git else "dir_snapshot",
            work_dir=reuse_dir,
            project_root=toplevel or project_root,
            base_commit=ws_base_commit,
            disposable=False,
            baseline_dir=None if is_git else resume_baseline,
            baseline_hashes={} if is_git else reused_resume_hashes,
        )
    elif is_git and toplevel and base_commit:
        upstream_tip = _integrated_upstream_tip(ledger, run_row, brief, toplevel)
        if upstream_tip:
            base_commit = upstream_tip  # dependants see their integrated upstream edits
        wt_root = resolve_worktree_root(toplevel, paths=paths)
        target_dir = wt_root / f"{task_row['run_id'][:8]}-{task_id}-a{attempt}"
        # Fresh Git worktrees use the fixed-path warm pool (`lease_mode="task"` keeps write slots pinned until
        # integration/cancellation so dead-PID cleanup never reclaims un-accepted edits).
        acquire_kwargs = _supported_kwargs(
            pool.acquire,
            task_id=task_id,
            allow_pool=True,
            lease_mode="pid" if is_read_only else "task",
        )
        if not is_read_only:
            if "allow_pool" not in acquire_kwargs:
                raise RuntimeError("WorktreePool.acquire lacks `allow_pool`; refusing to pool a write task worktree.")
            if "lease_mode" not in acquire_kwargs:
                acquire_kwargs["allow_pool"] = False
        wt_dir, _used_pool = pool.acquire(
            repo_root=toplevel, base_commit=base_commit, target_dir=target_dir, **acquire_kwargs
        )
        slot_generation = (
            pool.get_lock_generation(wt_dir) if hasattr(pool, "get_lock_generation") else None
        )
        ws = PreparedWorkspace(
            mode="git_worktree",
            work_dir=wt_dir,
            project_root=toplevel,
            base_commit=base_commit,
            disposable=is_read_only,
        )
    else:
        try:
            ro_dep_int_snapshot: Path | None = None
            if not is_git and is_read_only and brief.depends_on:
                ro_dep_int_snapshot = _resolve_non_git_integration_snapshot(run_row, run_dir, paths=paths)
            if (
                not is_git
                and is_read_only
                and ro_dep_int_snapshot is None
                and project_root.is_dir()
                and _adapter_supports_direct_read_only(agent, paths)[0]
            ):
                # Non-Git read-only task without integrated upstream state on a read-only-capable adapter:
                # run directly against `project_root` (zero copy).
                ws = prepare_direct_workspace(project_root)
            else:
                if ro_dep_int_snapshot is not None:
                    # Non-Git read-only dependant: run against an isolated copy of `integration/snapshot`
                    # excluding only internal integration markers, never pre-apply `project_root` or stale baseline.
                    snapshot_source = ro_dep_int_snapshot
                    snapshot_excludes: list[str] = list(_NON_GIT_INTEGRATION_EXCLUDES)
                    work_parent = resolve_worktree_root(project_root, paths=paths)
                    preflight_snapshot_budget(
                        ro_dep_int_snapshot,
                        work_parent,
                        extra_excludes=snapshot_excludes,
                        max_bytes=contract.max_snapshot_bytes,
                        max_files=contract.max_snapshot_files,
                        copies=1,
                    )
                    prep_non_git_int_digest = _non_git_integration_snapshot_digest(
                        run_dir,
                        ro_dep_int_snapshot,
                        exclude_patterns=snapshot_excludes,
                        max_files=contract.max_snapshot_files,
                        max_bytes=contract.max_snapshot_bytes,
                    )
                else:
                    baseline_copy = _ensure_run_baseline_snapshot(
                        run_dir,
                        project_root,
                        paths=paths,
                        extra_excludes=contract.snapshot_exclude,
                        max_bytes=contract.max_snapshot_bytes,
                        max_files=contract.max_snapshot_files,
                    )
                    snapshot_source = baseline_copy
                    snapshot_excludes = list(contract.snapshot_exclude)
                    if not is_read_only:
                        int_snapshot = _resolve_non_git_integration_snapshot(run_row, run_dir, paths=paths)
                        if int_snapshot is not None:
                            snapshot_source = int_snapshot
                            for marker in _NON_GIT_INTEGRATION_EXCLUDES:
                                if marker not in snapshot_excludes:
                                    snapshot_excludes.append(marker)
                            if brief.depends_on:
                                work_parent = resolve_worktree_root(project_root, paths=paths)
                                preflight_snapshot_budget(
                                    int_snapshot,
                                    work_parent,
                                    extra_excludes=snapshot_excludes,
                                    max_bytes=contract.max_snapshot_bytes,
                                    max_files=contract.max_snapshot_files,
                                    copies=1,
                                )
                                prep_non_git_int_digest = _non_git_integration_snapshot_digest(
                                    run_dir,
                                    int_snapshot,
                                    exclude_patterns=snapshot_excludes,
                                    max_files=contract.max_snapshot_files,
                                    max_bytes=contract.max_snapshot_bytes,
                                )
                ws = prepare_isolated_workspace(
                    project_root=project_root,
                    run_id=task_row["run_id"],
                    task_id=task_id,
                    attempt=attempt,
                    disposable=is_read_only,
                    paths=paths,
                    **_supported_kwargs(
                        prepare_isolated_workspace,
                        snapshot_source=snapshot_source,
                        extra_excludes=snapshot_excludes,
                        max_snapshot_bytes=contract.max_snapshot_bytes,
                        max_snapshot_files=contract.max_snapshot_files,
                    ),
                )
                if not is_git and not is_read_only and brief.depends_on:
                    digest_file = task_dir / "upstream_snapshot_digest.txt"
                    if is_reparse_or_symlink(digest_file):
                        raise WorkspaceSnapshotError(
                            f"Refusing symlink/reparse upstream snapshot digest file '{digest_file}'."
                        )
                    write_text_atomic(digest_file, prep_non_git_int_digest or "")
        except WorkspaceSnapshotError as exc:
            phase_state.pop("_wt_start", None)
            phase_state["worktree_s"] = _non_neg_s(time.monotonic() - wt_start)
            obs = _observed(
                agent_id=agent.agent_id,
                family=agent.family,
                cwd=str(project_root),
                exit_code=-1,
                duration_s=round(time.monotonic() - start_ts, 2),
                failure_kind=FailureKind.CRASH,
                failure_detail=str(exc)[:600],
                **common_obs,
            )
            return finish_attempt(state=TaskState.FAILED, obs=obs)
    phase_state.pop("_wt_start", None)
    worktree_s = _non_neg_s(time.monotonic() - wt_start)
    phase_state["worktree_s"] = worktree_s

    if ws.mode == "git_worktree" and ws.base_commit and hasattr(ledger, "set_task_base_commit_used"):
        ledger.set_task_base_commit_used(task_id, ws.base_commit, attempt=attempt)

    if not is_read_only:
        ledger.set_task_paths(task_id, prompt_path=str(prompt_file), worktree_path=str(ws.work_dir))
    else:
        ledger.set_task_paths(task_id, prompt_path=str(prompt_file))

    poisoned_workspace = True
    released = False
    hydrated_baseline_dir: Path | None = None

    def release_workspace() -> None:
        nonlocal poisoned_workspace, released
        if released:
            return
        if _selfcheck_is_alive():
            poisoned_workspace = True
            _clear_active_selfcheck_worktree_path()
            # Never reset, reuse, or destroy `ws.work_dir` synchronously while an in-flight
            # background SelfCheckPortal frozen overlay is still active on it.
            if ws is not None and ws.disposable and ws.mode == "git_worktree" and ws.base_commit:
                ledger.enqueue_cleanup(
                    str(ws.work_dir),
                    "git_worktree",
                    "Deferred cleanup: background SelfCheckPortal thread still active at exit.",
                )
            return
        released = True
        if ws is not None and ws.disposable and ws.mode != "direct":
            if ws.mode == "git_worktree" and ws.base_commit:
                pool.release(
                    repo_root=ws.project_root,
                    work_dir=ws.work_dir,
                    base_commit=ws.base_commit,
                    poisoned=poisoned_workspace,
                    **_supported_kwargs(pool.release, task_id=task_id, generation=slot_generation),
                )
            else:
                cleanup_workspace(ws)
        if (
            ws is not None
            and hydrated_baseline_dir is not None
            and hydrated_baseline_dir.exists()
            and (ws.disposable or poisoned_workspace)
        ):
            # Disposable/poisoned non-Git attempts must not leak hydrated snapshot copies under runs_dir.
            shutil.rmtree(hydrated_baseline_dir, ignore_errors=True)

    # Keep the original task prompt: the sandbox fallback must never resume on an auto-resume/inner-heal shim.
    initial_prompt_text = ""
    budget_plan: ToolBudgetPlan | None = None
    budget_tracker: ToolBudgetTracker | None = None
    with ExitStack() as preparation:
        preparation.callback(release_workspace)
        sandbox_mode, sandbox_reason = resolve_sandbox_mode(
            agent_id=agent.agent_id, access=brief.access, cwd=ws.work_dir, project_root=host_root, paths=paths,
        )
        common_obs["sandbox_mode_used"] = sandbox_mode
        crash_context.update(sandbox_mode_used=sandbox_mode, cwd=str(ws.work_dir))
        disable_shell_tools = _native_dsh_file_only(agent, brief.access, sandbox_mode)
        ver = agent.version or "unknown"
        mkey = mode_breaker_key(agent.agent_id, ver, brief.access.value, sandbox_mode=sandbox_mode)
        mode_breaker = breakers.evaluate(mkey)
        if mode_breaker.state == BreakerState.OPEN and not (
            disable_shell_tools and mode_breaker.failure_kind == FailureKind.SANDBOX_BROKEN
        ):
            obs = _observed(
                agent_id=agent.agent_id, family=agent.family, cwd=str(ws.work_dir), exit_code=-1,
                duration_s=round(time.monotonic() - start_ts, 2),
                failure_kind=mode_breaker.failure_kind,
                failure_detail=f"Mode circuit open ({sandbox_reason}): {mode_breaker.reason}",
                **common_obs,
            )
            return finish_attempt(state=TaskState.FAILED, obs=obs)

        # Step 4: Project Dependency Hydration (with Python false-green guard, reparse whitelist & Git RO zero-hydration)
        all_checks, frozen_paths = _collect_all_checks_and_frozen(brief, contract)
        tracker.set_phase("hydrating", "Hydrating workspace", sandbox_mode=sandbox_mode, worktree_path=str(ws.work_dir))
        if ws.mode == "direct":
            tracker.set_phase("direct", "Using direct read-only workspace", sandbox_mode=sandbox_mode, worktree_path=str(ws.work_dir))
            hydration = HydrationResult(ok=True)
            hydrate_s = 0.0
        elif is_read_only and ws.mode == "git_worktree" and not all_checks:
            hydration = HydrationResult(ok=True)
            hydrate_s = 0.0
        else:
            hyd_start = time.monotonic()
            phase_state["_hyd_start"] = hyd_start
            hydration = hydrate_workspace(
                project_root=project_root,
                work_dir=ws.work_dir,
                read_only=is_read_only,
                attempt_dir=attempt_dir,
                contract=contract,
                **_supported_kwargs(hydrate_workspace, reused_worktree=(reuse_dir is not None)),
            )
            phase_state.pop("_hyd_start", None)
            hydrate_s = _non_neg_s(time.monotonic() - hyd_start)
        phase_state["hydrate_s"] = hydrate_s
        ws.allowed_reparse.update(hydration.allowed_reparse)
        ws.allowed_reparse_targets.update(hydration.allowed_reparse_targets)
        ws_idents = getattr(ws, "allowed_reparse_target_identities", None)
        if isinstance(ws_idents, dict):
            ws_idents.update(hydration.allowed_reparse_target_identities)
        if not hydration.ok:
            poisoned_workspace = True
            obs = _observed(
                agent_id=agent.agent_id,
                family=agent.family,
                cwd=str(ws.work_dir),
                exit_code=1,
                duration_s=round(time.monotonic() - start_ts, 2),
                failure_kind=FailureKind.CRASH,
                failure_detail=f"Hydration failed: {hydration.error}",
                hydration_manifest_ref=str(hydration.manifest_path) if hydration.manifest_path else None,
                **common_obs,
            )
            return finish_attempt(state=TaskState.FAILED, obs=obs)
        if ws.mode == "dir_snapshot" and hydration.steps_run and not reuse_dir:
            # Hydration output is part of the starting point, never a worker edit.
            baselines_root = attempt_dir.parent / "baselines"
            target_baseline = baselines_root / ws.work_dir.name
            old_baseline_dir = ws.baseline_dir
            staging: Path | None = None
            try:
                preflight_snapshot_budget(
                    ws.work_dir,
                    baselines_root,
                    extra_excludes=contract.snapshot_exclude,
                    max_bytes=contract.max_snapshot_bytes,
                    max_files=contract.max_snapshot_files,
                    copies=1,
                )
                try:
                    baselines_root.mkdir(parents=True, exist_ok=True)
                except OSError as exc:
                    if _is_snapshot_disk_full(exc):
                        raise WorkspaceSnapshotError(
                            f"Disk full while creating hydrated baseline root '{baselines_root}': {exc}"
                        ) from exc
                    raise
                staging = _make_snapshot_staging_dir(
                    baselines_root, f".staging-{ws.work_dir.name}-")
                copy_tree_without_links(
                    ws.work_dir,
                    staging,
                    extra_excludes=contract.snapshot_exclude,
                    max_bytes=contract.max_snapshot_bytes,
                    max_files=contract.max_snapshot_files,
                )
                if target_baseline.exists():
                    shutil.rmtree(target_baseline, ignore_errors=True)
                try:
                    os.rename(staging, target_baseline)
                except OSError as exc:
                    if _is_snapshot_disk_full(exc):
                        raise WorkspaceSnapshotError(
                            f"Disk full while publishing hydrated baseline '{target_baseline}': {exc}"
                        ) from exc
                    raise
                staging = None
                hydrated_baseline_dir = target_baseline
                if (old_baseline_dir is not None and ws.owns_baseline_dir
                        and old_baseline_dir != target_baseline and old_baseline_dir.exists()):
                    shutil.rmtree(old_baseline_dir, ignore_errors=True)
                ws.baseline_dir = target_baseline
                ws.owns_baseline_dir = True
                ws.baseline_hashes = snapshot_directory_hashes(target_baseline)
            except WorkspaceSnapshotError as exc:
                poisoned_workspace = True
                obs = _observed(
                    agent_id=agent.agent_id,
                    family=agent.family,
                    cwd=str(ws.work_dir),
                    exit_code=-1,
                    duration_s=round(time.monotonic() - start_ts, 2),
                    failure_kind=FailureKind.CRASH,
                    failure_detail=str(exc)[:600],
                    **common_obs,
                )
                return finish_attempt(state=TaskState.FAILED, obs=obs)
            finally:
                if staging is not None and staging.exists():
                    shutil.rmtree(staging, ignore_errors=True)

        # Step 5: Freeze test paths & ensure cached baseline BEFORE any carried edits can touch the tree
        freeze_dir: Path | None = None
        if ws.mode != "direct":
            with _file_mutex(paths.data_dir / "workspace_locks" / f"freeze-{task_row['run_id']}.sqlite"):
                freeze_dir = freeze_test_paths(
                    source_root=ws.work_dir,
                    run_dir=run_dir,
                    frozen_paths=frozen_paths, base_commit=ws.base_commit,
                )
        baseline_map: dict[str, dict[str, Any]] = {}
        ran_prespawn_baseline = False
        if not is_read_only and contract.verification.baseline_required and all_checks:
            # Only differential modes need a real pre-spawn run; `must_pass`/`expect_red` are cache-only
            # lookups, so a cold cache never pays for commands whose baseline verdict is never consulted.
            prespawn_checks, cache_only_checks = filter_prespawn_baseline_checks(all_checks)
            ran_prespawn_baseline = bool(prespawn_checks)
            baseline_start = time.monotonic()
            try:
                baseline_map = ensure_baseline(
                    ledger=ledger,
                    project_root=project_root,
                    base_commit=ws.base_commit,
                    baseline_cwd=ws.work_dir,
                    checks=prespawn_checks,
                    cache_only_checks=cache_only_checks,
                    contract=contract,
                    extra_env=hydration.extra_env,
                    frozen_digest=compute_frozen_dir_digest(freeze_dir),
                )
            finally:
                baseline_s = _non_neg_s(time.monotonic() - baseline_start)
                phase_state["baseline_s"] = baseline_s

        # Step 6: Optional `carry_diff` patch apply (only when explicitly requested on reroute)
        if brief.handoff_mode == "carry_diff" and brief.carry_patch_path and ws.mode == "git_worktree":
            cpath = Path(brief.carry_patch_path)
            if cpath.exists():
                apply_r = _run_git(ws.work_dir, ["apply", "--3way", "--whitespace=nowarn", str(cpath)])
                if apply_r.returncode != 0:
                    poisoned_workspace = True
                    detail = " ".join((apply_r.stderr or apply_r.stdout or "").split())[:400]
                    obs = _observed(
                        agent_id=agent.agent_id,
                        family=agent.family,
                        cwd=str(ws.work_dir),
                        exit_code=apply_r.returncode,
                        duration_s=round(time.monotonic() - start_ts, 2),
                        failure_kind=FailureKind.CRASH,
                        failure_detail=f"carry_diff patch failed to apply ({cpath}): {detail}",
                        **common_obs,
                    )
                    return finish_attempt(state=TaskState.FAILED, obs=obs)

        adapter = get_adapter(agent.agent_id, paths=paths, **_supported_kwargs(get_adapter, adapter_kind=agent.adapter))
        adapter_kind = (
            "generic_cli"
            if isinstance(adapter, GenericCLIAdapter)
            else (str(getattr(adapter, "agent_id", "") or "").strip() or str(agent.adapter or agent.agent_id))
        )
        resume_sid = (
            brief.resume_session_id or task_row.get("session_id")
            if brief.session_mode == "resume"
            else None
        )
        use_resume_delta = bool(
            brief.session_mode == "resume"
            and brief.role != TaskRole.VERIFY_REVIEW
            and _adapter_supports_resume(adapter, agent, resume_sid)
        )

        # Render worker prompt (injecting blind review pack content if `review_target` set)
        extra_inst = brief.extra_instructions
        if disable_shell_tools:
            extra_inst = (
                f"{extra_inst}\n\nNote: Shell tools are disabled in this native sandbox; complete edits using file tools "
                "directly — Oh-Bros Hub will run verification checks independently."
            ).strip()
        refs = [Path(ref) for ref in brief.upstream_refs]
        review_meta: dict[str, str] = {}
        pack_ref = None
        if brief.role == TaskRole.VERIFY_REVIEW and brief.review_target:
            pack_ref, review_meta = _select_blind_review_pack(
                refs,
                run_id=task_row["run_id"],
                run_dir=run_dir,
                brief=brief,
                ledger=ledger,
                paths=paths,
            )
            if pack_ref is None:
                expected_state_id = ""
                if (
                    brief.review_target == "integration"
                    and not (brief.safety_override_reason or "").strip()
                ):
                    try:
                        expected_state, _ = _live_review_target_state(
                            run_id=task_row["run_id"], target="integration", ledger=ledger, paths=paths
                        )
                    except Exception:
                        expected_state = ""
                    if _prior_integration_pack_state_mismatched(
                        refs, run_dir=run_dir, expected_state=expected_state
                    ):
                        # `oh_bros_prepare` verified Gate 4b on H1; queued integration work may have
                        # advanced the tree to H2. Never rebuild a blind pack on unverified state.
                        from oh_bros.workspace.integrator import _evaluate_release_gate

                        gate = _evaluate_release_gate(run_row, run_dir, ledger)
                        if (
                            gate.get("active_failures")
                            or gate.get("verification_deferred")
                            or not gate.get("proof_ok")
                        ):
                            obs = _observed(
                                agent_id=agent.agent_id,
                                family=agent.family,
                                cwd=str(ws.work_dir),
                                exit_code=1,
                                duration_s=round(time.monotonic() - start_ts, 2),
                                failure_kind=FailureKind.CANCELLED,
                                failure_detail=(
                                    "Integration state advanced while review was queued and new state "
                                    "lacks full verification proof."
                                ),
                                **common_obs,
                            )
                            return finish_attempt(state=TaskState.FAILED, obs=obs)
                        expected_state_id = str(gate.get("state_id") or "")
                pack_kwargs = {"expected_state_id": expected_state_id} if expected_state_id else {}
                pack_ref = build_blind_review_pack(
                    task_row["run_id"], target=brief.review_target, ledger=ledger,
                    paths=paths, review_paths=brief.review_paths or None,
                    **_supported_kwargs(build_blind_review_pack, **pack_kwargs),
                ).pack_path
                review_meta = parse_blind_review_pack_metadata(pack_ref)
            if review_meta.get("review_target") != brief.review_target:
                raise ValueError("Blind review pack target mismatch.")
            # Review isolation: inline ONLY the selected blind pack, never extra 64K upstream refs.
            refs = [pack_ref]
        if refs and not use_resume_delta:
            ref_texts: list[str] = []
            for rp in refs[:3]:
                if rp.is_file():
                    if rp == pack_ref:
                        # Prompt view only: the on-disk pack + manifest stay byte-identical for replay.
                        content = render_blind_pack_for_prompt(rp)
                    else:
                        with rp.open(encoding="utf-8", errors="replace") as stream:
                            # A host-built pack contains a capped diff plus the full specification and metadata.
                            content = stream.read(BLIND_REVIEW_MAX_DIFF_CHARS)
                    ref_texts.append(_escape_upstream_close(content))
            if ref_texts:
                extra_inst = (extra_inst + "\n\n<upstream untrusted>\n" + "\n---\n".join(ref_texts) + "\n</upstream>").strip()
        effective_brief = brief.model_copy(update={"extra_instructions": extra_inst})

        context_pack_markdown = ""
        ctx_pack: ContextPack | None = None
        pack_brief = _prepare_context_pack_brief(
            brief, review_meta=review_meta, all_checks=all_checks, work_dir=ws.work_dir
        )
        # A bare read-only inspection has nothing to pack; building it only pays stat/walk costs.
        # Judge the ACTUAL pack brief: VERIFY_REVIEW `review_paths` populate `pack_brief.files`, so
        # a raw `brief` without files must never skip its ContextPack.
        skip_context_pack = pack_brief is None or (
            is_read_only and not pack_brief.files and not pack_brief.write_scope and not all_checks
        )
        # A pooled/new Git worktree at `base_commit` is pristine by construction (no carried edits, no
        # resumed directory), so the pack builder can trust that instead of spawning `git status`.
        assume_clean = bool(
            ws.mode == "git_worktree"
            and ws.base_commit
            and brief.handoff_mode != "carry_diff"
            and reuse_dir is None
            and not hydration.copied_env_files
            and not contract.hydration.custom_commands
            and not ran_prespawn_baseline
            # Only a warm Python hit (already verified) or no Python work at all leaves the tree clean;
            # `uv sync`, `npm ci`, `custom:*`, cargo, ... may have mutated files after checkout.
            and all(
                step in ("uv_sync:warm_hit", "python:editable_root_verified")
                for step in hydration.steps_run
            )
            # A spawned editable probe imports/runs project code inside the tree: only a warm trust-cache
            # hit may keep the worktree pristine-by-construction.
            and not getattr(hydration, "editable_probe_ran", False)
        )
        if not use_resume_delta and pack_brief is not None and not skip_context_pack:
            pack_cache_dir = paths.cache_dir / "context_packs"
            ctx_pack = build_context_pack(
                work_dir=ws.work_dir,
                project_root=project_root,
                base_commit=ws.base_commit,
                brief=pack_brief,
                contract=contract,
                all_checks=all_checks,
                baseline_map=baseline_map,
                cache_dir=pack_cache_dir,
                allowed_paths=(brief.review_paths or None) if brief.role == TaskRole.VERIFY_REVIEW else None,
                assume_clean=assume_clean,
            )
            if brief.role != TaskRole.VERIFY_REVIEW or (ctx_pack.included_files and ctx_pack.rendered_markdown.strip()):
                context_pack_markdown = ctx_pack.rendered_markdown
                if brief.role == TaskRole.VERIFY_REVIEW:
                    context_pack_markdown = sanitize_blind_review_text(context_pack_markdown)
                common_obs["context_pack_ref"] = str(pack_cache_dir / f"{ctx_pack.pack_id}.json")
                common_obs["context_pack_cache_hit"] = bool(ctx_pack.cache_hit)

        role_label = str(getattr(brief.role, "value", brief.role))
        review_diff_files = (
            (parse_pack_file_list(review_meta, "target_diff_files") or ())
            if brief.role == TaskRole.VERIFY_REVIEW
            else ()
        )
        ctx_pack_files = (
            tuple(getattr(ctx_pack, "included_files", ()) or ()) if ctx_pack is not None else ()
        )
        target_paths = build_budget_target_paths(
            files=brief.files,
            write_scope=brief.write_scope,
            review_paths=brief.review_paths,
            included_files=ctx_pack_files,
            review_diff_files=review_diff_files,
        )
        ctx_pack_included_count = len(ctx_pack_files) if ctx_pack is not None else 0
        ctx_pack_truncated = (
            bool(getattr(ctx_pack, "truncated", False)) if ctx_pack is not None else False
        )
        review_pack_truncated = (
            _is_review_pack_truncated(review_meta) if brief.role == TaskRole.VERIFY_REVIEW else False
        )
        context_gap = compute_context_gap(
            role=role_label,
            use_resume_delta=use_resume_delta,
            has_context_pack=(ctx_pack is not None),
            context_pack_included_count=ctx_pack_included_count,
            context_pack_truncated=ctx_pack_truncated,
            review_pack_truncated=review_pack_truncated,
        )
        start_effective_risk = RiskLevel(
            ledger.get_effective_risk(task_id, default_risk=brief.risk.value)
        )
        scope_top_level = {path.split("/", 1)[0] for path in target_paths if "/" in path}
        if contract.tool_budget.repo_scale == "auto" and not (
            len(target_paths) >= 16 or len(scope_top_level) >= 4
        ):
            probe_repo_scale_cached(project_root)
        budget_ctx = ToolBudgetContext(
            role=role_label,
            access=str(getattr(brief.access, "value", brief.access)),
            risk_effective=start_effective_risk.value,
            task_profile=brief.task_profile,
            target_paths=target_paths,
            has_context_pack=(ctx_pack is not None),
            context_pack_included_count=ctx_pack_included_count,
            context_pack_truncated=ctx_pack_truncated,
            review_pack_truncated=review_pack_truncated,
            use_resume_delta=use_resume_delta,
            is_read_only=is_read_only,
            project_root=project_root,
            base_commit=ws.base_commit,
            timeout_s=float(brief.timeout_s),
            adapter_kind=adapter_kind,
            prompt_char_len=0,
            kimi_prompt_file_path=str(attempt_dir / "prompt_in" / "task_prompt.md"),
        )
        budget_plan = resolve_tool_budget(
            brief=brief, contract=contract, context=budget_ctx, environ=os.environ
        )
        budget_tracker = ToolBudgetTracker(budget_plan, role=role_label)
        logger.debug(
            "tool budget resolved: mode=%s coverage_gap=%d", budget_plan.mode, context_gap
        )
        budget_guidance = budget_plan.render_prompt_guidance(
            remaining_wall_s=float(brief.timeout_s)
        )
        budget_guidance_compact = budget_plan.render_prompt_guidance(
            remaining_wall_s=float(brief.timeout_s), compact=True
        )

        effective_feedback = (
            _resolve_resume_feedback(
                feedback=feedback,
                brief=brief,
                ledger=ledger,
                run_id=task_row["run_id"],
                task_id=task_id,
            )
            if brief.session_mode == "resume"
            else feedback
        )
        if use_resume_delta:
            prompt_text = _render_resume_delta_prompt(
                brief,
                feedback=effective_feedback,
                task_id=task_id,
                attempt=attempt,
                budget_guidance=budget_guidance_compact,
            )
        else:
            prompt_text = render_worker_prompt(
                effective_brief,
                task_id=task_id,
                attempt=attempt,
                workspace_dir=str(ws.work_dir),
                feedback=effective_feedback,
                **_supported_kwargs(
                    render_worker_prompt,
                    context_pack_markdown=context_pack_markdown,
                    budget_guidance=budget_guidance,
                ),
            )
        write_text_atomic(prompt_file, prompt_text)
        budget_tracker.seed_initial_prompt(
            prompt_text,
            adapter_kind=adapter_kind,
            kimi_prompt_file=(
                str(attempt_dir / "prompt_in" / "task_prompt.md")
                if "kimi" in adapter_kind.lower() and len(prompt_text) > 12_000
                else None
            ),
        )
        if not initial_prompt_text:
            # Capture the first rendered prompt before auto-resume/inner-heal can replace it with a shim.
            initial_prompt_text = prompt_text

        process_warm_hit = False
        session_resume_hit = False
        phase_state["process_warm_hit"] = process_warm_hit
        phase_state["session_resume_hit"] = session_resume_hit
        env_overrides: dict[str, str] | None = None
        if _resolve_custom_env_overrides is not None:
            try:
                env_overrides = _resolve_custom_env_overrides(agent.agent_id, paths=paths) or None
            except Exception as exc:  # fail CLOSED: never launch with a half-resolved env
                obs = _observed(
                    agent_id=agent.agent_id,
                    family=agent.family,
                    cwd=str(ws.work_dir),
                    exit_code=-1,
                    duration_s=round(time.monotonic() - start_ts, 2),
                    failure_kind=FailureKind.CRASH,
                    failure_detail=(
                        f"Custom agent env resolution failed for '{agent.agent_id}': {type(exc).__name__}: {exc}"
                    )[:600],
                    **common_obs,
                )
                return finish_attempt(state=TaskState.FAILED, obs=obs)
        if lease_lost.is_set():
            poisoned_workspace = True
            obs = _observed(
                agent_id=agent.agent_id,
                family=agent.family,
                cwd=str(ws.work_dir),
                exit_code=-1,
                duration_s=round(time.monotonic() - start_ts, 2),
                failure_kind=FailureKind.CANCELLED,
                failure_detail="Concurrency lease lost before the worker was spawned; attempt aborted.",
                **common_obs,
            )
            return finish_attempt(state=TaskState.INTERRUPTED, obs=obs)
        attempt_cleanup.callback(preparation.pop_all().close)

    if budget_plan is None or budget_tracker is None:
        raise RuntimeError("Tool budget resolution did not run before execution.")
    tool_use_count = 0
    inner_heal_rounds = 0
    auto_resume_count = 0
    budget_wrapup_count = 0
    wrapup_completed = False
    acp_disabled_for_attempt = False
    acp_attempted = False
    cli_attempted = False
    acp_fallback_reason = ""
    codex_force_unelevated = False
    codex_unelevated_fallback_used = False
    codex_unelevated_active = False
    adapter_kind = (
        "generic_cli"
        if isinstance(adapter, GenericCLIAdapter)
        else (str(getattr(adapter, "agent_id", "") or "").strip() or str(agent.adapter or agent.agent_id))
    )
    output_buffered = adapter_kind == "generic_cli"
    phase_state["output_buffered"] = output_buffered
    resume_access = brief.access
    session_label = adapter_retained_access_label(adapter)
    if session_label and resume_sid and is_read_only:
        # A retained worktree belongs to a write attempt. A caller-supplied
        # session outside this task's ledger binding also lacks read-only provenance.
        if task_row.get("worktree_path") or resume_sid != task_row.get("session_id"):
            resume_access = AccessMode.WRITE

    def _budget_enforcement_kind() -> str:
        if isinstance(adapter, GenericCLIAdapter):
            return "unavailable"
        if output_buffered or bool(getattr(adapter, "buffers_tool_start", False)):
            return "buffered"
        return "live"

    def _current_budget_guidance(*, compact: bool) -> str:
        remaining_now = _remaining_exec_budget_s()
        return budget_plan.render_prompt_guidance(
            used_work_quarters=budget_tracker.work_quarters,
            used_raw_calls=budget_tracker.raw_calls,
            remaining_wall_s=remaining_now,
            compact=compact,
        )

    def _current_tool_budget_observation(*, aborted: bool) -> ToolBudgetObservation:
        return budget_tracker.to_observation(
            enforcement=_budget_enforcement_kind(),
            requires_budget_decision=bool(aborted and not wrapup_completed),
        )

    def reject_invocation(kind: FailureKind, reason: str) -> TaskExecutionResult:
        obs = _observed(
            agent_id=agent_id, family=agent.family, cwd=str(ws.work_dir), exit_code=-1,
            duration_s=round(time.monotonic() - start_ts, 2),
            failure_kind=kind, failure_detail=reason, **common_obs,
        )
        return finish_attempt(state=TaskState.FAILED, obs=obs)

    selfcheck_portal: SelfCheckPortal | None = (
        SelfCheckPortal(attempt_dir=attempt_dir) if (not is_read_only and all_checks) else None
    )
    portal_tampering_detected = False
    portal_tampered_files: set[str] = set()

    def _run_selfcheck_worker(guard_key: Path) -> None:
        nonlocal selfcheck_thread, portal_tampering_detected
        assert selfcheck_portal is not None
        try:
            res = selfcheck_portal.poll_and_run(
                work_dir=ws.work_dir,
                project_root=project_root,
                checks=all_checks,
                contract=contract,
                freeze_dir=freeze_dir,
                baseline_map=baseline_map,
                extra_env=hydration.extra_env,
            )
            if isinstance(res, dict) and res.get("test_tampering_detected"):
                with selfcheck_lock:
                    portal_tampering_detected = True
                    raw_tampered = res.get("tampered_files")
                    if isinstance(raw_tampered, list):
                        portal_tampered_files.update(str(p) for p in raw_tampered if str(p))
        except Exception:
            logger.debug("Background SelfCheckPortal run failed", exc_info=True)
        finally:
            _release_runner_selfcheck_guard(ws.work_dir, guard_key, paths=paths)
            with selfcheck_lock:
                if selfcheck_thread is threading.current_thread():
                    selfcheck_thread = None

    def _poll_selfcheck() -> None:
        nonlocal selfcheck_thread
        if selfcheck_portal is None or lease_lost.is_set():
            return
        if not (attempt_dir / SELFCHECK_REQUEST_NAME).exists():
            return
        with selfcheck_lock:
            if selfcheck_thread is not None and selfcheck_thread.is_alive():
                return
            if lease_lost.is_set() or not (attempt_dir / SELFCHECK_REQUEST_NAME).exists():
                return
            guard_key = _acquire_runner_selfcheck_guard(
                ws.work_dir,
                paths=paths,
                task_id=task_id,
                generation=slot_generation,
            )
            if guard_key is None:
                lease_lost.set()
                return
            worker_t = threading.Thread(
                target=_run_selfcheck_worker,
                args=(guard_key,),
                name=f"oh-bros-selfcheck-{task_id}-a{attempt}",
                daemon=True,
            )
            selfcheck_thread = worker_t
            try:
                worker_t.start()
            except Exception:
                _release_runner_selfcheck_guard(ws.work_dir, guard_key, paths=paths)
                selfcheck_thread = None
                raise

    def _join_in_flight_selfcheck(timeout_s: float = 0.0) -> bool:
        with selfcheck_lock:
            worker_t = selfcheck_thread
        if worker_t is None or not worker_t.is_alive():
            return True
        if timeout_s <= 0.0:
            return not worker_t.is_alive()
        deadline = time.monotonic() + timeout_s
        while worker_t.is_alive() and not lease_lost.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                break
            worker_t.join(timeout=min(0.05, remaining))
        return not worker_t.is_alive()

    total_waited_s = waited_s
    prev_round_failure_sig = str(task_row.get("last_failure_sig") or "")
    ratchet_seen_triggers: set[str] = set()
    # Anchored after pre-spawn prep + channel wait at the first execution round; inner-heal and
    # auto-resume rounds then spend from this single wall budget instead of multiplying it.
    exec_budget_start: float | None = None

    def _remaining_exec_budget_s() -> float | None:
        return None if exec_budget_start is None else float(brief.timeout_s) - (time.monotonic() - exec_budget_start)

    def _observe_step8() -> WorkspaceObservation:
        if ws.mode == "dir_snapshot" and resumed_non_git_excludes is not None:
            return _observe_bounded_non_git_workspace(
                ws,
                read_only=is_read_only,
                write_scope=brief.write_scope,
                exclude_patterns=resumed_non_git_excludes,
                max_files=contract.max_snapshot_files,
                max_bytes=contract.max_snapshot_bytes,
                preflight_dest_parent=resolve_worktree_root(project_root, paths=paths),
            )
        return observe_workspace_changes(
            ws,
            read_only=is_read_only,
            write_scope=brief.write_scope,
        )

    # Fallback-round state shared across spawn rounds.
    fresh_fallback_round = False
    codex_fallback_workspace_refused = False
    # Every match is accumulated across rounds regardless of the current risk level: a trigger that
    # fired while the task was already HIGH/CRITICAL must still be persisted on the ObservedReport.
    ratchet_matched_triggers: set[str] = set()
    gate_erosion_signals: list[dict[str, Any]] = []

    for _spawn_round in range(max(3, brief.max_inner_heal + 2)):
        budget_tracker.begin_round()
        tool_budget_aborted = False
        tool_budget_reason: str | None = None
        tool_budget_detail = ""
        sandbox_aborted = False
        sandbox_signature = ""
        blocked = kimi_project_config_preflight(ws.work_dir, paths=paths, agent_id=adapter_kind)
        if blocked:
            return reject_invocation(*blocked)
        blocked = omp_project_config_preflight(ws.work_dir, paths=paths, agent_id=adapter_kind)
        if blocked:
            return reject_invocation(*blocked)
        blocked = cursor_agent_project_config_preflight(ws.work_dir, paths=paths, agent_id=adapter_kind)
        if blocked:
            return reject_invocation(*blocked)
        if (
            session_label
            and resume_sid
            and is_read_only
            and (resume_access == AccessMode.WRITE or _session_has_write_provenance(ledger, task_row, resume_sid))
        ):
            return reject_invocation(
                FailureKind.PERMISSION_BLOCKED,
                f"{session_label} write session cannot resume with read-only access.",
            )
        rem_before_wait = _remaining_exec_budget_s()
        budget_exhausted_before_spawn = rem_before_wait is not None and rem_before_wait <= 0.0
        chan_slot: str | None = None
        if use_decoupled_leases and not budget_exhausted_before_spawn:
            round_lease_timeout_s = min(lease_wait_timeout_s, max(0.0, rem_before_wait)) if rem_before_wait is not None else lease_wait_timeout_s
            budget_capped_lease_wait = rem_before_wait is not None and rem_before_wait < lease_wait_timeout_s
            chan_slot, chan_waited_s = _wait_for_channel_lease(
                ledger, task_id=task_id, attempt=attempt, bucket_key=bucket_key,
                max_global=max_global, max_bucket=chan_limit, timeout_s=round_lease_timeout_s, lease_lost=lease_lost,
                max_parallel_writers=max_parallel_writers,
            )
            total_waited_s = round(total_waited_s + chan_waited_s, 3)
            common_obs["queue_waited_s"] = total_waited_s
            rem_on_miss = _remaining_exec_budget_s()
            if chan_slot is None and not lease_lost.is_set() and (budget_capped_lease_wait or (rem_on_miss is not None and rem_on_miss <= 0.0)):
                budget_exhausted_before_spawn = True
            elif lease_lost.is_set() or chan_slot is None:
                if chan_slot:
                    ledger.release_lease(chan_slot)
                fresh_unmodified = _round_is_fresh_unmodified(
                    lease_lost=lease_lost.is_set(),
                    inner_heal_rounds=inner_heal_rounds,
                    auto_resume_count=auto_resume_count,
                    codex_unelevated_fallback_used=codex_unelevated_fallback_used,
                )
                poisoned_workspace = not fresh_unmodified
                if (
                    not released
                    and fresh_unmodified
                    and not is_read_only
                    and ws.mode == "git_worktree"
                    and ws.base_commit
                    and not reuse_dir
                ):
                    released = True
                    pool.release(
                        repo_root=ws.project_root,
                        work_dir=ws.work_dir,
                        base_commit=ws.base_commit,
                        poisoned=False,
                        **_supported_kwargs(pool.release, task_id=task_id, generation=slot_generation),
                    )
                    ledger.clear_task_worktree_path(
                        task_id,
                        attempt=attempt,
                        expected_worktree_path=str(ws.work_dir),
                    )
                kind = FailureKind.CANCELLED if lease_lost.is_set() else FailureKind.LEASE_TIMEOUT
                detail = (
                    "Concurrency lease lost before model inference; attempt aborted."
                    if lease_lost.is_set()
                    else (
                        f"No concurrency lease for channel '{bucket_key}' within {lease_wait_timeout_s}s "
                        f"(limit {chan_limit}, global {max_global}); task re-queueable."
                    )
                )
                obs = _observed(
                    agent_id=agent.agent_id, family=agent.family, cwd=str(ws.work_dir), exit_code=-1,
                    duration_s=round(time.monotonic() - start_ts, 2), failure_kind=kind, failure_detail=detail, **common_obs,
                )
                return finish_attempt(state=TaskState.INTERRUPTED, obs=obs)
        if use_decoupled_leases and not budget_exhausted_before_spawn and chan_slot is not None:
            if set_channel_slot is not None:
                set_channel_slot(chan_slot)

            def _abort_after_channel_wait(detail: str) -> TaskExecutionResult:
                nonlocal released, poisoned_workspace
                if release_channel_slot is not None:
                    release_channel_slot()
                elif chan_slot is not None:
                    ledger.release_lease(chan_slot)
                fresh_unmodified = _round_is_fresh_unmodified(
                    lease_lost=False,
                    inner_heal_rounds=inner_heal_rounds,
                    auto_resume_count=auto_resume_count,
                    codex_unelevated_fallback_used=codex_unelevated_fallback_used,
                )
                poisoned_workspace = not fresh_unmodified
                if not released and fresh_unmodified and not is_read_only and not reuse_dir:
                    if ws.mode == "git_worktree" and ws.base_commit:
                        released = True
                        pool.release(
                            repo_root=ws.project_root,
                            work_dir=ws.work_dir,
                            base_commit=ws.base_commit,
                            poisoned=False,
                            **_supported_kwargs(pool.release, task_id=task_id, generation=slot_generation),
                        )
                        ledger.clear_task_worktree_path(
                            task_id,
                            attempt=attempt,
                            expected_worktree_path=str(ws.work_dir),
                        )
                    elif ws.mode == "dir_snapshot":
                        released = True
                        cleanup_workspace(ws)
                        if hydrated_baseline_dir is not None and hydrated_baseline_dir.exists():
                            shutil.rmtree(hydrated_baseline_dir, ignore_errors=True)
                        digest_file = task_dir / "upstream_snapshot_digest.txt"
                        if digest_file.exists() and not is_reparse_or_symlink(digest_file):
                            try:
                                digest_file.unlink()
                            except OSError:
                                pass
                        ledger.clear_task_worktree_path(
                            task_id,
                            attempt=attempt,
                            expected_worktree_path=str(ws.work_dir),
                        )
                obs = _observed(
                    agent_id=agent.agent_id,
                    family=agent.family,
                    cwd=str(ws.work_dir),
                    exit_code=-1,
                    duration_s=round(time.monotonic() - start_ts, 2),
                    failure_kind=FailureKind.CANCELLED,
                    failure_detail=detail,
                    **common_obs,
                )
                return finish_attempt(state=TaskState.INTERRUPTED, obs=obs)

            post_chan_unmet = ledger.get_unmet_dependencies(task_id)
            if post_chan_unmet:
                return _abort_after_channel_wait(
                    f"Task '{task_id}' aborted after channel lease wait; unmet dependencies "
                    f"(must be accepted and integrated first): {post_chan_unmet}"
                )
            if brief.depends_on:
                fresh_run_row = ledger.get_run(task_row["run_id"]) or run_row
                if ws.mode == "git_worktree":
                    git_root = toplevel or ws.project_root
                    latest_tip = _integrated_upstream_tip(ledger, fresh_run_row, brief, git_root)
                    if latest_tip and latest_tip != ws.base_commit:
                        old_short = (ws.base_commit or "none")[:12]
                        return _abort_after_channel_wait(
                            f"Task '{task_id}' aborted after channel lease wait; upstream integration "
                            f"advanced from {old_short} to {latest_tip[:12]} while waiting for channel lease."
                        )
                elif not is_git:
                    try:
                        fresh_int_snap = _resolve_non_git_integration_snapshot(fresh_run_row, run_dir, paths=paths)
                        post_wait_excludes = _non_git_integration_budget_excludes(
                            contract, is_read_only=is_read_only
                        )
                        if fresh_int_snap is not None:
                            preflight_snapshot_budget(
                                fresh_int_snap,
                                resolve_worktree_root(project_root, paths=paths),
                                extra_excludes=post_wait_excludes,
                                max_bytes=contract.max_snapshot_bytes,
                                max_files=contract.max_snapshot_files,
                                copies=1,
                                min_free_bytes=0,
                            )
                        fresh_int_digest = (
                            _non_git_integration_snapshot_digest(
                                run_dir,
                                fresh_int_snap,
                                exclude_patterns=post_wait_excludes,
                                max_files=contract.max_snapshot_files,
                                max_bytes=contract.max_snapshot_bytes,
                            )
                            if fresh_int_snap is not None
                            else None
                        )
                    except (WorkspaceSnapshotError, OSError, ValueError) as exc:
                        return _abort_after_channel_wait(
                            f"Task '{task_id}' aborted after channel lease wait; failed to verify non-Git "
                            f"integration snapshot: {exc}"
                        )
                    if fresh_int_digest != prep_non_git_int_digest:
                        return _abort_after_channel_wait(
                            f"Task '{task_id}' aborted after channel lease wait; upstream non-Git "
                            "integration snapshot changed while waiting for channel lease."
                        )
            rem_after_wait = _remaining_exec_budget_s()
            if rem_after_wait is not None and rem_after_wait <= 0.0:
                budget_exhausted_before_spawn = True
        append_logs = _round_append_logs(
            inner_heal_rounds=inner_heal_rounds,
            auto_resume_count=auto_resume_count,
            fresh_fallback_round=fresh_fallback_round,
        )
        fresh_fallback_round = False
        timed_out_reason = "timeout" if budget_exhausted_before_spawn else ""
        exit_code = -1
        sandbox_fast_fail = False
        rc0_sandbox_degraded = False
        last_message_file: Path | None = None
        pre_host_meta = (
            snapshot_critical_host_metadata(project_root=host_root, paths=paths)
            if sandbox_mode == SANDBOX_WORKTREE_UNCONFINED else None
        )
        worker_error: Exception | None = None
        acp_result: ACPTurnResult | None = None
        io_state: _RoundIOState | None = None
        cli_process_started = False
        cli_process_spawned = False
        cli_resume_args_emitted = False
        prestart_lease_lost = False
        cli_exit_ts: float | None = None
        watchdog: Any = None

        # Step 7a: Native `kimi acp` bidirectional JSON-RPC streaming bridge (with automatic CLI fallback)
        acp_remaining_s = 0.0
        if adapter_kind == "kimi-code" and not acp_disabled_for_attempt and agent.selected_binary and not budget_exhausted_before_spawn:
            rem_pre_acp = _remaining_exec_budget_s()
            if rem_pre_acp is not None and rem_pre_acp <= 0.0:
                timed_out_reason, budget_exhausted_before_spawn = "timeout", True
        if adapter_kind == "kimi-code" and not acp_disabled_for_attempt and agent.selected_binary and not budget_exhausted_before_spawn:
            build_env_fn = getattr(adapter, "build_env", None)
            if callable(build_env_fn):
                acp_env = build_env_fn(agent=agent, effort=task_row.get("effort"), env_overrides=env_overrides)
            else:
                acp_env = apply_safe_env_overrides(
                    os.environ.copy(),
                    env_overrides,
                    strip_inherited_auth=agent.account_fingerprint != "default",
                    adapter_kind=adapter_kind,
                )
            acp_env.update(hydration.extra_env)
            budget_now = time.monotonic()
            if exec_budget_start is None:
                exec_budget_start = budget_now
            acp_remaining_s = float(brief.timeout_s) - (budget_now - exec_budget_start)
            acp_wd_extra = _supported_kwargs(
                ActivityWatchdog,
                effort=(task_row.get("effort") or "high"),
                buffers_tool_start=False,
            )
            watchdog = None if acp_remaining_s <= 0.0 else ActivityWatchdog(
                # Shared execution budget: ACP is the first execution phase of this round.
                total_timeout_s=acp_remaining_s,
                tool_idle_timeout_s=float(brief.tool_idle_timeout_s),
                reasoning_timeout_s=float(brief.reasoning_timeout_s),
                **acp_wd_extra,
            )
            if acp_remaining_s <= 0.0:
                timed_out_reason, budget_exhausted_before_spawn = "timeout", True
            pre_turn_fallback_reason: str | None = None
            acp_dispatched_state: dict[str, bool] = {"dispatched": False}
            acp_spawn_ts = time.monotonic()
            acp_extra_kwargs = _supported_kwargs(
                run_acp_turn,
                dispatched_state=acp_dispatched_state,
                on_poll_tick=_poll_selfcheck if selfcheck_portal is not None else None,
                budget_tracker=budget_tracker,
            )
            try:
                # Only an explicit `dispatched_state` parameter is dispatch-aware: a legacy `**kwargs`
                # mock accepts the kwarg but never reports crossing the session/prompt boundary.
                acp_tracks_dispatch = "dispatched_state" in inspect.signature(run_acp_turn).parameters
            except (TypeError, ValueError):
                acp_tracks_dispatch = False
            try:
                acp_dispatch = run_acp_turn if acp_remaining_s > 0.0 else None
                acp_result = acp_dispatch(
                    binary=agent.selected_binary,
                    work_dir=ws.work_dir,
                    attempt_dir=attempt_dir,
                    env=acp_env,
                    prompt_text=prompt_text,
                    access=brief.access,
                    sandbox_mode=sandbox_mode,
                    disable_shell_tools=disable_shell_tools,
                    model=task_row.get("model"),
                    effort=task_row.get("effort"),
                    resume_session_id=resume_sid,
                    watchdog=watchdog,
                    tracker=tracker,
                    events_file=events_file,
                    stderr_file=stderr_file,
                    append_logs=append_logs,
                    lease_lost=lease_lost,
                    **acp_extra_kwargs,
                ) if acp_dispatch is not None else None
            except Exception as exc:
                acp_did_dispatch = bool(
                    acp_dispatched_state["dispatched"] or getattr(exc, "_acp_turn_dispatched", False)
                )
                if acp_did_dispatch or lease_lost.is_set():
                    if acp_did_dispatch:
                        acp_attempted = True
                    worker_error = exc
                else:
                    pre_turn_fallback_reason = f"pre-turn exception: {type(exc).__name__}: {exc}"
                    logger.info("acp_fallback_to_cli: %s", pre_turn_fallback_reason)
                    try:
                        with events_file.open("a" if append_logs else "w", encoding="utf-8") as ef:
                            ef.write(
                                json.dumps(
                                    {"type": "acp_fallback_to_cli", "reason": pre_turn_fallback_reason},
                                    ensure_ascii=False,
                                )
                                + "\n"
                            )
                    except OSError:
                        pass
            finally:
                if acp_dispatched_state["dispatched"] or (
                    not acp_tracks_dispatch and acp_result is not None and not acp_result.fallback_to_cli
                ):
                    acp_attempted = True
                if acp_result is not None and not acp_result.fallback_to_cli:
                    acp_round_s = _non_neg_s(time.monotonic() - acp_spawn_ts)
                    agent_exec_s = _non_neg_s(agent_exec_s + acp_round_s)
                    phase_state["agent_exec_s"] = agent_exec_s
                    acp_first_ts = getattr(acp_result, "first_event_ts", None)
                    # ACP's first event is LLM TTFT, not process spawn: `spawn_s` must stay 0.0 and
                    # the completed ACP round owns it so no later round fakes `进程启动`.
                    spawn_recorded = True
                    if not ttft_recorded and (acp_result.first_event_ts is not None or acp_result.events):
                        if isinstance(acp_first_ts, (int, float)) and not isinstance(acp_first_ts, bool):
                            ttft_s = _non_neg_s(float(acp_first_ts) - acp_spawn_ts)
                        else:
                            ttft_s = acp_round_s
                        phase_state["ttft_s"] = ttft_s
                        ttft_recorded = True
                elif worker_error is not None:
                    acp_round_s = _non_neg_s(time.monotonic() - acp_spawn_ts)
                    agent_exec_s = _non_neg_s(agent_exec_s + acp_round_s)
                    phase_state["agent_exec_s"] = agent_exec_s

            if worker_error is None and acp_result is not None and acp_result.fallback_to_cli:
                if lease_lost.is_set():
                    acp_result.fallback_to_cli = False
                else:
                    pre_turn_fallback_reason = acp_result.fallback_reason or "pre-turn ACP failure"
                    acp_result = None

            if pre_turn_fallback_reason is not None and not lease_lost.is_set():
                if is_read_only and resume_sid:
                    return reject_invocation(
                        FailureKind.PERMISSION_BLOCKED,
                        "Refusing to downgrade read-only Kimi ACP session resume to CLI -S without --agent-file "
                        f"({pre_turn_fallback_reason}).",
                    )
                acp_disabled_for_attempt = True
                acp_fallback_reason = pre_turn_fallback_reason
                append_logs = True

        # Step 7b: Standard CLI child inside OS Process-Tree Job Object + Event Activity Watchdog
        cli_remaining_s = 0.0
        if acp_result is None and worker_error is None and not lease_lost.is_set() and not budget_exhausted_before_spawn:
            rem_pre_cli = _remaining_exec_budget_s()
            if rem_pre_cli is not None and rem_pre_cli <= 0.0:
                timed_out_reason, budget_exhausted_before_spawn = "timeout", True
        if acp_result is None and worker_error is None and not lease_lost.is_set() and not budget_exhausted_before_spawn:
            try:
                spec = adapter.build_invocation(
                    agent=agent,
                    brief=effective_brief,
                    prompt_text=prompt_text,
                    cwd=ws.work_dir,
                    attempt_dir=attempt_dir,
                    model=task_row.get("model"),
                    effort=task_row.get("effort"),
                    resume_session_id=resume_sid,
                    fallback_write_sandbox=False,
                    **_supported_kwargs(
                        adapter.build_invocation, provider=task_row.get("provider"), env_overrides=env_overrides,
                        sandbox_mode=sandbox_mode, disable_shell_tools=disable_shell_tools,
                        resume_access=resume_access if resume_sid else None,
                        force_unelevated=codex_force_unelevated,
                    ),
                )
            except ValueError as exc:
                return reject_invocation(FailureKind.PERMISSION_BLOCKED, str(exc))
            spec.env.update(hydration.extra_env)
            last_message_file = spec.last_message_file
            if agent_id == "codex":
                argv_tokens = spec.argv if isinstance(spec.argv, list) else [spec.argv]
                codex_unelevated_active = any(
                    'windows.sandbox="unelevated"' in str(token) for token in argv_tokens
                ) or (IS_WINDOWS and _codex_unelevated_configured(spec.env))
            cli_resume_args_emitted = bool(resume_sid) and _cli_spec_emits_resume_args(adapter, spec, resume_sid)
            budget_now = time.monotonic()
            if exec_budget_start is None:
                exec_budget_start = budget_now
            cli_remaining_s = float(brief.timeout_s) - (budget_now - exec_budget_start)
            wd_extra = _supported_kwargs(
                ActivityWatchdog,
                effort=(task_row.get("effort") or "high"),
                buffers_tool_start=bool(getattr(adapter, "buffers_tool_start", False)),
            )
            watchdog = None if cli_remaining_s <= 0.0 else ActivityWatchdog(
                # Fresh remaining budget: ACP may have consumed time before falling back in this round.
                total_timeout_s=cli_remaining_s,
                tool_idle_timeout_s=float(brief.tool_idle_timeout_s),
                reasoning_timeout_s=float(brief.reasoning_timeout_s),
                **wd_extra,
            )
            if cli_remaining_s <= 0.0:
                timed_out_reason, budget_exhausted_before_spawn = "timeout", True
            prestart_lease_lost = lease_lost.is_set()
            if not prestart_lease_lost and not budget_exhausted_before_spawn:
                cli_spawn_ts = time.monotonic()
                try:
                    mp = spawn_managed_process(
                        spec.argv, cwd=spec.cwd, env=spec.env, stdin_bytes=spec.stdin_bytes,
                        stdout_target=subprocess.PIPE, stderr_target=subprocess.PIPE,
                    )
                    cli_process_spawned = True
                    cli_attempted = True
                    if lease_lost.is_set():
                        prestart_lease_lost = True
                    cli_process_started = not prestart_lease_lost
                    io_state = _RoundIOState(
                        mp=mp,
                        adapter=adapter,
                        watchdog=watchdog,
                        tracker=tracker,
                        events_file=events_file,
                        stderr_file=stderr_file,
                        append_logs=append_logs,
                        sandbox_mode=sandbox_mode,
                        session_id=resume_sid,
                        budget_tracker=budget_tracker,
                        adapter_kind=adapter_kind,
                        buffers_tool_start=bool(getattr(adapter, "buffers_tool_start", False)),
                    )
                    t_out = threading.Thread(target=_run_stdout_reader, args=(io_state,), daemon=True)
                    t_err = threading.Thread(target=_run_stderr_reader, args=(io_state,), daemon=True)
                    terminated_tree = False
                    try:
                        tracker.set_phase("running", "Thinking", pid=getattr(mp.popen, "pid", None))
                        t_out.start()
                        t_err.start()

                        last_sample_at: float | None = None
                        while mp.poll() is None:
                            if lease_lost.is_set():
                                # Kill a fenced runner's worker before a replacement can reuse the workspace.
                                mp.terminate_tree()
                                terminated_tree = True
                                break
                            if io_state.sandbox_mode == SANDBOX_NATIVE and (
                                io_state.sandbox_abort
                                or io_state.unrecovered_sandbox_streak >= 3
                                or (
                                    io_state.stderr_sandbox_hits >= 3
                                    and io_state.successful_shell_count == 0
                                    and io_state.tool_use_count >= 2
                                )
                            ):
                                sandbox_aborted = True
                                sandbox_fast_fail = True
                                sandbox_signature = (
                                    io_state.sandbox_error_tag
                                    or io_state.last_sandbox_signature
                                    or "unknown"
                                )
                                mp.terminate_tree()
                                terminated_tree = True
                                break
                            budget_poll_now = time.monotonic()
                            budget_origin_now = (
                                exec_budget_start if exec_budget_start is not None else start_ts
                            )
                            elapsed_budget_s = _non_neg_s(budget_poll_now - budget_origin_now)
                            remaining_budget_s = float(brief.timeout_s) - elapsed_budget_s
                            budget_decision = budget_tracker.evaluate(
                                elapsed_s=elapsed_budget_s,
                                remaining_wall_s=remaining_budget_s,
                            )
                            if budget_decision.should_abort:
                                tool_budget_aborted = True
                                tool_budget_reason = budget_decision.reason
                                tool_budget_detail = budget_tracker.format_abort_detail(role_label)
                                mp.terminate_tree()
                                terminated_tree = True
                                break
                            if selfcheck_portal is not None:
                                _poll_selfcheck()
                            now = time.monotonic()
                            last_ev = getattr(watchdog, "last_event_at", None)
                            if isinstance(last_ev, (int, float)):
                                silent_s = now - last_ev
                                if silent_s >= 15.0:
                                    cadence_fn = getattr(watchdog, "sampling_cadence_s", None)
                                    cadence = float(cadence_fn()) if callable(cadence_fn) else 10.0
                                    if last_sample_at is None or (now - last_sample_at) >= cadence:
                                        phase = getattr(watchdog, "phase", "model_wait")
                                        sample = sample_process_tree(
                                            mp,
                                            work_dir=ws.work_dir,
                                            check_tcp=(phase == "model_wait"),
                                        )
                                        rec_sample = getattr(watchdog, "record_sample", None)
                                        if callable(rec_sample):
                                            rec_sample(sample)
                                        last_sample_at = now
                                        diag_fn = getattr(watchdog, "diagnostics", None)
                                        diag = diag_fn() if callable(diag_fn) else {}
                                        record_liveness = getattr(tracker, "record_liveness_sample", None)
                                        if callable(record_liveness):
                                            record_liveness({
                                                "ts": round(float(getattr(time, "time", time.monotonic)()), 3),
                                                "source": getattr(sample, "source", None),
                                                "reliable": getattr(sample, "reliable", None),
                                                "tree_cpu_s": getattr(sample, "tree_cpu_s", None),
                                                "root_cpu_s": getattr(sample, "root_cpu_s", None),
                                                "tree_io_bytes": getattr(sample, "tree_io_bytes", None),
                                                "root_io_bytes": getattr(sample, "root_io_bytes", None),
                                                "tree_other_io_bytes": getattr(sample, "tree_other_io_bytes", None),
                                                "total_processes": getattr(sample, "total_processes", None),
                                                "active_processes": getattr(sample, "active_processes", None),
                                                "escaped_processes": getattr(sample, "escaped_processes", None),
                                                "tcp_established": getattr(sample, "tcp_established", None),
                                                "worktree_sig": getattr(sample, "worktree_sig", None),
                                                "pids_complete": getattr(sample, "pids_complete", None),
                                                "counters_complete": getattr(sample, "counters_complete", None),
                                                "root_stats_ok": getattr(sample, "root_stats_ok", None),
                                                "telemetry": diag if isinstance(diag, dict) else {},
                                            })
                                        if callable(diag_fn):
                                            tracker.update_liveness(diag)
                                else:
                                    last_sample_at = None
                            hit, reason = watchdog.check()
                            if hit:
                                timed_out_reason = reason
                                mp.terminate_tree()
                                terminated_tree = True
                                break
                            budget_tracker.abort_event.wait(
                                timeout=0.05 if selfcheck_portal is not None else 0.2
                            )
                    finally:
                        # Capture the instant the child exited BEFORE joining readers or killing the
                        # process tree: teardown latency must never be charged to the CLI turn or
                        # make buffered output look incremental (or vice versa).
                        cli_exit_ts = time.monotonic()
                        try:
                            if mp.poll() is None:
                                mp.terminate_tree()
                                terminated_tree = True
                            # Keep the process handle/job open while joining readers: an escaped child
                            # holding stdout/stderr open must still resolve through its Toolhelp parent
                            # chain when we kill the tree below.
                            for reader in (t_out, t_err):
                                if reader.ident is not None:
                                    reader.join(timeout=5.0)
                            if any(reader.is_alive() for reader in (t_out, t_err)):
                                # In-job or escaped descendant still holds a pipe open after the root
                                # exited; kill the tree BEFORE `close()` drops the Toolhelp chains.
                                with suppress(Exception):
                                    mp.terminate_tree()
                                terminated_tree = True
                            polled_exit = mp.poll()
                            exit_code = polled_exit if polled_exit is not None else 137
                        finally:
                            # Guarantee handles are released even if joining/termination raised.
                            try:
                                escaped = getattr(mp, "escaped_accounting", None)
                                if escaped is not None and escaped.active_count > 0 and not terminated_tree:
                                    # A detached (e.g. MSIX) descendant can outlive a clean root exit;
                                    # mirror Job-Object KILL_ON_JOB_CLOSE before `close()` drops tracking
                                    # so it cannot linger and race post-run verification.
                                    with suppress(Exception):
                                        mp.terminate_tree()
                                with suppress(Exception):
                                    mp.close()
                            finally:
                                for reader in (t_out, t_err):
                                    if reader.ident is not None and reader.is_alive():
                                        reader.join(timeout=1.0)
                                # Lock-fence delivery unconditionally so no in-flight round-N callback can
                                # mutate round N+1 or the shared tracker even if teardown raised.
                                with io_state.delivery_lock:
                                    io_state.stop_delivery.set()
                except Exception as exc:
                    worker_error = exc
                finally:
                    if cli_exit_ts is None:
                        cli_exit_ts = time.monotonic()
                    cli_round_s = _non_neg_s(cli_exit_ts - cli_spawn_ts)
                    agent_exec_s = _non_neg_s(agent_exec_s + cli_round_s)
                    phase_state["agent_exec_s"] = agent_exec_s
                    if io_state is not None:
                        if (
                            not output_buffered
                            and io_state.first_content_ts is not None
                            and cli_round_s >= 5.0
                            and abs(io_state.first_content_ts - cli_exit_ts) <= 1.0
                        ):
                            # A long turn whose only content lands at process exit is a buffered pipe:
                            # the adapter saw everything at the end, not incrementally as a live stream.
                            output_buffered = True
                            phase_state["output_buffered"] = True
                        # Detect buffering BEFORE recording `spawn_s`: a buffered CLI with no protocol
                        # frame only emits at exit, so `first_event_ts` is turn time, not spawn latency.
                        spawn_ref_ts = io_state.first_protocol_ts
                        if spawn_ref_ts is not None and io_state.first_event_ts is not None:
                            # Content can precede a late protocol frame; `spawn_s` must never exceed TTFT.
                            spawn_ref_ts = min(spawn_ref_ts, io_state.first_event_ts)
                        if spawn_ref_ts is None and not output_buffered:
                            spawn_ref_ts = io_state.first_event_ts
                        if (
                            output_buffered
                            and spawn_ref_ts is not None
                            and cli_round_s >= 5.0
                            and abs(spawn_ref_ts - cli_exit_ts) <= 1.0
                        ):
                            # A pipe-buffered CLI flushes `session_started` together with content at
                            # process exit: that timestamp is turn time, never spawn latency.
                            spawn_ref_ts = None
                        if not spawn_recorded and spawn_ref_ts is not None:
                            spawn_s = _non_neg_s(spawn_ref_ts - cli_spawn_ts)
                            phase_state["spawn_s"] = spawn_s
                            spawn_recorded = True
                        # First real content frame is TTFT; a stream that only emits protocol frames
                        # (session handshakes / unparsed `other`) still gets an honest first-event fallback.
                        ttft_ref_ts = (
                            io_state.first_content_ts
                            if io_state.first_content_ts is not None
                            else io_state.first_event_ts
                        )
                        if not ttft_recorded and ttft_ref_ts is not None:
                            ttft_s = _non_neg_s(ttft_ref_ts - cli_spawn_ts)
                            phase_state["ttft_s"] = ttft_s
                            ttft_recorded = True
                    # A completed CLI round owns `spawn_s` even if round 0 emitted no frames (it stays
                    # 0.0 with buffered output): a later recovery round must never overwrite it.
                    spawn_recorded = True

        # Release the scarce model-channel quota lease IMMEDIATELY after inference (BEFORE Step 8/9 checks).
        if release_channel_slot is not None:
            release_channel_slot()
        elif chan_slot is not None:
            ledger.release_lease(chan_slot)

        if acp_result is not None:
            events = list(acp_result.events)
            event_errors = list(acp_result.event_errors)
            tool_outputs = list(acp_result.tool_outputs)
            stdout_chunks = [acp_result.final_text] if acp_result.final_text else []
            stderr_chunks = list(acp_result.stderr_chunks)
            session_id = acp_result.session_id or resume_sid
            tool_use_count += acp_result.tool_use_count
            exit_code = acp_result.exit_code
            timed_out_reason = acp_result.timed_out_reason
            process_warm_hit = process_warm_hit or bool(acp_result.process_warm_hit)
            session_resume_hit = session_resume_hit or bool(acp_result.session_resume_hit)
            phase_state["process_warm_hit"] = process_warm_hit
            phase_state["session_resume_hit"] = session_resume_hit
            if getattr(acp_result, "tool_budget_aborted", False):
                tool_budget_aborted = True
                tool_budget_reason = (
                    getattr(acp_result, "tool_budget_reason", None)
                    or budget_tracker.abort_reason
                )
                tool_budget_detail = (
                    getattr(acp_result, "tool_budget_detail", "")
                    or budget_tracker.format_abort_detail(role_label)
                )
        else:
            events = list(io_state.events) if io_state is not None else []
            event_errors = list(io_state.event_errors) if io_state is not None else []
            tool_outputs = list(io_state.tool_outputs) if io_state is not None else []
            stdout_chunks = list(io_state.stdout_chunks) if io_state is not None else []
            stderr_chunks = list(io_state.stderr_chunks) if io_state is not None else []
            session_id = io_state.session_id if io_state is not None else resume_sid
            if io_state is not None:
                tool_use_count += io_state.tool_use_count
            if (
                resume_sid
                and cli_resume_args_emitted
                and cli_process_started
                and not prestart_lease_lost
            ):
                req_sid = resume_sid.strip()
                emitted_sids = _emitted_session_ids(events)
                has_conflicting_sid = any(sid != req_sid for sid in emitted_sids)
                resumed_event_ok = _has_valid_resumed_session_event(events, req_sid)
                clean_zero_exit = (
                    exit_code == 0
                    and not event_errors
                    and not has_conflicting_sid
                )
                if not has_conflicting_sid and (clean_zero_exit or resumed_event_ok):
                    session_resume_hit = True
                    phase_state["session_resume_hit"] = True
        # Strict mutual exclusion: a live tool-budget kill is the root cause; sandbox strikes observed in
        # frames buffered after the kill must never hijack the final classification/breaker decision.
        if (
            io_state is not None
            and io_state.sandbox_mode == SANDBOX_NATIVE
            and io_state.sandbox_abort
            and not tool_budget_aborted
        ):
            sandbox_aborted = True
            sandbox_signature = (
                io_state.sandbox_error_tag or io_state.last_sandbox_signature or "unknown"
            )
        if (
            budget_plan.enabled
            and not sandbox_fast_fail
            and not sandbox_aborted
            and _post_exit_tool_budget_abort(
                live_guard_aborted=tool_budget_aborted,
                exit_code=exit_code,
                completed_turn=any(
                    ev.kind in ("final", "message") and bool(ev.text) for ev in events
                ),
                tool_use_count=max(tool_use_count, budget_tracker.raw_calls),
                max_tool_calls=budget_plan.effective_raw_limit,
            )
        ):
            tool_budget_aborted = True
            if not tool_budget_detail:
                tool_budget_detail = budget_tracker.format_abort_detail(role_label)
        if tool_budget_aborted:
            logger.debug(
                "tool budget aborted: reason=%s detail=%s",
                tool_budget_reason or budget_tracker.abort_reason,
                tool_budget_detail,
            )

        common_obs["inner_heal_rounds"] = inner_heal_rounds
        if (acp_result is not None and acp_attempted) or (acp_attempted and not cli_process_spawned):
            agent_transport = "kimi-acp"
        elif adapter_kind == "kimi-code":
            agent_transport = "kimi-cli" if (cli_process_spawned or cli_attempted) else ""
        elif adapter_kind == "generic_cli":
            agent_transport = "generic_cli"
        else:
            agent_transport = str(adapter_kind or "")
        if process_warm_hit:
            pool_miss_reason = "warm_hit"
        elif adapter_kind != "kimi-code":
            pool_miss_reason = "not_acp"
        elif inner_heal_rounds == 0 and auto_resume_count == 0:
            # A single ACP invocation has no second turn that could observe a warm transport.
            pool_miss_reason = "single_invocation"
        else:
            pool_miss_reason = "cold_pool"
        phase_state["agent_transport"] = agent_transport
        phase_state["pool_miss_reason"] = pool_miss_reason
        if acp_result is not None:
            round_usage = (
                acp_result.input_tokens,
                getattr(acp_result, "cached_input_tokens", None),
                acp_result.output_tokens,
                getattr(acp_result, "reasoning_output_tokens", None),
                acp_result.cost_usd,
            )
        else:
            round_usage = _extract_round_usage(events, adapter_kind=adapter_kind)
        for key, value in zip(
            ("input_tokens", "cached_input_tokens", "output_tokens", "reasoning_output_tokens", "cost_usd"),
            round_usage,
        ):
            if value is not None:
                common_obs[key] = common_obs.get(key, 0) + value
        # A crash after this point must still persist the tokens already observed for this attempt.
        for token_key in ("input_tokens", "cached_input_tokens", "output_tokens", "reasoning_output_tokens", "cost_usd"):
            if common_obs.get(token_key) is not None:
                crash_context[token_key] = common_obs[token_key]

        if pre_host_meta is not None:
            post_host_meta = snapshot_critical_host_metadata(project_root=host_root, paths=paths)
            if host_tampered := diff_critical_host_metadata(pre_host_meta, post_host_meta):
                poisoned_workspace = True
                obs = _observed(
                    agent_id=agent.agent_id,
                    family=agent.family,
                    binary_path=agent.selected_binary,
                    binary_version=agent.version,
                    session_id=session_id,
                    cwd=str(ws.work_dir),
                    exit_code=exit_code,
                    duration_s=round(time.monotonic() - start_ts, 2),
                    failure_kind=FailureKind.PERMISSION_BLOCKED,
                    failure_detail=f"{_HOST_TAMPERING_DETAIL}{host_tampered}",
                    events_artifact_ref=str(events_file) if events_file.exists() else None,
                    stderr_artifact_ref=str(stderr_file) if stderr_file.exists() else None,
                    **common_obs,
                )
                # Avoid Git and verification commands after the worker changes Git configuration or hooks.
                return finish_attempt(state=TaskState.FAILED, obs=obs)
        if worker_error is not None:
            if _selfcheck_is_alive():
                poisoned_workspace = True
                _clear_active_selfcheck_worktree_path()
            raise worker_error

        if lease_lost.is_set():
            # Abort cleanly: no verification, no breaker updates. `commit_attempt_result` is fenced by
            # `attempt`, so a newer attempt (reroute/continue) is never overwritten by this stale result.
            poisoned_workspace = True
            obs = _observed(
                agent_id=agent.agent_id,
                family=agent.family,
                binary_path=agent.selected_binary,
                binary_version=agent.version,
                session_id=session_id,
                cwd=str(ws.work_dir),
                exit_code=exit_code,
                duration_s=round(time.monotonic() - start_ts, 2),
                failure_kind=FailureKind.CANCELLED,
                failure_detail="Concurrency lease lost (expired or fenced by a decision); worker process tree killed.",
                events_artifact_ref=str(events_file),
                stderr_artifact_ref=str(stderr_file),
                **common_obs,
            )
            return finish_attempt(state=TaskState.INTERRUPTED, obs=obs)

        wd_verdict = getattr(watchdog, "verdict", None)
        diag_fn = getattr(watchdog, "diagnostics", None)
        liveness_diag: dict[str, Any] = dict(diag_fn()) if callable(diag_fn) else {}
        if acp_fallback_reason:
            liveness_diag["acp_fallback_to_cli"] = acp_fallback_reason
        if acp_result is not None:
            if acp_result.stop_reason is not None:
                liveness_diag["stop_reason"] = acp_result.stop_reason
            if acp_result.context_used is not None:
                liveness_diag["context_used"] = acp_result.context_used
            if acp_result.context_size is not None:
                liveness_diag["context_size"] = acp_result.context_size
        budget_origin = exec_budget_start if exec_budget_start is not None else start_ts
        remaining_wall_s = brief.timeout_s - (time.monotonic() - budget_origin)
        if (
            is_read_only
            and wd_verdict == "dead_tool_hang"
            and bool(session_id)
            and "resume" in agent.capabilities
            and _adapter_supports_resume(adapter, agent, session_id)
            and tool_use_count >= 1
            and remaining_wall_s >= 120.0
            and auto_resume_count == 0
            and not tool_budget_aborted
            and budget_tracker.remaining_work_units() >= 8.0
        ):
            auto_resume_count += 1
            resume_sid = session_id
            prompt_text = _AUTO_RESUME_PROMPT
            if budget_plan.enabled:
                auto_guidance = _current_budget_guidance(compact=True)
                if auto_guidance.strip():
                    prompt_text = f"{prompt_text}\n{auto_guidance.strip()}"
            if last_message_file:
                last_message_file.unlink(missing_ok=True)
            if liveness_diag:
                liveness_diag["auto_resumed"] = True
                tracker.update_liveness(liveness_diag, force_flush=True)
            continue

        if liveness_diag:
            liveness_diag["auto_resumed"] = auto_resume_count > 0
            tracker.update_liveness(liveness_diag, force_flush=True)
        tracker.set_phase("verifying", "Verifying workspace")

        stdout_text = "".join(stdout_chunks)
        stderr_text = "".join(stderr_chunks)
        if acp_result is not None:
            final_text = acp_result.final_text
        else:
            final_text = adapter.extract_final_text(
                events=events,
                # Generic CLI reports are plain stdout; withholding it drops the worker markdown.
                stdout_text=stdout_text if (adapter_uses_text_stdout(adapter) or isinstance(adapter, GenericCLIAdapter)) else "",
                last_message_file=last_message_file,
            )
        if (
            is_read_only
            and tool_budget_aborted
            and not timed_out_reason
            and not sandbox_fast_fail
            and not sandbox_aborted
            and not lease_lost.is_set()
            and not is_valid_structured_report(final_text)
            and bool(session_id)
            and _adapter_supports_resume(adapter, agent, session_id)
            and remaining_wall_s >= 60.0
            and budget_wrapup_count == 0
        ):
            budget_wrapup_count += 1
            budget_tracker.wrapup_attempted = True
            wrapup_prompt = _BUDGET_WRAPUP_PROMPT
            wrapup_timeout_s = min(45.0, max(1.0, remaining_wall_s))
            wrapup_dir = attempt_dir / "wrapup"
            try:
                wrapup_dir.mkdir(parents=True, exist_ok=True)
            except OSError:
                pass
            wrapup_events_file = wrapup_dir / "events.ndjson"
            wrapup_stderr_file = wrapup_dir / "stderr.log"
            wrap_chan_slot: str | None = None
            wrapup_allowed = True
            if use_decoupled_leases:
                # The main round already released its channel lease before verification; acquire a
                # fresh one so the read-only wrap-up turn cannot bypass the model-channel quota.
                wrap_wait_timeout_s = min(
                    lease_wait_timeout_s, max(0.0, wrapup_timeout_s)
                )
                wrap_chan_slot, wrap_waited_s = _wait_for_channel_lease(
                    ledger,
                    task_id=task_id,
                    attempt=attempt,
                    bucket_key=bucket_key,
                    max_global=max_global,
                    max_bucket=chan_limit,
                    timeout_s=wrap_wait_timeout_s,
                    lease_lost=lease_lost,
                    max_parallel_writers=max_parallel_writers,
                )
                total_waited_s = round(total_waited_s + wrap_waited_s, 3)
                common_obs["queue_waited_s"] = total_waited_s
                if wrap_chan_slot is None or lease_lost.is_set():
                    if wrap_chan_slot is not None:
                        ledger.release_lease(wrap_chan_slot)
                        wrap_chan_slot = None
                    wrapup_allowed = False
                elif set_channel_slot is not None:
                    set_channel_slot(wrap_chan_slot)
            wrapup_start_ts = time.monotonic()
            remaining_after_lease_s = float(brief.timeout_s) - (wrapup_start_ts - budget_origin)
            wrapup_timeout_s = min(45.0, remaining_after_lease_s)
            if lease_lost.is_set() or wrapup_timeout_s <= 0.0:
                wrapup_allowed = False
            wrapup_deadline = wrapup_start_ts + max(0.0, wrapup_timeout_s)
            wrapup_fence = ToolBudgetTracker(
                ToolBudgetPlan(
                    mode="strict",
                    source="wrapup_fence",
                    enabled=True,
                    base_limit=1,
                    step_limit=1,
                    work_limit_quarters=0,
                    raw_limit=1,
                    effective_raw_limit=1,
                    strict_limit=1,
                    replay_limit_quarter_bytes=0,
                    drain_window_s=0.0,
                    timeout_s=max(0.0, wrapup_timeout_s),
                    is_read_only=True,
                ),
                role=role_label,
                deny_all_tools=True,
            )
            wrapup_events: list[NormalizedEvent] = []
            wrapup_stdout_chunks: list[str] = []
            wrapup_final_text = ""
            wrapup_exit_code = -1
            wrapup_timed_out = ""
            wrapup_fence_aborted = False
            wrapup_usage: tuple[
                int | None, int | None, int | None, int | None, float | None
            ] = (None, None, None, None, None)
            try:
                if not wrapup_allowed:
                    pass
                elif adapter_kind == "kimi-code":
                    build_env_fn = getattr(adapter, "build_env", None)
                    if callable(build_env_fn):
                        wrapup_env = build_env_fn(
                            agent=agent,
                            effort=task_row.get("effort"),
                            env_overrides=env_overrides,
                        )
                    else:
                        wrapup_env = apply_safe_env_overrides(
                            os.environ.copy(),
                            env_overrides,
                            strip_inherited_auth=agent.account_fingerprint != "default",
                            adapter_kind=adapter_kind,
                        )
                    wrapup_env.update(hydration.extra_env)
                    wrap_wd_extra = _supported_kwargs(
                        ActivityWatchdog,
                        effort=(task_row.get("effort") or "high"),
                        buffers_tool_start=False,
                    )
                    wrapup_watchdog: Any = ActivityWatchdog(
                        total_timeout_s=wrapup_timeout_s,
                        tool_idle_timeout_s=float(brief.tool_idle_timeout_s),
                        reasoning_timeout_s=float(brief.reasoning_timeout_s),
                        **wrap_wd_extra,
                    )
                    wrapup_acp_kwargs = _supported_kwargs(
                        run_acp_turn,
                        use_pool=False,
                        budget_tracker=wrapup_fence,
                        on_poll_tick=_poll_selfcheck if selfcheck_portal is not None else None,
                    )
                    if lease_lost.is_set() or wrapup_timeout_s <= 0.0:
                        wrapup_allowed = False
                        raise _WrapupSkipped
                    wrap_res = run_acp_turn(
                        binary=agent.selected_binary,
                        work_dir=ws.work_dir,
                        attempt_dir=wrapup_dir,
                        env=wrapup_env,
                        prompt_text=wrapup_prompt,
                        access=brief.access,
                        sandbox_mode=sandbox_mode,
                        disable_shell_tools=disable_shell_tools,
                        model=task_row.get("model"),
                        effort=task_row.get("effort"),
                        resume_session_id=session_id,
                        watchdog=wrapup_watchdog,
                        tracker=tracker,
                        events_file=wrapup_events_file,
                        stderr_file=wrapup_stderr_file,
                        append_logs=False,
                        lease_lost=lease_lost,
                        **wrapup_acp_kwargs,
                    )
                    if wrap_res is not None and not getattr(wrap_res, "fallback_to_cli", False):
                        wrapup_events = list(wrap_res.events)
                        wrapup_stdout_chunks = [wrap_res.final_text] if wrap_res.final_text else []
                        wrapup_final_text = getattr(wrap_res, "final_text", "") or ""
                        wrapup_exit_code = int(getattr(wrap_res, "exit_code", -1))
                        wrapup_timed_out = str(getattr(wrap_res, "timed_out_reason", "") or "")
                        wrapup_fence_aborted = bool(
                            getattr(wrap_res, "tool_budget_aborted", False)
                        ) or wrapup_fence.abort_event.is_set()
                        wrapup_usage = (
                            getattr(wrap_res, "input_tokens", None),
                            getattr(wrap_res, "cached_input_tokens", None),
                            getattr(wrap_res, "output_tokens", None),
                            getattr(wrap_res, "reasoning_output_tokens", None),
                            getattr(wrap_res, "cost_usd", None),
                        )
                else:
                    wrap_spec = adapter.build_invocation(
                        agent=agent,
                        brief=effective_brief,
                        prompt_text=wrapup_prompt,
                        cwd=ws.work_dir,
                        attempt_dir=wrapup_dir,
                        model=task_row.get("model"),
                        effort=task_row.get("effort"),
                        resume_session_id=session_id,
                        fallback_write_sandbox=False,
                        **_supported_kwargs(
                            adapter.build_invocation,
                            provider=task_row.get("provider"),
                            env_overrides=env_overrides,
                            sandbox_mode=sandbox_mode,
                            disable_shell_tools=disable_shell_tools,
                            resume_access=resume_access,
                            force_unelevated=codex_force_unelevated,
                        ),
                    )
                    wrap_spec.env.update(hydration.extra_env)
                    wrap_last_message_file = wrap_spec.last_message_file
                    wrap_wd_extra = _supported_kwargs(
                        ActivityWatchdog,
                        effort=(task_row.get("effort") or "high"),
                        buffers_tool_start=bool(getattr(adapter, "buffers_tool_start", False)),
                    )
                    wrapup_watchdog = ActivityWatchdog(
                        total_timeout_s=wrapup_timeout_s,
                        tool_idle_timeout_s=float(brief.tool_idle_timeout_s),
                        reasoning_timeout_s=float(brief.reasoning_timeout_s),
                        **wrap_wd_extra,
                    )
                    if lease_lost.is_set() or wrapup_timeout_s <= 0.0:
                        wrapup_allowed = False
                        raise _WrapupSkipped
                    wrap_mp = spawn_managed_process(
                        wrap_spec.argv,
                        cwd=wrap_spec.cwd,
                        env=wrap_spec.env,
                        stdin_bytes=wrap_spec.stdin_bytes,
                        stdout_target=subprocess.PIPE,
                        stderr_target=subprocess.PIPE,
                    )
                    wrap_io = _RoundIOState(
                        mp=wrap_mp,
                        adapter=adapter,
                        watchdog=wrapup_watchdog,
                        tracker=tracker,
                        events_file=wrapup_events_file,
                        stderr_file=wrapup_stderr_file,
                        append_logs=False,
                        sandbox_mode=sandbox_mode,
                        session_id=session_id,
                        budget_tracker=wrapup_fence,
                        adapter_kind=adapter_kind,
                        buffers_tool_start=bool(getattr(adapter, "buffers_tool_start", False)),
                    )
                    wrap_t_out = threading.Thread(
                        target=_run_stdout_reader, args=(wrap_io,), daemon=True
                    )
                    wrap_t_err = threading.Thread(
                        target=_run_stderr_reader, args=(wrap_io,), daemon=True
                    )
                    wrap_terminated = False
                    try:
                        wrap_t_out.start()
                        wrap_t_err.start()
                        while wrap_mp.poll() is None:
                            if lease_lost.is_set():
                                wrap_mp.terminate_tree()
                                wrap_terminated = True
                                break
                            if wrapup_fence.abort_event.is_set() or wrapup_fence.evaluate().should_abort:
                                wrapup_fence_aborted = True
                                wrap_mp.terminate_tree()
                                wrap_terminated = True
                                break
                            wrap_hit, wrap_reason = wrapup_watchdog.check()
                            if wrap_hit:
                                wrapup_timed_out = wrap_reason or "timeout"
                                wrap_mp.terminate_tree()
                                wrap_terminated = True
                                break
                            if time.monotonic() >= wrapup_deadline:
                                wrapup_timed_out = "timeout"
                                wrap_mp.terminate_tree()
                                wrap_terminated = True
                                break
                            wrapup_fence.abort_event.wait(timeout=0.05)
                    finally:
                        try:
                            if wrap_mp.poll() is None and not wrap_terminated:
                                wrap_mp.terminate_tree()
                            for reader in (wrap_t_out, wrap_t_err):
                                if reader.ident is not None:
                                    reader.join(timeout=3.0)
                            wrap_exit = wrap_mp.poll()
                            wrapup_exit_code = wrap_exit if wrap_exit is not None else 137
                        finally:
                            with suppress(Exception):
                                wrap_mp.close()
                            with wrap_io.delivery_lock:
                                wrap_io.stop_delivery.set()
                            for reader in (wrap_t_out, wrap_t_err):
                                if reader.ident is not None and reader.is_alive():
                                    reader.join(timeout=1.0)
                    wrapup_events = list(wrap_io.events)
                    wrapup_stdout_chunks = list(wrap_io.stdout_chunks)
                    wrapup_final_text = adapter.extract_final_text(
                        events=wrapup_events,
                        stdout_text=(
                            "".join(wrapup_stdout_chunks)
                            if (
                                adapter_uses_text_stdout(adapter)
                                or isinstance(adapter, GenericCLIAdapter)
                            )
                            else ""
                        ),
                        last_message_file=wrap_last_message_file,
                    )
                    wrapup_usage = _extract_round_usage(
                        wrapup_events, adapter_kind=adapter_kind
                    )
                    if wrapup_fence.abort_event.is_set():
                        wrapup_fence_aborted = True
            except _WrapupSkipped:
                pass
            except Exception:
                logger.debug("Read-only tool-budget wrap-up failed", exc_info=True)
                wrapup_fence_aborted = (
                    wrapup_fence_aborted or wrapup_fence.abort_event.is_set()
                )
            finally:
                if use_decoupled_leases and wrap_chan_slot is not None:
                    if release_channel_slot is not None:
                        release_channel_slot()
                    else:
                        ledger.release_lease(wrap_chan_slot)
            wrapup_seen_ids: set[str] = set()
            wrapup_tool_starts = 0
            for wrap_ev in wrapup_events:
                if wrap_ev.kind != "tool_start":
                    continue
                wrap_cid = str(wrap_ev.call_id).strip() if wrap_ev.call_id else ""
                if wrap_cid:
                    if wrap_cid in wrapup_seen_ids:
                        continue
                    wrapup_seen_ids.add(wrap_cid)
                wrapup_tool_starts += 1
            tool_use_count += wrapup_tool_starts
            budget_tracker.wrapup_tool_calls = wrapup_tool_starts
            agent_exec_s = _non_neg_s(
                agent_exec_s + _non_neg_s(time.monotonic() - wrapup_start_ts)
            )
            phase_state["agent_exec_s"] = agent_exec_s
            for key, value in zip(
                (
                    "input_tokens",
                    "cached_input_tokens",
                    "output_tokens",
                    "reasoning_output_tokens",
                    "cost_usd",
                ),
                wrapup_usage,
            ):
                if value is not None:
                    common_obs[key] = common_obs.get(key, 0) + value
            for token_key in (
                "input_tokens",
                "cached_input_tokens",
                "output_tokens",
                "reasoning_output_tokens",
                "cost_usd",
            ):
                if common_obs.get(token_key) is not None:
                    crash_context[token_key] = common_obs[token_key]
            if (
                wrapup_exit_code == 0
                and not wrapup_fence_aborted
                and not wrapup_timed_out
                and not lease_lost.is_set()
                and is_valid_structured_report(wrapup_final_text)
            ):
                wrapup_completed = True
                budget_tracker.wrapup_completed = True
                final_text = wrapup_final_text
            else:
                wrapup_completed = False
        assistant_text = final_text
        messages = assistant_text or "\n".join(
            ev.text for ev in events if ev.kind in ("final", "message") and ev.text
        )
        tool_degraded = bool(messages) and detect_tool_degraded(messages)
        # Never fall back to a raw (possibly 8 MB NDJSON) stdout dump. Before classification we only
        # know whether the round timed out; the summary is rebuilt once the failure kind is known.
        if wrapup_completed:
            report_text = final_text + _BUDGET_WRAPUP_NOTE
        else:
            report_text = _format_bounded_failure_report(
                final_text=assistant_text,
                events=events,
                stdout_text=stdout_text,
                stderr_text=stderr_text,
                failure_kind=FailureKind.NONE,
                failure_detail="",
                timed_out_reason=timed_out_reason or None,
                exit_code=exit_code,
                tool_budget=_current_tool_budget_observation(aborted=tool_budget_aborted),
            )
        write_text_atomic(report_file, report_text)
        report_text_written = report_text
        if (sandbox_fast_fail or (not timed_out_reason and sandbox_aborted)) and not tool_budget_aborted:
            # Streaming sandbox fail-fast: the managed process tree was terminated for a runaway
            # sandbox spawn error before it could burn further tool calls / tokens.
            tool_degraded = False
            failure_kind = FailureKind.SANDBOX_BROKEN
            # Keep the canonical `windows_sandbox:<tag>` prefix so the Codex `unelevated` in-attempt fallback
            # is reachable after a streaming fast-fail (not only after a post-exit classifier verdict).
            sandbox_tag = (
                sandbox_signature
                or (io_state.sandbox_error_tag if io_state is not None else None)
                or "windows_sandbox_spawn_error"
            )
            failure_detail = (
                f"windows_sandbox:{sandbox_tag}: sandbox_fast_fail: 3 consecutive sandbox tool failures "
                "with zero successful tool calls; Windows sandbox streaming fail-fast: >=3 unrecovered "
                "sandbox spawn errors (or >=3 sandbox-signature stderr lines before any successful shell); "
                "terminated run."
            )[:400]
        elif timed_out_reason in ("timeout", "idle_timeout"):
            # Real watchdog timeout always takes precedence over earlier `tool_degraded` text.
            tool_degraded = False
            failure_kind = FailureKind.TIMEOUT if timed_out_reason == "timeout" else FailureKind.IDLE_TIMEOUT
            wd_attr = getattr(watchdog, "attribution", None)
            if wd_verdict:
                attr_part = f"/{wd_attr}" if wd_attr else ""
                failure_detail = f"Liveness watchdog triggered ({wd_verdict}{attr_part}): {timed_out_reason}"
            elif timed_out_reason == "timeout":
                failure_detail = "Total execution timeout exceeded."
            else:
                failure_detail = "Event-stream activity watchdog triggered (likely hung tool/sandbox)."
        else:
            tool_outputs = _unrecovered_native_tool_outputs(
                events,
                tool_outputs,
                sandbox_mode=sandbox_mode,
                exit_code=exit_code,
                event_errors=event_errors,
            )
            classify_kwargs = _supported_kwargs(
                classify_failure, event_errors=list(event_errors), tool_outputs=tool_outputs
            )
            failure_kind, failure_detail = classify_failure(
                exit_code=exit_code,
                stdout_text=stdout_text,
                stderr_text=stderr_text,
                timed_out_reason=timed_out_reason,
                tool_degraded=tool_degraded,
                **classify_kwargs,
            )
            if failure_kind == FailureKind.NONE and event_errors and "event_errors" not in classify_kwargs:
                # Older classifier: an explicit error event (e.g. DSH turn_end{kind:error}) is never a success.
                failure_kind, failure_detail = classify_failure(
                    exit_code=1,
                    stdout_text="\n".join(event_errors),
                    stderr_text=stderr_text,
                    timed_out_reason="",
                    tool_degraded=False,
                )
        if not timed_out_reason and not sandbox_fast_fail and not sandbox_aborted and tool_budget_aborted:
            tool_degraded = False
            failure_kind = FailureKind.TIMEOUT
            failure_detail = tool_budget_detail[:400]

        # Rebuild once the failure kind is known so a timeout/crash report is a bounded parsed
        # summary (<=16 KiB) instead of a huge raw stream; successful final text stays byte-identical.
        if not wrapup_completed:
            report_text = _format_bounded_failure_report(
                final_text=assistant_text,
                events=events,
                stdout_text=stdout_text,
                stderr_text=stderr_text,
                failure_kind=failure_kind,
                failure_detail=failure_detail,
                timed_out_reason=timed_out_reason or None,
                exit_code=exit_code,
                tool_budget=_current_tool_budget_observation(aborted=tool_budget_aborted),
            )
            if report_text != report_text_written:
                write_text_atomic(report_file, report_text)
                report_text_written = report_text
            final_text = report_text

        # rc=0 self-heal guard: a degraded zero-exit must not clear an open SANDBOX_BROKEN mode breaker.
        # A single recovered failure (successful shell afterwards) keeps `unrecovered_sandbox_streak == 0`
        # and `successful_shell_count >= 1`, so it still classifies as a clean NONE/SUCCEEDED/CLOSED run.
        rc0_sandbox_degraded = (
            exit_code == 0
            and failure_kind == FailureKind.NONE
            and io_state is not None
            and io_state.sandbox_mode == SANDBOX_NATIVE
            and (
                io_state.unrecovered_sandbox_streak > 0
                or (
                    io_state.successful_shell_count == 0
                    and detect_sandbox_error_signature(stderr_text) is not None
                )
            )
        )
        if rc0_sandbox_degraded:
            tool_degraded = True

        # Codex Windows native sandbox: run ONE bounded in-attempt `unelevated` fallback round before the
        # mode-level SANDBOX_BROKEN breaker opens permanently (the breaker would otherwise block the fallback).
        remaining_fallback_s = _remaining_exec_budget_s()
        spawn_error_seen = io_state is not None and io_state.sandbox_spawn_error_seen
        if (
            IS_WINDOWS
            and agent_id == "codex"
            and sandbox_mode == SANDBOX_NATIVE
            and (
                failure_kind == FailureKind.SANDBOX_BROKEN
                or (
                    failure_kind == FailureKind.IDLE_TIMEOUT
                    and wd_verdict in ("sandbox_hang", "dead_tool_hang")
                )
            )
            and (failure_detail.startswith("windows_sandbox:windows_sandbox_spawn_error") or spawn_error_seen)
            and not codex_unelevated_fallback_used
            and not codex_unelevated_active
            # A Resume Delta round skips ContextPack/full-brief rendering: clearing `resume_sid` would send a
            # delta prompt to a brand-new session, so such a round is never eligible for the fallback.
            and not use_resume_delta
            # A tool-budget abort must never be bypassed by the fallback resetting `tool_use_count = 0`.
            and not tool_budget_aborted
            and (remaining_fallback_s is None or remaining_fallback_s > 0.0)
        ):
            if _selfcheck_is_alive() and not lease_lost.is_set():
                _join_in_flight_selfcheck(min(15.0, remaining_fallback_s or 15.0))
            with selfcheck_lock:
                fallback_portal_tampered = portal_tampering_detected
            rem_after_join = _remaining_exec_budget_s()
            fallback_blocked = (
                lease_lost.is_set()
                or _selfcheck_is_alive()
                or fallback_portal_tampered
                or (rem_after_join is not None and rem_after_join <= 0.0)
            )
            if not fallback_blocked:
                # Read-only clean-workspace gate: the fallback must never start on a dirty worktree.
                # Never revert here; the untouched Step 8/9 path remains the single fail-closed source
                # of truth for frozen tampering, reparse/head moves and revert evidence.
                try:
                    fallback_obs = _observe_step8()
                except (WorkspaceSnapshotError, OSError, ValueError):
                    fallback_blocked = True
                else:
                    copied_set = set(hydration.copied_env_files)
                    fallback_untracked = [f for f in fallback_obs.untracked_files if f not in copied_set]
                    fallback_scope = [f for f in fallback_obs.scope_violations if f not in copied_set]
                    workspace_dirty = bool(
                        fallback_obs.diff_files
                        or fallback_untracked
                        or fallback_scope
                        or fallback_obs.reparse_violations
                        or fallback_obs.head_moved
                    )
                    if workspace_dirty:
                        fallback_blocked = True
                if fallback_blocked:
                    codex_fallback_workspace_refused = True
            if not fallback_blocked:
                codex_unelevated_fallback_used = True
                codex_force_unelevated = True
                fresh_fallback_round = True
                # A clean session-less fallback starts with a fresh tool budget and the ORIGINAL task prompt,
                # never the broken round's counters or an auto-resume/inner-heal shim.
                tool_use_count = 0
                budget_tracker.reset_for_clean_fallback()
                prompt_text = initial_prompt_text
                if budget_plan.enabled:
                    fallback_guidance = _current_budget_guidance(compact=True)
                    if fallback_guidance.strip():
                        prompt_text = f"{prompt_text.rstrip()}\n\n{fallback_guidance.strip()}"
                budget_tracker.seed_initial_prompt(
                    prompt_text,
                    adapter_kind=adapter_kind,
                    kimi_prompt_file=(
                        str(attempt_dir / "prompt_in" / "task_prompt.md")
                        if "kimi" in adapter_kind.lower() and len(prompt_text) > 12_000
                        else None
                    ),
                )
                resume_sid = None
                if last_message_file:
                    last_message_file.unlink(missing_ok=True)
                if liveness_diag:
                    liveness_diag["codex_unelevated_fallback"] = True
                    tracker.update_liveness(liveness_diag, force_flush=True)
                continue

        selfcheck_still_running = False
        if not lease_lost.is_set() and not timed_out_reason and not tool_budget_aborted:
            join_timeout_s = _selfcheck_join_timeout_s(brief.timeout_s, time.monotonic() - budget_origin)
            if not _join_in_flight_selfcheck(join_timeout_s):
                selfcheck_still_running = True
            if lease_lost.is_set():
                poisoned_workspace = True
                obs = _observed(
                    agent_id=agent.agent_id,
                    family=agent.family,
                    binary_path=agent.selected_binary,
                    binary_version=agent.version,
                    session_id=session_id,
                    cwd=str(ws.work_dir),
                    exit_code=exit_code,
                    duration_s=round(time.monotonic() - start_ts, 2),
                    failure_kind=FailureKind.CANCELLED,
                    failure_detail="Concurrency lease lost before post-exec verification; attempt aborted.",
                    events_artifact_ref=str(events_file),
                    stderr_artifact_ref=str(stderr_file),
                    **common_obs,
                )
                return finish_attempt(state=TaskState.INTERRUPTED, obs=obs)
        elif timed_out_reason:
            if (
                not lease_lost.is_set()
                and not is_read_only
                and bool(brief.salvage_on_timeout)
                and _selfcheck_is_alive()
            ):
                salvage_join_s = min(
                    15.0,
                    max(5.0, float(brief.timeout_s) * 0.1),
                    # Preserve the fast-abort invariant: a timed-out attempt must still return
                    # promptly even when the portal is stuck (Phase-1 f5 regression).
                    max(0.0, 4.0 - (time.monotonic() - start_ts)),
                )
                if not _join_in_flight_selfcheck(salvage_join_s) or lease_lost.is_set():
                    selfcheck_still_running = True
            elif _selfcheck_is_alive():
                selfcheck_still_running = True
        elif tool_budget_aborted:
            if not lease_lost.is_set() and _selfcheck_is_alive():
                fast_join_s = min(max(0.0, remaining_wall_s), 4.0)
                if not _join_in_flight_selfcheck(fast_join_s) or lease_lost.is_set():
                    selfcheck_still_running = True
            elif _selfcheck_is_alive():
                selfcheck_still_running = True
            if lease_lost.is_set():
                # A lease lost during the budget-abort selfcheck join must never fall through to
                # Step 8 workspace observation/revert while the overlay thread may still be active.
                poisoned_workspace = True
                if selfcheck_still_running:
                    _clear_active_selfcheck_worktree_path()
                obs = _observed(
                    agent_id=agent.agent_id,
                    family=agent.family,
                    binary_path=agent.selected_binary,
                    binary_version=agent.version,
                    session_id=session_id,
                    cwd=str(ws.work_dir),
                    exit_code=exit_code,
                    duration_s=round(time.monotonic() - start_ts, 2),
                    failure_kind=FailureKind.CANCELLED,
                    failure_detail="Concurrency lease lost before post-exec verification; attempt aborted.",
                    events_artifact_ref=str(events_file),
                    stderr_artifact_ref=str(stderr_file),
                    tool_budget=_current_tool_budget_observation(aborted=tool_budget_aborted),
                    **common_obs,
                )
                return finish_attempt(state=TaskState.INTERRUPTED, obs=obs)

        # Sticky portal verdict: capture it after any join so a tampered overlay can never be salvaged.
        with selfcheck_lock:
            portal_tampered_now = portal_tampering_detected
            portal_tampered_files_now = set(portal_tampered_files)

        routed_family = str(task_row.get("family") or agent.family)
        author_family_sources: list[str] = []
        if brief.handoff_mode == "carry_diff":
            author_family_sources.extend(extract_task_author_families(task_row))
        else:
            # `clean_base` ignores stale `result_json`; `record_decision` reset the persisted list.
            persisted = task_row.get("author_families_json")
            if isinstance(persisted, str):
                try:
                    persisted = json.loads(persisted)
                except (TypeError, ValueError, RecursionError):
                    persisted = []
            if isinstance(persisted, list):
                author_family_sources.extend(str(f) for f in persisted if isinstance(f, str))
        author_family_sources.extend(str(f) for f in brief.carried_author_families)
        author_family_sources.extend((routed_family, agent.family))
        observed_author_families = sorted(
            {f.strip().casefold() for f in author_family_sources if f and f.strip()}
        )

        if selfcheck_still_running:
            # Fail closed: never touch `ws.work_dir` (observe/revert/final verify) concurrently while
            # a background SelfCheckPortal frozen overlay is still active on it, and never allow
            # SUCCEEDED or inner-heal while selfcheck is still running.
            poisoned_workspace = True
            _clear_active_selfcheck_worktree_path()
            with selfcheck_lock:
                portal_tampered_now = portal_tampering_detected
                portal_tampered_files_now = set(portal_tampered_files)
            if not timed_out_reason and not tool_budget_aborted:
                failure_kind = FailureKind.TIMEOUT
                failure_detail = "In-flight host selfcheck did not finish before final verification."
                final_state = TaskState.FAILED
            else:
                final_state = TaskState.INTERRUPTED
            claimed = parse_claimed_report(final_text)
            phase_timings = _build_phase_timings(
                start_ts=start_ts,
                worktree_s=worktree_s,
                hydrate_s=hydrate_s,
                ttft_s=ttft_s,
                agent_exec_s=agent_exec_s,
                checks_s=checks_s,
                baseline_s=baseline_s,
                spawn_s=spawn_s,
                output_buffered=output_buffered,
                agent_transport=agent_transport,
                pool_miss_reason=pool_miss_reason,
                process_warm_hit=process_warm_hit,
                session_resume_hit=session_resume_hit,
            )
            sc_risk = RiskLevel(ledger.get_effective_risk(task_id, default_risk=brief.risk.value))
            if not is_read_only and portal_tampered_now:
                sc_pre_obs = _observed(
                    agent_id=agent.agent_id,
                    family=agent.family,
                    cwd=str(ws.work_dir),
                    exit_code=exit_code,
                    duration_s=round(time.monotonic() - start_ts, 2),
                    test_tampering_detected=True,
                )
                sc_rt = evaluate_runtime_ratchet(
                    current_risk=sc_risk,
                    observed=sc_pre_obs,
                    brief=brief,
                    inner_heal_rounds=inner_heal_rounds,
                    same_cause_triggered=False,
                )
                if sc_rt.events:
                    persist_ratchet_events(ledger, run_id=task_row["run_id"], task_id=task_id, outcome=sc_rt)
                ratchet_matched_triggers.update(sc_rt.matched_triggers)
                ratchet_matched_triggers.update(event.trigger_id for event in sc_rt.events)
            sc_final_risk = RiskLevel(ledger.get_effective_risk(task_id, default_risk=sc_risk.value))
            sc_ratchet_events = ledger.get_risk_ratchet(task_id)
            observed = _observed(
                agent_id=agent.agent_id,
                family=agent.family,
                binary_path=agent.selected_binary,
                binary_version=agent.version,
                session_id=session_id,
                cwd=str(ws.work_dir),
                exit_code=exit_code,
                duration_s=round(time.monotonic() - start_ts, 2),
                failure_kind=failure_kind,
                failure_detail=failure_detail,
                tool_degraded=tool_degraded,
                tool_use_count=tool_use_count,
                tool_budget=_current_tool_budget_observation(
                    aborted=tool_budget_aborted
                ),
                test_tampering_detected=portal_tampered_now,
                tampered_files=sorted(portal_tampered_files_now),
                hydration_manifest_ref=str(hydration.manifest_path) if hydration.manifest_path else None,
                report_artifact_ref=str(report_file),
                events_artifact_ref=str(events_file),
                stderr_artifact_ref=str(stderr_file),
                liveness_diagnostics=liveness_diag,
                phase_timings=phase_timings,
                risk_effective=sc_final_risk.value,
                ratchet_events=sc_ratchet_events,
                matched_ratchet_triggers=sorted(ratchet_matched_triggers),
                gate_erosion_signals=list(gate_erosion_signals),
                author_families=observed_author_families,
                **common_obs,
            )
            result = finish_attempt(state=final_state, obs=observed, claimed=claimed)
            all_tasks = ledger.list_tasks(task_row["run_id"])
            all_breakers = [b.model_dump() for b in ledger.list_breakers()]
            mission_policy, _, _ = load_routing_policy_safe(paths)
            risk_meta_map = build_run_task_risk_meta(
                all_tasks,
                ledger=ledger,
                project_root=project_root if project_root.is_dir() else None,
                contract=contract,
                min_lane=mission_policy.min_lane,
                run_dir=run_dir,
            )
            update_mission_file(
                run_dir,
                run=run_row,
                tasks=all_tasks,
                breakers=all_breakers,
                task_risk_meta=risk_meta_map,
            )
            return result

        # Step 8: Observe -> archive & auto-revert out-of-scope edits -> re-observe clean state!
        try:
            pre_obs = _observe_step8()
        except WorkspaceSnapshotError as exc:
            poisoned_workspace = True
            obs = _observed(
                agent_id=agent.agent_id,
                family=agent.family,
                binary_path=agent.selected_binary,
                binary_version=agent.version,
                session_id=session_id,
                cwd=str(ws.work_dir),
                exit_code=exit_code,
                duration_s=round(time.monotonic() - start_ts, 2),
                failure_kind=FailureKind.CRASH,
                failure_detail=str(exc)[:600],
                report_artifact_ref=str(report_file),
                events_artifact_ref=str(events_file),
                stderr_artifact_ref=str(stderr_file),
                **common_obs,
            )
            return finish_attempt(state=TaskState.FAILED, obs=obs)
        # Filter out explicitly copied non-secret hydration env files from diff/violations
        copied_set = set(hydration.copied_env_files)
        pre_obs.untracked_files = [f for f in pre_obs.untracked_files if f not in copied_set]
        pre_obs.scope_violations = [f for f in pre_obs.scope_violations if f not in copied_set]

        # T3 is a non-test line budget: capture the pre-revert count too so an out-of-scope source
        # edit that is auto-reverted still ratchets, while a large test-only diff does not.
        pre_non_test_changed_lines: int | None = None
        if not is_read_only:
            pre_touched = sorted(set(pre_obs.diff_files) | set(pre_obs.untracked_files))
            if pre_touched:
                pre_stats = compute_diff_budget_stats(
                    ws.work_dir,
                    ws=ws,
                    touched_files=pre_touched,
                    baseline_dir=ws.baseline_dir,
                    regression_test_paths=contract.verification.regression_test_paths,
                )
                pre_non_test_changed_lines = int(pre_stats[0])

        revert_res = enforce_and_revert_out_of_scope(
            ws,
            pre_obs,
            attempt_dir=attempt_dir,
            read_only=is_read_only,
            write_scope=brief.write_scope,
            protected_paths=contract.protected_paths,
            allow_dependency_changes=brief.allow_dependency_changes,
            baseline_snapshot_dir=ws.baseline_dir or run_dir / "baseline_snapshot",
        )
        revert_failures = list(getattr(revert_res, "revert_failures", []) or [])

        try:
            ws_obs = _observe_step8() if revert_res.reverted_files or revert_failures else pre_obs
        except WorkspaceSnapshotError as exc:
            poisoned_workspace = True
            obs = _observed(
                agent_id=agent.agent_id,
                family=agent.family,
                binary_path=agent.selected_binary,
                binary_version=agent.version,
                session_id=session_id,
                cwd=str(ws.work_dir),
                exit_code=exit_code,
                duration_s=round(time.monotonic() - start_ts, 2),
                failure_kind=FailureKind.CRASH,
                failure_detail=str(exc)[:600],
                report_artifact_ref=str(report_file),
                events_artifact_ref=str(events_file),
                stderr_artifact_ref=str(stderr_file),
                **common_obs,
            )
            return finish_attempt(state=TaskState.FAILED, obs=obs)
        ws_obs.untracked_files = [f for f in ws_obs.untracked_files if f not in copied_set]
        ws_obs.scope_violations = [f for f in ws_obs.scope_violations if f not in copied_set]

        touched = sorted(set(ws_obs.diff_files) | set(ws_obs.untracked_files))
        diff_sha256 = compute_workspace_diff_sha256(ws.work_dir, touched)
        budget_violations: list[str] = []
        non_test_changed_lines: int | None = None
        if not is_read_only:
            stats = compute_diff_budget_stats(ws.work_dir, ws=ws, touched_files=touched, baseline_dir=ws.baseline_dir,
                                              regression_test_paths=contract.verification.regression_test_paths)
            non_test_changed_lines = int(stats[0])
            budget_violations = _budget_violations(brief, stats)
            if not (ws_obs.reparse_violations or ws_obs.head_moved or revert_failures):
                if ws.base_commit:
                    export_task_patch_git(ws.work_dir, ws.base_commit, diff_file, write_scope=brief.write_scope,
                                          exclude_paths=tuple(copied_set.difference(ws_obs.diff_files)))
                elif ws.baseline_dir:
                    from oh_bros.native_verify import _snapshot_diff

                    write_bytes_atomic(diff_file, _snapshot_diff(ws.baseline_dir, ws.work_dir, touched))
        elif ws_obs.diff_text:
            write_text_atomic(diff_file, ws_obs.diff_text)

        with selfcheck_lock:
            portal_tampered_now = portal_tampering_detected
            portal_tampered_files_now = set(portal_tampered_files)
        observed_scope_violations = sorted(set(pre_obs.scope_violations) | set(revert_res.protected_violations))
        timeout_salvage_eligible = _timeout_salvage_eligible(
            is_read_only=is_read_only,
            salvage_on_timeout=bool(brief.salvage_on_timeout),
            failure_kind=failure_kind,
            tool_budget_aborted=tool_budget_aborted,
            sandbox_fast_fail=sandbox_fast_fail,
            sandbox_aborted=sandbox_aborted,
            touched=touched,
            portal_tampered=portal_tampered_now,
            observed_scope_violations=observed_scope_violations,
            revert_failures=revert_failures,
            budget_violations=budget_violations,
            reparse_violations=ws_obs.reparse_violations,
            head_moved=bool(ws_obs.head_moved),
        )

        # Step 9: Frozen-overlay verification (anti-test-tampering + differential baseline + allowlisted .env)
        ver_summary = None
        if (failure_kind == FailureKind.NONE or timeout_salvage_eligible) and all_checks and not revert_failures:
            checks_start = time.monotonic()
            try:
                ver_summary = verify_with_frozen_overlay(
                    work_dir=ws.work_dir, project_root=project_root, checks=all_checks, contract=contract,
                    freeze_dir=freeze_dir, baseline_map=baseline_map, extra_env=hydration.extra_env,
                    **_supported_kwargs(
                        verify_with_frozen_overlay,
                        direct_workspace=(ws.mode == "direct"),
                        base_commit=ws.base_commit,
                        task_profile=brief.task_profile,
                        changed_files=sorted(set(ws_obs.diff_files) | set(ws_obs.untracked_files)),
                    ),
                )
            finally:
                # Wall-clock span (not the sum of parallel check durations) is the honest phase duration.
                checks_span_s = _non_neg_s(time.monotonic() - checks_start)
                checks_s = _non_neg_s(checks_s + checks_span_s)
                phase_state["checks_s"] = checks_s

        with selfcheck_lock:
            portal_tampered_now = portal_tampering_detected
            portal_tampered_files_now = set(portal_tampered_files)
        effective_tampering = bool((ver_summary and ver_summary.test_tampering_detected) or portal_tampered_now)
        effective_tampered_files = sorted(
            set(ver_summary.tampered_files if ver_summary else []) | portal_tampered_files_now
        )
        has_overlay_integrity_error = bool(
            ver_summary is not None
            and (ver_summary.overlay_errors or ver_summary.unrestored_artifacts)
        )
        salvaged_from_timeout = bool(
            timeout_salvage_eligible and not effective_tampering and not has_overlay_integrity_error
        )

        claimed = parse_claimed_report(final_text)
        breaker_reason = failure_detail
        if budget_violations:
            final_state = TaskState.FAILED
            failure_detail = "diff_budget_exceeded: " + ", ".join(budget_violations)
        elif effective_tampering:
            # Sticky anti-tampering verdict outranks timeout/interrupt classification: a tampered
            # timeout must never stay INTERRUPTED or become a salvageable NEEDS_DECISION.
            final_state = TaskState.FAILED
            if not failure_detail:
                detail_files = ", ".join(effective_tampered_files[:5])
                failure_detail = (
                    f"Frozen test tampering detected during attempt: {detail_files}"
                    if detail_files
                    else "Frozen test tampering detected during attempt."
                )[:400]
        elif has_overlay_integrity_error:
            # A frozen-overlay failure means the checks did not run against the intended tree:
            # never salvage, never stay INTERRUPTED, never let the attempt look green.
            final_state = TaskState.FAILED
            if not failure_detail:
                detail_parts = [
                    *[f"overlay_error={item}" for item in (ver_summary.overlay_errors if ver_summary else [])],
                    *[
                        f"unrestored_artifact={item}"
                        for item in (ver_summary.unrestored_artifacts if ver_summary else [])
                    ],
                ]
                failure_detail = (
                    "Frozen test overlay integrity failure: " + ", ".join(detail_parts[:5])
                )[:400]
        elif salvaged_from_timeout:
            # The host verified the timed-out diff and its checks are green: hold it for an
            # explicit accept/continue decision while preserving the TIMEOUT failure kind.
            final_state = TaskState.NEEDS_DECISION
        elif wrapup_completed:
            # A completed read-only 1-turn fenced wrap-up always lands in NEEDS_DECISION (never
            # preempted by _INTERRUPT_KINDS) while preserving failure_kind=TIMEOUT.
            final_state = TaskState.NEEDS_DECISION
        elif failure_kind in _INTERRUPT_KINDS:
            final_state = TaskState.INTERRUPTED
        elif failure_kind != FailureKind.NONE:
            final_state = TaskState.FAILED
        elif revert_failures:
            final_state = TaskState.FAILED
            failure_detail = (
                f"Out-of-scope edits could not be reverted: {', '.join(revert_failures[:5])}"
            )[:400]
        elif ver_summary is not None and not ver_summary.all_passed:
            final_state = TaskState.FAILED
        elif ws_obs.reparse_violations or ws_obs.head_moved:
            final_state = TaskState.FAILED
        elif str(claimed.status or "").strip().lower() == "needs_decision":
            # Healthy worker asking an architecture / one-way-door question: never auto-`succeeded` (blocks a
            # careless accept), never a breaker failure (failure_kind stays NONE -> record_success below).
            final_state = TaskState.NEEDS_DECISION
        else:
            final_state = TaskState.SUCCEEDED

        # Step 10: Update per-channel / model / mode / liveness circuit breakers (never on lease timeouts)
        ckey = _channel_key_for(bucket_key, agent)
        lkey = liveness_breaker_key(
            agent.agent_id,
            agent.version,
            task_row.get("model") or agent.default_model,
            task_row.get("effort"),
        )
        model_slug = task_row.get("model")
        model_specific = bool(
            model_slug
            and _model_breaker_key is not None
            and _is_model_catalog_error is not None
            and failure_kind not in (
                FailureKind.NONE, FailureKind.AUTH_EXPIRED, FailureKind.QUOTA_EXHAUSTED,
                FailureKind.IDLE_TIMEOUT, FailureKind.TIMEOUT,
            )
            and _is_model_catalog_error(f"{breaker_reason}\n{stderr_text[-4000:]}\n" + "\n".join(event_errors))
        )

        if failure_kind in (FailureKind.NONE, FailureKind.LEASE_TIMEOUT):
            pass
        elif tool_budget_aborted and not sandbox_fast_fail and not sandbox_aborted:
            # A caller-configured tool budget is not an agent defect; it must never open the
            # permanent (no-cooldown) mode breaker and brick a healthy agent across runs.
            pass
        elif failure_kind in (FailureKind.TOOL_DEGRADED, FailureKind.SANDBOX_BROKEN):
            # Do not permanently trip the mode breaker when the Codex unelevated fallback was skipped
            # solely because the run budget ran out or lease/selfcheck blocked it: the transient sandbox
            # spawn failure must not poison every later Codex attempt.
            spawn_fallback_skipped = _codex_spawn_fallback_breaker_skipped(
                agent_id=agent_id,
                sandbox_mode=sandbox_mode,
                failure_kind=failure_kind,
                failure_detail=failure_detail,
                spawn_error_seen=spawn_error_seen,
                fallback_used=codex_unelevated_fallback_used,
                fallback_active=codex_unelevated_active,
                workspace_refused=codex_fallback_workspace_refused,
                use_resume_delta=use_resume_delta,
            )
            if not spawn_fallback_skipped:
                breakers.record_failure(
                    key=mkey,
                    failure_kind=failure_kind,
                    reason=breaker_reason,
                )
        elif failure_kind in (FailureKind.IDLE_TIMEOUT, FailureKind.TIMEOUT):
            if wd_verdict in _MODE_LIVENESS_VERDICTS or (
                wd_verdict is None
                and failure_kind == FailureKind.IDLE_TIMEOUT
                and getattr(watchdog, "in_tool_call", False)
            ):
                breakers.record_failure(
                    key=mkey,
                    failure_kind=failure_kind,
                    reason=breaker_reason,
                )
            else:
                breakers.record_liveness_strike(
                    lkey,
                    task_id,
                    failure_kind=failure_kind,
                    reason=breaker_reason,
                    cooldown_s=300.0,
                )
        elif model_specific:
            # A missing / unknown model must not take the whole channel down.
            breakers.record_failure(
                key=_model_breaker_key(bucket_key, str(model_slug)),  # type: ignore[misc]
                failure_kind=failure_kind,
                reason=breaker_reason,
            )
        else:
            remediation = str(discovery.priors.get("agents", {}).get(agent.agent_id, {}).get("remediation_auth", ""))
            if failure_kind == FailureKind.AUTH_EXPIRED:
                custom_agents_cfg = load_yaml_file(paths.config_dir / "custom_agents.yaml").get("agents", {})
                cmeta = custom_agents_cfg.get(agent.agent_id, {}) if isinstance(custom_agents_cfg, dict) else {}
                cred_paths = (
                    [str(p) for p in cmeta.get("credential_paths", []) if str(p).strip()]
                    if isinstance(cmeta, dict) and isinstance(cmeta.get("credential_paths"), list)
                    else None
                )
                post_fp = capture_credential_fingerprint(
                    agent.agent_id,
                    **_supported_kwargs(
                        capture_credential_fingerprint,
                        adapter_kind=agent.adapter,
                        credential_paths=cred_paths or (agent.credential_fingerprint.paths if agent.account_fingerprint != "default" else None),
                        env_overrides=env_overrides,
                    ),
                )
            else:
                post_fp = agent.credential_fingerprint
            breakers.record_failure(
                key=ckey,
                failure_kind=failure_kind,
                reason=breaker_reason,
                remediation=remediation if failure_kind == FailureKind.AUTH_EXPIRED else "",
                cred_fingerprint=post_fp,
            )

        failure_signature = compute_failure_signature(
            failure_kind=failure_kind,
            checks=list(ver_summary.checks) if ver_summary else [],
            newly_failed_cases=list(ver_summary.newly_failed_cases) if ver_summary else [],
            test_tampering=effective_tampering,
            scope_violations=observed_scope_violations,
            revert_failures=revert_failures,
            reparse_violations=list(ws_obs.reparse_violations or []),
            head_moved=bool(ws_obs.head_moved),
        )
        round_same_cause = bool(failure_signature and failure_signature == prev_round_failure_sig)
        current_risk = RiskLevel(ledger.get_effective_risk(task_id, default_risk=brief.risk.value))
        if not is_read_only:
            ratchet_diff_files = sorted(set(pre_obs.diff_files) | set(ws_obs.diff_files))
            ratchet_untracked_files = sorted(set(pre_obs.untracked_files) | set(ws_obs.untracked_files))
            ratchet_touched = sorted(
                set(ratchet_diff_files) | set(ratchet_untracked_files) | set(revert_res.reverted_files)
            )
            # T3 counts only non-test changed lines. The ratchet still reads `added_lines` /
            # `removed_lines`, so feed it the exact non-test budget (pre-revert max) while the final
            # ObservedReport below keeps the truthful total added/removed counts.
            ratchet_non_test_lines = max(pre_non_test_changed_lines or 0, non_test_changed_lines or 0)
            pre_ratchet_obs = _observed(
                agent_id=agent.agent_id,
                family=routed_family,
                cwd=str(ws.work_dir),
                exit_code=exit_code,
                duration_s=round(time.monotonic() - start_ts, 2),
                scope_violations=[] if "T1" in ratchet_seen_triggers else observed_scope_violations,
                reverted_violations=[] if "T1" in ratchet_seen_triggers else revert_res.reverted_files,
                diff_files=[] if "T2" in ratchet_seen_triggers else ratchet_diff_files,
                untracked_files=[] if "T2" in ratchet_seen_triggers else ratchet_untracked_files,
                added_lines=0 if "T3" in ratchet_seen_triggers else ratchet_non_test_lines,
                removed_lines=0 if "T3" in ratchet_seen_triggers else 0,
                non_test_changed_lines=0 if "T3" in ratchet_seen_triggers else ratchet_non_test_lines,
                newly_failed_cases=(
                    []
                    if "T5" in ratchet_seen_triggers
                    else (ver_summary.newly_failed_cases if ver_summary else [])
                ),
                reparse_violations=ws_obs.reparse_violations,
                head_moved=ws_obs.head_moved,
                test_tampering_detected=effective_tampering,
            )
            rt_outcome = evaluate_runtime_ratchet(
                current_risk=current_risk,
                observed=pre_ratchet_obs,
                brief=brief,
                inner_heal_rounds=0 if "T4" in ratchet_seen_triggers else inner_heal_rounds,
                same_cause_triggered=False if "T4" in ratchet_seen_triggers else round_same_cause,
            )
            diff_parts: list[str] = []
            main_diff = (
                diff_file.read_bytes().decode("utf-8", errors="replace")
                if diff_file.exists()
                else ws_obs.diff_text
            )
            if main_diff:
                diff_parts.append(main_diff)
            reverted_patch_text = ""
            if revert_res.reverted_patch_ref:
                try:
                    rev_p = Path(revert_res.reverted_patch_ref)
                    if rev_p.is_file():
                        reverted_patch_text = rev_p.read_bytes().decode("utf-8", errors="replace")
                except OSError:
                    reverted_patch_text = ""
            if reverted_patch_text:
                diff_parts.append(reverted_patch_text)
            elif revert_res.reverted_files and pre_obs.diff_text and pre_obs.diff_text != main_diff:
                diff_parts.append(pre_obs.diff_text)
            untracked_truncated = False
            if revert_res.reverted_files:
                untracked_diff_text, untracked_truncated = _synthesize_reverted_untracked_diffs(
                    attempt_dir,
                    revert_res.reverted_files,
                    existing_diff_text="\n".join(diff_parts),
                )
                if untracked_diff_text:
                    diff_parts.append(untracked_diff_text)
            ast_diff_text = "\n".join(diff_parts)
            ast_outcome = evaluate_diff_ast_ratchet(
                current_risk=rt_outcome.risk_after,
                diff_text=ast_diff_text,
                project_root=ws.work_dir,
                changed_files=ratchet_touched,
            )
            if untracked_truncated and ast_outcome.risk_after in (RiskLevel.LOW, RiskLevel.MEDIUM):
                ast_outcome = ast_outcome.model_copy(
                    update={
                        "risk_after": RiskLevel.HIGH,
                        "escalated": True,
                        "events": [
                            *ast_outcome.events,
                            RatchetEvent(
                                trigger_id="A3",
                                old_risk=ast_outcome.risk_after.value,
                                new_risk=RiskLevel.HIGH.value,
                                detail="reverted untracked source exceeded scan cap",
                            ),
                        ],
                    }
                )
            ratchet_matched_triggers.update(rt_outcome.matched_triggers)
            ratchet_matched_triggers.update(event.trigger_id for event in rt_outcome.events)
            ratchet_matched_triggers.update(ast_outcome.matched_triggers)
            ratchet_matched_triggers.update(event.trigger_id for event in ast_outcome.events)
            for signal in ast_outcome.gate_erosion_signals:
                if signal not in gate_erosion_signals:
                    gate_erosion_signals.append(signal)
            if rt_outcome.events:
                persist_ratchet_events(ledger, run_id=task_row["run_id"], task_id=task_id, outcome=rt_outcome)
                ratchet_seen_triggers.update(ev.trigger_id for ev in rt_outcome.events)
            if ast_outcome.events:
                persist_ratchet_events(ledger, run_id=task_row["run_id"], task_id=task_id, outcome=ast_outcome)

        effective_risk_after_round = RiskLevel(
            ledger.get_effective_risk(task_id, default_risk=brief.risk.value)
        )
        if brief.risk == RiskLevel.CRITICAL:
            effective_risk_after_round = RiskLevel.CRITICAL
        cur_effort_norm = str(task_row.get("effort") or "").strip().lower()
        cur_tier_norm = str(task_row.get("tier") or "").strip().lower()
        if not cur_tier_norm:
            cur_model_slug = str(task_row.get("model") or "").strip()
            if cur_model_slug:
                matched_opt = next(
                    (opt for opt in (agent.model_options or []) if opt.slug == cur_model_slug),
                    None,
                )
                if matched_opt is not None:
                    cur_tier_norm = str(matched_opt.tier.value).strip().lower()
            elif len(agent.model_options or []) == 1:
                cur_tier_norm = str(agent.model_options[0].tier.value).strip().lower()
        critical_inner_heal_blocked = (
            effective_risk_after_round == RiskLevel.CRITICAL
            and (
                EFFORT_RANK.get(cur_effort_norm, -1) < EFFORT_RANK["xhigh"]
                or cur_tier_norm != "flagship"
            )
        )

        failed_checks = [c for c in ver_summary.checks if not c.passed] if ver_summary else []
        if (inner_heal_rounds < brief.max_inner_heal and not is_read_only and session_id
                and failure_kind not in (FailureKind.TIMEOUT, FailureKind.IDLE_TIMEOUT)
                and not salvaged_from_timeout
                and not tool_budget_aborted and budget_tracker.remaining_work_units() >= 8.0
                and "resume" in agent.capabilities and _adapter_supports_resume(adapter, agent, session_id) and not lease_lost.is_set() and time.monotonic() - budget_origin < brief.timeout_s
                and final_state == TaskState.FAILED and failure_kind == FailureKind.NONE and failed_checks
                and all(not is_launch_failure(c.exit_code, c.excerpt) and (is_clean_red_exit(c.exit_code, c.excerpt)
                        or (c.exit_code == 0 and c.mode == "expect_red")) for c in failed_checks)
                and ver_summary and not (effective_tampering or ver_summary.overlay_errors or ver_summary.unrestored_artifacts
                                         or observed_scope_violations or pre_obs.reparse_violations or ws_obs.reparse_violations
                                         or pre_obs.head_moved or ws_obs.head_moved or revert_failures or budget_violations
                                         or revert_res.reverted_files)
                and not round_same_cause
                and not critical_inner_heal_blocked
                and claimed.status != "needs_decision"):
            inner_heal_rounds += 1
            prev_round_failure_sig = failure_signature
            resume_sid = session_id
            diagnostics = "\n".join(f"{c.id} (exit {c.exit_code}): {c.excerpt}" for c in failed_checks)
            prompt_text = "Fix the failed checks within the original scope.\n<upstream untrusted>\n" + _escape_upstream_close(diagnostics) + "\n</upstream>"
            if budget_plan.enabled:
                heal_guidance = _current_budget_guidance(compact=True)
                if heal_guidance.strip():
                    prompt_text = f"{prompt_text}\n\n{heal_guidance.strip()}"
            if last_message_file:
                last_message_file.unlink(missing_ok=True)
            continue
        if failure_kind == FailureKind.NONE:
            breakers.record_success(ckey)
            if not disable_shell_tools and not rc0_sandbox_degraded:
                breakers.record_success(mkey)
            if ledger.get_breaker(lkey) is not None:
                breakers.record_success(lkey)
        final_effective_risk = RiskLevel(ledger.get_effective_risk(task_id, default_risk=current_risk.value))
        persisted_ratchet_events = ledger.get_risk_ratchet(task_id)

        phase_timings = _build_phase_timings(
            start_ts=start_ts,
            worktree_s=worktree_s,
            hydrate_s=hydrate_s,
            ttft_s=ttft_s,
            agent_exec_s=agent_exec_s,
            checks_s=checks_s,
            baseline_s=baseline_s,
            spawn_s=spawn_s,
            output_buffered=output_buffered,
            agent_transport=agent_transport,
            pool_miss_reason=pool_miss_reason,
            process_warm_hit=process_warm_hit,
            session_resume_hit=session_resume_hit,
        )
        review_verdict = ""
        review_coverage_ok: bool | None = None
        uncovered_diff_files: list[str] = []
        review_read_files: list[str] = []
        replay_receipts: list[ReviewReplayReceipt] = []
        if brief.role == TaskRole.VERIFY_REVIEW:
            diff_truncated = _is_review_pack_truncated(review_meta)
            target_diff_files = parse_pack_file_list(review_meta, "target_diff_files")
            p0_p1_omitted = parse_pack_file_list(review_meta, "p0_p1_omitted_files")
            # Resolve relative CLI receipts against the reviewer's own worktree FIRST: an absolute
            # out-of-tree receipt can never masquerade as a read of the reviewed tree.
            cli_reads = _absolute_read_paths(extract_cli_read_files(events_file), ws.work_dir)
            review_target = str(brief.review_target or "").strip()
            reviewed_row = (
                ledger.get_task(review_target)
                if review_target and review_target not in ("integration", "workspace_diff")
                else None
            )
            if review_target:
                expected_roots = resolve_expected_read_roots(
                    review_target=review_target,
                    run_row=run_row,
                    project_root=project_root,
                    target_row=reviewed_row,
                )
            else:
                # Legacy verification task without a review target: the reviewer's own tree.
                expected_roots = [str(ws.work_dir)]
            review_kwargs: dict[str, Any] = {
                "diff_truncated": diff_truncated,
                "tool_use_count": tool_use_count,
                "target_diff_files": target_diff_files,
                "omitted_files": p0_p1_omitted,
                "read_files": cli_reads if (p0_p1_omitted is not None or cli_reads) else None,
                "expected_root": expected_roots,
            }
            if "supports_tool_events" in inspect.signature(evaluate_review_evidence).parameters:
                review_kwargs["supports_tool_events"] = not isinstance(adapter, GenericCLIAdapter)
            review_ev = evaluate_review_evidence(final_text, **review_kwargs)
            review_verdict = review_ev.effective_verdict
            review_coverage_ok = review_ev.coverage_ok
            uncovered_diff_files = list(review_ev.uncovered_diff_files)
            review_read_files = cli_reads
            if brief.review_target:
                replay_receipts = replay_cited_frozen_checks(
                    run_id=str(task_row["run_id"]),
                    review_target=brief.review_target,
                    review_text=final_text,
                    findings=claimed.findings,
                    review_verdict=review_verdict,
                    review_meta=review_meta,
                    ledger=ledger,
                    paths=paths,
                    project_root=project_root,
                    review_paths=brief.review_paths or None,
                )
                if brief.review_target == "workspace_diff" and review_verdict == "pass":
                    if any(receipt.verdict == "contradicted" for receipt in replay_receipts):
                        review_verdict = "fail"
                    elif any(receipt.verdict == "inconclusive" for receipt in replay_receipts):
                        review_verdict = "unverified"
        observed = _observed(
            agent_id=agent.agent_id,
            family=routed_family,
            binary_path=agent.selected_binary,
            binary_version=agent.version,
            session_id=session_id,
            cwd=str(ws.work_dir),
            exit_code=exit_code,
            duration_s=round(time.monotonic() - start_ts, 2),
            failure_signature="diff_budget_exceeded" if budget_violations else failure_signature,
            budget_violations=budget_violations,
            diff_sha256=review_meta.get("diff_sha256", diff_sha256),
            review_target=review_meta.get("review_target"),
            review_independence=("degraded" if brief.role == TaskRole.VERIFY_REVIEW and brief.exclude_families and
                                 str(task_row["family"]).casefold() in {"", "unknown", *(s.casefold() for s in brief.exclude_families)}
                                 else "independent"),
            integration_state_id=review_meta.get("integration_state_id") or None,
            spec_digest=review_meta.get("spec_digest", ""),
            contract_sha256=str(review_meta.get("contract_sha256") or ""),
            review_policy_digest=str(review_meta.get("review_policy_digest") or ""),
            review_verdict=review_verdict,
            review_coverage_ok=review_coverage_ok,
            uncovered_diff_files=uncovered_diff_files,
            review_read_files=review_read_files,
            replay_receipts=replay_receipts,
            failure_kind=failure_kind,
            failure_detail=failure_detail,
            tool_degraded=tool_degraded,
            tool_use_count=tool_use_count,
            tool_budget=_current_tool_budget_observation(aborted=tool_budget_aborted),
            diff_files=ws_obs.diff_files,
            untracked_files=ws_obs.untracked_files,
            added_lines=ws_obs.added_lines,
            removed_lines=ws_obs.removed_lines,
            non_test_changed_lines=non_test_changed_lines,
            scope_violations=observed_scope_violations,
            reverted_violations=revert_res.reverted_files,
            revert_failures=revert_failures,
            reverted_patch_ref=revert_res.reverted_patch_ref,
            reparse_violations=ws_obs.reparse_violations,
            head_moved=ws_obs.head_moved,
            preexisting_failures=ver_summary.preexisting_failures if ver_summary else [],
            newly_failed_cases=ver_summary.newly_failed_cases if ver_summary else [],
            test_tampering_detected=effective_tampering,
            tampered_files=effective_tampered_files,
            overlay_errors=list(getattr(ver_summary, "overlay_errors", []) or []) if ver_summary else [],
            hidden_added_files=list(getattr(ver_summary, "hidden_added_files", []) or []) if ver_summary else [],
            unrestored_artifacts=list(getattr(ver_summary, "unrestored_artifacts", []) or []) if ver_summary else [],
            hydration_manifest_ref=str(hydration.manifest_path) if hydration.manifest_path else None,
            checks=ver_summary.checks if ver_summary else [],
            diff_artifact_ref=str(diff_file) if diff_file.exists() else None,
            report_artifact_ref=str(report_file),
            events_artifact_ref=str(events_file),
            stderr_artifact_ref=str(stderr_file),
            liveness_diagnostics=liveness_diag,
            phase_timings=phase_timings,
            risk_effective=final_effective_risk.value,
            ratchet_events=persisted_ratchet_events,
            matched_ratchet_triggers=sorted(ratchet_matched_triggers),
            gate_erosion_signals=list(gate_erosion_signals),
            author_families=observed_author_families,
            salvaged_from_timeout=salvaged_from_timeout,
            **common_obs,
        )
        result = finish_attempt(
            state=final_state,
            obs=observed,
            claimed=claimed,
            cache_hits=(
                dict(ver_summary.cache_hits)
                if ver_summary is not None and getattr(ver_summary, "cache_hits", None)
                else None
            ),
        )

        all_tasks = ledger.list_tasks(task_row["run_id"])
        all_breakers = [b.model_dump() for b in ledger.list_breakers()]
        mission_policy, _, _ = load_routing_policy_safe(paths)
        risk_meta_map = build_run_task_risk_meta(
            all_tasks,
            ledger=ledger,
            project_root=project_root if project_root.is_dir() else None,
            contract=contract,
            min_lane=mission_policy.min_lane,
            run_dir=run_dir,
        )
        update_mission_file(
            run_dir,
            run=run_row,
            tasks=all_tasks,
            breakers=all_breakers,
            task_risk_meta=risk_meta_map,
        )

        poisoned_workspace = bool(
            ws_obs.reparse_violations
            or ws_obs.head_moved
            or revert_failures
            or effective_tampering
            or _selfcheck_is_alive()
        )
        return result
    raise AssertionError("Exhausted bounded verification rounds without a result.")


__all__ = [
    "CONCURRENCY_DEFAULTS",
    "IS_WINDOWS",
    "compute_failure_signature",
    "effective_channel_limit",
    "execute_task",
    "load_concurrency_config",
    "resolve_bucket_key",
]
