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
10. Commit observed truth via CAS, update circuit breakers and MISSION.md, emit <=512B digest!

Any exception after the lease claim commits an INTERRUPTED attempt, so a task is never stranded in RUNNING.
"""

from __future__ import annotations

import errno
import hashlib
import inspect
import json
import logging
import math
import os
import random
import re
import secrets
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import ExitStack, suppress
from dataclasses import KW_ONLY, asdict, dataclass, field, replace
from functools import partial
from pathlib import Path
from typing import Any, Literal

from oh_bros.ports import share_legacy_bindings
from oh_bros.runtime_primitives import (
    StdinWriteReceipt,
    _budget_violations, _expand_dependency_ancestors as _expand_dependency_ancestors, _file_mutex,
    matching_account_failure, resolve_model_binding,
)
from oh_bros.workspace import integrator, snapshot_evidence
from oh_bros.workspace.snapshot_evidence import (
    _NON_GIT_BASELINE_SKIP_DIRS as _NON_GIT_BASELINE_SKIP_DIRS, _NON_GIT_INTEGRATION_EXCLUDES,
    _bounded_filtered_snapshot_hashes,
    _bounded_filtered_snapshot_hashes_posix as _bounded_filtered_snapshot_hashes_posix,
    _bounded_filtered_snapshot_hashes_windows as _bounded_filtered_snapshot_hashes_windows,
    _capture_baseline_symlinks as _capture_baseline_symlinks,
    _compute_bounded_workspace_diff_sha256 as _compute_bounded_workspace_diff_sha256,
    _ensure_run_baseline_snapshot, _integrated_upstream_tip, _is_snapshot_disk_full,
    _matches_excluded_snapshot_entry as _matches_excluded_snapshot_entry, _normalize_bounded_rel,
    _observe_bounded_non_git_workspace, _read_link_target as _read_link_target,
    _read_regular_file_bytes_bounded as _read_regular_file_bytes_bounded,
    _resolve_non_git_integration_snapshot,
    _sha256_regular_file_nofollow_bounded as _sha256_regular_file_nofollow_bounded, _snapshot_diff, export_task_patch_git,
)
from oh_bros.ports import read_chunk as _read_chunk
from oh_bros.adapters.antigravity import AntigravityModelPolicyError, resolve_gemini_model
from oh_bros.adapters.base import (
    InvocationSpec, NormalizedEvent, adapter_usage_semantics, apply_safe_env_overrides, is_offline_network_policy,
)
from oh_bros.adapters.claude_code import _claude_usage
from oh_bros.adapters.codex import _codex_home
from oh_bros.adapters.cursor_agent import CursorModelPolicyError, resolve_grok_model
from oh_bros.adapters.generic_cli import GenericCLIAdapter
from oh_bros.adapters.registry import (
    _BUILTIN_ADAPTERS,
    _custom_config,
    adapter_declares_direct_read_only,
    adapter_declares_resume,
    adapter_retained_access_label,
    adapter_uses_text_stdout,
    agent_adapter_supports_read_only_offline,
    get_adapter,
    resolve_adapter_capabilities,
)
from oh_bros.contracts import (
    AccessMode,
    AcceptanceCriterion,
    AgentRecord,
    AttemptPhaseTimings,
    BreakerState,
    ClaimedReport,
    ContextBudgetConfig,
    ContextMeasurement,
    ContextObservation,
    EffectiveContextPolicy,
    FailureKind,
    ObservedReport,
    ReviewReplayReceipt,
    RiskLevel,
    TaskBrief,
    TaskExecutionResult,
    TASK_DIGEST_MAX_BYTES,
    TaskRole,
    TaskState,
    ToolBudgetObservation,
    VerificationCheckResult,
    AdapterUsageSemantics, PerfRolloutConfig, UsageEvent,
    load_code_indexing_config_with_diagnostics, load_context_budget_config_with_diagnostics,
    load_perf_rollout_config_with_diagnostics,
    resolve_effective_context_policy,
)
from oh_bros.discovery.credentials import capture_credential_fingerprint
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.execution.acp_bridge import ACPTurnResult, run_acp_turn
from oh_bros.execution.context_budget import (
    HIGH_CONFIDENCE_SOURCES,
    ContextBudgetMachine,
    audit_fresh_epoch_cold_start,
    build_fresh_epoch_card,
    can_inner_heal_same_session,
    decide_continuation,
    fresh_epoch_exhausted,
)
from oh_bros.execution.liveness import sample_process_tree
from oh_bros.execution.process_tree import IS_WINDOWS, spawn_managed_process
from oh_bros.execution.tool_budget import (
    FILE_INSPECTION_TOOLS as _FILE_INSPECTION_TOOLS,
    ExecutionBudget,
    ToolBudgetContext,
    ToolBudgetPlan,
    ToolBudgetTracker,
    build_budget_target_paths,
    compute_context_gap,
    evaluate_context_pressure,
    probe_repo_scale_cached,
    resolve_tool_budget,
)
from oh_bros.execution.sandbox_policy import (
    SANDBOX_NATIVE,
    SANDBOX_WORKTREE_UNCONFINED,
    detect_sandbox_error_signature,
    diff_critical_host_metadata,
    read_stop_dispatch_record,
    resolve_sandbox_mode,
    snapshot_critical_host_metadata,
)
from oh_bros.execution.arena_admission import admit_arena_context_and_budget
from oh_bros.execution.watchdog import ActivityWatchdog
from oh_bros.host_family import resolve_host_native_family
from oh_bros.paths import (
    OhBrosPaths,
    ensure_dirs,
    host_config_lock,
    load_yaml_file,
    resolve_paths,
    resolve_worktree_root,
)
from oh_bros.quality.arena_delivery import (
    ArenaDeliveryEvaluation, ArenaDeliveryObserver, ArenaDeliveryPlan, build_symmetric_arena_preview,
    _select_arena_pack as _select_arena_pack, kimi_prompt_read, prepare_arena_chunks,
    allocate_arena_view, cleanup_arena_view, is_arena_review, resolve_bound_arena_pack, verify_arena_view,
)
from oh_bros.quality.baseline import (
    TIMEOUT_EXIT_CODE,
    compute_frozen_dir_digest,
    ensure_baseline,
    filter_prespawn_baseline_checks,
    is_launch_failure,
)
from oh_bros.quality.blind_review import (
    BLIND_REVIEW_MAX_DIFF_CHARS,
    _arena_file,
    _arena_rubric,
    _contract_spec_digest,
    _run_intent_binding,
    arena_prompt_source,
    arena_identity_redactor,
    arena_judge_view,
    build_blind_review_pack,
    build_competing_group_blind_pack,
    compute_contract_sha256,
    compute_spec_digest,
    parse_blind_review_pack_metadata,
    parse_competing_group_target,
    render_arena_mode_p_prompt,
    render_blind_pack_for_prompt,
    sanitize_blind_review_preserving_paths,
)
from oh_bros.quality.context_projection import (
    ComposedPrompt,
    compose_worker_prompt,
    deduplicate_context_pack_checks,
    format_delivery_notice,
    render_epoch_card,
)
from oh_bros.check_rules import (
    collect_target_author_families, evaluate_reviewer_independence, extract_task_author_families,
    is_virtual_read_uri, is_windows_drive_relative, validate_reviewer_families,
)
from oh_bros.quality.report_parser import (
    _escape_upstream_close,
    _has_blind_pack,
    detect_tool_degraded,
    evidence_bypass_reason,
    is_valid_structured_report,
    parse_claimed_report,
    render_worker_prompt,
)
from oh_bros.quality.handoff import (
    _has_link_in_ancestors, _read_patch_bytes_nofollow, carry_patch_consumed_path, carry_patch_meta_path,
    consume_carry_patch_bytes, is_carry_patch_applied_to_worktree, mark_carry_patch_applied,
)
from oh_bros.quality.review_pack_meta import (
    AC_INLINE_BYTES, ac_read_confirmed, legacy_ac_missing, pack_ac_catalog_flag, pack_arena_truncated, pack_diff_truncated,
    remove_staged_ac, review_declarative_criteria, stage_ac_sidecar, verified_ac_body,
)
from oh_bros.quality.review_orchestrator import evaluate_review_evidence, replay_arena_evidence, resolve_expected_read_roots
from oh_bros.quality.review_replay import extract_cli_read_files, parse_pack_file_list, replay_cited_frozen_checks, replay_deadline
from oh_bros.quality.selfcheck_portal import ReceiptSession, SelfCheckPortal, Step9Inputs
from oh_bros.quality.verifier import (
    find_frozen_scope_conflicts, freeze_test_paths, is_clean_red_exit, merge_effective_checks, verify_with_frozen_overlay,
)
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
)
from oh_bros.routing.router import _native_dsh_file_only
from oh_bros.storage.artifacts import write_bytes_atomic, write_text_atomic
from oh_bros.storage.code_index import open_pinned_sealed_snapshot, publish_query_auth, verify_query_auth
from oh_bros.storage.evidence_state import (
    EVIDENCE_STATE_ENV,
    cleanup_evidence_state_dir,
    create_isolated_evidence_root,
    parse_evidence_read_v2_strict,
    publish_evidence_state,
    revoke_evidence_state,
    s8_a_capability_status,
)
from oh_bros.storage.host_context import (
    STOPPING_INTENT_ACTIONS,
    SUBSTANTIAL_INTENT_ACTIONS,
    evidence_tree_key,
    get_run_checkpoint_epoch,
    read_intent_log,
    resolve_intent_state,
)
from oh_bros import ports
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger
from oh_bros.storage.live_state import LiveActivityTracker
from oh_bros.workspace.context_pack import ContextPack, DeliveredInterval, _extract_check_referenced_files, build_context_pack
from oh_bros.workspace.hydrate import HydrationResult, hydrate_workspace, resolve_inside
from oh_bros.workspace.perforce import P4DiffParseError
from oh_bros.workspace.isolation import (
    PreparedWorkspace,
    WorkspaceObservation,
    WorkspaceSnapshotError,
    _run_git as _run_git,
    _win32_final_path_for_fd as _win32_final_path_for_fd,
    cleanup_workspace,
    compute_diff_budget_stats,
    compute_workspace_diff_sha256,
    copy_tree_without_links,
    detect_git_repo,
    is_portal_path,
    is_reparse_or_symlink,
    observe_workspace_changes,
    portal_violations,
    preflight_snapshot_budget,
    prepare_direct_workspace,
    prepare_isolated_workspace,
    snapshot_directory_hashes,
    allocate_readonly_integration_view, verify_readonly_integration_view,
)
from oh_bros.workspace.project_contract import (
    ProjectContract,
    compute_review_policy_digest,
    load_project_contract,
)
from oh_bros.workspace.ps_transcript import cleanup_windows_powershell_transcripts
from oh_bros.workspace.scope_guard import enforce_and_revert_out_of_scope
from oh_bros.workspace.worktree_pool import (
    WorktreePool,
    _resolve_pool_bucket_for_slot,
    acquire_selfcheck_worktree_guard,
    is_worktree_busy_in_selfcheck,
    release_selfcheck_worktree_guard,
)

try:  # Track 1 (custom agents): optional until available
    from oh_bros.adapters.registry import resolve_custom_env_overrides as _resolve_custom_env_overrides
except ImportError:  # pragma: no cover - depends on peer track
    _resolve_custom_env_overrides = None  # type: ignore[assignment]

_resolve_channel_key: Callable[..., str] | None = getattr(_cb, "resolve_channel_key", None)
_REAL_TIME_SLEEP = time.sleep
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


class _RunnerBudgetTracker(ToolBudgetTracker):
    wrapup_exit_code: int | None = None
    wrapup_failure_detail: str | None = None


def _wrapup_timeout(remaining_s: float) -> float:
    return min(120.0, max(45.0, remaining_s * 0.5), max(0.0, remaining_s))


def _wrapup_effort(
    agent: AgentRecord, model: str | None, effort: str | None, risk: RiskLevel | None = None,
) -> str | None:
    if risk == RiskLevel.CRITICAL:
        return effort if EFFORT_RANK.get(effort or "", -1) >= EFFORT_RANK["xhigh"] else "xhigh"
    option = next((opt for opt in agent.model_options if opt.slug == (model or agent.default_model)), None)
    supported = option.efforts if option and option.efforts else agent.efforts
    return "medium" if effort in ("high", "xhigh", "max") and "medium" in supported else effort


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


def _static_prompt_prefix(prompt_text: str) -> tuple[str, str, int]:
    """Return text, digest and byte count through the format fence preceding the mode rule."""
    boundary = re.search(r"\n```(?=\n\n(?:WRITE|READ-ONLY) MODE:)", prompt_text)
    if not boundary:
        return "", "", 0
    prefix = prompt_text[:boundary.end()]
    data = prefix.encode()
    return prefix, hashlib.sha256(data).hexdigest(), len(data)


@dataclass
class _PrefixCacheRound:
    """Observe one CLI turn without opening an evidence channel or changing the worker environment."""

    ledger: Ledger
    run_id: str
    task_id: str
    attempt: int
    epoch: int
    brief: TaskBrief
    _: KW_ONLY
    round_id: str = field(default_factory=lambda: os.urandom(16).hex())
    session: str = ""
    bound_epoch: int | None = None
    prefix_cache_enabled: bool = False
    prefix_sha256: str = ""
    prefix_bytes: int = 0
    closed: bool = False

    def _observe_session(self, event: NormalizedEvent) -> bool:
        raw = event.raw or {}
        item_type = raw["item"].get("type") if isinstance(raw.get("item"), dict) else None
        compacted = any("compact" in str(k).lower() for k in
                        (event.kind, raw.get("type"), raw.get("subtype"), raw.get("method"), item_type))
        changed = bool(event.session_id and self.session and self.session != event.session_id)
        reset = compacted or changed or event.transport_error or self.bound_epoch not in (None, self.epoch)
        if reset or event.kind == "error":
            self.prefix_cache_enabled = False
        self.session = _clean_uid(event.session_id, self.session)
        self.bound_epoch = self.epoch
        return reset

    def observe(self, event: NormalizedEvent) -> None:
        self._observe_session(event)

    def _record_prefix(self, usage: Sequence[UsageEvent], transport_ok: bool, checkpoint: int | None = None) -> None:
        if not transport_ok or self.bound_epoch not in (None, self.epoch):
            self.prefix_cache_enabled = False
        if not (self.prefix_cache_enabled and self.prefix_sha256 and self.session and usage):
            return
        # A cumulative provider snapshot is not a turn receipt. Read only the persisted final delta.
        event = usage[-1]
        if event.session_key != self.session or event.counter_epoch != self.epoch:
            return
        with self.ledger._tx() as conn:
            row = conn.execute("""SELECT id, cached_input_tokens FROM usage_events
                WHERE source=? AND adapter=? AND session_key=? AND counter_epoch=?
                AND counter_stream=? AND event_id=? AND run_id=? AND task_id=? AND attempt=?
                AND isolation_reason IS NULL AND completeness='complete' AND cached_input_tokens IS NOT NULL""",
                (event.source, event.adapter, self.session, self.epoch, event.counter_stream, event.event_id,
                 self.run_id, self.task_id, self.attempt)).fetchone()
        if row is not None:
            self.ledger.record_evidence_delivery(
                run_id=self.run_id, task_id=self.task_id, attempt=self.attempt, role=self.brief.role.value,
                session_key=self.session, counter_epoch=self.epoch, strategy="S8-C", source_digest=self.prefix_sha256,
                delivered_mode="cache_hit" if row["cached_input_tokens"] > 0 else "miss",
                transport_confirmed=True, usage_event_id=row["id"],
                metadata={"round": self.round_id, "checkpoint": checkpoint, "enabled": True,
                          "prefix_bytes": self.prefix_bytes},
            )

    def close(self, usage: Sequence[UsageEvent], *, transport_ok: bool = False) -> list[dict[str, Any]]:
        if not self.closed:
            self.closed = True
            self._record_prefix(usage, transport_ok)
        return []


@dataclass
class _EvidenceRound(_PrefixCacheRound):
    protected: list[str]
    tree: str
    checkpoint: int
    prompt: list[DeliveredInterval]
    cursor: int = 0
    state_dir: Path | None = None
    state_path: Path | None = None
    snapshot_seq: int = 1
    s8_a_unavailable_reason: str | None = None

    def publish_isolated_state(self, *, confirmed: Sequence[DeliveredInterval] = ()) -> None:
        if self.state_dir is None or self.s8_a_unavailable_reason is not None:
            return
        self.snapshot_seq += 1
        self.state_path = publish_evidence_state(
            self.state_dir,
            run_id=self.run_id,
            task_id=self.task_id,
            attempt=self.attempt,
            round_id=self.round_id,
            session_key=self.session,
            counter_epoch=self.epoch,
            cursor=self.cursor,
            checkpoint_epoch=self.checkpoint,
            tree_key=self.tree,
            protected_rules=self.protected,
            confirmed_intervals=[item.model_dump() for item in confirmed],
            snapshot_seq=self.snapshot_seq,
        )

    def revoke_isolated_state(self, reason: str = "revoked") -> None:
        if self.state_path is not None:
            revoke_evidence_state(self.state_path, reason=reason)

    def observe(self, event: NormalizedEvent) -> None:
        if self._observe_session(event):
            self.prompt = []
            self.cursor = 0
            self.revoke_isolated_state(reason="compacted_or_session_changed")
        if not self.session:
            return
        meta = {"round": self.round_id, "checkpoint": self.checkpoint}
        if not self.cursor:
            self.cursor = self.ledger.record_evidence_delivery(
                run_id=self.run_id, task_id=self.task_id, attempt=self.attempt, role=self.brief.role.value,
                session_key=self.session, counter_epoch=self.epoch, strategy="context", source_digest=self.tree,
                delivered_mode="active", metadata={**meta, "protected": self.protected},
            )
        if self.prompt and event.kind in _CONTENT_EVENT_KINDS:
            sent_prompt = list(self.prompt)
            for item in sent_prompt:
                self.ledger.record_evidence_delivery(
                    run_id=self.run_id, task_id=self.task_id, attempt=self.attempt, role=self.brief.role.value,
                    session_key=self.session, counter_epoch=self.epoch, strategy="S8-A", source_digest=item.content_sha256,
                    rel_path=item.rel_path, start_line=item.start_line, end_line=item.end_line, delivered_mode="full",
                    transport_confirmed=True, metadata={**meta, "cursor": self.cursor, "ref": item.ref, "origin": "prompt",
                        "bypass_reason": evidence_bypass_reason(self.brief, item.rel_path, self.protected)},
                )
            self.prompt = []
            self.publish_isolated_state(confirmed=sent_prompt)
        # Never infer receipt from CLI invocation or exit alone. Match the entire returned tool payload.
        if event.kind == "tool_end" and event.exit_code == 0 and event.text:
            ev2 = parse_evidence_read_v2_strict(event.text)
            if ev2 is not None and ev2.get("round_id") == self.round_id:
                rel_p = str(ev2["rel_path"])
                f_sha = str(ev2["file_sha256"])
                r_sha = str(ev2["rendered_sha256"])
                bypass = ev2.get("bypass_reason") or evidence_bypass_reason(self.brief, rel_p, self.protected)
                for mode_key, intervals_key in (("full", "delivered_manifest"), ("omitted", "omitted_intervals")):
                    for iv in ev2.get(intervals_key) or ():
                        if not isinstance(iv, dict):
                            continue
                        try:
                            s_ln = int(iv["start_line"])
                            e_ln = int(iv["end_line"])
                        except (KeyError, ValueError, TypeError):
                            continue
                        self.ledger.record_evidence_delivery(
                            run_id=self.run_id, task_id=self.task_id, attempt=self.attempt, role=self.brief.role.value,
                            session_key=self.session, counter_epoch=self.epoch, strategy="S8-A",
                            source_digest=str(iv.get("content_sha256") or f_sha),
                            rel_path=rel_p, start_line=s_ln, end_line=e_ln, delivered_mode=mode_key,
                            transport_confirmed=True,
                            metadata={**meta, "cursor": self.cursor, "ref": iv.get("ref"), "bypass_reason": bypass,
                                      "rendered_sha256": r_sha, "snapshot_seq": ev2.get("snapshot_seq")},
                        )
            else:
                digest = hashlib.sha256(event.text.replace("\r\n", "\n").encode()).hexdigest()
                with self.ledger._tx(immediate=True) as conn:
                    conn.execute("""UPDATE evidence_delivery SET transport_confirmed=1
                        WHERE run_id=? AND task_id=? AND attempt=? AND strategy='S8-A'
                        AND json_extract(metadata_json,'$.cursor')=? AND json_extract(metadata_json,'$.round')=?
                        AND json_extract(metadata_json,'$.output_sha256')=?""",
                        (self.run_id, self.task_id, self.attempt, self.cursor, self.round_id, digest))

    def close(self, usage: Sequence[UsageEvent], *, transport_ok: bool = False) -> list[dict[str, Any]]:
        if self.closed:
            return []
        self.closed = True
        try:
            with self.ledger._tx(immediate=True) as conn:
                identity = (self.run_id, self.task_id, self.attempt, self.round_id)
                conn.execute("""UPDATE evidence_delivery SET delivered_mode='closed'
                    WHERE run_id=? AND task_id=? AND attempt=? AND json_extract(metadata_json,'$.round')=?
                    AND strategy='context'""", identity)
                for event in usage:
                    usage_row = conn.execute("""SELECT id FROM usage_events
                        WHERE source=? AND adapter=? AND session_key=? AND counter_epoch=?
                        AND counter_stream=? AND event_id=? AND run_id=? AND task_id=? AND attempt=?""",
                        (event.source, event.adapter, event.session_key, event.counter_epoch, event.counter_stream,
                         event.event_id, self.run_id, self.task_id, self.attempt)).fetchone()
                    if usage_row is not None:
                        # One-shot per-receipt binding (`usage_event_id IS NULL`): never overwrite earlier bindings.
                        conn.execute("""UPDATE evidence_delivery SET usage_event_id=?
                            WHERE run_id=? AND task_id=? AND attempt=? AND json_extract(metadata_json,'$.round')=?
                            AND session_key=? AND counter_epoch=? AND usage_event_id IS NULL""",
                            (usage_row["id"], *identity, event.session_key, event.counter_epoch))
                # Separate active-round omissible manifest (filtered by round/cursor/session/epoch/checkpoint)
                # from historical cross-round audit records.
                manifest = [dict(row) for row in conn.execute("""SELECT id, session_key, counter_epoch, usage_event_id,
                    rel_path, start_line, end_line, source_digest AS content_sha256, json_extract(metadata_json,'$.ref') AS ref,
                    json_extract(metadata_json,'$.cursor') AS cursor, json_extract(metadata_json,'$.checkpoint') AS checkpoint
                    FROM evidence_delivery WHERE run_id=? AND task_id=? AND attempt=? AND strategy='S8-A'
                    AND transport_confirmed=1 AND delivered_mode='full'
                    AND json_extract(metadata_json,'$.round')=? AND json_extract(metadata_json,'$.cursor')=?
                    AND session_key=? AND counter_epoch=? AND json_extract(metadata_json,'$.checkpoint')=?
                    ORDER BY id""",
                    (self.run_id, self.task_id, self.attempt, self.round_id, self.cursor,
                     self.session, self.epoch, self.checkpoint))]
            self._record_prefix(usage, transport_ok, self.checkpoint)
            return manifest
        finally:
            self.revoke_isolated_state(reason="round_closed")
            cleanup_evidence_state_dir(self.state_dir)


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
    tool_open: dict[str, float] = field(default_factory=dict)
    tool_intervals: list[tuple[float, float]] = field(default_factory=list)
    evidence: _PrefixCacheRound | None = None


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
    mark_stdout = getattr(io_state.watchdog, "mark_raw_stdout", None)
    if not callable(mark_stdout):
        mark_stdout = getattr(io_state.watchdog, "mark_stdout_activity", None)

    def _on_chunk() -> None:
        with io_state.delivery_lock:
            if io_state.stop_delivery.is_set():
                return
            if callable(mark_stdout):
                mark_stdout()
            else:
                io_state.watchdog.mark_event(event_type="other")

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
                        if io_state.evidence:
                            try:
                                io_state.evidence.observe(ev)
                            except sqlite3.Error as exc:
                                io_state.event_errors.append(f"Evidence ledger unavailable: {exc}")
                                io_state.evidence.prefix_cache_enabled = False
                                io_state.evidence = None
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
                            io_state.tool_open.setdefault(call_id or f"anon:{event_ts}:{io_state.tool_use_count}", event_ts)
                        elif ev.kind == "tool_end":
                            call_id = str(ev.call_id).strip() if ev.call_id else ""
                            start = io_state.tool_open.pop(call_id, None) if call_id else None
                            if start is None and not call_id and io_state.tool_open:
                                oldest = next(iter(io_state.tool_open))
                                start = io_state.tool_open.pop(oldest)
                            if start is not None:
                                io_state.tool_intervals.append((start, event_ts))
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


def _load_disabled_agents(paths: OhBrosPaths) -> list[str]:
    """Read `preferences.yaml` `disabled_agents`; corrupt or missing files yield an empty list."""
    try:
        raw = load_yaml_file(paths.config_dir / "preferences.yaml").get("disabled_agents")
    except Exception:
        return []
    if not isinstance(raw, list):
        return []
    return [str(agent_id) for agent_id in raw]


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
    if stored and stored != "default":
        return str(stored)
    provider = task_row.get("provider") or (agent.vendor if agent else agent_id)
    account_fp = task_row.get("account_fingerprint") or (agent.account_fingerprint if agent else "default") or "default"
    raw_channel = agent.provider_channel if (agent and agent.provider_channel not in (None, "", "default")) else None
    if agent and task_row.get("provider"):
        # Older tasks can specify a provider and model but leave the channel at "default".
        matches = set()
        for option in agent.model_options:
            if task_row.get("model") and option.slug != task_row["model"]:
                continue
            name, channel, account = resolve_model_binding(agent, option)
            if name == provider and account == account_fp:
                matches.add(channel)
        if len(matches) == 1:
            return matches.pop()
        if raw_channel and raw_channel.partition(":")[0] != provider:
            raw_channel = None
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


_DIGEST_MAX_BYTES = TASK_DIGEST_MAX_BYTES
_DIGEST_SUMMARY_CHARS = 150


def _arena_digest_prefix(obs: ObservedReport) -> str:
    if not obs.arena_coverage_version and parse_competing_group_target(obs.review_target) is None:
        return ""
    gaps = obs.arena_missing_labels or obs.arena_rubric_missing or obs.arena_coverage_reasons
    gap = f" gap={','.join(gaps[:3])[:48]}" if gaps else ""
    return (f"arena={obs.arena_candidates_covered}/{obs.arena_candidates_total} "
            f"cov={str(obs.review_coverage_ok is True).lower()} verdict={obs.review_verdict or 'unverified'}{gap} ")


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
    summary = " ".join((result.claimed.summary or obs.failure_detail or "").split())[:_DIGEST_SUMMARY_CHARS]
    line = (
        f"[oh-bros] {_arena_digest_prefix(obs)}task={result.task_id} attempt={result.attempt} agent={obs.agent_id} "
        f"state={result.state.value} dur={obs.duration_s:.1f}s files={files_n}"
        f"{checks_part}{viol_part}{tamp_part}{fail_part}{cs_part}{budget_part} | {summary}"
    )
    encoded = line.encode("utf-8")
    if len(encoded) > _DIGEST_MAX_BYTES:
        line = encoded[:_DIGEST_MAX_BYTES - 4].decode("utf-8", errors="ignore") + "..."
    return line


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
    if parse_competing_group_target(brief.review_target) is not None and not brief.files:
        return None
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


def _publish_pack_query_auth(
    paths: OhBrosPaths, run_dir: Path, *, run_id: str, project_root: Path, brief: TaskBrief,
    pack: ContextPack | None, use_resume_delta: bool, code_index_enabled: bool,
) -> None:
    """Bind host queries to the pack's tree, or renew a short-lived grant on a packless delta."""
    if not code_index_enabled or brief.role == TaskRole.VERIFY_REVIEW or _has_blind_pack(brief):
        return
    policy_digest = hashlib.sha256(json.dumps(
        {"network_policy": str(brief.network_policy or "auto"), "code_index": code_index_enabled},
        sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")).hexdigest()[:32]
    try:
        if use_resume_delta:
            try:
                auth = verify_query_auth(
                    paths, run_dir, run_id=run_id, expected_root=project_root, expected_policy_digest=policy_digest,
                )
                if str(auth.get("tree_key") or "").strip() and auth["expires_at"] - time.time() >= 600:
                    return
            except (OSError, ValueError, KeyError, TypeError, RecursionError):
                pass  # Missing, expired or invalid grants must be rebuilt from a sealed host snapshot.
            with open_pinned_sealed_snapshot(paths, project_root) as pinned:
                if pinned is None or pinned[1].source_coverage != "complete":
                    return
                tree_key = pinned[1].tree_key
        else:
            tree_key = getattr(pack, "code_index_tree_key", "")
            root = getattr(pack, "code_index_root", "")
            if not root or os.path.normcase(str(Path(root).resolve())) != os.path.normcase(str(project_root.resolve())):
                return
        if tree_key and tree_key.strip():
            publish_query_auth(
                paths, run_dir, run_id=run_id, project_root=project_root, tree_key=tree_key, policy_digest=policy_digest,
            )
    except (OSError, ValueError, TypeError, RuntimeError, sqlite3.Error) as exc:
        logger.warning("Could not publish code query authorization for run %s: %s", run_id, exc)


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


def _update_env_case_aware(target_env: dict[str, str], extra_env: Mapping[str, str]) -> None:
    for key, value in extra_env.items():
        if os.name == "nt":
            for alias in list(target_env):
                if alias != key and alias.upper() == key.upper():
                    del target_env[alias]
        target_env[key] = value


def _env_lookup_case_aware(env: Mapping[str, str], key: str) -> str | None:
    if os.name != "nt":
        return env.get(key)
    return next((value for name, value in env.items() if name.upper() == key.upper()), None)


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
        if not text or is_virtual_read_uri(text) or is_windows_drive_relative(text):
            continue
        candidate = Path(os.path.expanduser(text))
        if not candidate.is_absolute():
            candidate = Path(work_dir) / candidate
        resolved.append(os.path.abspath(str(candidate)))
    return resolved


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


_ROUND_USAGE_FIELDS = (
    "input_tokens", "cached_input_tokens", "output_tokens", "reasoning_output_tokens", "cost_usd",
)


def _span_start(
    ledger: Ledger, run_id: str, phase: str, start_s: float, *,
    task_id: str | None = None, attempt: int | None = None, parent_id: str | None = None,
    waits_on: Sequence[str] = (),
) -> str | None:
    record = getattr(ledger, "record_span", None)
    if not callable(record):
        return None
    try:
        return str(record(
            run_id, phase, start_s, task_id=task_id, attempt=attempt, parent_id=parent_id, waits_on=waits_on,
        ))
    except Exception:
        return None


def _span_finish(ledger: Ledger, span_id: str | None, end_s: float, *, outcome: str = "ok") -> None:
    if not span_id:
        return
    finish = getattr(ledger, "finish_span", None)
    if not callable(finish):
        return
    try:
        finish(span_id, end_s, outcome=outcome)
    except Exception:
        pass


def _latest_closed_span(
    ledger: Ledger, run_id: str, phases: Sequence[str], *,
    task_id: str | None = None, attempt: int | None = None, before_s: float | None = None,
) -> str | None:
    list_spans = getattr(ledger, "list_spans", None)
    if not callable(list_spans):
        return None
    try:
        rows = list_spans(run_id)
    except Exception:
        return None
    closed = [row for row in rows if row.get("phase") in phases and row.get("end_s") is not None
              and (task_id is None or row.get("task_id") == task_id)
              and (attempt is None or row.get("attempt") == attempt)
              and (before_s is None or row["end_s"] <= before_s)]
    if not closed:
        return None
    latest = max(closed, key=lambda row: (
        row["end_s"], row["start_s"], -phases.index(row["phase"]), row["span_id"],
    ))
    return str(latest["span_id"])


def _track_span(phase_state: dict[str, Any], span_id: str | None) -> None:
    if not span_id:
        return
    opens = phase_state.setdefault("open_spans", [])
    if isinstance(opens, list) and span_id not in opens:
        opens.append(span_id)


def _untrack_span(phase_state: dict[str, Any], span_id: str | None) -> None:
    opens = phase_state.get("open_spans")
    if span_id and isinstance(opens, list) and span_id in opens:
        opens.remove(span_id)


def _close_open_spans(ledger: Ledger, phase_state: dict[str, Any], *, outcome: str = "incomplete") -> None:
    now = time.monotonic()
    for span_id in list(phase_state.get("open_spans") or []):
        _span_finish(ledger, str(span_id), now, outcome=outcome)
    phase_state["open_spans"] = []


class _RunnerActivityTracker(LiveActivityTracker):
    # ACP forwards the same event objects to the tracker and the turn result.
    # Capture receipt time here since NormalizedEvent has no required timestamp.
    acp_tool_times: dict[int, float] | None = None

    def record_event(self, ev: NormalizedEvent, *, tool_name_fallback: str | None = None) -> None:
        if self.acp_tool_times is not None and ev.kind in ("tool_start", "tool_end"):
            self.acp_tool_times[id(ev)] = time.monotonic()
        super().record_event(ev, tool_name_fallback=tool_name_fallback)


def _record_tool_spans(
    ledger: Ledger, *, run_id: str, task_id: str, attempt: int, parent_id: str | None,
    intervals: Sequence[tuple[float, float]], agent_start: float, agent_end: float,
    events: Sequence[NormalizedEvent] = (), event_times: Mapping[int, float] | None = None,
    open_tools: Sequence[float] = (), exit_ts: float | None = None,
) -> None:
    """Record measured CLI and ACP spans. Event order alone carries no duration information."""
    if not parent_id or not (math.isfinite(agent_start) and math.isfinite(agent_end) and agent_start <= agent_end):
        return

    def record(start: float, end: float, outcome: str = "ok") -> None:
        if not (math.isfinite(start) and math.isfinite(end)):
            return
        start, end = max(start, agent_start), min(end, agent_end)
        if start > end:
            return
        span_id = _span_start(
            ledger, run_id, "tool", start, task_id=task_id, attempt=attempt, parent_id=parent_id,
        )
        if span_id:
            _span_finish(ledger, span_id, end, outcome=outcome)

    for start, end in intervals:
        record(start, end)
    pending: dict[str, float] = {}
    for i, ev in enumerate(events):
        if ev.kind not in ("tool_start", "tool_end"):
            continue
        ts = (event_times or {}).get(id(ev))
        if ts is None:
            for name in ("monotonic_s", "timestamp_s", "timestamp", "ts"):
                value = getattr(ev, name, None)
                if value is None and isinstance(ev.raw, dict):
                    value = ev.raw.get(name)
                if isinstance(value, (int, float)) and agent_start <= value <= agent_end:
                    ts = float(value)
                    break
        key = (ev.call_id or "").strip()
        if ev.kind == "tool_start":
            if ts is not None:
                pending.setdefault(key or f"anon:{i}", ts)
        else:
            paired_start = pending.pop(key or next(iter(pending), ""), None)
            if paired_start is not None and ts is not None:
                record(paired_start, ts)
    for start in (*open_tools, *pending.values()):
        record(start, exit_ts if exit_ts is not None else agent_end, "interrupted")


def _accumulate_round_usage(
    common_obs: dict[str, Any],
    usage: tuple[int | None, int | None, int | None, int | None, float | None],
) -> None:
    common_obs["rounds_total"] = int(common_obs.get("rounds_total") or 0) + 1
    reported = any(value is not None for value in usage)
    missing_rounds = int(common_obs.get("rounds_missing_usage") or 0)
    if not reported:
        missing_rounds += 1
    common_obs["rounds_missing_usage"] = missing_rounds
    missing = set(common_obs.get("missing_fields") or [])
    for key, value in zip(_ROUND_USAGE_FIELDS, usage, strict=True):
        if value is None:
            missing.add(key)
        else:
            common_obs[key] = common_obs.get(key, 0) + value
    common_obs["missing_fields"] = sorted(missing)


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


def _clean_timeout_worktree(ws: PreparedWorkspace) -> bool:
    """Skip waiting for salvage only if Git confirms an unchanged base and no edits."""
    if ws.mode != "git_worktree" or not ws.base_commit:
        return False
    try:
        status = _run_git(
            ws.work_dir,
            ["--no-optional-locks", "status", "--porcelain=v2", "--branch", "--no-ahead-behind",
             "--untracked-files=all", "--ignore-submodules=none"],
            timeout=0.5,
        )
    except (OSError, ValueError, subprocess.SubprocessError):
        return False
    lines = status.stdout.splitlines()
    return (status.returncode == 0 and not status.stderr and f"# branch.oid {ws.base_commit}" in lines
            and all(line.startswith("# ") for line in lines))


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


def _bounded_review_replay(
    replay: Callable[..., list[ReviewReplayReceipt]], *, deadline: float, cancel: threading.Event,
    diagnostics: dict[str, Any], report: Path, review_declarative_ids: list[str], **kwargs: Any,
) -> list[ReviewReplayReceipt]:
    receipts: list[ReviewReplayReceipt] = []
    try:
        while not cancel.is_set() and time.monotonic() < deadline:
            receipts = replay(**kwargs, **_supported_kwargs(
                replay, deadline=deadline, cancel=cancel, review_declarative_ids=review_declarative_ids, diagnostics=diagnostics,
            ))
            if not diagnostics.get("review_replay_pending") or any(r.exit_code == TIMEOUT_EXIT_CODE for r in receipts):
                break
        pending = diagnostics.get("review_replay_pending") or [r.criterion_id for r in receipts if r.exit_code == TIMEOUT_EXIT_CODE]
        if not pending and not cancel.is_set() and time.monotonic() < deadline:
            return receipts
    except (TimeoutError, subprocess.TimeoutExpired):
        pending = []
    diagnostics["verification_pending"] = {
        "reason": "cancelled" if cancel.is_set() else "timeout", "criterion_ids": pending,
    }
    # Lease fencing can reject the final ledger write. Keep the binding next to the saved report.
    try:
        write_text_atomic(report.with_suffix(".pending.json"), json.dumps({
            "verification_pending": diagnostics["verification_pending"], "review_target": kwargs["review_target"],
            "binding": kwargs["review_meta"], "receipts": [r.model_dump() for r in receipts],
        }))
    except OSError:
        logger.warning("Cannot save pending verification metadata for %s", report, exc_info=True)
    return receipts


def _build_phase_timings(
    *,
    start_ts: float,
    prepare_s: float = 0.0,
    worktree_s: float = 0.0,
    hydrate_s: float = 0.0,
    ttft_s: float = 0.0,
    agent_exec_s: float = 0.0,
    checks_s: float = 0.0,
    replay_s: float = 0.0,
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
    p_replay = _non_neg_s(replay_s)
    p_integration = _non_neg_s(integration_s)
    # Pre-spawn baseline work is real work: account for it explicitly instead of dropping it into dead air.
    p_baseline = _non_neg_s(baseline_s)
    p_spawn = _non_neg_s(spawn_s)
    active_sum = p_prepare + p_worktree + p_hydrate + p_baseline + p_exec + p_checks + p_replay + p_integration
    p_dead_air = _non_neg_s(raw_total - active_sum)
    p_total = max(
        raw_total, p_prepare, p_worktree, p_hydrate, p_ttft, p_baseline, p_spawn,
        p_exec, p_checks, p_replay, p_integration, p_dead_air,
    )
    return AttemptPhaseTimings(
        prepare_s=p_prepare,
        worktree_s=p_worktree,
        hydrate_s=p_hydrate,
        ttft_s=p_ttft,
        agent_exec_s=p_exec,
        checks_s=p_checks,
        replay_s=p_replay,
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


def _context_events(source: Path | Sequence[NormalizedEvent]) -> Iterator[NormalizedEvent]:
    if not isinstance(source, Path):
        yield from source
        return
    with source.open(encoding="utf-8", errors="replace") as stream:
        for line in stream:
            try:
                raw = json.loads(line)
            except (ValueError, RecursionError):
                continue
            if isinstance(raw, dict):
                yield NormalizedEvent(kind="other", raw=raw)


_ANTIGRAVITY_FIELDS = ("input_tokens", "cache_read_tokens", "output_tokens", "thinking_tokens")


def _antigravity_token(value: Any) -> int | None:
    return value if type(value) is int and 0 <= value < 2**63 else None


def _antigravity_step(raw: dict[str, Any]) -> tuple[str | None, dict[str, Any]] | None:
    if "step_update" not in (raw.get("event"), raw.get("type")):
        return None
    payload = raw.get("step_update") or raw
    if (not isinstance(payload, dict) or payload.get("state") != "DONE"
            or payload.get("step_type") not in ("agent_response", "checkpoint")):
        return None
    usage = payload.get("usage")
    if not isinstance(usage, dict):
        return None
    index = payload.get("step_index")
    step_id = str(index).strip() if type(index) is int or isinstance(index, str) else None
    return step_id or None, usage


def _extract_context_peak_usage(
    events_path_or_events: Path | Sequence[NormalizedEvent], *, adapter_kind: str, agent_transport: str,
) -> tuple[int | None, int | None, str, str, int | None]:
    """Only window updates and identified per-request frames can establish a peak."""
    window_peak: int | None = None
    context_size: int | None = None
    step_peak: int | None = None
    requests = 0
    source = "none"
    last_assistant = None
    indexed_steps: dict[str, tuple[int | None, int | None] | None] = {}
    for event in _context_events(events_path_or_events):
        raw = event.raw or {}
        frame = str(raw.get("type") or raw.get("event") or event.kind).lower()
        update = raw.get("sessionUpdate") or frame
        if update == "usage_update" or (agent_transport in ("acp", "kimi-acp") and update in ("other", "acp.update")):
            used = raw.get("used", raw.get("context_used"))
            size = raw.get("size", raw.get("context_size"))
            if type(used) is int and used >= 0:
                window_peak = max(window_peak or 0, used)
            if type(size) is int and size > 0:
                context_size = size
            continue

        if adapter_kind == "antigravity" and (step := _antigravity_step(raw)):
            step_id, step_usage = step
            uncached = _antigravity_token(step_usage.get("input_tokens"))
            cached = _antigravity_token(step_usage.get("cache_read_tokens"))
            if uncached is None and cached is None:
                continue
            source = "antigravity_step"
            if step_id is not None:
                # Defer indexed peaks so a conflicting replay invalidates the entire step.
                inputs = (uncached, cached)
                if indexed_steps.setdefault(step_id, inputs) != inputs:
                    indexed_steps[step_id] = None
            else:
                step_peak = max(step_peak or 0, (uncached or 0) + (cached or 0))
                requests += 1
            continue

        message = raw.get("message")
        message = message if isinstance(message, dict) else {}
        if adapter_kind == "claude-code" and frame == "assistant":
            # One assistant frame may fan out into multiple tool_start events sharing the same raw object.
            if raw is last_assistant and event.input_tokens is None:
                continue
            last_assistant = raw
            source = "claude_assistant"
            usage = message.get("usage", raw.get("usage"))
            keys = ("input_tokens", "cache_read_input_tokens", "cache_creation_input_tokens")
        elif adapter_kind == "deepseek-harness" and (
            frame == "step_end" or (frame == "status" and str(raw.get("phase")).lower() == "step_end")
        ):
            source = "dsh_step"
            usage = raw.get("usage")
            keys = ("inputTokens", "cacheReadTokens", "cacheWriteTokens")
            if event.input_tokens is None and isinstance(usage, dict):
                usage = {
                    "inputTokens": usage.get("inputTokens", usage.get("input_tokens")),
                    "cacheReadTokens": usage.get("cacheReadTokens", usage.get("cache_read_tokens")),
                    "cacheWriteTokens": usage.get("cacheWriteTokens", usage.get("cache_write_tokens")),
                    "output": usage.get("outputTokens", usage.get("output_tokens")),
                }
        elif adapter_kind == "omp" and frame == "message_end" and message.get("role", "assistant") == "assistant":
            source = "omp_message"
            usage = message.get("usage", raw.get("usage"))
            keys = ("input", "cacheRead", "cacheWrite")
        else:
            continue

        # All three adapters already include cache reads and writes in normalized input_tokens.
        total = event.input_tokens
        if total is None and isinstance(usage, dict):
            parts = [value for key in keys if type(value := usage.get(key)) is int and value >= 0]
            total = sum(parts) if parts else None
        if type(total) is int and total >= 0:
            step_peak = max(step_peak or 0, total)
            requests += 1
        elif event.output_tokens is not None or (
            isinstance(usage, dict) and type(usage.get("output_tokens", usage.get("output"))) is int
        ):
            # Output-only usage still identifies a request, but cannot establish its input size.
            requests += 1
    if window_peak is not None:
        return window_peak, context_size, "acp_context_used", "reported_window", None
    for step_inputs in indexed_steps.values():
        if step_inputs is not None:
            step_peak = max(step_peak or 0, sum(value or 0 for value in step_inputs))
            requests += 1
    if step_peak is not None:
        return step_peak, context_size, source, "per_step_total", requests
    return None, context_size, "none", "none", requests or None


def _verify_write_fresh_reuse_takeover(
    raw_worktree: str | None, *, is_read_only: bool, prev_observed: Mapping[str, Any],
    paths: OhBrosPaths, task_row: Mapping[str, Any],
) -> tuple[bool, str]:
    if is_read_only:
        return False, "read_only_task"
    if not raw_worktree or not str(raw_worktree).strip():
        return False, "worktree_missing"
    wt = Path(str(raw_worktree))
    if is_reparse_or_symlink(wt):
        return False, "worktree_symlink_rejected"
    if not wt.exists() or not wt.is_dir():
        return False, "worktree_missing"
    if prev_observed.get("test_tampering_detected") or str(prev_observed.get("failure_detail", "")).startswith(
        _HOST_TAMPERING_DETAIL
    ):
        return False, "tampering_recorded"
    if prev_observed.get("reparse_violations"):
        return False, "reparse_violations_recorded"
    if prev_observed.get("scope_violations"):
        return False, "scope_violations_recorded"
    if prev_observed.get("head_moved"):
        return False, "head_moved_recorded"
    if prev_observed.get("overlay_errors") or prev_observed.get("unrestored_artifacts"):
        return False, "overlay_unrestored"
    if _is_selfcheck_worktree_active(wt, paths=paths):
        return False, "selfcheck_active"
    previous_cwd = prev_observed.get("cwd")
    if isinstance(previous_cwd, str) and previous_cwd:
        try:
            if os.path.normcase(str(Path(previous_cwd).resolve())) != os.path.normcase(str(wt.resolve())):
                return False, "worktree_cwd_mismatch"
        except (OSError, ValueError, RuntimeError):
            return False, "worktree_cwd_mismatch"
    return True, ""


def _dedicated_worktree_rejection(
    worktree: Path, root: Path, *, ledger: Ledger, run_id: str, task_id: str,
) -> str:
    try:
        if root not in worktree.parents:
            return "worktree_outside_root"
        if _has_link_in_ancestors(worktree, boundary=root):
            return "worktree_symlink_rejected"
        resolved_worktree = worktree.resolve()
        if root.resolve() not in resolved_worktree.parents:
            return "worktree_outside_root"
        list_tasks = getattr(ledger, "list_tasks", None)
        if callable(list_tasks):
            for other in list_tasks(run_id):
                if other["task_id"] == task_id or not other.get("worktree_path"):
                    continue
                if Path(other["worktree_path"]).resolve() == resolved_worktree:
                    return "worktree_owned_by_other_task"
    except (OSError, RuntimeError, ValueError, TypeError, sqlite3.Error):
        return "workspace_observation_failed"
    return ""


def _compute_workspace_binding(work_dir: Path, *, ws_mode: str) -> dict[str, str]:
    empty = {"mode": ws_mode, "head": "", "diff_sha256": ""}
    if ws_mode != "git_worktree":
        return empty
    digest = hashlib.sha256()

    def add_bytes(data: bytes) -> None:
        digest.update(len(data).to_bytes(8, "big"))
        digest.update(data)

    try:
        head = snapshot_evidence._git(work_dir, "rev-parse", "HEAD")
        status = snapshot_evidence._git(work_dir, "status", "--porcelain=v1", "-z", "--untracked-files=all")
        add_bytes(head)
        add_bytes(status)
        add_bytes(snapshot_evidence._git(work_dir, "diff", "--binary", "HEAD"))

        untracked = []
        entries = iter(status.split(b"\0"))
        for entry in entries:
            if entry.startswith(b"?? "):
                untracked.append(entry[3:])
            elif b"R" in entry[:2] or b"C" in entry[:2]:
                next(entries)  # The second path is payload, even when its name starts with "?? ".

        for name in sorted(untracked):
            relative = Path(os.fsdecode(name))
            if relative.anchor or ".." in relative.parts or not relative.parts:
                return empty
            path = work_dir / relative
            if _has_link_in_ancestors(path.parent, boundary=work_dir):
                return empty
            add_bytes(name)
            if is_reparse_or_symlink(path):
                add_bytes(b"link")
                continue
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode):
                return empty
            flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
            with os.fdopen(os.open(path, flags | getattr(os, "O_NONBLOCK", 0)), "rb") as stream:
                if not os.path.samestat(info, os.fstat(stream.fileno())):
                    return empty
                add_bytes(b"file")
                digest.update(info.st_size.to_bytes(8, "big"))
                while chunk := stream.read(64 * 1024):
                    digest.update(chunk)
                if stream.tell() != info.st_size:
                    return empty
        return {"mode": ws_mode, "head": head.strip().decode("ascii"), "diff_sha256": digest.hexdigest()}
    except (OSError, ValueError, RuntimeError, StopIteration, subprocess.TimeoutExpired):
        return empty


def _write_context_summary(attempt_dir: Path, payload: Mapping[str, Any]) -> str | None:
    summary_path = attempt_dir / "context_summary.json"
    try:
        if is_reparse_or_symlink(attempt_dir) or is_reparse_or_symlink(summary_path):
            return None
        write_text_atomic(summary_path, json.dumps(dict(payload), separators=(",", ":")))
        return str(summary_path)
    except OSError:
        return None


def _check_reused_carry_patch(
    cpath: Path, *, task_id: str, worktree: Path, boundary: Path | None,
) -> tuple[list[str], str]:
    consumed = carry_patch_consumed_path(cpath)
    meta_path = carry_patch_meta_path(cpath)
    for path in (cpath, consumed, meta_path):
        prefix = "carry_patch_meta" if path == meta_path else "carry_patch"
        try:
            if _has_link_in_ancestors(path, boundary=boundary):
                return [], f"{prefix}_symlink_rejected"
        except (OSError, ValueError):
            return [], f"{prefix}_unreadable"
    try:
        try:
            cpath.lstat()
        except FileNotFoundError:
            # Legacy briefs may reference a patch that was never exported.
            consumed.lstat()
    except FileNotFoundError:
        return [], ""
    except (OSError, ValueError):
        return [], "carry_patch_unreadable"
    applied, reason = is_carry_patch_applied_to_worktree(
        cpath, task_id=task_id, worktree_path=str(worktree), boundary=boundary,
    )
    if not applied:
        return [], reason
    try:
        meta = json.loads(_read_patch_bytes_nofollow(meta_path, boundary=boundary))
    except FileNotFoundError:
        return [], "carry_patch_meta_missing"
    except OSError:
        return [], "carry_patch_meta_unreadable"
    except (ValueError, RecursionError):
        return [], "carry_patch_meta_corrupt"
    if not isinstance(meta, dict) or type(meta.get("version")) is not int or meta["version"] != 1:
        return [], "carry_patch_meta_corrupt"
    if meta.get("task_id") != str(task_id):
        return [], "carry_patch_task_mismatch"
    families = meta.get("author_families")
    if not isinstance(families, list) or not all(isinstance(family, str) for family in families):
        return [], "carry_patch_meta_corrupt"
    try:
        marker = json.loads(_read_patch_bytes_nofollow(consumed, boundary=boundary))
    except (OSError, ValueError, RecursionError):
        return [], "carry_patch_consumed_corrupt"
    if not isinstance(marker, dict):
        return [], "carry_patch_consumed_corrupt"
    if "patch_sha256" in marker and (
        not isinstance(marker["patch_sha256"], str) or meta.get("patch_sha256") != marker["patch_sha256"]
    ):
        return [], "carry_patch_hash_mismatch"
    return families, ""


def _previous_attempt_context(
    task_row: Mapping[str, Any],
) -> tuple[dict[str, Any], dict[str, Any], str, str, int]:
    try:
        result = json.loads(task_row.get("result_json") or "{}")
    except (TypeError, ValueError, RecursionError):
        result = {}
    if not isinstance(result, dict):
        result = {}
    observed = result.get("observed")
    claimed = result.get("claimed")
    if not isinstance(observed, dict):
        observed = {}
    if not isinstance(claimed, dict):
        claimed = {}
    context = observed.get("context")
    if not isinstance(context, dict):
        context = {}
    pressure = context.get("pressure_state")
    confidence = context.get("confidence")
    epoch_id = context.get("epoch_id")
    return (
        observed, claimed,
        str(pressure) if pressure in ("normal", "soft", "high", "critical") else "unknown",
        str(confidence) if confidence in ("reported_window", "per_step_total", "proxy_bytes") else "none",
        epoch_id if type(epoch_id) is int and epoch_id > 0 else 0,
    )


def _load_run_intent_context(
    run_row: Mapping[str, Any], task_row: Mapping[str, Any], run_dir: Path,
    *, resume_session_id: str | None = None,
) -> tuple[int, int, bool, bool, list[dict[str, Any]], list[dict[str, Any]]]:
    current_rev = int(run_row.get("intent_revision") or 0)
    last_rev = int(task_row.get("last_intent_revision") or 0)
    if current_rev <= 0:
        return 0, last_rev, False, False, [], []
    # Preparation records the run revision, but an external session has no delivery history.
    recorded_session_id = str(task_row.get("session_id") or "").strip()
    if resume_session_id and (not recorded_session_id or resume_session_id.strip() != recorded_session_id):
        last_rev = 0
    intent_changed = current_rev > last_rev
    entries = read_intent_log(run_dir, max_rev=current_rev)
    active, superseded = resolve_intent_state(entries)
    new_entries = [entry for entry in entries if int(entry.get("rev") or 0) > last_rev]
    substantial = (
        any(entry.get("action") in SUBSTANTIAL_INTENT_ACTIONS for entry in new_entries)
        if new_entries else intent_changed
    )
    return current_rev, last_rev, intent_changed, substantial, active, superseded


def _has_stopping_intent_since(run_dir: Path, *, after_rev: int, current_rev: int) -> bool:
    entries = read_intent_log(run_dir, after_rev=after_rev, max_rev=current_rev)
    if not entries:
        return current_rev > after_rev
    return any(entry.get("action") in STOPPING_INTENT_ACTIONS for entry in entries)


def _sanitize_prev_claimed_for_epoch_card(claimed: Mapping[str, Any]) -> dict[str, Any]:
    return {key: claimed[key] for key in ("parse_mode", "open_questions", "findings") if key in claimed}


def load_context_budget_config(paths: OhBrosPaths | None = None) -> ContextBudgetConfig:
    cfg, diagnostic = load_context_budget_config_with_diagnostics(paths)
    if diagnostic:
        logger.warning("Using default context budget: %s", diagnostic)
    return cfg


def load_perf_rollout_config(paths: OhBrosPaths | None = None) -> PerfRolloutConfig:
    cfg, diagnostic = load_perf_rollout_config_with_diagnostics(paths)
    if diagnostic:
        logger.warning("Using default perf_rollout: %s", diagnostic)
    return cfg


def _round_context(
    events: Sequence[NormalizedEvent], *, cfg: ContextBudgetConfig, brief: TaskBrief,
    adapter_kind: str, agent_transport: str, prompt_bytes: int, use_resume_delta: bool,
    workspace_reused: bool, tracker: ToolBudgetTracker, previous: ContextObservation | None,
    wrapup: bool = False, context_signal: str | None = None,
    budget_machine: ContextBudgetMachine | None = None, is_read_only: bool = True,
    epoch_id: int = 0, epoch_reason: str | None = None, prompt_mode_override: str | None = None,
    summary_ref: str | None = None, policy: EffectiveContextPolicy | None = None,
    supports_history_proxy: bool = False,
) -> ContextObservation | None:
    if policy is not None:
        cfg = policy.to_budget_config(cfg)
        if budget_machine is not None:
            budget_machine.cfg = cfg
    if cfg.mode == "off":
        return None
    peak, size, source, confidence, requests = _extract_context_peak_usage(
        events, adapter_kind=adapter_kind, agent_transport=agent_transport,
    )
    round_peak, round_confidence = peak, confidence
    size_source: Literal["reported", "configured", "unknown"] = "reported" if size is not None else "unknown"
    if previous is not None:
        if size is None and previous.epoch_id == epoch_id and previous.context_size is not None:
            size = previous.context_size
            size_source = previous.measurement.window_source if previous.measurement else "reported"
        if previous.peak_input_tokens is not None and (peak is None or previous.peak_input_tokens > peak):
            peak, source, confidence = previous.peak_input_tokens, previous.peak_source, previous.confidence
        if previous.model_requests_observed is not None:
            requests = previous.model_requests_observed + (requests or 0)

    history, output, _ = tracker.context_byte_counters()
    if wrapup:
        # The separate wrap-up fence can replay its batch. Count the delivered events just once.
        for event in events:
            if event.text and event.kind in ("message", "final", "tool_start", "tool_end"):
                length = len(event.text.encode("utf-8", errors="ignore"))
                history += length
                if event.kind == "tool_end":
                    output += length
    legacy_proxy = adapter_kind in ("codex", "cursor-agent", "kimi", "kimi-code")
    if context_signal == "cumulative_only" and confidence in HIGH_CONFIDENCE_SOURCES:
        peak, source, confidence = None, "none", "none"
        # Legacy callers invalidating a previous window expect no replacement evidence.
        if policy is None and previous is not None and previous.peak_input_tokens is not None:
            legacy_proxy = False
    if peak is None and history and (supports_history_proxy or legacy_proxy):
        source, confidence = "history_bytes", "proxy_bytes"

    measurement = None
    if policy is not None:
        if (policy.context_window_tokens is not None and confidence in ("per_step_total", "reported_window")
                and (size is None or (round_confidence == "per_step_total" and size_source != "reported"))):
            size = policy.context_window_tokens
            size_source = policy.window_source
        measurement = ContextMeasurement(
            adapter_kind=adapter_kind, resolved_model=policy.resolved_model,
            provider_channel=policy.provider_channel, effective_mode=policy.effective_mode,
            policy_sha256=policy.policy_sha256, window_source=size_source,
        )
        measurement.measurement_status = (
            "missing_peak" if peak is None else "missing_window" if size is None or size <= 0 else "valid"
        )
    resume_full = brief.session_mode == "resume" and not use_resume_delta and prompt_mode_override != "fresh_epoch"
    requires_decision = False
    if budget_machine is None:
        state, action = evaluate_context_pressure(
            cfg, peak_input_tokens=peak, context_size=size, confidence=confidence,
            visible_history_bytes=history, is_resume_delta=use_resume_delta, is_resume_full=resume_full,
        )
    else:
        # Keep the attempt peak for reporting, but let a new measured window show recovery.
        has_window = round_peak is not None and context_signal != "cumulative_only"
        decision = budget_machine.observe(
            peak_input_tokens=round_peak if has_window else peak, context_size=size,
            confidence=round_confidence if has_window else confidence, visible_history_bytes=history,
            is_read_only=is_read_only, is_resume_delta=use_resume_delta, is_resume_full=resume_full,
        )
        state, action = decision.pressure_state, decision.epoch_action
        requires_decision = decision.requires_context_decision and confidence != "proxy_bytes"
        if prompt_mode_override == "fresh_epoch" and action == "none":
            action = "fresh_epoch"
    if prompt_mode_override in ("fresh_full", "resume_delta", "resume_full_brief", "fresh_epoch", "blind_review"):
        prompt_mode = prompt_mode_override
    elif brief.role == TaskRole.VERIFY_REVIEW and brief.review_target:
        prompt_mode = "blind_review"
    elif use_resume_delta:
        prompt_mode = "resume_delta"
    else:
        prompt_mode = "resume_full_brief" if resume_full else "fresh_full"
    return ContextObservation.model_validate({
        "prompt_bytes": prompt_bytes, "prompt_mode": prompt_mode, "workspace_reused": workspace_reused,
        "peak_input_tokens": peak, "context_size": size,
        "peak_ratio": round(peak / size, 4) if peak is not None and size is not None and size > 0 else None,
        "peak_source": source, "confidence": confidence, "model_requests_observed": requests,
        "visible_history_bytes": history, "tool_output_bytes": output, "pressure_state": state, "epoch_action": action,
        "epoch_id": epoch_id, "epoch_reason": epoch_reason, "requires_context_decision": requires_decision,
        "summary_ref": summary_ref, "measurement": measurement,
    })


def _antigravity_snapshot(events: Sequence[NormalizedEvent]) -> dict[str, int | None]:
    """Only the last terminal frame can establish a session total, even on error."""
    for event in reversed(events):
        raw = event.raw or {}
        if event.kind not in ("final", "error") and "result" not in (raw.get("event"), raw.get("type")):
            continue
        payload = raw.get("result", raw.get("error"))
        if not isinstance(payload, dict):
            payload = raw
        usage = payload.get("usage", raw.get("usage"))
        usage = usage if isinstance(usage, dict) else {}
        snapshot = {}
        for token_field, key in zip(_ROUND_USAGE_FIELDS[:4], _ANTIGRAVITY_FIELDS, strict=True):
            value = getattr(event, token_field)
            snapshot[token_field] = _antigravity_token(value if value is not None else usage.get(key))
        return snapshot
    return {}


def _antigravity_step_totals(events: Sequence[NormalizedEvent]) -> dict[str, int]:
    steps: dict[str | int, tuple[int | None, ...] | None] = {}
    for position, event in enumerate(events):
        step = _antigravity_step(event.raw or {})
        if step is None:
            continue
        step_id, usage = step
        values = tuple(_antigravity_token(usage.get(key)) for key in _ANTIGRAVITY_FIELDS)
        if all(value is None for value in values):
            continue
        # String indices identify replays. Unindexed frames are independent requests.
        identity = step_id if step_id is not None else position
        if steps.setdefault(identity, values) != values:
            steps[identity] = None
    totals: dict[str, int] = {}
    for unique_values in steps.values():
        if unique_values is not None:
            for token_field, value in zip(_ROUND_USAGE_FIELDS[:4], unique_values, strict=True):
                if value is not None:
                    totals[token_field] = totals.get(token_field, 0) + value
    return totals


def _extract_round_usage(
    events: list[NormalizedEvent],
    *,
    adapter_kind: str,
    is_resume: bool = False,
    prior_session_usage: Mapping[str, int | None] | None = None,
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

    if adapter_kind == "antigravity":
        # DONE frames are local to the invocation. A result spans the entire session.
        tokens: Mapping[str, int | None] = _antigravity_step_totals(events) if is_resume else {}
        if not tokens:
            snapshot = _antigravity_snapshot(events)
            if is_resume:
                for token_field, total in snapshot.items():
                    prior = _antigravity_token(prior_session_usage.get(token_field)) if prior_session_usage else None
                    if total is None and prior is None:
                        continue
                    if total is None or prior is None or prior > total:
                        return None, None, None, None, None
                    snapshot[token_field] = total - prior
            tokens = snapshot
        return (tokens.get("input_tokens"), tokens.get("cached_input_tokens"), tokens.get("output_tokens"),
                tokens.get("reasoning_output_tokens"), None)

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


_V2_COUNTERS = ("input_tokens", "cached_input_tokens", "cache_write_tokens", "output_tokens", "reasoning_output_tokens", "cost_usd")
_V2Scope = Literal["session_cumulative", "turn_delta", "partial_steps", "unknown"]
_V2Complete = Literal["complete", "partial", "unknown"]


def _clean_uid(value: Any, fallback: str) -> str:
    return re.sub(r"\s+", "_", str(value).strip() if value is not None else "") or fallback


def _ucount(value: Any) -> int | None:
    return value if type(value) is int and 0 <= value < 2**63 else None


def _ucost(value: Any) -> float | None:
    val = float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None
    return val if val is not None and math.isfinite(val) and val >= 0 else None


def _ev_counters(ev: NormalizedEvent) -> dict[str, Any]:
    return {
        "input_tokens": _ucount(ev.input_tokens), "cached_input_tokens": _ucount(ev.cached_input_tokens),
        "cache_write_tokens": _ucount(ev.cache_write_tokens), "output_tokens": _ucount(ev.output_tokens),
        "reasoning_output_tokens": _ucount(ev.reasoning_output_tokens), "cost_usd": _ucost(ev.cost_usd),
    }


def _codex_ev_counters(ev: NormalizedEvent) -> dict[str, Any]:
    counters = _ev_counters(ev)
    raw = ev.raw or {}
    usage = raw.get("usage")
    if not isinstance(usage, dict):
        usage = {}
    for key in ("input_tokens", "cached_input_tokens", "output_tokens", "reasoning_output_tokens"):
        if counters[key] is None:
            counters[key] = _ucount(usage.get(key))
    if counters["cost_usd"] is None:
        counters["cost_usd"] = _ucost(raw.get("total_cost_usd"))
    if counters["cost_usd"] is None:
        counters["cost_usd"] = _ucost(usage.get("cost_usd"))
    return counters


def _sum_v2_frames(frames: Sequence[Mapping[str, Any]], sem: AdapterUsageSemantics | None) -> dict[str, Any]:
    req = {"input_tokens", "cached_input_tokens", "output_tokens"}
    if sem is not None and not sem.input_includes_cache_write:
        req.add("cache_write_tokens")
    if sem is not None and not sem.output_includes_reasoning:
        req.add("reasoning_output_tokens")
    return {
        k: ((sum(vals) if vals and all(v is not None for v in vals) else None) if k in req
            else (sum(p) if (p := [v for v in vals if v is not None]) else None))
        for k in _V2_COUNTERS for vals in ([f.get(k) for f in frames],)
    }


def _antigravity_step_usage_v2(events: Sequence[NormalizedEvent]) -> tuple[dict[str, Any], bool]:
    steps: dict[str | int, tuple[int | None, ...] | None] = {}
    for pos, event in enumerate(events):
        if (step := _antigravity_step(event.raw or {})) is not None:
            vals = tuple(_antigravity_token(step[1].get(k)) for k in _ANTIGRAVITY_FIELDS)
            if any(v is not None for v in vals):
                ident: str | int = step[0] if step[0] is not None else pos
                if steps.setdefault(ident, vals) != vals:
                    steps[ident] = None
    incomplete, valid = any(v is None for v in steps.values()), [v for v in steps.values() if v is not None]
    totals: dict[str, Any] = {}
    for idx, name in enumerate(_ROUND_USAGE_FIELDS[:4]):
        if present := [row[idx] for row in valid if row[idx] is not None]:
            totals[name] = sum(present)
            if name in ("input_tokens", "cached_input_tokens", "output_tokens") and len(present) != len(valid):
                incomplete = True
    return totals, incomplete


def _extract_v2_snapshot(
    events: Sequence[NormalizedEvent], *, adapter_kind: str, semantics: AdapterUsageSemantics | None,
    is_resume: bool, has_cum_wm: bool, has_step_wm: bool,
) -> tuple[dict[str, Any], _V2Scope, _V2Complete, str] | None:
    if adapter_kind == "antigravity":
        snap, (steps, step_inc) = _antigravity_snapshot(events), _antigravity_step_usage_v2(events)
        has_res = any(v is not None for v in snap.values())
        if not is_resume:
            return ((dict(snap), "session_cumulative", "complete", "usage") if has_res
                    else (steps, "partial_steps", "partial", "usage") if steps
                    else (({}, "session_cumulative", "partial", "usage") if snap else None))
        if has_res and has_cum_wm and not has_step_wm:
            return dict(snap), "session_cumulative", "complete", "usage"
        if steps:
            return steps, "turn_delta", ("partial" if step_inc else "complete"), "step_delta"
        return (dict(snap), "session_cumulative", ("partial" if has_step_wm else "complete"), "usage") if has_res else None

    if adapter_kind == "codex":
        # The newest terminal supersedes all prior snapshots, even when its counters are incomplete.
        fallback = None
        for ev in reversed(events):
            c = _codex_ev_counters(ev)
            has_pair = c["input_tokens"] is not None and c["output_tokens"] is not None
            if (ev.raw or {}).get("type") in ("turn.completed", "result", "turn_end"):
                return c, "session_cumulative", "complete" if has_pair else "partial", "usage"
            if fallback is None:
                if any(v is not None for v in c.values()):
                    fallback = c
            elif has_pair and (fallback["input_tokens"] is None or fallback["output_tokens"] is None):
                fallback = c
        return (fallback, "session_cumulative", "partial", "usage") if fallback is not None else None

    if adapter_kind == "cursor-agent":
        last, saw_term = None, False
        for ev in events:
            raw = ev.raw or {}
            if raw.get("type") != "result" and ev.kind not in ("final", "error"):
                continue
            saw_term, c = True, _ev_counters(ev)
            if any(v is not None for v in c.values()):
                last = c
        return (last, "turn_delta", "complete", "usage") if last else (({}, "turn_delta", "partial", "usage") if saw_term else None)

    if adapter_kind in ("claude-code", "deepseek-harness", "omp"):
        frames: list[dict[str, Any]] = []
        seen: dict[str, int] = {}
        last_agg: dict[str, Any] | None = None
        for ev in events:
            raw, c = ev.raw or {}, _ev_counters(ev)
            if adapter_kind == "claude-code" and not any(v is not None for v in c.values()) and isinstance(raw.get("usage"), dict):
                ti, ci, cw, to, ro = _claude_usage(raw["usage"])
                c = {"input_tokens": _ucount(ti), "cached_input_tokens": _ucount(ci), "cache_write_tokens": _ucount(cw),
                     "output_tokens": _ucount(to), "reasoning_output_tokens": _ucount(ro), "cost_usd": None}
            if not any(v is not None for v in c.values()):
                continue
            rt = str(raw.get("type") or raw.get("event") or "").lower()
            if ((rt == "result" or ev.kind in ("final", "error")) if adapter_kind == "claude-code"
                    else (adapter_kind == "deepseek-harness" and (ev.kind == "final" or rt == "final"))):
                last_agg = c
            else:
                msg = raw.get("message")
                dk = (msg.get("id") if isinstance(msg, dict) and isinstance(msg.get("id"), str) else None) if adapter_kind != "deepseek-harness" else (
                    str(sid) if isinstance(sid := raw.get("stepId", raw.get("step_id", raw.get("stepIndex", raw.get("step_index")))), (str, int)) and not isinstance(sid, bool) else None)
                if dk and dk in seen:
                    frames[seen[dk]] = c
                else:
                    if dk:
                        seen[dk] = len(frames)
                    frames.append(c)
        if adapter_kind == "deepseek-harness" and last_agg:
            return last_agg, "turn_delta", "complete", "usage"
        return (_sum_v2_frames(frames, semantics), "turn_delta", "complete", "usage") if frames else (
            (last_agg, "turn_delta", "complete", "usage") if last_agg else None)

    generic = [c for ev in events for c in (_ev_counters(ev),) if any(v is not None for v in c.values())]
    return None if not generic else (
        _sum_v2_frames(generic, semantics), "unknown" if semantics is None else "turn_delta",
        "unknown" if semantics is None else "complete", "usage")


def _execution_usage(
    events: Sequence[NormalizedEvent], *, adapter_kind: str, semantics: AdapterUsageSemantics | None,
    is_resume: bool, previous: Mapping[str, Any] | None,
) -> tuple[int | None, int]:
    """Measured U and a lower bound on N. A resumed session total is not a turn delta."""
    snapshot = _extract_v2_snapshot(
        events, adapter_kind=adapter_kind, semantics=semantics, is_resume=is_resume,
        has_cum_wm=previous is not None, has_step_wm=False,
    )
    if not snapshot or not semantics:
        return None, 0
    counters, scope, completeness, _ = snapshot

    def delta(key: str) -> int | None:
        value = _ucount(counters.get(key))
        if is_resume and scope == "session_cumulative":
            before = _ucount(previous.get(key)) if previous else None
            return value - before if value is not None and before is not None and value >= before else None
        return value

    inputs = delta("input_tokens")
    cached = delta("cached_input_tokens") if semantics.input_includes_cache_read else 0
    writes = 0 if semantics.input_includes_cache_write else delta("cache_write_tokens")
    uncached = None
    if inputs is not None and cached is not None and writes is not None and inputs >= cached:
        uncached = inputs - cached + writes
    output = delta("output_tokens") or 0
    if not semantics.output_includes_reasoning:
        output += delta("reasoning_output_tokens") or 0
    return uncached if completeness == "complete" else None, (uncached or 0) + output


def record_round_usage_v2(
    ledger: Ledger, events: Sequence[NormalizedEvent], *, adapter_kind: str, run_id: str,
    task_id: str | None = None, attempt: int | None = None, lifecycle_id: str | None = None,
    phase_id: str | None = None, session_id: str | None = None, is_resume: bool = False,
    counter_epoch: int = 0, round_label: str = "main", event_id: str | None = None,
    adapter: Any = None, semantics: AdapterUsageSemantics | None = None,
    source: Literal["host", "worker", "unknown"] = "worker",
) -> list[UsageEvent]:
    """Normalize raw round events and persist v2 snapshots with cross-attempt watermarks."""
    sem = semantics or (adapter_usage_semantics(adapter) if adapter is not None else None)
    if sem is None and adapter is None:
        with suppress(KeyError):
            sem = adapter_usage_semantics(get_adapter(adapter_kind))
    c_run, c_adapter = _clean_uid(run_id, "unknown"), _clean_uid(adapter_kind, "unknown")
    ev_sid = next((e.session_id for e in events if isinstance(e.session_id, str) and e.session_id.strip()), None)
    att = attempt if attempt is not None else 0
    c_sid = _clean_uid(session_id or ev_sid, f"{c_run}:{task_id or 'task'}:a{att}:e{counter_epoch}")
    cum_wm = ledger.get_usage_watermark(source, c_adapter, c_sid, counter_epoch, "usage")
    step_wm = ledger.get_usage_watermark(source, c_adapter, c_sid, counter_epoch, "step_delta") if adapter_kind == "antigravity" else None
    extracted = _extract_v2_snapshot(
        events, adapter_kind=adapter_kind, semantics=sem, is_resume=is_resume,
        has_cum_wm=cum_wm is not None, has_step_wm=step_wm is not None,
    )
    if extracted is None:
        return []
    counters, scope, comp, stream = extracted
    mark = step_wm if stream == "step_delta" else cum_wm
    seq = None if scope == "partial_steps" else ((int(mark["sequence"]) + 1) if mark is not None else 1)
    eid = _clean_uid(event_id, f"{c_run}:{task_id or 'task'}:a{att}:e{counter_epoch}:{_clean_uid(round_label, 'main')}:{scope}")
    usage_ev = UsageEvent(
        lifecycle_id=_clean_uid(lifecycle_id, c_run), phase_id=_clean_uid(phase_id, "execute"),
        run_id=c_run, task_id=task_id, attempt=attempt, source=source, adapter=c_adapter,
        session_key=c_sid, counter_epoch=counter_epoch, counter_stream=stream, sequence=seq,
        event_id=eid, counter_scope=scope, completeness=comp,
        new_session=(scope == "session_cumulative" and not is_resume), semantics=sem,
        **{k: counters.get(k) for k in _V2_COUNTERS},
    )
    ledger.record_usage_event_with_watermark(usage_ev)
    return [usage_ev]


def record_acp_round_usage_v2(
    ledger: Ledger,
    *,
    input_tokens: int | None,
    cached_input_tokens: int | None,
    output_tokens: int | None,
    reasoning_output_tokens: int | None = None,
    cost_usd: float | None = None,
    adapter_kind: str,
    run_id: str,
    task_id: str | None = None,
    attempt: int | None = None,
    lifecycle_id: str | None = None,
    phase_id: str | None = None,
    session_id: str | None = None,
    is_resume: bool = False,
    counter_epoch: int = 0,
    round_label: str = "acp_main",
    adapter: Any = None,
) -> list[UsageEvent]:
    """Record ACP main-turn or ACP wrap-up `UsageEvent` (R2-06 / S2-04).

    When the ACP provider omits `cached_input_tokens`, persists a schema-valid
    `completeness="partial"` event with `isolation_reason="acp_cached_tokens_missing"`
    and `sequence=None` (never illegal `"incomplete"` and never advancing watermarks).
    """
    if input_tokens is None and output_tokens is None:
        return []
    sem = adapter_usage_semantics(adapter) if adapter is not None else None
    if sem is None and adapter is None:
        with suppress(KeyError):
            sem = adapter_usage_semantics(get_adapter(adapter_kind))
    if sem is None:
        sem = AdapterUsageSemantics(
            input_includes_cache_read=True,
            input_includes_cache_write=True,
            output_includes_reasoning=True,
        )
    c_run, c_adapter = _clean_uid(run_id, "unknown"), _clean_uid(adapter_kind, "unknown")
    att = attempt if attempt is not None else 0
    c_sid = _clean_uid(session_id, f"{c_run}:{task_id or 'task'}:a{att}:e{counter_epoch}")
    has_cache = cached_input_tokens is not None
    comp: Literal["complete", "partial", "unknown"] = (
        "complete" if (input_tokens is not None and output_tokens is not None and has_cache) else "partial"
    )
    cum_wm = ledger.get_usage_watermark("worker", c_adapter, c_sid, counter_epoch, "acp_usage")
    seq = None if comp != "complete" else (
        (int(cum_wm["sequence"]) + 1) if cum_wm is not None else 1
    )
    scope: Literal["turn_delta", "partial_steps"] = "turn_delta" if comp == "complete" else "partial_steps"
    eid = _clean_uid(None, f"{c_run}:{task_id or 'task'}:a{att}:e{counter_epoch}:{_clean_uid(round_label, 'acp')}:{scope}")
    usage_ev = UsageEvent(
        lifecycle_id=_clean_uid(lifecycle_id, c_run),
        phase_id=_clean_uid(phase_id, "execute"),
        run_id=c_run,
        task_id=task_id,
        attempt=attempt,
        source="worker",
        adapter=c_adapter,
        session_key=c_sid,
        counter_epoch=counter_epoch,
        counter_stream="acp_usage",
        sequence=seq,
        event_id=eid,
        counter_scope=scope,
        completeness=comp,
        new_session=(not is_resume and cum_wm is None),
        semantics=sem,
        input_tokens=input_tokens,
        cached_input_tokens=cached_input_tokens,
        output_tokens=output_tokens,
        reasoning_output_tokens=reasoning_output_tokens,
        cost_usd=cost_usd,
    )
    ledger.record_usage_event_with_watermark(usage_ev)
    return [usage_ev]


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


def _resolve_resume_feedback(
    *, feedback: str, brief: TaskBrief, ledger: Ledger, run_id: str, task_id: str, revision: int | None = None,
) -> str:
    if revision is None:
        if feedback.strip():
            return feedback.strip()
        instructions = "\n\n" + brief.extra_instructions.lstrip()
        block = instructions.rpartition("\n\n[Feedback]\n")[2].strip()
        if block:
            return block
        try:
            decisions = ledger.list_decisions(run_id, task_id=task_id, limit=50)
        except Exception:
            return ""
        for row in decisions:
            candidate = str(row.get("feedback") or "").strip()
            if str(row.get("decision") or "").strip().lower() == "continue" and candidate:
                return candidate
        return ""
    decision = ledger.get_continue_decision_feedback(run_id, task_id, revision)
    if decision is not None:
        if feedback and feedback != decision:
            raise ConflictError(f"Explicit feedback differs from continue decision at revision {revision}")
        return decision
    if feedback:
        return feedback
    if brief.extra_instructions:
        return "[Legacy task instructions, verbatim]\n" + brief.extra_instructions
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
    lines = [
        f"## Resume Delta (`task={task_id}`, `attempt={attempt}`)",
        "",
        f"- **Task**: {brief.goal}",
        f"- **Task ID**: `{task_id}`",
        f"- **Access**: `{str(getattr(brief.access, 'value', brief.access))}`",
        f"- **Write scope**: {scope}",
    ]
    if budget_guidance.strip():
        lines.append(f"- **Budget**: {budget_guidance.strip()}")
    # No truncation here: the caller falls back to the full renderer when the delta exceeds 4096 bytes,
    # and feedback is kept verbatim (leading/trailing whitespace included).
    lines += [
        "",
        "The full brief/pack is already in the resumed session transcript; do not re-read or restate it.",
        "",
        "## Latest Orchestrator Feedback",
        feedback or "(No new feedback; continue the remaining work from the prior turn.)",
        "",
        "Continue from the existing session state. Do not repeat completed investigation, and report only the new work.",
    ]
    return "\n".join(lines)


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
                from oh_bros.workspace.snapshot_evidence import _integration_state_id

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
    group_name = parse_competing_group_target(target)
    if group_name is not None:
        return resolve_bound_arena_pack(
            refs, run_id=run_id, run_dir=run_dir, brief=brief, ledger=ledger, paths=paths,
            is_link=is_reparse_or_symlink,
        )
    try:
        get_run = getattr(ledger, "get_run", None)
        run_row = get_run(run_id) if callable(get_run) else None
        intent_revision, effective_hash = _run_intent_binding(run_row if isinstance(run_row, Mapping) else None)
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
        pack_digest = str(meta.get("contract_spec_digest") or "").strip()
        if pack_digest or intent_revision > 0 or effective_hash:
            expected_digest = _contract_spec_digest(
                expected_spec or pack_spec, live_contract_sha256 or pack_contract_sha256,
                live_policy_digest if live_policy_digest is not None else str(meta.get("review_policy_digest") or ""),
                intent_revision=intent_revision, effective_objective_sha256=effective_hash,
            )
            if pack_digest != expected_digest:
                continue
        if (target in ("integration", "workspace_diff") and not ref.name.startswith("blind-delta-")
                and meta.get("spec_truncated") not in ("true", "false")):
            list_tasks = getattr(ledger, "list_tasks", None)
            tasks = list_tasks(run_id) if callable(list_tasks) else []
            if legacy_ac_missing(meta, tasks, target):
                continue
        if meta.get("spec_truncated") == "true" and verified_ac_body(ref, meta, run_id=run_id) is None:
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
    seen_tool_start_ids: set[str] = set()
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
            call_id = str(ev.call_id).strip() if ev.call_id else ""
            if call_id:
                if call_id in seen_tool_start_ids:
                    continue
                seen_tool_start_ids.add(call_id)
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
                    + (
                        f" reason={tool_budget.wrapup_failure_reason}"
                        if tool_budget.wrapup_failure_reason
                        else ""
                    )
                ),
            ]
        )
    report = "\n".join(lines).strip() + "\n"
    return _truncate_utf8_bytes(report, max_bytes)


def _wrapup_failure_reason(
    *,
    completed: bool,
    lease_lost: bool,
    deadline_exhausted: bool,
    lease_unavailable: bool,
    build_error: bool,
    run_error: bool,
    wrapup_tool_violation: bool,
    timed_out: bool,
    exit_code: int | None,
    valid_report: bool,
) -> str | None:
    """Structured wrap-up failure taxonomy; ``None`` means the wrap-up completed."""
    if completed:
        return None
    if lease_lost:
        return "lease_lost"
    if deadline_exhausted:
        return "deadline_exhausted"
    if lease_unavailable:
        return "lease_unavailable"
    if build_error:
        return "build_error"
    if run_error or exit_code is None:
        return "run_error"
    if wrapup_tool_violation:
        return "wrapup_tool_violation"
    if timed_out:
        return "timeout"
    if exit_code != 0:
        return f"exit_code:{exit_code}"
    if not valid_report:
        return "invalid_report"
    return "invalid_report"


def _live_review_authors(ledger: Ledger, run_id: str, target: str, paths: OhBrosPaths) -> frozenset[str]:
    return collect_target_author_families(
        ledger.list_tasks(run_id), target=target,
        merged_log_ids=(r["task_id"] for r in ledger.list_integrations(run_id) if r["status"] == "merged"),
        host_native_family=resolve_host_native_family(paths)[0] if target == "workspace_diff" else None,
    )


def _kimi_acp_eligible(adapter_kind: str, selected_binary: str | None, acp_disabled: bool) -> bool:
    return adapter_kind == "kimi-code" and bool(selected_binary) and not acp_disabled


def _arena_chunks_supported(adapter: Any, adapter_kind: str, *, kimi_acp_eligible: bool) -> bool:
    return not isinstance(adapter, GenericCLIAdapter) and (
        adapter_kind in {"claude-code", "codex", "cursor-agent", "omp", "deepseek-harness", "antigravity"}
        or kimi_acp_eligible
    )


def _arena_cli_transport_ok(
    transport: str, prompt: str, spec: InvocationSpec, attempt_dir: Path,
    receipt: StdinWriteReceipt | None, events: Sequence[NormalizedEvent],
) -> bool:
    expected = prompt.encode()
    if transport == "kimi-cli":
        argv = spec.argv
        if not isinstance(argv, list) or argv.count("-p") != 1:
            return False
        arg = argv[argv.index("-p") + 1:argv.index("-p") + 2]
        if len(prompt) <= 12_000:
            return arg == [prompt]
        path = (attempt_dir / "prompt_in" / "task_prompt.md").absolute()
        location = path.as_posix()
        if len(location) > 400:
            location = "prompt_in/task_prompt.md in the directory provided by --add-dir"
        if (arg != [f"Use Read to read {location} and follow the task instructions there."]
                or argv.count("--add-dir") != 1 or argv[argv.index("--add-dir") + 1:][:1] != [str(path.parent)]):
            return False
        try:
            return (_arena_file(attempt_dir.absolute(), path, len(expected)) == expected
                    and kimi_prompt_read(events, path, expected))
        except (ValueError, OSError):
            return False
    if transport == "antigravity":
        packet = {"event": "user", "message": {"content": prompt}}
        expected = (json.dumps(packet, ensure_ascii=False, separators=(",", ":")) + "\n").encode()
    return (spec.stdin_bytes == expected and isinstance(receipt, StdinWriteReceipt)
            and receipt.completed and receipt.flush_ok and receipt.close_ok and not receipt.error_kind
            and receipt.expected_bytes == receipt.written_bytes == len(expected)
            and receipt.payload_sha256 == hashlib.sha256(expected).hexdigest())


def _arena_inline_complete(content: str, catalog: Sequence[Mapping[str, Any]]) -> bool:
    # Walk backwards from the sealed report boundary. Candidate text may itself contain headings.
    data = content.encode()
    end = len(data)
    for item in reversed(catalog):
        header = f"\n\n## {item['label']}\n".encode()
        start = end - 1 - item["full_bytes"]
        if (item["truncated"] or start < len(header) or data[end-1:end] != b"\n"
                or data[start-len(header):start] != header
                or hashlib.sha256(data[start:end-1]).hexdigest() != item["full_sha256"]):
            return False
        end = start - len(header) + 1
    return bool(catalog)


def _arena_view_matches(plan: ArenaDeliveryPlan, run_dir: Path, view: Path) -> bool:
    try:
        record = verify_arena_view(run_dir=run_dir, task_id=plan.task_id, attempt=plan.attempt, view=view)
        return (record["view_id"] == plan.view_id and record["delivery_id"] == plan.delivery_id
                and record["pack_sha256"] == plan.pack_sha256)
    except (WorkspaceSnapshotError, OSError, ValueError):
        return False


def _stamp_arena_review(
    brief: TaskBrief, raw_report: str, review_meta: Mapping[str, str], observed: ObservedReport,
    delivery: ArenaDeliveryEvaluation | None = None,
) -> None:
    labels = [row["label"] for row in json.loads(review_meta.get("arena_candidates", "[]"))]
    truncated = pack_arena_truncated(review_meta)
    # Native submit retains the legacy full-pack gate. It cannot issue chunk receipts.
    native_inline = (delivery is None and observed.agent_id.startswith("native:") and not truncated
                     and bool(labels and review_meta.get("arena_binding_sha256")))
    verified = native_inline or bool(delivery and delivery.coverage_ok)
    replay = partial(
        replay_arena_evidence,
        raw_report=raw_report,
        rubric_ids=[ac.id.strip() for ac in brief.acceptance_criteria],
        rubric_lines=[line.strip() for line in brief.background.splitlines() if line.strip()],
        pack_present=bool(review_meta), pack_truncated=truncated, delivery_verified=verified,
    )
    receipt = replay(expected_labels=labels)
    # A two-way comparison can name just the preferred candidate per criterion.
    # Only allow the implicit counterpart when both full reports were delivered.
    if (delivery is not None and delivery.delivery_mode == "full_inline" and delivery.coverage_ok
            and brief.acceptance_criteria and len(labels) == 2 and len(receipt.missing_labels) == 1
            and receipt.reasons == ["arena_candidates_missing"]):
        receipt = replay(expected_labels=())
    observed.review_verdict = receipt.verdict if verified or receipt.verdict == "fail" else "unverified"
    observed.review_coverage_ok = verified and receipt.coverage_ok
    observed.arena_coverage_version = 2
    observed.arena_binding_sha256 = review_meta.get("arena_binding_sha256", "")
    observed.arena_delivery_digest = delivery.delivery_digest if delivery else ""
    observed.arena_delivery_mode = delivery.delivery_mode if delivery else ("full_inline" if native_inline else "unavailable")
    observed.arena_candidates_total = len(labels)
    observed.arena_candidates_covered = delivery.candidates_covered if delivery else (len(labels) if native_inline else 0)
    missing = delivery.missing_labels if delivery else ([] if native_inline else labels)
    observed.arena_missing_labels = list(dict.fromkeys([*missing, *receipt.missing_labels]))
    observed.arena_raw_verdict = receipt.raw_verdict
    observed.arena_rubric_complete = receipt.rubric_complete
    observed.arena_rubric_missing = receipt.missing_ids
    reasons = delivery.reasons if delivery else ([] if native_inline else ["arena_delivery_unavailable"])
    observed.arena_coverage_reasons = list(dict.fromkeys([*receipt.reasons, *reasons]))


def _stamp_review_independence(
    ledger: Ledger, task_row: dict[str, Any], brief: TaskBrief, observed: ObservedReport, paths: OhBrosPaths,
    *, agent_family: str | None = None,
) -> None:
    if brief.role != TaskRole.VERIFY_REVIEW:
        return
    target = brief.review_target
    live = _live_review_authors(ledger, task_row["run_id"], target, paths) if target else frozenset()
    authors = live.union(brief.exclude_families)
    verdict = evaluate_reviewer_independence(
        task_family=task_row.get("family"), observed_family=observed.family,
        agent_family=agent_family,
        author_families=authors, observed_independence=observed.review_independence,
        reviewer_families=observed.author_families if authors or target else None,
        require_non_empty_authors=bool(target),
    )
    observed.review_independence = "independent" if verdict.independent else "degraded"


def _finish(
    ledger: Ledger, *, task_row: dict[str, Any], attempt: int, state: TaskState, obs: ObservedReport,
    slot_id: str, claimed: ClaimedReport | None = None, tracker: LiveActivityTracker | None = None,
    cache_hits: dict[str, bool] | None = None,
    synced_intent_revision: int | None = None, expected_intent_revision: int | None = None,
    before_commit: Callable[[], None] | None = None,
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
        synced_intent_revision=synced_intent_revision,
        expected_intent_revision=expected_intent_revision,
    )
    if before_commit:
        before_commit()
    if not ledger.commit_attempt_result(result=res, slot_id=slot_id, **commit_extra):
        # The ledger can retain late usage even when a decision has superseded this result.
        raise ConflictError(f"Task '{res.task_id}' attempt {attempt} is no longer current. Result rejected.")
    if "synced_intent_revision" not in commit_extra and synced_intent_revision is not None:
        mark_synced = getattr(ledger, "mark_task_intent_synced", None)
        if callable(mark_synced):
            mark_synced(res.task_id, intent_revision=synced_intent_revision)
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
        tracker.finish(state=res.state.value, summary=res.claimed.summary or res.observed.failure_detail,
                       files=obs.diff_files + obs.untracked_files)
    return res


# ── Main entry point ──────────────────────────────────────────────────────────


def _refresh_run_mission(
    ledger: Ledger, paths: OhBrosPaths, run_dir: Path, run: dict[str, Any],
    project_root: Path, contract: ProjectContract,
) -> None:
    tasks = ledger.list_tasks(run["run_id"])
    breakers = [b.model_dump() for b in ledger.list_breakers()]
    policy, _, _ = load_routing_policy_safe(paths)
    root = project_root if project_root.is_dir() else None
    disabled_agents = _load_disabled_agents(paths)
    get_run = getattr(ledger, "get_run", None)
    fresh_run = get_run(run["run_id"]) if callable(get_run) else None
    if isinstance(fresh_run, dict):
        run = fresh_run
    if ports.refresh_mission_view is not None:
        ports.refresh_mission_view(
            run_dir, run=run, tasks=tasks, breakers=breakers, ledger=ledger,
            project_root=root, contract=contract, min_lane=policy.min_lane,
            **_supported_kwargs(ports.refresh_mission_view, disabled_agents=disabled_agents),
        )
        return
    snapshot = dict(
        run_dir=str(run_dir), run=run, tasks=tasks, breakers=breakers, db_path=str(ledger.db_path),
        project_root=str(root) if root else None, contract=contract.model_dump(mode="json"),
        min_lane=policy.min_lane, disabled_agents=disabled_agents,
    )
    subprocess.run(
        [sys.executable, "-m", "oh_bros.storage.mission_view"],
        input=json.dumps(snapshot).encode("utf-8"), check=True,
    )


def _refresh_early_exit(
    ledger: Ledger, paths: OhBrosPaths, run: dict[str, Any], project_root: Path,
    contract: ProjectContract | None = None,
) -> None:
    try:
        if ports.refresh_mission_view is None:
            db_path = getattr(ledger, "db_path", None)
            if not isinstance(db_path, (str, Path)) or not Path(db_path).is_file():
                return
        _refresh_run_mission(
            ledger, paths, paths.runs_dir / run["run_id"], run, project_root,
            contract or load_project_contract(project_root),
        )
    except Exception:
        logger.warning("Could not refresh mission after early exit for %s", run["run_id"], exc_info=True)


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
    with host_config_lock(paths.config_dir):
        cfg = load_concurrency_config(paths)
    bucket_key = resolve_bucket_key(task_row, agent, agent_id)
    chan_limit = effective_channel_limit(cfg, bucket_key, agent.max_concurrency if agent else None)
    max_writers = load_project_contract(project_root).verification.max_parallel_writers
    use_decoupled_leases = hasattr(ledger, "try_claim_attempt_fence") and hasattr(ledger, "try_acquire_channel_lease")
    queue_start = time.monotonic()
    run_id = str(task_row["run_id"])
    prepare_id = _latest_closed_span(ledger, run_id, ("mcp_prepare",), task_id=task_id, before_s=queue_start)
    retry_id = _latest_closed_span(
        ledger, run_id, ("verify", "agent_wrapup", "agent_exec", "hydrate", "worktree", "queue_wait"),
        task_id=task_id, attempt=initial_attempt, before_s=queue_start,
    ) if initial_attempt > 0 else None
    queue_span = _span_start(
        ledger, run_id, "queue_wait", queue_start, task_id=task_id, attempt=initial_attempt + 1,
        waits_on=[key for key in (prepare_id, retry_id) if key is not None],
    )
    claim: tuple[int, str] | None = None
    waited_s = 0.0
    queue_outcome = "incomplete"
    try:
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
        queue_outcome = "ok" if claim is not None else "timeout"
    finally:
        if claim is None:
            _span_finish(ledger, queue_span, time.monotonic(), outcome=queue_outcome)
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
        _stamp_review_independence(
            ledger, task_row, brief, obs, paths, agent_family=agent.family if agent is not None else None,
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
        if ledger.commit_queue_timeout(res, queue_waited_s=waited_s):
            _refresh_early_exit(ledger, paths, run_row, project_root)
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
            # A failed cleanup must not replace the worker's exception or host interrupt.
            unwinding = sys.exception() is not None
            try:
                ledger.release_lease(prev)
            except sqlite3.Error:
                if not unwinding:
                    raise

    hb_thread = None
    start_ts = time.monotonic()
    attempt_cleanup = ExitStack()
    crash_context = {"sandbox_mode_used": SANDBOX_NATIVE, "cwd": str(project_root)}
    phase_state: dict[str, Any] = {"queue_span_id": queue_span}
    try:
        _span_finish(ledger, queue_span, start_ts, outcome=queue_outcome)
        stop_hb, hb_thread, lease_lost = _start_heartbeat(ledger, slot_id, extra_slot_getter=_get_channel_slot)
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
            _stamp_review_independence(
                ledger, task_row, brief, obs, paths, agent_family=agent.family if agent is not None else None,
            )
            result = _finish(
                ledger,
                task_row=task_row,
                attempt=attempt,
                state=TaskState.INTERRUPTED,
                obs=obs,
                slot_id=slot_id,
            )
            _refresh_early_exit(ledger, paths, run_row, project_root)
            return result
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
    except (Exception, KeyboardInterrupt, SystemExit) as exc:
        interrupted = isinstance(exc, (KeyboardInterrupt, SystemExit))
        _close_open_spans(ledger, phase_state, outcome="incomplete")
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
                    replay_s=float(phase_state.get("replay_s", 0.0)),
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
                    failure_kind=FailureKind.CANCELLED if interrupted else FailureKind.CRASH,
                    **crash_context,
                    failure_detail=f"Runner {'interrupted' if interrupted else 'crashed'}: {type(exc).__name__}: {exc}"[:600],
                    phase_timings=crash_timings,
                )
                _stamp_review_independence(
                    ledger, task_row, brief, obs, paths, agent_family=agent.family if agent is not None else None,
                )
                _finish(
                    ledger, task_row=task_row, attempt=attempt, state=TaskState.INTERRUPTED, obs=obs, slot_id=slot_id
                )
                _refresh_early_exit(ledger, paths, run_row, project_root)
        except Exception:  # surfacing the original error matters more
            pass
        raise
    finally:
        try:
            attempt_cleanup.close()
        finally:
            # Only a committed result or a decision releases the fence. If SQLite was
            # unavailable during repair, the expired fence lets recovery retire the attempt.
            if hb_thread is not None:
                stop_hb.set()
                hb_thread.join(timeout=2.0)
            _release_channel_slot()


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
    run_id = str(task_row["run_id"])

    def persist_attempt_risk(events: Sequence[RatchetEvent]) -> None:
        for event in events:
            ledger.append_risk_ratchet(run_id, task_id, event.trigger_id, event.old_risk, event.new_risk,
                                       event.evidence_ref, event.detail, attempt=attempt)

    def phase_span(phase: str, started: float, previous: str | None, phases: Sequence[str]) -> str | None:
        predecessor = previous or _latest_closed_span(
            ledger, run_id, phases, task_id=task_id, attempt=attempt, before_s=started,
        )
        span = _span_start(ledger, run_id, phase, started, task_id=task_id, attempt=attempt,
                           waits_on=[predecessor] if predecessor else [])
        _track_span(phase_state, span)
        return span

    project_root = Path(run_row["project_root"])
    run_dir = paths.runs_dir / task_row["run_id"]
    attempt_dir = run_dir / "tasks" / task_id / f"a{attempt}"
    prompt_file = attempt_dir / "prompt.md"
    ws: PreparedWorkspace | None = None
    selfcheck_lock = threading.Lock()
    selfcheck_thread: threading.Thread | None = None
    before_commit: Callable[[], None] | None = None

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

    tracker = _RunnerActivityTracker(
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
            replay_s=float(phase_state.get("replay_s", 0.0)),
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
        defer_refresh: bool = False,
        synced_intent_revision: int | None = None,
        expected_intent_revision: int | None = None,
    ) -> TaskExecutionResult:
        if _selfcheck_is_alive():
            _clear_active_selfcheck_worktree_path()
        if not obs.phase_timings:
            obs = obs.model_copy(update={"phase_timings": _current_phase_timings()})
        _close_open_spans(
            ledger, phase_state, outcome="incomplete" if state == TaskState.INTERRUPTED else "error",
        )
        _stamp_review_independence(
            ledger, task_row, brief, obs, paths, agent_family=agent.family if agent is not None else None,
        )
        result = _finish(
            ledger,
            task_row=task_row,
            attempt=attempt,
            state=state,
            obs=obs,
            slot_id=slot_id,
            claimed=claimed,
            tracker=tracker,
            cache_hits=cache_hits,
            synced_intent_revision=synced_intent_revision,
            expected_intent_revision=expected_intent_revision,
            before_commit=before_commit,
        )
        if not defer_refresh and state in (TaskState.INTERRUPTED, TaskState.NEEDS_DECISION, TaskState.FAILED):
            _refresh_early_exit(ledger, paths, run_row, project_root, contract)
        return result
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

    # Discovery may have refreshed the agent record since prepare. Pin the adapter
    # used below to the live configuration we actually verified.
    adapter_key = agent.adapter if agent else None
    if brief.access == AccessMode.READ_ONLY and is_offline_network_policy(brief):
        live_adapter = agent_id if agent_id in _BUILTIN_ADAPTERS else (_custom_config(agent_id, paths) or {}).get("adapter")
        if (
            not isinstance(live_adapter, str)
            or (brief.prepared_adapter is not None and live_adapter != brief.prepared_adapter)
            or not agent_adapter_supports_read_only_offline(agent_id, live_adapter)
        ):
            obs = _observed(
                agent_id=agent_id, family=str(task_row["family"]), cwd=str(project_root), exit_code=-1,
                duration_s=round(time.monotonic() - start_ts, 2), failure_kind=FailureKind.PERMISSION_BLOCKED,
                failure_detail=f"Offline read-only adapter for '{agent_id}' changed, was removed or lacks offline enforcement.",
                **common_obs,
            )
            return finish_attempt(state=TaskState.FAILED, obs=obs)
        adapter_key = live_adapter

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
    base_ctx_cfg = load_context_budget_config(paths)
    perf_rollout = load_perf_rollout_config(paths)
    prev_observed, prev_claimed, prev_pressure_state, prev_confidence, prev_epoch_id = _previous_attempt_context(task_row)
    (
        current_intent_rev, last_intent_rev, intent_changed, intent_substantial,
        active_amendments, superseded_amendments,
    ) = _load_run_intent_context(
        run_row, task_row, run_dir,
        resume_session_id=brief.resume_session_id if brief.session_mode == "resume" else None,
    )
    reuse_dir = (
        Path(task_row["worktree_path"])
        if (not is_read_only and brief.session_mode == "resume" and task_row.get("worktree_path"))
        else None
    )
    if (
        reuse_dir is not None and prev_observed.get("cwd") == str(reuse_dir)
        and str(prev_observed.get("failure_detail", "")).startswith(_HOST_TAMPERING_DETAIL)
    ):
        obs = _observed(
            agent_id=agent.agent_id, family=agent.family, cwd=str(reuse_dir), exit_code=-1,
            duration_s=round(time.monotonic() - start_ts, 2),
            failure_kind=FailureKind.PERMISSION_BLOCKED, failure_detail=prev_observed["failure_detail"],
            **common_obs,
        )
        return finish_attempt(state=TaskState.FAILED, obs=obs)
    adapter = get_adapter(agent.agent_id, paths=paths, **_supported_kwargs(get_adapter, adapter_kind=adapter_key))
    adapter_kind = (
        "generic_cli"
        if isinstance(adapter, GenericCLIAdapter)
        else (str(getattr(adapter, "agent_id", "") or "").strip() or str(agent.adapter or agent.agent_id))
    )
    requested_model = task_row.get("model") or brief.model
    resolved_model = requested_model or agent.default_model
    try:
        if adapter_kind == "antigravity":
            resolved_model = resolve_gemini_model(requested_model, agent.default_model)
        elif adapter_kind == "cursor-agent":
            resolved_model = resolve_grok_model(requested_model, agent.default_model)
        elif requested_model == "default":
            resolved_model = agent.default_model
    except (AntigravityModelPolicyError, CursorModelPolicyError):
        # Leave model rejection to build_invocation and its normal failure reporting.
        resolved_model = None
    effective_policy = resolve_effective_context_policy(
        base_ctx_cfg, agent_id=agent.agent_id, adapter_kind=adapter_kind,
        resolved_model=resolved_model, provider_channel=bucket_key, access=brief.access.value,
    )
    ctx_cfg = effective_policy.to_budget_config(base_ctx_cfg)
    resume_sid = (
        brief.resume_session_id or task_row.get("session_id")
        if brief.session_mode == "resume"
        else None
    )
    supports_resume = _adapter_supports_resume(adapter, agent, resume_sid)
    continuation_plan = decide_continuation(
        ctx_cfg, session_mode=brief.session_mode, is_read_only=is_read_only,
        is_blind_review=brief.role == TaskRole.VERIFY_REVIEW, adapter_supports_resume=supports_resume,
        resume_sid=resume_sid, delta_fits=True, previous_pressure_state=prev_pressure_state,
        previous_confidence=prev_confidence, previous_epoch_id=prev_epoch_id,
        intent_changed=intent_changed, intent_substantial=intent_substantial,
        # Verify registered paths before reuse, including dangling links and stale leases.
        worktree_exists=reuse_dir is not None,
        allow_write_fresh_reuse=ctx_cfg.worker.allow_write_fresh_reuse,
    )
    pressure_wants_write_fresh = bool(
        ctx_cfg.mode == "enforce" and prev_pressure_state in ("high", "critical")
        and prev_confidence in HIGH_CONFIDENCE_SOURCES and not fresh_epoch_exhausted(prev_epoch_id, ctx_cfg)
    )
    intent_wants_write_fresh = bool(intent_changed and intent_substantial)
    write_fresh_reuse_requested = bool(
        not is_read_only and brief.session_mode == "resume" and ctx_cfg.worker.allow_write_fresh_reuse
        and (intent_wants_write_fresh or pressure_wants_write_fresh)
    )

    # Decide before discarding a busy SelfCheck workspace or hydrating a retained slot.
    fresh_write_reuse = (
        continuation_plan.session_action == "fresh" and continuation_plan.workspace_action == "reuse_verified"
        and not is_read_only and reuse_dir is not None
    )
    requires_write_takeover = write_fresh_reuse_requested or fresh_write_reuse

    def block_write_takeover(reason: str) -> TaskExecutionResult:
        return finish_attempt(state=TaskState.INTERRUPTED, obs=_observed(
            agent_id=agent_id, family=str(task_row["family"]), cwd=str(project_root), exit_code=-1,
            duration_s=round(time.monotonic() - start_ts, 2), failure_kind=FailureKind.CANCELLED,
            failure_detail=f"Write-task fresh-epoch reuse blocked ({reason}). Reroute with clean_base or carry_diff.",
            context=ContextObservation(
                epoch_id=prev_epoch_id, epoch_reason=f"write_fresh_reuse_blocked:{reason}",
                requires_context_decision=True,
            ),
            **common_obs,
        ))

    if reuse_dir is not None:
        # Only write resumes have a reuse_dir. Preserve it until the operator chooses a handoff.
        if intent_changed and intent_substantial and not ctx_cfg.worker.allow_write_fresh_reuse:
            obs = _observed(
                agent_id=agent.agent_id, family=agent.family, cwd=str(reuse_dir), exit_code=-1,
                duration_s=round(time.monotonic() - start_ts, 2), failure_kind=FailureKind.CANCELLED,
                failure_detail=(
                    f"Run intent_revision advanced ({last_intent_rev} -> {current_intent_rev}) while a write "
                    "worktree exists and allow_write_fresh_reuse is disabled. Reroute with clean_base or "
                    "carry_diff, or enable allow_write_fresh_reuse."
                ),
                context=ContextObservation(
                    epoch_id=prev_epoch_id, epoch_reason="intent_revision_changed_write_worktree",
                    requires_context_decision=True,
                ),
                **common_obs,
            )
            return finish_attempt(state=TaskState.INTERRUPTED, obs=obs)
    if requires_write_takeover:
        try:
            verified, rejection = _verify_write_fresh_reuse_takeover(
                task_row.get("worktree_path"), is_read_only=is_read_only, prev_observed=prev_observed,
                paths=paths, task_row=task_row,
            )
        except OSError:
            return block_write_takeover("workspace_observation_failed")
        if not verified:
            return block_write_takeover(rejection)
    elif reuse_dir is not None and (not reuse_dir.exists() or _is_selfcheck_worktree_active(reuse_dir, paths=paths)):
        # A new workspace must still go through carry verification even if a stale path was recorded.
        reuse_dir = None
    arena_only = is_arena_review(brief)
    refs = [Path(ref) for ref in brief.upstream_refs]
    review_meta: dict[str, str] = {}
    pack_ref: Path | None = None
    arena_source = None
    acp_disabled_for_attempt = False
    arena_plan: ArenaDeliveryPlan | None = None
    arena_observer: ArenaDeliveryObserver | None = None
    arena_rounds: list[dict[str, Any]] = []
    arena_transport_ok = False
    arena_parts: dict[str, bytes] = {}
    arena_content = ""
    arena_limit = min(ctx_cfg.worker.prompt_bytes_by_role.get("verify_review", 131072),
                      ctx_cfg.worker.arena_inline_prompt_bytes) if arena_only else 0
    group_name = parse_competing_group_target(brief.review_target) if brief.role == TaskRole.VERIFY_REVIEW else None
    if group_name is not None:
        if not any(ref.name.startswith(f"blind-arena-{group_name}-") for ref in refs):
            # Legacy CLI tasks without a prepared reference may create their first pack.
            arena_pack, _ = build_competing_group_blind_pack(
                run_id, group_name=group_name, ledger=ledger, paths=paths, rubric=_arena_rubric(brief),
            )
            refs.append(arena_pack.pack_path)
        pack_ref, review_meta = resolve_bound_arena_pack(
            refs, run_id=run_id, run_dir=run_dir, brief=brief, ledger=ledger, paths=paths,
            is_link=is_reparse_or_symlink,
        )
        if pack_ref is None:
            obs = _observed(
                agent_id=agent.agent_id, family=agent.family, cwd=str(project_root), exit_code=1,
                duration_s=round(time.monotonic() - start_ts, 2), failure_kind=FailureKind.TOOL_DEGRADED,
                failure_detail="arena_binding_lost: use continue to re-bind the review pack.", **common_obs,
            )
            return finish_attempt(state=TaskState.FAILED, obs=obs)
        arena_source, frozen = arena_prompt_source(run_dir, review_meta["arena_binding_sha256"])
    is_git, toplevel, head_commit = (False, None, None) if arena_only else detect_git_repo(project_root)
    host_root = toplevel or project_root
    base_commit = run_row.get("base_commit") or head_commit

    task_dir = attempt_dir.parent
    slot_generation: str | None = None
    prep_non_git_int_digest: str | None = None
    resumed_non_git_excludes: list[str] | None = None
    wt_start = time.monotonic()
    phase_state["_wt_start"] = wt_start
    wt_span = phase_span("worktree", wt_start, phase_state.get("queue_span_id"), ("queue_wait",))
    pooled = None

    def _arena_workspace(delivery_id: str, parts: dict[str, bytes]) -> PreparedWorkspace:
        workspace = allocate_arena_view(
            run_dir=run_dir, task_id=task_id, attempt=attempt, project_root=project_root,
            pack_sha256=review_meta["pack_sha256"], delivery_id=delivery_id, parts=parts,
        )
        attempt_cleanup.callback(cleanup_arena_view, task_dir, workspace.work_dir)
        crash_context.update(cwd=str(workspace.work_dir))
        return workspace

    if arena_only:
        assert arena_source is not None
        arena_catalog = arena_source[1]["arena_candidates"]
        delivery_id = secrets.token_hex(16)
        ws = _arena_workspace(delivery_id, {})
        arena_plan = ArenaDeliveryPlan(
            run_id, task_id, attempt, delivery_id, secrets.token_hex(16), review_meta["pack_sha256"],
            "", "unavailable", adapter_kind, ws.work_dir.name, binding_sha256=review_meta["arena_binding_sha256"],
            candidates={row["label"]: (row["full_bytes"], row["full_sha256"]) for row in arena_catalog},
        )
    elif reuse_dir and reuse_dir.exists():
        wt_root_preflight = resolve_worktree_root(project_root, paths=paths)
        if requires_write_takeover:
            pooled = _resolve_pool_bucket_for_slot(reuse_dir, paths=paths)
            if pooled is None:
                rejection = _dedicated_worktree_rejection(
                    reuse_dir, wt_root_preflight, ledger=ledger, run_id=task_row["run_id"], task_id=task_id,
                )
                if rejection:
                    return block_write_takeover(rejection)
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
    elif requires_write_takeover:
        return block_write_takeover("workspace_not_reused")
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
            read_seq = (
                ledger.integrated_read_generation(task_row["run_id"], brief.depends_on)
                if not is_git and is_read_only and brief.depends_on else None
            )
            if read_seq is not None:
                source = _resolve_non_git_integration_snapshot(run_row, run_dir, paths=paths)
                if source is None:
                    raise WorkspaceSnapshotError("Missing read-only dependency integration_worktree")
                ws = allocate_readonly_integration_view(
                    run_dir=run_dir, task_id=task_id, attempt=attempt, project_root=project_root,
                    source=source, integration_seq=read_seq, max_bytes=contract.max_snapshot_bytes,
                    max_files=contract.max_snapshot_files,
                )
            elif not is_git and is_read_only and project_root.is_dir() and _adapter_supports_direct_read_only(agent, paths)[0]:
                # Non-Git read-only task without integrated upstream state on a read-only-capable adapter:
                # run directly against `project_root` (zero copy).
                ws = prepare_direct_workspace(project_root)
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
    wt_end = time.monotonic()
    _span_finish(ledger, wt_span, wt_end)
    _untrack_span(phase_state, wt_span)
    worktree_s = _non_neg_s(wt_end - wt_start)
    phase_state["worktree_s"] = worktree_s

    if requires_write_takeover:
        if reuse_dir is None or ws.disposable or ws.work_dir != reuse_dir or not reuse_dir.is_dir():
            return block_write_takeover("workspace_not_reused")
        if pooled is not None:
            # A new runner has no in-memory generation for a slot leased by the previous attempt.
            bucket, slot = pooled
            try:
                with pool._bucket_mutex(bucket):
                    lock_info = pool._read_lock(pool._lock_path(bucket, slot)) or {}
                    generation = lock_info.get("generation")
                    owned = (
                        lock_info.get("task_id") == task_id and lock_info.get("lease_mode") == "task"
                        and isinstance(generation, str) and bool(generation)
                        and pool.get_lock_generation(slot) in (None, generation)
                    )
            except (OSError, sqlite3.Error):
                return block_write_takeover("workspace_not_reused")
            if not owned:
                return block_write_takeover("workspace_not_reused")
            slot_generation = generation

    if ws.mode == "git_worktree" and ws.base_commit and hasattr(ledger, "set_task_base_commit_used"):
        ledger.set_task_base_commit_used(task_id, ws.base_commit, attempt=attempt)

    if not is_read_only:
        ledger.set_task_paths(task_id, prompt_path=str(prompt_file), worktree_path=str(ws.work_dir))
    else:
        ledger.set_task_paths(task_id, prompt_path=str(prompt_file))

    poisoned_workspace = True
    released = False
    hydrated_baseline_dir: Path | None = None
    staged_ac: Path | None = None

    def _observe_workspace() -> WorkspaceObservation:
        if ws.mode != "arena_view" and ws.readonly_manifest is not None:
            fresh = ledger.get_run(task_row["run_id"]) or {}
            seq = ledger.integrated_read_generation(task_row["run_id"], brief.depends_on)
            try:
                verify_readonly_integration_view(
                    run_dir=run_dir, task_id=task_id, attempt=attempt, project_root=project_root,
                    source=Path(str(fresh.get("integration_worktree") or "")),
                    view=ws.work_dir, integration_seq=seq if seq is not None else -1,
                )
            except WorkspaceSnapshotError:
                raise
            except (OSError, KeyError, ValueError, TypeError) as exc:
                raise WorkspaceSnapshotError(f"Read-only integration view invalid: {exc}") from exc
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
        if ws is not None and ws.mode != "direct" and not is_read_only and not lease_lost.is_set():
            if portal_violations(ws.work_dir, scrub=True):
                poisoned_workspace = True
        if ws is not None and ws.disposable and ws.mode not in ("direct", "arena_view"):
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
    budget_tracker: _RunnerBudgetTracker | None = None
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
        all_checks, project_frozen = merge_effective_checks(
            brief.acceptance_criteria, contract, scope_paths=brief.write_scope,
            include_project_checks=not is_read_only, allow_frozen_path_updates=brief.allow_frozen_path_updates,
        )
        has_executable_checks = any((c.check or "").strip() for c in all_checks)
        confined = sandbox_mode == SANDBOX_NATIVE and adapter_kind in {"codex", "kimi-code"}
        receipts_enabled = perf_rollout.selfcheck_receipts and confined and not is_read_only and has_executable_checks
        renderer = (
            partial(render_worker_prompt, selfcheck_receipts_enabled=True, attempt_dir=attempt_dir)
            if receipts_enabled else render_worker_prompt
        )
        frozen_paths = list(dict.fromkeys([*brief.frozen_paths, *project_frozen]))
        evidence_enabled = (perf_rollout.evidence_delivery and not is_read_only
                            and brief.role not in (TaskRole.VERIFY_REVIEW, TaskRole.VERIFY_UI))
        s8a_shell_disabled = disable_shell_tools or (
            adapter_kind == "omp" and sandbox_mode != SANDBOX_WORKTREE_UNCONFINED
        )
        s8a_capability = partial(
            s8_a_capability_status, access=brief.access.value, role=brief.role.value, adapter_kind=adapter_kind,
            is_wrapup=False, is_native=False, shell_disabled=s8a_shell_disabled,
        )
        s8a_ok, s8a_unavail = s8a_capability(is_acp=_kimi_acp_eligible(adapter_kind, agent.selected_binary, False))
        s8a_active = evidence_enabled and s8a_ok
        delivered: list[DeliveredInterval] = []
        protected = frozen_paths
        if s8a_active:
            protected = [*frozen_paths, *_extract_check_referenced_files(
                ws.work_dir, ws.work_dir.resolve(), all_checks, exclude=set(), allowed_paths=[])]
        tracker.set_phase("hydrating", "Hydrating workspace", sandbox_mode=sandbox_mode, worktree_path=str(ws.work_dir))
        hyd_span_start = time.monotonic()
        hyd_span = phase_span("hydrate", hyd_span_start, wt_span, ("worktree", "queue_wait"))
        phase_state["hydrate_span_id"] = hyd_span
        try:
            if ws.mode == "direct" or ws.readonly_manifest is not None:
                tracker.set_phase("direct", "Using direct read-only workspace", sandbox_mode=sandbox_mode, worktree_path=str(ws.work_dir))
                hydration = HydrationResult(ok=True)
                hydrate_s = 0.0
            elif is_read_only and ws.mode == "git_worktree" and not has_executable_checks:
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
                    **_supported_kwargs(
                        hydrate_workspace, reused_worktree=(reuse_dir is not None), offline=is_offline_network_policy(brief),
                    ),
                )
                phase_state.pop("_hyd_start", None)
                hydrate_s = _non_neg_s(time.monotonic() - hyd_start)
        finally:
            _span_finish(ledger, hyd_span, time.monotonic(), outcome="ok")
            _untrack_span(phase_state, hyd_span)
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

        def _cleanup_windows_ps_transcripts() -> None:
            copied_excludes = set(hydration.copied_env_files)
            if staged_ac is not None:
                copied_excludes.add(staged_ac.name)
            cleanup_windows_powershell_transcripts(
                ws,
                frozen_paths=frozen_paths,
                protected_paths=contract.protected_paths,
                exclude_paths=tuple(copied_excludes),
            )

        def checkpoint_identity() -> str:
            takeover_obs = _observe_workspace()
            copied_env = set(hydration.copied_env_files) - set(takeover_obs.diff_files)
            touched_paths = [*takeover_obs.diff_files, *takeover_obs.untracked_files]
            if (
                takeover_obs.head_moved or takeover_obs.reparse_violations
                or set(takeover_obs.scope_violations) - copied_env
                or find_frozen_scope_conflicts(touched_paths, frozen_paths, brief.allow_frozen_path_updates)
            ):
                raise ValueError("unsafe checkpoint")
            if perf_rollout.context_epoch_enforce:
                return compute_workspace_diff_sha256(ws.work_dir, sorted(set(touched_paths) - copied_env))
            return ""

        checkpoint_diff = ""
        if requires_write_takeover:
            _cleanup_windows_ps_transcripts()
            try:
                checkpoint_diff = checkpoint_identity()
            except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired):
                return block_write_takeover("workspace_observation_failed")

        # Step 5: Freeze test paths & ensure cached baseline BEFORE any carried edits can touch the tree
        freeze_dir: Path | None = None
        if ws.mode not in ("direct", "arena_view"):
            with _file_mutex(paths.data_dir / "workspace_locks" / f"freeze-{task_row['run_id']}.sqlite"):
                freeze_dir = freeze_test_paths(
                    source_root=ws.work_dir,
                    run_dir=run_dir,
                    frozen_paths=frozen_paths, base_commit=ws.base_commit,
                    allow_frozen_path_updates=brief.allow_frozen_path_updates,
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

        requires_takeover_bundle = requires_write_takeover or (
            continuation_plan.session_action == "fresh" and continuation_plan.prompt_mode == "fresh_epoch"
        )
        controlled_epoch = perf_rollout.context_epoch_enforce and not is_read_only and requires_takeover_bundle
        if continuation_plan.epoch_fuse_tripped or (
            requires_takeover_bundle and fresh_epoch_exhausted(prev_epoch_id, ctx_cfg)
        ):
            obs = _observed(
                agent_id=agent.agent_id, family=agent.family, cwd=str(ws.work_dir), exit_code=-1,
                duration_s=round(time.monotonic() - start_ts, 2), failure_kind=FailureKind.NONE,
                failure_detail=(
                    f"Context budget reached max_epochs_per_task={ctx_cfg.worker.max_epochs_per_task}. "
                    "Choose how to proceed before starting another worker."
                ),
                context=ContextObservation.model_validate({
                    "epoch_id": prev_epoch_id, "epoch_reason": "epoch_fuse_exhausted",
                    "pressure_state": prev_pressure_state, "requires_context_decision": True,
                }),
                **common_obs,
            )
            return finish_attempt(state=TaskState.NEEDS_DECISION, obs=obs)

        if controlled_epoch and (
            not checkpoint_diff or not isinstance(prev_observed.get("cwd"), str) or not prev_observed["cwd"].strip()
            or prev_observed.get("revert_failures") or checkpoint_diff != prev_observed.get("diff_sha256")
        ):
            return block_write_takeover("unverified_checkpoint")

        # Step 6: Optional `carry_diff` patch apply (only when explicitly requested on reroute)
        carried_binding_families: list[str] | None = None
        if brief.handoff_mode == "carry_diff" and brief.carry_patch_path and ws.mode == "git_worktree":
            cpath = Path(brief.carry_patch_path)
            boundary = paths.runs_dir if cpath.is_relative_to(paths.runs_dir) else None
            patch_bytes = None
            patch_meta = None
            if reuse_dir is not None:
                carried_binding_families, patch_rejection = _check_reused_carry_patch(
                    cpath, task_id=task_id, worktree=ws.work_dir, boundary=boundary,
                )
            else:
                ok, patch_rejection, patch_bytes, patch_meta = consume_carry_patch_bytes(
                    cpath, task_id=task_id, attempt=attempt, require_meta=True, boundary=boundary,
                )
                if not ok and patch_rejection == "carry_patch_missing":
                    patch_rejection = ""
            if patch_rejection:
                poisoned_workspace = True
                detail = f"carry_diff patch rejected ({patch_rejection}): {cpath}"
                if reuse_dir is not None:
                    detail = (
                        f"carry_diff patch was not cleanly applied to reused worktree ({patch_rejection}): "
                        f"{cpath}. Reroute with clean_base or fresh carry_diff."
                    )
                return finish_attempt(state=TaskState.FAILED, obs=_observed(
                    agent_id=agent.agent_id, family=agent.family, cwd=str(ws.work_dir), exit_code=-1,
                    duration_s=round(time.monotonic() - start_ts, 2), failure_kind=FailureKind.PERMISSION_BLOCKED,
                    failure_detail=detail, **common_obs,
                ))
            if patch_bytes is not None and patch_meta is not None:
                carried_binding_families = patch_meta["author_families"]
                try:
                    snapshot_evidence._git(ws.work_dir, "apply", "--3way", "--whitespace=nowarn", "-", stdin=patch_bytes)
                    del patch_bytes
                    mark_carry_patch_applied(
                        cpath, task_id=task_id, attempt=attempt, worktree_path=str(ws.work_dir),
                        patch_sha256=patch_meta["patch_sha256"], boundary=boundary,
                    )
                except (RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
                    poisoned_workspace = True
                    detail = " ".join(str(exc).split())[:400]
                    obs = _observed(
                        agent_id=agent.agent_id,
                        family=agent.family,
                        cwd=str(ws.work_dir),
                        exit_code=-1,
                        duration_s=round(time.monotonic() - start_ts, 2),
                        failure_kind=FailureKind.CRASH,
                        failure_detail=f"carry_diff patch failed to apply ({cpath}): {detail}",
                        **common_obs,
                    )
                    return finish_attempt(state=TaskState.FAILED, obs=obs)

        active_epoch_id = prev_epoch_id
        epoch_reason: str | None = None
        epoch_card_text = ""
        use_resume_delta = continuation_plan.prompt_mode == "resume_delta"
        if requires_takeover_bundle:
            active_epoch_id += 1
            resume_sid = None
            epoch_reason = continuation_plan.reason
        elif brief.role == TaskRole.VERIFY_REVIEW and continuation_plan.session_action == "fresh" and intent_changed:
            resume_sid = None
            epoch_reason = continuation_plan.reason

        # Render worker prompt (injecting blind review pack content if `review_target` set)
        extra_inst = brief.extra_instructions
        if disable_shell_tools:
            extra_inst = (
                f"{extra_inst}\n\nNote: Shell tools are disabled in this native sandbox; complete edits using file tools "
                "directly — Oh-Bros Hub will run verification checks independently."
            ).strip()
        staged_ac = None
        ac_body: str | None = None
        if brief.role == TaskRole.VERIFY_REVIEW and brief.review_target:
            if group_name is None:
                pack_ref, review_meta = _select_blind_review_pack(
                    refs, run_id=run_id, run_dir=run_dir, brief=brief, ledger=ledger, paths=paths,
                )
            else:
                renderer = partial(
                    renderer, is_blind_review=True, run_id=run_id,
                    identity_redactor=arena_identity_redactor(frozen["tokens"], frozen["literals"]),
                )
                use_resume_delta = False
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
                try:
                    pack_ref = build_blind_review_pack(
                        task_row["run_id"], target=brief.review_target, ledger=ledger,
                        paths=paths, review_paths=brief.review_paths or None,
                        **_supported_kwargs(build_blind_review_pack, **pack_kwargs),
                    ).pack_path
                except subprocess.SubprocessError as exc:
                    if isinstance(exc, P4DiffParseError):
                        pack_failure = str(exc)[:200]
                    elif isinstance(exc, subprocess.TimeoutExpired):
                        pack_failure = "command timed out"
                    elif isinstance(exc, subprocess.CalledProcessError):
                        pack_failure = f"exit code {exc.returncode}"
                    else:
                        pack_failure = type(exc).__name__
                    obs = _observed(
                        agent_id=agent.agent_id,
                        family=agent.family,
                        cwd=str(ws.work_dir),
                        exit_code=1,
                        duration_s=round(time.monotonic() - start_ts, 2),
                        failure_kind=FailureKind.TOOL_DEGRADED,
                        failure_detail=pack_failure,
                        **common_obs,
                    )
                    return finish_attempt(state=TaskState.FAILED, obs=obs)
                review_meta = parse_blind_review_pack_metadata(pack_ref)
            if review_meta.get("review_target") != brief.review_target:
                raise ValueError("Blind review pack target mismatch.")
            # Review isolation: inline ONLY the selected blind pack, never extra 64K upstream refs.
            refs = [pack_ref]

        pack_has_ac_catalog: bool | None = (
            pack_ac_catalog_flag(review_meta)
            if brief.role == TaskRole.VERIFY_REVIEW and brief.review_target and review_meta
            else None
        )
        role_label = str(getattr(brief.role, "value", brief.role))
        review_diff_files = (
            (parse_pack_file_list(review_meta, "target_diff_files") or ())
            if brief.role == TaskRole.VERIFY_REVIEW else ()
        )
        review_pack_truncated = (
            _is_review_pack_truncated(review_meta) if brief.role == TaskRole.VERIFY_REVIEW else False
        )
        start_effective_risk = RiskLevel(ledger.get_effective_risk(task_id, default_risk=brief.risk.value))
        if brief.risk == RiskLevel.CRITICAL:
            start_effective_risk = RiskLevel.CRITICAL
        effective_feedback = (
            _resolve_resume_feedback(
                feedback=feedback, brief=brief, ledger=ledger, run_id=task_row["run_id"], task_id=task_id,
                # The claim increments revision exactly once after the prepared decision.
                revision=int(task_row["revision"]) - 1,
            )
            if brief.session_mode == "resume" else feedback
        )
        workspace_reused = bool(reuse_dir is not None and ws is not None and not ws.disposable)
        workspace_binding: dict[str, str] = {}
        if requires_takeover_bundle and workspace_reused:
            workspace_binding = _compute_workspace_binding(ws.work_dir, ws_mode=ws.mode)
            if ws.mode == "git_worktree" and (
                not workspace_binding["head"] or workspace_binding["head"] != ws.base_commit
            ):
                return block_write_takeover("workspace_observation_failed")
        if controlled_epoch:
            _, objective_hash = _run_intent_binding(run_row)
            objective_hash = objective_hash or hashlib.sha256(brief.goal.encode()).hexdigest()
            evidence_prefix = f"{task_id}/attempt-{attempt - 1}/diff:"
            try:
                epoch_card_text = build_fresh_epoch_card(
                    objective=f"intent:{current_intent_rev} sha256:{objective_hash}",
                    remaining_goal=brief.goal,
                    original_evidence_refs=[evidence_prefix + prev_observed["diff_sha256"]],
                    verified_evidence_refs=[evidence_prefix + checkpoint_diff],
                    recoverable_checkpoint=workspace_reused and requires_write_takeover,
                )
            except ValueError as exc:
                return block_write_takeover(str(exc))
        elif requires_takeover_bundle and brief.role != TaskRole.VERIFY_REVIEW:
            epoch_card_text = render_epoch_card(
                task_id=task_id, attempt=attempt, epoch_id=active_epoch_id, intent_revision=current_intent_rev,
                access=brief.access.value, write_scope=brief.write_scope, goal=brief.goal,
                frozen_ac_ids=[ac.id for ac in brief.acceptance_criteria if ac.id],
                observed=prev_observed, claimed=_sanitize_prev_claimed_for_epoch_card(prev_claimed),
                superseded_amendments=superseded_amendments,
                workspace_action=continuation_plan.workspace_action, workspace_reused=workspace_reused,
                feedback=effective_feedback, rework_reason=brief.extra_instructions,
                max_chars=ctx_cfg.worker.epoch_card_max_chars,
            )
            if workspace_binding and epoch_card_text:
                binding_line = (
                    f"\nworkspace_binding=head:{workspace_binding['head']} "
                    f"diff_sha256:{workspace_binding['diff_sha256'][:16]}"
                    if ws.mode == "git_worktree" else f"\nworkspace_binding=mode:{ws.mode} (non-git)"
                )
                if len(epoch_card_text) + len(binding_line) <= ctx_cfg.worker.epoch_card_max_chars:
                    epoch_card_text += binding_line

        composed_prompt: ComposedPrompt | None = None

        def _pack_coverage(pack: ContextPack | None) -> tuple[int, bool]:
            dropped = composed_prompt.dropped_sections if composed_prompt else ()
            deliveries = composed_prompt.deliveries if composed_prompt else getattr(pack, "deliveries", ())
            if "file_bodies" in dropped:
                included_count = 0  # Also handle older packs without FileDelivery records.
            elif deliveries:
                included_count = sum(1 for delivery in deliveries if delivery.representation in ("full", "ranges"))
            else:
                included_count = len(getattr(pack, "included_files", ()) or ())
            truncated = bool(getattr(pack, "truncated", False)) or "file_bodies" in dropped
            if getattr(pack, "pack_version", None) != "v5":
                truncated = truncated or "reverse_callers" in dropped
            return included_count, truncated

        def _make_budget_ctx(pack: ContextPack | None, *, is_delta: bool, prompt_char_len: int) -> ToolBudgetContext:
            included_files = tuple(getattr(pack, "included_files", ()) or ())
            included_count, truncated = _pack_coverage(pack)
            target_paths = build_budget_target_paths(
                files=brief.files, write_scope=brief.write_scope, review_paths=brief.review_paths,
                included_files=included_files, review_diff_files=review_diff_files,
            )
            scope_top_level = {path.split("/", 1)[0] for path in target_paths if "/" in path}
            if contract.tool_budget.repo_scale == "auto" and len(target_paths) < 16 and len(scope_top_level) < 4:
                probe_repo_scale_cached(project_root)
            return ToolBudgetContext(
                role=role_label, access=str(getattr(brief.access, "value", brief.access)),
                risk_effective=start_effective_risk.value, task_profile=brief.task_profile,
                target_paths=target_paths, has_context_pack=pack is not None,
                context_pack_included_count=included_count,
                context_pack_truncated=truncated,
                review_pack_truncated=review_pack_truncated, use_resume_delta=is_delta,
                is_read_only=is_read_only, project_root=project_root, base_commit=ws.base_commit,
                timeout_s=float(brief.timeout_s), adapter_kind=adapter_kind, prompt_char_len=prompt_char_len,
                kimi_prompt_file_path=str(attempt_dir / "prompt_in" / "task_prompt.md"),
            )

        def _stabilize_prompt(
            pack: ContextPack | None, *, is_delta: bool, render_fn: Callable[[str], str],
            max_utf8_bytes: int | None = None,
        ) -> tuple[str, ToolBudgetPlan, ToolBudgetContext] | None:
            def exceeds_limit(text: str) -> bool:
                return max_utf8_bytes is not None and (not text or len(text.encode("utf-8")) > max_utf8_bytes)

            prompt_text = render_fn("")
            if exceeds_limit(prompt_text):
                return None
            budget_ctx = _make_budget_ctx(pack, is_delta=is_delta, prompt_char_len=len(prompt_text))
            # The adaptive replay ceiling includes the prompt itself. Re-render until the
            # digit count of the ceiling (and thus the actual prompt length) stabilizes.
            for _ in range(4):
                budget_ctx.prompt_char_len = len(prompt_text)
                prev_targets = tuple(sorted(budget_ctx.target_paths))
                plan = resolve_tool_budget(brief=brief, contract=contract, context=budget_ctx, environ=os.environ)
                guidance = plan.render_prompt_guidance(remaining_wall_s=float(brief.timeout_s), compact=is_delta)
                prompt_text = render_fn(guidance)
                if exceeds_limit(prompt_text):
                    return None
                # Guidance can itself push a section over budget, changing the adaptive plan.
                coverage = _pack_coverage(pack)
                next_targets = tuple(sorted(budget_ctx.target_paths))
                if (
                    len(prompt_text) == budget_ctx.prompt_char_len
                    and coverage == (budget_ctx.context_pack_included_count, budget_ctx.context_pack_truncated)
                    and next_targets == prev_targets
                ):
                    break
                budget_ctx.context_pack_included_count, budget_ctx.context_pack_truncated = coverage
            return prompt_text, plan, budget_ctx

        # Only skip hydration once the delta fits with its compact budget guidance.
        stabilized_prompt = None
        if use_resume_delta:
            def _render_delta(budget_guidance: str) -> str:
                return _render_resume_delta_prompt(
                    brief, feedback=effective_feedback, task_id=task_id, attempt=attempt, budget_guidance=budget_guidance,
                )

            stabilized_prompt = _stabilize_prompt(None, is_delta=True, render_fn=_render_delta, max_utf8_bytes=4096)
            use_resume_delta = stabilized_prompt is not None

        before_refs = extra_inst
        if refs and not use_resume_delta:
            ref_texts: list[str] = []
            for rp in refs[:3]:
                if arena_source is not None or rp.is_file():
                    if rp == pack_ref:
                        # Prompt view only: the on-disk pack + manifest stay byte-identical for replay.
                        if arena_source is None and review_meta.get("spec_truncated") == "true":
                            ac_body = verified_ac_body(rp, review_meta, run_id=str(task_row["run_id"]))
                            if (ac_body is not None and ws.disposable and "code_read" in agent.capabilities
                                    and not isinstance(adapter, GenericCLIAdapter)):
                                staged_ac = stage_ac_sidecar(ws.work_dir, ac_body)
                                preparation.callback(remove_staged_ac, staged_ac)
                        if arena_source is not None:
                            content = arena_judge_view(render_blind_pack_for_prompt(rp, arena_source=arena_source))
                            arena_content = content
                        else:
                            content = render_blind_pack_for_prompt(rp, ac_read_path=staged_ac,
                                                                  run_id=str(task_row["run_id"]))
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
        code_idx_cfg, code_idx_diag = load_code_indexing_config_with_diagnostics(paths)
        valid_code_idx = code_idx_diag is None
        if not valid_code_idx:
            logger.warning("Disabling code indexing and prefix caching: %s", code_idx_diag)
            prefix_cache_requested = False
        elif "prefix_cache" in code_idx_cfg.model_fields_set:
            prefix_cache_requested = code_idx_cfg.prefix_cache
        else:
            prefix_cache_requested = code_idx_cfg.prefix_cache and perf_rollout.evidence_delivery
        composer_disabled_by_arm = os.environ.get("OH_BROS_CTX_ARM_DISABLE_COMPOSER") == "1"
        use_composer = ctx_cfg.mode != "off" and not composer_disabled_by_arm
        prompt_budget_bytes = ctx_cfg.worker.prompt_bytes_by_role.get(brief.role.value) if use_composer else None
        use_v5_pack = valid_code_idx and code_idx_cfg.context_pack_v5 and not composer_disabled_by_arm
        code_index_enabled = valid_code_idx and code_idx_cfg.code_index and not composer_disabled_by_arm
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
                pack_version="v5" if use_v5_pack else "v4",
                code_index_enabled=code_index_enabled,
                max_utf8_bytes=prompt_budget_bytes,
                paths=paths,
            )
            if brief.role != TaskRole.VERIFY_REVIEW or (ctx_pack.included_files and ctx_pack.rendered_markdown.strip()):
                context_pack_markdown = ctx_pack.rendered_markdown
                if brief.role == TaskRole.VERIFY_REVIEW:
                    context_pack_markdown = sanitize_blind_review_preserving_paths(
                        context_pack_markdown, kind="pack", paths=ctx_pack.included_files,
                    )
                artifact = pack_cache_dir / f"{ctx_pack.pack_id}.json"
                if not use_v5_pack or ctx_pack.cache_hit or ctx_pack._cache_persisted:
                    try:
                        if (not is_reparse_or_symlink(pack_cache_dir) and not is_reparse_or_symlink(artifact)
                                and artifact.is_file()):
                            common_obs["context_pack_ref"] = str(artifact)
                    except OSError:
                        pass
                common_obs["context_pack_cache_hit"] = bool(ctx_pack.cache_hit)

        _publish_pack_query_auth(
            paths, run_dir, run_id=run_id, project_root=project_root, brief=effective_brief,
            pack=ctx_pack, use_resume_delta=use_resume_delta, code_index_enabled=code_index_enabled,
        )
        prefix_role_eligible = (
            not use_resume_delta and brief.role not in (TaskRole.VERIFY_REVIEW, TaskRole.VERIFY_UI)
            and not _has_blind_pack(effective_brief)
        )
        prefix_caps = resolve_adapter_capabilities(adapter)
        prefix_cache_enabled = bool(
            prefix_role_eligible and prefix_cache_requested and not composer_disabled_by_arm
            and prefix_caps and prefix_caps.supports_native_prefix_cache
        )
        if not use_resume_delta:
            if s8a_active:
                renderer = partial(renderer, evidence_delivery_enabled=True, run_id=run_id,
                    evidence_manifest=getattr(ctx_pack, "delivered_manifest", ()),
                    protected_paths=protected, delivered_manifest_out=delivered)
            # Estimate initial coverage before adding guidance and the prefix layout's extra separator.
            # Every guided render uses the actual dispatch layout for trimming and replanning.
            initial_renderer = renderer
            if prefix_cache_enabled:
                renderer = partial(renderer, supports_native_prefix_cache=True)
            full_feedback = effective_feedback
            if brief.session_mode == "resume" and effective_feedback:
                # Keep leading/trailing whitespace inside the full renderer's upstream block.
                size = len(effective_feedback.encode("utf-8"))
                full_feedback = f"<!-- oh-bros-feedback v1 bytes={size} -->\n{effective_feedback}\n<!-- end feedback -->"

            deliveries = tuple(getattr(ctx_pack, "deliveries", ()) or ())
            # Match the actual dispatch after delta fallback or a forced workspace takeover.
            if requires_takeover_bundle:
                full_mode = "fresh_epoch"
            elif brief.role == TaskRole.VERIFY_REVIEW and brief.review_target:
                full_mode = "blind_review"
            else:
                full_mode = "resume_full_brief" if brief.session_mode == "resume" else "fresh_full"
            if not use_composer and not _has_blind_pack(effective_brief) and effective_brief.acceptance_criteria:
                context_pack_markdown = deduplicate_context_pack_checks(
                    context_pack_markdown, {ac.id for ac in effective_brief.acceptance_criteria if ac.id and ac.check},
                )

            def _render_full(budget_guidance: str) -> str:
                nonlocal composed_prompt
                if use_composer:
                    composed_prompt = compose_worker_prompt(
                        effective_brief, task_id=task_id, attempt=attempt, workspace_dir=str(ws.work_dir),
                        feedback=full_feedback, context_pack_markdown=context_pack_markdown, deliveries=deliveries,
                        budget_guidance=budget_guidance, epoch_card=epoch_card_text, active_amendments=active_amendments,
                        intent_revision=current_intent_rev, pack_has_ac_catalog=pack_has_ac_catalog,
                        max_utf8_bytes=prompt_budget_bytes, prompt_mode=full_mode,
                        renderer=renderer if budget_guidance else initial_renderer,
                    )
                    return composed_prompt.prompt_text
                return renderer(
                    effective_brief,
                    task_id=task_id,
                    attempt=attempt,
                    workspace_dir=str(ws.work_dir),
                    feedback=full_feedback,
                    **_supported_kwargs(
                        render_worker_prompt,
                        context_pack_markdown=context_pack_markdown,
                        delivery_notice=format_delivery_notice(deliveries) if context_pack_markdown.strip() else "",
                        epoch_card=epoch_card_text,
                        active_amendments=active_amendments,
                        intent_revision=current_intent_rev,
                        budget_guidance=budget_guidance,
                        pack_has_ac_catalog=pack_has_ac_catalog,
                    ),
                )

            stabilized_prompt = _stabilize_prompt(ctx_pack, is_delta=False, render_fn=_render_full)
            if arena_plan is not None and arena_source is not None and pack_ref is not None:
                def admit_prompt(
                    candidate: ArenaDeliveryPlan, text: str, budget: ToolBudgetPlan, *, fresh: bool,
                ) -> ArenaDeliveryPlan:
                    prior = prev_observed.get("context") if not fresh else None
                    history = prior.get("visible_history_bytes") if isinstance(prior, dict) else 0
                    admission = admit_arena_context_and_budget(
                        candidate, prompt_text=text, policy=effective_policy, worker=ctx_cfg.worker,
                        tool_budget=budget, fresh_session=fresh, history_bytes=history if type(history) is int else 0,
                        mandatory_overflow=bool(composed_prompt and composed_prompt.mandatory_overflow),
                    )
                    reason = admission.reason
                    if not reason and (not arena_content or arena_content not in text):
                        reason = "arena_prompt_overflow"
                    return replace(candidate, mode="unavailable" if reason else candidate.mode,
                                   window_source=admission.window_source, admission_reason=reason)

                assert stabilized_prompt is not None
                fresh = not resume_sid and brief.session_mode != "resume"
                inline = admit_prompt(replace(arena_plan, mode="full_inline"), *stabilized_prompt[:2], fresh=fresh)
                if (inline.mode == "full_inline" and not pack_arena_truncated(review_meta)
                        and _arena_inline_complete(arena_content, arena_catalog)):
                    arena_plan = replace(inline, inline_verified=True)
                elif inline.window_source != "byte_fallback" and _arena_chunks_supported(
                    adapter, adapter_kind,
                    kimi_acp_eligible=_kimi_acp_eligible(adapter_kind, agent.selected_binary, acp_disabled_for_attempt),
                ):
                    arena_plan, bodies, arena_parts = prepare_arena_chunks(
                        arena_plan, run_dir, arena_catalog, chunk_bytes=ctx_cfg.worker.arena_chunk_bytes,
                        chunk_lines=ctx_cfg.worker.arena_chunk_lines,
                    )
                    ws.work_dir = _arena_workspace(arena_plan.delivery_id, arena_parts).work_dir
                    chunk_plan = replace(arena_plan, view_id=ws.work_dir.name)
                    for size in (arena_limit // 2, arena_limit // 8, 0):
                        previews = build_symmetric_arena_preview(bodies, total_preview_bytes=size)
                        arena_content = render_arena_mode_p_prompt(
                            pack_ref, arena_source=arena_source, previews=previews, plan=chunk_plan,
                        )
                        extra_inst = (before_refs + "\n\n<upstream untrusted>\n"
                                      + _escape_upstream_close(arena_content) + "\n</upstream>").strip()
                        effective_brief = brief.model_copy(update={"extra_instructions": extra_inst})
                        stabilized_prompt = _stabilize_prompt(ctx_pack, is_delta=False, render_fn=_render_full)
                        assert stabilized_prompt is not None
                        arena_plan = admit_prompt(chunk_plan, *stabilized_prompt[:2], fresh=fresh)
                        if arena_plan.mode == "chunks":
                            break
                else:
                    rejection = ("arena_unknown_window" if inline.window_source == "byte_fallback"
                                 else "arena_chunk_transport_unavailable")
                    arena_plan = replace(inline, mode="unavailable", admission_reason=rejection)
                if arena_plan.mode == "unavailable":
                    # Do not dispatch rejected reports or leave a readable chunk view for Mode B.
                    if arena_parts:
                        arena_parts = {}
                        ws.work_dir = _arena_workspace(arena_plan.delivery_id, arena_parts).work_dir
                        arena_plan = replace(arena_plan, view_id=ws.work_dir.name, chunks=(), round_robin_order=())
                    arena_content = render_arena_mode_p_prompt(
                        pack_ref, arena_source=arena_source, previews={}, plan=arena_plan,
                    )
                    extra_inst = (before_refs + "\n\n<upstream untrusted>\n"
                                  + _escape_upstream_close(arena_content) + "\n</upstream>").strip()
                    effective_brief = brief.model_copy(update={"extra_instructions": extra_inst})
                    stabilized_prompt = _stabilize_prompt(ctx_pack, is_delta=False, render_fn=_render_full)
                    assert stabilized_prompt is not None
                arena_plan = replace(arena_plan, prompt_sha256=hashlib.sha256(stabilized_prompt[0].encode()).hexdigest())

        assert stabilized_prompt is not None
        prompt_text, budget_plan, budget_ctx = stabilized_prompt
        prefix, prefix_sha256, prefix_bytes = _static_prompt_prefix(prompt_text if prefix_cache_enabled else "")
        context_gap = compute_context_gap(
            role=role_label,
            use_resume_delta=use_resume_delta,
            has_context_pack=budget_ctx.has_context_pack,
            context_pack_included_count=budget_ctx.context_pack_included_count or 0,
            context_pack_truncated=budget_ctx.context_pack_truncated,
            review_pack_truncated=review_pack_truncated,
        )
        assert budget_plan is not None
        budget_tracker = _RunnerBudgetTracker(budget_plan, role=role_label)
        if controlled_epoch and epoch_card_text not in prompt_text:
            return block_write_takeover("epoch_card_missing")
        logger.debug("tool budget resolved: mode=%s coverage_gap=%d", budget_plan.mode, context_gap)
        write_text_atomic(prompt_file, prompt_text)
        summary_ref = None
        if requires_takeover_bundle or composed_prompt is not None or s8a_active:
            summary_payload: dict[str, Any] = {
                "task_id": task_id, "attempt": attempt, "intent_revision": current_intent_rev,
                "epoch_id": active_epoch_id, "epoch_reason": epoch_reason, "epoch_card": epoch_card_text,
                "prompt_mode": composed_prompt.prompt_mode if composed_prompt else (
                    "resume_delta" if use_resume_delta else full_mode),
                "workspace_action": continuation_plan.workspace_action,
                "workspace_reused": workspace_reused, "workspace_binding": workspace_binding,
            }
            if s8a_active:
                summary_payload["delivered_manifest"] = [item.model_dump() for item in delivered]
            if composed_prompt is not None:
                summary_payload.update(
                    prompt_budget_bytes=prompt_budget_bytes, prompt_bytes=composed_prompt.utf8_bytes,
                    trimmed_sections=composed_prompt.dropped_sections, mandatory_overflow=composed_prompt.mandatory_overflow,
                    overflow_bytes=composed_prompt.overflow_bytes, context_gap=context_gap,
                    context_pack_deliveries=[item.model_dump() for item in composed_prompt.deliveries],
                )
            summary_ref = _write_context_summary(attempt_dir, summary_payload)
            if summary_ref is None and not requires_takeover_bundle:
                logger.warning(
                    "Could not write prompt budget summary for task %s attempt %s (budget=%s, bytes=%d)",
                    task_id, attempt, prompt_budget_bytes, len(prompt_text.encode("utf-8")),
                )
            if summary_ref is None and requires_takeover_bundle:
                return finish_attempt(state=TaskState.INTERRUPTED, obs=_observed(
                    agent_id=agent.agent_id, family=agent.family, cwd=str(ws.work_dir), exit_code=-1,
                    duration_s=round(time.monotonic() - start_ts, 2), failure_kind=FailureKind.CANCELLED,
                    failure_detail="Failed to write required context_summary.json (symlink/reparse or I/O error).",
                    context=ContextObservation(
                        epoch_id=active_epoch_id, epoch_reason="context_summary_write_failed",
                        workspace_reused=workspace_reused, requires_context_decision=True,
                    ),
                    **common_obs,
                ))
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
    execution_budget = None
    if perf_rollout.context_epoch_enforce and is_read_only:
        execution_budget = ExecutionBudget(
            float(brief.timeout_s), new_token_limit=_positive_int(os.getenv("OH_BROS_MAX_NEW_TOKENS"), 0) or None,
        )
        budget_tracker.execution_budget = execution_budget
    tool_use_count = 0
    inner_heal_rounds = 0
    auto_resume_count = 0
    budget_wrapup_count = 0
    wrapup_completed = False
    cold_audit_failed = False
    acp_attempted = False
    cli_attempted = False
    prompt_dispatched = False
    prev_recorded_session_id = str(task_row.get("session_id") or "").strip()
    acp_fallback_reason = ""
    codex_force_unelevated = False
    codex_unelevated_fallback_used = False
    codex_unelevated_active = False
    ctx_machine = ContextBudgetMachine(ctx_cfg, epoch_id=active_epoch_id)
    observe_context = partial(
        _round_context, cfg=ctx_cfg, policy=effective_policy, brief=brief, tracker=budget_tracker,
        adapter_kind=adapter_kind, prompt_bytes=len(initial_prompt_text.encode("utf-8")),
        use_resume_delta=use_resume_delta, workspace_reused=workspace_reused,
        budget_machine=ctx_machine, is_read_only=is_read_only, epoch_id=active_epoch_id,
        epoch_reason=epoch_reason, prompt_mode_override="fresh_epoch" if requires_takeover_bundle else None,
        summary_ref=summary_ref,
    )

    def _context_allows_same_session_resume(ctx_obs: ContextObservation | None) -> bool:
        return ctx_obs is None or can_inner_heal_same_session(ctx_cfg, ctx_obs.pressure_state, ctx_obs.confidence)

    def _task_is_intent_stale_now() -> bool:
        checker = getattr(ledger, "is_task_intent_stale", None)
        return bool(checker(task_id)) if callable(checker) else False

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
        ).model_copy(update={
            "wrapup_exit_code": budget_tracker.wrapup_exit_code,
            "wrapup_failure_detail": budget_tracker.wrapup_failure_detail,
        })

    def reject_invocation(kind: FailureKind, reason: str) -> TaskExecutionResult:
        obs = _observed(
            agent_id=agent_id, family=agent.family, cwd=str(ws.work_dir), exit_code=-1,
            duration_s=round(time.monotonic() - start_ts, 2),
            failure_kind=kind, failure_detail=reason, **common_obs,
        )
        return finish_attempt(state=TaskState.FAILED, obs=obs)

    def check_invocation_effort(
        spec: InvocationSpec, risk: RiskLevel, *, is_wrapup: bool = False,
    ) -> TaskExecutionResult | str | None:
        reported = bool(getattr(spec, "effort_reported", False))
        effective = getattr(spec, "effective_effort", None)
        env_key = getattr(spec, "effort_env_key", None)
        env_val = getattr(spec, "effort_env_value", None)
        if env_key and isinstance(getattr(spec, "env", None), Mapping):
            if _env_lookup_case_aware(spec.env, env_key) != env_val:
                effective = None
        if not reported and effective is None:
            return None
        eff_norm = effective.strip().casefold() if isinstance(effective, str) and effective.strip() else None
        if not is_wrapup:
            common_obs["effort"] = eff_norm
        if risk == RiskLevel.CRITICAL and (eff_norm is None or EFFORT_RANK.get(eff_norm, -1) < EFFORT_RANK["xhigh"]):
            detail = f"CRITICAL requires at least xhigh effort, but the adapter selected '{eff_norm or 'none'}'."
            if is_wrapup:
                return detail
            return reject_invocation(FailureKind.PERMISSION_BLOCKED, detail)
        return None

    selfcheck_portal: SelfCheckPortal | None = (
        SelfCheckPortal(attempt_dir=attempt_dir) if (not is_read_only and all_checks) else None
    )
    receipts = ReceiptSession(ledger, run_id, task_id, attempt, slot_id, brief.model_dump_json()) if receipts_enabled else None
    if selfcheck_portal:
        selfcheck_portal.session = receipts
        selfcheck_portal.isolated = not (
            ws.mode == "direct" or attempt_dir.parent.resolve().is_relative_to(ws.work_dir.resolve())
        )
        selfcheck_portal.hydration_links = hydration.allowed_reparse_target_identities
        if receipts:
            receipts.hydration_links = selfcheck_portal.hydration_links
    accepting = False

    def _step9_inputs(obs: WorkspaceObservation) -> Step9Inputs:
        excluded = set(hydration.copied_env_files) | ({staged_ac.name} if staged_ac else set())
        return Step9Inputs(
            work_dir=ws.work_dir, project_root=project_root, checks=all_checks, contract=contract,
            freeze_dir=freeze_dir, baseline_map=baseline_map, extra_env=hydration.extra_env,
            direct_workspace=ws.mode == "direct", allow_frozen_path_updates=brief.allow_frozen_path_updates,
            base_commit=ws.base_commit, task_profile=brief.task_profile,
            changed_files=sorted(set(obs.diff_files) | (set(obs.untracked_files) - excluded)),
        )

    def _hold_candidate() -> None:
        if lease_lost.is_set() or not ledger.refresh_lease(slot_id, lease_ttl_s=LEASE_TTL_S):
            raise ConflictError("Lost verification fence")
        key = _acquire_runner_selfcheck_guard(ws.work_dir, paths=paths, task_id=task_id, generation=slot_generation)
        if key is None:
            raise ConflictError("Lost candidate ownership")
        attempt_cleanup.callback(_release_runner_selfcheck_guard, ws.work_dir, key, paths=paths)

    portal_tampering_detected = False
    portal_tampered_files: set[str] = set()

    def _run_selfcheck_worker(guard_key: Path) -> None:
        nonlocal selfcheck_thread, portal_tampering_detected
        assert selfcheck_portal is not None
        try:
            if receipts:
                receipts.issued = None
            try:
                snapshot_obs = _observe_workspace() if selfcheck_portal.isolated else WorkspaceObservation()
            except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired):
                # Consume and answer the marker even if the candidate cannot be observed safely.
                selfcheck_portal.isolated = False
                snapshot_obs = WorkspaceObservation()
            res = selfcheck_portal.poll_and_run(**vars(_step9_inputs(snapshot_obs)))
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
        with selfcheck_lock:
            if not accepting or (selfcheck_thread is not None and selfcheck_thread.is_alive()):
                return
            if lease_lost.is_set() or not selfcheck_portal.request_pending(ws.work_dir):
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
    timeout_triggered_ts: float | None = None

    def _remaining_exec_budget_s() -> float | None:
        return None if exec_budget_start is None else float(brief.timeout_s) - (time.monotonic() - exec_budget_start)

    # Fallback-round state shared across spawn rounds.
    fresh_fallback_round = False
    codex_fallback_workspace_refused = False
    # Every match is accumulated across rounds regardless of the current risk level: a trigger that
    # fired while the task was already HIGH/CRITICAL must still be persisted on the ObservedReport.
    ratchet_matched_triggers: set[str] = set()
    gate_erosion_signals: list[dict[str, Any]] = []
    ckey = _channel_key_for(bucket_key, agent)
    account_key = account_breaker_key(agent.vendor, agent.account_fingerprint)
    lkey = liveness_breaker_key(agent.agent_id, agent.version, task_row.get("model") or agent.default_model, task_row.get("effort"))

    model_slug = task_row.get("model")
    model_key = _model_breaker_key(bucket_key, str(model_slug)) if model_slug and _model_breaker_key else None
    probe_owner = f"{task_id}:a{attempt}"
    held_probes: set[str] = set()
    expected_opened: dict[str, str] = {}
    breaker_snapshot: dict[str, str] = {}

    def check_queued_breakers(liveness_key: str) -> tuple[FailureKind, str] | None:
        keys = [ckey, account_key, liveness_key, mkey]
        if model_key:
            keys.append(model_key)
        for key in dict.fromkeys(keys):
            rec = breakers.evaluate(key)
            if rec.state == BreakerState.OPEN:
                if key == mkey and disable_shell_tools and rec.failure_kind == FailureKind.SANDBOX_BROKEN:
                    continue
                kind = rec.failure_kind
                if not kind or kind == FailureKind.NONE:
                    kind = FailureKind.QUOTA_EXHAUSTED if key in (ckey, account_key) else FailureKind.CRASH
                return kind, f"Aborted before execution: breaker opened while queued ({key}): {rec.reason}"
            if (rec.state == BreakerState.HALF_OPEN and key not in held_probes
                    and hasattr(breakers, "try_acquire_half_open_probe")):
                if not breakers.try_acquire_half_open_probe(key, owner=probe_owner):
                    return FailureKind.TRANSIENT_ERROR, f"Aborted before execution: half-open probe busy ({key})"
                held_probes.add(key)
                attempt_cleanup.callback(breakers.release_half_open_probe, key, owner=probe_owner)
            if key != model_key or key in held_probes:
                # Only recover rows actually admitted for this round. A later read alone
                # could capture a sibling's new failure between admission and dispatch.
                breaker_snapshot[key] = rec.model_dump_json()
                expected_opened[key] = rec.opened_at or "1970-01-01T00:00:00+00:00"
        return None

    prior_session_usage: Mapping[str, int | None] | None = None
    if adapter_kind == "antigravity" and resume_sid and prev_observed.get("session_id") == resume_sid:
        # A previous resumed attempt persisted a delta, not a session total.
        previous_context = prev_observed.get("context")
        previous_mode = previous_context.get("prompt_mode") if isinstance(previous_context, dict) else None
        if previous_mode in ("fresh_full", "fresh_epoch") or (previous_mode is None and attempt == 2):
            missing = prev_observed.get("missing_fields") or []
            prior_session_usage = {key: prev_observed.get(key) for key in _ROUND_USAGE_FIELDS[:4] if key not in missing}

    token_cap = execution_budget.new_token_limit if execution_budget else None
    budget_semantics = adapter_usage_semantics(adapter) if token_cap or controlled_epoch else None
    previous_usage: Mapping[str, Any] | None = prior_session_usage
    if token_cap and resume_sid and adapter_kind in ("codex", "antigravity"):
        mark = ledger.get_usage_watermark("worker", adapter_kind, resume_sid, active_epoch_id, "usage")
        if mark:
            with suppress(ValueError):
                previous_usage = UsageEvent.model_validate_json(mark["raw_json"]).model_dump()
        elif adapter_kind == "codex" and prev_observed.get("session_id") == resume_sid and prev_observed.get("rounds_total") == 1:
            previous_usage = prev_observed

    round_risk = start_effective_risk
    for _spawn_round in range(max(3, brief.max_inner_heal + 2)):
        tokens_before_round = execution_budget.new_tokens if execution_budget else 0
        usage_cursor = 0
        usage_frames: list[NormalizedEvent] = []
        measure_usage = partial(_execution_usage, adapter_kind=adapter_kind, semantics=budget_semantics,
                                is_resume=bool(resume_sid), previous=previous_usage)
        evidence_round: _PrefixCacheRound | None = None
        accepting = True
        breaker_snapshot.clear()
        budget_tracker.begin_round()
        reset_tool_dedupe = getattr(tracker, "reset_tool_dedupe", None)
        if callable(reset_tool_dedupe):
            reset_tool_dedupe()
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
        prior_round_span = (phase_state.get("verify_span_id") or phase_state.get("agent_span_id")
                            or phase_state.get("hydrate_span_id"))
        chan_span = None
        if use_decoupled_leases and not budget_exhausted_before_spawn:
            round_lease_timeout_s = min(lease_wait_timeout_s, max(0.0, rem_before_wait)) if rem_before_wait is not None else lease_wait_timeout_s
            budget_capped_lease_wait = rem_before_wait is not None and rem_before_wait < lease_wait_timeout_s
            chan_wait_start = time.monotonic()
            chan_span = phase_span("queue_wait", chan_wait_start, prior_round_span, ("verify", "agent_exec", "hydrate"))
            chan_slot, chan_waited_s = _wait_for_channel_lease(
                ledger, task_id=task_id, attempt=attempt, bucket_key=bucket_key,
                max_global=max_global, max_bucket=chan_limit, timeout_s=round_lease_timeout_s, lease_lost=lease_lost,
                max_parallel_writers=max_parallel_writers,
            )
            _span_finish(ledger, chan_span, time.monotonic(), outcome="ok" if chan_slot else "timeout")
            _untrack_span(phase_state, chan_span)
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
        if not budget_exhausted_before_spawn:
            if chan_slot is not None and set_channel_slot is not None:
                set_channel_slot(chan_slot)

            def _abort_after_channel_wait(
                detail: str, kind: FailureKind = FailureKind.CANCELLED,
            ) -> TaskExecutionResult:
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
                    failure_kind=kind,
                    failure_detail=detail,
                    **common_obs,
                )
                return finish_attempt(state=TaskState.INTERRUPTED, obs=obs)

            breaker_block = check_queued_breakers(lkey)
            if breaker_block:
                return _abort_after_channel_wait(breaker_block[1], breaker_block[0])
            if controlled_epoch and _spawn_round == 0:
                # Baseline checks and a queued channel wait separate card creation from dispatch.
                try:
                    unchanged = checkpoint_identity() == checkpoint_diff
                except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired):
                    unchanged = False
                if not unchanged:
                    common_obs["context"] = ContextObservation(
                        epoch_id=prev_epoch_id, epoch_reason="checkpoint_changed", requires_context_decision=True,
                    )
                    return _abort_after_channel_wait("Write checkpoint changed before fresh-epoch dispatch.")

        if use_decoupled_leases and not budget_exhausted_before_spawn and chan_slot is not None:
            post_chan_unmet = ledger.get_unmet_dependencies(task_id)
            if post_chan_unmet:
                return _abort_after_channel_wait(
                    f"Task '{task_id}' aborted after channel lease wait; unmet dependencies "
                    f"(must be accepted and integrated first): {post_chan_unmet}"
                )
            if ws.mode == "arena_view":
                try:
                    verify_arena_view(run_dir=run_dir, task_id=task_id, attempt=attempt, view=ws.work_dir)
                except WorkspaceSnapshotError as exc:
                    return _abort_after_channel_wait(f"Stale arena view: {exc}")
            elif brief.depends_on:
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
                elif ws.readonly_manifest is not None:
                    try:
                        seq = ledger.integrated_read_generation(task_row["run_id"], brief.depends_on)
                        verify_readonly_integration_view(
                            run_dir=run_dir, task_id=task_id, attempt=attempt, project_root=project_root,
                            source=Path(str(fresh_run_row.get("integration_worktree") or "")),
                            view=ws.work_dir, integration_seq=seq if seq is not None else -1,
                        )
                    except (WorkspaceSnapshotError, OSError, KeyError, ValueError, TypeError) as exc:
                        return _abort_after_channel_wait(f"Stale read-only integration view: {exc}")
                elif not is_git and not is_read_only:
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
        if arena_plan is not None:
            if _spawn_round and not fresh_fallback_round:
                arena_plan = replace(arena_plan, round_id=secrets.token_hex(16),
                                     prompt_sha256=hashlib.sha256(prompt_text.encode()).hexdigest())
            arena_view_ok = _arena_view_matches(arena_plan, run_dir, ws.work_dir)
            if not budget_exhausted_before_spawn and not arena_view_ok:
                return _abort_after_channel_wait("Stale arena delivery binding")
        stdin_receipt: StdinWriteReceipt | None = None
        fresh_fallback_round = False
        timed_out_reason = "timeout" if budget_exhausted_before_spawn else ""
        if timed_out_reason and timeout_triggered_ts is None:
            timeout_triggered_ts = time.monotonic()
        exit_code = -1
        sandbox_fast_fail = False
        rc0_sandbox_degraded = False
        last_message_file: Path | None = None
        pre_host_meta: dict[str, str] | None = None
        pre_stop_record: dict[str, Any] | None = None
        if sandbox_mode == SANDBOX_WORKTREE_UNCONFINED:
            with host_config_lock(paths.config_dir):
                pre_host_meta = snapshot_critical_host_metadata(project_root=host_root, paths=paths)
                pre_stop_record = read_stop_dispatch_record(paths)
        worker_error: Exception | None = None
        acp_result: ACPTurnResult | None = None
        io_state: _RoundIOState | None = None
        cli_process_started = False
        cli_process_spawned = False
        cli_resume_args_emitted = False
        prestart_lease_lost = False
        cli_exit_ts: float | None = None
        watchdog: Any = None
        agent_span_start = time.monotonic()
        if hasattr(ledger, "breaker_snapshot"):
            current = ledger.breaker_snapshot(tuple(breaker_snapshot))
            breaker_snapshot = {k: raw for k, raw in current.items() if raw == breaker_snapshot.get(k)}
        agent_span: str | None = None
        if not budget_exhausted_before_spawn:
            agent_span = phase_span("agent_exec", agent_span_start, chan_span or prior_round_span,
                                    ("queue_wait", "verify", "agent_exec", "hydrate"))
            phase_state["agent_span_id"] = agent_span
            phase_state["verify_span_id"] = None

        # Step 7a: Native `kimi acp` bidirectional JSON-RPC streaming bridge (with automatic CLI fallback)
        acp_remaining_s = 0.0
        pre_turn_fallback_reason: str | None = None
        acp_eligible = _kimi_acp_eligible(adapter_kind, agent.selected_binary, acp_disabled_for_attempt)
        if acp_eligible and not budget_exhausted_before_spawn:
            rem_pre_acp = _remaining_exec_budget_s()
            if rem_pre_acp is not None and rem_pre_acp <= 0.0:
                timed_out_reason, budget_exhausted_before_spawn = "timeout", True
        if acp_eligible and not budget_exhausted_before_spawn:
            assert agent.selected_binary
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
            acp_dispatched_state: dict[str, bool] = {"dispatched": False}
            tracker.acp_tool_times = {}
            acp_spawn_ts = time.monotonic()
            acp_extra_kwargs = _supported_kwargs(
                run_acp_turn,
                dispatched_state=acp_dispatched_state,
                use_pool=not receipts_enabled,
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

        # Kimi CLI cannot prove chunk reads. Keep the failed round for normal evidence publication.
        cli_pending = acp_result is None and worker_error is None and not lease_lost.is_set() and not budget_exhausted_before_spawn
        arena_chunk_cli_blocked = (
            cli_pending and adapter_kind == "kimi-code" and arena_plan is not None and arena_plan.mode == "chunks"
        )
        if arena_chunk_cli_blocked:
            assert arena_plan is not None
            arena_plan = replace(arena_plan, mode="unavailable", transport="kimi-cli",
                                 admission_reason="arena_chunk_transport_unavailable")
            arena_observer = None  # Never inherit receipts from an earlier ACP round.
            arena_transport_ok = arena_view_ok = False
        elif pre_turn_fallback_reason is not None and not lease_lost.is_set():
            if is_read_only and resume_sid:
                return reject_invocation(
                    FailureKind.PERMISSION_BLOCKED,
                    "Refusing to downgrade read-only Kimi ACP session resume to CLI -S without --agent-file "
                    f"({pre_turn_fallback_reason}).",
                )
            acp_disabled_for_attempt = True
            s8a_ok, s8a_unavail = s8a_capability(is_acp=False)
            s8a_active = s8a_active and s8a_ok
            if selfcheck_portal:
                selfcheck_portal.isolated = False
                if receipts:
                    receipts.issued = None
            acp_fallback_reason = pre_turn_fallback_reason
            append_logs = True

        # Step 7b: Standard CLI child inside OS Process-Tree Job Object + Event Activity Watchdog
        cli_remaining_s = 0.0
        if cli_pending and not arena_chunk_cli_blocked:
            rem_pre_cli = _remaining_exec_budget_s()
            if rem_pre_cli is not None and rem_pre_cli <= 0.0:
                timed_out_reason, budget_exhausted_before_spawn = "timeout", True
        if cli_pending and not arena_chunk_cli_blocked and not lease_lost.is_set() and not budget_exhausted_before_spawn:
            budget_now = time.monotonic()
            if exec_budget_start is None:
                exec_budget_start = budget_now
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
            _update_env_case_aware(spec.env, hydration.extra_env)
            if rejected := check_invocation_effort(spec, round_risk):
                assert not isinstance(rejected, str)
                return rejected
            # Codex reads the raw prompt from stdin. Fill an omitted payload before
            # dispatch so the writer must still prove delivery of this round's bytes.
            if arena_plan is not None and adapter_kind == "codex" and spec.stdin_bytes == b"":
                spec.stdin_bytes = prompt_text.encode("utf-8")
            if s8a_active:
                ev_state_dir: Path | None = None
                with suppress(OSError, ValueError):
                    ev_state_dir = create_isolated_evidence_root(
                        forbidden_roots=(paths.data_dir, paths.cache_dir, paths.config_dir, project_root, ws.work_dir)
                    )
                    preparation.callback(cleanup_evidence_state_dir, ev_state_dir)
                evidence_round = _EvidenceRound(
                    ledger, run_id, task_id, attempt, active_epoch_id, brief, protected, evidence_tree_key(ws.work_dir),
                    get_run_checkpoint_epoch(paths, run_id),
                    delivered if prompt_text == initial_prompt_text and spec.stdin_bytes == prompt_text.encode() else [],
                    state_dir=ev_state_dir,
                    s8_a_unavailable_reason=s8a_unavail,
                )
                spec.env["OH_BROS_EVIDENCE_ROUND"] = evidence_round.round_id
                if ev_state_dir is not None:
                    evidence_round.publish_isolated_state(confirmed=evidence_round.prompt)
                    if evidence_round.state_path is not None:
                        spec.env[EVIDENCE_STATE_ENV] = str(evidence_round.state_path)
            elif prefix_cache_enabled:
                evidence_round = _PrefixCacheRound(ledger, run_id, task_id, attempt, active_epoch_id, brief)
            if evidence_round is not None and prefix_cache_enabled and prefix and prompt_text == initial_prompt_text:
                evidence_round.prefix_cache_enabled = True
                evidence_round.prefix_sha256 = prefix_sha256
                evidence_round.prefix_bytes = prefix_bytes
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
                        evidence=evidence_round,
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
                            if execution_budget and token_cap and len(io_state.events) > usage_cursor:
                                batch = io_state.events[usage_cursor:]
                                usage_cursor += len(batch)
                                before = len(usage_frames)
                                usage_frames.extend(ev for ev in batch if (
                                    ev.input_tokens is not None or ev.output_tokens is not None
                                    or ev.kind in ("final", "error") or "usage" in (ev.raw or {})
                                    or _antigravity_step(ev.raw or {}) is not None
                                ))
                                if len(usage_frames) != before:
                                    execution_budget.new_tokens = tokens_before_round + measure_usage(usage_frames)[1]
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
                            last_semantic = getattr(watchdog, "last_semantic_at", None)
                            if last_semantic is None:
                                last_semantic = getattr(watchdog, "last_event_at", None)
                            if isinstance(last_semantic, (int, float)):
                                silent_s = now - last_semantic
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
                                if timeout_triggered_ts is None:
                                    timeout_triggered_ts = time.monotonic()
                                timed_out_reason = reason
                                mp.terminate_tree()
                                terminated_tree = True
                                break
                            poll_interval = 0.05 if selfcheck_portal is not None else 0.2
                            # Wake at the drain deadline while the child is still live. Do not
                            # turn a natural exit into a post-exit budget failure.
                            draining_since = budget_tracker.draining_started_at
                            if budget_decision.phase == "draining" and draining_since is not None:
                                drain_left = draining_since + budget_plan.drain_window_s - time.monotonic()
                                poll_interval = min(poll_interval, max(0.0, drain_left))
                            if getattr(time, "sleep", None) is not _REAL_TIME_SLEEP:
                                if not budget_tracker.abort_event.is_set():
                                    # An injected clock advances through its own sleep.
                                    time.sleep(poll_interval)
                            else:
                                budget_tracker.abort_event.wait(timeout=poll_interval)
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
                            if receipts_enabled and not terminated_tree:
                                mp.terminate_tree()
                                terminated_tree = True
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
                        if ((arena_plan is not None or prefix_cache_enabled) and mp.poll() is not None
                                and not any(reader.is_alive() for reader in (t_out, t_err))):
                            collect = getattr(mp, "collect_stdin_receipt", None)
                            if callable(collect):
                                stdin_receipt = collect()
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

        turn_exit_ts = cli_exit_ts if cli_exit_ts is not None else time.monotonic()
        prompt_dispatched = cli_attempted or acp_attempted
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
            if timed_out_reason and timeout_triggered_ts is None:
                timeout_triggered_ts = time.monotonic()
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
        agent_span_end = time.monotonic()
        if agent_span is not None:
            _record_tool_spans(
                ledger, run_id=run_id, task_id=task_id, attempt=attempt, parent_id=agent_span,
                intervals=io_state.tool_intervals if io_state else (),
                open_tools=list(io_state.tool_open.values()) if io_state else (),
                events=acp_result.events if acp_result else (), event_times=tracker.acp_tool_times,
                agent_start=agent_span_start, agent_end=agent_span_end, exit_ts=turn_exit_ts,
            )
            # Finish abnormal exits before any auto-resume or wrap-up. A zero exit can
            # still carry a provider error, so defer its outcome until classification.
            if timed_out_reason or worker_error or exit_code != 0 or tool_budget_aborted or lease_lost.is_set():
                _span_finish(ledger, agent_span, agent_span_end, outcome="timeout" if timed_out_reason else "error")
                _untrack_span(phase_state, agent_span)
                agent_span = None
        if acp_result is not None:
            round_usage = (
                acp_result.input_tokens,
                getattr(acp_result, "cached_input_tokens", None),
                acp_result.output_tokens,
                getattr(acp_result, "reasoning_output_tokens", None),
                acp_result.cost_usd,
            )
        else:
            round_usage = _extract_round_usage(
                events, adapter_kind=adapter_kind, is_resume=bool(resume_sid),
                prior_session_usage=prior_session_usage if resume_sid else None,
            )
            if adapter_kind == "antigravity":
                # Wrap-up and inner retries resume this round's session, even after a fresh start.
                prior_session_usage = _antigravity_snapshot(events)
        _accumulate_round_usage(common_obs, round_usage)
        execution_reason = None
        cold_u, round_n = measure_usage(events) if token_cap or controlled_epoch else (None, 0)
        if execution_budget and exec_budget_start is not None:
            # Fast exits and ACP can deliver the last usage frame after the final live poll.
            if acp_result is not None:
                round_n = acp_result.output_tokens or 0
            execution_budget.new_tokens = max(execution_budget.new_tokens, tokens_before_round + round_n)
            if token_cap and adapter_kind in ("codex", "antigravity"):
                previous_usage = (_antigravity_snapshot(events) if adapter_kind == "antigravity"
                                  else dict(zip(_ROUND_USAGE_FIELDS, round_usage, strict=True)))
            execution_reason = execution_budget.evaluate(elapsed_s=turn_exit_ts - exec_budget_start)
            if execution_reason and not sandbox_aborted and not sandbox_fast_fail:
                tool_budget_aborted = True
                tool_budget_detail = f"Execution budget exhausted ({execution_reason})"
                budget_tracker.mark_live_abort(execution_reason)
                if execution_reason == "hard_timeout":
                    timed_out_reason = "timeout"
                    if timeout_triggered_ts is None:
                        timeout_triggered_ts = turn_exit_ts
        if controlled_epoch and _spawn_round == 0:
            # This attempt starts at zero. Charge the entire first turn, including on failure.
            summary_payload["fresh_epoch_cold_start"] = (
                audit_fresh_epoch_cold_start(0, cold_u) if cold_u is not None
                else {"delta_u": None, "preset_n_savings": 0}
            )
            cold_audit_failed = _write_context_summary(attempt_dir, summary_payload) is None
        round_events: list[UsageEvent] = []
        prefix_transport_ok = bool(
            evidence_round is not None and evidence_round.prefix_cache_enabled and worker_error is None
            and cli_process_spawned and (not resume_sid or evidence_round.session == resume_sid)
            and _arena_cli_transport_ok(agent_transport, prompt_text, spec, attempt_dir, stdin_receipt, events)
        )
        # Explicit rollout requests need all-turn watermarks. With only implicit defaults,
        # respect a usage_v2 opt-out unless delivery actually needs an S8-C receipt.
        record_usage = perf_rollout.usage_v2 or evidence_enabled or prefix_transport_ok or (
            prefix_cache_requested and (
                "prefix_cache" in code_idx_cfg.model_fields_set or "evidence_delivery" in perf_rollout.model_fields_set
            )
        )
        if record_usage:
            if acp_result is None:
                round_events = record_round_usage_v2(
                    ledger, events, adapter_kind=adapter_kind, adapter=adapter, run_id=run_id, task_id=task_id,
                    attempt=attempt, lifecycle_id=str(run_row.get("lifecycle_id") or "").strip() or run_id,
                    phase_id=str(brief.role.value), session_id=session_id or resume_sid, is_resume=bool(resume_sid),
                    counter_epoch=active_epoch_id, round_label=f"round:{_spawn_round}",
                )
            else:
                round_events = record_acp_round_usage_v2(
                    ledger,
                    input_tokens=getattr(acp_result, "input_tokens", None),
                    cached_input_tokens=getattr(acp_result, "cached_input_tokens", None),
                    output_tokens=getattr(acp_result, "output_tokens", None),
                    reasoning_output_tokens=getattr(acp_result, "reasoning_output_tokens", None),
                    cost_usd=getattr(acp_result, "cost_usd", None),
                    adapter_kind=adapter_kind,
                    adapter=adapter,
                    run_id=run_id,
                    task_id=task_id,
                    attempt=attempt,
                    lifecycle_id=str(run_row.get("lifecycle_id") or "").strip() or run_id,
                    phase_id=str(brief.role.value),
                    session_id=session_id or resume_sid,
                    is_resume=bool(resume_sid),
                    counter_epoch=active_epoch_id,
                    round_label=f"acp_round:{_spawn_round}",
                )
        if evidence_round is not None:
            confirmed_manifest = evidence_round.close(round_events, transport_ok=prefix_transport_ok)
            if isinstance(evidence_round, _EvidenceRound):
                summary_payload["confirmed_manifest"] = confirmed_manifest
                _write_context_summary(attempt_dir, summary_payload)
        # A crash after this point must still persist the tokens already observed for this attempt.
        for token_key in ("input_tokens", "cached_input_tokens", "output_tokens", "reasoning_output_tokens", "cost_usd"):
            if common_obs.get(token_key) is not None:
                crash_context[token_key] = common_obs[token_key]
        caps = resolve_adapter_capabilities(adapter, transport=agent_transport)
        context_signal = caps.context_signal if caps else None
        context_observation = observe_context(
            events, agent_transport=agent_transport, previous=common_obs.get("context"),
            context_signal=context_signal, supports_history_proxy=bool(caps and caps.supports_history_proxy),
        )
        if context_observation is not None:
            common_obs["context"] = context_observation

        if arena_plan is not None:
            if not arena_chunk_cli_blocked:
                arena_plan = replace(arena_plan, transport=agent_transport)
            # Kimi CLI role=tool lacks the explicit exit status required for chunk proof.
            if agent_transport == "kimi-cli" and arena_plan.mode == "chunks":
                arena_plan = replace(arena_plan, mode="unavailable")
            if acp_result is not None:
                proof = acp_result.prompt_receipt
                confirmed = bool(proof and proof.confirms(acp_result.session_id, prompt_text))
                write_proof = asdict(proof) if proof else None
            else:
                confirmed = cli_process_spawned and _arena_cli_transport_ok(
                    agent_transport, prompt_text, spec, attempt_dir, stdin_receipt, events,
                )
                write_proof = asdict(stdin_receipt) if stdin_receipt else None
            confirmed = (confirmed and arena_plan.prompt_sha256 == hashlib.sha256(prompt_text.encode()).hexdigest()
                         and len(prompt_text.encode()) <= arena_limit and _arena_view_matches(arena_plan, run_dir, ws.work_dir))
            observer = ArenaDeliveryObserver(arena_plan, ws.work_dir, session_id or "")
            if arena_observer is not None:
                resume_confirmed = acp_result.session_resume_hit if acp_result else cli_resume_args_emitted
                confirmed = bool(confirmed and arena_transport_ok and resume_confirmed and resume_sid
                                 and resume_sid == session_id == arena_observer.session_id
                                 and _context_allows_same_session_resume(context_observation))
                if confirmed:
                    observer.inherit(arena_observer)
            else:
                confirmed = confirmed and bool(arena_content) and arena_content in prompt_text
            for event in events:
                raw = event.raw or {}
                if ((event.session_id and event.session_id != session_id)
                        or any(re.search(r"compact|context[_ .-]?(lost|reset|truncated)", str(raw.get(k, "")), re.I)
                               for k in ("type", "subtype", "event", "sessionUpdate"))):
                    confirmed = False
                observer.observe(event)
            arena_transport_ok = confirmed
            arena_observer = observer
            arena_rounds.append({"round_key": arena_plan.round_key, "prompt_sha256": arena_plan.prompt_sha256,
                                 "write_receipt": write_proof,
                                 "transport": arena_plan.transport, "transport_ok": confirmed, "session_id": session_id})

        if pre_host_meta is not None:
            with host_config_lock(paths.config_dir):
                post_host_meta = snapshot_critical_host_metadata(project_root=host_root, paths=paths)
                post_stop_record = read_stop_dispatch_record(paths)
            if host_tampered := diff_critical_host_metadata(
                pre_host_meta,
                post_host_meta,
                before_stop_record=pre_stop_record,
                after_stop_record=post_stop_record,
            ):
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
            and _context_allows_same_session_resume(context_observation)
            and not _task_is_intent_stale_now()
        ):
            if agent_span is not None:
                _span_finish(ledger, agent_span, agent_span_end, outcome="timeout")
                _untrack_span(phase_state, agent_span)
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
        preserve_budget_report = tool_budget_aborted and not execution_reason and is_valid_structured_report(final_text)
        if (
            is_read_only
            and tool_budget_aborted
            and not timed_out_reason
            and not sandbox_fast_fail
            and not sandbox_aborted
            and not lease_lost.is_set()
            and not preserve_budget_report
            and bool(session_id)
            and _adapter_supports_resume(adapter, agent, session_id)
            and remaining_wall_s > 0.0
            and budget_wrapup_count == 0
            and (execution_budget is None or remaining_wall_s >= execution_budget.MIN_WRAPUP_S)
        ):
            budget_wrapup_count += 1
            budget_tracker.wrapup_attempted = True
            budget_tracker.wrapup_failure_reason = None
            wrapup_prompt = (_BUDGET_WRAPUP_PROMPT.replace("TOOL BUDGET", "EXECUTION BUDGET")
                             if execution_reason else _BUDGET_WRAPUP_PROMPT)
            wrap_effort = _wrapup_effort(agent, model_slug, task_row.get("effort"), risk=round_risk)
            wrapup_dir = attempt_dir / "wrapup"
            try:
                wrapup_dir.mkdir(parents=True, exist_ok=True)
            except OSError:
                pass
            wrapup_events_file = wrapup_dir / "events.ndjson"
            wrapup_stderr_file = wrapup_dir / "stderr.log"
            wrap_chan_slot: str | None = None
            wrapup_allowed = True
            wrapup_build_error = False
            wrapup_run_error = False
            wrapup_deadline_exhausted = False
            wrapup_lease_unavailable = False
            wrap_span = None
            if use_decoupled_leases:
                # The main round already released its channel lease before verification; acquire a
                # fresh one so the read-only wrap-up turn cannot bypass the model-channel quota.
                wrap_wait_timeout_s = min(
                    lease_wait_timeout_s, 45.0, max(0.0, remaining_wall_s)
                )
                wrap_wait_start = time.monotonic()
                wrap_span = phase_span("queue_wait", wrap_wait_start, phase_state.get("agent_span_id"), ("agent_exec",))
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
                _span_finish(ledger, wrap_span, time.monotonic(), outcome="ok" if wrap_chan_slot else "timeout")
                _untrack_span(phase_state, wrap_span)
                total_waited_s = round(total_waited_s + wrap_waited_s, 3)
                common_obs["queue_waited_s"] = total_waited_s
                if wrap_chan_slot is None or lease_lost.is_set():
                    if wrap_chan_slot is not None:
                        ledger.release_lease(wrap_chan_slot)
                        wrap_chan_slot = None
                    wrapup_allowed = False
                    if wrap_chan_slot is None and not lease_lost.is_set():
                        wrapup_lease_unavailable = True
                elif set_channel_slot is not None:
                    set_channel_slot(wrap_chan_slot)
            if wrapup_allowed:
                wrap_lkey = liveness_breaker_key(
                    agent.agent_id, agent.version, model_slug or agent.default_model, wrap_effort,
                )
                breaker_block = check_queued_breakers(wrap_lkey)
                if breaker_block:
                    if release_channel_slot is not None:
                        release_channel_slot()
                    elif wrap_chan_slot is not None:
                        ledger.release_lease(wrap_chan_slot)
                    budget_tracker.wrapup_failure_detail = breaker_block[1][:400]
                    obs = _observed(
                        agent_id=agent.agent_id, family=agent.family, cwd=str(ws.work_dir), exit_code=exit_code,
                        duration_s=round(time.monotonic() - start_ts, 2),
                        failure_kind=breaker_block[0], failure_detail=breaker_block[1],
                        tool_budget=_current_tool_budget_observation(aborted=True), **common_obs,
                    )
                    return finish_attempt(state=TaskState.INTERRUPTED, obs=obs)
            wrapup_start_ts = time.monotonic()
            remaining_after_lease_s = float(brief.timeout_s) - (wrapup_start_ts - budget_origin)
            wrapup_timeout_s = _wrapup_timeout(remaining_after_lease_s)
            if lease_lost.is_set() or wrapup_timeout_s <= 0.0:
                wrapup_allowed = False
                if wrapup_timeout_s <= 0.0:
                    wrapup_deadline_exhausted = True
            wrapup_deadline = wrapup_start_ts + max(0.0, wrapup_timeout_s)

            def wrapup_lease_valid() -> bool:
                if execution_budget and not lease_lost.is_set():
                    for slot in (slot_id, wrap_chan_slot):
                        if slot and not ledger.refresh_lease(slot, lease_ttl_s=LEASE_TTL_S):
                            lease_lost.set()
                            break
                return not lease_lost.is_set()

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
            wrapup_exit_code: int | None = None
            wrapup_timed_out = ""
            wrapup_fence_aborted = False
            wrapup_usage: tuple[
                int | None, int | None, int | None, int | None, float | None
            ] = (None, None, None, None, None)
            wrap_io: _RoundIOState | None = None
            wrap_exit_ts: float | None = None
            wrap_error = ""
            tracker.acp_tool_times = {} if adapter_kind == "kimi-code" else None
            try:
                if execution_budget and wrapup_allowed and not execution_budget.claim_wrapup(
                    lease_valid=wrapup_lease_valid(), remaining_s=wrapup_deadline - time.monotonic(),
                ):
                    wrapup_allowed = False
                    wrapup_deadline_exhausted = not lease_lost.is_set()
                if not wrapup_allowed:
                    pass
                elif adapter_kind == "kimi-code":
                    try:
                        build_env_fn = getattr(adapter, "build_env", None)
                        if callable(build_env_fn):
                            wrapup_env = build_env_fn(
                                agent=agent,
                                effort=wrap_effort,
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
                    except Exception:
                        wrapup_build_error = True
                        wrapup_allowed = False
                        raise _WrapupSkipped
                    rem_before_spawn = wrapup_deadline - time.monotonic()
                    wrapup_fence.plan = replace(
                        wrapup_fence.plan, timeout_s=max(0.0, rem_before_spawn)
                    )
                    wrap_wd_extra = _supported_kwargs(
                        ActivityWatchdog,
                        effort=(wrap_effort or "high"),
                        buffers_tool_start=False,
                    )
                    wrapup_watchdog: Any = ActivityWatchdog(
                        total_timeout_s=max(0.0, rem_before_spawn),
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
                    if not wrapup_lease_valid() or time.monotonic() >= wrapup_deadline:
                        wrapup_allowed = False
                        if not lease_lost.is_set():
                            wrapup_deadline_exhausted = True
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
                        effort=wrap_effort,
                        resume_session_id=session_id,
                        watchdog=wrapup_watchdog,
                        tracker=tracker,
                        events_file=wrapup_events_file,
                        stderr_file=wrapup_stderr_file,
                        append_logs=False,
                        lease_lost=lease_lost,
                        **wrapup_acp_kwargs,
                    )
                    wrap_exit_ts = time.monotonic()
                    if wrap_res is None or getattr(wrap_res, "fallback_to_cli", False):
                        wrapup_run_error = True
                        wrap_error = getattr(wrap_res, "fallback_reason", "") or "ACP wrap-up unavailable"
                    else:
                        wrapup_events = list(wrap_res.events)
                        wrapup_stdout_chunks = [wrap_res.final_text] if wrap_res.final_text else []
                        wrapup_final_text = getattr(wrap_res, "final_text", "") or ""
                        wrapup_exit_code = int(getattr(wrap_res, "exit_code", -1))
                        wrapup_timed_out = str(getattr(wrap_res, "timed_out_reason", "") or "")
                        wrapup_fence_aborted = bool(
                            getattr(wrap_res, "tool_budget_aborted", False)
                        ) or wrapup_fence.abort_event.is_set()
                        if execution_budget and wrap_res.tool_use_count and not any(ev.kind == "tool_start" for ev in wrapup_events):
                            wrapup_fence.wrapup_tool_calls = max(wrapup_fence.wrapup_tool_calls, wrap_res.tool_use_count)
                        wrapup_usage = (
                            getattr(wrap_res, "input_tokens", None),
                            getattr(wrap_res, "cached_input_tokens", None),
                            getattr(wrap_res, "output_tokens", None),
                            getattr(wrap_res, "reasoning_output_tokens", None),
                            getattr(wrap_res, "cost_usd", None),
                        )
                else:
                    try:
                        wrap_spec = adapter.build_invocation(
                            agent=agent,
                            brief=effective_brief,
                            prompt_text=wrapup_prompt,
                            cwd=ws.work_dir,
                            attempt_dir=wrapup_dir,
                            model=task_row.get("model"),
                            effort=wrap_effort,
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
                    except Exception:
                        wrapup_build_error = True
                        wrapup_allowed = False
                        raise _WrapupSkipped
                    _update_env_case_aware(wrap_spec.env, hydration.extra_env)
                    if wrap_detail := check_invocation_effort(wrap_spec, round_risk, is_wrapup=True):
                        assert isinstance(wrap_detail, str)
                        wrapup_build_error = True
                        wrapup_allowed = False
                        wrap_error = wrap_detail
                        raise _WrapupSkipped
                    wrap_last_message_file = wrap_spec.last_message_file
                    rem_before_spawn = wrapup_deadline - time.monotonic()
                    wrapup_fence.plan = replace(
                        wrapup_fence.plan, timeout_s=max(0.0, rem_before_spawn)
                    )
                    wrap_wd_extra = _supported_kwargs(
                        ActivityWatchdog,
                        effort=(wrap_effort or "high"),
                        buffers_tool_start=bool(getattr(adapter, "buffers_tool_start", False)),
                    )
                    wrapup_watchdog = ActivityWatchdog(
                        total_timeout_s=max(0.0, rem_before_spawn),
                        tool_idle_timeout_s=float(brief.tool_idle_timeout_s),
                        reasoning_timeout_s=float(brief.reasoning_timeout_s),
                        **wrap_wd_extra,
                    )
                    if not wrapup_lease_valid() or time.monotonic() >= wrapup_deadline:
                        wrapup_allowed = False
                        if not lease_lost.is_set():
                            wrapup_deadline_exhausted = True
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
                            wrap_exit_ts = time.monotonic()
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
                        wrapup_events, adapter_kind=adapter_kind, is_resume=bool(session_id),
                        prior_session_usage=prior_session_usage if session_id else None,
                    )
                    if wrapup_fence.abort_event.is_set():
                        wrapup_fence_aborted = True
                if execution_budget and wrap_exit_ts is not None:
                    wrapup_lease_valid()
                    if wrap_exit_ts >= wrapup_deadline:
                        wrapup_timed_out = "timeout"
            except _WrapupSkipped:
                pass
            except Exception as exc:
                wrap_error = f"Wrap-up failed ({type(exc).__name__})"
                logger.debug("Read-only tool-budget wrap-up failed", exc_info=True)
                wrapup_run_error = True
                wrapup_fence_aborted = (
                    wrapup_fence_aborted or wrapup_fence.abort_event.is_set()
                )
            finally:
                if use_decoupled_leases and wrap_chan_slot is not None:
                    if release_channel_slot is not None:
                        release_channel_slot()
                    else:
                        ledger.release_lease(wrap_chan_slot)
            # Some ACP transports deliver a batch without observing it on the live fence.
            if not wrapup_fence.wrapup_tool_calls and wrapup_events:
                wrapup_fence.observe_frame(wrapup_events, adapter_kind=adapter_kind, buffers_tool_start=False)
            budget_tracker.wrapup_tool_calls = wrapup_fence.wrapup_tool_calls
            tool_use_count += budget_tracker.wrapup_tool_calls
            budget_tracker.wrapup_exit_code = wrapup_exit_code
            wrapup_valid_report = is_valid_structured_report(wrapup_final_text)
            wrapup_fence_aborted = wrapup_fence_aborted or bool(budget_tracker.wrapup_tool_calls)
            wrapup_completed = budget_tracker.wrapup_completed = (
                wrapup_exit_code == 0 and not wrapup_run_error and not wrapup_fence_aborted
                and not wrapup_timed_out and not lease_lost.is_set() and wrapup_valid_report
            )
            reason = budget_tracker.wrapup_failure_reason = _wrapup_failure_reason(
                completed=wrapup_completed,
                lease_lost=lease_lost.is_set(),
                deadline_exhausted=wrapup_deadline_exhausted,
                lease_unavailable=wrapup_lease_unavailable,
                build_error=wrapup_build_error,
                run_error=wrapup_run_error,
                wrapup_tool_violation=wrapup_fence_aborted,
                timed_out=bool(wrapup_timed_out),
                exit_code=wrapup_exit_code,
                valid_report=wrapup_valid_report,
            )
            if reason:
                budget_tracker.wrapup_failure_detail = (wrap_error or {
                    "lease_lost": "Concurrency lease lost during wrap-up",
                    "deadline_exhausted": "No wall time left for wrap-up",
                    "lease_unavailable": "No channel lease available for wrap-up",
                    "build_error": "Could not build wrap-up invocation",
                    "run_error": "Wrap-up did not return an exit code",
                    "wrapup_tool_violation": "Tool call prohibited during read-only wrap-up",
                    "timeout": f"Wrap-up timeout: {wrapup_timed_out}",
                    "invalid_report": "Wrap-up did not return a valid structured report",
                }.get(reason, f"Wrap-up exited with code {wrapup_exit_code}"))[:400]
            else:
                final_text = wrapup_final_text
            if wrapup_allowed:
                wrap_agent_end = time.monotonic()
                agent_exec_s = _non_neg_s(agent_exec_s + _non_neg_s(wrap_agent_end - wrapup_start_ts))
                phase_state["agent_exec_s"] = agent_exec_s
                wrap_agent_span = phase_span(
                    "agent_exec" if budget_tracker.wrapup_tool_calls else "agent_wrapup",
                    wrapup_start_ts, wrap_span or phase_state.get("agent_span_id"), ("queue_wait", "agent_exec"),
                )
                phase_state["agent_span_id"] = wrap_agent_span
                _span_finish(ledger, wrap_agent_span, wrap_agent_end,
                             outcome="ok" if wrapup_completed else "timeout" if wrapup_timed_out else "error")
                _untrack_span(phase_state, wrap_agent_span)
                _record_tool_spans(
                    ledger, run_id=run_id, task_id=task_id, attempt=attempt,
                    parent_id=wrap_agent_span, intervals=wrap_io.tool_intervals if wrap_io else (),
                    open_tools=list(wrap_io.tool_open.values()) if wrap_io else (),
                    events=() if wrap_io else wrapup_events, event_times=tracker.acp_tool_times,
                    agent_start=wrapup_start_ts, agent_end=wrap_agent_end, exit_ts=wrap_exit_ts,
                )
                _accumulate_round_usage(common_obs, wrapup_usage)
                if record_usage:
                    if wrap_io is not None:
                        record_round_usage_v2(
                            ledger, wrapup_events, adapter_kind=adapter_kind, adapter=adapter, run_id=run_id,
                            task_id=task_id, attempt=attempt, lifecycle_id=str(run_row.get("lifecycle_id") or "").strip() or run_id,
                            phase_id=str(brief.role.value), session_id=session_id, is_resume=bool(session_id),
                            counter_epoch=active_epoch_id, round_label=f"wrapup:{budget_wrapup_count}",
                        )
                    elif wrapup_usage is not None:
                        w_in, w_cached, w_out, w_reason, w_cost = wrapup_usage
                        record_acp_round_usage_v2(
                            ledger,
                            input_tokens=w_in,
                            cached_input_tokens=w_cached,
                            output_tokens=w_out,
                            reasoning_output_tokens=w_reason,
                            cost_usd=w_cost,
                            adapter_kind=adapter_kind,
                            adapter=adapter,
                            run_id=run_id,
                            task_id=task_id,
                            attempt=attempt,
                            lifecycle_id=str(run_row.get("lifecycle_id") or "").strip() or run_id,
                            phase_id=str(brief.role.value),
                            session_id=session_id,
                            is_resume=bool(session_id),
                            counter_epoch=active_epoch_id,
                            round_label=f"acp_wrapup:{budget_wrapup_count}",
                        )
                for token_key in _ROUND_USAGE_FIELDS:
                    if common_obs.get(token_key) is not None:
                        crash_context[token_key] = common_obs[token_key]
                if context_observation is not None:
                    context_observation = observe_context(
                        wrapup_events, agent_transport=agent_transport, previous=context_observation, wrapup=True,
                        context_signal=context_signal, supports_history_proxy=bool(caps and caps.supports_history_proxy),
                    )
                    common_obs["context"] = context_observation
            if (
                reason and context_observation is not None and ctx_cfg.mode == "enforce"
                and context_observation.pressure_state in ("high", "critical")
                and (context_observation.confidence in HIGH_CONFIDENCE_SOURCES or reason == "timeout")
            ):
                context_observation = context_observation.model_copy(update={
                    "requires_context_decision": True,
                    "epoch_reason": context_observation.epoch_reason or f"wrapup_failed_{reason}",
                })
                common_obs["context"] = context_observation
        assistant_text = final_text
        messages = assistant_text or "\n".join(
            ev.text for ev in events if ev.kind in ("final", "message") and ev.text
        )
        tool_degraded = bool(messages) and detect_tool_degraded(messages)
        # Never fall back to a raw (possibly 8 MB NDJSON) stdout dump. Before classification we only
        # know whether the round timed out; the summary is rebuilt once the failure kind is known.
        if preserve_budget_report:
            report_text = final_text
        elif wrapup_completed:
            report_text = final_text + (_BUDGET_WRAPUP_NOTE.replace("Tool budget", "Execution budget")
                                        if execution_reason else _BUDGET_WRAPUP_NOTE)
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
        if arena_chunk_cli_blocked:
            failure_kind = FailureKind.TOOL_DEGRADED
            failure_detail = "Kimi CLI cannot verify arena chunk reads. Retry with Kimi ACP or reroute the judge."
        elif (sandbox_fast_fail or (not timed_out_reason and sandbox_aborted)) and not tool_budget_aborted:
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
                classify_failure, event_errors=list(event_errors), tool_outputs=tool_outputs,
                transport_error=any(e.transport_error for e in events if e.kind == "error"),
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

        if agent_span is not None:
            _span_finish(ledger, agent_span, agent_span_end,
                         outcome="ok" if failure_kind == FailureKind.NONE else "error")
            _untrack_span(phase_state, agent_span)

        # Rebuild once the failure kind is known so a timeout/crash report is a bounded parsed
        # summary (<=16 KiB) instead of a huge raw stream; successful final text stays byte-identical.
        if not wrapup_completed and not preserve_budget_report:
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
                _cleanup_windows_ps_transcripts()
                # Read-only clean-workspace gate: the fallback must never start on a dirty worktree.
                # Never revert here; the untouched Step 8/9 path remains the single fail-closed source
                # of truth for frozen tampering, reparse/head moves and revert evidence.
                try:
                    fallback_obs = _observe_workspace()
                except (WorkspaceSnapshotError, OSError, ValueError):
                    fallback_blocked = True
                else:
                    copied_set = set(hydration.copied_env_files) | ({staged_ac.name} if staged_ac else set())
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
                ctx_machine.reset_for_fresh_epoch(next_epoch_id=active_epoch_id)
                common_obs.pop("context", None)
                prompt_text = initial_prompt_text
                if budget_plan.enabled:
                    fallback_guidance = _current_budget_guidance(compact=True)
                    if fallback_guidance.strip():
                        prompt_text = f"{prompt_text.rstrip()}\n\n{fallback_guidance.strip()}"
                if arena_plan is not None:
                    delivery_id = secrets.token_hex(16)
                    ws.work_dir = _arena_workspace(delivery_id, arena_parts).work_dir
                    arena_plan = replace(
                        arena_plan, delivery_id=delivery_id, round_id=secrets.token_hex(16), view_id=ws.work_dir.name,
                        prompt_sha256=hashlib.sha256(prompt_text.encode()).hexdigest(),
                    )
                    if arena_plan.mode != "unavailable":
                        fallback_plan = admit_prompt(arena_plan, prompt_text, budget_plan, fresh=True)
                        if fallback_plan.mode == "unavailable":
                            # The extra guidance may push a previously admitted prompt over its limit.
                            prompt_text = initial_prompt_text
                            fallback_plan = admit_prompt(arena_plan, prompt_text, budget_plan, fresh=True)
                        arena_plan = replace(fallback_plan, prompt_sha256=hashlib.sha256(prompt_text.encode()).hexdigest())
                    arena_observer = None
                    arena_transport_ok = False
                    arena_rounds.clear()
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

        with selfcheck_lock:
            accepting = False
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
                assert timeout_triggered_ts is not None
                salvage_join_s = 0.0
                if not _clean_timeout_worktree(ws):
                    salvage_join_s = max(0.0, 4.0 - (time.monotonic() - timeout_triggered_ts))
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

        raw_task_family = task_row.get("family")
        routed_family = str(raw_task_family or agent.family)
        strict_provenance = bool(
            brief.review_target or brief.exclude_families or brief.access == AccessMode.WRITE
            or (brief.competing_group or "").strip()
        )
        persisted = task_row.get("author_families_json")
        if isinstance(persisted, str):
            try:
                persisted = json.loads(persisted)
            except (TypeError, ValueError, RecursionError):
                persisted = None
        author_family_sources: list[str] = []
        if strict_provenance and (
            not isinstance(persisted, list)
            or not validate_reviewer_families(persisted)[1]
            or not validate_reviewer_families([raw_task_family, agent.family])[1]
            or not validate_reviewer_families(brief.carried_author_families)[1]
            or not validate_reviewer_families(carried_binding_families)[1]
        ):
            author_family_sources.append("unknown")
        if brief.handoff_mode == "carry_diff":
            author_family_sources.extend(extract_task_author_families(task_row))
        elif isinstance(persisted, list):
            # `clean_base` ignores stale `result_json`; `record_decision` reset the persisted list.
            author_family_sources.extend(f for f in persisted if isinstance(f, str))
        author_family_sources.extend(brief.carried_author_families)
        author_family_sources.extend(carried_binding_families or [])
        author_family_sources.extend((routed_family, agent.family))
        observed_author_families = sorted(
            {f.strip().casefold() for f in author_family_sources if isinstance(f, str) and f.strip()}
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
                persist_attempt_risk(sc_rt.events)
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
            result = finish_attempt(state=final_state, obs=observed, claimed=claimed, defer_refresh=True)
            _refresh_run_mission(ledger, paths, run_dir, run_row, project_root, contract)
            return result

        # Step 8: Observe -> archive & auto-revert out-of-scope edits -> re-observe clean state!
        if receipts:
            _hold_candidate()
        portal_links = set(selfcheck_portal.reparse_violations if selfcheck_portal else ())
        if ws.mode != "direct" and not is_read_only:
            portal_links.update(portal_violations(ws.work_dir, scrub=True))
        if portal_links and receipts:
            receipts.issued = None
        _cleanup_windows_ps_transcripts()
        try:
            pre_obs = _observe_workspace()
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
        copied_set = set(hydration.copied_env_files) | ({staged_ac.name} if staged_ac else set())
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

        if capture_error := getattr(revert_res, "evidence_capture_error", None):
            # Preserve the isolated worker tree for recovery even for a disposable read attempt.
            ws.disposable = False
            ledger.set_task_paths(task_id, prompt_path=str(prompt_file), worktree_path=str(ws.work_dir))
            obs = _observed(
                agent_id=agent.agent_id, family=agent.family, cwd=str(ws.work_dir), exit_code=exit_code,
                duration_s=round(time.monotonic() - start_ts, 2), failure_kind=FailureKind.CRASH,
                failure_detail=f"Scope evidence capture failed: {capture_error}",
                revert_failures=revert_failures, reverted_patch_ref=revert_res.reverted_patch_ref, **common_obs,
            )
            return finish_attempt(state=TaskState.FAILED, obs=obs)

        try:
            if revert_res.reverted_files:
                _cleanup_windows_ps_transcripts()
            ws_obs = _observe_workspace() if receipts or revert_res.reverted_files or revert_failures else pre_obs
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
        portal_links.update(p for p in pre_obs.reparse_violations + ws_obs.reparse_violations if is_portal_path(p))
        ws_obs.reparse_violations = sorted(portal_links.union(ws_obs.reparse_violations))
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
        if (failure_kind == FailureKind.NONE or timeout_salvage_eligible) and all_checks and not revert_failures and not portal_links:
            checks_start = time.monotonic()
            ver_span = phase_span("verify", checks_start, phase_state.get("agent_span_id"), ("agent_exec", "hydrate"))
            phase_state["verify_span_id"] = ver_span
            ver_outcome = "ok"
            try:
                inputs = _step9_inputs(ws_obs)
                if (receipts and selfcheck_portal and selfcheck_portal.isolated and not (
                        observed_scope_violations or revert_res.reverted_files or ws_obs.scope_violations
                        or pre_obs.head_moved or ws_obs.head_moved or pre_obs.reparse_violations or ws_obs.reparse_violations
                        or portal_tampered_now or selfcheck_portal.integrity_errors or lease_lost.is_set())):
                    ver_summary = receipts.reusable(inputs)
                if ver_summary is None:
                    ver_summary = verify_with_frozen_overlay(**_supported_kwargs(verify_with_frozen_overlay, **vars(inputs)))
                else:
                    def recheck_receipt() -> None:
                        _hold_candidate()
                        if not receipts or receipts.reusable(inputs) is None:
                            raise ConflictError("Self-check candidate or verification inputs changed before commit")

                    before_commit = recheck_receipt
                if (not ver_summary.all_passed or ver_summary.test_tampering_detected
                        or ver_summary.overlay_errors or ver_summary.unrestored_artifacts):
                    ver_outcome = "error"
            except Exception:
                ver_outcome = "crash"
                raise
            finally:
                # Wall-clock span (not the sum of parallel check durations) is the honest phase duration.
                checks_span_s = _non_neg_s(time.monotonic() - checks_start)
                checks_s = _non_neg_s(checks_s + checks_span_s)
                phase_state["checks_s"] = checks_s
                _span_finish(ledger, ver_span, time.monotonic(), outcome=ver_outcome)
                _untrack_span(phase_state, ver_span)

        with selfcheck_lock:
            portal_tampered_now = portal_tampering_detected
            portal_tampered_files_now = set(portal_tampered_files)
        effective_tampering = bool((ver_summary and ver_summary.test_tampering_detected) or portal_tampered_now
                                   or (selfcheck_portal and selfcheck_portal.tampered))
        portal_errors = selfcheck_portal.integrity_errors if selfcheck_portal else []
        effective_tampered_files = sorted(
            set(ver_summary.tampered_files if ver_summary else []) | portal_tampered_files_now
        )
        has_overlay_integrity_error = bool(
            portal_errors or ver_summary is not None
            and (ver_summary.overlay_errors or ver_summary.unrestored_artifacts)
        )
        salvaged_from_timeout = bool(
            timeout_salvage_eligible and not effective_tampering and not has_overlay_integrity_error
        )

        claimed = parse_claimed_report(final_text)
        breaker_reason = failure_detail
        if portal_links:
            final_state = TaskState.FAILED
            failure_detail = f"Unsafe self-check portal: {', '.join(sorted(portal_links)[:5])}"[:400]
        elif budget_violations:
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
                    *portal_errors,
                    *[f"overlay_error={item}" for item in (ver_summary.overlay_errors if ver_summary else [])],
                    *[
                        f"unrestored_artifact={item}"
                        for item in (ver_summary.unrestored_artifacts if ver_summary else [])
                    ],
                ]
                failure_detail = (
                    "Frozen test overlay integrity failure: " + ", ".join(detail_parts[:5])
                )[:400]
        elif cold_audit_failed:
            final_state = TaskState.FAILED
            failure_detail = "Could not persist fresh-epoch cold-start usage."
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
            # careless accept), never a breaker failure (failure_kind stays NONE).
            final_state = TaskState.NEEDS_DECISION
        else:
            final_state = TaskState.SUCCEEDED

        # Step 10: Defer breaker writes until the ledger accepts this attempt.
        record_failure: Callable[[], Any] | None = None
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

        if arena_chunk_cli_blocked or failure_kind in (FailureKind.NONE, FailureKind.LEASE_TIMEOUT):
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
                record_failure = partial(breakers.record_failure, key=mkey, failure_kind=failure_kind, reason=breaker_reason)
        elif failure_kind in (FailureKind.IDLE_TIMEOUT, FailureKind.TIMEOUT):
            real_hang = wd_verdict in _MODE_LIVENESS_VERDICTS or wd_verdict in (
                "dead_reasoning_hang", "model_wait_no_progress", "sandbox_hang",
            )
            if (budget_exhausted_before_spawn or wd_verdict == "total_deadline"
                    or (salvaged_from_timeout and ver_summary is not None and ver_summary.all_passed)
                    or (getattr(watchdog, "attribution", None) == "task_budget" and not real_hang)):
                pass
            elif wd_verdict in _MODE_LIVENESS_VERDICTS or (
                wd_verdict is None
                and failure_kind == FailureKind.IDLE_TIMEOUT
                and getattr(watchdog, "in_tool_call", False)
            ):
                record_failure = partial(breakers.record_failure, key=mkey, failure_kind=failure_kind, reason=breaker_reason)
            else:
                record_failure = partial(
                    breakers.record_liveness_strike, lkey, task_id,
                    failure_kind=failure_kind,
                    reason=breaker_reason,
                    cooldown_s=300.0,
                )
        elif model_specific:
            # A missing / unknown model must not take the whole channel down.
            record_failure = partial(
                breakers.record_failure,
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
                        adapter_kind=agent.adapter, paths=paths, channel=agent.provider_channel,
                        credential_paths=cred_paths or (agent.credential_fingerprint.paths if agent.account_fingerprint != "default" else None),
                        env_overrides=env_overrides,
                    ),
                )
            else:
                post_fp = agent.credential_fingerprint
            record_failure = partial(
                breakers.record_failure, key=ckey,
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
            persist_attempt_risk(rt_outcome.events)
            ratchet_seen_triggers.update(ev.trigger_id for ev in rt_outcome.events)
            persist_attempt_risk(ast_outcome.events)

        effective_risk_after_round = RiskLevel(
            ledger.get_effective_risk(task_id, default_risk=brief.risk.value)
        )
        if brief.risk == RiskLevel.CRITICAL:
            effective_risk_after_round = RiskLevel.CRITICAL
        round_risk = effective_risk_after_round
        cur_effort_norm = str(common_obs.get("effort") or "").strip().lower()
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

        if (
            not is_read_only and context_observation is not None and context_observation.requires_context_decision
            and final_state in (TaskState.FAILED, TaskState.INTERRUPTED)
            and failure_kind in (FailureKind.NONE, FailureKind.TIMEOUT, FailureKind.IDLE_TIMEOUT)
            and not (effective_tampering or has_overlay_integrity_error or budget_violations
                     or observed_scope_violations or revert_failures or revert_res.reverted_files
                     or pre_obs.reparse_violations or ws_obs.reparse_violations or pre_obs.head_moved or ws_obs.head_moved)
        ):
            final_state = TaskState.INTERRUPTED

        failed_checks = [c for c in ver_summary.checks if not c.passed] if ver_summary else []
        if (inner_heal_rounds < brief.max_inner_heal and not is_read_only and session_id
                and failure_kind not in (FailureKind.TIMEOUT, FailureKind.IDLE_TIMEOUT)
                and not salvaged_from_timeout
                and not tool_budget_aborted and budget_tracker.remaining_work_units() >= 8.0
                and "resume" in agent.capabilities and _adapter_supports_resume(adapter, agent, session_id) and not lease_lost.is_set() and time.monotonic() - budget_origin < brief.timeout_s
                and final_state == TaskState.FAILED and failure_kind == FailureKind.NONE and failed_checks
                and all(not is_launch_failure(c.exit_code, c.excerpt) and (is_clean_red_exit(c.exit_code, c.excerpt)
                        or (c.exit_code == 0 and c.mode == "expect_red")) for c in failed_checks)
                and ver_summary and not (effective_tampering or has_overlay_integrity_error
                                         or observed_scope_violations or pre_obs.reparse_violations or ws_obs.reparse_violations
                                         or pre_obs.head_moved or ws_obs.head_moved or revert_failures or budget_violations
                                         or revert_res.reverted_files)
                and not round_same_cause
                and not critical_inner_heal_blocked
                and _context_allows_same_session_resume(context_observation)
                and not _task_is_intent_stale_now()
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
        final_effective_risk = RiskLevel(ledger.get_effective_risk(task_id, default_risk=current_risk.value))
        persisted_ratchet_events = ledger.get_risk_ratchet(task_id)

        review_verdict = ""
        ac_delivery_digest = ""
        review_coverage_ok: bool | None = None
        uncovered_diff_files: list[str] = []
        review_read_files: list[str] = []
        replay_receipts: list[ReviewReplayReceipt] = []
        if brief.role == TaskRole.VERIFY_REVIEW:
            # Resolve relative CLI receipts against the reviewer's own worktree FIRST: an absolute
            # out-of-tree receipt can never masquerade as a read of the reviewed tree.
            review_read_files = _absolute_read_paths(extract_cli_read_files(events_file), ws.work_dir)
        arena_review = brief.role == TaskRole.VERIFY_REVIEW and parse_competing_group_target(brief.review_target) is not None
        if brief.role == TaskRole.VERIFY_REVIEW and not arena_review:
            cli_reads = review_read_files
            diff_truncated = pack_diff_truncated(review_meta)
            target_diff_files = parse_pack_file_list(review_meta, "target_diff_files")
            p0_p1_omitted = parse_pack_file_list(review_meta, "p0_p1_omitted_files")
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
                    reviewer_worktree=ws.work_dir if ws.mode == "git_worktree" else None,
                    reviewer_base_commit=ws.base_commit,
                    integration_state_id=review_meta.get("integration_state_id"),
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
            if review_meta.get("spec_truncated") == "true":
                intact = (pack_ref is not None and ac_body is not None
                          and ac_body == verified_ac_body(pack_ref, review_meta, run_id=str(task_row["run_id"])))
                received = False
                if intact and ac_body is not None:
                    if staged_ac is None:
                        received = (len(ac_body.encode()) <= AC_INLINE_BYTES
                                    and _escape_upstream_close("## Full Acceptance Criteria\n" + ac_body)
                                    in initial_prompt_text)
                    else:
                        received = ac_read_confirmed(staged_ac, cli_reads, ac_body, staged=True)
                review_kwargs.update(spec_truncated=True, ac_delivery_verified=received,
                                     ac_catalog=json.loads(review_meta["ac_catalog"]) if received else [])
                if received:
                    ac_delivery_digest = review_meta["ac_delivery_digest"]
            if "supports_tool_events" in inspect.signature(evaluate_review_evidence).parameters:
                review_kwargs["supports_tool_events"] = not isinstance(adapter, GenericCLIAdapter)
            review_ev = evaluate_review_evidence(final_text, **review_kwargs)
            review_verdict = review_ev.effective_verdict
            review_coverage_ok = review_ev.coverage_ok
            uncovered_diff_files = list(review_ev.uncovered_diff_files)
            if brief.review_target:
                review_declarative_ids = [
                    ac.id.strip()
                    for ac in review_declarative_criteria(brief, pack_has_ac_catalog=pack_has_ac_catalog)
                ]
                replay_start = time.monotonic()
                deadline = replay_deadline(budget_origin + brief.timeout_s)
                replay_span = phase_span("review_replay", replay_start, None, ("verify", "agent_exec"))
                outcome = "error"
                try:
                    replay_receipts = _bounded_review_replay(
                        replay_cited_frozen_checks, deadline=deadline, cancel=lease_lost,
                        observation_loader=integrator.collect_integration_observations,
                        diagnostics=liveness_diag, report=report_file,
                        task_id=task_id, attempt=attempt, review_observation_reuse=perf_rollout.review_observation_reuse,
                        run_id=run_id, review_target=brief.review_target, review_text=final_text,
                        findings=claimed.findings, review_verdict=review_verdict, review_meta=review_meta,
                        ledger=ledger, paths=paths, project_root=project_root, review_paths=brief.review_paths or None,
                        review_declarative_ids=review_declarative_ids,
                    )
                    outcome = "timeout" if "verification_pending" in liveness_diag else "ok"
                finally:
                    replay_end = time.monotonic()
                    phase_state["replay_s"] = _non_neg_s(replay_end - replay_start)
                    _span_finish(ledger, replay_span, replay_end, outcome=outcome)
                    _untrack_span(phase_state, replay_span)
                if "verification_pending" in liveness_diag or liveness_diag.get("review_replay_status") == "unlocated":
                    if final_state == TaskState.SUCCEEDED:
                        final_state = TaskState.NEEDS_DECISION
                    if review_verdict == "pass":
                        review_verdict = "unverified"
                if brief.review_target == "workspace_diff" and review_verdict == "pass":
                    if any(receipt.verdict == "contradicted" for receipt in replay_receipts):
                        review_verdict = "fail"
                    elif any(receipt.verdict == "inconclusive" for receipt in replay_receipts):
                        review_verdict = "unverified"
        phase_timings = _current_phase_timings()
        synced_intent_rev: int | None = None
        if prompt_dispatched and current_intent_rev > 0 and current_intent_rev > last_intent_rev:
            dispatched_session_id = session_id.strip() if isinstance(session_id, str) else ""
            new_session = bool(dispatched_session_id) and dispatched_session_id != prev_recorded_session_id
            if continuation_plan.session_action == "resume":
                can_sync_intent = not use_resume_delta and (final_state == TaskState.SUCCEEDED or new_session)
            else:
                # COALESCE retains the old session when a fresh dispatch emits no replacement.
                can_sync_intent = not prev_recorded_session_id or new_session
            if can_sync_intent:
                synced_intent_rev = current_intent_rev
        if final_state not in (TaskState.CANCELLED, TaskState.NEEDS_DECISION) and _task_is_intent_stale_now():
            run_now = ledger.get_run(run_id) if callable(getattr(ledger, "get_run", None)) else None
            now_rev = int((run_now or {}).get("intent_revision") or current_intent_rev)
            if _has_stopping_intent_since(run_dir, after_rev=current_intent_rev, current_rev=now_rev):
                final_state = TaskState.NEEDS_DECISION
                failure_detail = (
                    f"Run intent_revision changed ({current_intent_rev} -> {now_rev}) "
                    f"with tighten/supersede during attempt; {failure_detail}"
                )[:400]
                record_failure = None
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
            integration_state_id=review_meta.get("integration_state_id") or None,
            spec_digest=review_meta.get("spec_digest", ""),
            contract_sha256=str(review_meta.get("contract_sha256") or ""),
            review_policy_digest=str(review_meta.get("review_policy_digest") or ""),
            review_verdict=review_verdict,
            review_coverage_ok=review_coverage_ok,
            ac_delivery_digest=ac_delivery_digest,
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
            overlay_errors=portal_errors + list(getattr(ver_summary, "overlay_errors", []) or []),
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
        if arena_review:
            evaluation = None
            if arena_observer is not None and arena_plan is not None:
                evaluation = arena_observer.evaluate_delivery(
                    transport_ok=arena_transport_ok, view_verified=arena_view_ok,
                    post_run_chunks_intact=_arena_view_matches(arena_plan, run_dir, ws.work_dir),
                )
                payload = {**asdict(arena_plan), **asdict(evaluation), "rounds": arena_rounds,
                           "arena_delivery_digest": evaluation.delivery_digest}
                write_text_atomic(attempt_dir / "arena_delivery.json", json.dumps(payload, ensure_ascii=False))
            _stamp_arena_review(brief, final_text, review_meta, observed, evaluation)
        result = finish_attempt(
            state=final_state,
            obs=observed,
            claimed=claimed,
            defer_refresh=True,
            synced_intent_revision=synced_intent_rev,
            expected_intent_revision=current_intent_rev,
            cache_hits=(
                dict(ver_summary.cache_hits)
                if ver_summary is not None and getattr(ver_summary, "cache_hits", None)
                else None
            ),
        )

        if result.state == TaskState.NEEDS_DECISION and final_state != TaskState.NEEDS_DECISION:
            record_failure = None
        try:
            if record_failure is not None:
                record_failure()
            elif failure_kind == FailureKind.NONE:
                if disable_shell_tools or rc0_sandbox_degraded:
                    breaker_snapshot.pop(mkey, None)
                if account_key in breaker_snapshot and (
                    task_row.get("account_fingerprint") not in (None, agent.account_fingerprint)
                    or not matching_account_failure(agent, bucket_key, breaker_snapshot)
                ):
                    del breaker_snapshot[account_key]
                if hasattr(ledger, "close_unchanged_breakers"):
                    # Exact row CAS also protects same-timestamp and deleted records.
                    ledger.close_unchanged_breakers(breaker_snapshot)
                else:
                    for key in breaker_snapshot:
                        breakers.record_success(
                            key, **_supported_kwargs(breakers.record_success, expected_opened_at=expected_opened[key])
                        )
        except sqlite3.Error:
            logger.warning("Could not update circuit breaker after committing %s attempt %s", task_id, attempt, exc_info=True)

        _refresh_run_mission(ledger, paths, run_dir, run_row, project_root, contract)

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


share_legacy_bindings(__name__, snapshot_evidence, (
    "_bounded_filtered_snapshot_hashes",
    "_observe_bounded_non_git_workspace",
    "copy_tree_without_links",
    "preflight_snapshot_budget",
    "_read_regular_file_bytes_bounded",
    "_win32_final_path_for_fd",
    "_sha256_regular_file_nofollow_bounded",
    "is_reparse_or_symlink",
    "IS_WINDOWS",
    "write_text_atomic",
))
