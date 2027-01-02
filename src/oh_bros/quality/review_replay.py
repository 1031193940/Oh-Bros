"""P0-3 C2: scoped frozen-check replay for cited review criteria.

Reviewers may cite acceptance-criterion IDs, but the host never executes reviewer-supplied argv.
Replay resolves each cited ID against a host-approved catalog (project contract + stored task
acceptance criteria) and runs ONLY those commands, bound to the exact reviewed state
``(state_id, spec_digest, diff_sha256)`` read from the blind-review pack metadata.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import subprocess
import tempfile
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, Literal

from pydantic import ValidationError

from oh_bros import ports
from oh_bros.check_rules import is_virtual_read_uri, strip_read_line_range
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    CheckKind,
    CheckMode,
    ParsedFinding,
    ReviewReplayReceipt,
    TaskBrief,
    normalize_task_profile,
)
from oh_bros.paths import OhBrosPaths
from oh_bros.quality.baseline import (
    TIMEOUT_EXIT_CODE,
    capture_tree_state,
    check_remaining,
    is_launch_failure,
    restore_tree_state,
    run_trusted_check_command,
)
from oh_bros.quality.blind_review import (
    _SKIP_DIRS,
    _visible,
    compute_contract_sha256,
    compute_live_workspace_diff_sha256,
    compute_patch_diff_sha256,
    compute_spec_digest,
    parse_blind_review_pack_metadata,
    reconstruct_ac_bindings,
    resolve_required_frozen_paths_for_check,
)
from oh_bros.quality.replay_import_guard import (
    build_isolated_pythonpath,
    command_bypasses_import_guard,
    command_invokes_python,
    create_replay_import_guard,
)
from oh_bros.quality.review_pack_meta import (
    is_safe_criterion_id,
    parse_ac_catalog_state,
    parse_ac_check_map_state,
    parse_approved_check_specs_state,
    parse_approved_checks_state,
)
from oh_bros.quality.report_parser import _SECTION_RE, _extract_sections, _mask_fenced_blocks
from oh_bros.quality.review_orchestrator import (
    _complete_finding_parse, extract_cited_criterion_ids, extract_failing_finding_criterion_ids,
)
from oh_bros.quality.verifier import (
    _replay_env,
    classify_check_kind,
    is_clean_red_exit,
    resolve_check_mode,
    resolve_freeze_dir,
    verify_with_frozen_overlay,
)
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.isolation import (
    WorkspaceSnapshotError,
    _remove_readonly_copy,
    _run_git,
    _same_or_contains_root,
    _verify_snapshot_manifest,
    copy_tree_without_links,
    is_reparse_or_symlink,
    preflight_snapshot_budget,
    snapshot_directory_hashes,
)
from oh_bros.workspace.project_contract import (
    ProjectContract,
    compute_review_policy_digest,
    load_project_contract,
)
from oh_bros.workspace.scope_lock import scopes_overlap

_DEFAULT_RUN_TRUSTED_CHECK = run_trusted_check_command
_REPLAY_TIMEOUT_S = 120.0
_MAX_APPROVED_PASS_CHECKS = 5
_MAX_UNKNOWN_CRITERIA = 10
_ReplayItemKind = Literal["executable", "unknown", "ambiguous"]
_READ_TOOL_NAMES = frozenset(
    {"read", "read_file", "view_file", "view_file_outline", "view_code_item", "get_file_content"}
)
_READ_PATH_KEYS = ("file_path", "path", "Path", "AbsolutePath", "target_file")
_TOOL_ARG_KEYS = ("input", "args", "arguments", "rawInput", "raw_input", "parameters")
_ACP_TOOL_TYPES = frozenset({"tool_call", "tool_call_update"})
_OMP_TRANSCRIPT_TYPES = frozenset({"message_start", "message_update", "message_end", "turn_end", "agent_end"})
_EXPLICIT_NON_READ_KINDS = frozenset({"execute", "edit", "write", "delete", "bash", "shell"})
_READ_TITLE_PREFIXES = ("read ", "view ")
# Tool-call lifecycle events: a read path is credited ONLY after a clean completion.
_TOOL_START_TYPES = frozenset(
    {
        "item.started",
        "tool_start",
        "tool_call_start",
        "tool_call_started",
        "tool_use_start",
        "content_block_start",
    }
)
_TOOL_END_TYPES = frozenset(
    {
        "item.completed",
        "tool_end",
        "tool_call_end",
        "tool_call_completed",
        "tool_use_end",
        "tool_completed",
        "tool_finished",
        "content_block_stop",
    }
)
_TOOL_UPDATE_TYPES = frozenset({"item.updated", "tool_call_update", "tool_updated", "content_block_delta"})
_FAILURE_STATUSES = frozenset(
    {"failed", "failure", "error", "errored", "denied", "cancelled", "canceled", "rejected", "aborted"}
)
_PENDING_STATUSES = frozenset(
    {"pending", "in_progress", "in-progress", "running", "queued", "started", "starting"}
)
_COMPLETED_STATUSES = frozenset({"completed", "complete", "success", "succeeded", "done", "ok", "finished"})
_CALL_ID_KEYS = (
    "toolCallId",
    "tool_call_id",
    "callId",
    "call_id",
    "toolUseId",
    "tool_use_id",
    "itemId",
    "item_id",
    "id",
)
_CHECK_MODES = frozenset({"must_pass", "red_to_green", "expect_red", "no_regression"})
_UNKNOWN_CRITERION_EXCERPT = "criterion_id not in approved frozen catalog"
_AMBIGUOUS_CRITERION_EXCERPT = "criterion_id is ambiguous between blind AC label and approved check"
_INVALID_CHECK_METADATA_EXCERPT = "approved check metadata is invalid"
_REPLAY_SCOPE_BINDING_EXCERPT = "replay_paths scope could not be verified against frozen paths"
_STALE_PREFIX = "stale review target binding"
_FROZEN_SNAPSHOT_MISSING_EXCERPT = "frozen-test snapshot missing or unreadable"
_BINDING_CRITERION_ID = "workspace_diff:binding"
# Directories never copied into the isolated `workspace_diff` replay tree (build/cache state that is
# not reviewed source and would only slow the copy or expose writable environment state).
_ISOLATED_REPLAY_SKIP_DIRS_CASEFOLD = frozenset(
    name.casefold()
    for name in (
        ".git",
        ".venv",
        "node_modules",
        "__pycache__",
        ".pytest_cache",
        ".mypy_cache",
        ".ruff_cache",
        ".tox",
        ".nox",
    )
)
# Git commit SHAs are 40 (SHA-1) or 64 (SHA-256) hex chars; short refs may be as short as 7.
_GIT_STATE_RE = re.compile(r"^[0-9a-fA-F]{7,64}$")


def parse_approved_checks(review_meta: Mapping[str, str]) -> dict[str, str] | None:
    """Decode the pack-pinned `approved_checks` catalog; `None` means absent (legacy pack)."""
    if "approved_checks" not in review_meta:
        return None
    raw = review_meta.get("approved_checks")
    try:
        decoded = json.loads(raw) if isinstance(raw, str) else raw
    except (TypeError, ValueError, RecursionError):
        return {}
    if not isinstance(decoded, Mapping):
        return {}
    out: dict[str, str] = {}
    for key, value in decoded.items():
        if not isinstance(key, str) or not isinstance(value, str):
            continue
        criterion_id = key.strip()
        cmd = value.strip()
        if criterion_id and cmd:
            out[criterion_id] = cmd
    return out


def _normalize_check_spec(raw: Any) -> dict[str, str] | None:
    """Validate one pinned `(cmd, mode, kind)` entry; malformed entries are dropped."""
    if not isinstance(raw, Mapping):
        return None
    cmd = raw.get("cmd")
    if not isinstance(cmd, str) or not cmd.strip():
        return None
    mode = raw.get("mode")
    kind = raw.get("kind")
    normalized_mode = mode.strip() if isinstance(mode, str) and mode.strip() in _CHECK_MODES else ""
    normalized_kind = (
        kind.strip() if isinstance(kind, str) and kind.strip() in ("behavioral", "static") else ""
    )
    return {"cmd": cmd.strip(), "mode": normalized_mode, "kind": normalized_kind}


def parse_approved_check_specs(review_meta: Mapping[str, str]) -> dict[str, dict[str, str]] | None:
    """Decode the pack-pinned `approved_check_specs` catalog; `None` means absent (legacy pack)."""
    if "approved_check_specs" not in review_meta:
        return None
    raw = review_meta.get("approved_check_specs")
    try:
        decoded = json.loads(raw) if isinstance(raw, str) else raw
    except (TypeError, ValueError, RecursionError):
        return {}
    if not isinstance(decoded, Mapping):
        return {}
    out: dict[str, dict[str, str]] = {}
    for key, value in decoded.items():
        if not isinstance(key, str) or not key.strip():
            continue
        spec = _normalize_check_spec(value)
        if spec is not None:
            out[key.strip()] = spec
    return out


def load_pack_replay_metadata(pack_path: Path) -> dict[str, str]:
    """Load replay metadata for a blind-review pack, hydrating machine keys from its sidecar.

    Delegates to :func:`parse_blind_review_pack_metadata`, which transparently merges the sibling
    `*.manifest.json` without overriding any inline `.md` header key. Inline-header and
    sidecar-only packs therefore replay through the exact same metadata shape.
    """
    return parse_blind_review_pack_metadata(Path(pack_path))


def parse_pack_file_list(review_meta: Mapping[str, str], key: str) -> list[str] | None:
    """Decode one JSON file-list metadata field; `None` means the key is absent (legacy pack)."""
    if key not in review_meta:
        return None
    raw = review_meta.get(key)
    try:
        decoded = json.loads(raw) if isinstance(raw, str) else raw
    except (TypeError, ValueError, RecursionError):
        return []
    if not isinstance(decoded, list):
        return []
    out: list[str] = []
    seen: set[str] = set()
    for item in decoded:
        if not isinstance(item, str):
            continue
        value = item.strip()
        if value and value not in seen:
            seen.add(value)
            out.append(value)
    return out


def _has_valid_target_diff_files(review_meta: Mapping[str, str]) -> bool:
    """True only when ``target_diff_files`` is present, untruncated, and a JSON list of strings."""
    if review_meta.get("target_diff_files_truncated") == "true":
        return False
    if "target_diff_files" not in review_meta:
        return False
    raw = review_meta.get("target_diff_files")
    try:
        decoded = json.loads(raw) if isinstance(raw, str) else raw
    except (TypeError, ValueError, RecursionError):
        return False
    if not isinstance(decoded, list):
        return False
    return all(isinstance(item, str) for item in decoded)


def _normalize_read_path(raw: str) -> str:
    text = raw.strip().replace("\\", "/")
    while text.startswith("./"):
        text = text[2:]
    return text


def _cursor_function_payload(cursor_call: Mapping[str, Any]) -> Mapping[str, Any] | None:
    function = cursor_call.get("function")
    if isinstance(function, Mapping):
        nested = function.get("function")
        return nested if isinstance(nested, Mapping) else function
    if any(isinstance(cursor_call.get(key), str) and str(cursor_call.get(key)).strip() for key in ("tool_name", "toolName")):
        return cursor_call
    return None


def _tool_name(node: Mapping[str, Any]) -> str:
    for key in ("name", "tool", "tool_name", "toolName"):
        value = node.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def _path_from_args(args: Mapping[str, Any]) -> str | None:
    for key in _READ_PATH_KEYS:
        value = args.get(key)
        if isinstance(value, str) and value.strip():
            return value
    folded = {str(key).casefold(): key for key in args}
    for key in _READ_PATH_KEYS:
        actual = folded.get(key.casefold())
        if actual is None:
            continue
        value = args.get(actual)
        if isinstance(value, str) and value.strip():
            return value
    return None


def _coerce_args(value: Any) -> Mapping[str, Any] | None:
    if isinstance(value, Mapping):
        return value
    if isinstance(value, str) and value.strip().startswith("{"):
        try:
            decoded = json.loads(value)
        except (TypeError, ValueError, RecursionError):
            return None
        if isinstance(decoded, Mapping):
            return decoded
    return None


def _node_args(node: Mapping[str, Any]) -> Mapping[str, Any] | None:
    for key in _TOOL_ARG_KEYS:
        args = _coerce_args(node.get(key))
        if args is not None:
            return args
    return None


def _node_status(node: Mapping[str, Any]) -> str:
    for key in ("status", "state", "phase", "outcome"):
        value = node.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip().casefold()
    return ""


def _node_call_id(node: Mapping[str, Any]) -> str:
    for key in _CALL_ID_KEYS:
        value = node.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
        if isinstance(value, int) and not isinstance(value, bool):
            return str(value)
    return ""


def _has_failure_indicator(node: Mapping[str, Any]) -> bool:
    if _node_status(node) in _FAILURE_STATUSES:
        return True
    is_error = node.get("isError")
    if is_error is True or (isinstance(is_error, str) and is_error.strip().casefold() == "true"):
        return True
    for key in ("exit_code", "exitCode"):
        value = node.get(key)
        if isinstance(value, int) and not isinstance(value, bool) and value != 0:
            return True
    error = node.get("error")
    if isinstance(error, Mapping):
        return bool(error)
    if isinstance(error, str):
        return bool(error.strip())
    if isinstance(error, list):
        return bool(error)
    return False


def _omp_is_error(node: Mapping[str, Any]) -> bool:
    value = node.get("isError")
    if isinstance(value, str):
        return value.strip().casefold() not in {"", "false", "0", "no", "none"}
    return isinstance(value, int) and value != 0


def _omp_payload_failed(payload: Any) -> bool:
    return isinstance(payload, Mapping) and (
        _has_failure_indicator(payload) or _omp_is_error(payload) or payload.get("success") is False
    )


def _cursor_envelope_failed(
    node: Mapping[str, Any],
    cursor_call: Mapping[str, Any],
    extra: Sequence[Any] = (),
) -> bool:
    """Failure on any envelope container wins over an inner `result.success=True`."""
    if _has_failure_indicator(node) or _has_failure_indicator(cursor_call):
        return True
    function = cursor_call.get("function")
    seen: set[int] = set()
    while isinstance(function, Mapping):
        ident = id(function)
        if ident in seen:
            break
        seen.add(ident)
        if _has_failure_indicator(function):
            return True
        function = function.get("function")
    for item in extra:
        if isinstance(item, Mapping) and _has_failure_indicator(item):
            return True
    return False


def _node_phase(node: Mapping[str, Any], inherited_phase: str) -> str:
    session_update = str(node.get("sessionUpdate") or "").strip().casefold()
    if session_update == "tool_call":
        return "start"
    if session_update == "tool_call_update":
        return "update"
    node_type = str(node.get("type") or "").strip().casefold()
    if node_type in _TOOL_START_TYPES:
        return "start"
    if node_type in _TOOL_END_TYPES:
        return "end"
    if node_type in _TOOL_UPDATE_TYPES:
        return "update"
    return inherited_phase


def _state_phase(phase: str, status: str) -> str:
    if status in _PENDING_STATUSES:
        return "start"
    if status in _COMPLETED_STATUSES:
        return "end"
    return phase


def _collect_read_paths(
    node: Any,
    out: list[str],
    seen: set[str],
    pending: dict[str, list[str]] | None = None,
    depth: int = 0,
    *,
    omp_pending: dict[str, list[str] | None],
    inherited_phase: str = "single",
    inherited_status: str = "",
    inherited_call_id: str = "",
    inherited_failed: bool = False,
) -> None:
    """Walk one decoded event, crediting read paths ONLY for cleanly completed tool calls.

    Tool calls are correlated by `call_id`/`toolCallId` so a `tool_start`/ACP `tool_call`/Codex
    `item.started` event never credits a path before its completion. Any failure indicator
    (`status` failed/denied/..., `isError`, non-zero `exit_code`, non-empty `error`) discards the
    pending read instead of crediting it. Single-event records (no lifecycle/status metadata) keep
    the legacy behavior.
    """
    if depth > 12:
        return
    if isinstance(node, list):
        for item in node:
            _collect_read_paths(
                item,
                out,
                seen,
                pending,
                depth + 1,
                omp_pending=omp_pending,
                inherited_phase=inherited_phase,
                inherited_status=inherited_status,
                inherited_call_id=inherited_call_id,
                inherited_failed=inherited_failed,
            )
        return
    if not isinstance(node, Mapping):
        return
    raw_type = str(node.get("type") or "").strip().casefold()
    if depth == 0 and raw_type in _OMP_TRANSCRIPT_TYPES:
        return
    pending = pending if pending is not None else {}
    kind_low = str(node.get("kind") or "").strip().lower()
    tname = _tool_name(node).casefold()
    failed = inherited_failed or _has_failure_indicator(node)
    # OMP returns transcripts and tool output containing arbitrary nested records.
    # Only a unique start and its own clean end can produce a receipt.
    if raw_type in {"tool_execution_start", "tool_execution_update", "tool_execution_end"}:
        cid = _node_call_id(node)
        if not cid:
            return
        failed = failed or _omp_is_error(node)
        if raw_type == "tool_execution_start":
            if cid in omp_pending or kind_low in _EXPLICIT_NON_READ_KINDS or tname not in _READ_TOOL_NAMES or failed:
                omp_pending[cid] = None
                return
            args = _node_args(node)
            raw_path = _path_from_args(args) if args is not None else None
            if not raw_path or is_virtual_read_uri(raw_path.strip()):
                omp_pending[cid] = []
                return
            normalized = _normalize_read_path(strip_read_line_range(raw_path))
            omp_pending[cid] = [normalized] if normalized and not is_virtual_read_uri(normalized) else []
            return
        if raw_type == "tool_execution_update":
            if failed or _omp_payload_failed(node.get("partialResult")):
                omp_pending[cid] = None
            return
        if cid not in omp_pending:
            return
        stored = omp_pending[cid]
        omp_pending[cid] = None
        if not stored or (tname and tname not in _READ_TOOL_NAMES) or failed or _omp_payload_failed(node.get("result")):
            return
        for path in stored:
            if path not in seen:
                seen.add(path)
                out.append(path)
        return
    title_low = str(node.get("title") or "").strip().lower()
    session_update = str(node.get("sessionUpdate") or "").strip().lower()
    is_explicit_non_read = kind_low in _EXPLICIT_NON_READ_KINDS
    is_read_tool = (not is_explicit_non_read) and (
        kind_low == "read"
        or tname in _READ_TOOL_NAMES
        or (session_update in _ACP_TOOL_TYPES and title_low.startswith(_READ_TITLE_PREFIXES))
    )

    status = _node_status(node) or inherited_status
    call_id = _node_call_id(node) or inherited_call_id
    phase = _state_phase(_node_phase(node, inherited_phase), status)

    paths: list[str] = []

    def add(raw: Any) -> None:
        if not isinstance(raw, str):
            return
        normalized = _normalize_read_path(raw)
        if normalized and not is_virtual_read_uri(normalized) and normalized not in paths:
            paths.append(normalized)

    def credit_cursor(raw: Any) -> None:
        if isinstance(raw, str):
            receipt = _normalize_read_path(raw)
            if receipt and not is_virtual_read_uri(receipt) and receipt not in seen:
                seen.add(receipt)
                out.append(receipt)

    cursor_call = node.get("tool_call")
    if node.get("type") == "tool_call" and isinstance(cursor_call, Mapping) and "readToolCall" in cursor_call:
        read = cursor_call["readToolCall"]
        result = read.get("result") if isinstance(read, Mapping) else None
        if inherited_failed or _cursor_envelope_failed(node, cursor_call, (read, result)):
            if call_id:
                pending.pop(call_id, None)
            return
        if node.get("subtype") == "completed" and isinstance(read, Mapping):
            args = read.get("args")
            if (isinstance(args, Mapping) and isinstance(result, Mapping)
                    and status not in _PENDING_STATUSES
                    and (isinstance(result.get("success"), Mapping) or result.get("success") is True)):
                credit_cursor(args.get("path"))
        return  # The returned file contents are data, never nested tool receipts.

    function_payload = _cursor_function_payload(cursor_call) if (
        node.get("type") == "tool_call" and isinstance(cursor_call, Mapping)
    ) else None
    if function_payload is not None and isinstance(cursor_call, Mapping):
        result = function_payload.get("result")
        if inherited_failed or _cursor_envelope_failed(node, cursor_call, (function_payload, result)):
            if call_id:
                pending.pop(call_id, None)
            return
        name = str(
            function_payload.get("name") or function_payload.get("tool_name") or function_payload.get("toolName") or ""
        ).strip().casefold()
        if name in {"read", "read_file", "view_file"} and node.get("subtype") == "completed":
            args = function_payload.get("args")
            if not isinstance(args, Mapping):
                args = _coerce_args(function_payload.get("arguments"))
            if (isinstance(args, Mapping) and isinstance(result, Mapping)
                    and status not in _PENDING_STATUSES
                    and (isinstance(result.get("success"), Mapping) or result.get("success") is True)):
                credit_cursor(args.get("path"))
        return  # Function-envelope file contents are data, never nested tool receipts.

    # Read receipts are extracted ONLY from confirmed read tools. Execute/edit/write/delete tools
    # never leak their `locations`/`rawInput` paths into review coverage evidence.
    if is_read_tool:
        locations = node.get("locations")
        if isinstance(locations, list):
            for location in locations:
                if isinstance(location, Mapping):
                    add(location.get("path"))
        for key in ("rawInput", "raw_input"):
            args = _coerce_args(node.get(key))
            if args is not None:
                add(_path_from_args(args))
        args = _node_args(node)
        if args is not None:
            add(_path_from_args(args))
        if call_id and pending.get(call_id):
            for path in pending[call_id]:
                add(path)

    if not is_read_tool and call_id and pending.get(call_id):
        # A completion/update event may carry only the call id (e.g. `tool_end`): its start
        # event already recorded the paths, so replay them here.
        for path in pending[call_id]:
            add(path)

    def credit() -> None:
        for path in paths:
            if path and path not in seen:
                seen.add(path)
                out.append(path)

    is_tracked_read = is_read_tool or (bool(call_id) and call_id in pending)
    if is_tracked_read and (paths or call_id):
        if failed:
            # A failed/denied/cancelled call (or any event carrying error evidence) never credits,
            # and its pending start paths are discarded rather than replayed on a later event.
            if call_id:
                pending.pop(call_id, None)
            paths = []
        elif phase == "start":
            if call_id:
                merged = pending.setdefault(call_id, [])
                for path in paths:
                    if path not in merged:
                        merged.append(path)
            paths = []
        elif phase == "end":
            credit()
            if call_id:
                pending.pop(call_id, None)
            paths = []
        elif phase == "update":
            if status in _PENDING_STATUSES:
                if call_id:
                    merged = pending.setdefault(call_id, [])
                    for path in paths:
                        if path not in merged:
                            merged.append(path)
                paths = []
            else:
                credit()
                if call_id:
                    pending.pop(call_id, None)
                paths = []
        else:
            credit()
            if call_id:
                pending.pop(call_id, None)
            paths = []
    for value in node.values():
        if isinstance(value, (Mapping, list)):
            _collect_read_paths(
                value,
                out,
                seen,
                pending,
                depth + 1,
                omp_pending=omp_pending,
                inherited_phase=phase,
                inherited_status=status,
                inherited_call_id=call_id,
                inherited_failed=failed,
            )


def extract_cli_read_files(events_path: Path | None) -> list[str]:
    """Extract host-observed file-read paths from an external CLI worker's `events.ndjson`.

    Missing files, symlinked/reparse-point logs, and malformed JSON lines are ignored. Paths are
    POSIX-normalized and deduplicated in first-seen order. A path is only credited once the read
    tool call completes cleanly; failed/denied/pending calls are never evidence.
    """
    if events_path is None:
        return []
    path = Path(events_path)
    try:
        if is_reparse_or_symlink(path) or not path.is_file():
            return []
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except (OSError, ValueError):
        return []
    out: list[str] = []
    seen: set[str] = set()
    pending: dict[str, list[str]] = {}
    omp_pending: dict[str, list[str] | None] = {}
    for line in lines:
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except (TypeError, ValueError, RecursionError):
            continue
        event_type = str(event.get("type") or "").strip().casefold() if isinstance(event, Mapping) else ""
        phase = "single"
        if event_type in _TOOL_START_TYPES:
            phase = "start"
        elif event_type in _TOOL_END_TYPES:
            phase = "end"
        elif event_type in _TOOL_UPDATE_TYPES:
            phase = "update"
        _collect_read_paths(event, out, seen, pending, omp_pending=omp_pending, inherited_phase=phase)
    return out


def _observed_mapping(task_row: Mapping[str, Any]) -> Mapping[str, Any]:
    raw = task_row.get("result_json")
    if not isinstance(raw, str) or not raw:
        return {}
    try:
        decoded = json.loads(raw)
    except (TypeError, ValueError, RecursionError):
        return {}
    if not isinstance(decoded, Mapping):
        return {}
    observed = decoded.get("observed")
    return observed if isinstance(observed, Mapping) else {}


def _observed_field(task_row: Mapping[str, Any], field_name: str) -> str:
    value = _observed_mapping(task_row).get(field_name)
    return value.strip() if isinstance(value, str) else ""


def _brief_or_none(task_row: Mapping[str, Any]) -> TaskBrief | None:
    raw = task_row.get("brief_json")
    if not isinstance(raw, str) or not raw:
        return None
    try:
        return TaskBrief.model_validate_json(raw)
    except (ValidationError, TypeError, ValueError):
        return None


def _integrated_write_briefs(tasks: Sequence[Mapping[str, Any]]) -> list[TaskBrief]:
    briefs: list[TaskBrief] = []
    for task in tasks:
        if not task.get("integrated"):
            continue
        brief = _brief_or_none(task)
        if brief is not None and brief.access == AccessMode.WRITE:
            briefs.append(brief)
    return briefs


def _strip_git_prefix(value: str) -> str:
    text = value.strip()
    return text[4:] if text[:4].lower() == "git:" else text


def _is_git_state(state: str) -> bool:
    """True when a review's `integration_state_id` names a Git commit (or `git:<sha>`).

    Non-Git integration trees bind a `manifest-sha256:...` state instead; their replay must not
    consult Git `HEAD` at all.
    """
    text = state.strip()
    if text.lower().startswith("git:"):
        return True
    return bool(_GIT_STATE_RE.fullmatch(_strip_git_prefix(text)))


def _resolve_integration_tip(
    run_row: Mapping[str, Any], project_root: Path, ledger: Ledger, run_id: str
) -> str:
    branch = str(run_row.get("integration_branch") or "").strip()
    if branch.startswith("refs/heads/"):
        branch = branch[len("refs/heads/") :]
    if branch:
        try:
            result = _run_git(
                project_root, ["rev-parse", "--verify", "--quiet", f"refs/heads/{branch}^{{commit}}"]
            )
        except (OSError, subprocess.SubprocessError):
            result = None
        if result is not None and result.returncode == 0 and result.stdout.strip():
            return result.stdout.strip().splitlines()[0].strip()
    try:
        return str(ledger.get_latest_integrated_commit(run_id, []) or "").strip()
    except (sqlite3.Error, OSError, ValueError):
        return ""


def _task_target_files(
    target_row: Mapping[str, Any], meta_target_files: list[str] | None
) -> list[str]:
    """`target_diff_files` from the pack, or the observed inventory for legacy packs."""
    if meta_target_files is not None:
        return meta_target_files
    observed = _observed_mapping(target_row)
    inventory: list[str] = []
    for key in ("diff_files", "untracked_files"):
        value = observed.get(key)
        if isinstance(value, list):
            inventory.extend(item for item in value if isinstance(item, str))
    return sorted({_normalize_read_path(item) for item in inventory if item.strip()})


def _canonical_patch_diff_sha256(
    target_row: Mapping[str, Any],
    target_brief: TaskBrief,
    meta_target_files: list[str] | None,
    *,
    review_paths: list[str] | None = None,
) -> str:
    """Recompute the pack's `diff_sha256` from the observed diff artifact (canonical algorithm).

    `review_paths` mirrors `build_blind_review_pack(..., review_paths=...)`: an explicitly scoped
    review receives the same path filter the pack used, so its bound hash is reproducible. When the
    pack was scoped to the target brief itself (legacy packs), fall back to `brief.review_paths`.
    """
    artifact_ref = _observed_field(target_row, "diff_artifact_ref")
    if not artifact_ref:
        return ""
    try:
        artifact = Path(artifact_ref)
        if is_reparse_or_symlink(artifact) or not artifact.is_file():
            return ""
        diff_text = artifact.read_text(encoding="utf-8", errors="replace")
    except (OSError, ValueError):
        return ""
    effective_paths = (
        list(review_paths) if review_paths else (list(target_brief.review_paths) or None)
    )
    return compute_patch_diff_sha256(
        diff_text,
        _task_target_files(target_row, meta_target_files),
        review_paths=effective_paths,
    )


def _live_integration_manifest_state(run_dir: Path, integration_worktree: Path) -> str | None:
    """Recompute a non-Git integration tree's manifest fingerprint, or `None` when impossible."""
    try:
        from oh_bros.workspace.snapshot_evidence import _integration_state_id

        return str(_integration_state_id(run_dir, integration_worktree, git=False))
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, sqlite3.Error, subprocess.SubprocessError):
        return None


def _effective_review_paths(
    review_paths: list[str] | None, target_brief: TaskBrief | None
) -> list[str] | None:
    """The pack's path scope: an explicit `review_paths`, else the target brief's (legacy packs)."""
    if review_paths:
        return list(review_paths)
    if target_brief is not None and target_brief.review_paths:
        return list(target_brief.review_paths)
    return None


def _diff_patch_file_names(diff_text: str) -> list[str]:
    """Every `b/` path named by a `diff --git` header (the FULL live diff inventory)."""
    names: set[str] = set()
    for chunk in re.split(r"(?m)^(?=diff --git )", diff_text):
        header = chunk.partition("\n")[0]
        pair = re.fullmatch(r"diff --git a/(.+?) b/(.+)", header)
        if pair is not None:
            names.add(pair.group(2))
    return sorted(names)


def _live_task_worktree_diff_sha256(
    target_row: Mapping[str, Any],
    target_brief: TaskBrief,
    meta_target_files: list[str] | None,
    *,
    review_paths: list[str] | None = None,
) -> str | None:
    """Canonical hash of the target worktree's FULL CURRENT diff vs its recorded base commit.

    The observed `diff.patch` artifact was produced by `export_task_patch_git(...)`, so replaying the
    same export from the live worktree and hashing it with the pack's canonical algorithm proves no
    uncommitted post-pack edit slipped into the reviewed tree. The export is deliberately NOT limited
    to `write_scope` and NOT filtered by the old pack's `target_diff_files`: an edit to any second
    file (in scope, out of scope, tracked or untracked) must change this hash. Only the review's own
    `review_paths` scope may filter it, exactly like the pack hash. `None` means the diff is not
    Git-bound (plain directory) or could not be recomputed (fail closed at the caller).
    """
    raw = str(target_row.get("worktree_path") or "").strip()
    if not raw:
        return None
    worktree = Path(raw)
    if not _is_safe_exec_dir(worktree) or _git_head_commit(worktree) is None:
        return None
    base_commit = str(target_row.get("base_commit_used") or "").strip() or _git_head_commit(worktree)
    if not base_commit:
        return None
    try:
        from oh_bros.workspace.snapshot_evidence import export_task_patch_git

        with tempfile.TemporaryDirectory(prefix="ohbros-live-task-diff-") as scratch:
            patch = Path(scratch) / "diff.patch"
            export_task_patch_git(worktree, base_commit, patch)
            diff_text = (
                patch.read_text(encoding="utf-8", errors="replace") if patch.is_file() else ""
            )
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, subprocess.SubprocessError):
        return None
    return compute_patch_diff_sha256(
        diff_text,
        _diff_patch_file_names(diff_text),
        review_paths=_effective_review_paths(review_paths, target_brief),
    )


def _live_snapshot_task_diff_sha256(
    worktree: Path,
    run_dir: Path,
    target_brief: TaskBrief,
    *,
    review_paths: list[str] | None = None,
) -> str | None:
    """Canonical hash of a NON-Git task worktree's live diff against the run baseline snapshot.

    The non-Git `diff.patch` artifact is `snapshot_evidence._snapshot_diff(baseline, worktree, touched)`,
    so replay re-exports the same snapshot diff from the live tree. Comparing content hashes first
    means ANY post-pack mutation (a second edited file, a new file, a deletion) changes the file set
    and therefore the hash; `None` when the baseline snapshot is absent/unreadable (fail closed).
    """
    baseline = run_dir / "baseline_snapshot"
    try:
        if not baseline.is_dir() or not _is_safe_exec_dir(worktree):
            return None
        from oh_bros.workspace.snapshot_evidence import _snapshot_diff

        effective_paths = _effective_review_paths(review_paths, target_brief)

        def _tracked(rel: str) -> bool:
            return rel.split("/", 1)[0] not in _SKIP_DIRS and _visible(rel, effective_paths)

        hash_paths = effective_paths if effective_paths else None
        before = {
            rel: digest
            for rel, digest in snapshot_directory_hashes(baseline, paths=hash_paths).items()
            if _tracked(rel)
        }
        after = {
            rel: digest
            for rel, digest in snapshot_directory_hashes(worktree, paths=hash_paths).items()
            if _tracked(rel)
        }
        names = sorted(rel for rel in before.keys() | after.keys() if before.get(rel) != after.get(rel))
        if not names:
            return compute_patch_diff_sha256("", [], effective_paths)
        # The artifact is read with `read_text()` (universal newlines) by pack build and canonical
        # hashing, so normalize CRLF here as well or a Windows worktree would always look stale.
        diff_text = (
            _snapshot_diff(baseline, worktree, names)
            .decode("utf-8", errors="replace")
            .replace("\r\n", "\n")
            .replace("\r", "\n")
        )
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, subprocess.SubprocessError):
        return None
    return compute_patch_diff_sha256(diff_text, names, effective_paths)


def _normalized_contract_digest(value: str | None) -> str:
    """Normalize a contract digest; `''`/absent-at-pack-time and `'none'` both mean 'no contract'."""
    text = str(value or "").strip()
    if not text or text.casefold() == "none":
        return "none"
    return text.casefold()


def _staleness_reason(
    *,
    run_id: str,
    review_target: str,
    ledger: Ledger,
    project_root: Path,
    paths: OhBrosPaths,
    meta_state: str,
    meta_spec: str,
    meta_diff: str,
    meta_contract: str | None = None,
    meta_review_policy_digest: str | None = None,
    meta_target_files: list[str] | None = None,
    review_paths: list[str] | None = None,
) -> str | None:
    """Return a human-readable binding mismatch, or `None` when the review target is still fresh.

    `meta_contract is None` means the pack predates `contract_sha256` (legacy pack: no contract
    check). `''` and `'none'` are equivalent and mean "no contract existed at pack time", so a
    post-pack `.oh-bros.yaml` creation is detected as stale. A non-empty
    `meta_review_policy_digest` is compared against the live contract threat model plus the run's
    finding adjudications so a post-pack policy change fails closed.
    """
    if meta_review_policy_digest is not None:
        live_policy = compute_review_policy_digest(
            load_project_contract(project_root),
            ledger.list_finding_adjudications(run_id),
        )
        if live_policy != meta_review_policy_digest:
            return (
                f"review_policy_digest {meta_review_policy_digest!r} does not match live policy "
                f"{live_policy!r}"
            )
    if meta_contract is not None:
        meta_contract_norm = _normalized_contract_digest(meta_contract)
        live_contract = _normalized_contract_digest(compute_contract_sha256(project_root))
        if live_contract != meta_contract_norm:
            return (
                f"project contract sha256 {live_contract!r} does not match pack {meta_contract_norm!r}"
            )
    tasks = ledger.list_tasks(run_id)
    if review_target == "integration":
        if not meta_state:
            return "missing integration_state_id"
        run_row = ledger.get_run(run_id) or {}
        branch = str(run_row.get("integration_branch") or "").strip()
        int_wt_raw = str(run_row.get("integration_worktree") or "").strip()
        int_wt = Path(int_wt_raw) if int_wt_raw else None
        if _is_git_state(meta_state) and branch:
            tip = _resolve_integration_tip(run_row, project_root, ledger, run_id)
            if not tip:
                return "cannot resolve the current integration tip"
            if _strip_git_prefix(meta_state).casefold() != _strip_git_prefix(tip).casefold():
                return f"integration_state_id {meta_state!r} does not match current tip {tip!r}"
        else:
            # A `manifest-sha256:...` state (or a run without an integration branch) is bound to the
            # non-Git tree fingerprint; it must be recomputed from the live tree, never trusted.
            if int_wt is None:
                return "cannot compute live integration state: integration worktree is missing"
            live_state = _live_integration_manifest_state(paths.runs_dir / run_id, int_wt)
            if not live_state:
                return "cannot compute live integration state"
            if live_state != meta_state:
                return (
                    f"integration_state_id {meta_state!r} does not match live state {live_state!r}"
                )
        expected_spec = compute_spec_digest(_integrated_write_briefs(tasks))
        if meta_spec != expected_spec:
            return f"spec_digest {meta_spec!r} does not match integrated spec {expected_spec!r}"
        return None
    if review_target == "workspace_diff":
        if not meta_diff:
            return "missing diff_sha256"
        # Hash the SAME path-scoped view the pack was built from: an unrelated dirty file outside
        # `review_paths` must not make a correctly scoped review look stale.
        live_sha = compute_live_workspace_diff_sha256(
            project_root,
            run_dir=paths.runs_dir / run_id,
            review_paths=list(review_paths) if review_paths else None,
        )
        if live_sha is None:
            return "cannot compute live workspace_diff sha256"
        if live_sha != meta_diff:
            return f"live workspace_diff {live_sha!r} does not match pack {meta_diff!r}"
        if meta_spec:
            expected_spec = compute_spec_digest(_integrated_write_briefs(tasks))
            if meta_spec != expected_spec:
                return f"spec_digest {meta_spec!r} does not match integrated spec {expected_spec!r}"
        return None
    target_row = next((task for task in tasks if str(task.get("task_id") or "") == review_target), None)
    if target_row is None:
        return f"review target task {review_target!r} not found"
    if not meta_diff and not meta_spec:
        # Fail closed: a task-id review MUST be bound to a pack. `mcp_server` resets `review_meta`
        # to `{}` on a mismatched/missing blind pack, and an unbound receipt must never run checks.
        return "missing task_id review target binding"
    target_brief = _brief_or_none(target_row)
    if target_brief is None:
        return f"review target task {review_target!r} has an unreadable brief"
    if meta_diff:
        canonical_diff = _canonical_patch_diff_sha256(
            target_row,
            target_brief,
            meta_target_files,
            review_paths=list(review_paths) if review_paths else None,
        )
        observed_diff = _observed_field(target_row, "diff_sha256")
        if canonical_diff:
            if meta_diff != canonical_diff:
                return f"diff_sha256 {meta_diff!r} does not match canonical patch hash {canonical_diff!r}"
        elif observed_diff and meta_diff != observed_diff:
            return f"diff_sha256 {meta_diff!r} does not match target {observed_diff!r}"
        # The saved `diff.patch` artifact can be stale relative to the live worktree: edits made after
        # the pack was built never touch that file. A Git-bound worktree is re-exported (FULL diff) and
        # hashed with the SAME canonical algorithm; a non-Git worktree is re-diffed against the run
        # baseline snapshot. Any drift -- including a second edited file outside `write_scope` -- is a
        # stale binding. `review_paths` is the only permitted filter, exactly like the pack hash.
        worktree_raw = str(target_row.get("worktree_path") or "").strip()
        if worktree_raw:
            worktree = Path(worktree_raw)
            if _is_safe_exec_dir(worktree):
                if _git_head_commit(worktree) is not None:
                    live_diff = _live_task_worktree_diff_sha256(
                        target_row,
                        target_brief,
                        meta_target_files,
                        review_paths=list(review_paths) if review_paths else None,
                    )
                    if not live_diff:
                        return "cannot compute live target worktree diff sha256"
                    if live_diff != meta_diff:
                        return (
                            f"live target worktree diff {live_diff!r} does not match pack {meta_diff!r}"
                        )
                elif (paths.runs_dir / run_id / "baseline_snapshot").is_dir():
                    live_snapshot = _live_snapshot_task_diff_sha256(
                        worktree,
                        paths.runs_dir / run_id,
                        target_brief,
                        review_paths=list(review_paths) if review_paths else None,
                    )
                    if not live_snapshot:
                        return "cannot compute live target worktree diff sha256"
                    if live_snapshot != meta_diff:
                        return (
                            f"live target worktree diff {live_snapshot!r} does not match pack {meta_diff!r}"
                        )
    if meta_spec:
        expected_spec = compute_spec_digest([target_brief])
        if meta_spec != expected_spec:
            return f"spec_digest {meta_spec!r} does not match target spec {expected_spec!r}"
    return None


def _catalog_spec(
    criterion_id: str, cmd: str, mode: CheckMode | None, kind: CheckKind | None
) -> dict[str, str] | None:
    cid = str(criterion_id or "").strip()
    command = str(cmd or "").strip()
    if not cid or not command:
        return None
    resolved_mode = resolve_check_mode(cid, mode)
    normalized_kind = str(kind or "").strip() if isinstance(kind, str) else ""
    if normalized_kind not in ("behavioral", "static"):
        normalized_kind = ""
    return {"cmd": command, "mode": resolved_mode, "kind": normalized_kind}


def _approved_catalog_specs(
    contract: ProjectContract,
    tasks: Sequence[Mapping[str, Any]],
    target_row: Mapping[str, Any] | None = None,
    *,
    review_target: str = "",
    target_files: list[str] | None = None,
) -> dict[str, dict[str, str]]:
    """Host-approved `criterion_id -> (cmd, mode, kind)` map, scoped to the reviewed target.

    Legacy (pre-`approved_check_specs`) packs resolve commands from the live contract, so this
    catalog must never admit an UNRELATED task's acceptance criteria: a task-id review sees only the
    target brief, and integration/live-workspace reviews see only the integrated write briefs.
    """
    catalog: dict[str, dict[str, str]] = {}

    def add(criterion_id: Any, cmd: Any, mode: Any, kind: Any) -> None:
        spec = _catalog_spec(str(criterion_id or ""), str(cmd or ""), mode, kind)
        if spec is not None:
            catalog.setdefault(str(criterion_id).strip(), spec)

    for spec in contract.verification.frozen_checks:
        add(spec.id, spec.cmd, spec.mode, spec.kind)
    briefs: list[TaskBrief] = []
    scope = [str(name).strip() for name in (target_files or []) if str(name).strip()]
    if target_row is not None:
        brief = _brief_or_none(target_row)
        if brief is not None:
            briefs.append(brief)
            scope.extend(str(name).strip() for name in brief.write_scope if str(name).strip())
    elif review_target in ("integration", "workspace_diff"):
        briefs.extend(_integrated_write_briefs(tasks))
    for gate in contract.verification.path_gates:
        if scope and not scopes_overlap(gate.paths, scope):
            continue
        add(gate.id, gate.cmd, gate.mode, gate.kind)
    for brief in briefs:
        for criterion in brief.acceptance_criteria:
            add(criterion.id, criterion.check, criterion.mode, criterion.kind)
    return catalog


def _approved_catalog(
    contract: ProjectContract,
    tasks: Sequence[Mapping[str, Any]],
    target_row: Mapping[str, Any] | None = None,
    *,
    review_target: str = "",
    target_files: list[str] | None = None,
) -> dict[str, str]:
    """Legacy `criterion_id -> cmd` view of :func:`_approved_catalog_specs`."""
    return {
        criterion_id: spec["cmd"]
        for criterion_id, spec in _approved_catalog_specs(
            contract, tasks, target_row, review_target=review_target, target_files=target_files
        ).items()
    }


def _select_binding_pairs(
    tasks: Sequence[Mapping[str, Any]],
    review_target: str,
    target_row: Mapping[str, Any] | None,
) -> tuple[list[tuple[str, TaskBrief]], bool]:
    """The `(task_id, brief)` pairs the blind-review pack bound ACs against.

    Integration/`workspace_diff` packs use every integrated WRITE task in ledger order; a task-id
    pack uses ONLY the reviewed target brief (regardless of integrated state/access). An unparseable
    integrated/target brief fails closed (`False`) so no AC alias is trusted.
    """
    if review_target in ("integration", "workspace_diff"):
        pairs: list[tuple[str, TaskBrief]] = []
        for task in tasks:
            if not task.get("integrated"):
                continue
            brief = _brief_or_none(task)
            if brief is None:
                return [], False
            if brief.access == AccessMode.WRITE:
                pairs.append((str(task.get("task_id") or ""), brief))
        return pairs, True
    if target_row is None:
        return [], False
    brief = _brief_or_none(target_row)
    if brief is None:
        return [], False
    return [(review_target, brief)], True


def _validated_ac_bindings(
    *,
    review_meta: Mapping[str, str],
    review_target: str,
    tasks: Sequence[Mapping[str, Any]],
    target_row: Mapping[str, Any] | None,
    contract: ProjectContract,
    target_files: Sequence[str] | None,
    approved_specs: Mapping[str, Mapping[str, Any]],
) -> tuple[set[str], dict[str, list[str]], bool]:
    """Verify pack-pinned blinded AC bindings against the live ledger/contract.

    Returns `(valid_ac_ids, validated_map, catalog_verified_empty)`. Any malformed, truncated,
    tampered or unprovable catalog/map/digest yields `(set(), {}, False)`: blind aliases and the
    empty-catalog declarative exemption are denied (direct approved IDs still work).
    """
    if review_meta.get("ac_catalog_truncated") == "true":
        return set(), {}, False
    cat_state = parse_ac_catalog_state(review_meta)
    if cat_state.state != "valid" or cat_state.value is None:
        return set(), {}, False
    parsed_catalog = cat_state.value
    cat_ids = {str(entry["id"]) for entry in parsed_catalog}
    if review_meta.get("ac_check_map_truncated") == "true":
        return set(), {}, False
    map_state = parse_ac_check_map_state(review_meta, valid_ac_ids=cat_ids)
    if map_state.state == "invalid":
        return set(), {}, False
    pairs, pairs_ok = _select_binding_pairs(tasks, review_target, target_row)
    if not pairs_ok:
        return set(), {}, False
    if not pairs:
        if not parsed_catalog and (map_state.state == "absent" or map_state.value == {}):
            return set(), {}, True
        return set(), {}, False
    delivery_digest = str(review_meta.get("ac_delivery_digest") or "").strip()
    if not delivery_digest:
        return set(), {}, False
    task_scoped = review_target not in ("integration", "workspace_diff")
    try:
        rows, reconstructed_catalog, reconstructed_map = reconstruct_ac_bindings(
            pairs,
            contract,
            list(target_files or ()),
            approved_specs,
            task_scoped=task_scoped,
        )
    except ValueError:
        return set(), {}, False
    if reconstructed_catalog != parsed_catalog:
        return set(), {}, False
    if hashlib.sha256("\n".join(rows).encode("utf-8")).hexdigest() != delivery_digest:
        return set(), {}, False
    effective_map = reconstructed_map if map_state.state == "absent" else (map_state.value or {})
    if reconstructed_map != effective_map:
        return set(), {}, False
    if set(effective_map.keys()) != cat_ids:
        return set(), {}, False
    for mapped_ids in effective_map.values():
        for check_id in mapped_ids:
            spec = approved_specs.get(check_id)
            if not isinstance(spec, Mapping) or not str(spec.get("cmd") or "").strip():
                return set(), {}, False
    if not parsed_catalog:
        return set(), {}, True
    return cat_ids, {key: list(value) for key, value in effective_map.items()}, False


def _requested_criteria_with_source(
    *,
    review_target: str,
    review_text: str,
    findings: Sequence[ParsedFinding],
    review_verdict: str,
    contract: ProjectContract,
    check_modes: Mapping[str, str] | None = None,
) -> list[tuple[str, bool]]:
    """Return ``(criterion_id, from_frozen)`` in replay order.

    ``from_frozen`` is true only for checks auto-added from the project frozen catalog on a passing
    ``workspace_diff`` review. Explicit citations stay false so a blind AC label can be told apart
    from a frozen check that reuses the same id.
    """
    verdict = review_verdict.strip().lower()
    if verdict == "fail":
        ids, complete = extract_failing_finding_criterion_ids(findings)
        if not complete or not _complete_finding_parse(review_text, findings):
            ids = list(dict.fromkeys([*ids, *extract_cited_criterion_ids(review_text, findings)]))
        return [(cid, False) for cid in ids]
    if review_target == "workspace_diff" and verdict == "pass":
        requested: list[tuple[str, bool]] = []
        seen_frozen: set[str] = set()
        seen_cited: set[str] = set()
        for spec in contract.verification.frozen_checks:
            criterion_id = str(spec.id or "").strip()
            if not criterion_id or criterion_id in seen_frozen:
                continue
            # A pack-pinned `expect_red` check must never auto-run for a passing review; the mode is
            # honored even when the live contract has since changed.
            mode = (check_modes or {}).get(criterion_id) or resolve_check_mode(
                criterion_id, spec.mode
            )
            if mode == "expect_red":
                continue
            seen_frozen.add(criterion_id)
            requested.append((criterion_id, True))
        for criterion_id in extract_cited_criterion_ids(review_text, findings):
            if criterion_id in seen_cited:
                continue
            seen_cited.add(criterion_id)
            requested.append((criterion_id, False))
        return requested
    return []


def _requested_criteria(
    *,
    review_target: str,
    review_text: str,
    findings: Sequence[ParsedFinding],
    review_verdict: str,
    contract: ProjectContract,
    check_modes: Mapping[str, str] | None = None,
) -> list[str]:
    return list(
        dict.fromkeys(
            criterion_id
            for criterion_id, _from_frozen in _requested_criteria_with_source(
                review_target=review_target,
                review_text=review_text,
                findings=findings,
                review_verdict=review_verdict,
                contract=contract,
                check_modes=check_modes,
            )
        )
    )


def _is_safe_exec_dir(candidate: Path) -> bool:
    """True for an existing directory that is not itself a symlink/reparse point."""
    try:
        if is_reparse_or_symlink(candidate):
            return False
        return candidate.is_dir()
    except (OSError, ValueError):
        return False


def _git_head_commit(candidate: Path) -> str | None:
    """Resolve the candidate's Git `HEAD` commit, or `None` when it is not a Git worktree."""
    try:
        result = _run_git(candidate, ["rev-parse", "--verify", "HEAD"])
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    output = (result.stdout or "").strip()
    return output.splitlines()[0].strip() if output else None


def _git_worktree_clean(candidate: Path) -> bool:
    """True only when the worktree has ZERO uncommitted mutations (tracked or untracked)."""
    try:
        result = _run_git(candidate, ["status", "--porcelain"])
    except (OSError, subprocess.SubprocessError):
        return False
    return result.returncode == 0 and not (result.stdout or "").strip()


def _resolve_replay_tmp_dir(project_root: Path) -> Path | None:
    """Resolve an explicit `OH_BROS_REPLAY_TMP_DIR` override; invalid values fail closed.

    The directory must be absolute, existing, a regular directory without any symlink/reparse point
    on itself or an existing ancestor, writable, and must neither equal nor contain/be contained by
    `project_root`. Never falls back to the system temp directory when the variable is set.
    """
    raw = os.environ.get("OH_BROS_REPLAY_TMP_DIR")
    if raw is None:
        return None
    text = raw.strip()
    if not text:
        raise WorkspaceSnapshotError("OH_BROS_REPLAY_TMP_DIR must not be empty")
    candidate = Path(text)
    if not candidate.is_absolute():
        raise WorkspaceSnapshotError("OH_BROS_REPLAY_TMP_DIR must be an absolute path")
    try:
        if is_reparse_or_symlink(candidate) or not candidate.is_dir():
            raise WorkspaceSnapshotError(
                "OH_BROS_REPLAY_TMP_DIR must be an existing regular directory"
            )
        for ancestor in candidate.parents:
            if ancestor.exists() and is_reparse_or_symlink(ancestor):
                raise WorkspaceSnapshotError(
                    "OH_BROS_REPLAY_TMP_DIR must not traverse a symlink or reparse point"
                )
    except OSError as exc:
        raise WorkspaceSnapshotError(f"OH_BROS_REPLAY_TMP_DIR is unreadable: {exc}") from exc
    if _same_or_contains_root(candidate, project_root):
        raise WorkspaceSnapshotError("OH_BROS_REPLAY_TMP_DIR must not overlap project_root")
    if not os.access(candidate, os.W_OK | os.X_OK):
        raise WorkspaceSnapshotError("OH_BROS_REPLAY_TMP_DIR is not writable")
    return candidate


def _materialize_isolated_workspace(
    project_root: Path,
    *,
    include_paths: Sequence[str] | None = None,
    record_hashes: dict[str, str] | None = None,
    required_frozen_paths: Sequence[str] = (),
) -> Path:
    """Copy `project_root` regular files into a throw-away temp tree for `workspace_diff` replay.

    Only regular non-symlink files are copied; build/VCS/cache directories (`.git`, `.venv`,
    `node_modules`, `__pycache__`, pytest/mypy/ruff/tox/nox caches) and all symlinks/reparse points
    are skipped, so the copy can neither escape the source tree nor expose link targets. An optional
    `include_paths` scope bounds the copy to the check's `replay_paths` (plus any required frozen
    paths); the copy is descriptor-verified against a source manifest before it is returned. The
    live project root is only READ -- replay commands and tree restoration never touch it.
    """
    root = Path(project_root)
    if not _is_safe_exec_dir(root):
        raise WorkspaceSnapshotError("replay source is missing or not a directory")
    parent_dir = _resolve_replay_tmp_dir(root)
    destination = Path(
        tempfile.mkdtemp(
            prefix="ohbros-review-replay-",
            dir=str(parent_dir) if parent_dir is not None else None,
        )
    )
    safe_to_delete = False
    try:
        if is_reparse_or_symlink(destination):
            raise WorkspaceSnapshotError("replay workspace destination is a symlink or reparse point")
        if _same_or_contains_root(destination, root):
            raise WorkspaceSnapshotError("replay workspace destination overlaps project_root")
        safe_to_delete = True
        contract = load_project_contract(root)
        explicit_excludes = {
            pattern.strip().casefold()
            for pattern in contract.snapshot_exclude
            if isinstance(pattern, str) and pattern.strip()
        }
        ignorable_frozen_excludes = _ISOLATED_REPLAY_SKIP_DIRS_CASEFOLD - explicit_excludes
        extra_excludes = [
            *contract.snapshot_exclude,
            *sorted(_ISOLATED_REPLAY_SKIP_DIRS_CASEFOLD),
        ]
        eff_include = tuple(include_paths) if include_paths is not None else None
        eff_required = tuple(required_frozen_paths) if eff_include is not None else ()
        preflight_snapshot_budget(
            root,
            destination.parent,
            extra_excludes=extra_excludes,
            max_bytes=contract.max_snapshot_bytes,
            max_files=contract.max_snapshot_files,
            copies=1,
            include_paths=eff_include,
        )
        copied_hashes: dict[str, str] = {}
        copy_tree_without_links(
            root,
            destination,
            extra_excludes=extra_excludes,
            max_bytes=contract.max_snapshot_bytes,
            max_files=contract.max_snapshot_files,
            include_paths=eff_include,
            strict_fd=True,
            record_hashes=copied_hashes,
            required_frozen_paths=eff_required,
            ignorable_frozen_excludes=ignorable_frozen_excludes,
        )
        _verify_snapshot_manifest(
            root,
            destination,
            copied_hashes,
            include_paths=eff_include,
            extra_excludes=extra_excludes,
            max_files=contract.max_snapshot_files,
            max_bytes=contract.max_snapshot_bytes,
            ignorable_frozen_excludes=ignorable_frozen_excludes,
        )
        if record_hashes is not None:
            record_hashes.update(copied_hashes)
    except BaseException:
        if safe_to_delete:
            try:
                _remove_readonly_copy(destination)
            except OSError:
                pass
        raise
    return destination


def _resolve_exec_cwd(
    *,
    review_target: str,
    run_row: Mapping[str, Any],
    project_root: Path,
    work_dir: Path | None,
    target_row: Mapping[str, Any] | None = None,
    meta_state: str = "",
) -> Path | None:
    """Resolve the TRUE reviewed tree for replay; `project_root` is never a stale fallback.

    - `workspace_diff`: `None` -- replay ALWAYS materializes an isolated temporary copy instead of
      executing in the live project root (an explicit `work_dir`, e.g. a reviewer's clean checkout,
      is never the reviewed tree either).
    - `integration`: strictly `run_row["integration_worktree"]`, proven to exist/safe and, when the
      pack is Git-bound, to have the exact clean `HEAD` commit recorded in `meta_state`.
    - task id: strictly `target_row["worktree_path"]`, else an observed `cwd` that still exists.
    """
    if review_target == "workspace_diff":
        return None
    if review_target == "integration":
        raw = str(run_row.get("integration_worktree") or "").strip()
        if not raw:
            return None
        candidate = Path(raw)
        if not _is_safe_exec_dir(candidate):
            return None
        # Only a Git-bound pack may pin replay to a commit. A non-Git integration tree binds a
        # `manifest-sha256:...` state, and requiring a Git `HEAD` there would wrongly fail replay.
        if _is_git_state(meta_state):
            expected_head = _strip_git_prefix(meta_state)
            head = _git_head_commit(candidate)
            if head is None or head.casefold() != expected_head.casefold():
                return None
            if not _git_worktree_clean(candidate):
                return None
        return candidate
    if target_row is not None:
        raw = str(target_row.get("worktree_path") or "").strip()
        if raw:
            candidate = Path(raw)
            return candidate if _is_safe_exec_dir(candidate) else None
        # No isolated worktree was recorded: only a host-observed `cwd` can identify the reviewed
        # tree. `project_root` itself is never used as a fallback.
        observed_cwd = ""
        value = _observed_mapping(target_row).get("cwd")
        if isinstance(value, str):
            observed_cwd = value.strip()
        if observed_cwd:
            candidate = Path(observed_cwd)
            if _is_safe_exec_dir(candidate):
                return candidate
        return None
    # Legacy caller with no resolvable reviewed tree: only an explicit `work_dir` may be used.
    if work_dir is not None:
        candidate = Path(work_dir)
        return candidate if _is_safe_exec_dir(candidate) else None
    return None


def _integration_batch_changed_files(
    *,
    run_id: str,
    paths: OhBrosPaths,
    run_row: Mapping[str, Any],
    tasks: Sequence[Mapping[str, Any]],
    meta_target_files: list[str] | None,
) -> list[str]:
    """FULL batch's integrated changed files, matching `integrator._collect_integration_checks`.

    A sharded integration pack's `target_diff_files` is filtered to the review's `review_paths`, but
    the integrator materializes its frozen-test snapshot from EVERY file the merged batch changed:
    path gates matching files outside this shard still contribute their `frozen_paths`. Replay must
    resolve that same full list, otherwise it hashes a different freeze directory and fails closed
    with a spurious `frozen-test snapshot missing or unreadable`.
    """
    run_dir = paths.runs_dir / run_id
    raw = str(run_row.get("integration_worktree") or "").strip()
    int_wt = Path(raw) if raw else None
    if int_wt is not None and _is_safe_exec_dir(int_wt):
        base_commit = str(run_row.get("base_commit") or "").strip() or None
        try:
            from oh_bros.workspace.snapshot_evidence import _integrated_changed_files

            resolved = _integrated_changed_files(run_dir, int_wt, base_commit=base_commit)
        except (OSError, ValueError, RuntimeError, KeyError, TypeError, subprocess.SubprocessError):
            resolved = []
        if resolved:
            return list(resolved)
    observed_files: set[str] = set()
    for task in tasks:
        if not task.get("integrated"):
            continue
        brief = _brief_or_none(task)
        if brief is None or brief.access != AccessMode.WRITE:
            continue
        observed = _observed_mapping(task)
        for key in ("diff_files", "untracked_files"):
            values = observed.get(key)
            if not isinstance(values, list):
                continue
            for value in values:
                if isinstance(value, str) and value.strip():
                    observed_files.add(value.strip())
    if observed_files:
        return sorted(observed_files)
    return list(meta_target_files or [])


def _replay_frozen_patterns(
    *,
    review_target: str,
    tasks: Sequence[Mapping[str, Any]],
    target_brief: TaskBrief | None,
    contract: ProjectContract,
    changed_files: Sequence[str] | None = None,
) -> list[str]:
    """Frozen path patterns the reviewed tree's pre-dispatch snapshot was created from.

    Mirrors the runner/integrator freeze inputs: a task snapshot covers the task brief's
    `frozen_paths` plus the contract checks that apply to that task, while an integration snapshot
    covers the contract's frozen patterns plus every integrated writer's `frozen_paths`. Path gates
    are scoped to `changed_files` exactly like `integrator._collect_integration_checks`, otherwise
    the freeze directory digest (a hash of the pattern list) can never match the integrator's.
    """
    patterns: list[str] = []
    if review_target == "integration":
        for spec in contract.verification.frozen_checks:
            patterns.extend(spec.frozen_paths)
        scope = [str(name).strip() for name in (changed_files or []) if str(name).strip()]
        for gate in contract.verification.path_gates:
            if not scope or not scopes_overlap(gate.paths, scope):
                continue
            patterns.extend(gate.frozen_paths)
        for task in tasks:
            if not task.get("integrated"):
                continue
            brief = _brief_or_none(task)
            if brief is not None and brief.access == AccessMode.WRITE:
                patterns.extend(brief.frozen_paths)
    elif target_brief is not None:
        patterns.extend(target_brief.frozen_paths)
        # Mirrors `merge_effective_checks(..., include_project_checks=access != READ_ONLY)`: project
        # frozen checks/path gates are only snapshotted for tasks that may run project checks.
        if target_brief.access != AccessMode.READ_ONLY:
            for spec in contract.verification.frozen_checks:
                patterns.extend(spec.frozen_paths)
            for gate in contract.verification.path_gates:
                if scopes_overlap(gate.paths, target_brief.write_scope):
                    patterns.extend(gate.frozen_paths)
    return list(dict.fromkeys(pattern for pattern in patterns if pattern and pattern.strip()))


def _resolve_replay_freeze_dir(
    *,
    review_target: str,
    run_id: str,
    paths: OhBrosPaths,
    run_row: Mapping[str, Any],
    tasks: Sequence[Mapping[str, Any]],
    target_row: Mapping[str, Any] | None,
    target_brief: TaskBrief | None,
    contract: ProjectContract,
    changed_files: Sequence[str] | None = None,
) -> tuple[Path | None, bool]:
    """`(existing frozen snapshot, required)` for the reviewed tree.

    Integration and task-ID replay execute inside a tree that may contain tampered test files, so the
    snapshot must be overlaid for those targets. `workspace_diff` reviews the live workspace by
    definition and therefore never uses an overlay. When patterns are required but the snapshot is
    missing/corrupt, the caller MUST fail closed rather than run untrusted worktree tests.
    """
    if review_target == "workspace_diff":
        return None, False
    if review_target != "integration" and target_row is None:
        return None, False
    patterns = _replay_frozen_patterns(
        review_target=review_target,
        tasks=tasks,
        target_brief=target_brief,
        contract=contract,
        changed_files=changed_files,
    )
    if not patterns:
        return None, False
    if review_target == "integration":
        base_commit = str(run_row.get("base_commit") or "").strip()
    else:
        base_commit = str(
            (target_row or {}).get("base_commit_used") or run_row.get("base_commit") or ""
        ).strip()
    candidate = resolve_freeze_dir(
        paths.runs_dir / run_id,
        base_commit=base_commit or None,
        frozen_paths=patterns,
    )
    if candidate is None or not candidate.is_dir():
        return None, True
    # A present-but-corrupt manifest is passed through on purpose: verification fails closed on it.
    if not (candidate / "manifest.json").is_file():
        return None, True
    return candidate, True


def replay_deadline(deadline: float | None) -> float:
    cap = time.monotonic() + _REPLAY_TIMEOUT_S
    return cap if deadline is None else min(deadline, cap)


def _run_replay_check(
    *,
    criterion_id: str,
    cmd: str,
    exec_cwd: Path,
    project_root: Path,
    contract: ProjectContract,
    freeze_dir: Path | None,
    isolated_workspace: bool = False,
    source_work_dir: Path | None = None,
    deadline: float | None = None,
    cancel: threading.Event | None = None,
) -> tuple[int, str, list[str]]:
    """Execute one approved check in `exec_cwd` with tree-state hygiene and frozen-test overlay.

    Returns `(exit_code, output, tampered_files)`. When `isolated_workspace` is true
    the tree is a throw-away copy: it is deleted by the caller, the live project root is never a
    capture/restore target, and the replay env is built by `verifier._replay_env` so `UV_NO_SYNC=1`
    is forced and the repo `.venv` is reused read-only. `PYTHONPATH` is replaced by the isolated
    replay import guard (`guard_dir` + replay copy only, never the live `project_root`), explicit
    Python `-I/-E/-S` bypasses are rejected, and any guard violation marker fails closed. Otherwise
    `exec_cwd` is captured before the command and restored afterwards, so
    check-created artifacts (`.coverage`, caches, temp files) and edits the check makes never leak
    into the reviewed tree. When a pre-dispatch frozen snapshot exists,
    `verify_with_frozen_overlay` swaps the frozen test bytes back in for the run, so a tampered test
    in the tree can never produce a false green.
    """
    deadline = replay_deadline(deadline)
    if check_remaining(deadline, cancel, _REPLAY_TIMEOUT_S) <= 0:
        return TIMEOUT_EXIT_CODE, "Replay cancelled or deadline expired", []
    guard = None
    replay_env = None
    state = None
    if isolated_workspace:
        bypass = command_bypasses_import_guard(cmd)
        if bypass is not None:
            raise ValueError(bypass)
        replay_env = _replay_env(
            work_dir=source_work_dir or exec_cwd,
            project_root=project_root,
            tree=exec_cwd,
            extra_env=None,
        )
        venv_raw = ""
        for key, value in replay_env.items():
            if key.casefold() == "virtual_env":
                venv_raw = value
                break
        venv_root = Path(venv_raw) if venv_raw else None
        guard = create_replay_import_guard(
            project_root=project_root,
            exec_cwd=exec_cwd,
            venv_root=venv_root,
            base_dir=_resolve_replay_tmp_dir(project_root),
        )
    else:
        state = capture_tree_state(exec_cwd)
    try:
        if guard is not None and replay_env is not None:
            for key in [key for key in replay_env if key.casefold() == "pythonpath"]:
                replay_env.pop(key, None)
            replay_env["PYTHONPATH"] = build_isolated_pythonpath(
                guard_dir=guard.guard_dir,
                exec_cwd=exec_cwd,
            )
        tampered = []
        if freeze_dir is not None:
            summary = verify_with_frozen_overlay(
                work_dir=exec_cwd,
                project_root=project_root,
                checks=[
                    AcceptanceCriterion(
                        id=criterion_id, text=criterion_id, check=cmd, mode="must_pass"
                    )
                ],
                contract=contract,
                freeze_dir=freeze_dir,
                extra_env=replay_env,
                deadline=deadline, cancel=cancel,
            )
            result = next((check for check in summary.checks if check.id == criterion_id), None)
            if result is None:
                raise ValueError("frozen snapshot could not be verified")
            if summary.overlay_errors:
                raise ValueError(
                    "frozen-test overlay could not be applied: "
                    + "; ".join(summary.overlay_errors)[:200]
                )
            if summary.unrestored_artifacts:
                raise ValueError(
                    "replay could not restore the reviewed tree: "
                    + ", ".join(summary.unrestored_artifacts)[:200]
                )
            tampered = list(summary.tampered_files) if summary.test_tampering_detected else []
            rc, output = result.exit_code, result.excerpt
        else:
            rc, output, _failed_cases = run_trusted_check_command(
                cmd,
                cwd=exec_cwd,
                project_root=project_root,
                env_allowlist=list(contract.verification.env_allowlist),
                extra_env=replay_env,
                timeout_s=check_remaining(deadline, cancel, _REPLAY_TIMEOUT_S),
                deadline=deadline, cancel=cancel,
            )
        if guard is not None:
            violation = guard.read_violation()
            if violation is not None:
                raise ValueError(
                    f"replay import guard violation: {violation or 'blocked import'}"
                )
            if (
                run_trusted_check_command is _DEFAULT_RUN_TRUSTED_CHECK
                and command_invokes_python(cmd)
                and rc != TIMEOUT_EXIT_CODE
                and not is_launch_failure(rc, output)
                and not guard.was_loaded()
            ):
                raise ValueError("replay import guard did not load for python check")
        return rc, output, tampered
    finally:
        if guard is not None:
            guard.cleanup()
        if state is not None:
            restore_tree_state(state)


def _receipt(
    criterion_id: str,
    *,
    cmd: str,
    verdict: Literal["reproduced", "contradicted", "inconclusive"],
    meta_state: str,
    meta_spec: str,
    meta_diff: str,
    exit_code: int | None = None,
    excerpt: str = "",
) -> ReviewReplayReceipt:
    return ReviewReplayReceipt(
        criterion_id=criterion_id,
        cmd=cmd,
        verdict=verdict,
        exit_code=exit_code,
        excerpt=excerpt,
        state_id=meta_state,
        spec_digest=meta_spec,
        diff_sha256=meta_diff,
    )


_INDEPENDENT = re.compile(
    r"timing|timeout|latency|race|racy|flak|intermittent|non.?determin|re[- ]?run|independent|retry|"
    r"concurren|parallel|random|时序|计时|超时|竞态|竞争|偶发|不稳定|重跑|复跑|独立验证|并发", re.I,
)
_READONLY_REVIEW_DISCLAIMERS = re.compile(
    r"(?:"
    r"\b(?:did\s+not|didn't|have\s+not|haven't|has\s+not|hasn't|were\s+not|was\s+not|not|no|without|cannot|can't|could\s+not|unable\s+to)\s+re[- ]?run(?:ning)?\b"
    r"|\bindependent\s+(?:cross[- ]?family\s+)?(?:blind\s+)?review(?:er)?\b"
    r"|未(?:能|实际|在本地|在本会话中?)?(?:(?:独立)?(?:重跑|复跑)|独立(?:复核|验证))"
    r"|没有(?:重跑|复跑)"
    r"|独立(?:跨家族)?(?:全量)?盲审"
    r"|跨家族独立盲审"
    r"|(?<!需要)(?<!必须)(?<!应当)(?<!应该)(?<!建议)(?<!务必)(?<!请)独立复核"
    r")",
    re.I,
)
_OUTSIDE_NONDETERMINISM_RE = re.compile(
    r"(?<![A-Za-z])(?:timing|timeouts?|latency|races?|racy|flak(?!e8\b)\w*|intermittent\w*|non[-_ ]?determin\w*|concurren\w*|random\w*)(?![A-Za-z])"
    r"|时序|计时|超时|竞态|竞争|偶发|不稳定|并发|随机",
    re.I,
)
_AFFIRMATIVE_RERUN_RE = re.compile(
    r"\b(?:must|should|need(?:s)?(?:\s+to)?|require(?:s|d)?(?:\s+to)?|please|recommend(?:s|ed)?(?:\s+to)?)\s+"
    r"(?:(?:be|a|an|fresh(?:ly)?|independent(?:ly)?)\s+)*"
    r"(?:re[- ]?run(?:ning)?|rerun(?:ning)?|retried|retry)\b"
    r"|\b(?:must|should|need(?:s)?(?:\s+to)?|require(?:s|d)?(?:\s+to)?|please|recommend(?:s|ed)?(?:\s+to)?)\s+"
    r"(?:be\s+)?independently\s+(?:verif(?:y|ied)|replay(?:ed)?|check(?:ed)?|execut(?:e|ed))\b"
    r"|\b(?:re[- ]?run|rerun)\s+(?:is\s+)?(?:required|needed|necessary|mandatory)\b"
    r"|\bindependent\s+(?:verification|replay|re[- ]?run|rerun|execution)\b"
    r"|(?:需要|必须|应当|应该|请|建议|务必)\s*(?:重新|独立)?(?:重跑|复跑|重试|独立验证|独立复核|重新运行)"
    r"|独立验证",
    re.I,
)


def _text_outside_findings(review_text: str, findings: Sequence[ParsedFinding]) -> str:
    if not review_text:
        return ""
    has_finding_details = any((finding.detail or "").strip() for finding in findings)
    if review_text.lstrip().startswith("{"):
        try:
            obj = json.loads(review_text)
        except (ValueError, TypeError, RecursionError):
            return review_text
        if isinstance(obj, dict):
            payload = {k: v for k, v in obj.items() if k != "findings"} if has_finding_details else obj
            return json.dumps(payload, ensure_ascii=False)
        return review_text
    if not has_finding_details:
        return review_text
    masked = _mask_fenced_blocks(review_text)
    first = _SECTION_RE.search(masked)
    preamble = review_text[:first.start()] if first else review_text
    non_finding_bodies = [
        body for name, body, _ in _extract_sections(review_text) if name != "findings"
    ]
    return "\n".join(part for part in (preamble, *non_finding_bodies) if part)


def _requires_independent_replay(review_text: str, findings: Sequence[ParsedFinding]) -> bool:
    """Require fresh replay when findings cite timing/race/rerun cues or non-disclaimer text demands it."""
    for finding in findings:
        if _INDEPENDENT.search(f"{finding.detail}\n{finding.kind}\n{finding.location}"):
            return True
    if review_text:
        for name, body, _ in _extract_sections(review_text):
            if name == "findings" and _INDEPENDENT.search(body):
                return True
    outside = _text_outside_findings(review_text, findings)
    cleaned = _READONLY_REVIEW_DISCLAIMERS.sub(" ", outside)
    return bool(
        _OUTSIDE_NONDETERMINISM_RE.search(cleaned)
        or _AFFIRMATIVE_RERUN_RE.search(cleaned)
    )


def replay_cited_frozen_checks(
    *,
    run_id: str,
    review_target: str,
    review_text: str,
    findings: Sequence[ParsedFinding],
    review_verdict: str,
    review_meta: Mapping[str, str],
    ledger: Ledger,
    paths: OhBrosPaths,
    project_root: Path,
    work_dir: Path | None = None,
    review_paths: Sequence[str] | None = None,
    review_declarative_ids: Sequence[str] = (),
    task_id: str = "",
    attempt: int = 1,
    diagnostics: dict[str, Any] | None = None,
    review_observation_reuse: bool = False,
    observation_loader: Callable[..., dict[str, dict[str, Any]]] | None = None,
    deadline: float | None = None,
    cancel: threading.Event | None = None,
) -> list[ReviewReplayReceipt]:
    """Replay ONLY host-approved frozen checks cited by a review verdict.

    Scope: failing reviews replay explicitly cited criterion IDs; passing `workspace_diff` reviews
    replay the approved frozen catalog plus cited IDs (executable items capped at 5). Passing
    `integration` and task-ID reviews already ran hub verification, so they return no receipts.
    Every requested ID is bound to the pack's state BEFORE any command runs: stale or unknown IDs
    are `inconclusive`.

    `review_paths` is the same path scope the blind-review pack was built with (`None` for legacy
    unscoped packs), so the live/canonical diff hash binds to the exact reviewed view. Commands are
    resolved ONLY from the pack-pinned `approved_check_specs`/`approved_checks` metadata; a
    present-but-invalid field fails closed without falling back to the live catalog. Blinded AC IDs
    are admitted only when their pinned catalog, delivery digest and check map are re-provable
    against the live ledger/contract. `workspace_diff` replay runs inside isolated temporary copies
    scoped by each check's `replay_paths`; task-ID/integration targets overlay their pre-dispatch
    frozen-test snapshot so tampered tests cannot fake a passing check.
    """
    contract = load_project_contract(project_root)
    spec_state = parse_approved_check_specs_state(review_meta)
    checks_state = parse_approved_checks_state(review_meta)
    exec_invalid = (
        spec_state.state == "invalid"
        or checks_state.state == "invalid"
        or review_meta.get("approved_check_specs_truncated") == "true"
        or review_meta.get("approved_checks_truncated") == "true"
    )
    if spec_state.state == "valid":
        pinned_specs = spec_state.value or {}
        pinned_modes: dict[str, str] | None = {
            criterion_id: str(spec.get("mode", ""))
            for criterion_id, spec in pinned_specs.items()
        }
    else:
        pinned_modes = None
    requested_with_source = _requested_criteria_with_source(
        review_target=review_target,
        review_text=review_text,
        findings=findings,
        review_verdict=review_verdict,
        contract=contract,
        check_modes=pinned_modes,
    )
    raw_requested = list(
        dict.fromkeys(criterion_id for criterion_id, _from_frozen in requested_with_source)
    )
    meta_state = str(review_meta.get("integration_state_id") or "").strip()
    meta_spec = str(review_meta.get("spec_digest") or "").strip()
    meta_diff = str(review_meta.get("diff_sha256") or "").strip()
    # `None` = legacy pack without the key (no check); `'none'`/`''` = pack had no contract.
    if "contract_sha256" in review_meta:
        raw_contract = review_meta.get("contract_sha256")
        meta_contract: str | None = raw_contract if isinstance(raw_contract, str) else "none"
    else:
        meta_contract = None
    meta_target_files = parse_pack_file_list(review_meta, "target_diff_files")
    # `None` = legacy pack that omits the key entirely (no check); `''` is a real M3 pack built
    # under default `local_trusted_host` and MUST still detect later policy drift (e.g. a finding
    # adjudication recorded after the pack was built).
    if "review_policy_digest" in review_meta:
        meta_review_policy_digest: str | None = str(
            review_meta.get("review_policy_digest") or ""
        ).strip()
    else:
        meta_review_policy_digest = None
    effective_review_paths = list(review_paths) if review_paths else None

    def _binding_staleness() -> str | None:
        try:
            return _staleness_reason(
                run_id=run_id,
                review_target=review_target,
                ledger=ledger,
                project_root=project_root,
                paths=paths,
                meta_state=meta_state,
                meta_spec=meta_spec,
                meta_diff=meta_diff,
                meta_contract=meta_contract,
                meta_review_policy_digest=meta_review_policy_digest,
                meta_target_files=meta_target_files,
                review_paths=effective_review_paths,
            )
        except (OSError, sqlite3.Error, ValueError) as exc:
            return f"state binding could not be verified: {exc}"

    verdict_text = review_verdict.strip().lower()
    failing_review = verdict_text == "fail"
    if diagnostics is None:
        diagnostics = {}
    diagnostics.pop("review_replay_pending", None)
    approved = spec_state.value if spec_state.state == "valid" else checks_state.value
    if failing_review and not raw_requested and bool(approved) and bool(findings):
        diagnostics["review_replay_status"] = "unlocated"
        return [_receipt("review:unlocated", cmd="", verdict="inconclusive", meta_state=meta_state,
                         meta_spec=meta_spec, meta_diff=meta_diff, excerpt="unlocated failing review")]

    def _stale_receipts(criterion_ids: Sequence[str], reason: str) -> list[ReviewReplayReceipt]:
        return [
            _receipt(
                criterion_id,
                cmd="",
                verdict="inconclusive",
                meta_state=meta_state,
                meta_spec=meta_spec,
                meta_diff=meta_diff,
                excerpt=f"{_STALE_PREFIX}: {reason}",
            )
            for criterion_id in criterion_ids
        ]

    def interrupted(cid: str) -> ReviewReplayReceipt:
        return _receipt(
            cid, cmd="", verdict="inconclusive", meta_state=meta_state, meta_spec=meta_spec,
            meta_diff=meta_diff, exit_code=TIMEOUT_EXIT_CODE, excerpt="Replay cancelled or deadline expired",
        )

    if check_remaining(deadline, cancel, _REPLAY_TIMEOUT_S) <= 0:
        return [interrupted(cid) for cid in raw_requested]
    if exec_invalid:
        stale_reason = _binding_staleness()
        if raw_requested:
            if stale_reason is not None:
                return _stale_receipts(raw_requested, stale_reason)
            return [
                _receipt(
                    criterion_id,
                    cmd="",
                    verdict="inconclusive",
                    meta_state=meta_state,
                    meta_spec=meta_spec,
                    meta_diff=meta_diff,
                    excerpt=_INVALID_CHECK_METADATA_EXCERPT,
                )
                for criterion_id in raw_requested
            ]
        # A passing `workspace_diff` review with an EMPTY requested list still must be bound to the
        # reviewed state: otherwise a stale/unbound `pass` would silently approve the workspace.
        if review_target == "workspace_diff" and verdict_text == "pass":
            excerpt = (
                f"{_STALE_PREFIX}: {stale_reason}"
                if stale_reason is not None
                else _INVALID_CHECK_METADATA_EXCERPT
            )
            return [
                _receipt(
                    _BINDING_CRITERION_ID,
                    cmd="",
                    verdict="inconclusive",
                    meta_state=meta_state,
                    meta_spec=meta_spec,
                    meta_diff=meta_diff,
                    excerpt=excerpt,
                )
            ]
        return []

    tasks = ledger.list_tasks(run_id)
    run_row = ledger.get_run(run_id) or {}
    target_row = (
        next((task for task in tasks if str(task.get("task_id") or "") == review_target), None)
        if review_target not in ("integration", "workspace_diff")
        else None
    )
    catalog: dict[str, dict[str, Any]]
    if spec_state.state == "valid":
        # Pack-pinned commands AND semantics: never re-resolve a cited ID against the live contract.
        catalog = {
            criterion_id: dict(spec)
            for criterion_id, spec in (spec_state.value or {}).items()
        }
    elif checks_state.state == "valid":
        # Legacy pack: commands are pinned, but mode/kind must come from target-scoped metadata.
        live_specs = _approved_catalog_specs(
            contract,
            tasks,
            target_row=target_row,
            review_target=review_target,
            target_files=meta_target_files,
        )
        catalog = {}
        for criterion_id, cmd in (checks_state.value or {}).items():
            live = live_specs.get(criterion_id, {})
            catalog[criterion_id] = {
                "cmd": cmd,
                "mode": str(live.get("mode") or resolve_check_mode(criterion_id, None)),
                "kind": str(live.get("kind") or ""),
            }
    else:
        catalog = _approved_catalog_specs(
            contract,
            tasks,
            target_row=target_row,
            review_target=review_target,
            target_files=meta_target_files,
        )
    target_brief = _brief_or_none(target_row) if target_row is not None else None

    valid_ac_ids, validated_map, catalog_verified_empty = _validated_ac_bindings(
        review_meta=review_meta,
        review_target=review_target,
        tasks=tasks,
        target_row=target_row,
        contract=contract,
        target_files=meta_target_files,
        approved_specs=catalog,
    )
    allowed_declarative: set[str] = set()
    if review_target == "workspace_diff" and catalog_verified_empty:
        for raw_id in review_declarative_ids:
            if not isinstance(raw_id, str):
                continue
            cid = raw_id.strip()
            if not cid or not is_safe_criterion_id(cid):
                continue
            if cid in valid_ac_ids:
                continue
            spec = catalog.get(cid)
            if spec is not None and str(spec.get("cmd") or "").strip():
                continue
            allowed_declarative.add(cid)

    all_mapped_targets = {target for targets in validated_map.values() for target in targets}
    ordered_items: list[tuple[str, _ReplayItemKind]] = []
    seen_items: set[tuple[str, _ReplayItemKind]] = set()
    seen_cited_inputs: set[str] = set()
    exempt: list[str] = []
    pass_slots = _MAX_APPROVED_PASS_CHECKS

    def _catalog_has_cmd(cid: str) -> bool:
        spec = catalog.get(cid)
        return spec is not None and bool(str(spec.get("cmd") or "").strip())

    def _append_item(cid: str, kind: _ReplayItemKind) -> None:
        nonlocal pass_slots
        key = (cid, kind)
        if cid and key not in seen_items:
            if not failing_review and kind == "executable":
                if not pass_slots:
                    return
                pass_slots -= 1
            seen_items.add(key)
            ordered_items.append((cid, kind))

    for raw_cid, from_frozen in requested_with_source:
        cid = str(raw_cid).strip()
        if not cid:
            continue
        if from_frozen:
            _append_item(cid, "executable" if _catalog_has_cmd(cid) else "unknown")
            continue
        if cid in seen_cited_inputs:
            continue
        seen_cited_inputs.add(cid)
        if cid in valid_ac_ids:
            # An un-blinded project/frozen check that reuses a blind AC label is not either command.
            if _catalog_has_cmd(cid) and cid not in all_mapped_targets:
                _append_item(cid, "ambiguous")
                continue
            mapped = validated_map.get(cid) or []
            if mapped:
                for mapped_id_raw in mapped:
                    mapped_id = str(mapped_id_raw).strip()
                    if mapped_id:
                        _append_item(mapped_id, "executable")
            else:
                exempt.append(cid)
            continue
        if _catalog_has_cmd(cid):
            _append_item(cid, "executable")
            continue
        if cid in allowed_declarative:
            exempt.append(cid)
            continue
        _append_item(cid, "unknown")

    # A frozen pass check and an ambiguous blind citation can have the same spelling.
    all_items = ordered_items
    all_ids = [cid for cid, _ in all_items]
    completed: dict[tuple[str, _ReplayItemKind], ReviewReplayReceipt] = {}
    generation = run_row.get("integration_verify_gen") if review_target == "integration" else None
    checkpoint = failing_review and bool(task_id or len(all_ids) > _MAX_APPROVED_PASS_CHECKS)
    checkpoint |= sum(kind != "executable" for _, kind in ordered_items) > _MAX_UNKNOWN_CRITERIA
    if checkpoint:
        inputs = [run_id, review_target, review_text, dict(review_meta), review_paths, ordered_items, catalog,
                  run_row.get("intent_revision"), generation, compute_contract_sha256(project_root)]
        digest = hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()
        task_id = task_id or f"replay-{digest}"
        prior = ledger.get_review_replay_cursor(task_id, attempt)
        if prior:
            if prior["binding_sha256"] != digest:
                diagnostics["review_replay_status"] = "stale"
                return _stale_receipts(all_ids or raw_requested, "replay cursor binding changed")
            for entry in prior["completed"]:
                receipt = ReviewReplayReceipt.model_validate(entry)
                completed[receipt.criterion_id, entry["item_kind"]] = receipt
            ordered_items = [item for item in all_items if item not in completed]

    def save_cursor() -> list[str]:
        remaining = [key[0] for key in all_items if key not in completed]
        ledger.save_review_replay_cursor(task_id, attempt, digest, remaining,
                                         [dict(completed[k].model_dump(), item_kind=k[1]) for k in all_items if k in completed])
        return remaining

    def finish(batch: list[ReviewReplayReceipt]) -> list[ReviewReplayReceipt]:
        if not checkpoint:
            return batch
        results = dict(zip(ordered_items, batch, strict=True))
        completed.update((k, r) for k, r in results.items() if r.exit_code != TIMEOUT_EXIT_CODE)
        pending = save_cursor()
        if pending and diagnostics is not None:
            diagnostics["review_replay_pending"] = pending
        current = completed | results
        return [current[k] for k in all_items if k in current]

    if ordered_items:
        capped_items: list[tuple[str, _ReplayItemKind]] = []
        executable_used = 0
        unknown_used = 0
        for cid, kind in ordered_items:
            if kind == "executable":
                if executable_used >= _MAX_APPROVED_PASS_CHECKS:
                    continue
                executable_used += 1
                capped_items.append((cid, kind))
            else:
                if unknown_used >= _MAX_UNKNOWN_CRITERIA:
                    continue
                unknown_used += 1
                capped_items.append((cid, kind))
        ordered_items = capped_items

    stale_reason = _binding_staleness()
    if stale_reason is not None:
        if failing_review or ordered_items:
            return _stale_receipts(raw_requested if failing_review else [cid for cid, _kind in ordered_items], stale_reason)
        # A passing `workspace_diff` review with an EMPTY execution set still must be bound to the
        # reviewed state: otherwise a stale/unbound `pass` would silently approve the workspace.
        if review_target == "workspace_diff" and verdict_text == "pass":
            return [
                _receipt(
                    _BINDING_CRITERION_ID,
                    cmd="",
                    verdict="inconclusive",
                    meta_state=meta_state,
                    meta_spec=meta_spec,
                    meta_diff=meta_diff,
                    excerpt=f"{_STALE_PREFIX}: {stale_reason}",
                )
            ]
        return []

    if exempt:
        diagnostics["review_replay_exempt"] = dict.fromkeys(exempt, "verified declarative criterion")
    if checkpoint:
        save_cursor()

    def _nonexec_receipt(cid: str, kind: _ReplayItemKind) -> ReviewReplayReceipt:
        return _receipt(
            cid,
            cmd="",
            verdict="inconclusive",
            meta_state=meta_state,
            meta_spec=meta_spec,
            meta_diff=meta_diff,
            excerpt=(
                _AMBIGUOUS_CRITERION_EXCERPT
                if kind == "ambiguous"
                else _UNKNOWN_CRITERION_EXCERPT
            ),
        )

    executable_ids = [cid for cid, kind in ordered_items if kind == "executable"]
    if not executable_ids:
        return finish([
            _nonexec_receipt(cid, kind)
            for cid, kind in ordered_items
            if kind != "executable"
        ])

    def _check_receipt(
        criterion_id: str,
        cmd: str,
        spec: Mapping[str, Any],
        rc: int,
        output: str,
        tampered_files: list[str],
    ) -> ReviewReplayReceipt:
        check_mode = str(spec.get("mode") or resolve_check_mode(criterion_id, None))
        raw_kind = str(spec.get("kind") or "")
        pinned_kind: CheckKind | None = (
            "behavioral" if raw_kind == "behavioral" else ("static" if raw_kind == "static" else None)
        )
        effective_kind = classify_check_kind(cmd, explicit_kind=pinned_kind, excerpt=output)
        verdict: Literal["reproduced", "contradicted", "inconclusive"]
        if rc == TIMEOUT_EXIT_CODE or is_launch_failure(rc, output):
            verdict = "inconclusive"
        elif effective_kind == "vacuous":
            # A no-op / zero-test command cannot carry evidence: it must never PASS a review,
            # and on a failing review it can never prove the claimed failure either.
            verdict = "contradicted" if not failing_review else "inconclusive"
        elif tampered_files and failing_review:
            # A green cited check under a tampered tree proves nothing either way: tampering
            # elsewhere can hide a real failure, so it must never be recorded as `reproduced`.
            verdict = "reproduced" if rc != 0 else "inconclusive"
        elif check_mode == "expect_red":
            # `expect_red` inverts the exit-code semantics: a CLEAN RED exit means the check
            # PASSED, while `rc == 0` means the expected failure did not occur (check FAILED).
            check_passed = is_clean_red_exit(rc, output)
            if failing_review:
                if check_passed:
                    verdict = "contradicted"
                else:
                    verdict = "reproduced" if rc == 0 else "inconclusive"
            else:
                verdict = "reproduced" if check_passed else "contradicted"
        elif failing_review:
            verdict = "reproduced" if rc != 0 else "contradicted"
        else:
            verdict = "contradicted" if rc != 0 else "reproduced"
        excerpt = " ".join(output.split())[:400]
        if tampered_files and verdict in ("reproduced", "inconclusive"):
            note = "frozen-test tampering detected: " + ", ".join(tampered_files)
            excerpt = f"{excerpt} [{note}]"[:400] if excerpt else f"[{note}]"[:400]
        return _receipt(
            criterion_id,
            cmd=cmd,
            verdict=verdict,
            meta_state=meta_state,
            meta_spec=meta_spec,
            meta_diff=meta_diff,
            exit_code=rc,
            excerpt=excerpt,
        )

    receipts_by_key: dict[tuple[str, _ReplayItemKind], ReviewReplayReceipt] = {}
    if review_target == "workspace_diff":
        if not _is_safe_exec_dir(project_root):
            for cid, kind in ordered_items:
                if kind != "executable":
                    receipts_by_key[(cid, kind)] = _nonexec_receipt(cid, kind)
                else:
                    cmd = str(catalog.get(cid, {}).get("cmd") or "")
                    receipts_by_key[(cid, kind)] = _receipt(
                        cid,
                        cmd=cmd,
                        verdict="inconclusive",
                        meta_state=meta_state,
                        meta_spec=meta_spec,
                        meta_diff=meta_diff,
                        excerpt="replay working directory is missing or not a directory",
                    )
            return finish([receipts_by_key[(cid, kind)] for cid, kind in ordered_items])
        pairs, pairs_ok = _select_binding_pairs(tasks, review_target, target_row)
        groups: dict[tuple[str, ...] | None, list[str]] = {}
        group_required: dict[tuple[str, ...] | None, set[str]] = {}
        for cid, kind in ordered_items:
            if kind != "executable":
                receipts_by_key[(cid, kind)] = _nonexec_receipt(cid, kind)
                continue
            spec = catalog.get(cid, {})
            cmd = str(spec.get("cmd") or "")
            raw_replay_paths = spec.get("replay_paths")
            scope_key: tuple[str, ...] | None = None
            if (
                isinstance(raw_replay_paths, Sequence)
                and not isinstance(raw_replay_paths, (str, bytes))
                and raw_replay_paths
            ):
                normalized_scope = tuple(
                    sorted({str(path) for path in raw_replay_paths if str(path)})
                )
                scope_key = normalized_scope or None
            if scope_key is not None:
                if not pairs_ok or not _has_valid_target_diff_files(review_meta):
                    receipts_by_key[(cid, kind)] = _receipt(
                        cid,
                        cmd=cmd,
                        verdict="inconclusive",
                        meta_state=meta_state,
                        meta_spec=meta_spec,
                        meta_diff=meta_diff,
                        excerpt=_REPLAY_SCOPE_BINDING_EXCERPT,
                    )
                    continue
                try:
                    required = resolve_required_frozen_paths_for_check(
                        cid,
                        spec,
                        contract,
                        pairs,
                        meta_target_files,
                        task_scoped=False,
                    )
                except ValueError as exc:
                    receipts_by_key[(cid, kind)] = _receipt(
                        cid,
                        cmd=cmd,
                        verdict="inconclusive",
                        meta_state=meta_state,
                        meta_spec=meta_spec,
                        meta_diff=meta_diff,
                        excerpt=f"{_REPLAY_SCOPE_BINDING_EXCERPT}: {exc}"[:400],
                    )
                    continue
                if not set(required).issubset(set(scope_key)):
                    receipts_by_key[(cid, kind)] = _receipt(
                        cid,
                        cmd=cmd,
                        verdict="inconclusive",
                        meta_state=meta_state,
                        meta_spec=meta_spec,
                        meta_diff=meta_diff,
                        excerpt=_REPLAY_SCOPE_BINDING_EXCERPT,
                    )
                    continue
                group_required.setdefault(scope_key, set()).update(required)
            groups.setdefault(scope_key, []).append(cid)

        for scope_key, group_cids in groups.items():
            item_kind: _ReplayItemKind = "executable"
            first_deadline = replay_deadline(deadline)
            if check_remaining(first_deadline, cancel, _REPLAY_TIMEOUT_S) <= 0:
                for cid in group_cids:
                    receipts_by_key[(cid, item_kind)] = interrupted(cid)
                continue
            required_frozen = tuple(sorted(group_required.get(scope_key, set())))
            try:
                if scope_key is None and not required_frozen:
                    workspace = _materialize_isolated_workspace(project_root)
                else:
                    workspace = _materialize_isolated_workspace(
                        project_root,
                        include_paths=scope_key,
                        required_frozen_paths=required_frozen,
                    )
            except (WorkspaceSnapshotError, OSError, ValueError) as exc:
                for cid in group_cids:
                    cmd = str(catalog.get(cid, {}).get("cmd") or "")
                    receipts_by_key[(cid, item_kind)] = _receipt(
                        cid,
                        cmd=cmd,
                        verdict="inconclusive",
                        meta_state=meta_state,
                        meta_spec=meta_spec,
                        meta_diff=meta_diff,
                        excerpt=f"replay could not create an isolated workspace: {exc}"[:400],
                    )
                continue
            try:
                post_stale = _binding_staleness() if check_remaining(deadline, cancel, _REPLAY_TIMEOUT_S) > 0 else None
                if post_stale is not None:
                    return _stale_receipts(
                        [cid for cid, _kind in ordered_items], post_stale
                    )
                for cid in group_cids:
                    item_deadline = first_deadline if cid == group_cids[0] else replay_deadline(deadline)
                    if check_remaining(item_deadline, cancel, _REPLAY_TIMEOUT_S) <= 0:
                        receipts_by_key[(cid, item_kind)] = interrupted(cid)
                        continue
                    spec = catalog.get(cid, {})
                    cmd = str(spec.get("cmd") or "")
                    bypass = command_bypasses_import_guard(cmd)
                    if bypass is not None:
                        receipts_by_key[(cid, item_kind)] = _receipt(
                            cid,
                            cmd=cmd,
                            verdict="inconclusive",
                            meta_state=meta_state,
                            meta_spec=meta_spec,
                            meta_diff=meta_diff,
                            excerpt=f"replay could not run: {bypass}"[:400],
                        )
                        continue
                    try:
                        rc, output, tampered_files = _run_replay_check(
                            criterion_id=cid,
                            cmd=cmd,
                            exec_cwd=workspace,
                            project_root=project_root,
                            contract=contract,
                            freeze_dir=None,
                            isolated_workspace=True,
                            deadline=item_deadline, cancel=cancel,
                        )
                    except (TimeoutError, subprocess.TimeoutExpired):
                        receipts_by_key[(cid, item_kind)] = interrupted(cid)
                        continue
                    except (
                        OSError,
                        ValueError,
                        subprocess.SubprocessError,
                        WorkspaceSnapshotError,
                    ) as exc:
                        receipts_by_key[(cid, item_kind)] = _receipt(
                            cid,
                            cmd=cmd,
                            verdict="inconclusive",
                            meta_state=meta_state,
                            meta_spec=meta_spec,
                            meta_diff=meta_diff,
                            excerpt=f"replay could not run: {exc}"[:400],
                        )
                        continue
                    if check_remaining(item_deadline, cancel, _REPLAY_TIMEOUT_S) <= 0 and rc != TIMEOUT_EXIT_CODE:
                        receipts_by_key[(cid, item_kind)] = interrupted(cid)
                        continue
                    receipts_by_key[(cid, item_kind)] = _check_receipt(
                        cid, cmd, spec, rc, output, tampered_files
                    )
            finally:
                try:
                    _remove_readonly_copy(workspace)
                except FileNotFoundError:
                    pass
        return finish([receipts_by_key[(cid, kind)] for cid, kind in ordered_items])

    first_deadline = replay_deadline(deadline)
    if check_remaining(first_deadline, cancel, _REPLAY_TIMEOUT_S) <= 0:
        return [interrupted(cid) for cid, _ in ordered_items]
    exec_cwd = _resolve_exec_cwd(
            review_target=review_target,
            run_row=run_row,
            project_root=project_root,
            work_dir=work_dir,
            target_row=target_row,
            meta_state=meta_state,
        )
    freeze_dir, freeze_required = _resolve_replay_freeze_dir(
        review_target=review_target,
        run_id=run_id,
        paths=paths,
        run_row=run_row,
        tasks=tasks,
        target_row=target_row,
        target_brief=target_brief,
        contract=contract,
        # The integrator's snapshot covers the FULL batch, never just this shard's pack files.
        changed_files=(
            _integration_batch_changed_files(
                run_id=run_id,
                paths=paths,
                run_row=run_row,
                tasks=tasks,
                meta_target_files=meta_target_files,
            )
            if review_target == "integration"
            else meta_target_files
        ),
    )
    for cid, kind in ordered_items:
        if kind != "executable":
            receipts_by_key[(cid, kind)] = _nonexec_receipt(cid, kind)
    if freeze_required and freeze_dir is None:
        # A required snapshot that is missing/unreadable must NEVER degrade to running the
        # worktree's own (possibly tampered) test files.
        for cid, kind in ordered_items:
            if kind == "executable":
                cmd = str(catalog.get(cid, {}).get("cmd") or "")
                receipts_by_key[(cid, kind)] = _receipt(
                    cid,
                    cmd=cmd,
                    verdict="inconclusive",
                    meta_state=meta_state,
                    meta_spec=meta_spec,
                    meta_diff=meta_diff,
                    excerpt=_FROZEN_SNAPSHOT_MISSING_EXCERPT,
                )
        return finish([receipts_by_key[(cid, kind)] for cid, kind in ordered_items])
    if observation_loader is None:
        observation_loader = ports.collect_integration_observations_port
    if (review_target == "integration" and review_observation_reuse and exec_cwd is not None
            and observation_loader is not None
            and not _requires_independent_replay(review_text, findings)):
        try:
            hits = observation_loader(
                ledger, run_row, paths.runs_dir / run_id, exec_cwd, freeze_dir,
                meta_state, meta_spec, contract, catalog, executable_ids,
            )
        except (OSError, ValueError, TypeError, KeyError, AttributeError, RuntimeError, sqlite3.Error, subprocess.SubprocessError):
            hits = {}
        if hits and (reason := _binding_staleness()):
            return _stale_receipts(all_ids, reason)
        for cid, result in hits.items():
            receipt = _check_receipt(cid, result["cmd"], catalog[cid], result["exit_code"], result["excerpt"], [])
            receipts_by_key[cid, "executable"] = receipt.model_copy(update={
                "source": "integration_observation", "passed": result["passed"], "logical_id": result["logical_id"],
                "execution_id": result["execution_id"], "binding_sha256": result["binding_sha256"],
                "evidence_digest": result["evidence_digest"],
            })
    # One verified tree and frozen overlay per replay. Share the observation, never the verdict.
    command_ids: dict[str, list[str]] = {}
    if review_target == "integration" or (
        target_brief is not None and target_brief.role == "implement" and target_brief.access == AccessMode.WRITE
        and normalize_task_profile(target_brief.task_profile) == "bugfix"
    ):
        for criterion_id in executable_ids:
            if (criterion_id, "executable") not in receipts_by_key:
                command_ids.setdefault(catalog[criterion_id]["cmd"], []).append(criterion_id)
    for cid, kind in ordered_items:
        if kind != "executable" or (cid, kind) in receipts_by_key:
            continue
        spec = catalog.get(cid, {})
        cmd = str(spec.get("cmd") or "")
        if exec_cwd is None:
            receipts_by_key[(cid, kind)] = _receipt(
                cid,
                cmd=cmd,
                verdict="inconclusive",
                meta_state=meta_state,
                meta_spec=meta_spec,
                meta_diff=meta_diff,
                excerpt="replay working directory is missing or not a directory",
            )
            continue
        matching_ids = command_ids.pop(cmd, [])
        item_deadline = first_deadline if cid == executable_ids[0] else replay_deadline(deadline)
        if check_remaining(item_deadline, cancel, _REPLAY_TIMEOUT_S) <= 0:
            receipts_by_key[(cid, kind)] = interrupted(cid)
            continue
        copy = None
        try:
            if review_target == "integration" or task_id:
                copy = _materialize_isolated_workspace(exec_cwd)
                if reason := _binding_staleness():
                    return _stale_receipts(all_ids, reason)
            rc, output, tampered_files = _run_replay_check(
                criterion_id=cid,
                cmd=cmd,
                exec_cwd=copy or exec_cwd,
                project_root=project_root,
                contract=contract,
                freeze_dir=freeze_dir,
                isolated_workspace=copy is not None,
                source_work_dir=exec_cwd,
                deadline=item_deadline, cancel=cancel,
            )
        except (TimeoutError, subprocess.TimeoutExpired):
            receipts_by_key[(cid, kind)] = interrupted(cid)
            continue
        except (OSError, ValueError, WorkspaceSnapshotError, subprocess.SubprocessError) as exc:
            receipts_by_key[(cid, kind)] = _receipt(
                cid,
                cmd=cmd,
                verdict="inconclusive",
                meta_state=meta_state,
                meta_spec=meta_spec,
                meta_diff=meta_diff,
                excerpt=f"replay could not run: {exc}"[:400],
            )
            continue
        finally:
            if copy is not None:
                _remove_readonly_copy(copy)
        if check_remaining(item_deadline, cancel, _REPLAY_TIMEOUT_S) <= 0 and rc != TIMEOUT_EXIT_CODE:
            receipts_by_key[(cid, kind)] = interrupted(cid)
            continue
        if tampered_files or rc == TIMEOUT_EXIT_CODE or is_launch_failure(rc, output):
            matching_ids = []
        for criterion_id in matching_ids or [cid]:
            receipts_by_key[(criterion_id, kind)] = _check_receipt(
                criterion_id, cmd, catalog[criterion_id], rc, output, tampered_files
            )
    return finish([receipts_by_key[(cid, kind)] for cid, kind in ordered_items])


__all__ = [
    "extract_cli_read_files",
    "parse_approved_check_specs",
    "parse_approved_checks",
    "parse_pack_file_list",
    "replay_cited_frozen_checks",
]
