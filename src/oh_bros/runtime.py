"""Autonomous, crash-recoverable DAG runtime with hard One-Way-Door boundaries.

`AutonomousDagRuntime` advances a validated `PartitionPlan` wave by wave, executing ready
tasks concurrently, accepting only clean reversible evidence, and merging with deferred
verification until the whole tree is verified exactly once. It never mutates the main
workspace: applying a completed run always requires an explicit operator action.
"""

from __future__ import annotations

import hashlib
import inspect
import json
import math
import os
import queue
import re
import sqlite3
import stat
import subprocess
import sys
import zlib
from collections import deque
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, wait
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import partial
from pathlib import Path
from threading import Event, RLock, Thread
from time import monotonic, perf_counter
from typing import Any, Literal, overload
from uuid import uuid4

from pydantic import BaseModel, Field, ValidationError

from oh_bros.check_rules import (
    _is_build_or_dependency_path as _is_build_or_dependency_path,
    _normalize_rel as _normalize_rel,
    dep_is_write, parse_task_dependency_ids, unmet_transitive_dependencies,
)
from oh_bros.ports import strip_inline_comment as _strip_inline_comment
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    DecisionKind,
    ObservedReport,
    RiskLevel,
    TaskBrief,
    TaskExecutionResult,
    TaskRole,
    TaskState,
    utc_now_iso,
)
from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.quality.blind_review import compute_spec_digest
from oh_bros.routing.ratchet import evaluate_diff_ast_ratchet, is_gate_surface_path
from oh_bros.routing.triage import triage_task_brief
from oh_bros.storage.checkpoint import (
    _CHECKPOINT_NAME,
    _MAX_CHECKPOINT_READ_BYTES as _MAX_CHECKPOINT_READ_BYTES,
    _read_checkpoint,
    _reject_json_constant as _reject_json_constant,
)
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import (
    ConflictError,
    Ledger,
    _now,
    _row_requires_budget_decision,
    _row_requires_context_decision,
    normalize_project_root,
)
from oh_bros.workspace.context_pack import _open_file_fd_safe
from oh_bros.workspace.feature_partitioner import PartitionPlan, validate_and_partition_feature
from oh_bros.workspace.integrator import (
    _DEFERRED_MARKER,
    IntegrationOutcome,
    _collect_integration_checks,
    _evaluate_release_gate,
    _git,
    _integrated_changed_files,
    _integrated_write_tasks,
    _integration_frozen_updates,
    _integration_state_id,
    _read_verification_failure_marker,
    _verification_deferred,
    compute_effective_spec_digest,
    integration_checks_error,
    integrate_accepted_tasks,
    integrate_batch,
)
from oh_bros.workspace.isolation import (
    _norm_link_target,
    _strip_extended_fs_prefix,
    detect_git_repo,
    is_reparse_or_symlink,
)
from oh_bros.workspace.project_contract import load_project_contract
from oh_bros.workspace.project_root import resolve_logical_workspace_root
from oh_bros.workspace.scope_lock import path_matches_pattern, scopes_overlap

OneWayDoorReason = Literal[
    "needs_decision",
    "task_superseded",
    "uncontracted_api_or_security",
    "merge_conflict",
    "scope_or_tampering_violation",
    "same_cause_halt",
    "apply_confirmation_required",
    "delivery_gate_unmet",
    "execution_failed",
]

ONE_WAY_DOOR_TRIGGERS: frozenset[str] = frozenset(
    {
        "needs_decision",
        "task_superseded",
        "uncontracted_api_or_security",
        "merge_conflict",
        "scope_or_tampering_violation",
        "same_cause_halt",
        "apply_confirmation_required",
        "delivery_gate_unmet",
        "execution_failed",
    }
)

# Ratchet triggers that represent API/schema/security boundary movement.
_CONTRACT_RATCHET_TRIGGERS = frozenset({"S7", "A1", "A3", "A8"})
# A8 (CI/verification gate loosening) is never bypassable: not by contract_paths, not by
# `allow_dependency_changes`, and not by `safety_override_reason`.
_GATE_LOOSENING_TRIGGERS = frozenset({"A8"})
_INTERRUPT_PRIORITY: dict[str, int] = {
    "needs_decision": 0,
    "scope_or_tampering_violation": 1,
    "same_cause_halt": 2,
    "uncontracted_api_or_security": 3,
    "merge_conflict": 4,
    "delivery_gate_unmet": 5,
    "apply_confirmation_required": 6,
    "execution_failed": 7,
}
_A3_FALLBACK_RE = re.compile(
    r"(\bsubprocess\b"
    r"|\bshell\s*=\s*True\b"
    r"|\beval\s*\("
    r"|\bexec\s*\("
    r"|\bos\.remove\b"
    r"|\bos\.unlink\b"
    r"|\bshutil\.rmtree\b"
    r"|\bgit\s+clean\b"
    r"|\bgit\s+reset\s+--hard\b"
    r"|\bchmod\b"
    r"|\bO_NOFOLLOW\b"
    r"|\bsandbox_mode\b"
    r"|\bevaluate_acp_permission\b"
    r"|\bdisable_shell_tools\b)"
)
_A3_KWARG_FALLBACK_RE = re.compile(
    r"(?<![A-Za-z0-9_.])(?:cwd|executable|shell|preexec_fn|creationflags|startupinfo)\s*=(?!=)"
)
_DIFF_GIT_PATH_RE = re.compile(r"^diff --git a/(?P<path>.+) b/(?P=path)$")
_DIFF_INDEX_RE = re.compile(
    r"^index (?P<old>[0-9a-fA-F]{4,64})\.\.(?P<new>[0-9a-fA-F]{4,64})(?: [0-7]{6})?$"
)
_EMPTY_BLOB_PREFIXES: tuple[str, ...] = ("e69de29", "473a0f4")
_EMPTY_BLOB_OIDS: tuple[str, ...] = (
    "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391",
    "473a0f4c3be8a93681a267e3b1e9a7dcda1185436fe141f7749120a303721813",
)
_HUNK_COUNT_RE = re.compile(
    r"^@@ -(?P<old_start>\d+)(?:,(?P<old_count>\d+))? "
    r"\+(?P<new_start>\d+)(?:,(?P<new_count>\d+))? @@"
)
_BINARY_FILES_RE = re.compile(r"^Binary files .+ and .+ differ$")
_BINARY_STANZA_RE = re.compile(r"^(?:literal|delta) (?P<size>\d+)$")
_GIT_BASE85_ALPHABET = (
    "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz!#$%&()*+-;<=>?@^_`{|}~"
)
_GIT_BASE85_DECODE: dict[str, int] = {ch: idx for idx, ch in enumerate(_GIT_BASE85_ALPHABET)}
_MAX_BINARY_STANZA_INFLATED_BYTES = 64 * 1024 * 1024
_DOC_ONLY_SUFFIXES = frozenset({".md", ".markdown", ".rst", ".txt", ".adoc"})
_BINARY_ASSET_SUFFIXES = frozenset(
    {
        ".png",
        ".jpg",
        ".jpeg",
        ".gif",
        ".webp",
        ".ico",
        ".bmp",
        ".tif",
        ".tiff",
        ".pdf",
        ".woff",
        ".woff2",
        ".ttf",
        ".otf",
        ".eot",
        ".mp3",
        ".mp4",
        ".wav",
        ".ogg",
        ".webm",
        ".avi",
        ".mov",
    }
)
_PATHS_OVERRIDE_LOCK = RLock()
_PREPARE_ENV_LOCK = _PATHS_OVERRIDE_LOCK
_RISK_RANK: dict[RiskLevel, int] = {
    RiskLevel.LOW: 0,
    RiskLevel.MEDIUM: 1,
    RiskLevel.HIGH: 2,
    RiskLevel.CRITICAL: 3,
}
_FAILURE_PEER_GRACE_S = 0.75
_WAVE_JOIN_S = 0.75
_REVIEW_BLOCKERS = frozenset({
    "missing_independent_review", "review_pending",
    "insufficient_independent_reviews", "non_passing_review_verdict",
})
_GIT_UNTRACKED_SCRATCH_DIRS = frozenset(
    {
        ".venv",
        "node_modules",
        ".oh-bros-cargo-target",
        "__pycache__",
        ".pytest_cache",
        ".mypy_cache",
        ".ruff_cache",
        ".hypothesis",
    }
)
_GIT_UNTRACKED_SCRATCH_FILES = frozenset({".oh-bros-hydrate.stamp"})


@dataclass(frozen=True)
class _SliceExpectation:
    """Normalized contract expectations used to bind an existing ledger task to a plan slice."""

    access: AccessMode
    write_scope: list[str]
    goal: str
    acceptance_criteria: list[AcceptanceCriterion]
    depends_on: list[str]
    role: TaskRole
    risk: RiskLevel
    frozen_paths: list[str]
    allow_dependency_changes: bool = False


class OneWayDoorInterrupt(BaseModel):
    """A hard stop that requires an explicit human/orchestrator decision."""

    reason: OneWayDoorReason
    task_id: str = ""
    detail: str = ""
    escalation_payload: dict[str, Any] = Field(default_factory=dict)


class DagRunState(BaseModel):
    """Persisted runtime state for one DAG run (`runtime_state.json`)."""

    run_id: str
    status: Literal["running", "completed_ready_for_apply", "completed_needs_review", "interrupted_one_way_door", "failed"]
    next_step: str | None = None
    completed_tasks: list[str] = Field(default_factory=list)
    merged_tasks: list[str] = Field(default_factory=list)
    review_tasks: list[str] = Field(default_factory=list)
    interrupt: OneWayDoorInterrupt | None = None
    batch_verified: bool = False
    verification_passed: bool = False
    review_passed: bool = False
    wall_clock_s: float = 0.0
    active_worker_s: float = 0.0
    dead_air_s: float = 0.0
    dead_air_ratio: float = 0.0
    applied_to_main: bool = False


def _validate_review_rounds(max_review_rounds: int) -> None:
    if type(max_review_rounds) is not int or max_review_rounds < 1:
        raise ValueError("max_review_rounds must be a positive integer")


def _review_task_ids(returned: Any) -> list[str]:
    if returned is None:
        return []
    if isinstance(returned, str):
        returned = [returned]
    if not isinstance(returned, (list, tuple, set)) or not all(
        isinstance(task_id, str) and task_id.strip() for task_id in returned
    ):
        raise TypeError("serial_review_hook must return None, a task_id str, or a collection of task_id strs")
    task_ids = [task_id.strip() for task_id in returned]
    return sorted(task_ids) if isinstance(returned, set) else task_ids


def _validate_run_id(run_id: Any) -> str:
    """Validate `run_id` using the canonical ledger/CLI contract before joining into filesystem paths."""
    from oh_bros.storage.sqlite_ledger import validate_run_id as _ledger_validate_run_id

    if not isinstance(run_id, str):
        raise ValueError(f"invalid_run_id: {run_id!r}")
    try:
        return _ledger_validate_run_id(run_id)
    except ValueError as exc:
        raise ValueError(f"invalid_run_id: {exc}") from exc


def _is_symlink_or_reparse(path: Path) -> bool:
    """Return True if `path` itself is a symlink or Windows NTFS junction/reparse point."""
    try:
        if path.is_symlink():
            return True
        return is_reparse_or_symlink(path)
    except OSError:
        return False


def _checkpoint_path(paths: OhBrosPaths, run_id: str) -> Path:
    """Resolve and confine `<runs_dir>/<run_id>/runtime_state.json` inside `paths.runs_dir`."""
    safe_run_id = _validate_run_id(run_id)
    runs_root = paths.runs_dir.resolve()
    raw_run_dir = runs_root / safe_run_id
    if _is_symlink_or_reparse(raw_run_dir):
        raise ValueError(
            f"run_id_checkpoint_collision: run directory {raw_run_dir} is a symlink or reparse point"
        )
    expected_run_dir = raw_run_dir.resolve()
    if not expected_run_dir.is_relative_to(runs_root) or expected_run_dir == runs_root:
        raise ValueError(f"invalid_run_id: run directory escapes runs_dir: {run_id!r}")
    if expected_run_dir.parent != runs_root or expected_run_dir.name != safe_run_id:
        raise ValueError(
            f"run_id_checkpoint_collision: directory {expected_run_dir.name!r} collides with run_id {safe_run_id!r}"
        )

    raw_checkpoint = raw_run_dir / _CHECKPOINT_NAME
    if _is_symlink_or_reparse(raw_checkpoint):
        raise ValueError(
            f"run_id_checkpoint_collision: checkpoint {raw_checkpoint} is a symlink or reparse point"
        )
    resolved_checkpoint = raw_checkpoint.resolve()
    if not resolved_checkpoint.is_relative_to(runs_root):
        raise ValueError(f"invalid_run_id: checkpoint escapes runs_dir: {run_id!r}")
    if (
        resolved_checkpoint.name != _CHECKPOINT_NAME
        or resolved_checkpoint.parent.resolve() != expected_run_dir
    ):
        raise ValueError(
            f"run_id_checkpoint_collision: checkpoint {raw_checkpoint} resolved to {resolved_checkpoint}"
        )
    return resolved_checkpoint


def _assert_no_checkpoint_collision(
    paths: OhBrosPaths, run_id: str, checkpoint: Path | None = None
) -> Path:
    """Refuse to overwrite another run's checkpoint on case-insensitive FS or symlink aliases."""
    resolved_cp = _checkpoint_path(paths, run_id)
    if checkpoint is not None and checkpoint != resolved_cp:
        raise ValueError(
            f"run_id_checkpoint_collision: checkpoint {checkpoint} does not match expected {resolved_cp}"
        )
    safe_run_id = _validate_run_id(run_id)
    run_dir = resolved_cp.parent
    if run_dir.exists() and run_dir.name != safe_run_id:
        raise ValueError(
            f"run_id_checkpoint_collision: directory {run_dir.name!r} collides with run_id {safe_run_id!r}"
        )
    if resolved_cp.is_file():
        try:
            existing = json.loads(resolved_cp.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            existing = None
        if isinstance(existing, dict):
            stored_candidates: list[Any] = [existing.get("run_id")]
            if isinstance(existing.get("plan"), dict):
                stored_candidates.append(existing["plan"].get("run_id"))
            if isinstance(existing.get("state"), dict):
                stored_candidates.append(existing["state"].get("run_id"))
            for stored_id in stored_candidates:
                if isinstance(stored_id, str) and stored_id.strip() and stored_id != safe_run_id:
                    raise ValueError(
                        f"run_id_checkpoint_collision: checkpoint {resolved_cp} belongs to "
                        f"run_id {stored_id!r}, refusing to overwrite for {safe_run_id!r}"
                    )
    return resolved_cp


def load_runtime_checkpoint_readonly(run_dir: Path) -> dict[str, Any] | None:
    """Compatibility entry for callers using the runtime's guarded workspace opener."""
    return _read_checkpoint(run_dir, _is_symlink_or_reparse, _open_file_fd_safe)


@contextmanager
def _override_paths_env(
    paths: OhBrosPaths | None,
) -> Iterator[None]:
    """Bind path lookups in nested preparation services to the injected runtime paths."""
    if paths is None:
        yield
        return
    import oh_bros.paths as paths_mod

    overrides = {
        "OH_BROS_DATA_DIR": str(paths.data_dir),
        "OH_BROS_CONFIG_DIR": str(paths.config_dir),
        "OH_BROS_CACHE_DIR": str(paths.cache_dir),
        "OH_BROS_WORKTREE_ROOT": str(paths.default_worktree_root),
        "OH_BROS_GLOBAL_PLUGIN_DIR": str(paths.global_plugin_dir),
    }

    def _bound_resolve_paths() -> OhBrosPaths:
        return paths

    with _PATHS_OVERRIDE_LOCK:
        saved = {key: os.environ.get(key) for key in overrides}
        orig_paths_resolve = paths_mod.resolve_paths
        try:
            for key, value in overrides.items():
                os.environ[key] = value
            paths_mod.resolve_paths = _bound_resolve_paths
            yield
        finally:
            paths_mod.resolve_paths = orig_paths_resolve
            for key, old in saved.items():
                if old is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = old


def _has_git_segment(rel_path: str) -> bool:
    """Return True if any path component resolves to `.git` (case-insensitive, trailing dots/spaces stripped)."""
    return any(
        part.rstrip(". ").lower() == ".git"
        for part in rel_path.replace("\\", "/").split("/")
        if part
    )


def _safe_worktree_join(worktree: Path, parts: Sequence[str]) -> Path | None:
    """Join validated relative path segments under `worktree`, failing closed on backslash segments on Windows."""
    if not parts:
        return None
    if sys.platform == "win32" and any("\\" in part for part in parts):
        return None
    return worktree.joinpath(*parts)


def _clean_raw_rel(
    path: str,
    *,
    strip_trailing_slash: bool = False,
    preserve_backslashes: bool = True,
) -> str:
    """Normalize leading `./` and `/` segments WITHOUT stripping spaces or literal quotes.

    Git porcelain `-z` always emits `/` as the directory separator on every platform, so
    `preserve_backslashes=True` (the default) preserves literal `\\` characters in POSIX filenames.
    """
    if not path or "\0" in path:
        return ""
    text = path if preserve_backslashes else path.replace("\\", "/")
    had_trailing_slash = text.endswith("/")
    while text.startswith("./"):
        text = text[2:]
    if not text or text.startswith("/"):
        return ""
    if len(text) >= 2 and text[1] == ":":
        return ""
    parts: list[str] = []
    for part in text.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            return ""
        parts.append(part)
    if not parts:
        return ""
    joined = "/".join(parts)
    if had_trailing_slash and not strip_trailing_slash:
        return joined + "/"
    return joined


def _is_untracked_scratch_path(path: str, *, preserve_backslashes: bool = True) -> bool:
    """Return True only for exact untracked hydration/harness scratch entries (preserving raw spaces/quotes)."""
    rel = path if preserve_backslashes else path.replace("\\", "/")
    parts = [part for part in rel.split("/") if part not in ("", ".")]
    if not parts or ".." in parts:
        return False
    if _has_git_segment(rel):
        return False
    if parts[-1] == _DEFERRED_MARKER:
        return False
    if any(part in _GIT_UNTRACKED_SCRATCH_DIRS for part in parts):
        return True
    return parts[-1] in _GIT_UNTRACKED_SCRATCH_FILES


def _parse_reparse_identity(raw: Mapping[str, Any]) -> dict[str, Any] | None:
    """Extract optional target identity fields (`target_realpath`, `target_dev`, `target_ino`, `target_is_dir`)."""
    if raw.get("_invalid"):
        return {"_invalid": True}
    keys = ("target_realpath", "target_dev", "target_ino", "target_is_dir")
    if not any(k in raw and raw[k] is not None for k in keys):
        return None
    ident: dict[str, Any] = {}
    if "target_realpath" in raw and raw["target_realpath"] is not None:
        raw_rp = raw["target_realpath"]
        if not isinstance(raw_rp, str) or not raw_rp.strip():
            return {"_invalid": True}
        norm_rp = _norm_link_target(raw_rp.strip())
        if not norm_rp:
            return {"_invalid": True}
        ident["target_realpath"] = norm_rp
    for int_key in ("target_dev", "target_ino"):
        if int_key in raw and raw[int_key] is not None:
            raw_int = raw[int_key]
            if not isinstance(raw_int, int) or isinstance(raw_int, bool) or raw_int < 0:
                return {"_invalid": True}
            ident[int_key] = raw_int
    if "target_is_dir" in raw and raw["target_is_dir"] is not None:
        raw_is_dir = raw["target_is_dir"]
        if not isinstance(raw_is_dir, bool):
            return {"_invalid": True}
        ident["target_is_dir"] = raw_is_dir
    if ("target_dev" in ident) != ("target_ino" in ident):
        return {"_invalid": True}
    return ident if ident else None


def _scratch_dir_has_unapproved_entries(
    worktree: Path,
    dir_path: Path,
    *,
    approved: Mapping[str, str],
    target_identities: Mapping[str, Mapping[str, Any]] | None = None,
) -> bool:
    """Recursively walk a scratch directory without following links; fail closed on errors or unapproved items."""
    walk_failed = False

    def _on_walk_error(_exc: OSError) -> None:
        nonlocal walk_failed
        walk_failed = True

    for root, dirs, files in os.walk(dir_path, followlinks=False, onerror=_on_walk_error):
        if walk_failed:
            return True
        root_p = Path(root)
        kept_dirs: list[str] = []
        for dname in dirs:
            dpath = root_p / dname
            try:
                drel = dpath.relative_to(worktree).as_posix()
                d_is_link = is_reparse_or_symlink(dpath)
            except (OSError, ValueError):
                return True
            if _has_git_segment(drel) or dname == _DEFERRED_MARKER:
                return True
            if d_is_link:
                if drel not in approved or not _is_approved_reparse_link(
                    worktree,
                    f"{drel}/",
                    approved,
                    target_identities,
                    preserve_backslashes=True,
                ):
                    return True
                continue
            if drel in approved:
                return True
            if not _is_untracked_scratch_path(drel, preserve_backslashes=True):
                return True
            kept_dirs.append(dname)
        dirs[:] = kept_dirs
        for fname in files:
            fpath = root_p / fname
            try:
                frel = fpath.relative_to(worktree).as_posix()
                f_is_link = is_reparse_or_symlink(fpath)
            except (OSError, ValueError):
                return True
            if _has_git_segment(frel) or fname == _DEFERRED_MARKER:
                return True
            if f_is_link:
                if frel not in approved or not _is_approved_reparse_link(
                    worktree,
                    frel,
                    approved,
                    target_identities,
                    preserve_backslashes=True,
                ):
                    return True
                continue
            if frel in approved:
                return True
            try:
                st = os.lstat(fpath)
            except OSError:
                return True
            if not stat.S_ISREG(st.st_mode):
                return True
            if not _is_untracked_scratch_path(frel, preserve_backslashes=True):
                return True
    return walk_failed


def _scratch_path_is_unapproved_reparse(
    worktree: Path,
    rel_path: str,
    *,
    allowed_reparse: Mapping[str, str] | None = None,
    target_identities: Mapping[str, Mapping[str, Any]] | None = None,
    preserve_backslashes: bool = True,
    checked_scratch_dirs: dict[str, bool] | None = None,
) -> bool:
    """Return True if a scratch path fails ancestor/leaf reparse checks or recursive directory validation."""
    raw_norm = _clean_raw_rel(
        rel_path, strip_trailing_slash=False, preserve_backslashes=preserve_backslashes
    )
    if not raw_norm:
        return True
    clean = raw_norm.rstrip("/")
    if not clean or _has_git_segment(clean) or clean.rsplit("/", 1)[-1] == _DEFERRED_MARKER:
        return True
    parts = clean.split("/")
    full = _safe_worktree_join(worktree, parts)
    if full is None:
        return True
    approved = allowed_reparse or {}
    cur = worktree
    prefix_parts: list[str] = []
    for ancestor in parts[:-1]:
        cur = cur / ancestor
        prefix_parts.append(ancestor)
        anc_rel = "/".join(prefix_parts)
        try:
            anc_is_link = is_reparse_or_symlink(cur)
        except OSError:
            return True
        if anc_is_link:
            if anc_rel not in approved or not _is_approved_reparse_link(
                worktree,
                f"{anc_rel}/",
                approved,
                target_identities,
                preserve_backslashes=preserve_backslashes,
            ):
                return True
    try:
        if is_reparse_or_symlink(full):
            return True
        st = os.lstat(full)
    except OSError:
        return True
    if clean in approved:
        return True
    if stat.S_ISDIR(st.st_mode) or raw_norm.endswith("/"):
        if not stat.S_ISDIR(st.st_mode):
            return True
        if not any(part in _GIT_UNTRACKED_SCRATCH_DIRS for part in parts):
            return True
        if checked_scratch_dirs is not None and clean in checked_scratch_dirs:
            return checked_scratch_dirs[clean]
        has_issues = _scratch_dir_has_unapproved_entries(
            worktree, full, approved=approved, target_identities=target_identities
        )
        if checked_scratch_dirs is not None:
            checked_scratch_dirs[clean] = has_issues
        return has_issues
    if not stat.S_ISREG(st.st_mode):
        return True
    # Also verify the enclosing scratch directory once (catches hidden symlinks/empty-target NTFS junctions).
    scratch_idx = next((i for i, part in enumerate(parts[:-1]) if part in _GIT_UNTRACKED_SCRATCH_DIRS), None)
    if scratch_idx is not None:
        scratch_root_parts = parts[: scratch_idx + 1]
        scratch_root_rel = "/".join(scratch_root_parts)
        if checked_scratch_dirs is not None and scratch_root_rel in checked_scratch_dirs:
            return checked_scratch_dirs[scratch_root_rel]
        scratch_root_path = _safe_worktree_join(worktree, scratch_root_parts)
        if scratch_root_path is None:
            return True
        has_issues = _scratch_dir_has_unapproved_entries(
            worktree, scratch_root_path, approved=approved, target_identities=target_identities
        )
        if checked_scratch_dirs is not None:
            checked_scratch_dirs[scratch_root_rel] = has_issues
        return has_issues
    return False


@overload
def _load_hydration_managed_paths(
    run_dir: Path | None,
    *,
    include_identities: Literal[False] = False,
) -> tuple[set[str], dict[str, str]]: ...


@overload
def _load_hydration_managed_paths(
    run_dir: Path | None,
    *,
    include_identities: Literal[True],
) -> tuple[set[str], dict[str, str], dict[str, dict[str, Any]]]: ...


def _load_hydration_managed_paths(
    run_dir: Path | None,
    *,
    include_identities: bool = False,
) -> tuple[set[str], dict[str, str]] | tuple[set[str], dict[str, str], dict[str, dict[str, Any]]]:
    """Return hydration-managed copied files, approved reparse targets, and optional target identities."""
    if run_dir is None:
        return (set(), {}, {}) if include_identities else (set(), {})
    integration_dir = run_dir / "integration"
    hydration_dir = integration_dir / "hydration"
    manifest = hydration_dir / "hydration_manifest.json"
    if (
        _is_symlink_or_reparse(run_dir)
        or _is_symlink_or_reparse(integration_dir)
        or _is_symlink_or_reparse(hydration_dir)
        or _is_symlink_or_reparse(manifest)
    ):
        return (set(), {}, {}) if include_identities else (set(), {})
    try:
        data = json.loads(manifest.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return (set(), {}, {}) if include_identities else (set(), {})
    if not isinstance(data, dict):
        return (set(), {}, {}) if include_identities else (set(), {})

    copied: set[str] = set()
    for key in ("copied_env_files", "copied_files"):
        entries = data.get(key)
        if not isinstance(entries, list):
            continue
        for item in entries:
            if not isinstance(item, str):
                continue
            clean = _clean_raw_rel(item, strip_trailing_slash=True, preserve_backslashes=False)
            if clean and not _has_git_segment(clean) and clean.rsplit("/", 1)[-1] != _DEFERRED_MARKER:
                copied.add(clean)

    approved_targets: dict[str, str] = {}
    target_identities: dict[str, dict[str, Any]] = {}
    reparse_entries = data.get("allowed_reparse")
    if isinstance(reparse_entries, list):
        for item in reparse_entries:
            if not isinstance(item, Mapping):
                continue
            raw_rel = item.get("rel_path")
            raw_target = item.get("normalized_target") or item.get("resolved_target")
            if not isinstance(raw_rel, str) or not isinstance(raw_target, str) or not raw_target.strip():
                continue
            clean = _clean_raw_rel(raw_rel, strip_trailing_slash=True, preserve_backslashes=False)
            norm_target = _norm_link_target(raw_target.strip())
            if (
                clean
                and norm_target
                and not _has_git_segment(clean)
                and clean.rsplit("/", 1)[-1] != _DEFERRED_MARKER
            ):
                prev_target = approved_targets.get(clean)
                approved_targets[clean] = norm_target
                parsed_ident = _parse_reparse_identity(item)
                if parsed_ident is not None:
                    target_identities[clean] = parsed_ident
                elif prev_target is not None and prev_target != norm_target:
                    target_identities.pop(clean, None)

    targets_map = data.get("allowed_reparse_targets")
    if isinstance(targets_map, Mapping):
        for raw_rel, raw_target in targets_map.items():
            if not isinstance(raw_rel, str):
                continue
            clean = _clean_raw_rel(raw_rel, strip_trailing_slash=True, preserve_backslashes=False)
            if not clean or _has_git_segment(clean) or clean.rsplit("/", 1)[-1] == _DEFERRED_MARKER:
                continue
            if not isinstance(raw_target, str) or not raw_target.strip():
                approved_targets.pop(clean, None)
                target_identities.pop(clean, None)
                continue
            norm_target = _norm_link_target(raw_target.strip())
            if norm_target:
                prev_target = approved_targets.get(clean)
                approved_targets[clean] = norm_target
                if prev_target is not None and prev_target != norm_target:
                    target_identities.pop(clean, None)
            else:
                approved_targets.pop(clean, None)
                target_identities.pop(clean, None)

    identities_map = data.get("allowed_reparse_target_identities")
    if isinstance(identities_map, Mapping):
        for raw_rel, raw_ident in identities_map.items():
            if not isinstance(raw_rel, str):
                continue
            clean = _clean_raw_rel(raw_rel, strip_trailing_slash=True, preserve_backslashes=False)
            if not clean or clean not in approved_targets:
                continue
            if not isinstance(raw_ident, Mapping):
                target_identities[clean] = {"_invalid": True}
                continue
            parsed_ident = _parse_reparse_identity(raw_ident)
            if parsed_ident is None:
                continue
            existing = target_identities.get(clean)
            if existing is None:
                target_identities[clean] = parsed_ident
            elif existing.get("_invalid") or parsed_ident.get("_invalid"):
                target_identities[clean] = {"_invalid": True}
            else:
                merged = dict(existing)
                conflict = False
                for ident_key, ident_val in parsed_ident.items():
                    if ident_key in merged and merged[ident_key] != ident_val:
                        conflict = True
                        break
                    merged[ident_key] = ident_val
                target_identities[clean] = {"_invalid": True} if conflict else merged

    if include_identities:
        return copied, approved_targets, target_identities
    return copied, approved_targets


def _is_approved_reparse_link(
    worktree: Path,
    rel_path: str,
    approved_targets: Mapping[str, str],
    target_identities: Mapping[str, Mapping[str, Any]] | None = None,
    *,
    preserve_backslashes: bool = True,
) -> bool:
    """Return True iff `worktree / rel_path` is an unchained approved reparse/symlink matching target identity."""
    raw_norm = _clean_raw_rel(
        rel_path, strip_trailing_slash=False, preserve_backslashes=preserve_backslashes
    )
    if not raw_norm:
        return False
    require_dir = raw_norm.endswith("/")
    clean_rel = raw_norm.rstrip("/")
    if not clean_rel or _has_git_segment(clean_rel) or clean_rel.rsplit("/", 1)[-1] == _DEFERRED_MARKER:
        return False
    expected = approved_targets.get(clean_rel)
    if not isinstance(expected, str) or not expected.strip():
        return False
    expected_norm = _norm_link_target(expected.strip())
    if not expected_norm:
        return False
    parsed_ident: dict[str, Any] | None = None
    if target_identities is not None and clean_rel in target_identities:
        raw_ident = target_identities[clean_rel]
        if not isinstance(raw_ident, Mapping):
            return False
        parsed_ident = _parse_reparse_identity(raw_ident)
        if parsed_ident is not None and parsed_ident.get("_invalid"):
            return False
    parts = clean_rel.split("/")
    full = _safe_worktree_join(worktree, parts)
    if full is None:
        return False
    cur = worktree
    for ancestor in parts[:-1]:
        cur = cur / ancestor
        try:
            if is_reparse_or_symlink(cur):
                return False
        except OSError:
            return False
    try:
        if not is_reparse_or_symlink(full):
            return False
        raw_target = os.readlink(full)
        link_st = os.lstat(full)
    except (OSError, NotImplementedError):
        return False
    clean_actual = _strip_extended_fs_prefix(raw_target)
    actual_norm = _norm_link_target(raw_target)
    if os.path.isabs(clean_actual):
        target_path = Path(os.path.normpath(clean_actual))
    else:
        target_path = Path(
            os.path.normpath(os.path.join(os.path.realpath(os.fspath(full.parent)), clean_actual))
        )
    if actual_norm != expected_norm:
        matched = False
        if os.path.isabs(clean_actual):
            if _norm_link_target(os.fspath(target_path)) == expected_norm:
                matched = True
        else:
            parent_real = os.path.realpath(os.fspath(full.parent))
            parent_abs = os.path.abspath(os.fspath(full.parent))
            for base_dir in (parent_real, parent_abs):
                cand = os.path.normpath(os.path.join(base_dir, clean_actual))
                if _norm_link_target(cand) == expected_norm:
                    target_path = Path(cand)
                    matched = True
                    break
        if not matched:
            return False

    if parsed_ident is not None and "target_realpath" in parsed_ident:
        expected_final_norm = str(parsed_ident["target_realpath"])
    else:
        expected_clean = _strip_extended_fs_prefix(expected.strip())
        if os.path.isabs(expected_clean):
            expected_final_norm = _norm_link_target(os.path.normpath(expected_clean))
        else:
            expected_final_norm = _norm_link_target(
                os.path.normpath(os.path.join(os.path.realpath(os.fspath(full.parent)), expected_clean))
            )
    if not expected_final_norm:
        return False

    try:
        # Reject chained reparse points/symlinks: the approved target itself must not be a link.
        if is_reparse_or_symlink(target_path):
            return False
        st_target = os.lstat(target_path)
        st_link = os.stat(full)
        actual_final_norm = _norm_link_target(os.path.realpath(os.fspath(full)))
        target_final_norm = _norm_link_target(os.path.realpath(os.fspath(target_path)))
    except OSError:
        return False
    if actual_final_norm != expected_final_norm or target_final_norm != expected_final_norm:
        return False
    if not os.path.samestat(st_link, st_target):
        return False

    target_is_dir = stat.S_ISDIR(st_link.st_mode)
    target_is_file = stat.S_ISREG(st_link.st_mode)
    if not (target_is_dir or target_is_file):
        return False
    if stat.S_ISDIR(st_target.st_mode) != target_is_dir or stat.S_ISREG(st_target.st_mode) != target_is_file:
        return False
    if require_dir and not target_is_dir:
        return False
    if sys.platform == "win32":
        link_attrs = int(getattr(link_st, "st_file_attributes", 0))
        link_is_dir = bool(link_attrs & 0x10) or stat.S_ISDIR(link_st.st_mode)
        if link_is_dir != target_is_dir:
            return False
    if parsed_ident is not None:
        if "target_dev" in parsed_ident and "target_ino" in parsed_ident:
            exp_dev = int(parsed_ident["target_dev"])
            exp_ino = int(parsed_ident["target_ino"])
            if st_target.st_dev != exp_dev or st_target.st_ino != exp_ino:
                return False
            if st_link.st_dev != exp_dev or st_link.st_ino != exp_ino:
                return False
        if "target_is_dir" in parsed_ident:
            exp_is_dir = bool(parsed_ident["target_is_dir"])
            if stat.S_ISDIR(st_target.st_mode) != exp_is_dir or target_is_dir != exp_is_dir:
                return False
    return True


def _is_hydration_managed_path(
    worktree: Path,
    rel_path: str,
    copied_files: set[str],
    allowed_reparse: Mapping[str, str],
    target_identities: Mapping[str, Mapping[str, Any]] | None = None,
    *,
    preserve_backslashes: bool = True,
) -> bool:
    if not copied_files and not allowed_reparse:
        return False
    norm = _clean_raw_rel(
        rel_path, strip_trailing_slash=False, preserve_backslashes=preserve_backslashes
    )
    if not norm:
        return False
    is_dir_entry = norm.endswith("/")
    clean = norm.rstrip("/")
    if not clean or _has_git_segment(clean) or clean.rsplit("/", 1)[-1] == _DEFERRED_MARKER:
        return False
    if clean in allowed_reparse:
        return _is_approved_reparse_link(
            worktree,
            norm,
            allowed_reparse,
            target_identities,
            preserve_backslashes=preserve_backslashes,
        )
    matching_ancestors = [d for d in allowed_reparse if clean.startswith(f"{d}/")]
    if matching_ancestors:
        return all(
            _is_approved_reparse_link(
                worktree,
                f"{d}/",
                allowed_reparse,
                target_identities,
                preserve_backslashes=preserve_backslashes,
            )
            for d in matching_ancestors
        )
    parts = clean.split("/")
    full_path = _safe_worktree_join(worktree, parts)
    if full_path is None:
        return False
    cur = worktree
    for ancestor in parts[:-1]:
        cur = cur / ancestor
        try:
            if is_reparse_or_symlink(cur):
                return False
        except OSError:
            return False
    if not is_dir_entry:
        return clean in copied_files and not _is_symlink_or_reparse(full_path)
    prefix = f"{clean}/"
    has_managed_child = any(p.startswith(prefix) for p in copied_files) or any(
        d.startswith(prefix) for d in allowed_reparse
    )
    if not has_managed_child:
        return False
    dir_path = full_path
    if _is_symlink_or_reparse(dir_path) or not dir_path.is_dir():
        return False
    found_any = False
    walk_failed = False

    def _on_walk_error(_exc: OSError) -> None:
        nonlocal walk_failed
        walk_failed = True

    for root, dirs, files in os.walk(dir_path, followlinks=False, onerror=_on_walk_error):
        if walk_failed:
            return False
        root_p = Path(root)
        kept_dirs: list[str] = []
        for dname in dirs:
            dpath = root_p / dname
            try:
                drel = dpath.relative_to(worktree).as_posix()
                d_is_link = is_reparse_or_symlink(dpath)
            except (OSError, ValueError):
                return False
            if _has_git_segment(drel) or dname == _DEFERRED_MARKER:
                return False
            if drel in allowed_reparse:
                if not _is_approved_reparse_link(
                    worktree,
                    f"{drel}/",
                    allowed_reparse,
                    target_identities,
                    preserve_backslashes=True,
                ):
                    return False
                found_any = True
                continue
            if d_is_link:
                return False
            if _is_untracked_scratch_path(drel, preserve_backslashes=True):
                found_any = True
            kept_dirs.append(dname)
        dirs[:] = kept_dirs
        for fname in files:
            fpath = root_p / fname
            try:
                frel = fpath.relative_to(worktree).as_posix()
                f_is_link = is_reparse_or_symlink(fpath)
            except (OSError, ValueError):
                return False
            if _has_git_segment(frel) or fname == _DEFERRED_MARKER:
                return False
            found_any = True
            if frel in allowed_reparse:
                if not _is_approved_reparse_link(
                    worktree,
                    frel,
                    allowed_reparse,
                    target_identities,
                    preserve_backslashes=True,
                ):
                    return False
                continue
            if f_is_link:
                return False
            if _is_untracked_scratch_path(frel, preserve_backslashes=True):
                continue
            if frel in copied_files:
                continue
            return False
    if walk_failed:
        return False
    return found_any


def _git_worktree_unclean(worktree: Path, *, run_dir: Path | None = None) -> list[str]:
    """Return unexpected tracked changes or untracked/ignored non-scratch files in a Git integration worktree."""
    raw = _git(
        worktree,
        "status",
        "--porcelain=v1",
        "--untracked-files=all",
        "--ignored=matching",
        "--no-renames",
        "-z",
    )
    copied_files, allowed_reparse, target_identities = _load_hydration_managed_paths(
        run_dir, include_identities=True
    )
    checked_scratch_dirs: dict[str, bool] = {}
    unclean: list[str] = []
    for entry_bytes in raw.split(b"\0"):
        if not entry_bytes:
            continue
        entry = os.fsdecode(entry_bytes)
        if len(entry) < 4 or entry[2] != " ":
            if entry:
                unclean.append(entry)
            continue
        status_code = entry[:2]
        rel_path = entry[3:]
        # Never ignore tracked modifications/additions/deletions, even inside scratch dirs.
        if status_code not in ("??", "!!"):
            unclean.append(entry)
            continue
        norm_rel = _clean_raw_rel(rel_path, strip_trailing_slash=False, preserve_backslashes=True)
        clean_rel = norm_rel.rstrip("/")
        if clean_rel and (
            clean_rel in allowed_reparse
            or any(clean_rel.startswith(f"{cand}/") for cand in allowed_reparse)
        ):
            try:
                is_managed = _is_hydration_managed_path(
                    worktree,
                    rel_path,
                    copied_files,
                    allowed_reparse,
                    target_identities,
                    preserve_backslashes=True,
                )
            except OSError:
                is_managed = False
            if is_managed:
                continue
            unclean.append(entry)
            continue
        if _is_untracked_scratch_path(rel_path, preserve_backslashes=True) and not _scratch_path_is_unapproved_reparse(
            worktree,
            rel_path,
            allowed_reparse=allowed_reparse,
            target_identities=target_identities,
            preserve_backslashes=True,
            checked_scratch_dirs=checked_scratch_dirs,
        ):
            continue
        try:
            is_managed = _is_hydration_managed_path(
                worktree,
                rel_path,
                copied_files,
                allowed_reparse,
                target_identities,
                preserve_backslashes=True,
            )
        except OSError:
            is_managed = False
        if is_managed:
            continue
        unclean.append(entry)
    for rel in sorted(allowed_reparse):
        full = _safe_worktree_join(worktree, rel.split("/"))
        if full is None:
            unclean.append(f"{rel} (missing or unapproved reparse)")
            continue
        try:
            approved_ok = os.path.lexists(full) and _is_approved_reparse_link(
                worktree, rel, allowed_reparse, target_identities
            )
        except OSError:
            approved_ok = False
        if not approved_ok:
            unclean.append(f"{rel} (missing or unapproved reparse)")
    return unclean


def _path_is_contracted(rel_path: str, contract_paths: Sequence[str]) -> bool:
    if not rel_path:
        return True
    normalized = _normalize_rel(rel_path)
    if not normalized:
        return True
    return any(
        path_matches_pattern(normalized, _normalize_rel(pattern) or str(pattern))
        for pattern in contract_paths
    )


def _observed_paths(observed: ObservedReport) -> list[str]:
    paths: list[str] = []
    for raw in (*observed.diff_files, *observed.untracked_files):
        norm = _normalize_rel(raw)
        if norm and norm not in paths:
            paths.append(norm)
    return paths


def _is_doc_only_path(rel: str) -> bool:
    norm = _normalize_rel(rel).lower()
    if not norm or _is_build_or_dependency_path(norm):
        return False
    return Path(norm).suffix in _DOC_ONLY_SUFFIXES


def _is_binary_asset_path(rel: str) -> bool:
    norm = _normalize_rel(rel).lower()
    if not norm or _is_build_or_dependency_path(norm):
        return False
    return Path(norm).suffix in _BINARY_ASSET_SUFFIXES


def _is_empty_blob_oid(oid: str) -> bool:
    low = oid.lower()
    return len(low) >= 7 and any(
        low.startswith(prefix) and full.startswith(low)
        for prefix, full in zip(_EMPTY_BLOB_PREFIXES, _EMPTY_BLOB_OIDS, strict=True)
    )


def _extract_file_marker_path(line: str, prefix: str, strip_prefix: str) -> str | None:
    if not line.startswith(prefix):
        return None
    cand = line[len(prefix) :].split("\t", 1)[0].strip()
    if cand == "/dev/null":
        return "/dev/null"
    if cand.startswith(strip_prefix) and len(cand) > len(strip_prefix):
        norm = _normalize_rel(cand[len(strip_prefix) :])
        return norm or None
    return None


def _is_paired_file_header(old_line: str, new_line: str) -> bool:
    old_path = _extract_file_marker_path(old_line, "--- ", "a/")
    if not old_path:
        return False
    new_path = _extract_file_marker_path(new_line, "+++ ", "b/")
    if not new_path:
        return False
    if old_path == "/dev/null" and new_path == "/dev/null":
        return False
    return old_path == "/dev/null" or new_path == "/dev/null" or old_path == new_path


def _decode_git_base85_line(line: str) -> bytes | None:
    """Decode one `GIT binary patch` base85 payload line or return None if malformed/truncated."""
    if len(line) < 6 or len(line) > 66:
        return None
    length_ch = line[0]
    if "A" <= length_ch <= "Z":
        raw_len = ord(length_ch) - ord("A") + 1
    elif "a" <= length_ch <= "z":
        raw_len = ord(length_ch) - ord("a") + 27
    else:
        return None
    payload = line[1:]
    if len(payload) != ((raw_len + 3) // 4) * 5:
        return None
    out = bytearray()
    for offset in range(0, len(payload), 5):
        acc = 0
        for ch in payload[offset : offset + 5]:
            digit = _GIT_BASE85_DECODE.get(ch)
            if digit is None:
                return None
            acc = acc * 85 + digit
        if acc > 0xFFFFFFFF:
            return None
        out.extend(acc.to_bytes(4, "big"))
    return bytes(out[:raw_len])


def _verify_git_binary_stanza(compressed: bytes, expected_size: int) -> bool:
    """Return True iff `compressed` is a complete zlib stream inflating to exact `expected_size` bytes."""
    if not compressed or expected_size < 0 or expected_size > _MAX_BINARY_STANZA_INFLATED_BYTES:
        return False
    decomp = zlib.decompressobj()
    total = 0
    buf = compressed
    try:
        while buf and not decomp.eof:
            chunk = decomp.decompress(buf, 65536)
            total += len(chunk)
            if total > expected_size:
                return False
            next_buf = decomp.unconsumed_tail
            if not next_buf:
                break
            if not chunk and len(next_buf) >= len(buf):
                return False
            buf = next_buf
        tail = decomp.flush()
        total += len(tail)
    except zlib.error:
        return False
    return decomp.eof and not decomp.unused_data and not decomp.unconsumed_tail and total == expected_size


def _diff_section_has_body(section: str) -> bool:
    """Return True iff a per-file diff section has complete, untruncated hunk/body content."""
    if not section:
        return False
    lines = section[:-1].split("\n") if section.endswith("\n") else section.split("\n")
    lines = [line[:-1] if line.endswith("\r") else line for line in lines]

    has_file_markers = False
    pending_file_markers = False
    has_new_file_mode = False
    has_deleted_file_mode = False
    has_rename_from = False
    has_rename_to = False
    has_similarity_partial = False
    has_old_mode = False
    has_new_mode = False
    saw_index_line = False
    index_malformed = False
    index_old = ""
    index_new = ""
    has_binary_body = False
    in_binary_patch = False
    in_binary_stanza = False
    binary_stanzas_complete = 0
    binary_payload_lines = 0
    binary_stanza_size = 0
    binary_stanza_buf = bytearray()

    saw_hunk_header = False
    complete_hunks = 0
    in_hunk = False
    expected_old = 0
    expected_new = 0
    seen_old = 0
    seen_new = 0

    def _finish_active_hunk() -> bool:
        nonlocal in_hunk, complete_hunks, pending_file_markers
        if not in_hunk:
            return True
        if seen_old != expected_old or seen_new != expected_new:
            return False
        if expected_old > 0 or expected_new > 0:
            complete_hunks += 1
            pending_file_markers = False
        in_hunk = False
        return True

    def _finish_active_binary_stanza() -> bool:
        nonlocal in_binary_stanza, binary_stanzas_complete, binary_payload_lines, binary_stanza_size
        if not in_binary_stanza:
            return True
        if binary_payload_lines <= 0:
            return False
        if not _verify_git_binary_stanza(bytes(binary_stanza_buf), binary_stanza_size):
            return False
        binary_stanzas_complete += 1
        in_binary_stanza = False
        binary_payload_lines = 0
        binary_stanza_size = 0
        binary_stanza_buf.clear()
        return True

    for idx, raw in enumerate(lines):
        if in_binary_patch:
            if raw.startswith("diff --git "):
                if in_binary_stanza or binary_stanzas_complete <= 0:
                    return False
                has_binary_body = False
                in_binary_patch = False
            elif in_binary_stanza:
                if raw == "":
                    if not _finish_active_binary_stanza():
                        return False
                    continue
                decoded = _decode_git_base85_line(raw)
                if decoded is None:
                    return False
                binary_stanza_buf.extend(decoded)
                binary_payload_lines += 1
                continue
            else:
                if raw == "":
                    if binary_stanzas_complete <= 0:
                        return False
                    continue
                stanza_m = _BINARY_STANZA_RE.match(raw)
                if stanza_m is None:
                    return False
                in_binary_stanza = True
                binary_stanza_size = int(stanza_m.group("size"))
                binary_payload_lines = 0
                binary_stanza_buf.clear()
                continue

        if in_hunk:
            if raw.startswith("\\ No newline at end of file"):
                continue
            if seen_old < expected_old or seen_new < expected_new:
                if idx + 1 < len(lines) and _is_paired_file_header(raw, lines[idx + 1]):
                    return False
                if raw.startswith(" "):
                    seen_old += 1
                    seen_new += 1
                elif raw.startswith("-"):
                    seen_old += 1
                elif raw.startswith("+"):
                    seen_new += 1
                else:
                    return False
                if seen_old > expected_old or seen_new > expected_new:
                    return False
                continue
            if (
                raw.startswith(" ")
                or (raw.startswith("-") and not raw.startswith("--- "))
                or (raw.startswith("+") and not raw.startswith("+++ "))
            ):
                return False
            if not _finish_active_hunk():
                return False

        hunk_m = _HUNK_COUNT_RE.match(raw)
        if hunk_m is not None:
            saw_hunk_header = True
            old_count_str = hunk_m.group("old_count")
            new_count_str = hunk_m.group("new_count")
            expected_old = int(old_count_str) if old_count_str is not None else 1
            expected_new = int(new_count_str) if new_count_str is not None else 1
            seen_old = 0
            seen_new = 0
            in_hunk = True
            continue
        if raw.startswith("@@"):
            return False
        if raw.startswith("Binary files "):
            if _BINARY_FILES_RE.match(raw) is None:
                return False
            has_binary_body = True
            pending_file_markers = False
            continue
        if raw.startswith("GIT binary patch"):
            if raw != "GIT binary patch":
                return False
            has_binary_body = False
            pending_file_markers = False
            in_binary_patch = True
            in_binary_stanza = False
            binary_stanzas_complete = 0
            binary_payload_lines = 0
            binary_stanza_size = 0
            binary_stanza_buf.clear()
            continue
        if raw.startswith(("--- ", "+++ ")):
            has_file_markers = True
            pending_file_markers = True
            continue
        if raw.startswith("index "):
            saw_index_line = True
            idx_m = _DIFF_INDEX_RE.match(raw)
            if idx_m is None:
                index_malformed = True
            else:
                index_old = idx_m.group("old")
                index_new = idx_m.group("new")
        elif raw.startswith("new file mode "):
            has_new_file_mode = True
        elif raw.startswith("deleted file mode "):
            has_deleted_file_mode = True
        elif raw.startswith("rename from "):
            has_rename_from = True
        elif raw.startswith("rename to "):
            has_rename_to = True
        elif raw.startswith("similarity index "):
            if raw.strip() != "similarity index 100%":
                has_similarity_partial = True
        elif raw.startswith("old mode "):
            has_old_mode = True
        elif raw.startswith("new mode "):
            has_new_mode = True

    if not _finish_active_hunk():
        return False
    if in_binary_patch:
        if not _finish_active_binary_stanza():
            return False
        if binary_stanzas_complete <= 0:
            return False
        has_binary_body = True
    if pending_file_markers:
        return False
    if saw_hunk_header:
        return complete_hunks > 0
    if has_binary_body:
        return True
    if has_file_markers:
        return False
    pure_rename = has_rename_from and has_rename_to and not has_similarity_partial
    pure_chmod = has_old_mode and has_new_mode
    if saw_index_line:
        if index_malformed:
            return False
        if has_new_file_mode and has_deleted_file_mode:
            return False
        if has_new_file_mode:
            return set(index_old) == {"0"} and _is_empty_blob_oid(index_new)
        if has_deleted_file_mode:
            return _is_empty_blob_oid(index_old) and set(index_new) == {"0"}
        if index_old.lower() != index_new.lower():
            return False
        return pure_rename or pure_chmod
    if has_new_file_mode or has_deleted_file_mode:
        return False
    return pure_rename or pure_chmod


def _diff_section_is_binary(section: str) -> bool:
    """Return True iff a per-file diff section uses Git binary diff format instead of text hunks."""
    if not section:
        return False
    lines = section[:-1].split("\n") if section.endswith("\n") else section.split("\n")
    lines = [line[:-1] if line.endswith("\r") else line for line in lines]
    in_hunk = False
    old_rem = 0
    new_rem = 0
    for raw in lines:
        if in_hunk and (old_rem > 0 or new_rem > 0):
            if raw.startswith("\\"):
                continue
            prefix = raw[:1]
            if prefix == "+":
                new_rem -= 1
                if old_rem <= 0 and new_rem <= 0:
                    in_hunk = False
                continue
            if prefix == "-":
                old_rem -= 1
                if old_rem <= 0 and new_rem <= 0:
                    in_hunk = False
                continue
            if prefix == " ":
                old_rem -= 1
                new_rem -= 1
                if old_rem <= 0 and new_rem <= 0:
                    in_hunk = False
                continue
            in_hunk = False
            old_rem = new_rem = 0
        hunk_m = _HUNK_COUNT_RE.match(raw)
        if hunk_m is not None:
            old_count_str = hunk_m.group("old_count")
            new_count_str = hunk_m.group("new_count")
            old_rem = int(old_count_str) if old_count_str is not None else 1
            new_rem = int(new_count_str) if new_count_str is not None else 1
            in_hunk = old_rem > 0 or new_rem > 0
            continue
        if _BINARY_FILES_RE.match(raw) is not None or raw == "GIT binary patch":
            return True
    return False


def _proof_row_fingerprint(proof_row: Mapping[str, Any]) -> str:
    """Return a deterministic digest identifying a specific ledger `integration_verifications` row."""
    payload = json.dumps(
        {
            "id": proof_row.get("id"),
            "integration_state_id": str(proof_row.get("integration_state_id") or ""),
            "spec_digest": str(proof_row.get("spec_digest") or ""),
            "passed": bool(proof_row.get("passed")),
            "checks_json": str(proof_row.get("checks_json") or ""),
            "detail": str(proof_row.get("detail") or ""),
            "created_at": str(proof_row.get("created_at") or ""),
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _is_strictly_newer_timestamp(current_ts: str, prior_ts: str) -> bool:
    if not current_ts or not prior_ts or current_ts == prior_ts:
        return False
    try:
        return datetime.fromisoformat(current_ts) > datetime.fromisoformat(prior_ts)
    except ValueError:
        return current_ts > prior_ts


def _is_fresh_proof_vs_prior(
    *,
    proof_row: Mapping[str, Any],
    current_state_id: str,
    spec_digest: str,
    current_fingerprint: str,
    prior_proof_meta: Mapping[str, Any],
) -> bool:
    """Return True iff `proof_row` represents a newly recorded proof distinct from `prior_proof_meta`."""
    prior_state_id = str(prior_proof_meta.get("integration_state_id") or "")
    prior_spec_digest = str(prior_proof_meta.get("spec_digest") or "")
    if (prior_state_id and current_state_id != prior_state_id) or (
        prior_spec_digest and spec_digest != prior_spec_digest
    ):
        return True
    current_created = str(proof_row.get("created_at") or "")
    prior_created = str(prior_proof_meta.get("proof_created_at") or "")
    prior_invalidated_at = str(prior_proof_meta.get("invalidated_at") or "")
    prior_fp = str(prior_proof_meta.get("proof_fingerprint") or "")
    if prior_created and _is_strictly_newer_timestamp(current_created, prior_created):
        return True
    if not prior_created and prior_invalidated_at and _is_strictly_newer_timestamp(
        current_created, prior_invalidated_at
    ):
        return True
    if prior_fp and current_fingerprint != prior_fp:
        if not prior_created or not current_created:
            return True
        try:
            return datetime.fromisoformat(current_created) >= datetime.fromisoformat(prior_created)
        except ValueError:
            return current_created >= prior_created
    return False


def _split_diff_sections(diff_text: str) -> dict[str, str]:
    """Split a unified/git diff into per-file sections (hunk-length aware)."""
    if not diff_text:
        return {}
    lines = diff_text[:-1].split("\n") if diff_text.endswith("\n") else diff_text.split("\n")
    lines = [line[:-1] if line.endswith("\r") else line for line in lines]

    sections: dict[str, list[str]] = {}
    current = ""
    pending_header: list[str] = []
    pending_old = ""
    in_hunk = False
    old_rem = 0
    new_rem = 0

    for raw in lines:
        if in_hunk and (old_rem > 0 or new_rem > 0):
            if current:
                sections.setdefault(current, []).append(raw)
            if raw.startswith("\\"):
                continue
            prefix = raw[:1]
            if prefix == "+":
                new_rem -= 1
            elif prefix == "-":
                old_rem -= 1
            elif prefix in (" ", ""):
                old_rem -= 1
                new_rem -= 1
            else:
                in_hunk = False
                old_rem = new_rem = 0
            if prefix in ("+", "-", " ", ""):
                if old_rem <= 0 and new_rem <= 0:
                    in_hunk = False
                continue

        if raw.startswith("diff --git "):
            match = _DIFF_GIT_PATH_RE.match(raw)
            if match is not None:
                current = _normalize_rel(match.group("path"))
            elif " b/" in raw:
                current = _normalize_rel(raw.rsplit(" b/", 1)[1])
            else:
                current = ""
            pending_header = []
            pending_old = ""
            in_hunk = False
            old_rem = new_rem = 0
            if current:
                sections.setdefault(current, []).append(raw)
            continue

        if raw.startswith("--- "):
            cand = raw[4:].split("\t", 1)[0].strip()
            if cand.startswith("a/"):
                cand = cand[2:]
            pending_old = "" if cand in ("", "/dev/null") else _normalize_rel(cand)
            in_hunk = False
            old_rem = new_rem = 0
            if (
                current
                and current in sections
                and sections[current][-1].startswith(
                    (
                        "diff --git ",
                        "index ",
                        "new file ",
                        "deleted file ",
                        "old mode ",
                        "new mode ",
                        "similarity ",
                        "rename ",
                    )
                )
            ):
                sections[current].append(raw)
            else:
                current = ""
                pending_header = [raw]
            continue

        if raw.startswith("+++ "):
            cand = raw[4:].split("\t", 1)[0].strip()
            if cand.startswith("b/"):
                cand = cand[2:]
            resolved = pending_old if cand in ("", "/dev/null") else _normalize_rel(cand)
            if resolved:
                current = resolved
                bucket = sections.setdefault(current, [])
                if pending_header:
                    bucket.extend(pending_header)
                    pending_header = []
                bucket.append(raw)
            else:
                pending_header = []
            in_hunk = False
            old_rem = new_rem = 0
            continue

        hunk_m = _HUNK_COUNT_RE.match(raw)
        if hunk_m is not None:
            old_rem = int(hunk_m.group("old_count") or 1)
            new_rem = int(hunk_m.group("new_count") or 1)
            in_hunk = True
            if current:
                sections.setdefault(current, []).append(raw)
            continue

        if current:
            sections.setdefault(current, []).append(raw)

    return {path: "\n".join(buf) + "\n" for path, buf in sections.items() if buf}


def _diff_files_from_text(diff_text: str) -> list[str]:
    sections = _split_diff_sections(diff_text)
    if sections:
        return list(sections.keys())
    files: list[str] = []
    for raw in diff_text.splitlines():
        if raw.startswith("diff --git "):
            match = _DIFF_GIT_PATH_RE.match(raw)
            if match is not None:
                cand = _normalize_rel(match.group("path"))
            elif " b/" in raw:
                cand = _normalize_rel(raw.rsplit(" b/", 1)[1])
            else:
                cand = ""
            if cand and cand not in files:
                files.append(cand)
        elif raw.startswith("+++ "):
            cand = raw[4:].split("\t", 1)[0].strip()
            if cand.startswith("b/"):
                cand = cand[2:]
            if cand and cand != "/dev/null":
                norm = _normalize_rel(cand)
                if norm and norm not in files:
                    files.append(norm)
    return files


def _diff_has_unmasked_a3(diff_text: str) -> bool:
    for raw in diff_text.splitlines():
        if not raw or raw.startswith(("+++ ", "--- ", "diff --git ", "@@", "\\")):
            continue
        if raw[0] not in "+-":
            continue
        body = raw[1:]
        if _A3_FALLBACK_RE.search(body) or _A3_KWARG_FALLBACK_RE.search(_strip_inline_comment(body)):
            return True
    return False


def _extract_outcome_triggers(ast_outcome: Any) -> tuple[list[str], list[str]]:
    """Read triggers from BOTH `ast_outcome.events` and `ast_outcome.matched_triggers`."""
    trigger_ids: list[str] = []
    evidence_paths: list[str] = []
    for event in getattr(ast_outcome, "events", ()) or ():
        if isinstance(event, Mapping):
            tid = str(event.get("trigger_id") or "")
            ev_ref = event.get("evidence_ref") or event.get("evidence") or ""
        else:
            tid = str(getattr(event, "trigger_id", "") or "")
            ev_ref = getattr(event, "evidence_ref", "") or getattr(event, "evidence", "") or ""
        if tid and tid not in trigger_ids:
            trigger_ids.append(tid)
        norm_ev = _normalize_rel(ev_ref)
        if norm_ev and norm_ev not in evidence_paths:
            evidence_paths.append(norm_ev)
    for item in getattr(ast_outcome, "matched_triggers", ()) or ():
        if isinstance(item, str):
            tid = item
        elif isinstance(item, Mapping):
            tid = str(item.get("trigger_id") or "")
        else:
            tid = str(getattr(item, "trigger_id", "") or "")
        if tid and tid not in trigger_ids:
            trigger_ids.append(tid)
    return trigger_ids, evidence_paths


def _is_same_cause_halt(task_row: Mapping[str, Any], observed: ObservedReport | None) -> bool:
    """Detect whether a task hit the deterministic same-root-cause halt condition."""
    try:
        if int(task_row.get("failure_streak") or 0) >= 2:
            return True
    except (TypeError, ValueError):
        pass
    if str(task_row.get("halt") or "").strip().lower() == "same_cause":
        return True
    if observed is not None and bool(getattr(observed, "same_cause_triggered", False)):
        return True
    raw_res = task_row.get("result_json")
    if isinstance(raw_res, str) and raw_res.strip():
        try:
            parsed = json.loads(raw_res)
        except ValueError:
            parsed = None
        if isinstance(parsed, dict):
            if str(parsed.get("halt") or "").strip().lower() == "same_cause":
                return True
            obs_raw = parsed.get("observed")
            if isinstance(obs_raw, dict) and bool(obs_raw.get("same_cause_triggered")):
                return True
    return False


def _read_diff_artifact_checked(observed: ObservedReport | None) -> tuple[str, bool]:
    """Read `observed.diff_artifact_ref`; return `(text, missing_or_unreadable)`."""
    if observed is None or not observed.diff_artifact_ref:
        return "", False
    try:
        path = Path(observed.diff_artifact_ref)
        if not path.is_file():
            return "", True
        return path.read_text(encoding="utf-8", errors="replace"), False
    except OSError:
        return "", True


def _read_diff_artifact(observed: ObservedReport | None) -> str:
    text, _unreadable = _read_diff_artifact_checked(observed)
    return text


def _load_current_attempt_result_dict(
    row: Mapping[str, Any],
    *,
    require_attempt_key: bool = True,
) -> dict[str, Any] | None:
    raw = row.get("result_json")
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(data, dict):
        return None
    raw_row_attempt = row.get("attempt")
    row_attempt: int | None = (
        raw_row_attempt
        if isinstance(raw_row_attempt, int)
        and not isinstance(raw_row_attempt, bool)
        and raw_row_attempt > 0
        else None
    )
    if row_attempt is not None:
        if "attempt" in data:
            data_attempt = data.get("attempt")
            if (
                not isinstance(data_attempt, int)
                or isinstance(data_attempt, bool)
                or data_attempt != row_attempt
            ):
                return None
        elif require_attempt_key:
            return None
    row_task_id = str(row.get("task_id") or "").strip()
    if row_task_id and "task_id" in data:
        data_task_id = data.get("task_id")
        if not isinstance(data_task_id, str) or data_task_id.strip() != row_task_id:
            return None
    row_run_id = str(row.get("run_id") or "").strip()
    if row_run_id and "run_id" in data:
        data_run_id = data.get("run_id")
        if not isinstance(data_run_id, str) or data_run_id.strip() != row_run_id:
            return None
    return data


def _extract_claimed_status(
    task_row: Mapping[str, Any],
    claimed: Any = None,
) -> str:
    if claimed is not None:
        raw_status = (
            claimed.get("status")
            if isinstance(claimed, Mapping)
            else getattr(claimed, "status", None)
        )
        return str(raw_status or "").strip().lower()
    data = _load_current_attempt_result_dict(task_row, require_attempt_key=False)
    if data is None:
        return ""
    raw_claimed = data.get("claimed")
    if isinstance(raw_claimed, Mapping):
        return str(raw_claimed.get("status") or "").strip().lower()
    return ""


def _extract_raw_observed_violations(
    task_row: Mapping[str, Any],
) -> tuple[list[str], dict[str, Any]]:
    data = _load_current_attempt_result_dict(task_row, require_attempt_key=False)
    if data is None:
        return [], {}
    raw_obs = data.get("observed")
    if not isinstance(raw_obs, Mapping):
        return [], {}

    def _str_list(key: str) -> list[str]:
        val = raw_obs.get(key)
        if isinstance(val, list):
            return [str(item) for item in val if item is not None]
        return []

    test_tampering = bool(raw_obs.get("test_tampering_detected"))
    scope_violations = _str_list("scope_violations")
    reverted_violations = _str_list("reverted_violations")
    reparse_violations = _str_list("reparse_violations")
    head_moved = bool(raw_obs.get("head_moved"))
    revert_failures = _str_list("revert_failures")
    tampered_files = _str_list("tampered_files")

    violations: list[str] = []
    if test_tampering:
        violations.append("test_tampering_detected")
    if scope_violations:
        violations.append("scope_violations")
    if reverted_violations:
        violations.append("reverted_violations")
    if reparse_violations:
        violations.append("reparse_violations")
    if head_moved:
        violations.append("head_moved")
    if revert_failures:
        violations.append("revert_failures")
    if not violations:
        return [], {}
    return violations, {
        "violations": violations,
        "scope_violations": scope_violations,
        "reverted_violations": reverted_violations,
        "tampered_files": tampered_files,
        "reparse_violations": reparse_violations,
        "revert_failures": revert_failures,
        "head_moved": head_moved,
    }


def _is_valid_raw_observed(raw_obs: Any) -> bool:
    if not isinstance(raw_obs, dict) or not raw_obs:
        return False
    raw_exit = raw_obs.get("exit_code")
    raw_cwd = raw_obs.get("cwd")
    raw_dur = raw_obs.get("duration_s")
    if not (
        isinstance(raw_exit, int)
        and not isinstance(raw_exit, bool)
        and isinstance(raw_cwd, str)
        and bool(raw_cwd.strip())
        and isinstance(raw_dur, (int, float))
        and not isinstance(raw_dur, bool)
    ):
        return False
    try:
        return math.isfinite(raw_dur) and raw_dur >= 0
    except (OverflowError, TypeError, ValueError):
        return False


def _parse_stored_result(
    row: Mapping[str, Any],
) -> tuple[TaskExecutionResult | None, ObservedReport | None]:
    raw = row.get("result_json")
    if not isinstance(raw, str) or not raw.strip():
        return None, None
    data = _load_current_attempt_result_dict(row, require_attempt_key=True)
    if data is None or isinstance(data.get("attempt"), bool):
        return None, None
    row_task_id = str(row.get("task_id") or "").strip()
    row_run_id = str(row.get("run_id") or "").strip()
    if row_task_id and "task_id" in data:
        data_task_id = data.get("task_id")
        if not isinstance(data_task_id, str) or data_task_id.strip() != row_task_id:
            return None, None
    if row_run_id and "run_id" in data:
        data_run_id = data.get("run_id")
        if not isinstance(data_run_id, str) or data_run_id.strip() != row_run_id:
            return None, None
    raw_obs = data.get("observed")
    if not isinstance(raw_obs, dict) or not _is_valid_raw_observed(raw_obs):
        return None, None
    raw_row_attempt = row.get("attempt")
    row_attempt: int | None = (
        raw_row_attempt
        if isinstance(raw_row_attempt, int)
        and not isinstance(raw_row_attempt, bool)
        and raw_row_attempt > 0
        else None
    )
    try:
        parsed_result = TaskExecutionResult.model_validate_json(raw)
    except ValueError:
        parsed_result = None
    if parsed_result is not None:
        if row_attempt is not None and parsed_result.attempt != row_attempt:
            return None, None
        if row_task_id and parsed_result.task_id != row_task_id:
            return None, None
        if row_run_id and parsed_result.run_id != row_run_id:
            return None, None
        return parsed_result, parsed_result.observed
    obs_dict: dict[str, Any] = dict(raw_obs)
    if "agent_id" not in obs_dict and row.get("agent_id"):
        obs_dict["agent_id"] = str(row["agent_id"])
    if "family" not in obs_dict and row.get("family"):
        obs_dict["family"] = str(row["family"])
    try:
        return None, ObservedReport.model_validate(obs_dict)
    except ValueError:
        return None, None


def detect_one_way_door(
    *,
    task_row: Mapping[str, Any],
    observed: ObservedReport | None,
    brief: TaskBrief,
    same_cause_halt: bool = False,
    contract_paths: Sequence[str] = (),
    diff_text: str | None = None,
    ast_outcome: Any = None,
    claimed: Any = None,
) -> OneWayDoorInterrupt | None:
    """Deterministically classify a hard interrupt from ledger truth.

    Priority order matches the contract: explicit `needs_decision`, then scope/tampering,
    then a repeated root cause, and finally uncontracted API/schema/security movement.
    """

    task_id = str(task_row.get("task_id") or "")
    state = str(task_row.get("state") or "")
    claimed_status = _extract_claimed_status(task_row, claimed)
    row_claimed_status = _extract_claimed_status(task_row, None) if claimed is not None else claimed_status
    if (
        claimed_status == "needs_decision" or row_claimed_status == "needs_decision"
    ) and state != TaskState.NEEDS_DECISION.value:
        return OneWayDoorInterrupt(
            reason="needs_decision",
            task_id=task_id,
            detail="Task claimed.status is needs_decision; explicit operator input is required.",
            escalation_payload={"state": state, "claimed_status": "needs_decision"},
        )
    if state == TaskState.NEEDS_DECISION.value:
        return OneWayDoorInterrupt(
            reason="needs_decision",
            task_id=task_id,
            detail="Task reported needs_decision; explicit operator input is required.",
            escalation_payload={"state": state},
        )

    if observed is not None:
        violations: list[str] = []
        if observed.test_tampering_detected:
            violations.append("test_tampering_detected")
        if observed.scope_violations:
            violations.append("scope_violations")
        if observed.reverted_violations:
            violations.append("reverted_violations")
        if observed.reparse_violations:
            violations.append("reparse_violations")
        if observed.head_moved:
            violations.append("head_moved")
        if observed.revert_failures:
            violations.append("revert_failures")
        if violations:
            return OneWayDoorInterrupt(
                reason="scope_or_tampering_violation",
                task_id=task_id,
                detail="Observed scope/tampering violation: " + ", ".join(violations),
                escalation_payload={
                    "violations": violations,
                    "scope_violations": list(observed.scope_violations),
                    "reverted_violations": list(observed.reverted_violations),
                    "tampered_files": list(observed.tampered_files),
                    "reparse_violations": list(observed.reparse_violations),
                    "revert_failures": list(observed.revert_failures),
                    "head_moved": observed.head_moved,
                },
            )
    raw_violations, raw_payload = _extract_raw_observed_violations(task_row)
    if raw_violations:
        return OneWayDoorInterrupt(
            reason="scope_or_tampering_violation",
            task_id=task_id,
            detail="Observed scope/tampering violation: " + ", ".join(raw_violations),
            escalation_payload=raw_payload,
        )

    if same_cause_halt or _is_same_cause_halt(task_row, observed):
        return OneWayDoorInterrupt(
            reason="same_cause_halt",
            task_id=task_id,
            detail="Same deterministic root cause repeated; automatic retries halted.",
        )

    # Contract-boundary movement is inspected at EVERY risk level: A8 (gate loosening) must stop
    # even when the brief is LOW/HIGH/CRITICAL, and uncontracted A1/A3/S7 paths are not risk-scoped.
    brief_risk = RiskLevel(brief.risk)
    observed_files = _observed_paths(observed) if observed is not None else []
    dependency_only_change = bool(observed_files) and all(
        _is_build_or_dependency_path(path) for path in observed_files
    )
    # `allow_dependency_changes` only excuses dependency-only S7 evidence; never A1/A3/A8.
    dependency_escape = bool(brief.allow_dependency_changes) and dependency_only_change
    if brief_risk in _RISK_RANK:
        trigger_ids: list[str] = []
        evidence_paths: list[str] = []
        evidence_by_trigger: dict[str, list[str]] = {}
        all_observed_ratchet_ids: set[str] = set()
        gate_erosion_signals: list[dict[str, Any]] = []
        if observed is not None:
            for event in observed.ratchet_events:
                tid = str(event.get("trigger_id") or "")
                if tid:
                    all_observed_ratchet_ids.add(tid)
                if tid in _CONTRACT_RATCHET_TRIGGERS:
                    if tid not in trigger_ids:
                        trigger_ids.append(tid)
                    ev_ref = _normalize_rel(event.get("evidence_ref") or event.get("evidence") or "")
                    if ev_ref:
                        if ev_ref not in evidence_paths:
                            evidence_paths.append(ev_ref)
                        bucket = evidence_by_trigger.setdefault(tid, [])
                        if ev_ref not in bucket:
                            bucket.append(ev_ref)
            for raw_tid in observed.matched_ratchet_triggers:
                tid = str(raw_tid or "")
                if not tid:
                    continue
                all_observed_ratchet_ids.add(tid)
                if tid in _CONTRACT_RATCHET_TRIGGERS and tid not in trigger_ids:
                    trigger_ids.append(tid)
            for signal in observed.gate_erosion_signals:
                if isinstance(signal, Mapping) and signal.get("trigger_id") == "A8":
                    entry = dict(signal)
                    if entry not in gate_erosion_signals:
                        gate_erosion_signals.append(entry)

        observed_diff_files: list[str] = []
        if observed is not None:
            for raw_diff_file in observed.diff_files:
                norm_df = _normalize_rel(raw_diff_file)
                if norm_df and norm_df not in observed_diff_files:
                    observed_diff_files.append(norm_df)
        diff_artifact_unreadable = False
        if diff_text is not None:
            effective_diff = diff_text
        else:
            effective_diff, diff_artifact_unreadable = _read_diff_artifact_checked(observed)

        cwd_path: Path | None = None
        if observed is not None and observed.cwd:
            cand_cwd = Path(observed.cwd)
            if cand_cwd.is_dir():
                cwd_path = cand_cwd

        per_file_diffs = _split_diff_sections(effective_diff) if effective_diff else {}
        a1_diff_files: list[str] = []
        a3_diff_files: list[str] = []
        s7_diff_files: list[str] = []

        if per_file_diffs:
            for fpath, fsection in per_file_diffs.items():
                sec_outcome = evaluate_diff_ast_ratchet(
                    current_risk=RiskLevel.LOW,
                    diff_text=fsection,
                    project_root=cwd_path,
                    changed_files=[fpath],
                )
                sec_triggers, _sec_ev = _extract_outcome_triggers(sec_outcome)
                if "A3" not in sec_triggers and _diff_has_unmasked_a3(fsection):
                    sec_triggers.append("A3")
                for signal in getattr(sec_outcome, "gate_erosion_signals", ()) or ():
                    if isinstance(signal, Mapping) and signal.get("trigger_id") == "A8":
                        entry = dict(signal)
                        if entry not in gate_erosion_signals:
                            gate_erosion_signals.append(entry)
                if "A1" in sec_triggers and not _is_doc_only_path(fpath):
                    if fpath not in a1_diff_files:
                        a1_diff_files.append(fpath)
                if "A3" in sec_triggers:
                    if fpath not in a3_diff_files:
                        a3_diff_files.append(fpath)
                if "S7" in sec_triggers:
                    if fpath not in s7_diff_files:
                        s7_diff_files.append(fpath)

        resolved_ast = ast_outcome
        if resolved_ast is None and effective_diff:
            if per_file_diffs:
                if a1_diff_files and "A1" not in trigger_ids:
                    trigger_ids.append("A1")
                if a3_diff_files and "A3" not in trigger_ids:
                    trigger_ids.append("A3")
                if s7_diff_files and "S7" not in trigger_ids:
                    trigger_ids.append("S7")
            else:
                resolved_ast = evaluate_diff_ast_ratchet(
                    current_risk=RiskLevel.LOW,
                    diff_text=effective_diff,
                    project_root=cwd_path,
                    changed_files=observed_files or None,
                )
        if resolved_ast is not None:
            outcome_triggers, outcome_evidence = _extract_outcome_triggers(resolved_ast)
            if (
                effective_diff
                and not hasattr(resolved_ast, "matched_triggers")
                and "A3" not in outcome_triggers
                and _diff_has_unmasked_a3(effective_diff)
            ):
                outcome_triggers.append("A3")
            for tid in outcome_triggers:
                if tid in _CONTRACT_RATCHET_TRIGGERS and tid not in trigger_ids:
                    trigger_ids.append(tid)
            for ev_ref in outcome_evidence:
                if ev_ref and ev_ref not in evidence_paths:
                    evidence_paths.append(ev_ref)
            for signal in getattr(resolved_ast, "gate_erosion_signals", ()) or ():
                if isinstance(signal, Mapping) and signal.get("trigger_id") == "A8":
                    entry = dict(signal)
                    if entry not in gate_erosion_signals:
                        gate_erosion_signals.append(entry)

        if dependency_escape and "S7" in trigger_ids:
            trigger_ids = [tid for tid in trigger_ids if tid != "S7"]

        # A8 is a HARD stop at every risk level: contract_paths, allow_dependency_changes and
        # safety_override_reason can never relax a loosened verification gate.
        if "A8" in trigger_ids or gate_erosion_signals:
            if "A8" not in trigger_ids:
                trigger_ids.append("A8")
            gate_files = sorted(
                {
                    str(signal.get("file") or "")
                    for signal in gate_erosion_signals
                    if signal.get("file")
                }
            )
            return OneWayDoorInterrupt(
                reason="uncontracted_api_or_security",
                task_id=task_id,
                detail=(
                    "Verification gate loosening detected (A8); a relaxed CI/verification gate "
                    "requires an explicit operator decision."
                ),
                escalation_payload={
                    "trigger_ids": trigger_ids,
                    "gate_erosion_signals": gate_erosion_signals,
                    "affected_paths": gate_files,
                    "contract_paths": list(contract_paths),
                    "missing_diff_evidence": False,
                },
            )

        # Fail closed when diff evidence is missing, unreadable, truncated (header-only), uses
        # opaque binary diff format on non-asset source/config files, or only partially covers
        # changed non-doc files so an uninspected A1/A3 edit can never slip past.
        uninspectable_binary_files = [
            fpath
            for fpath, fsection in per_file_diffs.items()
            if _diff_section_is_binary(fsection)
            and not _is_doc_only_path(fpath)
            and not _is_binary_asset_path(fpath)
            # An A8 gate surface is NEVER exempt: a binary CI/workflow/manifest diff cannot be
            # inspected for gate loosening, so contract_paths must not make it silently pass.
            and (is_gate_surface_path(fpath) or not _path_is_contracted(fpath, contract_paths))
        ]
        uninspectable_binary_set = set(uninspectable_binary_files)
        covered_diff_files = {
            fpath
            for fpath, fsection in per_file_diffs.items()
            if _diff_section_has_body(fsection) and fpath not in uninspectable_binary_set
        }
        uncontracted_observed = [p for p in observed_files if not _path_is_contracted(p, contract_paths)]
        uncovered_observed = [p for p in observed_files if p not in covered_diff_files]
        uncovered_diff_non_doc = [
            p for p in observed_diff_files if not _is_doc_only_path(p) and p not in covered_diff_files
        ]
        uncovered_uncontracted = [
            p for p in uncovered_observed if not _path_is_contracted(p, contract_paths)
        ]
        uncovered_uncontracted_non_doc = [
            p for p in uncovered_uncontracted if not _is_doc_only_path(p)
        ]
        has_unverified_ast_event = any(
            tid.startswith("A") and tid not in _CONTRACT_RATCHET_TRIGGERS
            for tid in all_observed_ratchet_ids
        )
        has_diff_text = bool(effective_diff.strip())
        has_explicit_diff_artifact = bool(observed is not None and observed.diff_artifact_ref)
        # `pyproject.toml`, `Makefile`, `GNUmakefile` and `package.json` are simultaneously dependency
        # manifests and A8 gate surfaces.  `allow_dependency_changes` may excuse S7 evidence for
        # them, but it must NEVER silence missing diff evidence: A8 can then be neither inspected
        # nor waived, so the task stays fail-closed.
        gate_surface_paths: list[str] = []
        for raw_gate_path in (*observed_files, *observed_diff_files):
            norm_gate = _normalize_rel(raw_gate_path)
            if norm_gate and is_gate_surface_path(norm_gate) and norm_gate not in gate_surface_paths:
                gate_surface_paths.append(norm_gate)
        gate_surface_touched = bool(gate_surface_paths)
        # Missing/empty diff text (including a readable 0-byte artifact or an empty diff produced
        # for an oversized untracked gate manifest) or a touched gate surface whose content was
        # never inspected (absent from the parsed diff headers, or header-only/truncated/binary)
        # means A8 was never evaluated.  Fail closed instead of assuming the gate is intact.
        gate_surface_uncovered = gate_surface_touched and (
            not has_diff_text
            or any(path not in covered_diff_files for path in gate_surface_paths)
        )
        dependency_escape_clears_evidence = dependency_escape and not gate_surface_touched
        if (
            brief.access != AccessMode.WRITE
            or ast_outcome is not None
            or dependency_escape_clears_evidence
        ):
            missing_diff_evidence = False
        elif brief_risk == RiskLevel.LOW:
            # LOW keeps the original fail-closed evidence matrix byte-for-byte.
            missing_diff_evidence = (
                bool(uninspectable_binary_files)
                or (
                    bool(observed_files)
                    and (
                        diff_artifact_unreadable
                        or (
                            not has_diff_text
                            and (
                                (observed is not None and bool(observed.diff_artifact_ref))
                                or (has_unverified_ast_event and bool(uncontracted_observed))
                                or (bool(uncovered_uncontracted_non_doc) and not trigger_ids)
                            )
                        )
                        or (
                            has_diff_text
                            and (
                                bool(uncovered_diff_non_doc)
                                or bool(uncovered_uncontracted_non_doc)
                                or (has_unverified_ast_event and bool(uncovered_uncontracted))
                            )
                        )
                    )
                )
            )
        else:
            # MEDIUM/HIGH/CRITICAL synthetic observations with NO diff evidence at all are not an
            # A1/A3/S7/A8 claim (unit tests commit ObservedReports directly).  Only an EXPLICIT but
            # unreadable diff artifact, an uninspectable binary section, or a truncated/partial diff
            # for uncontracted non-doc files still fails closed.
            missing_diff_evidence = (
                bool(uninspectable_binary_files)
                or (has_explicit_diff_artifact and diff_artifact_unreadable)
                or (
                    has_diff_text
                    and (bool(uncovered_diff_non_doc) or bool(uncovered_uncontracted_non_doc))
                )
                or gate_surface_uncovered
            )
        if missing_diff_evidence:
            uncovered_report = (
                uncovered_diff_non_doc
                or uncovered_uncontracted_non_doc
                or uninspectable_binary_files
                or uncovered_observed
            )
            detail = (
                "Binary diff on uncontracted non-asset source file cannot be AST-inspected; "
                "cannot verify A1/A3 boundaries."
                if uninspectable_binary_files
                else "Missing, unreadable, or incomplete diff evidence for write task; cannot verify A1/A3 boundaries."
            )
            return OneWayDoorInterrupt(
                reason="uncontracted_api_or_security",
                task_id=task_id,
                detail=detail,
                escalation_payload={
                    "missing_diff_evidence": True,
                    "diff_artifact_unreadable": diff_artifact_unreadable,
                    "observed_paths": observed_files,
                    "uncovered_paths": uncovered_report,
                    "uncontracted_paths": uncontracted_observed or uninspectable_binary_files,
                    "uninspectable_binary_paths": uninspectable_binary_files,
                    "contract_paths": list(contract_paths),
                },
            )

        # An explicit operator safety override is respected ONLY for uncontracted A1/A3 movement on
        # MEDIUM/HIGH/CRITICAL tasks.  It never waives S7, and never A8.
        if brief_risk != RiskLevel.LOW and str(brief.safety_override_reason or "").strip():
            trigger_ids = [tid for tid in trigger_ids if tid not in ("A1", "A3")]

        triage = triage_task_brief(brief)
        if trigger_ids or triage.requires_needs_decision:
            affected: list[str] = []

            def _add_affected(paths_seq: Sequence[str]) -> None:
                for p in paths_seq:
                    if p and p not in affected:
                        affected.append(p)

            has_s7_or_triage = ("S7" in trigger_ids) or (
                triage.requires_needs_decision and not dependency_escape
            )
            has_a3 = "A3" in trigger_ids
            has_a1 = "A1" in trigger_ids

            if has_a1:
                a1_candidates = [
                    p
                    for p in (*a1_diff_files, *evidence_by_trigger.get("A1", ()))
                    if not _is_doc_only_path(p)
                ]
                if not a1_candidates and not per_file_diffs:
                    a1_candidates = [p for p in observed_files if not _is_doc_only_path(p)]
                _add_affected(a1_candidates)

            if has_a3:
                a3_candidates = list(a3_diff_files) or list(evidence_by_trigger.get("A3", ()))
                if not a3_candidates:
                    a3_candidates = list(observed_files)
                    if effective_diff:
                        a3_candidates.extend(_diff_files_from_text(effective_diff))
                _add_affected(a3_candidates)

            if has_s7_or_triage:
                _add_affected(list(s7_diff_files))
                _add_affected(list(evidence_by_trigger.get("S7", ())))
                _add_affected(evidence_paths)
                _add_affected(observed_files)
                if effective_diff:
                    _add_affected(_diff_files_from_text(effective_diff))

            # Fall back to declared write_scope ONLY when no actual changed/evidence files exist.
            if not affected and (has_s7_or_triage or has_a3 or not observed_files):
                for raw_scope in brief.write_scope:
                    norm_scope = _normalize_rel(raw_scope)
                    if norm_scope and norm_scope not in affected:
                        affected.append(norm_scope)

            outside = [path for path in affected if path and not _path_is_contracted(path, contract_paths)]
            if (not affected and (has_s7_or_triage or has_a3)) or outside:
                detail = (
                    "Low-risk task moved an uncontracted API/schema/security boundary."
                    if brief_risk == RiskLevel.LOW
                    else "Task moved an uncontracted API/schema/security boundary."
                )
                return OneWayDoorInterrupt(
                    reason="uncontracted_api_or_security",
                    task_id=task_id,
                    detail=detail,
                    escalation_payload={
                        "trigger_ids": trigger_ids,
                        "gate_erosion_signals": gate_erosion_signals,
                        "affected_paths": affected,
                        "uncontracted_paths": outside,
                        "contract_paths": list(contract_paths),
                        "requires_needs_decision": triage.requires_needs_decision,
                    },
                )
    return None


_RUN_LEASE_TTL_S = 120


@dataclass
class _DagLease:
    ledger: Ledger
    conn: sqlite3.Connection
    owner: str
    lost: Event

    def list_tasks(self, run_id: str) -> list[dict[str, Any]]:
        # Coordinator reads are autocommit snapshots. Ledger wrappers may
        # expose only the public run_id argument.
        if "_conn" in inspect.signature(self.ledger.list_tasks).parameters:
            return self.ledger.list_tasks(run_id, _conn=self.conn)
        return self.ledger.list_tasks(run_id)

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        with self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            yield self.conn


@contextmanager
def _dag_lease(ledger: Ledger, run_id: str, load_plan: Callable[[], PartitionPlan]) -> Iterator[_DagLease]:
    # Reuse one coordinator connection for short transactions. The renewal
    # thread uses its own ledger connection and never touches this one.
    with closing(ledger._connect()) as conn:
        if not conn.execute("SELECT 1 FROM runs WHERE run_id=?", (run_id,)).fetchone():
            # The lease FK needs a run before preparation creates the first task.
            plan = load_plan()
            root = Path(plan.project_root).expanduser().resolve()
            _, top, base = detect_git_repo(root)
            ledger.ensure_run(run_id, plan.project_root, plan.objective, base,
                              logical_workspace_root=resolve_logical_workspace_root(root, detected_root=top))
        lease = _DagLease(ledger, conn, uuid4().hex, Event())
        with _hold_lease(lease, run_id):
            yield lease


@contextmanager
def _hold_lease(lease: _DagLease, run_id: str) -> Iterator[None]:
    ledger, owner = lease.ledger, lease.owner
    stop = Event()

    def renew() -> None:
        while not stop.wait(_RUN_LEASE_TTL_S / 3):
            try:
                ledger.renew_run_lease(run_id, owner_id=owner, ttl_s=_RUN_LEASE_TTL_S)
            except Exception:
                lease.lost.set()
                return

    heartbeat = Thread(target=renew, name="dag-lease", daemon=True)
    # acquire_run_lease's kind allowlist predates dag_runtime. Use the v7 row
    # and the same expiry parsing and context events under the ledger lock.
    with lease.transaction() as conn:
        now = _now()
        prior = ledger._read_run_lease(conn, run_id, now)
        if prior and not prior["expired"]:
            raise ConflictError("run_lease_held")
        conn.execute(
            """INSERT INTO run_leases(run_id, owner_id, holder_kind, acquired_at, heartbeat_at, expires_at)
               VALUES (?, ?, 'dag_runtime', ?, ?, ?) ON CONFLICT(run_id) DO UPDATE SET
               owner_id=excluded.owner_id, holder_kind=excluded.holder_kind, acquired_at=excluded.acquired_at,
               heartbeat_at=excluded.heartbeat_at, expires_at=excluded.expires_at, takeover_reason=''""",
            (run_id, owner, now.isoformat(), now.isoformat(), (now + timedelta(seconds=_RUN_LEASE_TTL_S)).isoformat()),
        )
        ledger._record_context_change(conn, run_id=run_id, entity_kind="run", entity_id=run_id,
                                      change_kind="run_lease_acquired")
    try:
        heartbeat.start()
        yield
    finally:
        stop.set()
        if heartbeat.ident is not None:
            heartbeat.join()
        with lease.transaction() as conn:
            if conn.execute("DELETE FROM run_leases WHERE run_id=? AND owner_id=? AND holder_kind='dag_runtime'",
                            (run_id, owner)).rowcount:
                ledger._record_context_change(conn, run_id=run_id, entity_kind="run", entity_id=run_id,
                                              change_kind="run_lease_released")


class _RuntimeClock:
    """Cumulative wall-clock and active-work accounting (checkpoint/orchestration overhead is dead air)."""

    def __init__(
        self,
        *,
        prior_wall_s: float = 0.0,
        prior_active_s: float = 0.0,
        started: float | None = None,
        lease: _DagLease | None = None,
    ) -> None:
        self.lease = lease
        self.prior_wall_s = max(0.0, float(prior_wall_s))
        self.prior_active_s = max(0.0, min(float(prior_active_s), self.prior_wall_s))
        self.started = perf_counter() if started is None else float(started)
        self.active_s = self.prior_active_s

    def mark(self) -> float:
        return perf_counter()

    def add(self, mark: float) -> None:
        self.active_s += max(0.0, perf_counter() - mark)

    def stamp(self, state: DagRunState) -> None:
        wall = max(1e-6, self.prior_wall_s + max(0.0, perf_counter() - self.started))
        active = max(0.0, min(self.active_s, wall))
        state.wall_clock_s = wall
        state.active_worker_s = active
        state.dead_air_s = max(0.0, wall - active)
        state.dead_air_ratio = min(1.0, state.dead_air_s / wall)


class AutonomousDagRuntime:
    """Execute a validated partition plan without ever applying it to the main workspace."""

    @staticmethod
    def _validate_plan(plan: PartitionPlan) -> PartitionPlan:
        """Always validate & normalize input plans (Stage 0 deps, cycles, overlaps, paths)."""
        validated = validate_and_partition_feature(
            run_id=plan.run_id,
            project_root=plan.project_root,
            objective=plan.objective,
            slices=plan.stage1_slices,
            contract_stage=plan.stage0_contract,
        )
        return validated.model_copy(
            update={
                "stage2_batch_integrate": plan.stage2_batch_integrate,
                "stage2_parallel_review": plan.stage2_parallel_review,
                "warnings": list(plan.warnings),
            }
        )

    @staticmethod
    def _extract_proof_meta(payload: Mapping[str, Any]) -> dict[str, Any]:
        meta: dict[str, Any] = {}
        for key in (
            "integration_head",
            "integration_state_id",
            "spec_digest",
            "effective_spec_digest",
            "proof_created_at",
            "proof_fingerprint",
            "invalidated_at",
        ):
            val = payload.get(key)
            if isinstance(val, str) and val:
                meta[key] = val
        return meta

    @classmethod
    def _one_way_door_resolved(
        cls,
        state: DagRunState,
        rows: Sequence[Mapping[str, Any]],
        persisted_task_map: Mapping[str, str],
        *,
        plan: PartitionPlan | None = None,
        ledger: Ledger | None = None,
        paths: OhBrosPaths | None = None,
        prior_proof_meta: Mapping[str, Any] | None = None,
    ) -> bool:
        """Return True iff the ledger/live proof shows an operator resolved the recorded One-Way-Door."""
        if state.status != "interrupted_one_way_door" or state.interrupt is None:
            return False
        interrupt = state.interrupt
        by_tid = {str(r["task_id"]): r for r in rows}
        tid = (interrupt.task_id or "").strip()

        if interrupt.reason == "needs_decision":
            resolved_states = {
                TaskState.PREPARED.value,
                TaskState.QUEUED.value,
                TaskState.RUNNING.value,
                TaskState.SUCCEEDED.value,
                TaskState.ACCEPTED.value,
                TaskState.CANCELLED.value,
            }

            def _row_resolved_from_needs_decision(candidate: Mapping[str, Any] | None) -> bool:
                if candidate is None:
                    return False
                row_state = str(candidate.get("state") or "")
                if row_state not in resolved_states:
                    return False
                if (
                    row_state == TaskState.SUCCEEDED.value
                    and _extract_claimed_status(candidate) == "needs_decision"
                ):
                    return False
                return True

            if tid:
                return _row_resolved_from_needs_decision(by_tid.get(tid))
            mapped_tids = [str(v) for v in persisted_task_map.values() if v]
            if not mapped_tids:
                return False
            return all(
                (row := by_tid.get(mtid)) is not None
                and str(row.get("state") or "") != TaskState.NEEDS_DECISION.value
                and not (
                    str(row.get("state") or "") == TaskState.SUCCEEDED.value
                    and _extract_claimed_status(row) == "needs_decision"
                )
                for mtid in mapped_tids
            ) and any(
                _row_resolved_from_needs_decision(by_tid.get(mtid))
                for mtid in mapped_tids
            )

        if interrupt.reason in (
            "scope_or_tampering_violation",
            "uncontracted_api_or_security",
            "same_cause_halt",
            "execution_failed",
        ):
            if not tid:
                return False
            row = by_tid.get(tid)
            if row is None:
                return False
            return str(row.get("state") or "") in (
                TaskState.PREPARED.value,
                TaskState.QUEUED.value,
                TaskState.RUNNING.value,
                TaskState.ACCEPTED.value,
            )

        if interrupt.reason == "merge_conflict":
            conflict_tids: list[str] = []
            if tid:
                conflict_tids.append(tid)
            raw_conflicts = interrupt.escalation_payload.get("conflicts") or []
            if not isinstance(raw_conflicts, list):
                return False
            for entry in raw_conflicts:
                if isinstance(entry, Mapping):
                    raw_ctid = entry.get("task_id")
                    ctid = raw_ctid.strip() if isinstance(raw_ctid, str) else ""
                elif isinstance(entry, str):
                    ctid = entry.strip()
                else:
                    return False
                if not ctid:
                    return False
                if ctid not in conflict_tids:
                    conflict_tids.append(ctid)
            if not conflict_tids:
                return False
            return all(
                (row := by_tid.get(ctid)) is not None
                and (
                    str(row.get("state") or "")
                    in (TaskState.PREPARED.value, TaskState.QUEUED.value, TaskState.RUNNING.value)
                    or (
                        str(row.get("state") or "") == TaskState.ACCEPTED.value
                        and bool(row.get("integrated"))
                    )
                )
                for ctid in conflict_tids
            )

        if interrupt.reason == "delivery_gate_unmet":
            if tid:
                row = by_tid.get(tid)
                if row is None:
                    return False
                return str(row.get("state") or "") in (
                    TaskState.PREPARED.value,
                    TaskState.QUEUED.value,
                    TaskState.RUNNING.value,
                    TaskState.ACCEPTED.value,
                )
            if ledger is None or paths is None:
                return False
            expected_write_tids: list[str] | None = None
            require_writers = True
            if plan is not None:
                order = cls._ordered_slices(plan)
                if not order:
                    return False
                try:
                    mapped_rows, missing_slices = cls._resolve_existing_task_map(
                        plan,
                        ledger,
                        persisted_task_map=persisted_task_map,
                        prefetched_rows=rows,
                    )
                except ValueError:
                    return False
                if missing_slices:
                    return False
                if not all(cls._is_accepted(mapped_rows[sid][1]) for sid, _ in order):
                    return False
                require_writers = cls._plan_has_write_tasks(plan)
                expected_write_tids = [
                    mtid
                    for sid, _ in order
                    for mtid, mrow in (mapped_rows[sid],)
                    if cls._requires_integration(mrow)
                ]
            proof_valid, _proof_meta, _proof_reason = cls._verify_integration_proof(
                state.run_id,
                ledger=ledger,
                paths=paths,
                expected_write_task_ids=expected_write_tids,
                require_writers=require_writers,
                prior_proof_meta=prior_proof_meta,
            )
            return proof_valid

        return False

    def run_plan(
        self,
        plan: PartitionPlan,
        *,
        ledger: Ledger,
        paths: OhBrosPaths | None = None,
        executor_fn: Callable[[str], TaskExecutionResult] | None = None,
        max_workers: int = 4,
        auto_apply: bool = False,
        parallel_review_hook: Callable[[Path, str, str], Any] | None = None,
        serial_review_hook: Callable[[str, Path | None, list[str], int], Any] | None = None,
        max_review_rounds: int = 1,
    ) -> DagRunState:
        _validate_review_rounds(max_review_rounds)
        if auto_apply:
            raise ValueError("one_way_door_forbidden: main apply requires explicit user confirmation")

        clock = _RuntimeClock()
        paths = paths or resolve_paths()
        # Validate run_id, checkpoint containment, and case/symlink collisions BEFORE touching ledger or disk.
        verified_cp = _assert_no_checkpoint_collision(paths, plan.run_id)
        # Always validate & normalize raw plans (duplicates, cycles, overlaps, Stage 0 -> Stage 1 deps).
        plan = self._validate_plan(plan)

        with _dag_lease(ledger, plan.run_id, lambda: plan) as lease:
            clock.lease = lease
            initial_rows = lease.list_tasks(plan.run_id)
            task_map = self._resolve_task_map(plan, ledger, paths=paths, prefetched_rows=initial_rows, lease=lease)
            state = DagRunState(run_id=plan.run_id, status="running")
            self._sync_completed(plan, task_map, state, ledger, prefetched_rows=initial_rows)
            self._stamp_and_save(state, plan, task_map, paths, clock, verified_checkpoint=verified_cp)
            return self._advance(
                plan, task_map, state, ledger=ledger, paths=paths, executor_fn=executor_fn,
                max_workers=max_workers, parallel_review_hook=parallel_review_hook,
                serial_review_hook=serial_review_hook, max_review_rounds=max_review_rounds,
                clock=clock, initial_rows=initial_rows, verified_checkpoint=verified_cp,
            )

    def resume_run(
        self,
        run_id: str,
        *,
        ledger: Ledger,
        paths: OhBrosPaths | None = None,
        executor_fn: Callable[[str], TaskExecutionResult] | None = None,
        max_workers: int = 4,
        parallel_review_hook: Callable[[Path, str, str], Any] | None = None,
        serial_review_hook: Callable[[str, Path | None, list[str], int], Any] | None = None,
        max_review_rounds: int = 1,
    ) -> DagRunState:
        _validate_review_rounds(max_review_rounds)
        resume_started = perf_counter()
        paths = paths or resolve_paths()
        checkpoint = _checkpoint_path(paths, run_id)
        with _dag_lease(ledger, run_id, lambda: self._load_resume_checkpoint(checkpoint, run_id)[1]) as lease:
            return self._resume_leased(
                run_id, lease, paths, resume_started, executor_fn, max_workers,
                parallel_review_hook, serial_review_hook, max_review_rounds,
            )

    @classmethod
    def _load_resume_checkpoint(
        cls, checkpoint: Path, run_id: str,
    ) -> tuple[dict[str, Any], PartitionPlan, DagRunState]:
        try:
            payload = json.loads(checkpoint.read_text(encoding="utf-8"))
        except FileNotFoundError as exc:
            raise ValueError(f"runtime checkpoint not found: {checkpoint}") from exc
        except (OSError, ValueError) as exc:
            raise ValueError(f"runtime checkpoint is unreadable: {checkpoint}: {exc}") from exc
        if not isinstance(payload, dict):
            raise ValueError(f"runtime checkpoint is invalid: {checkpoint}")
        try:
            plan = PartitionPlan.model_validate(payload["plan"])
            state = DagRunState.model_validate(payload["state"])
        except (KeyError, ValueError) as exc:
            raise ValueError(f"runtime checkpoint is invalid: {checkpoint}: {exc}") from exc

        if payload.get("run_id") != run_id or plan.run_id != run_id or state.run_id != run_id:
            raise ValueError(
                f"runtime checkpoint run_id mismatch: expected {run_id!r}, "
                f"got payload={payload.get('run_id')!r}, plan={plan.run_id!r}, state={state.run_id!r}"
            )

        return payload, cls._validate_plan(plan), state

    def _resume_leased(
        self, run_id: str, lease: _DagLease, paths: OhBrosPaths, resume_started: float,
        executor_fn: Callable[[str], TaskExecutionResult] | None, max_workers: int,
        parallel_review_hook: Callable[[Path, str, str], Any] | None,
        serial_review_hook: Callable[[str, Path | None, list[str], int], Any] | None,
        max_review_rounds: int,
    ) -> DagRunState:
        ledger = lease.ledger
        checkpoint = _checkpoint_path(paths, run_id)
        payload, plan, state = self._load_resume_checkpoint(checkpoint, run_id)

        raw_task_map = payload.get("task_map")
        persisted_task_map: dict[str, str] = (
            {str(k): str(v) for k, v in raw_task_map.items()}
            if isinstance(raw_task_map, dict)
            else {}
        )
        prior_proof_meta = self._extract_proof_meta(payload)
        prior_wall_s = max(0.0, float(state.wall_clock_s))
        raw_active = payload.get("active_worker_s")
        if isinstance(raw_active, (int, float)) and not isinstance(raw_active, bool):
            prior_active_s = max(0.0, float(raw_active))
        elif state.active_worker_s > 0.0:
            prior_active_s = max(0.0, float(state.active_worker_s))
        else:
            prior_active_s = max(0.0, prior_wall_s - max(0.0, float(state.dead_air_s)))
        clock = _RuntimeClock(
            prior_wall_s=prior_wall_s,
            prior_active_s=prior_active_s,
            started=resume_started,
            lease=lease,
        )

        initial_rows = lease.list_tasks(plan.run_id)

        # An operator can retire a task while the runtime is paused. Re-evaluate
        # its slice before trusting a completed checkpoint or an old interrupt.
        terminal_ids = {
            row["task_id"] for row in initial_rows
            if row["state"] == TaskState.SUPERSEDED or (
                row["state"] == TaskState.FINDINGS_LOGGED
                and (row["task_id"] not in state.completed_tasks or self._requires_integration(row))
            )
        }.intersection(persisted_task_map.values())
        if terminal_ids and (
            state.status == "running" or state.status.startswith("completed_")
            or (state.interrupt and (state.interrupt.task_id in terminal_ids or not state.interrupt.task_id))
        ):
            state = DagRunState(run_id=run_id, status="running")
            prior_proof_meta = {}

        if state.status in ("completed_ready_for_apply", "completed_needs_review"):
            order = self._ordered_slices(plan)
            has_write_tasks = self._plan_has_write_tasks(plan)
            if not order:
                state.verification_passed = False
                state.review_passed = False
                return self._interrupt(
                    state,
                    plan,
                    persisted_task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="delivery_gate_unmet",
                        detail="Completed checkpoint has no executable slices.",
                    ),
                    proof_meta=prior_proof_meta or None,
                )
            mapped_rows, missing_slices = self._resolve_existing_task_map(
                plan,
                ledger,
                lease=lease,
                persisted_task_map=persisted_task_map,
                prefetched_rows=initial_rows,
            )
            if missing_slices:
                state.verification_passed = False
                state.review_passed = False
                return self._interrupt(
                    state,
                    plan,
                    persisted_task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="delivery_gate_unmet",
                        detail=f"Completed checkpoint is missing ledger task(s) for slice(s): {', '.join(missing_slices)}",
                        escalation_payload={"missing_slices": missing_slices},
                    ),
                    proof_meta=prior_proof_meta or None,
                )
            all_still_accepted = all(self._is_accepted(mapped_rows[sid][1]) for sid, _ in order)
            if all_still_accepted:
                if state.batch_verified or has_write_tasks:
                    expected_head = payload.get("integration_head")
                    expected_state_id = payload.get("integration_state_id")
                    expected_spec_digest = payload.get("spec_digest")
                    expected_effective_spec_digest = payload.get("effective_spec_digest")
                    expected_write_tids = [
                        tid
                        for sid, _ in order
                        for tid, row in (mapped_rows[sid],)
                        if self._requires_integration(row)
                    ]
                    proof_valid, stale_proof_meta, proof_reason = self._verify_integration_proof(
                        run_id,
                        ledger=ledger,
                        paths=paths,
                        expected_head=str(expected_head) if isinstance(expected_head, str) and expected_head else None,
                        expected_state_id=(
                            str(expected_state_id)
                            if isinstance(expected_state_id, str) and expected_state_id
                            else None
                        ),
                        expected_spec_digest=(
                            str(expected_spec_digest)
                            if isinstance(expected_spec_digest, str) and expected_spec_digest
                            else None
                        ),
                        expected_effective_spec_digest=(
                            str(expected_effective_spec_digest)
                            if isinstance(expected_effective_spec_digest, str) and expected_effective_spec_digest
                            else None
                        ),
                        expected_write_task_ids=expected_write_tids,
                        require_writers=has_write_tasks,
                    )
                    if not state.batch_verified or not proof_valid:
                        state.verification_passed = False
                        state.review_passed = False
                        preserved_proof_meta = dict(prior_proof_meta)
                        for key in ("proof_created_at", "proof_fingerprint"):
                            val = stale_proof_meta.get(key)
                            if not preserved_proof_meta.get(key) and isinstance(val, str) and val:
                                preserved_proof_meta[key] = val
                        if preserved_proof_meta and not preserved_proof_meta.get("proof_created_at"):
                            preserved_proof_meta.setdefault("invalidated_at", utc_now_iso())
                        return self._interrupt(
                            state,
                            plan,
                            persisted_task_map,
                            paths,
                            clock,
                            OneWayDoorInterrupt(
                                reason="delivery_gate_unmet",
                                detail=f"Recorded integration proof is stale or invalid: {proof_reason or 'unverified'}",
                                escalation_payload={
                                    "proof_valid": proof_valid,
                                    "proof_reason": proof_reason,
                                },
                            ),
                            proof_meta=preserved_proof_meta or None,
                        )
                if has_write_tasks:
                    return self._finish_verified(
                        state, plan, persisted_task_map, paths, clock, ledger, prior_proof_meta,
                        verified_checkpoint=None,
                        serial_review_hook=serial_review_hook,
                        max_review_rounds=max_review_rounds,
                    )
                return state
            # At least one mapped task was reset out of `accepted` (e.g. prepared/running/needs_decision):
            # invalidate stale completion and fall through to resume/re-evaluate.
            state.batch_verified = False
            state.verification_passed = False
            state.review_passed = False
            state.status = "running"
            state.next_step = None
            state.interrupt = None

        # An open One-Way-Door or failure requires an explicit human decision unless resolved in ledger/live proof.
        if state.status in ("interrupted_one_way_door", "failed"):
            was_delivery_gate = (
                state.interrupt is not None
                and state.interrupt.reason == "delivery_gate_unmet"
                and not (state.interrupt.task_id or "").strip()
            )
            if not self._one_way_door_resolved(
                state,
                initial_rows,
                persisted_task_map,
                plan=plan,
                ledger=ledger,
                paths=paths,
                prior_proof_meta=prior_proof_meta,
            ):
                return state
            if was_delivery_gate:
                verified_cp = _assert_no_checkpoint_collision(paths, run_id, checkpoint=checkpoint)
                mapped_rows, missing_slices = self._resolve_existing_task_map(
                    plan,
                    ledger,
                    lease=lease,
                    persisted_task_map=persisted_task_map,
                    prefetched_rows=initial_rows,
                )
                if not missing_slices:
                    order = self._ordered_slices(plan)
                    resolved_map = {sid: mapped_rows[sid][0] for sid, _ in order}
                    expected_write_tids = [
                        tid
                        for sid, _ in order
                        for tid, row in (mapped_rows[sid],)
                        if self._requires_integration(row)
                    ]
                    proof_valid, proof_meta, _proof_reason = self._verify_integration_proof(
                        run_id,
                        ledger=ledger,
                        paths=paths,
                        expected_write_task_ids=expected_write_tids,
                        require_writers=self._plan_has_write_tasks(plan),
                        prior_proof_meta=prior_proof_meta,
                    )
                    if proof_valid:
                        self._sync_completed(
                            plan, resolved_map, state, ledger, prefetched_rows=initial_rows
                        )
                        return self._finish_verified(
                            state, plan, resolved_map, paths, clock, ledger, proof_meta,
                            verified_checkpoint=verified_cp,
                            serial_review_hook=serial_review_hook,
                            max_review_rounds=max_review_rounds,
                        )
            state.status = "running"
            state.interrupt = None
            state.batch_verified = False
            state.verification_passed = False
            state.review_passed = False

        verified_cp = _assert_no_checkpoint_collision(paths, run_id, checkpoint=checkpoint)
        if any(str(row.get("state") or "") == TaskState.RUNNING.value for row in initial_rows):
            ledger.recover_zombie_tasks()
            initial_rows = lease.list_tasks(plan.run_id)
        task_map = self._resolve_task_map(
            plan,
            ledger,
            lease=lease,
            paths=paths,
            persisted_task_map=persisted_task_map,
            prefetched_rows=initial_rows,
        )
        state.status = "running"
        state.interrupt = None
        self._sync_completed(plan, task_map, state, ledger, prefetched_rows=initial_rows)
        if terminal_ids and task_map != persisted_task_map:
            self._stamp_and_save(state, plan, task_map, paths, clock, verified_checkpoint=verified_cp)
        return self._advance(
            plan,
            task_map,
            state,
            ledger=ledger,
            paths=paths,
            executor_fn=executor_fn,
            max_workers=max_workers,
            parallel_review_hook=parallel_review_hook,
            serial_review_hook=serial_review_hook,
            max_review_rounds=max_review_rounds,
            clock=clock,
            initial_rows=initial_rows,
            verified_checkpoint=verified_cp,
        )

    # ── task preparation / mapping ──────────────────────────────────────────

    @staticmethod
    def _ordered_slices(plan: PartitionPlan) -> list[tuple[str, str]]:
        """Return `(slice_id, task_goal)` in deterministic execution order (stage 0 first, iterative)."""

        order: list[tuple[str, str]] = []
        if plan.stage0_contract is not None:
            order.append((plan.stage0_contract.slice_id.strip(), plan.stage0_contract.goal))
        by_id = {module.slice_id.strip(): module for module in plan.stage1_slices}
        visiting: set[str] = set()
        emitted: set[str] = set()

        for module in plan.stage1_slices:
            start_id = module.slice_id.strip()
            if start_id in emitted or start_id not in by_id:
                continue
            stack: list[tuple[str, bool]] = [(start_id, False)]
            while stack:
                slice_id, expanded = stack.pop()
                if expanded:
                    visiting.discard(slice_id)
                    if slice_id not in emitted:
                        emitted.add(slice_id)
                        order.append((slice_id, by_id[slice_id].goal))
                    continue
                if slice_id in emitted or slice_id not in by_id:
                    continue
                if slice_id in visiting:
                    raise ValueError(f"dag_cycle_detected: {slice_id}")
                visiting.add(slice_id)
                stack.append((slice_id, True))
                for dep in reversed(by_id[slice_id].depends_on):
                    dep_id = str(dep).strip()
                    if dep_id in visiting:
                        raise ValueError(f"dag_cycle_detected: {dep_id}")
                    if dep_id in by_id and dep_id not in emitted:
                        stack.append((dep_id, False))
        return order

    @staticmethod
    def _dependencies(plan: PartitionPlan) -> dict[str, list[str]]:
        deps: dict[str, list[str]] = {}
        if plan.stage0_contract is not None:
            deps[plan.stage0_contract.slice_id.strip()] = []
        for module in plan.stage1_slices:
            deps[module.slice_id.strip()] = [str(dep).strip() for dep in module.depends_on]
        return deps

    @staticmethod
    def _plan_has_write_tasks(plan: PartitionPlan) -> bool:
        if plan.stage0_contract is not None:
            return True
        return any(module.access == AccessMode.WRITE for module in plan.stage1_slices)

    @staticmethod
    def _slice_expectations(plan: PartitionPlan) -> dict[str, _SliceExpectation]:
        specs: dict[str, _SliceExpectation] = {}
        if plan.stage0_contract is not None:
            specs[plan.stage0_contract.slice_id.strip()] = _SliceExpectation(
                access=AccessMode.WRITE,
                write_scope=list(plan.stage0_contract.contract_paths),
                goal=plan.stage0_contract.goal,
                acceptance_criteria=list(plan.stage0_contract.acceptance_criteria),
                depends_on=[],
                role=TaskRole.IMPLEMENT,
                risk=plan.stage0_contract.risk,
                frozen_paths=[],
                allow_dependency_changes=bool(
                    getattr(plan.stage0_contract, "allow_dependency_changes", False)
                ),
            )
        for module in plan.stage1_slices:
            specs[module.slice_id.strip()] = _SliceExpectation(
                access=module.access,
                write_scope=list(module.write_scope),
                goal=module.goal,
                acceptance_criteria=list(module.acceptance_criteria),
                depends_on=[str(dep).strip() for dep in module.depends_on if str(dep).strip()],
                role=module.role,
                risk=module.risk,
                frozen_paths=list(module.frozen_paths),
                allow_dependency_changes=bool(
                    getattr(module, "allow_dependency_changes", False)
                ),
            )
        return specs

    @staticmethod
    def _normalized_scope_signature(patterns: Sequence[str]) -> list[str]:
        normalized = {_normalize_rel(pat) for pat in patterns if _normalize_rel(pat)}
        return sorted(normalized)

    @staticmethod
    def _normalized_ac_signature(
        criteria: Sequence[AcceptanceCriterion],
    ) -> list[tuple[str, str, str, str]]:
        return sorted(
            (
                str(ac.id).strip(),
                (ac.check or "").strip(),
                str(ac.mode or "").strip().lower(),
                str(ac.text).strip(),
            )
            for ac in criteria
        )

    @classmethod
    def _bind_existing_task(
        cls,
        row: Mapping[str, Any],
        *,
        run_id: str,
        slice_id: str,
        expected_access: AccessMode,
        expected_write_scope: Sequence[str],
        expected_goal: str,
        expected_acceptance_criteria: Sequence[AcceptanceCriterion],
        expected_depends_on: Sequence[str],
        expected_role: TaskRole | None = None,
        expected_risk: RiskLevel | None = None,
        expected_frozen_paths: Sequence[str] = (),
        expected_allow_dependency_changes: bool = False,
        ledger: Ledger | None = None,
        expanded_scopes: dict[str, list[str]] | None = None,
    ) -> tuple[bool, str]:
        """Verify that an existing ledger task row strictly matches the slice's contract."""
        if str(row.get("run_id") or "") != run_id:
            return False, "run_id mismatch"
        actual_req = str(row.get("request_id") or "").strip()
        if actual_req not in (f"dag:{run_id}:{slice_id}", slice_id):
            return False, f"request_id {actual_req!r} does not match slice {slice_id!r}"
        raw_brief = row.get("brief_json")
        if not isinstance(raw_brief, str) or not raw_brief.strip():
            return False, "missing brief_json"
        try:
            brief = TaskBrief.model_validate_json(raw_brief)
        except ValueError:
            return False, "unreadable brief_json"
        if brief.access != expected_access:
            return False, f"access mismatch ({brief.access.value!r} != {expected_access.value!r})"
        if bool(brief.allow_dependency_changes) != bool(expected_allow_dependency_changes):
            return (
                False,
                f"allow_dependency_changes mismatch ({bool(brief.allow_dependency_changes)!r} != "
                f"{bool(expected_allow_dependency_changes)!r})",
            )
        if expected_role is not None:
            if brief.role != expected_role:
                return False, f"role mismatch ({brief.role.value!r} != {expected_role.value!r})"
            row_role = str(row.get("role") or "").strip()
            if row_role and row_role != expected_role.value:
                return False, f"row role mismatch ({row_role!r} != {expected_role.value!r})"
        if expected_risk is not None:
            if _RISK_RANK[brief.risk] < _RISK_RANK[expected_risk]:
                return False, f"risk downgrade ({brief.risk.value!r} < {expected_risk.value!r})"
        expected_sig = cls._normalized_scope_signature(expected_write_scope)
        actual_sig = cls._normalized_scope_signature(brief.write_scope)
        if actual_sig != expected_sig:
            authorized_added = (
                ledger.list_authorized_scope_expansions(run_id, str(row["task_id"]))
                if ledger is not None and expected_access == AccessMode.WRITE else []
            )
            # Exact union preserves every original path and excludes unaudited additions.
            if not authorized_added or actual_sig != cls._normalized_scope_signature(
                [*expected_write_scope, *authorized_added]
            ):
                return False, f"write_scope mismatch ({actual_sig!r} != {expected_sig!r})"
        if expected_frozen_paths:
            expected_frozen = set(cls._normalized_scope_signature(expected_frozen_paths))
            actual_frozen = set(cls._normalized_scope_signature(brief.frozen_paths))
            if not expected_frozen.issubset(actual_frozen):
                missing_frozen = sorted(expected_frozen - actual_frozen)
                return False, f"frozen_paths missing required entries ({missing_frozen!r})"
        if brief.goal != expected_goal:
            return False, f"goal mismatch ({brief.goal!r} != {expected_goal!r})"
        expected_ac_sig = cls._normalized_ac_signature(expected_acceptance_criteria)
        actual_ac_sig = cls._normalized_ac_signature(brief.acceptance_criteria)
        if actual_ac_sig != expected_ac_sig:
            return False, "acceptance_criteria mismatch"
        expected_deps = sorted({str(d).strip() for d in expected_depends_on if str(d).strip()})
        actual_brief_deps = sorted({str(d).strip() for d in brief.depends_on if str(d).strip()})
        if actual_brief_deps != expected_deps:
            return False, f"depends_on mismatch ({actual_brief_deps!r} != {expected_deps!r})"
        if "depends_on_json" in row and row.get("depends_on_json") is not None:
            raw_deps = row.get("depends_on_json")
            if not isinstance(raw_deps, str):
                return False, "invalid depends_on_json"
            try:
                parsed_deps = json.loads(raw_deps)
            except ValueError:
                return False, "unreadable depends_on_json"
            if not isinstance(parsed_deps, list):
                return False, "non-list depends_on_json"
            actual_row_deps = sorted({str(d).strip() for d in parsed_deps if str(d).strip()})
            if actual_row_deps != expected_deps:
                return False, f"depends_on_json mismatch ({actual_row_deps!r} != {expected_deps!r})"
        if actual_sig != expected_sig and expanded_scopes is not None:
            expanded_scopes[slice_id] = actual_sig
        return True, ""

    @classmethod
    def _task_matches_slice(
        cls,
        row: Mapping[str, Any],
        *,
        run_id: str,
        slice_id: str | None = None,
        expected_access: AccessMode,
        expected_write_scope: Sequence[str],
        expected_goal: str | None = None,
        expected_acceptance_criteria: Sequence[AcceptanceCriterion] | None = None,
        expected_depends_on: Sequence[str] | None = None,
        expected_role: TaskRole | None = None,
        expected_risk: RiskLevel | None = None,
        expected_frozen_paths: Sequence[str] = (),
        expected_allow_dependency_changes: bool = False,
    ) -> bool:
        if (
            slice_id is not None
            and expected_goal is not None
            and expected_acceptance_criteria is not None
            and expected_depends_on is not None
        ):
            ok, _reason = cls._bind_existing_task(
                row,
                run_id=run_id,
                slice_id=slice_id,
                expected_access=expected_access,
                expected_write_scope=expected_write_scope,
                expected_goal=expected_goal,
                expected_acceptance_criteria=expected_acceptance_criteria,
                expected_depends_on=expected_depends_on,
                expected_role=expected_role,
                expected_risk=expected_risk,
                expected_frozen_paths=expected_frozen_paths,
                expected_allow_dependency_changes=expected_allow_dependency_changes,
            )
            return ok
        if str(row.get("run_id") or "") != run_id:
            return False
        raw_brief = row.get("brief_json")
        if not isinstance(raw_brief, str) or not raw_brief.strip():
            return False
        try:
            brief = TaskBrief.model_validate_json(raw_brief)
        except ValueError:
            return False
        if brief.access != expected_access:
            return False
        if bool(brief.allow_dependency_changes) != bool(expected_allow_dependency_changes):
            return False
        if expected_role is not None and brief.role != expected_role:
            return False
        if expected_risk is not None and _RISK_RANK[brief.risk] < _RISK_RANK[expected_risk]:
            return False
        if expected_frozen_paths:
            expected_frozen = set(cls._normalized_scope_signature(expected_frozen_paths))
            actual_frozen = set(cls._normalized_scope_signature(brief.frozen_paths))
            if not expected_frozen.issubset(actual_frozen):
                return False
        expected_sig = cls._normalized_scope_signature(expected_write_scope)
        actual_sig = cls._normalized_scope_signature(brief.write_scope)
        if expected_access == AccessMode.WRITE or expected_sig or actual_sig:
            return actual_sig == expected_sig
        return True

    def _prepare_plan(
        self, plan: PartitionPlan, *, paths: OhBrosPaths | None = None
    ) -> dict[str, Any]:
        from oh_bros import task_ops

        with _override_paths_env(paths):
            raw = task_ops.prepare_dag_operation(
                plan.model_dump(mode="json"), [sid for sid, _ in self._ordered_slices(plan)], paths=paths,
            )
        result = json.loads(raw)
        if not isinstance(result, dict) or not result.get("ok"):
            error = result.get("error") if isinstance(result, dict) else "prepare_dag_failed"
            raise RuntimeError(f"prepare_dag_failed: {error}")
        return result

    @classmethod
    def _verify_run_project_root(cls, plan: PartitionPlan, ledger: Ledger, lease: _DagLease | None = None) -> None:
        """Always verify an existing run's bound `project_root` matches `plan.project_root`."""
        if lease is None:
            existing_run = ledger.get_run(plan.run_id)
        else:
            row = lease.conn.execute("SELECT project_root FROM runs WHERE run_id=?", (plan.run_id,)).fetchone()
            existing_run = dict(row) if row else None
        if existing_run is None or not existing_run.get("project_root"):
            return
        try:
            existing_root = normalize_project_root(str(existing_run["project_root"]))
            requested_root = normalize_project_root(plan.project_root)
        except (OSError, RuntimeError, TypeError, ValueError) as exc:
            raise ValueError(f"task_binding_mismatch: project_root_mismatch: {exc}") from exc
        if existing_root != requested_root:
            raise ValueError(
                f"task_binding_mismatch: project_root_mismatch: run {plan.run_id!r} is bound to "
                f"{existing_run['project_root']!r}, not {plan.project_root!r}"
            )

    @staticmethod
    def _replacement(
        original: Mapping[str, Any], rows: Mapping[str, Mapping[str, Any]],
    ) -> Mapping[str, Any] | None:
        seen = {original["task_id"]}
        row = original
        for _ in range(64):
            tid = str(row.get("superseded_by") or "")
            if not tid or tid in seen or tid not in rows:
                return None
            seen.add(tid)
            row = rows[tid]
            if row["run_id"] != original["run_id"] or row["state"] == TaskState.CANCELLED:
                return None
            if row["state"] != TaskState.SUPERSEDED:
                return row if not row.get("superseded_by") else None
        return None

    @classmethod
    def _resolve_existing_task_map(
        cls,
        plan: PartitionPlan,
        ledger: Ledger,
        *,
        lease: _DagLease | None = None,
        persisted_task_map: Mapping[str, str] | None = None,
        prefetched_rows: Sequence[Mapping[str, Any]] | None = None,
    ) -> tuple[dict[str, tuple[str, Mapping[str, Any]]], list[str]]:
        """Bind existing ledger tasks without preparing new ones; returns `(bound_rows, missing_slices)`."""
        cls._verify_run_project_root(plan, ledger, lease)
        rows = prefetched_rows if prefetched_rows is not None else (lease or ledger).list_tasks(plan.run_id)
        by_task_id = {str(row["task_id"]): row for row in rows}
        by_request = {str(row.get("request_id") or ""): row for row in rows}
        expectations = cls._slice_expectations(plan)
        expanded_scopes: dict[str, list[str]] = {}

        mapping: dict[str, str] = {}
        bound_rows: dict[str, tuple[str, Mapping[str, Any]]] = {}
        rebound_originals: dict[str, Mapping[str, Any]] = {}
        retain_originals: set[str] = set()
        used_task_ids: set[str] = set()
        missing: list[str] = []

        order = cls._ordered_slices(plan)
        for slice_id, _goal in order:
            spec = expectations[slice_id]
            candidate: Mapping[str, Any] | None = None
            source_label = ""

            if persisted_task_map and slice_id in persisted_task_map:
                persisted_tid = str(persisted_task_map[slice_id])
                candidate = by_task_id.get(persisted_tid)
                if candidate is None:
                    foreign = ledger.get_task(persisted_tid)
                    if foreign is not None:
                        candidate = foreign
                if candidate is not None:
                    source_label = f"persisted task {persisted_tid!r}"

            if candidate is None:
                for req_key in (f"dag:{plan.run_id}:{slice_id}", slice_id):
                    found = by_request.get(req_key)
                    if found is not None:
                        # Both request aliases can exist after supersession.
                        # Start from the retired one so an invalid replacement
                        # produces the same interrupt with or without a checkpoint.
                        previous = by_request.get(slice_id)
                        if (previous and previous.get("state") == TaskState.SUPERSEDED
                                and previous.get("superseded_by") == found["task_id"]):
                            found = previous
                        candidate = found
                        source_label = f"request_id {req_key!r} task {found['task_id']!r}"
                        break

            if candidate is not None:
                unresolved_deps = [dep for dep in spec.depends_on if dep not in mapping]
                if unresolved_deps:
                    raise ValueError(
                        f"task_binding_mismatch: {source_label} for slice {slice_id!r} "
                        f"cannot bind before missing dependencies {unresolved_deps!r}"
                    )
                expected_dep_tids = [mapping[dep] for dep in spec.depends_on]
                original = candidate
                if original.get("state") == TaskState.SUPERSEDED:
                    candidate = cls._replacement(original, by_task_id) or original
                bind = partial(
                    cls._bind_existing_task,
                    candidate,
                    ledger=ledger,
                    expanded_scopes=expanded_scopes,
                    run_id=plan.run_id,
                    slice_id=slice_id,
                    expected_access=spec.access,
                    expected_write_scope=spec.write_scope,
                    expected_goal=spec.goal,
                    expected_acceptance_criteria=spec.acceptance_criteria,
                    expected_role=spec.role,
                    expected_risk=spec.risk,
                    expected_frozen_paths=spec.frozen_paths,
                    expected_allow_dependency_changes=spec.allow_dependency_changes,
                )
                ok, reason = bind(expected_depends_on=expected_dep_tids)
                if not ok and (retired := rebound_originals.keys() & spec.depends_on):
                    # Retry the entire contract with the pre-supersession edges.
                    original_ids = [
                        str(rebound_originals[dep]["task_id"]) if dep in retired else mapping[dep]
                        for dep in spec.depends_on
                    ]
                    ok, _ = bind(expected_depends_on=original_ids)
                    if ok:
                        retain_originals.update(retired)
                if not ok and original.get("state") == TaskState.SUPERSEDED and original.get("run_id") == plan.run_id:
                    # Keep the retired ID for an explicit interrupt. Never
                    # prepare or dispatch a substitute that failed binding.
                    candidate = original
                elif not ok:
                    raise ValueError(
                        f"task_binding_mismatch: {reason} for {source_label} for slice {slice_id!r}"
                    )
                elif candidate is not original:
                    rebound_originals[slice_id] = original
                task_id = str(candidate["task_id"])
                if task_id in used_task_ids:
                    raise ValueError(
                        f"task_binding_mismatch: duplicate binding of task {task_id!r} for slice {slice_id!r}"
                    )
                mapping[slice_id] = task_id
                bound_rows[slice_id] = (task_id, candidate)
                used_task_ids.add(task_id)
                continue

            missing.append(slice_id)

        # Validate every sibling against the same live mapping before restoring
        # retired parents for _advance's task_superseded interrupt.
        for dep in retain_originals:
            original = rebound_originals[dep]
            mapping[dep] = str(original["task_id"])
            bound_rows[dep] = (mapping[dep], original)
            expanded_scopes.pop(dep, None)

        if expanded_scopes:
            # Check both sides' effective scopes, including peers without an active lease.
            # Keep the original plan intact as the binding baseline for future resumes.
            ancestors: dict[str, set[str]] = {}
            for slice_id, _ in order:
                parents = expectations[slice_id].depends_on
                ancestors[slice_id] = set(parents)
                for parent in parents:
                    ancestors[slice_id].update(ancestors[parent])
            for slice_id, scope in expanded_scopes.items():
                for peer_id, peer in expectations.items():
                    if peer_id == slice_id or peer.access != AccessMode.WRITE:
                        continue
                    if peer_id in ancestors[slice_id] or slice_id in ancestors[peer_id]:
                        continue
                    if scopes_overlap(scope, expanded_scopes.get(peer_id, peer.write_scope)):
                        raise ValueError(
                            f"task_binding_mismatch: write_scope overlap after expansion: {slice_id} <-> {peer_id}"
                        )

        return bound_rows, missing

    @staticmethod
    def _recover_slice_map_from_plan_ref(
        prepared: Mapping[str, Any],
        plan: PartitionPlan,
        paths: OhBrosPaths | None,
    ) -> dict[str, str]:
        recovered: dict[str, str] = {}
        raw_map = prepared.get("slice_task_map")
        if isinstance(raw_map, Mapping):
            for k, v in raw_map.items():
                if v:
                    recovered[str(k)] = str(v)

        candidates: list[Path] = []
        raw_plan_ref = prepared.get("plan_ref")
        if isinstance(raw_plan_ref, str) and raw_plan_ref.strip():
            candidates.append(Path(raw_plan_ref))
        if paths is not None:
            candidates.append(paths.runs_dir / plan.run_id / "dag_plan.json")

        for ref_path in candidates:
            try:
                resolved_ref = ref_path.resolve()
                if paths is not None:
                    runs_root = paths.runs_dir.resolve()
                    if not resolved_ref.is_relative_to(runs_root):
                        continue
                if not resolved_ref.is_file():
                    continue
                doc = json.loads(resolved_ref.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if (
                isinstance(doc, dict)
                and doc.get("run_id") == plan.run_id
                and isinstance(doc.get("slice_task_map"), Mapping)
            ):
                for k, v in doc["slice_task_map"].items():
                    if v and str(k) not in recovered:
                        recovered[str(k)] = str(v)
                break
        return recovered

    def _resolve_task_map(
        self,
        plan: PartitionPlan,
        ledger: Ledger,
        *,
        lease: _DagLease | None = None,
        paths: OhBrosPaths | None = None,
        persisted_task_map: Mapping[str, str] | None = None,
        prefetched_rows: Sequence[Mapping[str, Any]] | None = None,
    ) -> dict[str, str]:
        expectations = self._slice_expectations(plan)
        bound_rows, missing = self._resolve_existing_task_map(
            plan,
            ledger,
            lease=lease,
            persisted_task_map=persisted_task_map,
            prefetched_rows=prefetched_rows,
        )
        mapping: dict[str, str] = {sid: tid for sid, (tid, _row) in bound_rows.items()}
        used_task_ids: set[str] = set(mapping.values())

        if missing:
            prepared = self._prepare_plan(plan, paths=paths)
            slice_map = self._recover_slice_map_from_plan_ref(prepared, plan, paths)
            refreshed_rows = (lease or ledger).list_tasks(plan.run_id)
            refreshed = {str(row["task_id"]): row for row in refreshed_rows}
            refreshed_by_req = {str(row.get("request_id") or ""): row for row in refreshed_rows}
            for slice_id in missing:
                task_id_raw = slice_map.get(slice_id)
                if not task_id_raw:
                    for req_key in (f"dag:{plan.run_id}:{slice_id}", slice_id):
                        found = refreshed_by_req.get(req_key)
                        if found is not None:
                            task_id_raw = str(found["task_id"])
                            break
                if not task_id_raw:
                    raise RuntimeError(f"prepare_dag_failed: missing task for slice {slice_id!r}")
                task_id = str(task_id_raw)
                row = refreshed.get(task_id)
                spec = expectations[slice_id]
                unresolved_deps = [dep for dep in spec.depends_on if dep not in mapping]
                if unresolved_deps:
                    raise ValueError(
                        f"task_binding_mismatch: prepared task {task_id!r} for slice {slice_id!r} "
                        f"has unresolved dependencies {unresolved_deps!r}"
                    )
                expected_dep_tids = [mapping[dep] for dep in spec.depends_on]
                if row is None:
                    raise ValueError(
                        f"task_binding_mismatch: prepared task {task_id!r} for slice {slice_id!r} "
                        "not found in ledger"
                    )
                ok, reason = self._bind_existing_task(
                    row,
                    run_id=plan.run_id,
                    slice_id=slice_id,
                    expected_access=spec.access,
                    expected_write_scope=spec.write_scope,
                    expected_goal=spec.goal,
                    expected_acceptance_criteria=spec.acceptance_criteria,
                    expected_depends_on=expected_dep_tids,
                    expected_role=spec.role,
                    expected_risk=spec.risk,
                    expected_frozen_paths=spec.frozen_paths,
                    expected_allow_dependency_changes=spec.allow_dependency_changes,
                )
                if not ok:
                    raise ValueError(
                        f"task_binding_mismatch: prepared task {task_id!r} for slice {slice_id!r}: {reason}"
                    )
                if task_id in used_task_ids:
                    raise ValueError(
                        f"task_binding_mismatch: duplicate binding of task {task_id!r} for slice {slice_id!r}"
                    )
                mapping[slice_id] = task_id
                used_task_ids.add(task_id)

        for slice_id, _ in self._ordered_slices(plan):
            if slice_id not in mapping:
                raise RuntimeError(f"prepare_dag_failed: missing task for slice {slice_id!r}")
        return mapping

    @classmethod
    def _sync_completed(
        cls,
        plan: PartitionPlan,
        task_map: Mapping[str, str],
        state: DagRunState,
        ledger: Ledger,
        *,
        prefetched_rows: Sequence[Mapping[str, Any]] | None = None,
    ) -> None:
        by_id = (
            {str(r["task_id"]): r for r in prefetched_rows}
            if prefetched_rows is not None
            else {str(r["task_id"]): r for r in ledger.list_tasks(plan.run_id)}
        )
        completed: list[str] = []
        merged: list[str] = []
        for slice_id, _ in cls._ordered_slices(plan):
            task_id = task_map.get(slice_id)
            if task_id is None:
                continue
            row = by_id.get(task_id) or ledger.get_task(task_id)
            if row is None:
                continue
            if cls._is_done(row) and task_id not in completed:
                completed.append(task_id)
            if bool(row.get("integrated")) and task_id not in merged:
                merged.append(task_id)
        state.completed_tasks = completed
        state.merged_tasks = merged

    # ── wave advancement ────────────────────────────────────────────────────

    def _advance(
        self,
        plan: PartitionPlan,
        task_map: dict[str, str],
        state: DagRunState,
        *,
        ledger: Ledger,
        paths: OhBrosPaths,
        executor_fn: Callable[[str], TaskExecutionResult] | None,
        max_workers: int,
        parallel_review_hook: Callable[[Path, str, str], Any] | None,
        clock: _RuntimeClock,
        serial_review_hook: Callable[[str, Path | None, list[str], int], Any] | None = None,
        max_review_rounds: int = 1,
        initial_rows: Sequence[Mapping[str, Any]] | None = None,
        verified_checkpoint: Path | None = None,
    ) -> DagRunState:
        run_id = plan.run_id
        order = [slice_id for slice_id, _ in self._ordered_slices(plan)]
        dependencies = self._dependencies(plan)
        contract_paths = plan.stage0_contract.contract_paths if plan.stage0_contract is not None else ()
        workers = max(1, int(max_workers))
        has_write_tasks = self._plan_has_write_tasks(plan)

        if not order:
            return self._interrupt(
                state,
                plan,
                task_map,
                paths,
                clock,
                OneWayDoorInterrupt(
                    reason="delivery_gate_unmet",
                    detail="Plan has no executable slices; refusing to claim verified batch.",
                    escalation_payload={"verification_runs_count": 0},
                ),
            )

        specs = self._slice_expectations(plan)
        list_tasks = (clock.lease or ledger).list_tasks
        while True:
            # A waiting slice can be retired while a prior wave executes.
            snapshot = initial_rows if initial_rows is not None else list_tasks(run_id)
            rows = {str(row["task_id"]): dict(row) for row in snapshot}
            if initial_rows is not None and any(tid not in rows for tid in task_map.values()):
                rows = {str(row["task_id"]): row for row in list_tasks(run_id)}
            initial_rows = None
            if any(rows.get(tid, {}).get("state") == TaskState.SUPERSEDED for tid in task_map.values()):
                bound, missing = self._resolve_existing_task_map(
                    plan, ledger, lease=clock.lease, persisted_task_map=task_map, prefetched_rows=list(rows.values()),
                )
                if not missing and any(bound[sid][0] != task_map[sid] for sid in order):
                    task_map.update({sid: bound[sid][0] for sid in order})
                    state = DagRunState(run_id=run_id, status="running")
                    self._sync_completed(plan, task_map, state, ledger, prefetched_rows=list(rows.values()))
                    self._stamp_and_save(state, plan, task_map, paths, clock, verified_checkpoint=verified_checkpoint)
            for sid in order:
                tid = task_map[sid]
                task_state = rows.get(tid, {}).get("state")
                if task_state == TaskState.SUPERSEDED:
                    return self._interrupt(
                        state, plan, task_map, paths, clock,
                        OneWayDoorInterrupt(reason="task_superseded", task_id=tid),
                    )
                if task_state != TaskState.FINDINGS_LOGGED:
                    continue
                if specs[sid].access != AccessMode.READ_ONLY or self._requires_integration(rows[tid]):
                    return self._interrupt(
                        state, plan, task_map, paths, clock,
                        OneWayDoorInterrupt(reason="delivery_gate_unmet", task_id=tid,
                                            detail="Logged findings cannot complete a write slice."),
                    )
                if tid not in state.completed_tasks:
                    state.completed_tasks.append(tid)
            planned_tids = set(task_map.values())
            unfinished = [sid for sid in order if not self._is_done(rows.get(task_map[sid]))]
            if not unfinished:
                break
            if all(self._is_accepted(rows.get(task_map[sid])) for sid in unfinished):
                break

            progressed = False

            # A crash may leave accepted-but-not-integrated write tasks: merge them before scheduling.
            pending_merge = [
                sid
                for sid in unfinished
                if self._is_accepted(rows.get(task_map[sid]))
                and self._requires_integration(rows.get(task_map[sid]))
                and not bool((rows.get(task_map[sid]) or {}).get("integrated"))
                and all(
                    self._is_accepted(rows.get(task_map[dep]))
                    for dep in dependencies.get(sid, [])
                    if dep in task_map
                )
            ]
            if pending_merge:
                phase = clock.mark()
                outcome = integrate_accepted_tasks(run_id, ledger=ledger, paths=paths, defer_verification=True)
                clock.add(phase)
                self._record_merged(state, outcome)
                if outcome.conflicts:
                    return self._interrupt(
                        state,
                        plan,
                        task_map,
                        paths,
                        clock,
                        OneWayDoorInterrupt(
                            reason="merge_conflict",
                            detail="Conflicts blocked automatic integration.",
                            escalation_payload={"conflicts": outcome.conflicts},
                        ),
                    )
                for tid in outcome.merged_tasks:
                    if tid in rows:
                        rows[tid] = {**rows[tid], "integrated": 1}
                merged_planned = [tid for tid in outcome.merged_tasks if tid in planned_tids]
                pending_dep_planned = [tid for tid in outcome.pending_deps_tasks if tid in planned_tids]
                if not merged_planned:
                    return self._interrupt(
                        state,
                        plan,
                        task_map,
                        paths,
                        clock,
                        OneWayDoorInterrupt(
                            reason="delivery_gate_unmet",
                            detail=(
                                "Integration made zero merge progress while planned accepted task(s) remain unmerged"
                                + (
                                    f" (pending_deps_tasks={pending_dep_planned})"
                                    if pending_dep_planned
                                    else ""
                                )
                                + "."
                            ),
                            escalation_payload={
                                "pending_merge_slices": pending_merge,
                                "pending_deps_tasks": list(outcome.pending_deps_tasks),
                            },
                        ),
                    )
                self._stamp_and_save(
                    state, plan, task_map, paths, clock, verified_checkpoint=verified_checkpoint
                )
                continue

            ready = [sid for sid in unfinished if self._is_ready(sid, dependencies, rows, task_map)]
            if not ready:
                blocked = [
                    sid for sid in unfinished if not self._is_done(rows.get(task_map[sid], {}))
                ]
                return self._interrupt(
                    state,
                    plan,
                    task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="execution_failed",
                        detail="DAG is blocked: no ready task can satisfy its dependencies.",
                        escalation_payload={"blocked_slices": blocked},
                    ),
                )

            # Inspect pre-existing ledger state before executing: never re-dispatch succeeded/needs_decision/terminal tasks.
            pre_interrupts: list[tuple[int, OneWayDoorInterrupt]] = []
            pre_terminal_failures: list[tuple[int, str, str]] = []
            pre_succeeded: list[str] = []
            to_execute: list[str] = []

            for idx, sid in enumerate(ready):
                tid = task_map[sid]
                row = rows.get(tid) or {}
                task_state = str(row.get("state") or "")
                raw_row_attempt = row.get("attempt")
                row_attempt: int | None = (
                    raw_row_attempt
                    if isinstance(raw_row_attempt, int)
                    and not isinstance(raw_row_attempt, bool)
                    and raw_row_attempt > 0
                    else None
                )
                expected_run_id = (run_id or str(row.get("run_id") or "")).strip()
                stored_res, stored_obs = _parse_stored_result(row)
                stored_claimed = stored_res.claimed if stored_res is not None else None
                if task_state == TaskState.NEEDS_DECISION.value:
                    owd = self._inspect_row_for_interrupt(
                        task_id=tid,
                        row=row,
                        observed=stored_obs,
                        contract_paths=contract_paths,
                        claimed=stored_claimed,
                    )
                    pre_interrupts.append(
                        (
                            idx,
                            owd
                            or OneWayDoorInterrupt(
                                reason="needs_decision",
                                task_id=tid,
                                detail="Task reported needs_decision; explicit operator input is required.",
                                escalation_payload={"state": task_state},
                            ),
                        )
                    )
                elif task_state == TaskState.SUCCEEDED.value:
                    persisted_owd = self._inspect_persisted_row_interrupt(
                        task_id=tid,
                        row=row,
                        contract_paths=contract_paths,
                        expected_run_id=expected_run_id,
                        row_attempt=row_attempt,
                        live_attempt=row_attempt,
                        live_state=TaskState.SUCCEEDED,
                    )
                    owd = self._inspect_row_for_interrupt(
                        task_id=tid,
                        row=row,
                        observed=stored_obs,
                        contract_paths=contract_paths,
                        claimed=stored_claimed,
                    )
                    raw_res_data = (
                        None
                        if stored_res is not None
                        else _load_current_attempt_result_dict(row, require_attempt_key=True)
                    )
                    raw_res_state = (
                        str(raw_res_data.get("state") or "").strip().lower()
                        if isinstance(raw_res_data, dict) and isinstance(raw_res_data.get("state"), str)
                        else ""
                    )
                    recovery_owds = [cand for cand in (persisted_owd, owd) if cand is not None]
                    if recovery_owds:
                        best_recovery_owd = min(
                            recovery_owds,
                            key=lambda item: _INTERRUPT_PRIORITY.get(item.reason, 99),
                        )
                        pre_interrupts.append((idx, best_recovery_owd))
                    elif (
                        stored_obs is None
                        or (stored_res is not None and stored_res.state != TaskState.SUCCEEDED)
                        or (bool(raw_res_state) and raw_res_state != TaskState.SUCCEEDED.value)
                    ):
                        pre_interrupts.append(
                            (
                                idx,
                                OneWayDoorInterrupt(
                                    reason="delivery_gate_unmet",
                                    task_id=tid,
                                    detail=(
                                        "Task is marked succeeded but lacks a valid observed report "
                                        "for its current attempt; refusing auto-accept without observed evidence."
                                    ),
                                    escalation_payload={
                                        "state": task_state,
                                        "attempt": row.get("attempt"),
                                    },
                                ),
                            )
                        )
                    else:
                        pre_succeeded.append(sid)
                elif task_state in (
                    TaskState.FAILED.value,
                    TaskState.CANCELLED.value,
                    TaskState.RUNNING.value,
                    "blocked",
                ):
                    try:
                        parsed_terminal_state: TaskState | None = TaskState(task_state)
                    except ValueError:
                        parsed_terminal_state = None
                    persisted_owd = self._inspect_persisted_row_interrupt(
                        task_id=tid,
                        row=row,
                        contract_paths=contract_paths,
                        expected_run_id=expected_run_id,
                        row_attempt=row_attempt,
                        live_attempt=row_attempt,
                        live_state=parsed_terminal_state,
                    )
                    owd = self._inspect_row_for_interrupt(
                        task_id=tid,
                        row=row,
                        observed=stored_obs,
                        contract_paths=contract_paths,
                        claimed=stored_claimed,
                    )
                    # Cancellation keeps the last attempt's result and claim for audit.
                    # Neither can reopen the decision the operator just resolved.
                    recovery_owds = [
                        candidate for candidate in (persisted_owd, owd)
                        if candidate is not None
                        and not (task_state == TaskState.CANCELLED.value and candidate.reason == "needs_decision")
                    ]
                    if recovery_owds:
                        best_recovery_owd = min(
                            recovery_owds,
                            key=lambda item: _INTERRUPT_PRIORITY.get(item.reason, 99),
                        )
                        pre_interrupts.append((idx, best_recovery_owd))
                    else:
                        pre_terminal_failures.append(
                            (idx, tid, f"Task is already in state {task_state!r} and cannot be re-executed.")
                        )
                elif task_state == TaskState.INTERRUPTED.value:
                    persisted_owd = self._inspect_persisted_row_interrupt(
                        task_id=tid,
                        row=row,
                        contract_paths=contract_paths,
                        expected_run_id=expected_run_id,
                        row_attempt=row_attempt,
                        live_attempt=row_attempt,
                        live_state=TaskState.INTERRUPTED,
                    )
                    if (
                        persisted_owd is not None
                        or stored_res is not None
                        or stored_obs is not None
                        or _row_requires_budget_decision(row)
                        or _row_requires_context_decision(row)
                        or _is_same_cause_halt(row, stored_obs)
                        or _extract_claimed_status(row, stored_claimed) == "needs_decision"
                        or bool(_extract_raw_observed_violations(row)[0])
                    ):
                        owd = self._inspect_row_for_interrupt(
                            task_id=tid,
                            row=row,
                            observed=stored_obs,
                            contract_paths=contract_paths,
                            claimed=stored_claimed,
                        )
                        recovery_owds = [cand for cand in (persisted_owd, owd) if cand is not None]
                        if recovery_owds:
                            best_recovery_owd = min(
                                recovery_owds,
                                key=lambda item: _INTERRUPT_PRIORITY.get(item.reason, 99),
                            )
                            pre_interrupts.append((idx, best_recovery_owd))
                        else:
                            to_execute.append(sid)
                    else:
                        to_execute.append(sid)
                else:
                    to_execute.append(sid)

            if pre_interrupts:
                best = min(
                    pre_interrupts,
                    key=lambda item: (_INTERRUPT_PRIORITY.get(item[1].reason, 99), item[0]),
                )[1]
                return self._interrupt(state, plan, task_map, paths, clock, best)

            if pre_terminal_failures:
                _idx, bad_tid, bad_detail = pre_terminal_failures[0]
                return self._interrupt(
                    state,
                    plan,
                    task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="execution_failed",
                        task_id=bad_tid,
                        detail=bad_detail,
                    ),
                )

            if pre_succeeded:
                phase = clock.mark()
                for sid in pre_succeeded:
                    tid = task_map[sid]
                    updated_row, accept_err = self._accept_task(
                        run_id, tid, ledger, state, prefetched_row=rows.get(tid)
                    )
                    if accept_err is not None:
                        clock.add(phase)
                        return self._interrupt(state, plan, task_map, paths, clock, accept_err)
                    if updated_row is not None:
                        rows[tid] = updated_row
                clock.add(phase)
                progressed = True

            if to_execute:
                cancel_event = Event()
                executor = executor_fn or (lambda task_id: self._default_executor(task_id, paths, cancel_event))
                wave_results, wave_rows, wave_interrupt = self._run_wave_bounded(
                    to_execute,
                    task_map,
                    executor,
                    workers,
                    cancel_event=cancel_event,
                    ledger=ledger,
                    contract_paths=contract_paths,
                    run_id=run_id,
                    clock=clock,
                    on_task_complete=lambda: self._stamp_and_save(
                        state, plan, task_map, paths, clock, verified_checkpoint=verified_checkpoint
                    ),
                )
                for tid, wrow in wave_rows.items():
                    if wrow:
                        rows[tid] = wrow
                if wave_interrupt is not None:
                    return self._interrupt(state, plan, task_map, paths, clock, wave_interrupt)

                phase = clock.mark()
                for sid in to_execute:
                    tid = task_map[sid]
                    result = wave_results.get(tid)
                    if result is not None and (result.task_id != tid or result.run_id != run_id):
                        clock.add(phase)
                        return self._interrupt(
                            state,
                            plan,
                            task_map,
                            paths,
                            clock,
                            OneWayDoorInterrupt(
                                reason="delivery_gate_unmet",
                                task_id=tid,
                                detail=(
                                    "Executor returned mismatched result identity "
                                    f"(expected task_id={tid!r} run_id={run_id!r}, "
                                    f"got task_id={result.task_id!r} run_id={result.run_id!r})."
                                ),
                            ),
                        )
                    if result is None or result.state != TaskState.SUCCEEDED:
                        clock.add(phase)
                        return self._interrupt(
                            state,
                            plan,
                            task_map,
                            paths,
                            clock,
                            OneWayDoorInterrupt(
                                reason="execution_failed",
                                task_id=tid,
                                detail=f"Task finished in state {getattr(result, 'state', 'unknown')!r}.",
                            ),
                        )
                    updated_row, accept_err = self._accept_task(
                        run_id, tid, ledger, state, prefetched_row=wave_rows.get(tid)
                    )
                    if accept_err is not None:
                        clock.add(phase)
                        return self._interrupt(state, plan, task_map, paths, clock, accept_err)
                    if updated_row is not None:
                        rows[tid] = updated_row
                clock.add(phase)
                progressed = True

            unaccepted_remaining = [sid for sid in order if not self._is_accepted(rows.get(task_map[sid]))]
            if not unaccepted_remaining:
                break
            has_unmerged_writes = any(
                self._is_accepted(rows.get(task_map[sid]))
                and self._requires_integration(rows.get(task_map[sid]))
                and not bool((rows.get(task_map[sid]) or {}).get("integrated"))
                for sid in order
            )
            if has_unmerged_writes:
                phase = clock.mark()
                outcome = integrate_accepted_tasks(run_id, ledger=ledger, paths=paths, defer_verification=True)
                clock.add(phase)
                self._record_merged(state, outcome)
                if outcome.conflicts:
                    return self._interrupt(
                        state,
                        plan,
                        task_map,
                        paths,
                        clock,
                        OneWayDoorInterrupt(
                            reason="merge_conflict",
                            detail="Conflicts blocked automatic integration.",
                            escalation_payload={"conflicts": outcome.conflicts},
                        ),
                    )
                for tid in outcome.merged_tasks:
                    if tid in rows:
                        rows[tid] = {**rows[tid], "integrated": 1}
                if any(tid in planned_tids for tid in outcome.merged_tasks):
                    progressed = True
                elif any(tid in planned_tids for tid in outcome.pending_deps_tasks):
                    blocked_deps = [tid for tid in outcome.pending_deps_tasks if tid in planned_tids]
                    return self._interrupt(
                        state,
                        plan,
                        task_map,
                        paths,
                        clock,
                        OneWayDoorInterrupt(
                            reason="delivery_gate_unmet",
                            detail=(
                                f"Accepted task(s) could not be integrated due to pending dependencies: {blocked_deps}"
                            ),
                            escalation_payload={"pending_deps_tasks": list(outcome.pending_deps_tasks)},
                        ),
                    )
            if not progressed:
                return self._interrupt(
                    state,
                    plan,
                    task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="execution_failed",
                        detail="DAG scheduler made zero progress while planned tasks remain unfinished.",
                        escalation_payload={"unfinished_slices": unfinished},
                    ),
                )
            self._stamp_and_save(
                state, plan, task_map, paths, clock, verified_checkpoint=verified_checkpoint
            )

        if not has_write_tasks:
            outcome = IntegrationOutcome(verification_passed=True, verification_runs_count=0)
            if ledger.get_run(run_id) is not None:
                phase = clock.mark()
                outcome = integrate_batch(
                    run_id,
                    ledger=ledger,
                    paths=paths,
                    max_parallel_checks=workers,
                    parallel_hook=parallel_review_hook,
                )
                clock.add(phase)
                self._record_merged(state, outcome)
            if outcome.conflicts:
                return self._interrupt(
                    state,
                    plan,
                    task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="merge_conflict",
                        detail="Batch integration reported conflicts.",
                        escalation_payload={"conflicts": outcome.conflicts},
                    ),
                )
            if outcome.pending_deps_tasks:
                return self._interrupt(
                    state,
                    plan,
                    task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="delivery_gate_unmet",
                        detail=(
                            f"Batch integration left task(s) with pending dependencies: {outcome.pending_deps_tasks}"
                        ),
                        escalation_payload={"pending_deps_tasks": list(outcome.pending_deps_tasks)},
                    ),
                )
            if not outcome.verification_passed:
                return self._interrupt(
                    state,
                    plan,
                    task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="delivery_gate_unmet",
                        detail=str(outcome.verification_detail or "Batch verification did not pass."),
                        escalation_payload={
                            "verification_runs_count": outcome.verification_runs_count,
                            "verification_detail": outcome.verification_detail,
                        },
                    ),
                )
            state.status = "completed_ready_for_apply"
            state.batch_verified = bool(outcome.verification_passed and outcome.verification_runs_count >= 1)
            state.verification_passed = state.batch_verified
            state.review_passed = False
            state.interrupt = None
            state.applied_to_main = False
            self._stamp_and_save(
                state, plan, task_map, paths, clock, verified_checkpoint=verified_checkpoint
            )
            return state

        phase = clock.mark()
        outcome = integrate_batch(
            run_id,
            ledger=ledger,
            paths=paths,
            max_parallel_checks=workers,
            parallel_hook=parallel_review_hook,
        )
        self._record_merged(state, outcome)
        if outcome.conflicts:
            clock.add(phase)
            return self._interrupt(
                state,
                plan,
                task_map,
                paths,
                clock,
                OneWayDoorInterrupt(
                    reason="merge_conflict",
                    detail="Batch integration reported conflicts.",
                    escalation_payload={"conflicts": outcome.conflicts},
                ),
            )
        final_rows = {str(r["task_id"]): r for r in list_tasks(run_id)}
        expected_write_tids = [
            task_map[sid]
            for sid in order
            if self._requires_integration(final_rows.get(task_map[sid]))
        ]
        unmerged_planned = [
            tid
            for tid in expected_write_tids
            if not bool((final_rows.get(tid) or {}).get("integrated"))
        ]
        unaccepted_planned = [
            task_map[sid]
            for sid in order
            if not self._is_accepted(final_rows.get(task_map[sid]))
        ]
        if outcome.pending_deps_tasks or unmerged_planned or unaccepted_planned:
            clock.add(phase)
            return self._interrupt(
                state,
                plan,
                task_map,
                paths,
                clock,
                OneWayDoorInterrupt(
                    reason="delivery_gate_unmet",
                    detail="Batch integration left planned task(s) unmerged or blocked on dependencies.",
                    escalation_payload={
                        "pending_deps_tasks": list(outcome.pending_deps_tasks),
                        "unmerged_tasks": unmerged_planned,
                        "unaccepted_tasks": unaccepted_planned,
                    },
                ),
            )
        proof_valid, proof_meta, proof_reason = self._verify_integration_proof(
            run_id,
            ledger=ledger,
            paths=paths,
            integration_worktree=outcome.integration_worktree,
            expected_write_task_ids=expected_write_tids,
            require_writers=True,
        )
        clock.add(phase)
        if not outcome.verification_passed or outcome.verification_runs_count < 1 or not proof_valid:
            detail = str(outcome.verification_detail or "")
            if outcome.verification_runs_count < 1:
                detail = detail or "Batch verification did not execute (verification_runs_count == 0)."
            elif not proof_valid:
                detail = detail or f"Integration verification proof is missing or invalid: {proof_reason}"
            else:
                detail = detail or "Batch verification did not pass."
            return self._interrupt(
                state,
                plan,
                task_map,
                paths,
                clock,
                OneWayDoorInterrupt(
                    reason="delivery_gate_unmet",
                    detail=detail,
                    escalation_payload={
                        "verification_runs_count": outcome.verification_runs_count,
                        "verification_detail": outcome.verification_detail,
                        "proof_valid": proof_valid,
                        "proof_reason": proof_reason,
                    },
                ),
            )
        return self._finish_verified(
            state, plan, task_map, paths, clock, ledger, proof_meta,
            verified_checkpoint=verified_checkpoint,
            serial_review_hook=serial_review_hook,
            max_review_rounds=max_review_rounds,
        )

    def _finish_verified(
        self,
        state: DagRunState,
        plan: PartitionPlan,
        task_map: Mapping[str, str],
        paths: OhBrosPaths,
        clock: _RuntimeClock,
        ledger: Ledger,
        proof_meta: Mapping[str, Any],
        *,
        verified_checkpoint: Path | None,
        serial_review_hook: Callable[[str, Path | None, list[str], int], Any] | None = None,
        max_review_rounds: int = 1,
    ) -> DagRunState:
        """A valid batch proof may still need a current independent review."""
        _validate_review_rounds(max_review_rounds)
        prev_persisted = (state.status, state.next_step, tuple(state.review_tasks), state.batch_verified)
        prev_flags = (state.verification_passed, state.review_passed)
        state.next_step = None
        state.verification_passed = True
        state.review_passed = False
        if self._plan_has_write_tasks(plan):
            run_dir = paths.runs_dir / plan.run_id
            phase = clock.mark()
            run = ledger.get_run(plan.run_id)
            if run is None:
                raise ValueError(f"Missing run for release gate: {plan.run_id}")
            gate = _evaluate_release_gate(run, run_dir, ledger)
            decision = gate["release_gate"]
            clock.add(phase)
            reasons = [] if decision["allowed"] else list(decision["blocking_reasons"])
            round_idx = 0
            if serial_review_hook is not None and reasons and _REVIEW_BLOCKERS.issuperset(reasons):
                for round_idx in range(1, max_review_rounds + 1):
                    phase = clock.mark()
                    try:
                        iw_raw = str(run.get("integration_worktree") or "").strip()
                        iw_path = Path(iw_raw) if iw_raw else None
                        returned = serial_review_hook(plan.run_id, iw_path, list(reasons), round_idx)
                        for task_id in _review_task_ids(returned):
                            if task_id not in state.review_tasks:
                                state.review_tasks.append(task_id)
                        run = ledger.get_run(plan.run_id)
                        if run is None:
                            raise ValueError(f"Missing run for release gate: {plan.run_id}")
                        gate = _evaluate_release_gate(run, run_dir, ledger)
                        decision = gate["release_gate"]
                    except Exception as exc:
                        clock.add(phase)
                        payload: dict[str, Any] = {"blocking_reasons": list(reasons), "round": round_idx}
                        if isinstance(exc, ConflictError) and "run_retry_budget_exhausted" in str(exc):
                            payload["run_retry_budget_exhausted"] = True
                            detail = str(exc)
                        else:
                            detail = f"Serial review hook failed (round {round_idx}): {type(exc).__name__}: {exc}"[:600]
                        return self._interrupt(
                            state, plan, task_map, paths, clock,
                            OneWayDoorInterrupt(
                                reason="delivery_gate_unmet", detail=detail, escalation_payload=payload,
                            ),
                            proof_meta=proof_meta,
                        )
                    clock.add(phase)
                    if decision["allowed"]:
                        break
                    reasons = list(decision["blocking_reasons"])
                    if not reasons or not _REVIEW_BLOCKERS.issuperset(reasons):
                        break

            state.review_passed = bool(decision["allowed"])
            if not state.review_passed:
                if not reasons or not _REVIEW_BLOCKERS.issuperset(reasons):
                    if not decision.get("proof_ok", gate.get("proof_ok", True)):
                        state.verification_passed = False
                        state.batch_verified = False
                    blockers: dict[str, Any] = {"blocking_reasons": reasons}
                    if round_idx:
                        blockers["round"] = round_idx
                    return self._interrupt(
                        state, plan, task_map, paths, clock,
                        OneWayDoorInterrupt(
                            reason="delivery_gate_unmet",
                            detail=f"Release gate blocked: {', '.join(reasons)}",
                            escalation_payload=blockers,
                        ),
                        proof_meta=proof_meta,
                    )
                state.next_step = (
                    "Obtain passing cross-family blind review before oh-bros apply --mode apply. "
                    f"Release gate blockers: {', '.join(reasons)}."
                )
        state.status = "completed_needs_review" if state.next_step else "completed_ready_for_apply"
        state.batch_verified = True
        state.interrupt = None
        state.applied_to_main = False
        if (
            prev_persisted == (state.status, state.next_step, tuple(state.review_tasks), state.batch_verified)
            and prev_flags == (state.verification_passed, state.review_passed)
        ):
            return state
        self._stamp_and_save(
            state,
            plan,
            task_map,
            paths,
            clock,
            proof_meta=proof_meta,
            verified_checkpoint=verified_checkpoint,
        )
        return state

    @staticmethod
    def _default_executor(task_id: str, paths: OhBrosPaths, cancel_event: Event) -> TaskExecutionResult:
        from oh_bros.runner import _supported_kwargs, execute_task

        if cancel_event.is_set():
            raise RuntimeError("DAG wave cancelled before execution")
        return execute_task(task_id, paths=paths, **_supported_kwargs(execute_task, cancel_event=cancel_event))

    @staticmethod
    def _is_accepted(row: Mapping[str, Any] | None) -> bool:
        return row is not None and (
            row.get("state") == TaskState.ACCEPTED
            or (row.get("state") == TaskState.FINDINGS_LOGGED and dep_is_write(row) is False)
        )

    @staticmethod
    def _requires_integration(row: Mapping[str, Any] | None) -> bool:
        if row is None:
            return False
        return dep_is_write(row) is not False

    @classmethod
    def _is_done(cls, row: Mapping[str, Any] | None) -> bool:
        if not cls._is_accepted(row):
            return False
        if not cls._requires_integration(row):
            return True
        return bool(row.get("integrated")) if row is not None else False

    def _is_ready(
        self,
        slice_id: str,
        dependencies: Mapping[str, list[str]],
        rows: Mapping[str, Mapping[str, Any]],
        task_map: Mapping[str, str],
    ) -> bool:
        task_id = task_map.get(slice_id)
        if task_id is None or (row := rows.get(task_id)) is None:
            return False
        if str(row.get("state") or "") == TaskState.ACCEPTED.value:
            return False
        parents, _ = parse_task_dependency_ids(row)
        if parents is None:
            return False
        # The ledger graph is authoritative and may include non-plan ancestors.
        # A missing plan edge signals a stale slice binding.
        parent_ids = set(parents)
        if any(task_map.get(dep) not in parent_ids for dep in dependencies.get(slice_id, ())):
            return False
        return not unmet_transitive_dependencies(rows, task_id)

    @staticmethod
    def _accept_task(
        run_id: str,
        task_id: str,
        ledger: Ledger,
        state: DagRunState,
        *,
        prefetched_row: Mapping[str, Any] | None = None,
    ) -> tuple[dict[str, Any] | None, OneWayDoorInterrupt | None]:
        row: dict[str, Any] = dict(prefetched_row) if prefetched_row is not None else (ledger.get_task(task_id) or {})
        if not AutonomousDagRuntime._is_accepted(row):
            try:
                row = ledger.record_decision(
                    run_id=run_id,
                    task_id=task_id,
                    expected_revision=int(row.get("revision") or 0),
                    decision=DecisionKind.ACCEPT,
                )
            except Exception as exc:
                return None, OneWayDoorInterrupt(
                    reason="execution_failed",
                    task_id=task_id,
                    detail=f"Accept failed: {type(exc).__name__}: {exc}",
                )
        if task_id not in state.completed_tasks:
            state.completed_tasks.append(task_id)
        return row, None

    @staticmethod
    def _inspect_row_for_interrupt(
        *,
        task_id: str,
        row: Mapping[str, Any],
        observed: ObservedReport | None,
        contract_paths: Sequence[str],
        result_state: TaskState | None = None,
        claimed: Any = None,
    ) -> OneWayDoorInterrupt | None:
        if (
            str(row.get("state") or "") == TaskState.INTERRUPTED.value
            and _row_requires_budget_decision(row)
        ):
            # A budget-aborted attempt must stop here for an explicit operator decision; silently
            # re-claiming it would re-run a task whose budget was already exhausted. Once
            # `oh_bros_decide(continue|reroute)` moves the row to `prepared`, this guard is inert.
            return OneWayDoorInterrupt(
                reason="execution_failed",
                task_id=task_id,
                detail=(
                    "Task hit its tool-call budget and requires an explicit continue/reroute/cancel "
                    "decision before it can run again."
                ),
                escalation_payload={
                    "state": TaskState.INTERRUPTED.value,
                    "requires_budget_decision": True,
                },
            )
        if (
            str(row.get("state") or "") == TaskState.INTERRUPTED.value
            and _row_requires_context_decision(row)
        ):
            return OneWayDoorInterrupt(
                reason="execution_failed",
                task_id=task_id,
                detail=(
                    "Task paused due to context budget exhaustion and requires an explicit "
                    "continue/reroute/cancel decision before it can run again."
                ),
                escalation_payload={
                    "state": TaskState.INTERRUPTED.value,
                    "requires_context_decision": True,
                },
            )
        try:
            brief = TaskBrief.model_validate_json(str(row.get("brief_json") or "{}"))
        except (TypeError, ValueError):
            return OneWayDoorInterrupt(
                reason="execution_failed",
                task_id=task_id,
                detail="Ledger task has an unreadable brief.",
            )
        effective_row = dict(row)
        if result_state == TaskState.NEEDS_DECISION:
            effective_row["state"] = TaskState.NEEDS_DECISION.value
        elif result_state is not None and effective_row.get("state") != TaskState.NEEDS_DECISION.value:
            effective_row["state"] = result_state.value
        same_cause = _is_same_cause_halt(effective_row, observed)
        interrupt = detect_one_way_door(
            task_row=effective_row,
            observed=observed,
            brief=brief,
            same_cause_halt=same_cause,
            contract_paths=contract_paths,
            claimed=claimed,
        )
        if interrupt is not None and not interrupt.task_id:
            interrupt.task_id = task_id
        return interrupt

    @classmethod
    def _inspect_persisted_row_interrupt(
        cls,
        *,
        task_id: str,
        row: Mapping[str, Any],
        contract_paths: Sequence[str],
        expected_run_id: str,
        row_attempt: int | None,
        live_attempt: int | None,
        live_state: TaskState | None,
    ) -> OneWayDoorInterrupt | None:
        """Independently inspect persisted ledger evidence (`result_json` / `observed_json`) for this attempt.

        Ensures a clean live `TaskExecutionResult` can NEVER mask persisted tampering, scope,
        security, failed-check, or corrupt-ledger violations recorded for the same attempt.
        """
        candidates: list[OneWayDoorInterrupt] = []
        row_state = str(row.get("state") or "")
        committed_states = (
            TaskState.SUCCEEDED.value,
            TaskState.FAILED.value,
            TaskState.NEEDS_DECISION.value,
            TaskState.INTERRUPTED.value,
            TaskState.ACCEPTED.value,
        )
        is_committed_row = row_state in committed_states
        effective_attempt = row_attempt if row_attempt is not None else live_attempt

        def _has_failed_raw_checks(raw_obs_obj: Mapping[str, Any]) -> bool:
            raw_checks = raw_obs_obj.get("checks")
            if not isinstance(raw_checks, list):
                return False
            return any(isinstance(item, Mapping) and item.get("passed") is False for item in raw_checks)

        def _extract_raw_obs_dict_violations(
            raw_obs_obj: Mapping[str, Any],
        ) -> tuple[list[str], dict[str, Any]]:
            def _str_list(key: str) -> list[str]:
                val = raw_obs_obj.get(key)
                if isinstance(val, list):
                    return [str(item) for item in val if item is not None]
                return []

            test_tampering = bool(raw_obs_obj.get("test_tampering_detected"))
            scope_violations = _str_list("scope_violations")
            reverted_violations = _str_list("reverted_violations")
            reparse_violations = _str_list("reparse_violations")
            head_moved = bool(raw_obs_obj.get("head_moved"))
            revert_failures = _str_list("revert_failures")
            tampered_files = _str_list("tampered_files")
            violations: list[str] = []
            if test_tampering:
                violations.append("test_tampering_detected")
            if scope_violations:
                violations.append("scope_violations")
            if reverted_violations:
                violations.append("reverted_violations")
            if reparse_violations:
                violations.append("reparse_violations")
            if head_moved:
                violations.append("head_moved")
            if revert_failures:
                violations.append("revert_failures")
            if not violations:
                return [], {}
            return violations, {
                "violations": violations,
                "scope_violations": scope_violations,
                "reverted_violations": reverted_violations,
                "tampered_files": tampered_files,
                "reparse_violations": reparse_violations,
                "revert_failures": revert_failures,
                "head_moved": head_moved,
            }

        def _inspect_observed_mapping(
            raw_obs_obj: Any,
            *,
            source_label: str,
            persisted_state: TaskState | None = None,
            persisted_claimed: Any = None,
        ) -> None:
            if not isinstance(raw_obs_obj, Mapping):
                candidates.append(
                    OneWayDoorInterrupt(
                        reason="delivery_gate_unmet",
                        task_id=task_id,
                        detail=f"Persisted ledger {source_label} is invalid; refusing auto-accept.",
                        escalation_payload={
                            "source": source_label,
                            "row_state": row_state,
                            "attempt": effective_attempt,
                        },
                    )
                )
                return
            raw_violations, raw_payload = _extract_raw_obs_dict_violations(raw_obs_obj)
            if raw_violations:
                candidates.append(
                    OneWayDoorInterrupt(
                        reason="scope_or_tampering_violation",
                        task_id=task_id,
                        detail="Persisted ledger observed scope/tampering violation: " + ", ".join(raw_violations),
                        escalation_payload=raw_payload,
                    )
                )
            if bool(raw_obs_obj.get("same_cause_triggered")):
                candidates.append(
                    OneWayDoorInterrupt(
                        reason="same_cause_halt",
                        task_id=task_id,
                        detail="Persisted ledger observed report triggered same-cause halt.",
                    )
                )
            raw_map = dict(raw_obs_obj)
            obs_model: ObservedReport | None = None
            if _is_valid_raw_observed(raw_map):
                obs_for_model = dict(raw_map)
                if "agent_id" not in obs_for_model and row.get("agent_id"):
                    obs_for_model["agent_id"] = str(row["agent_id"])
                if "family" not in obs_for_model and row.get("family"):
                    obs_for_model["family"] = str(row["family"])
                try:
                    obs_model = ObservedReport.model_validate(obs_for_model)
                except (ValidationError, OverflowError, TypeError, ValueError):
                    obs_model = None
            if obs_model is None:
                if live_state == TaskState.SUCCEEDED or is_committed_row:
                    candidates.append(
                        OneWayDoorInterrupt(
                            reason="delivery_gate_unmet",
                            task_id=task_id,
                            detail=f"Persisted ledger {source_label} failed observed validation; refusing auto-accept.",
                            escalation_payload={
                                "source": source_label,
                                "row_state": row_state,
                                "attempt": effective_attempt,
                            },
                        )
                    )
                return
            owd = cls._inspect_row_for_interrupt(
                task_id=task_id,
                row=row,
                observed=obs_model,
                contract_paths=contract_paths,
                result_state=persisted_state,
                claimed=persisted_claimed,
            )
            if owd is not None:
                candidates.append(owd)
            if (live_state == TaskState.SUCCEEDED or row_state == TaskState.SUCCEEDED.value) and (
                any(not chk.passed for chk in obs_model.checks) or _has_failed_raw_checks(raw_map)
            ):
                failed_ids = [chk.id for chk in obs_model.checks if not chk.passed]
                candidates.append(
                    OneWayDoorInterrupt(
                        reason="delivery_gate_unmet",
                        task_id=task_id,
                        detail=(
                            f"Persisted ledger {source_label} recorded failed verification check(s); "
                            "refusing auto-accept despite clean live result."
                        ),
                        escalation_payload={
                            "source": source_label,
                            "failed_checks": failed_ids,
                            "row_state": row_state,
                            "attempt": effective_attempt,
                        },
                    )
                )

        # 1. Inspect persisted `result_json` (canonical SQLite ledger column).
        raw_result = row.get("result_json")
        if isinstance(raw_result, str) and raw_result.strip():
            try:
                persisted_doc = json.loads(raw_result)
            except ValueError:
                persisted_doc = None
            if not isinstance(persisted_doc, dict):
                if is_committed_row or live_state == TaskState.SUCCEEDED:
                    candidates.append(
                        OneWayDoorInterrupt(
                            reason="delivery_gate_unmet",
                            task_id=task_id,
                            detail="Persisted ledger result_json is malformed JSON; refusing auto-accept.",
                            escalation_payload={"row_state": row_state, "attempt": effective_attempt},
                        )
                    )
            else:
                skip_stale_result = False
                if effective_attempt is not None and "attempt" in persisted_doc:
                    p_attempt = persisted_doc.get("attempt")
                    if (
                        isinstance(p_attempt, int)
                        and not isinstance(p_attempt, bool)
                        and p_attempt < effective_attempt
                        and not is_committed_row
                    ):
                        skip_stale_result = True
                    elif (
                        not isinstance(p_attempt, int)
                        or isinstance(p_attempt, bool)
                        or p_attempt != effective_attempt
                    ):
                        if is_committed_row or live_state == TaskState.SUCCEEDED:
                            candidates.append(
                                OneWayDoorInterrupt(
                                    reason="delivery_gate_unmet",
                                    task_id=task_id,
                                    detail=(
                                        "Persisted ledger result_json attempt mismatches current attempt "
                                        f"(expected {effective_attempt!r}, got {p_attempt!r})."
                                    ),
                                    escalation_payload={
                                        "expected_attempt": effective_attempt,
                                        "persisted_attempt": p_attempt,
                                        "row_state": row_state,
                                    },
                                )
                            )
                        skip_stale_result = True
                if not skip_stale_result:
                    if "task_id" in persisted_doc:
                        p_tid = persisted_doc.get("task_id")
                        if not isinstance(p_tid, str) or p_tid.strip() != task_id:
                            candidates.append(
                                OneWayDoorInterrupt(
                                    reason="delivery_gate_unmet",
                                    task_id=task_id,
                                    detail=(
                                        "Persisted ledger result_json task_id mismatch "
                                        f"(expected {task_id!r}, got {p_tid!r})."
                                    ),
                                )
                            )
                            skip_stale_result = True
                    if not skip_stale_result and expected_run_id and "run_id" in persisted_doc:
                        p_rid = persisted_doc.get("run_id")
                        if not isinstance(p_rid, str) or p_rid.strip() != expected_run_id:
                            candidates.append(
                                OneWayDoorInterrupt(
                                    reason="delivery_gate_unmet",
                                    task_id=task_id,
                                    detail=(
                                        "Persisted ledger result_json run_id mismatch "
                                        f"(expected {expected_run_id!r}, got {p_rid!r})."
                                    ),
                                )
                            )
                            skip_stale_result = True
                if not skip_stale_result:
                    raw_p_state = persisted_doc.get("state")
                    persisted_state: TaskState | None = None
                    if isinstance(raw_p_state, str) and raw_p_state.strip():
                        try:
                            persisted_state = TaskState(raw_p_state.strip())
                        except ValueError:
                            if live_state == TaskState.SUCCEEDED or is_committed_row:
                                candidates.append(
                                    OneWayDoorInterrupt(
                                        reason="delivery_gate_unmet",
                                        task_id=task_id,
                                        detail=f"Persisted ledger result_json has invalid state {raw_p_state!r}.",
                                    )
                                )
                    if str(persisted_doc.get("halt") or "").strip().lower() == "same_cause":
                        candidates.append(
                            OneWayDoorInterrupt(
                                reason="same_cause_halt",
                                task_id=task_id,
                                detail="Persisted ledger result_json recorded same_cause halt.",
                            )
                        )
                    persisted_claimed = persisted_doc.get("claimed")
                    if "observed" in persisted_doc or is_committed_row:
                        _inspect_observed_mapping(
                            persisted_doc.get("observed"),
                            source_label="result_json.observed",
                            persisted_state=persisted_state,
                            persisted_claimed=persisted_claimed,
                        )
                    if (
                        live_state == TaskState.SUCCEEDED
                        and persisted_state is not None
                        and persisted_state != TaskState.SUCCEEDED
                    ):
                        candidates.append(
                            OneWayDoorInterrupt(
                                reason="delivery_gate_unmet",
                                task_id=task_id,
                                detail=(
                                    f"Persisted ledger result_json recorded state {persisted_state.value!r} "
                                    "while live result claimed 'succeeded'."
                                ),
                                escalation_payload={"persisted_state": persisted_state.value, "row_state": row_state},
                            )
                        )

        # 2. Inspect persisted `observed_json` if present on the row.
        raw_obs_json = row.get("observed_json")
        if isinstance(raw_obs_json, str) and raw_obs_json.strip():
            try:
                parsed_obs_json = json.loads(raw_obs_json)
            except ValueError:
                parsed_obs_json = None
            if not isinstance(parsed_obs_json, dict):
                if is_committed_row or live_state == TaskState.SUCCEEDED:
                    candidates.append(
                        OneWayDoorInterrupt(
                            reason="delivery_gate_unmet",
                            task_id=task_id,
                            detail="Persisted ledger observed_json is malformed JSON; refusing auto-accept.",
                            escalation_payload={"row_state": row_state, "attempt": effective_attempt},
                        )
                    )
            else:
                _inspect_observed_mapping(parsed_obs_json, source_label="observed_json")

        # 3. Persisted row state contradicts a live SUCCEEDED claim.
        if live_state == TaskState.SUCCEEDED and row_state in (
            TaskState.FAILED.value,
            TaskState.CANCELLED.value,
            TaskState.INTERRUPTED.value,
        ):
            candidates.append(
                OneWayDoorInterrupt(
                    reason="delivery_gate_unmet",
                    task_id=task_id,
                    detail=(
                        f"Persisted ledger task state is {row_state!r} "
                        "while live result claimed 'succeeded'."
                    ),
                    escalation_payload={"row_state": row_state, "attempt": effective_attempt},
                )
            )

        if not candidates:
            return None
        return min(candidates, key=lambda item: _INTERRUPT_PRIORITY.get(item.reason, 99))

    @staticmethod
    def _interrupt_wave_attempts(ledger: Ledger, attempts: Mapping[str, tuple[str, int]]) -> None:
        """Fence only this wave's attempts. Runner heartbeats stop the process tree on lease loss."""
        if not attempts:
            return
        with ledger._tx(immediate=True) as conn:
            for tid, (rid, attempt) in attempts.items():
                row = conn.execute(
                    "SELECT state, attempt FROM tasks WHERE run_id=? AND task_id=?", (rid, tid)
                ).fetchone()
                if row is None or row["attempt"] > attempt:
                    continue
                if row["state"] not in (
                    TaskState.PREPARED.value, TaskState.QUEUED.value,
                    TaskState.RUNNING.value, TaskState.INTERRUPTED.value,
                ):
                    continue
                # A runner PID is the host process (shared across tasks), never a kill target.
                if conn.execute(
                    "SELECT 1 FROM leases WHERE task_id=? AND attempt=? AND pid<>?",
                    (tid, attempt, os.getpid()),
                ).fetchone():
                    continue
                if row["attempt"] == attempt:
                    now = utc_now_iso()
                    updated = conn.execute(
                        "UPDATE tasks SET state='interrupted', revision=revision+1, updated_at=? "
                        "WHERE task_id=? AND attempt=? AND state='running'",
                        (now, tid, attempt),
                    )
                    if updated.rowcount:
                        ledger._record_task_change(conn, tid, "wave_interrupted", now)
                    conn.execute("DELETE FROM leases WHERE task_id=? AND attempt=?", (tid, attempt))
                conn.execute("DELETE FROM lease_queue WHERE task_id=? AND pid=?", (tid, os.getpid()))
                # The initial queue_wait span precedes the claim and has no attempt number.
                conn.execute(
                    "UPDATE execution_spans SET end_s=max(start_s, ?), outcome='interrupted' "
                    "WHERE run_id=? AND task_id=? AND (attempt=? OR attempt IS NULL) AND end_s IS NULL",
                    (monotonic(), rid, tid, attempt),
                )

    @classmethod
    def _run_wave_bounded(
        cls,
        ready: Sequence[str],
        task_map: Mapping[str, str],
        executor: Callable[[str], TaskExecutionResult],
        max_workers: int,
        *,
        ledger: Ledger,
        contract_paths: Sequence[str],
        cancel_event: Event | None = None,
        run_id: str | None = None,
        clock: _RuntimeClock | None = None,
        on_task_complete: Callable[[], None] | None = None,
    ) -> tuple[dict[str, TaskExecutionResult], dict[str, dict[str, Any]], OneWayDoorInterrupt | None]:
        """Dispatch at most `max_workers` daemon workers concurrently and halt cleanly on One-Way-Door/failure."""
        workers = max(1, min(max_workers, len(ready)))
        cancellation = cancel_event if cancel_event is not None else Event()
        attempts: dict[str, tuple[str, int]] = {}
        try:
            accepts_cancel = "cancel_event" in inspect.signature(executor).parameters
        except (ValueError, TypeError):
            accepts_cancel = False
        worker_kwargs: dict[str, Any] = {"cancel_event": cancellation} if accepts_cancel else {}
        pending = deque(ready)
        order_index = {sid: idx for idx, sid in enumerate(ready)}
        in_flight: dict[Future[TaskExecutionResult], str] = {}
        results: dict[str, TaskExecutionResult] = {}
        rows_by_tid: dict[str, dict[str, Any]] = {}
        interrupts: list[tuple[int, OneWayDoorInterrupt]] = []
        non_succeeded: list[tuple[int, str, str]] = []
        errors: list[tuple[int, str, Exception]] = []
        stop_dispatch = False
        immediate_owd = False
        failure_deadline: float | None = None
        wave_mark = clock.mark() if clock is not None else 0.0
        on_task_complete_failed = False

        work_queue: queue.SimpleQueue[tuple[Future[TaskExecutionResult], str] | None] = queue.SimpleQueue()

        def _cancel_queued() -> None:
            pending.clear()
            for future, sid in list(in_flight.items()):
                if future.cancel():
                    del in_flight[future]
                    attempts.pop(task_map[sid], None)

        def _worker_loop() -> None:
            while True:
                item = work_queue.get()
                if item is None:
                    return
                fut, tid = item
                if not fut.set_running_or_notify_cancel():
                    continue
                try:
                    if cancellation.is_set():
                        raise RuntimeError("DAG wave cancelled before execution")
                    value = executor(tid, **worker_kwargs)
                except BaseException as exc:
                    fut.set_exception(exc)
                else:
                    fut.set_result(value)

        threads = [
            Thread(target=_worker_loop, name=f"oh-bros-dag-worker-{idx}", daemon=True)
            for idx in range(workers)
        ]
        try:
            try:
                for worker_thread in threads:
                    worker_thread.start()
                while in_flight or (pending and not stop_dispatch):
                    while not stop_dispatch and pending and len(in_flight) < workers:
                        sid = pending.popleft()
                        tid = task_map[sid]
                        initial = ledger.get_task(tid)
                        if initial and initial["state"] != TaskState.RUNNING.value and (
                            not run_id or initial["run_id"] == run_id
                        ):
                            attempts[tid] = (initial["run_id"], int(initial["attempt"]) + 1)
                        fut: Future[TaskExecutionResult] = Future()
                        in_flight[fut] = sid
                        work_queue.put((fut, tid))
                    if not in_flight:
                        break
                    wait_timeout: float | None = None
                    if failure_deadline is not None:
                        wait_timeout = max(0.0, failure_deadline - perf_counter())
                    done, _ = wait(in_flight, timeout=wait_timeout, return_when=FIRST_COMPLETED)
                    if not done:
                        # Grace window expired while a peer remains stalled after an earlier failure.
                        _cancel_queued()
                        break

                    completed_cleanly = False
                    newly_failed = False
                    for future in done:
                        sid = in_flight.pop(future)
                        tid = task_map[sid]
                        idx = order_index[sid]
                        try:
                            res = future.result()
                        except Exception as exc:
                            errors.append((idx, tid, exc))
                            stop_dispatch = True
                            newly_failed = True
                            _cancel_queued()
                            continue

                        row = ledger.get_task(tid) or {}
                        rows_by_tid[tid] = row
                        expected_run_id = (run_id or str(row.get("run_id") or "")).strip()
                        res_task_id = str(getattr(res, "task_id", "") or "").strip() if res is not None else ""
                        res_run_id = str(getattr(res, "run_id", "") or "").strip() if res is not None else ""
                        res_attempt = getattr(res, "attempt", None) if res is not None else None
                        live_attempt: int | None = (
                            res_attempt
                            if isinstance(res_attempt, int)
                            and not isinstance(res_attempt, bool)
                            and res_attempt > 0
                            else None
                        )
                        raw_row_attempt = row.get("attempt")
                        row_attempt: int | None = (
                            raw_row_attempt
                            if isinstance(raw_row_attempt, int)
                            and not isinstance(raw_row_attempt, bool)
                            and raw_row_attempt > 0
                            else None
                        )
                        raw_res_state = getattr(res, "state", None) if res is not None else None
                        res_state: TaskState | None = None
                        if isinstance(raw_res_state, TaskState):
                            res_state = raw_res_state
                        elif isinstance(raw_res_state, str) and raw_res_state.strip():
                            try:
                                res_state = TaskState(raw_res_state.strip())
                            except ValueError:
                                res_state = None
                        res_obs = getattr(res, "observed", None) if res is not None else None
                        validated_obs: ObservedReport | None = None
                        obs_valid = False
                        if isinstance(res_obs, ObservedReport):
                            if _is_valid_raw_observed(res_obs.model_dump(mode="python")):
                                validated_obs = res_obs
                                obs_valid = True
                        elif isinstance(res_obs, Mapping):
                            raw_obs_map = dict(res_obs)
                            if _is_valid_raw_observed(raw_obs_map):
                                obs_for_model = dict(raw_obs_map)
                                if "agent_id" not in obs_for_model and row.get("agent_id"):
                                    obs_for_model["agent_id"] = str(row["agent_id"])
                                if "family" not in obs_for_model and row.get("family"):
                                    obs_for_model["family"] = str(row["family"])
                                try:
                                    validated_obs = ObservedReport.model_validate(obs_for_model)
                                    obs_valid = True
                                except (ValidationError, OverflowError, TypeError, ValueError):
                                    validated_obs = None
                                    obs_valid = False
                        row_state = str(row.get("state") or "")
                        row_claimed_status = _extract_claimed_status(row, None)

                        if res is None or res_task_id != tid or (expected_run_id and res_run_id != expected_run_id):
                            interrupts.append(
                                (
                                    idx,
                                    OneWayDoorInterrupt(
                                        reason="delivery_gate_unmet",
                                        task_id=tid,
                                        detail=(
                                            "Executor returned mismatched result identity "
                                            f"(expected task_id={tid!r} run_id={expected_run_id!r}, "
                                            f"got task_id={res_task_id!r} run_id={res_run_id!r})."
                                        ),
                                        escalation_payload={
                                            "expected_task_id": tid,
                                            "expected_run_id": expected_run_id,
                                            "got_task_id": res_task_id,
                                            "got_run_id": res_run_id,
                                            "row_state": row_state,
                                            "row_claimed_status": row_claimed_status,
                                        },
                                    ),
                                )
                            )
                            stop_dispatch = True
                            immediate_owd = True
                            _cancel_queued()
                            continue

                        if row_state == TaskState.NEEDS_DECISION.value or row_claimed_status == "needs_decision":
                            nd_payload: dict[str, Any] = {"state": row_state}
                            if row_claimed_status == "needs_decision":
                                nd_payload["claimed_status"] = "needs_decision"
                            interrupts.append(
                                (
                                    idx,
                                    OneWayDoorInterrupt(
                                        reason="needs_decision",
                                        task_id=tid,
                                        detail=(
                                            "Task reported needs_decision; explicit operator input is required."
                                            if row_state == TaskState.NEEDS_DECISION.value
                                            else "Task claimed.status is needs_decision; explicit operator input is required."
                                        ),
                                        escalation_payload=nd_payload,
                                    ),
                                )
                            )
                            stop_dispatch = True
                            immediate_owd = True
                            _cancel_queued()
                            continue

                        if row_attempt is not None and (
                            not isinstance(res_attempt, int)
                            or isinstance(res_attempt, bool)
                            or res_attempt != row_attempt
                        ):
                            interrupts.append(
                                (
                                    idx,
                                    OneWayDoorInterrupt(
                                        reason="delivery_gate_unmet",
                                        task_id=tid,
                                        detail=(
                                            "Executor returned mismatched attempt "
                                            f"(expected attempt={row_attempt!r}, got attempt={res_attempt!r})."
                                        ),
                                        escalation_payload={
                                            "expected_attempt": row_attempt,
                                            "got_attempt": res_attempt,
                                            "row_state": row_state,
                                        },
                                    ),
                                )
                            )
                            stop_dispatch = True
                            immediate_owd = True
                            _cancel_queued()
                            continue

                        persisted_owd = cls._inspect_persisted_row_interrupt(
                            task_id=tid,
                            row=row,
                            contract_paths=contract_paths,
                            expected_run_id=expected_run_id,
                            row_attempt=row_attempt,
                            live_attempt=live_attempt,
                            live_state=res_state,
                        )

                        task_interrupts: list[OneWayDoorInterrupt] = []
                        if persisted_owd is not None:
                            task_interrupts.append(persisted_owd)

                        if not obs_valid or validated_obs is None:
                            task_interrupts.append(
                                OneWayDoorInterrupt(
                                    reason="delivery_gate_unmet",
                                    task_id=tid,
                                    detail=(
                                        "Executor returned missing or invalid observed report; "
                                        "refusing auto-accept without valid observed evidence."
                                    ),
                                    escalation_payload={
                                        "row_state": row_state,
                                        "attempt": row_attempt,
                                    },
                                )
                            )
                        elif res_state is None:
                            task_interrupts.append(
                                OneWayDoorInterrupt(
                                    reason="delivery_gate_unmet",
                                    task_id=tid,
                                    detail=(
                                        f"Executor returned invalid task state {raw_res_state!r}; "
                                        "refusing auto-accept."
                                    ),
                                    escalation_payload={
                                        "row_state": row_state,
                                        "attempt": row_attempt,
                                    },
                                )
                            )
                        else:
                            results[tid] = res
                            live_owd = cls._inspect_row_for_interrupt(
                                task_id=tid,
                                row=row,
                                observed=validated_obs,
                                contract_paths=contract_paths,
                                result_state=res_state,
                                claimed=getattr(res, "claimed", None),
                            )
                            if live_owd is not None:
                                task_interrupts.append(live_owd)

                        if task_interrupts:
                            best_task_owd = min(
                                task_interrupts,
                                key=lambda item: _INTERRUPT_PRIORITY.get(item.reason, 99),
                            )
                            interrupts.append((idx, best_task_owd))
                            stop_dispatch = True
                            immediate_owd = True
                            _cancel_queued()
                        elif res_state != TaskState.SUCCEEDED:
                            non_succeeded.append((idx, tid, f"Task finished in state {res_state!r}."))
                            stop_dispatch = True
                            newly_failed = True
                            _cancel_queued()
                        else:
                            attempts.pop(tid, None)
                            completed_cleanly = True

                    if immediate_owd:
                        # Stop dispatch immediately. The shared finally block drains started peers.
                        break

                    if newly_failed:
                        if failure_deadline is None:
                            failure_deadline = perf_counter() + _FAILURE_PEER_GRACE_S
                        if in_flight:
                            if clock is not None:
                                clock.add(wave_mark)
                                wave_mark = clock.mark()
                            if on_task_complete is not None:
                                try:
                                    on_task_complete()
                                except BaseException:
                                    on_task_complete_failed = True
                                    raise
                        continue

                    if completed_cleanly and (in_flight or (pending and not stop_dispatch)):
                        if clock is not None:
                            clock.add(wave_mark)
                            wave_mark = clock.mark()
                        if on_task_complete is not None:
                            try:
                                on_task_complete()
                            except BaseException:
                                on_task_complete_failed = True
                                raise
                        # While peers are still running in `in_flight`, worker execution overlaps this
                        # save (zero dead air); only reset `wave_mark` after the save when no worker runs.
                        if clock is not None and not in_flight:
                            wave_mark = clock.mark()
            except BaseException:
                cancellation.set()
                if clock is not None:
                    clock.add(wave_mark)
                    wave_mark = clock.mark()
                if on_task_complete is not None and not on_task_complete_failed:
                    try:
                        on_task_complete()
                    except BaseException:
                        pass
                raise
        finally:
            if interrupts or errors or non_succeeded or in_flight:
                cancellation.set()
            _cancel_queued()
            for _ in threads:
                work_queue.put(None)
            try:
                # Revoking the fence first lets lease-aware workers stop during the join.
                if cancellation.is_set() and in_flight:
                    cls._interrupt_wave_attempts(ledger, attempts)
                deadline = monotonic() + _WAVE_JOIN_S
                for worker_thread in threads:
                    if worker_thread.is_alive():
                        worker_thread.join(timeout=max(0.0, deadline - monotonic()))
            finally:
                # Catch claims and spans opened concurrently with cancellation.
                if cancellation.is_set():
                    cls._interrupt_wave_attempts(ledger, attempts)
            if clock is not None:
                clock.add(wave_mark)

        if interrupts:
            best_owd = min(
                interrupts,
                key=lambda item: (_INTERRUPT_PRIORITY.get(item[1].reason, 99), item[0]),
            )[1]
            return results, rows_by_tid, best_owd
        if non_succeeded:
            _idx, tid, detail = min(non_succeeded, key=lambda item: item[0])
            return results, rows_by_tid, OneWayDoorInterrupt(reason="execution_failed", task_id=tid, detail=detail)
        if errors:
            _idx, tid, err = min(errors, key=lambda item: item[0])
            return results, rows_by_tid, OneWayDoorInterrupt(
                reason="execution_failed",
                task_id=tid,
                detail=f"Wave execution failed: {type(err).__name__}: {err}",
                escalation_payload={"slices": list(ready)},
            )
        return results, rows_by_tid, None

    @staticmethod
    def _verify_integration_proof(
        run_id: str,
        *,
        ledger: Ledger,
        paths: OhBrosPaths,
        integration_worktree: str | None = None,
        expected_head: str | None = None,
        expected_state_id: str | None = None,
        expected_spec_digest: str | None = None,
        expected_effective_spec_digest: str | None = None,
        expected_write_task_ids: Sequence[str] | None = None,
        require_writers: bool = True,
        prior_proof_meta: Mapping[str, Any] | None = None,
    ) -> tuple[bool, dict[str, Any], str]:
        """Verify that the live integration tree matches a passing ledger proof and current project checks."""
        run_row = ledger.get_run(run_id)
        if run_row is None:
            return False, {}, f"run {run_id!r} not found in ledger"
        int_wt_str = integration_worktree or run_row.get("integration_worktree")
        if not int_wt_str:
            return False, {}, "missing integration worktree"
        int_wt = Path(str(int_wt_str))
        if not int_wt.is_dir():
            return False, {}, f"integration worktree directory does not exist: {int_wt}"

        is_git = bool(run_row.get("base_commit"))
        run_dir = paths.runs_dir / run_id
        # Pending deferred-verification marker MUST invalidate any claimed batch_verified proof.
        if (
            _verification_deferred(run_dir)
            or (run_dir / _DEFERRED_MARKER).is_file()
            or (int_wt / _DEFERRED_MARKER).is_file()
        ):
            return False, {}, "deferred verification marker is still pending"

        def _non_git_manifest_error(state_id_val: str) -> str | None:
            if not state_id_val.startswith("git:"):
                tokens = [tok.lower() for tok in state_id_val.split(":")]
                if "missing" in tokens:
                    return f"non-Git integration manifest is missing in state_id: {state_id_val}"
            integration_dir = run_dir / "integration"
            manifest_path = integration_dir / "manifest.json"
            if (
                _is_symlink_or_reparse(run_dir)
                or _is_symlink_or_reparse(integration_dir)
                or _is_symlink_or_reparse(manifest_path)
            ):
                return f"non-Git integration manifest path is a symlink or reparse point: {manifest_path}"
            if not manifest_path.is_file():
                return f"missing non-Git integration manifest.json: {manifest_path}"
            try:
                manifest_doc = json.loads(manifest_path.read_text(encoding="utf-8"))
            except (OSError, ValueError) as exc:
                return f"unreadable non-Git integration manifest.json: {exc}"
            if not isinstance(manifest_doc, dict) or not isinstance(manifest_doc.get("files"), dict):
                return "invalid non-Git integration manifest.json: missing dict 'files' field"
            return None

        current_state_id = _integration_state_id(run_dir, int_wt, git=is_git)
        if current_state_id == "unknown" or current_state_id.endswith(":missing"):
            return False, {}, f"unreadable integration state: {current_state_id}"
        if (not is_git or not current_state_id.startswith("git:")) and require_writers:
            manifest_err = _non_git_manifest_error(current_state_id)
            if manifest_err is not None:
                return False, {}, manifest_err

        failure_marker = _read_verification_failure_marker(run_dir)
        if failure_marker is not None and (
            failure_marker[1] is None or failure_marker[1] == current_state_id
        ):
            return False, {}, f"verification failure marker present: {failure_marker[0]}"

        current_head: str | None = current_state_id.removeprefix("git:") if is_git else None
        if is_git:
            if expected_head is not None and current_head != expected_head:
                return (
                    False,
                    {},
                    f"integration_head changed: expected {expected_head}, got {current_head}",
                )
            try:
                unclean = _git_worktree_unclean(int_wt, run_dir=run_dir)
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                return False, {}, f"unable to inspect integration worktree status: {exc}"
            if unclean:
                sample = "; ".join(unclean[:10]) + (" ..." if len(unclean) > 10 else "")
                return (
                    False,
                    {},
                    f"integration worktree has uncommitted modifications or unexpected untracked files: {sample}",
                )

        if expected_state_id is not None and current_state_id != expected_state_id:
            return (
                False,
                {},
                f"integration_state_id changed: expected {expected_state_id}, got {current_state_id}",
            )

        integrated_writers = _integrated_write_tasks(ledger.list_tasks(run_id))
        if require_writers and not integrated_writers:
            return False, {}, "no integrated write tasks found"
        if (not is_git or not current_state_id.startswith("git:")) and integrated_writers:
            manifest_err = _non_git_manifest_error(current_state_id)
            if manifest_err is not None:
                return False, {}, manifest_err
        if expected_write_task_ids is not None:
            integrated_ids = {str(task["task_id"]) for task, _ in integrated_writers}
            missing_writers = [tid for tid in expected_write_task_ids if tid not in integrated_ids]
            if missing_writers:
                return (
                    False,
                    {},
                    f"planned write task(s) not integrated: {', '.join(missing_writers)}",
                )
        spec_digest = compute_spec_digest([brief for _, brief in integrated_writers])
        if expected_spec_digest is not None and spec_digest != expected_spec_digest:
            return (
                False,
                {},
                f"spec_digest changed: expected {expected_spec_digest}, got {spec_digest}",
            )

        proof_row = ledger.get_integration_verification(
            run_id,
            integration_state_id=current_state_id,
            spec_digest=spec_digest,
        )
        if proof_row is None:
            return False, {}, f"missing integration verification proof for {current_state_id}"
        if not bool(proof_row.get("passed")):
            return False, {}, "integration verification proof recorded failure"

        current_created_at = str(proof_row.get("created_at") or "")
        current_fingerprint = _proof_row_fingerprint(proof_row)
        stale_meta: dict[str, Any] = {
            "proof_created_at": current_created_at,
            "proof_fingerprint": current_fingerprint,
        }

        # Re-compute current required project checks and frozen_paths from `.oh-bros.yaml` so newly
        # added or changed frozen_checks / path_gates / frozen_paths invalidate stale proofs.
        project_root = Path(str(run_row["project_root"]))
        try:
            contract = load_project_contract(project_root)
        except Exception as exc:
            return False, stale_meta, f"failed to load project contract: {exc}"
        try:
            changed_files = _integrated_changed_files(
                run_dir, int_wt, base_commit=run_row.get("base_commit"), strict=True
            )
        except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
            return False, stale_meta, f"failed to inspect integrated changed files: {exc}"
        try:
            effective_checks, merged_frozen = _collect_integration_checks(
                integrated_writers, contract, changed_files=changed_files
            )
        except ValueError as exc:
            return False, stale_meta, f"integration check conflict: {exc}"
        effective_spec_digest = compute_effective_spec_digest(
            effective_checks, merged_frozen,
            allowed_updates=_integration_frozen_updates(integrated_writers, changed_files),
        )

        proof_file = run_dir / "integration" / "proof.json"
        proof_doc = None
        if proof_file.is_file():
            try:
                proof_doc = json.loads(proof_file.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                return False, stale_meta, "unreadable integration proof.json"
            if not isinstance(proof_doc, dict):
                return False, stale_meta, "invalid integration proof.json"
            if proof_doc.get("passed") is not True:
                return False, stale_meta, "integration proof.json recorded failure"
            if str(proof_doc.get("run_id") or "") != run_id:
                return False, stale_meta, "integration proof.json run_id mismatch"
            if str(proof_doc.get("integration_state_id") or "") != current_state_id:
                return False, stale_meta, "integration proof.json integration_state_id mismatch"
            if str(proof_doc.get("spec_digest") or "") != spec_digest:
                return False, stale_meta, "integration proof.json spec_digest mismatch"
            doc_eff_digest = proof_doc.get("effective_spec_digest")
            if proof_doc.get("verification_level", "full") != "full":
                return False, stale_meta, "incremental integration proof cannot verify delivery"
            if doc_eff_digest != effective_spec_digest and ("effective_spec_digest" in proof_doc or merged_frozen):
                return (
                    False,
                    stale_meta,
                    f"integration proof.json effective_spec_digest changed: expected {doc_eff_digest}, got {effective_spec_digest}",
                )

        elif merged_frozen:
            return False, stale_meta, "missing integration proof.json for frozen paths"

        if (
            expected_effective_spec_digest is not None
            and effective_spec_digest != expected_effective_spec_digest
        ):
            return (
                False,
                stale_meta,
                f"effective_spec_digest changed: expected {expected_effective_spec_digest}, got {effective_spec_digest}",
            )
        if prior_proof_meta:
            prior_eff = prior_proof_meta.get("effective_spec_digest")
            if (
                isinstance(prior_eff, str)
                and prior_eff
                and effective_spec_digest != prior_eff
                and not _is_fresh_proof_vs_prior(
                    proof_row=proof_row,
                    current_state_id=current_state_id,
                    spec_digest=spec_digest,
                    current_fingerprint=current_fingerprint,
                    prior_proof_meta=prior_proof_meta,
                )
            ):
                return (
                    False,
                    stale_meta,
                    f"effective_spec_digest changed: expected {prior_eff}, got {effective_spec_digest}",
                )

        if (require_writers or integrated_writers) and not effective_checks:
            return False, stale_meta, "no executable verification checks configured for write tasks"
        error = integration_checks_error(
            proof_row, effective_checks, integrated_writers, contract, changed_files=changed_files
        )
        if error:
            return False, stale_meta, error
        if proof_doc is not None and proof_doc.get("checks") != json.loads(proof_row["checks_json"]):
            return False, stale_meta, "integration proof.json checks mismatch"
        return (
            True,
            {
                "integration_head": current_head,
                "integration_state_id": current_state_id,
                "spec_digest": spec_digest,
                "effective_spec_digest": effective_spec_digest,
                "proof_created_at": current_created_at,
                "proof_fingerprint": current_fingerprint,
            },
            "",
        )

    @staticmethod
    def _record_merged(state: DagRunState, outcome: IntegrationOutcome) -> None:
        for task_id in outcome.merged_tasks:
            if task_id not in state.merged_tasks:
                state.merged_tasks.append(task_id)

    def _stamp_and_save(
        self,
        state: DagRunState,
        plan: PartitionPlan,
        task_map: Mapping[str, str],
        paths: OhBrosPaths,
        clock: _RuntimeClock,
        *,
        proof_meta: Mapping[str, Any] | None = None,
        verified_checkpoint: Path | None = None,
    ) -> None:
        checkpoint = _checkpoint_path(paths, plan.run_id)
        if verified_checkpoint is None:
            checkpoint = _assert_no_checkpoint_collision(paths, plan.run_id, checkpoint=checkpoint)
        elif checkpoint != verified_checkpoint:
            raise ValueError(
                f"run_id_checkpoint_collision: checkpoint {checkpoint} diverged from {verified_checkpoint}"
            )
        clock.stamp(state)
        payload: dict[str, Any] = {
            "run_id": plan.run_id,
            "plan": plan.model_dump(mode="json"),
            "task_map": dict(task_map),
            "state": state.model_dump(mode="json"),
            "active_worker_s": state.active_worker_s,
        }
        if proof_meta:
            payload["integration_head"] = proof_meta.get("integration_head")
            payload["integration_state_id"] = proof_meta.get("integration_state_id")
            payload["spec_digest"] = proof_meta.get("spec_digest")
            if proof_meta.get("effective_spec_digest"):
                payload["effective_spec_digest"] = proof_meta.get("effective_spec_digest")
            if proof_meta.get("proof_created_at"):
                payload["proof_created_at"] = proof_meta.get("proof_created_at")
            if proof_meta.get("proof_fingerprint"):
                payload["proof_fingerprint"] = proof_meta.get("proof_fingerprint")
            if proof_meta.get("invalidated_at"):
                payload["invalidated_at"] = proof_meta.get("invalidated_at")
        lease = clock.lease
        if lease is None or lease.lost.is_set():
            raise ConflictError("run_lease_lost")
        # Keep takeover serialized with the atomic file replacement, and read
        # every fence from one ledger snapshot.
        with lease.transaction() as conn:
            try:
                active = lease.ledger._read_run_lease(conn, plan.run_id, _now())
            except ValueError as exc:
                raise ConflictError("run_lease_lost") from exc
            if (lease.lost.is_set() or not active or active["expired"] or active["owner_id"] != lease.owner
                    or active["holder_kind"] != "dag_runtime"):
                raise ConflictError("run_lease_lost")
            payload.update(conn.execute(
                """SELECT intent_revision, integration_verify_gen,
                   (SELECT COALESCE(MAX(seq), 0) FROM context_changes WHERE run_id=runs.run_id) AS ledger_context_seq
                   FROM runs WHERE run_id=?""", (plan.run_id,),
            ).fetchone())
            mapped = set(task_map.values())
            payload["task_revisions"] = {
                tid: revision for tid, revision in conn.execute(
                    "SELECT task_id, revision FROM tasks WHERE run_id=?", (plan.run_id,),
                ) if tid in mapped
            }
            write_text_atomic(checkpoint, json.dumps(payload, ensure_ascii=False, indent=2))

    def _interrupt(
        self,
        state: DagRunState,
        plan: PartitionPlan,
        task_map: Mapping[str, str],
        paths: OhBrosPaths,
        clock: _RuntimeClock,
        interrupt: OneWayDoorInterrupt,
        *,
        proof_meta: Mapping[str, Any] | None = None,
    ) -> DagRunState:
        state.status = "interrupted_one_way_door"
        state.next_step = None
        state.interrupt = interrupt
        state.batch_verified = False
        state.applied_to_main = False
        self._stamp_and_save(state, plan, task_map, paths, clock, proof_meta=proof_meta)
        return state


__all__ = [
    "AutonomousDagRuntime",
    "DagRunState",
    "ONE_WAY_DOOR_TRIGGERS",
    "OneWayDoorInterrupt",
    "detect_one_way_door",
    "load_runtime_checkpoint_readonly",
]
