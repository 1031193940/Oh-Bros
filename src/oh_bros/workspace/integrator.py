"""Topological integration worktree merger, conflict task generator, and safe apply/rollback."""

from __future__ import annotations

import ast
import glob
import hashlib
import importlib.metadata
import json
import math
import os
import re
import shlex
import shutil
import sqlite3
import stat
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from copy import copy
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from threading import TIMEOUT_MAX, Event, Thread
from typing import Any, Literal

from oh_bros import ports
from oh_bros.check_rules import (
    classify_check_kind, collect_target_author_families, evaluate_reviewer_independence, normalize_family,
    reviewer_family_union, validate_reviewer_families,
)
from oh_bros.ports import share_legacy_bindings
from oh_bros.workspace import snapshot_evidence
from oh_bros.workspace.snapshot_evidence import (
    _DIFF_OPTIONS as _DIFF_OPTIONS, _HYDRATION_DIRS, _checked_worktree, _clean_git_status_rel,
    _clean_relative_path, _git, _git_revision, _has_dot_git_segment,
    _hydration_manifest_allowed_reparse_identities, _hydration_manifest_allowed_reparse_targets,
    _integrated_changed_files, _integration_dir_reparse_error, _integration_state_id,
    _is_approved_reparse_link, _is_dot_git_segment as _is_dot_git_segment, _is_safe_repo_rel,
    _non_git_snapshot_symlinks, _parse_reparse_identity, _readlink_or_marker, _sha256, _worker_artifacts,
    _write_git_diff, export_task_patch_git,
)
from oh_bros.contracts import (
    AccessMode,
    AcceptanceCriterion,
    CheckMode,
    FrozenCheckSpec,
    LogicalCheck,
    PathGateSpec,
    RiskLevel,
    TaskBrief,
    TaskRole,
    TaskState,
    VERIFICATION_VERSION as VERIFICATION_VERSION,
    VerificationBinding,
    VerificationCheckResult,
    load_perf_rollout_config,
    utc_now_iso,
)
from oh_bros.paths import OhBrosPaths, resolve_paths, resolve_worktree_root
from oh_bros.quality.baseline import (
    BASELINE_LOCKFILES,
    TIMEOUT_CASE,
    TIMEOUT_EXIT_CODE,
    _set_env_ci,
    baseline_cache_key,
    baseline_identity,
    compute_frozen_dir_digest,
    effective_allowlist_env,
    is_pytest_command,
    tree_fingerprint,
)
from oh_bros.quality.binding import (
    build_integration_verification_binding,
    full_digest as _full_digest,
    hydration_extra_env as _manifest_extra_env,
)
from oh_bros.quality.blind_review import compute_contract_sha256, compute_spec_digest
from oh_bros.quality.check_plan import build_logical_checks
from oh_bros.quality.review_pack_meta import has_delta_pack
from oh_bros.quality.verifier import (
    AffectedTestsPlan,
    VerificationSummary,
    freeze_test_paths,
    merge_effective_checks,
    resolve_check_mode,
    resolve_freeze_dir,
    select_affected_tests,
    verify_with_frozen_overlay,
)
from oh_bros.routing.ratchet import evaluate_release_gate_policy
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import (
    _ACTIVE_JOB, ConflictError, Ledger, compute_task_logged_state_digest,
    renew_integration_job_loop as _renew, touch_integration_wake_marker as _wake,
)
from oh_bros.workspace.hydrate import build_isolated_env, hydrate_workspace
from oh_bros.workspace.isolation import (
    _matches_scope,
    _norm_link_target,
    _strip_extended_fs_prefix,
    detect_git_repo,
    is_reparse_or_symlink,
    is_secret_filename,
    snapshot_directory_hashes,
)
from oh_bros.workspace.project_contract import (
    ProjectContract,
    compute_review_policy_digest,
    load_project_contract,
)
from oh_bros.workspace.scope_lock import path_matches_any, path_matches_pattern


_TASK_PHASES = (
    "decide", "verify", "agent_wrapup", "agent_exec", "native_exec", "hydrate", "worktree", "queue_wait", "mcp_prepare",
)


def _latest_predecessor_spans(
    ledger: Ledger, run_id: str, phases: Sequence[str], *, before_s: float, per_task: bool = True,
) -> list[str]:
    latest: dict[str, tuple[float, float, int, str]] = {}
    try:
        for row in ledger.list_spans(run_id):
            end = row["end_s"]
            if row["phase"] not in phases or end is None or end > before_s:
                continue
            key = row["task_id"] if per_task else run_id
            if key:
                # On a coarse host clock, prefer the later start, then the downstream phase.
                candidate = (end, row["start_s"], -phases.index(row["phase"]), row["span_id"])
                if key not in latest or candidate > latest[key]:
                    latest[key] = candidate
    except Exception:
        return []
    return [candidate[-1] for candidate in latest.values()]


def _integration_predecessors(ledger: Ledger, run_id: str, started: float) -> list[str]:
    waits = _latest_predecessor_spans(ledger, run_id, _TASK_PHASES, before_s=started)
    waits.extend(_latest_predecessor_spans(ledger, run_id, ("integrate",), before_s=started, per_task=False))
    return waits


def _begin_run_span(
    ledger: Ledger, run_id: str, phase: str, started_s: float | None = None, *, waits_on: Sequence[str] = (),
) -> str | None:
    record = getattr(ledger, "record_span", None)
    if not callable(record):
        return None
    try:
        return str(record(run_id, phase, time.monotonic() if started_s is None else started_s, waits_on=waits_on))
    except Exception:
        return None


def _finish_run_span(ledger: Ledger, span_id: str | None, *, outcome: str = "ok") -> None:
    if not span_id:
        return
    finish = getattr(ledger, "finish_span", None)
    if not callable(finish):
        return
    try:
        finish(span_id, time.monotonic(), outcome=outcome)
    except Exception:
        pass


@contextmanager
def _run_phase_span(
    ledger: Ledger, run_id: str, phase: str, started_s: float | None = None, *, waits_on: Sequence[str] = (),
) -> Iterator[dict[str, str]]:
    span_id = _begin_run_span(ledger, run_id, phase, started_s, waits_on=waits_on)
    ctx = {"outcome": "ok"}
    try:
        yield ctx
    except Exception:
        ctx["outcome"] = "crash"
        raise
    finally:
        _finish_run_span(ledger, span_id, outcome=ctx["outcome"])

if sys.platform == "win32":
    _CREATE_NO_WINDOW = subprocess.CREATE_NO_WINDOW
else:
    _CREATE_NO_WINDOW = 0


@dataclass
class IntegrationOutcome:
    merged_tasks: list[str] = field(default_factory=list)
    pending_deps_tasks: list[str] = field(default_factory=list)
    conflicts: list[dict[str, Any]] = field(default_factory=list)
    integration_branch: str | None = None
    integration_worktree: str | None = None
    verification_passed: bool = True
    verification_detail: str = ""
    verification_deferred: bool = False
    verification_runs_count: int = 0
    verification_level: str = "full"
    batch_mode: bool = False
    infrastructure_timeout: bool = False


def _lock_root(run: dict[str, Any]) -> Path:
    """Canonical lock key for a run's target workspace.

    Git runs lock on the repository TOPLEVEL, so a run targeting the repo root and another targeting a repo
    subdirectory serialize on the exact same apply/rollback/integration lock (they share one HEAD and index).
    """
    project = Path(run["project_root"])
    if run.get("base_commit"):
        is_git, toplevel, _ = detect_git_repo(project)
        if is_git and toplevel is not None:
            return toplevel
    return project


_wait_deadline: ContextVar[float | None] = ContextVar("integration_wait_deadline", default=None)


class _RunLockHandle:
    """Releasable cross-process workspace lock that can be dropped while checks run.

    The underlying SQLite connection is the OS lock: `release()` commits and closes it (unblocking a
    concurrent integrator), and `reacquire()` opens the exact same lock DB again with
    `BEGIN IMMEDIATE`.  Holding the path (not just the connection) is what makes reacquisition safe.
    """

    def __init__(self, lock_path: Path) -> None:
        self._path = lock_path
        self._conn: sqlite3.Connection | None = None

    def acquire(self) -> None:
        if self._conn is not None:
            return
        deadline = _wait_deadline.get()
        remaining = 300.0 if deadline is None else deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("integration wait expired")
        conn = sqlite3.connect(self._path, timeout=min(remaining, 300.0))
        try:
            conn.execute("BEGIN IMMEDIATE")
        except BaseException:
            conn.close()
            raise
        self._conn = conn

    def release(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            conn.commit()
            conn.close()

    def reacquire(self) -> None:
        self.acquire()


@contextmanager
def _locked_run_handle(
    run_id: str, ledger: Ledger, paths: OhBrosPaths
) -> Iterator[tuple[dict[str, Any], _RunLockHandle]]:
    """Like `_locked_run`, but also yields the release/reacquire handle for lock-free verification."""
    run = ledger.get_run(run_id)
    if run is None:
        raise KeyError(f"Run '{run_id}' not found.")
    if Path(run_id).name != run_id or run_id in ("", ".", ".."):
        raise ValueError(f"Invalid run directory name: {run_id!r}")
    project = os.path.normcase(str(_lock_root(run).resolve()))
    lock_name = hashlib.sha256(os.fsencode(project)).hexdigest()
    lock_dir = paths.data_dir / "workspace_locks"
    lock_dir.mkdir(parents=True, exist_ok=True)
    handle = _RunLockHandle(lock_dir / f"{lock_name}.sqlite")
    handle.acquire()
    try:
        deadline = _wait_deadline.get()
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError("integration wait expired")
        yield ledger.get_run(run_id) or run, handle
    finally:
        handle.release()


@contextmanager
def _locked_run(run_id: str, ledger: Ledger, paths: OhBrosPaths) -> Iterator[dict[str, Any]]:
    """Serialize workspace mutations across CLI/MCP processes without locking ledger readers."""
    with _locked_run_handle(run_id, ledger, paths) as (run, _handle):
        yield run


def _branch_ref(worktree: Path) -> str:
    return os.fsdecode(_git(worktree, "rev-parse", "--symbolic-full-name", "HEAD").removesuffix(b"\n"))


def _ensure_git_integration_env(
    run: dict[str, Any],
    *,
    ledger: Ledger,
    paths: OhBrosPaths,
    recovered_tasks: list[str] | None = None,
) -> tuple[str, Path]:
    run_id = run["run_id"]
    project = Path(run["project_root"])
    # Full run and repository identities distinguish runs sharing a human-readable prefix.
    token = hashlib.sha256(os.fsencode(str(project.resolve())) + b"\0" + run_id.encode()).hexdigest()[:16]
    branch = run.get("integration_branch") or f"oh-bros/{token}/integration"
    worktree = (Path(run["integration_worktree"]) if run.get("integration_worktree") else
                resolve_worktree_root(project, paths=paths) / f"{token}-int")
    if not (worktree / ".git").exists():
        worktree.parent.mkdir(parents=True, exist_ok=True)
        existing = _git(project, "branch", "--list", branch)
        if existing:
            _git(project, "worktree", "add", str(worktree), branch)
        else:
            _git(project, "worktree", "add", "-b", branch, str(worktree), run["base_commit"])
    _checked_worktree(worktree, project)
    if _branch_ref(worktree) != f"refs/heads/{branch}":
        raise ValueError(f"Integration worktree is not on {branch}: {worktree}")
    _git(worktree, "merge-base", "--is-ancestor", run["base_commit"], "HEAD")
    merged_commits = [
        str(row["commit_sha"])
        for row in ledger.list_integrations(run_id)
        if row.get("status") == "merged" and row.get("commit_sha")
    ]
    for commit_sha in merged_commits:
        # A reset/rollback of the integration branch must never silently drop merged task commits:
        # the proof would then vouch for a tree that is missing accepted work.
        try:
            _git(worktree, "merge-base", "--is-ancestor", commit_sha, "HEAD")
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            raise ValueError(
                f"Integration worktree HEAD lost merged commit {commit_sha[:12]} ({worktree}); "
                "refusing to verify or hydrate a rolled-back integration tree."
            ) from exc
    # Ancestry alone tolerates arbitrary extra commits on top of the recorded integration head.  A
    # zero-new-task verification must only ever vouch for the exact tree the ledger recorded.
    expected_head = merged_commits[-1] if merged_commits else str(run["base_commit"])
    actual_head = _git_revision(worktree)
    expected_head, recovered_task_id = _reconcile_pending_git_merge(
        run_id=run_id,
        run_dir=paths.runs_dir / run_id,
        worktree=worktree,
        expected_head=expected_head,
        actual_head=actual_head,
        ledger=ledger,
    )
    if recovered_task_id is not None and recovered_tasks is not None:
        recovered_tasks.append(recovered_task_id)
    if actual_head != expected_head:
        raise ValueError(
            f"Integration worktree HEAD {actual_head[:12]} is not the last recorded integration "
            f"commit {expected_head[:12]} ({worktree}); unlogged commits must be removed first."
        )
    if not run.get("integration_worktree") or not run.get("integration_branch"):
        ledger.set_run_integration_info(run_id, branch=branch, worktree=str(worktree))
    return branch, worktree


_PENDING_GIT_MERGE_JOURNAL = "pending_git_merge.json"
_HEX_DIGITS = frozenset("0123456789abcdefABCDEF")
_GIT_CQUOTE_ESCAPES: dict[str, int] = {
    "a": 0x07,
    "b": 0x08,
    "f": 0x0C,
    "n": 0x0A,
    "r": 0x0D,
    "t": 0x09,
    "v": 0x0B,
    "\\": ord("\\"),
    '"': ord('"'),
}


def _is_valid_git_hex_sha(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) in (40, 64)
        and all(ch in _HEX_DIGITS for ch in value)
    )


def _unquote_git_path(raw: str) -> str:
    """Decode a Git C-quoted path (e.g. `rename from "..."`) to a POSIX repository path."""
    text = raw.rstrip("\r\n")
    if len(text) >= 2 and text.startswith('"') and text.endswith('"'):
        inner = text[1:-1]
        buf = bytearray()
        i = 0
        n = len(inner)
        while i < n:
            ch = inner[i]
            if ch == "\\" and i + 1 < n:
                nxt = inner[i + 1]
                if nxt in _GIT_CQUOTE_ESCAPES:
                    buf.append(_GIT_CQUOTE_ESCAPES[nxt])
                    i += 2
                    continue
                if i + 3 < n and all(c in "01234567" for c in inner[i + 1 : i + 4]):
                    buf.append(int(inner[i + 1 : i + 4], 8) & 0xFF)
                    i += 4
                    continue
            buf.extend(ch.encode("utf-8", "surrogateescape"))
            i += 1
        text = os.fsdecode(bytes(buf))
    return text


def _extract_patch_paths(worktree: Path, patch: Path) -> list[str]:
    """Extract every repository-relative path touched by a Git patch (including rename sources)."""
    paths: set[str] = set()
    numstat = _git(worktree, "apply", "--numstat", "-z", str(patch))
    for entry in numstat.split(b"\0"):
        if not entry:
            continue
        parts = entry.split(b"\t", 2)
        if len(parts) == 3 and parts[2]:
            rel = os.fsdecode(parts[2])
            if rel:
                paths.add(rel)
    # `git apply --numstat -z` emits only the destination path for renames; capture source/dest
    # paths from extended diff headers (`rename from`/`rename to`/`copy from`/`copy to`) as well.
    try:
        raw_bytes = patch.read_bytes()
    except OSError:
        raw_bytes = b""
    in_header = False
    for raw_line in raw_bytes.splitlines():
        if raw_line.startswith(b"diff --git "):
            in_header = True
            continue
        if not in_header:
            continue
        if raw_line.startswith((b"@@ ", b"GIT binary patch")):
            in_header = False
            continue
        for prefix in (b"rename from ", b"rename to ", b"copy from ", b"copy to "):
            if raw_line.startswith(prefix):
                rel = _unquote_git_path(os.fsdecode(raw_line[len(prefix) :]))
                if rel:
                    paths.add(rel)
                break
    return sorted(paths)


def _parse_porcelain_z_records(raw_status: bytes) -> list[tuple[str, str, str]] | None:
    """Parse `(x, y, rel)` tuples from `git status --porcelain=v1 --no-renames -z`.

    Preserves exact spaces, literal quotes, and literal backslashes in raw `-z` paths (Git always
    emits `/` as its path separator on every OS). Returns `None` if any record is malformed or
    unexpectedly contains a two-path rename/copy entry.
    """
    records: list[tuple[str, str, str]] = []
    for entry in raw_status.split(b"\0"):
        if not entry:
            continue
        if len(entry) < 4 or entry[2:3] != b" ":
            return None
        if entry[0:1] in (b"R", b"C") or entry[1:2] in (b"R", b"C"):
            return None
        x = chr(entry[0])
        y = chr(entry[1])
        rel = os.fsdecode(entry[3:])
        if not rel:
            return None
        records.append((x, y, rel))
    return records


def _parse_porcelain_z_paths(raw_status: bytes) -> set[str] | None:
    """Parse paths from `git status --porcelain=v1 --untracked-files=no --no-renames -z`.

    Returns `None` if any record is malformed or unexpectedly contains a two-path rename/copy entry.
    """
    records = _parse_porcelain_z_records(raw_status)
    if records is None:
        return None
    return {rel for _x, _y, rel in records}


def _paths_collide(a: str, b: str) -> bool:
    """True when repo-relative paths `a` and `b` are equal or ancestor/descendant."""
    if sys.platform == "win32":
        a_cmp = a.replace("\\", "/").rstrip("/").casefold()
        b_cmp = b.replace("\\", "/").rstrip("/").casefold()
    else:
        a_cmp = a.rstrip("/")
        b_cmp = b.rstrip("/")
    if not a_cmp or not b_cmp:
        return False
    return (
        a_cmp == b_cmp
        or a_cmp.startswith(f"{b_cmp}/")
        or b_cmp.startswith(f"{a_cmp}/")
    )


def _chunked(items: list[str], size: int = 50) -> Iterator[list[str]]:
    for idx in range(0, len(items), size):
        yield items[idx : idx + size]


_VALID_GIT_MODES = frozenset({"100644", "100755", "120000", "160000"})
_GIT_MODE_OBJ_TYPE: dict[str, str] = {
    "100644": "blob",
    "100755": "blob",
    "120000": "blob",
    "160000": "commit",
}


@dataclass(frozen=True)
class _GitEntry:
    """Git tree/index entry recording BOTH file mode/type and object SHA (never wildcard mode)."""

    mode: str
    blob: str


def _entries_equal(actual: _GitEntry | None, expected: _GitEntry | None) -> bool:
    if actual is None or expected is None:
        return actual is expected
    if actual.blob != expected.blob:
        return False
    if actual.mode not in _VALID_GIT_MODES or expected.mode not in _VALID_GIT_MODES:
        return False
    return actual.mode == expected.mode


def _worktree_entry_matches(wt_entry: _GitEntry | None, expected: _GitEntry) -> bool:
    if wt_entry is None or wt_entry.blob != expected.blob:
        return False
    if expected.mode not in _VALID_GIT_MODES or wt_entry.mode not in _VALID_GIT_MODES:
        return False
    if expected.mode == "120000" or wt_entry.mode == "120000":
        return wt_entry.mode == expected.mode
    if expected.mode == "160000" or wt_entry.mode == "160000":
        return False
    if sys.platform == "win32":
        return wt_entry.mode in ("100644", "100755") and expected.mode in ("100644", "100755")
    return wt_entry.mode == expected.mode


def _serialize_entry(entry: _GitEntry | None) -> dict[str, str] | None:
    if entry is None:
        return None
    return {"mode": entry.mode, "blob": entry.blob}


def _serialize_entry_map(entries: Mapping[str, _GitEntry | None]) -> dict[str, dict[str, str] | None]:
    return {path: _serialize_entry(entry) for path, entry in entries.items()}


def _serialize_unmerged_entries(
    unmerged: Mapping[str, Mapping[str, _GitEntry]],
) -> dict[str, dict[str, dict[str, str]]]:
    out: dict[str, dict[str, dict[str, str]]] = {}
    for path, stages in unmerged.items():
        out[path] = {
            stage: {"mode": entry.mode, "blob": entry.blob}
            for stage, entry in stages.items()
        }
    return out


def _tree_entries_for_paths(
    worktree: Path, commit_ref: str, paths: list[str]
) -> dict[str, _GitEntry | None]:
    result: dict[str, _GitEntry | None] = {p: None for p in paths}
    if not paths:
        return result
    for chunk in _chunked(paths):
        raw = _git(worktree, "--literal-pathspecs", "ls-tree", "-r", "-z", commit_ref, "--", *chunk)
        for entry in raw.split(b"\0"):
            if not entry or b"\t" not in entry:
                continue
            meta_b, rel_b = entry.split(b"\t", 1)
            parts = meta_b.decode("ascii", errors="replace").split()
            if len(parts) < 3:
                continue
            mode, obj_type, sha = parts[0], parts[1], parts[2].lower()
            if mode not in _VALID_GIT_MODES or _GIT_MODE_OBJ_TYPE.get(mode) != obj_type:
                continue
            rel = os.fsdecode(rel_b)
            if rel in result and _is_valid_git_hex_sha(sha):
                result[rel] = _GitEntry(mode=mode, blob=sha)
    return result


def _tree_blobs_for_paths(
    worktree: Path, commit_ref: str, paths: list[str]
) -> dict[str, str | None]:
    entries = _tree_entries_for_paths(worktree, commit_ref, paths)
    return {p: (e.blob if e is not None else None) for p, e in entries.items()}


def _index_entries_for_paths(
    worktree: Path,
    paths: list[str],
    *,
    index: Path | None = None,
) -> tuple[dict[str, _GitEntry], dict[str, dict[str, _GitEntry]]]:
    """Return `(stage0_entries, unmerged_stages)` with full `(mode, blob)` from the Git index."""
    stage0: dict[str, _GitEntry] = {}
    unmerged: dict[str, dict[str, _GitEntry]] = {}
    if not paths:
        return stage0, unmerged
    wanted = set(paths)
    for chunk in _chunked(paths):
        raw = _git(
            worktree,
            "--literal-pathspecs",
            "ls-files",
            "-s",
            "-z",
            "--",
            *chunk,
            index=index,
        )
        for entry in raw.split(b"\0"):
            if not entry or b"\t" not in entry:
                continue
            meta_b, rel_b = entry.split(b"\t", 1)
            parts = meta_b.decode("ascii", errors="replace").split()
            if len(parts) < 3:
                continue
            mode = parts[0]
            sha = parts[1].lower()
            stage = parts[2]
            rel = os.fsdecode(rel_b)
            if rel not in wanted or mode not in _VALID_GIT_MODES or not _is_valid_git_hex_sha(sha):
                continue
            parsed = _GitEntry(mode=mode, blob=sha)
            if stage == "0":
                stage0[rel] = parsed
            elif stage in ("1", "2", "3"):
                unmerged.setdefault(rel, {})[stage] = parsed
    return stage0, unmerged


def _has_reparse_parent(root: Path, rel: str) -> bool:
    cur = root
    for part in rel.split("/")[:-1]:
        cur = cur / part
        try:
            if is_reparse_or_symlink(cur):
                return True
        except OSError:
            return True
    return False


def _worktree_entry(worktree: Path, rel: str) -> tuple[bool, _GitEntry | None, str | None]:
    """Return `(exists, git_entry_or_none, raw_sha256_or_none)` for `rel` without following links."""
    if not _is_safe_repo_rel(rel) or _has_reparse_parent(worktree, rel):
        return True, None, None
    full = worktree.joinpath(*rel.split("/"))
    try:
        st = os.lstat(full)
    except (FileNotFoundError, NotADirectoryError):
        return False, None, None
    except OSError:
        return True, None, None
    if stat.S_ISLNK(st.st_mode):
        try:
            target_bytes = os.fsencode(os.readlink(full))
            sha = _git(worktree, "hash-object", "--stdin", stdin=target_bytes).decode("ascii").strip().lower()
            raw_sha256 = hashlib.sha256(target_bytes).hexdigest()
        except (OSError, RuntimeError, subprocess.TimeoutExpired):
            return True, None, None
        if not _is_valid_git_hex_sha(sha):
            return True, None, None
        return True, _GitEntry(mode="120000", blob=sha), raw_sha256
    if is_reparse_or_symlink(full) or stat.S_ISDIR(st.st_mode) or not stat.S_ISREG(st.st_mode):
        return True, None, None
    try:
        sha = _git(worktree, "hash-object", "--", rel).decode("ascii").strip().lower()
        file_sha256 = _sha256(full)
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return True, None, None
    if not _is_valid_git_hex_sha(sha) or file_sha256 is None:
        return True, None, None
    if sys.platform == "win32":
        mode = "100644"
    else:
        mode = "100755" if bool(st.st_mode & 0o111) else "100644"
    return True, _GitEntry(mode=mode, blob=sha), file_sha256


@dataclass(frozen=True)
class _PatchAttribution:
    patch_paths: list[str]
    preimage_blobs: dict[str, str | None]
    expected_blobs: dict[str, str | None] | None
    expected_tree_sha: str | None
    partial_expected_blobs: dict[str, str | None] = field(default_factory=dict)
    expected_unmerged: dict[str, dict[str, str]] = field(default_factory=dict)
    valid: bool = True
    preimage_entries: dict[str, _GitEntry | None] = field(default_factory=dict)
    expected_entries: dict[str, _GitEntry | None] | None = field(default_factory=dict)
    partial_expected_entries: dict[str, _GitEntry | None] = field(default_factory=dict)
    expected_unmerged_entries: dict[str, dict[str, _GitEntry]] = field(default_factory=dict)
    expected_conflict_wt: dict[str, dict[str, Any]] = field(default_factory=dict)
    expected_conflict_wt_sha256: dict[str, str | None] = field(default_factory=dict)


def _simulate_expected_conflict_worktree_state(
    worktree: Path,
    base_head: str,
    patch: Path,
    patch_paths: list[str],
    preimage_entries: Mapping[str, _GitEntry | None],
    expected_unmerged_entries: Mapping[str, Mapping[str, _GitEntry]],
) -> dict[str, dict[str, Any]]:
    """Compute exact deterministic conflict working-tree `(exists, mode, sha256)` without touching `worktree`."""
    if not expected_unmerged_entries:
        return {}
    expected_wt: dict[str, dict[str, Any]] = {}
    try:
        git_dir = os.fsdecode(
            _git(worktree, "rev-parse", "--path-format=absolute", "--git-dir").removesuffix(b"\n")
        )
        if not git_dir:
            return {}
        with TemporaryDirectory() as scratch:
            scratch_path = Path(scratch).resolve()
            sim_wt = scratch_path / "sim_wt"
            sim_wt.mkdir()
            sim_index = scratch_path / "sim_index"
            _git(
                sim_wt,
                "--git-dir",
                git_dir,
                "--work-tree",
                str(sim_wt),
                "read-tree",
                base_head,
                index=sim_index,
            )
            checkout_paths = [p for p in patch_paths if preimage_entries.get(p) is not None]
            if ".gitattributes" not in checkout_paths:
                attrs = _tree_entries_for_paths(worktree, base_head, [".gitattributes"])
                if attrs.get(".gitattributes") is not None:
                    checkout_paths.append(".gitattributes")
            for chunk in _chunked(checkout_paths):
                _git(
                    sim_wt,
                    "--git-dir",
                    git_dir,
                    "--work-tree",
                    str(sim_wt),
                    "--literal-pathspecs",
                    "checkout-index",
                    "-f",
                    "--",
                    *chunk,
                    index=sim_index,
                )
            _git(
                sim_wt,
                "--git-dir",
                git_dir,
                "--work-tree",
                str(sim_wt),
                "update-index",
                "-q",
                "--ignore-missing",
                "--refresh",
                index=sim_index,
            )
            try:
                _git(
                    sim_wt,
                    "--git-dir",
                    git_dir,
                    "--work-tree",
                    str(sim_wt),
                    "apply",
                    "--3way",
                    "--index",
                    "--whitespace=nowarn",
                    str(patch),
                    index=sim_index,
                )
            except (RuntimeError, subprocess.TimeoutExpired):
                pass
            _sim_stage0, sim_unmerged = _index_entries_for_paths(
                worktree, sorted(expected_unmerged_entries), index=sim_index
            )
            for rel, exp_stages in expected_unmerged_entries.items():
                if sim_unmerged.get(rel) != dict(exp_stages):
                    continue
                if not _is_safe_repo_rel(rel) or _has_reparse_parent(sim_wt, rel):
                    continue
                sim_full = sim_wt.joinpath(*rel.split("/"))
                try:
                    st = os.lstat(sim_full)
                except (FileNotFoundError, NotADirectoryError):
                    expected_wt[rel] = {"exists": False, "mode": None, "sha256": None}
                    continue
                except OSError:
                    continue
                if stat.S_ISLNK(st.st_mode):
                    try:
                        digest = hashlib.sha256(
                            os.fsencode(os.readlink(sim_full))
                        ).hexdigest()
                    except OSError:
                        continue
                    expected_wt[rel] = {"exists": True, "mode": "120000", "sha256": digest}
                elif not is_reparse_or_symlink(sim_full) and stat.S_ISREG(st.st_mode):
                    file_digest = _sha256(sim_full)
                    if file_digest is not None:
                        if sys.platform == "win32":
                            mode = "100644"
                        else:
                            mode = "100755" if bool(st.st_mode & 0o111) else "100644"
                        expected_wt[rel] = {"exists": True, "mode": mode, "sha256": file_digest}
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return {}
    return expected_wt


def _compute_patch_attribution(
    worktree: Path,
    base_head: str,
    patch: Path,
    patch_paths: list[str],
) -> _PatchAttribution:
    """Precompute exact preimage/postimage `(mode, blob)` entries using an isolated temp index."""
    if not patch_paths:
        return _PatchAttribution(
            patch_paths=[],
            preimage_blobs={},
            expected_blobs={},
            expected_tree_sha=None,
            partial_expected_blobs={},
            expected_unmerged={},
            valid=True,
            preimage_entries={},
            expected_entries={},
            partial_expected_entries={},
            expected_unmerged_entries={},
            expected_conflict_wt={},
            expected_conflict_wt_sha256={},
        )
    try:
        preimage_entries = _tree_entries_for_paths(worktree, base_head, patch_paths)
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return _PatchAttribution(
            patch_paths=list(patch_paths),
            preimage_blobs={},
            expected_blobs=None,
            expected_tree_sha=None,
            valid=False,
            preimage_entries={},
            expected_entries=None,
        )
    preimage_blobs = {p: (e.blob if e is not None else None) for p, e in preimage_entries.items()}
    expected_entries: dict[str, _GitEntry | None] = {}
    expected_blobs: dict[str, str | None] = {}
    expected_tree_sha: str | None = None
    partial_expected_entries: dict[str, _GitEntry | None] = {}
    partial_expected_blobs: dict[str, str | None] = {}
    expected_unmerged_entries: dict[str, dict[str, _GitEntry]] = {}
    expected_unmerged: dict[str, dict[str, str]] = {}
    expected_conflict_wt: dict[str, dict[str, Any]] = {}
    expected_conflict_wt_sha256: dict[str, str | None] = {}
    with TemporaryDirectory() as scratch:
        temp_index = Path(scratch).resolve() / "index"
        try:
            _git(worktree, "read-tree", base_head, index=temp_index)
        except (OSError, RuntimeError, subprocess.TimeoutExpired):
            return _PatchAttribution(
                patch_paths=list(patch_paths),
                preimage_blobs=preimage_blobs,
                expected_blobs=None,
                expected_tree_sha=None,
                valid=False,
                preimage_entries=preimage_entries,
                expected_entries=None,
            )
        try:
            _git(worktree, "apply", "--3way", "--cached", "--whitespace=nowarn", str(patch), index=temp_index)
            cached_ok = True
        except (RuntimeError, subprocess.TimeoutExpired):
            cached_ok = False
        try:
            stage0, unmerged = _index_entries_for_paths(worktree, patch_paths, index=temp_index)
        except (OSError, RuntimeError, subprocess.TimeoutExpired):
            # Never fall back to `{}` on temp index read failure (that would synthesize expected
            # deletions `None` for every path); mark attribution invalid and fail closed.
            return _PatchAttribution(
                patch_paths=list(patch_paths),
                preimage_blobs=preimage_blobs,
                expected_blobs=None,
                expected_tree_sha=None,
                valid=False,
                preimage_entries=preimage_entries,
                expected_entries=None,
            )
        if cached_ok:
            try:
                raw_tree = _git(worktree, "write-tree", index=temp_index).decode("ascii").strip().lower()
            except (OSError, RuntimeError, subprocess.TimeoutExpired):
                return _PatchAttribution(
                    patch_paths=list(patch_paths),
                    preimage_blobs=preimage_blobs,
                    expected_blobs=None,
                    expected_tree_sha=None,
                    valid=False,
                    preimage_entries=preimage_entries,
                    expected_entries=None,
                )
            if not _is_valid_git_hex_sha(raw_tree):
                return _PatchAttribution(
                    patch_paths=list(patch_paths),
                    preimage_blobs=preimage_blobs,
                    expected_blobs=None,
                    expected_tree_sha=None,
                    valid=False,
                    preimage_entries=preimage_entries,
                    expected_entries=None,
                )
            expected_tree_sha = raw_tree
            expected_entries = {p: stage0.get(p) for p in patch_paths}
            expected_blobs = {p: (e.blob if e is not None else None) for p, e in expected_entries.items()}
            partial_expected_entries = dict(expected_entries)
            partial_expected_blobs = dict(expected_blobs)
        else:
            expected_unmerged_entries = {
                p: stages for p, stages in unmerged.items() if p in preimage_entries
            }
            expected_unmerged = {
                p: {st: e.blob for st, e in stages.items()}
                for p, stages in expected_unmerged_entries.items()
            }
            for p in patch_paths:
                if p in expected_unmerged_entries:
                    continue
                post_entry = stage0.get(p)
                if not _entries_equal(post_entry, preimage_entries.get(p)):
                    partial_expected_entries[p] = post_entry
                    partial_expected_blobs[p] = post_entry.blob if post_entry is not None else None
            expected_conflict_wt = _simulate_expected_conflict_worktree_state(
                worktree,
                base_head,
                patch,
                patch_paths,
                preimage_entries,
                expected_unmerged_entries,
            )
            expected_conflict_wt_sha256 = {
                rel: (entry["sha256"] if entry.get("exists") else None)
                for rel, entry in expected_conflict_wt.items()
            }
    return _PatchAttribution(
        patch_paths=list(patch_paths),
        preimage_blobs=preimage_blobs,
        expected_blobs=expected_blobs,
        expected_tree_sha=expected_tree_sha,
        partial_expected_blobs=partial_expected_blobs,
        expected_unmerged=expected_unmerged,
        valid=True,
        preimage_entries=preimage_entries,
        expected_entries=expected_entries,
        partial_expected_entries=partial_expected_entries,
        expected_unmerged_entries=expected_unmerged_entries,
        expected_conflict_wt=expected_conflict_wt,
        expected_conflict_wt_sha256=expected_conflict_wt_sha256,
    )


def _parse_entry_value(
    val: object, *, fallback_mode: str | None = None
) -> tuple[bool, _GitEntry | None]:
    if val is None:
        return True, None
    if isinstance(val, dict):
        raw_blob = val.get("blob")
        raw_mode = val.get("mode")
        if not isinstance(raw_blob, str) or not _is_valid_git_hex_sha(raw_blob):
            return False, None
        if raw_mode is None:
            if fallback_mode in ("100644", "100755"):
                return True, _GitEntry(mode=fallback_mode, blob=raw_blob.lower())
            return False, None
        if not isinstance(raw_mode, str) or raw_mode not in _VALID_GIT_MODES:
            return False, None
        return True, _GitEntry(mode=raw_mode, blob=raw_blob.lower())
    if isinstance(val, str):
        if ":" in val:
            mode_part, sha_part = val.split(":", 1)
            if mode_part in _VALID_GIT_MODES and _is_valid_git_hex_sha(sha_part):
                return True, _GitEntry(mode=mode_part, blob=sha_part.lower())
            return False, None
        if fallback_mode in ("100644", "100755") and _is_valid_git_hex_sha(val):
            return True, _GitEntry(mode=fallback_mode, blob=val.lower())
    return False, None


def _parse_entry_map(
    raw: object, *, fallback_entries: Mapping[str, _GitEntry | None] | None = None
) -> dict[str, _GitEntry | None] | None:
    if not isinstance(raw, dict):
        return None
    out: dict[str, _GitEntry | None] = {}
    for key, val in raw.items():
        if not isinstance(key, str) or not key or "\0" in key:
            return None
        fallback_mode: str | None = None
        if fallback_entries is not None:
            fb = fallback_entries.get(key)
            if fb is not None and fb.mode in ("100644", "100755"):
                fallback_mode = fb.mode
        ok, parsed = _parse_entry_value(val, fallback_mode=fallback_mode)
        if not ok:
            return None
        out[key] = parsed
    return out


def _parse_unmerged_entries_map(
    raw: object, *, allow_empty_only: bool = False
) -> dict[str, dict[str, _GitEntry]] | None:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        return None
    if allow_empty_only:
        return {} if not raw else None
    out: dict[str, dict[str, _GitEntry]] = {}
    for key, stages in raw.items():
        if not isinstance(key, str) or not key or "\0" in key or not isinstance(stages, dict) or not stages:
            return None
        parsed_stages: dict[str, _GitEntry] = {}
        for st_key, st_val in stages.items():
            if st_key not in ("1", "2", "3"):
                return None
            ok, parsed = _parse_entry_value(st_val)
            if not ok or parsed is None:
                return None
            parsed_stages[st_key] = parsed
        out[key] = parsed_stages
    return out


def _parse_conflict_wt_map(raw: object) -> dict[str, dict[str, Any]] | None:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        return None
    out: dict[str, dict[str, Any]] = {}
    for key, val in raw.items():
        if not isinstance(key, str) or not key or "\0" in key or not isinstance(val, dict):
            return None
        exists = val.get("exists")
        mode = val.get("mode")
        sha256 = val.get("sha256")
        if exists is False:
            if mode is not None or sha256 is not None:
                return None
            out[key] = {"exists": False, "mode": None, "sha256": None}
        elif exists is True:
            if (
                not isinstance(mode, str)
                or mode not in ("100644", "100755", "120000")
                or not isinstance(sha256, str)
                or len(sha256) != 64
                or not all(ch in _HEX_DIGITS for ch in sha256)
            ):
                return None
            out[key] = {"exists": True, "mode": mode, "sha256": sha256.lower()}
        else:
            return None
    return out


def _is_dirty_path_attributable(
    worktree: Path,
    *,
    x: str,
    y: str,
    rel: str,
    stage0: Mapping[str, _GitEntry],
    unmerged: Mapping[str, dict[str, _GitEntry]],
    preimage_entries: Mapping[str, _GitEntry | None],
    expected_entries: Mapping[str, _GitEntry | None],
    partial_expected_entries: Mapping[str, _GitEntry | None],
    expected_unmerged_entries: Mapping[str, dict[str, _GitEntry]],
    expected_conflict_wt: Mapping[str, Mapping[str, Any]] | None = None,
) -> bool:
    """Prove BOTH index `(mode, blob)` and working-tree bytes/mode for dirty path `rel` came from this patch."""
    actual_unmerged = unmerged.get(rel)
    actual_stage0 = stage0.get(rel)
    pre_entry = preimage_entries.get(rel)
    wt_exists, wt_entry, wt_sha256 = _worktree_entry(worktree, rel)

    if actual_unmerged or x == "U" or y == "U" or (x, y) in {("A", "A"), ("D", "D")}:
        if not actual_unmerged:
            return False
        exp_stages = expected_unmerged_entries.get(rel)
        if exp_stages is None or set(actual_unmerged.keys()) != set(exp_stages.keys()):
            return False
        if not all(_entries_equal(actual_unmerged[st], exp_stages[st]) for st in exp_stages):
            return False
        conflict_wt = expected_conflict_wt or {}
        if rel not in conflict_wt:
            return False
        exp_wt = conflict_wt[rel]
        exp_exists = exp_wt.get("exists")
        exp_mode = exp_wt.get("mode")
        exp_sha256 = exp_wt.get("sha256")
        if exp_exists is False:
            return not wt_exists
        if exp_exists is not True or not wt_exists or wt_entry is None or wt_sha256 is None:
            return False
        if (
            not isinstance(exp_mode, str)
            or exp_mode not in ("100644", "100755", "120000")
            or not isinstance(exp_sha256, str)
            or wt_sha256 != exp_sha256.lower()
        ):
            return False
        return wt_entry.mode == exp_mode

    if rel in expected_entries:
        has_expected = True
        exp_entry = expected_entries[rel]
    elif rel in partial_expected_entries:
        has_expected = True
        exp_entry = partial_expected_entries[rel]
    else:
        has_expected = False
        exp_entry = None

    if not has_expected:
        return False

    # Pure worktree-only modification (` M`, ` D`): `git apply --3way --index` only produces this if
    # killed between writing the working tree and writing the index; fail closed unless the exact
    # post-image `(mode, blob)` matches `expected_entries[rel]` (and differs from `preimage_entries[rel]`).
    if x == " " and y != " ":
        if not _entries_equal(actual_stage0, pre_entry) or _entries_equal(exp_entry, pre_entry):
            return False
        if exp_entry is None:
            return not wt_exists and y == "D"
        return wt_exists and _worktree_entry_matches(wt_entry, exp_entry)

    # Staged entry (`x != " "`): index MUST strictly match `exp_entry` (BOTH mode and blob), and
    # worktree MUST match `exp_entry` (or exact `pre_entry` if killed between index and worktree).
    if exp_entry is None:
        if actual_stage0 is not None:
            return False
        if not wt_exists:
            return True
        return pre_entry is not None and _worktree_entry_matches(wt_entry, pre_entry)

    if not _entries_equal(actual_stage0, exp_entry):
        return False
    if wt_exists and _worktree_entry_matches(wt_entry, exp_entry):
        return True
    if pre_entry is None:
        return not wt_exists
    return wt_exists and _worktree_entry_matches(wt_entry, pre_entry)


def _has_untracked_or_ignored_collision(
    worktree: Path,
    *,
    untracked_or_ignored: list[str],
    restore_paths: set[str],
    allow_added_expected: bool,
    preimage_entries: Mapping[str, _GitEntry | None],
    expected_entries: Mapping[str, _GitEntry | None],
    partial_expected_entries: Mapping[str, _GitEntry | None],
) -> bool:
    """True if any untracked (`??`) or ignored (`!!`) entry collides with a path reset would restore."""
    if not untracked_or_ignored or not restore_paths:
        return False
    for u in untracked_or_ignored:
        if not any(_paths_collide(u, r) for r in restore_paths):
            continue
        if allow_added_expected and not u.endswith("/"):
            exp_entry = (
                expected_entries.get(u) if u in expected_entries else partial_expected_entries.get(u)
            )
            if (
                (u in expected_entries or u in partial_expected_entries)
                and preimage_entries.get(u) is None
                and exp_entry is not None
            ):
                wt_exists, wt_entry, _wt_sha = _worktree_entry(worktree, u)
                if wt_exists and _worktree_entry_matches(wt_entry, exp_entry):
                    continue
        return True
    return False


def _remove_empty_parents_up_to(root: Path, leaf: Path) -> None:
    parent = leaf.parent
    while parent != root:
        try:
            if is_reparse_or_symlink(parent) or not parent.is_dir():
                break
            if any(parent.iterdir()):
                break
            parent.rmdir()
        except OSError:
            break
        parent = parent.parent


def _path_and_ancestors(rel: str) -> list[str]:
    parts = [p for p in rel.split("/") if p]
    return ["/".join(parts[:i]) for i in range(1, len(parts) + 1)]


def _capture_wt_snapshot(worktree: Path, rel: str) -> dict[str, Any] | None:
    """Capture exact current `(exists, dev, ino, mtime_ns, size, mode, sha256)` without following links."""
    if not _is_safe_repo_rel(rel) or _has_reparse_parent(worktree, rel):
        return None
    full = worktree.joinpath(*rel.split("/"))
    try:
        st = os.lstat(full)
    except (FileNotFoundError, NotADirectoryError):
        return {
            "exists": False,
            "dev": None,
            "ino": None,
            "mtime_ns": None,
            "size": None,
            "mode": None,
            "sha256": None,
        }
    except OSError:
        return None
    if stat.S_ISLNK(st.st_mode):
        try:
            digest = hashlib.sha256(os.fsencode(os.readlink(full))).hexdigest()
        except OSError:
            return None
        return {
            "exists": True,
            "dev": int(st.st_dev),
            "ino": int(st.st_ino),
            "mtime_ns": int(st.st_mtime_ns),
            "size": int(st.st_size),
            "mode": "120000",
            "sha256": digest,
        }
    if is_reparse_or_symlink(full) or stat.S_ISDIR(st.st_mode) or not stat.S_ISREG(st.st_mode):
        return None
    file_digest = _sha256(full)
    if file_digest is None:
        return None
    if sys.platform == "win32":
        mode = "100644"
    else:
        mode = "100755" if bool(st.st_mode & 0o111) else "100644"
    return {
        "exists": True,
        "dev": int(st.st_dev),
        "ino": int(st.st_ino),
        "mtime_ns": int(st.st_mtime_ns),
        "size": int(st.st_size),
        "mode": mode,
        "sha256": file_digest,
    }


def _restore_attributable_paths_safely(
    worktree: Path,
    base_head: str,
    paths: list[str],
    *,
    preimage_entries: Mapping[str, _GitEntry | None],
    expected_entries: Mapping[str, _GitEntry | None],
    partial_expected_entries: Mapping[str, _GitEntry | None],
    expected_unmerged_entries: Mapping[str, dict[str, _GitEntry]],
    expected_conflict_wt: Mapping[str, Mapping[str, Any]],
    allow_added_expected: bool,
    strict: bool,
) -> bool:
    """Selectively restore ONLY provably attributable paths, NEVER running whole-tree `reset --hard`.

    Re-verifies each path's index `(mode, blob)`, worktree bytes/mode, and untracked/ignored
    collisions immediately before restoring it, and re-verifies the exact pre-reset worktree
    snapshot after `git reset` and immediately before replacing/unlinking the file.
    """
    restored_all = True
    for rel in sorted(set(paths)):
        if not _is_safe_repo_rel(rel):
            if strict:
                raise ValueError(f"Unsafe integration path {rel!r}; refusing reset.")
            restored_all = False
            continue
        pathspecs = _path_and_ancestors(rel)
        raw_path_status = _git(
            worktree,
            "--literal-pathspecs",
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            "--ignored=matching",
            "--no-renames",
            "-z",
            "--",
            *pathspecs,
        )
        path_records = _parse_porcelain_z_records(raw_path_status)
        if path_records is None:
            if strict:
                raise ValueError(f"Malformed status for {rel!r} during recovery; refusing reset.")
            restored_all = False
            continue
        tracked_for_rel = [
            (x, y, p) for x, y, p in path_records if (x, y) not in {("?", "?"), ("!", "!")} and p == rel
        ]
        untracked_for_rel = [
            p for x, y, p in path_records if (x, y) in {("?", "?"), ("!", "!")}
        ]
        if _has_untracked_or_ignored_collision(
            worktree,
            untracked_or_ignored=untracked_for_rel,
            restore_paths={rel},
            allow_added_expected=allow_added_expected,
            preimage_entries=preimage_entries,
            expected_entries=expected_entries,
            partial_expected_entries=partial_expected_entries,
        ):
            if strict:
                raise ValueError(
                    f"Integration worktree has untracked or ignored file colliding with {rel}; refusing reset."
                )
            restored_all = False
            continue
        if not tracked_for_rel:
            continue
        stage0_now, unmerged_now = _index_entries_for_paths(worktree, [rel])
        still_ok = all(
            _is_dirty_path_attributable(
                worktree,
                x=x,
                y=y,
                rel=rel,
                stage0=stage0_now,
                unmerged=unmerged_now,
                preimage_entries=preimage_entries,
                expected_entries=expected_entries,
                partial_expected_entries=partial_expected_entries,
                expected_unmerged_entries=expected_unmerged_entries,
                expected_conflict_wt=expected_conflict_wt,
            )
            for x, y, _p in tracked_for_rel
        )
        if not still_ok:
            if strict:
                raise ValueError(
                    f"Integration worktree path {rel} changed during pending merge recovery; refusing reset."
                )
            restored_all = False
            continue

        pre_snap = _capture_wt_snapshot(worktree, rel)
        if pre_snap is None:
            if strict:
                raise ValueError(
                    f"Unable to capture pre-reset worktree snapshot for {rel}; refusing reset."
                )
            restored_all = False
            continue

        # Restore ONLY this single path in the index, then re-verify the worktree snapshot before
        # modifying the working-tree file so concurrent operator edits are never overwritten.
        _git(worktree, "--literal-pathspecs", "reset", "-q", base_head, "--", rel)
        post_snap = _capture_wt_snapshot(worktree, rel)
        if post_snap is None or post_snap != pre_snap:
            raise ValueError(
                f"Integration worktree path {rel} changed concurrently after git reset; "
                "refusing to overwrite worktree."
            )

        pre_entry = preimage_entries.get(rel)
        if pre_entry is not None:
            if _has_reparse_parent(worktree, rel):
                if strict:
                    raise ValueError(
                        f"Refusing to restore path {rel} through a symlink/reparse parent."
                    )
                restored_all = False
                continue
            if pre_entry.mode in ("100644", "100755"):
                full = worktree.joinpath(*rel.split("/"))
                full.parent.mkdir(parents=True, exist_ok=True)
                with TemporaryDirectory(prefix="oh-bros-restore-") as tmp_root:
                    tmp_path = Path(tmp_root)
                    tmp_wt = tmp_path / "wt"
                    tmp_wt.mkdir()
                    tmp_index = tmp_path / "index"
                    git_dir = os.fsdecode(
                        _git(worktree, "rev-parse", "--path-format=absolute", "--git-dir").rstrip(b"\r\n")
                    )
                    _git(worktree, "--git-dir", git_dir, "read-tree", base_head, index=tmp_index)
                    _git(
                        worktree,
                        "--git-dir",
                        git_dir,
                        "--work-tree",
                        str(tmp_wt),
                        "--literal-pathspecs",
                        "checkout",
                        base_head,
                        "--",
                        rel,
                        index=tmp_index,
                    )
                    checked_out = tmp_wt.joinpath(*rel.split("/"))
                    with NamedTemporaryFile(dir=full.parent, delete=False) as temporary:
                        staged = Path(temporary.name)
                    try:
                        shutil.copyfile(checked_out, staged)
                        if sys.platform != "win32":
                            os.chmod(staged, 0o755 if pre_entry.mode == "100755" else 0o644)
                        if _capture_wt_snapshot(worktree, rel) != pre_snap:
                            raise ValueError(
                                f"Integration worktree path {rel} changed concurrently before atomic restore; "
                                "refusing to overwrite worktree."
                            )
                        if sys.platform == "win32" and pre_snap.get("mode") == "120000":
                            full.unlink(missing_ok=True)
                        staged.replace(full)
                    finally:
                        staged.unlink(missing_ok=True)
                try:
                    _git(worktree, "update-index", "-q", "--unmerged", "--ignore-missing", "--refresh")
                except (RuntimeError, subprocess.TimeoutExpired):
                    if strict:
                        raise
                    restored_all = False
            else:
                if _capture_wt_snapshot(worktree, rel) != pre_snap:
                    raise ValueError(
                        f"Integration worktree path {rel} changed concurrently before checkout; "
                        "refusing to overwrite worktree."
                    )
                _git(worktree, "--literal-pathspecs", "checkout", base_head, "--", rel)
        else:
            if _has_reparse_parent(worktree, rel):
                if strict:
                    raise ValueError(
                        f"Refusing to remove newly added path {rel} through a symlink/reparse parent."
                    )
                restored_all = False
                continue
            exp_entry = (
                expected_entries.get(rel)
                if rel in expected_entries
                else partial_expected_entries.get(rel)
            )
            wt_exists, wt_entry, _wt_sha = _worktree_entry(worktree, rel)
            if wt_exists:
                if (
                    exp_entry is None
                    or not _worktree_entry_matches(wt_entry, exp_entry)
                    or _capture_wt_snapshot(worktree, rel) != pre_snap
                ):
                    raise ValueError(
                        f"Added file {rel} changed before removal during recovery; refusing reset."
                    )
                full = worktree.joinpath(*rel.split("/"))
                try:
                    full.unlink(missing_ok=True)
                except OSError:
                    if strict:
                        raise
                    restored_all = False
                    continue
                _remove_empty_parents_up_to(worktree, full)
    return restored_all


def _rollback_git_merge_safely(
    worktree: Path,
    base_head: str,
    attribution: _PatchAttribution,
) -> None:
    """Undo ONLY changes provably attributable to `attribution`, preserving unrelated operator edits."""
    if not attribution.valid or attribution.expected_entries is None:
        return
    raw_all = _git(
        worktree,
        "status",
        "--porcelain=v1",
        "--untracked-files=all",
        "--ignored=matching",
        "--no-renames",
        "-z",
    )
    records = _parse_porcelain_z_records(raw_all)
    if records is None:
        return
    tracked_records = [(x, y, rel) for x, y, rel in records if (x, y) not in {("?", "?"), ("!", "!")}]
    untracked_or_ignored = [rel for x, y, rel in records if (x, y) in {("?", "?"), ("!", "!")}]
    if not tracked_records:
        return

    allowed_paths = set(attribution.patch_paths)
    dirty_paths = sorted({rel for _x, _y, rel in tracked_records})
    stage0, unmerged = _index_entries_for_paths(worktree, dirty_paths)

    safe_attributable: list[str] = []
    for x, y, rel in tracked_records:
        if rel not in allowed_paths:
            continue
        if not _is_dirty_path_attributable(
            worktree,
            x=x,
            y=y,
            rel=rel,
            stage0=stage0,
            unmerged=unmerged,
            preimage_entries=attribution.preimage_entries,
            expected_entries=attribution.expected_entries,
            partial_expected_entries=attribution.partial_expected_entries,
            expected_unmerged_entries=attribution.expected_unmerged_entries,
            expected_conflict_wt=attribution.expected_conflict_wt,
        ):
            continue
        if _has_untracked_or_ignored_collision(
            worktree,
            untracked_or_ignored=untracked_or_ignored,
            restore_paths={rel},
            allow_added_expected=True,
            preimage_entries=attribution.preimage_entries,
            expected_entries=attribution.expected_entries,
            partial_expected_entries=attribution.partial_expected_entries,
        ):
            continue
        safe_attributable.append(rel)

    if not safe_attributable:
        return
    _restore_attributable_paths_safely(
        worktree,
        base_head,
        safe_attributable,
        preimage_entries=attribution.preimage_entries,
        expected_entries=attribution.expected_entries,
        partial_expected_entries=attribution.partial_expected_entries,
        expected_unmerged_entries=attribution.expected_unmerged_entries,
        expected_conflict_wt=attribution.expected_conflict_wt,
        allow_added_expected=True,
        strict=False,
    )


class _PostCommitLedgerError(Exception):
    """Raised when ledger persistence fails AFTER a Git integration commit succeeded."""

    def __init__(self, original: Exception) -> None:
        self.original = original
        super().__init__(str(original))


def _reconcile_pending_git_merge(
    *,
    run_id: str,
    run_dir: Path,
    worktree: Path,
    expected_head: str,
    actual_head: str,
    ledger: Ledger,
) -> tuple[str, str | None]:
    """Reconcile an interrupted Git merge commit from its write-ahead journal.

    Never accepts unjournaled or mismatched commits: if any invariant fails while
    `actual_head != expected_head`, returns `(expected_head, None)` so the caller rejects HEAD.
    When `actual_head == expected_head`, refuses destructive `git reset --hard` unless dirty
    tracked/staged changes strictly match the journaled tree (`stage="committing"`) or exact
    content attribution (`stage="applying"`) AND zero untracked/ignored collisions exist.
    """
    if _integration_dir_reparse_error(run_dir) is not None:
        return expected_head, None
    journal_path = run_dir / "integration" / _PENDING_GIT_MERGE_JOURNAL
    try:
        if is_reparse_or_symlink(journal_path) or not journal_path.is_file():
            return expected_head, None
    except OSError:
        return expected_head, None

    try:
        doc = json.loads(journal_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        doc = None

    if actual_head == expected_head:
        # Crashed during `git apply --3way --index` / before commit completed (or after
        # `mark_task_integrated` before cleanup). Selectively restore ONLY provably attributable
        # paths (never running whole-tree `git reset --hard`) after verifying every dirty
        # tracked/staged change belongs to the journaled merge and zero untracked/ignored collisions
        # exist; refuse to discard independent operator edits.
        reset_ok = True
        if isinstance(doc, dict):
            stage = doc.get("stage")
            journal_task_id = doc.get("task_id")
            parent_sha = doc.get("parent_sha")
            valid_stage = stage in ("applying", "committing", None)
            if (
                doc.get("run_id") == run_id
                and isinstance(parent_sha, str)
                and _is_valid_git_hex_sha(parent_sha)
                and parent_sha.lower() == expected_head.lower()
                and isinstance(journal_task_id, str)
                and bool(journal_task_id)
                and valid_stage
            ):
                try:
                    raw_all_status = _git(
                        worktree,
                        "status",
                        "--porcelain=v1",
                        "--untracked-files=all",
                        "--ignored=matching",
                        "--no-renames",
                        "-z",
                    )
                except (OSError, RuntimeError, subprocess.TimeoutExpired):
                    return expected_head, None
                all_records = _parse_porcelain_z_records(raw_all_status)
                if all_records is None:
                    raise ValueError(
                        "Integration worktree status is malformed or contains unexpected renames; "
                        "refusing reset."
                    )
                tracked_records = [
                    (x, y, rel)
                    for x, y, rel in all_records
                    if (x, y) not in {("?", "?"), ("!", "!")}
                ]
                untracked_or_ignored = [
                    rel for x, y, rel in all_records if (x, y) in {("?", "?"), ("!", "!")}
                ]
                if tracked_records:
                    dirty_paths = {rel for _x, _y, rel in tracked_records}
                    try:
                        cached_raw = _git(
                            worktree, "diff", "--cached", "--name-only", "--no-renames", "-z", expected_head
                        )
                    except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                        raise ValueError(
                            "Unable to inspect staged paths before pending merge reset; refusing reset."
                        ) from exc
                    cached_paths = {os.fsdecode(item) for item in cached_raw.split(b"\0") if item}
                    restore_paths = dirty_paths | cached_paths
                    raw_patch_paths = doc.get("patch_paths")
                    if (
                        isinstance(raw_patch_paths, list)
                        and all(isinstance(p, str) and bool(p) and "\0" not in p for p in raw_patch_paths)
                    ):
                        restore_paths |= set(raw_patch_paths)

                    if stage == "applying":
                        if doc.get("attribution_valid") is False:
                            raise ValueError(
                                "Pending merge journal recorded invalid attribution; refusing reset."
                            )
                        if (
                            not isinstance(raw_patch_paths, list)
                            or not raw_patch_paths
                            or not all(
                                isinstance(p, str) and bool(p) and "\0" not in p
                                for p in raw_patch_paths
                            )
                        ):
                            raise ValueError(
                                "Integration worktree has unjournaled local edits differing from "
                                "pending merge patch paths; refusing reset."
                            )
                        allowed_paths = set(raw_patch_paths)
                        if not dirty_paths.issubset(allowed_paths):
                            raise ValueError(
                                "Integration worktree has unjournaled local edits differing from "
                                "pending merge patch paths; refusing reset."
                            )
                        try:
                            tree_preimage = _tree_entries_for_paths(
                                worktree, expected_head, sorted(allowed_paths)
                            )
                        except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                            raise ValueError(
                                "Unable to resolve preimage entries for pending merge; refusing reset."
                            ) from exc
                        if "expected_entries" in doc:
                            expected_entries = _parse_entry_map(doc.get("expected_entries"))
                        else:
                            expected_entries = _parse_entry_map(
                                doc.get("expected_blobs"), fallback_entries=tree_preimage
                            )
                        if "preimage_entries" in doc:
                            preimage_entries = _parse_entry_map(doc.get("preimage_entries"))
                        elif doc.get("preimage_blobs") is not None:
                            parsed_pre = _parse_entry_map(
                                doc.get("preimage_blobs"), fallback_entries=tree_preimage
                            )
                            if parsed_pre is not None and all(
                                _entries_equal(entry, tree_preimage.get(rel))
                                for rel, entry in parsed_pre.items()
                            ):
                                preimage_entries = parsed_pre
                            else:
                                preimage_entries = None
                        else:
                            preimage_entries = tree_preimage
                        if "partial_expected_entries" in doc:
                            partial_expected_entries = _parse_entry_map(
                                doc.get("partial_expected_entries")
                            )
                        elif doc.get("partial_expected_blobs") is not None:
                            partial_expected_entries = _parse_entry_map(
                                doc.get("partial_expected_blobs"), fallback_entries=tree_preimage
                            )
                        else:
                            partial_expected_entries = {}
                        if "expected_unmerged_entries" in doc:
                            expected_unmerged_entries = _parse_unmerged_entries_map(
                                doc.get("expected_unmerged_entries")
                            )
                        else:
                            expected_unmerged_entries = _parse_unmerged_entries_map(
                                doc.get("expected_unmerged"), allow_empty_only=True
                            )
                        expected_conflict_wt = _parse_conflict_wt_map(
                            doc.get("expected_conflict_wt")
                        )
                        if (
                            expected_entries is None
                            or preimage_entries is None
                            or partial_expected_entries is None
                            or expected_unmerged_entries is None
                            or expected_conflict_wt is None
                        ):
                            raise ValueError(
                                "Pending merge journal lacks valid blob attribution; refusing reset."
                            )
                        try:
                            stage0, unmerged = _index_entries_for_paths(worktree, sorted(dirty_paths))
                        except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                            raise ValueError(
                                "Unable to verify index blob attribution for pending merge; refusing reset."
                            ) from exc
                        for x, y, rel in tracked_records:
                            if not _is_dirty_path_attributable(
                                worktree,
                                x=x,
                                y=y,
                                rel=rel,
                                stage0=stage0,
                                unmerged=unmerged,
                                preimage_entries=preimage_entries,
                                expected_entries=expected_entries,
                                partial_expected_entries=partial_expected_entries,
                                expected_unmerged_entries=expected_unmerged_entries,
                                expected_conflict_wt=expected_conflict_wt,
                            ):
                                raise ValueError(
                                    "Integration worktree has unjournaled local edits differing from "
                                    "pending merge patch attribution; refusing reset."
                                )
                        if _has_untracked_or_ignored_collision(
                            worktree,
                            untracked_or_ignored=untracked_or_ignored,
                            restore_paths=restore_paths,
                            allow_added_expected=True,
                            preimage_entries=preimage_entries,
                            expected_entries=expected_entries,
                            partial_expected_entries=partial_expected_entries,
                        ):
                            raise ValueError(
                                "Integration worktree has untracked or ignored file colliding with "
                                "pending merge reset; refusing reset."
                            )
                        target_paths = sorted(dirty_paths)
                        allow_added = True
                    else:
                        expected_tree = doc.get("tree_sha")
                        if not isinstance(expected_tree, str) or not _is_valid_git_hex_sha(expected_tree):
                            raise ValueError(
                                "Integration worktree has unjournaled local edits differing from "
                                "pending merge tree; refusing reset."
                            )
                        try:
                            actual_tree = _git(worktree, "write-tree").decode("ascii").strip().lower()
                            unstaged = _git(worktree, "diff", "--name-only", "-z")
                        except RuntimeError as exc:
                            raise ValueError(
                                "Integration worktree has unjournaled local edits differing from "
                                "pending merge tree; refusing reset."
                            ) from exc
                        except (OSError, subprocess.TimeoutExpired):
                            return expected_head, None
                        if (
                            not _is_valid_git_hex_sha(actual_tree)
                            or actual_tree != expected_tree.lower()
                            or bool(unstaged)
                        ):
                            raise ValueError(
                                "Integration worktree has unjournaled local edits differing from "
                                "pending merge tree; refusing reset."
                            )
                        if _has_untracked_or_ignored_collision(
                            worktree,
                            untracked_or_ignored=untracked_or_ignored,
                            restore_paths=restore_paths,
                            allow_added_expected=False,
                            preimage_entries={},
                            expected_entries={},
                            partial_expected_entries={},
                        ):
                            raise ValueError(
                                "Integration worktree has untracked or ignored file colliding with "
                                "pending merge reset; refusing reset."
                            )
                        target_paths = sorted(dirty_paths | cached_paths)
                        try:
                            preimage_entries = _tree_entries_for_paths(
                                worktree, expected_head, target_paths
                            )
                            expected_entries = _tree_entries_for_paths(
                                worktree, expected_tree.lower(), target_paths
                            )
                        except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                            raise ValueError(
                                "Unable to resolve per-path entries for pending merge tree; refusing reset."
                            ) from exc
                        partial_expected_entries = dict(expected_entries)
                        expected_unmerged_entries = {}
                        expected_conflict_wt = {}
                        allow_added = False
                    try:
                        reset_ok = _restore_attributable_paths_safely(
                            worktree,
                            expected_head,
                            target_paths,
                            preimage_entries=preimage_entries,
                            expected_entries=expected_entries,
                            partial_expected_entries=partial_expected_entries,
                            expected_unmerged_entries=expected_unmerged_entries,
                            expected_conflict_wt=expected_conflict_wt,
                            allow_added_expected=allow_added,
                            strict=True,
                        )
                    except (OSError, RuntimeError, subprocess.TimeoutExpired):
                        reset_ok = False
        if reset_ok:
            try:
                journal_path.unlink(missing_ok=True)
            except OSError:
                pass
        return expected_head, None

    if not isinstance(doc, dict):
        return expected_head, None
    stage = doc.get("stage")
    if stage is not None and stage != "committing":
        return expected_head, None
    parent_sha = doc.get("parent_sha")
    if (
        doc.get("run_id") != run_id
        or not isinstance(parent_sha, str)
        or not _is_valid_git_hex_sha(parent_sha)
        or parent_sha.lower() != expected_head.lower()
    ):
        return expected_head, None
    journal_task_id = doc.get("task_id")
    expected_subject = doc.get("commit_subject")
    expected_tree = doc.get("tree_sha")
    if (
        not isinstance(journal_task_id, str)
        or not journal_task_id
        or not isinstance(expected_subject, str)
        or not expected_subject
        or not isinstance(expected_tree, str)
        or not _is_valid_git_hex_sha(expected_tree)
    ):
        return expected_head, None

    try:
        parents = (
            _git(worktree, "log", "-1", "--format=%P", "HEAD")
            .decode("ascii", errors="replace")
            .strip()
            .split()
        )
        actual_subject = (
            _git(worktree, "log", "-1", "--format=%s", "HEAD")
            .decode("utf-8", errors="replace")
            .strip()
        )
        actual_tree = _git(worktree, "rev-parse", "--verify", "HEAD^{tree}").decode("ascii").strip()
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return expected_head, None

    if parents != [expected_head]:
        return expected_head, None
    if actual_subject != expected_subject:
        return expected_head, None
    if not _is_valid_git_hex_sha(actual_tree) or actual_tree.lower() != expected_tree.lower():
        return expected_head, None

    task_row = ledger.get_task(journal_task_id)
    if (
        task_row is None
        or task_row.get("run_id") != run_id
        or task_row.get("state") != TaskState.ACCEPTED.value
        or bool(task_row.get("integrated"))
    ):
        return expected_head, None
    try:
        brief = TaskBrief.model_validate_json(task_row["brief_json"])
    except Exception:
        return expected_head, None
    if brief.access != AccessMode.WRITE:
        return expected_head, None

    ledger.mark_task_integrated(
        run_id=run_id,
        task_id=journal_task_id,
        status="merged",
        commit_sha=actual_head,
        detail="Recovered interrupted Git merge commit.",
    )
    try:
        journal_path.unlink(missing_ok=True)
    except OSError:
        pass
    return actual_head, journal_task_id


_HYDRATION_MANAGED_NAMES = frozenset({".oh-bros-hydrate.stamp", ".oh-bros-pool-busy"})
# Directories the non-Git baseline snapshot never copies (`isolation._SNAPSHOT_SKIP_TOP`).
_NON_GIT_BASELINE_SKIP_DIRS = frozenset({".git", ".venv", "node_modules", ".oh-bros-cargo-target", "__pycache__"})
_DEFERRED_MARKER = ".oh-bros-verify-deferred.json"
_HOOK_JOIN_TIMEOUT_S = 300.0
# Hydration / harness scratch entries are expected inside a verification worktree.  Anything else
# reported by `git status` means the tested tree may differ from a clean checkout of HEAD.
_GIT_STATUS_IGNORED_DIRS = frozenset(
    {
        ".venv", "node_modules", ".oh-bros-cargo-target", "__pycache__",
        ".pytest_cache", ".mypy_cache", ".ruff_cache", ".hypothesis",
    }
)
_GIT_STATUS_IGNORED_NAMES = frozenset(
    {
        ".oh-bros-hydrate.stamp", ".oh-bros-verify-deferred.json",
        ".oh-bros-proof.json", ".oh-bros-failed.json",
    }
)


def _bounded_hook_timeout(value: float) -> float:
    """Clamp a join timeout so `Thread.join` can never raise `OverflowError`."""
    return min(float(value), TIMEOUT_MAX - 1.0)


def _hook_join_timeout() -> float:
    """Bounded wait for `parallel_hook` so a stuck hook can never deadlock the workspace lock."""
    fallback = _bounded_hook_timeout(_HOOK_JOIN_TIMEOUT_S)
    raw = os.environ.get("OH_BROS_INTEGRATION_HOOK_TIMEOUT_S", "").strip()
    if not raw:
        return fallback
    try:
        value = float(raw)
    except ValueError:
        return fallback
    if not math.isfinite(value) or value <= 0:
        return fallback
    return _bounded_hook_timeout(value)


def _path_relative_to(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True


def _non_git_worktree_error(project_root: Path, run_dir: Path, integration_worktree: Path) -> str | None:
    """Fail-closed isolation check for the non-Git integration snapshot.

    Verification may hydrate and execute shell checks inside this directory, so it must never be the
    live project root nor a path outside `runs/<run_id>/integration/`.  It must also be EXACTLY the
    snapshot directory `apply_run_to_main` reads (`integration/snapshot`): verifying any other
    directory would sign a proof for a tree that is never applied.
    """
    # Inspect the UNRESOLVED paths first: `Path.resolve()` (and `Path.is_dir()`) silently follow a
    # symlink/junction, so a redirected `integration`/`snapshot`/worktree would otherwise pass every
    # containment check while hydration and checks execute in the wrong tree.
    unresolved = (
        ("run directory", run_dir),
        ("integration directory", run_dir / "integration"),
        ("integration snapshot", run_dir / "integration" / "snapshot"),
        ("integration worktree", integration_worktree),
        ("integration worktree parent", integration_worktree.parent),
    )
    for label, path in unresolved:
        try:
            redirected = is_reparse_or_symlink(path)
        except OSError as exc:
            return f"Unable to inspect the {label} for symlink/reparse points: {exc}"
        if redirected:
            return (
                f"The {label} {path} is a symlink or reparse point; refusing to hydrate or run "
                "checks in a redirected integration worktree."
            )
    try:
        project = project_root.resolve()
        worktree = integration_worktree.resolve()
        integration_dir = (run_dir / "integration").resolve()
        snapshot_dir = (run_dir / "integration" / "snapshot").resolve()
    except OSError as exc:
        return f"Unable to resolve the integration worktree: {exc}"
    if worktree == project or _path_relative_to(worktree, project):
        return (
            f"Integration worktree {worktree} is not isolated from project root {project}; "
            "refusing to hydrate or run checks in the live workspace."
        )
    if worktree != snapshot_dir:
        if not _path_relative_to(worktree, integration_dir):
            return (
                f"Integration worktree {worktree} is outside the isolated run integration directory "
                f"{integration_dir}; refusing to hydrate or run checks."
            )
        return (
            f"Integration worktree {worktree} is not the exact integration snapshot "
            f"{snapshot_dir}; refusing to verify a tree that apply_run_to_main will never read."
        )
    return None


def _is_hydration_managed(rel: str) -> bool:
    """True for paths hydration is allowed to create without changing the verified candidate."""
    normalized = rel.replace("\\", "/") if sys.platform == "win32" else rel
    parts = [part for part in normalized.split("/") if part]
    if not parts:
        return True
    return any(part in _HYDRATION_DIRS for part in parts) or parts[-1] in _HYDRATION_MANAGED_NAMES


def _hydration_manifest_copied_files(run_dir: Path) -> set[str]:
    """Files recorded by the integration hydration manifest (`copied_env_files` / `copied_files`).

    Hydration copies allowlisted config files (and `.oh-bros-hydrate.stamp` artifacts) into the
    snapshot AFTER the pre-dispatch baseline was captured.  On a second batch those files are
    present in the snapshot but absent from the baseline, so they must never be reported as
    unlisted drift.
    """
    manifest = run_dir / "integration" / "hydration" / "hydration_manifest.json"
    try:
        data = json.loads(manifest.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return set()
    if not isinstance(data, dict):
        return set()
    copied: set[str] = set()
    for key in ("copied_env_files", "copied_files"):
        entries = data.get(key)
        if not isinstance(entries, list):
            continue
        for item in entries:
            if isinstance(item, str) and item.strip():
                clean = _clean_relative_path(item.strip())
                if clean:
                    copied.add(clean)
    return copied


def _is_hydration_generated(rel: str, managed_files: set[str]) -> bool:
    return _is_hydration_managed(rel) or _clean_relative_path(rel) in managed_files


def _baseline_excluded(rel: str, snapshot_exclude: list[str]) -> bool:
    """True for paths the non-Git baseline snapshot intentionally never copied (`.env*`, excludes).

    `runner._ensure_run_baseline_snapshot` / `isolation.copy_tree_without_links` skip secret files,
    `snapshot_exclude` patterns, `.ohbros.tmp` and the standard ignored top-level directories, so an
    untouched pre-existing `.env` (or excluded cache dir) must never be reported as apply drift.
    Like `isolation._is_excluded`, every ancestor prefix is considered so an excluded DIRECTORY
    (e.g. `snapshot_exclude: ["cache"]`) also excludes the files beneath it.
    """
    parts = [part for part in _clean_relative_path(rel).split("/") if part not in ("", ".")]
    if not parts:
        return True
    for i in range(1, len(parts) + 1):
        prefix = "/".join(parts[:i])
        seg = parts[i - 1]
        if (
            seg in _NON_GIT_BASELINE_SKIP_DIRS
            or seg == "__pycache__"
            or is_secret_filename(seg)
            or seg.endswith(".ohbros.tmp")
        ):
            return True
        if path_matches_any(prefix, snapshot_exclude, basename_fallback=True):
            return True
    return False


def capture_project_symlinks(
    project_root: Path, snapshot_exclude: list[str] | None = None
) -> dict[str, str]:
    """Map POSIX-relative symlink/junction paths in `project_root` to their target (or `"<reparse>"`).

    `snapshot_directory_hashes` deliberately ignores links, so this snapshot is what lets apply-time
    drift detection distinguish an untouched pre-existing link from a newly introduced/retargeted one.
    """
    links: dict[str, str] = {}
    if not project_root.is_dir():
        return links
    excludes = list(snapshot_exclude or [])
    for dirpath, dirnames, filenames in os.walk(project_root, followlinks=False):
        directory = Path(dirpath)
        for name in list(dirnames):
            full = directory / name
            if name in _NON_GIT_BASELINE_SKIP_DIRS:
                dirnames.remove(name)
                continue
            if not is_reparse_or_symlink(full):
                continue
            dirnames.remove(name)  # never descend into a redirected directory
            rel = full.relative_to(project_root).as_posix()
            if not _baseline_excluded(rel, excludes):
                links[rel] = _readlink_or_marker(full) or "<reparse>"
        for name in filenames:
            full = directory / name
            if not is_reparse_or_symlink(full):
                continue
            rel = full.relative_to(project_root).as_posix()
            if not _baseline_excluded(rel, excludes):
                links[rel] = _readlink_or_marker(full) or "<reparse>"
    return links


def _load_baseline_symlinks(run_dir: Path) -> dict[str, str] | None:
    path = run_dir / "baseline_symlinks.json"
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    links: dict[str, str] = {}
    for rel, target in data.items():
        if isinstance(rel, str) and isinstance(target, str):
            links[rel.replace("\\", "/") if sys.platform == "win32" else rel] = target
    return links


def _symlink_is_listed_or_ancestor(rel: str, listed: set[str]) -> bool:
    return any(rel == item or item.startswith(f"{rel}/") for item in listed)


def _new_unlisted_symlinks(
    project_root: Path,
    baseline_hashes: dict[str, str],
    listed: set[str],
    snapshot_exclude: list[str],
    *,
    run_dir: Path | None = None,
    baseline_symlinks: dict[str, str] | None = None,
) -> list[str]:
    """New symlinks/junctions in the live project that the hash maps cannot see.

    `snapshot_directory_hashes` deliberately ignores links, so a symlink created after verification
    would otherwise be invisible to apply-time drift detection and could redirect a listed write.
    A pre-existing link captured in `baseline_symlinks.json` (or, as a fallback, one present with the
    identical target in `run_dir/baseline_snapshot`) is baseline state, not drift.
    """
    found: list[str] = []
    if not project_root.is_dir():
        return found
    if baseline_symlinks is None and run_dir is not None:
        baseline_symlinks = _load_baseline_symlinks(run_dir)
    baseline_root = (run_dir / "baseline_snapshot") if run_dir is not None else None

    def _is_new(rel: str, full: Path) -> bool:
        if rel in listed:
            return True
        if _symlink_is_listed_or_ancestor(rel, listed):
            # A link that matches or is ancestral to a listed write must always be inspected, even
            # when it existed before: it can redirect where the verified content is written.
            return True
        current = _readlink_or_marker(full)
        if baseline_symlinks is not None:
            stored = baseline_symlinks.get(rel)
            if stored is not None and stored == current:
                return False
        elif baseline_root is not None:
            baseline_link = baseline_root.joinpath(*rel.split("/"))
            if (
                is_reparse_or_symlink(baseline_link)
                and _readlink_or_marker(baseline_link) == current
            ):
                return False
        return True

    for dirpath, dirnames, filenames in os.walk(project_root, followlinks=False):
        directory = Path(dirpath)
        for name in list(dirnames):
            full = directory / name
            if name in _NON_GIT_BASELINE_SKIP_DIRS:
                dirnames.remove(name)
                continue
            if is_reparse_or_symlink(full):
                dirnames.remove(name)  # never descend into a redirected directory
                rel = full.relative_to(project_root).as_posix()
                if rel not in baseline_hashes and not _baseline_excluded(rel, snapshot_exclude) and _is_new(rel, full):
                    found.append(rel)
        for name in filenames:
            full = directory / name
            if not is_reparse_or_symlink(full):
                continue
            rel = full.relative_to(project_root).as_posix()
            if rel not in baseline_hashes and not _baseline_excluded(rel, snapshot_exclude) and _is_new(rel, full):
                found.append(rel)
    return found


def _git_status_path_is_scratch(path: str) -> bool:
    """True for Git `-z` scratch paths; splits strictly on `/` so literal `\\` stays a filename char."""
    parts = [part for part in path.split("/") if part not in ("", ".")]
    if not parts:
        return True
    if any(part in _GIT_STATUS_IGNORED_DIRS for part in parts):
        return True
    return parts[-1] in _GIT_STATUS_IGNORED_NAMES


def _scratch_dir_reparse_issues(
    worktree: Path,
    dir_rel: str,
    status_code: str,
    approved_targets: Mapping[str, str],
    approved_identities: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[str]:
    """Scan a real ignored/untracked scratch directory for unapproved links or replaced approved links."""
    dir_clean = _clean_git_status_rel(dir_rel).rstrip("/")
    if not dir_clean or not _is_safe_repo_rel(dir_clean):
        return [f"{status_code} {dir_rel}"]
    root_dir = worktree.joinpath(*dir_clean.split("/"))
    try:
        if is_reparse_or_symlink(root_dir):
            if _is_approved_reparse_link(worktree, dir_clean, approved_targets, approved_identities):
                return []
            return [f"{status_code} {dir_rel}"]
        if not root_dir.is_dir():
            return []
    except OSError:
        return [f"{status_code} {dir_rel}"]
    if dir_clean in approved_targets:
        return [f"{status_code} {dir_rel}"]

    issues: list[str] = []

    def _on_error(_exc: OSError) -> None:
        issues.append(f"{status_code} {dir_rel}")

    for dirpath, dirnames, filenames in os.walk(root_dir, followlinks=False, onerror=_on_error):
        directory = Path(dirpath)
        for name in list(dirnames):
            full = directory / name
            rel = full.relative_to(worktree).as_posix()
            clean_rel = _clean_git_status_rel(rel)
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                dirnames.remove(name)
                issues.append(f"{status_code} {rel}/")
                continue
            if is_link:
                dirnames.remove(name)
                if not _is_approved_reparse_link(worktree, clean_rel, approved_targets, approved_identities):
                    issues.append(f"{status_code} {rel}/")
                continue
            if clean_rel in approved_targets:
                issues.append(f"{status_code} {rel}/")
        for name in filenames:
            full = directory / name
            rel = full.relative_to(worktree).as_posix()
            clean_rel = _clean_git_status_rel(rel)
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                issues.append(f"{status_code} {rel}")
                continue
            if is_link:
                if not _is_approved_reparse_link(worktree, clean_rel, approved_targets, approved_identities):
                    issues.append(f"{status_code} {rel}")
            elif clean_rel in approved_targets:
                issues.append(f"{status_code} {rel}")
    return issues


def _scratch_entry_reparse_issues(
    worktree: Path,
    path: str,
    status_code: str,
    approved_targets: Mapping[str, str],
    approved_identities: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[str]:
    """Verify a scratch-classified `??`/`!!` entry has no unapproved or tampered reparse links."""
    clean_no_slash = _clean_git_status_rel(path).rstrip("/")
    if not clean_no_slash or not _is_safe_repo_rel(clean_no_slash):
        return []
    parts = clean_no_slash.split("/")
    for idx in range(1, len(parts) + 1):
        prefix_rel = "/".join(parts[:idx])
        full = worktree.joinpath(*parts[:idx])
        try:
            is_link = is_reparse_or_symlink(full)
        except OSError:
            return [f"{status_code} {path}"]
        if is_link:
            if _is_approved_reparse_link(worktree, prefix_rel, approved_targets, approved_identities):
                return []
            return [f"{status_code} {path}"]
        if prefix_rel in approved_targets:
            # An approved reparse point was replaced by a regular directory or regular file.
            return [f"{status_code} {path}"]
    if path.endswith("/"):
        return _scratch_dir_reparse_issues(worktree, path, status_code, approved_targets, approved_identities)
    return []


def _managed_ignored_dir_unexpected(
    worktree: Path,
    dir_rel: str,
    status_code: str,
    managed: set[str],
    approved_targets: Mapping[str, str] | None = None,
    approved_identities: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[str]:
    """Verify an ignored directory reported by `--ignored=matching` holds ONLY scratch/managed files."""
    approved = approved_targets or {}
    dir_clean = dir_rel.rstrip("/")
    root_dir = worktree.joinpath(*dir_clean.split("/"))
    try:
        if is_reparse_or_symlink(root_dir) or not root_dir.is_dir():
            return [f"{status_code} {dir_rel}"]
    except OSError:
        return [f"{status_code} {dir_rel}"]
    if _clean_git_status_rel(dir_clean) in approved:
        return [f"{status_code} {dir_rel}"]
    unexpected: list[str] = []
    saw_managed = False

    def _on_error(_exc: OSError) -> None:
        unexpected.append(f"{status_code} {dir_rel}")

    for dirpath, dirnames, filenames in os.walk(root_dir, followlinks=False, onerror=_on_error):
        directory = Path(dirpath)
        for name in list(dirnames):
            full = directory / name
            rel = full.relative_to(worktree).as_posix()
            clean_rel = _clean_git_status_rel(rel)
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                dirnames.remove(name)
                unexpected.append(f"{status_code} {rel}/")
                continue
            if is_link:
                dirnames.remove(name)
                if not _is_approved_reparse_link(worktree, clean_rel, approved, approved_identities):
                    unexpected.append(f"{status_code} {rel}/")
                continue
            if clean_rel in approved:
                unexpected.append(f"{status_code} {rel}/")
                continue
            if _git_status_path_is_scratch(rel):
                dirnames.remove(name)
                unexpected.extend(
                    _scratch_dir_reparse_issues(
                        worktree, f"{rel}/", status_code, approved, approved_identities
                    )
                )
        for name in filenames:
            full = directory / name
            rel = full.relative_to(worktree).as_posix()
            clean = _clean_git_status_rel(rel)
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                unexpected.append(f"{status_code} {rel}")
                continue
            if is_link:
                if not _is_approved_reparse_link(worktree, clean, approved, approved_identities):
                    unexpected.append(f"{status_code} {rel}")
                continue
            if clean in approved:
                unexpected.append(f"{status_code} {rel}")
                continue
            if _git_status_path_is_scratch(rel):
                continue
            if clean in managed:
                saw_managed = True
                continue
            unexpected.append(f"{status_code} {rel}")
    if not unexpected and not saw_managed:
        return [f"{status_code} {dir_rel}"]
    return unexpected


def _unexpected_git_status(
    worktree: Path,
    *,
    managed_files: set[str] | None = None,
    allowed_reparse_targets: Mapping[str, str] | None = None,
    allowed_reparse_identities: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[str]:
    """Unexpected dirty/untracked/ignored entries, so a proof never vouches for a tree differing from HEAD.

    Scratch/hydration ignores apply ONLY to untracked (`??`) and gitignored (`!!`) entries.  A
    tracked file whose path happens to live under `src/node_modules/` (or another scratch-named
    directory) is still code the proof would vouch for, so its modification/add/delete/rename must
    always be rejected.  Arbitrary gitignored files (e.g. a leftover `generated/version.py`) are
    reported unless they are genuine scratch paths or explicitly recorded in `managed_files`
    (hydration-copied config/env files from `hydration_manifest.json`).  Reparse points/symlinks
    inside scratch/ignored paths are never exempted unless they strictly match `allowed_reparse_targets`.
    """
    raw = _git(
        worktree,
        "status",
        "--porcelain=v1",
        "--untracked-files=all",
        "--ignored=matching",
        "--no-renames",
        "-z",
    )
    managed = {
        clean
        for item in (managed_files or set())
        if (clean := _clean_git_status_rel(item))
    }
    approved_targets: dict[str, str] = {
        clean: _norm_link_target(target.strip())
        for raw_rel, target in (allowed_reparse_targets or {}).items()
        if (clean := _clean_git_status_rel(raw_rel).rstrip("/"))
        and not _has_dot_git_segment(clean)
        and isinstance(target, str)
        and target.strip()
    }
    approved_identities: dict[str, Mapping[str, Any]] = {
        clean: ident
        for raw_rel, ident in (allowed_reparse_identities or {}).items()
        if (clean := _clean_git_status_rel(raw_rel).rstrip("/"))
        and not _has_dot_git_segment(clean)
        and isinstance(ident, Mapping)
    }
    unexpected: list[str] = []
    for entry in raw.split(b"\0"):
        if not entry:
            continue
        line = os.fsdecode(entry)
        if len(line) < 4 or line[2] != " ":
            if line:
                unexpected.append(line)
            continue
        status_code = line[:2]
        path = line[3:]
        if status_code in ("??", "!!"):
            if _git_status_path_is_scratch(path):
                issues = _scratch_entry_reparse_issues(
                    worktree, path, status_code, approved_targets, approved_identities
                )
                if issues:
                    unexpected.extend(issues)
                continue
            clean = _clean_git_status_rel(path)
            if managed:
                if clean in managed:
                    target = worktree.joinpath(*clean.split("/"))
                    try:
                        if not is_reparse_or_symlink(target):
                            continue
                    except OSError:
                        pass
                elif clean.endswith("/") and any(m.startswith(clean) for m in managed):
                    unexpected.extend(
                        _managed_ignored_dir_unexpected(
                            worktree,
                            clean,
                            status_code,
                            managed,
                            approved_targets,
                            approved_identities,
                        )
                    )
                    continue
        unexpected.append(f"{status_code} {path}")
    # Also verify EVERY manifest-approved reparse path is present, readable, and still matches its
    # approved link target and identity (fail closed on missing, unreadable, replaced, or retargeted).
    for rel in sorted(approved_targets):
        if not _is_safe_repo_rel(rel) or not _is_approved_reparse_link(
            worktree, rel, approved_targets, approved_identities
        ):
            if not any(
                entry.endswith(f" {rel}") or entry.endswith(f" {rel}/") or f" {rel}/" in entry
                for entry in unexpected
            ):
                unexpected.append(f"!! {rel} (reparse mismatch)")
    return unexpected


def _deferred_marker_path(run_dir: Path) -> Path:
    return run_dir / "integration" / _DEFERRED_MARKER


def _mark_verification_deferred(run_dir: Path, run_id: str, state_id: str | None) -> None:
    marker = _deferred_marker_path(run_dir)
    marker.parent.mkdir(parents=True, exist_ok=True)
    write_text_atomic(
        marker,
        json.dumps({"run_id": run_id, "state_id": state_id, "deferred": True}, ensure_ascii=False),
    )


def _clear_verification_deferred(run_dir: Path) -> None:
    try:
        _deferred_marker_path(run_dir).unlink(missing_ok=True)
    except OSError:
        pass


def _verification_deferred(run_dir: Path) -> bool:
    return _deferred_marker_path(run_dir).is_file()


def _record_conflict(
    run_dir: Path, task: dict[str, Any], ledger: Ledger, error: str, details: str = ""
) -> dict[str, Any]:
    task_id = task["task_id"]
    brief = TaskBrief.model_validate_json(task["brief_json"])
    integration_dir = run_dir / "integration"
    conflicts_dir = integration_dir / "conflicts"
    # Never write conflict artifacts into a redirected `run_dir`, `integration/`, or `conflicts/` dir.
    dir_error = _integration_dir_reparse_error(run_dir)
    if dir_error is None:
        try:
            if is_reparse_or_symlink(conflicts_dir):
                dir_error = f"The conflicts directory {conflicts_dir} is a symlink or reparse point."
        except OSError as exc:
            dir_error = f"Unable to inspect conflicts directory {conflicts_dir}: {exc}"
    if dir_error is not None:
        already_recorded = any(
            row["task_id"] == task_id
            and row["status"] == "conflict"
            and row.get("detail") == error[:240]
            for row in ledger.list_integrations(task["run_id"])
        )
        if not already_recorded:
            ledger.mark_task_integrated(
                run_id=task["run_id"],
                task_id=task_id,
                status="conflict",
                conflict_pack_ref=None,
                detail=error[:240],
            )
        return {
            "task_id": task_id,
            "error": error[:240],
            "conflict_pack_ref": None,
            "suggested_conflict_brief": {
                "role": "implement",
                "risk": "high",
                "access": "write",
                "goal": f"Resolve integration merge conflict for task {task_id}: {brief.goal}",
                "upstream_refs": [],
                "write_scope": brief.write_scope,
            },
        }
    pack = conflicts_dir / f"{task_id}.md"
    diagnostic = (
        f"# Integration Conflict Diagnostic: {task_id}\n\n"
        f"- Run: {task['run_id']}\n- Goal: {brief.goal}\n- Write scope: {brief.write_scope}\n\n"
        f"## Integration error\n\n{error}\n\n{details}\n"
    ).replace("\r\n", "\n").replace("\r", "\n")
    already_recorded = False
    if pack.is_file() and not is_reparse_or_symlink(pack) and pack.read_text("utf-8") == diagnostic:
        already_recorded = any(
            row["task_id"] == task_id and row["status"] == "conflict" for row in ledger.list_integrations(task["run_id"])
        )
    if not already_recorded:
        write_text_atomic(pack, diagnostic)
        write_text_atomic(pack.with_suffix(".json"), json.dumps({
            "task_id": task_id, "run_id": task["run_id"], "goal": brief.goal, "write_scope": brief.write_scope,
            "error": error, "details": details,
        }, ensure_ascii=False, indent=2))
        ledger.mark_task_integrated(run_id=task["run_id"], task_id=task_id, status="conflict",
                                    conflict_pack_ref=str(pack), detail=error[:240])
    return {
        "task_id": task_id, "error": error[:240], "conflict_pack_ref": str(pack),
        "suggested_conflict_brief": {
            "role": "implement", "risk": "high", "access": "write",
            "goal": f"Resolve integration merge conflict for task {task_id}: {brief.goal}",
            "upstream_refs": [str(pack)], "write_scope": brief.write_scope,
        },
    }


def _integrate_single_git_task(
    task: dict[str, Any],
    task_wt: Path,
    base_commit: str,
    int_wt: Path,
    run_dir: Path,
    ledger: Ledger,
    *,
    expected_branch_ref: str | None = None,
) -> dict[str, Any] | None:
    dir_error = _integration_dir_reparse_error(run_dir)
    if dir_error is not None:
        raise ValueError(dir_error)
    target_branch_ref = expected_branch_ref or _branch_ref(int_wt)
    if not target_branch_ref or not target_branch_ref.startswith("refs/heads/"):
        raise ValueError(
            f"Integration worktree {int_wt} is not attached to a verified local branch ref "
            f"(got {target_branch_ref!r}); refusing to integrate."
        )
    if _branch_ref(int_wt) != target_branch_ref:
        raise ValueError(
            f"Integration worktree branch switched ({_branch_ref(int_wt)!r} != {target_branch_ref!r}); "
            "refusing to integrate."
        )
    task_id = task["task_id"]
    brief = TaskBrief.model_validate_json(task["brief_json"])
    patch = run_dir / "integration" / f"{task_id}.patch"
    excluded = _worker_artifacts(task, run_dir)
    changed = export_task_patch_git(task_wt, base_commit, patch, write_scope=brief.write_scope, exclude_paths=excluded)
    head = _git_revision(int_wt)
    journal_path = run_dir / "integration" / _PENDING_GIT_MERGE_JOURNAL
    committed = False
    if changed:
        if _git(int_wt, "status", "--porcelain=v1", "--untracked-files=no"):
            raise ValueError(f"Integration index or tracked files have local changes: {int_wt}")
        if _integration_dir_reparse_error(run_dir) is not None or is_reparse_or_symlink(journal_path):
            raise ValueError(
                f"Refusing to write pending Git merge journal into redirected path: {journal_path}"
            )
        patch_paths = _extract_patch_paths(int_wt, patch)
        attribution = _compute_patch_attribution(int_wt, head, patch, patch_paths)
        if not attribution.valid:
            raise ValueError(
                f"Patch attribution for {task_id} failed; refusing to mutate index or worktree."
            )
        write_text_atomic(
            journal_path,
            json.dumps(
                {
                    "stage": "applying",
                    "run_id": task["run_id"],
                    "task_id": task_id,
                    "parent_sha": head,
                    "patch_paths": patch_paths,
                    "attribution_valid": attribution.valid,
                    "preimage_blobs": attribution.preimage_blobs,
                    "expected_blobs": attribution.expected_blobs,
                    "expected_tree_sha": attribution.expected_tree_sha,
                    "partial_expected_blobs": attribution.partial_expected_blobs,
                    "expected_unmerged": attribution.expected_unmerged,
                    "preimage_entries": _serialize_entry_map(attribution.preimage_entries),
                    "expected_entries": (
                        _serialize_entry_map(attribution.expected_entries)
                        if attribution.expected_entries is not None
                        else None
                    ),
                    "partial_expected_entries": _serialize_entry_map(
                        attribution.partial_expected_entries
                    ),
                    "expected_unmerged_entries": _serialize_unmerged_entries(
                        attribution.expected_unmerged_entries
                    ),
                    "expected_conflict_wt": attribution.expected_conflict_wt,
                    "expected_conflict_wt_sha256": attribution.expected_conflict_wt_sha256,
                },
                ensure_ascii=False,
                indent=2,
            ),
        )
        try:
            _git(int_wt, "apply", "--3way", "--index", "--whitespace=nowarn", str(patch))
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            unmerged = _git(int_wt, "ls-files", "--unmerged").decode("utf-8", errors="replace")
            # Roll back only changes provably attributable to this patch, preserving operator edits.
            _rollback_git_merge_safely(int_wt, head, attribution)
            journal_path.unlink(missing_ok=True)
            try:
                _git(int_wt, "apply", "--reverse", "--check", "--cached", str(patch))
            except RuntimeError:
                with patch.open("rb") as stream:
                    incoming = stream.read(6000).decode("utf-8", errors="replace")
                with TemporaryDirectory(dir=patch.parent) as scratch:
                    current_patch = Path(scratch) / "current.patch"
                    _write_git_diff(int_wt, current_patch, base_commit, head)
                    with current_patch.open("rb") as stream:
                        current = stream.read(6000).decode("utf-8", errors="replace")
                return _record_conflict(run_dir, task, ledger, f"git apply --3way --index: {exc}",
                                        f"## Unmerged index entries\n~~~text\n{unmerged}\n~~~\n"
                                        f"## Incoming task patch\n~~~diff\n{incoming}\n~~~\n"
                                        f"## Current integration diff\n~~~diff\n{current}\n~~~")
        try:
            has_staged = bool(_git(int_wt, "diff", "--cached", "--name-only", "-z"))
        except (RuntimeError, subprocess.TimeoutExpired):
            _rollback_git_merge_safely(int_wt, head, attribution)
            journal_path.unlink(missing_ok=True)
            raise
        if has_staged:
            goal_summary = " ".join(brief.goal[:72].splitlines()).strip()
            commit_subject = f"oh-bros({task_id}): {goal_summary}".strip()
            if (
                not attribution.valid
                or not attribution.expected_tree_sha
                or not _is_valid_git_hex_sha(attribution.expected_tree_sha)
            ):
                _rollback_git_merge_safely(int_wt, head, attribution)
                journal_path.unlink(missing_ok=True)
                raise ValueError(
                    f"Patch attribution for {task_id} failed to produce a verified expected tree SHA; "
                    "refusing to commit."
                )
            expected_tree = attribution.expected_tree_sha.lower()
            try:
                staged_tree = _git(int_wt, "write-tree").decode("ascii").strip().lower()
            except (RuntimeError, subprocess.TimeoutExpired):
                _rollback_git_merge_safely(int_wt, head, attribution)
                journal_path.unlink(missing_ok=True)
                raise
            if staged_tree != expected_tree:
                _rollback_git_merge_safely(int_wt, head, attribution)
                journal_path.unlink(missing_ok=True)
                raise ValueError(
                    f"Staged integration tree {staged_tree[:12]} differs from verified expected patch "
                    f"tree {expected_tree[:12]}; refusing to commit unattributed staged changes."
                )
            if _integration_dir_reparse_error(run_dir) is not None or is_reparse_or_symlink(journal_path):
                _rollback_git_merge_safely(int_wt, head, attribution)
                raise ValueError(
                    f"Refusing to write pending Git merge journal into redirected path: {journal_path}"
                )
            try:
                write_text_atomic(
                    journal_path,
                    json.dumps(
                        {
                            "stage": "committing",
                            "run_id": task["run_id"],
                            "task_id": task_id,
                            "parent_sha": head,
                            "tree_sha": expected_tree,
                            "commit_subject": commit_subject,
                            "patch_paths": patch_paths,
                        },
                        ensure_ascii=False,
                        indent=2,
                    ),
                )
            except Exception:
                _rollback_git_merge_safely(int_wt, head, attribution)
                try:
                    if not is_reparse_or_symlink(journal_path):
                        journal_path.unlink(missing_ok=True)
                except OSError:
                    pass
                raise
            if _branch_ref(int_wt) != target_branch_ref:
                _rollback_git_merge_safely(int_wt, head, attribution)
                journal_path.unlink(missing_ok=True)
                raise ValueError(
                    f"Integration worktree branch switched before commit "
                    f"({_branch_ref(int_wt)!r} != {target_branch_ref!r}); refusing to update ref."
                )
            try:
                new_commit = (
                    _git(
                        int_wt,
                        "-c",
                        "user.name=Oh-Bros Hub",
                        "-c",
                        "user.email=oh-bros@local",
                        "commit-tree",
                        expected_tree,
                        "-p",
                        head,
                        "-m",
                        commit_subject,
                    )
                    .decode("ascii")
                    .strip()
                )
                if not _is_valid_git_hex_sha(new_commit):
                    raise RuntimeError(f"git commit-tree returned invalid commit SHA: {new_commit!r}")
                _git(
                    int_wt,
                    "update-ref",
                    "-m",
                    f"commit: {commit_subject}",
                    target_branch_ref,
                    new_commit,
                    head,
                )
            except (RuntimeError, subprocess.TimeoutExpired):
                try:
                    if _branch_ref(int_wt) == target_branch_ref and _git_revision(int_wt) == head:
                        _rollback_git_merge_safely(int_wt, head, attribution)
                except (OSError, RuntimeError, subprocess.TimeoutExpired):
                    pass
                journal_path.unlink(missing_ok=True)
                raise
            head = new_commit
            committed = True
        else:
            parent_tree_sha = (
                _git(int_wt, "rev-parse", "--verify", f"{head}^{{tree}}")
                .decode("ascii")
                .strip()
                .lower()
            )
            if (
                not attribution.valid
                or not attribution.expected_tree_sha
                or not _is_valid_git_hex_sha(attribution.expected_tree_sha)
                or attribution.expected_tree_sha.lower() != parent_tree_sha
            ):
                _rollback_git_merge_safely(int_wt, head, attribution)
                journal_path.unlink(missing_ok=True)
                raise ValueError(
                    "Non-empty patch produced empty staged diff while expected tree differs from parent"
                )
            journal_path.unlink(missing_ok=True)
    try:
        ledger.mark_task_integrated(
            run_id=task["run_id"],
            task_id=task_id,
            status="merged",
            commit_sha=head,
            detail="" if changed else "Empty diff (no-op).",
        )
    except Exception as exc:
        if committed:
            raise _PostCommitLedgerError(exc) from exc
        raise
    if committed:
        try:
            journal_path.unlink(missing_ok=True)
        except OSError:
            pass
    return None


class _FileConflict(ValueError):
    def __init__(self, conflicts: list[str]) -> None:
        self.conflicts = conflicts
        super().__init__("SHA-256 preflight or file conflict: " + "; ".join(conflicts))


def _file_path(root: Path, rel: str, *, directory: bool = False) -> Path:
    relative = Path(rel)
    if relative.anchor or not relative.parts or ".." in relative.parts:
        raise ValueError(f"Invalid snapshot path: {rel!r}")
    path = root
    for component in relative.parts:
        if is_reparse_or_symlink(path) or (path.exists() and not path.is_dir()):
            raise ValueError(f"{rel}: expected a regular parent directory at {path}")
        path = path / component
    if is_reparse_or_symlink(path) or (path.exists() and not (path.is_dir() if directory else path.is_file())):
        raise ValueError(f"{rel}: unexpected type of snapshot path at {path}")
    return path


_UNCHECKED = object()


def _install_file(
    source: Path, target: Path, digest: str | None, *, expected: str | None | object = _UNCHECKED
) -> None:
    def check_destination() -> None:
        if expected is not _UNCHECKED and _sha256(target) != expected:
            raise _FileConflict([f"{target} changed during copy"])

    if digest is None:
        check_destination()
        target.unlink(missing_ok=True)
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=target.parent, delete=False) as temporary:
        staged = Path(temporary.name)
    try:
        shutil.copy2(source, staged)
        if _sha256(staged) != digest:
            raise _FileConflict([f"{source} changed during copy"])
        check_destination()
        staged.replace(target)
    finally:
        staged.unlink(missing_ok=True)


def _remove_empty_dirs(root: Path, directories: set[str]) -> None:
    for rel in sorted(directories, key=lambda item: len(Path(item).parts), reverse=True):
        directory = _file_path(root, rel, directory=True)
        if directory.is_dir() and not any(directory.iterdir()):
            directory.rmdir()


@contextmanager
def _file_transaction(
    target: Path, source: Path, changes: dict[str, tuple[str | None, str | None]], backup: Path, *,
    on_prepared: Callable[[set[str]], None] | None = None,
    on_restored: Callable[[], None] | None = None,
) -> Iterator[set[str]]:
    """Check every preimage and postimage before writing. Undo completed replacements on an I/O failure."""
    if not target.is_dir() or is_reparse_or_symlink(target):
        raise _FileConflict([f"Missing or redirected target directory: {target}"])
    conflicts: list[str] = []
    for rel, (before, after) in changes.items():
        try:
            if _sha256(_file_path(target, rel)) != before:
                conflicts.append(f"{rel} (destination differs from expected SHA-256)")
            if _sha256(_file_path(source, rel)) != after:
                conflicts.append(f"{rel} (source differs from expected SHA-256)")
        except (OSError, ValueError) as exc:
            conflicts.append(str(exc))
    if conflicts:
        raise _FileConflict(conflicts)

    completed: list[str] = []
    created_dirs: set[str] = set()
    for rel, (before, _) in changes.items():
        destination = _file_path(target, rel)
        if before is not None:
            _install_file(destination, _file_path(backup, rel), before)
        parent = destination.parent
        while parent != target and not parent.exists():
            created_dirs.add(parent.relative_to(target).as_posix())
            parent = parent.parent
    if on_prepared:
        on_prepared(created_dirs)
    try:
        for rel, (before, after) in changes.items():
            destination = _file_path(target, rel)
            _install_file(_file_path(source, rel), destination, after, expected=before)
            completed.append(rel)
        yield created_dirs
    except Exception:
        for rel in reversed(completed):
            before, after = changes[rel]
            destination = _file_path(target, rel)
            if _sha256(destination) != after:
                raise RuntimeError(f"{rel} changed during recovery; originals are in {backup}")
            _install_file(_file_path(backup, rel), destination, before, expected=after)
        _remove_empty_dirs(target, created_dirs)
        if on_restored:
            on_restored()
        raise


def _task_starting_baseline(
    task_dir: Path, *, run_dir: Path | None = None, task_id: str | None = None
) -> Path | None:
    """The snapshot captured for THIS task when it started.

    `runner.py` moves a hydrated non-Git baseline into
    `run_dir/tasks/<task_id>/baselines/<worktree-name>` and removes the old sibling `.baseline`;
    check that location FIRST (rejecting any symlink/reparse redirection), then fall back to the
    legacy sibling `.baseline` / `.baseline-*` names.  A dependant non-Git task starts from the
    already-integrated snapshot, so its baseline includes upstream tasks' edits.  Comparing it
    against the run's original baseline would misread a revert (or a second edit) of upstream work
    as a conflict.
    """
    if run_dir is not None and task_id:
        moved = run_dir / "tasks" / task_id / "baselines" / task_dir.name
        if moved.is_dir() and not is_reparse_or_symlink(moved):
            return moved
    direct = task_dir.parent / f"{task_dir.name}.baseline"
    if direct.is_dir() and not is_reparse_or_symlink(direct):
        return direct
    candidates = sorted(
        path
        for path in task_dir.parent.glob(f"{task_dir.name}.baseline-*")
        if path.is_dir() and not is_reparse_or_symlink(path)
    )
    return candidates[0] if len(candidates) == 1 else None


def _non_git_integration_target_error(run_dir: Path) -> str | None:
    """Fail-closed check of every directory a non-Git merge will create/write under `run_dir`.

    This must run BEFORE `_integrate_non_git_task` creates `integration/`, materializes the snapshot,
    or writes `manifest.json`: a symlinked/junction `integration` directory would otherwise redirect
    the whole merge into an attacker-controlled tree even when verification is deferred.
    """
    targets = (
        ("run directory", run_dir),
        ("integration directory", run_dir / "integration"),
        ("integration snapshot", run_dir / "integration" / "snapshot"),
        ("baseline snapshot", run_dir / "baseline_snapshot"),
    )
    for label, path in targets:
        try:
            redirected = is_reparse_or_symlink(path)
        except OSError as exc:
            return f"Unable to inspect the {label} for symlink/reparse points: {exc}"
        if redirected:
            return (
                f"The {label} {path} is a symlink or reparse point; refusing to merge into a "
                "redirected integration directory."
            )
    try:
        root = run_dir.resolve()
    except OSError as exc:
        return f"Unable to resolve the run directory: {exc}"
    for label, path in targets[1:]:
        try:
            resolved = path.resolve()
        except OSError as exc:
            return f"Unable to resolve the {label}: {exc}"
        if resolved != root and not _path_relative_to(resolved, root):
            return (
                f"The {label} {resolved} is outside the run directory {root}; refusing to merge."
            )
    return None


def _integrate_non_git_task(task: dict[str, Any], task_dir: Path, run_dir: Path, ledger: Ledger) -> None:
    task_id = task["task_id"]
    brief = TaskBrief.model_validate_json(task["brief_json"])
    directory = run_dir / "integration"
    snapshot = directory / "snapshot"
    manifest_path = directory / "manifest.json"
    baseline = run_dir / "baseline_snapshot"
    # Validate the destination tree BEFORE creating `integration/` or writing any manifest/snapshot.
    # `defer_verification=True` must never bypass this: the merge itself writes the redirected target.
    target_error = _non_git_integration_target_error(run_dir)
    if target_error is not None:
        raise ValueError(target_error)
    if not baseline.is_dir():
        raise ValueError("Missing pre-dispatch baseline snapshot; cannot infer it from the live project.")
    task_baseline = _task_starting_baseline(task_dir, run_dir=run_dir, task_id=task_id)
    if task_baseline is None:
        # Legacy/synthetic workspaces may not have a recorded task baseline; the run baseline is the
        # only safe fallback (real dependant tasks always get a `.baseline` sibling on prepare).
        task_baseline = baseline
    directory.mkdir(parents=True, exist_ok=True)
    if not snapshot.exists():
        if manifest_path.exists():
            raise ValueError(f"Snapshot missing for existing integration manifest: {snapshot}")
        with TemporaryDirectory(dir=directory) as scratch:
            copy = Path(scratch) / "snapshot"
            shutil.copytree(baseline, copy, symlinks=True)
            copy.replace(snapshot)

    run_original = snapshot_directory_hashes(baseline)
    original = snapshot_directory_hashes(task_baseline)
    candidate = snapshot_directory_hashes(task_dir)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {"files": {}}
    files = manifest["files"]
    changes: dict[str, tuple[str | None, str | None]] = {}
    conflicts: list[str] = []
    excluded = _worker_artifacts(task, run_dir)
    for rel in sorted(original.keys() | candidate.keys()):
        before, after = original.get(rel), candidate.get(rel)
        if before == after or rel in excluded or not _matches_scope(rel, brief.write_scope):
            continue
        if before is None and rel.split("/", 1)[0] in _HYDRATION_DIRS:
            continue
        prior = files.get(rel)
        if prior:
            if before == prior["new_sha256"]:
                # This task started AFTER the prior task was integrated: its delta applies to the
                # snapshot cleanly (including reverting or further editing the prior task's work).
                pass
            elif prior["new_sha256"] == after:
                # Same final content the previous task already integrated: nothing new to write.
                continue
            else:
                conflicts.append(f"{rel} (already changed by {prior['task_id']})")
                continue
        changes[rel] = (before, after)
        run_before = run_original.get(rel)
        files[rel] = {
            "task_id": task_id,
            "op": "delete" if after is None else "add" if run_before is None else "modify",
            # The manifest's baseline is the LIVE project pre-apply state (the run baseline), not
            # this dependant task's upstream-inclusive starting snapshot.
            "baseline_sha256": run_before, "new_sha256": after,
        }
    if conflicts:
        raise _FileConflict(conflicts)
    with TemporaryDirectory(dir=directory) as scratch:
        with _file_transaction(snapshot, task_dir, changes, Path(scratch)):
            write_text_atomic(manifest_path, json.dumps(manifest, indent=2, ensure_ascii=False))
    ledger.set_run_integration_info(task["run_id"], worktree=str(snapshot))
    ledger.mark_task_integrated(run_id=task["run_id"], task_id=task_id, status="merged", detail=f"{len(changes)} file(s)")


def integrate_accepted_tasks(
    run_id: str,
    *,
    ledger: Ledger,
    paths: OhBrosPaths | None = None,
    defer_verification: bool = False,
    max_parallel_checks: int = 4,
    verify_scope: Literal["auto", "full", "incremental"] = "full",
    release_lock_during_verify: bool = False,
) -> IntegrationOutcome:
    """Drain every newly ready accepted write task, including dependants unlocked in this call.

    `defer_verification=True` merges the whole ready frontier without running checks so a
    `integrate_batch(...)` pass can verify the final tree exactly once (fail-closed: no passing
    `integration_verifications` row is written until that authoritative verification runs).
    `verify_scope` selects the affected-test (incremental) verification level; `full` is the default
    and the only mode the release gate accepts.  `release_lock_during_verify` runs checks against an
    isolated snapshot AFTER dropping the workspace lock, then reacquires it for the CAS proof write.
    """
    paths = paths or resolve_paths()
    started = time.monotonic()
    waits = _integration_predecessors(ledger, run_id, started)
    with _run_phase_span(ledger, run_id, "integrate", started, waits_on=waits) as span:
        with _locked_run_handle(run_id, ledger, paths) as (run, lock_handle):
            outcome = _drain(
                run,
                ledger,
                paths,
                defer_verification=defer_verification,
                max_parallel_checks=max_parallel_checks,
                verify_scope=verify_scope,
                release_lock_during_verify=release_lock_during_verify,
                lock_handle=lock_handle,
            )
        if outcome.conflicts or outcome.verification_passed is False:
            span["outcome"] = "error"
        return outcome


def reverify_integration(
    run_id: str, expected_state_id: str, expected_spec_digest: str, expected_verify_gen: int,
    idempotency_key: str, *, ledger: Ledger, paths: OhBrosPaths | None = None,
    max_parallel_checks: int = 4, expected_intent_revision: int | None = None,
) -> IntegrationOutcome:
    """Fence a full verification of the recorded tip. Never enroll new candidates."""
    if not idempotency_key or not idempotency_key.strip() or type(expected_verify_gen) is not int:
        raise ValueError("idempotency_key and expected_verify_gen required")
    payload = ["verify_only", run_id, expected_state_id, expected_spec_digest, expected_verify_gen,
               expected_intent_revision, max_parallel_checks]
    digest = hashlib.sha256(json.dumps(payload).encode()).hexdigest()
    paths, ledger = paths or resolve_paths(), copy(ledger)
    with _locked_run_handle(run_id, ledger, paths) as locked:
        run, _ = locked
        if prior := ledger.decision_receipt(run_id, idempotency_key, digest):
            return IntegrationOutcome(**json.loads(prior))
        directory = paths.runs_dir / run_id
        tree = Path(run["integration_worktree"] or ".")
        if (not run["integration_worktree"] or not tree.is_dir() or _integration_dir_reparse_error(directory)
                or (not run["base_commit"] and _non_git_worktree_error(Path(run["project_root"]), directory, tree))
                or is_reparse_or_symlink(tree) or expected_state_id in ("", "unknown")
                or _integration_state_id(directory, tree, git=bool(run["base_commit"])) != expected_state_id):
            raise ConflictError("integration_state_changed")
        logs = [r for r in ledger.list_integrations(run_id) if r["status"] == "merged"]
        now, jid = utc_now_iso(), uuid.uuid4().hex
        lease = (datetime.now(timezone.utc) + timedelta(seconds=30)).isoformat()
        with ledger._tx(immediate=True) as conn:
            tasks = ledger.list_tasks(run_id, _conn=conn)
            writers = _integrated_write_tasks(tasks, {r["task_id"] for r in logs})
            if (not logs or conn.execute(_ACTIVE_JOB, (run_id,)).fetchone()
                    or conn.execute("SELECT 1 FROM pending_merge WHERE run_id=?", (run_id,)).fetchone()
                    or any(t["access"] == "write" and t["state"] == "accepted" and not t["integrated"] for t in tasks)):
                raise ConflictError("integration_not_ready")
            if (any(not t["integrated"] or t["state"] != "accepted" or t["intent_stale"]
                    or t["last_intent_revision"] < run["last_stopping_intent_revision"] for t, _ in writers)
                    or expected_intent_revision not in (None, run["intent_revision"])
                    or expected_verify_gen != run["integration_verify_gen"]
                    or compute_spec_digest([b for _, b in writers]) != expected_spec_digest):
                raise ConflictError("integration_state_changed")
            tip = next((t for t, _ in writers if t["task_id"] == logs[-1]["task_id"]), None)
            if not tip or {t["task_id"] for t, _ in writers} != {r["task_id"] for r in logs}:
                raise ConflictError("integration_log_changed")
            batch = dict(task_id=tip["task_id"], revision=tip["revision"], attempt=tip["attempt"],
                         candidate_digest=compute_task_logged_state_digest(dict(tip, integrated=0)),
                         post_tip=expected_state_id, verify_scope="full")
            job = dict(conn.execute("""INSERT INTO integration_jobs(job_id,run_id,idempotency_key,payload_digest,
                receipt_json,mode,batch_json,intent_revision,requested_state_id,spec_digest,verify_gen,state,
                owner,lease_until,fence,created_at,updated_at)
                VALUES (?,?,?,?,'{}','verify_only',?,?,?,?,?,'verifying',?,?,1,?,?) RETURNING *""",
                (jid, run_id, idempotency_key, digest, json.dumps(batch), run["intent_revision"], expected_state_id,
                 expected_spec_digest, expected_verify_gen, uuid.uuid4().hex, lease, now, now)).fetchone())
            ledger._check_job(conn, job)
            ledger._record_context_change(conn, run_id=run_id, entity_kind="integration_job", entity_id=jid, change_kind="verifying")
        ledger._integration_job = job
        stop = Event()
        heartbeat = Thread(target=_renew, args=(ledger, job, stop), daemon=True)
        heartbeat.start()
        _wake(paths)
        try:
            for workers in (max_parallel_checks, 1):
                try:
                    result = integrate_batch(run_id, ledger=ledger, paths=paths, verify_without_new_merges=True,
                                             max_parallel_checks=workers, _locked=locked)
                except (TimeoutError, subprocess.TimeoutExpired) as exc:
                    result = IntegrationOutcome(verification_passed=False, verification_detail=str(exc),
                                                infrastructure_timeout=True)
                if not result.infrastructure_timeout or workers <= 1 or result.conflicts or result.verification_passed:
                    break
            receipt = json.dumps(asdict(result))
            state = "passed" if result.verification_passed else "failed"
            with ledger._tx(immediate=True) as conn:
                ledger._check_job(conn, job)
                if not conn.execute("""UPDATE integration_jobs SET state=?,receipt_json=?,updated_at=?,lease_until=NULL,
                        failure_kind=? WHERE job_id=? AND (?='failed' OR json_extract(batch_json,'$.verified_fence')=fence)""",
                        (state, receipt, utc_now_iso(), None if result.verification_passed else "verification_failed", jid, state)).rowcount:
                    raise ConflictError("integration_proof_missing")
                conn.execute("INSERT INTO decision_idempotency VALUES (?,?,?,?,?,?)", (run_id, idempotency_key, digest, jid, receipt, now))
                # Retire only failed checks superseded by a fenced full proof of this same merged revision.
                if result.verification_passed:
                    for old in conn.execute("""UPDATE integration_jobs SET state='cancelled',updated_at=?
                            WHERE run_id=? AND state='failed' AND failure_kind='verification_failed'
                            AND intent_revision=? AND json_extract(batch_json,'$.post_tip')=?
                            AND json_extract(batch_json,'$.task_id')=? AND json_extract(batch_json,'$.revision')=?
                            RETURNING job_id""", (utc_now_iso(), run_id, run["intent_revision"], expected_state_id,
                                                 tip["task_id"], tip["revision"])):
                        ledger._record_context_change(conn, run_id=run_id, entity_kind="integration_job",
                                                      entity_id=old[0], change_kind="cancelled")
                ledger._record_context_change(conn, run_id=run_id, entity_kind="integration_job", entity_id=jid, change_kind=state)
            return result
        except Exception as exc:
            ledger.transition_integration_job(job, "stale", failure_kind=str(exc)[:200])
            raise
        finally:
            stop.set()
            heartbeat.join()
            _wake(paths)


def integrate_batch(
    run_id: str,
    *,
    ledger: Ledger,
    paths: OhBrosPaths | None = None,
    max_parallel_checks: int = 4,
    parallel_hook: Callable[[Path, str, str], Any] | None = None,
    release_lock_during_verify: bool = False,
    verify_without_new_merges: bool = False,
    _locked: tuple[dict[str, Any], _RunLockHandle] | None = None,
) -> IntegrationOutcome:
    """Merge the ready frontier in one pass, then verify the final tree exactly once.

    When `parallel_hook` is given (e.g. cross-family blind review), it runs concurrently with the
    full integration verification and is joined before returning. Hook exceptions propagate only
    after the authoritative `integration_verifications` row and read-only `proof.json` are durable.
    Batch verification always uses the full-suite level (never affected-only).
    """
    paths = paths or resolve_paths()
    started = time.monotonic()
    waits = _integration_predecessors(ledger, run_id, started)
    with _run_phase_span(ledger, run_id, "integrate", started, waits_on=waits) as span:
        with (nullcontext(_locked) if _locked else _locked_run_handle(run_id, ledger, paths)) as (run, lock_handle):
            outcome = _drain(
                run,
                ledger,
                paths,
                max_parallel_checks=max_parallel_checks,
                forbid_new_merges=verify_without_new_merges,
                verify_without_new_merges=True,
                parallel_hook=parallel_hook,
                batch_mode=True,
                verify_scope="full",
                release_lock_during_verify=release_lock_during_verify,
                lock_handle=lock_handle,
            )
        if outcome.conflicts or outcome.verification_passed is False:
            span["outcome"] = "error"
        outcome.batch_mode = True
        outcome.verification_deferred = False
        return outcome


def _drain(
    run: dict[str, Any],
    ledger: Ledger,
    paths: OhBrosPaths,
    *,
    defer_verification: bool = False,
    max_parallel_checks: int = 4,
    verify_without_new_merges: bool = False,
    forbid_new_merges: bool = False,
    parallel_hook: Callable[[Path, str, str], Any] | None = None,
    batch_mode: bool = False,
    verify_scope: Literal["auto", "full", "incremental"] = "full",
    release_lock_during_verify: bool = False,
    lock_handle: _RunLockHandle | None = None,
) -> IntegrationOutcome:
    run_id = run["run_id"]
    project_root = Path(run["project_root"])
    run_dir = paths.runs_dir / run_id
    base = run.get("base_commit")
    outcome = IntegrationOutcome(integration_branch=run.get("integration_branch"),
                                 integration_worktree=run.get("integration_worktree"))
    attempted: set[str] = set()
    skipped = {row["task_id"] for row in ledger.list_integrations(run_id) if row["status"] == "skipped"}
    int_wt: Path | None = None
    if isinstance(ledger, Ledger):
        with ledger._tx() as conn:
            active = conn.execute(_ACTIVE_JOB, (run_id,)).fetchone()
            if conn.execute("SELECT 1 FROM pending_merge WHERE run_id=?", (run_id,)).fetchone():
                raise ConflictError("integration_job_in_flight")
            if active:
                if not forbid_new_merges or not ledger._integration_job:
                    raise ConflictError("integration_job_in_flight")
                ledger._check_job(conn, ledger._integration_job)
    if forbid_new_merges and (not outcome.integration_worktree or (run_dir / "integration" / _PENDING_GIT_MERGE_JOURNAL).exists()
            or any(t["state"] == "accepted" and t["access"] == "write" and not t["integrated"] for t in ledger.list_tasks(run_id))):
        raise ConflictError("integration_not_ready")
    if base:
        integration_log = ledger.list_integrations(run_id)
        prior_integration = bool(
            run.get("integration_worktree")
            or run.get("integration_branch")
            or any(row.get("status") == "merged" for row in integration_log)
        )
        if prior_integration:
            # Validate the integration worktree/branch/HEAD ancestry BEFORE hydration or signing a
            # proof, even when this batch has no pending merges.
            recovered_tasks: list[str] = []
            try:
                outcome.integration_branch, int_wt = _ensure_git_integration_env(
                    run, ledger=ledger, paths=paths, recovered_tasks=recovered_tasks
                )
            except (KeyError, OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                raise ValueError(
                    f"Integration environment validation failed before verification: {exc}"
                ) from exc
            outcome.integration_worktree = str(int_wt)
            for recovered_id in recovered_tasks:
                if recovered_id not in outcome.merged_tasks:
                    outcome.merged_tasks.append(recovered_id)
    while not forbid_new_merges:
        tasks = ledger.list_tasks(run_id)
        candidates = []
        satisfied = set()
        outcome.pending_deps_tasks = []
        for task in tasks:
            if task["state"] != TaskState.ACCEPTED.value:
                continue
            task_id = task["task_id"]
            if task["integrated"]:
                satisfied.add(task_id)
            elif TaskBrief.model_validate_json(task["brief_json"]).access == AccessMode.READ_ONLY:
                satisfied.add(task_id)
                if task_id not in skipped:
                    ledger.mark_task_integrated(run_id=run_id, task_id=task_id, status="skipped", detail="read_only")
                    skipped.add(task_id)
            elif task_id not in attempted:
                candidates.append(task)

        ready = []
        for task in candidates:
            task_id = task["task_id"]
            # Unknown / cancelled / unaccepted / unintegrated dependencies never satisfy the gate.
            if satisfied.issuperset(json.loads(task["depends_on_json"] or "[]")):
                ready.append(task)
            else:
                outcome.pending_deps_tasks.append(task_id)
        if not ready:
            break
        for task in ready:
            task_id = task["task_id"]
            attempted.add(task_id)
            try:
                if task["attempt"] and json.loads(task.get("result_json") or "{}").get("attempt") != task["attempt"]:
                    raise ValueError("Worker has no completed result for its current attempt.")
                if not task.get("worktree_path") or not Path(task["worktree_path"]).is_dir():
                    raise ValueError("Accepted write task has no worker workspace.")
                worker = Path(task["worktree_path"])
                if base:
                    _checked_worktree(worker, project_root)
                    if int_wt is None:
                        newly_recovered: list[str] = []
                        outcome.integration_branch, int_wt = _ensure_git_integration_env(
                            run, ledger=ledger, paths=paths, recovered_tasks=newly_recovered
                        )
                        outcome.integration_worktree = str(int_wt)
                        for recovered_id in newly_recovered:
                            if recovered_id not in outcome.merged_tasks:
                                outcome.merged_tasks.append(recovered_id)
                        if task_id in newly_recovered:
                            continue
                    task_base = task.get("base_commit_used") or base
                    expected_branch_ref = (
                        f"refs/heads/{outcome.integration_branch}"
                        if outcome.integration_branch
                        else None
                    )
                    conflict = _integrate_single_git_task(
                        task,
                        worker,
                        task_base,
                        int_wt,
                        run_dir,
                        ledger,
                        expected_branch_ref=expected_branch_ref,
                    )
                    if conflict:
                        outcome.conflicts.append(conflict)
                        continue
                else:
                    _integrate_non_git_task(task, worker, run_dir, ledger)
                    outcome.integration_worktree = str(run_dir / "integration" / "snapshot")
                outcome.merged_tasks.append(task_id)
            except _PostCommitLedgerError as exc:
                raise exc.original from exc
            except (KeyError, OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                conflict = _record_conflict(run_dir, task, ledger, str(exc))
                if isinstance(exc, _FileConflict):
                    conflict["conflicts"] = exc.conflicts
                outcome.conflicts.append(conflict)

    if defer_verification:
        # Fail-closed batch finalization: merge everything now, verify the final tree exactly once later.
        outcome.verification_deferred = True
        outcome.verification_runs_count = 0
        outcome.verification_passed = False
        outcome.verification_detail = "Verification deferred for batch finalization."
        if outcome.integration_worktree:
            dir_error = _integration_dir_reparse_error(run_dir)
            if dir_error is not None:
                outcome.verification_detail = dir_error
            else:
                state_id = _integration_state_id(run_dir, Path(outcome.integration_worktree), git=bool(base))
                _mark_verification_deferred(run_dir, run_id, state_id)
        return outcome

    # Retrying accept without a new tree must retain its last frozen verification result.
    verification_failure = run_dir / "integration" / "verification-failure.txt"
    blocked_by_conflicts = verify_without_new_merges and bool(outcome.conflicts)
    should_verify = (
        bool(outcome.integration_worktree)
        and not blocked_by_conflicts
        and (bool(outcome.merged_tasks) or verify_without_new_merges)
    )
    if should_verify and outcome.integration_worktree:
        _verify_integration(
            run,
            ledger,
            outcome,
            run_dir,
            paths=paths,
            max_parallel_checks=max_parallel_checks,
            parallel_hook=parallel_hook,
            batch_mode=batch_mode,
            verify_scope=verify_scope,
            release_lock_during_verify=release_lock_during_verify,
            lock_handle=lock_handle,
        )
    elif outcome.integration_worktree:
        dir_error = _integration_dir_reparse_error(run_dir)
        if dir_error is not None:
            outcome.verification_passed = False
            outcome.verification_detail = dir_error
        else:
            int_wt_path = Path(outcome.integration_worktree)
            current_state = _integration_state_id(run_dir, int_wt_path, git=bool(base))
            if _verification_deferred(run_dir):
                outcome.verification_passed = False
                outcome.verification_detail = "Verification deferred for batch finalization."
            marker_info = _read_verification_failure_marker(run_dir)
            if marker_info is not None and (marker_info[1] is None or marker_info[1] == current_state):
                outcome.verification_passed, outcome.verification_detail = False, marker_info[0]
            if outcome.verification_passed:
                try:
                    tasks_now = ledger.list_tasks(run_id)
                    merged_ids_now = {
                        str(r["task_id"])
                        for r in ledger.list_integrations(run_id)
                        if r.get("status") == "merged"
                    }
                    writers_now = _integrated_write_tasks(tasks_now, merged_ids_now)
                    _scoped_write_tasks(tasks_now, merged_ids_now)
                except ValueError as exc:
                    outcome.verification_passed = False
                    outcome.verification_detail = str(exc)
                else:
                    spec_digest = compute_spec_digest([b for _, b in writers_now])
                    proof_row = ledger.get_integration_verification(
                        run_id,
                        integration_state_id=current_state,
                        spec_digest=spec_digest,
                        verification_level="full",
                    )
                    if proof_row is not None and not bool(proof_row["passed"]):
                        outcome.verification_passed = False
                        outcome.verification_detail = str(
                            proof_row.get("detail") or "Integration verification failed"
                        )
    elif (dir_error := _integration_dir_reparse_error(run_dir)) is not None:
        outcome.verification_passed = False
        outcome.verification_detail = dir_error
    elif verification_failure.is_file():
        marker_info = _read_verification_failure_marker(run_dir)
        if marker_info is not None:
            outcome.verification_passed, outcome.verification_detail = False, marker_info[0]
    return outcome


def _remove_proof_file(proof_path: Path) -> None:
    try:
        if not is_reparse_or_symlink(proof_path) and proof_path.exists():
            os.chmod(proof_path, 0o644)
        proof_path.unlink(missing_ok=True)
    except OSError:
        pass


def _remove_own_proof_file(proof_path: Path, verify_gen: int) -> None:
    """Unlink `proof_path` only when it was written by this verifier generation.

    A verifier that lost the lock race must never delete a newer verifier's valid proof.
    """
    try:
        if is_reparse_or_symlink(proof_path) or not proof_path.is_file():
            return
        doc = json.loads(proof_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return
    if isinstance(doc, dict) and doc.get("verify_gen") == verify_gen:
        _remove_proof_file(proof_path)


def _hydration_manifest_allowed_reparse(run_dir: Path) -> set[str]:
    """Reparse-point relative paths explicitly recorded in `hydration_manifest.json`."""
    return set(_hydration_manifest_allowed_reparse_targets(run_dir).keys())


def _non_git_manifest_postimage_drift(
    run_dir: Path, int_wt: Path, *, require_manifest: bool = False
) -> list[str]:
    """Verify every file listed in `integration/manifest.json` matches its recorded `new_sha256`."""
    manifest_path = run_dir / "integration" / "manifest.json"
    try:
        if is_reparse_or_symlink(manifest_path):
            return ["<manifest-symlink>"]
    except OSError:
        return ["<manifest-unreadable>"]
    if not manifest_path.is_file():
        return ["<manifest-missing>"] if require_manifest else []
    try:
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return ["<manifest-unreadable>"]
    if not isinstance(data, dict) or not isinstance(data.get("files"), dict):
        return ["<manifest-corrupt>"]
    drift: list[str] = []
    for rel, info in data["files"].items():
        if not isinstance(rel, str) or not isinstance(info, dict) or "new_sha256" not in info:
            drift.append(f"{rel} (manifest postimage mismatch)")
            continue
        expected_sha = info.get("new_sha256")
        if expected_sha is not None and not isinstance(expected_sha, str):
            drift.append(f"{rel} (manifest postimage mismatch)")
            continue
        try:
            actual_sha = _sha256(_file_path(int_wt, rel))
        except (OSError, ValueError):
            drift.append(f"{rel} (manifest postimage mismatch)")
            continue
        if actual_sha != expected_sha:
            drift.append(f"{rel} (manifest postimage mismatch)")
    return sorted(drift)


def _non_git_unlisted_drift(run_dir: Path, int_wt: Path) -> list[str]:
    """Files the manifest does not list that drifted between the baseline and integration snapshot.

    Non-Git proofs must never vouch for a tree whose unlisted (dependency/baseline) files silently
    differ from the pre-dispatch baseline the tasks were built on.
    """
    baseline = run_dir / "baseline_snapshot"
    manifest_path = run_dir / "integration" / "manifest.json"
    if not baseline.is_dir():
        # Without the pre-dispatch baseline we cannot tell whether unlisted files drifted; never
        # report "no drift" for an unverifiable tree.
        return ["<baseline-snapshot-missing>"]
    listed: set[str] = set()
    if manifest_path.is_file():
        try:
            data = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return ["<manifest-unreadable>"]
        if isinstance(data, dict) and isinstance(data.get("files"), dict):
            listed = {str(rel) for rel in data["files"]}
        else:
            return ["<manifest-corrupt>"]
    baseline_hashes = snapshot_directory_hashes(baseline)
    snapshot_hashes = snapshot_directory_hashes(int_wt)
    # Hydration output is not candidate evidence: the stamp and `copied_env_files` only exist after
    # the pre-dispatch baseline was captured, so a second batch must still treat them as managed.
    hydration_managed = _hydration_manifest_copied_files(run_dir)
    allowed_reparse = _hydration_manifest_allowed_reparse_targets(run_dir)
    allowed_reparse_identities = _hydration_manifest_allowed_reparse_identities(run_dir)
    drift: list[str] = []
    for rel, digest in baseline_hashes.items():
        if (
            rel not in listed
            and snapshot_hashes.get(rel) != digest
            and not _is_hydration_generated(rel, hydration_managed)
        ):
            drift.append(rel)
    for rel in snapshot_hashes:
        if (
            rel not in listed
            and rel not in baseline_hashes
            and not _is_hydration_generated(rel, hydration_managed)
        ):
            drift.append(rel)
    # `snapshot_directory_hashes` ignores symlinks/junctions and `.git` dirs; fail closed on any
    # unapproved link or unlisted `.git` directory.
    drift.extend(
        _non_git_snapshot_symlinks(
            int_wt,
            allowed_reparse,
            listed=listed,
            allowed_reparse_identities=allowed_reparse_identities,
        )
    )
    return sorted(drift)


def _non_git_apply_unlisted_drift(
    run_dir: Path, project_root: Path, listed: set[str], *, restored: Mapping[str, str | None] | None = None,
) -> list[str]:
    """Unlisted dependency/baseline files that changed in the live project since the baseline.

    Applying the manifest would otherwise bless a main workspace whose dependency/baseline files no
    longer match what the integration snapshot was verified against.
    """
    baseline = run_dir / "baseline_snapshot"
    if not baseline.is_dir():
        raise ValueError(
            "Missing pre-dispatch baseline snapshot; cannot verify unlisted dependency drift before apply."
        )
    snapshot_exclude = list(load_project_contract(project_root).snapshot_exclude)
    baseline_hashes = snapshot_directory_hashes(baseline)
    project_hashes = snapshot_directory_hashes(project_root)
    # An interrupted apply can require recovery before the next write. Check the
    # workspace that the prepared rollback will restore without modifying it.
    if restored is not None:
        for rel, digest in restored.items():
            if digest is None:
                project_hashes.pop(rel, None)
            else:
                project_hashes[rel] = digest
    drift = [
        rel for rel, digest in baseline_hashes.items()
        if (
            rel not in listed
            and project_hashes.get(rel) != digest
            and not _baseline_excluded(rel, snapshot_exclude)
        )
    ]
    # A brand-new unlisted file (e.g. `settings_local.py` created after verification) is drift too:
    # it is not in the manifest and not in the baseline, so applying the snapshot would silently
    # bless a live workspace that differs from the verified tree.  Pre-existing untouched secret /
    # `snapshot_exclude` files were never in the baseline and are not drift.
    drift.extend(
        rel
        for rel in project_hashes
        if (
            rel not in listed
            and rel not in baseline_hashes
            and not _baseline_excluded(rel, snapshot_exclude)
        )
    )
    # `snapshot_directory_hashes` ignores links, so walk for newly added symlinks/junctions too.
    drift.extend(
        _new_unlisted_symlinks(
            project_root, baseline_hashes, listed, snapshot_exclude, run_dir=run_dir
        )
    )
    return sorted(set(drift))


def _raise_walk_error(exc: OSError) -> None:
    raise exc


def _is_real_python_venv(venv_dir: Path) -> bool:
    """True when `venv_dir` is an actual Python virtualenv whose scripts embed hardcoded paths."""
    return (
        (venv_dir / "pyvenv.cfg").is_file()
        or os.path.lexists(venv_dir / "Scripts" / "python.exe")
        or os.path.lexists(venv_dir / "Scripts" / "python")
        or os.path.lexists(venv_dir / "bin" / "python")
        or os.path.lexists(venv_dir / "bin" / "python3")
    )


def _copy_dir_strict_no_links(
    src_dir: Path,
    dst_dir: Path,
    *,
    worktree_root: Path | None = None,
    src_rel_prefix: str = "",
    allowed_reparse_targets: Mapping[str, str] | None = None,
    allowed_reparse_identities: Mapping[str, Mapping[str, Any]] | None = None,
    merge_missing: bool = False,
    created_links: dict[str, str] | None = None,
    created_identities: dict[str, dict[str, Any]] | None = None,
    _active_ancestors: frozenset[tuple[int, int]] = frozenset(),
    _dep_src_root: Path | None = None,
    _dep_dst_root: Path | None = None,
    _dep_rel_prefix: str | None = None,
    _pending_internal_links: list[tuple[str, Path, Path, Path]] | None = None,
) -> None:
    """Materialize an independent real copy of `src_dir` into `dst_dir`, failing closed on unapproved links or cycles."""
    if is_reparse_or_symlink(src_dir) or not src_dir.is_dir():
        raise RuntimeError(
            f"Refusing to copy non-directory or reparse source into isolated verification tree: {src_dir}"
        )
    st_root = os.lstat(src_dir)
    root_id = (int(st_root.st_dev), int(st_root.st_ino))
    if root_id in _active_ancestors:
        raise RuntimeError(f"Cycle detected while copying dependency directory: {src_dir}")
    active_base = _active_ancestors | {root_id}

    if os.path.lexists(dst_dir):
        if is_reparse_or_symlink(dst_dir) or not dst_dir.is_dir():
            raise RuntimeError(
                f"Refusing to copy dependency directory over non-directory or link destination: {dst_dir}"
            )
    else:
        dst_dir.mkdir(parents=True, exist_ok=True)

    prefix_clean = src_rel_prefix.rstrip("/")
    is_top_call = _dep_src_root is None
    dep_src_root = (_dep_src_root or src_dir).resolve()
    dep_dst_root = (_dep_dst_root or dst_dir).resolve()
    dep_rel_prefix = prefix_clean if _dep_rel_prefix is None else _dep_rel_prefix
    pending_links = _pending_internal_links if _pending_internal_links is not None else []

    def _wt_rel_for(src: Path) -> str:
        if worktree_root is None or not prefix_clean:
            return ""
        sub_rel = src.relative_to(src_dir).as_posix()
        return f"{prefix_clean}/{sub_rel}" if sub_rel and sub_rel != "." else prefix_clean

    def _dst_rel_for(dst: Path) -> str:
        if not dep_rel_prefix:
            return ""
        try:
            sub = (dst.parent.resolve() / dst.name).relative_to(dep_dst_root).as_posix()
        except (OSError, ValueError):
            return ""
        return f"{dep_rel_prefix}/{sub}" if sub and sub != "." else dep_rel_prefix

    def _materialize_nested_link(
        src: Path, dst: Path, ancestors: frozenset[tuple[int, int]]
    ) -> None:
        wt_rel = _wt_rel_for(src)
        if (
            worktree_root is None
            or not allowed_reparse_targets
            or not wt_rel
            or not _is_approved_reparse_link(
                worktree_root, wt_rel, allowed_reparse_targets, allowed_reparse_identities
            )
        ):
            raise RuntimeError(
                f"Unauthorized nested symlink/reparse entry inside copied dependency dir: {src}"
            )
        raw_target = os.readlink(src)
        clean_t = _strip_extended_fs_prefix(raw_target)
        t_path = Path(clean_t) if os.path.isabs(clean_t) else (src.parent / clean_t)
        if is_reparse_or_symlink(t_path):
            raise RuntimeError(
                f"Chained symlink/reparse target inside copied dependency dir: {src} -> {t_path}"
            )
        st_t = os.lstat(t_path)
        t_id = (int(st_t.st_dev), int(st_t.st_ino))
        if t_id in ancestors:
            raise RuntimeError(
                f"Cycle detected while materializing approved nested link: {src} -> {t_path}"
            )
        if stat.S_ISDIR(st_t.st_mode):
            next_prefix = wt_rel
            try:
                next_prefix = t_path.resolve().relative_to(worktree_root.resolve()).as_posix()
            except (OSError, ValueError):
                pass
            _copy_dir_strict_no_links(
                t_path,
                dst,
                worktree_root=worktree_root,
                src_rel_prefix=next_prefix,
                allowed_reparse_targets=allowed_reparse_targets,
                allowed_reparse_identities=allowed_reparse_identities,
                merge_missing=merge_missing,
                created_links=created_links,
                created_identities=created_identities,
                _active_ancestors=ancestors,
                _dep_src_root=dep_src_root,
                _dep_dst_root=dep_dst_root,
                _dep_rel_prefix=dep_rel_prefix,
                _pending_internal_links=pending_links,
            )
        elif stat.S_ISREG(st_t.st_mode):
            if merge_missing and os.path.lexists(dst):
                return
            dst.parent.mkdir(parents=True, exist_ok=True)
            recreated_link = False
            try:
                t_resolved = t_path.resolve()
                rel_in_dep = t_resolved.relative_to(dep_src_root)
            except (OSError, ValueError):
                rel_in_dep = None
            if rel_in_dep is not None and rel_in_dep.parts:
                dst_target = (dep_dst_root / rel_in_dep).resolve(strict=False)
                try:
                    dst_target.relative_to(dep_dst_root)
                    rel_link = os.path.relpath(dst_target, dst.parent.resolve())
                except (OSError, ValueError):
                    rel_link = None
                if rel_link and not os.path.isabs(rel_link):
                    try:
                        os.symlink(rel_link, dst)
                        recreated_link = True
                        pending_links.append((_dst_rel_for(dst), dst, dst_target, t_path))
                    except (OSError, NotImplementedError):
                        recreated_link = False
            if not recreated_link:
                shutil.copy2(t_path, dst)
        else:
            raise RuntimeError(
                f"Approved nested symlink target is neither regular file nor directory: {src} -> {t_path}"
            )

    dir_ancestors: dict[Path, frozenset[tuple[int, int]]] = {src_dir: active_base}
    for dirpath, dirnames, filenames in os.walk(src_dir, followlinks=False, onerror=_raise_walk_error):
        directory = Path(dirpath)
        cur_ancestors = dir_ancestors.get(directory, active_base)
        rel_dir = directory.relative_to(src_dir)
        target_dir = dst_dir / rel_dir
        if os.path.lexists(target_dir):
            if is_reparse_or_symlink(target_dir) or not target_dir.is_dir():
                raise RuntimeError(
                    f"Destination directory conflicts with existing non-directory or link: {target_dir}"
                )
        else:
            target_dir.mkdir(parents=True, exist_ok=True)
        for name in list(dirnames):
            src = directory / name
            dst = target_dir / name
            if is_reparse_or_symlink(src):
                dirnames.remove(name)
                _materialize_nested_link(src, dst, cur_ancestors)
                continue
            st_d = os.lstat(src)
            d_id = (int(st_d.st_dev), int(st_d.st_ino))
            if d_id in cur_ancestors:
                raise RuntimeError(f"Cycle detected while copying dependency directory: {src}")
            dir_ancestors[src] = cur_ancestors | {d_id}
            if os.path.lexists(dst):
                if is_reparse_or_symlink(dst) or not dst.is_dir():
                    raise RuntimeError(
                        f"Destination subdirectory conflicts with existing non-directory or link: {dst}"
                    )
            else:
                dst.mkdir(parents=True, exist_ok=True)
        for name in filenames:
            src = directory / name
            dst = target_dir / name
            if is_reparse_or_symlink(src):
                _materialize_nested_link(src, dst, cur_ancestors)
                continue
            if merge_missing and os.path.lexists(dst):
                continue
            shutil.copy2(src, dst)

    if is_top_call and pending_links:
        for link_rel, dst_link, dst_target, orig_t_path in pending_links:
            try:
                if is_reparse_or_symlink(dst_target) or not dst_target.is_file():
                    raise OSError("Internal link target missing or non-regular after dependency copy")
                st_dst_t = os.lstat(dst_target)
                norm_target = _norm_link_target(os.readlink(dst_link))
                target_real = _norm_link_target(os.path.realpath(dst_target))
            except OSError:
                dst_link.unlink(missing_ok=True)
                shutil.copy2(orig_t_path, dst_link)
                continue
            if created_links is not None and link_rel and norm_target:
                created_links[link_rel] = norm_target
            if created_identities is not None and link_rel and target_real:
                created_identities[link_rel] = {
                    "target_realpath": target_real,
                    "target_dev": int(st_dst_t.st_dev),
                    "target_ino": int(st_dst_t.st_ino),
                    "target_is_dir": False,
                }


@contextmanager
def _isolated_verify_worktree(
    *,
    int_wt_path: Path,
    project_root: Path,
    base_commit: str | None,
    expected_head: str | None,
    copied_env_files: set[str],
    allowed_reparse_targets: Mapping[str, str],
    allowed_reparse_identities: Mapping[str, Mapping[str, Any]] | None = None,
    contract: ProjectContract,
    verify_allowed_reparse_targets: dict[str, str] | None = None,
    verify_allowed_reparse_identities: dict[str, dict[str, Any]] | None = None,
) -> Iterator[Path]:
    """Snapshot `int_wt_path` into an isolated verification directory before `parallel_hook` starts.

    Prevents a concurrent `parallel_hook` from mutating source files OR live dependency directories
    while checks run and restoring them before join (TOCTOU poisoning of verification reads).
    All approved dependency directories are materialized as independent real copies (never re-linked
    to shared live directories), and any walk/copy/link error fails verification closed.
    """
    def _record_hydration_links(hy: Any) -> None:
        if verify_allowed_reparse_targets is not None:
            for raw_rel, target in getattr(hy, "allowed_reparse_targets", {}).items():
                clean = _clean_relative_path(raw_rel).rstrip("/")
                if (
                    clean
                    and not _has_dot_git_segment(clean)
                    and isinstance(target, str)
                    and target.strip()
                ):
                    verify_allowed_reparse_targets[clean] = _norm_link_target(target.strip())
        if verify_allowed_reparse_identities is not None:
            for raw_rel, raw_ident in getattr(hy, "allowed_reparse_target_identities", {}).items():
                clean = _clean_relative_path(raw_rel).rstrip("/")
                parsed = _parse_reparse_identity(raw_ident)
                if clean and not _has_dot_git_segment(clean) and parsed is not None:
                    verify_allowed_reparse_identities[clean] = parsed

    with TemporaryDirectory(prefix="oh-bros-verify-", ignore_cleanup_errors=True) as scratch:
        scratch_dir = Path(scratch).resolve()
        verify_wt = scratch_dir / "wt"
        git_worktree_added = False
        try:
            if base_commit and expected_head:
                _git(int_wt_path, "worktree", "add", "--detach", str(verify_wt), expected_head)
                git_worktree_added = True
                for rel in sorted(copied_env_files):
                    clean = _clean_relative_path(rel).rstrip("/")
                    if not clean or not _is_safe_repo_rel(clean):
                        continue
                    src = int_wt_path.joinpath(*clean.split("/"))
                    dst = verify_wt.joinpath(*clean.split("/"))
                    if not os.path.lexists(src):
                        continue
                    if is_reparse_or_symlink(src) or not src.is_file():
                        raise RuntimeError(
                            f"Refusing to copy redirected or non-file managed env artifact: {clean}"
                        )
                    if not os.path.lexists(dst):
                        dst.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copy2(src, dst)
                for env_name in _HYDRATION_DIRS:
                    src_env = int_wt_path / env_name
                    dst_env = verify_wt / env_name
                    if not os.path.lexists(src_env):
                        continue
                    dst_exists = os.path.lexists(dst_env)
                    if is_reparse_or_symlink(src_env):
                        if not _is_approved_reparse_link(
                            int_wt_path, env_name, allowed_reparse_targets, allowed_reparse_identities
                        ):
                            raise RuntimeError(
                                f"Unapproved reparse/symlink dependency dir in integration worktree: {env_name}"
                            )
                        raw_target = os.readlink(src_env)
                        clean_t = _strip_extended_fs_prefix(raw_target)
                        t_path = Path(clean_t) if os.path.isabs(clean_t) else (src_env.parent / clean_t)
                        _copy_dir_strict_no_links(
                            t_path,
                            dst_env,
                            worktree_root=int_wt_path,
                            src_rel_prefix=env_name,
                            allowed_reparse_targets=allowed_reparse_targets,
                            allowed_reparse_identities=allowed_reparse_identities,
                            merge_missing=dst_exists,
                            created_links=verify_allowed_reparse_targets,
                            created_identities=verify_allowed_reparse_identities,
                        )
                    elif env_name == ".venv" and src_env.is_dir():
                        has_stamp = (src_env / ".oh-bros-hydrate.stamp").is_file()
                        is_real_venv = _is_real_python_venv(src_env)
                        if (has_stamp or is_real_venv) and not _is_real_python_venv(dst_env):
                            hy = hydrate_workspace(
                                project_root=project_root,
                                work_dir=verify_wt,
                                read_only=False,
                                attempt_dir=scratch_dir / "hydration",
                                contract=contract,
                            )
                            if not hy.ok:
                                raise RuntimeError(
                                    f"Isolated verification worktree hydration failed: {hy.error}"
                                )
                            _record_hydration_links(hy)
                        if not is_real_venv and not os.path.lexists(dst_env):
                            _copy_dir_strict_no_links(
                                src_env,
                                dst_env,
                                worktree_root=int_wt_path,
                                src_rel_prefix=env_name,
                                allowed_reparse_targets=allowed_reparse_targets,
                                allowed_reparse_identities=allowed_reparse_identities,
                                merge_missing=False,
                                created_links=verify_allowed_reparse_targets,
                                created_identities=verify_allowed_reparse_identities,
                            )
                        elif not is_real_venv and (dst_exists or not has_stamp):
                            _copy_dir_strict_no_links(
                                src_env,
                                dst_env,
                                worktree_root=int_wt_path,
                                src_rel_prefix=env_name,
                                allowed_reparse_targets=allowed_reparse_targets,
                                allowed_reparse_identities=allowed_reparse_identities,
                                merge_missing=True,
                                created_links=verify_allowed_reparse_targets,
                                created_identities=verify_allowed_reparse_identities,
                            )
                    elif src_env.is_dir():
                        _copy_dir_strict_no_links(
                            src_env,
                            dst_env,
                            worktree_root=int_wt_path,
                            src_rel_prefix=env_name,
                            allowed_reparse_targets=allowed_reparse_targets,
                            allowed_reparse_identities=allowed_reparse_identities,
                            merge_missing=dst_exists,
                            created_links=verify_allowed_reparse_targets,
                            created_identities=verify_allowed_reparse_identities,
                        )
            else:
                verify_wt.mkdir(parents=True, exist_ok=True)
                src_venv = int_wt_path / ".venv"
                is_real_venv = (
                    src_venv.is_dir()
                    and not is_reparse_or_symlink(src_venv)
                    and _is_real_python_venv(src_venv)
                )
                hydrate_venv = (
                    not is_reparse_or_symlink(src_venv)
                    and ((src_venv / ".oh-bros-hydrate.stamp").is_file() or is_real_venv)
                )
                for dirpath, dirnames, filenames in os.walk(
                    int_wt_path, followlinks=False, onerror=_raise_walk_error
                ):
                    directory = Path(dirpath)
                    for name in list(dirnames):
                        src = directory / name
                        rel = src.relative_to(int_wt_path).as_posix()
                        clean_rel = _clean_git_status_rel(rel).rstrip("/")
                        dst = verify_wt.joinpath(*rel.split("/"))
                        if hydrate_venv and rel == ".venv":
                            dirnames.remove(name)
                            continue
                        if is_reparse_or_symlink(src):
                            dirnames.remove(name)
                            if not _is_approved_reparse_link(
                                int_wt_path,
                                clean_rel,
                                allowed_reparse_targets,
                                allowed_reparse_identities,
                            ):
                                raise RuntimeError(
                                    f"Unapproved symlink/reparse directory in integration snapshot: {rel}"
                                )
                            raw_target = os.readlink(src)
                            clean_t = _strip_extended_fs_prefix(raw_target)
                            t_path = Path(clean_t) if os.path.isabs(clean_t) else (src.parent / clean_t)
                            _copy_dir_strict_no_links(
                                t_path,
                                dst,
                                worktree_root=int_wt_path,
                                src_rel_prefix=clean_rel,
                                allowed_reparse_targets=allowed_reparse_targets,
                                allowed_reparse_identities=allowed_reparse_identities,
                                created_links=verify_allowed_reparse_targets,
                                created_identities=verify_allowed_reparse_identities,
                            )
                            continue
                        if rel in _HYDRATION_DIRS:
                            dirnames.remove(name)
                            _copy_dir_strict_no_links(
                                src,
                                dst,
                                worktree_root=int_wt_path,
                                src_rel_prefix=clean_rel,
                                allowed_reparse_targets=allowed_reparse_targets,
                                allowed_reparse_identities=allowed_reparse_identities,
                                created_links=verify_allowed_reparse_targets,
                                created_identities=verify_allowed_reparse_identities,
                            )
                            continue
                        dst.mkdir(parents=True, exist_ok=True)
                    for name in filenames:
                        src = directory / name
                        rel = src.relative_to(int_wt_path).as_posix()
                        clean_rel = _clean_git_status_rel(rel).rstrip("/")
                        dst = verify_wt.joinpath(*rel.split("/"))
                        dst.parent.mkdir(parents=True, exist_ok=True)
                        if is_reparse_or_symlink(src):
                            if not _is_approved_reparse_link(
                                int_wt_path,
                                clean_rel,
                                allowed_reparse_targets,
                                allowed_reparse_identities,
                            ):
                                raise RuntimeError(
                                    f"Unapproved symlink/reparse file in integration snapshot: {rel}"
                                )
                            raw_target = os.readlink(src)
                            clean_t = _strip_extended_fs_prefix(raw_target)
                            t_path = Path(clean_t) if os.path.isabs(clean_t) else (src.parent / clean_t)
                            if is_reparse_or_symlink(t_path) or not t_path.is_file():
                                raise RuntimeError(
                                    f"Approved symlink target is not a regular file: {rel} -> {t_path}"
                                )
                            shutil.copy2(t_path, dst)
                        else:
                            shutil.copy2(src, dst)
                if hydrate_venv:
                    hy = hydrate_workspace(
                        project_root=project_root,
                        work_dir=verify_wt,
                        read_only=False,
                        attempt_dir=scratch_dir / "hydration",
                        contract=contract,
                    )
                    if not hy.ok:
                        raise RuntimeError(
                            f"Isolated verification snapshot hydration failed: {hy.error}"
                        )
                    _record_hydration_links(hy)
                    if not is_real_venv and not os.path.lexists(verify_wt / ".venv") and src_venv.is_dir():
                        _copy_dir_strict_no_links(
                            src_venv,
                            verify_wt / ".venv",
                            worktree_root=int_wt_path,
                            src_rel_prefix=".venv",
                            allowed_reparse_targets=allowed_reparse_targets,
                            allowed_reparse_identities=allowed_reparse_identities,
                            created_links=verify_allowed_reparse_targets,
                            created_identities=verify_allowed_reparse_identities,
                        )
            yield verify_wt
        finally:
            if git_worktree_added:
                try:
                    _git(int_wt_path, "worktree", "remove", "--force", str(verify_wt))
                except (OSError, RuntimeError, subprocess.TimeoutExpired):
                    pass
                try:
                    _git(int_wt_path, "worktree", "prune")
                except (OSError, RuntimeError, subprocess.TimeoutExpired):
                    pass


_PATH_LIST_ENV_KEYS = frozenset(
    {"PATH", "PYTHONPATH", "NODE_PATH", "LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH", "PKG_CONFIG_PATH"}
)


def _remap_env_for_verify_worktree(
    extra_env: Mapping[str, str] | None,
    *,
    int_wt: Path,
    verify_wt: Path,
) -> dict[str, str] | None:
    """Remap env path values pointing at/under `int_wt` to the corresponding path under `verify_wt`."""
    if not extra_env or verify_wt == int_wt:
        return dict(extra_env) if extra_env else None
    src_bases: list[str] = []
    for cand in (int_wt, int_wt.resolve()):
        norm = os.path.normpath(str(cand))
        if norm not in src_bases:
            src_bases.append(norm)
    dst_base = os.path.normpath(str(verify_wt.resolve()))

    def _remap_one(entry: str) -> str:
        if not entry:
            return entry
        norm_entry = os.path.normpath(entry)
        entry_cf = os.path.normcase(norm_entry)
        for base in src_bases:
            base_cf = os.path.normcase(base)
            if entry_cf == base_cf:
                return dst_base
            prefix_cf = base_cf if base_cf.endswith(os.path.normcase(os.sep)) else (
                base_cf + os.path.normcase(os.sep)
            )
            if entry_cf.startswith(prefix_cf):
                rel = norm_entry[len(prefix_cf) :]
                return os.path.normpath(os.path.join(dst_base, rel))
        return entry

    out: dict[str, str] = {}
    for key, val in extra_env.items():
        if key.upper() in _PATH_LIST_ENV_KEYS:
            out[key] = os.pathsep.join(_remap_one(seg) for seg in val.split(os.pathsep))
        else:
            out[key] = _remap_one(val)
    return out


# ── Verification speedup: quote-aware dedup, pytest file-union buckets, incremental pruning ─────

_UV_RUN_FILLER = frozenset({"--frozen", "--extra", "dev"})
# Rebuilding a union command is only safe when every token survives a plain space join unchanged.
_SHELL_SAFE_TOKEN_RE = re.compile(r"^[A-Za-z0-9_@%+=:,./\\-]+$")
_SAFE_PYTEST_FLAG_RE = re.compile(
    r"^(?:-q|--quiet|-v|--verbose|--no-header|--tb=[A-Za-z0-9_]+|-r[A-Za-z0-9]+|--color=(?:yes|no|auto))$"
)
_PYTHON_LAUNCHER_RE = re.compile(r"^(?:python[0-9.]*|py)$")
_BUCKET_CHECK_PREFIX = "__integration_union_"


@dataclass(frozen=True)
class _PytestUnion:
    prefix: tuple[str, ...]
    flags: tuple[str, ...]
    files: tuple[str, ...]


@dataclass
class _CheckAliasGroup:
    key: tuple[Any, ...]
    rep: AcceptanceCriterion
    mode: CheckMode
    aliases: list[tuple[str, str]]


def _canonicalize_check_command(cmd: str) -> tuple[str, ...]:
    """Quote-aware command identity: whitespace INSIDE quotes stays significant (`'a b'` != `'a  b'`).

    `uv run [--frozen] [--extra dev] pytest ...` is normalized to `uv run pytest ...` only when every
    token between `uv run` and `pytest` is filler; anything else keeps its literal tokens.
    """
    raw = cmd.strip()
    if not raw:
        return ("",)
    # `hydrate.py` executes multiline commands line-by-line; `shlex.split` folds `\n` like a space.
    if "\n" in raw or "\r" in raw:
        return (raw,)
    try:
        tokens = shlex.split(raw, posix=(sys.platform != "win32"))
    except ValueError:
        return (raw,)
    if not tokens:
        return ("",)
    if len(tokens) >= 3 and tokens[0] == "uv" and tokens[1] == "run":
        index = 2
        while index < len(tokens) and tokens[index] in _UV_RUN_FILLER:
            index += 1
        if index < len(tokens) and tokens[index] == "pytest":
            tokens = [*tokens[:2], *tokens[index:]]
    return tuple(tokens)


def _normalize_test_file(token: str) -> str | None:
    """Conservative repo-relative `*.py` test file token (no filters, globs, traversals or absolutes)."""
    clean = token.replace("\\", "/")
    while clean.startswith("./"):
        clean = clean[2:]
    if (
        not clean
        or clean.startswith("/")
        or ":" in clean
        or "::" in clean
        or re.search(r"[*?\[\]]", clean)
        or not clean.lower().endswith(".py")
    ):
        return None
    if any(part in ("", ".", "..") for part in clean.split("/")):
        return None
    return clean


def _parse_pytest_file_union(cmd: str) -> _PytestUnion | None:
    """Parse a clean whole-file pytest invocation; `None` for filters, node ids or unknown flags."""
    # Multiline commands run as sequential shell commands, never as one pytest invocation.
    if "\n" in cmd or "\r" in cmd:
        return None
    try:
        tokens = shlex.split(cmd.strip(), posix=(sys.platform != "win32"))
    except ValueError:
        return None
    if not tokens or any(_SHELL_SAFE_TOKEN_RE.match(token) is None for token in tokens):
        return None
    if tokens[0] == "pytest":
        index = 1
    elif len(tokens) >= 3 and tokens[0] == "uv" and tokens[1] == "run":
        index = 2
        while index < len(tokens) and tokens[index] in _UV_RUN_FILLER:
            index += 1
        if index >= len(tokens) or tokens[index] != "pytest":
            return None
        index += 1
    elif (
        len(tokens) >= 3
        and _PYTHON_LAUNCHER_RE.match(tokens[0]) is not None
        and tokens[1] == "-m"
        and tokens[2] == "pytest"
    ):
        index = 3
    else:
        return None
    prefix = tuple(tokens[:index])
    flags: list[str] = []
    files: list[str] = []
    for token in tokens[index:]:
        if token.startswith("-"):
            if _SAFE_PYTEST_FLAG_RE.match(token) is None:
                return None
            flags.append(token)
            continue
        clean = _normalize_test_file(token)
        if clean is None:
            return None
        if clean not in files:
            files.append(clean)
    if not files:
        return None
    return _PytestUnion(prefix=prefix, flags=tuple(flags), files=tuple(files))


def _dunder_test_disabled(statements: list[ast.stmt], *, attributes: bool) -> bool:
    """True when a `__test__` assignment disables collection (anything but a literal `True`)."""
    for stmt in statements:
        targets: list[ast.expr]
        value: ast.expr | None
        if isinstance(stmt, ast.Assign):
            targets, value = stmt.targets, stmt.value
        elif isinstance(stmt, ast.AnnAssign):
            targets, value = [stmt.target], stmt.value
        else:
            continue
        for target in targets:
            if isinstance(target, ast.Name) and target.id == "__test__":
                if not (isinstance(value, ast.Constant) and value.value is True):
                    return True
            elif attributes and isinstance(target, ast.Attribute) and target.attr == "__test__":
                # `test_fn.__test__ = False` / `TestFoo.__test__ = False`: reject conservatively.
                return True
    return False


def _file_has_static_pytest_item(path: Path) -> bool:
    """True only when a test file statically declares an unconditional pytest item.

    Missing/unreadable/non-Python files, helper-only modules, conditionally guarded tests,
    `__test__`-disabled modules/classes and `Test*` classes with an `__init__` are rejected so they
    are never absorbed into a multi-file pytest bucket that could mask a standalone zero-test exit code (5).
    """
    try:
        tree = ast.parse(path.read_text(encoding="utf-8", errors="replace"))
    except (OSError, SyntaxError, ValueError):
        return False
    if _dunder_test_disabled(tree.body, attributes=True):
        return False
    testcase_names = {"TestCase"}
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.module == "unittest":
            for alias in node.names:
                if alias.name == "TestCase":
                    testcase_names.add(alias.asname or alias.name)
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if node.name.startswith("test_"):
                return True
            continue
        if not isinstance(node, ast.ClassDef):
            continue
        if _dunder_test_disabled(node.body, attributes=True):
            continue
        unittest_case = any(
            (isinstance(base, ast.Attribute) and base.attr == "TestCase")
            or (isinstance(base, ast.Name) and base.id in testcase_names)
            for base in node.bases
        )
        has_test_method = any(
            isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef))
            and child.name.startswith("test_")
            for child in node.body
        )
        if not has_test_method:
            continue
        if unittest_case:
            return True
        has_init = any(
            isinstance(child, ast.FunctionDef) and child.name == "__init__" for child in node.body
        )
        if node.name.startswith("Test") and not has_init:
            return True
    return False


def _dedupe_checks(checks: list[AcceptanceCriterion]) -> list[_CheckAliasGroup]:
    """Group identical `(canonical tokens, effective mode, kind)` checks while retaining every alias."""
    groups: dict[tuple[Any, ...], _CheckAliasGroup] = {}
    for index, ac in enumerate(checks):
        cmd = (ac.check or "").strip()
        mode = resolve_check_mode(ac.id, ac.mode)
        key: tuple[Any, ...] = (
            ("", index, ac.id) if not cmd else (_canonicalize_check_command(cmd), mode, ac.kind or "")
        )
        group = groups.get(key)
        if group is None:
            groups[key] = _CheckAliasGroup(key=key, rep=ac, mode=mode, aliases=[(ac.id, cmd)])
        elif (ac.id, cmd) not in group.aliases:
            group.aliases.append((ac.id, cmd))
    return list(groups.values())


def _incremental_prune(
    checks: list[AcceptanceCriterion],
    plan: AffectedTestsPlan | None,
    *,
    protected_ids: frozenset[str] = frozenset(),
) -> tuple[list[AcceptanceCriterion], bool]:
    """Prune eligible `must_pass` whole-file pytest checks to the affected-test subset.

    `protected_ids` (project path gates) are never pruned or rewritten: a gate that only runs an
    unaffected test file must still execute, otherwise incremental verification silently drops it.
    """
    if plan is None or plan.mode != "affected" or not plan.selected_tests:
        return list(checks), False
    selected = {
        clean for item in plan.selected_tests if (clean := _normalize_test_file(str(item))) is not None
    }
    if not selected:
        return list(checks), False
    pruned: list[AcceptanceCriterion] = []
    omitted = False
    for ac in checks:
        if ac.id in protected_ids:
            pruned.append(ac)
            continue
        if resolve_check_mode(ac.id, ac.mode) != "must_pass":
            pruned.append(ac)
            continue
        union = _parse_pytest_file_union(ac.check or "")
        if union is None:
            pruned.append(ac)
            continue
        kept = [rel for rel in union.files if rel in selected]
        if not kept:
            omitted = True
            continue
        if len(kept) != len(union.files):
            omitted = True
            pruned.append(ac.model_copy(update={"check": " ".join([*union.prefix, *union.flags, *kept])}))
        else:
            pruned.append(ac)
    return pruned, omitted


def _select_incremental_plan(
    *,
    verify_scope: Literal["auto", "full", "incremental"],
    batch_mode: bool,
    base: str | None,
    int_wt_path: Path,
    changed_files: list[str],
) -> AffectedTestsPlan | None:
    """Best-effort affected-test plan; any failure degrades to `None` (full suite, fail-high)."""
    if batch_mode or verify_scope == "full":
        return None
    diff_text = ""
    if base:
        try:
            diff_text = _git(int_wt_path, "diff", base, "HEAD", "--")[:256 * 1024].decode(
                "utf-8", errors="replace"
            )
        except (OSError, RuntimeError, subprocess.TimeoutExpired):
            return None
    try:
        return select_affected_tests(
            project_root=int_wt_path, changed_files=changed_files, diff_text=diff_text
        )
    except (OSError, RuntimeError, ValueError):
        return None


def _merge_verification_summaries(
    summaries: list[VerificationSummary], checks: list[VerificationCheckResult]
) -> VerificationSummary:
    """Combine per-invocation summaries, recomputing `all_passed` exactly like the verifier does."""
    merged = VerificationSummary(checks=checks)
    for summary in summaries:
        for name in (
            "preexisting_failures",
            "newly_failed_cases",
            "tampered_files",
            "hidden_added_files",
            "cleaned_artifacts",
            "unrestored_artifacts",
            "overlay_errors",
            "diagnostics",
        ):
            target = getattr(merged, name)
            for item in getattr(summary, name):
                if item not in target:
                    target.append(item)
        merged.test_tampering_detected = (
            merged.test_tampering_detected or summary.test_tampering_detected
        )
        merged.parallel_workers = max(merged.parallel_workers, summary.parallel_workers)
        merged.wall_clock_s += summary.wall_clock_s
        merged.sum_check_s += summary.sum_check_s
    merged.all_passed = (
        not merged.test_tampering_detected
        and not merged.overlay_errors
        and not merged.unrestored_artifacts
        and all(check.passed for check in checks)
    )
    return merged


def _run_checks_with_speedup(
    checks: list[AcceptanceCriterion],
    *,
    work_dir: Path,
    project_root: Path,
    contract: ProjectContract,
    freeze_dir: Path | None,
    baseline_map: dict[str, dict[str, object]],
    extra_env: dict[str, str] | None,
    max_parallel_checks: int,
    allow_frozen_path_updates: Sequence[str] = (),
) -> VerificationSummary:
    """Dedupe identical commands, bucket clean `must_pass` pytest files, then fan results back out."""

    def _execute(
        subset: list[AcceptanceCriterion], *, parallel: int
    ) -> VerificationSummary:
        return verify_with_frozen_overlay(
            work_dir=work_dir,
            project_root=project_root,
            checks=subset,
            contract=contract,
            freeze_dir=freeze_dir,
            allow_frozen_path_updates=allow_frozen_path_updates,
            baseline_map=baseline_map,
            extra_env=extra_env,
            max_parallel_checks=parallel,
        )

    groups = _dedupe_checks(checks)
    bucketable: dict[int, _PytestUnion] = {}
    grouped_files: dict[tuple[tuple[str, ...], tuple[str, ...]], list[str]] = {}
    for index, group in enumerate(groups):
        if group.mode != "must_pass":
            continue
        union = _parse_pytest_file_union(group.rep.check or "")
        if union is None:
            continue
        if not all(_file_has_static_pytest_item(work_dir / rel) for rel in union.files):
            # Keep non-static/empty files standalone so pytest alone reports its real exit code.
            continue
        bucketable[index] = union
        files = grouped_files.setdefault((union.prefix, union.flags), [])
        for rel in union.files:
            if rel not in files:
                files.append(rel)

    limit = max(1, int(max_parallel_checks))
    chunk_files: dict[str, list[str]] = {}
    chunk_key: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {}
    for bucket_key, files in grouped_files.items():
        count = min(limit, len(files))
        base_size, extra = divmod(len(files), count)
        start = 0
        for position in range(count):
            size = base_size + (1 if position < extra else 0)
            chunk = files[start:start + size]
            start += size
            if not chunk:
                continue
            check_id = f"{_BUCKET_CHECK_PREFIX}{len(chunk_files)}"
            chunk_files[check_id] = chunk
            chunk_key[check_id] = bucket_key

    group_buckets: dict[int, list[str]] = {index: [] for index in bucketable}
    for index, union in bucketable.items():
        owned = set(union.files)
        for check_id, files in chunk_files.items():
            if owned.intersection(files):
                group_buckets[index].append(check_id)

    bucket_checks = [
        AcceptanceCriterion(
            id=check_id,
            text="",
            check=" ".join([*chunk_key[check_id][0], *chunk_key[check_id][1], *files]),
            mode="must_pass",
            kind="behavioral",
        )
        for check_id, files in chunk_files.items()
    ]
    plain_checks = [group.rep for index, group in enumerate(groups) if index not in bucketable]
    execution_checks = [*bucket_checks, *plain_checks]
    summaries = [_execute(execution_checks, parallel=max_parallel_checks)]
    by_id = {check.id: check for check in summaries[0].checks}

    failed_buckets = {
        check_id
        for check_id in chunk_files
        if (result := by_id.get(check_id)) is None
        or result.passed is not True
        or result.exit_code != 0
    }
    rerun_groups = sorted(
        index
        for index, check_ids in group_buckets.items()
        if any(check_id in failed_buckets for check_id in check_ids)
    )
    rerun_results: dict[str, VerificationCheckResult] = {}
    if rerun_groups:
        rerun_checks = [groups[index].rep for index in rerun_groups]
        summaries.append(_execute(rerun_checks, parallel=max_parallel_checks))
        rerun_results = {check.id: check for check in summaries[-1].checks}

    expanded: list[VerificationCheckResult] = []
    for index, group in enumerate(groups):
        if index in bucketable and index not in rerun_groups:
            for alias_id, alias_cmd in group.aliases:
                expanded.append(
                    VerificationCheckResult(
                        id=alias_id,
                        cmd=alias_cmd,
                        exit_code=0,
                        passed=True,
                        mode=group.mode,
                        kind=group.rep.kind or "",
                    )
                )
            continue
        result = (
            rerun_results.get(group.rep.id)
            if index in bucketable
            else by_id.get(group.rep.id)
        )
        if result is None:
            result = VerificationCheckResult(
                id=group.rep.id,
                cmd=(group.rep.check or "").strip(),
                exit_code=1,
                passed=False,
                mode=group.mode,
                kind=group.rep.kind or "",
                excerpt="check result missing from verification summary",
            )
        for alias_id, alias_cmd in group.aliases:
            expanded.append(result.model_copy(update={"id": alias_id, "cmd": alias_cmd}))
    return _merge_verification_summaries(summaries, expanded)


def _binding_plugins() -> list[tuple[str, str, str]]:
    return [(p.name, p.value, p.dist.version if p.dist else "") for p in importlib.metadata.entry_points(group="pytest11")]


def _worktree_path_pattern(work_dir: Path) -> re.Pattern[str] | None:
    """Compile a regex matching exact worktree path prefixes for binding canonicalization."""
    raw_bases: list[str] = []
    for base_path in (work_dir.resolve(), work_dir):
        for variant in (str(base_path), os.path.normpath(str(base_path))):
            clean = variant.rstrip("/\\")
            if not clean:
                continue
            for slash_variant in (clean, clean.replace("\\", "/")):
                if slash_variant not in raw_bases:
                    raw_bases.append(slash_variant)
    case_insensitive = os.name == "nt" or sys.platform == "win32"
    seen_keys: set[str] = set()
    prefixes: list[str] = []
    for candidate in sorted(raw_bases, key=len, reverse=True):
        key = candidate.casefold() if case_insensitive else candidate
        if key not in seen_keys:
            seen_keys.add(key)
            prefixes.append(candidate)
    if not prefixes:
        return None
    sep_esc = re.escape(os.pathsep)
    alt = "|".join(re.escape(p) for p in prefixes)
    return re.compile(
        "(?:^|(?<=[" + sep_esc + r"""\s"'=]))(?:""" + alt + ")(?=$|[/\\\\" + sep_esc + r"""\s"'])""",
        re.IGNORECASE if case_insensitive else 0,
    )


def _canonical_binding_env(
    work_dir: Path,
    project_root: Path,
    contract: ProjectContract,
    extra_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build verification env and canonicalize exact worktree path prefixes to `<WORKTREE>`."""
    env = build_isolated_env(work_dir=work_dir, project_root=project_root)
    env.update(effective_allowlist_env(project_root, contract.verification.env_allowlist, extra_env))
    env.update(extra_env or {})
    pattern = _worktree_path_pattern(work_dir)
    if pattern is None:
        return env
    return {k: pattern.sub("<WORKTREE>", v) for k, v in env.items()}


def _canonical_pyvenv_cfg_sha256(work_dir: Path) -> str | None:
    """Hash `.venv/pyvenv.cfg` after canonicalizing worktree paths and worktree-derived `prompt`."""
    cfg = work_dir / ".venv" / "pyvenv.cfg"
    if not cfg.is_file():
        return _sha256(cfg)
    try:
        text = cfg.read_bytes().decode("utf-8")
    except (OSError, UnicodeDecodeError):
        return _sha256(cfg)
    pattern = _worktree_path_pattern(work_dir)
    case_insensitive = os.name == "nt" or sys.platform == "win32"
    wt_names = {
        (name.casefold() if case_insensitive else name)
        for name in (work_dir.name, work_dir.resolve().name)
        if name
    }
    canonical_lines: list[str] = []
    for line in text.splitlines(keepends=True):
        body = line.rstrip("\r\n")
        ending = line[len(body):]
        if pattern is not None:
            body = pattern.sub("<WORKTREE>", body)
        if "=" in body:
            key, _, val = body.partition("=")
            if key.strip().lower() == "prompt":
                val_stripped = val.strip()
                unquoted = (
                    val_stripped[1:-1]
                    if len(val_stripped) >= 2
                    and val_stripped[0] == val_stripped[-1]
                    and val_stripped[0] in ("'", '"')
                    else val_stripped
                )
                cmp_val = unquoted.casefold() if case_insensitive else unquoted
                if "<WORKTREE>" in val_stripped or cmp_val in wt_names:
                    body = "prompt = <WORKTREE_PROMPT>"
        canonical_lines.append(body + ending)
    return hashlib.sha256("".join(canonical_lines).encode("utf-8")).hexdigest()


def _binding_lockfiles(work_dir: Path) -> dict[str, str | None]:
    return {
        **{name: _sha256(work_dir / name) for name in BASELINE_LOCKFILES},
        ".venv/pyvenv.cfg": _canonical_pyvenv_cfg_sha256(work_dir),
    }


_CHECK_NONDETERMINISTIC_RE = re.compile(
    r"(?<![A-Za-z])(?:races?|racy|flak(?:y|iness|ed|ing)|intermittent|non[-_ ]?determin\w*|random\w*)(?![A-Za-z])"
    r"|竞态|偶发|不稳定|随机",
    re.I,
)


def _binding_tree(
    root: Path | None,
    *,
    workspace: bool = False,
    targets: Mapping[str, str] | None = None,
    identities: Mapping[str, Mapping[str, Any]] | None = None,
    git: bool = False,
) -> str:
    entries = []
    if root is not None:
        if is_reparse_or_symlink(root) or not root.is_dir():
            raise ValueError("Invalid verification root")
        for parent, dirs, files in os.walk(root, onerror=_raise_walk_error):
            for name in [*dirs, *files]:
                path = Path(parent) / name
                rel = path.relative_to(root).as_posix()
                if is_reparse_or_symlink(path):
                    if not _is_approved_reparse_link(root, rel, targets or {}, identities):
                        raise ValueError(f"Unapproved verification link: {rel}")
                    is_dir_entry = name in dirs
                    if is_dir_entry:
                        dirs.remove(name)
                    if not (workspace and is_dir_entry and rel in snapshot_evidence.ENV_MANAGED_DIRS):
                        entries.append((rel, 0, _readlink_or_marker(path)))
                elif name in dirs:
                    if workspace and name in snapshot_evidence.ENV_MANAGED_DIRS | {"__pycache__", ".pytest_cache", ".ruff_cache", ".mypy_cache"}:
                        dirs.remove(name)
                else:
                    mode = path.stat().st_mode
                    if not stat.S_ISREG(mode) or not (digest := _sha256(path)):
                        raise ValueError(f"Invalid verification input: {rel}")
                    if workspace and git and rel == ".git":
                        with path.open("rb") as fh:
                            if fh.read(7) == b"gitdir:":
                                continue
                    entries.append((rel, mode, digest))
    return _full_digest(sorted(entries))


def _verify_integration(
    run: dict[str, Any],
    ledger: Ledger,
    outcome: IntegrationOutcome,
    run_dir: Path,
    *,
    paths: OhBrosPaths | None = None,
    max_parallel_checks: int = 4,
    parallel_hook: Callable[[Path, str, str], Any] | None = None,
    batch_mode: bool = False,
    verify_scope: Literal["auto", "full", "incremental"] = "full",
    release_lock_during_verify: bool = False,
    lock_handle: _RunLockHandle | None = None,
) -> None:
    """Run ONE authoritative integration verification pass (optionally overlapped with a review hook).

    The passing ledger row / `proof.json` / failure-marker cleanup happen only after BOTH verification
    and the optional `parallel_hook` completed without raising.  A failing hook or verification never
    leaves a passing proof behind, and a failed `proof.json` write rolls the ledger row back.
    """
    run_id = run["run_id"]
    project_root = Path(run["project_root"])
    base = run.get("base_commit")
    # Monotonic CAS fence: every proof write below must carry this generation, so a stale verifier
    # that lost the lock race can never overwrite a newer state's verification.
    verify_gen = ledger.bump_integration_verify_gen(run_id)
    assert outcome.integration_worktree is not None
    int_wt_path = Path(outcome.integration_worktree)
    unreadable_contract = compute_contract_sha256(project_root) == "unreadable"
    contract = ProjectContract() if unreadable_contract else load_project_contract(project_root)
    tasks = ledger.list_tasks(run_id)
    merged_log_ids = {
        str(r["task_id"]) for r in ledger.list_integrations(run_id) if r.get("status") == "merged"
    }
    state_id = _integration_state_id(run_dir, int_wt_path, git=bool(base))
    outcome.verification_runs_count = 0
    verification_failure = run_dir / "integration" / "verification-failure.txt"
    proof_path = run_dir / "integration" / "proof.json"
    brief_corrupt_error: str | None = None
    try:
        integrated_writers = _integrated_write_tasks(tasks, merged_log_ids)
        _scoped_write_tasks(tasks, merged_log_ids)
    except ValueError as exc:
        integrated_writers = []
        brief_corrupt_error = str(exc)
    spec_digest = (
        compute_spec_digest([brief for _, brief in integrated_writers])
        if brief_corrupt_error is None
        else "corrupt-brief"
    )
    if (job := getattr(ledger, "_integration_job", None)) and job["mode"] == "verify_only":
        batch_mode = True
        if state_id != job["requested_state_id"] or spec_digest != job["spec_digest"]:
            raise ConflictError("integration_state_changed")

    # Reject a redirected or non-isolated integration directory BEFORE touching ANY file inside
    # `run_dir / "integration"`: a symlink/junction target must never receive deferred/failure
    # markers or have an existing file unlinked as `proof.json`.
    isolation_error = (
        _integration_dir_reparse_error(run_dir)
        if base
        else _non_git_worktree_error(project_root, run_dir, int_wt_path)
    )
    if isolation_error is not None:
        outcome.verification_passed = False
        outcome.verification_detail = isolation_error
        outcome.verification_level = (
            "incremental" if verify_scope == "incremental" and not batch_mode else "full"
        )
        ledger.record_integration_verification(
            run_id, integration_state_id=state_id, spec_digest=spec_digest,
            passed=False, checks=[], detail=isolation_error,
            verification_level=outcome.verification_level, expected_gen=verify_gen,
        )
        return

    changed_files_error: str | None = None
    try:
        changed_files = _integrated_changed_files(
            run_dir, int_wt_path, base_commit=base, strict=bool(base)
        )
    except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
        # Never degrade an unreadable Git diff to `scope_paths=None`: that would silently skip every
        # path-triggered project check while still signing a passing proof.
        changed_files = []
        changed_files_error = "Unable to determine integrated changed files for path gates"
        if str(exc):
            changed_files_error = f"{changed_files_error}: {exc}"

    # Option A (incremental): only clean whole-file pytest `must_pass` checks may be pruned to the
    # affected subset.  Any other check (path gate, no_regression, -k/-m, non-pytest) is always kept.
    affected_plan = _select_incremental_plan(
        verify_scope=verify_scope,
        batch_mode=batch_mode,
        base=base,
        int_wt_path=int_wt_path,
        changed_files=changed_files,
    )
    incremental_possible = False
    path_gate_ids = frozenset(g.id for g in contract.verification.path_gates)
    if affected_plan is not None and affected_plan.mode == "affected":
        try:
            early_checks, _ = _collect_integration_checks(
                integrated_writers, contract, changed_files=changed_files
            )
        except ValueError:
            incremental_possible = False
        else:
            _, incremental_possible = _incremental_prune(
                early_checks, affected_plan, protected_ids=path_gate_ids
            )
    incremental_active = not batch_mode and (
        verify_scope == "incremental" or (verify_scope == "auto" and incremental_possible)
    )
    actual_level = "incremental" if incremental_active else "full"
    subset_shadow = incremental_active and contract.verification.shareable_pytest_subsets
    rollout = load_perf_rollout_config(paths)
    planned = not incremental_active and (rollout.exact_check_sharing or rollout.resource_scheduler)
    observations: list[dict[str, Any]] = []
    outcome.verification_level = actual_level

    # Fail-closed prologue: a crash during checks or inside `parallel_hook` must never leave the
    # previous green proof (file or ledger row) usable for this integration state.  A failure to
    # persist EITHER invalidation marker is fatal: continuing would let a stale green proof survive.
    # Incremental verification never invalidates the `full` dual-key proof, so the release gate keeps
    # requiring a real full-suite row for this exact state.
    invalidation_errors: list[str] = []
    if actual_level == "full":
        try:
            _mark_verification_deferred(run_dir, run_id, state_id)
        except OSError as exc:
            invalidation_errors.append(f"deferred marker: {exc}")
        _remove_proof_file(proof_path)
    try:
        ledger.record_integration_verification(
            run_id, integration_state_id=state_id, spec_digest=spec_digest,
            passed=False, checks=[], detail="Integration verification in progress.",
            verification_level=actual_level, expected_gen=verify_gen,
        )
    except (sqlite3.Error, KeyError, OSError, ValueError) as exc:
        invalidation_errors.append(f"ledger proof invalidation: {exc}")
    if invalidation_errors:
        detail = (
            "Unable to invalidate the previous integration verification proof before checks: "
            + "; ".join(invalidation_errors)
        )
        try:
            write_text_atomic(verification_failure, f"{detail}\nintegration_state: {state_id}\n")
        except OSError:
            pass
        outcome.verification_passed = False
        outcome.verification_detail = detail
        raise RuntimeError(detail)

    # Preflight runs BEFORE the review hook: `parallel_hook` must never receive an unvalidated
    # integration worktree (e.g. the live project root or integration/other).  Hydration also runs
    # here so the verified non-Git `state_id` reflects the hydrated tree that checks actually see.
    preflight_error: str | None = brief_corrupt_error or changed_files_error
    if unreadable_contract:
        preflight_error = "unreadable_project_contract"
    hydration_extra_env: dict[str, str] | None = None
    git_managed_files: set[str] = _hydration_manifest_copied_files(run_dir) if base else set()
    git_allowed_reparse_targets: dict[str, str] = (
        _hydration_manifest_allowed_reparse_targets(run_dir) if base else {}
    )
    git_allowed_reparse_identities: dict[str, dict[str, Any]] = (
        _hydration_manifest_allowed_reparse_identities(run_dir) if base else {}
    )
    non_git_allowed_reparse_targets: dict[str, str] = (
        {} if base else _hydration_manifest_allowed_reparse_targets(run_dir)
    )
    non_git_allowed_reparse_identities: dict[str, dict[str, Any]] = (
        {} if base else _hydration_manifest_allowed_reparse_identities(run_dir)
    )

    def _check_git_dirty(
        target_wt: Path = int_wt_path,
        *,
        isolated_copy: bool = False,
        verify_allowed_targets: Mapping[str, str] | None = None,
        verify_allowed_identities: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> list[str]:
        kwargs: dict[str, Any] = {}
        if git_managed_files:
            kwargs["managed_files"] = git_managed_files
        eff_targets = verify_allowed_targets if isolated_copy else git_allowed_reparse_targets
        eff_identities = (
            verify_allowed_identities if isolated_copy else git_allowed_reparse_identities
        )
        if eff_targets:
            kwargs["allowed_reparse_targets"] = eff_targets
        if eff_identities:
            kwargs["allowed_reparse_identities"] = eff_identities
        if kwargs:
            return _unexpected_git_status(target_wt, **kwargs)
        return _unexpected_git_status(target_wt)

    if preflight_error is None:
        if not base:
            drift = _non_git_unlisted_drift(run_dir, int_wt_path)
            postimage_drift = _non_git_manifest_postimage_drift(
                run_dir, int_wt_path, require_manifest=bool(integrated_writers)
            )
            if drift or postimage_drift:
                combined = [*drift, *postimage_drift]
                label = (
                    "Integration snapshot unlisted file drift vs baseline"
                    if drift and not postimage_drift
                    else "Integration snapshot manifest postimage drift"
                    if postimage_drift and not drift
                    else "Integration snapshot unlisted and manifest postimage drift"
                )
                preflight_error = (
                    f"{label}: "
                    + ", ".join(combined[:10])
                    + (" ..." if len(combined) > 10 else "")
                )
        else:
            dirty = _check_git_dirty()
            if dirty:
                preflight_error = (
                    "Integration worktree is dirty or contains unexpected untracked files before "
                    "verification: " + "; ".join(dirty[:10]) + (" ..." if len(dirty) > 10 else "")
                )

    if preflight_error is None:
        pre_hydrate = None if base else snapshot_directory_hashes(int_wt_path)
        hydration = hydrate_workspace(
            project_root=project_root,
            work_dir=int_wt_path,
            read_only=False,
            attempt_dir=run_dir / "integration" / "hydration",
            contract=contract,
        )
        if not hydration.ok:
            preflight_error = f"Integration hydration failed: {hydration.error}"
        elif base:
            git_managed_files = _hydration_manifest_copied_files(run_dir) | {
                clean
                for item in hydration.copied_env_files
                if (clean := _clean_relative_path(item))
            }
            git_allowed_reparse_targets = {
                **_hydration_manifest_allowed_reparse_targets(run_dir),
                **{
                    clean: _norm_link_target(target.strip())
                    for raw_rel, target in hydration.allowed_reparse_targets.items()
                    if (clean := _clean_relative_path(raw_rel).rstrip("/"))
                    and not _has_dot_git_segment(clean)
                    and isinstance(target, str)
                    and target.strip()
                },
            }
            git_allowed_reparse_identities = {
                **_hydration_manifest_allowed_reparse_identities(run_dir),
                **{
                    clean: parsed
                    for raw_rel, raw_ident in hydration.allowed_reparse_target_identities.items()
                    if (clean := _clean_relative_path(raw_rel).rstrip("/"))
                    and not _has_dot_git_segment(clean)
                    and (parsed := _parse_reparse_identity(raw_ident)) is not None
                },
            }
            # Hydration must never move HEAD: checks would then run against a different commit than
            # the `state_id` this proof is keyed to.
            try:
                hydrated_head = _git_revision(int_wt_path)
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                preflight_error = f"Unable to verify integration worktree HEAD after hydration: {exc}"
            else:
                expected_head = state_id.removeprefix("git:")
                if state_id != f"git:{hydrated_head}":
                    preflight_error = (
                        "Hydration moved the integration worktree HEAD "
                        f"({expected_head[:12]} -> {hydrated_head[:12]}); refusing to vouch for a "
                        "tree that differs from the verified commit."
                    )
                elif (dirty := _check_git_dirty()):
                    preflight_error = (
                        "Hydration modified tracked files or created unexpected untracked files in the "
                        "integration worktree; refusing to vouch for a tree that differs from HEAD: "
                        + "; ".join(dirty[:10]) + (" ..." if len(dirty) > 10 else "")
                    )
        elif pre_hydrate is not None:
            post_hydrate = snapshot_directory_hashes(int_wt_path)
            hydration_managed = (
                _hydration_manifest_copied_files(run_dir) | set(hydration.copied_env_files)
            )
            mutated = sorted(
                rel
                for rel, digest in pre_hydrate.items()
                if post_hydrate.get(rel) != digest
                and not _is_hydration_generated(rel, hydration_managed)
            )
            created = sorted(
                rel
                for rel in post_hydrate
                if rel not in pre_hydrate
                and not _is_hydration_generated(rel, hydration_managed)
            )
            allowed_reparse: dict[str, str] = {
                **_hydration_manifest_allowed_reparse_targets(run_dir),
                **{
                    clean: _norm_link_target(target.strip())
                    for raw_rel, target in hydration.allowed_reparse_targets.items()
                    if (clean := _clean_relative_path(raw_rel).rstrip("/"))
                    and not _has_dot_git_segment(clean)
                    and isinstance(target, str)
                    and target.strip()
                },
            }
            allowed_reparse_identities: dict[str, dict[str, Any]] = {
                **_hydration_manifest_allowed_reparse_identities(run_dir),
                **{
                    clean: parsed
                    for raw_rel, raw_ident in hydration.allowed_reparse_target_identities.items()
                    if (clean := _clean_relative_path(raw_rel).rstrip("/"))
                    and not _has_dot_git_segment(clean)
                    and (parsed := _parse_reparse_identity(raw_ident)) is not None
                },
            }
            non_git_allowed_reparse_targets = dict(allowed_reparse)
            non_git_allowed_reparse_identities = dict(allowed_reparse_identities)
            created_symlinks = _non_git_snapshot_symlinks(
                int_wt_path,
                allowed_reparse,
                allowed_reparse_identities=allowed_reparse_identities,
            )
            if mutated or created or created_symlinks:
                unexpected = [*mutated, *created, *created_symlinks]
                post_state = _integration_state_id(run_dir, int_wt_path, git=False)
                if post_state != "unknown":
                    state_id = post_state
                preflight_error = (
                    "Hydration modified existing snapshot files or created non-hydration files in "
                    "the integration worktree; refusing to vouch for a tree that differs from the "
                    "verified snapshot: " + "; ".join(unexpected[:10]) + (" ..." if len(unexpected) > 10 else "")
                )
            else:
                verified_state = _integration_state_id(run_dir, int_wt_path, git=False)
                if verified_state == "unknown":
                    preflight_error = "Unable to compute the verified integration state after hydration."
                else:
                    state_id = verified_state
                    dir_error = _integration_dir_reparse_error(run_dir)
                    if dir_error is not None:
                        preflight_error = dir_error
                    else:
                        try:
                            # Keep the deferred marker keyed to the exact post-hydration state too.
                            # Incremental verification must never invalidate the full-suite proof.
                            if actual_level == "full":
                                _mark_verification_deferred(run_dir, run_id, state_id)
                        except OSError as exc:
                            _remove_proof_file(proof_path)
                            preflight_error = f"Unable to persist the deferred verification marker: {exc}"
        if preflight_error is None:
            hydration_extra_env = hydration.extra_env or None

    allowed_updates = _integration_frozen_updates(integrated_writers, changed_files)
    # Effective checks/frozen paths actually verified, captured for the proof's effective spec digest.
    proof_effective_checks: list[AcceptanceCriterion] = []
    proof_frozen_paths: list[str] = []

    def _attempt_verification(
        extra_env: dict[str, str] | None,
        *,
        verify_wt: Path = int_wt_path,
        verify_wt_initial_fp: str | None = None,
        verify_allowed_targets: Mapping[str, str] | None = None,
        verify_allowed_identities: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        nonlocal proof_effective_checks, proof_frozen_paths
        checks_dicts: list[dict[str, Any]] = []
        logical: list[LogicalCheck] = []
        try:
            effective_checks, merged_frozen = _collect_integration_checks(
                integrated_writers, contract, changed_files=changed_files, **({"logical_out": logical} if planned else {}))
        except ValueError as exc:
            outcome.verification_passed, outcome.verification_detail = False, f"Integration check conflict: {exc}"
            return checks_dicts
        proof_effective_checks = effective_checks
        if planned:
            # The baseline cache distinguishes an omitted mode from an explicit one.
            originals = {(t["task_id"], i): ac for t, b in integrated_writers for i, ac in enumerate(b.acceptance_criteria)}
            project_checks, _ = merge_effective_checks([], contract, scope_paths=changed_files or None)
            originals_by_id = {ac.id: ac for ac in project_checks}
            effective_checks = [(originals.get((c.task_id, c.ordinal)) or originals_by_id[c.original_id]).model_copy(
                update={"id": c.logical_id}) for c in logical]
        baseline_checks = effective_checks
        # Only execution promotes red_to_green. The signed spec must retain the original mode.
        effective_checks = [
            ac.model_copy(update={"mode": "must_pass"}) if ac.mode == "red_to_green" else ac
            for ac in effective_checks
        ]
        if incremental_active:
            protected = path_gate_ids
            if subset_shadow:
                protected |= frozenset(
                    ac.id for ac in baseline_checks if ac.mode == "red_to_green"
                    or ((union := _parse_pytest_file_union(ac.check or "")) and len(union.files) > 1)
                )
            effective_checks, _ = _incremental_prune(
                effective_checks, affected_plan, protected_ids=protected
            )
        proof_frozen_paths = list(merged_frozen)
        if not effective_checks:
            if batch_mode:
                # Batch verification (with or without write tasks) with zero executable checks proves
                # nothing; never persist a passing row with `checks=[]`.
                outcome.verification_passed = False
                outcome.verification_detail = (
                    "No executable verification checks configured for batch verification"
                )
            else:
                # Legacy per-accept path: a checkless LOW-risk write may still be accepted, but it
                # never claims a verification run actually happened.
                outcome.verification_detail = (
                    "No executable verification checks configured; legacy checkless verification."
                )
            return checks_dicts
        try:
            freeze_dir = _resolve_integration_freeze_dir(
                run_dir, project_root=project_root, int_wt=int_wt_path, base_commit=base, frozen_paths=merged_frozen
            )
        except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
            outcome.verification_passed = False
            outcome.verification_detail = f"Frozen test overlay materialization failed: {exc}"
            return checks_dicts
        baseline_map: dict[str, dict[str, object]] = {}
        binding: VerificationBinding | None = None
        if contract.verification.baseline_required and (base or (run_dir / "baseline_snapshot").is_dir()):
            repo_hash = hashlib.sha256(str(project_root.resolve()).encode("utf-8")).hexdigest()[:12]
            commit_key = base or baseline_identity(run_dir / "baseline_snapshot", None)[0]
            eff_env = effective_allowlist_env(
                project_root,
                contract.verification.env_allowlist,
                extra_env=extra_env,
            )
            frozen_digest = compute_frozen_dir_digest(freeze_dir)
            for check in baseline_checks if planned else effective_checks:
                cached = ledger.get_baseline(
                    repo_hash=repo_hash,
                    base_commit=commit_key,
                    check_id=baseline_cache_key(
                        check, contract, project_root=project_root, effective_env=eff_env, frozen_digest=frozen_digest
                    ),
                )
                if cached is not None:
                    baseline_map[check.id] = cached
        if subset_shadow:
            # Retain pre-promotion modes and original commands. A pruned list is not a single-file parent.
            logical = [c.model_copy(update={"logical_id": c.original_id}) for c in build_logical_checks(
                [("incremental", ac) for ac in baseline_checks])]
        if planned or subset_shadow:
            logical = [c.model_copy(update={"baseline_ref": _full_digest(baseline_map[c.logical_id])})
                       if c.logical_id in baseline_map else c for c in logical]

        def current_tree() -> str:
            isolated = verify_wt != int_wt_path
            return _binding_tree(
                verify_wt, workspace=True,
                targets=verify_allowed_targets if isolated else git_allowed_reparse_targets or non_git_allowed_reparse_targets,
                identities=verify_allowed_identities if isolated else git_allowed_reparse_identities or non_git_allowed_reparse_identities,
                git=bool(base),
            )

        def make_binding() -> VerificationBinding:
            tree = current_tree()
            if base:
                diff = hashlib.sha256(_git(verify_wt, "diff", *_DIFF_OPTIONS, base, "HEAD", "--")).hexdigest()
            else:
                manifest = run_dir / "integration" / "manifest.json"
                if is_reparse_or_symlink(manifest) or not (manifest_hash := _sha256(manifest)):
                    raise ValueError("Missing or redirected integration manifest")
                diff = manifest_hash
            return build_integration_verification_binding(
                run_id=run_id, git_state=state_id if base else None, intent_revision=run["intent_revision"],
                verify_gen=verify_gen, writers=integrated_writers, logical=logical,
                frozen_paths=merged_frozen, allowed_updates=allowed_updates,
                contract=contract, contract_sha256=compute_contract_sha256(project_root),
                adjudications=ledger.list_finding_adjudications(run_id),
                diff_sha256=diff, tree_fingerprint=tree, frozen_dir_digest=_binding_tree(freeze_dir),
                canonical_env=_canonical_binding_env(verify_wt, project_root, contract, extra_env),
                plugins=_binding_plugins(), lockfiles=_binding_lockfiles(verify_wt),
            )

        if planned or subset_shadow:
            try:
                binding = make_binding()
            except (OSError, ValueError, RuntimeError, KeyError, subprocess.TimeoutExpired) as exc:
                if isinstance(exc, ValueError) and str(exc) == "unreadable_project_contract":
                    outcome.verification_passed = False
                    outcome.verification_detail = str(exc)
                    return checks_dicts
                if planned:
                    raise
                # No subset sharing without a trusted binding. Still run both original commands.
        outcome.verification_runs_count = 1
        if incremental_active and not subset_shadow:
            ver = _run_checks_with_speedup(
                effective_checks, work_dir=verify_wt, project_root=project_root, contract=contract,
                freeze_dir=freeze_dir, baseline_map=baseline_map, extra_env=extra_env, max_parallel_checks=max_parallel_checks,
                allow_frozen_path_updates=allowed_updates,
            )
        else:
            # FULL and shadow both need the original session boundaries, without file bucketing.
            plan_options: dict[str, Any] = {}
            if binding:
                plan_options.update(logical_checks=logical, binding_sha256=binding.binding_sha256,
                                    sharing_enabled=planned and rollout.exact_check_sharing,
                                    resource_scheduler_enabled=planned and rollout.resource_scheduler)
            ver = verify_with_frozen_overlay(
                checks=effective_checks, work_dir=verify_wt, project_root=project_root, contract=contract,
                freeze_dir=freeze_dir, baseline_map=baseline_map, extra_env=extra_env, max_parallel_checks=max_parallel_checks,
                allow_frozen_path_updates=allowed_updates,
                shareable_pytest_subsets=subset_shadow and binding is not None, release_full=not incremental_active,
                required_passed_cases={} if planned or subset_shadow else _integration_red_cases(integrated_writers, proof_effective_checks, contract),
                **plan_options,
            )
        checks_dicts = [c.model_dump(mode="json") for c in ver.checks]
        if not incremental_active:
            for row in checks_dicts:
                row["verification_version"] = VERIFICATION_VERSION
            if binding and (ver.all_passed or any(c.execution_id for c in ver.checks)):
                for row, alias in zip(checks_dicts, logical, strict=True):
                    if row["id"] != alias.logical_id or not row["execution_id"]:
                        raise ValueError("Missing logical verification evidence")
                    row.update(logical_id=alias.logical_id, original_id=alias.original_id, task_id=alias.task_id,
                               ordinal=alias.ordinal, mode=alias.original_mode, cmd=alias.cmd)
                    result = json.dumps(row, sort_keys=True, separators=(",", ":"))
                    digest = hashlib.sha256(result.encode()).hexdigest()
                    observations.append(dict(logical_id=alias.logical_id, execution_id=row["execution_id"],
                                             result_json=result, evidence_digest=digest, binding_json=binding.model_dump_json()))
                    row.update(evidence_digest=digest, evidence_ref=[run_id, state_id, spec_digest, verify_gen, alias.logical_id])
        outcome.verification_passed = ver.all_passed
        if binding and ver.all_passed and (current_tree() != binding.tree_fingerprint or _binding_tree(freeze_dir) != binding.frozen_dir_digest):
            outcome.verification_passed, outcome.verification_detail = False, "Verification inputs changed during checks"
        if not ver.all_passed:
            details = [
                f"newly_failed={ver.newly_failed_cases}",
                f"tampering={ver.test_tampering_detected}",
            ]
            if ver.unrestored_artifacts:
                details.append(f"unrestored_artifacts={ver.unrestored_artifacts}")
            outcome.verification_detail = "Integration verification failed (" + ", ".join(details) + ")"
            failed = [c for c in ver.checks if not c.passed]
            outcome.infrastructure_timeout = bool(
                failed and all(c.exit_code == TIMEOUT_EXIT_CODE for c in failed)
                and set(ver.newly_failed_cases) == {TIMEOUT_CASE}
                and not (ver.test_tampering_detected or ver.unrestored_artifacts or ver.overlay_errors)
            )
        if outcome.verification_passed and base:
            expected_head = state_id.removeprefix("git:")
            try:
                verify_head = _git_revision(verify_wt)
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                outcome.verification_passed = False
                outcome.verification_detail = (
                    "Unable to verify verification worktree HEAD after checks: " + str(exc)
                )
            else:
                if verify_head != expected_head:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration checks moved the verification worktree HEAD "
                        f"({expected_head[:12]} -> {verify_head[:12]}); refusing to sign a proof "
                        "that differs from the verified commit."
                    )
                else:
                    dirty_after = _check_git_dirty(
                        verify_wt,
                        isolated_copy=(verify_wt != int_wt_path),
                        verify_allowed_targets=verify_allowed_targets,
                        verify_allowed_identities=verify_allowed_identities,
                    )
                    if dirty_after:
                        outcome.verification_passed = False
                        outcome.verification_detail = (
                            "Integration checks left the worktree dirty or created unexpected untracked "
                            "files; refusing to sign a proof that differs from HEAD: "
                            + "; ".join(dirty_after[:10]) + (" ..." if len(dirty_after) > 10 else "")
                        )
        elif outcome.verification_passed and not base and verify_wt != int_wt_path:
            try:
                after_fp = tree_fingerprint(verify_wt)
                after_post_drift = _non_git_manifest_postimage_drift(
                    run_dir, verify_wt, require_manifest=bool(integrated_writers)
                )
                after_links = _non_git_snapshot_symlinks(
                    verify_wt,
                    verify_allowed_targets or {},
                    allowed_reparse_identities=verify_allowed_identities,
                )
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                outcome.verification_passed = False
                outcome.verification_detail = (
                    "Unable to verify isolated non-Git verification worktree after checks: " + str(exc)
                )
            else:
                if after_links:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration checks added symlinks/reparse points to the isolated non-Git "
                        "verification worktree; refusing to sign the proof: "
                        + ", ".join(after_links[:10]) + (" ..." if len(after_links) > 10 else "")
                    )
                elif after_post_drift:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration checks mutated manifest-listed files in the isolated non-Git "
                        "verification worktree; refusing to sign the proof: "
                        + ", ".join(after_post_drift[:10]) + (" ..." if len(after_post_drift) > 10 else "")
                    )
                elif verify_wt_initial_fp is None or after_fp != verify_wt_initial_fp:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration checks modified source files in the isolated non-Git verification "
                        f"worktree ({verify_wt_initial_fp} -> {after_fp}); refusing to sign the proof."
                    )
        if subset_shadow and ver.subset_shadow:
            isolated_keys = [_full_digest(*key) for key, matched in ver.subset_shadow.items() if not matched]
            detail = f"Pytest subsets isolated: {len(isolated_keys)} of {len(ver.subset_shadow)}"
            outcome.verification_detail = " ".join(filter(None, (outcome.verification_detail, detail, *isolated_keys)))
        return checks_dicts

    hook_thread: Thread | None = None
    hook_error: BaseException | None = None
    verification_error: BaseException | None = None
    checks_dicts: list[dict[str, Any]] = []
    # NEVER wait forever while verifying/holding the workspace lock.  Normal hooks finish well within
    # the bound; a stuck hook is recorded as a failure but never masks a verification exception.
    timeout = _hook_join_timeout()
    if preflight_error is not None:
        outcome.verification_passed = False
        outcome.verification_detail = preflight_error
    else:
        outcome.verification_passed = True
        verify_allowed_reparse_targets: dict[str, str] = {}
        verify_allowed_reparse_identities: dict[str, dict[str, Any]] = {}
        verify_cm = (
            _isolated_verify_worktree(
                int_wt_path=int_wt_path,
                project_root=project_root,
                base_commit=base,
                expected_head=state_id.removeprefix("git:") if base else None,
                copied_env_files=git_managed_files if base else _hydration_manifest_copied_files(run_dir),
                allowed_reparse_targets=(
                    git_allowed_reparse_targets
                    if base
                    else non_git_allowed_reparse_targets
                ),
                allowed_reparse_identities=(
                    git_allowed_reparse_identities
                    if base
                    else non_git_allowed_reparse_identities
                ),
                contract=contract,
                verify_allowed_reparse_targets=verify_allowed_reparse_targets,
                verify_allowed_reparse_identities=verify_allowed_reparse_identities,
            )
            if parallel_hook is not None or release_lock_during_verify
            else nullcontext(int_wt_path)
        )
        try:
            with verify_cm as verify_wt:
                verify_wt_initial_fp: str | None = None
                verify_wt_init_error: str | None = None
                if not base and verify_wt != int_wt_path:
                    init_post_drift = _non_git_manifest_postimage_drift(
                        run_dir, verify_wt, require_manifest=bool(integrated_writers)
                    )
                    init_links = _non_git_snapshot_symlinks(
                        verify_wt,
                        verify_allowed_reparse_targets,
                        allowed_reparse_identities=verify_allowed_reparse_identities,
                    )
                    if init_links:
                        verify_wt_init_error = (
                            "Isolated non-Git verification worktree contained unexpected links before checks: "
                            + ", ".join(init_links[:10])
                        )
                    elif init_post_drift:
                        verify_wt_init_error = (
                            "Isolated non-Git verification worktree failed manifest postimage check before checks: "
                            + ", ".join(init_post_drift[:10])
                        )
                    else:
                        verify_wt_initial_fp = tree_fingerprint(verify_wt)
                verify_extra_env = (
                    _remap_env_for_verify_worktree(
                        hydration_extra_env, int_wt=int_wt_path, verify_wt=verify_wt
                    )
                    if verify_wt != int_wt_path
                    else hydration_extra_env
                )
                if parallel_hook is not None:
                    def _run_hook() -> None:
                        nonlocal hook_error
                        try:
                            parallel_hook(int_wt_path, state_id, spec_digest)
                        except BaseException as exc:
                            hook_error = exc

                    hook_thread = Thread(target=_run_hook, name="oh-bros-integration-hook", daemon=True)
                    hook_thread.start()
                released_lock = False
                try:
                    if verify_wt_init_error is not None:
                        outcome.verification_passed = False
                        outcome.verification_detail = verify_wt_init_error
                    else:
                        if (
                            release_lock_during_verify
                            and lock_handle is not None
                            and verify_wt != int_wt_path
                        ):
                            # Drop the workspace lock only while checks run against the ISOLATED copy;
                            # `finally` reacquires it BEFORE any proof/ledger write.
                            lock_handle.release()
                            released_lock = True
                        checks_dicts = _attempt_verification(
                            verify_extra_env,
                            verify_wt=verify_wt,
                            verify_wt_initial_fp=verify_wt_initial_fp,
                            verify_allowed_targets=verify_allowed_reparse_targets,
                            verify_allowed_identities=verify_allowed_reparse_identities,
                        )
                finally:
                    try:
                        if hook_thread is not None:
                            hook_thread.join(timeout=timeout)
                            if hook_thread.is_alive() and hook_error is None:
                                hook_error = TimeoutError(
                                    f"parallel_hook did not finish within {timeout:.1f}s"
                                )
                    finally:
                        # Unconditionally reacquire BEFORE the outer `except BaseException` can write
                        # a fail-closed ledger row/marker, even when `join()` itself raises.
                        if released_lock and lock_handle is not None:
                            lock_handle.reacquire()
                            released_lock = False
        except BaseException as exc:  # verification must still persist a fail-closed marker, then re-raise
            verification_error = exc
            outcome.verification_passed = False
            outcome.verification_detail = f"Integration verification raised: {exc}"

    # Generation/state CAS: only commit when the workspace lock was reacquired over the SAME state and
    # no newer verifier bumped `integration_verify_gen` while our checks ran.  A stale verifier must not
    # resurrect a green proof (file or ledger row) for a superseded integration state.
    stale = False
    if release_lock_during_verify and lock_handle is not None:
        try:
            current_state = _integration_state_id(run_dir, int_wt_path, git=bool(base))
            current_gen = ledger.get_integration_verify_gen(run_id)
        except (OSError, RuntimeError, ValueError, KeyError, sqlite3.Error, subprocess.TimeoutExpired):
            stale = True
        else:
            stale = current_state != state_id or current_gen != verify_gen

    if verification_error is not None or hook_error is not None:
        detail = outcome.verification_detail or "Integration verification failed"
        if verification_error is not None:
            detail = f"Integration verification raised: {verification_error}"
        elif hook_error is not None:
            detail = f"Integration parallel hook failed: {hook_error}"
        outcome.verification_passed = False
        outcome.verification_detail = detail
        committed = False
        if not stale:
            try:
                committed = ledger.record_integration_verification(
                    run_id, integration_state_id=state_id, spec_digest=spec_digest,
                    passed=False, checks=checks_dicts, detail=detail,
                    **({"observations": observations} if checks_dicts and observations else {}),
                    verification_level=actual_level, expected_gen=verify_gen,
                )
            except (sqlite3.Error, KeyError, OSError, ValueError):
                committed = False
        # A stale verifier must leave the newer generation's proof and failure marker untouched.
        if not stale and committed and _integration_dir_reparse_error(run_dir) is None:
            try:
                write_text_atomic(verification_failure, f"{detail}\nintegration_state: {state_id}\n")
            except OSError:
                pass
            if actual_level == "full":
                _remove_own_proof_file(proof_path, verify_gen)
        if verification_error is not None:
            raise verification_error
        assert hook_error is not None
        raise hook_error

    if stale:
        # Nothing below may write `proof.json` or any marker: a newer verifier owns this generation.
        outcome.verification_passed = False
        outcome.verification_detail = "stale_verification_gen_superseded"
        return

    # The parallel hook ran concurrently with checks: re-validate the EXACT tree after it joins and
    # BEFORE signing the proof, so a hook that dirtied the worktree or moved HEAD cannot be vouched for.
    if outcome.verification_passed:
        post_dir_error = _integration_dir_reparse_error(run_dir)
        if post_dir_error is not None:
            outcome.verification_passed = False
            outcome.verification_detail = post_dir_error
        elif base:
            try:
                final_head = _git_revision(int_wt_path)
                final_dirty = _check_git_dirty()
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                outcome.verification_passed = False
                outcome.verification_detail = (
                    "Unable to re-verify the integration worktree after the parallel hook: " + str(exc)
                )
            else:
                expected_head = state_id.removeprefix("git:")
                if final_head != expected_head:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration parallel hook moved HEAD (or rewrote the worktree commit) after "
                        f"checks: {expected_head[:12]} -> {final_head[:12]}; refusing to sign the proof."
                    )
                elif final_dirty:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration parallel hook modified the worktree or created unexpected untracked "
                        "files after checks; refusing to sign a proof that differs from HEAD: "
                        + "; ".join(final_dirty[:10]) + (" ..." if len(final_dirty) > 10 else "")
                    )
        else:
            # Non-Git runs have no HEAD to compare: recompute the isolation check, manifest
            # postimage integrity, unauthorized symlinks, and the snapshot state id (`manifest` +
            # full tree fingerprint).  A parallel hook that edits a normal source file inside
            # `integration/snapshot` after checks must never be signed green.
            try:
                final_isolation_error = _non_git_worktree_error(project_root, run_dir, int_wt_path)
                final_state_id = _integration_state_id(run_dir, int_wt_path, git=False)
                final_symlinks = _non_git_snapshot_symlinks(
                    int_wt_path,
                    _hydration_manifest_allowed_reparse_targets(run_dir),
                    allowed_reparse_identities=_hydration_manifest_allowed_reparse_identities(run_dir),
                )
                final_postimage_drift = _non_git_manifest_postimage_drift(
                    run_dir, int_wt_path, require_manifest=bool(integrated_writers)
                )
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                outcome.verification_passed = False
                outcome.verification_detail = (
                    "Unable to re-verify the non-Git integration snapshot after the parallel hook: "
                    + str(exc)
                )
            else:
                if final_isolation_error:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration parallel hook redirected or invalidated the non-Git integration "
                        "snapshot after checks; refusing to sign the proof: " + final_isolation_error
                    )
                elif final_symlinks:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration checks or parallel hook added symlinks/reparse points to the "
                        "non-Git integration snapshot; refusing to sign the proof: "
                        + ", ".join(final_symlinks[:10])
                        + (" ..." if len(final_symlinks) > 10 else "")
                    )
                elif final_postimage_drift:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration checks or parallel hook mutated manifest-listed files in the "
                        "non-Git integration snapshot; refusing to sign the proof: "
                        + ", ".join(final_postimage_drift[:10])
                        + (" ..." if len(final_postimage_drift) > 10 else "")
                    )
                elif final_state_id == "unknown" or final_state_id != state_id:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration parallel hook modified the non-Git integration snapshot after "
                        f"checks ({state_id} -> {final_state_id}); refusing to sign the proof."
                    )

    if outcome.verification_passed:
        # Write `proof.json` first, then the ledger row; roll the proof back if the ledger write fails
        # so neither artifact can exist without the other.  The effective spec digest binds the proof
        # to the merged checks/frozen paths (including project-contract additions not in any brief).
        effective_spec_digest = compute_effective_spec_digest(
            proof_effective_checks, proof_frozen_paths, allowed_updates=allowed_updates
        )
        if actual_level == "full":
            _write_readonly_proof(proof_path, {
                "run_id": run_id, "integration_state_id": state_id, "spec_digest": spec_digest,
                "effective_spec_digest": effective_spec_digest,
                "frozen_paths": list(proof_frozen_paths), "verification_level": "full",
                "passed": True, "checks": checks_dicts, "detail": outcome.verification_detail,
                "verify_gen": verify_gen,
            })
        try:
            committed = ledger.record_integration_verification(
                run_id, integration_state_id=state_id, spec_digest=spec_digest,
                passed=True, checks=checks_dicts, detail=outcome.verification_detail,
                **({"observations": observations} if observations else {}),
                verification_level=actual_level, expected_gen=verify_gen,
            )
        except BaseException:
            if actual_level == "full":
                _remove_own_proof_file(proof_path, verify_gen)
            raise
        if not committed:
            # Only remove OUR proof bytes: a newer verifier may already have replaced them.
            if actual_level == "full":
                _remove_own_proof_file(proof_path, verify_gen)
            outcome.verification_passed = False
            outcome.verification_detail = "stale_verification_gen_superseded"
            return
        outcome.verification_level = actual_level
        if actual_level == "incremental" and not outcome.verification_detail:
            outcome.verification_detail = (
                "Incremental verification passed (affected tests + path_gates); full verification "
                "required before review_target='integration' or apply."
            )
        if actual_level == "full":
            verification_failure.unlink(missing_ok=True)
            _clear_verification_deferred(run_dir)
    else:
        committed = ledger.record_integration_verification(
            run_id, integration_state_id=state_id, spec_digest=spec_digest,
            passed=False, checks=checks_dicts, detail=outcome.verification_detail,
            **({"observations": observations} if observations else {}),
            verification_level=actual_level, expected_gen=verify_gen,
        )
        if committed and _integration_dir_reparse_error(run_dir) is None:
            write_text_atomic(verification_failure, f"{outcome.verification_detail}\nintegration_state: {state_id}\n")
            if actual_level == "full":
                _remove_own_proof_file(proof_path, verify_gen)


def _integrated_write_tasks(
    tasks: list[dict[str, Any]],
    merged_log_ids: set[str] | None = None,
) -> list[tuple[dict[str, Any], TaskBrief]]:
    out: list[tuple[dict[str, Any], TaskBrief]] = []
    logged = merged_log_ids or set()
    for task in tasks:
        tid = str(task.get("task_id") or "")
        if not (task.get("integrated") or tid in logged):
            continue
        try:
            brief = TaskBrief.model_validate_json(task["brief_json"])
        except Exception as exc:
            raise ValueError(f"Task {tid} has unreadable/corrupt brief_json") from exc
        if brief.access == AccessMode.WRITE:
            out.append((task, brief))
    return out


def _integration_frozen_updates(
    writers: list[tuple[dict[str, Any], TaskBrief]], changed_files: list[str],
) -> list[str]:
    """Limit each writer's exemption to its own scope and the actual integrated changes."""
    allowed: set[str] = set()
    for _, brief in writers:
        updates = [clean for p in brief.allow_frozen_path_updates if (clean := _clean_freeze_pattern(p))]
        if updates:
            # The overlay consumes patterns. A literal '[' in a Git filename must
            # never turn the resolved path into an exemption for another file.
            allowed.update(glob.escape(rel) for rel in changed_files if path_matches_any(rel, updates)
                           and path_matches_any(rel, brief.write_scope))
    return sorted(allowed)


def compute_effective_spec_digest(
    effective_checks: list[AcceptanceCriterion],
    frozen_paths: list[str],
    *, allowed_updates: Sequence[str] = (),
) -> str:
    """Spec digest for the EFFECTIVE integration surface (merged checks + merged frozen paths).

    `compute_spec_digest` only sees the accepted task briefs.  The project contract can add frozen
    checks / frozen paths (and path gates can add checks) without changing any brief, so a proof
    must additionally bind the effective checks and frozen paths that were actually verified.
    """
    digest = compute_spec_digest(
        [
            TaskBrief(
                goal="effective_integration_spec",
                acceptance_criteria=list(effective_checks),
                frozen_paths=list(frozen_paths),
            )
        ]
    )
    if not allowed_updates:
        return digest
    material = json.dumps([digest, sorted(allowed_updates)], separators=(",", ":"))
    return hashlib.sha256(material.encode()).hexdigest()[:12]


def _logical_integration_checks(
    writers: list[tuple[dict[str, Any], TaskBrief]], contract: ProjectContract, project: list[AcceptanceCriterion],
) -> list[LogicalCheck]:
    sources: list[tuple[str, AcceptanceCriterion]] = []
    cases: dict[tuple[str, int], list[str]] = {}
    project_red: set[str] = set()
    for task, brief in writers:
        author = task["task_id"]
        criteria = list(brief.acceptance_criteria)
        # Project regression witnesses also belong to the writer whose scope triggered them.
        active, _ = merge_effective_checks([], contract, scope_paths=brief.write_scope)
        for ac in project:
            if ac.mode == "red_to_green" and ac in active:
                project_red.add(ac.id)
                if not any(a.id == ac.id for a in criteria):
                    criteria.append(ac)
        try:
            observed = json.loads(task.get("result_json") or "{}")["observed"]["checks"]
        except (ValueError, KeyError, TypeError):
            observed = []
        for ordinal, ac in enumerate(criteria):
            sources.append((author, ac))
            if ac.mode == "red_to_green" and isinstance(observed, list):
                matches = [r.get("red_case_ids") for r in observed if isinstance(r, dict) and r.get("passed") is True
                           and r.get("mode") == ac.mode and r.get("id") == ac.id and r.get("cmd") == ac.check]
                if len(matches) == 1 and isinstance(matches[0], list):
                    cases[author, ordinal] = matches[0]
    sources.extend(("project", ac) for ac in project if ac.id not in project_red)
    return build_logical_checks(sources, required_case_ids=cases)


def _collect_integration_checks(
    integrated_writers: list[tuple[dict[str, Any], TaskBrief]], contract: ProjectContract, *, changed_files: list[str],
    logical_out: list[LogicalCheck] | None = None,
) -> tuple[list[AcceptanceCriterion], list[str]]:
    if logical_out is not None:
        project, _ = merge_effective_checks([], contract, scope_paths=changed_files or None)
        logical_out.extend(_logical_integration_checks(integrated_writers, contract, project))
        for _, brief in integrated_writers:
            merge_effective_checks(brief.acceptance_criteria, contract, scope_paths=changed_files or None)
    project_ids = {fc.id for fc in contract.verification.frozen_checks} | {g.id for g in contract.verification.path_gates}
    task_checks: list[AcceptanceCriterion] = []
    seen: dict[str, tuple[str, str]] = {}
    brief_frozen: list[str] = []
    for task, brief in integrated_writers:
        brief_frozen.extend(p for p in brief.frozen_paths if p and p not in brief_frozen)
        for ac in brief.acceptance_criteria:
            cmd = (ac.check or "").strip()
            eff_mode = resolve_check_mode(ac.id, ac.mode)
            if not cmd or eff_mode == "expect_red":
                continue
            int_ac = ac
            prev = seen.get(int_ac.id)
            if prev is not None:
                if prev == (cmd, eff_mode):
                    continue
                if int_ac.id not in project_ids:
                    int_ac = int_ac.model_copy(
                        update={"id": f"{task['task_id']}:{int_ac.id}", "mode": eff_mode}
                    )
            seen[int_ac.id] = (cmd, eff_mode)
            task_checks.append(int_ac)
    merged, contract_frozen = merge_effective_checks(
        task_checks, contract, scope_paths=changed_files if changed_files else None, include_project_checks=True,
    )
    effective = [
        ac for ac in merged if (ac.check or "").strip() and resolve_check_mode(ac.id, ac.mode) != "expect_red"
    ]
    return effective, list(dict.fromkeys([*contract_frozen, *brief_frozen]))


def _integration_red_cases(
    writers: list[tuple[dict[str, Any], TaskBrief]], checks: list[AcceptanceCriterion], contract: ProjectContract,
) -> dict[str, list[str]]:
    """Keep pytest regression targets when integration promotes red_to_green to must_pass.

    A check ID can be renamed on collision. Match original evidence within its task and
    combine targets by the exact command across writers. Empty targets fail verification.
    """
    active = {ac.id: (ac.check or "").strip() for ac in checks
              if ac.mode == "red_to_green" and is_pytest_command(ac.check or "")}
    if not active:
        return {}
    targets: dict[str, set[str]] = {cmd: set() for cmd in active.values()}
    missing: set[str] = set()
    for task, brief in writers:
        criteria, _ = merge_effective_checks(brief.acceptance_criteria, contract, scope_paths=brief.write_scope)
        red = [(ac.id, (ac.check or "").strip()) for ac in criteria if ac.mode == "red_to_green"]
        if not red:
            continue
        try:
            observed = json.loads(task.get("result_json") or "{}")["observed"]["checks"]
        except (ValueError, KeyError, TypeError):
            observed = []
        if not isinstance(observed, list):
            observed = []
        evidence = {
            (str(check.get("id")), str(check.get("cmd")).strip()): check.get("red_case_ids")
            for check in observed
            if isinstance(check, dict) and check.get("passed") is True and check.get("mode") == "red_to_green"
        }
        for key, cmd in red:
            if cmd not in targets:
                continue
            cases = targets[cmd]
            ids = evidence.get((key, cmd))
            if not isinstance(ids, list) or not ids or not all(isinstance(case, str) and case for case in ids):
                missing.add(cmd)
            else:
                cases.update(ids)
    return {key: [] if cmd in missing else sorted(targets[cmd]) for key, cmd in active.items()}


def integration_checks_error(
    row: dict[str, Any], checks: list[AcceptanceCriterion],
    writers: list[tuple[dict[str, Any], TaskBrief]], contract: ProjectContract,
    *, changed_files: Sequence[str] | None = None,
) -> str:
    """Delivery and DAG resume must agree on the exact checks a full proof attests to."""
    try:
        entries = json.loads(row.get("checks_json") or "[]")
    except (TypeError, ValueError):
        return "unreadable checks_json in integration verification proof"
    if not isinstance(entries, list):
        return "invalid checks_json in integration verification proof"
    if any(isinstance(r, dict) and "logical_id" in r for r in entries):
        try:
            if changed_files is not None:
                project, _ = merge_effective_checks([], contract, scope_paths=list(changed_files) or None)
            else:
                active = {(ac.id, (ac.check or "").strip(), resolve_check_mode(ac.id, ac.mode)) for ac in checks}
                configured: list[FrozenCheckSpec | PathGateSpec] = [
                    *contract.verification.frozen_checks, *contract.verification.path_gates,
                ]
                project = list({
                    ac.id: AcceptanceCriterion(id=ac.id, text=ac.id, check=ac.cmd, mode=ac.mode, kind=ac.kind)
                    for ac in configured
                    if (ac.id, ac.cmd.strip(), resolve_check_mode(ac.id, ac.mode)) in active
                }.values())
            logical = _logical_integration_checks(writers, contract, project)
        except ValueError as exc:
            return f"integration check conflict: {exc}"
        if len(logical) != len(entries):
            return "incomplete logical integration proof"
        for c, entry in zip(logical, entries, strict=True):
            if (not isinstance(entry, dict) or entry.get("logical_id") != c.logical_id or entry.get("id") != c.logical_id
                    or not entry.get("execution_id") or not entry.get("evidence_digest") or not entry.get("evidence_ref")
                    or entry.get("mode") != c.original_mode or entry.get("cmd") != c.cmd):
                return "mismatched logical integration proof"
            evidence = {k: v for k, v in entry.items() if k not in ("evidence_ref", "evidence_digest")}
            encoded = json.dumps(evidence, sort_keys=True, separators=(",", ":")).encode()
            if entry["evidence_digest"] != hashlib.sha256(encoded).hexdigest():
                return "mismatched logical evidence digest"
        checks = [AcceptanceCriterion(id=c.logical_id, text=c.original_id, mode=c.original_mode, check=c.cmd) for c in logical]
    executed: dict[tuple[str, str], dict[str, Any]] = {}
    for entry in entries:
        if not isinstance(entry, dict):
            return "invalid check entry in integration verification proof"
        if entry.get("passed") is not True:
            return f"integration verification proof contains failed check {entry.get('id')!r}"
        cmd = entry.get("cmd")
        if isinstance(cmd, str) and cmd.strip():
            key = (str(entry.get("id") or ""), cmd.strip())
            if key in executed:
                return f"duplicate check in integration proof: {key[0]}"
            executed[key] = entry
    if not executed:
        return "integration verification proof contains zero executed passing checks"
    try:
        if "logical_id" in entries[0]:
            targets = {c.logical_id: list(c.required_case_ids) for c in logical
                       if c.original_mode == "red_to_green" and is_pytest_command(c.cmd)}
        else:
            targets = _integration_red_cases(writers, checks, contract)
    except ValueError as exc:
        return f"integration check conflict: {exc}"
    for ac in checks:
        stored = executed.get((ac.id, (ac.check or "").strip()))
        if stored is None:
            return f"required project/task check(s) missing from integration proof: {ac.id}"
        if resolve_check_mode(ac.id, ac.mode) in ("must_pass", "red_to_green"):
            code = stored.get("exit_code")
            if type(code) is not int or code != 0:
                return f"required must_pass check(s) do not have exit_code==0 in integration proof: {ac.id}"
        if ac.id in targets and (not targets[ac.id] or stored.get("red_case_ids") != targets[ac.id]):
            return f"missing or stale pytest regression evidence: {ac.id}"
    if any(entry.get("verification_version") != VERIFICATION_VERSION for entry in entries):
        return "legacy integration proof requires fresh full verification"
    return ""


def _clean_freeze_pattern(pat: str) -> str:
    clean = pat.replace("\\", "/").strip()
    while clean.startswith("./") or clean.startswith("/"):
        clean = clean[2:] if clean.startswith("./") else clean[1:]
    if clean.endswith("/"):
        stripped = clean.rstrip("/")
        clean = (stripped + "/") if stripped else ""
    return clean


def _materialize_git_freeze_dir(
    run_dir: Path, int_wt: Path, *, base_commit: str, frozen_paths: list[str],
) -> Path | None:
    cleaned = [c for p in frozen_paths if (c := _clean_freeze_pattern(p))]
    if not cleaned:
        return None
    tree_raw = _git(int_wt, "ls-tree", "-r", "-z", base_commit)
    run_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=run_dir) as scratch:
        staging = Path(scratch) / "base"
        staging.mkdir()
        extracted = 0
        for entry in tree_raw.split(b"\0"):
            if not entry or b"\t" not in entry:
                continue
            meta_b, rel_b = entry.split(b"\t", 1)
            parts = meta_b.decode("ascii", errors="replace").split()
            if len(parts) < 3 or parts[0] not in ("100644", "100755"):
                continue
            rel = os.fsdecode(rel_b)
            if not any(path_matches_pattern(rel, pat) for pat in cleaned):
                continue
            dst = staging.joinpath(*rel.split("/"))
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(_git(int_wt, "cat-file", "blob", parts[2]))
            extracted += 1
        if not extracted:
            return None
        return freeze_test_paths(source_root=staging, run_dir=run_dir, frozen_paths=frozen_paths, base_commit=base_commit)


def _resolve_integration_freeze_dir(
    run_dir: Path, *, project_root: Path, int_wt: Path, base_commit: str | None, frozen_paths: list[str],
) -> Path | None:
    if not base_commit:
        int_manifest = run_dir / "integration" / "manifest.json"
        if int_manifest.is_file():
            try:
                manifest_data = json.loads(int_manifest.read_text(encoding="utf-8"))
            except ValueError as exc:
                raise ValueError(f"Malformed integration manifest {int_manifest}: {exc}") from exc
            if not isinstance(manifest_data, dict) or not isinstance(manifest_data.get("files"), dict):
                raise ValueError(
                    f"Corrupt integration manifest {int_manifest}: expected JSON object with 'files' map"
                )
    legacy = run_dir / "frozen_tests"
    if not frozen_paths:
        return legacy if (legacy / "manifest.json").is_file() else None
    candidate = resolve_freeze_dir(run_dir, base_commit=base_commit, frozen_paths=frozen_paths)
    assert candidate is not None  # `frozen_paths` is non-empty here
    candidate_manifest = candidate / "manifest.json"
    if candidate_manifest.is_file():
        # A non-Git run reuses ONE `frozen_tests` directory, so a manifest frozen by an earlier task
        # may cover only a subset of the integrated task's `merged_frozen` paths.  Expand it first:
        # returning the stale manifest would leave newly merged frozen tests unprotected.
        try:
            manifest_data = json.loads(candidate_manifest.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            # Corrupt manifest: let verification fail closed on it instead of silently rebuilding.
            return candidate
        known_patterns: set[str] | None = None
        if isinstance(manifest_data, dict) and isinstance(manifest_data.get("patterns", []), list):
            known_patterns = {str(pattern) for pattern in manifest_data.get("patterns", [])}
        if known_patterns is not None and all(p in known_patterns for p in frozen_paths):
            return candidate
        if known_patterns is not None:
            if base_commit:
                expanded = _materialize_git_freeze_dir(
                    run_dir, int_wt, base_commit=base_commit, frozen_paths=frozen_paths
                )
            else:
                source = (
                    (run_dir / "baseline_snapshot")
                    if (run_dir / "baseline_snapshot").is_dir()
                    else project_root
                )
                expanded = freeze_test_paths(
                    source_root=source, run_dir=run_dir, frozen_paths=frozen_paths, base_commit=None
                )
            if expanded is not None and (expanded / "manifest.json").is_file():
                return expanded
        return candidate
    if base_commit:
        materialized = _materialize_git_freeze_dir(run_dir, int_wt, base_commit=base_commit, frozen_paths=frozen_paths)
    else:
        source = (run_dir / "baseline_snapshot") if (run_dir / "baseline_snapshot").is_dir() else project_root
        materialized = freeze_test_paths(source_root=source, run_dir=run_dir, frozen_paths=frozen_paths, base_commit=None)
    if materialized is not None and (materialized / "manifest.json").is_file():
        return materialized
    if (legacy / "manifest.json").is_file():
        return legacy
    raise RuntimeError(f"Unable to materialize frozen test manifest for frozen_paths={frozen_paths!r}")


def _write_readonly_proof(proof_path: Path, payload: dict[str, Any]) -> None:
    if proof_path.exists():
        try:
            os.chmod(proof_path, 0o644)
        except OSError:
            pass
    write_text_atomic(proof_path, json.dumps(payload, indent=2, ensure_ascii=False))
    try:
        os.chmod(proof_path, 0o444)
    except OSError:
        pass


def _read_verification_failure_marker(run_dir: Path) -> tuple[str, str | None] | None:
    marker = run_dir / "integration" / "verification-failure.txt"
    if not marker.is_file():
        return None
    try:
        raw = marker.read_text("utf-8", errors="replace").strip()
    except OSError as exc:
        return f"verification-failure marker unreadable: {exc}", None
    marker_state, detail_lines = None, []
    for line in raw.splitlines():
        if line.startswith("integration_state:"):
            marker_state = line.split(":", 1)[1].strip() or None
        else:
            detail_lines.append(line)
    return ("\n".join(detail_lines).strip() or raw), marker_state


def _has_pending_native_review(tasks: list[dict[str, Any]]) -> str | None:
    completed = (TaskState.SUCCEEDED.value, TaskState.ACCEPTED.value)
    review_completed = (*completed, TaskState.FINDINGS_LOGGED.value)
    authors = collect_target_author_families(tasks, target="workspace_diff")
    latest_self_write = ""
    reviews_done: list[str] = []
    for t in tasks:
        try:
            brief = TaskBrief.model_validate_json(t["brief_json"])
        except Exception:
            continue
        if (brief.role == TaskRole.VERIFY_REVIEW and brief.review_target in ("integration", "workspace_diff")
                and t.get("state") in ("prepared", "queued", "running", "needs_decision")):
            return brief.review_target
        try:
            result = json.loads(t.get("result_json") or "{}")
        except (TypeError, ValueError, RecursionError):
            result = {}
        if not isinstance(result, dict):
            result = {}
        done_at = str(result.get("completed_at") or t.get("updated_at") or "")
        if t.get("agent_id") == "native:self" and brief.access == AccessMode.WRITE:
            if t.get("state") in completed:
                latest_self_write = max(latest_self_write, done_at)
            continue
        obs = result.get("observed")
        if (
            t.get("state") in review_completed and t.get("role") == TaskRole.VERIFY_REVIEW
            and brief.role == TaskRole.VERIFY_REVIEW and brief.review_target in ("workspace_diff", "integration")
            and not brief.review_paths and not has_delta_pack(brief.upstream_refs)
            and not any(Path(ref).name.startswith(f"blind-{brief.review_target}-focused-") for ref in brief.upstream_refs)
            and isinstance(obs, dict) and obs.get("review_verdict") == "pass"
            and obs.get("review_coverage_ok") is not False
            and evaluate_reviewer_independence(
                task_family=t.get("family"), observed_family=obs.get("family"), author_families=authors,
                observed_independence=obs.get("review_independence", "independent"), require_non_empty_authors=True,
                reviewer_families=obs.get("author_families"),
            ).independent
        ):
            reviews_done.append(done_at)
    if latest_self_write and not any(done > latest_self_write for done in reviews_done):
        return "workspace_diff"
    return None


def _scoped_write_tasks(
    tasks: list[dict[str, Any]], merged_log_ids: set[str],
) -> list[tuple[dict[str, Any], TaskBrief]]:
    out: list[tuple[dict[str, Any], TaskBrief]] = []
    for task in tasks:
        tid = str(task.get("task_id") or "")
        if not (task.get("integrated") or task.get("state") == TaskState.ACCEPTED.value
                or tid in merged_log_ids):
            continue
        try:
            brief = TaskBrief.model_validate_json(task["brief_json"])
        except Exception as exc:
            raise ValueError(f"Task {tid} has unreadable/corrupt brief_json") from exc
        if brief.access == AccessMode.WRITE:
            out.append((task, brief))
    return out


_MAX_NON_GIT_MANIFEST_BYTES = 16 * 1024 * 1024


def _read_non_git_manifest_pinned(
    run_dir: Path,
) -> tuple[str | None, dict[str, dict[str, Any]] | None, str | None]:
    """Read `integration/manifest.json` once (bounded, non-symlink) and return `(sha256, files_copy, err)`."""
    dir_err = _integration_dir_reparse_error(run_dir)
    if dir_err is not None:
        return None, None, dir_err
    manifest = run_dir / "integration" / "manifest.json"
    try:
        if is_reparse_or_symlink(manifest):
            return None, None, f"Integration manifest {manifest} is a symlink or reparse point."
    except OSError as exc:
        return None, None, f"Unable to inspect integration manifest: {exc}"
    if not manifest.is_file():
        return None, None, None
    try:
        st = os.lstat(manifest)
        if not stat.S_ISREG(st.st_mode):
            return None, None, f"Integration manifest {manifest} is not a regular file."
        if st.st_size > _MAX_NON_GIT_MANIFEST_BYTES:
            return None, None, f"Integration manifest exceeds max size ({st.st_size} bytes)."
        raw = manifest.read_bytes()
        if len(raw) > _MAX_NON_GIT_MANIFEST_BYTES:
            return None, None, f"Integration manifest exceeds max size ({len(raw)} bytes)."
        digest = hashlib.sha256(raw).hexdigest()
        data = json.loads(raw.decode("utf-8"))
    except (OSError, ValueError) as exc:
        return None, None, f"Unable to parse integration manifest: {exc}"
    if not isinstance(data, dict) or not isinstance(data.get("files"), dict):
        return None, None, "Integration manifest is missing a valid 'files' mapping."
    pinned_files: dict[str, dict[str, Any]] = {}
    for rel, info in data["files"].items():
        if not isinstance(rel, str) or not isinstance(info, dict):
            return None, None, f"Integration manifest has malformed entry for {rel!r}."
        if "baseline_sha256" not in info or "new_sha256" not in info:
            return None, None, f"Integration manifest entry for {rel!r} lacks SHA-256 fields."
        pinned_files[rel] = dict(info)
    return digest, pinned_files, None


def collect_integration_observations(
    ledger: Ledger, run: dict[str, Any], directory: Path, tree: Path, frozen: Path | None,
    state: str, spec: str, contract: ProjectContract, catalog: Mapping[str, Mapping[str, Any]],
    requested: list[str],
) -> dict[str, dict[str, Any]]:
    """Reconstruct the FULL verifier's inputs independently. Unprovable inputs are misses."""
    from oh_bros.quality.verifier import _execution_plan, _resource_bucket

    rid, gen, base = run["run_id"], run["integration_verify_gen"], run.get("base_commit")
    root = Path(run["project_root"])
    proof_path = directory / "integration" / "proof.json"
    iv = ledger.get_integration_verification(rid, integration_state_id=state, spec_digest=spec)
    latest = max(ledger.list_integration_verifications(rid), key=lambda r: (r["created_at"], r["id"]), default=None)
    if (not iv or iv != latest or not iv["passed"] or iv["verification_level"] != "full" or _integration_dir_reparse_error(directory)
            or is_reparse_or_symlink(proof_path) or _verification_deferred(directory)
            or (proof_path.parent / "verification-failure.txt").exists()):
        return {}
    proof = json.loads(proof_path.read_text(encoding="utf-8"))
    merged = {r["task_id"] for r in ledger.list_integrations(rid) if r["status"] == "merged"}
    writers = _integrated_write_tasks(ledger.list_tasks(rid), merged)
    changed = _integrated_changed_files(directory, tree, base_commit=base, strict=True)
    logical: list[LogicalCheck] = []
    checks, patterns = _collect_integration_checks(writers, contract, changed_files=changed, logical_out=logical)
    updates = _integration_frozen_updates(writers, changed)
    rows = json.loads(iv["checks_json"])
    expected = dict(run_id=rid, integration_state_id=state, spec_digest=spec, verification_level="full",
                    verify_gen=gen, checks=rows, frozen_paths=patterns,
                    effective_spec_digest=compute_effective_spec_digest(checks, patterns, allowed_updates=updates))
    if (proof["passed"] is not True or any(proof[k] != v for k, v in expected.items())
            or integration_checks_error(iv, checks, writers, contract, changed_files=changed) or updates):
        return {}
    manifest = directory / "integration" / "hydration" / "hydration_manifest.json"
    try:
        if is_reparse_or_symlink(manifest.parent) or is_reparse_or_symlink(manifest):
            return {}
        if manifest.exists() and not manifest.is_file():
            return {}
        data = json.loads(manifest.read_text(encoding="utf-8")) if manifest.exists() else {}
        extra_env = _manifest_extra_env(data, tree)
    except (OSError, ValueError):
        return {}
    if contract.verification.baseline_required and (base or (directory / "baseline_snapshot").is_dir()):
        originals = {(t["task_id"], i): ac for t, b in writers for i, ac in enumerate(b.acceptance_criteria)}
        originals_by_id = {ac.id: ac for ac in merge_effective_checks([], contract, scope_paths=changed or None)[0]}
        repo_hash = hashlib.sha256(str(root.resolve()).encode("utf-8")).hexdigest()[:12]
        commit_key = base or baseline_identity(directory / "baseline_snapshot", None)[0]
        eff_env = effective_allowlist_env(root, contract.verification.env_allowlist, extra_env=extra_env)
        frozen_digest = compute_frozen_dir_digest(frozen)
        baseline_map: dict[str, dict[str, object]] = {}
        for lc in logical:
            check = (originals.get((lc.task_id, lc.ordinal)) or originals_by_id[lc.original_id]).model_copy(
                update={"id": lc.logical_id})
            key = baseline_cache_key(check, contract, project_root=root, effective_env=eff_env, frozen_digest=frozen_digest)
            if (cached := ledger.get_baseline(repo_hash=repo_hash, base_commit=commit_key, check_id=key)) is not None:
                baseline_map[lc.logical_id] = cached
        logical = [lc.model_copy(update={"baseline_ref": _full_digest(baseline_map[lc.logical_id])})
                   if lc.logical_id in baseline_map else lc for lc in logical]
    fingerprint = _binding_tree(
        tree,
        workspace=True,
        targets=_hydration_manifest_allowed_reparse_targets(directory),
        identities=_hydration_manifest_allowed_reparse_identities(directory),
        git=bool(base),
    )
    if base:
        diff = hashlib.sha256(_git(tree, "diff", *_DIFF_OPTIONS, base, "HEAD", "--")).hexdigest()
    else:
        diff = _read_non_git_manifest_pinned(directory)[0] or ""
        if not diff:
            return {}
    try:
        binding = build_integration_verification_binding(
            run_id=rid, git_state=state if base else None, intent_revision=run["intent_revision"],
            verify_gen=gen, writers=writers, logical=logical, frozen_paths=patterns, allowed_updates=updates,
            contract=contract, contract_sha256=compute_contract_sha256(root),
            adjudications=ledger.list_finding_adjudications(rid),
            diff_sha256=diff, tree_fingerprint=fingerprint, frozen_dir_digest=_binding_tree(frozen),
            canonical_env=_canonical_binding_env(tree, root, contract, extra_env),
            plugins=_binding_plugins(), lockfiles=_binding_lockfiles(tree),
        )
    except ValueError:
        return {}
    raw_env = build_isolated_env(work_dir=tree, project_root=root)
    _set_env_ci(raw_env, effective_allowlist_env(root, contract.verification.env_allowlist))
    _set_env_ci(raw_env, extra_env)
    _, safe = _execution_plan(logical, tree, raw_env, binding.binding_sha256, False, {}, directory)
    hits = {}
    for cid in requested:
        candidates = [c for c in logical if cid in (c.original_id, f"{c.task_id}:{c.original_id}")]
        if len(candidates) != 1:
            continue
        c, pinned = candidates[0], catalog[cid]
        if (c.logical_id not in safe or _resource_bucket(c.cmd) not in ("static", "heavy_pytest")
                or c.cmd != pinned["cmd"] or c.original_mode not in ("must_pass", "no_regression")
                or pinned["mode"] != c.original_mode
                or c.kind != classify_check_kind(c.cmd, explicit_kind=pinned.get("kind") or None)
                or c.required_case_ids or _CHECK_NONDETERMINISTIC_RE.search(c.cmd + " " + cid)):
            continue
        obs = ledger.get_integration_observation(rid, state_id=state, spec_digest=spec, verify_gen=gen, logical_id=c.logical_id)
        if not obs or VerificationBinding.model_validate_json(obs["binding_json"]) != binding:
            continue
        row = json.loads(obs["result_json"])
        evidence = hashlib.sha256(obs["result_json"].encode()).hexdigest()
        base_rc = row.get("baseline_exit_code")
        if (row["kind"] == c.kind and row["execution_id"] == obs["execution_id"] and row["logical_id"] == c.logical_id
                and row["original_id"] == c.original_id and row["task_id"] == c.task_id and row["ordinal"] == c.ordinal
                and row.get("passed") is True and type(row.get("exit_code")) is int and row["exit_code"] == 0
                and isinstance(row.get("excerpt"), str) and not row.get("red_case_ids")
                and not row.get("preexisting_failures")
                and (base_rc is None or (type(base_rc) is int and base_rc == 0))
                and row["verification_version"] == binding.verification_version and obs["evidence_digest"] == evidence
                and dict(row, evidence_digest=evidence, evidence_ref=[rid, state, spec, gen, c.logical_id]) in rows):
            hits[cid] = dict(row, binding_sha256=binding.binding_sha256, evidence_digest=evidence)
    current = ledger.get_run(rid) or {}
    return hits if current.get("integration_verify_gen") == gen and current.get("intent_revision") == run["intent_revision"] else {}


def collect_release_gate_evidence(run: dict[str, Any], run_dir: Path, ledger: Ledger) -> dict[str, Any]:
    """Compute current verification proof, active failures, and independent review status for a run."""
    run_id, project_root = run["run_id"], Path(run["project_root"])
    contract = load_project_contract(project_root)
    list_adjudications = getattr(ledger, "list_finding_adjudications", None)
    adjudications = list_adjudications(run_id) if callable(list_adjudications) else []
    current_policy_digest = compute_review_policy_digest(contract, adjudications)
    current_contract_sha = compute_contract_sha256(project_root) or "none"
    tasks = ledger.list_tasks(run_id)
    merged_log_ids = {str(r["task_id"]) for r in ledger.list_integrations(run_id) if r.get("status") == "merged"}
    active_failures: list[str] = []
    corrupt_brief_error: str | None = None
    try:
        integrated_writers = _integrated_write_tasks(tasks, merged_log_ids)
    except ValueError as exc:
        integrated_writers = []
        corrupt_brief_error = f"corrupt_brief_json:{exc}"
        active_failures.append(corrupt_brief_error)
    try:
        scoped_writers = _scoped_write_tasks(tasks, merged_log_ids)
    except ValueError as exc:
        scoped_writers = []
        msg = f"corrupt_brief_json:{exc}"
        corrupt_brief_error = corrupt_brief_error or msg
        if msg not in active_failures:
            active_failures.append(msg)
    spec_digest = compute_spec_digest([brief for _, brief in integrated_writers])
    base, int_wt_str = run.get("base_commit"), run.get("integration_worktree")
    int_wt = Path(int_wt_str) if int_wt_str and Path(int_wt_str).is_dir() else None
    approved_manifest_sha256: str | None = None
    approved_manifest_files: dict[str, dict[str, Any]] | None = None
    manifest_pin_error: str | None = None
    if not base:
        approved_manifest_sha256, approved_manifest_files, manifest_pin_error = (
            _read_non_git_manifest_pinned(run_dir)
        )
        if manifest_pin_error is not None:
            active_failures.append(f"manifest_error:{manifest_pin_error}")
    state_id = _integration_state_id(run_dir, int_wt, git=bool(base)) if int_wt is not None else None
    if (
        not base
        and state_id is not None
        and state_id.startswith("manifest-sha256:")
        and manifest_pin_error is None
    ):
        expected_prefix = f"manifest-sha256:{approved_manifest_sha256 or 'missing'}:"
        if not state_id.startswith(expected_prefix):
            manifest_pin_error = "Integration manifest changed during release gate evaluation."
            active_failures.append("manifest_error:changed_during_gate")
    changed_files_error: str | None = None
    try:
        changed_files = (
            _integrated_changed_files(run_dir, int_wt, base_commit=base, strict=True)
            if int_wt is not None else []
        )
    except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
        # A release-gate/apply preview must fail closed: silently degrading an unreadable diff or
        # corrupt manifest to "no changed files" would skip every path-gated check while still
        # reporting `proof_ok=True`.
        changed_files = []
        changed_files_error = f"changed_files_error:{exc}"
        active_failures.append(changed_files_error)
    try:
        effective_checks, effective_frozen = _collect_integration_checks(
            integrated_writers, contract, changed_files=changed_files
        )
    except ValueError as exc:
        effective_checks = []
        effective_frozen = []
        active_failures.append(f"check_conflict:{exc}")
    effective_spec_digest = compute_effective_spec_digest(
        effective_checks, effective_frozen, allowed_updates=_integration_frozen_updates(integrated_writers, changed_files)
    )
    for task, _ in scoped_writers:
        try:
            obs = json.loads(task.get("result_json") or "{}").get("observed")
        except (TypeError, ValueError, AttributeError):
            continue
        if isinstance(obs, dict):
            for key in ("test_tampering_detected", "scope_violations", "reparse_violations"):
                if obs.get(key):
                    active_failures.append(f"{key}:{task['task_id']}")
    marker_info = _read_verification_failure_marker(run_dir)
    if marker_info is not None and (marker_info[1] is None or state_id is None or marker_info[1] == state_id):
        active_failures.append(f"verification_failure_marker:{marker_info[0][:200]}")
    deferred_pending = _verification_deferred(run_dir)
    proof_row = (
        ledger.get_integration_verification(
            run_id,
            integration_state_id=state_id,
            spec_digest=spec_digest,
            verification_level="full",
        )
        if state_id is not None
        else None
    )
    if proof_row is not None and not bool(proof_row["passed"]):
        active_failures.append("integration_verification_failed")
    _risk_order = (RiskLevel.LOW, RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL)
    _risk_rank = {r: idx for idx, r in enumerate(_risk_order)}
    effective_risks: list[RiskLevel] = []
    for t, b in scoped_writers:
        raw_eff = (
            ledger.get_effective_risk(str(t["task_id"]), default_risk=b.risk.value)
            if hasattr(ledger, "get_effective_risk")
            else b.risk.value
        )
        try:
            eff_r = RiskLevel(str(raw_eff).strip().lower())
        except ValueError:
            eff_r = b.risk
        effective_risks.append(eff_r if _risk_rank[eff_r] >= _risk_rank[b.risk] else b.risk)
    risk_effective_final = (
        max(effective_risks, key=lambda r: _risk_rank[r]) if effective_risks else RiskLevel.LOW
    )
    strict = bool(scoped_writers) and (
        contract.verification.require_checks == "all"
        or risk_effective_final in (RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL)
        or any(str(t.get("agent_id")) == "native:self" for t, _ in scoped_writers)
    )
    proof_passed: bool | None = None if proof_row is None else bool(proof_row["passed"])
    proof_ok = proof_passed is True
    if proof_ok and effective_checks and proof_row is not None:
        proof_ok = not integration_checks_error(
            proof_row, effective_checks, integrated_writers, contract, changed_files=changed_files
        )
    if deferred_pending:
        proof_ok = False
    if changed_files_error is not None or corrupt_brief_error is not None or manifest_pin_error is not None:
        proof_ok = False
    if proof_ok and scoped_writers and proof_row is not None:
        # The ledger row alone cannot prove WHICH effective spec was verified: a project contract
        # change (e.g. a new `frozen_paths` entry) does not alter any task brief, so the proof document
        # must bind the effective checks + frozen paths too.
        proof_file = run_dir / "integration" / "proof.json"
        proof_doc_matched = False
        if proof_file.is_file():
            try:
                proof_doc = json.loads(proof_file.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                proof_doc = None
                proof_ok = False
            else:
                if not isinstance(proof_doc, dict):
                    proof_ok = False
                elif (
                    proof_doc.get("run_id") == run_id
                    and proof_doc.get("integration_state_id") == state_id
                    and proof_doc.get("spec_digest") == spec_digest
                ):
                    proof_doc_matched = True
                    if effective_checks and proof_doc.get("checks") != json.loads(proof_row["checks_json"]):
                        proof_ok = False
                    if proof_doc.get("verification_level", "full") != "full":
                        # An incremental proof document can never satisfy the full-suite release gate.
                        proof_ok = False
                    stored_effective = proof_doc.get("effective_spec_digest")
                    if proof_doc.get("passed") is not True:
                        proof_ok = False
                    elif stored_effective != effective_spec_digest and (
                        "effective_spec_digest" in proof_doc or effective_frozen
                    ):
                        proof_ok = False
        if proof_ok and not proof_doc_matched and effective_frozen:
            # Ledger-only row (or older proof.json superseded by a direct ledger entry) while the
            # effective spec requires frozen tests: without a matching `proof.json` binding
            # `effective_spec_digest` for `(run_id, state_id, spec_digest)`, a ledger-only row
            # cannot prove that every pattern in `effective_frozen` was frozen and verified at proof
            # time (e.g. non-Git `frozen_tests/manifest.json` is mutably extended by later tasks).
            proof_ok = False
    author_families = sorted(collect_target_author_families(
        tasks, target="integration", merged_log_ids=merged_log_ids,
    ))
    seen_families: set[str] = set()
    latest_by_family: dict[str, tuple[str, str]] = {}
    delivered_unions: dict[str, list[str]] = {}
    non_independent_veto = False
    author_set = set(author_families)
    list_findings = getattr(ledger, "list_review_findings", None)
    findings = list_findings(run_id) if callable(list_findings) else []
    blocking = [
        f for f in findings
        if f["severity"] in ("high", "blocker") and f.get("status") not in ("resolved", "adjudicated")
    ]
    fresh_after = max((str(f.get("updated_at") or "") for f in blocking), default="")
    plan_v2 = bool(findings) or load_perf_rollout_config().review_plan_v2
    if scoped_writers and plan_v2:
        strict = True
        if proof_row:
            fresh_after = max(fresh_after, proof_row["created_at"])

    def _review_order_key(row: dict[str, Any]) -> tuple[str, int, str]:
        try:
            attempt_num = int(row.get("attempt") or 0)
        except (TypeError, ValueError):
            attempt_num = 0
        return (str(row.get("created_at") or ""), attempt_num, str(row.get("task_id") or ""))

    if state_id is not None:
        ordered_tasks = sorted(tasks, key=_review_order_key, reverse=True)
        for t in ordered_tasks:
            if str(t.get("state")) not in (
                TaskState.SUCCEEDED.value,
                TaskState.ACCEPTED.value,
                TaskState.FINDINGS_LOGGED.value,
            ):
                continue
            if str(t.get("role")) != TaskRole.VERIFY_REVIEW.value or not t.get("result_json"):
                continue
            raw_brief = t.get("brief_json")
            if str(t.get("created_at") or "") < fresh_after:
                continue
            brief_data = None
            if raw_brief not in (None, ""):
                try:
                    brief_data = TaskBrief.model_validate_json(raw_brief)
                except (TypeError, ValueError, RecursionError):
                    continue
                if brief_data.review_target != "integration" and (plan_v2 or brief_data.review_target is not None):
                    continue
            elif plan_v2:
                continue
            try:
                obs = json.loads(t["result_json"]).get("observed")
            except (TypeError, ValueError, AttributeError):
                continue
            if not isinstance(obs, dict):
                continue
            obs_contract_sha = str(obs.get("contract_sha256") or "")
            if (
                obs.get("review_target") != "integration"
                or obs.get("integration_state_id") != state_id
                or obs.get("spec_digest") != spec_digest
                or str(obs.get("review_policy_digest") or "") != current_policy_digest
                or (obs_contract_sha and obs_contract_sha != current_contract_sha)
            ):
                continue
            verdict = str(obs.get("review_verdict") or "").strip().casefold() or "unknown"
            refs = brief_data.upstream_refs if brief_data is not None else []
            if ((brief_data is not None and brief_data.review_paths)
                    or (has_delta_pack(refs) and (plan_v2 or verdict == "pass"))
                    or any(Path(ref).name.startswith("blind-integration-focused-") for ref in refs)):
                if plan_v2:
                    # Older passes on this same tree predate the diagnostic round.
                    break
                continue
            if plan_v2 and (not proof_ok or not any(Path(ref).name.startswith("blind-integration-") for ref in refs)):
                continue
            raw_task_fam = normalize_family(t.get("family"))
            raw_obs_fam = normalize_family(obs.get("family"))
            valid_extra, _ = validate_reviewer_families(obs.get("author_families"))
            raw_union = valid_extra | ({raw_task_fam, raw_obs_fam} - {""})
            if raw_union & author_set:
                continue
            eligibility = evaluate_reviewer_independence(
                task_family=t.get("family"), observed_family=obs.get("family"), author_families=author_families,
                observed_independence=obs.get("review_independence", "independent"),
                reviewer_families=obs.get("author_families"),
                strict_family_match=plan_v2, allow_legacy_alias=not plan_v2,
            )
            eff_fam = eligibility.normalized_family
            fam_key = eff_fam or raw_task_fam
            if fam_key and fam_key in seen_families:
                continue
            if not eligibility.independent:
                # Trust checks reject degraded rows by definition. Only a raw failure
                # or explicitly failed coverage should veto other families' passes.
                raw_cov_failed = obs.get("review_coverage_ok") is False
                effective_verdict = "unverified" if verdict == "pass" and raw_cov_failed else verdict
                if effective_verdict == "pass" and eligibility.reason != "degraded":
                    continue
                if fam_key:
                    seen_families.add(fam_key)
                if effective_verdict != "pass":
                    non_independent_veto = True
                continue
            if verdict == "pass":
                from oh_bros.quality.review_orchestrator import review_evidence_trusted

                coverage = obs.get("review_coverage_ok")
                if brief_data is not None and (plan_v2 or isinstance(coverage, bool)):
                    coverage, _ = review_evidence_trusted(
                        brief=brief_data, task_row=t, observed=obs, run_row=run,
                    )
                if coverage is False or (plan_v2 and coverage is not True):
                    verdict = "unverified"
            if not eff_fam:
                continue
            seen_families.add(eff_fam)
            union, _ = reviewer_family_union(
                task_family=eff_fam, observed_family=obs.get("family"), reviewer_families=obs.get("author_families"),
                strict_family_match=plan_v2, allow_legacy_alias=not plan_v2,
            )
            delivered_unions[eff_fam] = sorted(union)
            latest_by_family[eff_fam] = (str(t["task_id"]), verdict)
    if non_independent_veto and "non_independent_review_failed" not in active_failures:
        active_failures.append("non_independent_review_failed")
    delivered_families = list(delivered_unions)
    review_verdicts = [latest_by_family[fam][1] for fam in delivered_families]
    passing_review_id: str | None = next(
        (latest_by_family[fam][0] for fam in delivered_families if latest_by_family[fam][1] == "pass"),
        None,
    )
    review_pending = _has_pending_native_review(tasks)
    if blocking:
        review_pending = "integration"
    current = _git_revision(project_root) if base and int_wt is not None and detect_git_repo(project_root)[0] else None
    return {
        "state_id": state_id,
        "spec_digest": spec_digest,
        "review_policy_digest": current_policy_digest,
        "contract_sha256": current_contract_sha,
        "effective_checks": [ac.id for ac in effective_checks],
        "active_failures": active_failures,
        "strict": strict,
        "proof_passed": proof_passed,
        "proof_ok": proof_ok,
        "verification_deferred": deferred_pending,
        "risk_effective_final": risk_effective_final.value,
        "delivered_review_families": delivered_families,
        "delivered_review_family_unions": list(delivered_unions.values()),
        "author_families": author_families,
        "review_verdicts": review_verdicts,
        "base": base,
        "current": current,
        "base_moved": bool(current and current != base and run.get("applied_state") not in ("applying", "applied")),
        "effective_spec_digest": effective_spec_digest,
        "review_task_id": passing_review_id,
        "review_pending": review_pending,
        "approved_manifest_sha256": approved_manifest_sha256,
        "approved_manifest_files": approved_manifest_files,
    }


def _evaluate_release_gate(
    run: dict[str, Any], run_dir: Path, ledger: Ledger, *, mode: str = "apply", override_reason: str = "",
    manual_merge: bool = False, preview_project: Path | None = None,
) -> dict[str, Any]:
    evidence = collect_release_gate_evidence(run, run_dir, ledger)
    if manual_merge:
        # HEAD must normally equal base before apply. After a manual merge we instead
        # verify the approved tip's ancestry in HEAD (or audit a squash/cherry-pick).
        evidence = {**evidence, "base_moved": False}
    if preview_project is not None and run.get("base_commit") and evidence["proof_ok"] and not evidence["base_moved"]:
        try:
            _preview_git_delivery(run, run_dir, preview_project, evidence)
        except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
            evidence["active_failures"].append(f"git_delivery_conflict:{exc}"[:400])
    decision = evaluate_release_gate_policy(evidence, mode=mode, override_reason=override_reason)
    return {**evidence, "release_gate": decision, "delivery_gate": decision["delivery_gate"],
            "review_ok": decision["review_ok"],
            "required_review_families": decision["delivery_gate"]["required_review_families"]}


def _delivery_tree(project: Path, paths: list[str], *commits: str) -> str:
    """Require the index and files to agree on ONE complete image of the affected paths."""
    trees = {sha: _tree_entries_for_paths(project, sha, paths) for sha in commits}
    index, unmerged = _index_entries_for_paths(project, paths)
    tracked_dirs = {parent for name in index for parent in _path_and_ancestors(name)[:-1]}
    regular = []
    for rel in paths:
        entry = index.get(rel)
        trees = {sha: tree for sha, tree in trees.items() if _entries_equal(entry, tree[rel])}
        if not trees or rel in unmerged or not _is_safe_repo_rel(rel):
            raise _FileConflict([rel])
        # A file/directory swap includes both the old file and the leaves below it.
        # A tracked regular ancestor is checked separately and precludes those leaves.
        if entry is None and any(p in index and index[p].mode in ("100644", "100755") for p in _path_and_ancestors(rel)[:-1]):
            continue
        if _has_reparse_parent(project, rel):
            raise _FileConflict([rel])
        path = project / rel
        if entry is None:
            try:
                mode = path.lstat().st_mode
            except FileNotFoundError:
                continue
            except OSError as exc:
                raise _FileConflict([rel]) from exc
            if rel not in tracked_dirs or not stat.S_ISDIR(mode) or is_reparse_or_symlink(path):
                raise _FileConflict([rel])
            # Some Git versions allow read-tree to remove ignored files during a
            # directory-to-file swap. Include ignored and staged additions explicitly.
            children = _git(project, "--literal-pathspecs", "ls-files", "--cached", "--others", "-z", "--", rel)
            if any(os.fsdecode(child) not in index for child in children.split(b"\0") if child):
                raise _FileConflict([rel])
        elif entry.mode in ("100644", "100755"):
            try:
                mode = path.lstat().st_mode
            except OSError as exc:
                raise _FileConflict([rel]) from exc
            if not stat.S_ISREG(mode) or is_reparse_or_symlink(path):
                raise _FileConflict([rel])
            if sys.platform != "win32" and bool(mode & 0o111) != (entry.mode == "100755"):
                raise _FileConflict([rel])
            regular.append(rel)
        elif not _worktree_entry_matches(_worktree_entry(project, rel)[1], entry):
            raise _FileConflict([rel])
    # Hash actual files with Git's path-specific clean filters, independent of index stat caches.
    for chunk in _chunked(regular):
        hashes = _git(project, "hash-object", "--", *chunk).decode("ascii").splitlines()
        for rel, sha in zip(chunk, hashes, strict=True):
            if index[rel].blob != sha:
                raise _FileConflict([rel])
    return next(iter(trees))


def _move_git_tree(
    project: Path, branch_ref: str, current: str, source: str, target: str, *,
    on_prepared: Callable[[], None], recovering: bool, candidate: str | None = None,
) -> dict[str, Any] | None:
    """Reserve refs before writing files. A retry may find read-tree complete but HEAD unchanged."""
    commands = f"update HEAD {target} {current}\n" if current != target else f"verify HEAD {current}\n"
    if candidate:
        commands += f"verify refs/heads/{candidate} {target}\n"
    environment = os.environ.copy()
    for variable in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"):
        environment.pop(variable, None)
    with subprocess.Popen(
        ["git", "update-ref", "--stdin"], cwd=project, env=environment,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        creationflags=_CREATE_NO_WINDOW,
    ) as tx:
        assert tx.stdin is not None and tx.stdout is not None and tx.stderr is not None
        try:
            tx.stdin.write(f"start\n{commands}prepare\n".encode())
            tx.stdin.flush()
            prepared = tx.stdout.readline().strip() == b"start: ok" and tx.stdout.readline().strip() == b"prepare: ok"
            if not prepared or _branch_ref(project) != branch_ref:
                tx.stdin.close()
                head = _git_revision(project)
                if head != current or _branch_ref(project) != branch_ref:
                    if candidate:
                        return _moved_reply("base_moved", source, head, target)
                    raise ValueError("Main branch or HEAD changed since apply.")
                if candidate:
                    tip = _git_revision(project, f"refs/heads/{candidate}")
                    if tip != target:
                        return _moved_reply("candidate_moved", source, tip, target)
                raise ValueError(tx.stderr.read().decode(errors="replace")[:600] or "Could not reserve Git refs.")

            names = _git(project, "diff", "--name-only", "--no-renames", "-z", source, target, "--")
            paths = [os.fsdecode(name) for name in names.split(b"\0") if name]
            allowed = (source, target) if recovering else (current,)
            tree = _delivery_tree(project, paths, *allowed)
            if tree != target:
                # Rewriting identical bytes changes timestamp metadata that read-tree checks.
                _git(project, "update-index", "-q", "--unmerged", "--ignore-missing", "--refresh")
                _git(project, "read-tree", "--dry-run", "-u", "-m", tree, target)
            on_prepared()
            # On a failed write leave the receipt and transitional state intact. A blanket
            # reverse update could overwrite edits made since read-tree started.
            if tree != target:
                _git(project, "read-tree", "-u", "-m", tree, target)
                _delivery_tree(project, paths, target)
            tx.stdin.write(b"commit\n")
            tx.stdin.flush()
            if tx.stdout.readline().strip() != b"commit: ok":
                raise ValueError("Git could not commit the prepared release ref transaction.")
        finally:
            tx.stdin.close()

    _delivery_tree(project, paths, target)
    if _branch_ref(project) != branch_ref or _git_revision(project) != target or _git_revision(project, branch_ref) != target:
        raise ValueError("Main branch or HEAD changed during Git delivery.")
    return None


def _moved_reply(error: str, base: str, current: str, approved_tip: str) -> dict[str, Any]:
    return {"ok": False, "error": error, "retryable": True, "base": base,
            "current": current, "approved_tip": approved_tip}


def _audit_apply_override(ledger: Ledger, run_id: str, reason: str) -> None:
    if reason:
        try:
            ledger.record_apply_override(run_id, reason=reason, detail="")
        except (sqlite3.Error, KeyError, OSError, ValueError) as exc:
            raise ValueError(f"Failed to audit apply override: {exc}") from exc


def _git_delivery_state(
    run: dict[str, Any], receipt: Path, branch_ref: str, current: str, approved_tip: str,
) -> tuple[str, bool]:
    """Validate the same recovery receipt for preview and apply, without changing it."""
    state, base = run["applied_state"], run["base_commit"]
    if state == "rolling_back":
        raise ValueError("A Git rollback was interrupted. Retry rollback before applying this run.")
    already_applied = False
    if state in ("applied", "applying"):
        previous = json.loads(receipt.read_text("utf-8"))
        if (not isinstance(previous, dict) or previous.get("branch_ref") != branch_ref
                or previous.get("applied_commit") != approved_tip or previous.get("tip", approved_tip) != approved_tip
                or previous.get("pre_apply_head", base) != run.get("rollback_ref")):
            raise ValueError("Run already applied or its target changed. Roll it back before applying another tip.")
        base = previous.get("pre_apply_head", base)
        if not _is_valid_git_hex_sha(base):
            raise ValueError("Invalid pre-apply Git commit.")
        already_applied = current == approved_tip
        if state == "applied" and not already_applied:
            raise ValueError("Main branch or HEAD changed since apply.")
    return base, already_applied


def _apply_git(
    run: dict[str, Any],
    run_dir: Path,
    mode: str,
    ledger: Ledger,
    *,
    expected_tip: str | None = None,
    expected_branch_ref: str | None = None,
    override_reason: str = "",
) -> dict[str, Any]:
    branch = run.get("integration_branch")
    if not branch or not run.get("integration_worktree"):
        raise ValueError("No integrated Git branch exists for this run yet.")
    dir_error = _integration_dir_reparse_error(run_dir)
    if dir_error is not None:
        raise ValueError(dir_error)
    patch = run_dir / "integration" / "final.patch"
    try:
        patch_redirected = is_reparse_or_symlink(patch)
    except OSError as exc:
        raise ValueError(
            f"Unable to inspect the integration patch path {patch} for symlink/reparse points: {exc}"
        ) from exc
    if patch_redirected:
        raise ValueError(
            f"The integration patch path {patch} is a symlink or reparse point; refusing to write "
            "into a redirected path."
        )
    receipt = patch.parent / "applied-git.json"
    if mode == "apply":
        try:
            receipt_redirected = is_reparse_or_symlink(receipt)
        except OSError as exc:
            raise ValueError(
                f"Unable to inspect the Git apply receipt path {receipt} for symlink/reparse points: {exc}"
            ) from exc
        if receipt_redirected:
            raise ValueError(
                f"The Git apply receipt path {receipt} is a symlink or reparse point; refusing to touch "
                "a redirected path."
            )
    project = Path(run["project_root"])
    worktree = Path(run["integration_worktree"])
    base = run["base_commit"]
    _checked_worktree(worktree, project)
    if _branch_ref(worktree) != f"refs/heads/{branch}":
        raise ValueError(f"Integration worktree is not on {branch}.")
    tip = _git_revision(worktree)
    if expected_tip is not None:
        if not _is_valid_git_hex_sha(expected_tip):
            raise ValueError(f"Invalid gate-approved integration commit SHA: {expected_tip!r}")
        if tip.lower() != expected_tip.lower():
            return _moved_reply("candidate_moved", base, tip, expected_tip)
    approved_tip = expected_tip or tip
    _git(worktree, "merge-base", "--is-ancestor", base, approved_tip)
    if mode != "apply":
        _write_git_diff(worktree, patch, base, approved_tip)
        if run["applied_state"] in ("unapplied", "branch_ready", "patch_exported"):
            ledger.set_run_applied(run["run_id"], applied_state="branch_ready" if mode == "branch" else "patch_exported")
        result = {"ok": True, "mode": mode, "patch": str(patch)}
        if mode == "branch":
            result["branch"] = branch
        return result

    current = _git_revision(project)
    branch_ref = expected_branch_ref or _branch_ref(project)
    state = run["applied_state"]
    base, already_applied = _git_delivery_state(run, receipt, branch_ref, current, approved_tip)
    if current != base and not already_applied:
        return _moved_reply("base_moved", base, current, approved_tip)

    def prepare() -> None:
        if state == "applied":
            return
        if state != "applying":
            _write_git_diff(worktree, patch, base, approved_tip)
        _audit_apply_override(ledger, run["run_id"], override_reason)
        if state != "applying":
            write_text_atomic(receipt, json.dumps({"branch_ref": branch_ref, "applied_commit": approved_tip,
                                                   "pre_apply_head": base, "tip": approved_tip}))
            ledger.set_run_applied(run["run_id"], applied_state="applying", rollback_ref=base)

    moved = _move_git_tree(
        _lock_root(run), branch_ref, current, base, approved_tip, candidate=branch, on_prepared=prepare,
        recovering=state == "applying" and current == base,
    )
    if moved:
        return moved
    if state != "applied":
        ledger.set_run_applied(run["run_id"], applied_state="applied", rollback_ref=base)
    reply = {"ok": True, "mode": "apply", "applied_branch": branch, "rollback_ref": base}
    if already_applied:
        reply["already_applied"] = True
    return reply


def _apply_snapshot(
    run: dict[str, Any],
    run_dir: Path,
    mode: str,
    ledger: Ledger,
    *,
    approved_manifest_sha256: str | None = None,
    approved_manifest_files: Mapping[str, Mapping[str, Any]] | None = None,
    override_reason: str = "",
) -> dict[str, Any]:
    directory = run_dir / "integration"
    manifest = directory / "manifest.json"
    snapshot = directory / "snapshot"
    project = Path(run["project_root"])
    dir_err = _non_git_integration_target_error(run_dir)
    if dir_err is not None:
        raise ValueError(dir_err)
    if is_reparse_or_symlink(manifest):
        raise ValueError(f"Integration manifest {manifest} is a symlink or reparse point; refusing to apply.")
    if not manifest.is_file() or not snapshot.is_dir():
        if mode == "patch" and approved_manifest_sha256 is not None:
            return {"ok": False, "mode": mode, "error": "candidate_moved", "retryable": True,
                    "detail": "The gate-approved manifest or snapshot is no longer available."}
        raise ValueError("No integrated non-Git snapshot exists for this run.")
    if mode == "branch":
        raise ValueError("Branch mode requires a Git repository. Use patch to export the snapshot or apply to write it.")
    if approved_manifest_sha256 is not None or approved_manifest_files is not None:
        if approved_manifest_sha256 is None or approved_manifest_files is None:
            raise ValueError("Incomplete gate-approved manifest pin for non-Git apply.")
        files: dict[str, dict[str, Any]] = {
            rel: dict(info) for rel, info in approved_manifest_files.items()
        }
    else:
        files = json.loads(manifest.read_text("utf-8"))["files"]
    changes = {rel: (info["baseline_sha256"], info["new_sha256"]) for rel, info in files.items()}
    for rel, (_, expected_after) in changes.items():
        if _sha256(_file_path(snapshot, rel)) != expected_after:
            if mode == "patch":
                return {"ok": False, "mode": mode, "error": "candidate_moved", "retryable": True,
                        "detail": f"{rel} differs from the gate-approved manifest."}
            raise _FileConflict([f"{rel} (source differs from pinned manifest SHA-256)"])
    if approved_manifest_sha256 is not None and _sha256(manifest) != approved_manifest_sha256:
        if mode == "patch":
            return {"ok": False, "mode": mode, "error": "candidate_moved", "retryable": True,
                    "detail": "Integration manifest changed after release gate evaluation."}
        raise ValueError("Integration manifest changed after release gate evaluation; refusing to apply.")
    if mode == "patch":
        return {"ok": True, "mode": mode, "manifest": str(manifest), "snapshot": str(snapshot)}

    def check_main_drift(restored: Mapping[str, str | None] | None = None) -> None:
        drift = _non_git_apply_unlisted_drift(run_dir, project, set(files), restored=restored)
        if drift:
            raise ValueError(
                "Main workspace unlisted dependency drift since baseline: "
                + ", ".join(drift[:10]) + (" ..." if len(drift) > 10 else "")
            )

    def audit_prepared() -> None:
        if approved_manifest_sha256 is not None and _sha256(manifest) != approved_manifest_sha256:
            raise ValueError("Integration manifest changed before writing snapshot to main; refusing to apply.")
        _audit_apply_override(ledger, run["run_id"], override_reason)

    if run["applied_state"] in ("applying", "rolling_back"):
        def audit_before_restore(restored: Mapping[str, str | None]) -> None:
            # Recovery is the first write. Validate the new apply against the
            # preimages it will restore before auditing or starting the rollback.
            check_main_drift(restored)
            for rel, (before, _) in changes.items():
                actual = restored[rel] if rel in restored else _sha256(_file_path(project, rel))
                if actual != before:
                    raise _FileConflict([f"{rel} (destination differs from expected SHA-256)"])
            audit_prepared()

        _rollback_snapshot(run, run_dir, ledger, before_restore=audit_before_restore if override_reason else None)
        override_reason = ""
        recovered_run = ledger.get_run(run["run_id"])
        if recovered_run is None:
            return {"ok": False, "error": "run_not_found_after_recovery", "run_id": run["run_id"]}
        run = recovered_run
    check_main_drift()
    receipt = run_dir / "rollback_manifest.json"
    if run["applied_state"] == "applied":
        previous = json.loads(receipt.read_text("utf-8"))["ops"]
        if ({item["rel"]: item.get("new_sha256") for item in previous} ==
                {rel: after for rel, (_, after) in changes.items()}
                and all(_sha256(_file_path(project, rel)) == after for rel, (_, after) in changes.items())):
            return {"ok": True, "mode": "apply", "already_applied": True, "rollback_ref": str(receipt)}
        raise ValueError("Run already applied. Roll it back before applying another snapshot.")

    def record_prepared(created_dirs: set[str]) -> None:
        ops = [{"rel": rel, "op": files[rel]["op"], "had_orig": before is not None,
                "baseline_sha256": before, "new_sha256": after} for rel, (before, after) in changes.items()]
        audit_prepared()
        write_text_atomic(receipt, json.dumps({"ops": ops, "created_dirs": sorted(created_dirs)}, ensure_ascii=False))
        ledger.set_run_applied(run["run_id"], applied_state="applying", rollback_ref=str(receipt))

    with _file_transaction(project, snapshot, changes, run_dir / "rollback_backup", on_prepared=record_prepared,
                           on_restored=lambda: ledger.set_run_applied(run["run_id"], applied_state=run["applied_state"])):
        ledger.set_run_applied(run["run_id"], applied_state="applied", rollback_ref=str(receipt))
    return {"ok": True, "mode": "apply", "applied_files": len(changes), "rollback_ref": str(receipt)}


def _mark_applied_error(
    run_id: str, error: str, message: str, **extra: Any
) -> dict[str, Any]:
    return {"ok": False, "error": error, "run_id": run_id, "message": message, **extra}


def _mark_run_applied(
    run: dict[str, Any], run_dir: Path, ledger: Ledger, *, override_reason: str
) -> dict[str, Any]:
    """Reconcile an already manually merged run without touching the main working tree."""
    run_id = str(run["run_id"])
    applied_state = str(run.get("applied_state") or "")
    if applied_state in ("applying", "rolling_back"):
        # Never clobber the live `rollback_ref` of an in-flight/interrupted apply or rollback.
        return {
            "ok": False,
            "error": "apply_or_rollback_in_progress",
            "applied_state": applied_state,
            "message": (
                f"Run is in '{applied_state}'; finish or recover the in-flight apply/rollback "
                "before marking it applied."
            ),
        }
    if applied_state == "applied":
        return {"ok": True, "mode": "mark_applied", "run_id": run_id,
                "applied_state": "applied", "already_applied": True}

    base_commit = run.get("base_commit")
    if base_commit:
        branch = run.get("integration_branch")
        if not branch:
            return _mark_applied_error(
                run_id, "nothing_to_mark_applied", "Run has no integration branch with integrated work."
            )
        project = Path(run["project_root"])
        branch_ref = str(branch)
        if not branch_ref.startswith("refs/"):
            branch_ref = f"refs/heads/{branch_ref}"
        try:
            tip_sha = _git_revision(project, f"{branch_ref}^{{commit}}")
        except (RuntimeError, subprocess.TimeoutExpired):
            return _mark_applied_error(
                run_id, "nothing_to_mark_applied",
                f"Integration branch {branch!r} does not resolve to a commit.",
            )
        merged = [row for row in ledger.list_integrations(run_id) if row.get("status") == "merged"]
        if not merged and tip_sha.lower() == str(base_commit).lower():
            return _mark_applied_error(
                run_id, "nothing_to_mark_applied",
                "Integration branch tip equals the base commit and no task was merged.",
            )

        try:
            gate = _evaluate_release_gate(run, run_dir, ledger, override_reason=override_reason, manual_merge=True)
        except Exception as exc:
            return _mark_applied_error(run_id, "release_gate_blocked", f"release_gate_error:{exc}"[:300])
        decision = gate["release_gate"]
        reasons = decision["blocking_reasons"]
        waived = not decision["allowed"] and bool(
            override_reason and reasons and decision.get("overridable")
            and set(reasons).issubset(decision["overridable_reasons"])
        )
        if not decision["allowed"] and not waived:
            return _mark_applied_error(
                run_id, "release_gate_blocked", "Release gate requirements are unmet.",
                mode="mark_applied", release_gate=decision, reasons=reasons, allowed=False,
            )
        current_tip = _git_revision(project, f"{branch_ref}^{{commit}}")
        if gate.get("state_id") != f"git:{tip_sha}" or current_tip != tip_sha:
            return _moved_reply("candidate_moved", str(base_commit), current_tip,
                                str(gate.get("state_id") or "").removeprefix("git:"))
        head_sha = _git_revision(project)
        try:
            _git(project, "merge-base", "--is-ancestor", tip_sha, head_sha)
            ancestor_verified = True
        except (RuntimeError, subprocess.TimeoutExpired):
            ancestor_verified = False

        if not ancestor_verified and not override_reason:
            return {
                "ok": False, "error": "integration_not_merged_in_head",
                "head_commit": head_sha, "integration_tip": tip_sha,
                "message": (
                    "Integration branch tip is not an ancestor of main HEAD; merge it first or pass "
                    "--override-reason for squash/cherry-pick merges."
                ),
            }
        overridden = waived or not ancestor_verified
        if overridden:
            detail = "not_ancestor" if not ancestor_verified else "release_gate"
            ledger.record_apply_override(
                run_id, reason=override_reason,
                detail=f"mark_applied:{detail} tip={tip_sha} head={head_sha} reasons={reasons}",
            )
        ref = "manual-override" if overridden else "manual-verified"
        ledger.set_run_applied(run_id, applied_state="applied", rollback_ref=f"{ref}:{head_sha}")
        return {"ok": True, "mode": "mark_applied", "run_id": run_id, "applied_state": "applied",
                "head_commit": head_sha, "integration_tip": tip_sha, "ancestor_verified": ancestor_verified,
                "release_gate": decision, **({"override_reason": override_reason} if overridden else {})}

    if not override_reason:
        return _mark_applied_error(
            run_id, "override_reason_required",
            "Non-Git snapshots cannot be verified with Git ancestry; pass --override-reason to "
            "confirm the changes were applied manually.",
        )
    # Non-Git reconciliation remains an explicitly audited, unverified manual delivery.
    decision = _evaluate_release_gate(run, run_dir, ledger, override_reason=override_reason)["release_gate"]
    ledger.record_apply_override(run_id, reason=override_reason,
                                 detail=f"mark_applied:non_git reasons={decision['blocking_reasons']}")
    ledger.set_run_applied(run_id, applied_state="applied", rollback_ref="manual:non_git")
    return {"ok": True, "mode": "mark_applied", "run_id": run_id, "applied_state": "applied",
            "ancestor_verified": False, "override_reason": override_reason, "release_gate": decision}


def _preview_git_delivery(run: dict[str, Any], run_dir: Path, project: Path, evidence: dict[str, Any]) -> None:
    """Check the pinned destination images without reserving refs or refreshing the index."""
    worktree = Path(run["integration_worktree"])
    tip = str(evidence["state_id"]).removeprefix("git:")
    _checked_worktree(worktree, project)
    if not run.get("integration_branch") or _branch_ref(worktree) != f"refs/heads/{run['integration_branch']}":
        raise ValueError("Integration branch changed.")
    _git(project, "merge-base", "--is-ancestor", run["base_commit"], tip)
    receipt = run_dir / "integration" / "applied-git.json"
    if (_integration_dir_reparse_error(run_dir) or is_reparse_or_symlink(receipt)
            or is_reparse_or_symlink(receipt.parent / "final.patch")):
        raise ValueError("Redirected Git delivery path.")
    branch, current = _branch_ref(project), _git_revision(project)
    base, applied = _git_delivery_state(run, receipt, branch, current, tip)
    if current != evidence["current"] or (current != base and not applied):
        raise ValueError("Main HEAD changed.")
    names = _git(project, "diff", "--name-only", "--no-renames", "-z", base, tip, "--")
    paths = [os.fsdecode(name) for name in names.split(b"\0") if name]
    allowed = (base, tip) if run["applied_state"] == "applying" and current == base else (current,)
    _delivery_tree(project, paths, *allowed)


def _preview_file(project: Path, rel: str, status: str) -> dict[str, Any]:
    uri = None
    if _is_safe_repo_rel(rel):
        try:
            target = (project / rel).resolve()
            if project.resolve() in target.parents:
                uri = target.as_uri()
        except (OSError, RuntimeError, ValueError):
            pass
    return {"path": rel, "status": status, "file_uri": uri}


def _preview_diff(run: dict[str, Any], gate: dict[str, Any], project: Path) -> dict[str, Any]:
    base, branch = run.get("base_commit"), run.get("integration_branch")
    if not base:
        files = gate.get("approved_manifest_files") or {}
        return {
            "diff_stat": f"{len(files)} file(s) in the integrated non-Git snapshot",
            "changed_files": [_preview_file(project, rel, str(info.get("op") or "M"))
                              for rel, info in list(files.items())[:2000]],
            "workspace_clean": None, "dirty_files": [],
        }

    # Even 'git status' normally refreshes the index. A preview may only read it.
    status = _git(project, "--no-optional-locks", "status", "--porcelain=v1", "--no-renames", "-z", "-uall")
    dirty = _parse_porcelain_z_paths(status)
    if dirty is None:
        raise ValueError("Unable to parse Git workspace status.")
    stat_text = ""
    changed: list[dict[str, Any]] = []
    if branch:
        ref = branch if branch.startswith("refs/") else f"refs/heads/{branch}"
        tip = (str(gate["state_id"]).removeprefix("git:") if gate.get("state_id")
               else _git_revision(project, f"{ref}^{{commit}}"))
        args = ("diff", "--no-ext-diff", "--no-textconv")
        stat_text = _git(project, *args, "--stat", base, tip, "--").decode("utf-8", "replace")[-20000:]
        raw = _git(project, *args, "--name-status", "-z", base, tip, "--")
        fields = iter(raw.split(b"\0"))
        for code in fields:
            if not code or len(changed) >= 2000:
                break
            if code.startswith((b"R", b"C")):
                next(fields)  # source of rename/copy
            changed.append(_preview_file(project, os.fsdecode(next(fields)), code.decode("ascii")))
    return {"diff_stat": stat_text, "changed_files": changed,
            "workspace_clean": not dirty, "dirty_files": sorted(dirty)[:2000]}


def preview_apply_run(
    run_id: str, *, ledger: Ledger, run_dir: Path | None = None, paths: OhBrosPaths | None = None,
) -> dict[str, Any]:
    """Read the apply decision and pinned diff without taking write locks or exporting a patch."""
    for _ in range(2):
        run = ledger.get_run(run_id)
        if run is None:
            raise KeyError(f"Run '{run_id}' not found")
        if Path(run_id).name != run_id or run_id in ("", ".", ".."):
            raise ValueError(f"Invalid run directory name: {run_id!r}")
        if run_dir is None:
            run_dir = (paths or resolve_paths()).runs_dir / run_id
        try:
            project = _lock_root(run)
            gate = _evaluate_release_gate(run, run_dir, ledger, preview_project=project)
        except Exception as exc:
            return {"ok": False, "mode": "preview", "run_id": run_id, "release_gate": None,
                    "error": f"release_gate_error:{exc}"[:300]}
        decision = gate["release_gate"]
        state, spec = gate.get("state_id"), str(gate.get("spec_digest") or "")
        view = {**decision, "strict": bool(gate.get("strict")), "proof_ok": bool(gate.get("proof_ok")),
                "active_failures": list(gate.get("active_failures") or []), "state_id": state,
                "spec_digest": spec, "effective_spec_digest": gate.get("effective_spec_digest"),
                "apply_override_reason": str(run.get("apply_override_reason") or "")}
        holder = ledger.get_apply_lock(project)
        payload = {
            "ok": True, "run_id": run_id, "mode": "preview", "project_root": str(run["project_root"]),
            "base_commit": run.get("base_commit"), "integration_branch": run.get("integration_branch"),
            "applied_state": run.get("applied_state", "unapplied"), "state_id": state, "spec_digest": spec,
            "expected_state_id": state, "expected_spec_digest": spec, "release_gate": view,
            "apply_lock_holder": {"run_id": holder.get("run_id"), "pid": holder.get("pid")} if holder else None,
            **{key: decision[key] for key in ("allowed", "blocking_reasons", "overridable_reasons", "allowed_modes")},
        }
        try:
            payload.update(_preview_diff(run, gate, project))
            worktree = Path(run["integration_worktree"]) if run.get("integration_worktree") else None
            post_state = (_integration_state_id(run_dir, worktree, git=bool(run.get("base_commit")))
                          if worktree is not None and worktree.is_dir() else None)
        except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired) as exc:
            return {**payload, "ok": False, "error": str(exc)[:400]}
        if (post_state == state and "manifest_error:changed_during_gate" not in view["active_failures"]
                and ledger.get_run(run_id) == run):
            return payload
    return {"ok": False, "mode": "preview", "error": "preview_conflict", "retryable": True, "run_id": run_id,
            "state_id": post_state, "spec_digest": spec, "release_gate": None,
            "detail": "Integration state changed while building the preview; refresh preview."}


def _missing_preview_binding(run_id: str, mode: str) -> dict[str, Any]:
    return {"ok": False, "error": "preview_binding_required", "retryable": True,
            "run_id": run_id, "mode": mode, "required": ["expected_state_id", "expected_spec_digest"],
            "message": "Refresh the apply preview and confirm with expected_state_id and expected_spec_digest."}


def apply_run_to_main(
    run_id: str,
    *,
    mode: str = "branch",
    ledger: Ledger,
    paths: OhBrosPaths | None = None,
    override_reason: str = "",
    mark_applied: bool = False,
    expected_state_id: str | None = None,
    expected_spec_digest: str | None = None,
    require_preview_binding: bool = False,
) -> dict[str, Any]:
    """Deliver a branch or patch, or explicitly write integrated changes into the main workspace."""
    if mode not in ("branch", "patch", "apply"):
        return {"ok": False, "error": f"Unknown apply mode: {mode}", "mode": mode}
    exp_state = expected_state_id.strip() if isinstance(expected_state_id, str) else ""
    exp_spec = expected_spec_digest.strip() if isinstance(expected_spec_digest, str) else ""
    binding_active = ((require_preview_binding and not mark_applied)
                      or expected_state_id is not None or expected_spec_digest is not None)
    if binding_active and not (exp_state and exp_spec):
        return _missing_preview_binding(run_id, mode)
    paths = paths or resolve_paths()
    override = str(override_reason or "").strip()
    with _apply_lock(run_id, ledger) as busy:
        if busy is not None:
            return {**busy, "mode": mode}
        started = time.monotonic()
        waits = (_latest_predecessor_spans(ledger, run_id, ("integrate",), before_s=started, per_task=False)
                 or _latest_predecessor_spans(ledger, run_id, _TASK_PHASES, before_s=started))
        with _run_phase_span(ledger, run_id, "apply", started, waits_on=waits) as span:
            span["outcome"] = "error"
            with _locked_run(run_id, ledger, paths) as run:
                run_dir = paths.runs_dir / run_id
                if mark_applied:
                    try:
                        result = _mark_run_applied(run, run_dir, ledger, override_reason=override)
                        if result.get("ok") is True:
                            span["outcome"] = "ok"
                        return result
                    except (
                        KeyError,
                        OSError,
                        RuntimeError,
                        ValueError,
                        sqlite3.Error,
                        subprocess.TimeoutExpired,
                    ) as exc:
                        return {"ok": False, "error": f"Failed to mark run applied: {exc}"}
                gate: dict[str, Any] | None = None
                gate_error: str | None = None
                expected_branch_ref = None
                try:
                    if mode == "apply" and run.get("base_commit"):
                        expected_branch_ref = _branch_ref(Path(run["project_root"]))
                    gate = (_evaluate_release_gate(run, run_dir, ledger) if mode == "apply"
                            else _evaluate_release_gate(run, run_dir, ledger, mode=mode))
                except Exception as exc:
                    gate_error = str(exc)[:300]
                if gate is None:
                    decision = evaluate_release_gate_policy(
                        {"active_failures": [f"release_gate_error:{gate_error}"]}, mode=mode,
                    )
                else:
                    decision = gate.get("release_gate") or evaluate_release_gate_policy(
                        gate, mode=mode, override_reason=override,
                    )
                if binding_active:
                    live_state = gate.get("state_id") if gate is not None else None
                    live_spec = str(gate.get("spec_digest") or "") if gate is not None else None
                    stale_fields = [key for key, same in (("state_id", live_state == exp_state),
                                                          ("spec_digest", live_spec == exp_spec)) if not same]
                    if stale_fields:
                        return {"ok": False, "error": "preview_stale", "retryable": True, "run_id": run_id,
                                "mode": mode, "expected_state_id": exp_state, "expected_spec_digest": exp_spec,
                                "current_state_id": live_state, "current_spec_digest": live_spec,
                                "stale_fields": stale_fields, "reasons": ["preview_stale"], "release_gate": decision,
                                **({"detail": gate_error or ""} if gate is None else {})}
                if not decision["allowed"]:
                    failures = (gate or {}).get("active_failures") or []
                    reasons = decision["blocking_reasons"]
                    delivery = decision["delivery_gate"]
                    if gate and "base_moved" in reasons:
                        return {**_moved_reply("base_moved", gate["base"], gate["current"],
                                              str(gate["state_id"]).removeprefix("git:")), "mode": mode,
                                "release_gate": decision}
                    message = (
                        "RiskLevel.HIGH release gate requires current integration proof and "
                        "1 independent passing review family."
                        if delivery["risk_effective_final"] == "high" else "Release gate requirements are unmet."
                    )
                    return {**decision, "ok": False, "mode": mode, "release_gate": decision,
                            "error": "integration_verification_failed" if failures or gate_error else "release_gate_blocked",
                            "detail": gate_error or "; ".join(failures)[:600], "active_failures": failures,
                            "reasons": reasons, **delivery, "allowed": False,
                            "integration_state_id": (gate or {}).get("state_id"),
                            "spec_digest": (gate or {}).get("spec_digest", ""), "message": message}
                try:
                    if run.get("base_commit"):
                        expected_tip: str | None = None
                        if (
                            (mode == "apply" or binding_active)
                            and gate is not None
                            and str(gate.get("state_id") or "").startswith("git:")
                        ):
                            expected_tip = str(gate["state_id"]).removeprefix("git:").strip()
                        if (mode == "apply" or binding_active) and expected_tip is None:
                            raise ValueError("Missing gate-approved Git integration tip.")
                        result = _apply_git(run, run_dir, mode, ledger, expected_tip=expected_tip,
                                            expected_branch_ref=expected_branch_ref, override_reason=override)
                    else:
                        approved_manifest_sha256: str | None = None
                        approved_manifest_files: dict[str, dict[str, Any]] | None = None
                        if mode in ("apply", "patch") and gate is not None:
                            raw_sha = gate.get("approved_manifest_sha256")
                            raw_files = gate.get("approved_manifest_files")
                            if not isinstance(raw_sha, str) or not isinstance(raw_files, dict):
                                raise ValueError(
                                    "Release gate did not approve a pinned non-Git integration manifest."
                                )
                            approved_manifest_sha256 = raw_sha
                            approved_manifest_files = raw_files
                        result = _apply_snapshot(
                            run,
                            run_dir,
                            mode,
                            ledger,
                            approved_manifest_sha256=approved_manifest_sha256,
                            approved_manifest_files=approved_manifest_files,
                            override_reason=override,
                        )
                except _FileConflict as exc:
                    return {**_conflict_reply(run_dir, "apply", exc), "mode": mode}
                except (KeyError, OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                    return {"ok": False, "mode": mode, "error": str(exc)}
                if mode in ("branch", "patch") and result.get("ok"):
                    if gate is not None:
                        result["verification"] = {"passed": gate["proof_passed"], "proof_ok": gate["proof_ok"],
                                                  "integration_state_id": gate["state_id"], "spec_digest": gate["spec_digest"],
                                                  "active_failures": gate["active_failures"]}
                        result["review"] = {"passed": gate["review_ok"], "review_task_id": gate["review_task_id"],
                                            "review_pending": gate["review_pending"], "required": gate["strict"]}
                    else:
                        result["verification"] = {"error": gate_error}
                        result["review"] = {"error": gate_error}
                if result.get("ok") is True:
                    span["outcome"] = "ok"
                return {**result, "mode": mode, "release_gate": decision}


@contextmanager
def _apply_lock(run_id: str, ledger: Ledger) -> Iterator[dict[str, Any] | None]:
    """Non-blocking cross-process `apply_locks` guard keyed by the normalized project root."""
    run = ledger.get_run(run_id)
    if run is None:
        raise KeyError(f"Run '{run_id}' not found.")
    project = str(_lock_root(run))
    if not hasattr(ledger, "acquire_apply_lock"):
        yield None
        return
    if not ledger.acquire_apply_lock(project, run_id, os.getpid()):
        holder = ledger.get_apply_lock(project) if hasattr(ledger, "get_apply_lock") else None
        yield {"ok": False, "error": "apply_lock_busy",
               "message": "Another process is applying/rolling back a run on this project; retry shortly.",
               "holder_run_id": (holder or {}).get("run_id")}
        return
    try:
        yield None
    finally:
        ledger.release_apply_lock(project, run_id)


def _conflict_reply(run_dir: Path, operation: str, exc: "_FileConflict") -> dict[str, Any]:
    """Persist the full conflict list so 4 KiB MCP truncation never loses it."""
    conflicts_dir = run_dir / "integration" / "conflicts"
    if _integration_dir_reparse_error(run_dir) is not None or is_reparse_or_symlink(conflicts_dir):
        return {"ok": False, "error": str(exc), "conflicts": exc.conflicts, "conflict_pack_ref": None}
    pack = conflicts_dir / f"{operation}.json"
    try:
        write_text_atomic(pack, json.dumps({"operation": operation, "error": str(exc), "conflicts": exc.conflicts},
                                           ensure_ascii=False, indent=2))
        ref: str | None = str(pack)
    except OSError:
        ref = None
    return {"ok": False, "error": str(exc), "conflicts": exc.conflicts, "conflict_pack_ref": ref}


def _rollback_git(run: dict[str, Any], run_dir: Path, ledger: Ledger) -> dict[str, Any]:
    project = _lock_root(run)
    base = run["rollback_ref"]
    current = _git_revision(project)
    branch_ref = _branch_ref(project)
    state = run["applied_state"]
    receipt = run_dir / "integration" / "applied-git.json"
    if receipt.exists():
        applied = json.loads(receipt.read_text("utf-8"))
        if not isinstance(applied, dict):
            raise ValueError("Invalid Git apply receipt.")
        tip = applied["applied_commit"]
        if (branch_ref != applied["branch_ref"] or applied.get("pre_apply_head", base) != base
                or applied.get("tip", tip) != tip
                or not _is_valid_git_hex_sha(tip) or not _is_valid_git_hex_sha(base)
                or (current != tip and not (state in ("applying", "rolling_back") and current == base))):
            raise ValueError("Main branch or HEAD changed since apply.")
    else:
        # Older runs recorded only the base. Recover the applied branch/tip from its fast-forward reflog.
        message = _git(project, "reflog", "show", "-1", "--format=%gs", branch_ref).decode("utf-8", "replace").strip()
        if (message != f"merge {run['integration_branch']}: Fast-forward"
                or _git_revision(project, branch_ref + "@{1}") != base):
            raise ValueError("Cannot verify the original Git apply from this branch's reflog.")
        tip = current

    def prepare() -> None:
        if current != base:
            ledger.set_run_applied(run["run_id"], applied_state="rolling_back")

    _move_git_tree(
        project, branch_ref, current, tip, base, on_prepared=prepare,
        recovering=(state == "applying" and current == base) or (state == "rolling_back" and current == tip),
    )
    ledger.set_run_applied(run["run_id"], applied_state="rolled_back")
    return {"ok": True, "restored_commit": base}


def _rollback_snapshot(
    run: dict[str, Any], run_dir: Path, ledger: Ledger, *,
    before_restore: Callable[[Mapping[str, str | None]], None] | None = None,
) -> dict[str, Any]:
    project = Path(run["project_root"])
    receipt = json.loads(Path(run["rollback_ref"]).read_text("utf-8"))
    changes = {}
    legacy_files = None
    for item in receipt["ops"]:
        rel = item["rel"]
        info = item
        if "new_sha256" not in item:  # M2 manifests written before hashes were added to rollback receipts
            if legacy_files is None:
                legacy_files = json.loads((run_dir / "integration" / "manifest.json").read_text("utf-8"))["files"]
            info = legacy_files[rel]
        before, after = info["new_sha256"], info["baseline_sha256"]
        # A terminated process may already have restored a subset or never published those files.
        if run["applied_state"] in ("applying", "rolling_back") and _sha256(_file_path(project, rel)) == after:
            continue
        changes[rel] = (before, after)

    def start_rollback(_: set[str]) -> None:
        if before_restore is not None:
            before_restore({rel: after for rel, (_, after) in changes.items()})
        ledger.set_run_applied(run["run_id"], applied_state="rolling_back")

    with TemporaryDirectory(dir=run_dir) as scratch:
        with _file_transaction(
            project, run_dir / "rollback_backup", changes, Path(scratch),
            on_prepared=start_rollback,
            on_restored=lambda: ledger.set_run_applied(run["run_id"], applied_state=run["applied_state"]),
        ):
            _remove_empty_dirs(project, set(receipt.get("created_dirs", [])))
            ledger.set_run_applied(run["run_id"], applied_state="rolled_back")
    return {"ok": True, "restored_files": len(changes)}


def rollback_run(
    run_id: str, *, ledger: Ledger, paths: OhBrosPaths | None = None
) -> dict[str, Any]:
    """Restore the recorded apply only while the affected files still match its postimage."""
    paths = paths or resolve_paths()
    with _apply_lock(run_id, ledger) as busy:
        if busy is not None:
            return busy
        with _locked_run(run_id, ledger, paths) as run:
            if not run.get("rollback_ref") or run["applied_state"] in ("unapplied", "rolled_back"):
                return {"ok": False, "error": "No active apply to roll back for this run."}
            try:
                rollback = _rollback_git if run.get("base_commit") else _rollback_snapshot
                return rollback(run, paths.runs_dir / run_id, ledger)
            except _FileConflict as exc:
                return _conflict_reply(paths.runs_dir / run_id, "rollback", exc)
            except (KeyError, OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                return {"ok": False, "error": str(exc)}


ports.collect_integration_observations_port = collect_integration_observations
ports.collect_release_gate_evidence_port = collect_release_gate_evidence

share_legacy_bindings(__name__, snapshot_evidence, (
    "_is_approved_reparse_link",
    "is_reparse_or_symlink",
    "_integration_state_id",
    "_integrated_changed_files",
    "_git",
    "_git_revision",
    "export_task_patch_git",
    "_worker_artifacts",
))
