"""Host-owned workspace preparation and evidence collection for native:self writers."""

from __future__ import annotations

import errno
import fnmatch
import hashlib
import json
import logging
import os
import re
import shutil
import sqlite3
import stat
import sys
import tempfile
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from subprocess import SubprocessError
from typing import Any
from uuid import uuid4

from oh_bros.runtime_primitives import _budget_violations, _expand_dependency_ancestors, _file_mutex
from oh_bros.workspace import snapshot_evidence
from oh_bros.workspace.snapshot_evidence import (
    _NON_GIT_INTEGRATION_EXCLUDES, _ensure_run_baseline_snapshot, _integrated_upstream_tip,
    _resolve_non_git_integration_snapshot, _snapshot_diff, _checked_worktree, _git, export_task_patch_git,
)
from oh_bros.contracts import (
    NATIVE_PROTOCOL_ACK_V2, AcceptanceCriterion, AccessMode, ContextMeasurement, ContextObservation, EffectiveContextPolicy,
    FailureKind, ObservedReport, RiskLevel, TaskBrief, TaskRole, TaskState,
    load_context_budget_config_with_diagnostics, resolve_effective_context_policy,
)
from oh_bros.paths import OhBrosPaths, resolve_worktree_root
from oh_bros.quality.arena_delivery import (
    allocate_arena_view, cleanup_arena_view, is_arena_review, read_workspace_record, resolve_bound_arena_pack, verify_arena_view,
)
from oh_bros.quality.baseline import baseline_cache_key, baseline_identity, compute_frozen_dir_digest, effective_allowlist_env, ensure_baseline
from oh_bros.quality.handoff import consume_carry_patch_bytes, mark_carry_patch_applied
from oh_bros.quality.verifier import (
    detect_test_tampering, freeze_test_paths, merge_effective_checks, resolve_freeze_dir, verify_with_frozen_overlay,
)
from oh_bros.routing.ratchet import evaluate_diff_ast_ratchet, evaluate_runtime_ratchet, persist_ratchet_events
from oh_bros.storage.artifacts import write_bytes_atomic, write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.hydrate import hydrate_workspace, remove_entry
from oh_bros.workspace.isolation import (
    DEFAULT_MAX_SNAPSHOT_BYTES, DEFAULT_MAX_SNAPSHOT_FILES, IS_WINDOWS, PreparedWorkspace, WorkspaceObservation,
    WorkspaceSnapshotError, _diff_line_counts, _parse_porcelain_z, _read_regular_file_bytes,
    _sha256_regular_file_nofollow, _strip_extended_fs_prefix, cleanup_workspace, copy_tree_without_links, detect_git_repo,
    compute_diff_budget_stats, compute_workspace_diff_sha256, is_reparse_or_symlink, is_secret_filename,
    observe_workspace_changes, preflight_snapshot_budget, snapshot_directory_hashes,
    allocate_readonly_integration_view, verify_readonly_integration_view,
    allocate_readonly_source_view, verify_readonly_source_view, cleanup_readonly_source_view,
)
from oh_bros.workspace.project_contract import ProjectContract, load_project_contract
from oh_bros.workspace.ps_transcript import cleanup_windows_powershell_transcripts
from oh_bros.workspace.scope_guard import _explicitly_allowed, _matches_protected, enforce_and_revert_out_of_scope
from oh_bros.workspace.scope_lock import path_matches_pattern


_SNAPSHOT_ENV_DIRS = {".venv", "node_modules", ".oh-bros-cargo-target", "__pycache__"}
_MANAGED_HYDRATION_SKIP_DIRS = _SNAPSHOT_ENV_DIRS | {".git"}
_MAX_REFRESH_BACKUP_BYTES = 256 * 1024 * 1024  # 256 MiB total rollback backup cap
# Bound the best-effort untracked-file diff synthesis so evidence collection can never read an
# unbounded file into memory (a huge generated artifact must not wedge verification).
_MAX_UNTRACKED_DIFF_FILE_BYTES = 4 * 1024 * 1024
_MAX_UNTRACKED_DIFF_TOTAL_BYTES = 8 * 1024 * 1024
_DISK_FULL_HINTS = (
    "no space left", "disk full", "not enough space", "insufficient disk", "disk quota",
    "winerror 39", "winerror 112", "winerror 1295",
)


def _is_disk_full_error(exc: BaseException) -> bool:
    """True for disk-full / quota-exhausted errors, including `shutil.Error` text aggregation."""
    if isinstance(exc, OSError) and (
        exc.errno in (errno.ENOSPC, errno.EDQUOT)
        or getattr(exc, "winerror", None) in (39, 112, 1295)
    ):
        return True
    text = str(exc).casefold()
    return any(hint in text for hint in _DISK_FULL_HINTS)


def _snapshot_limit(value: int | None, env_name: str, default: int) -> int:
    """Resolve a positive snapshot cap from the contract, then env, then the module default."""
    if value is not None and value > 0:
        return value
    raw = os.environ.get(env_name)
    if raw is not None and raw.strip():
        try:
            parsed = int(raw.strip())
        except ValueError:
            return default
        if parsed >= 1:
            return parsed
    return default


def _normalized_exclude_patterns(excludes: list[str]) -> tuple[str, ...]:
    """Normalize `snapshot_exclude` entries exactly like `isolation._normalize_excludes`."""
    patterns: list[str] = []
    for raw in excludes:
        pattern = str(raw).replace("\\", "/").strip()
        while pattern.startswith("./"):
            pattern = pattern[2:]
        pattern = pattern.strip("/")
        if pattern:
            patterns.append(pattern)
    return tuple(patterns)


def _matches_snapshot_exclude(name: str, rel_posix: str, patterns: tuple[str, ...]) -> bool:
    """Match `isolation._is_excluded` semantics while preserving hydrated `.env*` files."""
    name_cmp = name.casefold() if IS_WINDOWS else name
    rel_cmp = rel_posix.casefold() if IS_WINDOWS else rel_posix
    if name_cmp == "__pycache__" or name.lower().endswith((".pem", ".key")):
        return True
    for pattern in patterns:
        pattern_cmp = pattern.casefold() if IS_WINDOWS else pattern
        if "/" in pattern:
            if (
                path_matches_pattern(rel_posix, pattern)
                or rel_cmp == pattern_cmp
                or rel_cmp.startswith(pattern_cmp + "/")
            ):
                return True
        elif (
            fnmatch.fnmatch(name_cmp, pattern_cmp)
            or name_cmp == pattern_cmp
            or path_matches_pattern(rel_posix, pattern)
        ):
            return True
    return False


def _snapshot_ignore(work: Path, patterns: tuple[str, ...]) -> Callable[[str, list[str]], set[str]]:
    """Build the hydrated-snapshot ignore callback (keeps `.env*` unless explicitly excluded)."""
    def _ignore(directory: str, names: list[str]) -> set[str]:
        current = Path(directory)
        try:
            rel_dir = current.relative_to(work).as_posix()
        except ValueError:
            rel_dir = ""
        ignored: set[str] = set()
        for name in names:
            name_cmp = name.casefold() if IS_WINDOWS else name
            if name_cmp == ".git" or name_cmp in _SNAPSHOT_ENV_DIRS:
                ignored.add(name)
                continue
            rel = f"{rel_dir}/{name}" if rel_dir else name
            if _matches_snapshot_exclude(name, rel, patterns):
                ignored.add(name)
        return ignored
    return _ignore


def _snapshot_copy_function(work: Path, max_files: int, max_bytes: int) -> Callable[[str, str], str]:
    """Wrap `shutil.copy2` with fail-fast runtime caps and disk-full translation."""
    copied_files = 0
    copied_bytes = 0

    def _copy(src: str, dst: str) -> str:
        nonlocal copied_files, copied_bytes
        try:
            size = int(os.stat(src).st_size)
            copied_files += 1
            copied_bytes += size
            if copied_files > max_files:
                raise WorkspaceSnapshotError(
                    f"Aborted hydrated workspace snapshot of '{work}': file count exceeded runtime limit "
                    f"({max_files} files)."
                )
            if copied_bytes > max_bytes:
                raise WorkspaceSnapshotError(
                    f"Aborted hydrated workspace snapshot of '{work}': size exceeded runtime limit "
                    f"({max_bytes // (1024 * 1024)} MiB)."
                )
            return shutil.copy2(src, dst)
        except WorkspaceSnapshotError:
            raise
        except OSError as exc:
            if _is_disk_full_error(exc):
                raise WorkspaceSnapshotError(
                    f"Disk full while snapshotting hydrated workspace '{work}': {exc}"
                ) from exc
            raise
    return _copy


def _integration_snapshot_excludes(contract: ProjectContract) -> list[str]:
    excludes = list(contract.snapshot_exclude)
    for marker in _NON_GIT_INTEGRATION_EXCLUDES:
        if marker not in excludes:
            excludes.append(marker)
    return excludes


def _copy_work_to_baseline_snapshot(
    work: Path,
    target_snap: Path,
    *,
    contract: ProjectContract,
    excludes: list[str],
) -> None:
    preflight_snapshot_budget(
        work,
        target_snap.parent,
        extra_excludes=excludes,
        max_bytes=contract.max_snapshot_bytes,
        max_files=contract.max_snapshot_files,
        copies=1,
    )
    eff_max_files = _snapshot_limit(
        contract.max_snapshot_files, "OH_BROS_MAX_SNAPSHOT_FILES", DEFAULT_MAX_SNAPSHOT_FILES
    )
    eff_max_bytes = _snapshot_limit(
        contract.max_snapshot_bytes, "OH_BROS_MAX_SNAPSHOT_BYTES", DEFAULT_MAX_SNAPSHOT_BYTES
    )
    ignore = _snapshot_ignore(work, _normalized_exclude_patterns(excludes))
    copy_function = _snapshot_copy_function(work, eff_max_files, eff_max_bytes)
    try:
        shutil.copytree(work, target_snap, symlinks=True, ignore=ignore, copy_function=copy_function)
    except (OSError, shutil.Error) as exc:
        if _is_disk_full_error(exc):
            raise WorkspaceSnapshotError(
                f"Disk full while snapshotting hydrated workspace '{work}': {exc}"
            ) from exc
        raise


def _matches_excluded_dir(name: str, rel_posix: str, patterns: tuple[str, ...]) -> bool:
    if _matches_snapshot_exclude(name, rel_posix, patterns):
        return True
    for pattern in patterns:
        if pattern.endswith("/**"):
            prefix = pattern[:-3].rstrip("/")
            if prefix and path_matches_pattern(rel_posix, prefix):
                return True
    return False


def _filtered_snapshot_hashes_posix(root: Path, patterns: tuple[str, ...]) -> dict[str, str]:
    hashes: dict[str, str] = {}
    o_nofollow = getattr(os, "O_NOFOLLOW", 0)
    o_directory = getattr(os, "O_DIRECTORY", 0)
    o_cloexec = getattr(os, "O_CLOEXEC", 0)
    o_nonblock = getattr(os, "O_NONBLOCK", 0)
    dir_flags = os.O_RDONLY | o_directory | o_nofollow | o_cloexec
    file_flags = os.O_RDONLY | o_nofollow | o_nonblock | o_cloexec
    skip_dirs = _SNAPSHOT_ENV_DIRS | {".git"}
    scandir_fn: Any = os.scandir

    def _walk_fd(dir_fd: int, rel_prefix: str) -> None:
        with scandir_fn(dir_fd) as it:
            names = sorted(entry.name for entry in it)
        for name in names:
            rel = f"{rel_prefix}/{name}" if rel_prefix else name
            st = os.lstat(name, dir_fd=dir_fd)
            if stat.S_ISLNK(st.st_mode):
                continue
            if stat.S_ISDIR(st.st_mode):
                if (
                    name in skip_dirs
                    or is_secret_filename(name)
                    or _matches_excluded_dir(name, rel, patterns)
                ):
                    continue
                child_fd = os.open(name, dir_flags, dir_fd=dir_fd)
                try:
                    _walk_fd(child_fd, rel)
                finally:
                    os.close(child_fd)
            elif stat.S_ISREG(st.st_mode):
                if is_secret_filename(name) or _matches_snapshot_exclude(name, rel, patterns):
                    continue
                fd = os.open(name, file_flags, dir_fd=dir_fd)
                try:
                    fst = os.fstat(fd)
                    if not stat.S_ISREG(fst.st_mode):
                        continue
                    digest = hashlib.sha256()
                    while chunk := os.read(fd, 1024 * 1024):
                        digest.update(chunk)
                    hashes[rel] = digest.hexdigest()
                finally:
                    os.close(fd)

    root_fd = os.open(root, dir_flags)
    try:
        _walk_fd(root_fd, "")
    finally:
        os.close(root_fd)
    return hashes


def _filtered_snapshot_hashes_windows(root: Path, patterns: tuple[str, ...]) -> dict[str, str]:
    hashes: dict[str, str] = {}
    if is_reparse_or_symlink(root):
        return hashes
    root_resolved = root.resolve(strict=True)
    skip_dirs = _SNAPSHOT_ENV_DIRS | {".git"}

    def _walk_dir(cur_dir: Path, rel_prefix: str) -> None:
        with os.scandir(cur_dir) as it:
            items = sorted(((entry.name, Path(entry.path)) for entry in it), key=lambda pair: pair[0])
        for name, entry_path in items:
            name_cmp = name.casefold() if IS_WINDOWS else name
            rel = f"{rel_prefix}/{name}" if rel_prefix else name
            if is_reparse_or_symlink(entry_path):
                continue
            st = os.lstat(entry_path)
            if stat.S_ISLNK(st.st_mode):
                continue
            if stat.S_ISDIR(st.st_mode):
                if (
                    name_cmp in skip_dirs
                    or is_secret_filename(name)
                    or _matches_excluded_dir(name, rel, patterns)
                ):
                    continue
                if not entry_path.resolve(strict=True).is_relative_to(root_resolved):
                    raise OSError(errno.EPERM, "directory escapes snapshot root", os.fspath(entry_path))
                _walk_dir(entry_path, rel)
            elif stat.S_ISREG(st.st_mode):
                if is_secret_filename(name) or _matches_snapshot_exclude(name, rel, patterns):
                    continue
                if not entry_path.resolve(strict=True).is_relative_to(root_resolved):
                    raise OSError(errno.EPERM, "file escapes snapshot root", os.fspath(entry_path))
                hashes[rel] = _sha256_regular_file_nofollow(entry_path, root_resolved)

    _walk_dir(root, "")
    return hashes


def _filtered_snapshot_hashes(root: Path, excludes: list[str]) -> dict[str, str]:
    if not os.path.lexists(root) or is_reparse_or_symlink(root):
        return {}
    if not root.is_dir():
        return {}
    patterns = _normalized_exclude_patterns(excludes)
    if (
        sys.platform != "win32"
        and os.name != "nt"
        and hasattr(os, "O_NOFOLLOW")
        and hasattr(os, "O_DIRECTORY")
    ):
        return _filtered_snapshot_hashes_posix(root, patterns)
    return _filtered_snapshot_hashes_windows(root, patterns)


def _win32_verbatim_path(path: Path) -> Path:
    """Use extended-length `\\\\?\\` prefix on Windows when any segment has trailing spaces/dots."""
    if not IS_WINDOWS:
        return path
    raw = os.fspath(path)
    if raw.startswith("\\\\?\\"):
        return path
    if not any(part != part.rstrip(" .") for part in path.parts):
        return path
    norm = os.path.normpath(raw)
    if norm.startswith("\\\\"):
        return Path("\\\\?\\UNC\\" + norm[2:])
    return Path("\\\\?\\" + norm)


def _lexists_exact(path: Path, root: Path | None = None) -> bool:
    """True iff `path` exists with exact segment names (prevents Win32 trailing-space/dot aliasing)."""
    if not IS_WINDOWS:
        return os.path.lexists(path)
    if root is not None:
        try:
            rel_parts = path.relative_to(root).parts
        except ValueError:
            rel_parts = (path.name,)
        cur = root
        for part in rel_parts:
            if part != part.rstrip(" ."):
                try:
                    with os.scandir(_win32_verbatim_path(cur)) as it:
                        if not any(entry.name == part for entry in it):
                            return False
                except OSError:
                    return False
            cur = cur / part
            if not os.path.lexists(_win32_verbatim_path(cur)):
                return False
        return True
    if not os.path.lexists(_win32_verbatim_path(path)):
        return False
    name = path.name
    if not name or name == name.rstrip(" ."):
        return True
    try:
        with os.scandir(_win32_verbatim_path(path.parent)) as it:
            return any(entry.name == name for entry in it)
    except OSError:
        return False


def _norm_git_rel(path: str) -> str:
    """Normalize a Git-reported relative path without mangling POSIX backslashes."""
    return (path.replace("\\", "/") if IS_WINDOWS else path).lstrip("/")


def _is_managed_env_rel(rel: str) -> bool:
    """True when `rel` sits inside a managed hydration/VCS directory."""
    parts = tuple(rel.split("/")) if rel else ()
    if not parts:
        return True
    cmp_parts = {p.casefold() for p in parts} if IS_WINDOWS else set(parts)
    return bool(_MANAGED_HYDRATION_SKIP_DIRS.intersection(cmp_parts))


def _norm_for_commonpath(raw: str) -> str:
    """Normalize a path for `os.path.commonpath`, stripping Win32 `\\\\?\\` prefixes consistently."""
    clean = _strip_extended_fs_prefix(raw) if IS_WINDOWS else raw
    return os.path.normcase(clean)


def _split_raw_rel(raw_rel: str) -> tuple[str, ...] | None:
    """Validate and split a verbatim relative path without `.strip()` or POSIX backslash rewriting."""
    if not isinstance(raw_rel, str) or not raw_rel or "\x00" in raw_rel:
        return None
    rel = raw_rel.replace("\\", "/") if IS_WINDOWS else raw_rel
    if rel.startswith("/"):
        return None
    if len(rel) >= 2 and rel[0].isalpha() and rel[1] == ":":
        return None
    if IS_WINDOWS and ":" in rel:
        return None
    parts = tuple(rel.split("/"))
    if any(part in ("", ".", "..") for part in parts):
        return None
    return parts


def _resolve_raw_inside(root: Path, raw_rel: str) -> Path | None:
    """Join `raw_rel` beneath `root` verbatim (NO `.strip()`), rejecting unsafe paths and symlink parents.

    Verifies containment via `os.path.commonpath` without following symlinks on the leaf component,
    stripping Win32 `\\\\?\\` prefixes only for containment comparison while preserving verbatim paths
    for I/O.
    """
    parts = _split_raw_rel(raw_rel)
    if parts is None:
        return None
    try:
        root_real = os.path.realpath(root)
    except OSError:
        return None
    root_real_cmp = _strip_extended_fs_prefix(root_real) if IS_WINDOWS else root_real
    root_norm = os.path.normcase(root_real_cmp)
    cur = root
    cur_real_parent = root_real_cmp
    for part in parts[:-1]:
        cur = cur / part
        if _lexists_exact(cur, root):
            if is_reparse_or_symlink(_win32_verbatim_path(cur)):
                return None
            try:
                resolved_part = os.path.realpath(_win32_verbatim_path(cur))
            except OSError:
                return None
            resolved_part_cmp = _strip_extended_fs_prefix(resolved_part) if IS_WINDOWS else resolved_part
            try:
                if os.path.commonpath([root_norm, os.path.normcase(resolved_part_cmp)]) != root_norm:
                    return None
            except ValueError:
                return None
            cur_real_parent = resolved_part_cmp
        else:
            cur_real_parent = os.path.normpath(os.path.join(cur_real_parent, part))
    candidate_norm = os.path.normcase(os.path.normpath(os.path.join(cur_real_parent, parts[-1])))
    try:
        if os.path.commonpath([root_norm, candidate_norm]) != root_norm or candidate_norm == root_norm:
            return None
    except ValueError:
        return None
    return root.joinpath(*parts)


def _remove_raw_entry(path: Path) -> None:
    """Remove a file, directory tree, or link verbatim without Win32 trailing-space aliasing."""
    remove_entry(_win32_verbatim_path(path))


def _prune_raw_empty_parents(path: Path, stop_at: Path, *, keep_rel_dirs: set[str] | None = None) -> None:
    """Remove now-empty parent directories up to (excluding) `stop_at` without aliasing trailing spaces."""
    try:
        stop_norm = _norm_for_commonpath(os.path.realpath(stop_at))
    except OSError:
        stop_norm = _norm_for_commonpath(os.path.abspath(stop_at))
    cur = path.parent
    while True:
        try:
            rel_parts = cur.relative_to(stop_at).parts
        except ValueError:
            return
        if not rel_parts:
            return
        rel_key = "/".join(rel_parts)
        if keep_rel_dirs and rel_key in keep_rel_dirs:
            return
        if not _lexists_exact(cur, stop_at) or is_reparse_or_symlink(_win32_verbatim_path(cur)):
            return
        try:
            cur_norm = _norm_for_commonpath(os.path.realpath(_win32_verbatim_path(cur)))
        except OSError:
            return
        if cur_norm == stop_norm:
            return
        try:
            _win32_verbatim_path(cur).rmdir()
        except OSError:
            return
        cur = cur.parent


def _write_fd_all(fd: int, source: bytes | Path) -> None:
    """Write all bytes from `bytes` or a backup file `Path` to an open file descriptor."""
    def _write_chunk(buf: bytes) -> None:
        view = memoryview(buf)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError(errno.EIO, "short write while restoring file")
            view = view[written:]

    if isinstance(source, bytes):
        _write_chunk(source)
        return
    with source.open("rb") as fh:
        while chunk := fh.read(65536):
            _write_chunk(chunk)


def _posix_open_parent_fd(root: Path, parent_parts: tuple[str, ...], *, create_missing: bool = False) -> int:
    """Walk `parent_parts` beneath `root` segment-by-segment using `O_NOFOLLOW | O_DIRECTORY`."""
    dir_flags = (
        os.O_RDONLY
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_CLOEXEC", 0)
    )
    cur_fd = os.open(os.fspath(root), dir_flags)
    try:
        if not stat.S_ISDIR(os.fstat(cur_fd).st_mode):
            raise OSError(errno.ENOTDIR, "root is not a directory", os.fspath(root))
        for seg in parent_parts:
            try:
                next_fd = os.open(seg, dir_flags, dir_fd=cur_fd)
            except FileNotFoundError:
                if not create_missing:
                    raise
                try:
                    os.mkdir(seg, 0o700, dir_fd=cur_fd)
                except FileExistsError:
                    pass
                next_fd = os.open(seg, dir_flags, dir_fd=cur_fd)
            os.close(cur_fd)
            cur_fd = next_fd
        return cur_fd
    except BaseException:
        os.close(cur_fd)
        raise


def _posix_remove_entry_at(parent_fd: int, name: str) -> None:
    """Remove a file, link, or directory tree at `(parent_fd, name)` bound to open `dir_fd`s."""
    dir_flags = (
        os.O_RDONLY
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_CLOEXEC", 0)
    )
    try:
        st = os.lstat(name, dir_fd=parent_fd)
    except FileNotFoundError:
        return
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        os.unlink(name, dir_fd=parent_fd)
        return
    child_fd = os.open(name, dir_flags, dir_fd=parent_fd)
    try:
        for entry_name in os.listdir(child_fd):
            _posix_remove_entry_at(child_fd, entry_name)
    finally:
        os.close(child_fd)
    os.rmdir(name, dir_fd=parent_fd)


def _posix_remove_raw_inside(root: Path, raw_rel: str) -> None:
    parts = _split_raw_rel(raw_rel)
    if parts is None or _resolve_raw_inside(root, raw_rel) is None:
        raise OSError(errno.EPERM, "refused unsafe removal path", raw_rel)
    try:
        parent_fd = _posix_open_parent_fd(root, parts[:-1], create_missing=False)
    except FileNotFoundError:
        return
    try:
        _posix_remove_entry_at(parent_fd, parts[-1])
    finally:
        os.close(parent_fd)


def _posix_prune_empty_parents_inside(
    root: Path, raw_rel: str, *, keep_rel_dirs: set[str] | None = None
) -> None:
    parts = _split_raw_rel(raw_rel)
    if parts is None or len(parts) <= 1:
        return
    parent_parts = parts[:-1]
    for depth in range(len(parent_parts), 0, -1):
        dir_rel = "/".join(parent_parts[:depth])
        if keep_rel_dirs and dir_rel in keep_rel_dirs:
            return
        try:
            grand_fd = _posix_open_parent_fd(root, parent_parts[: depth - 1], create_missing=False)
        except OSError:
            return
        try:
            st = os.lstat(parent_parts[depth - 1], dir_fd=grand_fd)
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
                return
            os.rmdir(parent_parts[depth - 1], dir_fd=grand_fd)
        except OSError:
            return
        finally:
            os.close(grand_fd)


@dataclass(frozen=True)
class _BackupRecord:
    sha256: str
    backup_file: Path
    mode: int


class _RefreshDirtyConflict(Exception):
    """Raised when a Git worktree changes concurrently right before destructive checkout/reset."""


def _posix_restore_file_inside(
    root: Path,
    raw_rel: str,
    source: bytes | Path,
    *,
    mode: int | None = None,
) -> None:
    if sys.platform == "win32":
        raise RuntimeError("_posix_restore_file_inside is POSIX-only")
    parts = _split_raw_rel(raw_rel)
    if parts is None or _resolve_raw_inside(root, raw_rel) is None:
        raise OSError(errno.EPERM, "refused unsafe restore path", raw_rel)
    eff_mode = (mode & 0o7777) if mode is not None else 0o600
    parent_fd = _posix_open_parent_fd(root, parts[:-1], create_missing=True)
    leaf = parts[-1]
    try:
        try:
            st = os.lstat(leaf, dir_fd=parent_fd)
        except FileNotFoundError:
            st = None
        if st is not None and stat.S_ISDIR(st.st_mode) and not stat.S_ISLNK(st.st_mode):
            _posix_remove_entry_at(parent_fd, leaf)
        create_flags = (
            os.O_WRONLY
            | os.O_CREAT
            | os.O_EXCL
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_CLOEXEC", 0)
        )
        tmp_name = ""
        fd = -1
        for _ in range(16):
            candidate = f".oh-bros-restore-{uuid4().hex[:12]}.tmp"
            try:
                fd = os.open(candidate, create_flags, eff_mode, dir_fd=parent_fd)
                tmp_name = candidate
                break
            except FileExistsError:
                continue
        if not tmp_name:
            raise OSError(errno.EEXIST, "unable to allocate unique restore temp file", raw_rel)
        replaced = False
        try:
            try:
                if not stat.S_ISREG(os.fstat(fd).st_mode):
                    raise OSError(errno.EINVAL, "restore temp target is not a regular file", raw_rel)
                _write_fd_all(fd, source)
                os.fchmod(fd, eff_mode)
            finally:
                os.close(fd)
            os.replace(tmp_name, leaf, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
            replaced = True
            restored_st = os.lstat(leaf, dir_fd=parent_fd)
            if stat.S_ISLNK(restored_st.st_mode) or not stat.S_ISREG(restored_st.st_mode):
                raise OSError(errno.EINVAL, "restored target is not a regular file", raw_rel)
            if mode is not None and stat.S_IMODE(restored_st.st_mode) != eff_mode:
                raise OSError(
                    errno.EPERM,
                    f"restored mode {oct(stat.S_IMODE(restored_st.st_mode))} != expected {oct(eff_mode)}",
                    raw_rel,
                )
        except BaseException:
            if not replaced:
                try:
                    os.unlink(tmp_name, dir_fd=parent_fd)
                except OSError:
                    pass
            raise
    finally:
        os.close(parent_fd)


def _stream_hash_backup_fd(
    fd: int,
    raw_rel: str,
    dest_backup: Path,
    *,
    max_remaining_bytes: int,
) -> tuple[str, int, int] | None:
    """Stream-copy an open regular file descriptor into `dest_backup`, enforcing `max_remaining_bytes`."""
    fst = os.fstat(fd)
    if not stat.S_ISREG(fst.st_mode):
        return None
    orig_mode = stat.S_IMODE(fst.st_mode)
    if int(fst.st_size) > max_remaining_bytes:
        raise WorkspaceSnapshotError(
            f"Pre-refresh backup exceeded size budget ({_MAX_REFRESH_BACKUP_BYTES} bytes) at '{raw_rel}'."
        )
    digest = hashlib.sha256()
    total = 0
    with dest_backup.open("wb") as out_fh:
        while True:
            remaining = max_remaining_bytes - total
            chunk = os.read(fd, min(65536, max(1, remaining + 1)))
            if not chunk:
                break
            total += len(chunk)
            if total > max_remaining_bytes:
                raise WorkspaceSnapshotError(
                    f"Pre-refresh backup exceeded size budget ({_MAX_REFRESH_BACKUP_BYTES} bytes) at '{raw_rel}'."
                )
            digest.update(chunk)
            out_fh.write(chunk)
    return digest.hexdigest(), total, orig_mode


def _fd_matches_sha256(fd: int, expected_sha256: str, *, expected_mode: int | None = None) -> bool:
    fst = os.fstat(fd)
    if not stat.S_ISREG(fst.st_mode):
        return False
    if expected_mode is not None and sys.platform != "win32":
        if stat.S_IMODE(fst.st_mode) != (expected_mode & 0o7777):
            return False
    digest = hashlib.sha256()
    while chunk := os.read(fd, 65536):
        digest.update(chunk)
    return digest.hexdigest() == expected_sha256


def _posix_backup_regular_file_inside(
    root: Path,
    raw_rel: str,
    dest_backup: Path,
    *,
    max_remaining_bytes: int,
) -> tuple[str, int, int] | None:
    parts = _split_raw_rel(raw_rel)
    if parts is None:
        return None
    try:
        parent_fd = _posix_open_parent_fd(root, parts[:-1], create_missing=False)
    except (FileNotFoundError, NotADirectoryError):
        return None
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            return None
        raise
    leaf = parts[-1]
    try:
        try:
            st = os.lstat(leaf, dir_fd=parent_fd)
        except FileNotFoundError:
            return None
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            return None
        read_flags = (
            os.O_RDONLY
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_NONBLOCK", 0)
            | getattr(os, "O_CLOEXEC", 0)
        )
        try:
            fd = os.open(leaf, read_flags, dir_fd=parent_fd)
        except FileNotFoundError:
            return None
        except OSError as exc:
            if exc.errno in (errno.ELOOP, errno.EISDIR):
                return None
            raise
        try:
            return _stream_hash_backup_fd(fd, raw_rel, dest_backup, max_remaining_bytes=max_remaining_bytes)
        finally:
            os.close(fd)
    finally:
        os.close(parent_fd)


def _posix_matches_regular_file_hash(
    root: Path,
    raw_rel: str,
    expected_sha256: str,
    *,
    expected_mode: int | None = None,
) -> bool:
    parts = _split_raw_rel(raw_rel)
    if parts is None or _resolve_raw_inside(root, raw_rel) is None:
        return False
    try:
        parent_fd = _posix_open_parent_fd(root, parts[:-1], create_missing=False)
    except OSError:
        return False
    leaf = parts[-1]
    try:
        st = os.lstat(leaf, dir_fd=parent_fd)
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            return False
        read_flags = (
            os.O_RDONLY
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_NONBLOCK", 0)
            | getattr(os, "O_CLOEXEC", 0)
        )
        fd = os.open(leaf, read_flags, dir_fd=parent_fd)
        try:
            return _fd_matches_sha256(fd, expected_sha256, expected_mode=expected_mode)
        finally:
            os.close(fd)
    except OSError:
        return False
    finally:
        os.close(parent_fd)


def _win32_expected_norm(root_real_cmp: str, prefix: tuple[str, ...]) -> str:
    base = root_real_cmp.rstrip("\\")
    if not prefix:
        return os.path.normcase(root_real_cmp)
    return os.path.normcase(base + "\\" + "\\".join(prefix))


def _win32_open_verified_handle(
    verb_path: Path,
    root_norm: str,
    expected_norm: str,
    *,
    is_dir: bool,
    write: bool = False,
    allow_equal_root: bool = False,
) -> int:
    """Open and verify a Win32 directory or regular-file handle with `FILE_FLAG_OPEN_REPARSE_POINT`."""
    if sys.platform != "win32":
        raise RuntimeError("_win32_open_verified_handle is Windows-only")
    import ctypes
    from ctypes import wintypes

    class _BY_HANDLE_FILE_INFORMATION(ctypes.Structure):
        _fields_ = [
            ("dwFileAttributes", wintypes.DWORD),
            ("ftCreationTime", wintypes.FILETIME),
            ("ftLastAccessTime", wintypes.FILETIME),
            ("ftLastWriteTime", wintypes.FILETIME),
            ("dwVolumeSerialNumber", wintypes.DWORD),
            ("nFileSizeHigh", wintypes.DWORD),
            ("nFileSizeLow", wintypes.DWORD),
            ("nNumberOfLinks", wintypes.DWORD),
            ("nFileIndexHigh", wintypes.DWORD),
            ("nFileIndexLow", wintypes.DWORD),
        ]

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    create_file = kernel32.CreateFileW
    create_file.argtypes = [
        wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
        wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
    ]
    create_file.restype = wintypes.HANDLE
    get_info = kernel32.GetFileInformationByHandle
    get_info.argtypes = [wintypes.HANDLE, ctypes.POINTER(_BY_HANDLE_FILE_INFORMATION)]
    get_info.restype = wintypes.BOOL
    get_final = kernel32.GetFinalPathNameByHandleW
    get_final.argtypes = [wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD]
    get_final.restype = wintypes.DWORD
    close_handle = kernel32.CloseHandle
    close_handle.argtypes = [wintypes.HANDLE]
    close_handle.restype = wintypes.BOOL

    if is_dir and is_reparse_or_symlink(verb_path):
        raise OSError(errno.ELOOP, "directory is a symlink or reparse point", os.fspath(verb_path))

    FILE_ATTRIBUTE_DIRECTORY = 0x0010
    FILE_ATTRIBUTE_REPARSE_POINT = 0x0400
    FILE_FLAG_OPEN_REPARSE_POINT = 0x00200000
    if is_dir:
        access, share, disposition, flags = 0x0001 | 0x0080, 0x0001 | 0x0002, 3, 0x02000000 | FILE_FLAG_OPEN_REPARSE_POINT
    else:
        access = (0x40000000 | 0x0080) if write else (0x80000000 | 0x0080)
        share = 0 if write else 0x0001
        disposition = 4 if write else 3
        flags = 0x0080 | FILE_FLAG_OPEN_REPARSE_POINT

    invalid_handle = wintypes.HANDLE(-1).value
    handle = int(create_file(os.fspath(verb_path), access, share, None, disposition, flags, None))
    if handle == invalid_handle or handle == 0:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        info = _BY_HANDLE_FILE_INFORMATION()
        if not get_info(wintypes.HANDLE(handle), ctypes.byref(info)):
            raise OSError(errno.EPERM, "GetFileInformationByHandle failed", os.fspath(verb_path))
        if info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT:
            raise OSError(errno.ELOOP, "handle is a reparse point", os.fspath(verb_path))
        has_dir_attr = bool(info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY)
        if is_dir != has_dir_attr:
            raise OSError(errno.ENOTDIR if is_dir else errno.EISDIR, "unexpected handle type", os.fspath(verb_path))
        st = os.lstat(verb_path)
        type_ok = stat.S_ISDIR(st.st_mode) if is_dir else stat.S_ISREG(st.st_mode)
        if (
            stat.S_ISLNK(st.st_mode)
            or not type_ok
            or (getattr(st, "st_file_attributes", 0) & FILE_ATTRIBUTE_REPARSE_POINT)
        ):
            raise OSError(errno.ELOOP, "lstat indicates reparse or unexpected type", os.fspath(verb_path))
        handle_ino = (int(info.nFileIndexHigh) << 32) | int(info.nFileIndexLow)
        if st.st_ino and handle_ino != int(st.st_ino):
            raise OSError(errno.EPERM, "handle identity mismatch", os.fspath(verb_path))
        if st.st_dev and int(info.dwVolumeSerialNumber) != (int(st.st_dev) & 0xFFFFFFFF):
            raise OSError(errno.EPERM, "handle volume mismatch", os.fspath(verb_path))
        buf_len = 512
        final_raw = ""
        while True:
            buf = ctypes.create_unicode_buffer(buf_len)
            n = int(get_final(wintypes.HANDLE(handle), buf, buf_len, 0))
            if n == 0:
                raise OSError(errno.EPERM, "cannot resolve handle final path", os.fspath(verb_path))
            if n < buf_len:
                final_raw = buf.value[:n]
                break
            if n > 65536:
                raise OSError(errno.EPERM, "handle final path too long", os.fspath(verb_path))
            buf_len = n + 1
        final_norm = _norm_for_commonpath(final_raw)
        try:
            contained = os.path.commonpath([root_norm, final_norm]) == root_norm
        except ValueError:
            contained = False
        if not contained or (not allow_equal_root and final_norm == root_norm) or final_norm != expected_norm:
            raise OSError(errno.EPERM, "handle escapes root or path mismatch", os.fspath(verb_path))
        return handle
    except BaseException:
        close_handle(wintypes.HANDLE(handle))
        raise


def _win32_close_handle(handle: int) -> None:
    if sys.platform != "win32":
        return
    import ctypes
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    close_handle = kernel32.CloseHandle
    close_handle.argtypes = [wintypes.HANDLE]
    close_handle.restype = wintypes.BOOL
    close_handle(wintypes.HANDLE(handle))


@contextmanager
def _win32_pin_parents(
    root: Path,
    parent_parts: tuple[str, ...],
    *,
    create_missing: bool = False,
) -> Iterator[tuple[Path, str, str]]:
    """Pin `root` and every directory in `parent_parts` with verified Win32 directory handles."""
    if sys.platform != "win32":
        raise RuntimeError("_win32_pin_parents is Windows-only")
    root_real = os.path.realpath(root)
    root_real_cmp = _strip_extended_fs_prefix(root_real)
    root_norm = os.path.normcase(root_real_cmp)
    handles: list[int] = []
    try:
        handles.append(
            _win32_open_verified_handle(
                _win32_verbatim_path(root), root_norm, root_norm, is_dir=True, allow_equal_root=True
            )
        )
        cur = root
        for idx, seg in enumerate(parent_parts):
            cur = cur / seg
            verb_cur = _win32_verbatim_path(cur)
            if not _lexists_exact(cur, root):
                if not create_missing:
                    raise FileNotFoundError(errno.ENOENT, "parent directory missing", os.fspath(cur))
                try:
                    os.mkdir(verb_cur)
                except FileExistsError:
                    pass
                if not _lexists_exact(cur, root):
                    raise OSError(errno.ENOENT, "created parent directory missing", os.fspath(cur))
            expected_norm = _win32_expected_norm(root_real_cmp, parent_parts[: idx + 1])
            handles.append(
                _win32_open_verified_handle(verb_cur, root_norm, expected_norm, is_dir=True)
            )
        yield cur, root_real_cmp, root_norm
    finally:
        for h in reversed(handles):
            _win32_close_handle(h)


def _win32_rmtree_pinned(
    dir_path: Path,
    root: Path,
    root_real_cmp: str,
    root_norm: str,
    dir_parts: tuple[str, ...],
) -> None:
    """Recursively empty and remove `dir_path` while pinning each directory handle before descending."""
    verb_dir = _win32_verbatim_path(dir_path)
    expected_norm = _win32_expected_norm(root_real_cmp, dir_parts)
    handle = _win32_open_verified_handle(verb_dir, root_norm, expected_norm, is_dir=True)
    try:
        with os.scandir(verb_dir) as it:
            child_names = sorted(entry.name for entry in it)
        for name in child_names:
            child = dir_path / name
            verb_child = _win32_verbatim_path(child)
            if is_reparse_or_symlink(verb_child):
                try:
                    os.unlink(verb_child)
                except OSError:
                    os.rmdir(verb_child)
                continue
            try:
                st = os.lstat(verb_child)
            except FileNotFoundError:
                continue
            if stat.S_ISDIR(st.st_mode):
                _win32_rmtree_pinned(child, root, root_real_cmp, root_norm, (*dir_parts, name))
            else:
                os.unlink(verb_child)
    finally:
        _win32_close_handle(handle)
    os.rmdir(verb_dir)


def _win32_remove_leaf_under_pinned_parent(
    parent_path: Path,
    leaf_name: str,
    root: Path,
    root_real_cmp: str,
    root_norm: str,
    parts: tuple[str, ...],
) -> None:
    leaf = parent_path / leaf_name
    if not _lexists_exact(leaf, root):
        return
    verb_leaf = _win32_verbatim_path(leaf)
    if is_reparse_or_symlink(verb_leaf):
        try:
            os.unlink(verb_leaf)
        except OSError:
            os.rmdir(verb_leaf)
        return
    try:
        st = os.lstat(verb_leaf)
    except FileNotFoundError:
        return
    if stat.S_ISDIR(st.st_mode):
        _win32_rmtree_pinned(leaf, root, root_real_cmp, root_norm, parts)
    else:
        os.unlink(verb_leaf)


def _win32_remove_raw_inside(root: Path, raw_rel: str) -> None:
    parts = _split_raw_rel(raw_rel)
    if parts is None or _resolve_raw_inside(root, raw_rel) is None:
        raise OSError(errno.EPERM, "refused unsafe removal path", raw_rel)
    try:
        with _win32_pin_parents(root, parts[:-1], create_missing=False) as (parent_path, root_real_cmp, root_norm):
            _win32_remove_leaf_under_pinned_parent(
                parent_path, parts[-1], root, root_real_cmp, root_norm, parts
            )
    except FileNotFoundError:
        return


def _win32_prune_empty_parents_inside(
    root: Path, raw_rel: str, *, keep_rel_dirs: set[str] | None = None
) -> None:
    parts = _split_raw_rel(raw_rel)
    if parts is None or len(parts) <= 1:
        return
    keep_cmp = {d.casefold() for d in keep_rel_dirs} if (keep_rel_dirs and IS_WINDOWS) else keep_rel_dirs
    parent_parts = parts[:-1]
    for depth in range(len(parent_parts), 0, -1):
        dir_rel = "/".join(parent_parts[:depth])
        dir_cmp = dir_rel.casefold() if IS_WINDOWS else dir_rel
        if keep_cmp and dir_cmp in keep_cmp:
            return
        try:
            with _win32_pin_parents(root, parent_parts[: depth - 1], create_missing=False) as (
                grand_path,
                _root_real_cmp,
                _root_norm,
            ):
                cur = grand_path / parent_parts[depth - 1]
                verb_cur = _win32_verbatim_path(cur)
                if not _lexists_exact(cur, root) or is_reparse_or_symlink(verb_cur):
                    return
                if not stat.S_ISDIR(os.lstat(verb_cur).st_mode):
                    return
                os.rmdir(verb_cur)
        except OSError:
            return


def _win32_open_verified_file_fd(
    verb_leaf: Path,
    root_norm: str,
    expected_norm: str,
    *,
    write: bool,
) -> int:
    if sys.platform != "win32":
        raise RuntimeError("_win32_open_verified_file_fd is Windows-only")
    import msvcrt

    handle = _win32_open_verified_handle(verb_leaf, root_norm, expected_norm, is_dir=False, write=write)
    try:
        return msvcrt.open_osfhandle(handle, os.O_BINARY if write else (os.O_RDONLY | os.O_BINARY))
    except BaseException:
        _win32_close_handle(handle)
        raise


def _win32_restore_file_inside(
    root: Path,
    raw_rel: str,
    source: bytes | Path,
    *,
    mode: int | None = None,
) -> None:
    _ = mode
    parts = _split_raw_rel(raw_rel)
    if parts is None or _resolve_raw_inside(root, raw_rel) is None:
        raise OSError(errno.EPERM, "refused unsafe restore path", raw_rel)
    with _win32_pin_parents(root, parts[:-1], create_missing=True) as (parent_path, root_real_cmp, root_norm):
        leaf = parent_path / parts[-1]
        verb_leaf = _win32_verbatim_path(leaf)
        if _lexists_exact(leaf, root) and (
            is_reparse_or_symlink(verb_leaf) or not stat.S_ISREG(os.lstat(verb_leaf).st_mode)
        ):
            _win32_remove_leaf_under_pinned_parent(
                parent_path, parts[-1], root, root_real_cmp, root_norm, parts
            )
        create_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
        verb_tmp: Path | None = None
        fd = -1
        for _ in range(16):
            candidate = f".oh-bros-restore-{uuid4().hex[:12]}.tmp"
            cand_verb = _win32_verbatim_path(parent_path / candidate)
            try:
                fd = os.open(os.fspath(cand_verb), create_flags, 0o600)
                verb_tmp = cand_verb
                break
            except FileExistsError:
                continue
        if verb_tmp is None:
            raise OSError(errno.EEXIST, "unable to allocate unique restore temp file", raw_rel)
        replaced = False
        try:
            try:
                if not stat.S_ISREG(os.fstat(fd).st_mode):
                    raise OSError(errno.EINVAL, "restore temp target is not a regular file", raw_rel)
                _write_fd_all(fd, source)
            finally:
                os.close(fd)
            os.replace(os.fspath(verb_tmp), os.fspath(verb_leaf))
            replaced = True
        except BaseException:
            if not replaced:
                try:
                    os.unlink(os.fspath(verb_tmp))
                except OSError:
                    pass
            raise


def _win32_backup_regular_file_inside(
    root: Path,
    raw_rel: str,
    dest_backup: Path,
    *,
    max_remaining_bytes: int,
) -> tuple[str, int, int] | None:
    parts = _split_raw_rel(raw_rel)
    if parts is None:
        return None
    pin_cm = _win32_pin_parents(root, parts[:-1], create_missing=False)
    try:
        parent_path, root_real_cmp, root_norm = pin_cm.__enter__()
    except (FileNotFoundError, NotADirectoryError):
        return None
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            return None
        raise
    try:
        leaf = parent_path / parts[-1]
        if not _lexists_exact(leaf, root):
            return None
        verb_leaf = _win32_verbatim_path(leaf)
        try:
            st = os.lstat(verb_leaf)
        except FileNotFoundError:
            return None
        if is_reparse_or_symlink(verb_leaf) or not stat.S_ISREG(st.st_mode):
            return None
        expected_norm = _win32_expected_norm(root_real_cmp, parts)
        try:
            fd = _win32_open_verified_file_fd(verb_leaf, root_norm, expected_norm, write=False)
        except FileNotFoundError:
            return None
        except OSError as exc:
            if exc.errno in (errno.ELOOP, errno.EISDIR):
                return None
            raise
        try:
            return _stream_hash_backup_fd(fd, raw_rel, dest_backup, max_remaining_bytes=max_remaining_bytes)
        finally:
            os.close(fd)
    finally:
        pin_cm.__exit__(None, None, None)


def _win32_matches_regular_file_hash(
    root: Path,
    raw_rel: str,
    expected_sha256: str,
    *,
    expected_mode: int | None = None,
) -> bool:
    parts = _split_raw_rel(raw_rel)
    if parts is None or _resolve_raw_inside(root, raw_rel) is None:
        return False
    try:
        with _win32_pin_parents(root, parts[:-1], create_missing=False) as (
            parent_path,
            root_real_cmp,
            root_norm,
        ):
            leaf = parent_path / parts[-1]
            if not _lexists_exact(leaf, root):
                return False
            verb_leaf = _win32_verbatim_path(leaf)
            if is_reparse_or_symlink(verb_leaf):
                return False
            expected_norm = _win32_expected_norm(root_real_cmp, parts)
            fd = _win32_open_verified_file_fd(verb_leaf, root_norm, expected_norm, write=False)
            try:
                return _fd_matches_sha256(fd, expected_sha256, expected_mode=expected_mode)
            finally:
                os.close(fd)
    except OSError:
        return False


def _use_posix_dir_fd() -> bool:
    return (
        sys.platform != "win32"
        and os.name != "nt"
        and hasattr(os, "O_NOFOLLOW")
        and hasattr(os, "O_DIRECTORY")
    )


def _remove_raw_entry_inside(root: Path, raw_rel: str) -> None:
    """Remove `raw_rel` beneath `root` bound to verified parent directory handles (no TOCTOU)."""
    if _use_posix_dir_fd():
        _posix_remove_raw_inside(root, raw_rel)
    else:
        _win32_remove_raw_inside(root, raw_rel)


def _prune_raw_empty_parents_inside(
    root: Path, raw_rel: str, *, keep_rel_dirs: set[str] | None = None
) -> None:
    """Prune empty parent directories of `raw_rel` beneath `root` using handle-verified checks."""
    if _use_posix_dir_fd():
        _posix_prune_empty_parents_inside(root, raw_rel, keep_rel_dirs=keep_rel_dirs)
    else:
        _win32_prune_empty_parents_inside(root, raw_rel, keep_rel_dirs=keep_rel_dirs)


def _restore_raw_file_inside(
    root: Path,
    raw_rel: str,
    source: bytes | Path,
    *,
    mode: int | None = None,
) -> None:
    """Restore a regular file at `raw_rel` beneath `root` bound to verified parent directory handles."""
    if _use_posix_dir_fd():
        _posix_restore_file_inside(root, raw_rel, source, mode=mode)
    else:
        _win32_restore_file_inside(root, raw_rel, source, mode=mode)


def _backup_raw_regular_file_inside(
    root: Path,
    raw_rel: str,
    dest_backup: Path,
    *,
    max_remaining_bytes: int,
) -> tuple[str, int, int] | None:
    """Stream-copy a regular non-symlink file at `raw_rel` to `dest_backup` and return `(sha256, nbytes, mode)`."""
    if _use_posix_dir_fd():
        return _posix_backup_regular_file_inside(
            root, raw_rel, dest_backup, max_remaining_bytes=max_remaining_bytes
        )
    return _win32_backup_regular_file_inside(
        root, raw_rel, dest_backup, max_remaining_bytes=max_remaining_bytes
    )


def _matches_raw_regular_file_hash(
    root: Path,
    raw_rel: str,
    expected_sha256: str,
    *,
    expected_mode: int | None = None,
) -> bool:
    """Return True iff `raw_rel` beneath `root` is a regular non-symlink file with exact `expected_sha256` (and mode on POSIX)."""
    if _use_posix_dir_fd():
        return _posix_matches_regular_file_hash(
            root, raw_rel, expected_sha256, expected_mode=expected_mode
        )
    return _win32_matches_regular_file_hash(
        root, raw_rel, expected_sha256, expected_mode=expected_mode
    )


def _is_hydration_env_or_stamp(rel: str) -> bool:
    parts = tuple(rel.split("/")) if rel else ()
    if not parts:
        return True
    if parts[-1] == ".oh-bros-hydrate.stamp":
        return True
    return _is_managed_env_rel(rel)


def _git_untracked_files(work: Path) -> set[str]:
    raw = _git(
        work,
        "-c",
        "core.quotePath=false",
        "status",
        "--porcelain=v1",
        "--untracked-files=all",
        "--no-renames",
        "-z",
    )
    untracked: set[str] = set()
    for xy, path in _parse_porcelain_z(raw.decode("utf-8", "surrogateescape")):
        if xy == "??" and path:
            norm = path.replace("\\", "/") if IS_WINDOWS else path
            if norm and norm != ".oh-bros-cargo-target" and not norm.startswith(".oh-bros-cargo-target/"):
                untracked.add(norm)
    return untracked


def _ancestor_rel_dirs(rels: Iterable[str]) -> set[str]:
    """Return every ancestor relative directory path (`a`, `a/b` for `a/b/c.txt`)."""
    ancestors: set[str] = set()
    for raw in rels:
        norm = (raw.replace("\\", "/") if IS_WINDOWS else raw).strip("/")
        if not norm:
            continue
        parts = norm.split("/")
        for depth in range(1, len(parts)):
            ancestors.add("/".join(parts[:depth]))
    return ancestors


def _collect_existing_rel_dirs(work: Path) -> set[str]:
    """Collect all existing non-symlink relative directories in `work`, without descending into managed env dirs."""
    existing: set[str] = set()
    if not os.path.lexists(work) or is_reparse_or_symlink(work):
        return existing
    stack: list[tuple[Path, str]] = [(work, "")]
    while stack:
        cur_dir, cur_rel = stack.pop()
        try:
            with os.scandir(_win32_verbatim_path(cur_dir)) as it:
                entries = list(it)
        except OSError:
            continue
        for entry in entries:
            name = entry.name
            name_cmp = name.casefold() if IS_WINDOWS else name
            if name_cmp in _MANAGED_HYDRATION_SKIP_DIRS:
                continue
            child_path = cur_dir / name
            if is_reparse_or_symlink(_win32_verbatim_path(child_path)):
                continue
            try:
                is_dir = entry.is_dir(follow_symlinks=False)
            except OSError:
                continue
            if is_dir:
                child_rel = f"{cur_rel}/{name}" if cur_rel else name
                existing.add(child_rel)
                stack.append((child_path, child_rel))
    return existing


def _dir_contains_managed_env_dir(dir_path: Path) -> bool:
    """Return True if `dir_path` contains any managed env/VCS directory (or cannot be scanned)."""
    stack: list[Path] = [dir_path]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(_win32_verbatim_path(cur)) as it:
                entries = list(it)
        except OSError:
            return True
        for entry in entries:
            name_cmp = entry.name.casefold() if IS_WINDOWS else entry.name
            if name_cmp in _MANAGED_HYDRATION_SKIP_DIRS:
                return True
            child_path = cur / entry.name
            if is_reparse_or_symlink(_win32_verbatim_path(child_path)):
                continue
            try:
                if entry.is_dir(follow_symlinks=False):
                    stack.append(child_path)
            except OSError:
                return True
    return False


def _walk_raw_extra_dir(work: Path, dir_rel: str, out: set[str]) -> None:
    """Walk a collapsed Git ignored/untracked directory verbatim without following symlinks."""
    dir_path = _resolve_raw_inside(work, dir_rel)
    if dir_path is None or not _lexists_exact(dir_path, work):
        out.add(dir_rel)
        return
    verb_dir = _win32_verbatim_path(dir_path)
    if is_reparse_or_symlink(verb_dir) or not verb_dir.is_dir():
        out.add(dir_rel)
        return
    stack: list[tuple[Path, str]] = [(dir_path, dir_rel)]
    while stack:
        cur_dir, cur_rel = stack.pop()
        with os.scandir(_win32_verbatim_path(cur_dir)) as it:
            entries = sorted(it, key=lambda e: e.name)
        if not entries:
            out.add(cur_rel)
            continue
        for entry in entries:
            name = entry.name
            name_cmp = name.casefold() if IS_WINDOWS else name
            if name_cmp in _MANAGED_HYDRATION_SKIP_DIRS:
                continue
            child_rel = f"{cur_rel}/{name}"
            child_path = cur_dir / name
            if is_reparse_or_symlink(_win32_verbatim_path(child_path)):
                out.add(child_rel)
                continue
            is_dir = entry.is_dir(follow_symlinks=False)
            if is_dir:
                stack.append((child_path, child_rel))
            else:
                out.add(child_rel)


def _git_untracked_and_ignored_files(work: Path) -> set[str]:
    """Return exact raw NUL-delimited untracked (`??`) and gitignored (`!!`) paths in `work`."""
    raw = _git(
        work,
        "-c",
        "core.quotePath=false",
        "status",
        "--porcelain=v1",
        "--untracked-files=all",
        "--ignored=matching",
        "--no-renames",
        "-z",
    )
    extra: set[str] = set()
    for xy, path in _parse_porcelain_z(raw.decode("utf-8", "surrogateescape")):
        if xy not in ("??", "!!") or not path:
            continue
        norm = path.replace("\\", "/") if IS_WINDOWS else path
        if norm.endswith("/"):
            dir_rel = norm[:-1]
            if not dir_rel or _is_managed_env_rel(dir_rel):
                continue
            _walk_raw_extra_dir(work, dir_rel, extra)
        else:
            if _is_managed_env_rel(norm):
                continue
            extra.add(norm)
    return extra


def _hash_git_hydrated_files(
    work: Path,
    new_untracked: set[str],
    *,
    copied_env_files: list[str],
) -> dict[str, str]:
    if not new_untracked:
        return {}
    copied_norm = {p.strip().replace("\\", "/").lstrip("/") for p in copied_env_files}
    work_resolved = work.resolve(strict=True)
    hashes: dict[str, str] = {}
    for rel in sorted(new_untracked):
        norm = rel.replace("\\", "/") if IS_WINDOWS else rel
        if not norm or norm in copied_norm or _is_hydration_env_or_stamp(norm):
            continue
        full = _resolve_raw_inside(work, norm)
        if full is None or not _lexists_exact(full, work):
            continue
        verb_full = _win32_verbatim_path(full)
        if is_reparse_or_symlink(verb_full):
            continue
        try:
            st = os.lstat(verb_full)
        except FileNotFoundError:
            continue
        except OSError as exc:
            raise OSError(
                exc.errno,
                f"Unable to stat hydrated file '{norm}': {exc.strerror or exc}",
                norm,
            ) from exc
        if not stat.S_ISREG(st.st_mode):
            continue
        try:
            hashes[norm] = _sha256_regular_file_nofollow(verb_full, work_resolved)
        except OSError as exc:
            raise OSError(
                exc.errno,
                f"Unable to hash hydrated file '{norm}': {exc.strerror or exc}",
                norm,
            ) from exc
    return hashes


def _recorded_hydrated_file_hashes(hints: Mapping[str, Any]) -> dict[str, str]:
    """Return saved `{rel_path: sha256}` mappings from workspace hydration hints."""
    hydrated_hashes: dict[str, str] = {}
    for key in ("hydrated_file_hashes", "hydrated_untracked_hashes"):
        raw_hydrated = hints.get(key)
        if not isinstance(raw_hydrated, Mapping):
            continue
        for k, v in raw_hydrated.items():
            if isinstance(k, str) and isinstance(v, str) and v:
                norm_k = k.replace("\\", "/") if IS_WINDOWS else k
                norm_k = norm_k.lstrip("/")
                if norm_k:
                    hydrated_hashes.setdefault(norm_k, v)
    return hydrated_hashes


def _is_untouched_hydrated_file(work: Path, work_resolved: Path, rel: str, expected_hash: Any) -> bool:
    if not isinstance(expected_hash, str) or not expected_hash:
        return False
    norm = (rel.replace("\\", "/") if IS_WINDOWS else rel).lstrip("/")
    full = _resolve_raw_inside(work, norm)
    if full is None or not _lexists_exact(full, work):
        return False
    verb_full = _win32_verbatim_path(full)
    if is_reparse_or_symlink(verb_full):
        return False
    try:
        st = os.lstat(verb_full)
        if not stat.S_ISREG(st.st_mode):
            return False
        return _sha256_regular_file_nofollow(verb_full, work_resolved) == expected_hash
    except OSError:
        return False


def _inspect_hydrated_baseline(
    work: Path,
    hints: Mapping[str, Any],
    *,
    visible_paths: set[str],
) -> tuple[set[str], list[str], list[str]]:
    """Inspect every recorded hydrated path against `work`.

    Returns `(untouched_norms, missing_or_type_changed_or_hidden, modified_visible)`:
    - `untouched_norms`: recorded hydrated files still present as regular non-symlink files with exact hash.
    - `missing_or_type_changed_or_hidden`: recorded hydrated files that were deleted, replaced by a
      directory/symlink/reparse/non-regular entry, unreadable, or modified while hidden from Git status.
    - `modified_visible`: recorded hydrated regular files with changed hash already listed in `visible_paths`.
    """
    hydrated_hashes = _recorded_hydrated_file_hashes(hints)
    if not hydrated_hashes:
        return set(), [], []
    try:
        work_resolved = work.resolve(strict=True)
    except OSError:
        return set(), sorted(hydrated_hashes), []

    norm_visible = {
        (p.replace("\\", "/") if IS_WINDOWS else p).lstrip("/")
        for p in visible_paths
    }
    untouched: set[str] = set()
    missing_or_changed: list[str] = []
    modified_visible: list[str] = []
    for norm, expected_hash in sorted(hydrated_hashes.items()):
        full = _resolve_raw_inside(work, norm)
        if full is None or not _lexists_exact(full, work):
            missing_or_changed.append(norm)
            continue
        verb_full = _win32_verbatim_path(full)
        if is_reparse_or_symlink(verb_full):
            missing_or_changed.append(norm)
            continue
        try:
            st = os.lstat(verb_full)
        except OSError:
            missing_or_changed.append(norm)
            continue
        if not stat.S_ISREG(st.st_mode):
            missing_or_changed.append(norm)
            continue
        try:
            actual_hash = _sha256_regular_file_nofollow(verb_full, work_resolved)
        except OSError:
            missing_or_changed.append(norm)
            continue
        if actual_hash == expected_hash:
            untouched.add(norm)
        elif norm in norm_visible:
            modified_visible.append(norm)
        else:
            missing_or_changed.append(norm)
    return untouched, missing_or_changed, modified_visible


def _untouched_hydrated_files(
    work: Path,
    hints: Mapping[str, Any],
    untracked: Sequence[str],
) -> set[str]:
    """Return untracked paths matching recorded hydration hashes as regular non-symlink files inside `work`."""
    hydrated_hashes = _recorded_hydrated_file_hashes(hints)
    if not hydrated_hashes or not untracked:
        return set()
    try:
        work_resolved = work.resolve(strict=True)
    except OSError:
        return set()
    return {
        p
        for p in untracked
        if (norm := (p.replace("\\", "/") if IS_WINDOWS else p).lstrip("/")) in hydrated_hashes
        and _is_untouched_hydrated_file(work, work_resolved, norm, hydrated_hashes[norm])
    }


def _non_git_snapshot_digest(
    snap_dir: Path,
    excludes: list[str],
    *,
    max_files: int | None = None,
    max_bytes: int | None = None,
) -> str:
    """Compute a deterministic SHA-256 digest of a non-Git snapshot's bounded filtered file hashes."""
    hashes = snapshot_evidence._bounded_filtered_snapshot_hashes(
        snap_dir,
        exclude_patterns=excludes,
        max_files=max_files,
        max_bytes=max_bytes,
    )
    payload = json.dumps(
        sorted(hashes.items()),
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _resolve_non_git_task_baseline(task_dir: Path, run_dir: Path, work: Path) -> Path:
    """Resolve the starting baseline snapshot for a non-Git native write task."""
    for candidate in (
        task_dir / "baselines" / work.name,
        work.parent / f"{work.name}.baseline",
        task_dir / "snapshots" / work.name,
    ):
        if candidate.is_dir() and not is_reparse_or_symlink(candidate):
            return candidate
    return run_dir / "baseline_snapshot"


def _invalidate_baseline_cache(
    ledger: Ledger,
    *,
    project_root: Path,
    base_keys: set[str],
    checks: list[AcceptanceCriterion],
    contract: ProjectContract,
    extra_env: dict[str, str] | None,
    frozen_digest: str,
) -> None:
    """Remove stale cached baseline rows for `base_keys` so `ensure_baseline` recomputes cleanly."""
    clean_keys = {k for k in base_keys if k}
    if not clean_keys or not checks:
        return
    repo_hash = hashlib.sha256(str(project_root.resolve()).encode("utf-8")).hexdigest()[:12]
    eff_env = effective_allowlist_env(project_root, contract.verification.env_allowlist, extra_env=extra_env)
    check_keys = [
        baseline_cache_key(
            ac,
            contract,
            project_root=project_root,
            effective_env=eff_env,
            frozen_digest=frozen_digest,
        )
        for ac in checks
        if ac.check and ac.check.strip()
    ]
    if not check_keys:
        return
    with ledger._tx(immediate=True) as conn:
        for base_key in clean_keys:
            for check_key in check_keys:
                conn.execute(
                    "DELETE FROM baselines WHERE repo_hash = ? AND base_commit = ? AND check_id = ?",
                    (repo_hash, base_key, check_key),
                )


def _native_read_seq(task: dict, run: dict, brief: TaskBrief, ledger: Ledger) -> int | None:
    if not brief.depends_on or run.get("base_commit") or brief.access != AccessMode.READ_ONLY:
        return None
    return ledger.integrated_read_generation(task["run_id"], brief.depends_on)


def prepare_native_read_workspace(task: dict, run: dict, brief: TaskBrief, *, ledger: Ledger, paths: OhBrosPaths) -> dict:
    run_dir = paths.runs_dir / task["run_id"]
    attempt = int(task["attempt"]) + 1

    def publish(binding: dict[str, Any]) -> dict:
        meta = run_dir / "tasks" / task["task_id"] / "native_workspace.json"
        if is_reparse_or_symlink(meta) or (meta.exists() and meta.lstat().st_nlink != 1):
            raise WorkspaceSnapshotError("Unsafe native read-only binding")
        write_text_atomic(meta, json.dumps(dict(binding, attempt=attempt, readonly=True)))
        ledger.set_task_paths(task["task_id"], worktree_path=binding["worktree_path"], prompt_path=str(meta))
        return dict(task, prompt_path=str(meta), **binding)

    if is_arena_review(brief):
        _, arena_meta = resolve_bound_arena_pack(
            brief.upstream_refs, run_id=task["run_id"], run_dir=run_dir, brief=brief, ledger=ledger, paths=paths,
        )
        if not arena_meta:
            raise WorkspaceSnapshotError("arena_binding_lost")
        ws = allocate_arena_view(
            run_dir=run_dir, task_id=task["task_id"], attempt=attempt, project_root=Path(run["project_root"]),
            pack_sha256=arena_meta["pack_sha256"], delivery_id=uuid4().hex,
        )
        try:
            binding = verify_arena_view(run_dir=run_dir, task_id=task["task_id"], attempt=attempt, view=ws.work_dir)
            return publish(binding)
        except BaseException:
            cleanup_workspace(ws)
            raise
    seq = _native_read_seq(task, run, brief, ledger)
    if seq is None:
        if brief.access == AccessMode.READ_ONLY and brief.protocol_version == NATIVE_PROTOCOL_ACK_V2:
            project = Path(run["project_root"])
            contract = load_project_contract(project)
            ro_source = project
            review_proof = ""
            if brief.role == TaskRole.VERIFY_REVIEW and brief.review_target == "integration":
                integ = str(run.get("integration_worktree") or "").strip()
                if integ and Path(integ).is_dir():
                    ro_source = Path(integ)
                    try:
                        head_sha = _git(ro_source, "rev-parse", "HEAD").decode("utf-8", errors="ignore").strip()
                        if head_sha:
                            review_proof = f"git:{head_sha}"
                    except (OSError, RuntimeError, SubprocessError):
                        pass
            ws = allocate_readonly_source_view(
                run_dir=run_dir,
                task_id=task["task_id"],
                attempt=attempt,
                project_root=project,
                source=ro_source,
                review_binding_proof=review_proof,
                max_files=contract.max_snapshot_files,
                max_bytes=contract.max_snapshot_bytes,
            )
            try:
                binding = verify_readonly_source_view(
                    run_dir=run_dir,
                    task_id=task["task_id"],
                    attempt=attempt,
                    project_root=project,
                    source=ro_source,
                    view=ws.work_dir,
                )
                return publish(binding)
            except BaseException:
                cleanup_workspace(ws)
                raise
        return task
    source = _resolve_non_git_integration_snapshot(run, run_dir, paths=paths)
    if source is None:
        raise WorkspaceSnapshotError("Missing non-Git integration_worktree for read-only dependency")
    project = Path(run["project_root"])
    contract = load_project_contract(project)
    ws = allocate_readonly_integration_view(
        run_dir=run_dir, task_id=task["task_id"], attempt=attempt, project_root=project, source=source,
        integration_seq=seq, max_files=contract.max_snapshot_files, max_bytes=contract.max_snapshot_bytes,
    )
    try:
        binding = verify_readonly_integration_view(
            run_dir=run_dir, task_id=task["task_id"], attempt=attempt, project_root=project,
            source=source, view=ws.work_dir, integration_seq=seq,
        )
        if _native_read_seq(task, run, brief, ledger) != seq:
            raise WorkspaceSnapshotError("Integration advanced during read-only workspace preparation")
        return publish(binding)
    except BaseException:
        cleanup_workspace(ws)
        raise


def verify_native_read_workspace(
    task: dict, run: dict, brief: TaskBrief, *, ledger: Ledger, paths: OhBrosPaths, arena_meta: dict[str, str] | None = None,
) -> dict:
    if brief.access != AccessMode.READ_ONLY:
        return {}
    run_dir = paths.runs_dir / task["run_id"]
    meta = run_dir / "tasks" / task["task_id"] / "native_workspace.json"
    attempt = int(task["attempt"]) + int(task["state"] == "prepared")
    recorded = read_workspace_record(run_dir, meta) if meta.exists() else {}
    if is_arena_review(brief) or recorded.get("view_kind") == "arena":
        binding = verify_arena_view(
            run_dir=run_dir, task_id=task["task_id"], attempt=attempt, view=Path(task.get("worktree_path") or ""),
        )
        if arena_meta is None:
            _, arena_meta = resolve_bound_arena_pack(
                brief.upstream_refs, run_id=task["run_id"], run_dir=run_dir, brief=brief, ledger=ledger, paths=paths,
            )
        if not is_arena_review(brief) or binding["pack_sha256"] != arena_meta.get("pack_sha256"):
            raise WorkspaceSnapshotError("arena_binding_lost")
        if str(meta) != task.get("prompt_path") or recorded != dict(binding, attempt=attempt, readonly=True):
            raise WorkspaceSnapshotError("Native arena workspace metadata mismatch")
        return binding
    if recorded.get("view_kind") == "readonly_source" or Path(task.get("worktree_path") or "").name.startswith("readonly-src-"):
        project = Path(run["project_root"])
        ro_source = project
        if brief.role == TaskRole.VERIFY_REVIEW and brief.review_target == "integration":
            integ = str(run.get("integration_worktree") or "").strip()
            if integ and Path(integ).is_dir():
                ro_source = Path(integ)
        binding = verify_readonly_source_view(
            run_dir=run_dir,
            task_id=task["task_id"],
            attempt=attempt,
            project_root=project,
            source=ro_source,
            view=Path(task.get("worktree_path") or ""),
        )
        if str(meta) != task.get("prompt_path") or recorded != dict(binding, attempt=attempt, readonly=True):
            raise WorkspaceSnapshotError("Native read-only source workspace metadata mismatch")
        return binding
    seq = _native_read_seq(task, run, brief, ledger)
    if seq is None and not task.get("worktree_path"):
        return {}
    source = _resolve_non_git_integration_snapshot(run, run_dir, paths=paths)
    if seq is None or source is None:
        raise WorkspaceSnapshotError("Read-only integration binding no longer exists")
    binding = verify_readonly_integration_view(
        run_dir=run_dir, task_id=task["task_id"], attempt=attempt, project_root=Path(run["project_root"]),
        source=source, view=Path(task.get("worktree_path") or ""), integration_seq=seq,
    )
    if str(meta) != task.get("prompt_path") or recorded != dict(binding, attempt=attempt, readonly=True):
        raise WorkspaceSnapshotError("Native read-only workspace metadata mismatch")
    return binding


def cleanup_native_read_workspace(task: dict, run: dict, paths: OhBrosPaths) -> None:
    """Remove the private copy only after its grant has been consumed or superseded."""
    work = Path(task.get("worktree_path") or "")
    task_dir = paths.runs_dir / run["run_id"] / "tasks" / task["task_id"]
    if work.name.startswith("arena-view-"):
        cleanup_arena_view(task_dir, work)
        return
    if work.name.startswith("readonly-src-"):
        cleanup_readonly_source_view(task_dir, work)
        return
    if (work.parent.parent != task_dir or not re.fullmatch(r"a[1-9][0-9]*", work.parent.name)
            or not work.name.startswith("readonly-")):
        return
    cleanup_workspace(PreparedWorkspace(
        "dir_snapshot", work, Path(run["project_root"]), disposable=True, readonly_manifest=work.parent / "readonly_view.json",
    ))


def _recovery_record_path(run_dir: Path, task_id: str) -> Path:
    return run_dir / "tasks" / task_id / "native_recovery.json"


def stage_native_ack_rollback_recovery(
    task: dict[str, Any],
    run: dict[str, Any],
    brief: TaskBrief | None,
    *,
    ledger: Ledger,
    paths: OhBrosPaths,
    failed_attempt: int,
    next_attempt: int,
    reason: str,
) -> dict[str, Any]:
    """Staged `a1 -> a2` recovery after `release_native_ack_claim` keeps `issued_attempts(task_id, 1)`.

    Writes `native_recovery.json` first, revokes the superseded `a1` view, rebuilds and atomically
    publishes the `a2` view (`native_workspace.json` + `tasks.worktree_path`), then clears the
    recovery marker. If interrupted mid-way, `finalize_pending_native_recovery` completes it before
    replay or ACK preflight.
    """
    run_dir = paths.runs_dir / task["run_id"]
    rec_path = _recovery_record_path(run_dir, task["task_id"])
    old_work = str(task.get("worktree_path") or "")
    if is_reparse_or_symlink(rec_path):
        raise WorkspaceSnapshotError("Unsafe native_recovery.json path")
    recovery_payload = {
        "run_id": task["run_id"],
        "task_id": task["task_id"],
        "failed_attempt": failed_attempt,
        "target_attempt": next_attempt,
        "old_worktree_path": old_work,
        "reason": reason,
        "status": "pending",
    }
    write_text_atomic(rec_path, json.dumps(recovery_payload, ensure_ascii=False))
    return finalize_pending_native_recovery(task, run, brief, ledger=ledger, paths=paths)


def finalize_pending_native_recovery(
    task: dict[str, Any],
    run: dict[str, Any] | None,
    brief: TaskBrief | None,
    *,
    ledger: Ledger,
    paths: OhBrosPaths,
) -> dict[str, Any]:
    """Complete any valid interrupted `native_recovery.json` before replay or ACK preflight."""
    if run is None:
        return task
    run_dir = paths.runs_dir / task["run_id"]
    rec_path = _recovery_record_path(run_dir, task["task_id"])
    if not rec_path.exists() or is_reparse_or_symlink(rec_path):
        return task
    try:
        rec = json.loads(rec_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise WorkspaceSnapshotError(f"Corrupt native_recovery.json: {exc}") from exc
    if not isinstance(rec, dict) or rec.get("task_id") != task["task_id"] or rec.get("run_id") != task["run_id"]:
        raise WorkspaceSnapshotError("Invalid native_recovery.json binding")
    target_attempt = rec.get("target_attempt")
    expected_next = int(task["attempt"]) + 1
    if str(task.get("state")) != TaskState.PREPARED.value or target_attempt != expected_next:
        raise WorkspaceSnapshotError("Stale native_recovery.json target_attempt mismatch")

    old_work = str(rec.get("old_worktree_path") or task.get("worktree_path") or "")
    if old_work:
        cleanup_native_read_workspace({**task, "worktree_path": old_work}, run, paths)

    updated = dict(task)
    if brief is not None and brief.access == AccessMode.READ_ONLY:
        rebuilt = prepare_native_read_workspace(updated, run, brief, ledger=ledger, paths=paths)
        updated.update(rebuilt)
    rec_path.unlink(missing_ok=True)
    return updated


def _native_checks_and_frozen(brief: TaskBrief, contract: ProjectContract) -> tuple[list[AcceptanceCriterion], list[str]]:
    checks, inherited = merge_effective_checks(
        brief.acceptance_criteria, contract, scope_paths=brief.write_scope,
        include_project_checks=brief.access == AccessMode.WRITE,
        allow_frozen_path_updates=brief.allow_frozen_path_updates,
    )
    return checks, list(dict.fromkeys([*brief.frozen_paths, *inherited]))


def _cleanup_native_transcripts(
    ws: PreparedWorkspace, contract: ProjectContract, frozen_paths: list[str], copied: Iterable[str],
    *, hints: Mapping[str, Any] | None = None, extra: Iterable[str] = (),
) -> None:
    # Recorded hydration paths must survive cleanup even when their contents have changed.
    cleanup_windows_powershell_transcripts(
        ws, frozen_paths=frozen_paths, protected_paths=contract.protected_paths,
        exclude_paths=set(copied).union(_recorded_hydrated_file_hashes(hints or {}), extra),
    )


def prepare_native_write_workspace(task_row: dict, run_row: dict, brief: TaskBrief, *,
                                   ledger: Ledger, paths: OhBrosPaths) -> dict:
    run_id, tid = task_row["run_id"], task_row["task_id"]
    run_dir = paths.runs_dir / run_id
    task_dir = run_dir / "tasks" / tid
    meta = task_dir / "native_workspace.json"
    project = Path(run_row["project_root"])
    attempt = int(task_row["attempt"]) + 1
    # An interrupted allocation must not look like a legacy main-workspace task.
    ledger.set_task_paths(tid, prompt_path=str(meta), worktree_path="")
    _, top, head = detect_git_repo(project)
    root = resolve_worktree_root(top or project, paths=paths).resolve()
    if root.is_relative_to((top or project).resolve()):
        raise ValueError("Native workspace root must be outside the project.")
    work = root / f"{run_id[:8]}-{tid}-a{attempt}-{uuid4().hex[:8]}"
    base = run_row.get("base_commit") or head
    if base:
        base = _integrated_upstream_tip(ledger, run_row, brief, top or project) or base
        root.mkdir(parents=True, exist_ok=True)
        _git(top or project, "worktree", "add", "--detach", str(work), base)
    ws = PreparedWorkspace("git_worktree" if base else "dir_snapshot", work, top or project, base, disposable=False)
    hydrated_baseline_dir: Path | None = None
    sibling_baseline_dir: Path | None = None
    try:
        contract = load_project_contract(project)
        int_snap: Path | None = None
        int_snap_digest: str | None = None
        snapshot_excludes = list(contract.snapshot_exclude)
        if not base:
            if run_dir.resolve().is_relative_to(project.resolve()):
                raise ValueError("Native snapshot storage must be outside the project.")
            baseline_snap = _ensure_run_baseline_snapshot(
                run_dir,
                project,
                paths=paths,
                extra_excludes=contract.snapshot_exclude,
                max_bytes=contract.max_snapshot_bytes,
                max_files=contract.max_snapshot_files,
            )
            int_snap = _resolve_non_git_integration_snapshot(run_row, run_dir, paths=paths)
            snapshot_source = baseline_snap
            if int_snap is not None:
                snapshot_source = int_snap
                snapshot_excludes = _integration_snapshot_excludes(contract)
            preflight_snapshot_budget(
                snapshot_source,
                work.parent,
                extra_excludes=snapshot_excludes,
                max_bytes=contract.max_snapshot_bytes,
                max_files=contract.max_snapshot_files,
                copies=1,
            )
            if int_snap is not None:
                int_snap_digest = _non_git_snapshot_digest(
                    int_snap,
                    snapshot_excludes,
                    max_files=contract.max_snapshot_files,
                    max_bytes=contract.max_snapshot_bytes,
                )
            copy_tree_without_links(
                snapshot_source,
                work,
                extra_excludes=snapshot_excludes,
                max_bytes=contract.max_snapshot_bytes,
                max_files=contract.max_snapshot_files,
            )
        pre_git_extra = _git_untracked_and_ignored_files(work) if base else set()
        hydration = hydrate_workspace(project_root=project, work_dir=work, read_only=False,
                                      attempt_dir=task_dir / f"a{attempt}", contract=contract)
        if not hydration.ok:
            raise ValueError(f"Native workspace hydration failed: {hydration.error}")
        checks, patterns = _native_checks_and_frozen(brief, contract)
        if not base:
            ws.baseline_dir = snapshot_source
        _cleanup_native_transcripts(ws, contract, patterns, hydration.copied_env_files,
                                    extra=pre_git_extra if base else snapshot_excludes)
        ws.baseline_dir = None
        hydrated_file_hashes = (
            _hash_git_hydrated_files(
                work,
                _git_untracked_and_ignored_files(work) - pre_git_extra,
                copied_env_files=hydration.copied_env_files,
            )
            if base
            else {}
        )
        if not base and (int_snap is not None or hydration.steps_run or hydration.copied_env_files):
            # Preserve the starting tree (integration snapshot and/or hydrated files) under `baselines/`
            # AND sibling `{work.name}.baseline` so integrator + verifier always share the exact baseline.
            baselines_root = task_dir / "baselines"
            target_baseline = baselines_root / work.name
            hydrated_baseline_dir = target_baseline
            _copy_work_to_baseline_snapshot(
                work,
                target_baseline,
                contract=contract,
                excludes=snapshot_excludes,
            )
            sibling_baseline = work.parent / f"{work.name}.baseline"
            if is_reparse_or_symlink(sibling_baseline):
                raise WorkspaceSnapshotError(
                    f"Refusing symlink/reparse sibling baseline '{sibling_baseline}'."
                )
            sibling_baseline_dir = sibling_baseline
            _copy_work_to_baseline_snapshot(
                target_baseline,
                sibling_baseline,
                contract=contract,
                excludes=snapshot_excludes,
            )
        ws.allowed_reparse_targets.update(hydration.allowed_reparse_targets)
        with _file_mutex(paths.data_dir / "workspace_locks" / f"freeze-{run_id}.sqlite"):
            freeze_dir = freeze_test_paths(
                source_root=work, run_dir=run_dir, frozen_paths=patterns, base_commit=ws.base_commit,
                allow_frozen_path_updates=brief.allow_frozen_path_updates,
            )
        if contract.verification.baseline_required:
            ensure_baseline(ledger=ledger, project_root=project, base_commit=base, baseline_cwd=work,
                            checks=checks, contract=contract, extra_env=hydration.extra_env,
                            frozen_digest=compute_frozen_dir_digest(freeze_dir))
        hints: dict[str, object] = dict(
            mode=ws.mode,
            base_commit=base,
            copied_env_files=hydration.copied_env_files,
            allowed_reparse=sorted(hydration.allowed_reparse),
            allowed_reparse_targets=ws.allowed_reparse_targets,
        )
        if base and brief.handoff_mode == "carry_diff" and brief.carry_patch_path:
            cpath = Path(brief.carry_patch_path)
            boundary = paths.runs_dir if cpath.is_relative_to(paths.runs_dir) else None
            ok, reason, raw, binding = consume_carry_patch_bytes(
                cpath, task_id=tid, attempt=attempt, require_meta=True, boundary=boundary,
            )
            if not ok or raw is None or binding is None:
                raise RuntimeError(f"carry_diff patch rejected ({reason}): {cpath}")
            _git(work, "apply", "--3way", "--whitespace=nowarn", "-", stdin=raw)
            mark_carry_patch_applied(
                cpath, task_id=tid, attempt=attempt, worktree_path=str(work),
                patch_sha256=binding["patch_sha256"], boundary=boundary,
            )
            hints["carried_author_families"] = binding["author_families"]
        if base:
            hints["hydrated_file_hashes"] = hydrated_file_hashes
        if int_snap_digest is not None:
            hints["integration_snapshot_digest"] = int_snap_digest
        write_text_atomic(meta, json.dumps(hints))
        ledger.set_task_base_commit_used(tid, base)
        ledger.set_task_paths(tid, worktree_path=str(work), prompt_path=str(meta))
    except Exception:
        cleanup_workspace(ws)
        for leftover in (hydrated_baseline_dir, sibling_baseline_dir):
            if leftover is not None and leftover.exists():
                shutil.rmtree(leftover, ignore_errors=True)
        raise
    return dict(task_row, worktree_path=str(work), prompt_path=str(meta), base_commit_used=base)


def _check_git_clean_head_and_index(work: Path, *, expected_head: str | None = None) -> str | None:
    """Verify HEAD (if given), staged index, and tracked worktree state are clean."""
    if expected_head is not None:
        cur_head = _git(work, "rev-parse", "HEAD").decode("utf-8", "replace").strip()
        if cur_head != expected_head:
            return (
                f"Native Git worktree '{work}' HEAD moved concurrently "
                f"({expected_head[:12]} -> {(cur_head or 'unknown')[:12]}); refusing to overwrite."
            )
    staged_raw = _git(
        work,
        "-c",
        "core.quotePath=false",
        "diff",
        "--cached",
        "--name-only",
        "--no-renames",
        "-z",
        "HEAD",
    )
    tracked_status_raw = _git(
        work,
        "-c",
        "core.quotePath=false",
        "status",
        "--porcelain=v1",
        "--untracked-files=no",
        "--no-renames",
        "-z",
    )
    staged_entries = [entry for entry in staged_raw.split(b"\x00") if entry]
    tracked_entries = [entry for entry in tracked_status_raw.split(b"\x00") if entry]
    if staged_entries or tracked_entries:
        return f"Native Git worktree '{work}' has staged or tracked local edits; refusing to overwrite."
    return None


def _persist_git_recovery_backup(
    *,
    backup_root: Path,
    run_dir: Path,
    run_id: str,
    task_id: str,
    work: Path,
    expected_head: str,
    rollback_errors: list[str],
    all_records: dict[str, _BackupRecord],
    failed_records: dict[str, _BackupRecord],
    restored_rels: set[str],
) -> tuple[str, bool]:
    """Persist backup files + `backup_manifest.json` to a durable directory; return `(dir_str, cleanup_temp)`."""
    manifest_payload: dict[str, object] = {
        "run_id": run_id,
        "task_id": task_id,
        "worktree_path": str(work),
        "expected_head": expected_head,
        "rollback_errors": list(rollback_errors),
        "failed_files": {
            rel: {
                "backup_file": rec.backup_file.name,
                "sha256": rec.sha256,
                "mode": rec.mode,
            }
            for rel, rec in sorted(failed_records.items())
        },
        "files": {
            rel: {
                "backup_file": rec.backup_file.name,
                "sha256": rec.sha256,
                "mode": rec.mode,
                "restored": rel in restored_rels,
            }
            for rel, rec in sorted(all_records.items())
        },
    }
    manifest_text = json.dumps(manifest_payload, indent=2, sort_keys=True)
    recovery_parent = run_dir / "recovery_backups"
    recovery_dir = recovery_parent / f"{task_id}-{uuid4().hex[:8]}"
    try:
        if is_reparse_or_symlink(run_dir) or is_reparse_or_symlink(recovery_parent):
            raise OSError(errno.ELOOP, "refusing symlink/reparse recovery backup directory", str(recovery_parent))
        recovery_parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(backup_root, recovery_dir)
        write_text_atomic(recovery_dir / "backup_manifest.json", manifest_text)
        return str(recovery_dir), True
    except OSError:
        try:
            write_text_atomic(backup_root / "backup_manifest.json", manifest_text)
        except OSError:
            pass
        return str(backup_root), False


def _refresh_git_native_worktree_from_integration(
    *,
    run_id: str,
    task_id: str,
    task_row: dict,
    run_row: dict,
    brief: TaskBrief,
    work: Path,
    project: Path,
    run_dir: Path,
    task_dir: Path,
    meta: Path,
    hints: dict,
    ledger: Ledger,
    paths: OhBrosPaths,
) -> tuple[str, str]:
    is_git, toplevel, _ = detect_git_repo(project)
    if not is_git or toplevel is None:
        return ("error", f"Project '{project}' is not a Git repository.")
    try:
        _checked_worktree(work, project)
    except (OSError, ValueError, RuntimeError, SubprocessError) as exc:
        return ("error", f"Invalid Git native worktree '{work}': {exc}")

    target_tip = ""
    raw_branch = str(run_row.get("integration_branch") or "").strip()
    if raw_branch:
        try:
            target_tip = _git(
                toplevel, "rev-parse", "--verify", "--quiet", f"refs/heads/{raw_branch}^{{commit}}"
            ).decode("utf-8", "replace").strip()
        except (OSError, ValueError, RuntimeError, SubprocessError) as exc:
            return ("error", f"Unable to resolve integration branch '{raw_branch}': {exc}")
        if not target_tip:
            return ("error", f"Integration branch '{raw_branch}' resolved to an empty commit.")
    elif brief.depends_on:
        getter = getattr(ledger, "get_latest_integrated_commit", None)
        dep_ids = _expand_dependency_ancestors(ledger, run_id, brief.depends_on)
        upstream = getter(run_id, dep_ids) if callable(getter) else None
        if upstream:
            try:
                target_tip = _git(
                    toplevel, "rev-parse", "--verify", "--quiet", f"{upstream}^{{commit}}"
                ).decode("utf-8", "replace").strip()
            except (OSError, ValueError, RuntimeError, SubprocessError) as exc:
                return ("error", f"Unable to resolve upstream integrated commit '{upstream}': {exc}")

    if not target_tip:
        return ("already_synced", "No Git integration branch or upstream integrated commit yet.")

    try:
        work_head = _git(work, "rev-parse", "HEAD").decode("utf-8", "replace").strip()
    except (OSError, ValueError, RuntimeError, SubprocessError) as exc:
        return ("error", f"Unable to read HEAD of native Git worktree '{work}': {exc}")

    current_base = str(task_row.get("base_commit_used") or "").strip()
    if current_base and work_head != current_base and work_head != target_tip:
        return (
            "dirty_conflict",
            f"Native Git worktree HEAD '{work_head[:12]}' diverged from base '{current_base[:12]}'.",
        )

    if current_base == target_tip and work_head == target_tip:
        return ("already_synced", f"Native Git worktree already synced at {target_tip[:12]}.")

    contract = load_project_contract(project)
    ws = PreparedWorkspace("git_worktree", work, toplevel, current_base or work_head)
    raw_targets = hints.get("allowed_reparse_targets", {})
    if isinstance(raw_targets, dict):
        ws.allowed_reparse_targets.update(raw_targets)
    copied = set(hints.get("copied_env_files", [])).intersection(
        p.strip().replace("\\", "/").lstrip("/") for p in contract.env_files_copy_allowlist
    )
    checks, patterns = _native_checks_and_frozen(brief, contract)
    _cleanup_native_transcripts(ws, contract, patterns, copied, hints=hints)
    try:
        dirty_reason = _check_git_clean_head_and_index(work, expected_head=work_head)
    except (OSError, ValueError, RuntimeError, SubprocessError) as exc:
        return ("error", f"Unable to inspect Git index/tracked status of '{work}': {exc}")
    if dirty_reason is not None:
        return ("dirty_conflict", dirty_reason)

    changes = observe_workspace_changes(ws, read_only=False, write_scope=brief.write_scope)
    untouched_norms, missing_or_changed_hydrated, _ = _inspect_hydrated_baseline(
        work,
        hints,
        visible_paths=set(changes.diff_files) | set(changes.untracked_files),
    )
    untouched_hydrated = {
        p
        for p in changes.untracked_files
        if _norm_git_rel(p) in untouched_norms
    }
    ignored = copied.intersection(changes.untracked_files) | untouched_hydrated
    dirty_diffs = [p for p in changes.diff_files if p not in ignored]
    dirty_untracked = [p for p in changes.untracked_files if p not in ignored]
    if (
        dirty_diffs
        or dirty_untracked
        or missing_or_changed_hydrated
        or changes.reparse_violations
        or changes.head_moved
    ):
        return (
            "dirty_conflict",
            f"Native Git worktree '{work}' has local edits; refusing to overwrite.",
        )

    old_meta_text = meta.read_text("utf-8")
    cur_attempt = int(task_row.get("attempt") or 0)
    eff_attempt = max(1, cur_attempt if task_row.get("state") == TaskState.RUNNING.value else cur_attempt + 1)
    keep_untracked = {
        _norm_git_rel(p)
        for p in changes.untracked_files
        if _norm_git_rel(p) not in untouched_norms
    }
    pre_refresh_existing_dirs = _collect_existing_rel_dirs(work) | _ancestor_rel_dirs(untouched_norms)
    removed_hydrated: list[tuple[str, _BackupRecord]] = []
    pre_refresh_backups: dict[str, _BackupRecord] = {}
    checkout_started = False
    checked_out = False
    meta_written = False
    pre_refresh_extra_files: set[str] | None = None
    post_refresh_extra_files: set[str] | None = None
    backup_root = Path(tempfile.mkdtemp(prefix="oh-bros-refresh-bak-"))
    cleanup_backup = True
    remaining_backup_bytes = _MAX_REFRESH_BACKUP_BYTES
    backup_idx = 0
    try:
        for norm in sorted(untouched_norms):
            full = _resolve_raw_inside(work, norm)
            if full is None or not _lexists_exact(full, work):
                continue
            backup_file = backup_root / f"hyd-{backup_idx}.bak"
            backup_idx += 1
            backed = _backup_raw_regular_file_inside(
                work,
                norm,
                backup_file,
                max_remaining_bytes=remaining_backup_bytes,
            )
            if backed is None:
                continue
            sha, nbytes, orig_mode = backed
            remaining_backup_bytes -= nbytes
            _remove_raw_entry_inside(work, norm)
            removed_hydrated.append((norm, _BackupRecord(sha256=sha, backup_file=backup_file, mode=orig_mode)))
            _prune_raw_empty_parents_inside(work, norm)
        pre_refresh_extra_files = _git_untracked_and_ignored_files(work)
        pre_refresh_existing_dirs |= _ancestor_rel_dirs(pre_refresh_extra_files)
        for rel in sorted(pre_refresh_extra_files):
            if _is_managed_env_rel(rel):
                continue
            extra_target = _resolve_raw_inside(work, rel)
            if extra_target is not None and _lexists_exact(extra_target, work):
                verb_extra = _win32_verbatim_path(extra_target)
                try:
                    if not is_reparse_or_symlink(verb_extra) and stat.S_ISDIR(os.lstat(verb_extra).st_mode):
                        pre_refresh_existing_dirs.add(rel)
                except OSError:
                    pass
            backup_file = backup_root / f"pre-{backup_idx}.bak"
            backup_idx += 1
            backed = _backup_raw_regular_file_inside(
                work,
                rel,
                backup_file,
                max_remaining_bytes=remaining_backup_bytes,
            )
            if backed is None:
                continue
            sha, nbytes, orig_mode = backed
            remaining_backup_bytes -= nbytes
            pre_refresh_backups[rel] = _BackupRecord(sha256=sha, backup_file=backup_file, mode=orig_mode)
        # Re-verify HEAD, staged index, and tracked state immediately before destructive checkout/reset.
        recheck_dirty = _check_git_clean_head_and_index(work, expected_head=work_head)
        if recheck_dirty is not None:
            raise _RefreshDirtyConflict(recheck_dirty)
        checkout_started = True
        _git(work, "checkout", "--detach", "--no-overwrite-ignore", target_tip)
        checked_out = True
        _git(work, "reset", "--hard", target_tip)
        pre_extra_post_co = _git_untracked_and_ignored_files(work)
        hydration = hydrate_workspace(
            project_root=project,
            work_dir=work,
            read_only=False,
            attempt_dir=task_dir / f"a{eff_attempt}",
            contract=contract,
        )
        if not hydration.ok:
            raise ValueError(f"Native workspace hydration failed during refresh: {hydration.error}")
        ws.base_commit = target_tip
        _cleanup_native_transcripts(ws, contract, patterns, hydration.copied_env_files, extra=pre_extra_post_co)
        post_refresh_extra_files = _git_untracked_and_ignored_files(work)
        new_hydrated_hashes = _hash_git_hydrated_files(
            work,
            post_refresh_extra_files - pre_extra_post_co,
            copied_env_files=hydration.copied_env_files,
        )
        with _file_mutex(paths.data_dir / "workspace_locks" / f"freeze-{run_id}.sqlite"):
            freeze_dir = freeze_test_paths(
                source_root=work, run_dir=run_dir, frozen_paths=patterns, base_commit=target_tip,
                allow_frozen_path_updates=brief.allow_frozen_path_updates,
            )
        if contract.verification.baseline_required and checks:
            frozen_digest = compute_frozen_dir_digest(freeze_dir)
            _invalidate_baseline_cache(
                ledger,
                project_root=project,
                base_keys={current_base, target_tip},
                checks=checks,
                contract=contract,
                extra_env=hydration.extra_env,
                frozen_digest=frozen_digest,
            )
            ensure_baseline(
                ledger=ledger,
                project_root=project,
                base_commit=target_tip,
                baseline_cwd=work,
                checks=checks,
                contract=contract,
                extra_env=hydration.extra_env,
                frozen_digest=frozen_digest,
            )
        new_hints: dict[str, object] = dict(
            mode="git_worktree",
            base_commit=target_tip,
            copied_env_files=hydration.copied_env_files,
            allowed_reparse=sorted(hydration.allowed_reparse),
            allowed_reparse_targets=dict(hydration.allowed_reparse_targets),
            hydrated_file_hashes=new_hydrated_hashes,
        )
        write_text_atomic(meta, json.dumps(new_hints))
        meta_written = True
        ledger.set_task_base_commit_used(task_id, target_tip)
    except BaseException as exc:
        cleanup_backup = False
        is_dirty_conflict = isinstance(exc, _RefreshDirtyConflict)
        rollback_errors: list[str] = []
        if checked_out and pre_refresh_extra_files is not None:
            try:
                cur_extra_files = _git_untracked_and_ignored_files(work)
            except (OSError, ValueError, RuntimeError, SubprocessError) as status_exc:
                cur_extra_files = set(post_refresh_extra_files or ())
                rollback_errors.append(f"unable to enumerate H2 extra files for cleanup: {status_exc}")
            newly_created = (
                (cur_extra_files | set(post_refresh_extra_files or ()))
                - pre_refresh_extra_files
                - keep_untracked
            )
            keep_dirs = pre_refresh_existing_dirs | pre_refresh_extra_files
            protected_dirs_cmp = {d.casefold() if IS_WINDOWS else d for d in pre_refresh_existing_dirs}
            protected_entries_cmp = protected_dirs_cmp | {
                (p.casefold() if IS_WINDOWS else p) for p in (pre_refresh_extra_files | keep_untracked)
            }
            for rel in sorted(newly_created, key=lambda item: (-item.count("/"), item)):
                if _is_managed_env_rel(rel):
                    continue
                target = _resolve_raw_inside(work, rel)
                if target is None:
                    rollback_errors.append(f"refused unsafe or unresolvable H2 cleanup path '{rel}'")
                    continue
                if not _lexists_exact(target, work):
                    continue
                verb_target = _win32_verbatim_path(target)
                try:
                    is_real_dir = (
                        not is_reparse_or_symlink(verb_target)
                        and stat.S_ISDIR(os.lstat(verb_target).st_mode)
                    )
                except OSError:
                    is_real_dir = False
                if is_real_dir:
                    rel_cmp = rel.casefold() if IS_WINDOWS else rel
                    prefix_cmp = rel_cmp + "/"
                    if (
                        rel_cmp in protected_dirs_cmp
                        or any(p.startswith(prefix_cmp) for p in protected_entries_cmp)
                        or _dir_contains_managed_env_dir(target)
                    ):
                        continue
                try:
                    _remove_raw_entry_inside(work, rel)
                    _prune_raw_empty_parents_inside(work, rel, keep_rel_dirs=keep_dirs)
                except OSError as rm_exc:
                    rollback_errors.append(f"failed to remove H2 artifact '{rel}': {rm_exc}")

        rollback_head_ok = True
        if checkout_started and not checked_out and work_head:
            try:
                cur_head = _git(work, "rev-parse", "HEAD").decode("utf-8", "replace").strip()
            except (OSError, ValueError, RuntimeError, SubprocessError) as head_exc:
                cur_head = ""
                rollback_head_ok = False
                rollback_errors.append(f"unable to verify HEAD after checkout failure: {head_exc}")
            else:
                if not cur_head:
                    rollback_head_ok = False
                    rollback_errors.append("unable to verify HEAD after checkout failure: empty HEAD")
                elif cur_head != work_head:
                    if cur_head == target_tip:
                        checked_out = True
                    else:
                        rollback_head_ok = False
                        rollback_errors.append(
                            f"concurrent HEAD change to unexpected commit {cur_head[:12]} "
                            f"(expected {work_head[:12]} or {target_tip[:12]})"
                        )
        if checked_out and work_head:
            rollback_head_ok = False
            try:
                _git(work, "reset", "--hard", "HEAD")
            except (OSError, ValueError, RuntimeError, SubprocessError) as reset_exc:
                rollback_errors.append(f"git reset --hard HEAD failed: {reset_exc}")
            try:
                _git(work, "checkout", "--force", "--detach", work_head)
                _git(work, "reset", "--hard", work_head)
            except (OSError, ValueError, RuntimeError, SubprocessError) as co_exc:
                rollback_errors.append(f"git checkout --force --detach {work_head[:12]} failed: {co_exc}")
            try:
                actual_head = _git(work, "rev-parse", "HEAD").decode("utf-8", "replace").strip()
            except (OSError, ValueError, RuntimeError, SubprocessError) as head_exc:
                actual_head = ""
                rollback_errors.append(f"unable to verify HEAD after rollback: {head_exc}")
            if actual_head == work_head:
                rollback_head_ok = True
            else:
                rollback_errors.append(
                    f"HEAD mismatch after rollback: expected {work_head[:12]}, got {(actual_head or 'unknown')[:12]}"
                )

        all_backup_records: dict[str, _BackupRecord] = dict(pre_refresh_backups) if checked_out else {}
        for orig_rel, rec in removed_hydrated:
            all_backup_records[orig_rel] = rec
        failed_restore_records: dict[str, _BackupRecord] = {}
        restored_rels: set[str] = set()

        if rollback_head_ok:
            for orig_rel, rec in removed_hydrated:
                try:
                    dst = _resolve_raw_inside(work, orig_rel)
                    if dst is None:
                        rollback_errors.append(f"refused unsafe H1 hydrated restore path '{orig_rel}'")
                        failed_restore_records[orig_rel] = rec
                        continue
                    _restore_raw_file_inside(work, orig_rel, rec.backup_file, mode=rec.mode)
                    restored_rels.add(orig_rel)
                except OSError as restore_exc:
                    failed_restore_records[orig_rel] = rec
                    rollback_errors.append(f"failed to restore H1 hydrated file '{orig_rel}': {restore_exc}")
            if checked_out:
                for orig_rel, rec in sorted(pre_refresh_backups.items()):
                    try:
                        if _matches_raw_regular_file_hash(work, orig_rel, rec.sha256, expected_mode=rec.mode):
                            restored_rels.add(orig_rel)
                            continue
                        dst = _resolve_raw_inside(work, orig_rel)
                        if dst is None:
                            rollback_errors.append(f"refused unsafe H1 pre-existing restore path '{orig_rel}'")
                            failed_restore_records[orig_rel] = rec
                            continue
                        _restore_raw_file_inside(work, orig_rel, rec.backup_file, mode=rec.mode)
                        restored_rels.add(orig_rel)
                    except OSError as restore_exc:
                        failed_restore_records[orig_rel] = rec
                        rollback_errors.append(
                            f"failed to restore H1 pre-existing file '{orig_rel}': {restore_exc}"
                        )
            if not rollback_errors and meta_written:
                try:
                    write_text_atomic(meta, old_meta_text)
                except OSError as meta_exc:
                    rollback_errors.append(f"failed to restore H1 metadata: {meta_exc}")
        else:
            failed_restore_records.update(all_backup_records)

        if rollback_errors:
            recovery_dir_str, persisted_cleanup = _persist_git_recovery_backup(
                backup_root=backup_root,
                run_dir=run_dir,
                run_id=run_id,
                task_id=task_id,
                work=work,
                expected_head=work_head,
                rollback_errors=rollback_errors,
                all_records=all_backup_records,
                failed_records=failed_restore_records,
                restored_rels=restored_rels,
            )
            if isinstance(exc, Exception):
                cleanup_backup = persisted_cleanup
                detail = (
                    f"{exc}; rollback failed: {'; '.join(rollback_errors)}; "
                    f"recovery_backup_dir={recovery_dir_str}"
                )
                return ("error", detail)
            raise
        cleanup_backup = True
        if not isinstance(exc, Exception):
            raise
        if is_dirty_conflict:
            return ("dirty_conflict", str(exc))
        return ("error", str(exc))
    finally:
        if cleanup_backup:
            shutil.rmtree(backup_root, ignore_errors=True)
    return ("refreshed", f"Refreshed native Git worktree to integration tip {target_tip[:12]}.")


def refresh_native_worktree_from_integration(
    run_id: str,
    task_id: str,
    ledger: Ledger,
    paths: OhBrosPaths,
) -> tuple[str, str]:
    """Refresh an untouched native write worktree (Git or non-Git) from the run's integration state.

    Returns `(status, detail)` where `status` is one of:
    - `"refreshed"`: clean worktree was updated to the latest integration snapshot / branch tip;
    - `"already_synced"`: no upstream integration yet or worktree already matches integration;
    - `"dirty_conflict"`: worktree has local edits differing from its starting baseline (refused);
    - `"error"`: invalid metadata, missing/symlinked integration snapshot, Git error, or hydration failure.
    """
    task_row = ledger.get_task(task_id)
    run_row = ledger.get_run(run_id)
    if task_row is None or run_row is None or task_row.get("run_id") != run_id:
        return ("error", f"Task '{task_id}' not found in run '{run_id}'.")
    if str(task_row.get("agent_id") or "") != "native:self":
        return ("already_synced", "Task is not a native:self writer.")
    if task_row.get("state") not in (TaskState.PREPARED.value, TaskState.RUNNING.value):
        return ("already_synced", f"Task state '{task_row.get('state')}' is not eligible for refresh.")
    try:
        brief = TaskBrief.model_validate_json(task_row["brief_json"])
    except (ValueError, TypeError) as exc:
        return ("error", f"Invalid task brief JSON: {exc}")
    if brief.access != AccessMode.WRITE:
        return ("already_synced", "Read-only native task does not use a write worktree.")

    run_dir = paths.runs_dir / run_id
    if is_reparse_or_symlink(run_dir):
        return ("error", f"Refusing symlink/reparse run_dir '{run_dir}' for integration_worktree refresh.")
    lock_file = run_dir / "locks" / f"refresh-{task_id}.lock"
    if is_reparse_or_symlink(lock_file.parent) or is_reparse_or_symlink(lock_file):
        return ("error", f"Refusing symlink/reparse refresh lock '{lock_file}'.")

    try:
        lock_cm = _file_mutex(lock_file)
        with lock_cm:
            return _refresh_native_worktree_from_integration_locked(
                run_id=run_id,
                task_id=task_id,
                fallback_task_row=task_row,
                fallback_run_row=run_row,
                run_dir=run_dir,
                ledger=ledger,
                paths=paths,
            )
    except (sqlite3.Error, OSError) as exc:
        return ("error", f"Unable to acquire refresh lock '{lock_file}': {exc}")


def _refresh_native_worktree_from_integration_locked(
    *,
    run_id: str,
    task_id: str,
    fallback_task_row: dict,
    fallback_run_row: dict,
    run_dir: Path,
    ledger: Ledger,
    paths: OhBrosPaths,
) -> tuple[str, str]:
    task_row = ledger.get_task(task_id) or fallback_task_row
    run_row = ledger.get_run(run_id) or fallback_run_row
    if task_row.get("run_id") != run_id:
        return ("error", f"Task '{task_id}' not found in run '{run_id}'.")
    if str(task_row.get("agent_id") or "") != "native:self":
        return ("already_synced", "Task is not a native:self writer.")
    if task_row.get("state") not in (TaskState.PREPARED.value, TaskState.RUNNING.value):
        return ("already_synced", f"Task state '{task_row.get('state')}' is not eligible for refresh.")
    try:
        brief = TaskBrief.model_validate_json(task_row["brief_json"])
    except (ValueError, TypeError) as exc:
        return ("error", f"Invalid task brief JSON: {exc}")
    if brief.access != AccessMode.WRITE:
        return ("already_synced", "Read-only native task does not use a write worktree.")

    task_dir = run_dir / "tasks" / task_id
    meta = task_dir / "native_workspace.json"
    work_str = str(task_row.get("worktree_path") or "").strip()
    prompt_str = str(task_row.get("prompt_path") or "").strip()
    if not work_str or not prompt_str or Path(prompt_str) != meta or not meta.is_file():
        return ("error", "Missing native workspace metadata or worktree path.")

    project = Path(run_row["project_root"])
    work = Path(work_str)
    if (
        is_reparse_or_symlink(work)
        or not work.is_dir()
        or work.resolve() != work
        or work.is_relative_to(project.resolve())
    ):
        return ("error", f"Invalid native worktree path '{work}'.")

    try:
        old_meta_text = meta.read_text("utf-8")
        hints = json.loads(old_meta_text)
    except (OSError, ValueError) as exc:
        return ("error", f"Unable to read native workspace metadata: {exc}")
    if not isinstance(hints, dict):
        return ("error", "Invalid native workspace metadata JSON.")

    is_git_task = bool(
        run_row.get("base_commit")
        or task_row.get("base_commit_used")
        or hints.get("mode") == "git_worktree"
    )
    if is_git_task:
        return _refresh_git_native_worktree_from_integration(
            run_id=run_id,
            task_id=task_id,
            task_row=task_row,
            run_row=run_row,
            brief=brief,
            work=work,
            project=project,
            run_dir=run_dir,
            task_dir=task_dir,
            meta=meta,
            hints=hints,
            ledger=ledger,
            paths=paths,
        )

    # Non-Git: validate integration snapshot first (fails closed if missing/reparse/outside/symlinked run_dir).
    try:
        int_snap = _resolve_non_git_integration_snapshot(run_row, run_dir, paths=paths)
    except (WorkspaceSnapshotError, OSError, ValueError) as exc:
        return ("error", str(exc))
    if int_snap is None:
        return ("already_synced", "No non-Git integration snapshot yet.")

    contract = load_project_contract(project)
    snapshot_excludes = _integration_snapshot_excludes(contract)
    baselines_root = task_dir / "baselines"
    target_baseline = baselines_root / work.name
    sibling_baseline = work.parent / f"{work.name}.baseline"
    if is_reparse_or_symlink(target_baseline):
        return ("error", f"Refusing symlink/reparse task baseline '{target_baseline}'.")
    if is_reparse_or_symlink(sibling_baseline):
        return ("error", f"Refusing symlink/reparse sibling baseline '{sibling_baseline}'.")
    current_baseline = _resolve_non_git_task_baseline(task_dir, run_dir, work)
    if is_reparse_or_symlink(current_baseline) or not current_baseline.is_dir():
        return ("error", f"Missing or invalid baseline directory '{current_baseline}'.")

    # Skip redundant refresh when the worktree baseline already matches integration/snapshot
    # (so legitimate local edits on an already-synced worktree are never rejected as `dirty_conflict`).
    # Compare against the pre-hydration `integration_snapshot_digest` when recorded so custom hydration
    # outputs in `target_baseline` never trigger a false `dirty_conflict`.
    cur_filtered: dict[str, str] | None = None
    try:
        preflight_snapshot_budget(
            int_snap,
            work.parent,
            extra_excludes=snapshot_excludes,
            max_bytes=contract.max_snapshot_bytes,
            max_files=contract.max_snapshot_files,
            min_free_bytes=0,
            copies=1,
        )
        int_filtered = snapshot_evidence._bounded_filtered_snapshot_hashes(
            int_snap,
            exclude_patterns=snapshot_excludes,
            max_files=contract.max_snapshot_files,
            max_bytes=contract.max_snapshot_bytes,
        )
        current_int_digest = hashlib.sha256(
            json.dumps(sorted(int_filtered.items()), separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        if "integration_snapshot_digest" in hints:
            recorded_int_digest = hints.get("integration_snapshot_digest")
            if (
                isinstance(recorded_int_digest, str)
                and recorded_int_digest == current_int_digest
                and target_baseline.is_dir()
                and not is_reparse_or_symlink(target_baseline)
            ):
                return ("already_synced", "Native non-Git worktree already matches integration/snapshot.")
        else:
            preflight_snapshot_budget(
                current_baseline,
                work.parent,
                extra_excludes=snapshot_excludes,
                max_bytes=contract.max_snapshot_bytes,
                max_files=contract.max_snapshot_files,
                min_free_bytes=0,
                copies=1,
            )
            cur_filtered = snapshot_evidence._bounded_filtered_snapshot_hashes(
                current_baseline,
                exclude_patterns=snapshot_excludes,
                max_files=contract.max_snapshot_files,
                max_bytes=contract.max_snapshot_bytes,
            )
            if cur_filtered == int_filtered and (
                (target_baseline.is_dir() and not is_reparse_or_symlink(target_baseline))
                or current_baseline == run_dir / "baseline_snapshot"
            ):
                return ("already_synced", "Native non-Git worktree already matches integration/snapshot.")

        # Reuse bounded filtered hashes for `current_baseline` (computing boundedly if not yet done)
        # and observe `work` under the exact same exclude rules + file/byte budgets.
        if cur_filtered is None:
            preflight_snapshot_budget(
                current_baseline,
                work.parent,
                extra_excludes=snapshot_excludes,
                max_bytes=contract.max_snapshot_bytes,
                max_files=contract.max_snapshot_files,
                min_free_bytes=0,
                copies=1,
            )
            cur_filtered = snapshot_evidence._bounded_filtered_snapshot_hashes(
                current_baseline,
                exclude_patterns=snapshot_excludes,
                max_files=contract.max_snapshot_files,
                max_bytes=contract.max_snapshot_bytes,
            )
        ws = PreparedWorkspace(
            "dir_snapshot",
            work,
            project,
            None,
            baseline_dir=current_baseline,
            baseline_hashes=cur_filtered,
        )
        raw_targets = hints.get("allowed_reparse_targets", {})
        if isinstance(raw_targets, dict):
            ws.allowed_reparse_targets.update(raw_targets)
        copied = set(hints.get("copied_env_files", [])).intersection(
            p.strip().replace("\\", "/").lstrip("/") for p in contract.env_files_copy_allowlist
        )
        checks, patterns = _native_checks_and_frozen(brief, contract)
        _cleanup_native_transcripts(ws, contract, patterns, copied, hints=hints, extra=snapshot_excludes)
        changes = snapshot_evidence._observe_bounded_non_git_workspace(
            ws,
            read_only=False,
            write_scope=brief.write_scope,
            exclude_patterns=snapshot_excludes,
            max_files=contract.max_snapshot_files,
            max_bytes=contract.max_snapshot_bytes,
            preflight_dest_parent=work.parent,
        )
    except (WorkspaceSnapshotError, OSError, ValueError) as exc:
        return ("error", str(exc))

    # Refuse to overwrite if the worker has already made any edits relative to its current baseline.
    touched_names = set(changes.diff_files) | set(changes.untracked_files)
    ignored = copied | {p for p in touched_names if _SNAPSHOT_ENV_DIRS.intersection(Path(p).parts[:-1])}
    dirty_diffs = [p for p in changes.diff_files if p not in ignored]
    dirty_untracked = [p for p in changes.untracked_files if p not in ignored]
    if dirty_diffs or dirty_untracked or changes.reparse_violations:
        return (
            "dirty_conflict",
            f"Native non-Git worktree '{work}' has local edits; refusing to overwrite.",
        )

    old_base_key = (
        baseline_identity(current_baseline, None)[0]
        if (contract.verification.baseline_required and checks)
        else ""
    )

    baselines_root.mkdir(parents=True, exist_ok=True)
    token = uuid4().hex[:8]
    staged_work = work.parent / f".{work.name}.refresh-{token}"
    staged_baseline = baselines_root / f".{work.name}.refresh-{token}"
    staged_sibling = work.parent / f".{work.name}.baseline-refresh-{token}"
    backup_work = work.parent / f".{work.name}.old-{token}"
    backup_baseline = baselines_root / f".{work.name}.old-{token}"
    backup_sibling = work.parent / f".{work.name}.baseline-old-{token}"

    work_moved = False
    work_swapped = False
    baseline_moved = False
    baseline_swapped = False
    sibling_moved = False
    sibling_swapped = False
    meta_written = False
    try:
        preflight_snapshot_budget(
            int_snap,
            work.parent,
            extra_excludes=snapshot_excludes,
            max_bytes=contract.max_snapshot_bytes,
            max_files=contract.max_snapshot_files,
            copies=1,
        )
        copy_tree_without_links(
            int_snap,
            staged_work,
            extra_excludes=snapshot_excludes,
            max_bytes=contract.max_snapshot_bytes,
            max_files=contract.max_snapshot_files,
        )

        # Swap staged tree into the FINAL `work` path FIRST so hydration (venvs, console scripts,
        # editable installs) runs in-place at `work` and never bakes dead `staged_work` paths.
        os.rename(work, backup_work)
        work_moved = True
        os.rename(staged_work, work)
        work_swapped = True

        cur_attempt = int(task_row.get("attempt") or 0)
        eff_attempt = max(1, cur_attempt if task_row.get("state") == TaskState.RUNNING.value else cur_attempt + 1)
        hydration = hydrate_workspace(
            project_root=project,
            work_dir=work,
            read_only=False,
            attempt_dir=task_dir / f"a{eff_attempt}",
            contract=contract,
        )
        if not hydration.ok:
            raise ValueError(f"Native workspace hydration failed during refresh: {hydration.error}")

        fresh = PreparedWorkspace("dir_snapshot", work, project, baseline_dir=int_snap)
        _cleanup_native_transcripts(fresh, contract, patterns, hydration.copied_env_files, extra=snapshot_excludes)
        _copy_work_to_baseline_snapshot(
            work,
            staged_baseline,
            contract=contract,
            excludes=snapshot_excludes,
        )
        _copy_work_to_baseline_snapshot(
            staged_baseline,
            staged_sibling,
            contract=contract,
            excludes=snapshot_excludes,
        )

        if target_baseline.exists() or is_reparse_or_symlink(target_baseline):
            os.rename(target_baseline, backup_baseline)
            baseline_moved = True
        os.rename(staged_baseline, target_baseline)
        baseline_swapped = True

        if sibling_baseline.exists() or is_reparse_or_symlink(sibling_baseline):
            os.rename(sibling_baseline, backup_sibling)
            sibling_moved = True
        os.rename(staged_sibling, sibling_baseline)
        sibling_swapped = True

        with _file_mutex(paths.data_dir / "workspace_locks" / f"freeze-{run_id}.sqlite"):
            freeze_dir = freeze_test_paths(
                source_root=work, run_dir=run_dir, frozen_paths=patterns, base_commit=None,
                allow_frozen_path_updates=brief.allow_frozen_path_updates,
            )
        if contract.verification.baseline_required and checks:
            frozen_digest = compute_frozen_dir_digest(freeze_dir)
            new_work_key = baseline_identity(work, None)[0]
            new_snap_key = baseline_identity(target_baseline, None)[0]
            _invalidate_baseline_cache(
                ledger,
                project_root=project,
                base_keys={old_base_key, new_work_key, new_snap_key},
                checks=checks,
                contract=contract,
                extra_env=hydration.extra_env,
                frozen_digest=frozen_digest,
            )
            ensure_baseline(
                ledger=ledger,
                project_root=project,
                base_commit=None,
                baseline_cwd=work,
                checks=checks,
                contract=contract,
                extra_env=hydration.extra_env,
                frozen_digest=frozen_digest,
            )

        new_hints = dict(
            mode="dir_snapshot",
            base_commit=None,
            copied_env_files=hydration.copied_env_files,
            allowed_reparse=sorted(hydration.allowed_reparse),
            allowed_reparse_targets=dict(hydration.allowed_reparse_targets),
            integration_snapshot_digest=current_int_digest,
        )
        write_text_atomic(meta, json.dumps(new_hints))
        meta_written = True
    except Exception as exc:
        rollback_errors: list[str] = []

        def _restore_swapped_dir(
            label: str,
            live_path: Path,
            staged_path: Path,
            backup_path: Path,
            *,
            was_moved: bool,
            was_swapped: bool,
        ) -> bool:
            if not was_moved and not was_swapped:
                return True
            if was_swapped and os.path.lexists(live_path):
                try:
                    os.rename(live_path, staged_path)
                except OSError as rb_exc:
                    rollback_errors.append(
                        f"failed to move H2 {label} '{live_path}' back to '{staged_path}': {rb_exc}"
                    )
                    return False
            if was_moved:
                if os.path.lexists(live_path):
                    rollback_errors.append(
                        f"cannot restore H1 {label} '{backup_path}': destination '{live_path}' still occupied"
                    )
                    return False
                if not os.path.lexists(backup_path):
                    rollback_errors.append(
                        f"missing H1 {label} backup '{backup_path}' during rollback"
                    )
                    return False
                try:
                    os.rename(backup_path, live_path)
                except OSError as rb_exc:
                    rollback_errors.append(
                        f"failed to restore H1 {label} '{backup_path}' to '{live_path}': {rb_exc}"
                    )
                    return False
                if (
                    not live_path.is_dir()
                    or is_reparse_or_symlink(live_path)
                    or os.path.lexists(backup_path)
                ):
                    rollback_errors.append(f"on-disk verification failed for restored H1 {label} '{live_path}'")
                    return False
                return True
            if os.path.lexists(live_path):
                rollback_errors.append(f"H2 {label} '{live_path}' still present after rollback")
                return False
            return True

        secondary_baseline_restored = _restore_swapped_dir(
            "secondary_baseline",
            sibling_baseline,
            staged_sibling,
            backup_sibling,
            was_moved=sibling_moved,
            was_swapped=sibling_swapped,
        )
        baseline_restored = _restore_swapped_dir(
            "baseline",
            target_baseline,
            staged_baseline,
            backup_baseline,
            was_moved=baseline_moved,
            was_swapped=baseline_swapped,
        )
        worktree_restored = _restore_swapped_dir(
            "worktree",
            work,
            staged_work,
            backup_work,
            was_moved=work_moved,
            was_swapped=work_swapped,
        )
        if worktree_restored and (not work.is_dir() or is_reparse_or_symlink(work)):
            worktree_restored = False
            rollback_errors.append(f"restored H1 worktree '{work}' missing or invalid on disk")
        if baseline_restored and (not current_baseline.is_dir() or is_reparse_or_symlink(current_baseline)):
            baseline_restored = False
            rollback_errors.append(f"restored H1 baseline '{current_baseline}' missing or invalid on disk")

        all_restored = (
            worktree_restored
            and baseline_restored
            and secondary_baseline_restored
            and not rollback_errors
        )
        if all_restored:
            if meta_written:
                try:
                    write_text_atomic(meta, old_meta_text)
                except OSError as meta_exc:
                    all_restored = False
                    rollback_errors.append(f"failed to restore H1 metadata: {meta_exc}")

        if all_restored:
            for leftover in (staged_work, staged_baseline, staged_sibling):
                if leftover.exists():
                    shutil.rmtree(leftover, ignore_errors=True)
            return ("error", str(exc))

        preserved_paths = {
            label: str(p)
            for label, p in (
                ("work", work),
                ("backup_work", backup_work),
                ("staged_work", staged_work),
                ("target_baseline", target_baseline),
                ("backup_baseline", backup_baseline),
                ("staged_baseline", staged_baseline),
                ("sibling_baseline", sibling_baseline),
                ("backup_sibling", backup_sibling),
                ("staged_sibling", staged_sibling),
            )
            if os.path.lexists(p)
        }
        detail = (
            f"{exc}; workspace unusable/corrupted (rollback failed: {'; '.join(rollback_errors)}); "
            f"restored={{worktree={worktree_restored}, baseline={baseline_restored}, "
            f"secondary_baseline={secondary_baseline_restored}}}; "
            f"preserved_paths={json.dumps(preserved_paths, sort_keys=True)}"
        )
        return ("error", detail)

    legacy_snap = task_dir / "snapshots" / work.name
    for old_dir in (backup_work, backup_baseline, backup_sibling, legacy_snap):
        if old_dir.exists():
            shutil.rmtree(old_dir, ignore_errors=True)
    return ("refreshed", f"Refreshed native non-Git worktree '{work.name}' from integration/snapshot.")


def refresh_non_git_native_worktree_from_integration(
    run_id: str,
    task_id: str,
    ledger: Ledger,
    paths: OhBrosPaths,
) -> bool:
    """Backward-compatible wrapper returning True iff a non-Git native write worktree was refreshed."""
    task_row = ledger.get_task(task_id)
    run_row = ledger.get_run(run_id)
    if task_row is None or run_row is None or task_row.get("run_id") != run_id:
        return False
    if run_row.get("base_commit") or task_row.get("base_commit_used"):
        return False
    status, detail = refresh_native_worktree_from_integration(run_id, task_id, ledger, paths)
    if status == "error" and "integration_worktree" in detail:
        raise WorkspaceSnapshotError(detail)
    return status == "refreshed"


def _read_untracked_file_for_diff(root: Path, rel: str, *, max_bytes: int) -> bytes | None:
    """Read a bounded regular non-symlink file beneath `root` via an OS file descriptor.

    Parent segments are checked with `lstat` and rejected when they are symlinks/reparse points;
    the leaf is re-checked through `fstat` after opening so a link swap cannot redirect the read.
    Returns `None` for missing, non-regular, oversized, or unreadable paths.
    """
    parts = rel.split("/")
    if not parts or any(part in ("", ".", "..") for part in parts):
        return None
    current = root
    for part in parts[:-1]:
        current = current / part
        try:
            st = os.lstat(current)
        except OSError:
            return None
        if is_reparse_or_symlink(current) or not stat.S_ISDIR(st.st_mode):
            return None
    target = current / parts[-1]
    try:
        if is_reparse_or_symlink(target):
            return None
        st = os.lstat(target)
    except OSError:
        return None
    if not stat.S_ISREG(st.st_mode) or st.st_size > max_bytes:
        return None
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(target, flags)
    except OSError:
        return None
    try:
        fst = os.fstat(fd)
        if not stat.S_ISREG(fst.st_mode) or fst.st_size > max_bytes:
            return None
        chunks: list[bytes] = []
        remaining = max_bytes + 1
        while remaining > 0:
            chunk = os.read(fd, min(64 * 1024, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        data = b"".join(chunks)
    except OSError:
        return None
    finally:
        os.close(fd)
    if len(data) > max_bytes:
        return None
    return data


def _new_untracked_file_diff_section(rel: str, data: bytes) -> str:
    """Render one standard `new file mode 100644` unified-diff section."""
    body = data.decode("utf-8", errors="replace")
    lines = body.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    trailing_newline = body.endswith("\n")
    section = [
        f"diff --git a/{rel} b/{rel}",
        "new file mode 100644",
        "--- /dev/null",
        f"+++ b/{rel}",
        f"@@ -0,0 +1,{len(lines)} @@",
    ]
    section.extend(f"+{line}" for line in lines)
    if not trailing_newline:
        section.append("\\ No newline at end of file")
    return "\n".join(section) + "\n"


def _synthesize_untracked_diff_text(work: Path, rels: Sequence[str]) -> str:
    """Synthesize `new file` diff sections for untracked regular non-binary files.

    `git diff HEAD` ignores untracked files even when `git status -uall` lists them, so without
    this the A1/A3/A5/A7/A8 ratchets would inspect a wholly incomplete diff for newly created
    CI/gate/Python files.  Read failures, links, binaries and oversized files are skipped: they
    carry no textual suppression/gate evidence and must never crash evidence collection.
    """
    sections: list[str] = []
    seen: set[str] = set()
    total_bytes = 0
    for raw_rel in sorted(rels):
        rel = _norm_git_rel(raw_rel)
        if (
            not rel
            or rel in seen
            or Path(rel).is_absolute()
            or "\n" in rel
            or "\r" in rel
            or "\t" in rel
            or ".." in Path(rel).parts
        ):
            continue
        seen.add(rel)
        remaining = _MAX_UNTRACKED_DIFF_TOTAL_BYTES - total_bytes
        if remaining <= 0:
            break
        data = _read_untracked_file_for_diff(
            work, rel, max_bytes=min(_MAX_UNTRACKED_DIFF_FILE_BYTES, remaining)
        )
        if not data or b"\x00" in data:
            continue
        total_bytes += len(data)
        sections.append(_new_untracked_file_diff_section(rel, data))
    return "".join(sections)


def _fallback_workspace_diff_text(
    *,
    work: Path,
    snapshot: Path | None,
    files: Sequence[str],
    use_git: bool,
) -> str:
    """Best-effort real diff for the main-workspace fallbacks so AST ratchets still evaluate.

    `git diff HEAD -- <files>` is used for Git workspaces, augmented with synthesized `new file`
    sections for untracked files (`git diff HEAD` never shows them); a non-Git baseline snapshot
    is diffed against the live tree.  Returning an empty string on any read failure keeps
    verification authoritative while never crashing evidence collection.
    """
    names = [
        name
        for name in dict.fromkeys(files)
        if name and not Path(name).is_absolute() and ".." not in Path(name).parts
    ]
    if not names:
        return ""
    if use_git:
        tracked_diff = ""
        try:
            tracked_diff = _git(
                work, "--literal-pathspecs", "diff", "HEAD", "--no-renames", "--", *names
            ).decode("utf-8", errors="replace")
        except (OSError, RuntimeError, SubprocessError):
            tracked_diff = ""
        untracked_names: list[str] = []
        try:
            raw_untracked = _git(
                work,
                "--literal-pathspecs", "ls-files", "--others", "--exclude-standard", "-z",
                "--", *names,
            )
            untracked_names = [os.fsdecode(item) for item in raw_untracked.split(b"\0") if item]
        except (OSError, RuntimeError, SubprocessError):
            untracked_names = []
        if tracked_diff and not tracked_diff.endswith("\n"):
            tracked_diff += "\n"
        return tracked_diff + _synthesize_untracked_diff_text(work, untracked_names)
    if snapshot is not None and snapshot.is_dir() and not is_reparse_or_symlink(snapshot):
        try:
            return _snapshot_diff(snapshot, work, names).decode("utf-8", errors="replace")
        except (OSError, ValueError):
            return ""
    return ""


def _record_budget(obs: ObservedReport, ws: PreparedWorkspace, brief: TaskBrief, contract: ProjectContract) -> None:
    touched = sorted(set(obs.diff_files) | set(obs.untracked_files))
    obs.diff_sha256 = compute_workspace_diff_sha256(ws.work_dir, touched)
    stats = compute_diff_budget_stats(ws.work_dir, ws=ws, touched_files=touched, baseline_dir=ws.baseline_dir,
                                      regression_test_paths=contract.verification.regression_test_paths)
    obs.budget_violations = _budget_violations(brief, stats)
    if obs.budget_violations:
        obs.failure_signature = "diff_budget_exceeded"
        raise ValueError("diff_budget_exceeded: " + ", ".join(obs.budget_violations))


def _record_native_ratchet(
    obs: ObservedReport,
    *,
    brief: TaskBrief,
    ledger: Ledger,
    run_id: str,
    task_id: str,
    project_root: Path,
    patch_refs: Sequence[str | Path] = (),
    changed_files: Sequence[str] = (),
    diff_text: str = "",
) -> None:
    """Record runtime + diff/AST ratchet evidence on every native:self write submission.

    The diff side combines the exported task patch with the reverted-patch artifact (if the scope
    guard produced one), so A7/A8 findings on reverted-but-observed edits are never lost.
    `diff_text` carries real diff bytes when no patch artifact was produced (fallback paths).
    """
    diff_parts: list[str] = [diff_text] if diff_text else []
    for raw_ref in patch_refs:
        if not raw_ref:
            continue
        try:
            patch_path = Path(raw_ref)
            if patch_path.is_file():
                diff_parts.append(patch_path.read_bytes().decode("utf-8", errors="replace"))
        except OSError:
            continue
    runtime_outcome = evaluate_runtime_ratchet(
        current_risk=RiskLevel(ledger.get_effective_risk(task_id, default_risk=brief.risk.value)),
        observed=obs,
        brief=brief,
        inner_heal_rounds=obs.inner_heal_rounds,
        same_cause_triggered=False,
    )
    runtime_effective = persist_ratchet_events(
        ledger, run_id=run_id, task_id=task_id, outcome=runtime_outcome
    )
    ast_outcome = evaluate_diff_ast_ratchet(
        current_risk=runtime_effective,
        diff_text="\n".join(part for part in diff_parts if part),
        project_root=project_root,
        changed_files=list(changed_files) or None,
    )
    effective = persist_ratchet_events(ledger, run_id=run_id, task_id=task_id, outcome=ast_outcome)
    obs.risk_effective = effective.value
    obs.ratchet_events = ledger.get_risk_ratchet(task_id)
    obs.matched_ratchet_triggers = sorted(
        {
            *runtime_outcome.matched_triggers,
            *(event.trigger_id for event in runtime_outcome.events),
            *ast_outcome.matched_triggers,
            *(event.trigger_id for event in ast_outcome.events),
        }
    )
    obs.gate_erosion_signals = list(ast_outcome.gate_erosion_signals)


def _native_prompt_bytes(attempt_dir: Path, prompt_path: str | None) -> int | None:
    candidates = [attempt_dir / "prompt.md"]
    if prompt_path:
        recorded = Path(prompt_path)
        # Native workspace receipts also occupy prompt_path. A reroute can leave an older CLI prompt there.
        previous_attempt = (
            recorded.parent.parent == attempt_dir.parent and recorded.parent != attempt_dir
            and re.fullmatch(r"a[0-9]+", recorded.parent.name) is not None
        )
        if recorded.name.casefold() != "native_workspace.json" and not previous_attempt:
            candidates.append(recorded)
    for candidate in candidates:
        try:
            if is_reparse_or_symlink(candidate.parent):
                continue
            info = candidate.lstat()
        except (OSError, ValueError):
            continue
        reparse = getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
        if stat.S_ISREG(info.st_mode) and not reparse:
            return info.st_size
    return None


def build_native_context_observation(
    brief: TaskBrief, policy: EffectiveContextPolicy, *, prompt_bytes: int | None, report_bytes: int,
    workspace_reused: bool,
) -> ContextObservation:
    """Artifact sizes provide diagnostics only. Native model usage and history are unobservable."""
    return ContextObservation(
        prompt_bytes=prompt_bytes,
        prompt_mode="blind_review" if brief.role == TaskRole.VERIFY_REVIEW and brief.review_target else "fresh_full",
        confidence="none", peak_source="none", workspace_reused=workspace_reused,
        measurement=ContextMeasurement(
            adapter_kind="native", resolved_model=policy.resolved_model, provider_channel=policy.provider_channel,
            effective_mode=policy.effective_mode, policy_sha256=policy.policy_sha256,
            dispatch_bytes=prompt_bytes, report_bytes=report_bytes,
        ),
    )


def native_submission_context(
    task_row: Mapping[str, Any], brief: TaskBrief, *, paths: OhBrosPaths, attempt_dir: Path, raw_report: str,
) -> ContextObservation | None:
    config, diagnostic = load_context_budget_config_with_diagnostics(paths)
    if diagnostic:
        logging.getLogger(__name__).warning("Using default context budget: %s", diagnostic)
    policy = resolve_effective_context_policy(
        config, agent_id=task_row["agent_id"], adapter_kind="native", resolved_model=task_row.get("model"),
        provider_channel=task_row.get("provider_channel"), access=brief.access.value,
    )
    if policy.effective_mode == "off":
        return None
    workspace_reused = False
    # Continue preserves the prior result. A worktree path alone also occurs on the first attempt.
    if task_row.get("worktree_path") and task_row.get("result_json"):
        try:
            previous = json.loads(task_row["result_json"])
            workspace_reused = previous["observed"]["cwd"] == task_row["worktree_path"]
        except (KeyError, TypeError, ValueError):
            pass
    return build_native_context_observation(
        brief, policy, prompt_bytes=_native_prompt_bytes(attempt_dir, task_row.get("prompt_path")),
        report_bytes=len(raw_report.encode("utf-8")), workspace_reused=workspace_reused,
    )


def verify_native_write_submission(task_row: dict, run_row: dict, brief: TaskBrief, *, attempt: int,
                                   raw_report: str, files_touched: list[str], duration_s: float,
                                   claimed_succeeded: bool, ledger: Ledger, paths: OhBrosPaths,
                                   ) -> tuple[TaskState, ObservedReport]:
    run_dir = paths.runs_dir / task_row["run_id"]
    task_dir = run_dir / "tasks" / task_row["task_id"]
    attempt_dir = task_dir / f"a{attempt}"
    project = Path(run_row["project_root"])
    obs = ObservedReport(agent_id=task_row["agent_id"], family=task_row["family"], model=task_row["model"],
                         effort=task_row["effort"], cwd=str(project), duration_s=round(duration_s, 2),
                         context=native_submission_context(task_row, brief, paths=paths, attempt_dir=attempt_dir,
                                                           raw_report=raw_report),
                         exit_code=0 if claimed_succeeded else 1, report_artifact_ref=str(attempt_dir / "report.md"))
    if not claimed_succeeded:
        obs.failure_kind = FailureKind.CRASH
    claimed_state = TaskState.SUCCEEDED if claimed_succeeded else TaskState.FAILED
    try:
        contract = load_project_contract(project)
        checks, patterns = _native_checks_and_frozen(brief, contract)
        if not task_row["prompt_path"]:
            # Imported ready_task rows have no preparation receipt. Project-wide checks on those
            # rows still run at integration; a task-specific executable AC requires isolated evidence.
            if any((ac.check or "").strip() for ac in brief.acceptance_criteria):
                raise ValueError("Missing native workspace preparation for executable task checks.")
            _, top, head = detect_git_repo(project)
            root = top or project
            legacy = PreparedWorkspace("git_worktree" if head else "dir_snapshot", root, project, run_row.get("base_commit") or head,
                                       baseline_dir=run_dir / "baseline_snapshot")
            obs.diff_files = [(project / p).resolve().relative_to(root.resolve()).as_posix() for p in files_touched]
            if obs.diff_files and not head and not (run_dir / "baseline_snapshot").is_dir():
                raise ValueError("Missing native workspace baseline for reported edits.")
            fallback_diff = _fallback_workspace_diff_text(
                work=root,
                snapshot=run_dir / "baseline_snapshot",
                files=obs.diff_files,
                use_git=bool(head),
            )
            _record_native_ratchet(
                obs,
                brief=brief,
                ledger=ledger,
                run_id=task_row["run_id"],
                task_id=task_row["task_id"],
                project_root=root,
                changed_files=obs.diff_files,
                diff_text=fallback_diff,
            )
            _record_budget(obs, legacy, brief, contract)
            return claimed_state, obs
        meta = task_dir / "native_workspace.json"
        if Path(task_row["prompt_path"]) != meta or not meta.is_file() or not task_row["worktree_path"]:
            raise ValueError("Missing native workspace metadata or worktree.")
        hints = json.loads(meta.read_text("utf-8"))
        if not isinstance(hints, dict):
            raise ValueError("Expected an object in native workspace metadata.")
        for field in ("copied_env_files", "allowed_reparse", "carried_author_families"):
            entries = hints.get(field, [])
            if not isinstance(entries, list) or not all(isinstance(path, str) for path in entries):
                raise ValueError(f"Invalid native workspace hint: {field}")
        obs.author_families = sorted(set(brief.carried_author_families).union(hints.get("carried_author_families", [])))
        work = Path(task_row["worktree_path"])
        if not work.is_dir() or work.resolve() != work or work.is_relative_to(project.resolve()):
            raise ValueError("Invalid native workspace path.")
        base = task_row["base_commit_used"]
        ws = PreparedWorkspace("git_worktree" if base else "dir_snapshot", work, project, base)
        snapshot = _resolve_non_git_task_baseline(task_dir, run_dir, work)
        if base:
            _checked_worktree(work, project)
        elif snapshot.is_dir() and not is_reparse_or_symlink(snapshot):
            ws.baseline_dir = snapshot
            ws.baseline_hashes = snapshot_directory_hashes(snapshot)
        else:
            raise ValueError("Missing native workspace baseline snapshot.")
        copied = set(hints.get("copied_env_files", [])).intersection(
            p.strip().replace("\\", "/").lstrip("/") for p in contract.env_files_copy_allowlist
        )
        trusted_write_reparse: set[str] = set()  # hydrate only grants the node_modules junction to read-only tasks.
        ws.allowed_reparse = set(hints.get("allowed_reparse", [])) & trusted_write_reparse

        ws.allowed_reparse_targets.update(hints.get("allowed_reparse_targets", {}))

        def _is_hydrated_violation(rel: str) -> bool:
            out_of_scope = bool(brief.write_scope) and not any(
                path_matches_pattern(rel, pat) for pat in brief.write_scope
            )
            protected = (
                not brief.allow_dependency_changes
                and bool(contract.protected_paths)
                and _matches_protected(rel, contract.protected_paths)
                and not _explicitly_allowed(rel, brief.write_scope)
            )
            return out_of_scope or protected

        def observe(
            *, check_hydrated_baseline: bool = False, post_revert: bool = False
        ) -> tuple[WorkspaceObservation, set[str], list[str]]:
            changes = observe_workspace_changes(ws, read_only=False, write_scope=brief.write_scope)
            missing_or_changed_hydrated: list[str] = []
            modified_visible_hydrated: list[str] = []
            if base:
                untouched_norms, missing_or_changed_hydrated, modified_visible_hydrated = _inspect_hydrated_baseline(
                    work,
                    hints,
                    visible_paths=set(changes.diff_files) | set(changes.untracked_files),
                )
                untouched_hydrated = {
                    p
                    for p in changes.untracked_files
                    if _norm_git_rel(p) in untouched_norms
                }
            else:
                untouched_hydrated = set()
            ignored = copied.intersection(changes.untracked_files) | untouched_hydrated
            if not base:
                names = set(changes.diff_files) | set(changes.untracked_files)
                ignored = copied | {p for p in names if _SNAPSHOT_ENV_DIRS.intersection(Path(p).parts[:-1])}
            orig_diff_files = list(changes.diff_files)
            orig_untracked_files = list(changes.untracked_files)
            excluded_untracked = [p for p in orig_untracked_files if p in ignored]
            excluded_diffs = [p for p in orig_diff_files if p in ignored]
            for rel in excluded_untracked:
                raw_bytes = _read_regular_file_bytes(work, rel)
                add_n, _ = _diff_line_counts(None, raw_bytes)
                changes.added_lines = max(0, changes.added_lines - add_n)
            if not base and excluded_diffs and ws.baseline_dir is not None:
                for rel in excluded_diffs:
                    before_bytes = _read_regular_file_bytes(ws.baseline_dir, rel)
                    after_bytes = _read_regular_file_bytes(work, rel)
                    add_n, rem_n = _diff_line_counts(before_bytes, after_bytes)
                    changes.added_lines = max(0, changes.added_lines - add_n)
                    changes.removed_lines = max(0, changes.removed_lines - rem_n)
            changes.diff_files = [p for p in orig_diff_files if p not in ignored]
            changes.untracked_files = [p for p in orig_untracked_files if p not in ignored]
            changes.scope_violations = [p for p in changes.scope_violations if p not in ignored]
            hydrated_unrestorable: list[str] = []
            if base and check_hydrated_baseline:
                candidates = (
                    [*missing_or_changed_hydrated, *modified_visible_hydrated]
                    if post_revert
                    else list(missing_or_changed_hydrated)
                )
                for rel in candidates:
                    if _is_hydrated_violation(rel):
                        hydrated_unrestorable.append(rel)
                if hydrated_unrestorable:
                    changes.scope_violations = sorted(set(changes.scope_violations) | set(hydrated_unrestorable))
            return changes, untouched_hydrated, sorted(set(hydrated_unrestorable))

        freeze_dir = resolve_freeze_dir(
            run_dir, base_commit=ws.base_commit, frozen_paths=patterns,
            allow_frozen_path_updates=brief.allow_frozen_path_updates,
        )
        _cleanup_native_transcripts(ws, contract, patterns, copied, hints=hints)
        before, _, hydrated_unrestorable_violations = observe(check_hydrated_baseline=True)
        tampered = detect_test_tampering(
            work_dir=work, freeze_dir=freeze_dir, allow_frozen_path_updates=brief.allow_frozen_path_updates,
        )
        if (files_touched and not (before.diff_files or before.untracked_files or before.reparse_violations
                                  or before.head_moved or before.scope_violations or tampered)):
            claimed_paths = {Path(p).as_posix() for p in files_touched}
            if base:
                _, top, _ = detect_git_repo(project)
                git_root = (top or project).resolve()
                prefix = project.resolve().relative_to(git_root)
                relative_paths = set()
                for name in map(Path, claimed_paths):
                    anchor = git_root if name.is_relative_to(prefix) else project
                    relative_paths.add((anchor / name).resolve().relative_to(git_root).as_posix())
                claimed_paths = relative_paths
                status = _git(git_root, "--literal-pathspecs", "status", "--porcelain=v1", "--no-renames", "-z", "-uall",
                              "--", *sorted(claimed_paths))
                dirty = {p[3:].decode("utf-8", "surrogateescape") for p in status.split(b"\0") if p}
            else:
                main_hashes = snapshot_directory_hashes(project, paths=sorted(claimed_paths))
                original = snapshot_directory_hashes(run_dir / "baseline_snapshot", paths=sorted(claimed_paths))
                dirty = {p for p in claimed_paths if main_hashes.get(p) != original.get(p)}
            if dirty:
                if not claimed_paths.issubset(dirty):
                    raise ValueError("Some claimed main-workspace edits could not be verified.")
                if any((ac.check or "").strip() for ac in checks):
                    raise ValueError("Claimed edits are in the main workspace; executable checks require isolated edits.")
                obs.diff_files = sorted(claimed_paths)
                main = PreparedWorkspace(ws.mode, git_root if base else project, project, base, baseline_dir=run_dir / "baseline_snapshot")
                fallback_diff = _fallback_workspace_diff_text(
                    work=main.work_dir,
                    snapshot=run_dir / "baseline_snapshot",
                    files=obs.diff_files,
                    use_git=bool(base),
                )
                _record_native_ratchet(
                    obs,
                    brief=brief,
                    ledger=ledger,
                    run_id=task_row["run_id"],
                    task_id=task_row["task_id"],
                    project_root=main.work_dir,
                    changed_files=obs.diff_files,
                    diff_text=fallback_diff,
                )
                _record_budget(obs, main, brief, contract)
                return claimed_state, obs
        obs.cwd = str(work)
        reverted = enforce_and_revert_out_of_scope(
            ws, before, attempt_dir=attempt_dir, read_only=False, write_scope=brief.write_scope,
            protected_paths=contract.protected_paths, allow_dependency_changes=brief.allow_dependency_changes,
            baseline_snapshot_dir=snapshot,
        )
        if reverted.reverted_files:
            _cleanup_native_transcripts(ws, contract, patterns, copied, hints=hints)
        after, after_untouched_hydrated, after_hydrated_unrestorable = observe(
            check_hydrated_baseline=True, post_revert=True
        )
        obs.diff_files, obs.untracked_files = after.diff_files, after.untracked_files
        obs.added_lines, obs.removed_lines = after.added_lines, after.removed_lines
        obs.scope_violations = sorted(
            set(before.scope_violations) | set(after.scope_violations) | set(reverted.protected_violations)
        )
        obs.revert_failures = sorted(
            set(reverted.revert_failures)
            | set(hydrated_unrestorable_violations)
            | set(after_hydrated_unrestorable)
        )
        failed_reverts = set(obs.revert_failures)
        obs.reverted_violations = [
            p
            for p in reverted.reverted_files
            if p not in failed_reverts and _norm_git_rel(p) not in failed_reverts
        ]
        obs.reverted_patch_ref = reverted.reverted_patch_ref
        obs.reparse_violations = sorted(set(before.reparse_violations) | set(after.reparse_violations))
        obs.head_moved = before.head_moved or after.head_moved
        obs.tampered_files, obs.test_tampering_detected = tampered, bool(tampered)
        if obs.reparse_violations or obs.head_moved or obs.revert_failures:
            # T6 must be persisted on the failure path, BEFORE the raise below.
            _record_native_ratchet(
                obs,
                brief=brief,
                ledger=ledger,
                run_id=task_row["run_id"],
                task_id=task_row["task_id"],
                project_root=work,
                changed_files=sorted({*obs.diff_files, *obs.untracked_files}),
            )
            raise ValueError("Native workspace failed scope, reparse or HEAD verification.")
        patch = attempt_dir / "diff.patch"
        excluded_artifacts = sorted(
            (
                copied
                | {_norm_git_rel(p) for p in after_untouched_hydrated}
            ).difference(after.diff_files)
        )
        if base:
            export_task_patch_git(
                work,
                base,
                patch,
                write_scope=brief.write_scope,
                exclude_paths=tuple(excluded_artifacts),
            )
        else:
            write_bytes_atomic(patch, _snapshot_diff(snapshot, work, after.diff_files + after.untracked_files))
        obs.diff_artifact_ref = str(patch)
        try:
            _record_budget(obs, ws, brief, contract)
        except ValueError as exc:
            if not str(exc).startswith("diff_budget_exceeded"):
                raise
            # T7 (`obs.tampered_files`) and AST A7/A8 evidence must survive a budget-exceeded
            # rejection: the early raise used to skip `_record_native_ratchet`, silently losing
            # tampering and gate-erosion signals on over-budget native writes.
            _record_native_ratchet(
                obs,
                brief=brief,
                ledger=ledger,
                run_id=task_row["run_id"],
                task_id=task_row["task_id"],
                project_root=work,
                patch_refs=(patch, reverted.reverted_patch_ref or ""),
                changed_files=sorted({*obs.diff_files, *obs.untracked_files}),
            )
            raise
        manifest = attempt_dir / "hydration_manifest.json"
        if excluded_artifacts or (
            base
            and hints.get("hydrated_file_hashes")
            and manifest.is_file()
            and not is_reparse_or_symlink(manifest)
        ):
            manifest_data: dict[str, Any] = {}
            if manifest.is_file() and not is_reparse_or_symlink(manifest):
                try:
                    loaded = json.loads(manifest.read_text("utf-8"))
                    if isinstance(loaded, dict):
                        manifest_data = loaded
                except (OSError, ValueError):
                    manifest_data = {}
            if manifest_data.get("copied_env_files") != excluded_artifacts or not manifest.is_file():
                manifest_data["copied_env_files"] = excluded_artifacts
                write_text_atomic(manifest, json.dumps(manifest_data))
        extra_env = {}
        if (contract.hydration.mode != "none" and contract.hydration.rust.isolated_target_dir
                and (work / "Cargo.toml").is_file()):
            extra_env["CARGO_TARGET_DIR"] = str(work / ".oh-bros-cargo-target")
            if shutil.which("sccache"):
                extra_env["RUSTC_WRAPPER"] = "sccache"
        baseline_map = {}
        if contract.verification.baseline_required and checks:
            repo_hash = hashlib.sha256(str(project.resolve()).encode()).hexdigest()[:12]
            key = base or baseline_identity(snapshot, None)[0]
            eff_env = effective_allowlist_env(project, contract.verification.env_allowlist, extra_env=extra_env)
            frozen_digest = compute_frozen_dir_digest(freeze_dir)
            for ac in checks:
                cached = ledger.get_baseline(
                    repo_hash=repo_hash,
                    base_commit=key,
                    check_id=baseline_cache_key(ac, contract, project_root=project, effective_env=eff_env, frozen_digest=frozen_digest),
                )
                if cached is not None:
                    baseline_map[ac.id] = cached
        result = verify_with_frozen_overlay(
            work_dir=work,
            project_root=project,
            checks=checks,
            contract=contract,
            freeze_dir=freeze_dir,
            allow_frozen_path_updates=brief.allow_frozen_path_updates,
            baseline_map=baseline_map,
            extra_env=extra_env,
            base_commit=base,
            task_profile=brief.task_profile,
            changed_files=sorted(set(obs.diff_files) | set(obs.untracked_files)),
        )
        obs.checks = result.checks
        obs.tampered_files = sorted(set(tampered) | set(result.tampered_files))
        obs.test_tampering_detected = bool(obs.tampered_files) or result.test_tampering_detected
        obs.preexisting_failures, obs.newly_failed_cases = result.preexisting_failures, result.newly_failed_cases
        obs.overlay_errors, obs.unrestored_artifacts = result.overlay_errors, result.unrestored_artifacts
        obs.hidden_added_files = result.hidden_added_files
        # Ratchet evidence must see the VERIFIED observation: newly failing cases (T5) and
        # overlay/frozen test tampering (T7) only exist after verification populated `obs`.
        _record_native_ratchet(
            obs,
            brief=brief,
            ledger=ledger,
            run_id=task_row["run_id"],
            task_id=task_row["task_id"],
            project_root=work,
            patch_refs=(patch, reverted.reverted_patch_ref or ""),
            changed_files=sorted({*obs.diff_files, *obs.untracked_files}),
        )
        if not result.all_passed or obs.test_tampering_detected or any(not check.passed for check in obs.checks):
            raise ValueError("Native workspace verification failed.")
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, SubprocessError) as exc:
        obs.failure_detail = f"Native workspace: {exc}"[:600]
        obs.failure_kind, obs.exit_code = FailureKind.CRASH, 1
        return TaskState.FAILED, obs
    return claimed_state, obs
