"""Workspace snapshots, byte-exact patches and integration evidence shared by execution and review."""

from __future__ import annotations

import difflib
import errno
import hashlib
import json
import os
import shutil
import sqlite3
import stat
import subprocess
import sys
import uuid
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from oh_bros.contracts import TaskBrief, TaskRole
from oh_bros.paths import OhBrosPaths
from oh_bros.runtime_primitives import IS_WINDOWS, _expand_dependency_ancestors, _file_mutex
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.isolation import (
    DEFAULT_MAX_SNAPSHOT_BYTES,
    DEFAULT_MAX_SNAPSHOT_FILES,
    PreparedWorkspace,
    READONLY_INTEGRATION_EXCLUDES,
    WorkspaceObservation,
    WorkspaceSnapshotError,
    _CREATE_NO_WINDOW,
    _PORTAL_EXCLUDE,
    _diff_line_counts,
    _env_int,
    _is_excluded,
    _matches_scope,
    _norm_link_target,
    _normalize_excludes,
    _run_git,
    _strip_extended_fs_prefix,
    _win32_final_path_for_fd,
    copy_tree_without_links,
    is_portal_path,
    is_reparse_or_symlink,
    portal_violations,
    preflight_snapshot_budget,
    scan_reparse_points,
)
from oh_bros.workspace.scope_lock import path_matches_any, path_matches_pattern

_NON_GIT_BASELINE_SKIP_DIRS = frozenset({".git", ".venv", "node_modules", ".oh-bros-cargo-target", "__pycache__"})
_NON_GIT_INTEGRATION_EXCLUDES = READONLY_INTEGRATION_EXCLUDES


def _is_snapshot_disk_full(exc: OSError) -> bool:
    """True for disk-full / quota-exhausted OS errors on POSIX and Windows."""
    return exc.errno in (errno.ENOSPC, errno.EDQUOT) or getattr(exc, "winerror", None) in (39, 112, 1295)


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
        if is_portal_path(rel):
            continue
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
        if rel not in after and not is_portal_path(rel):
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


def _integrated_upstream_tip(
    ledger: Ledger, run_row: dict[str, Any], brief: TaskBrief, toplevel: Path
) -> str | None:
    """Resolve the integration tip for integrated ancestors or a dependency-free integration review."""
    if not run_row.get("integration_branch"):
        return None
    upstream = None
    if brief.depends_on:
        getter = getattr(ledger, "get_latest_integrated_commit", None)
        run_id = str(run_row["run_id"])
        all_ancestors = _expand_dependency_ancestors(ledger, run_id, brief.depends_on)
        upstream = getter(run_id, all_ancestors) if callable(getter) else None
        if not upstream:
            return None
    elif brief.role != TaskRole.VERIFY_REVIEW or str(brief.review_target or "").strip() != "integration":
        return None
    branch = str(run_row["integration_branch"])
    res = _run_git(toplevel, ["rev-parse", "--verify", "--quiet", f"refs/heads/{branch}^{{commit}}"])
    tip = res.stdout.strip() if res.returncode == 0 else ""
    return tip or upstream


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


def _snapshot_diff(snapshot: Path, work: Path, names: list[str]) -> bytes:
    if portal_violations(work):
        raise WorkspaceSnapshotError("Unsafe self-check portal")
    chunks = []
    for name in sorted(names):
        if is_portal_path(name):
            continue
        old, new = snapshot / name, work / name
        before = old.read_bytes() if old.is_file() else b""
        after = new.read_bytes() if new.is_file() else b""
        chunks.append(f"diff --git a/{name} b/{name}\n".encode())
        if b"\x00" in before or b"\x00" in after:
            # Bind blind review to the actual asset revision, even when the name stays unchanged.
            old_digest = hashlib.sha256(before).hexdigest() if old.is_file() else "absent"
            new_digest = hashlib.sha256(after).hexdigest() if new.is_file() else "absent"
            chunks.append(f"Binary file {name} changed (sha256={old_digest}..{new_digest})\n".encode())
        else:
            for rec in difflib.diff_bytes(
                difflib.unified_diff, before.splitlines(True), after.splitlines(True),
                f"a/{name}".encode() if old.exists() else b"/dev/null",
                f"b/{name}".encode() if new.exists() else b"/dev/null",
            ):
                chunks.append(rec if rec.endswith(b"\n") else rec + b"\n")
        if not chunks[-1].endswith(b"\n"):
            chunks.append(b"\n")
    return b"".join(chunks)


def _git(
    cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
) -> bytes:
    """Keep patch payloads and NUL-delimited filenames out of text-mode pipes."""
    environment = os.environ.copy()
    for variable in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"):
        environment.pop(variable, None)
    if index is not None:
        environment["GIT_INDEX_FILE"] = str(index)
    result = subprocess.run(
        ["git", "-c", "core.longpaths=true", *args],
        cwd=cwd, input=stdin, capture_output=True, timeout=120,
        env=environment,
        creationflags=_CREATE_NO_WINDOW,
    )
    if result.returncode:
        detail = (result.stderr or result.stdout).decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"git {args[0]} failed ({result.returncode}): {detail}")
    return result.stdout


def _git_revision(worktree: Path, ref: str = "HEAD") -> str:
    return _git(worktree, "rev-parse", "--verify", ref).decode("ascii").strip()


def _checked_worktree(worktree: Path, project: Path) -> None:
    def git_path(root: Path, option: str) -> Path:
        return Path(os.fsdecode(_git(root, "rev-parse", "--path-format=absolute", option).removesuffix(b"\n")))

    if (git_path(worktree, "--show-toplevel").resolve() != worktree.resolve()
            or git_path(worktree, "--git-common-dir").resolve() != git_path(project, "--git-common-dir").resolve()
            or worktree.resolve() == git_path(project, "--show-toplevel").resolve()):
        raise ValueError(f"Expected an isolated worktree of {project}: {worktree}")


def _is_safe_repo_rel(rel: str) -> bool:
    if not rel or "\0" in rel or rel.startswith("/"):
        return False
    if sys.platform == "win32":
        if ":" in rel:
            return False
        parts = rel.replace("\\", "/").split("/")
    else:
        parts = rel.split("/")
    return all(part not in ("", ".", "..") for part in parts)


_DIFF_OPTIONS = ("--binary", "--full-index", "--no-ext-diff", "--no-textconv", "--no-color",
                 "--src-prefix=a/", "--dst-prefix=b/")


_HYDRATION_DIRS = (".venv", "node_modules", ".oh-bros-cargo-target")


def _integration_dir_reparse_error(run_dir: Path) -> str | None:
    """Fail-closed check before writing or removing any artifact under `run_dir / "integration"`."""
    for label, path in (
        ("run directory", run_dir),
        ("integration directory", run_dir / "integration"),
    ):
        try:
            redirected = is_reparse_or_symlink(path)
        except OSError as exc:
            return f"Unable to inspect the {label} for symlink/reparse points: {exc}"
        if redirected:
            return (
                f"The {label} {path} is a symlink or reparse point; refusing to touch "
                "artifacts in a redirected integration directory."
            )
    return None


def _clean_relative_path(rel: str) -> str:
    clean = rel.replace("\\", "/") if sys.platform == "win32" else rel
    while clean.startswith("./"):
        clean = clean[2:]
    return clean


def _readlink_or_marker(path: Path) -> str | None:
    """Link target for `path`, or `"<reparse>"` for a non-symlink reparse point (Windows junction)."""
    try:
        return os.readlink(path)
    except (OSError, NotImplementedError):
        pass
    return "<reparse>" if is_reparse_or_symlink(path) else None


def _is_dot_git_segment(seg: str) -> bool:
    """True for `.git` in any case or with Windows trailing dots/spaces (`.GIT`, `.git.`, `.git `)."""
    return seg.rstrip(". ").casefold() == ".git"


def _has_dot_git_segment(rel: str) -> bool:
    return any(_is_dot_git_segment(part) for part in rel.replace("\\", "/").split("/"))


def _is_approved_reparse_link(
    worktree: Path,
    rel_path: str,
    approved_targets: Mapping[str, str],
    approved_identities: Mapping[str, Mapping[str, Any]] | None = None,
) -> bool:
    """True iff `rel_path` in `worktree` is STILL an actual reparse/symlink matching its approved target and identity."""
    clean_rel = _clean_git_status_rel(rel_path).rstrip("/")
    if not clean_rel or _has_dot_git_segment(clean_rel) or not _is_safe_repo_rel(clean_rel):
        return False
    if sys.platform == "win32" and "\\" in clean_rel:
        return False
    expected_raw = approved_targets.get(clean_rel)
    if not isinstance(expected_raw, str) or not expected_raw.strip():
        return False
    expected_norm = _norm_link_target(expected_raw.strip())
    if not expected_norm:
        return False
    full = worktree.joinpath(*clean_rel.split("/"))
    try:
        if not is_reparse_or_symlink(full):
            return False
        raw_target = os.readlink(full)
    except (OSError, NotImplementedError):
        return False
    direct_norm = _norm_link_target(raw_target)
    clean_target = _strip_extended_fs_prefix(raw_target)
    is_abs = os.path.isabs(clean_target)
    target_path = Path(clean_target) if is_abs else (full.parent / clean_target)
    try:
        # Reject chained reparse/symlink targets (e.g. approved target dir replaced by a junction/symlink).
        if is_reparse_or_symlink(target_path):
            return False
        final_target_real = os.path.realpath(target_path)
        final_link_real = os.path.realpath(full)
        resolved_norm = _norm_link_target(final_target_real)
        link_real_norm = _norm_link_target(final_link_real)
    except OSError:
        return False
    if direct_norm != expected_norm and resolved_norm != expected_norm:
        return False

    ident = (approved_identities or {}).get(clean_rel)
    expected_final_norm: str | None = None
    if isinstance(ident, Mapping):
        raw_ident_real = ident.get("target_realpath")
        if isinstance(raw_ident_real, str) and raw_ident_real.strip():
            expected_final_norm = _norm_link_target(raw_ident_real.strip())
    if expected_final_norm is None:
        expected_clean = _strip_extended_fs_prefix(expected_raw.strip())
        if os.path.isabs(expected_clean):
            expected_final_norm = expected_norm
        else:
            try:
                expected_final_norm = _norm_link_target(
                    os.path.normpath(os.path.join(os.path.realpath(full.parent), expected_clean))
                )
            except OSError:
                return False
    if not expected_final_norm or link_real_norm != expected_final_norm or resolved_norm != expected_final_norm:
        return False

    try:
        st_target = os.lstat(target_path)
        if stat.S_ISLNK(st_target.st_mode):
            return False
        st_link = os.stat(full)
        target_is_dir = stat.S_ISDIR(st_target.st_mode)
        link_is_dir = stat.S_ISDIR(st_link.st_mode)
        if link_is_dir != target_is_dir:
            return False
        if sys.platform == "win32":
            lstat_attrs = int(getattr(os.lstat(full), "st_file_attributes", 0))
            if bool(lstat_attrs & 0x10) != target_is_dir:
                return False
        if not os.path.samestat(st_link, st_target):
            return False
        if isinstance(ident, Mapping):
            req_dev = ident.get("target_dev")
            req_ino = ident.get("target_ino")
            req_is_dir = ident.get("target_is_dir")
            if (
                isinstance(req_dev, int)
                and not isinstance(req_dev, bool)
                and isinstance(req_ino, int)
                and not isinstance(req_ino, bool)
                and isinstance(req_is_dir, bool)
            ):
                if (
                    int(st_target.st_dev) != req_dev
                    or int(st_target.st_ino) != req_ino
                    or target_is_dir != req_is_dir
                ):
                    return False
                if (
                    int(st_link.st_dev) != req_dev
                    or int(st_link.st_ino) != req_ino
                    or link_is_dir != req_is_dir
                ):
                    return False
    except OSError:
        return False
    return True


def _clean_git_status_rel(rel: str) -> str:
    """Strip leading `./` from a Git `-z` path without mangling literal backslashes."""
    clean = rel
    while clean.startswith("./"):
        clean = clean[2:]
    return clean


def _write_git_diff(worktree: Path, patch_path: Path, *refs: str, index: Path | None = None) -> bool:
    patch_path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=patch_path.parent) as scratch:
        output = Path(scratch).resolve() / "diff"
        _git(worktree, "diff", *_DIFF_OPTIONS, f"--output={output}", *refs, "--", _PORTAL_EXCLUDE, index=index)
        output.replace(patch_path)
    return patch_path.stat().st_size > 0


def export_task_patch_git(
    task_wt: Path, base_commit: str, patch_path: Path, *, write_scope: list[str] | None = None,
    exclude_paths: tuple[str, ...] = (),
) -> bool:
    """Atomically export a byte-exact patch, including new/deleted files. Return whether it is nonempty."""
    if portal_violations(task_wt):
        raise WorkspaceSnapshotError("Unsafe self-check portal")
    if _git_revision(task_wt) != base_commit:
        raise ValueError(f"Task worktree HEAD differs from run base {base_commit}: {task_wt}")
    def in_scope(name: bytes) -> bool:
        path = os.fsdecode(name)
        return not is_portal_path(path) and path not in exclude_paths and _matches_scope(path, write_scope or [])

    # Preserve staged modes and explicitly added ignored files. All staging below uses the copy.
    with TemporaryDirectory() as scratch:
        index = Path(scratch).resolve() / "index"
        source = _git(task_wt, "rev-parse", "--path-format=absolute", "--git-path", "index").removesuffix(b"\n")
        shutil.copy2(os.fsdecode(source), index)
        pathspec = ("--pathspec-from-file=-", "--pathspec-file-nul")
        if write_scope or exclude_paths:
            staged = _git(task_wt, "diff", "--cached", "--name-only", "--no-renames", "-z", base_commit, index=index)
            outside = [name for name in staged.split(b"\0") if name and not in_scope(name)]
            if outside:
                _git(task_wt, "--literal-pathspecs", "restore", "--staged", f"--source={base_commit}", *pathspec,
                     index=index, stdin=b"\0".join(outside) + b"\0")
        excludes = [f"--exclude=/{name}" for name in _HYDRATION_DIRS]
        candidates = _git(task_wt, "ls-files", "-z", "--modified", "--others", "--exclude-standard", *excludes, index=index)
        selected = [name for name in candidates.split(b"\0") if name and in_scope(name)]
        if selected:
            _git(task_wt, "--literal-pathspecs", "add", "-A", *pathspec,
                 index=index, stdin=b"\0".join(selected) + b"\0")
        return _write_git_diff(task_wt, patch_path, "--cached", base_commit, index=index)


def _worker_artifacts(task: dict[str, Any], run_dir: Path) -> tuple[str, ...]:
    manifest = run_dir / "tasks" / task["task_id"] / f"a{task['attempt']}" / "hydration_manifest.json"
    copied = json.loads(manifest.read_text("utf-8")).get("copied_env_files", []) if manifest.is_file() else []
    return (".oh-bros-pool-busy", *copied)


def _sha256(path: Path) -> str | None:
    try:
        with path.open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()
    except FileNotFoundError:
        return None


def _hydration_manifest_allowed_reparse_targets(run_dir: Path) -> dict[str, str]:
    """Approved reparse-point relative paths mapped to normalized targets from `hydration_manifest.json`."""
    manifest = run_dir / "integration" / "hydration" / "hydration_manifest.json"
    try:
        if is_reparse_or_symlink(manifest) or not manifest.is_file():
            return {}
        data = json.loads(manifest.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(data, dict):
        return {}
    allowed: dict[str, str] = {}
    targets = data.get("allowed_reparse_targets")
    if isinstance(targets, dict):
        for raw_rel, raw_target in targets.items():
            if (
                isinstance(raw_rel, str)
                and raw_rel.strip()
                and isinstance(raw_target, str)
                and raw_target.strip()
            ):
                clean = _clean_relative_path(raw_rel.strip()).rstrip("/")
                norm_target = _norm_link_target(raw_target.strip())
                if clean and norm_target and not _has_dot_git_segment(clean):
                    allowed[clean] = norm_target
    entries = data.get("allowed_reparse")
    if isinstance(entries, list):
        for item in entries:
            if not isinstance(item, dict):
                continue
            raw_rel = item.get("rel_path")
            raw_target = item.get("normalized_target") or item.get("resolved_target")
            if (
                isinstance(raw_rel, str)
                and raw_rel.strip()
                and isinstance(raw_target, str)
                and raw_target.strip()
            ):
                clean = _clean_relative_path(raw_rel.strip()).rstrip("/")
                norm_target = _norm_link_target(raw_target.strip())
                if clean and norm_target and not _has_dot_git_segment(clean):
                    allowed.setdefault(clean, norm_target)
    return allowed


def _parse_reparse_identity(raw: object) -> dict[str, Any] | None:
    if not isinstance(raw, Mapping):
        return None
    raw_real = raw.get("target_realpath")
    raw_dev = raw.get("target_dev")
    raw_ino = raw.get("target_ino")
    raw_is_dir = raw.get("target_is_dir")
    if (
        not isinstance(raw_real, str)
        or not raw_real.strip()
        or not isinstance(raw_dev, int)
        or isinstance(raw_dev, bool)
        or not isinstance(raw_ino, int)
        or isinstance(raw_ino, bool)
        or not isinstance(raw_is_dir, bool)
    ):
        return None
    norm_real = _norm_link_target(raw_real.strip())
    if not norm_real:
        return None
    return {
        "target_realpath": norm_real,
        "target_dev": raw_dev,
        "target_ino": raw_ino,
        "target_is_dir": raw_is_dir,
    }


def _hydration_manifest_allowed_reparse_identities(run_dir: Path) -> dict[str, dict[str, Any]]:
    """Approved reparse-point target identities (`target_realpath`, `dev`, `ino`, `is_dir`) from manifest."""
    manifest = run_dir / "integration" / "hydration" / "hydration_manifest.json"
    try:
        if is_reparse_or_symlink(manifest) or not manifest.is_file():
            return {}
        data = json.loads(manifest.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(data, dict):
        return {}
    identities: dict[str, dict[str, Any]] = {}
    raw_map = data.get("allowed_reparse_target_identities")
    if isinstance(raw_map, dict):
        for raw_rel, raw_ident in raw_map.items():
            if not isinstance(raw_rel, str) or not raw_rel.strip():
                continue
            clean = _clean_relative_path(raw_rel.strip()).rstrip("/")
            parsed = _parse_reparse_identity(raw_ident)
            if clean and parsed is not None and not _has_dot_git_segment(clean):
                identities[clean] = parsed
    entries = data.get("allowed_reparse")
    if isinstance(entries, list):
        for item in entries:
            if not isinstance(item, dict):
                continue
            raw_rel = item.get("rel_path")
            if not isinstance(raw_rel, str) or not raw_rel.strip():
                continue
            clean = _clean_relative_path(raw_rel.strip()).rstrip("/")
            parsed = _parse_reparse_identity(item)
            if clean and parsed is not None and not _has_dot_git_segment(clean):
                identities.setdefault(clean, parsed)
    return identities


def _non_git_snapshot_symlinks(
    int_wt: Path,
    allowed_reparse: Mapping[str, str] | set[str],
    *,
    listed: set[str] | None = None,
    allowed_reparse_identities: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[str]:
    """Find symlinks/junctions (and unlisted `.git` dirs) inside a non-Git integration snapshot.

    `snapshot_directory_hashes` and `tree_fingerprint` ignore links and `.git` directories, so a
    symlink/junction (including one named `.git`, `.GIT`, `.venv`, or nested inside a real
    `node_modules/` / `.venv/`) or an unlisted `.git` directory inside `integration/snapshot`
    would otherwise be invisible to drift/state checks while letting verification read files that
    `apply_run_to_main` will never deliver.
    """
    found: list[str] = []
    if not int_wt.is_dir():
        return found
    approved_targets: dict[str, str] | None = None
    if isinstance(allowed_reparse, Mapping):
        approved_targets = {
            clean: _norm_link_target(target.strip())
            for raw, target in allowed_reparse.items()
            if (clean := _clean_relative_path(raw).rstrip("/"))
            and not _has_dot_git_segment(clean)
            and isinstance(target, str)
            and target.strip()
        }
        allowed: set[str] = set(approved_targets.keys())
    else:
        allowed = {
            clean
            for raw in allowed_reparse
            if (clean := _clean_relative_path(raw).rstrip("/")) and not _has_dot_git_segment(clean)
        }
    approved_identities: dict[str, Mapping[str, Any]] | None = None
    if allowed_reparse_identities:
        approved_identities = {
            clean: ident
            for raw, ident in allowed_reparse_identities.items()
            if (clean := _clean_relative_path(raw).rstrip("/"))
            and not _has_dot_git_segment(clean)
            and isinstance(ident, Mapping)
        }
    listed_clean = (
        {clean for raw in listed if (clean := _clean_relative_path(raw))}
        if listed is not None
        else None
    )

    def _is_link_exempt(clean_rel: str) -> bool:
        if approved_targets is not None:
            return _is_approved_reparse_link(int_wt, clean_rel, approved_targets, approved_identities)
        if clean_rel not in allowed or not _is_safe_repo_rel(clean_rel):
            return False
        try:
            return is_reparse_or_symlink(int_wt.joinpath(*clean_rel.split("/")))
        except OSError:
            return False

    def _link_issue_label(rel: str, clean_rel: str) -> str:
        if approved_targets is not None and clean_rel in approved_targets:
            return f"{rel} (symlink target mismatch)"
        return f"{rel} (symlink)"

    def _on_walk_error(exc: OSError) -> None:
        raw = exc.filename
        if isinstance(raw, (str, bytes)):
            try:
                rel_err = Path(os.fsdecode(raw)).relative_to(int_wt).as_posix()
            except ValueError:
                rel_err = os.fsdecode(raw)
        else:
            rel_err = "<walk-error>"
        clean_err = _clean_relative_path(rel_err).rstrip("/")
        # Fail closed on EVERY unreadable path (including inside real `.venv`/`node_modules`);
        # only skip if `clean_err` is itself a verified approved reparse link.
        if not _is_link_exempt(clean_err):
            found.append(f"{rel_err} (unreadable)")

    for dirpath, dirnames, filenames in os.walk(int_wt, followlinks=False, onerror=_on_walk_error):
        directory = Path(dirpath)
        for name in list(dirnames):
            full = directory / name
            rel = full.relative_to(int_wt).as_posix()
            clean_rel = _clean_relative_path(rel).rstrip("/")
            # Check reparse/symlink FIRST — before `.git` and without pruning real `node_modules`/`.venv`
            # so nested unauthorized symlinks/junctions inside hydrated directories are always caught.
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                dirnames.remove(name)
                if not _is_link_exempt(clean_rel):
                    found.append(f"{rel} (symlink)")
                continue
            if is_link:
                dirnames.remove(name)  # never descend into a redirected directory
                if not _is_link_exempt(clean_rel):
                    found.append(_link_issue_label(rel, clean_rel))
                continue
            if approved_targets is not None and clean_rel in approved_targets:
                # An approved reparse link was replaced by a regular directory.
                found.append(f"{rel} (symlink replaced)")
            if _is_dot_git_segment(name):
                dirnames.remove(name)
                if listed_clean is None or not any(
                    item == clean_rel or item.startswith(f"{clean_rel}/")
                    for item in listed_clean
                ):
                    found.append(f"{rel} (unlisted .git)")
                continue
        for name in filenames:
            full = directory / name
            rel = full.relative_to(int_wt).as_posix()
            clean_rel = _clean_relative_path(rel).rstrip("/")
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                if not _is_link_exempt(clean_rel):
                    found.append(f"{rel} (symlink)")
                continue
            if is_link:
                if not _is_link_exempt(clean_rel):
                    found.append(_link_issue_label(rel, clean_rel))
            elif approved_targets is not None and clean_rel in approved_targets:
                found.append(f"{rel} (symlink replaced)")
    if approved_targets is not None:
        for rel in sorted(approved_targets):
            if not _is_safe_repo_rel(rel) or not _is_approved_reparse_link(
                int_wt, rel, approved_targets, approved_identities
            ):
                if not any(
                    item.startswith(f"{rel} (")
                    for item in found
                ):
                    found.append(f"{rel} (symlink missing or mismatch)")
    return sorted(found)


def _integrated_changed_files(
    run_dir: Path, int_wt: Path, *, base_commit: str | None, strict: bool = False
) -> list[str]:
    if base_commit:
        try:
            raw = _git(int_wt, "diff", "--name-only", "--no-renames", "-z", base_commit, "HEAD", "--")
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            if strict:
                # Verification must never treat an unreadable diff as "no changed files" and skip
                # every path-triggered project check.
                raise RuntimeError(
                    "Unable to determine integrated changed files for path gates"
                ) from exc
            return []
        return sorted({os.fsdecode(name) for name in raw.split(b"\0") if name})
    manifest = run_dir / "integration" / "manifest.json"
    if manifest.is_file():
        try:
            parsed = json.loads(manifest.read_text(encoding="utf-8"))
            files = parsed.get("files") if isinstance(parsed, dict) else None
            if not isinstance(files, dict):
                raise ValueError("integration manifest has no 'files' map")
            return sorted(
                str(k).replace("\\", "/") if sys.platform == "win32" else str(k) for k in files
            )
        except (OSError, ValueError) as exc:
            if strict:
                # Fail closed on a corrupt/unreadable manifest: treating it as "no changed files"
                # would skip every path-gated check while still reporting a passing proof.
                raise RuntimeError(
                    "Unable to determine integrated changed files from the integration manifest"
                ) from exc
            return []
    return []


def _integration_state_id(run_dir: Path, integration_worktree: Path, *, git: bool) -> str:
    """Identify the verified integration tree: Git HEAD of the integration worktree, else manifest +
    full snapshot content hash (so unlisted/baseline drift changes the proof identity)."""
    try:
        if git:
            return f"git:{_git_revision(integration_worktree)}"
        manifest = run_dir / "integration" / "manifest.json"
        manifest_digest = _sha256(manifest) or "missing"
        snapshot_digest = tree_fingerprint(integration_worktree)
        state = f"manifest-sha256:{manifest_digest}:tree-sha256:{snapshot_digest}"
        if (
            _integration_dir_reparse_error(run_dir) is None
            and not is_reparse_or_symlink(integration_worktree)
        ):
            links = _non_git_snapshot_symlinks(
                integration_worktree,
                _hydration_manifest_allowed_reparse_targets(run_dir),
                allowed_reparse_identities=_hydration_manifest_allowed_reparse_identities(run_dir),
            )
            if links:
                link_hash = hashlib.sha256()
                for entry in links:
                    target = ""
                    for suffix in (" (symlink)", " (symlink target mismatch)"):
                        if entry.endswith(suffix):
                            rel = entry.removesuffix(suffix)
                            try:
                                target = (
                                    _readlink_or_marker(integration_worktree.joinpath(*rel.split("/")))
                                    or ""
                                )
                            except OSError:
                                target = "<error>"
                            break
                    link_hash.update(entry.encode("utf-8", "surrogateescape"))
                    link_hash.update(b"\0")
                    link_hash.update(target.encode("utf-8", "surrogateescape"))
                    link_hash.update(b"\0")
                return f"{state}:links-sha256:{link_hash.hexdigest()}"
        return state
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return "unknown"


ENV_MANAGED_DIRS = frozenset({".git", ".venv", "node_modules", ".oh-bros-cargo-target"})


def tree_fingerprint(root: Path) -> str:
    """Content fingerprint of a non-Git tree (hydration-managed dirs and links excluded)."""
    if portal_violations(root):
        raise WorkspaceSnapshotError("Unsafe self-check portal")
    hasher = hashlib.sha256()
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dp = Path(dirpath)
        dirnames[:] = sorted(
            d for d in dirnames
            if d not in ENV_MANAGED_DIRS and d not in ("__pycache__", ".pytest_cache")
            and not (dp == root and is_portal_path(d))
            and not is_reparse_or_symlink(dp / d)
        )
        for f in sorted(filenames):
            full = dp / f
            if (dp == root and is_portal_path(f)) or is_reparse_or_symlink(full) or f.endswith((".pyc", ".pyo")):
                continue
            try:
                digest = hashlib.sha256(full.read_bytes()).hexdigest()
            except OSError:
                digest = "<unreadable>"
            hasher.update(full.relative_to(root).as_posix().encode("utf-8"))
            hasher.update(b"\0" + digest.encode("ascii") + b"\n")
    return hasher.hexdigest()[:24]
