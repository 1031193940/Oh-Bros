"""Cross-platform workspace isolation (Git worktrees + non-Git snapshots + scope/reparse guard)."""

from __future__ import annotations

import difflib
import errno
import fnmatch
import hashlib
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from oh_bros.paths import OhBrosPaths, resolve_worktree_root
from oh_bros.storage.artifacts import write_bytes_atomic
from oh_bros.workspace.perforce import P4WorkspaceInfo, detect_p4_repo, detect_p4_workspace
from oh_bros.workspace.scope_lock import (
    _fold,
    _glob_can_extend,
    _is_glob,
    _pattern_base,
    normalize_pattern,
    path_matches_any,
    path_matches_pattern,
)

IS_WINDOWS = sys.platform == "win32"
_CREATE_NO_WINDOW = 0x08000000 if IS_WINDOWS else 0

DEFAULT_MAX_SNAPSHOT_BYTES = 2 * 1024 * 1024 * 1024  # 2 GiB
DEFAULT_MAX_SNAPSHOT_FILES = 50_000
DEFAULT_MIN_FREE_BYTES = 512 * 1024 * 1024  # 512 MiB


class WorkspaceSnapshotError(RuntimeError):
    """Raised when a non-Git directory snapshot exceeds safety limits or runs out of disk space."""


def _is_disk_full_error(exc: OSError) -> bool:
    """POSIX ENOSPC/EDQUOT or Windows ERROR_HANDLE_DISK_FULL(39) / ERROR_DISK_FULL(112) / 1295."""
    if exc.errno in {errno.ENOSPC, getattr(errno, "EDQUOT", None)} - {None}:
        return True
    return getattr(exc, "winerror", None) in (39, 112, 1295)


def _env_int(name: str, default: int, *, minimum: int = 1) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        val = int(raw.strip())
    except ValueError:
        return default
    return val if val >= minimum else default


def _same_or_contains_root(work_dir: Path, project_root: Path) -> bool:
    """True when the two roots are identical or EITHER contains the other (fail-closed on OSError)."""
    try:
        w = Path(os.path.normcase(os.path.realpath(os.path.abspath(os.fspath(work_dir)))))
        p = Path(os.path.normcase(os.path.realpath(os.path.abspath(os.fspath(project_root)))))
    except OSError:
        return True
    if w == p:
        return True
    try:
        p.relative_to(w)
        return True
    except ValueError:
        pass
    except OSError:
        return True
    try:
        w.relative_to(p)
        return True
    except ValueError:
        return False
    except OSError:
        return True


def _run_git(cwd: Path, args: list[str], timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
    # Capture raw bytes and decode explicitly: `text=True` uses universal newlines, which would
    # translate a bare `\r` embedded inside a diff body line into `\n` and split hunk lines.
    # Pin `core.hooksPath` to devnull unless already set so repo hooks (e.g. `post-checkout`
    # on `worktree add` or `checkout`) never execute during Hub-managed workspace operations.
    hooks_opt = ["-c", f"core.hooksPath={os.devnull}"]
    cmd = ["git", *args] if args[:2] == hooks_opt else ["git", *hooks_opt, *args]
    if sys.platform == "win32":
        raw = subprocess.run(
            cmd,
            cwd=str(cwd),
            capture_output=True,
            timeout=timeout,
            creationflags=_CREATE_NO_WINDOW,
        )
    else:
        raw = subprocess.run(
            cmd,
            cwd=str(cwd),
            capture_output=True,
            timeout=timeout,
        )
    return subprocess.CompletedProcess(
        args=raw.args,
        returncode=raw.returncode,
        stdout=(raw.stdout or b"").decode("utf-8", errors="replace"),
        stderr=(raw.stderr or b"").decode("utf-8", errors="replace"),
    )


def detect_git_repo(project_root: Path) -> tuple[bool, Path | None, str | None]:
    """Return `(is_git, toplevel_path, head_commit_or_none)`."""
    if not project_root.exists():
        return False, None, None
    res = _run_git(project_root, ["rev-parse", "--show-toplevel"])
    if res.returncode != 0:
        return False, None, None
    top = Path(res.stdout.strip())
    head_res = _run_git(top, ["rev-parse", "HEAD"])
    head = head_res.stdout.strip() if head_res.returncode == 0 else None
    return True, top, head


_FILE_ATTRIBUTE_REPARSE_POINT = 0x0400


def is_reparse_or_symlink(path: Path) -> bool:
    """Detect symlinks and Windows NTFS junctions/reparse points without following them."""
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return False
    if stat.S_ISLNK(st.st_mode):
        return True
    if IS_WINDOWS:
        attrs = getattr(st, "st_file_attributes", 0)
        if attrs & _FILE_ATTRIBUTE_REPARSE_POINT:
            return True
    return False


# Tests model links/walk errors by monkeypatching `is_reparse_or_symlink` or `os.walk`; keep those hooks
# working while the production path classifies entries straight from `os.scandir` metadata.
_IS_REPARSE_OR_SYMLINK_IMPL = is_reparse_or_symlink
_OS_WALK_IMPL = os.walk


def _win32_final_path_for_fd(fd: int) -> str | None:
    """Resolve the actual NT canonical path for an open Windows file descriptor."""
    if sys.platform != "win32":
        return None
    import ctypes
    import msvcrt
    from ctypes import wintypes

    try:
        handle = msvcrt.get_osfhandle(fd)
    except OSError:
        return None
    if handle in (-1, 0):
        return None
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    get_final = kernel32.GetFinalPathNameByHandleW
    get_final.argtypes = [wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD]
    get_final.restype = wintypes.DWORD
    buf_len = 512
    while True:
        buf = ctypes.create_unicode_buffer(buf_len)
        res = int(get_final(wintypes.HANDLE(handle), buf, buf_len, 0))
        if res == 0:
            return None
        if res < buf_len:
            raw_path = buf.value
            break
        if res > 65536:
            return None
        buf_len = res + 1
    if raw_path[:8].upper() == "\\\\?\\UNC\\":
        return "\\\\" + raw_path[8:]
    if raw_path.startswith("\\\\?\\"):
        return raw_path[4:]
    return raw_path


def _sha256_regular_file_nofollow(path: Path, root_resolved: Path) -> str:
    """Hash a regular file through a descriptor-bound safe open (never check-then-open).

    POSIX uses `O_NOFOLLOW` + `O_NONBLOCK` and `fstat`; Windows proves the open handle's final NT
    path is contained in `root_resolved` and that `fstat(fd)` matches `lstat(path)`.
    """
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
        while chunk := os.read(fd, 1024 * 1024):
            digest.update(chunk)
        return digest.hexdigest()
    finally:
        os.close(fd)


_ENV_MANAGED_DIRS = frozenset({".venv", "node_modules", ".oh-bros-cargo-target"})
_SNAPSHOT_SKIP_TOP = (".git", ".venv", "node_modules", ".oh-bros-cargo-target", "__pycache__")
_SECRET_SUFFIXES = (".pem", ".key")


def _norm_link_target(target: str) -> str:
    """Normalize symlink/junction target strings across Windows prefixes, slashes, and case."""
    s = target
    if IS_WINDOWS:
        low = s.lower()
        if low.startswith(("\\\\?\\unc\\", "\\??\\unc\\", "//?/unc/", "/??/unc/")):
            s = "//" + s[8:]
        elif s.startswith(("\\\\?\\", "\\??\\", "//?/", "/??/")):
            s = s[4:]
        s = s.replace("\\", "/")
    if s.endswith("/") and s not in ("/", "//") and not (len(s) == 3 and s[1:] == ":/"):
        s = s.rstrip("/")
    if IS_WINDOWS:
        s = s.casefold()
    return s


def _strip_extended_fs_prefix(target: str) -> str:
    """Convert Windows extended-length link target prefixes to an OS-resolvable path."""
    low = target.lower()
    if low.startswith(("\\\\?\\unc\\", "\\??\\unc\\")):
        return "\\\\" + target[8:]
    if low.startswith(("//?/unc/", "/??/unc/")):
        return "//" + target[8:]
    if target.startswith(("\\\\?\\", "\\??\\", "//?/", "/??/")):
        return target[4:]
    return target


def _strictly_inside_root(candidate: str, root_real: str) -> bool:
    try:
        resolved = os.path.realpath(candidate)
        c = os.path.normcase(resolved)
        r = os.path.normcase(root_real)
        return os.path.commonpath([c, r]) == r and c != r
    except (OSError, ValueError):
        return False


def _link_resolves_strictly_inside(full: Path, root_real: str) -> bool:
    """Return True iff the link target (even if dangling) resolves strictly inside `root_real`."""
    try:
        raw_target = os.readlink(full)
    except OSError:
        return False
    clean_target = _strip_extended_fs_prefix(raw_target)
    candidate = clean_target if os.path.isabs(clean_target) else os.path.join(str(full.parent), clean_target)
    if not _strictly_inside_root(candidate, root_real):
        return False
    return _strictly_inside_root(str(full), root_real)


def _capture_link_target_identity(full: Path) -> dict[str, Any] | None:
    """Capture the live final target identity of a link, failing closed on missing/symlinked targets."""
    try:
        real_str = os.path.realpath(full)
        real_path = Path(real_str)
        if is_reparse_or_symlink(real_path):
            return None
        st = os.lstat(real_path)
        if stat.S_ISLNK(st.st_mode):
            return None
    except OSError:
        return None
    norm_real = _norm_link_target(real_str)
    if not norm_real:
        return None
    return {
        "target_realpath": norm_real,
        "target_dev": int(st.st_dev),
        "target_ino": int(st.st_ino),
        "target_is_dir": bool(stat.S_ISDIR(st.st_mode)),
    }


def _link_identity_matches(full: Path, expected: dict[str, Any]) -> bool:
    actual = _capture_link_target_identity(full)
    keys = ("target_realpath", "target_dev", "target_ino", "target_is_dir")
    return actual is not None and all(actual[key] == expected.get(key) for key in keys)


def _is_link_allowed(
    full: Path,
    rel: str,
    *,
    root_real: str,
    allowed_rel: set[str],
    norm_targets: dict[str, str] | None,
    allowed_identities: dict[str, dict[str, Any]] | None,
    inside_real_env: bool,
) -> bool:
    expected_identity = allowed_identities.get(rel) if allowed_identities is not None else None
    # Strict precedence: if `rel` has an expected target, it MUST match (never fall back to `allowed_rel`).
    if norm_targets is not None and rel in norm_targets:
        try:
            actual = os.readlink(full)
        except OSError:
            return False
        if _norm_link_target(actual) != norm_targets[rel]:
            return False
        allowed = True
    elif inside_real_env:
        # Links INSIDE a real env dir are allowed ONLY via matching `allowed_targets` (checked above)
        # OR (`allowed_targets is None` AND resolved realpath stays strictly inside `root`), never `allowed_rel`.
        allowed = norm_targets is None and _link_resolves_strictly_inside(full, root_real)
    else:
        allowed = rel in allowed_rel
    if not allowed:
        return False
    return expected_identity is None or _link_identity_matches(full, expected_identity)


def scan_reparse_points(
    root: Path,
    allowed_rel_paths: set[str] | None = None,
    *,
    allowed_targets: dict[str, str] | None = None,
    allowed_identities: dict[str, dict[str, Any]] | None = None,
) -> list[str]:
    """Walk `root` without following links and report any unauthorized symlinks/junctions.

    Every directory is read with one `os.scandir` pass; each entry is classified from
    `DirEntry.stat(follow_symlinks=False)` (symlink bit or Windows `FILE_ATTRIBUTE_REPARSE_POINT`)
    instead of an extra `os.lstat`/`Path` call per entry.
    """
    allowed_rel = {p.replace("\\", "/").lstrip("/") for p in (allowed_rel_paths or set())}
    norm_targets: dict[str, str] | None = (
        {k.replace("\\", "/").lstrip("/"): _norm_link_target(v) for k, v in allowed_targets.items()}
        if allowed_targets is not None
        else None
    )
    norm_identities: dict[str, dict[str, Any]] | None = (
        {k.replace("\\", "/").lstrip("/"): v for k, v in allowed_identities.items()}
        if allowed_identities is not None
        else None
    )
    violations: list[str] = []
    try:
        os.lstat(root)
    except FileNotFoundError:
        return violations

    root_real = os.path.realpath(root)
    if os.walk is not _OS_WALK_IMPL:
        def _fail_walk(err: OSError) -> None:
            raise err

        for dirpath, dirnames, filenames in os.walk(root, topdown=True, onerror=_fail_walk, followlinks=False):
            dp = Path(dirpath)
            rel_parts = () if dp == root else dp.relative_to(root).parts
            keep_dirs: list[str] = []
            for d in list(dirnames):
                full = dp / d
                is_link = is_reparse_or_symlink(full)
                if d == ".git" and not is_link:
                    continue
                rel = "/".join((*rel_parts, d))
                if is_link:
                    if not _is_link_allowed(
                        full, rel, root_real=root_real, allowed_rel=allowed_rel,
                        norm_targets=norm_targets, allowed_identities=norm_identities,
                        inside_real_env=any(part in _ENV_MANAGED_DIRS for part in rel_parts),
                    ):
                        violations.append(rel)
                    continue
                keep_dirs.append(d)
            dirnames[:] = keep_dirs
            for fn in filenames:
                full = dp / fn
                if is_reparse_or_symlink(full):
                    rel = "/".join((*rel_parts, fn))
                    if not _is_link_allowed(
                        full, rel, root_real=root_real, allowed_rel=allowed_rel,
                        norm_targets=norm_targets, allowed_identities=norm_identities,
                        inside_real_env=any(part in _ENV_MANAGED_DIRS for part in rel_parts),
                    ):
                        violations.append(rel)
        return sorted(violations)

    patched_detector = is_reparse_or_symlink is not _IS_REPARSE_OR_SYMLINK_IMPL

    def _entry_is_link(de: os.DirEntry[str], st: os.stat_result) -> bool:
        if de.is_symlink() or stat.S_ISLNK(st.st_mode):
            return True
        if IS_WINDOWS and (getattr(st, "st_file_attributes", 0) & _FILE_ATTRIBUTE_REPARSE_POINT):
            return True
        # Test-only compatibility hook: honour an explicitly monkeypatched detector.
        return patched_detector and is_reparse_or_symlink(Path(de.path))

    pending: list[tuple[Path, tuple[str, ...]]] = [(root, ())]
    while pending:
        dp, rel_parts = pending.pop()
        with os.scandir(dp) as scanner:
            entries = sorted(scanner, key=lambda e: e.name)
        for de in entries:
            try:
                st = de.stat(follow_symlinks=False)
            except FileNotFoundError:
                continue  # raced with a deletion: same as the old lstat-based detector
            is_link = _entry_is_link(de, st)
            if de.name == ".git" and not is_link and stat.S_ISDIR(st.st_mode):
                continue  # `.git` directories are never part of the candidate tree (matches os.walk skip)
            rel = "/".join((*rel_parts, de.name))
            if is_link:
                full = Path(de.path)
                inside_real_env = any(part in _ENV_MANAGED_DIRS for part in rel_parts)
                if not _is_link_allowed(
                    full,
                    rel,
                    root_real=root_real,
                    allowed_rel=allowed_rel,
                    norm_targets=norm_targets,
                    allowed_identities=norm_identities,
                    inside_real_env=inside_real_env,
                ):
                    violations.append(rel)
                continue  # never descend through a link/reparse point
            if stat.S_ISDIR(st.st_mode):
                pending.append((Path(de.path), (*rel_parts, de.name)))
    return sorted(violations)


_WHOLE_REPO_PATHS = frozenset({"*", "**", "**/*"})
_P4_REEXPORTS = (P4WorkspaceInfo, detect_p4_repo, detect_p4_workspace)


def _paths_unbounded(paths: Sequence[str] | None) -> bool:
    return (not paths) or any(normalize_pattern(p) in _WHOLE_REPO_PATHS for p in paths)


def _paths_all_concrete(paths: Sequence[str]) -> bool:
    return all(not _is_glob(normalize_pattern(p)) for p in paths)


def _dir_could_match_paths(rel_dir: str, patterns: Sequence[str]) -> bool:
    if not rel_dir:
        return True
    folded_dir = _fold(rel_dir.replace("\\", "/").strip("/"))
    for raw in patterns:
        base, directory = _pattern_base(_fold(normalize_pattern(raw)))
        if base in _WHOLE_REPO_PATHS:
            return True
        if not _is_glob(base):
            if directory and (folded_dir == base or folded_dir.startswith(base + "/") or base.startswith(folded_dir + "/")):
                return True
            if not directory and base.startswith(folded_dir + "/"):
                return True
            continue
        if directory and path_matches_pattern(rel_dir, raw):
            return True
        if _glob_can_extend(base, folded_dir + "/"):
            return True
    return False


def _win_true_name(path: Path) -> str | None:
    """Return the on-disk leaf name without listing sibling directory entries."""
    if sys.platform != "win32":
        return path.name
    import ctypes
    from ctypes import wintypes

    class _FindData(ctypes.Structure):
        _fields_ = [
            ("dwFileAttributes", wintypes.DWORD),
            ("ftCreationTime", wintypes.FILETIME),
            ("ftLastAccessTime", wintypes.FILETIME),
            ("ftLastWriteTime", wintypes.FILETIME),
            ("nFileSizeHigh", wintypes.DWORD),
            ("nFileSizeLow", wintypes.DWORD),
            ("dwReserved0", wintypes.DWORD),
            ("dwReserved1", wintypes.DWORD),
            ("cFileName", wintypes.WCHAR * 260),
            ("cAlternateFileName", wintypes.WCHAR * 14),
        ]

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.FindFirstFileW.argtypes = [wintypes.LPCWSTR, ctypes.POINTER(_FindData)]
    kernel32.FindFirstFileW.restype = wintypes.HANDLE
    kernel32.FindClose.argtypes = [wintypes.HANDLE]
    data = _FindData()
    handle = kernel32.FindFirstFileW(str(path), ctypes.byref(data))
    if handle in (None, 0, wintypes.HANDLE(-1).value):
        return None
    try:
        return data.cFileName or path.name
    finally:
        kernel32.FindClose(handle)


def _true_child_name(parent: Path, name: str) -> str | None:
    if "\0" in name:
        return None
    try:
        candidate = parent / name
        os.lstat(candidate)
    except (OSError, ValueError):
        return None
    if not IS_WINDOWS:
        return name
    return _win_true_name(candidate) or name


def _ondisk_parts(root: Path, rel: str) -> list[str] | None:
    parts = [p for p in rel.replace("\\", "/").split("/") if p not in ("", ".")]
    if not parts or any(p == ".." or "\0" in p for p in parts):
        return None
    cur, actual = root, []
    for i, part in enumerate(parts):
        match = _true_child_name(cur, part)
        if match is None:
            return None
        actual.append(match)
        cur = cur / match
        if i < len(parts) - 1:
            if match in _SNAPSHOT_SKIP_TOP or is_reparse_or_symlink(cur):
                return None
            try:
                if not stat.S_ISDIR(os.lstat(cur).st_mode):
                    return None
            except OSError:
                return None
    return actual


def _snapshot_directory_hashes_fd(root_fd: int, *, paths: Sequence[str] | None = None) -> dict[str, str]:
    """Hash every regular file reachable from ``root_fd`` without re-resolving any path.

    POSIX-only: every ``listdir``/``lstat``/``open`` is relative to an already-open directory
    descriptor, so renaming or replacing the snapshot root after ``root_fd`` was opened cannot drop
    files from the result or redirect a read outside the originally enumerated tree.

    The walk is iterative and opens one directory component at a time, so it never holds more than
    a small constant number of descriptors regardless of tree depth and cannot raise
    ``RecursionError``.  Descriptor exhaustion (``EMFILE``/``ENFILE``) is re-raised instead of
    silently returning a partial snapshot.
    """
    hashes: dict[str, str] = {}
    cloexec = getattr(os, "O_CLOEXEC", 0)
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    directory = getattr(os, "O_DIRECTORY", 0)
    dir_flags = os.O_RDONLY | directory | nofollow | cloexec
    file_flags = os.O_RDONLY | nofollow | getattr(os, "O_NONBLOCK", 0) | cloexec

    def open_prefix(prefix: tuple[str, ...]) -> int | None:
        """Open ``prefix`` beneath ``root_fd``; close each intermediate parent immediately."""
        current = root_fd
        for name in prefix:
            try:
                child = os.open(name, dir_flags, dir_fd=current)
            except OSError as error:
                if current != root_fd:
                    os.close(current)
                if error.errno in (errno.EMFILE, errno.ENFILE):
                    raise
                return None
            if current != root_fd:
                os.close(current)
            current = child
        return current

    unbounded = _paths_unbounded(paths)
    patterns = [] if unbounded or paths is None else list(paths)
    concrete = (not unbounded) and _paths_all_concrete(patterns)

    def hash_file(dir_fd: int, name: str, rel: str) -> None:
        fd: int | None = None
        try:
            fd = os.open(name, file_flags, dir_fd=dir_fd)
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                hashes[rel] = "<unreadable>"
                return
            digest = hashlib.sha256()
            while chunk := os.read(fd, 1024 * 1024):
                digest.update(chunk)
            hashes[rel] = digest.hexdigest()
        except OSError as error:
            if error.errno in (errno.EMFILE, errno.ENFILE):
                raise
            hashes[rel] = "<unreadable>"
        finally:
            if fd is not None:
                os.close(fd)

    pending: list[tuple[str, ...]] = [()]
    file_targets: list[tuple[str, ...]] = []
    if concrete:
        pending = []
        seen_dirs: set[tuple[str, ...]] = set()
        for raw in patterns:
            base, directory = _pattern_base(normalize_pattern(raw))
            parts = tuple(p for p in base.split("/") if p)
            if (
                not parts
                or any(p in (".", "..") or "\\" in p or "\0" in p for p in parts)
                or any(p in _SNAPSHOT_SKIP_TOP for p in parts[:-1])
            ):
                continue
            parent = open_prefix(parts[:-1]) if parts[:-1] else root_fd
            is_dir = False
            if parent is not None:
                try:
                    is_dir = stat.S_ISDIR(os.lstat(parts[-1], dir_fd=parent).st_mode)
                except OSError as error:
                    if error.errno in (errno.EMFILE, errno.ENFILE):
                        raise
                finally:
                    if parent != root_fd:
                        os.close(parent)
            if directory and is_dir:
                if parts[-1] in _SNAPSHOT_SKIP_TOP:
                    continue
                if parts not in seen_dirs and not any(parts[: len(d)] == d for d in seen_dirs):
                    seen_dirs.add(parts)
                    pending.append(parts)
            else:
                file_targets.append(parts)
        pending = [p for p in pending if not any(p[: len(d)] == d and p != d for d in seen_dirs)]
        file_targets = [p for p in file_targets if not any(p[: len(d)] == d for d in seen_dirs)]
    while pending:
        prefix = pending.pop()
        dir_fd = open_prefix(prefix) if prefix else root_fd
        if dir_fd is None:
            continue
        subdirs: list[tuple[str, ...]] = []
        try:
            try:
                names = sorted(os.listdir(dir_fd))
            except OSError as error:
                if error.errno in (errno.EMFILE, errno.ENFILE):
                    raise
                names = []
            for name in names:
                try:
                    st = os.lstat(name, dir_fd=dir_fd)
                except OSError as error:
                    if error.errno in (errno.EMFILE, errno.ENFILE):
                        raise
                    continue
                if stat.S_ISLNK(st.st_mode):
                    continue
                if stat.S_ISDIR(st.st_mode):
                    # Prune skipped directories only after lstat: a *regular file* named `.git`
                    # (for example `pkg/.git`) must still be hashed, exactly like `os.walk`.
                    child = (*prefix, name)
                    if name not in _SNAPSHOT_SKIP_TOP and (
                        unbounded or _dir_could_match_paths("/".join(child), patterns)
                    ):
                        subdirs.append(child)
                elif stat.S_ISREG(st.st_mode):
                    rel = "/".join((*prefix, name))
                    if not unbounded and not path_matches_any(rel, patterns):
                        continue
                    hash_file(dir_fd, name, rel)
        finally:
            if dir_fd != root_fd:
                os.close(dir_fd)
            pending.extend(reversed(subdirs))
    for parts in file_targets:
        parent = open_prefix(parts[:-1]) if parts[:-1] else root_fd
        if parent is None:
            continue
        try:
            try:
                st = os.lstat(parts[-1], dir_fd=parent)
            except OSError as error:
                if error.errno in (errno.EMFILE, errno.ENFILE):
                    raise
                continue
            rel = "/".join(parts)
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode) or not path_matches_any(rel, patterns):
                continue
            hash_file(parent, parts[-1], rel)
        finally:
            if parent != root_fd:
                os.close(parent)
    return hashes


def snapshot_directory_hashes(root: Path, *, paths: Sequence[str] | None = None) -> dict[str, str]:
    """Capture SHA-256 hashes of all regular files in `root` (ignoring env/VCS dirs, not following links)."""
    hashes: dict[str, str] = {}
    if not root.exists():
        return hashes
    try:
        root_resolved = root.resolve()
    except OSError:
        root_resolved = root
    unbounded = _paths_unbounded(paths)
    patterns = [] if unbounded or paths is None else list(paths)
    if sys.platform != "win32":
        # Bind every read to the directory we actually enumerated; never re-resolve the path.
        root_fd = os.open(
            str(root),
            os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_CLOEXEC", 0),
        )
        try:
            return _snapshot_directory_hashes_fd(root_fd, paths=paths)
        finally:
            os.close(root_fd)
    if (not unbounded) and _paths_all_concrete(patterns):
        walked: list[str] = []
        for raw in patterns:
            base, directory = _pattern_base(normalize_pattern(raw))
            if "\0" in base:
                continue
            actual = _ondisk_parts(root, base)
            if actual is None:
                continue
            rel_base = "/".join(actual)
            full = root.joinpath(*actual)
            try:
                target_is_dir = stat.S_ISDIR(os.lstat(full).st_mode)
            except OSError:
                continue
            if directory and target_is_dir:
                if any(rel_base == w or rel_base.startswith(w + "/") for w in walked):
                    continue
                if actual[-1] in _SNAPSHOT_SKIP_TOP or is_reparse_or_symlink(full):
                    continue
                walked.append(rel_base)
                for dirpath, dirnames, filenames in os.walk(full, followlinks=False):
                    dp = Path(dirpath)
                    for d in list(dirnames):
                        if d in _SNAPSHOT_SKIP_TOP or is_reparse_or_symlink(dp / d):
                            dirnames.remove(d)
                    for f in filenames:
                        item = dp / f
                        rel = item.relative_to(root).as_posix()
                        if not path_matches_any(rel, patterns):
                            continue
                        if is_reparse_or_symlink(item):
                            continue
                        try:
                            hashes[rel] = _sha256_regular_file_nofollow(item, root_resolved)
                        except OSError:
                            hashes[rel] = "<unreadable>"
            else:
                if any(rel_base == w or rel_base.startswith(w + "/") for w in walked):
                    continue
                if not path_matches_any(rel_base, patterns) or is_reparse_or_symlink(full):
                    continue
                try:
                    if not stat.S_ISREG(os.lstat(full).st_mode):
                        continue
                except OSError:
                    continue
                try:
                    hashes[rel_base] = _sha256_regular_file_nofollow(full, root_resolved)
                except OSError:
                    hashes[rel_base] = "<unreadable>"
        return hashes
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dp = Path(dirpath)
        rel_dir = "" if dp == root else dp.relative_to(root).as_posix()
        for d in list(dirnames):
            child = d if not rel_dir else f"{rel_dir}/{d}"
            if d in _SNAPSHOT_SKIP_TOP or is_reparse_or_symlink(dp / d) or (
                (not unbounded) and not _dir_could_match_paths(child, patterns)
            ):
                dirnames.remove(d)
        for f in filenames:
            full = dp / f
            rel = full.relative_to(root).as_posix()
            if not unbounded and not path_matches_any(rel, patterns):
                continue
            if is_reparse_or_symlink(full):
                continue
            try:
                hashes[rel] = _sha256_regular_file_nofollow(full, root_resolved)
            except OSError:
                hashes[rel] = "<unreadable>"
    return hashes


def _same_path(a: Path, b: Path) -> bool:
    try:
        return os.path.normcase(os.path.realpath(a)) == os.path.normcase(os.path.realpath(b))
    except OSError:
        return os.path.normcase(os.path.abspath(a)) == os.path.normcase(os.path.abspath(b))


@contextmanager
def _exclusive_publish_lock(lock_path: Path, *, timeout_s: float = 2.0) -> Iterator[bool]:
    """Acquire a short-lived cross-platform exclusive lock file via O_CREAT|O_EXCL."""
    deadline = time.monotonic() + timeout_s
    fd: int | None = None
    while True:
        try:
            fd = os.open(str(lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            break
        except FileExistsError:
            if time.monotonic() >= deadline:
                break
            time.sleep(0.01)
    try:
        yield fd is not None
    finally:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
            try:
                os.unlink(lock_path)
            except OSError:
                pass


@dataclass
class PreparedWorkspace:
    mode: str  # git_worktree | dir_snapshot | direct
    work_dir: Path
    project_root: Path
    base_commit: str | None = None
    disposable: bool = False
    baseline_hashes: dict[str, str] = field(default_factory=dict)
    allowed_reparse: set[str] = field(default_factory=set)
    allowed_reparse_targets: dict[str, str] = field(default_factory=dict)
    allowed_reparse_target_identities: dict[str, dict[str, Any]] = field(default_factory=dict)
    baseline_dir: Path | None = None
    owns_baseline_dir: bool = False
    readonly_manifest: Path | None = None


@dataclass
class WorkspaceObservation:
    diff_files: list[str] = field(default_factory=list)
    untracked_files: list[str] = field(default_factory=list)
    added_lines: int = 0
    removed_lines: int = 0
    diff_text: str = ""
    head_moved: bool = False
    reparse_violations: list[str] = field(default_factory=list)
    scope_violations: list[str] = field(default_factory=list)
    diff_sha256: str = ""


def prepare_direct_workspace(project_root: Path) -> PreparedWorkspace:
    """Return a zero-copy direct read-only workspace pointing at `project_root` (`disposable=False`)."""
    return PreparedWorkspace(
        mode="direct",
        work_dir=project_root,
        project_root=project_root,
        base_commit=None,
        disposable=False,
    )


def _normalize_excludes(extra_excludes: Iterable[str] | None) -> tuple[str, ...]:
    if not extra_excludes:
        return ()
    cleaned: list[str] = []
    for raw in extra_excludes:
        pat = str(raw).replace("\\", "/").strip()
        while pat.startswith("./"):
            pat = pat[2:]
        pat = pat.strip("/")
        if pat:
            cleaned.append(pat)
    return tuple(cleaned)


def _is_excluded(name: str, rel_posix: str, extra_patterns: tuple[str, ...], *, is_top: bool) -> bool:
    name_cmp = name.casefold() if IS_WINDOWS else name
    rel_cmp = rel_posix.casefold() if IS_WINDOWS else rel_posix
    if is_top and name_cmp in _SNAPSHOT_SKIP_TOP:
        return True
    if name_cmp == "__pycache__" or is_secret_filename(name):
        return True
    for pat in extra_patterns:
        pat_cmp = pat.casefold() if IS_WINDOWS else pat
        if "/" in pat:
            if (
                path_matches_pattern(rel_posix, pat)
                or rel_cmp == pat_cmp
                or rel_cmp.startswith(pat_cmp + "/")
            ):
                return True
        elif (
            fnmatch.fnmatch(name_cmp, pat_cmp)
            or name_cmp == pat_cmp
            or path_matches_pattern(rel_posix, pat)
        ):
            return True
    return False


def _nearest_existing_dir(path: Path) -> Path:
    cur = Path(os.path.abspath(os.fspath(path)))
    while not cur.exists() and cur.parent != cur:
        cur = cur.parent
    return cur


def preflight_snapshot_budget(
    source: Path,
    dest_parent: Path,
    *,
    extra_excludes: Iterable[str] | None = None,
    max_bytes: int | None = None,
    max_files: int | None = None,
    min_free_bytes: int | None = None,
    copies: int = 1,
) -> tuple[int, int]:
    """Fail-fast check before copying a non-Git tree: enforces file count, byte size, and free disk space.

    Returns `(total_files, total_bytes)` on success, or raises `WorkspaceSnapshotError` as soon as a limit is hit.
    """
    eff_max_bytes = max_bytes if (max_bytes is not None and max_bytes > 0) else _env_int(
        "OH_BROS_MAX_SNAPSHOT_BYTES", DEFAULT_MAX_SNAPSHOT_BYTES, minimum=1
    )
    eff_max_files = max_files if (max_files is not None and max_files > 0) else _env_int(
        "OH_BROS_MAX_SNAPSHOT_FILES", DEFAULT_MAX_SNAPSHOT_FILES, minimum=1
    )
    eff_min_free = min_free_bytes if (min_free_bytes is not None and min_free_bytes >= 0) else _env_int(
        "OH_BROS_MIN_FREE_BYTES", DEFAULT_MIN_FREE_BYTES, minimum=0
    )
    eff_copies = max(1, int(copies))
    extra_patterns = _normalize_excludes(extra_excludes)

    free_bytes: int | None = None
    try:
        free_bytes = int(shutil.disk_usage(_nearest_existing_dir(dest_parent)).free)
    except OSError as exc:
        if eff_min_free > 0:
            raise WorkspaceSnapshotError(
                f"Refusing non-Git directory snapshot into '{dest_parent}': unable to verify free disk space ({exc})."
            ) from exc
        free_bytes = None

    if free_bytes is not None and free_bytes < eff_min_free:
        raise WorkspaceSnapshotError(
            f"Refusing non-Git directory snapshot into '{dest_parent}': only "
            f"{free_bytes // (1024 * 1024)} MiB free (minimum reserve {eff_min_free // (1024 * 1024)} MiB). "
            "Free disk space, use `access='read_only'` (direct mode), or narrow `project_root`."
        )

    if not source.exists():
        return 0, 0

    total_files = 0
    total_bytes = 0
    stack: list[tuple[Path, str, bool]] = [(source, "", True)]

    while stack:
        cur_dir, rel_prefix, is_top = stack.pop()
        try:
            with os.scandir(cur_dir) as it:
                entries = list(it)
        except FileNotFoundError:
            continue  # vanished transient directory: skip it instead of counting it as empty
        except OSError as exc:
            if _is_disk_full_error(exc):
                raise WorkspaceSnapshotError(
                    f"Disk full while scanning '{cur_dir}' for a non-Git directory snapshot: {exc}"
                ) from exc
            # Fail closed: a PermissionError / EIO / EMFILE subtree must never be under-counted as 0 files / 0 bytes.
            raise
        for entry in entries:
            name = entry.name
            rel = f"{rel_prefix}/{name}" if rel_prefix else name
            if _is_excluded(name, rel, extra_patterns, is_top=is_top):
                continue
            full = Path(entry.path)
            try:
                if is_reparse_or_symlink(full):
                    continue
                is_dir = entry.is_dir(follow_symlinks=False)
                if is_dir:
                    stack.append((full, rel, False))
                    continue
                if not entry.is_file(follow_symlinks=False):
                    continue
                st = entry.stat(follow_symlinks=False)
            except FileNotFoundError:
                continue  # entry vanished mid-scan: skip only that transient entry
            except OSError as exc:
                if _is_disk_full_error(exc):
                    raise WorkspaceSnapshotError(
                        f"Disk full while inspecting snapshot entry '{rel}' in '{cur_dir}': {exc}"
                    ) from exc
                raise  # fail closed: permission / IO errors must never be silently swallowed
            total_files += 1
            total_bytes += int(st.st_size)
            if total_files > eff_max_files:
                raise WorkspaceSnapshotError(
                    f"Refusing non-Git directory snapshot of '{source}': file count exceeds limit "
                    f"({eff_max_files} files). Use a Git repo, `access='read_only'` (direct mode), "
                    "narrow `project_root` to a subdirectory, or set `snapshot_exclude` / "
                    "`max_snapshot_files` in `.oh-bros.yaml` (or `OH_BROS_MAX_SNAPSHOT_FILES`)."
                )
            if total_bytes > eff_max_bytes:
                raise WorkspaceSnapshotError(
                    f"Refusing non-Git directory snapshot of '{source}': size exceeds limit "
                    f"({eff_max_bytes // (1024 * 1024)} MiB). Use a Git repo, `access='read_only'` "
                    "(direct mode), narrow `project_root` to a subdirectory, or set `snapshot_exclude` / "
                    "`max_snapshot_bytes` in `.oh-bros.yaml` (or `OH_BROS_MAX_SNAPSHOT_BYTES`)."
                )
            if free_bytes is not None and (eff_copies * total_bytes + eff_min_free) > free_bytes:
                raise WorkspaceSnapshotError(
                    f"Refusing non-Git directory snapshot of '{source}': estimated {eff_copies}x copy "
                    f"(>= {(eff_copies * total_bytes) // (1024 * 1024)} MiB) plus "
                    f"{eff_min_free // (1024 * 1024)} MiB reserve exceeds free space "
                    f"({free_bytes // (1024 * 1024)} MiB) on '{dest_parent}'."
                )

    return total_files, total_bytes


def prepare_isolated_workspace(
    *,
    project_root: Path,
    run_id: str,
    task_id: str,
    attempt: int,
    disposable: bool,
    reuse_dir: Path | None = None,
    paths: OhBrosPaths | None = None,
    snapshot_source: Path | None = None,
    extra_excludes: Iterable[str] | None = None,
    max_snapshot_bytes: int | None = None,
    max_snapshot_files: int | None = None,
    min_free_bytes: int | None = None,
) -> PreparedWorkspace:
    """Create an isolated Git worktree (or non-Git directory snapshot) outside the target repo.

    For non-Git projects, `snapshot_source` (the run's frozen `baseline_snapshot`) is copied instead of the live
    `project_root`, so every worker of a run starts from the exact same immutable baseline.
    """
    if reuse_dir and reuse_dir.exists():
        is_git, _, head = detect_git_repo(reuse_dir)
        if is_git:
            return PreparedWorkspace(
                mode="git_worktree",
                work_dir=reuse_dir,
                project_root=project_root,
                base_commit=head,
                disposable=disposable,
            )
        reuse_baseline: Path
        owns_baseline = False
        if snapshot_source is not None and snapshot_source.is_dir():
            reuse_baseline = snapshot_source
        else:
            sibling_baseline = reuse_dir.parent / f"{reuse_dir.name}.baseline"
            can_use_sibling = (
                not _same_path(sibling_baseline, reuse_dir)
                and not _same_path(sibling_baseline, project_root)
            )
            if can_use_sibling and sibling_baseline.is_dir() and not is_reparse_or_symlink(sibling_baseline):
                reuse_baseline = sibling_baseline
            elif can_use_sibling and not os.path.lexists(sibling_baseline):
                preflight_snapshot_budget(
                    reuse_dir,
                    reuse_dir.parent,
                    extra_excludes=extra_excludes,
                    max_bytes=max_snapshot_bytes,
                    max_files=max_snapshot_files,
                    min_free_bytes=min_free_bytes,
                    copies=1,
                )
                try:
                    staging = Path(
                        tempfile.mkdtemp(prefix=f"{reuse_dir.name}.baseline-", dir=str(reuse_dir.parent))
                    )
                except OSError as exc:
                    if _is_disk_full_error(exc):
                        raise WorkspaceSnapshotError(
                            f"Disk full while creating baseline staging directory under '{reuse_dir.parent}': {exc}"
                        ) from exc
                    raise
                keep_staging = False
                try:
                    copy_tree_without_links(
                        reuse_dir,
                        staging,
                        extra_excludes=extra_excludes,
                        max_bytes=max_snapshot_bytes,
                        max_files=max_snapshot_files,
                    )
                    published = False
                    lock_acquired = False
                    lock_path = sibling_baseline.with_name(f"{sibling_baseline.name}.lock")
                    with _exclusive_publish_lock(lock_path) as acquired:
                        lock_acquired = acquired
                        if acquired:
                            try:
                                os.lstat(sibling_baseline)
                            except FileNotFoundError:
                                try:
                                    os.rename(staging, sibling_baseline)
                                    published = True
                                except OSError:
                                    published = False
                    if published:
                        reuse_baseline = sibling_baseline
                        owns_baseline = True
                    elif sibling_baseline.is_dir() and not is_reparse_or_symlink(sibling_baseline):
                        reuse_baseline = sibling_baseline
                        owns_baseline = False
                    elif not lock_acquired:
                        raise TimeoutError(f"Timed out acquiring baseline publish lock: {lock_path}")
                    else:
                        reuse_baseline = staging
                        owns_baseline = True
                        keep_staging = True
                finally:
                    if not keep_staging and staging.exists():
                        shutil.rmtree(staging, ignore_errors=True)
            else:
                preflight_snapshot_budget(
                    reuse_dir,
                    reuse_dir.parent,
                    extra_excludes=extra_excludes,
                    max_bytes=max_snapshot_bytes,
                    max_files=max_snapshot_files,
                    min_free_bytes=min_free_bytes,
                    copies=1,
                )
                try:
                    reuse_baseline = Path(
                        tempfile.mkdtemp(prefix=f"{reuse_dir.name}.baseline-", dir=str(reuse_dir.parent))
                    )
                except OSError as exc:
                    if _is_disk_full_error(exc):
                        raise WorkspaceSnapshotError(
                            f"Disk full while creating baseline directory under '{reuse_dir.parent}': {exc}"
                        ) from exc
                    raise
                try:
                    copy_tree_without_links(
                        reuse_dir,
                        reuse_baseline,
                        extra_excludes=extra_excludes,
                        max_bytes=max_snapshot_bytes,
                        max_files=max_snapshot_files,
                    )
                except Exception:
                    shutil.rmtree(reuse_baseline, ignore_errors=True)
                    raise
                owns_baseline = True
        return PreparedWorkspace(
            mode="dir_snapshot",
            work_dir=reuse_dir,
            project_root=project_root,
            base_commit=None,
            disposable=disposable,
            baseline_hashes=snapshot_directory_hashes(reuse_baseline),
            baseline_dir=reuse_baseline,
            owns_baseline_dir=owns_baseline,
        )

    wt_root = resolve_worktree_root(project_root, paths=paths)
    short_name = f"{run_id[:8]}-{task_id}-a{attempt}"
    work_dir = wt_root / short_name

    is_git, toplevel, head = detect_git_repo(project_root)
    is_usable_git = bool(is_git and toplevel and head)
    source = snapshot_source if (snapshot_source is not None and snapshot_source.is_dir()) else project_root
    # Reject overlap BEFORE creating wt_root or deleting a stale work_dir: work_dir may be the live source
    # (or the project root itself) even when `snapshot_source` points at a separate baseline directory.
    overlap_target: Path | None = None
    if _same_or_contains_root(work_dir, source):
        overlap_target = source
    elif _same_or_contains_root(work_dir, project_root):
        overlap_target = project_root
    elif toplevel is not None and _same_or_contains_root(work_dir, toplevel):
        overlap_target = toplevel
    if overlap_target is not None:
        raise WorkspaceSnapshotError(
            f"Refusing non-Git directory snapshot: work_dir '{work_dir}' overlaps '{overlap_target}'."
        )

    def _preflight_fallback() -> None:
        preflight_snapshot_budget(
            source,
            wt_root,
            extra_excludes=extra_excludes,
            max_bytes=max_snapshot_bytes,
            max_files=max_snapshot_files,
            min_free_bytes=min_free_bytes,
            copies=2,
        )

    if is_usable_git:
        assert toplevel is not None and head is not None
        wt_root.mkdir(parents=True, exist_ok=True)
        if work_dir.exists():
            shutil.rmtree(work_dir, ignore_errors=True)
        wt_args = ["worktree", "add", "--detach", str(work_dir), head]
        if IS_WINDOWS:
            wt_args = ["-c", "core.longpaths=true", *wt_args]
        res = _run_git(toplevel, wt_args)
        if res.returncode == 0 and work_dir.exists():
            return PreparedWorkspace(
                mode="git_worktree",
                work_dir=work_dir,
                project_root=toplevel,
                base_commit=head,
                disposable=disposable,
            )
        # Worktree creation failed: fall through to the directory-snapshot fallback below.
        _preflight_fallback()
    else:
        # Non-Git / unborn-HEAD fallback: preflight BEFORE any disk mutation so a budget rejection
        # never creates wt_root or deletes a pre-existing work_dir.
        _preflight_fallback()
        try:
            wt_root.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            if _is_disk_full_error(exc):
                raise WorkspaceSnapshotError(
                    f"Disk full while creating worktree root '{wt_root}': {exc}"
                ) from exc
            raise
        if work_dir.exists():
            shutil.rmtree(work_dir, ignore_errors=True)

    baseline_dir = wt_root / f"{short_name}.baseline"
    baseline_created = False
    baseline_unsafe = (
        os.path.lexists(baseline_dir)
        or (snapshot_source is not None and _same_path(baseline_dir, snapshot_source))
        or _same_or_contains_root(baseline_dir, project_root)
        or _same_or_contains_root(baseline_dir, source)
        or _same_or_contains_root(baseline_dir, work_dir)
    )
    if baseline_unsafe:
        if _same_or_contains_root(work_dir.parent, project_root) or _same_or_contains_root(
            work_dir.parent, source
        ):
            raise WorkspaceSnapshotError(
                f"Refusing non-Git directory snapshot: baseline parent '{work_dir.parent}' overlaps "
                f"project root '{project_root}' or snapshot source '{source}'."
            )
        try:
            baseline_dir = Path(tempfile.mkdtemp(prefix=f"{short_name}.baseline-", dir=str(work_dir.parent)))
        except OSError as exc:
            if _is_disk_full_error(exc):
                raise WorkspaceSnapshotError(
                    f"Disk full while creating baseline directory under '{work_dir.parent}': {exc}"
                ) from exc
            raise
        baseline_created = True
    try:
        copy_tree_without_links(
            source,
            work_dir,
            extra_excludes=extra_excludes,
            max_bytes=max_snapshot_bytes,
            max_files=max_snapshot_files,
        )
        if not baseline_created:
            try:
                baseline_dir.mkdir(exist_ok=False)
            except FileExistsError:
                # Concurrently created after our preflight: never adopt/overwrite it; mint a fresh owned dir.
                try:
                    baseline_dir = Path(
                        tempfile.mkdtemp(prefix=f"{short_name}.baseline-", dir=str(work_dir.parent))
                    )
                except OSError as exc:
                    if _is_disk_full_error(exc):
                        raise WorkspaceSnapshotError(
                            f"Disk full while creating baseline directory under '{work_dir.parent}': {exc}"
                        ) from exc
                    raise
            except OSError as exc:
                if _is_disk_full_error(exc):
                    raise WorkspaceSnapshotError(
                        f"Disk full while creating baseline directory '{baseline_dir}': {exc}"
                    ) from exc
                raise
            baseline_created = True
        copy_tree_without_links(
            work_dir,
            baseline_dir,
            extra_excludes=extra_excludes,
            max_bytes=max_snapshot_bytes,
            max_files=max_snapshot_files,
        )

        baseline = snapshot_directory_hashes(baseline_dir)
    except Exception:
        shutil.rmtree(work_dir, ignore_errors=True)
        if baseline_created and baseline_dir.exists():
            shutil.rmtree(baseline_dir, ignore_errors=True)
        raise

    return PreparedWorkspace(
        mode="dir_snapshot",
        work_dir=work_dir,
        project_root=project_root,
        base_commit=None,
        disposable=disposable,
        baseline_hashes=baseline,
        baseline_dir=baseline_dir,
        owns_baseline_dir=True,
    )


def is_secret_filename(name: str) -> bool:
    """Project secret files that must NEVER enter a non-Git snapshot (`.env`, `.env.*`, `.envrc`, `*.pem`, `*.key`).

    Explicitly allowlisted env files are still copied later by `hydrate.py` (`env_files_copy_allowlist`).
    """
    low = name.lower()
    return (
        low in (".env", ".envrc")
        or low.startswith((".env.", ".env-", ".env_"))
        or low.endswith(_SECRET_SUFFIXES)
    )


def copy_tree_without_links(
    source: Path,
    dest: Path,
    *,
    extra_excludes: Iterable[str] | None = None,
    max_bytes: int | None = None,
    max_files: int | None = None,
) -> None:
    """Copy a project tree (skipping `.git`/`.venv`/`node_modules`/`__pycache__`, configured excludes,
    ALL symlinks/junctions and secret files such as `.env*` / `.envrc` / `*.pem` / `*.key`).

    Enforces runtime byte/file caps during copy (closing TOCTOU growth races) and fails fast on
    disk-full errors (`ENOSPC` / WinError 112) by raising `WorkspaceSnapshotError`.
    """
    try:
        dest.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        if _is_disk_full_error(exc):
            raise WorkspaceSnapshotError(f"Disk full while creating snapshot directory '{dest}': {exc}") from exc
        raise
    if not source.exists():
        return

    eff_max_bytes = max_bytes if (max_bytes is not None and max_bytes > 0) else _env_int(
        "OH_BROS_MAX_SNAPSHOT_BYTES", DEFAULT_MAX_SNAPSHOT_BYTES, minimum=1
    )
    eff_max_files = max_files if (max_files is not None and max_files > 0) else _env_int(
        "OH_BROS_MAX_SNAPSHOT_FILES", DEFAULT_MAX_SNAPSHOT_FILES, minimum=1
    )
    extra_patterns = _normalize_excludes(extra_excludes)
    copied_files = 0
    copied_bytes = 0
    stack: list[tuple[Path, Path, str, bool]] = [(source, dest, "", True)]

    while stack:
        src_dir, dst_dir, rel_prefix, is_top = stack.pop()
        try:
            with os.scandir(src_dir) as it:
                entries = list(it)
        except FileNotFoundError:
            if not is_top:
                continue  # vanished transient subdirectory: nothing left to copy
            raise
        except OSError as exc:
            if _is_disk_full_error(exc):
                raise WorkspaceSnapshotError(f"Disk full while reading '{src_dir}': {exc}") from exc
            raise  # fail closed: permission / IO errors must never silently drop a subtree
        for entry in entries:
            name = entry.name
            rel = f"{rel_prefix}/{name}" if rel_prefix else name
            if _is_excluded(name, rel, extra_patterns, is_top=is_top):
                continue
            src_path = Path(entry.path)
            dst_path = dst_dir / name
            try:
                if is_reparse_or_symlink(src_path):
                    continue
                if entry.is_dir(follow_symlinks=False):
                    dst_path.mkdir(parents=True, exist_ok=True)
                    stack.append((src_path, dst_path, rel, False))
                elif entry.is_file(follow_symlinks=False):
                    file_size = int(entry.stat(follow_symlinks=False).st_size)
                    copied_files += 1
                    copied_bytes += file_size
                    if copied_files > eff_max_files:
                        raise WorkspaceSnapshotError(
                            f"Aborted non-Git snapshot copy of '{source}': file count exceeded runtime limit "
                            f"({eff_max_files} files)."
                        )
                    if copied_bytes > eff_max_bytes:
                        raise WorkspaceSnapshotError(
                            f"Aborted non-Git snapshot copy of '{source}': size exceeded runtime limit "
                            f"({eff_max_bytes // (1024 * 1024)} MiB)."
                        )
                    shutil.copy2(src_path, dst_path)
            except WorkspaceSnapshotError:
                raise
            except FileNotFoundError:
                continue  # entry vanished mid-scan: skip only this transient entry
            except OSError as exc:
                if _is_disk_full_error(exc):
                    raise WorkspaceSnapshotError(
                        f"Disk full while copying snapshot file '{rel}' to '{dst_path}': {exc}"
                    ) from exc
                raise  # fail closed: permission / IO errors must never be silently swallowed


def _matches_scope(rel_path: str, write_scope: list[str]) -> bool:
    """Runtime write-scope guard sharing the exact `scope_lock.path_matches_pattern` semantics."""
    if not write_scope:
        return True
    return any(path_matches_pattern(rel_path, pattern) for pattern in write_scope)


_QUOTE_OFF = ["-c", "core.quotePath=false"]


def _parse_porcelain_z(raw: str) -> list[tuple[str, str]]:
    """Parse `git status --porcelain=v1 -z` into `(XY, path)` records (rename/copy sources included)."""
    out: list[tuple[str, str]] = []
    fields = raw.split("\0")
    i = 0
    while i < len(fields):
        rec = fields[i]
        i += 1
        if len(rec) < 4:
            continue
        xy, path = rec[:2], rec[3:]
        out.append((xy, path))
        if xy[0] in ("R", "C") or xy[1] in ("R", "C"):
            if i < len(fields) and fields[i]:
                out.append((xy, fields[i]))  # original path of a rename/copy
            i += 1
    return out


def _parse_numstat_z(raw: str) -> list[tuple[str, str, str]]:
    """Parse `git diff --numstat -z --no-renames` into `(added, removed, path)` records."""
    out: list[tuple[str, str, str]] = []
    for rec in raw.split("\0"):
        if not rec:
            continue
        parts = rec.split("\t", 2)
        if len(parts) == 3 and parts[2]:
            out.append((parts[0], parts[1], parts[2]))
    return out


def _git_committed_symlinks(work_dir: Path, base_commit: str) -> dict[str, str]:
    """Return `{rel_path: committed_target}` for all `120000` symlinks recorded in `base_commit`."""
    res = _run_git(work_dir, [*_QUOTE_OFF, "ls-tree", "-r", "-z", base_commit])
    if res.returncode != 0 or not res.stdout:
        return {}
    symlinks: dict[str, str] = {}
    for entry in res.stdout.split("\0"):
        if not entry or "\t" not in entry:
            continue
        meta, rel = entry.split("\t", 1)
        parts = meta.split(" ", 2)
        if len(parts) < 3 or parts[0] != "120000":
            continue
        target_res = _run_git(work_dir, ["cat-file", "-p", f"{base_commit}:{rel}"])
        if target_res.returncode == 0:
            symlinks[rel] = target_res.stdout
    return symlinks


def _normalize_rel_path(rel: str) -> str:
    norm = rel.replace("\\", "/")
    while norm.startswith("./") or norm.startswith("/"):
        norm = norm[2:] if norm.startswith("./") else norm[1:]
    return norm.rstrip("/")


def _is_binary_bytes(data: bytes) -> bool:
    return b"\x00" in data[:8192]


def _split_text_lines(data: bytes) -> list[bytes]:
    if not data:
        return []
    normalized = data.replace(b"\r\n", b"\n")
    lines = normalized[:-1].split(b"\n") if normalized.endswith(b"\n") else normalized.split(b"\n")
    return [line[:-1] if line.endswith(b"\r") else line for line in lines]


def _read_regular_file_bytes(root: Path, rel: str) -> bytes | None:
    norm = _normalize_rel_path(rel)
    if not norm:
        return None
    parts = norm.split("/")
    if any(p in ("", ".", "..") for p in parts):
        return None
    cur = root
    for part in parts[:-1]:
        cur = cur / part
        try:
            st = os.lstat(cur)
        except (FileNotFoundError, NotADirectoryError):
            return None
        if is_reparse_or_symlink(cur) or not stat.S_ISDIR(st.st_mode):
            return None
    full = cur / parts[-1]
    try:
        st = os.lstat(full)
    except (FileNotFoundError, NotADirectoryError):
        return None
    if is_reparse_or_symlink(full) or not stat.S_ISREG(st.st_mode):
        return None
    try:
        return full.read_bytes()
    except FileNotFoundError:
        return None


def _diff_line_counts(before_bytes: bytes | None, after_bytes: bytes | None) -> tuple[int, int]:
    """Return `(added_lines, removed_lines)` for regular non-binary files (`(0, 0)` if either side is binary)."""
    if before_bytes is not None and _is_binary_bytes(before_bytes):
        return 0, 0
    if after_bytes is not None and _is_binary_bytes(after_bytes):
        return 0, 0
    if before_bytes is None:
        if after_bytes is None:
            return 0, 0
        return len(_split_text_lines(after_bytes)), 0
    if after_bytes is None:
        return 0, len(_split_text_lines(before_bytes))
    before_lines = _split_text_lines(before_bytes)
    after_lines = _split_text_lines(after_bytes)
    if before_lines == after_lines:
        return 0, 0
    added = 0
    removed = 0
    sm = difflib.SequenceMatcher(None, before_lines, after_lines, autojunk=False)
    for tag, i1, i2, j1, j2 in sm.get_opcodes():
        if tag == "insert":
            added += j2 - j1
        elif tag == "delete":
            removed += i2 - i1
        elif tag == "replace":
            removed += i2 - i1
            added += j2 - j1
    return added, removed


def _describe_workspace_entry(work_dir: Path, rel: str) -> tuple[str, str]:
    parts = rel.split("/")
    if not rel or any(p in ("", ".", "..") for p in parts):
        return "invalid", "<invalid>"
    cur = work_dir
    for part in parts[:-1]:
        cur = cur / part
        try:
            os.lstat(cur)
        except (FileNotFoundError, NotADirectoryError):
            return "deleted", "<deleted>"
        if is_reparse_or_symlink(cur):
            return "reparse", "<reparse>"
    full = cur / parts[-1]
    try:
        st = os.lstat(full)
    except (FileNotFoundError, NotADirectoryError):
        return "deleted", "<deleted>"
    if is_reparse_or_symlink(full):
        return "reparse", "<reparse>"
    if stat.S_ISREG(st.st_mode):
        try:
            return "file", hashlib.sha256(full.read_bytes()).hexdigest()
        except FileNotFoundError:
            return "deleted", "<deleted>"
    if stat.S_ISDIR(st.st_mode):
        return "dir", "<dir>"
    return "other", "<other>"


def compute_workspace_diff_sha256(work_dir: Path, touched_files: list[str]) -> str:
    """Compute canonical SHA-256 over sorted deduplicated normalized `/` rel paths and entry state/content."""
    hasher = hashlib.sha256()
    norm_paths = sorted({_normalize_rel_path(p) for p in touched_files if _normalize_rel_path(p)})
    for rel in norm_paths:
        kind, token = _describe_workspace_entry(work_dir, rel)
        rel_bytes = rel.encode("utf-8")
        hasher.update(f"{len(rel_bytes)}:".encode("ascii"))
        hasher.update(rel_bytes)
        hasher.update(b"\0")
        hasher.update(kind.encode("ascii"))
        hasher.update(b"\0")
        hasher.update(token.encode("ascii"))
        hasher.update(b"\n")
    return hasher.hexdigest()


def compute_diff_budget_stats(
    work_dir: Path,
    *,
    ws: PreparedWorkspace,
    touched_files: list[str],
    regression_test_paths: list[str],
    baseline_dir: Path | None = None,
) -> tuple[int, int, int]:
    """Compute `(non_test_lines, total_lines, total_files)` for the supplied `touched_files` list."""
    norm_touched = sorted({_normalize_rel_path(p) for p in touched_files if _normalize_rel_path(p)})
    if not norm_touched:
        return 0, 0, 0

    non_test_lines = 0
    total_lines = 0

    if ws.mode == "git_worktree" and ws.base_commit:
        numstat = _run_git(
            work_dir,
            [*_QUOTE_OFF, "diff", "--ignore-cr-at-eol", "--numstat", "-z", "--no-renames", ws.base_commit],
        )
        if numstat.returncode != 0:
            detail = (numstat.stderr or numstat.stdout or "").strip()
            raise RuntimeError(f"git diff --numstat failed (rc={numstat.returncode}): {detail}")
        numstat_map: dict[str, tuple[int, int]] = {}
        for a, r, fname in _parse_numstat_z(numstat.stdout or ""):
            key = _normalize_rel_path(fname)
            add_n = int(a) if a.isdigit() else 0
            rem_n = int(r) if r.isdigit() else 0
            prev_a, prev_r = numstat_map.get(key, (0, 0))
            numstat_map[key] = (prev_a + add_n, prev_r + rem_n)

        status_res = _run_git(work_dir, [*_QUOTE_OFF, "status", "--porcelain=v1", "-z", "-uall"])
        if status_res.returncode != 0:
            detail = (status_res.stderr or status_res.stdout or "").strip()
            raise RuntimeError(f"git status failed (rc={status_res.returncode}): {detail}")
        untracked_set: set[str] = set()
        for xy, path in _parse_porcelain_z(status_res.stdout or ""):
            if xy == "??" and path:
                untracked_set.add(_normalize_rel_path(path))

        for rel in norm_touched:
            add_n = 0
            rem_n = 0
            if rel in numstat_map:
                a_n, r_n = numstat_map[rel]
                add_n += a_n
                rem_n += r_n
            if rel in untracked_set:
                raw_bytes = _read_regular_file_bytes(work_dir, rel)
                u_add, _ = _diff_line_counts(None, raw_bytes)
                add_n += u_add
            file_lines = add_n + rem_n
            total_lines += file_lines
            if not (regression_test_paths and path_matches_any(rel, regression_test_paths)):
                non_test_lines += file_lines
    else:
        eff_baseline_dir = baseline_dir if baseline_dir is not None else ws.baseline_dir
        for rel in norm_touched:
            if eff_baseline_dir is not None:
                before_bytes = _read_regular_file_bytes(eff_baseline_dir, rel)
                after_bytes = _read_regular_file_bytes(work_dir, rel)
                add_n, rem_n = _diff_line_counts(before_bytes, after_bytes)
            elif rel not in ws.baseline_hashes:
                after_bytes = _read_regular_file_bytes(work_dir, rel)
                add_n, rem_n = _diff_line_counts(None, after_bytes)
            else:
                add_n, rem_n = 0, 0
            file_lines = add_n + rem_n
            total_lines += file_lines
            if not (regression_test_paths and path_matches_any(rel, regression_test_paths)):
                non_test_lines += file_lines

    return non_test_lines, total_lines, len(norm_touched)


def observe_workspace_changes(
    ws: PreparedWorkspace,
    *,
    read_only: bool,
    write_scope: list[str],
    baseline_dir: Path | None = None,
) -> WorkspaceObservation:
    """Compute observed diff, untracked files, HEAD tampering, reparse escapes, and scope violations."""
    obs = WorkspaceObservation()
    if ws.mode == "direct":
        # Direct read-only workspaces point at the live project_root: never walk or hash the entire tree.
        return obs
    merged_targets: dict[str, str] = dict(ws.allowed_reparse_targets)
    if ws.mode == "git_worktree" and ws.base_commit:
        # Git-tracked committed symlinks take authoritative target identity from `base_commit` (never index).
        merged_targets.update(_git_committed_symlinks(ws.work_dir, ws.base_commit))
    obs.reparse_violations = scan_reparse_points(
        ws.work_dir,
        ws.allowed_reparse,
        allowed_targets=merged_targets,
        allowed_identities=ws.allowed_reparse_target_identities or None,
    )

    if ws.mode == "git_worktree" and ws.base_commit:
        head_res = _run_git(ws.work_dir, ["rev-parse", "HEAD"])
        if head_res.returncode == 0 and head_res.stdout.strip() != ws.base_commit:
            obs.head_moved = True

        # Tracked diff normalized for Windows CRLF; unquoted UTF-8 paths, no rename folding
        diff_res = _run_git(ws.work_dir, [*_QUOTE_OFF, "diff", "--ignore-cr-at-eol", "--no-renames", ws.base_commit])
        obs.diff_text = diff_res.stdout or ""
        numstat = _run_git(
            ws.work_dir,
            [*_QUOTE_OFF, "diff", "--ignore-cr-at-eol", "--numstat", "-z", "--no-renames", ws.base_commit],
        )
        if numstat.returncode != 0:
            detail = (numstat.stderr or numstat.stdout or "").strip()
            raise RuntimeError(f"git diff --numstat failed (rc={numstat.returncode}): {detail}")
        seen: set[str] = set()
        for a, r, fname in _parse_numstat_z(numstat.stdout or ""):
            if fname not in seen:
                seen.add(fname)
                obs.diff_files.append(fname)
            if a.isdigit():
                obs.added_lines += int(a)
            if r.isdigit():
                obs.removed_lines += int(r)

        # Explicitly capture untracked files (git diff alone misses them!) — NUL-delimited, never stripped
        status_res = _run_git(ws.work_dir, [*_QUOTE_OFF, "status", "--porcelain=v1", "-z", "-uall"])
        if status_res.returncode != 0:
            detail = (status_res.stderr or status_res.stdout or "").strip()
            raise RuntimeError(f"git status failed (rc={status_res.returncode}): {detail}")
        for xy, path in _parse_porcelain_z(status_res.stdout or ""):
            if xy == "??" and path:
                norm_path = path.replace("\\", "/")
                if norm_path == ".oh-bros-cargo-target" or norm_path.startswith(".oh-bros-cargo-target/"):
                    continue
                obs.untracked_files.append(path)
                raw_bytes = _read_regular_file_bytes(ws.work_dir, path)
                add_n, _ = _diff_line_counts(None, raw_bytes)
                obs.added_lines += add_n
    else:
        after = snapshot_directory_hashes(ws.work_dir)
        eff_baseline_dir = baseline_dir if baseline_dir is not None else ws.baseline_dir
        if baseline_dir is not None and (ws.baseline_dir is None or not _same_path(baseline_dir, ws.baseline_dir)):
            before = snapshot_directory_hashes(baseline_dir)
        else:
            before = ws.baseline_hashes
        for rel, h in after.items():
            if rel not in before:
                obs.untracked_files.append(rel)
                after_bytes = _read_regular_file_bytes(ws.work_dir, rel)
                add_n, rem_n = _diff_line_counts(None, after_bytes)
                obs.added_lines += add_n
                obs.removed_lines += rem_n
            elif before[rel] != h:
                obs.diff_files.append(rel)
                if eff_baseline_dir is not None:
                    before_bytes = _read_regular_file_bytes(eff_baseline_dir, rel)
                    after_bytes = _read_regular_file_bytes(ws.work_dir, rel)
                    add_n, rem_n = _diff_line_counts(before_bytes, after_bytes)
                    obs.added_lines += add_n
                    obs.removed_lines += rem_n
        for rel in before:
            if rel not in after:
                obs.diff_files.append(rel)
                if eff_baseline_dir is not None:
                    before_bytes = _read_regular_file_bytes(eff_baseline_dir, rel)
                    add_n, rem_n = _diff_line_counts(before_bytes, None)
                    obs.added_lines += add_n
                    obs.removed_lines += rem_n

    all_touched = sorted(set(obs.diff_files) | set(obs.untracked_files))
    digest_paths = sorted(set(all_touched) | set(obs.reparse_violations))
    obs.diff_sha256 = compute_workspace_diff_sha256(ws.work_dir, digest_paths)
    if read_only:
        obs.scope_violations = all_touched
    elif write_scope:
        obs.scope_violations = [p for p in all_touched if not _matches_scope(p, write_scope)]

    return obs


READONLY_INTEGRATION_EXCLUDES = (
    ".oh-bros-verify-deferred.json", ".oh-bros-proof.json", ".oh-bros-failed.json", ".oh-bros-hydrate.stamp",
)


def _readonly_locations(
    run_dir: Path, project_root: Path, task_id: str, attempt: int, source: Path,
) -> Path:
    if not task_id or Path(task_id).name != task_id or task_id in (".", "..") or attempt < 1:
        raise WorkspaceSnapshotError("Invalid read-only attempt identity")
    target = run_dir / "tasks" / task_id / f"a{attempt}"
    if (source != run_dir / "integration" / "snapshot" or not source.is_dir()
            or _same_or_contains_root(run_dir, project_root)
            or any(is_reparse_or_symlink(p) for p in (run_dir, source.parent, source, target.parent.parent, target.parent, target))):
        raise WorkspaceSnapshotError("Unsafe or missing non-Git integration_worktree or attempt directory")
    return target


def _readonly_hashes(root: Path, *, source: bool, max_files: int, max_bytes: int) -> dict[str, str]:
    hashes: dict[str, str] = {}
    total = 0
    pending = [root]
    while pending:
        parent = pending.pop()
        if is_reparse_or_symlink(parent) or not parent.is_dir():
            raise WorkspaceSnapshotError("Read-only snapshot directory is missing or linked")
        for path in parent.iterdir():
            rel = path.relative_to(root).as_posix()
            if source and _is_excluded(path.name, rel, READONLY_INTEGRATION_EXCLUDES, is_top=parent == root):
                continue
            if is_reparse_or_symlink(path):
                raise WorkspaceSnapshotError(f"Unexpected link in read-only snapshot: {rel}")
            st = path.stat()
            if not source and st.st_mode & 0o222 and (os.name != "nt" or path.is_file()):
                raise WorkspaceSnapshotError(f"Writable entry in read-only view: {rel}")
            if stat.S_ISDIR(st.st_mode):
                pending.append(path)
            elif stat.S_ISREG(st.st_mode):
                total += st.st_size
                if len(hashes) >= max_files or total > max_bytes:
                    raise WorkspaceSnapshotError("Read-only snapshot exceeds budget")
                hashes[rel] = _sha256_regular_file_nofollow(path, root)
            else:
                raise WorkspaceSnapshotError(f"Unexpected entry in read-only snapshot: {rel}")
    return hashes


def _remove_readonly_copy(view: Path) -> None:
    if not view.is_dir() or is_reparse_or_symlink(view):
        return
    for parent, dirs, files in os.walk(view):
        directory = Path(parent)
        dirs[:] = [name for name in dirs if not is_reparse_or_symlink(directory / name)]
        directory.chmod(directory.stat().st_mode | stat.S_IWUSR)
        if os.name == "nt":
            for name in files:
                path = directory / name
                if not is_reparse_or_symlink(path) and path.stat().st_nlink == 1:
                    path.chmod(stat.S_IWRITE)
    shutil.rmtree(view)


def allocate_readonly_integration_view(
    *, run_dir: Path, task_id: str, attempt: int, project_root: Path, source: Path, integration_seq: int,
    max_files: int | None = None, max_bytes: int | None = None,
) -> PreparedWorkspace:
    target = _readonly_locations(run_dir, project_root, task_id, attempt, source)
    max_files = max_files or DEFAULT_MAX_SNAPSHOT_FILES
    max_bytes = max_bytes or DEFAULT_MAX_SNAPSHOT_BYTES
    preflight_snapshot_budget(source, target.parent, extra_excludes=READONLY_INTEGRATION_EXCLUDES,
                              max_files=max_files, max_bytes=max_bytes, copies=1)
    target.mkdir(parents=True, exist_ok=True)
    manifest = target / "readonly_view.json"
    view = Path(tempfile.mkdtemp(dir=target, prefix="readonly-"))
    try:
        copy_tree_without_links(source, view, extra_excludes=READONLY_INTEGRATION_EXCLUDES, max_files=max_files, max_bytes=max_bytes)
        for parent, _, files in os.walk(view, topdown=False):
            for name in files:
                entry = Path(parent) / name
                entry.chmod(entry.stat().st_mode & ~0o222)
            Path(parent).chmod(Path(parent).stat().st_mode & ~0o222)
        hashes = _readonly_hashes(view, source=False, max_files=max_files, max_bytes=max_bytes)
        if hashes != _readonly_hashes(source, source=True, max_files=max_files, max_bytes=max_bytes):
            raise WorkspaceSnapshotError("Integration state changed while copying the read-only view")
        digest = hashlib.sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest()
        write_bytes_atomic(manifest, json.dumps({
            "run_id": run_dir.name, "task_id": task_id, "attempt": attempt, "view_path": str(view),
            "integration_seq": integration_seq, "state_digest": digest, "file_hashes": hashes,
            "max_files": max_files, "max_bytes": max_bytes,
        }).encode())
        return PreparedWorkspace("dir_snapshot", view, project_root, disposable=True, baseline_hashes=hashes, readonly_manifest=manifest)
    except BaseException:
        _remove_readonly_copy(view)
        raise


def verify_readonly_integration_view(
    *, run_dir: Path, task_id: str, attempt: int, project_root: Path, source: Path, integration_seq: int, view: Path,
) -> dict[str, Any]:
    target = _readonly_locations(run_dir, project_root, task_id, attempt, source)
    manifest = target / "readonly_view.json"
    if (view.parent != target or not view.name.startswith("readonly-") or not view.is_dir()
            or is_reparse_or_symlink(view) or is_reparse_or_symlink(manifest)):
        raise WorkspaceSnapshotError("Read-only view is missing or outside the bound attempt")
    record = json.loads(manifest.read_bytes())
    if (record["run_id"], record["task_id"], record["attempt"], record["view_path"], record["integration_seq"]) != (
        run_dir.name, task_id, attempt, str(view), integration_seq,
    ):
        raise WorkspaceSnapshotError("Stale read-only view generation; re-prepare the task")
    hashes = _readonly_hashes(view, source=False, max_files=record["max_files"], max_bytes=record["max_bytes"])
    live = _readonly_hashes(source, source=True, max_files=record["max_files"], max_bytes=record["max_bytes"])
    digest = hashlib.sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest()
    if hashes != live or hashes != record["file_hashes"] or digest != record["state_digest"]:
        raise WorkspaceSnapshotError("Read-only snapshot or live integration content changed; re-prepare the task")
    return {"worktree_path": str(view), "integration_seq": integration_seq, "state_digest": digest}


def cleanup_workspace(ws: PreparedWorkspace) -> None:
    """Safely remove disposable worktrees or snapshots (never deletes a `direct` or live project root)."""
    if ws.mode == "direct" or _same_or_contains_root(ws.work_dir, ws.project_root):
        return
    if ws.readonly_manifest is not None:
        if (ws.work_dir.parent == ws.readonly_manifest.parent and ws.work_dir.name.startswith("readonly-")
                and not any(is_reparse_or_symlink(p) for p in ws.work_dir.parents)):
            _remove_readonly_copy(ws.work_dir)
        return
    if ws.work_dir.exists():
        if ws.mode == "git_worktree":
            _run_git(ws.project_root, ["worktree", "remove", "--force", str(ws.work_dir)])
        if ws.work_dir.exists():
            shutil.rmtree(ws.work_dir, ignore_errors=True)
    if (
        ws.owns_baseline_dir
        and ws.baseline_dir is not None
        and ws.baseline_dir.exists()
        and not _same_path(ws.baseline_dir, ws.work_dir)
        and not _same_path(ws.baseline_dir, ws.project_root)
        and _same_path(ws.baseline_dir.parent, ws.work_dir.parent)
    ):
        shutil.rmtree(ws.baseline_dir, ignore_errors=True)
