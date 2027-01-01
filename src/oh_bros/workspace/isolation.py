"""Cross-platform workspace isolation (Git worktrees + non-Git snapshots + scope/reparse guard)."""

from __future__ import annotations

import difflib
import errno
import fnmatch
import hashlib
import json
import os
import re
import secrets
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from oh_bros.check_rules import _reject_duplicate_json_keys
from oh_bros.paths import OhBrosPaths, resolve_worktree_root
from oh_bros.ports import share_legacy_bindings
from oh_bros.storage.artifacts import write_bytes_atomic, write_text_atomic
from oh_bros.workspace import safe_io
from oh_bros.workspace.safe_io import _FILE_ATTRIBUTE_REPARSE_POINT, is_secret_filename as is_secret_filename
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


SELFCHECK_PORTAL_DIRNAME = ".oh-bros-portal"
_PORTAL_EXCLUDE = (":(exclude,top,icase)" if IS_WINDOWS else ":(exclude,top)") + SELFCHECK_PORTAL_DIRNAME


def is_portal_path(rel: str) -> bool:
    # A backslash is a literal filename character on POSIX.
    path = rel.replace("\\", "/").casefold() if IS_WINDOWS else rel
    while path.startswith("./"):
        path = path[2:]
    return path.partition("/")[0] == SELFCHECK_PORTAL_DIRNAME


@contextmanager
def _portal_dir_fd(path: Path, parent: int | None = None) -> Iterator[int | None]:
    """Pin each untrusted directory for the duration of child operations."""
    if sys.platform != "win32":
        fd = os.open(path if parent is None else path.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
        try:
            yield fd
        finally:
            os.close(fd)
        return
    import ctypes

    # OPEN_EXISTING, BACKUP_SEMANTICS | OPEN_REPARSE_POINT, deny rename/deletion.
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateFileW.restype = ctypes.c_void_p
    handle = ctypes.c_void_p(kernel.CreateFileW(str(path), 0, 1, None, 3, 0x02200000, None))
    if handle.value == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        if is_reparse_or_symlink(path) or not stat.S_ISDIR(path.lstat().st_mode):
            raise OSError("Redirected portal directory")
        yield None
    finally:
        kernel.CloseHandle(handle)


def portal_violations(root: Path, *, scrub: bool = False) -> list[str]:
    """Inspect the reserved tree, including hidden/ignored entries. Never descend through links."""
    violations: set[str] = set()

    def visit(path: Path, parent: int | None = None) -> None:
        rel = path.relative_to(root).as_posix()
        name = path if parent is None else Path(path.name)
        try:
            st = os.lstat(name, dir_fd=parent)
        except FileNotFoundError:
            return
        linked = stat.S_ISLNK(st.st_mode) or bool(getattr(st, "st_file_attributes", 0) & _FILE_ATTRIBUTE_REPARSE_POINT)
        if linked:
            violations.add(rel)
        elif stat.S_ISDIR(st.st_mode):
            with _portal_dir_fd(path, parent) as fd:
                for child in os.listdir(path if fd is None else fd):
                    visit(path / child, fd)
        elif rel == SELFCHECK_PORTAL_DIRNAME or not stat.S_ISREG(st.st_mode):
            violations.add(rel)
        if scrub:
            if stat.S_ISDIR(st.st_mode):
                os.rmdir(name, dir_fd=parent)
            else:
                if sys.platform == "win32" and not linked and not st.st_mode & stat.S_IWRITE:
                    if st.st_nlink != 1:
                        raise OSError("Shared read-only portal file")
                    if os.chmod in os.supports_follow_symlinks:
                        os.chmod(path, stat.S_IWRITE, follow_symlinks=False)
                    else:  # Python 3.12 lacks no-follow chmod on Windows.
                        import ctypes

                        if not ctypes.windll.kernel32.SetFileAttributesW(str(path), stat.FILE_ATTRIBUTE_NORMAL):
                            raise OSError("Cannot clear portal read-only attribute")
                try:
                    os.unlink(name, dir_fd=parent)
                except PermissionError:
                    if sys.platform != "win32" or not linked:
                        raise
                    # Windows directory symlinks can report S_IFLNK but require RemoveDirectory.
                    os.rmdir(name, dir_fd=parent)

    try:
        if is_reparse_or_symlink(root):
            return [SELFCHECK_PORTAL_DIRNAME]
        visit(root / SELFCHECK_PORTAL_DIRNAME)
    except (OSError, RecursionError, NotImplementedError):
        violations.add(SELFCHECK_PORTAL_DIRNAME)
    return sorted(violations)


def is_reparse_or_symlink(path: Path) -> bool:
    return safe_io._is_reparse_or_symlink(path, is_windows=IS_WINDOWS)


def _win32_final_path_for_fd(fd: int) -> str | None:
    return safe_io._win32_final_path_for_fd(fd, kernel32_fn=safe_io._load_kernel32)


def _arena_file(run_dir: Path, path: Path, limit: int) -> bytes:
    return safe_io._arena_file(
        run_dir, path, limit, is_link_fn=is_reparse_or_symlink, final_path_fn=_win32_final_path_for_fd,
    )


# Tests model links/walk errors by monkeypatching `is_reparse_or_symlink` or `os.walk`; keep those hooks
# working while the production path classifies entries straight from `os.scandir` metadata.
_IS_REPARSE_OR_SYMLINK_IMPL = is_reparse_or_symlink
_OS_WALK_IMPL = os.walk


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
# Cache/VCS directory names that a broad frozen glob may skip without failing the snapshot.
# Must stay aligned with review_replay._ISOLATED_REPLAY_SKIP_DIRS_CASEFOLD.
_BUILT_IN_CACHE_SKIP_NAMES_CASEFOLD = frozenset(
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
    violations = portal_violations(root)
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
                if not rel_parts and is_portal_path(d):
                    continue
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
                if not rel_parts and is_portal_path(fn):
                    continue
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
            if not rel_parts and is_portal_path(de.name):
                continue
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
                or is_portal_path(base)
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
                if not prefix and is_portal_path(name):
                    continue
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
            if "\0" in base or is_portal_path(base):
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
            if is_portal_path(child) or d in _SNAPSHOT_SKIP_TOP or is_reparse_or_symlink(dp / d) or (
                (not unbounded) and not _dir_could_match_paths(child, patterns)
            ):
                dirnames.remove(d)
        for f in filenames:
            full = dp / f
            rel = full.relative_to(root).as_posix()
            if is_portal_path(rel):
                continue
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
    mode: str  # git_worktree | dir_snapshot | direct | arena_view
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


def _is_excluded(
    name: str,
    rel_posix: str,
    extra_patterns: tuple[str, ...],
    *,
    is_top: bool,
    include_builtins: bool = True,
) -> bool:
    name_cmp = name.casefold() if IS_WINDOWS else name
    rel_cmp = rel_posix.casefold() if IS_WINDOWS else rel_posix
    if include_builtins and is_top and (name_cmp in _SNAPSHOT_SKIP_TOP or name_cmp == SELFCHECK_PORTAL_DIRNAME):
        return True
    # Secrets stay excluded even when the caller suppresses built-in cache names.
    if is_secret_filename(name) or (include_builtins and name_cmp == "__pycache__"):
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


def _is_literal_snapshot_pattern(pattern: str) -> bool:
    return not _is_glob(pattern) and "..." not in pattern


@dataclass
class _SnapshotSelection:
    """Shared bounded `include_paths` selection state (deny-overrides-allow over traversal)."""

    patterns: list[str] | None
    bounded: bool
    literal_patterns: list[str]
    frozen_patterns: list[str]
    matched_literals: set[str] = field(default_factory=set)
    matched_frozen: set[str] = field(default_factory=set)
    selected_files: int = 0

    @classmethod
    def build(
        cls,
        include_paths: Sequence[str] | None,
        required_frozen_paths: Sequence[str] = (),
    ) -> _SnapshotSelection:
        frozen: list[str] = []
        for raw in required_frozen_paths or ():
            text = str(raw).strip()
            if not text:
                continue
            normalized = normalize_pattern(text)
            if normalized not in frozen:
                frozen.append(normalized)
        if include_paths is None or _paths_unbounded(include_paths):
            return cls(patterns=None, bounded=False, literal_patterns=[], frozen_patterns=frozen)
        patterns: list[str] = []
        for raw in include_paths:
            text = str(raw).strip()
            if not text:
                continue
            normalized = normalize_pattern(text)
            if normalized and normalized not in patterns:
                patterns.append(normalized)
        if not patterns:
            return cls(patterns=None, bounded=False, literal_patterns=[], frozen_patterns=frozen)
        literals = [p for p in patterns if _is_literal_snapshot_pattern(p)]
        return cls(patterns=patterns, bounded=True, literal_patterns=literals, frozen_patterns=frozen)

    @property
    def has_frozen(self) -> bool:
        return bool(self.frozen_patterns)

    def dir_allowed(self, rel: str) -> bool:
        return self.patterns is None or _dir_could_match_paths(rel, self.patterns)

    def file_allowed(self, rel: str) -> bool:
        return self.patterns is None or path_matches_any(rel, self.patterns)

    def matches_frozen(self, rel: str) -> bool:
        return bool(self.frozen_patterns) and path_matches_any(rel, self.frozen_patterns)

    def note_selected(self, rel: str) -> None:
        if self.bounded:
            self.selected_files += 1
            for pattern in self.literal_patterns:
                if pattern not in self.matched_literals and path_matches_pattern(rel, pattern):
                    self.matched_literals.add(pattern)
        for pattern in self.frozen_patterns:
            if pattern not in self.matched_frozen and path_matches_pattern(rel, pattern):
                self.matched_frozen.add(pattern)

    def check_skipped(self, rel: str, reason: str, *, could_be_dir: bool) -> None:
        if not self.frozen_patterns:
            return
        if path_matches_any(rel, self.frozen_patterns):
            raise WorkspaceSnapshotError(f"Required frozen path '{rel}' was skipped: {reason}.")
        if could_be_dir and _dir_could_match_paths(rel, self.frozen_patterns):
            raise WorkspaceSnapshotError(f"Required frozen path may be inside skipped directory '{rel}': {reason}.")

    def validate_complete(self) -> None:
        if self.bounded and self.selected_files == 0:
            raise WorkspaceSnapshotError("replay_paths matched no regular files")
        if self.bounded:
            for pattern in self.literal_patterns:
                if pattern not in self.matched_literals:
                    raise WorkspaceSnapshotError(f"replay_paths literal path matched no regular files: '{pattern}'.")
        for pattern in self.frozen_patterns:
            if pattern not in self.matched_frozen:
                raise WorkspaceSnapshotError(f"Required frozen path matched no eligible regular file: '{pattern}'.")


def _ignorable_frozen_name_set(ignorable_frozen_excludes: Collection[str]) -> frozenset[str]:
    return frozenset(
        str(item).strip().casefold() for item in ignorable_frozen_excludes if str(item).strip()
    )


def _non_ignorable_exclude_patterns(
    extra_patterns: tuple[str, ...],
    ignorable_names: Collection[str],
) -> tuple[str, ...]:
    """Exclude patterns that are not solely a bare ignorable cache/VCS directory name."""
    ignorable = _ignorable_frozen_name_set(ignorable_names)
    if not ignorable:
        return extra_patterns
    kept: list[str] = []
    for pattern in extra_patterns:
        folded = pattern.strip().strip("/").casefold()
        if "/" not in folded and not _is_glob(folded) and folded in ignorable:
            continue
        kept.append(pattern)
    return tuple(kept)


def _literal_frozen_names_rel_or_descendant(selection: _SnapshotSelection, rel: str) -> bool:
    """True when a literal frozen pattern is `rel` itself or a path beneath it."""
    rel_norm = rel.replace("\\", "/").strip("/")
    if not rel_norm:
        return False
    rel_cmp = rel_norm.casefold() if IS_WINDOWS else rel_norm
    prefix = rel_cmp + "/"
    for pattern in selection.frozen_patterns:
        if not _is_literal_snapshot_pattern(pattern):
            continue
        literal = pattern.replace("\\", "/").strip("/")
        if not literal:
            continue
        literal_cmp = literal.casefold() if IS_WINDOWS else literal
        if literal_cmp == rel_cmp or literal_cmp.startswith(prefix):
            return True
    return False


def _frozen_excluded_entry_is_ignorable(
    *,
    name: str,
    rel: str,
    src_path: Path,
    extra_patterns: tuple[str, ...],
    ignorable_names: Collection[str],
    selection: _SnapshotSelection,
    is_top: bool,
) -> bool:
    """Broad frozen globs may skip cache dirs; literal names, links, and user excludes may not."""
    ignorable = _ignorable_frozen_name_set(ignorable_names)
    if not ignorable or name.casefold() not in ignorable:
        return False
    if is_reparse_or_symlink(src_path):
        return False
    user_patterns = _non_ignorable_exclude_patterns(extra_patterns, ignorable)
    if _is_excluded(name, rel, user_patterns, is_top=is_top, include_builtins=False):
        return False
    if _literal_frozen_names_rel_or_descendant(selection, rel):
        return False
    return True


def _raise_if_frozen_exclude_not_ignorable(
    *,
    name: str,
    rel: str,
    src_path: Path,
    extra_patterns: tuple[str, ...],
    ignorable_names: Collection[str],
    selection: _SnapshotSelection,
    is_top: bool,
    could_be_dir: bool,
) -> None:
    if not selection.has_frozen:
        return
    if _frozen_excluded_entry_is_ignorable(
        name=name,
        rel=rel,
        src_path=src_path,
        extra_patterns=extra_patterns,
        ignorable_names=ignorable_names,
        selection=selection,
        is_top=is_top,
    ):
        return
    selection.check_skipped(rel, "excluded by snapshot policy", could_be_dir=could_be_dir)


def _snapshot_entry_could_be_dir(entry: os.DirEntry[str], full: Path) -> bool:
    try:
        if is_reparse_or_symlink(full):
            return True
        return bool(entry.is_dir(follow_symlinks=False))
    except OSError:
        return True


def _snapshot_rel_parts(rel: str) -> list[str] | None:
    if not rel:
        return None
    parts = rel.split("/")
    if not parts or any(p in ("", ".", "..") or "\0" in p for p in parts):
        return None
    if IS_WINDOWS and any("\\" in p or ":" in p for p in parts):
        return None
    return parts


def _ensure_snapshot_dest_dir(dest_root: Path, target_dir: Path) -> None:
    """Create `target_dir` beneath `dest_root` without traversing any link/reparse component."""
    try:
        rel = target_dir.relative_to(dest_root)
    except ValueError as exc:
        raise WorkspaceSnapshotError(f"Snapshot destination escapes root: '{target_dir}'.") from exc
    if is_reparse_or_symlink(dest_root):
        raise WorkspaceSnapshotError(f"Snapshot destination root is a link or reparse point: '{dest_root}'.")
    try:
        if not stat.S_ISDIR(os.lstat(dest_root).st_mode):
            raise WorkspaceSnapshotError(f"Snapshot destination root is not a directory: '{dest_root}'.")
    except FileNotFoundError as exc:
        raise WorkspaceSnapshotError(f"Snapshot destination root vanished: '{dest_root}'.") from exc
    cur = dest_root
    parts = list(rel.parts)
    if any(p in ("..", "/", "\\", "\0") for p in parts):
        raise WorkspaceSnapshotError(f"Invalid snapshot destination path: '{target_dir}'.")
    for part in parts:
        cur = cur / part
        if is_reparse_or_symlink(cur):
            raise WorkspaceSnapshotError(f"Snapshot destination traverses a link or reparse point: '{cur}'.")
        try:
            os.mkdir(cur)
        except FileExistsError:
            pass
        except OSError as exc:
            if _is_disk_full_error(exc):
                raise WorkspaceSnapshotError(f"Disk full while creating snapshot directory '{cur}': {exc}") from exc
            raise
        if is_reparse_or_symlink(cur):
            raise WorkspaceSnapshotError(f"Snapshot destination traverses a link or reparse point: '{cur}'.")
        try:
            st = os.lstat(cur)
        except OSError as exc:
            raise WorkspaceSnapshotError(f"Cannot inspect snapshot destination directory '{cur}': {exc}") from exc
        if not stat.S_ISDIR(st.st_mode):
            raise WorkspaceSnapshotError(f"Snapshot destination component is not a directory: '{cur}'.")


def _win32_normalized_path(path: str | os.PathLike[str]) -> str:
    """Normalize a Windows path for equality: strip the extended prefix, then case-fold."""
    text = _strip_extended_fs_prefix(os.fspath(path))
    return os.path.normcase(os.path.abspath(text))


def _win32_path_strictly_inside(final_path: str, root_resolved: Path) -> bool:
    try:
        candidate = _win32_normalized_path(final_path)
        root = _win32_normalized_path(root_resolved)
        if not candidate or not root:
            return False
        return os.path.commonpath([candidate, root]) == root and candidate != root
    except (OSError, ValueError):
        return False


@contextmanager
def _open_bound_regular_fd(
    root: Path,
    root_resolved: Path,
    parts: Sequence[str],
    *,
    extra_patterns: tuple[str, ...] | None,
) -> Iterator[int]:
    if not parts or any(p in ("", ".", "..") or "\0" in p for p in parts):
        raise WorkspaceSnapshotError(f"Invalid snapshot relative path: {'/'.join(parts)!r}")
    if IS_WINDOWS and any("\\" in p or ":" in p for p in parts):
        raise WorkspaceSnapshotError(f"Invalid snapshot relative path: {'/'.join(parts)!r}")
    if extra_patterns is not None:
        cumulative: list[str] = []
        for index, part in enumerate(parts):
            cumulative.append(part)
            if _is_excluded(part, "/".join(cumulative), extra_patterns, is_top=index == 0):
                raise WorkspaceSnapshotError(f"Snapshot path is excluded: {'/'.join(parts)}")
    if sys.platform != "win32":
        nofollow = getattr(os, "O_NOFOLLOW", 0)
        directory = getattr(os, "O_DIRECTORY", 0)
        cloexec = getattr(os, "O_CLOEXEC", 0)
        nonblock = getattr(os, "O_NONBLOCK", 0)
        if not nofollow or not directory or os.open not in os.supports_dir_fd:
            raise WorkspaceSnapshotError(
                "Descriptor-bound snapshot open requires dir_fd/O_NOFOLLOW/O_DIRECTORY support."
            )
        root_flags = os.O_RDONLY | directory | nofollow | cloexec
        file_flags = os.O_RDONLY | nofollow | nonblock | cloexec
        cur_fd: int | None = None
        fd: int | None = None
        try:
            cur_fd = os.open(str(root_resolved), root_flags)
            for part in parts[:-1]:
                next_fd = os.open(part, root_flags, dir_fd=cur_fd)
                os.close(cur_fd)
                cur_fd = next_fd
            fd = os.open(parts[-1], file_flags, dir_fd=cur_fd)
            os.close(cur_fd)
            cur_fd = None
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise WorkspaceSnapshotError(f"Snapshot path is not a regular file: {'/'.join(parts)}")
            yield fd
        finally:
            if cur_fd is not None:
                try:
                    os.close(cur_fd)
                except OSError:
                    pass
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
        return

    full = root.joinpath(*parts)
    cur = root
    for part in parts:
        cur = cur / part
        if is_reparse_or_symlink(cur):
            raise WorkspaceSnapshotError(
                f"Snapshot path traverses a symlink or reparse point: {'/'.join(parts)}"
            )
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0)
    fd = None
    try:
        fd = os.open(full, flags)
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise WorkspaceSnapshotError(f"Snapshot path is not a regular file: {'/'.join(parts)}")
        final_path = _win32_final_path_for_fd(fd)
        if not final_path:
            raise WorkspaceSnapshotError(f"Cannot resolve the open handle path for snapshot file: {'/'.join(parts)}")
        if not _win32_path_strictly_inside(final_path, root_resolved):
            raise WorkspaceSnapshotError(f"Snapshot file escapes the snapshot root: {'/'.join(parts)}")
        expected = _win32_normalized_path(root_resolved.joinpath(*parts))
        if _win32_normalized_path(final_path) != expected:
            raise WorkspaceSnapshotError(
                f"Snapshot file path does not match the opened relative path: {'/'.join(parts)}"
            )
        try:
            lstat_st = os.lstat(full)
        except OSError as exc:
            raise WorkspaceSnapshotError(f"Snapshot file vanished while opening: {'/'.join(parts)}") from exc
        if not os.path.samestat(st, lstat_st):
            raise WorkspaceSnapshotError(f"Snapshot descriptor no longer matches the path: {'/'.join(parts)}")
        yield fd
    finally:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass


@contextmanager
def _open_snapshot_regular_fd(
    root: Path,
    root_resolved: Path,
    rel: str,
    *,
    extra_patterns: tuple[str, ...],
) -> Iterator[int]:
    """Open `rel` under `root` through a descriptor-bound, no-follow safe open."""
    parts = _snapshot_rel_parts(rel)
    if parts is None:
        raise WorkspaceSnapshotError(f"Invalid snapshot relative path: {rel!r}")
    with _open_bound_regular_fd(root, root_resolved, parts, extra_patterns=extra_patterns) as fd:
        yield fd


_STRICT_COPY_CHUNK = 65_536


def _write_all_bytes(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError(errno.EIO, "short write while copying snapshot file")
        view = view[written:]


def _snapshot_stat_identity_matches(a: os.stat_result, b: os.stat_result) -> bool:
    return (
        int(a.st_dev) == int(b.st_dev)
        and int(a.st_ino) == int(b.st_ino)
        and bool(os.path.samestat(a, b))
    )


def _apply_snapshot_file_metadata(dst_path: Path, st: os.stat_result) -> None:
    mode = stat.S_IMODE(int(st.st_mode))
    try:
        if IS_WINDOWS:
            os.chmod(dst_path, stat.S_IREAD | stat.S_IWRITE)
        else:
            os.chmod(dst_path, mode & 0o777)
    except OSError:
        pass
    try:
        os.utime(dst_path, ns=(int(st.st_atime_ns), int(st.st_mtime_ns)), follow_symlinks=False)
    except (OSError, NotImplementedError, ValueError):
        pass


def _strict_copy_snapshot_file(
    *,
    source: Path,
    source_resolved: Path,
    dest_root: Path,
    dest_path: Path,
    rel: str,
    extra_patterns: tuple[str, ...],
    eff_max_bytes: int,
    copied_bytes: int,
) -> tuple[int, str]:
    """Descriptor-bound streaming copy with exact byte cap, identity checks, and SHA-256 digest."""
    hasher = hashlib.sha256()
    dst_fd: int | None = None
    created = False
    succeeded = False
    try:
        with _open_snapshot_regular_fd(source, source_resolved, rel, extra_patterns=extra_patterns) as src_fd:
            initial = os.fstat(src_fd)
            if not stat.S_ISREG(initial.st_mode):
                raise WorkspaceSnapshotError(f"Snapshot path is not a regular file: '{rel}'.")
            _ensure_snapshot_dest_dir(dest_root, dest_path.parent)
            dst_flags = (
                os.O_WRONLY
                | os.O_CREAT
                | os.O_EXCL
                | getattr(os, "O_BINARY", 0)
                | getattr(os, "O_NOFOLLOW", 0)
                | getattr(os, "O_CLOEXEC", 0)
            )
            dst_fd = os.open(dest_path, dst_flags, 0o600)
            created = True
            total_copied = copied_bytes
            file_written = 0
            while True:
                remaining = eff_max_bytes - total_copied
                chunk = os.read(src_fd, min(_STRICT_COPY_CHUNK, remaining + 1))
                if not chunk:
                    break
                if len(chunk) > remaining:
                    raise WorkspaceSnapshotError(
                        f"Aborted non-Git snapshot copy of '{source}': size exceeded runtime limit "
                        f"({eff_max_bytes // (1024 * 1024)} MiB)."
                    )
                _write_all_bytes(dst_fd, chunk)
                total_copied += len(chunk)
                file_written += len(chunk)
                hasher.update(chunk)
            after = os.fstat(src_fd)
            if (
                file_written != int(initial.st_size)
                or int(after.st_size) != int(initial.st_size)
                or after.st_mtime_ns != initial.st_mtime_ns
                or not _snapshot_stat_identity_matches(initial, after)
            ):
                raise WorkspaceSnapshotError(
                    f"Snapshot file changed while copying '{rel}' (expected {int(initial.st_size)} bytes, "
                    f"wrote {file_written}, current size {int(after.st_size)})."
                )
            if IS_WINDOWS:
                final_path = _win32_final_path_for_fd(src_fd)
                if not final_path or not _win32_path_strictly_inside(final_path, source_resolved):
                    raise WorkspaceSnapshotError(f"Snapshot file escaped the snapshot root while copying: '{rel}'.")
                try:
                    lstat_st = os.lstat(source.joinpath(*rel.split("/")))
                except OSError as exc:
                    raise WorkspaceSnapshotError(f"Snapshot file vanished while copying: '{rel}'.") from exc
                if not os.path.samestat(after, lstat_st):
                    raise WorkspaceSnapshotError(f"Snapshot file was replaced while copying: '{rel}'.")
            if dst_fd is not None:
                os.close(dst_fd)
                dst_fd = None
            _apply_snapshot_file_metadata(dest_path, initial)
        succeeded = True
        return file_written, hasher.hexdigest()
    finally:
        if dst_fd is not None:
            try:
                os.close(dst_fd)
            except OSError:
                pass
        if created and not succeeded:
            try:
                os.unlink(dest_path)
            except OSError:
                pass


_MANIFEST_FAIL_PREFIX = "Snapshot manifest verification failed: "


def _manifest_error(message: str) -> WorkspaceSnapshotError:
    if message.startswith(_MANIFEST_FAIL_PREFIX):
        return WorkspaceSnapshotError(message)
    return WorkspaceSnapshotError(_MANIFEST_FAIL_PREFIX + message)


def _hash_regular_fd_bounded(fd: int, *, remaining_cap: int) -> tuple[str, int]:
    if remaining_cap < 0:
        raise _manifest_error("snapshot exceeds max_bytes budget")
    hasher = hashlib.sha256()
    total = 0
    while True:
        remaining = remaining_cap - total
        chunk = os.read(fd, min(_STRICT_COPY_CHUNK, remaining + 1))
        if not chunk:
            break
        if len(chunk) > remaining:
            raise _manifest_error(f"snapshot exceeds max_bytes budget ({remaining_cap} bytes remaining)")
        hasher.update(chunk)
        total += len(chunk)
    return hasher.hexdigest(), total


def _source_snapshot_manifest(
    source: Path,
    selection: _SnapshotSelection,
    extra_patterns: tuple[str, ...],
    *,
    eff_max_files: int,
    eff_max_bytes: int,
    ignorable_frozen_excludes: Collection[str] = (),
) -> dict[str, str]:
    manifest: dict[str, str] = {}
    if not source.exists():
        return manifest
    try:
        root_resolved = source.resolve()
    except OSError as exc:
        raise _manifest_error(f"cannot resolve source '{source}': {exc}") from exc
    total_bytes = 0
    stack: list[tuple[Path, str, bool]] = [(source, "", True)]
    while stack:
        cur_dir, rel_prefix, is_top = stack.pop()
        try:
            with os.scandir(cur_dir) as it:
                entries = list(it)
        except FileNotFoundError as exc:
            if is_top:
                raise _manifest_error(f"source directory vanished: '{cur_dir}'") from exc
            continue
        except OSError as exc:
            raise _manifest_error(f"cannot scan source directory '{cur_dir}': {exc}") from exc
        for entry in entries:
            name = entry.name
            rel = f"{rel_prefix}/{name}" if rel_prefix else name
            full = Path(entry.path)
            if _is_excluded(name, rel, extra_patterns, is_top=is_top):
                _raise_if_frozen_exclude_not_ignorable(
                    name=name,
                    rel=rel,
                    src_path=full,
                    extra_patterns=extra_patterns,
                    ignorable_names=ignorable_frozen_excludes,
                    selection=selection,
                    is_top=is_top,
                    could_be_dir=_snapshot_entry_could_be_dir(entry, full),
                )
                continue
            try:
                if is_reparse_or_symlink(full):
                    continue
                if entry.is_dir(follow_symlinks=False):
                    if selection.dir_allowed(rel):
                        stack.append((full, rel, False))
                    continue
                if not entry.is_file(follow_symlinks=False):
                    continue
                if not selection.file_allowed(rel):
                    continue
            except FileNotFoundError as exc:
                raise _manifest_error(f"source entry vanished during verification: '{rel}'") from exc
            except OSError as exc:
                raise _manifest_error(f"cannot inspect source entry '{rel}': {exc}") from exc
            if len(manifest) + 1 > eff_max_files:
                raise _manifest_error(f"source file count exceeds max_files ({eff_max_files})")
            try:
                with _open_snapshot_regular_fd(source, root_resolved, rel, extra_patterns=extra_patterns) as fd:
                    initial = os.fstat(fd)
                    if not stat.S_ISREG(initial.st_mode):
                        raise _manifest_error(f"source path is not a regular file: '{rel}'")
                    digest, file_bytes = _hash_regular_fd_bounded(
                        fd, remaining_cap=eff_max_bytes - total_bytes
                    )
                    after = os.fstat(fd)
                    if (
                        file_bytes != int(initial.st_size)
                        or int(after.st_size) != int(initial.st_size)
                        or after.st_mtime_ns != initial.st_mtime_ns
                        or not _snapshot_stat_identity_matches(initial, after)
                    ):
                        raise _manifest_error(f"source file changed while hashing: '{rel}'")
            except WorkspaceSnapshotError as exc:
                raise _manifest_error(str(exc)) from exc
            except FileNotFoundError as exc:
                raise _manifest_error(f"source file vanished during verification: '{rel}'") from exc
            except OSError as exc:
                raise _manifest_error(f"cannot read source file '{rel}': {exc}") from exc
            total_bytes += file_bytes
            manifest[rel] = digest
    return manifest


def _destination_snapshot_manifest(
    dest: Path,
    *,
    eff_max_files: int,
    eff_max_bytes: int,
) -> dict[str, str]:
    manifest: dict[str, str] = {}
    if not dest.exists():
        if os.path.lexists(dest) or is_reparse_or_symlink(dest):
            raise _manifest_error(f"destination is a dangling link or missing target: '{dest}'")
        return manifest
    if is_reparse_or_symlink(dest):
        raise _manifest_error(f"destination root is a link or reparse point: '{dest}'")
    try:
        is_dir = dest.is_dir()
    except OSError as exc:
        raise _manifest_error(f"cannot inspect destination '{dest}': {exc}") from exc
    if not is_dir:
        raise _manifest_error(f"destination is not a directory: '{dest}'")
    try:
        dest_resolved = dest.resolve()
    except OSError as exc:
        raise _manifest_error(f"cannot resolve destination '{dest}': {exc}") from exc
    total_bytes = 0
    stack: list[tuple[Path, str]] = [(dest, "")]
    while stack:
        cur_dir, rel_prefix = stack.pop()
        try:
            with os.scandir(cur_dir) as it:
                entries = list(it)
        except OSError as exc:
            raise _manifest_error(f"cannot scan destination directory '{cur_dir}': {exc}") from exc
        for entry in entries:
            name = entry.name
            rel = f"{rel_prefix}/{name}" if rel_prefix else name
            full = Path(entry.path)
            try:
                if is_reparse_or_symlink(full):
                    raise _manifest_error(f"destination contains a link or reparse point: '{rel}'")
                if entry.is_dir(follow_symlinks=False):
                    stack.append((full, rel))
                    continue
                if not entry.is_file(follow_symlinks=False):
                    raise _manifest_error(f"destination contains a non-regular entry: '{rel}'")
            except WorkspaceSnapshotError:
                raise
            except OSError as exc:
                raise _manifest_error(f"cannot inspect destination entry '{rel}': {exc}") from exc
            if len(manifest) + 1 > eff_max_files:
                raise _manifest_error(f"destination file count exceeds max_files ({eff_max_files})")
            parts = _snapshot_rel_parts(rel)
            if parts is None:
                raise _manifest_error(f"invalid destination path: '{rel}'")
            try:
                with _open_bound_regular_fd(dest, dest_resolved, parts, extra_patterns=None) as fd:
                    initial = os.fstat(fd)
                    if not stat.S_ISREG(initial.st_mode):
                        raise _manifest_error(f"destination entry is not a regular file: '{rel}'")
                    digest, file_bytes = _hash_regular_fd_bounded(
                        fd, remaining_cap=eff_max_bytes - total_bytes
                    )
                    after = os.fstat(fd)
                    if (
                        file_bytes != int(initial.st_size)
                        or int(after.st_size) != int(initial.st_size)
                        or after.st_mtime_ns != initial.st_mtime_ns
                        or not _snapshot_stat_identity_matches(initial, after)
                    ):
                        raise _manifest_error(f"destination file changed while hashing: '{rel}'")
            except WorkspaceSnapshotError as exc:
                raise _manifest_error(str(exc)) from exc
            except OSError as exc:
                raise _manifest_error(f"cannot read destination file '{rel}': {exc}") from exc
            total_bytes += file_bytes
            manifest[rel] = digest
    return manifest


def _verify_snapshot_manifest(
    source: Path,
    dest: Path,
    expected: Mapping[str, str],
    *,
    include_paths: Sequence[str] | None,
    extra_excludes: Sequence[str],
    max_files: int | None,
    max_bytes: int | None,
    ignorable_frozen_excludes: Collection[str] = (),
) -> None:
    """Re-enumerate source/dest under the shared selection and require exact key+digest equality."""
    eff_max_bytes = max_bytes if (max_bytes is not None and max_bytes > 0) else _env_int(
        "OH_BROS_MAX_SNAPSHOT_BYTES", DEFAULT_MAX_SNAPSHOT_BYTES, minimum=1
    )
    eff_max_files = max_files if (max_files is not None and max_files > 0) else _env_int(
        "OH_BROS_MAX_SNAPSHOT_FILES", DEFAULT_MAX_SNAPSHOT_FILES, minimum=1
    )
    extra_patterns = _normalize_excludes(extra_excludes)
    selection = _SnapshotSelection.build(include_paths)
    expected_manifest = dict(expected)
    source_manifest = _source_snapshot_manifest(
        source,
        selection,
        extra_patterns,
        eff_max_files=eff_max_files,
        eff_max_bytes=eff_max_bytes,
        ignorable_frozen_excludes=ignorable_frozen_excludes,
    )
    dest_manifest = _destination_snapshot_manifest(
        dest,
        eff_max_files=eff_max_files,
        eff_max_bytes=eff_max_bytes,
    )
    if source_manifest == expected_manifest and dest_manifest == expected_manifest:
        return
    details: list[str] = []
    for label, actual in (("source", source_manifest), ("destination", dest_manifest)):
        missing = sorted(set(expected_manifest) - set(actual))
        extra = sorted(set(actual) - set(expected_manifest))
        changed = sorted(
            path for path in (set(actual) & set(expected_manifest)) if actual[path] != expected_manifest[path]
        )
        if missing:
            details.append(f"{label} missing {len(missing)} path(s), e.g. {missing[:5]}")
        if extra:
            details.append(f"{label} has {len(extra)} unexpected path(s), e.g. {extra[:5]}")
        if changed:
            details.append(f"{label} digest mismatch for {len(changed)} path(s), e.g. {changed[:5]}")
    if not details:
        details.append("manifest mismatch")
    raise WorkspaceSnapshotError(_MANIFEST_FAIL_PREFIX + "; ".join(details))


verify_snapshot_manifest = _verify_snapshot_manifest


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
    include_paths: Sequence[str] | None = None,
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
    selection = _SnapshotSelection.build(include_paths)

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
        if selection.bounded:
            raise WorkspaceSnapshotError("replay_paths matched no regular files")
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
                    if selection.dir_allowed(rel):
                        stack.append((full, rel, False))
                    continue
                if not entry.is_file(follow_symlinks=False):
                    continue
                if not selection.file_allowed(rel):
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
            selection.note_selected(rel)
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

    selection.validate_complete()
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


def copy_tree_without_links(
    source: Path,
    dest: Path,
    *,
    extra_excludes: Iterable[str] | None = None,
    max_bytes: int | None = None,
    max_files: int | None = None,
    include_paths: Sequence[str] | None = None,
    strict_fd: bool = False,
    record_hashes: dict[str, str] | None = None,
    required_frozen_paths: Sequence[str] = (),
    ignorable_frozen_excludes: Collection[str] = (),
) -> None:
    """Copy a project tree (skipping `.git`/`.venv`/`node_modules`/`__pycache__`, configured excludes,
    ALL symlinks/junctions and secret files such as `.env*` / `.envrc` / `*.pem` / `*.key`).

    Enforces runtime byte/file caps during copy (closing TOCTOU growth races) and fails fast on
    disk-full errors (`ENOSPC` / WinError 112) by raising `WorkspaceSnapshotError`.
    """
    if record_hashes is not None and not strict_fd:
        raise ValueError("record_hashes requires strict_fd=True")
    selection = _SnapshotSelection.build(include_paths, required_frozen_paths)
    try:
        dest.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        if _is_disk_full_error(exc):
            raise WorkspaceSnapshotError(f"Disk full while creating snapshot directory '{dest}': {exc}") from exc
        raise
    if not source.exists():
        selection.validate_complete()
        return

    eff_max_bytes = max_bytes if (max_bytes is not None and max_bytes > 0) else _env_int(
        "OH_BROS_MAX_SNAPSHOT_BYTES", DEFAULT_MAX_SNAPSHOT_BYTES, minimum=1
    )
    eff_max_files = max_files if (max_files is not None and max_files > 0) else _env_int(
        "OH_BROS_MAX_SNAPSHOT_FILES", DEFAULT_MAX_SNAPSHOT_FILES, minimum=1
    )
    extra_patterns = _normalize_excludes(extra_excludes)
    source_resolved: Path = source
    if strict_fd:
        source_resolved = source.resolve()
    copied_files = 0
    copied_bytes = 0
    stack: list[tuple[Path, Path, str, bool]] = [(source, dest, "", True)]

    while stack:
        src_dir, dst_dir, rel_prefix, is_top = stack.pop()
        try:
            with os.scandir(src_dir) as it:
                entries = list(it)
        except FileNotFoundError as exc:
            if strict_fd:
                raise WorkspaceSnapshotError(
                    f"Snapshot directory vanished during strict copy: '{src_dir}'."
                ) from exc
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
            src_path = Path(entry.path)
            if _is_excluded(name, rel, extra_patterns, is_top=is_top):
                _raise_if_frozen_exclude_not_ignorable(
                    name=name,
                    rel=rel,
                    src_path=src_path,
                    extra_patterns=extra_patterns,
                    ignorable_names=ignorable_frozen_excludes,
                    selection=selection,
                    is_top=is_top,
                    could_be_dir=_snapshot_entry_could_be_dir(entry, src_path),
                )
                continue
            dst_path = dst_dir / name
            try:
                if is_reparse_or_symlink(src_path):
                    if selection.has_frozen:
                        selection.check_skipped(rel, "is a symlink or reparse point", could_be_dir=True)
                    continue
                if entry.is_dir(follow_symlinks=False):
                    if not selection.dir_allowed(rel):
                        continue
                    if strict_fd:
                        _ensure_snapshot_dest_dir(dest, dst_path)
                    else:
                        dst_path.mkdir(parents=True, exist_ok=True)
                    stack.append((src_path, dst_path, rel, False))
                    continue
                if not entry.is_file(follow_symlinks=False):
                    if selection.has_frozen:
                        selection.check_skipped(rel, "is not a regular file", could_be_dir=False)
                    continue
                if not selection.file_allowed(rel):
                    continue
                if strict_fd:
                    copied_files += 1
                    if copied_files > eff_max_files:
                        raise WorkspaceSnapshotError(
                            f"Aborted non-Git snapshot copy of '{source}': file count exceeded runtime limit "
                            f"({eff_max_files} files)."
                        )
                    file_written, digest = _strict_copy_snapshot_file(
                        source=source,
                        source_resolved=source_resolved,
                        dest_root=dest,
                        dest_path=dst_path,
                        rel=rel,
                        extra_patterns=extra_patterns,
                        eff_max_bytes=eff_max_bytes,
                        copied_bytes=copied_bytes,
                    )
                    copied_bytes += file_written
                    if record_hashes is not None:
                        record_hashes[rel] = digest
                    selection.note_selected(rel)
                else:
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
                    selection.note_selected(rel)
            except WorkspaceSnapshotError:
                raise
            except FileNotFoundError as exc:
                if strict_fd:
                    raise WorkspaceSnapshotError(
                        f"Snapshot entry vanished during strict copy: '{rel}'."
                    ) from exc
                if selection.matches_frozen(rel):
                    raise WorkspaceSnapshotError(
                        f"Required frozen path '{rel}' could not be read safely: {exc}"
                    ) from exc
                continue  # entry vanished mid-scan: skip only this transient entry
            except OSError as exc:
                if _is_disk_full_error(exc):
                    raise WorkspaceSnapshotError(
                        f"Disk full while copying snapshot file '{rel}' to '{dst_path}': {exc}"
                    ) from exc
                if selection.matches_frozen(rel):
                    raise WorkspaceSnapshotError(
                        f"Required frozen path '{rel}' could not be read safely: {exc}"
                    ) from exc
                if strict_fd:
                    raise WorkspaceSnapshotError(
                        f"Failed to copy snapshot file '{rel}' to '{dst_path}': {exc}"
                    ) from exc
                raise  # fail closed: permission / IO errors must never be silently swallowed
    selection.validate_complete()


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
        if is_portal_path(rel):
            continue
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
    norm_touched = sorted({_normalize_rel_path(p) for p in touched_files if _normalize_rel_path(p) and not is_portal_path(p)})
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
    if ws.mode == "arena_view":
        root = ws.work_dir.parent
        if ws.readonly_manifest != root / "arena_view.json" or not re.fullmatch(r"a[1-9][0-9]*", root.name):
            raise WorkspaceSnapshotError("Invalid arena workspace")
        verify_arena_view(run_dir=root.parents[2], task_id=root.parent.name, attempt=int(root.name[1:]), view=ws.work_dir)
        return obs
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
        diff_res = _run_git(ws.work_dir, [*_QUOTE_OFF, "diff", "--ignore-cr-at-eol", "--no-renames", ws.base_commit, "--", _PORTAL_EXCLUDE])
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
            if is_portal_path(fname):
                continue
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
            if xy == "??" and path and not is_portal_path(path):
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
            if rel not in after and not is_portal_path(rel):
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


def _readonly_source_locations(
    run_dir: Path, project_root: Path, task_id: str, attempt: int, source: Path,
) -> Path:
    if not task_id or Path(task_id).name != task_id or task_id in (".", "..") or attempt < 1:
        raise WorkspaceSnapshotError("Invalid read-only source attempt identity")
    target = run_dir / "tasks" / task_id / f"a{attempt}"
    if (
        not source.is_dir()
        or _same_or_contains_root(run_dir, project_root)
        or any(
            is_reparse_or_symlink(p)
            for p in (run_dir, source, target.parent.parent, target.parent, target)
        )
    ):
        raise WorkspaceSnapshotError("Unsafe or missing read-only source tree or attempt directory")
    return target


def allocate_readonly_source_view(
    *,
    run_dir: Path,
    task_id: str,
    attempt: int,
    project_root: Path,
    source: Path,
    source_tree_digest: str = "",
    review_binding_proof: str = "",
    max_files: int | None = None,
    max_bytes: int | None = None,
) -> PreparedWorkspace:
    """Allocate a private read-only source view `a<attempt>/readonly-src-<hex>/` + `readonly_source_view.json`."""
    target = _readonly_source_locations(run_dir, project_root, task_id, attempt, source)
    max_files = max_files or DEFAULT_MAX_SNAPSHOT_FILES
    max_bytes = max_bytes or DEFAULT_MAX_SNAPSHOT_BYTES
    preflight_snapshot_budget(
        source,
        target.parent,
        extra_excludes=READONLY_INTEGRATION_EXCLUDES,
        max_files=max_files,
        max_bytes=max_bytes,
        copies=1,
    )
    target.mkdir(parents=True, exist_ok=True)
    manifest = target / "readonly_source_view.json"
    view = Path(tempfile.mkdtemp(dir=target, prefix="readonly-src-"))
    try:
        copy_tree_without_links(
            source,
            view,
            extra_excludes=READONLY_INTEGRATION_EXCLUDES,
            max_files=max_files,
            max_bytes=max_bytes,
        )
        for parent, _, files in os.walk(view, topdown=False):
            for name in files:
                entry = Path(parent) / name
                entry.chmod(entry.stat().st_mode & ~0o222)
            Path(parent).chmod(Path(parent).stat().st_mode & ~0o222)
        hashes = _readonly_hashes(view, source=False, max_files=max_files, max_bytes=max_bytes)
        if hashes != _readonly_hashes(source, source=True, max_files=max_files, max_bytes=max_bytes):
            raise WorkspaceSnapshotError("Source tree changed while copying the read-only source view")
        digest = hashlib.sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest()
        view_id = view.name
        write_bytes_atomic(
            manifest,
            json.dumps(
                {
                    "view_kind": "readonly_source",
                    "view_id": view_id,
                    "run_id": run_dir.name,
                    "task_id": task_id,
                    "attempt": attempt,
                    "view_path": str(view),
                    "source_path": str(source.resolve()),
                    "state_digest": digest,
                    "source_tree_digest": source_tree_digest or digest,
                    "review_binding_proof": review_binding_proof,
                    "file_hashes": hashes,
                    "max_files": max_files,
                    "max_bytes": max_bytes,
                }
            ).encode(),
        )
        return PreparedWorkspace(
            "dir_snapshot",
            view,
            project_root,
            disposable=True,
            baseline_hashes=hashes,
            readonly_manifest=manifest,
        )
    except BaseException:
        _remove_readonly_copy(view)
        raise


def verify_readonly_source_view(
    *,
    run_dir: Path,
    task_id: str,
    attempt: int,
    project_root: Path,
    source: Path,
    view: Path,
) -> dict[str, Any]:
    """Verify a `readonly-src-*` view and its `readonly_source_view.json` manifest fail-closed."""
    target = _readonly_source_locations(run_dir, project_root, task_id, attempt, source)
    manifest = target / "readonly_source_view.json"
    if (
        view.parent != target
        or not view.name.startswith("readonly-src-")
        or not view.is_dir()
        or is_reparse_or_symlink(view)
        or is_reparse_or_symlink(manifest)
        or not manifest.is_file()
    ):
        raise WorkspaceSnapshotError("Read-only source view is missing or outside the bound attempt")
    record = json.loads(manifest.read_bytes())
    if record.get("view_kind") != "readonly_source":
        raise WorkspaceSnapshotError("Unexpected view_kind in readonly_source_view.json")
    if (
        record.get("run_id"),
        record.get("task_id"),
        record.get("attempt"),
        record.get("view_path"),
        record.get("view_id"),
    ) != (run_dir.name, task_id, attempt, str(view), view.name):
        raise WorkspaceSnapshotError("Stale read-only source view generation; re-prepare the task")
    hashes = _readonly_hashes(view, source=False, max_files=record["max_files"], max_bytes=record["max_bytes"])
    live = _readonly_hashes(source, source=True, max_files=record["max_files"], max_bytes=record["max_bytes"])
    digest = hashlib.sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest()
    if hashes != live or hashes != record["file_hashes"] or digest != record["state_digest"]:
        raise WorkspaceSnapshotError("Read-only source snapshot or live source tree changed; re-prepare the task")
    return {
        "worktree_path": str(view),
        "view_kind": "readonly_source",
        "view_id": view.name,
        "state_digest": digest,
        "source_tree_digest": str(record.get("source_tree_digest") or digest),
        "review_binding_proof": str(record.get("review_binding_proof") or ""),
    }


def cleanup_readonly_source_view(task_dir: Path, view: Path) -> None:
    """Safely remove a private `readonly-src-*` view and its manifest inside `task_dir`."""
    try:
        if (
            view.parent.parent != task_dir
            or not re.fullmatch(r"a[1-9][0-9]*", view.parent.name)
            or not view.name.startswith("readonly-src-")
            or any(is_reparse_or_symlink(p) for p in (task_dir, view.parent, view))
        ):
            return
        if view.exists():
            _remove_readonly_copy(view)
        manifest = view.parent / "readonly_source_view.json"
        if manifest.exists() and not is_reparse_or_symlink(manifest):
            manifest.unlink(missing_ok=True)
    except OSError:
        pass


def cleanup_workspace(ws: PreparedWorkspace) -> None:
    """Safely remove disposable worktrees or snapshots (never deletes a `direct` or live project root)."""
    if ws.mode == "direct" or _same_or_contains_root(ws.work_dir, ws.project_root):
        return
    if ws.mode == "arena_view":
        if ws.disposable and ws.readonly_manifest is not None:
            cleanup_arena_view(ws.readonly_manifest.parent.parent, ws.work_dir)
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


def _attempt_dir(run_dir: Path, task_id: str, attempt: int) -> Path:
    if not re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9_.-]*", task_id) or type(attempt) is not int or attempt < 1:
        raise WorkspaceSnapshotError("Invalid arena attempt")
    root = run_dir / "tasks" / task_id / f"a{attempt}"
    if ".." in root.parts or any(is_reparse_or_symlink(p) for p in (run_dir.parent, run_dir, root.parent.parent, root.parent, root)):
        raise WorkspaceSnapshotError("Unsafe arena attempt directory")
    return root


def _regular(path: Path) -> os.stat_result:
    info = path.lstat()
    if is_reparse_or_symlink(path) or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise WorkspaceSnapshotError("Unsafe arena file")
    return info


def _part_name(key: str) -> str:
    name = key.removeprefix("parts/")
    if (not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", name) or name.endswith(".")
            or re.fullmatch(r"(?i:con|prn|aux|nul|com\d|lpt\d)", name.split(".")[0])):
        raise WorkspaceSnapshotError("Invalid arena part name")
    return name


def _digest(record: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(record, sort_keys=True).encode()).hexdigest()


def read_workspace_record(run_dir: Path, path: Path) -> dict[str, Any]:
    """Load host metadata with the same single-link, bounded read as the sealed pack."""
    record = json.loads(_arena_file(run_dir, path, 16 << 20), object_pairs_hook=_reject_duplicate_json_keys)
    if not isinstance(record, dict):
        raise WorkspaceSnapshotError("Invalid read-only workspace record")
    return record


def allocate_arena_view(
    *, run_dir: Path, task_id: str, attempt: int, project_root: Path, pack_sha256: str, delivery_id: str,
    parts: Mapping[str, bytes] | tuple[()] = (),
) -> PreparedWorkspace:
    root = _attempt_dir(run_dir, task_id, attempt)
    if not re.fullmatch("[a-f0-9]{64}", pack_sha256) or not delivery_id:
        raise WorkspaceSnapshotError("Invalid arena delivery binding")
    root.mkdir(parents=True, exist_ok=True)
    manifest = root / "arena_view.json"
    if is_reparse_or_symlink(manifest) or manifest.exists():
        _regular(manifest)
    view = root / f"arena-view-{secrets.token_hex(6)}"
    view.mkdir(mode=0o700)
    try:
        expected: dict[str, str] = {}
        if parts:
            folder = view / "parts"
            folder.mkdir(mode=0o700)
            for key, data in parts.items():
                entry = folder / _part_name(key)
                with entry.open("xb") as stream:
                    stream.write(data)
                _regular(entry)
                entry.chmod(0o400)
                expected[entry.relative_to(view).as_posix()] = hashlib.sha256(data).hexdigest()
            folder.chmod(0o500)
        view.chmod(0o500)
        record: dict[str, Any] = {
            "view_kind": "arena", "view_id": view.name, "delivery_id": delivery_id, "pack_sha256": pack_sha256,
            "expected_files": expected, "attempt": attempt, "readonly": True, "worktree_path": str(view),
        }
        record["state_digest"] = _digest(record)
        write_text_atomic(manifest, json.dumps(record))
        return PreparedWorkspace("arena_view", view, project_root, disposable=True, readonly_manifest=manifest)
    except BaseException:
        cleanup_arena_view(root.parent, view)
        raise


def _entries(view: Path, *, readonly: bool) -> tuple[list[Path], list[Path]]:
    """Inspect the entire shallow tree before making any changes to permissions."""
    dirs = [view]
    files = []
    for folder in dirs:
        if is_reparse_or_symlink(folder) or not folder.is_dir():
            raise WorkspaceSnapshotError("Missing or unsafe arena directory")
        if readonly and os.name != "nt" and folder.stat().st_mode & 0o222:
            raise WorkspaceSnapshotError("Writable arena directory")
        for path in folder.iterdir():
            if folder == view and path.name == "parts":
                dirs.append(path)
                continue
            info = _regular(path)
            if readonly and (folder == view or info.st_mode & 0o222):
                raise WorkspaceSnapshotError("Unexpected or writable arena file")
            files.append(path)
    return dirs, files


def _verified_record(*, run_dir: Path, task_id: str, attempt: int, view: Path) -> dict[str, Any]:
    root = _attempt_dir(run_dir, task_id, attempt)
    if view.parent != root or not re.fullmatch("arena-view-[0-9a-f]{12}", view.name):
        raise WorkspaceSnapshotError("Arena view outside its bound attempt")
    try:
        record = read_workspace_record(run_dir, root / "arena_view.json")
        digest = record.pop("state_digest")
        if (record["view_kind"] != "arena" or record["view_id"] != view.name or record["attempt"] != attempt
                or record["worktree_path"] != str(view) or record["readonly"] is not True
                or not re.fullmatch("[a-f0-9]{64}", record["pack_sha256"])
                or not isinstance(record["delivery_id"], str) or not record["delivery_id"] or digest != _digest(record)):
            raise WorkspaceSnapshotError("Stale arena binding")
        expected = record["expected_files"]
        dirs, files = _entries(view, readonly=True)
        if (not isinstance(expected, dict) or len(dirs) != 1 + bool(expected)
                or {p.relative_to(view).as_posix() for p in files} != set(expected)):
            raise WorkspaceSnapshotError("Arena file set changed")
        for path in files:
            if _sha256_regular_file_nofollow(path, view.resolve()) != expected["parts/" + _part_name(path.name)]:
                raise WorkspaceSnapshotError("Arena content changed")
        return dict(record, state_digest=digest)
    except (OSError, ValueError, KeyError, TypeError, RecursionError) as exc:
        raise WorkspaceSnapshotError("Missing or invalid arena view") from exc


def verify_arena_view(*, run_dir: Path, task_id: str, attempt: int, view: Path) -> dict[str, Any]:
    record = _verified_record(run_dir=run_dir, task_id=task_id, attempt=attempt, view=view)
    return {key: record[key] for key in (
        "view_kind", "view_id", "delivery_id", "pack_sha256", "worktree_path", "state_digest",
    )}


def arena_read_path(*, run_dir: Path, task_id: str, attempt: int, view: Path, raw: str) -> Path | None:
    """Receipts name only verified files in this judge's view, including for relative reads."""
    path = Path(raw.replace("\\", "/"))
    if ".." in path.parts or (path.anchor and not path.is_absolute()):
        return None
    try:
        relative = (view / path).relative_to(view).as_posix()
        record = _verified_record(run_dir=run_dir, task_id=task_id, attempt=attempt, view=view)
    except (ValueError, OSError, WorkspaceSnapshotError):
        return None
    return view / relative if relative in record["expected_files"] else None


def cleanup_arena_view(task_dir: Path, view: Path) -> None:
    if (view.parent.parent != task_dir or not re.fullmatch(r"a[1-9][0-9]*", view.parent.name)
            or not re.fullmatch(r"arena-view-[0-9a-f]{12}", view.name) or ".." in view.parts):
        return
    try:
        if any(is_reparse_or_symlink(p) for p in (view.parent, *view.parent.parents)):
            return
        dirs, files = _entries(view, readonly=False)
        for folder in dirs:
            folder.chmod(0o700)
        for path in files:
            _regular(path)
            if os.name == "nt":
                path.chmod(0o600)
            path.unlink()
        for folder in reversed(dirs):
            folder.rmdir()
    except (OSError, WorkspaceSnapshotError):
        # Never fall back to a recursive delete on an untrusted tree.
        return


share_legacy_bindings(__name__, safe_io, ("IS_WINDOWS",))
