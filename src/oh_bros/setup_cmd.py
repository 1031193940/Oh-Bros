"""Universal setup, doctor, clean, and uninstall commands (`oh-bros setup|doctor|uninstall|clean`)."""

from __future__ import annotations

import json
import os
import secrets
import shlex
import shutil
import sqlite3
import stat
import subprocess
import sys
from collections.abc import Collection, Iterator
from contextlib import ExitStack, closing, contextmanager, suppress
from datetime import datetime, timezone
from importlib import resources
from pathlib import Path
from typing import Any, NoReturn

from oh_bros import __version__
from oh_bros.ports import parse_utc_iso as _parse_utc_iso
from oh_bros.contracts import (
    AccessMode, AgentRecord, AuthState, BreakerState, CredentialStatus, ExecutorKind,
    HealthLevel, ModelTier, RiskLevel, TaskBrief, TaskRole, load_perf_rollout_config_with_diagnostics,
)
from oh_bros.discovery.engine import DiscoveryEngine, resolve_host_native_family
from oh_bros.paths import APP_NAME, OhBrosPaths, _lexical_path, ensure_dirs, load_yaml_file, resolve_paths, resolve_state_dirs_lexical, resolve_worktree_root
from oh_bros.routing.policy import load_routing_policy_safe
from oh_bros.routing.router import Router
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, pid_is_alive
from oh_bros.workspace.isolation import _win32_final_path_for_fd, is_reparse_or_symlink

# Skills bundled into the installed plugin (single source of truth for setup, docs & tests).
PLUGIN_SKILL_NAMES: tuple[str, ...] = (
    "bros-orchestrate",
    "bros-review",
    "bros-why",
    "bros-how",
    "bros-arena",
    "bros-forge",
    "bros-interrogate",
    "bros-bugfix",
    "bros-crucible",
)
# Obsolete pre-rename skill dirs removed during in-place setup/upgrade.
_LEGACY_SKILL_DIRS: tuple[str, ...] = ("orchestrate", "review")


def _reject_dotdot(raw: Path | str) -> Path:
    """Reject any `'..'` traversal segment BEFORE `os.path.abspath` lexical folding."""
    expanded = os.path.expanduser(str(raw))
    if ".." in Path(expanded).parts:
        raise OSError(f"Refusing path containing '..' traversal segment: {raw}")
    return Path(os.path.abspath(expanded))


def _write_path_components(dest_dir: Path, target: Path) -> list[Path]:
    """`dest_dir` plus every component from `dest_dir` down to `target` (inclusive).

    Out-of-tree `target` (outside `dest_dir`) must fail closed BEFORE any syscall: a
    swallowed `ValueError` would silently skip containment verification."""
    try:
        rel_parts = target.relative_to(dest_dir).parts
    except ValueError as exc:
        raise OSError(f"Refusing to write plugin asset outside plugin dir {dest_dir}: {target}") from exc
    if ".." in rel_parts:
        raise OSError(f"Refusing to write plugin asset with parent traversal '..': {target}")
    components = [dest_dir]
    cur = dest_dir
    for part in rel_parts:
        cur = cur / part
        components.append(cur)
    return components


def _assert_no_reparse_on_write_path(dest_dir: Path, target: Path) -> None:
    """Fail closed BEFORE any `.mkdir()`/file write: refuse to create or modify `target`
    (at or under `dest_dir`) when `dest_dir` itself, any existing intermediate component, or
    `target` is a symlink/junction/reparse point — or cannot be safely lstat-ed (OSError) —
    so a stale/hostile link can never redirect plugin asset writes outside `dest_dir`.
    Uses strict `os.lstat`: only FileNotFoundError counts as "missing" (`os.path.lexists` swallows errors)."""
    for comp in _write_path_components(dest_dir, target):
        try:
            os.lstat(comp)
        except FileNotFoundError:
            break  # A missing component means nothing deeper exists yet to check.
        except OSError as exc:
            raise OSError(f"Refusing to write plugin asset through unverified path: {comp}") from exc
        try:
            flagged = is_reparse_or_symlink(comp)
        except OSError as exc:
            raise OSError(
                f"Refusing to write plugin asset through symlink/reparse path: {comp}"
            ) from exc
        if flagged and not _is_macos_os_root_symlink(comp):
            raise OSError(f"Refusing to write plugin asset through symlink/reparse path: {comp}")


def _is_macos_os_root_symlink(comp: Path) -> bool:
    """Allow only macOS's standard root OS symlinks (`/tmp`, `/var`, `/etc` -> `private/*`)."""
    if sys.platform != "darwin" or comp not in (Path("/tmp"), Path("/var"), Path("/etc")):
        return False
    try:
        target = os.readlink(comp)
    except OSError:
        return False
    return target in (f"private/{comp.name}", f"/private/{comp.name}")


def _assert_no_reparse_ancestors(path: Path) -> None:
    """Fail closed if any existing ancestor from filesystem root down to `path` is a symlink/reparse point."""
    abs_path = Path(os.path.abspath(str(path)))
    cur = Path(abs_path.anchor)
    for part in abs_path.relative_to(cur).parts:
        cur = cur / part
        try:
            os.lstat(cur)
        except FileNotFoundError:
            break
        except OSError as exc:
            raise OSError(f"Refusing to write plugin asset through unverified path: {cur}") from exc
        try:
            flagged = is_reparse_or_symlink(cur)
        except OSError as exc:
            raise OSError(f"Refusing to write plugin asset through symlink/reparse path: {cur}") from exc
        if flagged and not _is_macos_os_root_symlink(cur):
            raise OSError(f"Refusing to write plugin asset through symlink/reparse path: {cur}")


def _supports_posix_fd_bound_write(
    *,
    platform_name: str = sys.platform,
    supports_dir_fd: Collection[object] | None = None,
    has_nofollow: bool | None = None,
    has_directory: bool | None = None,
) -> bool:
    """Return True when POSIX `dir_fd` + `O_NOFOLLOW`/`O_DIRECTORY` primitives are available.

    CPython 3.12 registers `HAVE_RENAMEAT` on `os.rename` only (not `os.replace`), even though
    `os.replace` shares `renameat` and accepts `src_dir_fd`/`dst_dir_fd`."""
    if platform_name == "win32":
        return False
    if has_nofollow is None:
        has_nofollow = hasattr(os, "O_NOFOLLOW")
    if has_directory is None:
        has_directory = hasattr(os, "O_DIRECTORY")
    if not (has_nofollow and has_directory):
        return False
    supported = getattr(os, "supports_dir_fd", frozenset()) if supports_dir_fd is None else supports_dir_fd
    return {os.open, os.rename, os.mkdir, os.unlink, os.rmdir, os.stat}.issubset(supported)


# POSIX fd-bound writes: `dir_fd` + O_NOFOLLOW bind resolution to an open directory descriptor.
_FD_BOUND_WRITE = _supports_posix_fd_bound_write()


def _posix_dir_flags() -> int:
    return os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)


def _normalize_win32_path(raw: str) -> str:
    """Strip extended-length prefixes, normalize separators, and trim non-root trailing slashes."""
    s = raw.replace("/", "\\")
    if s[:8].upper() == "\\\\?\\UNC\\":
        s = "\\\\" + s[8:]
    elif s.startswith("\\\\?\\"):
        s = s[4:]
    if len(s) >= 2 and s[0].isalpha() and s[1] == ":":
        rest = s[2:].rstrip("\\")
        return f"{s[:2]}\\" if not rest and s[2:] else f"{s[:2]}{rest}"
    return s.rstrip("\\") or ("\\" if s else "")


def _win32_paths_exact_equal(actual: str, expected: Path) -> bool:
    """Compare Win32 paths with case-insensitive drive prefix and case-exact path components."""
    a, b = _normalize_win32_path(actual), _normalize_win32_path(str(expected))
    if not a or not b:
        return False
    if len(a) >= 2 and len(b) >= 2 and a[0].isalpha() and b[0].isalpha() and a[1] == b[1] == ":":
        return a[:2].upper() == b[:2].upper() and a[2:] == b[2:]
    return a == b


def _resolved_path_matches(path: Path, expected: Path) -> bool:
    resolved = path.resolve()
    return _win32_paths_exact_equal(str(resolved), expected) if sys.platform == "win32" else resolved == expected


@contextmanager
def _win32_open_verified_dir(path: Path, expected: Path, *, delete_access: bool = False, allow_short_leaf: bool = False) -> Iterator[int]:
    """Win32: open `path` without FILE_SHARE_DELETE and verify non-reparse dir + exact final path."""
    if sys.platform != "win32":
        raise OSError("_win32_open_verified_dir is only supported on win32")
    import ctypes
    from ctypes import wintypes

    class _FileInfo(ctypes.Structure):
        _fields_ = [
            ("dwFileAttributes", wintypes.DWORD), ("ftCreationTime", wintypes.FILETIME),
            ("ftLastAccessTime", wintypes.FILETIME), ("ftLastWriteTime", wintypes.FILETIME),
            ("dwVolumeSerialNumber", wintypes.DWORD), ("nFileSizeHigh", wintypes.DWORD),
            ("nFileSizeLow", wintypes.DWORD), ("nNumberOfLinks", wintypes.DWORD),
            ("nFileIndexHigh", wintypes.DWORD), ("nFileIndexLow", wintypes.DWORD),
        ]

    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    create_file, get_info, get_final, close_handle = (
        k32.CreateFileW, k32.GetFileInformationByHandle, k32.GetFinalPathNameByHandleW, k32.CloseHandle,
    )
    create_file.argtypes = [
        wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
        wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
    ]
    create_file.restype = wintypes.HANDLE
    get_info.argtypes, get_info.restype = [wintypes.HANDLE, ctypes.POINTER(_FileInfo)], wintypes.BOOL
    get_final.argtypes, get_final.restype = [wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD], wintypes.DWORD
    close_handle.argtypes, close_handle.restype = [wintypes.HANDLE], wintypes.BOOL

    # FILE_LIST_DIRECTORY (0x1) [+ DELETE (0x10000)], share READ|WRITE (0x3, NO FILE_SHARE_DELETE 0x4),
    # OPEN_EXISTING (3), FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT (0x02200000).
    desired_access = 0x00010181 if delete_access else 0x1  # +READ_ATTRS|WRITE_ATTRS|DELETE on delete_access
    raw_h = create_file(os.fspath(path), desired_access, 0x3, None, 3, 0x02200000, None)
    if raw_h in (None, 0, ctypes.c_void_p(-1).value):
        err = ctypes.get_last_error()
        raise ctypes.WinError(err) if err else OSError(f"Failed to open directory handle: {path}")
    handle = int(raw_h)
    try:
        info = _FileInfo()
        if not get_info(wintypes.HANDLE(handle), ctypes.byref(info)):
            err = ctypes.get_last_error()
            raise ctypes.WinError(err) if err else OSError(f"Failed to inspect directory handle: {path}")
        attrs = int(info.dwFileAttributes)
        if not (attrs & 0x10) or (attrs & 0x400):
            raise OSError(f"Refusing non-directory or reparse-point directory handle: {path}")
        final_path: str | None = None
        buf_len = 512
        while True:
            buf = ctypes.create_unicode_buffer(buf_len)
            res = int(get_final(wintypes.HANDLE(handle), buf, buf_len, 0))
            if res == 0 or res > 65536:
                break
            if res < buf_len:
                final_path = buf.value
                break
            buf_len = res + 1
        alias_ok = bool(
            final_path and allow_short_leaf and path.name.casefold() == expected.name.casefold()
            and _win32_is_verified_short_alias(expected.name, Path(_normalize_win32_path(final_path)), expected.parent)
        )
        if final_path is None or not (_win32_paths_exact_equal(final_path, expected) or alias_ok):
            raise OSError(f"Refusing directory handle with mismatched final path: {path}")
        yield handle
    finally:
        close_handle(wintypes.HANDLE(handle))


def _win32_mark_handle_for_delete(handle: int, path: Path) -> None:
    """Win32: mark an open verified directory/file handle for deletion via FileDispositionInfo (4)."""
    if sys.platform == "win32":
        delete_flag = ctypes.c_ubyte(1)
        if not _win32_k32().SetFileInformationByHandle(wintypes.HANDLE(handle), 4, ctypes.byref(delete_flag), 1):
            _win32_raise(f"Failed to mark directory handle for deletion: {path}")


if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes

    class _BY_HANDLE_FILE_INFORMATION(ctypes.Structure):
        _fields_ = [
            ("dwFileAttributes", wintypes.DWORD), ("ftCreationTime", wintypes.FILETIME),
            ("ftLastAccessTime", wintypes.FILETIME), ("ftLastWriteTime", wintypes.FILETIME),
            ("dwVolumeSerialNumber", wintypes.DWORD), ("nFileSizeHigh", wintypes.DWORD),
            ("nFileSizeLow", wintypes.DWORD), ("nNumberOfLinks", wintypes.DWORD),
            ("nFileIndexHigh", wintypes.DWORD), ("nFileIndexLow", wintypes.DWORD),
        ]

    class _FILE_BASIC_INFO(ctypes.Structure):
        _fields_ = [
            ("CreationTime", ctypes.c_longlong), ("LastAccessTime", ctypes.c_longlong),
            ("LastWriteTime", ctypes.c_longlong), ("ChangeTime", ctypes.c_longlong), ("FileAttributes", wintypes.DWORD),
        ]

    def _win32_raise(msg: str) -> NoReturn:
        err = ctypes.get_last_error()
        raise ctypes.WinError(err) if err else OSError(msg)

    def _win32_k32() -> Any:
        k32: Any = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.CreateFileW.argtypes, k32.CreateFileW.restype = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE], wintypes.HANDLE
        k32.GetFileInformationByHandle.argtypes, k32.GetFileInformationByHandle.restype = [wintypes.HANDLE, ctypes.POINTER(_BY_HANDLE_FILE_INFORMATION)], wintypes.BOOL
        k32.GetFinalPathNameByHandleW.argtypes, k32.GetFinalPathNameByHandleW.restype = [wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD], wintypes.DWORD
        k32.GetShortPathNameW.argtypes, k32.GetShortPathNameW.restype = [wintypes.LPCWSTR, wintypes.LPWSTR, wintypes.DWORD], wintypes.DWORD
        k32.SetFileInformationByHandle.argtypes, k32.SetFileInformationByHandle.restype = [wintypes.HANDLE, wintypes.INT, wintypes.LPVOID, wintypes.DWORD], wintypes.BOOL
        k32.CloseHandle.argtypes, k32.CloseHandle.restype = [wintypes.HANDLE], wintypes.BOOL
        return k32

    def _win32_open_handle(k32: Any, path: Path, access: int) -> int:
        raw_h = k32.CreateFileW(os.fspath(path), access, 0x3, None, 3, 0x02200000, None)
        if raw_h in (None, 0, ctypes.c_void_p(-1).value):
            _win32_raise(f"Failed to open handle: {path}")
        return int(raw_h)

    def _win32_get_handle_info(handle: int, path: Path) -> _BY_HANDLE_FILE_INFORMATION:
        info = _BY_HANDLE_FILE_INFORMATION()
        if not _win32_k32().GetFileInformationByHandle(wintypes.HANDLE(handle), ctypes.byref(info)):
            _win32_raise(f"Failed to inspect handle: {path}")
        return info

    def _win32_final_path_for_handle(handle: int) -> str | None:
        get_final, buf_len = _win32_k32().GetFinalPathNameByHandleW, 512
        while True:
            buf = ctypes.create_unicode_buffer(buf_len)
            res = int(get_final(wintypes.HANDLE(handle), buf, buf_len, 0))
            if res == 0 or res > 65536:
                return None
            if res < buf_len:
                return str(buf.value)
            buf_len = res + 1

    def _win32_clear_readonly_on_handle(handle: int, attrs: int, path: Path) -> None:
        basic = _FILE_BASIC_INFO(0, 0, 0, 0, (attrs & ~0x1) or 0x80)
        if not _win32_k32().SetFileInformationByHandle(wintypes.HANDLE(handle), 0, ctypes.byref(basic), ctypes.sizeof(basic)):
            _win32_raise(f"Failed to clear read-only attribute on handle: {path}")

    def _win32_delete_verified_file(path: Path, expected_path: Path, *, refuse_all_hardlinks: bool = True) -> None:
        k32 = _win32_k32()
        handle = _win32_open_handle(k32, path, 0x00010180)
        try:
            bhi, final_path = _win32_get_handle_info(handle, path), _win32_final_path_for_handle(handle)
            if final_path is None or not _win32_paths_exact_equal(final_path, expected_path):
                raise OSError(f"Refusing file delete with mismatched final path: {path}")
            attrs = int(bhi.dwFileAttributes)
            if attrs & 0x400:
                _win32_mark_handle_for_delete(handle, path)
                return
            if attrs & 0x10:
                raise OSError(f"Refusing file delete on directory: {path}")
            if refuse_all_hardlinks and int(bhi.nNumberOfLinks) > 1:
                raise OSError(f"Refusing to delete hard-linked legacy file: {path}")
            if attrs & 0x1:
                if int(bhi.nNumberOfLinks) > 1:
                    raise OSError(f"Refusing to clear read-only attribute on hard-linked legacy file: {path}")
                _win32_clear_readonly_on_handle(handle, attrs, path)
            _win32_mark_handle_for_delete(handle, path)
        finally:
            k32.CloseHandle(wintypes.HANDLE(handle))


def _win32_short_path_name(path: Path) -> str | None:
    if sys.platform == "win32":
        get_short, raw_path, buf_len = _win32_k32().GetShortPathNameW, os.fspath(path), 512
        while True:
            buf = ctypes.create_unicode_buffer(buf_len)
            res = int(get_short(raw_path, buf, buf_len))
            if res == 0 or res > 65536:
                return None
            if res < buf_len:
                return str(buf.value)
            buf_len = res + 1
    return None


def _win32_is_verified_short_alias(part: str, norm_path: Path, cur_canonical: Path) -> bool:
    if "~" not in part or norm_path == cur_canonical or norm_path.name.casefold() == part.casefold():
        return False
    if not _win32_paths_exact_equal(str(norm_path.parent), cur_canonical):
        return False
    short_raw = _win32_short_path_name(norm_path)
    short_name = Path(_normalize_win32_path(short_raw)).name if short_raw else ""
    return "~" in short_name and short_name.casefold() == part.casefold()


def _win32_mkdir_chain(root: Path, components: list[Path], root_real: Path) -> None:
    """Win32: create each directory in `components` while holding its verified parent handle."""
    for comp in components:
        _assert_no_reparse_on_write_path(root, comp)
        with _win32_open_verified_dir(comp.parent, root_real / comp.parent.relative_to(root)):
            comp.mkdir(exist_ok=True)


def _write_plugin_text(
    dest_dir: Path, target: Path, text: str, *, dest_real: Path | None = None, dest_fd: int | None = None
) -> None:
    """Write UTF-8 `text` to `target` (at or under `dest_dir`), fd-bound to the verified path (TOCTOU-safe).
    `dest_real` is the canonical `dest_dir` pinned once by the caller (defaults to a fresh resolve)."""
    _assert_no_reparse_on_write_path(dest_dir, target)
    if dest_real is None:
        dest_real = dest_dir.resolve()
    parents = _write_path_components(dest_dir, target.parent)[1:]
    data = text.encode("utf-8")
    if _FD_BOUND_WRITE:
        # POSIX: parents are created via `dir_fd`-relative `os.mkdir` inside the bound walk.
        _write_plugin_text_dirfd(dest_dir, target, parents, data, dest_fd=dest_fd)
    elif sys.platform == "win32":
        _win32_mkdir_chain(dest_dir, parents, dest_real)
        _write_plugin_text_win32(dest_dir, target, data, dest_real=dest_real)
    else:
        # No fd-binding primitive on this platform: fail closed rather than an unbound path write.
        raise OSError("Refusing plugin write on platform lacking fd-bound no-follow write primitives.")


def _write_plugin_text_dirfd(
    dest_dir: Path, target: Path, parents: list[Path], data: bytes, *, dest_fd: int | None = None
) -> None:
    """POSIX: walk verified components with `dir_fd` + `O_NOFOLLOW`, writing via an O_EXCL temp
    file and `os.replace` on `parent_fd` (never truncating an existing or hard-linked inode)."""
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    cloexec = getattr(os, "O_CLOEXEC", 0)
    dir_flags = _posix_dir_flags()
    parent_fd = os.open(str(dest_dir), dir_flags) if dest_fd is None else dest_fd
    owns_parent = dest_fd is None
    try:
        for comp in parents:
            with suppress(FileExistsError):
                os.mkdir(comp.name, dir_fd=parent_fd)
            nxt = os.open(comp.name, dir_flags, dir_fd=parent_fd)
            if owns_parent:
                os.close(parent_fd)
            parent_fd = nxt
            owns_parent = True
        existing_mode: int | None = None
        try:
            existing_st = os.lstat(target.name, dir_fd=parent_fd)
        except FileNotFoundError:
            pass
        else:
            if stat.S_ISLNK(existing_st.st_mode):
                raise OSError(f"Refusing to write plugin asset through symlink/reparse path: {target}")
            existing_mode = stat.S_IMODE(existing_st.st_mode)
        tmp_name = f".oh-bros-tmp-{secrets.token_hex(6)}"
        out_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | nofollow | cloexec
        out_fd = os.open(tmp_name, out_flags, 0o644, dir_fd=parent_fd)
        created_tmp = True
        try:
            try:
                fchmod = getattr(os, "fchmod", None)
                if existing_mode is not None and fchmod is not None:
                    fchmod(out_fd, existing_mode)
                f = os.fdopen(out_fd, "wb")
            except Exception:
                os.close(out_fd)  # fchmod/fdopen failed -> close exactly once (no double-close)
                raise
            with f:
                f.write(data)
            os.replace(tmp_name, target.name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
            created_tmp = False
        finally:
            if created_tmp:
                with suppress(OSError):
                    os.unlink(tmp_name, dir_fd=parent_fd)
    finally:
        if owns_parent:
            os.close(parent_fd)


def _write_plugin_text_win32(dest_dir: Path, target: Path, data: bytes, *, dest_real: Path) -> None:
    """Windows: hold a verified no-FILE_SHARE_DELETE handle on `target.parent`, write to an
    O_EXCL temp file after final-path + lstat verification, then atomically `os.replace`."""
    expected_parent = dest_real / target.parent.relative_to(dest_dir)
    with _win32_open_verified_dir(target.parent, expected_parent):
        _assert_no_reparse_on_write_path(dest_dir, target)
        tmp_path = target.parent / f".oh-bros-tmp-{secrets.token_hex(6)}"
        expected_tmp = expected_parent / tmp_path.name
        fd = os.open(str(tmp_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0), 0o644)
        created_tmp = True
        try:
            final_path = _win32_final_path_for_fd(fd)
            canonical_match = final_path is not None and _win32_paths_exact_equal(final_path, expected_tmp)
            try:
                reparse_free = not is_reparse_or_symlink(tmp_path)
            except OSError:
                reparse_free = False
            try:
                same_file = os.path.samestat(os.fstat(fd), os.lstat(tmp_path))
            except OSError:
                same_file = False
            if not canonical_match or not reparse_free or not same_file:
                raise OSError(f"Refusing to write plugin asset through unverified path: {target}")
            with os.fdopen(fd, "wb") as f:
                fd = -1  # ownership moved to the file object; finally must not close it twice
                f.write(data)
            _assert_no_reparse_on_write_path(dest_dir, target)
            os.replace(tmp_path, target)
            created_tmp = False
        finally:
            if fd >= 0:
                os.close(fd)
            if created_tmp:
                with suppress(OSError):
                    if not is_reparse_or_symlink(tmp_path):
                        os.unlink(tmp_path)


def _remove_dirfd_children(dir_fd: int, dir_flags: int) -> None:
    """POSIX: recursively remove entries inside `dir_fd` strictly via `dir_fd` (never following symlinks)."""
    if sys.platform == "win32":
        raise OSError("_remove_dirfd_children is only supported on POSIX")
    for name in os.listdir(dir_fd):
        st = os.lstat(name, dir_fd=dir_fd)
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            os.unlink(name, dir_fd=dir_fd)
        else:
            child_fd = os.open(name, dir_flags, dir_fd=dir_fd)
            try:
                _remove_dirfd_children(child_fd, dir_flags)
                if not os.path.samestat(os.lstat(name, dir_fd=dir_fd), os.fstat(child_fd)):
                    raise OSError(f"Refusing rmdir after directory entry changed: {name}")
                os.rmdir(name, dir_fd=dir_fd)
            finally:
                os.close(child_fd)


def _remove_win32_verified_dir_tree(cur: Path, expected_cur: Path, *, refuse_all_hardlinks: bool = True, allow_short_leaf: bool = False) -> None:
    """Win32: remove `cur` recursively while holding verified no-FILE_SHARE_DELETE dir handles,
    deleting each verified file/reparse/dir atomically on its single open handle."""
    if sys.platform == "win32":
        cm = _win32_open_verified_dir(cur, expected_cur, delete_access=True, allow_short_leaf=True) if allow_short_leaf else _win32_open_verified_dir(cur, expected_cur, delete_access=True)
        with cm as handle:
            if allow_short_leaf:
                final_raw = _win32_final_path_for_handle(handle)
                if final_raw is None:
                    raise OSError(f"Refusing directory handle without final path: {cur}")
                cur = expected_cur = Path(_normalize_win32_path(final_raw))
            with os.scandir(cur) as it:
                entries = list(it)
            for entry in entries:
                ep, ep_expected = cur / entry.name, expected_cur / entry.name
                entry_attrs = getattr(entry.stat(follow_symlinks=False), "st_file_attributes", 0)
                if (entry_attrs & 0x400) or not (entry_attrs & 0x10):
                    _win32_delete_verified_file(ep, ep_expected, refuse_all_hardlinks=refuse_all_hardlinks)
                else:
                    _remove_win32_verified_dir_tree(ep, ep_expected, refuse_all_hardlinks=refuse_all_hardlinks)
            cur_attrs = int(_win32_get_handle_info(handle, cur).dwFileAttributes)
            if cur_attrs & 0x1:
                _win32_clear_readonly_on_handle(handle, cur_attrs, cur)
            _win32_mark_handle_for_delete(handle, cur)


def _remove_legacy_skill_dir(dest_dir: Path, legacy: str, *, dest_real: Path, dest_fd: int | None = None) -> None:
    """Handle-bound removal of an obsolete legacy skill dir under `dest_dir / 'skills' / legacy`."""
    if not legacy or Path(legacy).name != legacy or legacy in (".", ".."):
        raise OSError(f"Refusing invalid legacy skill directory name: {legacy!r}")
    if _FD_BOUND_WRITE:
        dir_flags = _posix_dir_flags()
        owns_dest_fd = dest_fd is None
        root_fd = os.open(str(dest_dir), dir_flags) if dest_fd is None else dest_fd
        try:
            if not os.path.samestat(os.fstat(root_fd), os.lstat(dest_real)):
                raise OSError(f"Refusing legacy skill removal through unverified plugin dir: {dest_dir}")
            skills_fd = os.open("skills", dir_flags, dir_fd=root_fd)
            try:
                st = os.lstat(legacy, dir_fd=skills_fd)
                if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
                    raise OSError(f"Refusing symlink or non-directory legacy skill path: {dest_dir / 'skills' / legacy}")
                legacy_fd = os.open(legacy, dir_flags, dir_fd=skills_fd)
                try:
                    _remove_dirfd_children(legacy_fd, dir_flags)
                    if not os.path.samestat(os.lstat(legacy, dir_fd=skills_fd), os.fstat(legacy_fd)):
                        raise OSError(
                            f"Refusing rmdir after legacy skill directory changed: {dest_dir / 'skills' / legacy}"
                        )
                    os.rmdir(legacy, dir_fd=skills_fd)
                finally:
                    os.close(legacy_fd)
            finally:
                os.close(skills_fd)
        finally:
            if owns_dest_fd:
                os.close(root_fd)
    elif sys.platform == "win32":
        skills_dir, expected_skills = dest_dir / "skills", dest_real / "skills"
        with _win32_open_verified_dir(dest_dir, dest_real), _win32_open_verified_dir(skills_dir, expected_skills):
            _remove_win32_verified_dir_tree(skills_dir / legacy, expected_skills / legacy)
    else:
        raise OSError("Refusing legacy skill removal on platform lacking handle-bound primitives.")


def _resolve_global_anchor_root(plugin_dir: Path, config_dir: Path) -> Path:
    """Choose an ancestor root for validating global plugin installation paths (never None)."""
    if plugin_dir.is_relative_to(config_dir):
        return config_dir
    home = Path.home()
    try:
        common = Path(os.path.commonpath([config_dir, plugin_dir]))
    except ValueError:
        common = None
    if common is not None and common != Path(common.anchor) and common != home:
        return common
    if plugin_dir.is_relative_to(home):
        return home
    if not plugin_dir.parents:
        return plugin_dir
    return plugin_dir.parents[min(2, len(plugin_dir.parents) - 1)]


@contextmanager
def _open_prepared_plugin_root(
    dest_dir: Path, *, anchor_root: Path | None = None, create_missing: bool = True
) -> Iterator[tuple[Path, int | None]]:
    """Walk root-to-target via unbroken handle/fd chain, creating missing dirs under verified parents."""
    abs_dest = _reject_dotdot(dest_dir)
    if anchor_root is not None:
        _write_path_components(_reject_dotdot(anchor_root), abs_dest)
    root_anchor = Path(abs_dest.anchor)
    rel_parts = abs_dest.relative_to(root_anchor).parts

    def _refuse(path: Path, exc: BaseException | None = None) -> NoReturn:
        raise OSError(f"Refusing to write plugin asset through symlink/reparse path: {path}") from exc

    def _check_hook(lex_path: Path) -> None:
        try:
            flagged = is_reparse_or_symlink(lex_path)
        except OSError as exc:
            _refuse(lex_path, exc)
        if flagged:
            _refuse(lex_path)

    if _FD_BOUND_WRITE:
        dir_flags = _posix_dir_flags()
        fd, cur_lex, cur_canonical = os.open(str(root_anchor), dir_flags), root_anchor, root_anchor
        try:
            for part in rel_parts:
                cur_lex = cur_lex / part
                is_os_alias = _is_macos_os_root_symlink(cur_lex)
                for seg in (("private", part) if is_os_alias else (part,)):
                    try:
                        try:
                            nxt = os.open(seg, dir_flags, dir_fd=fd)
                        except FileNotFoundError:
                            if is_os_alias or not create_missing:
                                _refuse(cur_lex)
                            _check_hook(cur_lex)
                            with suppress(FileExistsError):
                                os.mkdir(seg, dir_fd=fd)
                            nxt = os.open(seg, dir_flags, dir_fd=fd)
                    except OSError as exc:
                        _refuse(cur_lex, exc)
                    os.close(fd)
                    fd, cur_canonical = nxt, cur_canonical / seg
                if not is_os_alias:
                    _check_hook(cur_lex)
            yield cur_canonical, fd
        finally:
            os.close(fd)
        return

    if sys.platform == "win32":
        k32 = _win32_k32()
        with ExitStack() as stack:
            def _open_locked(path: Path) -> str:
                h = _win32_open_handle(k32, path, 0x1)
                stack.callback(k32.CloseHandle, wintypes.HANDLE(h))
                attrs, final_raw = int(_win32_get_handle_info(h, path).dwFileAttributes), _win32_final_path_for_handle(h)
                if (attrs & 0x400) or not (attrs & 0x10) or final_raw is None:
                    _refuse(path)
                return final_raw

            cur_canonical, cur_lex = Path(_normalize_win32_path(_open_locked(root_anchor))), root_anchor
            for part in rel_parts:
                cur_lex, cur_path = cur_lex / part, cur_canonical / part
                try:
                    os.lstat(cur_path)
                except FileNotFoundError:
                    if not create_missing:
                        raise
                    _check_hook(cur_lex)
                    with suppress(FileExistsError):
                        os.mkdir(cur_path)
                except OSError as exc:
                    raise OSError(f"Refusing to write plugin asset through unverified path: {cur_path}") from exc
                final_raw = _open_locked(cur_path)
                norm_path = Path(_normalize_win32_path(final_raw))
                if not (_win32_paths_exact_equal(final_raw, cur_path) or _win32_is_verified_short_alias(part, norm_path, cur_canonical)):
                    _refuse(cur_path)
                _check_hook(cur_lex)
                cur_canonical = norm_path
            yield cur_canonical, None
        return

    raise OSError("Refusing plugin directory setup on platform lacking handle-bound primitives.")


def _resolve_installed_executables() -> tuple[str, list[str], str, str]:
    """Resolve absolute paths for `(mcp_command, mcp_args, cli_path, python_path)` cleanly across OSes.

    Avoids `uv run` (slow cold start / stdout pollution) and PATH drift.
    Never `.resolve()` `sys.executable`: on POSIX virtualenvs (`bin/python3` is a symlink to
    the base interpreter), dereferencing it leaves the venv and breaks `pyvenv.cfg` imports.
    """
    py_exe = os.path.abspath(sys.executable)
    scripts_dir = Path(py_exe).parent
    mcp_names = ("oh-bros-mcp.exe", "oh-bros-mcp")
    cli_names = ("oh-bros.exe", "oh-bros")

    mcp_exe = next((scripts_dir / n for n in mcp_names if (scripts_dir / n).exists()), None)
    cli_exe = next((scripts_dir / n for n in cli_names if (scripts_dir / n).exists()), None)

    if mcp_exe is None:
        found = shutil.which("oh-bros-mcp")
        mcp_exe = Path(os.path.abspath(found)) if found else None
    if cli_exe is None:
        found = shutil.which("oh-bros")
        cli_exe = Path(os.path.abspath(found)) if found else None

    if mcp_exe:
        mcp_cmd, mcp_args = str(mcp_exe), []
    else:
        mcp_cmd, mcp_args = py_exe, ["-m", "oh_bros.mcp_server"]

    cli_path = str(cli_exe) if cli_exe else py_exe
    return mcp_cmd, mcp_args, cli_path, py_exe


def _shim_python(py_exe: str) -> str:
    """Keep the launcher independent of project activation and uv tool upgrades."""
    def stable(path: str) -> bool:
        normalized = path.replace("\\", "/").casefold()
        parts = normalized.split("/")
        return (
            not {"windowsapps", ".venv", "venv", ".conda"}.intersection(parts)
            and "/conda/envs/" not in normalized
        )

    base = getattr(sys, "_base_executable", None)
    if base and stable(base) and Path(base).is_file():
        return str(base)
    for name in ("python3", "python"):
        found = shutil.which(name)
        if found and stable(found):
            return found
    # The installed runtime is still usable on machines without a separate Python.
    return py_exe


def _copy_plugin_assets(
    dest_dir: Path,
    *,
    mcp_cmd: str,
    mcp_args: list[str],
    cli_path: str,
    py_exe: str,
    paths: OhBrosPaths | None = None,
    anchor_root: Path | None = None,
) -> Path:
    """Render bundled plugin assets into `dest_dir` with machine-resolved absolute executables."""
    # Fail closed BEFORE creating anything via an unbroken root-to-target handle/fd walk, then
    # hold the verified canonical root fd/handle open across ALL writes and legacy cleanup below.
    with _open_prepared_plugin_root(dest_dir, anchor_root=anchor_root) as (dest_real, root_fd):
        _copy_plugin_assets_locked(
            dest_real, dest_real=dest_real, root_fd=root_fd,
            mcp_cmd=mcp_cmd, mcp_args=mcp_args, cli_path=cli_path, py_exe=py_exe, paths=paths,
        )
        return dest_real


def _copy_plugin_assets_locked(
    dest_dir: Path, *, dest_real: Path, root_fd: int | None, mcp_cmd: str,
    mcp_args: list[str], cli_path: str, py_exe: str, paths: OhBrosPaths | None = None,
) -> None:
    _ = (cli_path, paths)
    plugin_root = resources.files("oh_bros.assets").joinpath("plugin")

    static_rels = (
        "plugin.json",
        "hook_shim.py",
        "rules/AGENTS.md",
        *(f"skills/{name}/SKILL.md" for name in PLUGIN_SKILL_NAMES),
    )
    for rel in (*static_rels, "mcp_config.json", "hooks.json"):
        target = dest_dir / rel
        _assert_no_reparse_on_write_path(dest_dir, target)
        try:
            st = os.lstat(target)
        except FileNotFoundError:
            continue
        except OSError as exc:
            raise OSError(f"Refusing to write plugin asset through unverified path: {target}") from exc
        if stat.S_ISDIR(st.st_mode):
            raise OSError(f"Refusing to overwrite directory with plugin asset file: {target}")

    # Copy static markdown/json/python assets
    for rel in static_rels:
        src = plugin_root.joinpath(rel)
        # `_write_plugin_text` validates the FULL write path and binds the write to it.
        _write_plugin_text(
            dest_dir, dest_dir / rel, src.read_text(encoding="utf-8"), dest_real=dest_real, dest_fd=root_fd
        )

    # Remove obsolete legacy skill dirs during in-place setup/upgrade. Fail closed:
    # only verified real (non-symlink) directories are removed via handle-bound traversal,
    # and a verified legacy dir that cannot be removed fails loudly.
    skills_root = dest_dir / "skills"
    try:
        # Check the reparse/symlink flag FIRST (pure lstat): a slow/remote symlink
        # target must never be dereferenced by `.is_dir()` before being rejected.
        # The resolved path must ALSO match the pinned canonical `dest_real / "skills"`.
        skills_root_safe = (
            not is_reparse_or_symlink(skills_root)
            and skills_root.is_dir()
            and _resolved_path_matches(skills_root, dest_real / "skills")
        )
    except OSError:
        skills_root_safe = False
    if skills_root_safe:
        for legacy in _LEGACY_SKILL_DIRS:
            legacy_dir = skills_root / legacy
            try:
                confirmed_real_dir = (
                    not is_reparse_or_symlink(legacy_dir)
                    and legacy_dir.is_dir()
                    and _resolved_path_matches(legacy_dir, dest_real / "skills" / legacy)
                )
            except OSError:
                continue  # Cannot safely classify -> fail closed and leave it untouched.
            if not confirmed_real_dir:
                continue
            _remove_legacy_skill_dir(dest_dir, legacy, dest_real=dest_real, dest_fd=root_fd)
            try:
                os.lstat(legacy_dir)
            except FileNotFoundError:
                pass
            except OSError as exc:
                raise OSError(
                    f"Failed to verify removal of obsolete legacy skill directory: {legacy_dir}"
                ) from exc
            else:
                raise OSError(f"Failed to remove obsolete legacy skill directory: {legacy_dir}")

    # Render mcp_config.json (propagate OH_BROS_DATA_DIR ONLY when explicitly set in os.environ)
    server_cfg: dict[str, Any] = {
        "command": mcp_cmd,
        "args": mcp_args,
    }
    explicit_data_dir = os.environ.get("OH_BROS_DATA_DIR")
    if explicit_data_dir is not None and explicit_data_dir.strip():
        server_cfg["env"] = {"OH_BROS_DATA_DIR": explicit_data_dir}
    mcp_cfg = {
        "mcpServers": {
            APP_NAME: server_cfg,
        }
    }
    mcp_cfg_path = dest_dir / "mcp_config.json"
    _write_plugin_text(
        dest_dir, mcp_cfg_path, json.dumps(mcp_cfg, indent=2, ensure_ascii=False) + "\n",
        dest_real=dest_real, dest_fd=root_fd,
    )

    from oh_bros.hooks_cmd import READ_TOOL_NAMES, WRITE_TOOL_NAMES, _SHELL_EXEC_TOOL_NAMES

    shim_args = [_shim_python(py_exe), str(dest_real / "hook_shim.py"), py_exe]
    if sys.platform == "win32":
        shim_cmd = " ".join(f'"{arg}"' for arg in shim_args)
    else:
        shim_cmd = shlex.join(shim_args)
    hooks_cfg = {
        "oh-bros-lifecycle": {
            "SessionStart": [
                {
                    "type": "command",
                    "command": f"{shim_cmd} session-start",
                    "timeout": 10,
                }
            ],
            "PreToolUse": [
                {
                    "matcher": "|".join(dict.fromkeys((
                        *WRITE_TOOL_NAMES, *_SHELL_EXEC_TOOL_NAMES, "invoke_subagent",
                        "oh_bros_prepare", "oh_bros_prepare_dag", "oh_bros_decide", "oh_bros_queue",
                    ))),
                    "hooks": [
                        {
                            "type": "command",
                            "command": f"{shim_cmd} pre-tool",
                            "timeout": 5,
                        }
                    ],
                }
            ],
            "PostToolUse": [
                {
                    "matcher": "|".join((
                        *WRITE_TOOL_NAMES, *READ_TOOL_NAMES,
                        "oh_bros_prepare", "oh_bros_prepare_dag", "oh_bros_native_ack",
                    )),
                    "hooks": [
                        {
                            "type": "command",
                            "command": f"{shim_cmd} post-tool",
                            "timeout": 5,
                        }
                    ],
                }
            ],
            "PreInvocation": [
                {
                    "type": "command",
                    "command": f"{shim_cmd} pre-invocation",
                    "timeout": 5,
                }
            ],
            "Stop": [
                {
                    "type": "command",
                    "command": f"{shim_cmd} stop",
                    "timeout": 5,
                }
            ],
        }
    }
    hooks_path = dest_dir / "hooks.json"
    _write_plugin_text(
        dest_dir, hooks_path, json.dumps(hooks_cfg, indent=2, ensure_ascii=False) + "\n",
        dest_real=dest_real, dest_fd=root_fd,
    )


def run_setup(
    *,
    host: str = "antigravity",
    scope: str = "global",
    project_dir: Path | None = None,
    probe: bool = False,
    paths: OhBrosPaths | None = None,
) -> dict[str, Any]:
    checked_project_dir = _reject_dotdot(project_dir) if project_dir is not None else None
    paths = paths or resolve_paths()
    mcp_cmd, mcp_args, cli_path, py_exe = _resolve_installed_executables()

    result: dict[str, Any] = {
        "host": host,
        "scope": scope,
        "mcp_command": mcp_cmd,
        "mcp_args": mcp_args,
        "data_dir": str(paths.data_dir),
        "config_dir": str(paths.config_dir),
    }

    if host == "antigravity":
        if scope == "project":
            raw_base = checked_project_dir if checked_project_dir is not None else Path.cwd()
            plugin_dir = raw_base / ".agents" / "plugins" / APP_NAME
            anchor_root: Path | None = raw_base
        else:
            plugin_dir = _reject_dotdot(paths.global_plugin_dir)
            anchor_root = _resolve_global_anchor_root(plugin_dir, paths.config_dir)
        installed_dir = _copy_plugin_assets(
            plugin_dir,
            mcp_cmd=mcp_cmd,
            mcp_args=mcp_args,
            cli_path=cli_path,
            py_exe=py_exe,
            paths=paths,
            anchor_root=anchor_root,
        )
        result["plugin_dir"] = str(installed_dir)
    elif host == "generic-mcp":
        snippet = {
            "mcpServers": {
                APP_NAME: {
                    "command": mcp_cmd,
                    "args": mcp_args,
                }
            }
        }
        result["generic_mcp_config"] = snippet
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    try:
        row = ledger.register_feature_capability("async_integration")
    except ConflictError as exc:
        result["feature_capabilities"] = {
            "async_integration": {"registered": False, "compatible": False, "error": str(exc)}
        }
        result.setdefault("warnings", []).append(
            f"Cannot register async_integration. The existing capability is incompatible ({exc})."
        )
    else:
        result["feature_capabilities"] = {
            "async_integration": {"registered": True, "compatible": True, "version": int(row["version"])}
        }

    # Run doctor automatically as part of setup
    doctor_res = run_doctor(probe=probe, paths=paths)
    if host == "antigravity" and scope == "project":
        doctor_res["install_health"] = _install_health(installed_dir)
    result["doctor"] = doctor_res
    return result


def _agent_is_usable(record: AgentRecord) -> bool:
    return (
        bool(record.selected_binary) and record.health != HealthLevel.ABSENT
        and record.auth_state not in (AuthState.FAILED, AuthState.REQUIRED)
        and not (record.breaker and record.breaker.state == BreakerState.OPEN)
    )


def _hook_command_paths(group: dict[str, Any]) -> Iterator[str]:
    """Yield launcher, shim and runtime paths from direct and matcher-wrapped hooks."""
    if not isinstance(group, dict) or not group:
        raise ValueError("missing lifecycle events")
    for event, entries in group.items():
        if not isinstance(entries, list) or not entries:
            raise ValueError(f"missing entries for {event}")
        for entry in entries:
            if not isinstance(entry, dict):
                raise ValueError(f"invalid entry for {event}")
            commands = entry.get("hooks", [entry])
            if not isinstance(commands, list) or not commands:
                raise ValueError(f"missing commands for {event}")
            for hook in commands:
                command = hook["command"]
                if not isinstance(command, str) or not command.strip():
                    raise ValueError(f"invalid command for {event}")
                argv = shlex.split(command, posix=os.name != "nt")
                if os.name == "nt":
                    argv = [arg.removeprefix('"').removesuffix('"') for arg in argv]
                yield argv[0]
                if len(argv) > 1 and Path(argv[1]).name == "hook_shim.py":
                    if len(argv) < 3:
                        raise ValueError(f"missing runtime for {event}")
                    yield argv[1]
                    yield argv[2]


def _install_health(plugin_dir: Path) -> dict[str, Any]:
    """Inspect generated configuration without executing any configured commands."""
    warnings: list[str] = []
    version = None

    def check_file(source: str, command: str) -> None:
        if not isinstance(command, str) or not command or not Path(command).is_file():
            warning = f"{source}: missing file {command!r}"
            if warning not in warnings:
                warnings.append(warning)

    for name in ("plugin.json", "mcp_config.json", "hooks.json"):
        try:
            config = json.loads((plugin_dir / name).read_text(encoding="utf-8"))
            if not isinstance(config, dict):
                raise ValueError("expected a JSON object")
            if name == "plugin.json":
                version = config.get("version")
                if version != __version__:
                    warnings.append(f"{name}: version {version!r} differs from oh_bros {__version__}")
            elif name == "mcp_config.json":
                check_file(name, config["mcpServers"][APP_NAME]["command"])
            else:
                for path in _hook_command_paths(config["oh-bros-lifecycle"]):
                    check_file(name, path)
        except (OSError, ValueError, KeyError, TypeError, RecursionError) as exc:
            warnings.append(f"{name}: {exc}")
    return {
        "ok": not warnings, "plugin_dir": str(plugin_dir), "plugin_version": version,
        "package_version": __version__, "warnings": warnings,
    }


def run_doctor(
    *,
    probe: bool = False,
    reset_breaker: str | None = None,
    paths: OhBrosPaths | None = None,
) -> dict[str, Any]:
    paths = paths or resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    engine = DiscoveryEngine(ledger, paths=paths)
    records = engine.discover(mode="probe" if probe else "full", reset_breaker=reset_breaker)
    policy, prefs, policy_err = load_routing_policy_safe(paths)
    disabled_agents = prefs.get("disabled_agents")
    disabled = {str(agent_id) for agent_id in disabled_agents} if isinstance(disabled_agents, list) else set()
    rollout, rollout_diag = load_perf_rollout_config_with_diagnostics(paths)
    feature_warnings = []
    async_capability = {
        "registered": ledger.get_feature_capability("async_integration") is not None,
        "compatible": ledger.is_feature_capability_compatible("async_integration"),
    }
    if rollout_diag:
        feature_warnings.append(f"{rollout_diag}. async_integration fails closed.")
    elif rollout.async_integration and not async_capability["compatible"]:
        feature_warnings.append(
            "perf_rollout.async_integration is enabled, but the ledger capability is missing or "
            "incompatible; run 'oh-bros setup'."
        )
    warnings = []
    tiers = tuple(ModelTier)  # Highest first, as displayed by doctor.
    allowed_tiers = tiers[:tiers.index(policy.min_tier) + 1]

    git_bin = shutil.which("git")
    uv_bin = shutil.which("uv")

    items = []
    for r in records:
        if not policy_err and r.agent_id not in disabled and r.executor == ExecutorKind.CLI and _agent_is_usable(r):
            matches = [option for option in r.model_options if option.tier in allowed_tiers]
            if not matches and any(option.tier_src == "inferred" for option in r.model_options):
                warnings.append(f"{r.agent_id}: no models meet min_tier '{policy.min_tier}'. "
                                "Map inferred slugs under model_tiers: in preferences.yaml.")
            if matches and all(option.credential == CredentialStatus.UNKNOWN for option in matches):
                warnings.append(f"{r.agent_id}: all models meeting min_tier '{policy.min_tier}' have "
                                "credential=unknown. Run oh-bros doctor --probe.")
        items.append(
            {
                "agent_id": r.agent_id,
                "family": r.family,
                "executor": r.executor.value,
                "health": r.health.value,
                "auth": r.auth_state.value,
                "version": r.version,
                "binary": r.selected_binary,
                "default_model": r.default_model,
                "models_by_tier": r.models_by_tier,
                "efforts": r.efforts,
                "probes": {
                    k: {
                        "passed": v.passed, "reason": v.reason, "duration_s": v.duration_s,
                        "llm_passed": v.llm_passed, "shell_passed": v.shell_passed,
                        "sandbox_mode": v.sandbox_mode, "remediation": v.remediation,
                        "recovered_shell_failures": v.recovered_shell_failures,
                    }
                    for k, v in r.mode_probes.items()
                },
                "breaker": r.breaker.model_dump() if r.breaker and r.breaker.state.value != "closed" else None,
                "notes": r.notes,
            }
        )

    if not policy_err and not policy.is_default():
        router = Router(ledger, paths=paths)
        host_family = resolve_host_native_family(paths)[0]
        for role in TaskRole:
            access = AccessMode.WRITE if role == TaskRole.IMPLEMENT else AccessMode.READ_ONLY
            brief = TaskBrief(
                goal="doctor check", role=role, risk=RiskLevel.MEDIUM, access=access,
                exclude_families=[host_family] if role == TaskRole.VERIFY_REVIEW else [],
            )
            decision = router.route(brief, records)
            if decision.selected_agent is None:
                warnings.append(f"{role.value}: {decision.degraded_reason}")
    return {
        "install_health": _install_health(paths.global_plugin_dir),
        "feature_capabilities": {"async_integration": async_capability},
        "feature_warnings": feature_warnings,
        "rollout_diagnostic": rollout_diag,
        "routing_policy": policy.model_dump(mode="json"),
        "routing_policy_compact": policy.compact_dict(),
        "routing_policy_error": policy_err,
        "policy_warnings": warnings,
        "git": git_bin or "NOT FOUND",
        "uv": uv_bin or "NOT FOUND",
        "data_dir": str(paths.data_dir),
        "config_dir": str(paths.config_dir),
        "agents": items,
    }


def _norm_clean_path(path: Path | str, *, resolve: bool = True) -> str:
    raw = os.path.expanduser(str(path))
    expanded = os.path.realpath(os.path.abspath(raw)) if resolve else os.path.abspath(raw)
    return os.path.normcase(expanded)


def _path_forms(path: Path | str) -> tuple[str, str]:
    return _norm_clean_path(path, resolve=False), _norm_clean_path(path, resolve=True)


def _path_equals_or_contains(parent: str, child: str) -> bool:
    try:
        return os.path.commonpath([parent, child]) == parent
    except ValueError:
        return False


def _add_path_forms(target: set[str], raw: Path | str) -> None:
    """Add BOTH lexical and resolved forms (ONLY for expanding protection sets, never deletion sets)."""
    lex, real = _path_forms(raw)
    target.add(lex)
    target.add(real)


_OS_SYSTEM_SYMLINKS = frozenset({"/var", "/tmp", "/etc"}) if sys.platform == "darwin" else frozenset()


def _has_reparse_or_symlink_component(path: Path) -> bool:
    """Return True if `path` itself OR any existing ancestor component is a symlink or NTFS junction/reparse point."""
    cur = Path(os.path.abspath(os.path.expanduser(str(path))))
    while True:
        parent = cur.parent
        if parent == cur:
            break
        if str(cur) not in _OS_SYSTEM_SYMLINKS:
            try:
                if is_reparse_or_symlink(cur):
                    return True
            except OSError:
                return True
        cur = parent
    return False


def _add_managed_lexical_path(target: set[str], raw: Path | str) -> None:
    """Record a ledger-referenced managed path strictly lexically and NEVER across symlinks/junctions."""
    expanded = os.path.expanduser(str(raw))
    if ".." in Path(expanded).parts:
        return
    candidate = Path(os.path.abspath(expanded))
    if _has_reparse_or_symlink_component(candidate):
        return
    target.add(_norm_clean_path(candidate, resolve=False))


def _collect_db_clean_state(db_path: Path) -> tuple[set[Path], set[str], set[str], set[str]]:
    """Read protected worktrees, managed paths, project roots, and active lease task IDs (read-only)."""
    project_roots: set[Path] = set()
    known_managed: set[str] = set()
    protected: set[str] = set()
    active_lease_task_ids: set[str] = set()
    if not db_path.exists():
        return project_roots, known_managed, protected, active_lease_task_ids

    uri = f"{db_path.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1.0)) as conn:
        conn.row_factory = sqlite3.Row
        tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        now = datetime.now(timezone.utc)

        if "queue_items" in tables:
            for (isolation,) in conn.execute(
                "SELECT isolation_path FROM queue_items WHERE isolation_path IS NOT NULL "
                "AND (state='running' OR (state='handed_off' AND scope_released=0))"
            ):
                _add_path_forms(protected, isolation)

        if "leases" in tables:
            lease_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(leases)")}
            if {"task_id", "pid", "expires_at"} <= lease_cols:
                for row in conn.execute("SELECT task_id, pid, expires_at FROM leases"):
                    tid = str(row["task_id"] or "").strip()
                    if not tid:
                        continue
                    expires_dt = _parse_utc_iso(row["expires_at"])
                    try:
                        pid = int(row["pid"])
                    except (TypeError, ValueError):
                        pid = 0
                    if expires_dt is None or expires_dt > now or (pid > 0 and pid_is_alive(pid)):
                        active_lease_task_ids.add(tid)

        if "runs" in tables:
            run_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(runs)")}
            if "project_root" in run_cols:
                for row in conn.execute("SELECT DISTINCT project_root FROM runs WHERE COALESCE(project_root, '') != ''"):
                    raw_root = str(row["project_root"] or "").strip()
                    if raw_root:
                        project_roots.add(Path(raw_root).expanduser())
            if "integration_worktree" in run_cols:
                has_applied = "applied_state" in run_cols
                sel = (
                    "SELECT integration_worktree, applied_state FROM runs WHERE COALESCE(integration_worktree, '') != ''"
                    if has_applied
                    else "SELECT integration_worktree, 'unapplied' AS applied_state FROM runs "
                    "WHERE COALESCE(integration_worktree, '') != ''"
                )
                for row in conn.execute(sel):
                    iw = str(row["integration_worktree"] or "").strip()
                    if not iw:
                        continue
                    _add_managed_lexical_path(known_managed, iw)
                    if str(row["applied_state"] or "unapplied") != "applied":
                        _add_path_forms(protected, iw)

        if "tasks" in tables:
            task_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(tasks)")}
            if {"task_id", "state", "worktree_path"} <= task_cols:
                has_access = "access" in task_cols
                has_integrated = "integrated" in task_cols
                has_brief = "brief_json" in task_cols
                select_cols = [
                    "task_id",
                    "state",
                    "worktree_path",
                    "access" if has_access else "'' AS access",
                    "integrated" if has_integrated else "0 AS integrated",
                    "brief_json" if has_brief else "'' AS brief_json",
                ]
                for row in conn.execute(f"SELECT {', '.join(select_cols)} FROM tasks"):
                    tid = str(row["task_id"] or "").strip()
                    state = str(row["state"] or "").strip().lower()
                    wt = str(row["worktree_path"] or "").strip()
                    if not wt:
                        continue
                    _add_managed_lexical_path(known_managed, wt)

                    access = str(row["access"] or "").strip().lower()
                    if not access and row["brief_json"]:
                        try:
                            brief = json.loads(str(row["brief_json"]))
                            if isinstance(brief, dict):
                                access = str(brief.get("access") or "").strip().lower()
                        except (TypeError, ValueError):
                            access = ""
                    is_write = access == "write"
                    is_integrated = bool(row["integrated"])

                    # Discarded writes need no integration, but a live lease still wins.
                    should_protect = (
                        tid in active_lease_task_ids
                        or state == "running"
                        or (
                            is_write and state not in ("cancelled", "superseded", "findings_logged")
                            and not (state == "accepted" and is_integrated)
                        )
                    )
                    if should_protect:
                        _add_path_forms(protected, wt)
                        wt_path = Path(wt)
                        _add_path_forms(protected, wt_path.parent / f"{wt_path.name}.baseline")

    return project_roots, known_managed, protected, active_lease_task_ids


def _has_live_pool_lock(pool_dir: Path) -> bool:
    try:
        for bucket in pool_dir.iterdir():
            if is_reparse_or_symlink(bucket) or not bucket.is_dir():
                continue
            locks_dir = bucket / "_locks"
            if not locks_dir.is_dir() or is_reparse_or_symlink(locks_dir):
                continue
            for lock_file in locks_dir.glob("*.lock"):
                if is_reparse_or_symlink(lock_file):
                    continue
                try:
                    info = json.loads(lock_file.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    return True  # fail closed on unreadable lock
                pid = info.get("pid") if isinstance(info, dict) else None
                if not isinstance(pid, int) or pid_is_alive(pid):
                    return True
    except OSError:
        return True
    return False


def _is_recognized_oh_bros_entry(entry: Path, known_managed: set[str]) -> bool:
    """Only reserved Oh-Bros entry names (`oh-bros--t-*`, `pool`, `*.baseline*`) or exact lexical ledger paths."""
    name = entry.name
    if name == "pool" or name.startswith("oh-bros--t-"):
        return True
    if not name.startswith(".") and (name.endswith(".baseline") or ".baseline-" in name):
        return True
    return _norm_clean_path(entry, resolve=False) in known_managed


def _dir_size_no_follow(target: Path, budget: int = 20000) -> int:
    total = 0
    remaining = budget
    try:
        if is_reparse_or_symlink(target):
            return 0
    except OSError:
        return 0
    if not target.is_dir():
        with suppress(OSError):
            return target.lstat().st_size
        return 0
    stack = [target]
    while stack and remaining > 0:
        cur = stack.pop()
        with suppress(OSError):
            with os.scandir(cur) as it:
                for entry in it:
                    remaining -= 1
                    if remaining <= 0:
                        break
                    ep = Path(entry.path)
                    try:
                        if is_reparse_or_symlink(ep):
                            continue
                    except OSError:
                        continue
                    with suppress(OSError):
                        if entry.is_dir(follow_symlinks=False):
                            stack.append(ep)
                        else:
                            total += entry.stat(follow_symlinks=False).st_size
    return total


def _unlink_reparse_only(path: Path) -> None:
    """Remove a symlink or Windows junction itself without touching its target."""
    try:
        os.unlink(path)
    except OSError:
        with suppress(OSError):
            os.rmdir(path)


def _path_still_exists_strict(path: Path) -> bool:
    """Return False ONLY when `os.lstat(path)` confirms FileNotFoundError (fail closed on other OSError)."""
    try:
        os.lstat(path)
    except FileNotFoundError:
        return False
    except OSError:
        return True
    return True


def _safe_remove_tree(target: Path) -> None:
    """Remove `target` without ever descending into symlinks or Windows NTFS junctions."""
    if not _path_still_exists_strict(target):
        return
    try:
        if is_reparse_or_symlink(target):
            return
    except OSError:
        return
    if not target.is_dir():
        try:
            os.unlink(target)
        except PermissionError:
            with suppress(OSError):
                os.chmod(target, stat.S_IWRITE)
            with suppress(OSError):
                os.unlink(target)
        except OSError:
            pass
        return

    dirs_to_remove: list[Path] = []
    stack: list[Path] = [target]
    while stack:
        cur = stack.pop()
        try:
            if is_reparse_or_symlink(cur):
                _unlink_reparse_only(cur)
                continue
        except OSError:
            continue
        dirs_to_remove.append(cur)
        try:
            with os.scandir(cur) as it:
                entries = list(it)
        except OSError:
            continue
        for entry in entries:
            ep = Path(entry.path)
            try:
                if is_reparse_or_symlink(ep):
                    _unlink_reparse_only(ep)
                    continue
            except OSError:
                continue
            try:
                is_dir = entry.is_dir(follow_symlinks=False)
            except OSError:
                is_dir = False
            if is_dir:
                stack.append(ep)
            else:
                try:
                    os.unlink(ep)
                except PermissionError:
                    with suppress(OSError):
                        os.chmod(ep, stat.S_IWRITE)
                    with suppress(OSError):
                        os.unlink(ep)
                except OSError:
                    pass

    for d in reversed(dirs_to_remove):
        try:
            os.rmdir(d)
        except PermissionError:
            with suppress(OSError):
                os.chmod(d, stat.S_IWRITE)
            with suppress(OSError):
                os.rmdir(d)
        except OSError:
            pass


def _prune_git_worktrees(repo: Path) -> None:
    if not repo.is_dir():
        return
    with suppress(OSError, subprocess.SubprocessError):
        if sys.platform == "win32":
            subprocess.run(
                ["git", "worktree", "prune"],
                cwd=str(repo),
                capture_output=True,
                timeout=15.0,
                creationflags=subprocess.CREATE_NO_WINDOW,
            )
        else:
            subprocess.run(
                ["git", "worktree", "prune"],
                cwd=str(repo),
                capture_output=True,
                timeout=15.0,
            )


def _matches_any_project_root(target: Path, project_root_forms: set[str]) -> bool:
    lex, real = _path_forms(target)
    return any(
        _path_equals_or_contains(lex, proj) or _path_equals_or_contains(real, proj)
        for proj in project_root_forms
    )


def _matches_any_protected(target: Path, protected_forms: set[str]) -> bool:
    lex, real = _path_forms(target)
    for prot in protected_forms:
        if (
            _path_equals_or_contains(lex, prot)
            or _path_equals_or_contains(real, prot)
            or _path_equals_or_contains(prot, lex)
            or _path_equals_or_contains(prot, real)
        ):
            return True
    return False


def clean_safe_worktrees(
    paths: OhBrosPaths,
    *,
    project_dir: Path | None = None,
    remove_empty_default_root: bool = True,
) -> dict[str, Any]:
    """Safely remove stale Oh-Bros worktrees while protecting live tasks, pending writes and foreign dirs."""
    removed: list[str] = []
    skipped: list[str] = []
    bytes_freed = 0

    try:
        db_project_roots, known_managed, protected, active_lease_task_ids = _collect_db_clean_state(paths.db_path)
    except (sqlite3.Error, OSError, ValueError) as exc:
        fallback_skipped = [str(paths.default_worktree_root)] if paths.default_worktree_root.exists() else [str(paths.db_path)]
        return {
            "ok": False,
            "error": f"Failed to read Oh-Bros ledger safely: {exc}",
            "removed": [],
            "skipped": fallback_skipped,
            "approx_mb_freed": 0.0,
        }

    def still_removable(target: Path) -> bool:
        try:
            _, _, latest, leases = _collect_db_clean_state(paths.db_path)
        except (sqlite3.Error, OSError, ValueError):
            return False
        return not _matches_any_protected(target, latest) and not any(tid in target.name for tid in leases)

    all_projects: list[Path] = list(db_project_roots)
    if project_dir is not None:
        all_projects.append(Path(project_dir).expanduser())

    project_root_forms: set[str] = set()
    for proj in all_projects:
        _add_path_forms(project_root_forms, proj)

    raw_roots: list[Path] = [paths.default_worktree_root]
    env_wt = os.environ.get("OH_BROS_WORKTREE_ROOT")
    if env_wt and env_wt.strip():
        raw_roots.append(_lexical_path(env_wt))
    else:
        env_cache = os.environ.get("OH_BROS_CACHE_DIR")
        if env_cache and env_cache.strip():
            raw_roots.append(_lexical_path(env_cache) / "wt")
    if project_dir is not None:
        with suppress(OSError, RuntimeError, ValueError):
            raw_roots.append(resolve_worktree_root(Path(project_dir).expanduser(), paths=paths))
    configured = load_yaml_file(paths.config_dir / "machine.yaml").get("worktree_root")
    if isinstance(configured, str) and configured.strip():
        raw_roots.append(_lexical_path(configured))
    for proj in db_project_roots:
        with suppress(OSError, RuntimeError, ValueError):
            raw_roots.append(resolve_worktree_root(proj, paths=paths))

    seen_roots: set[str] = set()
    roots: list[Path] = []
    symlinked_root_targets: set[str] = set()
    for root in raw_roots:
        if ".." in Path(os.path.expanduser(str(root))).parts:
            if str(root) not in skipped:
                skipped.append(str(root))
            continue
        key = _norm_clean_path(root, resolve=False)
        if _has_reparse_or_symlink_component(root):
            symlinked_root_targets.add(_norm_clean_path(root, resolve=True))
        if key not in seen_roots:
            seen_roots.add(key)
            roots.append(root)

    default_root_lex = None if ".." in Path(os.path.expanduser(str(paths.default_worktree_root))).parts else _norm_clean_path(paths.default_worktree_root, resolve=False)

    def _skip(path_str: str) -> None:
        if path_str not in skipped:
            skipped.append(path_str)

    for root in roots:
        if not _path_still_exists_strict(root):
            continue
        root_lex, root_real = _path_forms(root)
        if (
            _has_reparse_or_symlink_component(root)
            or root_lex in symlinked_root_targets
            or root_real in symlinked_root_targets
            or not root.is_dir()
        ):
            _skip(str(root))
            continue

        try:
            entries = sorted(root.iterdir(), key=lambda p: p.name)
        except OSError:
            _skip(str(root))
            continue

        for entry in entries:
            try:
                entry_is_link = is_reparse_or_symlink(entry)
            except OSError:
                _skip(str(entry))
                continue
            if entry_is_link:
                _skip(str(entry))
                continue
            if _matches_any_project_root(entry, project_root_forms):
                _skip(str(entry))
                continue
            if _matches_any_protected(entry, protected):
                _skip(str(entry))
                continue
            if any(tid in entry.name for tid in active_lease_task_ids):
                _skip(str(entry))
                continue
            if entry.name == "pool" and _has_live_pool_lock(entry):
                _skip(str(entry))
                continue
            if not _is_recognized_oh_bros_entry(entry, known_managed):
                _skip(str(entry))
                continue

            entry_size = _dir_size_no_follow(entry)
            if not still_removable(entry):
                _skip(str(entry))
                continue
            _safe_remove_tree(entry)
            if not _path_still_exists_strict(entry):
                removed.append(str(entry))
                bytes_freed += entry_size
            else:
                _skip(str(entry))

        if remove_empty_default_root and root_lex == default_root_lex:
            if (
                not _has_reparse_or_symlink_component(root)
                and root_lex not in symlinked_root_targets
                and root_real not in symlinked_root_targets
                and not _matches_any_project_root(root, project_root_forms)
                and not _matches_any_protected(root, protected)
            ):
                with suppress(OSError):
                    if not any(root.iterdir()) and still_removable(root):
                        root.rmdir()
                        removed.append(str(root))

    pruned_keys: set[str] = set()
    for proj in all_projects:
        key = _norm_clean_path(proj, resolve=True)
        if key not in pruned_keys:
            pruned_keys.add(key)
            _prune_git_worktrees(proj)

    return {
        "ok": True,
        "removed": removed,
        "skipped": skipped,
        "approx_mb_freed": round(bytes_freed / (1024 * 1024), 2),
    }


def _wal_group_files(base_dir: Path) -> list[tuple[Path, list[Path]]]:
    """Return `(main_db, all_existing_group_files)` for every SQLite WAL group under `base_dir`."""
    if not _path_still_exists_strict(base_dir) or _has_reparse_or_symlink_component(base_dir):
        return []
    groups: list[tuple[Path, list[Path]]] = []
    for root, dirs, files in os.walk(base_dir, followlinks=False):
        root_path = Path(root)
        dirs[:] = [d for d in dirs if not is_reparse_or_symlink(root_path / d)]
        for name in sorted(files):
            low = name.lower()
            if not (low.endswith(".sqlite") or low.endswith(".db")):
                continue
            main_path = root_path / name
            if is_reparse_or_symlink(main_path):
                continue
            members = [main_path]
            for suffix in ("-wal", "-shm", "-journal"):
                sidecar = Path(f"{main_path}{suffix}")
                if _path_still_exists_strict(sidecar) and not is_reparse_or_symlink(sidecar):
                    members.append(sidecar)
            groups.append((main_path, members))
    return groups


def _is_file_exclusively_unlocked(path: Path) -> bool:
    """Return False when another handle holds an active lock preventing safe atomic removal."""
    if not _path_still_exists_strict(path) or is_reparse_or_symlink(path):
        return True
    if sys.platform == "win32":
        import ctypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        create_file = kernel32.CreateFileW
        create_file.argtypes = [
            ctypes.c_wchar_p,
            ctypes.c_uint32,
            ctypes.c_uint32,
            ctypes.c_void_p,
            ctypes.c_uint32,
            ctypes.c_uint32,
            ctypes.c_void_p,
        ]
        create_file.restype = ctypes.c_void_p
        close_handle = kernel32.CloseHandle
        close_handle.argtypes = [ctypes.c_void_p]
        close_handle.restype = ctypes.c_int

        GENERIC_READ = 0x80000000
        GENERIC_WRITE = 0x40000000
        OPEN_EXISTING = 3
        FILE_ATTRIBUTE_NORMAL = 0x80
        INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value
        handle = create_file(
            str(path),
            GENERIC_READ | GENERIC_WRITE,
            0,  # dwShareMode = 0 (exclusive probe, non-destructive)
            None,
            OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL,
            None,
        )
        if handle == INVALID_HANDLE_VALUE or handle is None:
            err = ctypes.get_last_error()
            # 32 = ERROR_SHARING_VIOLATION, 33 = ERROR_LOCK_VIOLATION
            if err in (32, 33):
                return False
            # File gone or access denied: fail closed if access denied (5)
            return err == 2  # ERROR_FILE_NOT_FOUND
        close_handle(handle)
        return True

    # POSIX: probe non-blocking exclusive flock on non-directory regular file.
    try:
        import fcntl

        flags = os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(path, flags)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(fd, fcntl.LOCK_UN)
            return True
        except OSError:
            return False
        finally:
            os.close(fd)
    except FileNotFoundError:
        return True
    except OSError:
        return False


def _find_locked_wal_groups(base_dir: Path) -> list[Path]:
    """Return main DB paths whose WAL group (`.db`/`.sqlite` + `-wal`/`-shm`/`-journal`) has any locked member."""
    locked: list[Path] = []
    for main_db, members in _wal_group_files(base_dir):
        if any(not _is_file_exclusively_unlocked(member) for member in members):
            locked.append(main_db)
    return locked


def _write_cleanup_pending(anchor_dir: Path, pending_paths: list[str], reason: str) -> Path | None:
    """Persist `.cleanup_pending` marker alongside/inside protected directory without modifying WAL files."""
    try:
        if not _path_still_exists_strict(anchor_dir) or _has_reparse_or_symlink_component(anchor_dir):
            return None
        marker = anchor_dir / ".cleanup_pending"
        if is_reparse_or_symlink(marker):
            return None
        existing: list[str] = []
        if marker.is_file():
            with suppress(OSError, ValueError):
                raw = json.loads(marker.read_text(encoding="utf-8"))
                if isinstance(raw, dict) and isinstance(raw.get("pending"), list):
                    existing = [str(p) for p in raw["pending"] if isinstance(p, str)]
        merged = list(dict.fromkeys([*existing, *pending_paths]))
        payload = {
            "version": 1,
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "reason": reason,
            "pending": merged,
        }
        tmp = marker.with_name(f".cleanup_pending.{os.getpid()}.{secrets.token_hex(4)}.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        tmp.replace(marker)
        return marker
    except OSError:
        return None


def _reclaim_verified_orphans(paths: OhBrosPaths) -> list[str]:
    """Idempotently reclaim `.orphan-*`, `.cleanup_pending`, stale code-index snapshots,
    orphan `readonly-src-*` views, and expired `oh-bros-ev-*` temp roots.
    """
    import tempfile

    reclaimed: list[str] = []
    # 1. Reclaim `.orphan-*` sibling directories next to cache/data/config dirs.
    parents = list(dict.fromkeys(p.parent for p in (paths.cache_dir, paths.data_dir, paths.config_dir) if p.parent != p))
    for parent in parents:
        if not _path_still_exists_strict(parent) or _has_reparse_or_symlink_component(parent):
            continue
        with suppress(OSError):
            for entry in sorted(parent.iterdir(), key=lambda p: p.name):
                if not entry.name.startswith(".orphan-") or is_reparse_or_symlink(entry) or not entry.is_dir():
                    continue
                if _find_locked_wal_groups(entry):
                    continue
                with suppress(OSError, ValueError):
                    if _remove_verified_dir_from_root(entry):
                        reclaimed.append(str(entry))

    # 2. Reclaim `.cleanup_pending` markers once their targets are unlocked/gone.
    for anchor in (paths.cache_dir, paths.data_dir, paths.config_dir):
        marker = anchor / ".cleanup_pending"
        if not _path_still_exists_strict(marker) or is_reparse_or_symlink(marker) or not marker.is_file():
            continue
        try:
            raw = json.loads(marker.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        pending_list = raw.get("pending") if isinstance(raw, dict) else None
        if not isinstance(pending_list, list):
            continue
        remaining: list[str] = []
        for item in pending_list:
            if not isinstance(item, str) or not item.strip():
                continue
            target = Path(item)
            if not _path_still_exists_strict(target):
                continue
            if _has_reparse_or_symlink_component(target):
                continue
            if target.is_dir():
                if _find_locked_wal_groups(target):
                    remaining.append(item)
                    continue
                with suppress(OSError, ValueError):
                    if _remove_verified_dir_from_root(target):
                        reclaimed.append(str(target))
                        continue
                if _path_still_exists_strict(target):
                    remaining.append(item)
            else:
                remaining.append(item)
        if not remaining:
            with suppress(OSError):
                marker.unlink(missing_ok=True)
                if not _path_still_exists_strict(marker):
                    reclaimed.append(str(marker))
        elif len(remaining) < len(pending_list):
            _write_cleanup_pending(anchor, remaining, "partial_reclaim")

    # 3. Prune expired code-index snapshots (keep newest 2 generations per repo).
    code_idx_root = paths.cache_dir / "code_index"
    if _path_still_exists_strict(code_idx_root) and not _has_reparse_or_symlink_component(code_idx_root):
        with suppress(OSError):
            for repo_dir in sorted(code_idx_root.iterdir(), key=lambda p: p.name):
                snap_dir = repo_dir / "snapshots"
                if not _path_still_exists_strict(snap_dir) or is_reparse_or_symlink(snap_dir) or not snap_dir.is_dir():
                    continue
                snaps = sorted(
                    (p for p in snap_dir.iterdir() if p.is_file() and not is_reparse_or_symlink(p) and p.name.startswith("gen-") and p.name.endswith(".sqlite")),
                    key=lambda p: (p.stat().st_mtime_ns, p.name),
                    reverse=True,
                )
                for stale_snap in snaps[2:]:
                    if _is_file_exclusively_unlocked(stale_snap):
                        with suppress(OSError):
                            stale_snap.unlink()
                            reclaimed.append(str(stale_snap))

    # 4. Reclaim orphan `readonly-src-*` views for terminal tasks.
    if _path_still_exists_strict(paths.runs_dir) and not _has_reparse_or_symlink_component(paths.runs_dir):
        active_task_ids: set[str] = set()
        if paths.db_path.is_file():
            with suppress(sqlite3.Error, OSError):
                with closing(sqlite3.connect(f"{paths.db_path.resolve().as_uri()}?mode=ro", uri=True, timeout=0.5)) as conn:
                    active_task_ids = {
                        str(r[0])
                        for r in conn.execute(
                            "SELECT task_id FROM tasks WHERE state IN ('prepared', 'queued', 'running', 'needs_decision')"
                        )
                    }
        with suppress(OSError):
            for run_dir in paths.runs_dir.iterdir():
                tasks_dir = run_dir / "tasks"
                if not tasks_dir.is_dir() or is_reparse_or_symlink(tasks_dir):
                    continue
                for task_dir in tasks_dir.iterdir():
                    if task_dir.name in active_task_ids or not task_dir.is_dir() or is_reparse_or_symlink(task_dir):
                        continue
                    for attempt_dir in task_dir.iterdir():
                        if not attempt_dir.is_dir() or is_reparse_or_symlink(attempt_dir):
                            continue
                        for view_dir in attempt_dir.iterdir():
                            if not view_dir.name.startswith("readonly-src-") or is_reparse_or_symlink(view_dir) or not view_dir.is_dir():
                                continue
                            with suppress(OSError, ValueError):
                                if _remove_verified_dir_from_root(view_dir):
                                    reclaimed.append(str(view_dir))

    # 5. Reclaim expired orphan `oh-bros-ev-*` temp roots in system temp directory.
    tmp_root = Path(tempfile.gettempdir())
    now_ts = datetime.now(timezone.utc).timestamp()
    if _path_still_exists_strict(tmp_root) and not is_reparse_or_symlink(tmp_root):
        with suppress(OSError):
            for entry in tmp_root.iterdir():
                if not entry.name.startswith("oh-bros-ev-") or is_reparse_or_symlink(entry) or not entry.is_dir():
                    continue
                state_file = entry / "state.json"
                expired = False
                if state_file.is_file() and not is_reparse_or_symlink(state_file):
                    with suppress(OSError, ValueError):
                        st_data = json.loads(state_file.read_text(encoding="utf-8"))
                        if isinstance(st_data, dict):
                            if st_data.get("revoked") is True or st_data.get("active") is False:
                                expired = True
                            exp_raw = st_data.get("expires_at")
                            if isinstance(exp_raw, str):
                                exp_dt = _parse_utc_iso(exp_raw)
                                if exp_dt is not None and exp_dt.timestamp() <= now_ts:
                                    expired = True
                else:
                    # No state.json and older than 1 hour -> orphan.
                    with suppress(OSError):
                        if now_ts - entry.stat().st_mtime > 3600:
                            expired = True
                if expired:
                    with suppress(OSError, ValueError):
                        if _remove_verified_dir_from_root(entry):
                            reclaimed.append(str(entry))

    return reclaimed


def run_clean(*, project_dir: Path | None = None, paths: OhBrosPaths | None = None) -> list[str]:
    """Remove stale external worktrees/snapshots/orphans while protecting active and unintegrated state."""
    paths = paths or resolve_paths()
    result = clean_safe_worktrees(paths, project_dir=project_dir, remove_empty_default_root=True)
    removed = list(result.get("removed", []))
    removed.extend(_reclaim_verified_orphans(paths))
    return removed


def _remove_verified_dir_from_root(target: Path) -> bool:
    """Handle/fd-bound root-to-parent verified directory removal (no detached `shutil.rmtree`)."""
    abs_target = _reject_dotdot(target)
    if abs_target == Path(abs_target.anchor) or not abs_target.name:
        raise OSError(f"Refusing to remove filesystem root: {abs_target}")
    if not _path_still_exists_strict(abs_target):
        return False
    if not _FD_BOUND_WRITE and sys.platform != "win32":
        raise OSError("Refusing directory removal on platform lacking handle-bound primitives.")
    try:
        with _open_prepared_plugin_root(abs_target.parent, create_missing=False) as (parent_canonical, parent_fd):
            if _FD_BOUND_WRITE:
                assert parent_fd is not None
                dir_flags = _posix_dir_flags()
                try:
                    st = os.lstat(abs_target.name, dir_fd=parent_fd)
                except FileNotFoundError:
                    return False
                if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode) or is_reparse_or_symlink(abs_target):
                    return False
                target_fd = os.open(abs_target.name, dir_flags, dir_fd=parent_fd)
                try:
                    _remove_dirfd_children(target_fd, dir_flags)
                    if not os.path.samestat(os.lstat(abs_target.name, dir_fd=parent_fd), os.fstat(target_fd)):
                        raise OSError(f"Refusing rmdir after directory entry changed: {abs_target}")
                    os.rmdir(abs_target.name, dir_fd=parent_fd)
                finally:
                    os.close(target_fd)
            elif sys.platform == "win32":
                target_path = parent_canonical / abs_target.name
                if not _path_still_exists_strict(target_path) or is_reparse_or_symlink(target_path) or is_reparse_or_symlink(abs_target):
                    return False
                _remove_win32_verified_dir_tree(target_path, target_path, refuse_all_hardlinks=False, allow_short_leaf=True)
    except OSError:
        return False
    return not _path_still_exists_strict(abs_target)


def run_uninstall(
    *,
    scope: str = "global",
    project_dir: Path | None = None,
    purge: bool = False,
    paths: OhBrosPaths | None = None,
) -> dict[str, Any]:
    """Cleanly remove installed plugin files, worktrees, and (with --purge) all state/config/cache dirs."""
    explicit_paths = paths is not None
    checked_project_dir = _reject_dotdot(project_dir) if project_dir is not None else None
    paths = paths or resolve_paths()
    removed: list[str] = []

    def _remove_dir_checked(target: Path) -> None:
        with suppress(OSError, ValueError):
            if _remove_verified_dir_from_root(target):
                removed.append(str(target))

    if scope in ("global", "all"):
        _remove_dir_checked(paths.global_plugin_dir)

    if scope in ("project", "all"):
        base = checked_project_dir if checked_project_dir is not None else Path.cwd()
        _remove_dir_checked(base / ".agents" / "plugins" / APP_NAME)

    removed.extend(run_clean(project_dir=checked_project_dir, paths=paths))

    if purge:
        if explicit_paths:
            data_dir_t, config_dir_t, cache_dir_t = paths.data_dir, paths.config_dir, paths.cache_dir
        else:
            data_dir_t, config_dir_t, cache_dir_t = resolve_state_dirs_lexical()

        # Pre-check ALL WAL groups in cache_dir and data_dir BEFORE destroying anything, so a
        # locked SQLite WAL group is never split file-by-file and data/config dirs are never torn
        # down while a live database handle is still active.
        pending: list[str] = []
        errors: list[str] = []
        for label, target_dir in (("cache_dir", cache_dir_t), ("data_dir", data_dir_t)):
            if not _path_still_exists_strict(target_dir) or _has_reparse_or_symlink_component(target_dir):
                continue
            locked_dbs = _find_locked_wal_groups(target_dir)
            if locked_dbs:
                pending.append(str(target_dir))
                errors.append(
                    f"locked_wal_group:{label}:{', '.join(str(p) for p in locked_dbs)}"
                )
                _write_cleanup_pending(target_dir, [str(target_dir)], f"locked_wal_group:{label}")

        if pending:
            return {
                "ok": False,
                "removed": removed,
                "purged": False,
                "pending": pending,
                "errors": errors,
            }

        # Process in strict safe order: cache_dir FIRST, then data_dir, then config_dir.
        # Stage same-volume directory rename to `.orphan-*` before removal so an unexpected
        # concurrent lock never leaves half-split WAL files inside the live directory.
        for label, target_dir in (
            ("cache_dir", cache_dir_t),
            ("data_dir", data_dir_t),
            ("config_dir", config_dir_t),
        ):
            if not _path_still_exists_strict(target_dir):
                continue
            if _has_reparse_or_symlink_component(target_dir):
                # Preserve existing safe-skip behavior for untrusted symlinked roots.
                continue
            abs_dir = _reject_dotdot(target_dir)
            orphan = abs_dir.with_name(f".orphan-{abs_dir.name}-{os.getpid()}-{secrets.token_hex(4)}")
            moved = False
            try:
                os.rename(abs_dir, orphan)
                moved = True
            except OSError as exc:
                if _find_locked_wal_groups(abs_dir):
                    pending.append(str(abs_dir))
                    errors.append(f"locked_during_purge:{label}:{exc}")
                    _write_cleanup_pending(abs_dir, [str(abs_dir)], f"locked_during_purge:{label}")
                    return {
                        "ok": False,
                        "removed": removed,
                        "purged": False,
                        "pending": pending,
                        "errors": errors,
                    }
            if moved:
                if _remove_verified_dir_from_root(orphan):
                    removed.append(str(target_dir))
                else:
                    pending.append(str(orphan))
                    errors.append(f"orphan_removal_incomplete:{label}:{orphan}")
                    _write_cleanup_pending(orphan, [str(orphan)], f"orphan_removal_incomplete:{label}")
                    return {
                        "ok": False,
                        "removed": removed,
                        "purged": False,
                        "pending": pending,
                        "errors": errors,
                    }
            else:
                _remove_dir_checked(target_dir)
                if _path_still_exists_strict(target_dir) and not _has_reparse_or_symlink_component(target_dir):
                    pending.append(str(target_dir))
                    errors.append(f"purge_incomplete:{label}:{target_dir}")
                    _write_cleanup_pending(target_dir, [str(target_dir)], f"purge_incomplete:{label}")
                    return {
                        "ok": False,
                        "removed": removed,
                        "purged": False,
                        "pending": pending,
                        "errors": errors,
                    }

        # Also remove parent ~/.oh-bros folder if empty after purging subdirs
        parent_home = Path.home() / ".oh-bros"
        with suppress(OSError):
            if _path_still_exists_strict(parent_home) and not _has_reparse_or_symlink_component(parent_home) and not any(parent_home.iterdir()):
                parent_home.rmdir()
                if not _path_still_exists_strict(parent_home):
                    removed.append(str(parent_home))

    return {"ok": True, "removed": removed, "purged": purge, "pending": [], "errors": []}
