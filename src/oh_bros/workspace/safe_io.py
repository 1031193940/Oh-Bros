"""Descriptor-bound workspace reads shared by context packs and read-only views."""

from __future__ import annotations

import os
import stat
import sys
from collections.abc import Callable, Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from typing import Any

IS_WINDOWS = sys.platform == "win32"
_FILE_ATTRIBUTE_REPARSE_POINT = 0x0400
_SECRET_SUFFIXES = (".pem", ".key")
_IGNORED_DIRS = frozenset({".git", ".venv", "node_modules", "__pycache__", ".oh-bros-cargo-target"})
_IGNORED_DIRS_LOWER = frozenset(d.lower() for d in _IGNORED_DIRS)
_MAX_FILE_BYTES = 512 * 1024
_KERNEL32: Any = None
_UNSET = object()


def _is_reparse_or_symlink(path: Path, *, is_windows: bool) -> bool:
    """Detect symlinks and Windows NTFS junctions/reparse points without following them."""
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return False
    if stat.S_ISLNK(st.st_mode):
        return True
    if is_windows:
        attrs = getattr(st, "st_file_attributes", 0)
        if attrs & _FILE_ATTRIBUTE_REPARSE_POINT:
            return True
    return False


def is_reparse_or_symlink(path: Path) -> bool:
    return _is_reparse_or_symlink(path, is_windows=IS_WINDOWS)


def _is_link_fail_closed(path: Path, *, is_link_fn: Callable[[Path], bool] | None = None) -> bool:
    try:
        return (is_reparse_or_symlink if is_link_fn is None else is_link_fn)(path)
    except OSError:
        return True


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


def _is_ignored_or_secret(parts: Sequence[str], *, is_secret_fn: Callable[[str], bool] | None = None) -> bool:
    is_secret = is_secret_filename if is_secret_fn is None else is_secret_fn
    return any(p.lower() in _IGNORED_DIRS_LOWER or is_secret(p) for p in parts)


def _configure_get_final_path(get_final: Any) -> None:
    if sys.platform != "win32" or getattr(get_final, "argtypes", _UNSET) is not None:
        return
    from ctypes import wintypes

    # Set argtypes last, as it marks the signature as configured.
    try:
        setattr(get_final, "restype", wintypes.DWORD)
        setattr(get_final, "argtypes", [wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD])
    except AttributeError:
        pass


def _load_kernel32() -> Any:
    if sys.platform != "win32":
        return None
    import ctypes

    dll = ctypes.WinDLL("kernel32", use_last_error=True)
    get_final = getattr(dll, "GetFinalPathNameByHandleW", None)
    if callable(get_final):
        _configure_get_final_path(get_final)
    return dll


def _kernel32() -> Any:
    global _KERNEL32
    if sys.platform != "win32":
        return None
    if _KERNEL32 is None:
        _KERNEL32 = _load_kernel32()
    return _KERNEL32


def _normalize_rel(raw: str) -> str | None:
    s = str(raw).replace("\\", "/").strip()
    while s.startswith("./"):
        s = s[2:]
    s = s.strip("/")
    if not s or (os.name == "nt" and ":" in s):
        return None
    parts = s.split("/")
    return None if any(p in ("", ".", "..") for p in parts) else s


def _safe_entry(
    work_dir: Path, work_resolved: Path, rel: str, *, expect_dir: bool = False,
    is_link_fn: Callable[[Path], bool] | None = None, is_secret_fn: Callable[[str], bool] | None = None,
) -> Path | None:
    norm = _normalize_rel(rel)
    if norm is None:
        return None
    parts = norm.split("/")
    if _is_ignored_or_secret(parts, is_secret_fn=is_secret_fn):
        return None
    cur = work_dir
    for idx, part in enumerate(parts):
        cur = cur / part
        if _is_link_fail_closed(cur, is_link_fn=is_link_fn):
            return None
        try:
            st = os.lstat(cur)
        except OSError:
            return None
        is_last = idx == len(parts) - 1
        if (not is_last or expect_dir) and not stat.S_ISDIR(st.st_mode):
            return None
        if is_last and not expect_dir and not stat.S_ISREG(st.st_mode):
            return None
    try:
        cur.resolve().relative_to(work_resolved)
    except (OSError, ValueError):
        return None
    return cur


def _read_fd_bounded(fd: int, max_bytes: int, *, reject_overflow: bool = False) -> bytes:
    limit = max(0, int(max_bytes))
    want = limit + 1
    chunks: list[bytes] = []
    remaining = want
    while remaining > 0:
        chunk = os.read(fd, min(65536, remaining))
        if not chunk:
            break
        chunks.append(chunk)
        remaining -= len(chunk)
    data = b"".join(chunks)
    if len(data) > limit:
        if reject_overflow:
            raise ValueError("arena_input_too_large")
        return data[:limit]
    return data


def _win32_final_path_for_fd(fd: int, *, kernel32_fn: Callable[[], Any] | None = None) -> str | None:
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
    kernel32 = _kernel32() if kernel32_fn is None else kernel32_fn()
    if kernel32 is None:
        return None
    get_final = getattr(kernel32, "GetFinalPathNameByHandleW", None)
    if not callable(get_final):
        return None
    _configure_get_final_path(get_final)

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


@contextmanager
def _open_file_fd_safe(
    work_dir: Path, work_resolved: Path, rel: str, *, require_single_link: bool = False,
    is_link_fn: Callable[[Path], bool] | None = None,
    final_path_fn: Callable[[int], str | None] | None = None,
    entry_fn: Callable[[Path, Path, str], Path | None] | None = None,
    is_secret_fn: Callable[[str], bool] | None = None,
) -> Iterator[int | None]:
    """Open `rel` with descriptor-bound containment proof, refusing symlinks/reparse points.

    - POSIX: walks every directory component from `work_resolved` using `dir_fd` + `O_DIRECTORY | O_NOFOLLOW`,
      then opens the leaf with `O_NOFOLLOW` relative to the parent `dir_fd` (kernel-enforced zero-TOCTOU).
    - Windows: opens `fd`, verifies `S_ISREG(fstat(fd))`, queries the actual open handle's NT canonical path via
      `GetFinalPathNameByHandleW`, verifies containment inside `work_resolved`, verifies no logical component is
      a symlink/reparse point, and verifies `samestat(fstat(fd), lstat(validated))`.
    """
    norm = _normalize_rel(rel)
    if norm is None:
        yield None
        return
    parts = norm.split("/")
    if _is_ignored_or_secret(parts, is_secret_fn=is_secret_fn):
        yield None
        return

    if sys.platform != "win32":
        cloexec = getattr(os, "O_CLOEXEC", 0)
        nofollow = getattr(os, "O_NOFOLLOW", 0)
        nonblock = getattr(os, "O_NONBLOCK", 0)
        root_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | nofollow | cloexec
        dir_flags = root_flags
        file_flags = os.O_RDONLY | nofollow | nonblock | cloexec
        cur_fd: int | None = None
        fd: int | None = None
        try:
            try:
                cur_fd = os.open(work_resolved, root_flags)
                for part in parts[:-1]:
                    next_fd = os.open(part, dir_flags, dir_fd=cur_fd)
                    os.close(cur_fd)
                    cur_fd = next_fd
                fd = os.open(parts[-1], file_flags, dir_fd=cur_fd)
                os.close(cur_fd)
                cur_fd = None
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode) or (require_single_link and st.st_nlink != 1):
                    os.close(fd)
                    fd = None
            except OSError:
                if fd is not None:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
                    fd = None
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

    # Windows path: lexical pre-check + open + handle-bound GetFinalPathNameByHandleW + samestat proof.
    is_link = is_reparse_or_symlink if is_link_fn is None else is_link_fn
    final_path = _win32_final_path_for_fd if final_path_fn is None else final_path_fn
    if entry_fn is not None:
        validated = entry_fn(work_dir, work_resolved, norm)
    else:
        validated = _safe_entry(work_dir, work_resolved, norm, is_link_fn=is_link, is_secret_fn=is_secret_fn)
    if validated is None:
        yield None
        return
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    fd = None
    try:
        try:
            fd = os.open(validated, flags)
            st = os.fstat(fd)
            valid = stat.S_ISREG(st.st_mode) and (not require_single_link or st.st_nlink == 1)
            if valid:
                handle_final_path = final_path(fd)
                if not handle_final_path:
                    valid = False
                else:
                    try:
                        if not Path(handle_final_path).resolve().is_relative_to(work_resolved):
                            valid = False
                    except (OSError, ValueError):
                        valid = False
            cur_resolved = work_resolved
            if valid:
                cur_work = work_dir
                for part in parts:
                    cur_resolved = cur_resolved / part
                    cur_work = cur_work / part
                    if is_link(cur_resolved) or is_link(cur_work):
                        valid = False
                        break
            if valid and (
                not os.path.samestat(st, os.lstat(validated))
                or not os.path.samestat(st, os.lstat(cur_resolved))
            ):
                valid = False
            if not valid:
                os.close(fd)
                fd = None
        except OSError:
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
                fd = None
        yield fd
    finally:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass


def _read_opened_bytes_safe(
    opened: AbstractContextManager[int | None], *, limit: int, reject_overflow: bool, read_fn: Callable[..., bytes],
) -> bytes | None:
    try:
        with opened as fd:
            if fd is None:
                return None
            return read_fn(fd, limit, reject_overflow=reject_overflow)
    except OSError:
        return None
    return None


def _read_file_bytes_safe(
    work_dir: Path, work_resolved: Path, rel: str, *, max_bytes: int | None = None,
    require_single_link: bool = False, is_link_fn: Callable[[Path], bool] | None = None,
    final_path_fn: Callable[[int], str | None] | None = None,
    is_secret_fn: Callable[[str], bool] | None = None,
) -> bytes | None:
    opened = _open_file_fd_safe(
        work_dir, work_resolved, rel, require_single_link=require_single_link,
        is_link_fn=is_link_fn, final_path_fn=final_path_fn, is_secret_fn=is_secret_fn,
    )
    return _read_opened_bytes_safe(
        opened, limit=_MAX_FILE_BYTES if max_bytes is None else max_bytes,
        reject_overflow=require_single_link, read_fn=_read_fd_bounded,
    )


def _arena_file(
    run_dir: Path, path: Path, limit: int, *, is_link_fn: Callable[[Path], bool] | None = None,
    final_path_fn: Callable[[int], str | None] | None = None,
) -> bytes:
    if _is_link_fail_closed(run_dir, is_link_fn=is_link_fn):
        raise ValueError("unsafe_arena_directory")
    data = _read_file_bytes_safe(
        run_dir, run_dir.resolve(), path.relative_to(run_dir).as_posix(), max_bytes=limit,
        require_single_link=True, is_link_fn=is_link_fn, final_path_fn=final_path_fn,
    )
    if data is None:
        raise ValueError("unsafe_arena_file")
    return data
