"""Descriptor-bound, read-only projection of a run checkpoint."""

from __future__ import annotations

import json
import os
import stat
import sys
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from typing import Any

_CHECKPOINT_NAME = "runtime_state.json"
_MAX_CHECKPOINT_READ_BYTES = 16 * 1024 * 1024


def _is_symlink_or_reparse(path: Path) -> bool:
    info = path.lstat()
    return stat.S_ISLNK(info.st_mode) or bool(
        getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    )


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


@contextmanager
def _open_checkpoint(run_dir: Path, resolved: Path, name: str) -> Iterator[int | None]:
    path = run_dir / name
    if sys.platform == "win32":
        with path.open("rb", buffering=0) as handle:
            fd = handle.fileno()
            st = os.fstat(fd)
            final = _win32_final_path_for_fd(fd)
            valid = (
                stat.S_ISREG(st.st_mode) and final is not None
                and Path(final) == resolved / name
                and not _is_symlink_or_reparse(run_dir) and not _is_symlink_or_reparse(path)
                and os.path.samestat(st, path.lstat())
            )
            yield fd if valid else None
    else:
        directory = os.open(run_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=directory)
            try:
                yield fd if stat.S_ISREG(os.fstat(fd).st_mode) else None
            finally:
                os.close(fd)
        finally:
            os.close(directory)


def _reject_json_constant(value: str) -> None:
    """Reject non-standard JSON constants (`NaN`, `Infinity`, `-Infinity`) from checkpoints."""
    raise ValueError(f"non-standard JSON constant in runtime checkpoint: {value}")


def _read_checkpoint(
    run_dir: Path,
    is_link: Callable[[Path], bool],
    open_file: Callable[[Path, Path, str], AbstractContextManager[int | None]],
) -> dict[str, Any] | None:
    """Read `<run_dir>/runtime_state.json` without creating or mutating anything on disk.

    The payload is read through a descriptor-bound open (POSIX ``O_NOFOLLOW`` + ``dir_fd``,
    Windows ``GetFinalPathNameByHandleW`` containment) so a symlink/reparse swap between the
    lexical checks and the read cannot escape ``run_dir``. Returns ``None`` when the run
    directory or checkpoint is a symlink/reparse point, the checkpoint is missing, unreadable,
    not strict UTF-8 JSON, or not a JSON object. This helper intentionally never creates
    directories and never writes any file.
    """
    try:
        run_path = Path(run_dir)
        if is_link(run_path):
            return None
        checkpoint = run_path / _CHECKPOINT_NAME
        if is_link(checkpoint):
            return None
        run_resolved = run_path.resolve()
        with open_file(run_path, run_resolved, _CHECKPOINT_NAME) as fd:
            if fd is None:
                return None
            chunks: list[bytes] = []
            total = 0
            while True:
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > _MAX_CHECKPOINT_READ_BYTES:
                    return None
                chunks.append(chunk)
            raw = b"".join(chunks)
        payload = json.loads(raw.decode("utf-8"), parse_constant=_reject_json_constant)
    except (OSError, UnicodeError, ValueError, TypeError, RecursionError):
        return None
    return payload if isinstance(payload, dict) else None


def load_runtime_checkpoint_readonly(run_dir: Path) -> dict[str, Any] | None:
    return _read_checkpoint(run_dir, _is_symlink_or_reparse, _open_checkpoint)
