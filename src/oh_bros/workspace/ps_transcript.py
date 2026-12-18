"""Fail-closed cleanup of freshly generated Windows PowerShell transcript logs."""
from __future__ import annotations

import os
import re
import stat
import subprocess
import sys
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any

from oh_bros.workspace.hydrate import resolve_inside
from oh_bros.workspace.isolation import (
    _ENV_MANAGED_DIRS, _run_git, _same_or_contains_root, _strip_extended_fs_prefix,
    _win32_final_path_for_fd, is_reparse_or_symlink,
)
from oh_bros.workspace.scope_lock import path_matches_any

IS_WINDOWS = sys.platform == "win32"
winreg: Any
try:
    import winreg as _winreg
    winreg = _winreg
except ImportError:
    winreg = None

_SEPARATOR, _HEADER_LIMIT = "**********************", 64 * 1024
_TRANSCRIPT_RE = re.compile(r"PowerShell_transcript\.[^/\\\x00]+\.[A-Za-z0-9+/=_-]{6,16}\.\d{14}\.txt")
_DATE_RE, _START_RE, _PID_RE = re.compile(r"\d{8}"), re.compile(r"Start time: \d{14}"), re.compile(r"Process ID: \d+")
_REGISTRY_SUBKEYS = (r"Software\Policies\Microsoft\Windows\PowerShell\Transcription", r"Software\Policies\Microsoft\PowerShellCore\Transcription")
_UNSAFE_DIR_NAMES = frozenset({".git", "__pycache__", *_ENV_MANAGED_DIRS})
_UNLINK_RETRIES, _UNLINK_DELAY_S = 3, 0.05


@dataclass(frozen=True)
class WindowsPowerShellTranscriptPolicy:
    enabled: bool = False
    relative_output_dirs: tuple[tuple[str, ...], ...] = ()


def _safe_segment(part: str) -> bool:
    return (
        part not in ("", ".", "..") and part == part.strip() and part == part.rstrip(" .")
        and ":" not in part and "\x00" not in part and part.casefold() not in _UNSAFE_DIR_NAMES
    )


def _normalize_output_directory(raw: object) -> tuple[str, ...] | None:
    if raw is None:
        return ()
    if not isinstance(raw, str):
        return None
    value = raw.strip()
    if len(value) >= 2 and value[0] == value[-1] == '"':
        value = value[1:-1].strip()
    if not value:
        return ()
    if "\x00" in value or ":" in value:
        return None
    value = os.path.expandvars(value)
    if "%" in value or "\x00" in value or ":" in value:
        return None
    normalized = value.replace("\\", "/")
    while normalized.startswith("./"):
        normalized = normalized[2:]
    if normalized in ("", "."):
        return ()
    if normalized.startswith("/"):
        return None
    normalized = normalized.rstrip("/")
    if not normalized:
        return None
    parts = tuple(normalized.split("/"))
    return parts if all(map(_safe_segment, parts)) else None


def get_windows_powershell_transcript_policy() -> WindowsPowerShellTranscriptPolicy:
    if not IS_WINDOWS or winreg is None:
        return WindowsPowerShellTranscriptPolicy()
    key_read = int(getattr(winreg, "KEY_READ", 0x20019))
    views = (int(getattr(winreg, "KEY_WOW64_64KEY", 0x0100)), int(getattr(winreg, "KEY_WOW64_32KEY", 0x0200)))
    hives = (int(getattr(winreg, "HKEY_LOCAL_MACHINE", 0x80000002)), int(getattr(winreg, "HKEY_CURRENT_USER", 0x80000001)))
    found: dict[tuple[str, ...], tuple[str, ...]] = {}
    for hive in hives:
        for view in views:
            access = key_read | view
            for subkey in _REGISTRY_SUBKEYS:
                try:
                    key = winreg.OpenKey(hive, subkey, 0, access)
                except (OSError, KeyError, TypeError, ValueError):
                    continue
                try:
                    try:
                        result = winreg.QueryValueEx(key, "EnableTranscripting")
                        enable = result[0] if isinstance(result, tuple) else result
                    except (OSError, KeyError, TypeError, ValueError):
                        enable = None
                    if not isinstance(enable, int) or isinstance(enable, bool) or enable != 1:
                        continue
                    try:
                        result = winreg.QueryValueEx(key, "OutputDirectory")
                        raw_output = result[0] if isinstance(result, tuple) else result
                    except (FileNotFoundError, KeyError):
                        raw_output = None
                    except (OSError, TypeError, ValueError):
                        continue
                    normalized = _normalize_output_directory(raw_output)
                    if normalized is None:
                        continue
                    found.setdefault(tuple(part.casefold() for part in normalized), normalized)
                finally:
                    try:
                        winreg.CloseKey(key)
                    except (OSError, AttributeError, KeyError, TypeError, ValueError):
                        pass
    return WindowsPowerShellTranscriptPolicy(bool(found), tuple(found.values()))


def is_windows_powershell_transcript_rel(rel: str, policy: WindowsPowerShellTranscriptPolicy) -> bool:
    if not policy.enabled or not isinstance(rel, str) or rel != rel.strip():
        return False
    parts = tuple(rel.replace("\\", "/").split("/"))
    if not all(map(_safe_segment, parts)):
        return False
    directory, filename = parts[:-1], parts[-1]
    if ".." in filename or not _TRANSCRIPT_RE.fullmatch(filename):
        return False
    folded_dir = tuple(part.casefold() for part in directory)
    for raw_out in policy.relative_output_dirs:
        out = (raw_out,) if isinstance(raw_out, str) else tuple(raw_out)
        if not out:
            if not directory or _DATE_RE.fullmatch(directory[-1]):
                return True
            continue
        folded_out = tuple(part.casefold() for part in out)
        size = len(folded_out)
        if len(folded_dir) >= size and folded_dir[-size:] == folded_out:
            return True
        if len(folded_dir) >= size + 1 and _DATE_RE.fullmatch(directory[-1]) and folded_dir[-size - 1 : -1] == folded_out:
            return True
    return False


def is_windows_powershell_transcript_header(raw: bytes, *, truncated: bool = False) -> bool:
    if not isinstance(raw, (bytes, bytearray)):
        return False
    data = bytes(raw)
    if b"\x00" in data:
        return False
    data = data[:_HEADER_LIMIT].removeprefix(b"\xef\xbb\xbf")
    raw_lines = data.split(b"\n")
    if len(raw_lines) < 8:
        return False
    header = [(line[:-1] if line.endswith(b"\r") else line).decode("utf-8", errors="replace") for line in raw_lines[:8]]
    if header[0] != _SEPARATOR or header[1] not in ("Windows PowerShell transcript start", "PowerShell transcript start"):
        return False
    if not _START_RE.fullmatch(header[2]) or any(not header[index + 3].startswith(prefix) for index, prefix in enumerate(("Username:", "RunAs User:", "Configuration Name:", "Machine:", "Host Application:"))):
        return False
    # Only an unfinished Host Application line in a full buffer can hide the tail.
    if truncated and len(raw) >= _HEADER_LIMIT and len(raw_lines) == 8:
        return True
    tail = [(line[:-1] if line.endswith(b"\r") else line).decode("utf-8", errors="replace") for line in raw_lines[8:]]
    process_idx = next((index for index, line in enumerate(tail) if _PID_RE.fullmatch(line)), None)
    if process_idx is None:
        return False
    version_idx = next((index for index in range(process_idx + 1, len(tail)) if tail[index].startswith("PSVersion:")), None)
    return version_idx is not None and any(line == _SEPARATOR for line in tail[version_idx + 1 :])


def _git_z_values(work: Path, args: list[str]) -> list[str] | None:
    try:
        result = _run_git(work, args)
    except (OSError, subprocess.SubprocessError):
        return None
    return [part for part in (result.stdout or "").split("\x00") if part] if result.returncode == 0 else None


def _candidates(ws: Any, work: Path, policy: WindowsPowerShellTranscriptPolicy) -> list[str]:
    if ws.mode == "git_worktree":
        base_commit = getattr(ws, "base_commit", None)
        if not base_commit:
            return []
        status = _git_z_values(work, ["-c", "core.quotePath=false", "status", "--porcelain=v1", "-z", "-uall", "--no-renames"])
        if status is None:
            return []
        untracked = []
        for record in status:
            if record.startswith("?? "):
                rel = record[3:].replace("\\", "/")
                if is_windows_powershell_transcript_rel(rel, policy):
                    untracked.append(rel)
        if not untracked:
            return []
        indexed = _git_z_values(work, ["--literal-pathspecs", "-c", "core.ignorecase=true", "ls-files", "-z"])
        tree = _git_z_values(work, ["--literal-pathspecs", "-c", "core.ignorecase=true", "ls-tree", "-r", "-z", str(base_commit)])
        if indexed is None or tree is None:
            return []
        indexed_cf = {entry.replace("\\", "/").casefold() for entry in indexed}
        tree_cf = {path.replace("\\", "/").casefold() for entry in tree if (path := entry.partition("\t")[2])}
        return [rel for rel in untracked if rel.casefold() not in indexed_cf and rel.casefold() not in tree_cf]
    elif ws.mode == "dir_snapshot":
        return _snapshot_candidates(work, policy)
    else:
        return []


def _snapshot_candidates(work: Path, policy: WindowsPowerShellTranscriptPolicy) -> list[str]:
    candidates: list[str] = []
    stack: list[tuple[Path, str]] = [(work, "")]
    while stack:
        parent, prefix = stack.pop()
        try:
            with os.scandir(parent) as iterator:
                entries = list(iterator)
        except OSError:
            continue
        for entry in entries:
            rel = f"{prefix}/{entry.name}" if prefix else entry.name
            full = Path(entry.path)
            try:
                if not _safe_segment(entry.name) or is_reparse_or_symlink(full):
                    continue
                is_dir = entry.is_dir(follow_symlinks=False)
                is_file = not is_dir and entry.is_file(follow_symlinks=False)
            except OSError:
                continue
            if is_dir:
                stack.append((full, rel))
            elif is_file and is_windows_powershell_transcript_rel(rel.replace("\\", "/"), policy):
                candidates.append(rel.replace("\\", "/"))
    return candidates


def _is_baseline_path(ws: Any, rel: str) -> bool:
    norm = rel.replace("\\", "/").lstrip("/")
    folded = norm.casefold()
    if any(str(key).replace("\\", "/").lstrip("/").casefold() == folded for key in (getattr(ws, "baseline_hashes", None) or {})):
        return True
    baseline_dir = getattr(ws, "baseline_dir", None)
    if baseline_dir is None:
        return False
    baseline_dir = Path(baseline_dir)
    if is_reparse_or_symlink(baseline_dir) or not baseline_dir.is_dir():
        return True
    for probe in (norm, folded):
        target = resolve_inside(baseline_dir, probe)
        if target is not None and os.path.lexists(target):
            return True
    current = baseline_dir
    for part in norm.split("/"):
        try:
            with os.scandir(current) as iterator:
                match = next((item for item in iterator if item.name.casefold() == part.casefold()), None)
        except OSError:
            return True
        if match is None:
            return False
        current = Path(match.path)
        if is_reparse_or_symlink(current):
            return True
    return True


def _pin_windows_parents(parents: list[Path], root: str, releases: list[Callable[[], object]]) -> None:
    """Deny directory rename/delete while permitting file changes inside each directory."""
    if sys.platform != "win32":
        return
    import ctypes
    from ctypes import wintypes

    class FileInformation(ctypes.Structure):
        _fields_ = [
            ("attributes", wintypes.DWORD), ("times", wintypes.FILETIME * 3),
            ("volume", wintypes.DWORD), ("size", wintypes.DWORD * 2), ("links", wintypes.DWORD),
            ("index_high", wintypes.DWORD), ("index_low", wintypes.DWORD),
        ]

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    create = kernel.CreateFileW
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                       wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    create.restype = wintypes.HANDLE
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel.GetFileInformationByHandle.argtypes = [wintypes.HANDLE, ctypes.POINTER(FileInformation)]
    kernel.GetFinalPathNameByHandleW.argtypes = [wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD]
    kernel.GetFinalPathNameByHandleW.restype = wintypes.DWORD
    final = ctypes.create_unicode_buffer(32768)
    expected = root
    for directory in parents:
        if directory != parents[0]:
            expected = os.path.join(expected, os.path.normcase(directory.name))
        # LIST_DIRECTORY | READ_ATTRIBUTES, SHARE_READ | SHARE_WRITE, OPEN_EXISTING,
        # BACKUP_SEMANTICS | OPEN_REPARSE_POINT. Never share DELETE on a pinned directory.
        handle = wintypes.HANDLE(create(str(directory), 0x81, 0x3, None, 3, 0x02200000, None))
        if not handle.value or handle.value == wintypes.HANDLE(-1).value:
            raise ctypes.WinError(ctypes.get_last_error())
        releases.append(partial(kernel.CloseHandle, handle))
        info = FileInformation()
        if not kernel.GetFileInformationByHandle(handle, ctypes.byref(info)):
            raise ctypes.WinError(ctypes.get_last_error())
        entry = os.lstat(directory)
        length = kernel.GetFinalPathNameByHandleW(handle, final, len(final), 0)
        if (
            not info.attributes & stat.FILE_ATTRIBUTE_DIRECTORY or not stat.S_ISDIR(entry.st_mode)
            or (info.attributes | entry.st_file_attributes) & stat.FILE_ATTRIBUTE_REPARSE_POINT
            or info.volume != (entry.st_dev & 0xFFFFFFFF)
            or (info.index_high << 32 | info.index_low) != entry.st_ino
            or not 0 < length < len(final) or os.path.normcase(_strip_extended_fs_prefix(final.value)) != expected
        ):
            raise OSError(f"Unverified transcript directory: {directory}")


def _safe_chain(chain: list[Path]) -> bool:
    root, path = chain[0], chain[-1]
    return (resolve_inside(root, path.relative_to(root).as_posix()) == path
            and not any(is_reparse_or_symlink(entry) for entry in chain))


def _unlink_transcript(chain: list[Path], root: str, parts: tuple[str, ...]) -> bool:
    path = chain[-1]
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    try:
        fd = os.open(path, flags)
    except OSError:
        return False
    try:
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                return False
            if IS_WINDOWS:
                candidate = os.path.normcase(_strip_extended_fs_prefix(_win32_final_path_for_fd(fd) or ""))
                if (
                    candidate != os.path.normcase(os.path.join(root, *parts))
                    or candidate == root or os.path.commonpath([root, candidate]) != root
                    or not os.path.samestat(st, os.lstat(path))
                ):
                    return False
            raw = os.read(fd, _HEADER_LIMIT + 1)
            truncated = len(raw) > _HEADER_LIMIT
            if not is_windows_powershell_transcript_header(raw[:_HEADER_LIMIT] if truncated else raw, truncated=truncated):
                return False
        except OSError:
            return False
    finally:
        try:
            os.close(fd)
        except OSError:
            pass
    retries = _UNLINK_RETRIES if IS_WINDOWS else 0
    for attempt in range(retries + 1):
        try:
            if not _safe_chain(chain):
                return False
            current_stat = os.lstat(path)
            if not stat.S_ISREG(current_stat.st_mode) or not os.path.samestat(st, current_stat):
                return False
            os.unlink(path)
            return True
        except FileNotFoundError:
            return False
        except PermissionError:
            if not IS_WINDOWS or attempt >= retries:
                return False
            time.sleep(_UNLINK_DELAY_S)
        except OSError:
            return False
    return False


def _try_cleanup_candidate(work_dir: Path, rel: str) -> bool:
    parts = tuple(rel.replace("\\", "/").split("/"))
    if not all(map(_safe_segment, parts)):
        return False
    releases: list[Callable[[], object]] = []
    try:
        path = resolve_inside(work_dir, rel)
        if path is None or path != work_dir.joinpath(*parts):
            return False
        root = os.path.normcase(_strip_extended_fs_prefix(os.path.realpath(work_dir)))
        parents = list(reversed(path.parents[:len(parts)]))
        _pin_windows_parents(parents, root, releases)
        chain = [*parents, path]
        if not _safe_chain(chain) or not _unlink_transcript(chain, root, parts):
            return False
        while len(parents) > 1:
            current = parents[-1]
            if releases:
                release_current = releases.pop()
                release_current()
            try:
                if not _safe_chain(parents) or not stat.S_ISDIR(os.lstat(current).st_mode):
                    break
                current.rmdir()
            except OSError:
                break
            parents.pop()
        return True
    except (OSError, ValueError):
        return False
    finally:
        for release in reversed(releases):
            release()


def _clean_patterns(patterns: Iterable[str]) -> list[str]:
    cleaned = []
    for pattern in patterns:
        value = re.sub(r"^(?:\./|/)+", "", str(pattern).strip().replace("\\", "/"))
        if value:
            cleaned.append(value.rstrip("/") + "/" if value.endswith("/") else value)
    return cleaned


def cleanup_windows_powershell_transcripts(
    ws: Any,
    *,
    frozen_paths: Any = (),
    protected_paths: Any = (),
    exclude_paths: Any = (),
) -> list[str]:
    if not IS_WINDOWS or getattr(ws, "mode", None) == "direct" or getattr(ws, "readonly_manifest", None) is not None:
        return []
    work_dir, project_root = Path(ws.work_dir), Path(ws.project_root)
    if _same_or_contains_root(work_dir, project_root):
        return []
    try:
        policy = get_windows_powershell_transcript_policy()
        if not policy.enabled or not work_dir.is_dir() or is_reparse_or_symlink(work_dir):
            return []
        candidates = _candidates(ws, work_dir, policy)
    except Exception:
        return []
    if not candidates:
        return []
    frozen = _clean_patterns(frozen_paths)
    protected = _clean_patterns(protected_paths)
    excluded = _clean_patterns(exclude_paths)
    literals = {entry.rstrip("/").casefold() for entry in excluded}
    removed: list[str] = []
    for rel in sorted(set(candidates)):
        if not is_windows_powershell_transcript_rel(rel, policy):
            continue
        if rel.casefold() in literals or path_matches_any(rel, excluded):
            continue
        if frozen and path_matches_any(rel, frozen):
            continue
        if protected and path_matches_any(rel, protected, basename_fallback=True):
            continue
        try:
            if not _is_baseline_path(ws, rel) and _try_cleanup_candidate(work_dir, rel):
                removed.append(rel)
        except OSError:
            # Leave inaccessible candidates visible to the normal workspace observation.
            continue
    return removed
