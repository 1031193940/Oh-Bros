"""Descriptor-bound workspace reads shared by context packs and read-only views."""

from __future__ import annotations

import codecs
import hashlib
import os
import re
import stat
import sys
from collections.abc import Callable, Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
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


# ── Phase 2 R2-10: Unified cross-platform path policy, physical line table & dual-digest stable read ──

_WIN_RESERVED_DEVICE_NAMES = frozenset(
    {
        "con", "prn", "aux", "nul",
        *(f"com{i}" for i in range(1, 10)),
        *(f"lpt{i}" for i in range(1, 10)),
    }
)
_PHYSICAL_EOL_RE = re.compile(rb"\r\n|\n|\r")


@dataclass(frozen=True)
class PathPolicyOutcome:
    """Unified cross-surface path validation result (R2-10)."""

    rel_path: str | None
    allowed: bool
    isolated_backslash: bool = False
    reason: str = ""


def validate_index_rel_path(
    raw: str,
    *,
    is_windows: bool | None = None,
    is_secret_fn: Callable[[str], bool] | None = None,
) -> PathPolicyOutcome:
    """Validate a workspace-relative path uniformly across indexing, projection, protection, and evidence.

    - Rejects NUL, absolute paths, drive prefixes, UNC paths, ADS (`:`), `..`, reserved Windows
      device names, ignored directories, and secret filenames.
    - On POSIX (`not is_windows`), a literal backslash `\\` is NEVER folded to `/`: it is
      explicitly isolated (`allowed=False, isolated_backslash=True`) so callers mark
      `coverage="partial"` and forbid S8-A omission.
    """
    win = IS_WINDOWS if is_windows is None else bool(is_windows)
    text = str(raw)
    if not text or "\x00" in text:
        return PathPolicyOutcome(None, False, False, "empty_or_nul")
    if text.startswith(("/", "\\")) or text.startswith("\\\\"):
        return PathPolicyOutcome(None, False, False, "absolute_or_unc")
    if not win and "\\" in text:
        return PathPolicyOutcome(None, False, True, "posix_literal_backslash_isolated")
    if ":" in text:
        return PathPolicyOutcome(None, False, False, "drive_or_ads_colon")

    norm = text.replace("\\", "/") if win else text
    while norm.startswith("./"):
        norm = norm[2:]
    norm = norm.rstrip("/")
    if not norm:
        return PathPolicyOutcome(None, False, False, "empty_after_norm")
    parts = norm.split("/")
    for part in parts:
        if part in ("", ".", ".."):
            return PathPolicyOutcome(None, False, False, "dot_or_empty_component")
        base_stem = part.split(".", 1)[0].rstrip(" ").lower()
        if base_stem in _WIN_RESERVED_DEVICE_NAMES:
            return PathPolicyOutcome(None, False, False, "reserved_device_name")
        if win and part[-1] in (" ", "."):
            return PathPolicyOutcome(None, False, False, "windows_trailing_dot_or_space")
    if _is_ignored_or_secret(parts, is_secret_fn=is_secret_fn):
        return PathPolicyOutcome(None, False, False, "ignored_or_secret")
    return PathPolicyOutcome(norm, True, False, "")


@dataclass(frozen=True)
class PhysicalLineTable:
    """1-based physical line table splitting strictly on `\\r\\n`, `\\n`, or `\\r` (never \\f/\\v/\\u2028)."""

    line_starts: tuple[int, ...]
    line_ends: tuple[int, ...]
    total_bytes: int

    @property
    def line_count(self) -> int:
        return len(self.line_starts)

    def byte_span(self, start_line: int, end_line: int) -> tuple[int, int]:
        if self.line_count == 0:
            return 0, 0
        lo = max(1, min(int(start_line), self.line_count))
        hi = max(lo, min(int(end_line), self.line_count))
        return self.line_starts[lo - 1], self.line_ends[hi - 1]


def build_physical_line_table(raw: bytes) -> PhysicalLineTable:
    """Build exact 1-based physical line byte offsets (`[start, end)` per line) from raw bytes."""
    total = len(raw)
    if total == 0:
        return PhysicalLineTable((), (), 0)
    starts: list[int] = []
    ends: list[int] = []
    pos = 0
    for match in _PHYSICAL_EOL_RE.finditer(raw):
        starts.append(pos)
        ends.append(match.end())
        pos = match.end()
    if pos < total:
        starts.append(pos)
        ends.append(total)
    return PhysicalLineTable(tuple(starts), tuple(ends), total)


def normalize_physical_lf(raw: bytes) -> str:
    """Decode UTF-8 (replacement on invalid sequences) and normalize physical `\\r\\n`/`\\r` to `\\n`."""
    lf_bytes = raw.replace(b"\r\n", b"\n").replace(b"\r", b"\n")
    return lf_bytes.decode("utf-8", errors="replace")


def slice_physical_lines(raw: bytes, table: PhysicalLineTable, start_line: int, end_line: int) -> bytes:
    lo, hi = table.byte_span(start_line, end_line)
    return raw[lo:hi]


@dataclass(frozen=True)
class StableReadResult:
    """Tear-free file read carrying separated `raw_sha256` (exact disk bytes) and `rendered_sha256` (LF UTF-8)."""

    rel_path: str
    raw_bytes: bytes
    rendered_text: str
    raw_sha256: str
    rendered_sha256: str
    line_table: PhysicalLineTable
    size: int
    mtime_ns: int
    ctime_ns: int
    unstable_source: bool = False
    oversized: bool = False


def read_file_stable_dual_digest(
    work_dir: Path,
    work_resolved: Path,
    rel: str,
    *,
    max_bytes: int | None = None,
    require_single_link: bool = True,
    max_retries: int = 2,
    strict_utf8_no_nul: bool = False,
    report_oversized: bool = False,
    is_link_fn: Callable[[Path], bool] | None = None,
    final_path_fn: Callable[[int], str | None] | None = None,
    is_secret_fn: Callable[[str], bool] | None = None,
) -> StableReadResult | None:
    """Descriptor-bound tear-free file read with pre/post `fstat` verification and dual SHA-256 digests.

    Returns:
    - None for unsafe paths, missing files, rejected text, or overflow unless explicitly reported.
    - A metadata-only result with oversized=True for reported overflow.
    - `StableReadResult(..., unstable_source=True)` if file metadata drifted across all `max_retries + 1` attempts;
    - `StableReadResult(..., unstable_source=False)` on verified stable read.
    """
    return _read_stable(
        work_dir, work_resolved, rel, limit=_MAX_FILE_BYTES if max_bytes is None else max_bytes,
        require_single_link=require_single_link, max_retries=max_retries, is_link_fn=is_link_fn,
        final_path_fn=final_path_fn, is_secret_fn=is_secret_fn, strict_utf8_no_nul=strict_utf8_no_nul,
        report_oversized=report_oversized, preview=False,
    )


def read_file_stable_oversized_preview(
    work_dir: Path,
    work_resolved: Path,
    rel: str,
    *,
    max_preview_bytes: int = _MAX_FILE_BYTES,
    require_single_link: bool = True,
    max_retries: int = 2,
    is_link_fn: Callable[[Path], bool] | None = None,
    final_path_fn: Callable[[int], str | None] | None = None,
    is_secret_fn: Callable[[str], bool] | None = None,
) -> StableReadResult | None:
    """Hash and validate the entire file. Only the preview is rendered and line-indexed."""
    return _read_stable(
        work_dir, work_resolved, rel, limit=max(0, max_preview_bytes),
        require_single_link=require_single_link, max_retries=max_retries, is_link_fn=is_link_fn,
        final_path_fn=final_path_fn, is_secret_fn=is_secret_fn, strict_utf8_no_nul=True,
        report_oversized=True, preview=True,
    )


def _stream_preview(fd: int, limit: int) -> tuple[bytes, int, str] | None:
    digest = hashlib.sha256()
    decoder = codecs.getincrementaldecoder("utf-8")("strict")
    preview = bytearray()
    total = 0
    while chunk := os.read(fd, 65536):
        if b"\x00" in chunk:
            return None
        decoder.decode(chunk)
        digest.update(chunk)
        total += len(chunk)
        # A valid UTF-8 code point can extend at most three bytes past the cut.
        if len(preview) < limit + 3:
            preview.extend(chunk[:limit + 3 - len(preview)])
    decoder.decode(b"", final=True)
    while limit < len(preview) and (preview[limit] & 0xC0) == 0x80:
        limit += 1
    return bytes(preview[:limit]), total, digest.hexdigest()


def _read_stable(
    work_dir: Path, work_resolved: Path, rel: str, *, limit: int, require_single_link: bool,
    max_retries: int, is_link_fn: Callable[[Path], bool] | None, final_path_fn: Callable[[int], str | None] | None,
    is_secret_fn: Callable[[str], bool] | None, strict_utf8_no_nul: bool, report_oversized: bool, preview: bool,
) -> StableReadResult | None:
    outcome = validate_index_rel_path(rel, is_secret_fn=is_secret_fn)
    if not outcome.allowed or outcome.rel_path is None:
        return None
    norm_rel = outcome.rel_path
    last_st: os.stat_result | None = None
    for _ in range(max(0, int(max_retries)) + 1):
        try:
            with _open_file_fd_safe(
                work_dir,
                work_resolved,
                norm_rel,
                require_single_link=require_single_link,
                is_link_fn=is_link_fn,
                final_path_fn=final_path_fn,
                is_secret_fn=is_secret_fn,
            ) as fd:
                if fd is None:
                    return None
                before = os.fstat(fd)
                last_st = before
                if preview:
                    streamed = _stream_preview(fd, limit)
                    if streamed is None:
                        return None
                    data, total, raw_sha = streamed
                else:
                    if before.st_size > limit:
                        if not report_oversized:
                            return None
                        return StableReadResult(
                            rel_path=norm_rel, raw_bytes=b"", rendered_text="", raw_sha256="", rendered_sha256="",
                            line_table=PhysicalLineTable((), (), 0), size=before.st_size,
                            mtime_ns=before.st_mtime_ns, ctime_ns=before.st_ctime_ns, oversized=True,
                        )
                    data = _read_fd_bounded(fd, limit, reject_overflow=False)
                    total = len(data)
                after = os.fstat(fd)
                last_st = after
                stable = (
                    before.st_dev == after.st_dev
                    and before.st_ino == after.st_ino
                    and before.st_size == after.st_size
                    and before.st_mtime_ns == after.st_mtime_ns
                    and before.st_ctime_ns == after.st_ctime_ns
                    and total == after.st_size
                )
                if stable:
                    if not preview:
                        if strict_utf8_no_nul:
                            if b"\x00" in data:
                                return None
                            data.decode("utf-8", "strict")
                        raw_sha = hashlib.sha256(data).hexdigest()
                    rendered = normalize_physical_lf(data)
                    ren_sha = hashlib.sha256(rendered.encode("utf-8")).hexdigest()
                    table = build_physical_line_table(data)
                    return StableReadResult(
                        rel_path=norm_rel,
                        raw_bytes=data,
                        rendered_text=rendered,
                        raw_sha256=raw_sha,
                        rendered_sha256=ren_sha,
                        line_table=table,
                        size=after.st_size,
                        mtime_ns=after.st_mtime_ns,
                        ctime_ns=after.st_ctime_ns,
                        unstable_source=False,
                        oversized=preview,
                    )
        except (OSError, UnicodeDecodeError):
            return None

    return StableReadResult(
        rel_path=norm_rel,
        raw_bytes=b"",
        rendered_text="",
        raw_sha256="",
        rendered_sha256="",
        line_table=PhysicalLineTable((), (), 0),
        size=last_st.st_size if last_st is not None else 0,
        mtime_ns=last_st.st_mtime_ns if last_st is not None else 0,
        ctime_ns=last_st.st_ctime_ns if last_st is not None else 0,
        unstable_source=True,
        oversized=preview,
    )
