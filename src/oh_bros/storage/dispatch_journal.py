"""Host-private append-only dispatch journal (`<run_dir>/dispatch_journal.jsonl`).

Records authoritative host dispatch intent, delivery confirmation, proven
pre-dispatch aborts, and unresolved `unknown` outcomes without modifying the
frozen SQLite Ledger schema (`SCHEMA_VERSION = 7`).
"""

from __future__ import annotations

import json
import os
import stat
import sys
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DISPATCH_JOURNAL_FILENAME = "dispatch_journal.jsonl"
_DISPATCH_JOURNAL_LOCK_NAME = "dispatch_journal.lock"
VALID_DISPATCH_STATES = frozenset({"intent", "sent", "pre_dispatch_abort", "unknown"})
_TERMINAL_STATES = frozenset({"sent", "pre_dispatch_abort", "unknown"})
_MAX_JOURNAL_BYTES = 16 * 1024 * 1024
_LOCK_TIMEOUT_S = 5.0


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _is_link(path: Path) -> bool:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        return True
    return stat.S_ISLNK(info.st_mode) or bool(
        getattr(info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    )


def dispatch_journal_path(run_dir: Path) -> Path:
    return Path(run_dir) / DISPATCH_JOURNAL_FILENAME


def _lock_path(run_dir: Path) -> Path:
    return Path(run_dir) / _DISPATCH_JOURNAL_LOCK_NAME


@contextmanager
def _journal_lock(run_dir: Path, *, timeout_s: float = _LOCK_TIMEOUT_S) -> Iterator[None]:
    """Cross-process exclusive sidecar lock protecting journal append and sequence monotonicity."""
    run_path = Path(run_dir)
    if _is_link(run_path):
        raise OSError(f"Refusing to lock linked run_dir: {run_path}")
    run_path.mkdir(parents=True, exist_ok=True)
    lpath = _lock_path(run_path)
    if _is_link(lpath):
        raise OSError(f"Refusing to open linked dispatch journal lock: {lpath}")
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    fd = os.open(lpath, flags, 0o600)
    try:
        with os.fdopen(fd, "r+b") as lock_file:
            fd = -1
            if sys.platform == "win32":
                import msvcrt

                lock_file.seek(0)
                if lock_file.read(1) == b"":
                    lock_file.write(b"\x00")
                    lock_file.flush()

                def _try_lock() -> None:
                    lock_file.seek(0)
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)

                def _unlock() -> None:
                    try:
                        lock_file.seek(0)
                        msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
                    except OSError:
                        pass
            else:
                import fcntl

                def _try_lock() -> None:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

                def _unlock() -> None:
                    try:
                        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
                    except OSError:
                        pass

            deadline = time.monotonic() + max(0.05, float(timeout_s))
            while True:
                try:
                    _try_lock()
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"Timed out acquiring dispatch journal lock: {lpath}")
                    time.sleep(0.005)
            try:
                yield
            finally:
                _unlock()
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass


def _is_valid_entry(entry: Any) -> bool:
    if not isinstance(entry, dict):
        return False
    if entry.get("state") not in VALID_DISPATCH_STATES:
        return False
    if not isinstance(entry.get("dispatch_id"), str) or not entry["dispatch_id"].strip():
        return False
    if not isinstance(entry.get("run_id"), str) or not entry["run_id"].strip():
        return False
    if not isinstance(entry.get("task_id"), str) or not entry["task_id"].strip():
        return False
    if type(entry.get("attempt")) is not int or entry["attempt"] < 0:
        return False
    if type(entry.get("round_id")) is not int or entry["round_id"] < 0:
        return False
    if type(entry.get("sequence")) is not int or entry["sequence"] < 1:
        return False
    for key in ("transport", "phase_id", "timestamp", "payload_digest", "receipt_digest", "reason"):
        if not isinstance(entry.get(key), str):
            return False
    return True


def _read_entries_unlocked(
    path: Path, *, max_bytes: int = _MAX_JOURNAL_BYTES
) -> tuple[list[dict[str, Any]], int, int]:
    """Return `(entries, max_sequence, corrupt_lines)`. Fails closed on link paths."""
    if _is_link(path.parent) or _is_link(path):
        raise OSError(f"Refusing to read linked dispatch journal: {path}")
    if not path.exists():
        return [], 0, 0
    if not path.is_file():
        raise OSError(f"Dispatch journal is not a regular file: {path}")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    entries: list[dict[str, Any]] = []
    max_seq = 0
    corrupt = 0
    with os.fdopen(os.open(path, flags), "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise OSError(f"Unsafe dispatch journal file mode/links: {path}")
        remaining = max_bytes
        while remaining > 0:
            line = stream.readline(remaining + 1)
            if not line:
                break
            if len(line) > remaining:
                corrupt += 1
                break
            remaining -= len(line)
            stripped = line.strip()
            if not stripped:
                continue
            try:
                parsed = json.loads(stripped.decode("utf-8"))
            except (UnicodeDecodeError, ValueError, RecursionError):
                corrupt += 1
                continue
            if not _is_valid_entry(parsed):
                corrupt += 1
                continue
            seq = int(parsed["sequence"])
            if seq <= max_seq:
                corrupt += 1
            else:
                max_seq = seq
            entries.append(parsed)
    return entries, max_seq, corrupt


def read_dispatch_journal(run_dir: Path) -> tuple[list[dict[str, Any]], int]:
    """Read `(entries, corrupt_line_count)` from `<run_dir>/dispatch_journal.jsonl`."""
    path = dispatch_journal_path(run_dir)
    entries, _, corrupt = _read_entries_unlocked(path)
    return entries, corrupt


def new_dispatch_id(*, task_id: str, attempt: int, round_id: int = 0) -> str:
    return f"dsp-{task_id}-a{attempt}-r{round_id}-{uuid.uuid4().hex[:10]}"


def append_dispatch_event(
    run_dir: Path,
    *,
    run_id: str,
    task_id: str,
    attempt: int,
    state: str,
    dispatch_id: str | None = None,
    round_id: int = 0,
    transport: str = "",
    phase_id: str = "",
    payload_digest: str = "",
    receipt_digest: str = "",
    reason: str = "",
    timestamp: str | None = None,
) -> dict[str, Any]:
    """Atomically append one monotonic dispatch event with fsync under cross-process lock."""
    if state not in VALID_DISPATCH_STATES:
        raise ValueError(f"Invalid dispatch state: {state!r}")
    if not run_id.strip() or not task_id.strip():
        raise ValueError("run_id and task_id must be non-empty strings")
    if type(attempt) is not int or attempt < 0:
        raise ValueError("attempt must be a non-negative integer")
    if type(round_id) is not int or round_id < 0:
        raise ValueError("round_id must be a non-negative integer")

    run_path = Path(run_dir)
    path = dispatch_journal_path(run_path)
    resolved_dispatch_id = (dispatch_id or "").strip() or new_dispatch_id(
        task_id=task_id, attempt=attempt, round_id=round_id
    )
    with _journal_lock(run_path):
        if _is_link(run_path) or _is_link(path):
            raise OSError(f"Refusing to append to linked dispatch journal: {path}")
        _, max_seq, _ = _read_entries_unlocked(path)
        entry: dict[str, Any] = {
            "dispatch_id": resolved_dispatch_id,
            "run_id": run_id.strip(),
            "task_id": task_id.strip(),
            "attempt": attempt,
            "round_id": round_id,
            "transport": str(transport or ""),
            "phase_id": str(phase_id or ""),
            "state": state,
            "sequence": max_seq + 1,
            "timestamp": timestamp or _utc_now_iso(),
            "payload_digest": str(payload_digest or ""),
            "receipt_digest": str(receipt_digest or ""),
            "reason": str(reason or ""),
        }
        encoded = (json.dumps(entry, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n").encode(
            "utf-8"
        )
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
        fd = os.open(path, flags, 0o600)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise OSError(f"Unsafe dispatch journal file mode/links: {path}")
            with os.fdopen(fd, "ab") as stream:
                fd = -1
                stream.write(encoded)
                stream.flush()
                try:
                    os.fsync(stream.fileno())
                except OSError:
                    pass
        finally:
            if fd >= 0:
                try:
                    os.close(fd)
                except OSError:
                    pass
    return entry


def has_unresolved_unknown_dispatch(run_dir: Path, *, task_id: str | None = None) -> bool:
    """Return True when the journal contains any `unknown` dispatch state (optionally for one task)."""
    try:
        entries, corrupt = read_dispatch_journal(run_dir)
    except OSError:
        return True
    if corrupt > 0:
        return True
    for entry in entries:
        if task_id is not None and entry["task_id"] != task_id:
            continue
        if entry["state"] == "unknown":
            return True
    return False


def build_expected_dispatches(run_dir: Path) -> dict[str, Any]:
    """Build reconciled `ExpectedDispatch` summary from `<run_dir>/dispatch_journal.jsonl`.

    - Proven `pre_dispatch_abort` dispatches are excluded from the expected sent denominator.
    - Missing terminal state (dangling `intent`), conflicting terminal states, any `unknown`
      dispatch, or corrupt/non-monotonic journal lines set `certifiable = False`.
    """
    try:
        entries, corrupt = read_dispatch_journal(run_dir)
    except OSError as exc:
        return {
            "exists": False,
            "certifiable": False,
            "corrupt_lines": 1,
            "errors": [f"dispatch_journal_unreadable: {exc}"],
            "expected_sent": [],
            "aborted_pre_dispatch": [],
            "unresolved": [],
            "conflicting": [],
            "unknown": [],
        }

    if not entries and corrupt == 0:
        return {
            "exists": dispatch_journal_path(run_dir).exists(),
            "certifiable": True,
            "corrupt_lines": 0,
            "errors": [],
            "expected_sent": [],
            "aborted_pre_dispatch": [],
            "unresolved": [],
            "conflicting": [],
            "unknown": [],
        }

    grouped: dict[str, list[dict[str, Any]]] = {}
    for entry in entries:
        grouped.setdefault(entry["dispatch_id"], []).append(entry)

    expected_sent: list[dict[str, Any]] = []
    aborted_pre_dispatch: list[dict[str, Any]] = []
    unresolved: list[dict[str, Any]] = []
    conflicting: list[dict[str, Any]] = []
    unknown_list: list[dict[str, Any]] = []
    errors: list[str] = []

    if corrupt > 0:
        errors.append(f"corrupt_journal_lines:{corrupt}")

    for dispatch_id, events in grouped.items():
        terminals = [ev for ev in events if ev["state"] in _TERMINAL_STATES]
        terminal_states = {ev["state"] for ev in terminals}
        first = events[0]
        latest = events[-1]
        record = {
            "dispatch_id": dispatch_id,
            "run_id": first["run_id"],
            "task_id": first["task_id"],
            "attempt": first["attempt"],
            "round_id": first["round_id"],
            "transport": latest["transport"] or first["transport"],
            "phase_id": latest["phase_id"] or first["phase_id"],
            "payload_digest": latest["payload_digest"] or first["payload_digest"],
            "receipt_digest": latest["receipt_digest"] or first["receipt_digest"],
            "state": latest["state"],
            "reason": latest["reason"],
            "sequence": latest["sequence"],
        }
        if len(terminal_states) > 1:
            conflicting.append(record)
            errors.append(f"conflicting_terminal_states:{dispatch_id}:{sorted(terminal_states)}")
        elif not terminal_states:
            unresolved.append(record)
            errors.append(f"missing_terminal_state:{dispatch_id}")
        elif "unknown" in terminal_states:
            unknown_list.append(record)
            errors.append(f"unknown_dispatch_state:{dispatch_id}")
        elif "pre_dispatch_abort" in terminal_states:
            aborted_pre_dispatch.append(record)
        else:
            expected_sent.append(record)

    certifiable = (
        corrupt == 0
        and not unresolved
        and not conflicting
        and not unknown_list
    )
    return {
        "exists": True,
        "certifiable": certifiable,
        "corrupt_lines": corrupt,
        "errors": errors,
        "expected_sent": expected_sent,
        "aborted_pre_dispatch": aborted_pre_dispatch,
        "unresolved": unresolved,
        "conflicting": conflicting,
        "unknown": unknown_list,
    }


__all__ = [
    "DISPATCH_JOURNAL_FILENAME",
    "VALID_DISPATCH_STATES",
    "append_dispatch_event",
    "build_expected_dispatches",
    "dispatch_journal_path",
    "has_unresolved_unknown_dispatch",
    "new_dispatch_id",
    "read_dispatch_journal",
]
