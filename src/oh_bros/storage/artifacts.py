"""Artifact read/write helpers with strict UTF-8 pagination.

`cap_mcp_json` keeps the host-facing 4 KiB envelope for discovery/status/prepare/decide.
`oh_bros_artifact` uses the wider, separately-bounded `ARTIFACT_MAX_BYTES` envelope so a normal
report fits in one host turn instead of being split across many 2.8 KiB pages.
"""

from __future__ import annotations

import codecs
import hashlib
import json
import os
import uuid
from pathlib import Path
from typing import Any

MCP_MAX_BYTES = 4096
# Artifact pagination has its own envelope; MCP_MAX_BYTES remains the strict cap for every other tool.
ARTIFACT_MAX_BYTES = 16_384
# Content-byte ceiling below ARTIFACT_MAX_BYTES, leaving room for JSON metadata/escaping.
ARTIFACT_SAFE_MAX_BYTES = 14_800
ARTIFACT_PAGE_JSON_BYTES = ARTIFACT_MAX_BYTES

# List-valued keys that may be progressively trimmed to honour the byte cap. `assumptions` is
# first: non-blocking reversible assumptions must be shed before tasks/decisions are touched.
_TRIMMABLE_KEYS = (
    "disabled_breakers",
    "assumptions",
    "agents",
    "tasks",
    "ready_tasks",
    "review_pending",
    "active_breakers",
    "pending_human_decisions",
    "runs",
    "items",
    "candidates",
    "findings",
)
# Reference fields that must survive even the last-resort envelope (they point to the full data on disk).
_PRESERVED_REF_KEYS = (
    "error",
    "run_id",
    "task_id",
    "plan_ref",
    "conflict_pack_ref",
    "mission_ref",
    "roster_ref",
    "handoff_ref",
    "blind_review_pack",
)


_SENSITIVE_SUFFIXES = (".sqlite", ".sqlite-wal", ".sqlite-shm", ".sqlite-journal", ".db", ".db-wal", ".db-shm", ".db-journal")
_SENSITIVE_NAMES = frozenset(
    {
        "oh_bros.db",
        "oh_bros.db-wal",
        "oh_bros.db-shm",
        "oh-bros.sqlite",
        "oh-bros.sqlite-wal",
        "oh-bros.sqlite-shm",
        "dsh_overlay.yml",
        "dsh_probe_overlay.yml",
        "dsh_calibrate_overlay.yml",
    }
)


def is_sensitive_artifact(target: Path) -> bool:
    name = target.name.lower()
    if name in _SENSITIVE_NAMES or name.endswith(_SENSITIVE_SUFFIXES):
        return True
    return "overlay" in name and name.endswith((".yml", ".yaml"))


_SECRET_SNAPSHOT_DIRS = ("baseline_snapshot", "rollback_backup")


def is_secret_bearing_artifact(target: Path, runs_root: Path) -> bool:
    """Project-copy directories may hold raw user files; `.env*`/`.envrc` are never readable anywhere."""
    if target.name.lower().startswith(".env"):
        return True
    try:
        parts = [p.lower() for p in target.relative_to(runs_root).parts]
    except ValueError:
        return True
    # `.baseline_snapshot.<pid>.<rand>.tmp` staging dirs are covered too.
    return any(
        part == d or (part.startswith(f".{d}.") and part.endswith(".tmp"))
        for part in parts
        for d in _SECRET_SNAPSHOT_DIRS
    )


def _unique_tmp(path: Path) -> Path:
    return path.with_name(f"{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")


def write_bytes_atomic(path: Path, data: bytes) -> Path:
    """Atomically replace `path` with exact `data` bytes (unique temp file, no newline translation)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = _unique_tmp(path)
    try:
        with tmp.open("wb") as fh:
            fh.write(data)
            fh.flush()
            try:
                os.fsync(fh.fileno())
            except OSError:
                pass
        tmp.replace(path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass
    return path


def write_text_atomic(path: Path, text: str) -> Path:
    """Atomically write UTF-8 text byte-exactly (LF is NEVER translated to CRLF on Windows)."""
    return write_bytes_atomic(path, text.encode("utf-8", errors="replace"))


def _dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=str)


def _nbytes(text: str) -> int:
    return len(text.encode("utf-8", errors="replace"))


def read_artifact_slice(
    path: Path,
    *,
    offset: int = 0,
    limit: int = 12_000,
    max_json_bytes: int = ARTIFACT_PAGE_JSON_BYTES,
    expected_sha256: str | None = None,
) -> dict[str, Any]:
    """Read a bounded UTF-8 slice from an artifact file.

    The byte slice is shrunk until `{"ok": true, **slice}` serializes within `max_json_bytes`, so JSON-escape-heavy
    content (quotes, backslashes, control chars) still yields a real page with an accurate `next_offset`.
    """
    safe_limit = max(64, min(limit, ARTIFACT_SAFE_MAX_BYTES))
    safe_offset = max(0, offset)
    if not path.exists() or not path.is_file():
        return {
            "exists": False,
            "path": str(path),
            "offset": safe_offset,
            "total_bytes": 0,
            "content": "",
            "has_more": False,
        }
    actual = None
    if expected_sha256:
        # Capture the page from the very bytes hashed, even if the artifact is replaced mid-read.
        expected = expected_sha256.strip().lower()
        digest = hashlib.sha256()
        total, raw = 0, b""
        with path.open("rb") as fh:
            while block := fh.read(64 * 1024):
                digest.update(block)
                start = max(0, safe_offset - total)
                if start < len(block) and len(raw) < safe_limit:
                    raw += block[start : start + safe_limit - len(raw)]
                total += len(block)
        actual = digest.hexdigest().strip().lower()
        if actual != expected:
            return {
                "exists": True, "path": str(path), "offset": safe_offset, "bytes_read": 0,
                "total_bytes": total, "has_more": False, "next_offset": None, "content": "",
                "stale_artifact": True, "expected_sha256": expected, "actual_sha256": actual,
            }
    else:
        total = path.stat().st_size
        with path.open("rb") as fh:
            fh.seek(safe_offset)
            raw = fh.read(safe_limit)

    def build(n: int, *, force_byte: bool = False) -> dict[str, Any]:
        chunk = raw[:n]
        # Non-final UTF-8 decoding leaves up to three incomplete suffix bytes for the next page.
        final = force_byte or safe_offset + n >= total
        lossy = False
        try:
            content, consumed = codecs.utf_8_decode(chunk, "strict", final)
        except UnicodeDecodeError:
            content, consumed = codecs.utf_8_decode(chunk, "replace", final)
            lossy = True
        end = safe_offset + consumed
        more = end < total
        return {
            "exists": True,
            "path": str(path),
            "offset": safe_offset,
            "bytes_read": consumed,
            "total_bytes": total,
            "has_more": more,
            "next_offset": end if more else None,
            "content": content,
            **({"sha256": actual} if actual else {}),
            **({"encoding_lossy": True} if lossy else {}),
        }

    def fits(page: dict[str, Any]) -> bool:
        return _nbytes(_dumps({"ok": True, **page})) <= max_json_bytes

    best = build(len(raw))
    if raw and not best["bytes_read"]:  # Short read after stat, with only a partial character.
        return build(1, force_byte=True)
    if fits(best) or len(raw) <= 1:
        return best
    lo, hi = 1, len(raw) - 1
    # Keep the one-byte progress fallback only if no complete character fits.
    best = build(1, force_byte=True)
    while lo <= hi:
        mid = (lo + hi) // 2
        page = build(mid)
        if not page["bytes_read"]:
            lo = mid + 1
        elif fits(page):
            best = page
            lo = mid + 1
        else:
            hi = mid - 1
    return best


def _sanitize_surrogates(obj: Any) -> Any:
    """Recursively replace lone UTF-16 surrogates so strict UTF-8 encoding never raises."""
    if isinstance(obj, str):
        try:
            obj.encode("utf-8")
            return obj
        except UnicodeEncodeError:
            return obj.encode("utf-8", errors="replace").decode("utf-8")
    if isinstance(obj, dict):
        return {_sanitize_surrogates(k) if isinstance(k, str) else k: _sanitize_surrogates(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_sanitize_surrogates(v) for v in obj]
    return obj


def _fits(obj: Any, max_bytes: int) -> tuple[bool, str]:
    s = _dumps(obj)
    return len(s.encode("utf-8")) <= max_bytes, s


def cap_mcp_json(
    payload: dict[str, Any], max_bytes: int = MCP_MAX_BYTES, *, trim_tasks_from_front: bool | None = None
) -> str:
    """Serialize JSON and strictly enforce UTF-8 byte cap (default 4 KiB)."""
    serialized = _dumps(payload)
    try:
        encoded_len = len(serialized.encode("utf-8"))
    except UnicodeEncodeError:
        payload = _sanitize_surrogates(payload)
        serialized = _dumps(payload)
        encoded_len = len(serialized.encode("utf-8"))
    if encoded_len <= max_bytes:
        return serialized

    # Progressive trimming if oversized
    trimmed = dict(payload)
    trimmed["_truncated"] = True
    keep_focus_head = trim_tasks_from_front is False and payload.get("view") == "focus"
    # Run-scoped listings (`oh_bros_status(run_id)`) are chronological: keep the NEWEST tasks visible.
    if trim_tasks_from_front is None:
        trim_tasks_from_front = "run_id" in payload
    trimmed_counts: dict[str, int] = {}
    for key in _TRIMMABLE_KEYS:
        if not isinstance(trimmed.get(key), list):
            continue
        arr = list(trimmed[key])
        ok, _ = _fits(trimmed, max_bytes)
        while arr and not ok:
            if key == "tasks" and keep_focus_head and len(arr) == 1:
                break  # Shed ready IDs, breakers and excess decisions before the first blocker.
            if key == "tasks" and trim_tasks_from_front:
                arr.pop(0)
            else:
                arr.pop()
            trimmed[key] = arr
            trimmed_counts[key] = trimmed_counts.get(key, 0) + 1
            ok, _ = _fits(trimmed, max_bytes)
        if ok:
            break
    if trimmed_counts:
        trimmed["_trimmed_count"] = trimmed_counts
        ok, serialized = _fits(trimmed, max_bytes)
        if ok:
            return serialized
        trimmed.pop("_trimmed_count", None)
    ok, serialized = _fits(trimmed, max_bytes)
    if ok:
        return serialized

    # Last-resort compact envelope (re-measured until it is GUARANTEED to fit)
    summary = str(
        payload.get("summary")
        or payload.get("message")
        or "Output truncated to 4 KiB; use oh_bros_artifact to paginate."
    )[:800]
    fallback: dict[str, Any] = {"ok": payload.get("ok", True), "_truncated": True}
    for key in _PRESERVED_REF_KEYS:
        val = payload.get(key)
        if isinstance(val, (str, int, float, bool)) and val is not None:
            if key == "plan_ref" and isinstance(val, str):
                # `plan_ref` is the authoritative on-disk plan pointer: never truncate it, or the
                # caller can no longer recover the full DAG from a capped receipt.
                fallback[key] = val
            else:
                fallback[key] = val if not isinstance(val, str) else val[:600]
    fallback["summary"] = summary
    ok, serialized = _fits(fallback, max_bytes)
    if ok:
        return serialized

    # Binary-search the longest summary prefix that fits
    lo, hi, best = 0, len(summary), ""
    while lo <= hi:
        mid = (lo + hi) // 2
        fallback["summary"] = summary[:mid]
        if _fits(fallback, max_bytes)[0]:
            best = summary[:mid]
            lo = mid + 1
        else:
            hi = mid - 1
    fallback["summary"] = best
    ok, serialized = _fits(fallback, max_bytes)
    if ok:
        return serialized

    # Still too large (huge preserved refs): trim/drop `summary` FIRST, then `run_id`, and only
    # then the remaining refs. `plan_ref` is the authoritative on-disk pointer and is dropped
    # LAST, only when even `{"ok", "_truncated", "plan_ref"}` cannot fit the byte cap.
    fallback.pop("summary", None)
    ok, serialized = _fits(fallback, max_bytes)
    if ok:
        return serialized
    drop_order = [
        "run_id",
        *(
            key
            for key in reversed(_PRESERVED_REF_KEYS)
            if key not in ("run_id", "plan_ref")
        ),
    ]
    for key in drop_order:
        if key in fallback:
            fallback.pop(key)
            ok, serialized = _fits(fallback, max_bytes)
            if ok:
                return serialized
    if "plan_ref" in fallback:
        fallback.pop("plan_ref")
        ok, serialized = _fits(fallback, max_bytes)
        if ok:
            return serialized
    return _dumps({"ok": payload.get("ok", True), "_truncated": True})
