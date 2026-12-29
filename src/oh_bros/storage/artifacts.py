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
import re
import uuid
from pathlib import Path
from typing import Any

from oh_bros.storage.human_view import truncate_utf8_bytes

MCP_MAX_BYTES = 4096
# Artifact pagination has its own envelope; MCP_MAX_BYTES remains the strict cap for every other tool.
ARTIFACT_MAX_BYTES = 16_384
# Content-byte ceiling below ARTIFACT_MAX_BYTES, leaving room for JSON metadata/escaping.
ARTIFACT_SAFE_MAX_BYTES = 14_800
ARTIFACT_PAGE_JSON_BYTES = ARTIFACT_MAX_BYTES
_ARTIFACT_INDEX_CACHE: dict[tuple[str, int, int], tuple[str, list[dict[str, Any]]]] = {}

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
    "mission_artifact_ref",
    "pending_decision_count",
    "mission_ref",
    "roster_ref",
    "handoff_ref",
    "blind_review_pack",
    "arena_meta_ref",
    "review_pack_mode",
    "reader_brief",
    "digest",
)


_SENSITIVE_SUFFIXES = (".sqlite", ".sqlite-wal", ".sqlite-shm", ".sqlite-journal", ".db", ".db-wal", ".db-shm", ".db-journal")
_SENSITIVE_NAMES = frozenset(
    {
        "ag_bridge.json",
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
    if name in _SENSITIVE_NAMES or name.startswith("ag_bridge.json.") or name.endswith(_SENSITIVE_SUFFIXES):
        return True
    return "overlay" in name and name.endswith((".yml", ".yaml"))


_SECRET_SNAPSHOT_DIRS = ("baseline_snapshot", "rollback_backup")


def is_arena_unblind_artifact(target: Path, runs_root: Path) -> bool:
    try:
        parts = target.relative_to(runs_root).parts
    except ValueError:
        return True
    if ".." in parts or any(part.casefold() == "arena" for part in parts[:-1]):
        return True
    if len(parts) < 2 or parts[-2].casefold() != "reviews":
        return False
    name = parts[-1].casefold()
    return name.startswith("blind-arena-") and name.endswith((".md", ".manifest.json", ".tmp"))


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


class _ArtifactSections(list[dict[str, Any]]):
    """Keep the full count alongside the bounded list, including on cache hits."""

    total_sections: int = 0


def _scan_artifact_index(path: Path, *, refresh: bool = False) -> tuple[int, str, list[dict[str, Any]]]:
    sections = _ArtifactSections()
    pending: list[dict[str, Any]] = []

    def close_sections(level: int, end: int) -> None:
        while pending and pending[-1]["level"] >= level:
            entry = pending.pop()
            entry.update(end_offset=end, bytes=end - entry["start_offset"])

    with path.open("rb") as fh:
        stat = os.fstat(fh.fileno())
        key = (str(path), stat.st_mtime_ns, stat.st_size)
        if not refresh and key in _ARTIFACT_INDEX_CACHE:
            return stat.st_size, *_ARTIFACT_INDEX_CACHE[key]

        digest = hashlib.sha256()
        total = 0
        fence = b""
        diff_fence = in_diff = in_long_line = False
        while chunk := fh.readline(256 * 1024):
            digest.update(chunk)
            start = total
            total += len(chunk)
            continuation = in_long_line
            in_long_line = not chunk.endswith(b"\n")
            if continuation:
                continue

            if not in_diff or fence:
                marker = re.match(rb" {0,3}(`{3,}|~{3,})(.*)", chunk)
                if marker:
                    delimiter, info = marker.groups()
                    if not fence:
                        fence = delimiter
                        diff_fence = info.strip().lower() == b"diff"
                    elif delimiter.startswith(fence) and not info.strip() and not (in_diff and chunk[:1] == b" "):
                        if in_diff:
                            close_sections(1, start)
                        fence = b""
                        in_diff = False
                    continue
                if fence and not diff_fence:
                    continue

            if diff := re.match(rb"diff --git a/.+? b/([^\r\n]+)", chunk):
                in_diff = True
                kind, level, title = "diff_file", 1, diff[1]
            elif not fence and not in_diff and (heading := re.match(rb"(#{1,6})[ \t]+(.*)", chunk)):
                kind, level, title = "heading", len(heading[1]), heading[2].lstrip().rstrip(b"# \t\r\n")
            else:
                continue

            close_sections(level, start)
            sections.total_sections += 1
            if len(sections) < 500:
                entry = {
                    "id": f"s{sections.total_sections}", "kind": kind, "level": level,
                    "title": title.decode("utf-8", "replace")[:200], "start_offset": start,
                }
                sections.append(entry)
                pending.append(entry)
        close_sections(1, total)
        actual = digest.hexdigest()
        after = os.fstat(fh.fileno())
        if total == stat.st_size == after.st_size and after.st_mtime_ns == stat.st_mtime_ns:
            if key not in _ARTIFACT_INDEX_CACHE and len(_ARTIFACT_INDEX_CACHE) >= 128:
                _ARTIFACT_INDEX_CACHE.pop(next(iter(_ARTIFACT_INDEX_CACHE)))
            _ARTIFACT_INDEX_CACHE[key] = actual, sections
        return total, actual, sections


def index_artifact_file(
    path: Path, *, expected_sha256: str | None = None, max_json_bytes: int = ARTIFACT_PAGE_JSON_BYTES,
) -> dict[str, Any]:
    """Return a byte-bounded outline without exposing mutable cache entries."""
    if is_sensitive_artifact(path) or not path.is_file():
        return {"exists": False, "path": str(path), "total_bytes": 0, "sections": []}
    total, actual, sections = _scan_artifact_index(path, refresh=expected_sha256 is not None)
    if expected_sha256 is not None and actual != (expected := expected_sha256.strip().lower()):
        return {
            "exists": True, "path": str(path), "total_bytes": total, "sections": [],
            "stale_artifact": True, "expected_sha256": expected, "actual_sha256": actual,
        }
    count = getattr(sections, "total_sections", len(sections))
    kept = [entry.copy() for entry in sections]
    result: dict[str, Any] = {
        "exists": True, "path": str(path), "view": "index", "total_bytes": total,
        "sha256": actual, "total_sections": count, "sections": kept,
    }
    if count > len(kept) or _nbytes(_dumps({"ok": True, **result})) > max_json_bytes:
        result["sections_truncated"] = True
        size = _nbytes(_dumps({"ok": True, **result}))
        while kept and size > max_json_bytes:
            size -= _nbytes(_dumps(kept.pop())) + bool(kept)  # Include the removed comma.
    return result


def _stale_page(path: Path, offset: int, total: int, expected: str, actual: str) -> dict[str, Any]:
    return {
        "exists": True, "path": str(path), "offset": offset, "bytes_read": 0,
        "total_bytes": total, "has_more": False, "next_offset": None, "content": "",
        "stale_artifact": True, "expected_sha256": expected, "actual_sha256": actual,
    }


def read_artifact_section(
    path: Path, section: str, *, offset: int = 0, limit: int = 12_000,
    max_json_bytes: int = ARTIFACT_PAGE_JSON_BYTES, expected_sha256: str | None = None,
) -> dict[str, Any]:
    """Resolve an indexed section and verify the digest while collecting its page."""
    empty: dict[str, Any] = {
        "exists": not is_sensitive_artifact(path) and path.is_file(),
        "path": str(path), "section": section, "content": "", "has_more": False,
    }
    if not empty["exists"]:
        return empty
    total, actual, sections = _scan_artifact_index(path, refresh=expected_sha256 is not None)
    if expected_sha256 is not None and actual != (expected := expected_sha256.strip().lower()):
        return _stale_page(path, max(0, offset), total, expected, actual)

    query = section.strip().casefold()
    matches = [entry for entry in sections if entry["id"].casefold() == query]
    if query and not matches:
        matches = [entry for entry in sections if entry["title"].casefold() == query]
    if query and not matches:
        matches = [entry for entry in sections if query in entry["title"].casefold()]
    if not matches:
        return {**empty, "error": "section_not_found"}
    if len(matches) > 1:
        candidates = [{"id": entry["id"], "title": entry["title"]} for entry in matches[:10]]
        return {**empty, "error": "section_ambiguous", "candidates": candidates}

    selected = matches[0]
    relative = max(0, min(offset, selected["bytes"]))
    requested = min(max(64, min(limit, ARTIFACT_SAFE_MAX_BYTES)), selected["bytes"] - relative)
    return _read_artifact_page(path, selected["start_offset"] + relative, requested, max_json_bytes, actual, selected)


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
    if is_sensitive_artifact(path) or not path.exists() or not path.is_file():
        return {
            "exists": False,
            "path": str(path),
            "offset": safe_offset,
            "total_bytes": 0,
            "content": "",
            "has_more": False,
        }
    return _read_artifact_page(path, safe_offset, safe_limit, max_json_bytes, expected_sha256)


def _read_artifact_page(
    path: Path, safe_offset: int, safe_limit: int, max_json_bytes: int,
    expected_sha256: str | None, section: dict[str, Any] | None = None,
) -> dict[str, Any]:
    relative = safe_offset - section["start_offset"] if section else safe_offset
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
            return _stale_page(path, relative, total, expected, actual)
    else:
        total = path.stat().st_size
        with path.open("rb") as fh:
            fh.seek(safe_offset)
            raw = fh.read(safe_limit)

    page_end = section["end_offset"] if section else total
    position = {
        "view": "section", "section_id": section["id"], "section_title": section["title"],
        "section_bytes": section["bytes"], "section_offset": relative,
    } if section else {"offset": safe_offset}
    # An explicit section offset can land inside a code point. Advance past its
    # continuation bytes, counting them in the cursor without emitting replacements.
    skipped = 0
    if section and relative:
        while skipped < min(3, len(raw)) and raw[skipped] & 0xC0 == 0x80:
            skipped += 1

    def build(n: int, *, force_byte: bool = False) -> dict[str, Any]:
        chunk = raw[skipped:n]
        # Non-final UTF-8 decoding leaves up to three incomplete suffix bytes for the next page.
        final = force_byte or safe_offset + n >= page_end
        lossy = False
        try:
            content, consumed = codecs.utf_8_decode(chunk, "strict", final)
        except UnicodeDecodeError:
            content, consumed = codecs.utf_8_decode(chunk, "replace", final)
            lossy = True
        consumed += skipped
        more = safe_offset + consumed < page_end
        return {
            "exists": True,
            "path": str(path),
            **position,
            "bytes_read": consumed,
            "total_bytes": total,
            "has_more": more,
            "next_offset": relative + consumed if more else None,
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
    lo, hi = max(1, skipped), len(raw) - 1
    # Keep the one-byte progress fallback only if no complete character fits.
    best = build(lo, force_byte=True)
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
            elif key == "reader_brief" and isinstance(val, str):
                fallback[key] = truncate_utf8_bytes(val, 240)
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

    # Still too large (huge preserved refs): drop `summary`, `reader_brief`, `run_id`, and only
    # then the remaining refs. `plan_ref` is the authoritative on-disk pointer and is dropped
    # LAST, only when even `{"ok", "_truncated", "plan_ref"}` cannot fit the byte cap.
    fallback.pop("summary", None)
    ok, serialized = _fits(fallback, max_bytes)
    if ok:
        return serialized
    drop_order = [
        "reader_brief",
        "run_id",
        *(
            key
            for key in reversed(_PRESERVED_REF_KEYS)
            if key not in ("reader_brief", "run_id", "plan_ref")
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
