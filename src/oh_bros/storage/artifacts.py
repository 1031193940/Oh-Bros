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


_SENSITIVE_SUFFIXES = (
    ".sqlite",
    ".sqlite-wal",
    ".sqlite-shm",
    ".sqlite-journal",
    ".db",
    ".db-wal",
    ".db-shm",
    ".db-journal",
    ".seal.json",
)
_SENSITIVE_NAMES = frozenset(
    {
        "ag_bridge.json",
        "dispatch_journal.jsonl",
        "dispatch_journal.lock",
        "host_query_secret",
        "host_query_secret.key",
        "native_recovery.json",
        "native_workspace.json",
        "oh_bros.db",
        "oh_bros.db-wal",
        "oh_bros.db-shm",
        "oh-bros.sqlite",
        "oh-bros.sqlite-wal",
        "oh-bros.sqlite-shm",
        "query_auth.json",
        "readonly_source_view.json",
        "readonly_view.json",
        "state.json",
        "dsh_overlay.yml",
        "dsh_probe_overlay.yml",
        "dsh_calibrate_overlay.yml",
    }
)


def is_sensitive_artifact(target: Path) -> bool:
    name = target.name.lower()
    if (
        name in _SENSITIVE_NAMES
        or name.startswith(("ag_bridge.json.", "host_query_secret", "query_auth.", "state.json.", "dispatch_journal."))
        or name.endswith(_SENSITIVE_SUFFIXES)
    ):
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


NATIVE_CREDENTIAL_CORE_KEYS: tuple[str, ...] = (
    "ok",
    "error_code",
    "run_id",
    "task_id",
    "executor",
    "agent",
    "state",
    "revision",
    "attempt",
    "protocol_version",
    "lease_token",
    "expected_attempt",
    "expected_revision",
    "worktree_path",
    "view_kind",
    "view_id",
    "state_digest",
    "integration_seq",
    "delivery_id",
    "pack_sha256",
    "reprepare_required",
)

_NATIVE_OPTIONAL_DROP_ORDER: tuple[str, ...] = (
    "next_step",
    "note",
    "summary",
    "message",
    "reader_brief",
    "digest",
    "native_invocation_hint",
    "tool_budget_source",
    "provider_channel",
    "tier",
    "effort",
    "model",
    "family",
    "blind_review_pack",
    "arena_meta_ref",
    "review_pack_mode",
    "created",
    "exec_command",
)


def _verify_native_core_roundtrip(serialized: str, original: dict[str, Any]) -> None:
    parsed = json.loads(serialized)
    if not isinstance(parsed, dict):
        raise ValueError("native_credential_core_roundtrip_not_object")
    for key in NATIVE_CREDENTIAL_CORE_KEYS:
        if key not in original or original[key] is None:
            continue
        expected_val = original[key]
        actual_val = parsed.get(key)
        if type(actual_val) is not type(expected_val) or actual_val != expected_val:
            raise ValueError(f"native_credential_core_mismatch:{key}")
        if isinstance(expected_val, str) and isinstance(actual_val, str) and actual_val.encode("utf-8") != expected_val.encode("utf-8"):
            raise ValueError(f"native_credential_core_bytes_mismatch:{key}")


def cap_native_credential_json(payload: dict[str, Any], max_bytes: int = MCP_MAX_BYTES) -> str:
    """Losslessly serialize a Native ACK / prepare / re-grant payload within `max_bytes`.

    Core credential and workspace-binding fields are NEVER truncated (`[:600]`) or dropped.
    Only explanatory / auxiliary keys are trimmed or shed. Raises `ValueError` fail-closed
    if even the mandatory core cannot fit within `max_bytes`.
    """
    sanitized = _sanitize_surrogates(payload)
    if not isinstance(sanitized, dict):
        raise ValueError("native_credential_payload_must_be_dict")
    ok, serialized = _fits(sanitized, max_bytes)
    if ok:
        _verify_native_core_roundtrip(serialized, sanitized)
        return serialized

    trimmed = dict(sanitized)
    trimmed["_truncated"] = True

    # Phase 1: drop non-core keys that are neither core nor `error`.
    core_set = set(NATIVE_CREDENTIAL_CORE_KEYS) | {"_truncated", "error"}
    for key in list(trimmed.keys()):
        if key not in core_set and key not in _NATIVE_OPTIONAL_DROP_ORDER:
            trimmed.pop(key, None)
            ok, serialized = _fits(trimmed, max_bytes)
            if ok:
                _verify_native_core_roundtrip(serialized, sanitized)
                return serialized

    # Phase 2: shed optional metadata in deterministic order.
    for key in _NATIVE_OPTIONAL_DROP_ORDER:
        if key in trimmed and key not in NATIVE_CREDENTIAL_CORE_KEYS:
            trimmed.pop(key, None)
            ok, serialized = _fits(trimmed, max_bytes)
            if ok:
                _verify_native_core_roundtrip(serialized, sanitized)
                return serialized

    # Phase 3: binary-search shrink `error` text (never touching `error_code` or core credentials).
    if isinstance(trimmed.get("error"), str):
        err_text = trimmed["error"]
        lo, hi, best = 0, len(err_text), ""
        while lo <= hi:
            mid = (lo + hi) // 2
            trimmed["error"] = err_text[:mid]
            if _fits(trimmed, max_bytes)[0]:
                best = err_text[:mid]
                lo = mid + 1
            else:
                hi = mid - 1
        if best:
            trimmed["error"] = best
            ok, serialized = _fits(trimmed, max_bytes)
            if ok:
                _verify_native_core_roundtrip(serialized, sanitized)
                return serialized
        trimmed.pop("error", None)
        ok, serialized = _fits(trimmed, max_bytes)
        if ok:
            _verify_native_core_roundtrip(serialized, sanitized)
            return serialized

    # Final check with strictly the lossless core (without even `_truncated` if that saves bytes).
    core_only = {k: sanitized[k] for k in NATIVE_CREDENTIAL_CORE_KEYS if k in sanitized and sanitized[k] is not None}
    ok, serialized = _fits(core_only, max_bytes)
    if ok:
        _verify_native_core_roundtrip(serialized, sanitized)
        return serialized
    raise ValueError(
        f"native_credential_core_exceeds_cap: {len(serialized.encode('utf-8'))} > {max_bytes}"
    )


MARKDOWN_PROJECTION_MAX_SECTIONS = 64
MARKDOWN_PROJECTION_MAX_INDEX_JSON_BYTES = 12_288


def _format_markdown_section(title: str, body: str) -> str:
    clean_title = re.sub(r"[\r\n]+", " ", title).strip() or "Section"
    clean_body = body.rstrip("\r\n")
    return f"## {clean_title}\n\n{clean_body}\n\n"


def _estimate_index_json_bytes(path: Path, entries: list[dict[str, Any]], total_bytes: int) -> int:
    payload = {
        "ok": True,
        "exists": True,
        "path": str(path),
        "view": "index",
        "total_bytes": total_bytes,
        "sha256": "0" * 64,
        "total_sections": len(entries),
        "sections": entries,
    }
    return _nbytes(_dumps(payload))


def build_sharded_markdown_projection(
    target_dir: Path,
    stem: str,
    sections: list[tuple[str, str]],
    *,
    max_sections_per_volume: int = MARKDOWN_PROJECTION_MAX_SECTIONS,
    max_index_json_bytes: int = MARKDOWN_PROJECTION_MAX_INDEX_JSON_BYTES,
) -> dict[str, Any]:
    """Write Markdown projection volumes + `.manifest.json` obeying dual per-volume caps.

    Every emitted volume satisfies BOTH:
    - `<= max_sections_per_volume` (default 64) indexed sections, AND
    - `index_artifact_file(vol)` serialized JSON `<= max_index_json_bytes` (default 12,288 B,
      leaving comfortable headroom below `ARTIFACT_MAX_BYTES = 16,384 B`).
    Directory / manifest index nodes respect the same dual cap with acyclic traversal.
    """
    if max_sections_per_volume < 1:
        raise ValueError("max_sections_per_volume must be >= 1")
    if max_index_json_bytes < 512:
        raise ValueError("max_index_json_bytes must be >= 512")

    out_dir = Path(target_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    # Partition sections into volumes respecting BOTH section-count and index-JSON-byte caps.
    volumes_spec: list[list[tuple[str, str]]] = []
    current_chunks: list[tuple[str, str]] = []
    current_entries: list[dict[str, Any]] = []
    current_offset = 0

    def _probe_path(vol_idx: int) -> Path:
        return out_dir / f"{stem}.part-{vol_idx:03d}.md"

    for raw_title, raw_body in sections:
        clean_title = re.sub(r"[\r\n]+", " ", raw_title).strip() or "Section"
        # Ensure titles themselves stay bounded so even a single-section volume fits under cap.
        safe_title = clean_title[:200]
        rendered = _format_markdown_section(safe_title, raw_body)
        chunk_bytes = len(rendered.encode("utf-8", errors="replace"))
        vol_idx = len(volumes_spec) + 1
        candidate_entry = {
            "id": f"s{len(current_entries) + 1}",
            "kind": "heading",
            "level": 2,
            "title": safe_title,
            "start_offset": current_offset,
            "end_offset": current_offset + chunk_bytes,
            "bytes": chunk_bytes,
        }
        candidate_entries = [*current_entries, candidate_entry]
        would_exceed_count = len(candidate_entries) > max_sections_per_volume
        would_exceed_bytes = (
            _estimate_index_json_bytes(_probe_path(vol_idx), candidate_entries, current_offset + chunk_bytes)
            > max_index_json_bytes
        )
        if current_chunks and (would_exceed_count or would_exceed_bytes):
            volumes_spec.append(current_chunks)
            current_chunks = []
            current_entries = []
            current_offset = 0
            vol_idx = len(volumes_spec) + 1
            candidate_entry = {
                "id": "s1",
                "kind": "heading",
                "level": 2,
                "title": safe_title,
                "start_offset": 0,
                "end_offset": chunk_bytes,
                "bytes": chunk_bytes,
            }
        # If even one section title exceeds index json cap (e.g. very long path), shorten title safely.
        while (
            len(safe_title) > 16
            and _estimate_index_json_bytes(_probe_path(vol_idx), [candidate_entry], current_offset + chunk_bytes)
            > max_index_json_bytes
        ):
            safe_title = safe_title[: max(16, len(safe_title) // 2)]
            rendered = _format_markdown_section(safe_title, raw_body)
            chunk_bytes = len(rendered.encode("utf-8", errors="replace"))
            candidate_entry = {
                "id": f"s{len(current_entries) + 1}",
                "kind": "heading",
                "level": 2,
                "title": safe_title,
                "start_offset": current_offset,
                "end_offset": current_offset + chunk_bytes,
                "bytes": chunk_bytes,
            }
        current_chunks.append((safe_title, raw_body))
        current_entries.append(candidate_entry)
        current_offset += chunk_bytes

    if current_chunks or not volumes_spec:
        volumes_spec.append(current_chunks)

    single = len(volumes_spec) == 1
    volumes_meta: list[dict[str, Any]] = []
    for idx, vol_sections in enumerate(volumes_spec, start=1):
        vol_path = out_dir / (f"{stem}.md" if single else f"{stem}.part-{idx:03d}.md")
        body = "".join(_format_markdown_section(t, b) for t, b in vol_sections)
        if not body:
            body = "## Empty\n\n(no sections)\n"
        write_text_atomic(vol_path, body)
        idx_info = index_artifact_file(vol_path, max_json_bytes=max_index_json_bytes)
        volumes_meta.append(
            {
                "volume": idx,
                "path": str(vol_path),
                "sha256": str(idx_info.get("sha256") or ""),
                "total_bytes": int(idx_info.get("total_bytes") or 0),
                "total_sections": int(idx_info.get("total_sections") or 0),
                "index_json_bytes": _nbytes(_dumps({"ok": True, **idx_info})),
                "sections_truncated": bool(idx_info.get("sections_truncated")),
            }
        )

    # Emit acyclic directory tree nodes when volume count or manifest size exceeds dual caps.
    directory_nodes: list[dict[str, Any]] = []
    if len(volumes_meta) > max_sections_per_volume or _nbytes(_dumps({"volumes": volumes_meta})) > max_index_json_bytes:
        node_idx = 0
        bucket: list[dict[str, Any]] = []
        for vm in volumes_meta:
            candidate = [*bucket, vm]
            if bucket and (
                len(candidate) > max_sections_per_volume
                or _nbytes(_dumps({"volumes": candidate})) > max_index_json_bytes
            ):
                node_idx += 1
                node_path = out_dir / f"{stem}.dir-{node_idx:03d}.json"
                node_payload = {"node": node_idx, "acyclic": True, "volumes": bucket}
                write_text_atomic(node_path, json.dumps(node_payload, ensure_ascii=False, indent=2) + "\n")
                directory_nodes.append(
                    {"node": node_idx, "path": str(node_path), "volume_count": len(bucket)}
                )
                bucket = [vm]
            else:
                bucket = candidate
        if bucket:
            node_idx += 1
            node_path = out_dir / f"{stem}.dir-{node_idx:03d}.json"
            node_payload = {"node": node_idx, "acyclic": True, "volumes": bucket}
            write_text_atomic(node_path, json.dumps(node_payload, ensure_ascii=False, indent=2) + "\n")
            directory_nodes.append({"node": node_idx, "path": str(node_path), "volume_count": len(bucket)})

    manifest: dict[str, Any] = {
        "format": "markdown_projection_v1",
        "stem": stem,
        "max_sections_per_volume": max_sections_per_volume,
        "max_index_json_bytes": max_index_json_bytes,
        "volume_count": len(volumes_meta),
        "acyclic": True,
        "volumes": volumes_meta if not directory_nodes else [],
        "directory_nodes": directory_nodes,
    }
    manifest_path = out_dir / f"{stem}.manifest.json"
    write_text_atomic(manifest_path, json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
    manifest["manifest_path"] = str(manifest_path)
    return manifest
