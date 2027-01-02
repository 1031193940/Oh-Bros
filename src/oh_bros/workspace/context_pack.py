"""Deterministic, content-addressed host-side ContextPack pre-hydration (Phase 1 AC-P1.1)."""

from __future__ import annotations

import ast
import codecs
import hashlib
import json
import os
import re
import shlex
import sqlite3
import stat
import subprocess
import sys
import time
from collections import defaultdict
from collections.abc import Collection, Mapping, Sequence
from contextlib import AbstractContextManager, ExitStack
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field, PrivateAttr

from oh_bros.check_rules import resolve_check_mode
from oh_bros.contracts import AcceptanceCriterion, FileDelivery, TaskBrief, TaskRole
from oh_bros.paths import OhBrosPaths
from oh_bros.storage import code_index
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.workspace import index_source, safe_io
from oh_bros.workspace.isolation import (
    _dir_could_match_paths,
    _run_git,
    is_reparse_or_symlink,
    is_secret_filename,
)
from oh_bros.workspace.project_contract import ProjectContract
from oh_bros.workspace.safe_io import _MAX_FILE_BYTES, _normalize_rel, _read_fd_bounded as _read_fd_bounded
from oh_bros.workspace.scope_lock import normalize_pattern, path_matches_any, path_matches_pattern

_PACK_FORMAT_VERSION = "v4"
_PACK_FORMAT_VERSION_V5 = "v5"
_JS_TS_SUFFIXES = frozenset({".ts", ".tsx", ".js", ".jsx"})
_CALLER_SUFFIXES = frozenset({
    ".py", ".ts", ".tsx", ".js", ".jsx", ".go", ".rs", ".java", ".c", ".cpp", ".h", ".cs", ".rb", ".php",
})
_MAX_SCAN_FILES = 2000
_MAX_WALK_ENTRIES = 30_000
_MAX_WALK_TIMEOUT_S = 2.0
_WHOLE_REPO_GLOBS = frozenset({"*", "**", "**/*"})
_MAX_CALLERS_PER_SYMBOL = 25
_MAX_TOTAL_CALLERS = 120
_JS_EXPORT_RE = re.compile(
    r"^\s*export\s+(?:default\s+)?(?:declare\s+)?(?:async\s+)?"
    r"(function|class|interface|type|const|let|var|enum)\s+([A-Za-z_$][A-Za-z0-9_$]*)\b"
)
_KERNEL32: Any = None


def _kernel32() -> Any:
    """Lazily load and cache `kernel32` (avoids re-resolving the DLL on every safe-open call)."""
    global _KERNEL32
    if sys.platform != "win32":
        return None
    if _KERNEL32 is None:
        _KERNEL32 = safe_io._load_kernel32()
    return _KERNEL32


class DeliveredInterval(BaseModel, frozen=True):
    """One-based inclusive body lines bound to the whole file's byte digest."""
    rel_path: str
    start_line: int = Field(ge=1)
    end_line: int = Field(ge=1)
    content_sha256: str
    ref: str = Field(min_length=1)


class EvidenceRead(BaseModel):
    text: str
    delivered_manifest: list[DeliveredInterval]
    omitted: list[DeliveredInterval]


class ContextBlock(BaseModel, frozen=True):
    """Structured block IR unit for `ContextPackV5` skeleton-preserving projection."""

    id: str
    kind: str  # grading | baseline | skeleton | targeted_range | file_body | callers | notice
    priority: int = Field(ge=1, le=4)
    mandatory: bool = False
    path: str = ""
    source_range: tuple[int, int] | None = None
    raw_sha256: str = ""
    rendered_sha256: str = ""
    representation: str = "full"  # full | ranges | outline | omitted | unavailable
    content: str = ""
    provenance: str = ""


class ContextPack(BaseModel):
    """Deterministic host-verified workspace context pack embedded into worker prompts."""

    pack_id: str
    base_commit: str
    pack_version: str = _PACK_FORMAT_VERSION
    included_files: list[str] = Field(default_factory=list)
    deliveries: list[FileDelivery] = Field(default_factory=list)
    delivered_manifest: list[DeliveredInterval] = Field(default_factory=list)
    blocks: list[ContextBlock] = Field(default_factory=list)
    symbol_definitions: list[dict[str, Any]] = Field(default_factory=list)
    symbol_callers: list[dict[str, Any]] = Field(default_factory=list)
    grading_checks: list[dict[str, Any]] = Field(default_factory=list)
    baseline_excerpts: dict[str, Any] = Field(default_factory=dict)
    rendered_markdown: str = ""
    char_count: int = 0
    truncated: bool = False
    mandatory_overflow: bool = False
    cache_hit: bool = False
    code_index_used: bool = False
    code_index_generation: int = 0
    mandatory_skeleton_bytes: int = 0
    code_index_tree_key: str = ""
    code_index_root: str = ""
    callers_partial: bool = False
    _cache_persisted: bool = PrivateAttr(default=False)

    def delivered_body_files(self) -> list[str]:
        """Return paths actually delivered as full text or partial ranges (excluding outline/omitted/unavailable)."""
        return [d.path for d in self.deliveries if d.representation in ("full", "ranges")]


def _is_ignored_or_secret(parts: Sequence[str]) -> bool:
    return safe_io._is_ignored_or_secret(parts, is_secret_fn=is_secret_filename)


def _safe_entry(work_dir: Path, work_resolved: Path, rel: str, *, expect_dir: bool = False) -> Path | None:
    return safe_io._safe_entry(
        work_dir, work_resolved, rel, expect_dir=expect_dir,
        is_link_fn=is_reparse_or_symlink, is_secret_fn=is_secret_filename,
    )


def _safe_walk_files(
    work_dir: Path,
    work_resolved: Path,
    *,
    max_files: int = _MAX_SCAN_FILES,
    max_entries: int = _MAX_WALK_ENTRIES,
    timeout_s: float = _MAX_WALK_TIMEOUT_S,
    patterns: Sequence[str] | None = None,
    walk_root: Path | None = None,
) -> list[str]:
    """Walk `work_dir` safely without following symlinks/junctions, skipping ignored dirs & secrets."""
    found: list[str] = []
    root = walk_root if walk_root is not None else work_dir
    if not root.is_dir():
        return found
    deadline = time.monotonic() + max(0.0, float(timeout_s))
    entry_cap = max(0, int(max_entries))
    entries_seen = 0
    prune_patterns = [str(p) for p in (patterns or ()) if str(p).strip()]
    prune = bool(prune_patterns) and not any(
        normalize_pattern(p) in _WHOLE_REPO_GLOBS for p in prune_patterns
    )

    def _budget_exhausted() -> bool:
        return entries_seen >= entry_cap or time.monotonic() >= deadline

    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        if _budget_exhausted():
            return sorted(found)
        dp = Path(dirpath)
        try:
            rel_dir = "" if dp == work_dir else dp.relative_to(work_dir).as_posix()
        except ValueError:
            dirnames[:] = []
            continue
        kept: list[str] = []
        for d in sorted(dirnames):
            entries_seen += 1
            if _budget_exhausted():
                dirnames[:] = []
                return sorted(found)
            if _is_ignored_or_secret((d,)) or is_reparse_or_symlink(dp / d):
                continue
            child = d if not rel_dir else f"{rel_dir}/{d}"
            if prune and not _dir_could_match_paths(child, prune_patterns):
                continue
            kept.append(d)
        dirnames[:] = kept
        for fname in sorted(filenames):
            entries_seen += 1
            if _budget_exhausted():
                return sorted(found)
            if is_secret_filename(fname):
                continue
            full = dp / fname
            if is_reparse_or_symlink(full):
                continue
            try:
                if not stat.S_ISREG(os.lstat(full).st_mode):
                    continue
                full.resolve().relative_to(work_resolved)
                rel = full.relative_to(work_dir).as_posix()
            except (OSError, ValueError):
                continue
            if prune and not path_matches_any(rel, prune_patterns):
                continue
            if not _is_ignored_or_secret(rel.split("/")):
                found.append(rel)
                if len(found) >= max_files:
                    return sorted(found)
    return sorted(found)


def _resolve_patterns(
    work_dir: Path, work_resolved: Path, patterns: Sequence[str], walk_cache: list[str] | None,
) -> tuple[list[str], list[str] | None]:
    matched: set[str] = set()
    glob_pats: list[str] = []
    for raw in patterns:
        pat = str(raw).replace("\\", "/").strip()
        if not pat:
            continue
        if any(ch in pat for ch in ("*", "?", "[")):
            glob_pats.append(pat)
            continue
        norm = _normalize_rel(pat)
        if norm is None:
            continue
        if _safe_entry(work_dir, work_resolved, norm) is not None:
            matched.add(norm)
            continue
        dir_entry = _safe_entry(work_dir, work_resolved, norm, expect_dir=True)
        if dir_entry is not None:
            matched.update(_safe_walk_files(work_dir, work_resolved, walk_root=dir_entry))
    if glob_pats:
        unbounded = any(normalize_pattern(p) in _WHOLE_REPO_GLOBS for p in glob_pats)
        if walk_cache is None:
            walked = _safe_walk_files(
                work_dir,
                work_resolved,
                patterns=None if unbounded else glob_pats,
            )
            if unbounded:
                walk_cache = walked
        else:
            walked = walk_cache
        for pat in glob_pats:
            matched.update(rel for rel in walked if path_matches_pattern(rel, pat))
    return sorted(matched), walk_cache


def _win32_final_path_for_fd(fd: int) -> str | None:
    return safe_io._win32_final_path_for_fd(fd, kernel32_fn=_kernel32)


def _open_file_fd_safe(
    work_dir: Path, work_resolved: Path, rel: str, *, require_single_link: bool = False,
) -> AbstractContextManager[int | None]:
    return safe_io._open_file_fd_safe(
        work_dir, work_resolved, rel, require_single_link=require_single_link,
        is_link_fn=is_reparse_or_symlink, final_path_fn=_win32_final_path_for_fd,
        entry_fn=_safe_entry, is_secret_fn=is_secret_filename,
    )


def _file_limit(max_bytes: int | None) -> int:
    return _MAX_FILE_BYTES if max_bytes is None else max_bytes


def _read_file_bytes_safe(
    work_dir: Path, work_resolved: Path, rel: str, *, max_bytes: int | None = None,
    require_single_link: bool = False,
) -> bytes | None:
    opened = _open_file_fd_safe(work_dir, work_resolved, rel, require_single_link=require_single_link)
    return safe_io._read_opened_bytes_safe(
        opened, limit=_file_limit(max_bytes), reject_overflow=require_single_link, read_fn=_read_fd_bounded,
    )


def _read_fd_text_with_meta_strict(fd: int, *, max_bytes: int) -> tuple[str, str, bool] | None:
    """Hash and validate the entire file, keeping only a UTF-8 boundary-safe preview."""
    limit = max(0, int(max_bytes))
    digest = hashlib.sha256()
    decoder = codecs.getincrementaldecoder("utf-8")("strict")
    out_parts: list[str] = []
    bytes_read = 0
    collected_bytes = 0
    collecting = limit > 0
    while True:
        chunk = os.read(fd, 65536)
        if not chunk:
            break
        digest.update(chunk)
        if b"\x00" in chunk:
            return None
        prev_bytes = bytes_read
        bytes_read += len(chunk)
        try:
            if not collecting:
                decoder.decode(chunk, final=False)
            elif bytes_read <= limit:
                collected_bytes = bytes_read
                decoded = decoder.decode(chunk, final=False)
                if decoded:
                    out_parts.append(decoded)
                if bytes_read == limit and not decoder.getstate()[0]:
                    collecting = False
            elif prev_bytes < limit:
                cut = limit - prev_bytes
                collected_bytes = limit
                decoded_head = decoder.decode(chunk[:cut], final=False)
                if decoded_head:
                    out_parts.append(decoded_head)
                tail = chunk[cut:]
                idx = 0
                while idx < len(tail) and decoder.getstate()[0]:
                    ch = decoder.decode(tail[idx : idx + 1], final=False)
                    idx += 1
                    collected_bytes += 1
                    if ch:
                        out_parts.append(ch)
                if not decoder.getstate()[0]:
                    collecting = False
                if idx < len(tail):
                    decoder.decode(tail[idx:], final=False)
            else:
                # Previous chunk ended at `limit` mid-codepoint; finish ONLY that straddling character.
                idx = 0
                while idx < len(chunk) and decoder.getstate()[0]:
                    ch = decoder.decode(chunk[idx : idx + 1], final=False)
                    idx += 1
                    collected_bytes += 1
                    if ch:
                        out_parts.append(ch)
                if not decoder.getstate()[0]:
                    collecting = False
                if idx < len(chunk):
                    decoder.decode(chunk[idx:], final=False)
        except UnicodeDecodeError:
            return None
    try:
        flushed = decoder.decode(b"", final=True)
        if flushed and collecting:
            out_parts.append(flushed)
    except UnicodeDecodeError:
        return None
    return "".join(out_parts), digest.hexdigest(), bytes_read > collected_bytes


def _read_fd_text_strict(fd: int, *, max_bytes: int | None = None) -> str | None:
    result = _read_fd_text_with_meta_strict(fd, max_bytes=_file_limit(max_bytes))
    return result[0] if result is not None else None


def _read_text_with_meta_safe(
    work_dir: Path, work_resolved: Path, rel: str, *, max_bytes: int | None = None,
) -> tuple[str, str, bool] | None:
    with _open_file_fd_safe(work_dir, work_resolved, rel) as fd:
        if fd is None:
            return None
        try:
            return _read_fd_text_with_meta_strict(fd, max_bytes=_file_limit(max_bytes))
        except OSError:
            return None


def _read_text_safe(
    work_dir: Path, work_resolved: Path, rel: str, *, max_bytes: int | None = None,
) -> str | None:
    result = _read_text_with_meta_safe(work_dir, work_resolved, rel, max_bytes=_file_limit(max_bytes))
    return result[0] if result is not None else None


def _physical_lines(text: str) -> list[str]:
    """Keep physical terminators, treating Unicode separators as ordinary content."""
    return re.findall(r"[^\r\n]*(?:\r\n|\n|\r)|[^\r\n]+\Z", text)


def read_evidence_interval(
    work_dir: Path, rel_path: str, *, delivered_manifest: Sequence[DeliveredInterval],
    start_line: int | None = None, end_line: int | None = None, force_full: bool = False,
    transport_confirmed: bool = False, session_active: bool = True, bypass_reason: str | None = None,
) -> EvidenceRead:
    """Pass only confirmed body receipts from this attempt, tree, session and epoch.

    Any bypass reason (review, mandatory evidence, first read, cross-family, etc.) disables reuse.
    Returned intervals describe actual text in order. Omitted references are never new receipts.
    """
    rel = _normalize_rel(rel_path)
    if not rel or rel_path.strip().startswith(("/", "\\")) or "\x00" in rel:
        raise ValueError("invalid evidence path")
    start = 1 if start_line is None else start_line
    if start < 1 or (end_line is not None and end_line < start):
        raise ValueError("invalid evidence interval")
    body = _read_text_with_meta_safe(work_dir, work_dir.resolve(), rel, max_bytes=sys.maxsize)
    if body is None:
        raise ValueError("unavailable evidence")
    text, digest, _ = body
    lines = _physical_lines(text)
    end = min(end_line or len(lines), len(lines))
    sent: list[DeliveredInterval] = []
    omitted: list[DeliveredInterval] = []
    parts: list[str] = []

    def emit(lo: int, hi: int) -> None:
        if lo <= hi:
            parts.append("".join(lines[lo - 1:hi]))
            sent.append(DeliveredInterval(rel_path=rel, start_line=lo, end_line=hi, content_sha256=digest,
                                          ref=f"{rel}:{lo}-{hi}@{digest}"))

    if transport_confirmed is True and session_active is True and not force_full and bypass_reason is None:
        matches = (d for d in delivered_manifest if isinstance(d, DeliveredInterval) and d.rel_path == rel
                   and d.content_sha256 == digest and d.end_line <= len(lines))
        for d in sorted(matches, key=lambda item: item.start_line):
            lo, hi = max(start, d.start_line), min(end, d.end_line)
            if lo <= hi:
                emit(start, lo - 1)
                omitted.append(d.model_copy(update={"start_line": lo, "end_line": hi}))
                start = hi + 1
    emit(start, end)
    return EvidenceRead(text="".join(parts), delivered_manifest=sent, omitted=omitted)


def _content_fingerprint(work_dir: Path, work_resolved: Path, rel_files: Sequence[str]) -> str:
    hasher = hashlib.sha256()
    for rel in sorted(set(rel_files)):
        with _open_file_fd_safe(work_dir, work_resolved, rel) as fd:
            if fd is None:
                continue
            file_hasher = hashlib.sha256()
            try:
                while True:
                    chunk = os.read(fd, 65536)
                    if not chunk:
                        break
                    file_hasher.update(chunk)
            except OSError:
                continue
            hasher.update(rel.encode("utf-8") + b"\0" + file_hasher.digest() + b"\n")
    return hasher.hexdigest()


def _git_dirty_paths(work_dir: Path) -> tuple[list[str], bool]:
    """Return `(changed_paths, status_ok)` for uncommitted tracked/untracked changes in `work_dir`."""
    try:
        res = _run_git(work_dir, ["status", "--porcelain=v1", "-z", "-uall"])
    except (OSError, ValueError, subprocess.SubprocessError):
        return [], False
    if res.returncode != 0:
        return [], False
    tokens = (res.stdout or "").split("\0")
    paths: list[str] = []
    idx = 0
    while idx < len(tokens):
        token = tokens[idx]
        idx += 1
        if not token or len(token) < 4:
            continue
        paths.append(token[3:])
        if token[0] in ("R", "C") and idx < len(tokens) and tokens[idx]:
            paths.append(tokens[idx])
            idx += 1
    return paths, True


def _compute_pack_id(
    *, project_root: Path, commit_or_fp: str, write_scope: Sequence[str], files: Sequence[str],
    grading_checks: list[dict[str, Any]], baseline_map: Mapping[str, Any], max_chars: int, max_lines_per_file: int,
    include_callers: bool = False, allowed_paths: Sequence[str] | None = None,
    omit_grading_check_ids: Collection[str] | None = None,
    v5_extra: Mapping[str, Any] | None = None,
) -> str:
    try:
        repo_norm = str(project_root.resolve())
    except OSError:
        repo_norm = str(project_root)
    payload = {
        "v": _PACK_FORMAT_VERSION,
        "repo_hash": hashlib.sha256(repo_norm.encode("utf-8")).hexdigest()[:16],
        "commit_or_fp": commit_or_fp,
        "write_scope": sorted(str(p) for p in write_scope),
        "files": sorted(str(p) for p in files),
        "checks": grading_checks,
        "baseline": baseline_map,
        "max_chars": int(max_chars),
        "max_lines_per_file": int(max_lines_per_file),
        "include_callers": bool(include_callers),
    }
    if v5_extra:
        payload.update(v5_extra)
    if allowed_paths:
        payload["allowed_paths"] = sorted({normalize_pattern(p) for p in allowed_paths})
    if omit_grading_check_ids:
        payload["omit_grading_check_ids"] = sorted(set(omit_grading_check_ids))
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:24]


def _first_doc_line(node: ast.AsyncFunctionDef | ast.FunctionDef | ast.ClassDef) -> str:
    raw = (ast.get_docstring(node) or "").strip()
    return raw.splitlines()[0].strip()[:200] if raw else ""


def _extract_symbols(rel: str, text: str) -> list[dict[str, Any]]:
    suffix = Path(rel).suffix.lower()
    defs: list[dict[str, Any]] = []
    if suffix == ".py":
        try:
            tree = ast.parse(text, filename=rel)
        except (SyntaxError, ValueError, TypeError):
            return defs
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                prefix = "async def " if isinstance(node, ast.AsyncFunctionDef) else "def "
                try:
                    args_str = ast.unparse(node.args)
                except Exception:
                    args_str = "..."
                ret_str = ""
                if node.returns is not None:
                    try:
                        ret_str = f" -> {ast.unparse(node.returns)}"
                    except Exception:
                        ret_str = ""
                defs.append({
                    "name": node.name, "file": rel, "line": int(node.lineno),
                    "kind": "async_function" if isinstance(node, ast.AsyncFunctionDef) else "function",
                    "signature": f"{prefix}{node.name}({args_str}){ret_str}", "doc": _first_doc_line(node),
                })
            elif isinstance(node, ast.ClassDef):
                bases = [ast.unparse(b) for b in node.bases] if node.bases else []
                sig = f"class {node.name}({', '.join(bases)})" if bases else f"class {node.name}"
                defs.append({
                    "name": node.name, "kind": "class", "file": rel, "line": int(node.lineno),
                    "signature": sig, "doc": _first_doc_line(node),
                })
    elif suffix in _JS_TS_SUFFIXES:
        for lineno, line in enumerate(text.splitlines(), start=1):
            m = _JS_EXPORT_RE.match(line)
            if m:
                defs.append({
                    "name": m.group(2), "kind": m.group(1), "file": rel, "line": lineno,
                    "signature": line.strip()[:200], "doc": "",
                })
    return defs


def _scan_one_hop_callers(
    work_dir: Path, work_resolved: Path, symbol_definitions: list[dict[str, Any]], safe_files: Sequence[str],
) -> list[dict[str, Any]]:
    defined_at: dict[str, set[tuple[str, int]]] = {}
    for sym in symbol_definitions:
        name = str(sym.get("name") or "")
        if len(name) >= 2:
            defined_at.setdefault(name, set()).add((str(sym["file"]), int(sym["line"])))
    if not defined_at:
        return []
    pat = re.compile(r"\b(" + "|".join(re.escape(n) for n in sorted(defined_at, key=len, reverse=True)) + r")\b")
    counts: dict[str, int] = {}
    callers: list[dict[str, Any]] = []
    for rel in sorted(safe_files):
        if Path(rel).suffix.lower() not in _CALLER_SUFFIXES:
            continue
        text = _read_text_safe(work_dir, work_resolved, rel)
        if not text:
            continue
        for lineno, line in enumerate(text.splitlines(), start=1):
            seen: set[str] = set()
            for m in pat.finditer(line):
                sym_name = m.group(1)
                if sym_name in seen or (rel, lineno) in defined_at[sym_name] or counts.get(sym_name, 0) >= _MAX_CALLERS_PER_SYMBOL:
                    continue
                seen.add(sym_name)
                counts[sym_name] = counts.get(sym_name, 0) + 1
                callers.append({"symbol": sym_name, "file": rel, "line": lineno, "excerpt": line.strip()[:200]})
                if len(callers) >= _MAX_TOTAL_CALLERS:
                    return sorted(callers, key=lambda c: (c["symbol"], c["file"], c["line"]))
    return sorted(callers, key=lambda c: (c["symbol"], c["file"], c["line"]))


def _format_file_body(
    rel: str,
    text: str,
    max_lines: int,
    symbols: Sequence[Mapping[str, Any]] | None = None,
) -> tuple[str, bool]:
    """Render small files in full and large files as a compact line-count + symbol outline."""
    lines = [line.rstrip("\r\n") for line in _physical_lines(text)]
    limit = max(1, int(max_lines))
    lang = Path(rel).suffix.lstrip(".").lower()
    if len(lines) <= limit:
        body = "\n".join(lines)
        fence = _fence(body)
        return f"#### `{rel}`\n{fence}{lang}\n{body}\n{fence}", False

    signatures = [
        str(sym.get("signature") or "").strip()
        for sym in (symbols or [])
        if str(sym.get("file") or "") == rel and str(sym.get("signature") or "").strip()
    ]
    outline = [
        f"#### `{rel}`",
        f"`{len(lines)} lines` — compact outline (body omitted to keep the prompt small; use Read/Grep for exact ranges).",
    ]
    if signatures:
        fence = _fence("\n".join(signatures))
        outline.extend([f"{fence}{lang}", *signatures, fence])
    return "\n".join(outline), True


_FileBody = str | tuple[str, str, bool] | None


def _render_sections(
    *, grading_checks: list[dict[str, Any]], baseline_excerpts: dict[str, Any],
    write_scope_bodies: Sequence[tuple[str, _FileBody]], symbol_definitions: list[dict[str, Any]],
    symbol_callers: list[dict[str, Any]], extra_bodies: Sequence[tuple[str, _FileBody]],
    max_chars: int, max_lines_per_file: int,
    omit_grading_check_ids: Collection[str] | None = None,
) -> tuple[str, bool, list[FileDelivery]]:
    truncated = False
    sections: list[str] = []
    separator = "\n\n"
    deliveries: list[FileDelivery] = []
    block_spans: list[tuple[int, int, FileDelivery]] = []

    rubric: list[str] = []
    if grading_checks:
        rubric.append("### Effective Grading Checks")
        for check in grading_checks:
            command = f"`{check.get('cmd') or ''}`"
            if omit_grading_check_ids and check["id"] in omit_grading_check_ids:
                command = "(see Acceptance Criteria)"
            mode = resolve_check_mode(str(check["id"]), check.get("mode") or None)
            rubric.append(f"- `{check['id']}` ({mode}): {command}")
    if baseline_excerpts:
        rubric.append("### Baseline Excerpts")
        rubric.extend(
            f"- `{cid}`: {json.dumps(baseline_excerpts[cid], ensure_ascii=False, sort_keys=True, default=str)}"
            for cid in sorted(baseline_excerpts)
        )
    if rubric:
        sections.append("\n".join(rubric))

    for heading, group in (("### Write-Scope Files", write_scope_bodies), ("### Additional Files", extra_bodies)):
        if heading == "### Additional Files":
            if symbol_definitions:
                sections.append("\n".join([
                    "### Symbol Definitions",
                    *(f"- `{s['file']}:{s['line']}` [{s['kind']}] `{s['signature']}`" + (f" — {s['doc']}" if s.get("doc") else "")
                      for s in symbol_definitions),
                ]))
            if symbol_callers:
                sections.append("\n".join([
                    "### 1-Hop Reverse Callers",
                    *(f"- `{r['symbol']}` <- `{r['file']}:{r['line']}`: `{r['excerpt']}`" for r in symbol_callers),
                ]))
        if group:
            blocks = [heading]
            # Absolute character offsets in the joined sections, independent of header-like file content.
            section_start = sum(len(section) + len(separator) for section in sections)
            block_start = section_start + len(heading) + len(separator)
            for rel, body in group:
                if body is None:
                    deliveries.append(FileDelivery(path=rel, representation="unavailable", reason="unreadable"))
                    continue
                if isinstance(body, str):
                    text, full_file_sha256, bytes_capped = body, hashlib.sha256(body.encode()).hexdigest(), False
                else:
                    text, full_file_sha256, bytes_capped = body
                block, outline = _format_file_body(rel, text, max_lines_per_file, symbol_definitions)
                truncated = truncated or outline or bytes_capped
                reasons = [f"lines>{max_lines_per_file}"] if outline else []
                if bytes_capped:
                    reasons.append(f"bytes>{_MAX_FILE_BYTES}")
                blocks.append(block)
                delivery = FileDelivery(
                    path=rel, content_sha256=full_file_sha256,
                    representation="outline" if outline else "ranges" if bytes_capped else "full",
                    reason=";".join(reasons) or None,
                )
                deliveries.append(delivery)
                block_end = block_start + len(block)
                block_spans.append((block_start, block_end, delivery))
                block_start = block_end + len(separator)
            if len(blocks) > 1:
                sections.append(separator.join(blocks))

    budget = max(0, int(max_chars))
    parts: list[str] = []
    used = 0
    marker = "\n... [truncated]"
    marker_chars = 0
    for sec in sections:
        sep = separator if parts else ""
        if used + len(sep) + len(sec) <= budget:
            parts.append(sep + sec)
            used += len(sep) + len(sec)
            continue
        truncated = True
        rem = budget - used - len(sep)
        if rem > 0:
            if rem > len(marker) + 4:
                snippet = sec[: rem - len(marker)].rstrip() + marker
                marker_chars = len(marker)
            else:
                snippet = sec[:rem]
            parts.append(sep + snippet)
        break

    rendered = "".join(parts)
    if len(rendered) > budget:
        rendered, truncated = rendered[:budget], True
    content_end = len(rendered) - marker_chars
    for start, end, delivery in block_spans:
        if content_end < start + len(f"#### `{delivery.path}`"):
            delivery.representation = "omitted"
            delivery.reason = "budget_omitted"
            continue
        delivery.rendered_bytes = len(rendered[start:min(end, content_end)].encode("utf-8"))
        if content_end < end:
            if delivery.representation == "full":
                delivery.representation = "ranges"
            delivery.reason = "budget_truncated"
    return rendered, truncated, deliveries


def _extract_check_referenced_files(
    work_dir: Path,
    work_resolved: Path,
    all_checks: Sequence[AcceptanceCriterion] | None,
    *,
    exclude: set[str],
    allowed_paths: list[str],
    defer_read: bool = False,
) -> list[str]:
    """Extract safe, non-secret, non-binary relative repo files referenced by grading check commands."""
    if not all_checks:
        return []
    found: set[str] = set()
    for check in all_checks:
        cmd = str(check.check or "").strip()
        if not cmd:
            continue
        try:
            tokens = shlex.split(cmd, posix=False)
        except ValueError:
            tokens = cmd.split()
        for raw_tok in tokens:
            tok = raw_tok.strip()
            if len(tok) >= 2 and tok[0] == tok[-1] and tok[0] in ("'", '"'):
                tok = tok[1:-1].strip()
            tok = tok.lstrip("(").rstrip(";,)")
            if len(tok) >= 2 and tok[0] == tok[-1] and tok[0] in ("'", '"'):
                tok = tok[1:-1].strip()
            if not tok or tok.startswith("-"):
                continue
            if "::" in tok:
                tok = tok.split("::", 1)[0]
            if not tok or tok.startswith(("/", "\\")) or (len(tok) >= 2 and tok[1] == ":"):
                continue
            if any(ch in tok for ch in ("*", "?", "[")):
                continue
            norm = _normalize_rel(tok)
            if norm is None or norm in exclude or norm in found:
                continue
            if allowed_paths and not path_matches_any(norm, allowed_paths):
                continue
            if _safe_entry(work_dir, work_resolved, norm) is None:
                continue
            if not defer_read and _read_text_safe(work_dir, work_resolved, norm) is None:
                continue
            found.add(norm)
    return sorted(found)


def _resolve_pack_files(
    work_dir: Path, work_resolved: Path, brief: TaskBrief,
    all_checks: Sequence[AcceptanceCriterion] | None, allowed_paths: list[str],
    *, defer_read: bool = False,
) -> tuple[list[str], list[str], list[str], list[str] | None]:
    ws_files, walk_cache = _resolve_patterns(work_dir, work_resolved, brief.write_scope, None)
    raw_extra, walk_cache = _resolve_patterns(work_dir, work_resolved, brief.files, walk_cache)
    if allowed_paths:
        ws_files = [p for p in ws_files if path_matches_any(p, allowed_paths)]
        raw_extra = [p for p in raw_extra if path_matches_any(p, allowed_paths)]
    ws_set = set(ws_files)
    brief_extra_files = [f for f in raw_extra if f not in ws_set]
    check_files = _extract_check_referenced_files(
        work_dir, work_resolved, all_checks, exclude=ws_set | set(brief_extra_files), allowed_paths=allowed_paths,
        defer_read=defer_read,
    )
    return ws_files, brief_extra_files, check_files, walk_cache


_INDEX_ERRORS = (OSError, ValueError, RuntimeError, sqlite3.Error, subprocess.SubprocessError)
_IDENTIFIER = re.compile(r"\b[A-Za-z_]\w*\b")
_PATH_HINT = re.compile(
    r"(?<![\w.-])(?:(?:[\w.-]+[/\\])+[\w-]+(?:\.[\w-]+)*|[\w-]+\.[a-zA-Z0-9]{1,8}\b(?!\s*\())"
)
_NESTED_DEF = re.compile(r"^\s+(?:(?:async\s+)?def|class)\s+([A-Za-z_]\w*)\b")
_CODE_USE = re.compile(
    r"\b(?:def|class|function|fn|func|interface|struct|const|let|var)\s+([A-Za-z_]\w*)"
    r"|\b([A-Za-z_]\w*)\s*\("
)
_PROSE = frozenset("a an and as at by check for from in inspect of on or output the to verify with".split())
_Symbols = dict[str, list[dict[str, Any]]]


@dataclass
class _TargetTokens:
    exact_ids: set[str]
    path_hints: set[str]
    fallback_ids: set[str]


def _target_tokens(text: str) -> _TargetTokens:
    paths: set[str] = set()

    def strip_path(match: re.Match[str]) -> str:
        path = Path(match[0].replace("\\", "/"))
        paths.update((path.name, path.stem))
        return " "

    stripped = _PATH_HINT.sub(strip_path, text)
    exact = set(_IDENTIFIER.findall(stripped))
    explicit = set(re.findall(r"(?:`|::)([A-Za-z_]\w*)\b", stripped))
    explicit.update(m[1] or m[2] for m in _CODE_USE.finditer(stripped))
    fallback = {
        name for name in exact if name.casefold() not in _PROSE
        and (name in explicit or re.search(r"[_\d]|[a-z][A-Z]|[A-Z][A-Z][a-z]", name))
    }
    return _TargetTokens(exact, paths, fallback)


def _resolve_index_workspace_mode(work_dir: Path, project_root: Path) -> str:
    def normalized(path: Path) -> str:
        return os.path.normcase(str(path.resolve()))

    def probe(root: Path) -> tuple[str, str]:
        result = index_source._run_git_readonly(
            root, ["rev-parse", "--path-format=absolute", "--show-toplevel", "--git-common-dir"], timeout=3.0,
        )
        result.check_returncode()
        top, common = result.stdout.decode().splitlines()
        return normalized(Path(top)), normalized(Path(common))

    work, project = normalized(work_dir), normalized(project_root)
    if work == project:
        return "host_direct"
    try:
        wt_top, wt_common = probe(work_dir)
        proj_top, proj_common = probe(project_root)
        if wt_top == work and proj_top == project and wt_common == proj_common:
            return "linked_worktree"
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    return "local_direct"


def _worktree_delta(
    root: Path, meta: code_index.IndexGenerationMeta, assume_clean: bool,
) -> tuple[set[str], dict[str, str]]:
    # The donor may include uncommitted host edits even at identical HEADs.
    delta = set(meta.prev_dirty_paths)
    head, unborn = index_source._git_head_commit(root)
    if unborn or not meta.head_commit:
        raise ValueError("missing worktree or donor HEAD")
    if head != meta.head_commit:
        if not index_source._git_commit_reachable(root, meta.head_commit):
            raise ValueError("unreachable donor HEAD")
        diff = index_source._run_git_readonly(
            root, ["diff-tree", "-r", "--raw", "-z", "--no-renames", "--no-abbrev", meta.head_commit, head],
        )
        diff.check_returncode()
        delta.update(*index_source.parse_git_diff_tree_raw_z(diff.stdout))
    present: set[str] = set()
    if not assume_clean:
        status = index_source._git_status(root)
        if status is None:
            raise ValueError("incomplete worktree status")
        present, deleted, dirty = status
        delta.update(present, deleted, dirty)
    canonical: dict[str, str] = {}
    if sys.platform == "win32" and delta:
        buckets = {os.path.normcase(p): p for p in sorted(delta)}
        for rel in sorted(present):
            canonical.setdefault(os.path.normcase(rel), rel)
        if buckets.keys() - canonical.keys():
            tracked, ok = index_source._collect_git_tracked_paths(root, head)
            if not ok:
                raise ValueError("incomplete HEAD paths")
            for rel in sorted(tracked):
                if (key := os.path.normcase(rel)) in buckets:
                    canonical.setdefault(key, rel)
        resolved = root.resolve()
        for key in sorted(buckets.keys() - canonical.keys()):
            with _open_file_fd_safe(root, resolved, buckets[key], require_single_link=True) as fd:
                final = _win32_final_path_for_fd(fd) if fd is not None else None
                if final:
                    canonical[key] = Path(final).relative_to(resolved).as_posix()
        delta.update(canonical.values())
    return delta, canonical


@dataclass
class _PackIndex:
    paths: OhBrosPaths
    root: str
    connection: sqlite3.Connection
    meta: code_index.IndexGenerationMeta
    snapshot: Path
    donor_identity: str = ""

    def query(self, query: dict[str, Any], cursor: str | None = None) -> dict[str, Any]:
        page = code_index.query_pinned_connection(
            self.connection, self.meta, self.snapshot, self.paths, query, cursor_token=cursor,
        )
        if not page.get("ok"):
            raise ValueError("incomplete pinned query")
        return page


def _pin_pack_index(
    stack: ExitStack, paths: OhBrosPaths, work_dir: Path, project_root: Path, network_policy: str, assume_clean: bool,
) -> tuple[_PackIndex, set[str], dict[str, str]]:
    mode = _resolve_index_workspace_mode(work_dir, project_root)
    root = work_dir if mode == "local_direct" else project_root
    linked = mode == "linked_worktree"
    pin = stack.enter_context(code_index.open_pinned_sealed_snapshot(paths, root)) if linked else None
    if pin is None:
        result = index_source.sync_code_index(root, paths=paths, network_policy=network_policy)
        if not result.ok or not result.committed:
            raise ValueError("index sync unavailable")
        pin = stack.enter_context(code_index.open_pinned_sealed_snapshot(paths, root))
        if pin is None or pin[1].generation != result.generation or pin[1].tree_key != result.tree_key:
            raise ValueError("index generation unavailable")
    index = _PackIndex(paths, str(root.resolve()), *pin)
    if not linked:
        return index, set(), {}
    meta = index.meta
    if meta.source_coverage != "complete" or not meta.is_current:
        raise ValueError("partial donor")
    index.donor_identity = f"donor:{meta.tree_key}:g{meta.generation}"
    delta, canonical = _worktree_delta(work_dir, meta, assume_clean)
    return index, delta, canonical


def _observe_files(
    root: Path, resolved: Path, included: set[str], delta: set[str], canonical: dict[str, str],
) -> tuple[dict[str, safe_io.StableReadResult], str]:
    reads: dict[str, safe_io.StableReadResult] = {}
    digest = hashlib.sha256()
    for rel in sorted(included | delta):
        sr = None
        if canonical.get(os.path.normcase(rel), rel) == rel:
            sr = safe_io.read_file_stable_dual_digest(
                root, resolved, rel, max_bytes=_MAX_FILE_BYTES, require_single_link=True,
                strict_utf8_no_nul=True, report_oversized=True,
            )
            if sr and sr.oversized and rel in included:
                sr = safe_io.read_file_stable_oversized_preview(
                    root, resolved, rel, max_preview_bytes=_MAX_FILE_BYTES, require_single_link=True,
                )
        marker = "UNREADABLE" if rel in included else "TOMB"
        if sr and not sr.unstable_source and sr.raw_sha256:
            reads[rel] = sr
            marker = sr.raw_sha256
        digest.update(json.dumps([rel, marker]).encode())
    return reads, digest.hexdigest()


def _rank(name: str, goal: set[str], background: set[str]) -> int:
    return 0 if name in goal else 1 if name in background else 2


def _pack_symbols(
    index: _PackIndex | None, reads: dict[str, safe_io.StableReadResult], included: list[str], delta: set[str],
    seeds: list[str], goal: set[str], background: set[str], scope: list[str],
) -> tuple[_Symbols, list[dict[str, Any]], bool]:
    symbols: _Symbols = {}
    masked = {os.path.normcase(p) for p in delta}
    partial = any(p not in reads or reads[p].oversized for p in included)
    if index:
        partial |= (index.meta.source_coverage != "complete" or index.meta.coverage != "complete"
                    or not index.meta.negative_result_authoritative)
        targets = [p for p in included if p in reads and not reads[p].oversized and os.path.normcase(p) not in masked]
        for start in range(0, len(targets), 60):
            batch = targets[start:start + 60]
            page = index.query({"op": "file_outline", "paths": batch, "limit": len(batch)})
            for row in page["items"]:
                rel = row["rel_path"]
                if rel in batch and row["raw_sha256"] == reads[rel].raw_sha256:
                    symbols[rel] = row["symbols"]
    # A missing or stale outline (including an explicit ignored file) also shadows donor references.
    local = set(included) - symbols.keys()
    masked.update(os.path.normcase(p) for p in local)
    refs: dict[str, dict[tuple[str, int], str]] = defaultdict(dict)
    for rel in sorted((local | delta) & reads.keys()):
        sr = reads[rel]
        if sr.oversized or (rel not in local and not seeds):
            continue
        try:
            blob = index_source.extract_l1_blob(
                rel_path=rel, raw_sha256=sr.raw_sha256, rendered_sha256=sr.rendered_sha256,
                rendered_text=sr.rendered_text, line_table=sr.line_table, byte_size=sr.size,
            )
        except (ValueError, RecursionError):
            # Even the uncached fallback may encounter a file too deeply nested for ast.parse.
            if index:
                raise
            partial = True
            continue
        partial |= blob.refs_state != "complete"
        if rel in local:
            symbols[rel] = [vars(sym) for sym in blob.symbols]
        if seeds and (not scope or path_matches_any(rel, scope)):
            for ref in blob.refs:
                refs[ref.target_name].setdefault((rel, ref.line), ref.ref_kind)

    callers: list[dict[str, Any]] = []
    names = dict.fromkeys(s["name"] for p in seeds if p in reads for s in symbols.get(p, []) if s["name"])
    partial |= len(names) > 20
    for name in sorted(names, key=lambda n: _rank(n, goal, background))[:20]:
        matches = refs[name]
        if index:
            cursor = None
            query = {"op": "find_references", "symbol": name, "limit": code_index.MAX_QUERY_LIMIT}
            for page_no in range(4):
                page = index.query(query, cursor)
                partial |= not page["negative_result_authoritative"]
                for row in page["items"]:
                    rel = row["rel_path"]
                    if os.path.normcase(rel) not in masked and (not scope or path_matches_any(rel, scope)):
                        matches.setdefault((rel, row["line"]), row["ref_kind"])
                if not page["has_more"]:
                    break
                if page_no == 3 or len(matches) > 20:
                    partial = True
                    break
                cursor = page["next_cursor"]
        partial |= len(matches) > 20
        for (rel, line), kind in sorted(matches.items())[:20]:
            if len(callers) == _MAX_TOTAL_CALLERS:
                return symbols, callers, True
            callers.append({"symbol": name, "file": rel, "line": line, "snippet": f"{kind} {name}"})
    return symbols, callers, partial


def _fence(text: str) -> str:
    return "`" * max(3, 1 + max(map(len, re.findall(r"`+", text)), default=0))


def _skeletons(
    symbols: _Symbols, goal: set[str], background: set[str], avail_chars: int, avail_bytes: int | None,
) -> tuple[str, set[str], bool]:
    """Charge file framing only on first use, and both fences whenever a later line widens them."""
    heading = "### L1 Compact Skeletons"
    ranked = {p: sorted(rows, key=lambda s: _rank(s["name"], goal, background))
              for p, rows in sorted(symbols.items()) if rows}
    count = sum(map(len, ranked.values()))
    if not count:
        return "", set(), False

    def footer(n: int, files: int) -> str:
        return f"\n... (+{n} more symbols across {files} files; use Read/Grep or file_outline)"

    # Leave room for excerpts even when the outline alone could consume the entire pack.
    char_cap = min(avail_chars, max(300, avail_chars // 3), 6000)
    byte_cap = min(avail_bytes, max(300, avail_bytes // 3), 12000) if avail_bytes is not None else sys.maxsize
    soft_cap = min(1800, max(300, char_cap // len(ranked)))
    reserve = len(heading + footer(count, len(ranked)))
    chars, byte_room = char_cap - reserve, byte_cap - reserve
    groups: dict[str, list[str]] = defaultdict(list)
    widths: dict[str, int] = defaultdict(int)
    lengths: dict[str, int] = defaultdict(int)
    active = list(ranked)
    position = 0
    while active and min(chars, byte_room) > 0:
        following = []
        for rel in active:
            sym = ranked[rel][position]
            name = sym["qualified_name"] or sym["name"]
            line = f"L{sym['start_line']}-{sym['end_line']}: {sym['kind']} {name}"[:140]
            width = max(widths[rel], len(_fence(line)))
            framing = "" if position else f"\n#### `{rel}` (L1 skeleton)\n\n"
            charge = framing + line + "\n" + "`" * (2 * (width - widths[rel]))
            if lengths[rel] + len(line) > soft_cap or len(charge) > chars or len(charge.encode()) > byte_room:
                continue
            chars -= len(charge)
            byte_room -= len(charge.encode())
            groups[rel].append(line)
            widths[rel] = width
            lengths[rel] += len(line) + 1
            count -= 1
            if position + 1 < len(ranked[rel]):
                following.append(rel)
        position += 1
        active = following
    if not groups:
        return heading + "\n... (elided)", set(), True
    sections = [heading]
    for rel, lines in groups.items():
        fence = "`" * widths[rel]
        sections.extend((f"#### `{rel}` (L1 skeleton)", fence, *lines, fence))
    remaining_files = sum(len(groups.get(p, [])) < len(rows) for p, rows in ranked.items())
    return "\n".join(sections) + (footer(count, remaining_files) if count else ""), set(groups), bool(count)


def _targeted_ranges(
    lines: list[str], symbols: list[dict[str, Any]], goal: _TargetTokens, background: set[str], limit: int,
) -> list[tuple[int, int]]:
    total = len(lines)
    unmatched = goal.exact_ids.copy()
    hits, secondary, generic = [], [], []
    for sym in symbols:
        lo, hi = sym["start_line"], sym["end_line"]
        span = (lo, hi)
        if lo == hi:
            span = max(1, lo - 5), min(total, lo + 45)
            generic.append(span)
        if sym["name"] in goal.exact_ids:
            hits.append(span)
            unmatched.discard(sym["name"])
        elif sym["name"] in background:
            secondary.append((lo, hi))

    # A later nested declaration takes precedence over all earlier mentions of the same name.
    preferred: dict[str, tuple[int, int]] = {}
    for ln, line in enumerate(lines, 1):
        if not unmatched:
            break
        nested = _NESTED_DEF.match(line)
        if nested and nested[1] in unmatched:
            unmatched.remove(nested[1])
            hits.append((ln, min(total, ln + 45)))
        found = unmatched.intersection(_IDENTIFIER.findall(line))
        if not found:
            continue
        header = line.lstrip().startswith(("#", "//", "/*", "*", "import ", "from ", "use "))
        uses = set() if header else {m[1] or m[2] for m in _CODE_USE.finditer(line)}
        for name in found:
            if name in goal.fallback_ids or (name in uses and name.casefold() not in _PROSE):
                rank = 0 if name in uses else 2 if header else 1
                preferred[name] = min(preferred.get(name, (3, 0)), (rank, ln))
    fallback = sorted((ln, min(total, ln + 45)) for name, (_, ln) in preferred.items() if name in unmatched)

    chosen: set[int] = set()
    for active in (hits, fallback, secondary, generic, [(1, min(total, limit))]):
        while active and len(chosen) < limit:
            share = max(1, (limit - len(chosen)) // len(active))
            following = []
            for start, end in active:
                if len(chosen) >= limit:
                    break
                target = min(limit, len(chosen) + share)
                while start <= min(total, end) and len(chosen) < target:
                    chosen.add(start)
                    start += 1
                if start <= min(total, end):
                    following.append((start, end))
            active = following
    merged: list[tuple[int, int]] = []
    for n in sorted(chosen):
        if merged and n == merged[-1][1] + 1:
            merged[-1] = merged[-1][0], n
        else:
            merged.append((n, n))
    return merged


def _body_block(
    rel: str, sr: safe_io.StableReadResult, symbols: list[dict[str, Any]], goal: _TargetTokens, background: set[str],
    limit: int, pack_id: str,
) -> tuple[ContextBlock, FileDelivery, list[DeliveredInterval]]:
    total = sr.line_table.line_count
    lang = Path(rel).suffix.lstrip(".").lower()
    body = sr.rendered_text.removesuffix("\n")
    reason = None
    spans = [(1, total)] if total else []
    if sr.oversized:
        reason = f"bytes>{_MAX_FILE_BYTES}"
        fence = _fence(body)
        content = f"#### `{rel}` (preview — partial excerpt, inspect unseen lines via Read/Grep)\n{fence}{lang}\n{body}\n{fence}"
        spans = []  # The preview can end within a physical line. Never issue full-line receipts for it.
    elif total <= limit:
        fence = _fence(body)
        content = f"#### `{rel}`\n{fence}{lang}\n{body}\n{fence}"
    else:
        reason = "v5_targeted_range"
        lines = body.split("\n")
        spans = _targeted_ranges(lines, symbols, goal, background, limit)
        chunks = []
        for lo, hi in spans:
            chunk = "\n".join(lines[lo - 1:hi])
            fence = _fence(chunk)
            chunks.append(f"#### `{rel}` (targeted physical lines L{lo}-L{hi} of {total} "
                          f"— partial excerpt, inspect unseen lines via Read/Grep)\n{fence}{lang}\n{chunk}\n{fence}")
        content = "\n\n".join(chunks)

    block = ContextBlock(
        id=f"blk:range:{rel}" if reason else f"blk:body:{rel}", kind="targeted_range" if reason else "file_body",
        priority=3, path=rel, source_range=spans[0] if spans else None, raw_sha256=sr.raw_sha256,
        rendered_sha256=sr.rendered_sha256, representation="ranges" if reason else "full",
        content=content, provenance=reason or "stable_read",
    )
    delivery = FileDelivery(path=rel, representation="ranges" if reason else "full", reason=reason,
                            rendered_bytes=len(content.encode()), content_sha256=sr.raw_sha256)
    manifest = [
        DeliveredInterval(rel_path=rel, start_line=lo, end_line=hi, content_sha256=sr.raw_sha256,
                          ref=f"{pack_id}:{rel}" + (f":{lo}-{hi}" if reason else ""))
        for lo, hi in spans
    ]
    return block, delivery, manifest


def _v5_cache_path(cache_dir: Path | None, pack_id: str) -> Path | None:
    if cache_dir is None:
        return None
    path = cache_dir / f"{pack_id}.json"
    try:
        if is_reparse_or_symlink(cache_dir) or is_reparse_or_symlink(path):
            return None
        return path
    except OSError:
        return None


def _load_v5_cache(
    cache_dir: Path | None, pack_id: str, index: _PackIndex | None, included: list[str], scope: list[str],
    *, include_callers: bool, full: bool, max_chars: int, max_utf8_bytes: int | None, baseline: bool,
) -> ContextPack | None:
    path = _v5_cache_path(cache_dir, pack_id)
    if path is None:
        return None
    try:
        if not path.is_file():
            return None
        cached = ContextPack.model_validate_json(safe_io._arena_file(path.parent, path, path.stat().st_size))
    except (OSError, ValueError, RecursionError):
        return None
    if (
        cached.pack_id != pack_id or cached.pack_version != _PACK_FORMAT_VERSION_V5
        or cached.included_files != included or [d.path for d in cached.deliveries] != included
        or cached.code_index_used != (index is not None)
        or cached.code_index_root != (index.root if index else "")
        or cached.code_index_tree_key != (index.meta.tree_key if index else "")
        or cached.code_index_generation != (index.meta.generation if index else 0)
        or cached.rendered_markdown != "\n\n".join(b.content for b in cached.blocks)
        or cached.char_count != len(cached.rendered_markdown)
    ):
        return None
    paths = set(included)
    if (
        any(b.path and b.path not in paths for b in cached.blocks)
        or any(m.rel_path not in paths or not m.ref.startswith(f"{pack_id}:") for m in cached.delivered_manifest)
        or any(str(s.get("file")) not in paths for s in cached.symbol_definitions)
        or (scope and any(not path_matches_any(str(c.get("file")), scope) for c in cached.symbol_callers))
    ):
        return None
    has_callers = any(b.id == "blk:callers" or b.kind == "callers" for b in cached.blocks)
    if (has_callers != bool(cached.symbol_callers) or len(cached.symbol_callers) > 40
            or (not include_callers and (has_callers or cached.callers_partial))):
        return None
    if full and (
        cached.truncated or cached.mandatory_overflow
        or any(d.representation != "full" for d in cached.deliveries)
        or [b.path for b in cached.blocks if b.kind == "file_body"] != included
        or (baseline and not any(b.id == "blk:baseline" for b in cached.blocks))
        or len(cached.rendered_markdown) > max_chars
        or (max_utf8_bytes is not None and len(cached.rendered_markdown.encode()) > max_utf8_bytes)
    ):
        return None
    return cached.model_copy(update={"cache_hit": True})


def _build_context_pack_v5(
    *, work_dir: Path, work_resolved: Path, project_root: Path, base_commit: str | None, brief: TaskBrief,
    grading_checks: list[dict[str, Any]], baseline_dict: dict[str, Any], ws_files: list[str],
    brief_extra_files: list[str], check_files: list[str], cache_dir: Path | None, max_chars: int,
    max_lines_per_file: int, max_utf8_bytes: int | None, scope: list[str], include_callers: bool,
    omit_grading_check_ids: Collection[str] | None, code_index_enabled: bool, paths: OhBrosPaths | None, assume_clean: bool,
) -> ContextPack:
    goal = _target_tokens(brief.goal)
    background = _target_tokens(brief.background).exact_ids
    index = None
    delta: set[str] = set()
    canonical: dict[str, str] = {}
    with ExitStack() as stack:
        if code_index_enabled and paths is not None:
            try:
                index, delta, canonical = _pin_pack_index(
                    stack, paths, work_dir, project_root, str(brief.network_policy or "auto"), assume_clean,
                )
            except _INDEX_ERRORS:
                index = None
        if code_index_enabled and (not index or index.meta.source_coverage != "complete"):
            cache_dir = None

        def spelling(rel: str) -> str:
            return canonical.get(os.path.normcase(rel), rel)

        ws, extra, checks = (list(map(spelling, group)) for group in (ws_files, brief_extra_files, check_files))
        primary = list(dict.fromkeys([*ws, *extra]))
        included_files = list(dict.fromkeys([*primary, *checks]))
        reads, digest = _observe_files(work_dir, work_resolved, set(included_files), delta, canonical)

        def pack_key(*, full: bool) -> str:
            inputs: dict[str, Any] = {
                "v": "v5.2", "domain": "full" if full else "ranked", "parser_version": code_index.PARSER_VERSION,
                "access": brief.access, "network_policy": brief.network_policy or "auto",
                "effective_include_callers": include_callers and not full,
                "code_index_enabled": code_index_enabled, "index_gen": index.meta.generation if index else 0,
                "index_tree_key": index.meta.tree_key if index else "", "donor_identity": index.donor_identity if index else "",
                "index_root": index.root if index else "", "snapshot": index.snapshot.name if index else "",
                "worktree_overlay_digest": digest, "max_utf8_bytes": "full_fit" if full else max_utf8_bytes,
                "included_files": included_files, "ws": ws, "extra": extra, "check": checks,
            }
            if not full:
                inputs.update(role=brief.role, goal_sha256=hashlib.sha256(brief.goal.encode()).hexdigest(),
                              background_sha256=hashlib.sha256(brief.background.encode()).hexdigest())
            return _compute_pack_id(
                project_root=project_root, commit_or_fp=base_commit or digest,
                write_scope=list(map(normalize_pattern, brief.write_scope)), files=list(map(normalize_pattern, brief.files)),
                grading_checks=grading_checks, baseline_map=baseline_dict, max_chars=max_chars,
                max_lines_per_file=max_lines_per_file, include_callers=include_callers and not full, allowed_paths=scope,
                omit_grading_check_ids=omit_grading_check_ids, v5_extra=inputs,
            )

        def lookup(key: str, *, full: bool) -> ContextPack | None:
            return _load_v5_cache(
                cache_dir, key, index, included_files, scope, include_callers=include_callers and not full,
                full=full, max_chars=max_chars, max_utf8_bytes=max_utf8_bytes, baseline=bool(baseline_dict),
            )

        ranked_id = pack_key(full=False)
        if cached := lookup(ranked_id, full=False):
            return cached
        try:
            symbols, indexed_callers, partial = _pack_symbols(
                index, reads, included_files, delta, primary if include_callers and index else [],
                goal.exact_ids, background, scope,
            )
        except _INDEX_ERRORS:
            # A failed query invalidates the entire pin. Reuse the same observations, never re-open files.
            cache_dir = index = None
            ranked_id = pack_key(full=False)
            symbols, indexed_callers, partial = _pack_symbols(
                None, reads, included_files, set(), [], goal.exact_ids, background, scope,
            )

    callers_partial = include_callers and (
        partial or not index or index.meta.coverage != "complete" or not index.meta.negative_result_authoritative
        or len(indexed_callers) > 40
    )
    limit = max(1, max_lines_per_file)
    can_share = not indexed_callers and not partial and not callers_partial and all(
        rel in reads and not reads[rel].oversized and reads[rel].line_table.line_count <= limit for rel in included_files
    )
    grading_blocks: list[ContextBlock] = []
    omitted_ids = set(omit_grading_check_ids or ())
    if grading_checks:
        check_lines = ["### Grading Checks"]
        for c in grading_checks:
            cid = str(c["id"])
            if cid in omitted_ids:
                check_lines.append(f"- `{cid}` ({c['mode']}): (see Acceptance Criteria above)")
            else:
                check_lines.append(f"- `{cid}` ({c['mode']}): `{c['cmd']}`")
        grading_blocks.append(
            ContextBlock(
                id="blk:grading",
                kind="grading",
                priority=1,
                mandatory=True,
                content="\n".join(check_lines),
                provenance="host:checks",
            )
        )

    grading = grading_blocks[0].content + "\n\n" if grading_blocks else ""
    for full in (True, False):
        if full and not can_share:
            continue
        tokens = _TargetTokens(set(), set(), set()) if full else goal
        secondary = set() if full else background
        skeleton, rendered_paths, elided = _skeletons(
            symbols, tokens.exact_ids, secondary, max_chars - len(grading),
            max_utf8_bytes - len(grading.encode()) if max_utf8_bytes is not None else None,
        )
        if full:
            mandatory = (grading + skeleton).removesuffix("\n\n")
            if (elided or len(mandatory) > max_chars
                    or (max_utf8_bytes is not None and len(mandatory.encode()) > max_utf8_bytes)):
                continue
            pack_id = pack_key(full=True)
            if cached := lookup(pack_id, full=True):
                return cached
        else:
            pack_id = ranked_id
        pack = _render_v5(
            pack_id=pack_id, base_commit=base_commit, included_files=included_files, ws_set=set(ws),
            reads=reads, symbols=symbols, goal=tokens, background=secondary, index=index,
            blocks=grading_blocks.copy(), grading_checks=grading_checks, baseline_dict=baseline_dict,
            skeleton=skeleton, rendered_paths=rendered_paths, elided=elided,
            visible_callers=indexed_callers[:40] if include_callers else [], callers_partial=callers_partial,
            max_chars=max_chars, max_utf8_bytes=max_utf8_bytes, limit=limit,
        )
        if not full or (not pack.truncated and (not baseline_dict or any(b.id == "blk:baseline" for b in pack.blocks))):
            break

    if path := _v5_cache_path(cache_dir, pack.pack_id):
        try:
            write_text_atomic(path, pack.model_dump_json(indent=2))
            pack._cache_persisted = path.is_file()
        except OSError:
            pass
    return pack


def _render_v5(
    *, pack_id: str, base_commit: str | None, included_files: list[str], ws_set: set[str],
    reads: dict[str, safe_io.StableReadResult], symbols: _Symbols, goal: _TargetTokens, background: set[str],
    index: _PackIndex | None, blocks: list[ContextBlock], grading_checks: list[dict[str, Any]],
    baseline_dict: dict[str, Any], skeleton: str, rendered_paths: set[str], elided: bool,
    visible_callers: list[dict[str, Any]], callers_partial: bool, max_chars: int, max_utf8_bytes: int | None, limit: int,
) -> ContextPack:
    index_gen = index.meta.generation if index else 0
    deliveries: dict[str, FileDelivery] = {}
    delivered_manifest: list[DeliveredInterval] = []
    if skeleton:
        blocks.append(
            ContextBlock(
                id="blk:skeletons",
                kind="skeleton",
                priority=2,
                mandatory=True,
                content=skeleton,
                provenance=f"code_index:gen={index_gen}" if index else "direct:outline",
            )
        )
    mandatory = "\n\n".join(b.content for b in blocks)
    char_room = max_chars - len(mandatory)
    byte_room = max_utf8_bytes - len(mandatory.encode()) if max_utf8_bytes is not None else sys.maxsize
    mandatory_overflow = min(char_room, byte_room) < 0
    needs_heading = True

    def keep(block: ContextBlock) -> bool:
        nonlocal char_room, byte_room, needs_heading
        header = "### Targeted Code Excerpts" if block.path and needs_heading else ""
        extra = ("\n\n" if blocks else "") + (header + "\n\n" if header else "") + block.content
        extra_bytes = len(extra.encode())
        if len(extra) > char_room or extra_bytes > byte_room:
            return False
        char_room -= len(extra)
        byte_room -= extra_bytes
        if header:
            blocks.append(ContextBlock(id="blk:excerpts", kind="notice", priority=3, content=header))
            needs_heading = False
        blocks.append(block)
        return True

    def body_tier(rel: str) -> int:
        if rel in ws_set:
            return 0
        path = Path(rel)
        if path.name in goal.path_hints or path.stem in goal.path_hints or path.stem in goal.exact_ids:
            return 1
        return 1 if any(s["name"] in goal.exact_ids for s in symbols.get(rel, [])) else 2

    for rel in sorted(included_files, key=body_tier):
        sr = reads.get(rel)
        if sr is None:
            deliveries[rel] = FileDelivery(path=rel, representation="unavailable", reason="unreadable")
            continue
        block, delivery, manifest = _body_block(
            rel, sr, symbols.get(rel, []), goal, background, limit, pack_id,
        )
        if keep(block):
            delivered_manifest.extend(manifest)
        else:
            delivery.representation = "outline" if rel in rendered_paths else "omitted"
            delivery.rendered_bytes = 0
            delivery.reason = "budget_exceeded"
        deliveries[rel] = delivery
    if baseline_dict:
        base_lines = ["### Baseline"]
        for cid, b in sorted(baseline_dict.items()):
            base_lines.append(f"- `{cid}`: exit={b.get('exit_code')} passed={b.get('passed')}")
        keep(ContextBlock(id="blk:baseline", kind="baseline", priority=4, content="\n".join(base_lines),
                          provenance="host:baseline"))
    if visible_callers:
        caller_lines = ["### Indexed 1-Hop References"]
        for c in visible_callers:
            caller_lines.append(f"- `{c['symbol']}` <- `{c['file']}:{c['line']}` ({c['snippet']})")
        accepted = keep(
            ContextBlock(
                id="blk:callers",
                kind="callers",
                priority=4,
                mandatory=False,
                content="\n".join(caller_lines),
                provenance=f"code_index:gen={index_gen}",
            )
        )
        if not accepted:
            visible_callers = []
            callers_partial = True

    truncated = mandatory_overflow or elided or any(d.representation != "full" for d in deliveries.values())
    rendered = "\n\n".join(b.content for b in blocks)
    symbol_definitions = [
        {"file": p, "line": s["start_line"], "kind": s["kind"], "name": s["qualified_name"] or s["name"]}
        for p, rows in symbols.items() for s in rows
    ]
    return ContextPack(
        pack_id=pack_id,
        base_commit=str(base_commit or ""),
        pack_version=_PACK_FORMAT_VERSION_V5,
        included_files=included_files,
        deliveries=[deliveries[p] for p in included_files],
        delivered_manifest=delivered_manifest,
        blocks=blocks,
        symbol_definitions=sorted(symbol_definitions, key=lambda d: (d["file"], d["line"], d["name"])),
        symbol_callers=visible_callers,
        grading_checks=grading_checks,
        baseline_excerpts=baseline_dict,
        rendered_markdown=rendered,
        char_count=len(rendered),
        truncated=truncated,
        mandatory_overflow=mandatory_overflow,
        cache_hit=False,
        code_index_used=index is not None,
        code_index_generation=index_gen,
        code_index_tree_key=index.meta.tree_key if index else "",
        code_index_root=index.root if index else "",
        mandatory_skeleton_bytes=len(skeleton.encode()),
        callers_partial=callers_partial,
    )


def build_context_pack(
    *, work_dir: Path, project_root: Path, base_commit: str | None, brief: TaskBrief, contract: ProjectContract,
    all_checks: Sequence[AcceptanceCriterion] | None = None, baseline_map: Mapping[str, Mapping[str, Any]] | None = None,
    cache_dir: Path | None = None, max_chars: int = 20_000, max_lines_per_file: int = 120,
    allowed_paths: Sequence[str] | None = None, assume_clean: bool = False, include_callers: bool = False,
    omit_grading_check_ids: Collection[str] | None = None,
    pack_version: str = _PACK_FORMAT_VERSION,
    code_index_enabled: bool = False,
    paths: Any | None = None,
    max_utf8_bytes: int | None = None,
) -> ContextPack:
    """Build or fetch a deterministic, content-addressed `ContextPack` for `brief`.

    `assume_clean=True` asserts (from a trusted caller) that `base_commit` is checked out clean, skipping the
    `git status` probe entirely; it is ignored when no base commit is supplied. One-hop caller extraction is
    opt-in because the regex scan is both expensive and noisy; explicit callers can pass `include_callers=True`.
    """
    _ = contract
    work_resolved = work_dir.resolve()
    grading_checks = [
        {"id": str(c.id), "mode": resolve_check_mode(str(c.id), c.mode), "cmd": str(c.check or "")}
        for c in (all_checks or [])
    ]
    baseline_dict: dict[str, Any] = {str(k): dict(v) for k, v in (baseline_map or {}).items()}
    scope = list(allowed_paths or ())

    if pack_version == _PACK_FORMAT_VERSION_V5:
        ws_files, brief_extra_files, check_files, _ = _resolve_pack_files(
            work_dir, work_resolved, brief, all_checks, scope, defer_read=True,
        )
        return _build_context_pack_v5(
            work_dir=work_dir, work_resolved=work_resolved, project_root=project_root, base_commit=base_commit,
            brief=brief, grading_checks=grading_checks, baseline_dict=baseline_dict, cache_dir=cache_dir,
            ws_files=ws_files, brief_extra_files=brief_extra_files, check_files=check_files, scope=scope,
            max_chars=max_chars, max_lines_per_file=max_lines_per_file, max_utf8_bytes=max_utf8_bytes,
            include_callers=bool((include_callers or code_index_enabled) and brief.role != TaskRole.VERIFY_REVIEW
                                 and code_index_enabled),
            omit_grading_check_ids=omit_grading_check_ids, code_index_enabled=code_index_enabled,
            paths=paths, assume_clean=assume_clean,
        )

    def caller_files(walk_cache: list[str] | None) -> list[str]:
        candidates = walk_cache if walk_cache is not None else _safe_walk_files(work_dir, work_resolved)
        return [p for p in candidates if path_matches_any(p, scope)] if scope else candidates

    resolved_files = None
    callers = None
    if base_commit and assume_clean:
        dirty_paths: list[str] = []
        status_ok = True
    else:
        dirty_paths, status_ok = _git_dirty_paths(work_dir) if base_commit else ([], False)
    if scope:
        dirty_paths = [p for p in dirty_paths if path_matches_any(p, scope)]
    if base_commit and status_ok and not dirty_paths:
        commit_or_fp = base_commit
    else:
        resolved_files = _resolve_pack_files(work_dir, work_resolved, brief, all_checks, scope)
        ws_files, brief_extra_files, check_files, walk_cache = resolved_files
        extra_files = [*brief_extra_files, *check_files]
        if base_commit:
            fingerprint = _content_fingerprint(work_dir, work_resolved, [*dirty_paths, *ws_files, *extra_files])
            commit_or_fp = f"{base_commit}:dirty:{fingerprint}"
        else:
            callers = caller_files(walk_cache) if include_callers else []
            commit_or_fp = _content_fingerprint(work_dir, work_resolved, [*ws_files, *extra_files, *callers])

    pack_id = _compute_pack_id(
        project_root=project_root, commit_or_fp=commit_or_fp, write_scope=brief.write_scope, files=brief.files,
        grading_checks=grading_checks, baseline_map=baseline_dict, max_chars=max_chars, max_lines_per_file=max_lines_per_file,
        include_callers=include_callers, allowed_paths=scope,
        omit_grading_check_ids=omit_grading_check_ids,
    )
    if cache_dir is not None:
        cache_path = cache_dir / f"{pack_id}.json"
        if cache_path.is_file() and not is_reparse_or_symlink(cache_path):
            try:
                cached = ContextPack.model_validate_json(cache_path.read_text(encoding="utf-8"))
                if cached.pack_id == pack_id:
                    return cached.model_copy(update={"cache_hit": True})
            except (OSError, ValueError):
                pass

    if resolved_files is None:
        resolved_files = _resolve_pack_files(work_dir, work_resolved, brief, all_checks, scope)
    ws_files, brief_extra_files, check_files, walk_cache = resolved_files
    extra_files = [*brief_extra_files, *check_files]

    included_files = [*ws_files, *extra_files]
    file_bodies: dict[str, tuple[str, str, bool]] = {}
    for rel in included_files:
        body = _read_text_with_meta_safe(work_dir, work_resolved, rel, max_bytes=_MAX_FILE_BYTES)
        if body is not None:
            file_bodies[rel] = body

    symbol_definitions = sorted(
        [d for rel, (text, _, _) in file_bodies.items() for d in _extract_symbols(rel, text)],
        key=lambda d: (d["file"], d["line"], d["name"]),
    )
    if not include_callers:
        callers = []
    elif callers is None:
        callers = caller_files(walk_cache) if symbol_definitions else []
    symbol_callers = _scan_one_hop_callers(work_dir, work_resolved, symbol_definitions, callers)
    rendered, truncated, deliveries = _render_sections(
        grading_checks=grading_checks, baseline_excerpts=baseline_dict,
        write_scope_bodies=[(r, file_bodies.get(r)) for r in ws_files],
        symbol_definitions=symbol_definitions, symbol_callers=symbol_callers,
        extra_bodies=[(r, file_bodies.get(r)) for r in extra_files],
        max_chars=max_chars, max_lines_per_file=max_lines_per_file,
        omit_grading_check_ids=omit_grading_check_ids,
    )
    pack = ContextPack(
        pack_id=pack_id, base_commit=str(base_commit or ""), included_files=included_files,
        deliveries=deliveries,
        delivered_manifest=[
            DeliveredInterval(rel_path=d.path, start_line=1, end_line=len(_physical_lines(file_bodies[d.path][0])),
                              content_sha256=d.content_sha256, ref=f"{pack_id}:{d.path}")
            for d in deliveries if d.representation == "full" and d.content_sha256 and file_bodies[d.path][0]
        ],
        symbol_definitions=symbol_definitions, symbol_callers=symbol_callers,
        grading_checks=grading_checks, baseline_excerpts=baseline_dict,
        rendered_markdown=rendered, char_count=len(rendered), truncated=truncated, cache_hit=False,
    )
    if cache_dir is not None:
        cache_dir.mkdir(parents=True, exist_ok=True)
        write_text_atomic(cache_dir / f"{pack_id}.json", pack.model_dump_json(indent=2))
    return pack


__all__ = ["ContextBlock", "ContextPack", "build_context_pack"]
