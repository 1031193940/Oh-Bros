"""Deterministic, content-addressed host-side ContextPack pre-hydration (Phase 1 AC-P1.1)."""

from __future__ import annotations

import ast
import codecs
import hashlib
import json
import os
import re
import shlex
import stat
import subprocess
import sys
import time
from collections.abc import Collection, Mapping, Sequence
from contextlib import AbstractContextManager
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from oh_bros.check_rules import resolve_check_mode
from oh_bros.contracts import AcceptanceCriterion, FileDelivery, TaskBrief
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.workspace import safe_io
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
    lines = text.splitlines(keepends=True)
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
    lines = text.splitlines()
    limit = max(1, int(max_lines))
    lang = Path(rel).suffix.lstrip(".").lower()
    if len(lines) <= limit:
        body = "\n".join(lines)
        return f"#### `{rel}`\n```{lang}\n{body}\n```", False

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
        outline.extend([f"```{lang}", *signatures, "```"])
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
            if _read_text_safe(work_dir, work_resolved, norm) is None:
                continue
            found.add(norm)
    return sorted(found)


def _resolve_pack_files(
    work_dir: Path, work_resolved: Path, brief: TaskBrief,
    all_checks: Sequence[AcceptanceCriterion] | None, allowed_paths: list[str],
) -> tuple[list[str], list[str], list[str] | None]:
    ws_files, walk_cache = _resolve_patterns(work_dir, work_resolved, brief.write_scope, None)
    raw_extra, walk_cache = _resolve_patterns(work_dir, work_resolved, brief.files, walk_cache)
    if allowed_paths:
        ws_files = [p for p in ws_files if path_matches_any(p, allowed_paths)]
        raw_extra = [p for p in raw_extra if path_matches_any(p, allowed_paths)]
    ws_set = set(ws_files)
    extra_files = [f for f in raw_extra if f not in ws_set]
    check_files = _extract_check_referenced_files(
        work_dir, work_resolved, all_checks, exclude=ws_set | set(extra_files), allowed_paths=allowed_paths,
    )
    if check_files:
        extra_files = [*extra_files, *check_files]
    return ws_files, extra_files, walk_cache


def _build_context_pack_v5(
    *,
    work_dir: Path,
    work_resolved: Path,
    project_root: Path,
    base_commit: str | None,
    brief: TaskBrief,
    grading_checks: list[dict[str, Any]],
    baseline_dict: dict[str, Any],
    ws_files: list[str],
    extra_files: list[str],
    commit_or_fp: str,
    cache_dir: Path | None,
    max_chars: int,
    max_lines_per_file: int,
    scope: list[str],
    include_callers: bool,
    omit_grading_check_ids: Collection[str] | None,
    code_index_enabled: bool,
    paths: Any | None,
    network_policy: str = "auto",
) -> ContextPack:
    """Build a `ContextPackV5` structured block IR with L1 skeletons + targeted physical-line ranges.

    - Uses the Zero-Daemon incremental code index when `code_index_enabled=True` to pull compact L1
      skeletons, symbol spans, and 1-hop references without blind regex repo walks.
    - Uses `safe_io.read_file_stable_dual_digest` + `build_physical_line_table` for tear-free dual
      digests (`raw_sha256`/`rendered_sha256`) and exact 1-based physical lines.
    - Distinguishes intentional targeted ranges (`reason="v5_targeted_range"`, `truncated=False`)
      from genuine budget truncation (`truncated=True`), preventing false +25% tool-budget inflation.
    """
    from oh_bros.storage.code_index import query_sealed_snapshot
    from oh_bros.workspace.index_source import sync_code_index

    index_gen = 0
    index_tree_key = ""
    index_used = False
    indexed_outlines: dict[str, dict[str, Any]] = {}
    indexed_callers: list[dict[str, Any]] = []

    if code_index_enabled and paths is not None:
        try:
            sync_res = sync_code_index(work_dir, paths=paths, network_policy=network_policy)
            if sync_res.ok and sync_res.generation > 0:
                index_gen = sync_res.generation
                index_tree_key = sync_res.tree_key
                index_used = True
                all_targets = list(dict.fromkeys([*ws_files, *extra_files]))
                if all_targets:
                    outline_res = query_sealed_snapshot(
                        paths, work_dir, {"op": "file_outline", "paths": all_targets[:60], "limit": 60}
                    )
                    if outline_res.get("ok"):
                        for item in outline_res.get("items", []):
                            rel_p = str(item.get("rel_path") or "")
                            if rel_p:
                                indexed_outlines[rel_p] = item
                # Prioritize goal-relevant symbols when resolving 1-hop references.
                if include_callers and indexed_outlines:
                    goal_toks = set(re.findall(r"[A-Za-z_][A-Za-z0-9_]{2,}", f"{brief.goal} {brief.background}"))
                    sym_names: list[str] = []
                    fallback_syms: list[str] = []
                    for rel_p in ws_files:
                        ol = indexed_outlines.get(rel_p)
                        if ol:
                            for sym in ol.get("symbols", []):
                                name = str(sym.get("name") or "")
                                if not name:
                                    continue
                                if name in goal_toks:
                                    if name not in sym_names:
                                        sym_names.append(name)
                                elif name not in fallback_syms:
                                    fallback_syms.append(name)
                    for name in fallback_syms:
                        if len(sym_names) >= 20:
                            break
                        if name not in sym_names:
                            sym_names.append(name)
                    seen_c: set[tuple[str, str, int]] = set()
                    for sym_name in sym_names[:20]:
                        ref_res = query_sealed_snapshot(
                            paths, work_dir, {"op": "find_references", "symbol": sym_name, "limit": 20}
                        )
                        if ref_res.get("ok"):
                            for ritem in ref_res.get("items", []):
                                rpath = str(ritem.get("rel_path") or "")
                                rline = int(ritem.get("line") or 0)
                                if scope and not path_matches_any(rpath, scope):
                                    continue
                                if (sym_name, rpath, rline) in seen_c:
                                    continue
                                seen_c.add((sym_name, rpath, rline))
                                indexed_callers.append(
                                    {
                                        "symbol": sym_name,
                                        "file": rpath,
                                        "line": rline,
                                        "snippet": f"{ritem.get('ref_kind', 'ref')} {sym_name}",
                                    }
                                )
                                if len(indexed_callers) >= _MAX_TOTAL_CALLERS:
                                    break
                        if len(indexed_callers) >= _MAX_TOTAL_CALLERS:
                            break
        except (OSError, ValueError, RuntimeError):
            index_used = False

    v5_fp = f"v5:{commit_or_fp}:idx={index_gen}:{index_tree_key}:ci={int(code_index_enabled)}"
    pack_id = _compute_pack_id(
        project_root=project_root,
        commit_or_fp=v5_fp,
        write_scope=brief.write_scope,
        files=brief.files,
        grading_checks=grading_checks,
        baseline_map=baseline_dict,
        max_chars=max_chars,
        max_lines_per_file=max_lines_per_file,
        include_callers=include_callers,
        allowed_paths=scope,
        omit_grading_check_ids=omit_grading_check_ids,
    )
    if cache_dir is not None:
        cache_path = cache_dir / f"{pack_id}.json"
        if cache_path.is_file() and not is_reparse_or_symlink(cache_path):
            try:
                cached = ContextPack.model_validate_json(cache_path.read_text(encoding="utf-8"))
                if cached.pack_id == pack_id and cached.pack_version == _PACK_FORMAT_VERSION_V5:
                    return cached.model_copy(update={"cache_hit": True})
            except (OSError, ValueError):
                pass

    included_files = [*ws_files, *extra_files]
    blocks: list[ContextBlock] = []
    deliveries: list[FileDelivery] = []
    delivered_manifest: list[DeliveredInterval] = []
    symbol_definitions: list[dict[str, Any]] = []

    # Priority 1 (mandatory): grading checks & baseline summary
    omitted_ids = set(omit_grading_check_ids or ())
    if grading_checks:
        check_lines = ["### Grading Checks"]
        for c in grading_checks:
            cid = str(c["id"])
            if cid in omitted_ids:
                check_lines.append(f"- `{cid}` ({c['mode']}): (see Acceptance Criteria above)")
            else:
                check_lines.append(f"- `{cid}` ({c['mode']}): `{c['cmd']}`")
        blocks.append(
            ContextBlock(
                id="blk:grading",
                kind="grading",
                priority=1,
                mandatory=True,
                content="\n".join(check_lines),
                provenance="host:checks",
            )
        )
    if baseline_dict:
        base_lines = ["### Baseline"]
        for cid, b in sorted(baseline_dict.items()):
            base_lines.append(f"- `{cid}`: exit={b.get('exit_code')} passed={b.get('passed')}")
        blocks.append(
            ContextBlock(
                id="blk:baseline",
                kind="baseline",
                priority=1,
                mandatory=False,
                content="\n".join(base_lines),
                provenance="host:baseline",
            )
        )

    # Priority 2 (mandatory skeleton): L1 compact signature skeletons
    skeleton_entries: list[str] = []
    stable_reads: dict[str, safe_io.StableReadResult] = {}
    for rel in included_files:
        sr = safe_io.read_file_stable_dual_digest(
            work_dir, work_resolved, rel, max_bytes=_MAX_FILE_BYTES, require_single_link=False
        )
        if sr is not None and not sr.unstable_source:
            stable_reads[rel] = sr

        ol = indexed_outlines.get(rel)
        if ol and ol.get("skeleton_text"):
            skeleton_entries.append(f"#### `{rel}` (L1 skeleton, {ol.get('line_count', 0)} lines)\n```\n{ol['skeleton_text']}\n```")
            for sym in ol.get("symbols", []):
                symbol_definitions.append(
                    {
                        "file": rel,
                        "line": int(sym.get("start_line") or 1),
                        "kind": str(sym.get("kind") or "symbol"),
                        "name": str(sym.get("qualified_name") or sym.get("name") or ""),
                    }
                )
        elif rel in stable_reads:
            syms = _extract_symbols(rel, stable_reads[rel].rendered_text)
            symbol_definitions.extend(syms)
            if syms:
                sig_lines = [f"L{s['line']}: {s['kind']} {s['name']}" for s in syms[:40]]
                skeleton_entries.append(f"#### `{rel}` (outline, {stable_reads[rel].line_table.line_count} lines)\n```\n" + "\n".join(sig_lines) + "\n```")

    if skeleton_entries:
        blocks.append(
            ContextBlock(
                id="blk:skeletons",
                kind="skeleton",
                priority=2,
                mandatory=True,
                content="### L1 Compact Skeletons\n" + "\n".join(skeleton_entries),
                provenance=f"code_index:gen={index_gen}" if index_used else "direct:outline",
            )
        )

    # Priority 3: targeted physical-line ranges & write_scope file bodies
    goal_tokens = set(re.findall(r"[A-Za-z_][A-Za-z0-9_]{2,}", f"{brief.goal} {brief.background}"))
    ws_set = set(ws_files)
    for rel in included_files:
        sr = stable_reads.get(rel)
        if sr is None:
            deliveries.append(FileDelivery(path=rel, representation="unavailable", reason="unreadable_or_excluded"))
            continue
        lines = sr.rendered_text.split("\n")
        total_lines = sr.line_table.line_count
        lang = Path(rel).suffix.lstrip(".").lower()
        is_ws = rel in ws_set
        if total_lines <= max_lines_per_file:
            body_md = f"#### `{rel}`\n```{lang}\n{sr.rendered_text}\n```"
            blocks.append(
                ContextBlock(
                    id=f"blk:body:{rel}",
                    kind="file_body",
                    priority=3 if is_ws else 4,
                    mandatory=False,
                    path=rel,
                    source_range=(1, max(1, total_lines)),
                    raw_sha256=sr.raw_sha256,
                    rendered_sha256=sr.rendered_sha256,
                    representation="full",
                    content=body_md,
                    provenance="stable_read",
                )
            )
            deliveries.append(
                FileDelivery(
                    path=rel,
                    representation="full",
                    rendered_bytes=len(body_md.encode("utf-8")),
                    content_sha256=sr.raw_sha256,
                )
            )
            if sr.rendered_text:
                delivered_manifest.append(
                    DeliveredInterval(
                        rel_path=rel,
                        start_line=1,
                        end_line=max(1, total_lines),
                        content_sha256=sr.raw_sha256,
                        ref=f"{pack_id}:{rel}",
                    )
                )
        else:
            # Intentional targeted physical-line ranges around goal-relevant symbols (NOT truncation!).
            ol = indexed_outlines.get(rel)
            chosen_ranges: list[tuple[int, int]] = []
            if ol and ol.get("symbols"):
                matched_syms = [
                    s for s in ol["symbols"]
                    if str(s.get("name") or "") in goal_tokens or str(s.get("qualified_name") or "") in goal_tokens
                ]
                pick_syms = matched_syms[:6] if matched_syms else ol["symbols"][:4]
                for s in pick_syms:
                    s_lo = max(1, int(s.get("start_line") or 1))
                    s_hi = min(total_lines, max(s_lo, int(s.get("end_line") or s_lo)))
                    if s_hi - s_lo + 1 > max_lines_per_file:
                        s_hi = s_lo + max_lines_per_file - 1
                    chosen_ranges.append((s_lo, s_hi))
            if not chosen_ranges:
                chosen_ranges = [(1, min(total_lines, max_lines_per_file))]
            # Merge overlapping ranges and cap total delivered lines to `max_lines_per_file`.
            chosen_ranges.sort()
            merged: list[tuple[int, int]] = []
            budget_left = max_lines_per_file
            for lo, hi in chosen_ranges:
                if budget_left <= 0:
                    break
                if merged and lo <= merged[-1][1] + 2:
                    prev_lo, prev_hi = merged[-1]
                    add = max(0, hi - prev_hi)
                    take = min(add, budget_left)
                    merged[-1] = (prev_lo, prev_hi + take)
                    budget_left -= take
                else:
                    span = min(hi - lo + 1, budget_left)
                    merged.append((lo, lo + span - 1))
                    budget_left -= span
            snippet_parts = [f"#### `{rel}` (targeted physical lines)"]
            for lo, hi in merged:
                chunk = "\n".join(lines[lo - 1 : hi])
                snippet_parts.append(f"Lines {lo}-{hi}:\n```{lang}\n{chunk}\n```")
            range_content = "\n".join(snippet_parts)
            blocks.append(
                ContextBlock(
                    id=f"blk:range:{rel}",
                    kind="targeted_range",
                    priority=3 if is_ws else 4,
                    mandatory=False,
                    path=rel,
                    source_range=merged[0],
                    raw_sha256=sr.raw_sha256,
                    rendered_sha256=sr.rendered_sha256,
                    representation="ranges",
                    content=range_content,
                    provenance=f"v5_targeted_range:gen={index_gen}" if index_used else "v5_targeted_range",
                )
            )
            deliveries.append(
                FileDelivery(
                    path=rel,
                    representation="ranges",
                    rendered_bytes=len(range_content.encode("utf-8")),
                    content_sha256=sr.raw_sha256,
                    reason="v5_targeted_range",
                )
            )
            for lo, hi in merged:
                delivered_manifest.append(
                    DeliveredInterval(
                        rel_path=rel,
                        start_line=lo,
                        end_line=hi,
                        content_sha256=sr.raw_sha256,
                        ref=f"{pack_id}:{rel}:{lo}-{hi}",
                    )
                )

    # Priority 4: optional 1-hop indexed callers
    if indexed_callers:
        caller_lines = ["### Indexed 1-Hop References"]
        for c in indexed_callers[:40]:
            caller_lines.append(f"- `{c['symbol']}` <- `{c['file']}:{c['line']}` ({c['snippet']})")
        blocks.append(
            ContextBlock(
                id="blk:callers",
                kind="callers",
                priority=4,
                mandatory=False,
                content="\n".join(caller_lines),
                provenance=f"code_index:gen={index_gen}",
            )
        )

    # Monotonic priority projection within `max_chars` (never cuts mandatory blocks mid-fence).
    blocks_ordered = sorted(blocks, key=lambda b: (b.priority, not b.mandatory, b.id))
    kept_blocks: list[ContextBlock] = []
    used_chars = 0
    truncated = False
    mandatory_overflow = False
    dropped_paths: set[str] = set()

    for blk in blocks_ordered:
        add_len = len(blk.content) + (2 if kept_blocks else 0)
        if blk.mandatory:
            if used_chars + add_len > max_chars:
                mandatory_overflow = True
                truncated = True
            kept_blocks.append(blk)
            used_chars += add_len
        elif used_chars + add_len <= max_chars:
            kept_blocks.append(blk)
            used_chars += add_len
        else:
            truncated = True
            if blk.path:
                dropped_paths.add(blk.path)

    # Reflect any budget-dropped optional file bodies back onto `deliveries` and `delivered_manifest`.
    if dropped_paths:
        updated_deliveries: list[FileDelivery] = []
        for d in deliveries:
            if d.path in dropped_paths:
                has_outline = d.path in indexed_outlines or any(s["file"] == d.path for s in symbol_definitions)
                updated_deliveries.append(
                    FileDelivery(
                        path=d.path,
                        representation="outline" if has_outline else "omitted",
                        rendered_bytes=0,
                        content_sha256=d.content_sha256,
                        reason="budget_exceeded",
                    )
                )
            else:
                updated_deliveries.append(d)
        deliveries = updated_deliveries
        delivered_manifest = [m for m in delivered_manifest if m.rel_path not in dropped_paths]

    rendered = "\n\n".join(b.content for b in kept_blocks)
    pack = ContextPack(
        pack_id=pack_id,
        base_commit=str(base_commit or ""),
        pack_version=_PACK_FORMAT_VERSION_V5,
        included_files=included_files,
        deliveries=deliveries,
        delivered_manifest=delivered_manifest,
        blocks=kept_blocks,
        symbol_definitions=sorted(symbol_definitions, key=lambda d: (d["file"], d["line"], d["name"])),
        symbol_callers=indexed_callers,
        grading_checks=grading_checks,
        baseline_excerpts=baseline_dict,
        rendered_markdown=rendered,
        char_count=len(rendered),
        truncated=truncated,
        mandatory_overflow=mandatory_overflow,
        cache_hit=False,
        code_index_used=index_used,
        code_index_generation=index_gen,
    )
    if cache_dir is not None:
        cache_dir.mkdir(parents=True, exist_ok=True)
        write_text_atomic(cache_dir / f"{pack_id}.json", pack.model_dump_json(indent=2))
    return pack


def build_context_pack(
    *, work_dir: Path, project_root: Path, base_commit: str | None, brief: TaskBrief, contract: ProjectContract,
    all_checks: Sequence[AcceptanceCriterion] | None = None, baseline_map: Mapping[str, Mapping[str, Any]] | None = None,
    cache_dir: Path | None = None, max_chars: int = 20_000, max_lines_per_file: int = 120,
    allowed_paths: Sequence[str] | None = None, assume_clean: bool = False, include_callers: bool = False,
    omit_grading_check_ids: Collection[str] | None = None,
    pack_version: str = _PACK_FORMAT_VERSION,
    code_index_enabled: bool = False,
    paths: Any | None = None,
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
        ws_files, extra_files, walk_cache = resolved_files
        if base_commit:
            fingerprint = _content_fingerprint(work_dir, work_resolved, [*dirty_paths, *ws_files, *extra_files])
            commit_or_fp = f"{base_commit}:dirty:{fingerprint}"
        else:
            callers = caller_files(walk_cache) if include_callers else []
            commit_or_fp = _content_fingerprint(work_dir, work_resolved, [*ws_files, *extra_files, *callers])

    if pack_version == _PACK_FORMAT_VERSION_V5:
        if resolved_files is None:
            resolved_files = _resolve_pack_files(work_dir, work_resolved, brief, all_checks, scope)
        ws_files_v5, extra_files_v5, _ = resolved_files
        net_policy = str(brief.network_policy or "auto")
        return _build_context_pack_v5(
            work_dir=work_dir,
            work_resolved=work_resolved,
            project_root=project_root,
            base_commit=base_commit,
            brief=brief,
            grading_checks=grading_checks,
            baseline_dict=baseline_dict,
            ws_files=ws_files_v5,
            extra_files=extra_files_v5,
            commit_or_fp=commit_or_fp,
            cache_dir=cache_dir,
            max_chars=max_chars,
            max_lines_per_file=max_lines_per_file,
            scope=scope,
            include_callers=include_callers or code_index_enabled,
            omit_grading_check_ids=omit_grading_check_ids,
            code_index_enabled=code_index_enabled,
            paths=paths,
            network_policy=net_policy,
        )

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
    ws_files, extra_files, walk_cache = resolved_files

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
            DeliveredInterval(rel_path=d.path, start_line=1, end_line=len(file_bodies[d.path][0].splitlines()),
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
