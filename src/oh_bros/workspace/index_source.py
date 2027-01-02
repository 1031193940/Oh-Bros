"""W-layer incremental source collectors (Git, Perforce, Non-Git) and multi-language L1 extractor.

Layer invariant: W-layer (`workspace/`). Depends ONLY on `workspace.safe_io`,
`workspace.perforce`, `storage.code_index`, `paths`, and stdlib. Never imports Q, X, T, or E.
"""

from __future__ import annotations

import ast
import hashlib
import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from oh_bros.paths import OhBrosPaths
from oh_bros.storage.code_index import (
    INDEX_SCHEMA_VERSION,
    PARSER_VERSION,
    STOP_REF_NAMES as _STOP_REF_NAMES,
    CodeIndexStore,
    ExtractedRef,
    ExtractedSymbol,
    IndexGenerationMeta,
    IndexReadError,
    L1BlobRecord,
    L2FileUpsert,
    is_valid_sealed_snapshot,
    make_l1_key,
)
from oh_bros.workspace import perforce
from oh_bros.workspace.safe_io import (
    _MAX_FILE_BYTES,
    _open_file_fd_safe,
    PhysicalLineTable,
    is_reparse_or_symlink,
    read_file_stable_dual_digest,
    validate_index_rel_path,
)

_CREATE_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)
_REGULAR_GIT_MODES = frozenset({"100644", "100755"})
_DEFAULT_MAX_LOCAL_FILES = 4000
_DEFAULT_MAX_LOCAL_BYTES = 64 * 1024 * 1024
_DEFAULT_LOCAL_TIMEOUT_S = 8.0
_MAX_REFS_PER_FILE = 8192
_MAX_SKELETON_LINES = 120

_EXT_LANGUAGE: dict[str, str] = {
    ".py": "python",
    ".pyi": "python",
    ".ts": "typescript",
    ".tsx": "typescript",
    ".js": "javascript",
    ".jsx": "javascript",
    ".mjs": "javascript",
    ".cjs": "javascript",
    ".go": "go",
    ".rs": "rust",
    ".java": "java",
    ".c": "c",
    ".h": "c",
    ".cc": "cpp",
    ".cpp": "cpp",
    ".hpp": "cpp",
    ".cs": "csharp",
    ".rb": "ruby",
    ".php": "php",
    ".md": "markdown",
    ".yaml": "yaml",
    ".yml": "yaml",
    ".toml": "toml",
    ".json": "json",
}

_INDEXABLE_SUFFIXES = frozenset(_EXT_LANGUAGE)

_GENERIC_DEF_PATTERNS: dict[str, list[tuple[str, re.Pattern[str]]]] = {
    "typescript": [
        ("class", re.compile(r"^\s*(?:export\s+)?(?:default\s+)?(?:abstract\s+)?class\s+([A-Za-z_$][\w$]*)")),
        ("interface", re.compile(r"^\s*(?:export\s+)?interface\s+([A-Za-z_$][\w$]*)")),
        ("type", re.compile(r"^\s*(?:export\s+)?type\s+([A-Za-z_$][\w$]*)\s*=")),
        ("function", re.compile(r"^\s*(?:export\s+)?(?:default\s+)?(?:async\s+)?function\s+([A-Za-z_$][\w$]*)\s*\(")),
        ("const", re.compile(r"^\s*(?:export\s+)?const\s+([A-Za-z_$][\w$]*)\s*=\s*(?:async\s*)?\(")),
    ],
    "javascript": [
        ("class", re.compile(r"^\s*(?:export\s+)?(?:default\s+)?class\s+([A-Za-z_$][\w$]*)")),
        ("function", re.compile(r"^\s*(?:export\s+)?(?:default\s+)?(?:async\s+)?function\s+([A-Za-z_$][\w$]*)\s*\(")),
        ("const", re.compile(r"^\s*(?:export\s+)?const\s+([A-Za-z_$][\w$]*)\s*=\s*(?:async\s*)?\(")),
    ],
    "go": [
        ("function", re.compile(r"^\s*func\s+(?:\([^)]*\)\s*)?([A-Za-z_]\w*)\s*\(")),
        ("struct", re.compile(r"^\s*type\s+([A-Za-z_]\w*)\s+struct\b")),
        ("interface", re.compile(r"^\s*type\s+([A-Za-z_]\w*)\s+interface\b")),
    ],
    "rust": [
        ("function", re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+([A-Za-z_]\w*)")),
        ("struct", re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?struct\s+([A-Za-z_]\w*)")),
        ("trait", re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?trait\s+([A-Za-z_]\w*)")),
        ("type", re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?enum\s+([A-Za-z_]\w*)")),
    ],
    "markdown": [
        ("heading", re.compile(r"^\s*#{1,3}\s+(.+?)\s*$")),
    ],
}

_IMPORT_LINE_RE = re.compile(r"^\s*(?:import\s+.*|from\s+\S+\s+import\s+.*|use\s+[^;]+;|#include\s+[<\"][^>\"]+[>\"])")
_CALL_IDENT_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]{2,63})\s*\(")


@dataclass
class _RefAccumulator:
    """Keep the first distinct triples in source order, detecting actual omissions."""

    entries: dict[ExtractedRef, None] = field(default_factory=dict)
    overflow: bool = False
    fallback: bool = False

    def add(self, name: str, line: int, kind: str) -> None:
        if self.overflow or not name or name == "*" or name in _STOP_REF_NAMES:
            return
        ref = ExtractedRef(name, line, kind)
        if ref in self.entries:
            return
        if len(self.entries) == _MAX_REFS_PER_FILE:
            self.overflow = True
            return
        self.entries[ref] = None

    @property
    def state(self) -> str:
        if self.fallback:
            return "fallback_overflow" if self.overflow else "fallback"
        return "overflow" if self.overflow else "complete"


def detect_language(rel_path: str) -> str:
    return _EXT_LANGUAGE.get(Path(rel_path).suffix.lower(), "text")


def _module_name_for_path(rel_path: str) -> tuple[str, str]:
    """Derive `(module_name, package_root)` for L2 path-bound storage."""
    norm = rel_path.replace("\\", "/")
    parts = norm.split("/")
    pkg_root = ""
    if len(parts) >= 2 and parts[0] in ("src", "lib", "packages"):
        pkg_root = parts[0]
        mod_parts = parts[1:]
    else:
        mod_parts = parts
    if not mod_parts:
        return "", pkg_root
    stem = Path(mod_parts[-1]).stem
    if stem == "__init__":
        mod_parts = mod_parts[:-1]
    else:
        mod_parts = [*mod_parts[:-1], stem]
    return ".".join(p for p in mod_parts if p), pkg_root


def _format_py_signature(node: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
    prefix = "async def " if isinstance(node, ast.AsyncFunctionDef) else "def "
    try:
        args_str = ast.unparse(node.args)
    except Exception:
        args_str = "..."
    ret = ""
    if node.returns is not None:
        try:
            ret = f" -> {ast.unparse(node.returns)}"
        except Exception:
            ret = ""
    sig = f"{prefix}{node.name}({args_str}){ret}"
    return sig if len(sig) <= 220 else sig[:217] + "..."


def _format_py_class_signature(node: ast.ClassDef) -> str:
    bases: list[str] = []
    for base in node.bases:
        try:
            bases.append(ast.unparse(base))
        except Exception:
            bases.append("...")
    base_str = f"({', '.join(bases)})" if bases else ""
    sig = f"class {node.name}{base_str}"
    return sig if len(sig) <= 220 else sig[:217] + "..."


def _extract_python_l1(
    rendered_text: str,
    line_table: PhysicalLineTable,
) -> tuple[list[ExtractedSymbol], list[str], _RefAccumulator, str]:
    symbols: list[ExtractedSymbol] = []
    raw_imports: list[str] = []
    refs = _RefAccumulator()
    skeleton_lines: list[str] = []

    try:
        tree = ast.parse(rendered_text)
    except SyntaxError:
        return _extract_generic_l1(rendered_text, line_table, "python", fallback=True)

    def _visit_body(body: list[ast.stmt], class_prefix: str = "") -> None:
        for node in body:
            if isinstance(node, ast.ClassDef):
                start = int(getattr(node, "lineno", 1))
                end = int(getattr(node, "end_lineno", start) or start)
                sb, eb = line_table.byte_span(start, end)
                sig = _format_py_class_signature(node)
                qname = f"{class_prefix}.{node.name}" if class_prefix else node.name
                symbols.append(
                    ExtractedSymbol(
                        symbol_id=f"cls:{qname}:{start}",
                        name=node.name,
                        qualified_name=qname,
                        kind="class",
                        signature=sig,
                        start_line=start,
                        end_line=end,
                        start_byte=sb,
                        end_byte=eb,
                    )
                )
                if len(skeleton_lines) < _MAX_SKELETON_LINES:
                    skeleton_lines.append(f"L{start}-{end}: {sig}")
                _visit_body(node.body, class_prefix=qname)
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                start = int(getattr(node, "lineno", 1))
                end = int(getattr(node, "end_lineno", start) or start)
                sb, eb = line_table.byte_span(start, end)
                sig = _format_py_signature(node)
                qname = f"{class_prefix}.{node.name}" if class_prefix else node.name
                kind = "method" if class_prefix else ("async_function" if isinstance(node, ast.AsyncFunctionDef) else "function")
                symbols.append(
                    ExtractedSymbol(
                        symbol_id=f"fn:{qname}:{start}",
                        name=node.name,
                        qualified_name=qname,
                        kind=kind,
                        signature=sig,
                        start_line=start,
                        end_line=end,
                        start_byte=sb,
                        end_byte=eb,
                    )
                )
                if len(skeleton_lines) < _MAX_SKELETON_LINES:
                    indent = "  " if class_prefix else ""
                    skeleton_lines.append(f"{indent}L{start}-{end}: {sig}")
            elif not class_prefix and isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and target.id.isupper() and len(target.id) >= 3:
                        start = int(getattr(node, "lineno", 1))
                        end = int(getattr(node, "end_lineno", start) or start)
                        sb, eb = line_table.byte_span(start, end)
                        symbols.append(
                            ExtractedSymbol(
                                symbol_id=f"const:{target.id}:{start}",
                                name=target.id,
                                qualified_name=target.id,
                                kind="const",
                                signature=f"{target.id} = ...",
                                start_line=start,
                                end_line=end,
                                start_byte=sb,
                                end_byte=eb,
                            )
                        )
                        if len(skeleton_lines) < _MAX_SKELETON_LINES:
                            skeleton_lines.append(f"L{start}: {target.id} = ...")

    _visit_body(tree.body)

    # ast.walk is breadth-first. Apply the bound in source order across all scopes.
    rank = {ast.Import: 0, ast.ImportFrom: 1, ast.Call: 2}
    nodes = [n for n in ast.walk(tree) if isinstance(n, (ast.Import, ast.ImportFrom, ast.Call))]
    nodes.sort(key=lambda n: (n.lineno, n.col_offset, rank[type(n)]))
    for node in nodes:
        if isinstance(node, ast.Import):
            for alias in node.names:
                raw_imports.append(alias.name)
                refs.add(alias.name.rsplit(".", 1)[-1], node.lineno, "import")
        elif isinstance(node, ast.ImportFrom):
            mod = "." * node.level + (node.module or "")
            raw_imports.append(f"from {mod} import {', '.join(a.name for a in node.names)}")
            for alias in node.names:
                refs.add(alias.name, node.lineno, "import")
        elif isinstance(node.func, ast.Name):
            refs.add(node.func.id, node.lineno, "call")
        elif isinstance(node.func, ast.Attribute):
            refs.add(node.func.attr, node.lineno, "attr")

    return symbols, raw_imports, refs, "\n".join(skeleton_lines)


def _extract_generic_l1(
    rendered_text: str,
    line_table: PhysicalLineTable,
    language: str,
    *,
    fallback: bool = False,
) -> tuple[list[ExtractedSymbol], list[str], _RefAccumulator, str]:
    symbols: list[ExtractedSymbol] = []
    raw_imports: list[str] = []
    refs = _RefAccumulator(fallback=fallback)
    skeleton_lines: list[str] = []
    patterns = _GENERIC_DEF_PATTERNS.get(language, ())

    for lineno, line in enumerate(rendered_text.split("\n"), start=1):
        stripped = line.strip()
        if not stripped:
            continue
        if _IMPORT_LINE_RE.match(line):
            raw_imports.append(stripped[:200])
        matched_def = False
        for kind, pat in patterns:
            m = pat.match(line)
            if m:
                name = m.group(1).strip()
                sb, eb = line_table.byte_span(lineno, lineno)
                sig = stripped[:220]
                symbols.append(
                    ExtractedSymbol(
                        symbol_id=f"{kind}:{name}:{lineno}",
                        name=name,
                        qualified_name=name,
                        kind=kind,
                        signature=sig,
                        start_line=lineno,
                        end_line=lineno,
                        start_byte=sb,
                        end_byte=eb,
                    )
                )
                if len(skeleton_lines) < _MAX_SKELETON_LINES:
                    skeleton_lines.append(f"L{lineno}: {sig}")
                matched_def = True
                break
        if not matched_def and not refs.overflow and language not in ("markdown", "json", "yaml", "toml"):
            for cm in _CALL_IDENT_RE.finditer(line):
                refs.add(cm.group(1), lineno, "call")
                if refs.overflow:
                    break

    return symbols, raw_imports, refs, "\n".join(skeleton_lines)


def extract_l1_blob(
    *,
    rel_path: str,
    raw_sha256: str,
    rendered_sha256: str,
    rendered_text: str,
    line_table: PhysicalLineTable,
    byte_size: int,
) -> L1BlobRecord:
    """Build a path-independent L1 blob record from a verified stable file read."""
    language = detect_language(rel_path)
    l1_key = make_l1_key(raw_sha256, language, parser_version=PARSER_VERSION, decoding_policy="utf-8-strict-lf")
    if language == "python":
        symbols, raw_imports, refs, skeleton = _extract_python_l1(rendered_text, line_table)
    else:
        symbols, raw_imports, refs, skeleton = _extract_generic_l1(rendered_text, line_table, language)
    return L1BlobRecord(
        l1_key=l1_key,
        raw_sha256=raw_sha256,
        language=language,
        parser_version=PARSER_VERSION,
        decoding_policy="utf-8-strict-lf",
        rendered_sha256=rendered_sha256,
        line_count=line_table.line_count,
        byte_size=byte_size,
        skeleton_text=skeleton,
        symbols=tuple(symbols),
        raw_imports=tuple(raw_imports),
        refs=tuple(refs.entries),
        refs_state=refs.state,
    )


# ── Clean read-only Git execution & delta parsers (R2-04 / S2-12) ──


def _git_clean_env() -> dict[str, str]:
    env = os.environ.copy()
    for key in list(env):
        if key.upper() in {"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"}:
            del env[key]
    env["GIT_OPTIONAL_LOCKS"] = "0"
    return env


def _run_git_readonly(project_root: Path, args: list[str], *, timeout: float = 10.0) -> subprocess.CompletedProcess[bytes]:
    devnull = "NUL" if sys.platform == "win32" else "/dev/null"
    cmd = [
        "git",
        "--no-optional-locks",
        "-c", f"core.hooksPath={devnull}",
        "-c", "core.quotePath=false",
        "-c", "gc.auto=0",
        "-c", "diff.external=",
        "-c", "core.fsmonitor=false",
        *args,
    ]
    kwargs: dict[str, Any] = {
        "cwd": str(project_root),
        "env": _git_clean_env(),
        "capture_output": True,
        "timeout": timeout,
    }
    if sys.platform == "win32":
        kwargs["creationflags"] = _CREATE_NO_WINDOW
    return subprocess.run(cmd, **kwargs)


def parse_git_diff_tree_raw_z(stdout: bytes) -> tuple[set[str], set[str]]:
    """Parse `git diff-tree -r --raw -z --no-renames --no-abbrev <old> <new>`.

    Returns `(to_index_paths, tombstone_paths)` using the full `(old_mode, new_mode)` state machine:
    any regular file (`100644`/`100755`) transitioning to deleted (`000000`), symlink (`120000`),
    or submodule (`160000`) emits a tombstone so old symbols/refs are purged.
    """
    to_index: set[str] = set()
    tombstones: set[str] = set()
    tokens = stdout.split(b"\x00")
    i = 0
    while i + 1 < len(tokens):
        header_raw = tokens[i]
        if not header_raw:
            i += 1
            continue
        header = header_raw.decode("utf-8", errors="surrogateescape")
        if not header.startswith(":"):
            i += 1
            continue
        parts = header[1:].split()
        if len(parts) < 5:
            i += 2
            continue
        old_mode, new_mode = parts[0], parts[1]
        status = parts[4]
        path_a = tokens[i + 1].decode("utf-8", errors="surrogateescape")
        step = 2
        if status.startswith(("R", "C")) and i + 2 < len(tokens):
            path_b = tokens[i + 2].decode("utf-8", errors="surrogateescape")
            step = 3
            if old_mode in _REGULAR_GIT_MODES:
                tombstones.add(path_a)
            if new_mode in _REGULAR_GIT_MODES:
                to_index.add(path_b)
            else:
                tombstones.add(path_b)
        else:
            if new_mode in _REGULAR_GIT_MODES:
                to_index.add(path_a)
            elif old_mode in _REGULAR_GIT_MODES or status in ("D", "T"):
                tombstones.add(path_a)
        i += step
    return to_index, tombstones


def parse_git_status_porcelain_z(stdout: bytes) -> tuple[set[str], set[str], set[str]]:
    """Parse `git status --porcelain=v1 -z -uall` handling two-column `XY` (R/C dual paths, T, D, ??).

    Returns `(dirty_present_paths, dirty_deleted_paths, all_dirty_paths)`.
    """
    present: set[str] = set()
    deleted: set[str] = set()
    all_dirty: set[str] = set()
    tokens = stdout.split(b"\x00")
    i = 0
    while i < len(tokens):
        entry = tokens[i]
        i += 1
        if not entry or len(entry) < 4:
            continue
        xy = entry[:2].decode("ascii", errors="replace")
        path1 = entry[3:].decode("utf-8", errors="surrogateescape")
        x_code, y_code = xy[0], xy[1]
        all_dirty.add(path1)
        if x_code in ("R", "C") or y_code in ("R", "C"):
            # In `-z` porcelain v1, rename/copy emits `XY new_path\0old_path\0`.
            if i < len(tokens):
                path_old = tokens[i].decode("utf-8", errors="surrogateescape")
                i += 1
                all_dirty.add(path_old)
                if x_code == "R" or y_code == "R":
                    deleted.add(path_old)
        if y_code == "D" or (x_code == "D" and y_code == " "):
            deleted.add(path1)
        else:
            present.add(path1)
    deleted.difference_update(present)
    return present, deleted, all_dirty


def _collect_git_tracked_paths(project_root: Path, head_commit: str) -> tuple[dict[str, str], bool]:
    try:
        res = _run_git_readonly(project_root, ["ls-tree", "-r", "-z", "--full-tree", head_commit])
    except (OSError, subprocess.SubprocessError):
        return {}, False
    if res.returncode != 0:
        return {}, False
    tracked: dict[str, str] = {}
    for entry in res.stdout.split(b"\x00"):
        if not entry:
            continue
        meta_part, _, path_part = entry.partition(b"\t")
        if not path_part:
            continue
        meta_fields = meta_part.decode("ascii", errors="replace").split()
        if len(meta_fields) >= 3 and meta_fields[0] in _REGULAR_GIT_MODES:
            tracked[path_part.decode("utf-8", errors="surrogateescape")] = meta_fields[2]
    return tracked, True


def _is_git_repo(project_root: Path) -> bool:
    try:
        res = _run_git_readonly(project_root, ["rev-parse", "--is-inside-work-tree"], timeout=3.0)
        return res.returncode == 0 and res.stdout.strip() == b"true"
    except (OSError, subprocess.SubprocessError):
        return False


def _git_head_commit(project_root: Path) -> tuple[str, bool]:
    """Return `(head_sha, is_unborn)`."""
    res = _run_git_readonly(project_root, ["rev-parse", "--verify", "HEAD"], timeout=3.0)
    if res.returncode == 0:
        return res.stdout.decode("ascii", errors="replace").strip(), False
    return "", True


def _git_commit_reachable(project_root: Path, sha: str) -> bool:
    if not sha:
        return False
    res = _run_git_readonly(project_root, ["cat-file", "-e", f"{sha}^{{commit}}"], timeout=3.0)
    return res.returncode == 0


# ── Bounded local safe walk (Non-Git & P4 offline fallback) ──


def _bounded_local_scan(
    project_root: Path,
    *,
    max_files: int = _DEFAULT_MAX_LOCAL_FILES,
    max_bytes: int = _DEFAULT_MAX_LOCAL_BYTES,
    timeout_s: float = _DEFAULT_LOCAL_TIMEOUT_S,
) -> tuple[list[str], bool]:
    """Return `(candidate_rel_paths, is_partial)` safely refusing symlinks/reparse and ignored/secret entries."""
    root = Path(project_root)
    deadline = time.monotonic() + max(0.5, float(timeout_s))
    candidates: list[str] = []
    partial = False
    total_bytes = 0

    def scan_error(exc: OSError) -> None:
        nonlocal partial
        partial = True

    for dirpath, dirnames, filenames in os.walk(root, followlinks=False, onerror=scan_error):
        if time.monotonic() > deadline:
            partial = True
            break
        cur_dir = Path(dirpath)
        rel_dir = cur_dir.relative_to(root).as_posix() if cur_dir != root else ""
        kept_dirs: list[str] = []
        for dname in sorted(dirnames):
            child = cur_dir / dname
            try:
                if is_reparse_or_symlink(child):
                    continue
            except OSError:
                partial = True
                continue
            rel_d = f"{rel_dir}/{dname}" if rel_dir else dname
            outcome = validate_index_rel_path(rel_d)
            if outcome.isolated_backslash:
                partial = True
                continue
            if outcome.allowed:
                kept_dirs.append(dname)
        dirnames[:] = kept_dirs

        for fname in sorted(filenames):
            if time.monotonic() > deadline or len(candidates) >= max_files or total_bytes >= max_bytes:
                partial = True
                break
            child = cur_dir / fname
            rel_f = f"{rel_dir}/{fname}" if rel_dir else fname
            outcome = validate_index_rel_path(rel_f)
            if outcome.isolated_backslash:
                partial = True
                continue
            if not outcome.allowed or outcome.rel_path is None:
                continue
            if Path(outcome.rel_path).suffix.lower() not in _INDEXABLE_SUFFIXES:
                continue
            try:
                if is_reparse_or_symlink(child):
                    continue
                st = os.lstat(child)
            except OSError:
                partial = True
                continue
            if st.st_size > _MAX_FILE_BYTES:
                partial = True
                continue
            total_bytes += st.st_size
            candidates.append(outcome.rel_path)
    return candidates, partial


# ── Unified sync entry point ──


@dataclass
class IndexSyncResult:
    ok: bool
    committed: bool
    source_kind: str
    tree_key: str
    generation: int
    coverage: str
    negative_result_authoritative: bool
    indexed_files: int = 0
    tombstoned_files: int = 0
    reused_l1_blobs: int = 0
    isolated_backslash_files: int = 0
    unstable_files: int = 0
    snapshot_path: str = ""
    meta: IndexGenerationMeta = field(default_factory=IndexGenerationMeta)
    source_coverage: str = "partial"
    parser_version: str = PARSER_VERSION
    schema_version: int = INDEX_SCHEMA_VERSION


def _read_abort_result(source_kind: str, tree_key: str) -> IndexSyncResult:
    return IndexSyncResult(
        ok=False, committed=False, source_kind=source_kind, tree_key=tree_key,
        generation=0, coverage="partial", negative_result_authoritative=False,
    )


def _compute_tree_key(project_root: Path, source_kind: str, head_commit: str) -> str:
    canonical = str(Path(project_root).resolve())
    if sys.platform == "win32":
        canonical = canonical.casefold()
    raw = f"{canonical}|{source_kind}|{head_commit}"
    return hashlib.sha256(raw.encode("utf-8", errors="surrogatepass")).hexdigest()[:24]


_ExtractAudit = dict[str, tuple[int, int, int, str, str]]


def _git_blob_oid(data: bytes) -> str:
    return hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()


def _extract_candidates(
    project_root: Path,
    work_resolved: Path,
    candidate_paths: set[str],
    existing_stamps: dict[str, tuple[int, int, str, str]],
    store: CodeIndexStore,
    force_rehash_paths: set[str] | None = None,
    legacy_or_missing_refs: set[str] | None = None,
) -> tuple[list[L2FileUpsert], list[str], int, int, int, int, _ExtractAudit]:
    """Return L2 changes, extraction counters and the in-memory pre-commit audit."""
    upserts: list[L2FileUpsert] = []
    extra_tombstones: list[str] = []
    reused_l1 = 0
    isolated_bs = 0
    unstable = 0
    unreadable_count = 0
    extract_audit: _ExtractAudit = {}
    legacy = legacy_or_missing_refs or set()
    rehash = (force_rehash_paths or set()) | legacy

    for raw_rel in sorted(candidate_paths):
        outcome = validate_index_rel_path(raw_rel)
        if outcome.isolated_backslash:
            isolated_bs += 1
            extra_tombstones.append(raw_rel)
            continue
        if not outcome.allowed or outcome.rel_path is None:
            extra_tombstones.append(raw_rel)
            continue
        rel = outcome.rel_path
        if Path(rel).suffix.lower() not in _INDEXABLE_SUFFIXES:
            continue

        # Fast `(mtime_ns, size)` skip check when unchanged in existing L2 table.
        disk_path = project_root / rel
        try:
            if is_reparse_or_symlink(disk_path):
                extra_tombstones.append(rel)
                continue
            st = os.lstat(disk_path)
            prev_stamp = existing_stamps.get(rel)
            if rel not in rehash and prev_stamp is not None and prev_stamp[:2] == (st.st_mtime_ns, st.st_size):
                continue
        except OSError:
            unreadable_count += 1
            extra_tombstones.append(rel)
            continue

        try:
            read_res = read_file_stable_dual_digest(
                project_root, work_resolved, rel, require_single_link=True, strict_utf8_no_nul=True, report_oversized=True,
            )
        except OSError:
            read_res = None
        if read_res is None or read_res.oversized:
            unreadable_count += 1
            extra_tombstones.append(rel)
            continue
        if read_res.unstable_source:
            unstable += 1
            extra_tombstones.append(rel)
            continue

        lang = detect_language(rel)
        l1_key = make_l1_key(read_res.raw_sha256, lang, parser_version=PARSER_VERSION, decoding_policy="utf-8-strict-lf")
        raw = read_res.raw_bytes
        oid = _git_blob_oid(raw)
        extract_audit[rel] = (
            read_res.size, read_res.mtime_ns, read_res.ctime_ns, oid,
            _git_blob_oid(raw.replace(b"\r\n", b"\n")) if b"\r\n" in raw else oid,
        )
        if prev_stamp is not None and prev_stamp[2:] == (read_res.raw_sha256, l1_key) and rel not in legacy:
            continue
        blob = None if rel in legacy else store.get_l1_blob(l1_key)
        if blob is not None:
            reused_l1 += 1
        else:
            blob = extract_l1_blob(
                rel_path=rel,
                raw_sha256=read_res.raw_sha256,
                rendered_sha256=read_res.rendered_sha256,
                rendered_text=read_res.rendered_text,
                line_table=read_res.line_table,
                byte_size=read_res.size,
            )
        mod_name, pkg_root = _module_name_for_path(rel)
        upserts.append(
            L2FileUpsert(
                rel_path=rel,
                l1=blob,
                module_name=mod_name,
                package_root=pkg_root,
                mtime_ns=read_res.mtime_ns,
                file_size=read_res.size,
                coverage="complete" if blob.refs_state == "complete" else "partial",
            )
        )

    return upserts, extra_tombstones, reused_l1, isolated_bs, unstable, unreadable_count, extract_audit


def _git_status(root: Path) -> tuple[set[str], set[str], set[str]] | None:
    try:
        res = _run_git_readonly(root, ["status", "--porcelain=v1", "-z", "-uall"])
    except (OSError, subprocess.SubprocessError):
        return None
    return parse_git_status_porcelain_z(res.stdout) if res.returncode == 0 else None


def _git_drift(
    root: Path, work_resolved: Path, head_commit: str, curr_dirty: set[str], head_tracked: dict[str, str],
    audit: _ExtractAudit,
) -> tuple[bool, set[str]]:
    """Recheck the inputs used for this generation, including edits within an unchanged dirty set."""
    try:
        new_head, _ = _git_head_commit(root)
    except (OSError, subprocess.SubprocessError):
        new_head = ""
    status = _git_status(root)
    changed = curr_dirty ^ status[2] if status is not None else set()
    mismatched: list[str] = []
    for rel, (size, mtime, ctime, raw_oid, lf_oid) in audit.items():
        if rel in curr_dirty:
            try:
                st = os.lstat(root / rel)
                if (st.st_size, st.st_mtime_ns) != (size, mtime):
                    changed.add(rel)
                    continue
                if sys.platform == "win32":
                    # Windows lstat can report birth time as ctime while fstat reports change time.
                    # Compare the same descriptor metadata used by the original stable read.
                    with _open_file_fd_safe(root, work_resolved, rel, require_single_link=True) as fd:
                        if fd is None:
                            changed.add(rel)
                            continue
                        st = os.fstat(fd)
                if (st.st_size, st.st_mtime_ns, st.st_ctime_ns) != (size, mtime, ctime):
                    changed.add(rel)
            except OSError:
                changed.add(rel)
        elif rel in head_tracked and head_tracked[rel] not in (raw_oid, lf_oid):
            mismatched.append(rel)
    if mismatched:
        # Git understands ident expansion and other clean filters that a raw blob hash cannot.
        try:
            if _run_git_readonly(root, ["diff-files", "--quiet", "--", *mismatched]).returncode:
                changed.update(mismatched)
        except (OSError, subprocess.SubprocessError):
            changed.update(mismatched)
    return new_head != head_commit or status is None or bool(changed), changed


def _snapshot_matches(meta: IndexGenerationMeta) -> bool:
    return meta.is_current and bool(meta.latest_snapshot_path) and is_valid_sealed_snapshot(
        Path(meta.latest_snapshot_path), expected_tree_key=meta.tree_key,
        expected_generation=meta.generation, require_refs_json=True,
    )


def sync_code_index(
    project_root: Path,
    *,
    paths: OhBrosPaths,
    network_policy: str = "auto",
    force_full: bool = False,
) -> IndexSyncResult:
    """Incrementally synchronize the host Zero-Daemon code index for `project_root`.

    - Git repos: two-endpoint `diff-tree --raw -z` + `status --porcelain=v1 -z -uall` + `(prev_dirty - curr_dirty)` cleanup.
    - Perforce workspaces: short-circuits ALL P4 RPCs BEFORE `detect_p4_workspace()` when `network_policy == "offline"`.
    - Non-Git local dirs: bounded safe scan + `(mtime_ns, size)` pre-filter + `raw_sha256` verification.
    """
    root = Path(project_root)
    work_resolved = root.resolve()
    store = CodeIndexStore(paths, root)
    retry = False
    while True:
        try:
            head_commit, unborn = _git_head_commit(root)
        except (OSError, subprocess.SubprocessError):
            head_commit, unborn = "", True
        try:
            prev_meta = store.read_meta(strict=True)
        except IndexReadError:
            return _read_abort_result("", "")
        if unborn and not _is_git_repo(root):
            break
        tree_key = _compute_tree_key(root, "git", head_commit or "unborn")
        same_tree_base = (
            not force_full and not unborn and prev_meta.generation > 0
            and prev_meta.source_kind == "git" and prev_meta.is_current and prev_meta.source_coverage == "complete"
            and bool(prev_meta.head_commit)
        )
        reset_tree = not same_tree_base or prev_meta.tree_key != tree_key
        candidates: set[str] = set()
        tombstones: set[str] = set()
        if same_tree_base and prev_meta.head_commit != head_commit:
            # A changed HEAD has a new tree key. Keep the delta tombstones and load its full base.
            reset_tree = True
            try:
                if _git_commit_reachable(root, prev_meta.head_commit):
                    diff_res = _run_git_readonly(
                        root, ["diff-tree", "-r", "--raw", "-z", "--no-renames", "--no-abbrev",
                               prev_meta.head_commit, head_commit],
                    )
                    if diff_res.returncode == 0:
                        candidates, tombstones = parse_git_diff_tree_raw_z(diff_res.stdout)
            except (OSError, subprocess.SubprocessError):
                pass  # The full tree scan below does not rely on the delta.

        try:
            existing_stamps = {} if reset_tree else store.existing_file_stamps(tree_key, strict=True)
            legacy = set() if reset_tree else store.legacy_or_missing_refs_paths(tree_key)
        except IndexReadError:
            return _read_abort_result("git", tree_key)
        status = _git_status(root)
        partial = status is None
        curr_dirty = set(prev_meta.prev_dirty_paths)
        cleaned_paths: set[str] = set()
        if status is not None:
            dirty_present, dirty_deleted, curr_dirty = status
            candidates.update(dirty_present)
            tombstones.difference_update(dirty_present)
            tombstones.update(dirty_deleted)
            cleaned_paths = set(prev_meta.prev_dirty_paths) - curr_dirty

        head_tracked: dict[str, str] = {}
        if not unborn and (reset_tree or cleaned_paths or legacy):
            head_tracked, tracked_ok = _collect_git_tracked_paths(root, head_commit)
            partial |= not tracked_ok
            if reset_tree:
                candidates.update(head_tracked)
        # A formerly untracked file can disappear from status merely because it became ignored.
        for rel in cleaned_paths:
            if rel in head_tracked and (root / rel).is_file() and not is_reparse_or_symlink(root / rel):
                candidates.add(rel)
            else:
                tombstones.add(rel)
        candidates.update(legacy)
        candidates.difference_update(tombstones)
        upserts, extra_tombs, reused_l1, isolated_bs, unstable, unreadable, audit = _extract_candidates(
            root, work_resolved, candidates, existing_stamps, store,
            force_rehash_paths=curr_dirty | cleaned_paths | legacy, legacy_or_missing_refs=legacy,
        )
        tombstones.update(extra_tombs)
        if not reset_tree:
            tombstones.intersection_update(existing_stamps)
        partial |= bool(isolated_bs or unstable or unreadable)
        if (upserts or tombstones or reset_tree) and not partial and not unborn:
            drift, changed = _git_drift(root, work_resolved, head_commit, curr_dirty, head_tracked, audit)
            if drift:
                if not retry:
                    retry = True
                    continue
                curr_dirty.update(changed)
                partial = True
        source_coverage = "partial" if partial else "complete"
        if (
            not reset_tree
            and not upserts
            and not tombstones
            and prev_meta.generation > 0
            and prev_meta.tree_key == tree_key
            and prev_meta.head_commit == head_commit
            and source_coverage == "complete"
            and sorted(curr_dirty) == prev_meta.prev_dirty_paths
            and not legacy
            and _snapshot_matches(prev_meta)
        ):
            return IndexSyncResult(
                ok=True,
                committed=True,
                source_kind="git",
                tree_key=prev_meta.tree_key,
                generation=prev_meta.generation,
                source_coverage=prev_meta.source_coverage,
                coverage=prev_meta.coverage,
                negative_result_authoritative=prev_meta.negative_result_authoritative,
                indexed_files=0,
                tombstoned_files=0,
                reused_l1_blobs=reused_l1,
                isolated_backslash_files=isolated_bs,
                unstable_files=unstable,
                snapshot_path=prev_meta.latest_snapshot_path,
                meta=prev_meta,
            )
        committed, new_meta = store.commit_generation(
            tree_key=tree_key,
            head_commit=head_commit,
            source_kind="git",
            upserts=upserts,
            tombstones=sorted(tombstones),
            prev_dirty_paths=sorted(curr_dirty),
            prev_overlay_paths=[],
            source_coverage=source_coverage,
            reset_tree=reset_tree,
            expected_base_generation=prev_meta.generation,
        )
        return IndexSyncResult(
            ok=True,
            committed=committed,
            source_kind="git",
            tree_key=new_meta.tree_key or tree_key,
            generation=new_meta.generation,
            source_coverage=new_meta.source_coverage,
            parser_version=new_meta.parser_version,
            schema_version=new_meta.schema_version,
            coverage=new_meta.coverage,
            negative_result_authoritative=new_meta.negative_result_authoritative,
            indexed_files=len(upserts),
            tombstoned_files=len(tombstones),
            reused_l1_blobs=reused_l1,
            isolated_backslash_files=isolated_bs,
            unstable_files=unstable,
            snapshot_path=new_meta.latest_snapshot_path,
            meta=new_meta,
        )

    # Short-circuit all P4 RPCs offline. Local and P4 both start from the bounded disk scan.
    offline = str(network_policy or "").strip().lower() == "offline"
    p4_info = None if offline else perforce.detect_p4_workspace(root)
    source_kind, client_name = "local", ""
    local_candidates, partial = _bounded_local_scan(root)
    cand_set = set(local_candidates)
    overlay_paths: set[str] = set()
    rehash: set[str] = set()
    tombstones = set()
    if p4_info is not None and p4_info.is_p4:
        source_kind, client_name = "p4", p4_info.client_name or "default"
        opened_entries, opened_ok = perforce.list_p4_opened(root)
        partial |= not opened_ok
        for entry in opened_entries:
            if not entry.rel_path:
                partial = True
                continue
            overlay_paths.add(entry.rel_path)
            if entry.action in ("delete", "move/delete"):
                tombstones.add(entry.rel_path)
            else:
                cand_set.add(entry.rel_path)
        reconciled_overlay = set(prev_meta.prev_overlay_paths) - overlay_paths
        for rel in reconciled_overlay:
            if (root / rel).is_file() and not is_reparse_or_symlink(root / rel):
                cand_set.add(rel)
            else:
                tombstones.add(rel)
        rehash = overlay_paths | reconciled_overlay

    tree_key = _compute_tree_key(root, source_kind, client_name)
    reset_tree = force_full or not prev_meta.is_current or prev_meta.tree_key != tree_key
    try:
        existing_stamps = {} if reset_tree else store.existing_file_stamps(tree_key, strict=True)
        legacy = set() if reset_tree else store.legacy_or_missing_refs_paths(tree_key)
    except IndexReadError:
        return _read_abort_result(source_kind, tree_key)
    cand_set.difference_update(tombstones)
    tombstones.update(set(existing_stamps) - cand_set)
    upserts, extra_tombs, reused_l1, isolated_bs, unstable, unreadable, _ = _extract_candidates(
        root, work_resolved, cand_set, existing_stamps, store,
        force_rehash_paths=rehash | legacy, legacy_or_missing_refs=legacy,
    )
    tombstones.update(extra_tombs)
    partial |= offline or bool(isolated_bs or unstable or unreadable)
    source_coverage = "partial" if partial else "complete"
    if (
        source_kind == "local"
        and not reset_tree
        and not upserts
        and not tombstones
        and not legacy
        and prev_meta.generation > 0
        and prev_meta.source_coverage == source_coverage == "complete"
        and _snapshot_matches(prev_meta)
    ):
        return IndexSyncResult(
            ok=True,
            committed=True,
            source_kind="local",
            tree_key=prev_meta.tree_key,
            generation=prev_meta.generation,
            source_coverage=prev_meta.source_coverage,
            coverage=prev_meta.coverage,
            negative_result_authoritative=prev_meta.negative_result_authoritative,
            indexed_files=0,
            tombstoned_files=0,
            reused_l1_blobs=reused_l1,
            isolated_backslash_files=isolated_bs,
            unstable_files=unstable,
            snapshot_path=prev_meta.latest_snapshot_path,
            meta=prev_meta,
        )
    committed, new_meta = store.commit_generation(
        tree_key=tree_key,
        head_commit=client_name,
        source_kind=source_kind,
        upserts=upserts,
        tombstones=sorted(tombstones),
        prev_dirty_paths=[],
        prev_overlay_paths=sorted(overlay_paths),
        source_coverage=source_coverage,
        reset_tree=reset_tree,
        expected_base_generation=prev_meta.generation,
    )
    return IndexSyncResult(
        ok=True,
        committed=committed,
        source_kind=source_kind,
        tree_key=new_meta.tree_key or tree_key,
        generation=new_meta.generation,
        source_coverage=new_meta.source_coverage,
        parser_version=new_meta.parser_version,
        schema_version=new_meta.schema_version,
        coverage=new_meta.coverage,
        negative_result_authoritative=new_meta.negative_result_authoritative,
        indexed_files=len(upserts),
        tombstoned_files=len(tombstones),
        reused_l1_blobs=reused_l1,
        isolated_backslash_files=isolated_bs,
        unstable_files=unstable,
        snapshot_path=new_meta.latest_snapshot_path,
        meta=new_meta,
    )


__all__ = [
    "IndexSyncResult",
    "detect_language",
    "extract_l1_blob",
    "parse_git_diff_tree_raw_z",
    "parse_git_status_porcelain_z",
    "sync_code_index",
]
