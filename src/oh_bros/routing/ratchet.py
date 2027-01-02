"""Upward-only risk ratchet, deterministic diff scanner and hard delivery gate."""

from __future__ import annotations

import ast
import hashlib
import json
import io
import re
import tokenize
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from time import perf_counter
from typing import Any

from pydantic import BaseModel, Field

from oh_bros.check_rules import max_disjoint_review_families, normalize_family, validate_delivery_unions
from oh_bros.contracts import ObservedReport, RiskLevel, TaskBrief
from oh_bros.ports import strip_inline_comment as _strip_inline_comment
from oh_bros.storage.sqlite_ledger import Ledger

_RISK_ORDER = (RiskLevel.LOW, RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL)
_RISK_RANK = {risk: index for index, risk in enumerate(_RISK_ORDER)}

_SKIP_DIRS = {".git", ".venv", "venv", "node_modules", "__pycache__", ".mypy_cache", ".pytest_cache"}

_DECL_RE = re.compile(
    r"^(?P<indent>\s*)(?:async\s+)?(?P<kind>def|class)\s+(?P<name>[A-Za-z_]\w*)\b"
)
# A public multiline signature header (`def foo(` / `class Foo(`) opening a parenthesised
# signature that continues on the following hunk lines.  Matched after diff prefixes are stripped.
_PUBLIC_MULTILINE_SIG_RE = re.compile(
    r"^\s*(?:async\s+)?(?:def|class)\s+(?P<name>[A-Za-z_]\w*)\s*\("
)
_SUBPROCESS_CALL_RE = re.compile(
    r"\bsubprocess\.(?:run|Popen|check_output|check_call|call|check)\s*\("
)
_A1_MARKERS = re.compile(
    r"(@\s*mcp\.tool\b"
    r"|@\s*(?:app|router|blueprint|bp)\.(?:get|post|put|patch|delete|route)\b"
    r"|\badd_argument\s*\("
    r"|@click\.(?:command|group)\b"
    r"|\btyper\.Typer\b)",
    re.IGNORECASE,
)
_API_DECORATOR_RE = re.compile(
    r"^\s*@\s*(?:(?:functools\.)?cached_property|property|classmethod|staticmethod"
    r"|(?P<abstract>(?:abc\.)?abstractmethod)|[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*\.(?:setter|deleter))\b"
)
_A2_RE = re.compile(
    r"(\b(?:threading|asyncio|multiprocessing)\s*\."
    r"|\b(?:RLock|Lock|Semaphore|Condition|Event)\s*\("
    r"|\bre\.(?:compile|match|search|sub|subn|fullmatch|findall|finditer|split)\s*\("
    r"|\btransactions?\b"
    r"|\b(?:SELECT|INSERT|UPDATE|DELETE|CREATE|ALTER)\b)",
)
_A3_RE = re.compile(
    r"(\bsubprocess\b"
    r"|\bshell\s*=\s*True\b"
    r"|\beval\s*\("
    r"|\bexec\s*\("
    r"|\bos\.remove\b"
    r"|\bos\.unlink\b"
    r"|\bshutil\.rmtree\b"
    r"|\bgit\s+clean\b"
    r"|\bgit\s+reset\s+--hard\b"
    r"|\bchmod\b"
    r"|\bO_NOFOLLOW\b"
    r"|\bsandbox_mode\b"
    r"|\bevaluate_acp_permission\b"
    r"|\bdisable_shell_tools\b)",
)
_A4_BARE_EXCEPT = re.compile(
    r"^\s*except(?:\s+Exception)?\s*:\s*(?:pass\s*)?(?:#.*)?$"
)
_ASSERT_RE = re.compile(r"^\s*assert\b")
_RAISES_RE = re.compile(r"pytest\.raises\s*\(")
_SKIP_RE = re.compile(r"(?:@?pytest\.mark\.(?:skip|xfail)\b|pytest\.skip\s*\()")
_IMPORT_RE = re.compile(r"^\s*(?:from\s+([A-Za-z_][\w.]*)\s+import\b|import\s+([A-Za-z_][\w.]*))")
_HUNK_HEADER_RE = re.compile(
    r"^@@ -(?P<old_start>\d+)(?:,(?P<old_count>\d+))? "
    r"\+(?P<new_start>\d+)(?:,(?P<new_count>\d+))? @@(?: (?P<context>.*))?$"
)
# Symmetric `diff --git a/<path> b/<path>` pairs (paths may contain spaces; never tokenize).
_DIFF_GIT_PATH_RE = re.compile(r"^diff --git a/(?P<path>.+) b/(?P=path)$")
# The trailing text Git appends after the closing `@@` is the enclosing declaration.
_HUNK_PUBLIC_DECL_RE = re.compile(
    r"^\s*(?:async\s+)?(?P<kind>def|class)\s+(?P<name>[A-Za-z_]\w*)\b"
)
# Signature-only line shapes (used when the hunk header names a public def/class but the opening
# line itself is outside the hunk).  Body statements such as `return x` / `x = 1` never match.
_PARAM_ANNOTATED_RE = re.compile(
    r"^\s*\*{0,2}[A-Za-z_]\w*\s*:\s*[^=,]+(?:=[^,]*)?\s*,?\s*$"
)
_PARAM_TRAILING_COMMA_RE = re.compile(
    r"^\s*\*{0,2}[A-Za-z_]\w*(?:\s*:\s*[^=,]+)?(?:\s*=\s*[^,]+)?\s*,\s*$"
)
_PARAM_SEPARATOR_RE = re.compile(r"^\s*(?:\*|/)\s*,\s*(?:#.*)?$")
_PARAM_CLOSE_RE = re.compile(r"^\s*\)\s*(?:->\s*[^:]+)?\s*:\s*$")
_SUBPROCESS_EXEC_KWARG_RE = re.compile(
    r"(?<![A-Za-z0-9_.])(?:cwd|executable|shell|preexec_fn|creationflags|startupinfo)\s*=(?!=)"
)
_SUBPROCESS_CALL_NAMES = frozenset({"run", "Popen", "check_output", "check_call", "call", "check"})
_DANGEROUS_NAME_CALLS = frozenset({"eval", "exec"})
_DANGEROUS_OS_CALLS = frozenset({"remove", "unlink"})
_DANGEROUS_SHUTIL_CALLS = frozenset({"rmtree"})


class RatchetEvent(BaseModel):
    trigger_id: str
    old_risk: str
    new_risk: str
    evidence_ref: str = ""
    detail: str = ""


class RatchetOutcome(BaseModel):
    risk_before: RiskLevel
    risk_after: RiskLevel
    events: list[RatchetEvent] = Field(default_factory=list)
    # EVERY rule that matched, even when the risk was already at/above its floor and therefore no
    # `RatchetEvent` (risk-raising transition) was recorded.  `events` stays backward compatible.
    matched_triggers: list[str] = Field(default_factory=list)
    # Structured evidence of suppression additions (A7) and verification-gate loosening (A8).
    # Populated on EVERY evaluation, independent of `current_risk`/`events`.
    gate_erosion_signals: list[dict[str, Any]] = Field(default_factory=list)
    elapsed_ms: float = 0.0
    escalated: bool = False


class DeliveryGateResult(BaseModel):
    allowed: bool
    risk_effective_final: RiskLevel
    required_review_families: int
    delivered_review_families: int
    missing_requirements: list[str] = Field(default_factory=list)


def _raise_to(
    current: RiskLevel,
    trigger_id: str,
    events: list[RatchetEvent],
    *,
    floor: RiskLevel,
    detail: str = "",
) -> RiskLevel:
    if _RISK_RANK[floor] <= _RISK_RANK[current]:
        return current
    events.append(RatchetEvent(
        trigger_id=trigger_id, old_risk=current.value, new_risk=floor.value, detail=detail,
    ))
    return floor


def _escalate(
    current: RiskLevel,
    trigger_id: str,
    events: list[RatchetEvent],
    *,
    detail: str = "",
) -> RiskLevel:
    """Raise an ordinary runtime signal by one level, up to HIGH."""
    index = min(_RISK_RANK[current] + 1, _RISK_RANK[RiskLevel.HIGH])
    return _raise_to(current, trigger_id, events, floor=_RISK_ORDER[index], detail=detail)


def _non_test_changed_line_count(observed: ObservedReport) -> int:
    """T3 evidence: changed lines outside test files, with backward-compatible fallbacks."""
    if observed.non_test_changed_lines is not None:
        return int(observed.non_test_changed_lines)
    ref = observed.diff_artifact_ref
    if ref:
        artifact = Path(ref)
        if artifact.is_file():
            try:
                parsed = _parse_diff(artifact.read_text(encoding="utf-8", errors="replace"))
            except OSError:
                parsed = None
            if parsed is not None and parsed.hunks:
                changed = [*parsed.added, *parsed.removed]
                return sum(1 for path, _text, _lineno in changed if not _is_test_file(path))
    touched = set(observed.diff_files) | set(observed.untracked_files)
    if touched and all(_is_test_file(path) for path in touched):
        return 0
    return int(observed.added_lines + observed.removed_lines)


def evaluate_runtime_ratchet(
    *,
    current_risk: RiskLevel,
    observed: ObservedReport,
    brief: TaskBrief,
    inner_heal_rounds: int = 0,
    same_cause_triggered: bool = False,
) -> RatchetOutcome:
    started = perf_counter()
    risk = RiskLevel(current_risk)
    events: list[RatchetEvent] = []
    matched_triggers: list[str] = []

    if observed.scope_violations or observed.reverted_violations:
        matched_triggers.append("T1")
        risk = _escalate(risk, "T1", events, detail="scope/revert violation observed")
    touched = set(observed.diff_files) | set(observed.untracked_files)
    if (brief.max_changed_files is not None and len(touched) > brief.max_changed_files) or len(touched) >= 8:
        matched_triggers.append("T2")
        risk = _escalate(risk, "T2", events, detail=f"{len(touched)} changed files")
    non_test_lines = _non_test_changed_line_count(observed)
    if non_test_lines > brief.max_changed_lines:
        matched_triggers.append("T3")
        risk = _escalate(
            risk, "T3", events,
            detail=f"{non_test_lines} non-test changed lines > {brief.max_changed_lines}",
        )
    if inner_heal_rounds >= 2 or same_cause_triggered:
        matched_triggers.append("T4")
        risk = _escalate(risk, "T4", events, detail="repeated inner-heal cause")
    if observed.newly_failed_cases:
        matched_triggers.append("T5")
        risk = _escalate(risk, "T5", events, detail="newly failing cases")
    if observed.reparse_violations or observed.head_moved:
        matched_triggers.append("T6")
        floor = RiskLevel.CRITICAL if risk in (RiskLevel.HIGH, RiskLevel.CRITICAL) else RiskLevel.HIGH
        risk = _raise_to(risk, "T6", events, floor=floor, detail="workspace HEAD moved / reparse failed")
    if observed.test_tampering_detected:
        matched_triggers.append("T7")
        risk = _raise_to(risk, "T7", events, floor=RiskLevel.CRITICAL, detail="test tampering detected")

    return RatchetOutcome(
        risk_before=RiskLevel(current_risk),
        risk_after=risk,
        events=events,
        matched_triggers=matched_triggers,
        elapsed_ms=(perf_counter() - started) * 1000.0,
        escalated=_RISK_RANK[risk] > _RISK_RANK[RiskLevel(current_risk)],
    )


@dataclass
class _Hunk:
    path: str
    context: str
    lines: list[tuple[str, str]] = field(default_factory=list)
    raw_context: str = ""
    old_start: int = 0
    new_start: int = 0
    new_count: int = 0


@dataclass
class _ParsedDiff:
    files: list[str]
    added: list[tuple[str, str, int | None]]
    removed: list[tuple[str, str, int | None]]
    hunks: list[_Hunk]


def _clean_diff_path(raw: str, *, strip_ab: bool = True) -> str:
    """Strip `a/`/`b/` prefixes, timestamp suffixes and C-style quoting from a diff path.

    ``strip_ab=False`` is for callers that already consumed the single Git `a/`/`b/` prefix (the
    `diff --git` header): the remaining text is the real repository path and a path that itself
    starts with `a/` or `b/` must never be stripped again.
    """
    # Never strip spaces: a POSIX filename may legitimately end (or start) with a space
    # (`extra.py `), and collapsing it onto `extra.py` would let the reverted-untracked
    # synthesizer believe that path was already represented by the diff.
    text = raw.rstrip("\r\n")
    if "\t" in text:
        text = text.split("\t", 1)[0]
    if len(text) >= 2 and text.startswith('"') and text.endswith('"'):
        try:
            unquoted = ast.literal_eval(text)
        except (ValueError, SyntaxError):
            unquoted = text[1:-1]
        if isinstance(unquoted, str):
            text = unquoted
    if strip_ab:
        # Exactly one prefix, never a `while` loop: `a/a/extra.py` is the path `a/extra.py`.
        if text.startswith("a/"):
            return text[2:]
        if text.startswith("b/"):
            return text[2:]
    return text


def _diff_lines(diff_text: str) -> list[str]:
    """Split a diff on Git's LF/CRLF line endings only.

    ``str.splitlines`` also breaks on form-feed (U+000C), vertical tab, ``\\x85``, ``\\u2028`` and
    ``\\u2029``.  A single hunk body line containing one of those characters would be counted as
    several lines, prematurely exhausting the hunk and letting a following ``+++`` body line spoof
    a file header.  Git diffs are LF/CRLF-delimited, so split only on ``\\n`` and strip one ``\\r``.
    """
    if not diff_text:
        return []
    lines = diff_text[:-1].split("\n") if diff_text.endswith("\n") else diff_text.split("\n")
    return [line[:-1] if line.endswith("\r") else line for line in lines]


def _parse_diff(diff_text: str) -> _ParsedDiff:
    """Parse a unified/Git diff, preserving positional line numbers and hunk contexts.

    Headerless unified diffs are supported: `+++ b/<path>` (or `--- a/<path>` when the new side is
    `/dev/null`) establishes `current_file`, so test-weakening detection never loses the path.
    """
    files: list[str] = []
    added: list[tuple[str, str, int | None]] = []
    removed: list[tuple[str, str, int | None]] = []
    hunks: list[_Hunk] = []
    current = ""
    pending_old = ""
    old_lineno = new_lineno = 0
    old_rem = new_rem = 0
    hunk: _Hunk | None = None
    in_hunk = False
    for raw in _diff_lines(diff_text):
        # While a hunk still has lines remaining, every `-`/`+`/` ` line is body text even when it
        # looks like a file header (`--- legacy note` / `+++ new note`).  Counting `@@ -a,b +c,d @@`
        # is the only reliable way to find the real end of the hunk.
        if in_hunk and hunk is not None and (old_rem > 0 or new_rem > 0):
            if raw.startswith("\\"):
                continue
            prefix, text = raw[:1], raw[1:]
            if prefix == "+":
                added.append((current, text, new_lineno))
                hunk.lines.append(("+", text))
                new_lineno += 1
                new_rem -= 1
            elif prefix == "-":
                removed.append((current, text, old_lineno))
                hunk.lines.append(("-", text))
                old_lineno += 1
                old_rem -= 1
            elif prefix in (" ", ""):
                hunk.lines.append((" ", text))
                old_lineno += 1
                new_lineno += 1
                old_rem -= 1
                new_rem -= 1
            else:
                # Malformed/truncated hunk: let the real header parsers below take over.
                in_hunk, hunk = False, None
                old_rem = new_rem = 0
            if prefix in ("+", "-", " ", ""):
                if old_rem <= 0 and new_rem <= 0:
                    in_hunk = False
                continue
        if raw.startswith("diff --git "):
            match = _DIFF_GIT_PATH_RE.match(raw)
            if match is not None:
                # The regex already consumed the single `a/`/`b/` prefix: keep `a/extra.py` intact.
                current = _clean_diff_path(match.group("path"), strip_ab=False)
            elif " b/" in raw:
                # `rsplit(" b/")` likewise leaves the repository path without its Git prefix.
                current = _clean_diff_path(raw.rsplit(" b/", 1)[1], strip_ab=False)
            else:
                current = ""
            if current and current not in files:
                files.append(current)
            hunk, in_hunk = None, False
            old_rem = new_rem = 0
            continue
        if raw.startswith("--- "):
            candidate = _clean_diff_path(raw[4:])
            pending_old = "" if candidate in ("", "/dev/null") else candidate
            hunk, in_hunk = None, False
            old_rem = new_rem = 0
            continue
        if raw.startswith("+++ "):
            candidate = _clean_diff_path(raw[4:])
            current = pending_old if candidate in ("", "/dev/null") else candidate
            if current and current not in files:
                files.append(current)
            hunk, in_hunk = None, False
            old_rem = new_rem = 0
            continue
        header = _HUNK_HEADER_RE.match(raw)
        if header:
            old_lineno = int(header.group("old_start"))
            new_lineno = int(header.group("new_start"))
            old_rem = int(header.group("old_count") or 1)
            new_rem = int(header.group("new_count") or 1)
            raw_context = (header.group("context") or "").rstrip()
            hunk = _Hunk(
                path=current,
                context=raw_context.strip(),
                raw_context=raw_context,
                old_start=old_lineno,
                new_start=new_lineno,
                new_count=new_rem,
            )
            hunks.append(hunk)
            in_hunk = True
            continue
        if not in_hunk or hunk is None or raw.startswith("\\"):
            continue
        prefix, text = raw[:1], raw[1:]
        if prefix == "+":
            added.append((current, text, new_lineno))
            hunk.lines.append(("+", text))
            new_lineno += 1
        elif prefix == "-":
            removed.append((current, text, old_lineno))
            hunk.lines.append(("-", text))
            old_lineno += 1
        elif prefix in (" ", ""):
            hunk.lines.append((" ", text))
            old_lineno += 1
            new_lineno += 1
    return _ParsedDiff(files=files, added=added, removed=removed, hunks=hunks)


def _looks_like_parameter_line(text: str) -> bool:
    stripped = text.strip()
    if not stripped or stripped.startswith("#"):
        return False
    return bool(
        _PARAM_ANNOTATED_RE.match(stripped)
        or _PARAM_TRAILING_COMMA_RE.match(stripped)
        or _PARAM_SEPARATOR_RE.match(stripped)
        or _PARAM_CLOSE_RE.match(stripped)
    )


def _hunk_header_signature_changed(
    hunks: Sequence[_Hunk],
    *,
    project_root: Path | None = None,
    ast_cache: _AstFileCache | None = None,
) -> bool:
    """A public decl named by an unclosed hunk header plus a changed parameter line is an A1 signature edit."""
    for hunk in hunks:
        if _is_test_file(hunk.path):
            continue
        match = _HUNK_PUBLIC_DECL_RE.match(hunk.context)
        if match is None:
            continue
        name = match.group("name")
        is_class = match.group("kind") == "class"
        if not (_is_public_name(name) if is_class else _is_public_member_name(name)):
            continue
        # An already-closed header (e.g. `def outer():` or `class Box:`) cannot continue a
        # multiline parameter list into the hunk body.
        header_depth = _paren_delta(hunk.context)
        if header_depth <= 0:
            continue
        if (
            project_root is not None
            and hunk.path
            and hunk.path.lower().endswith(".py")
            and len(hunk.raw_context) > len(hunk.raw_context.lstrip())
        ):
            pub_lines: set[int] | None = None
            if ast_cache is not None:
                pub_lines = ast_cache.get_public_sig_lines(project_root, hunk.path)
            else:
                source = _read_python_source(project_root, hunk.path)
                if source is not None:
                    try:
                        tree = ast.parse(source)
                    except (SyntaxError, ValueError):
                        tree = None
                    if tree is not None:
                        pub_lines = _public_signature_lines(tree, source)
            if pub_lines is not None:
                hunk_end = hunk.new_start + max(hunk.new_count, 1)
                if not (set(range(hunk.new_start, hunk_end + 1)) & pub_lines):
                    continue
        depth = header_depth
        for prefix, text in hunk.lines:
            if depth <= 0:
                break
            if prefix in "+-" and _looks_like_parameter_line(text):
                return True
            if prefix in (" ", "+"):
                depth += _paren_delta(text)
    return False


def _read_python_source(project_root: Path, rel: str) -> str | None:
    if not rel.endswith(".py"):
        return None
    try:
        root = project_root.resolve()
        candidate = (root / rel).resolve()
        candidate.relative_to(root)
    except (OSError, ValueError):
        return None
    try:
        return candidate.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return None


def _parse_python_tree(project_root: Path, rel: str) -> ast.AST | None:
    source = _read_python_source(project_root, rel)
    if source is None:
        return None
    try:
        return ast.parse(source)
    except (SyntaxError, ValueError):
        return None


def _build_decl_scope_map(tree: ast.AST) -> dict[tuple[str, int], str]:
    """Single-pass AST walk mapping `(name, lineno)` -> `function`/`private_class`/`class`/`module`."""
    scopes: dict[tuple[str, int], str] = {}
    stack: list[tuple[ast.AST, ast.AST | None, bool, bool]] = [(tree, None, False, False)]
    while stack:
        node, scope, in_func, in_priv_cls = stack.pop()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if in_func:
                kind = "function"
            elif in_priv_cls:
                kind = "private_class"
            elif isinstance(scope, ast.ClassDef):
                kind = "class"
            else:
                kind = "module"
            scopes[(node.name, node.lineno)] = kind
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            child_scope: ast.AST | None = node
            child_in_func = True
            child_in_priv_cls = in_priv_cls
        elif isinstance(node, ast.ClassDef):
            child_scope = node
            child_in_func = in_func
            child_in_priv_cls = in_priv_cls or not _is_public_name(node.name)
        else:
            child_scope = scope
            child_in_func = in_func
            child_in_priv_cls = in_priv_cls
        for child in ast.iter_child_nodes(node):
            stack.append((child, child_scope, child_in_func, child_in_priv_cls))
    return scopes


@dataclass
class _AstFileCache:
    """Per-evaluation cache of parsed Python source, AST, public signature lines, and decl scopes."""

    sources: dict[str, tuple[str | None, ast.AST | None]] = field(default_factory=dict)
    public_sig_spans: dict[str, list[tuple[int, int]]] = field(default_factory=dict)
    public_sig_lines: dict[str, set[int]] = field(default_factory=dict)
    decl_scopes: dict[str, dict[tuple[str, int], str]] = field(default_factory=dict)

    def get_source_and_tree(self, project_root: Path, rel: str) -> tuple[str | None, ast.AST | None]:
        cached = self.sources.get(rel)
        if cached is not None:
            return cached
        source = _read_python_source(project_root, rel)
        tree: ast.AST | None = None
        if source is not None:
            try:
                tree = ast.parse(source)
            except (SyntaxError, ValueError):
                tree = None
        result = (source, tree)
        self.sources[rel] = result
        return result

    def get_public_sig_spans(self, project_root: Path, rel: str) -> list[tuple[int, int]] | None:
        if rel in self.public_sig_spans:
            return self.public_sig_spans[rel]
        source, tree = self.get_source_and_tree(project_root, rel)
        if tree is None:
            return None
        spans = _public_signature_spans(tree, source)
        self.public_sig_spans[rel] = spans
        return spans

    def get_public_sig_lines(self, project_root: Path, rel: str) -> set[int] | None:
        if rel in self.public_sig_lines:
            return self.public_sig_lines[rel]
        spans = self.get_public_sig_spans(project_root, rel)
        if spans is None:
            return None
        lines = {lineno for start, end in spans for lineno in range(start + 1, end + 1)}
        self.public_sig_lines[rel] = lines
        return lines

    def get_decl_scope(
        self, project_root: Path, rel: str, name: str, lineno: int | None
    ) -> str | None:
        if lineno is None:
            return None
        scope_map = self.decl_scopes.get(rel)
        if scope_map is None:
            _source, tree = self.get_source_and_tree(project_root, rel)
            if tree is None:
                return None
            scope_map = _build_decl_scope_map(tree)
            self.decl_scopes[rel] = scope_map
        return scope_map.get((name, lineno))


def _changed_lines_by_file(lines: Sequence[tuple[str, str, int | None]]) -> dict[str, set[int]]:
    grouped: dict[str, set[int]] = {}
    for path, _text, lineno in lines:
        if path and lineno is not None:
            grouped.setdefault(path, set()).add(lineno)
    return grouped


def _header_colon_end_line_from_lines(
    lines: Sequence[str],
    node: ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef,
) -> int | None:
    """Return the line number of the `:` token closing `node`'s header via lazy slice tokenization.

    Each declaration scans strictly its own header slice up to its first body/decorator line and
    returns immediately upon hitting the closing `:` at bracket depth 0, giving O(N) single-pass
    cost across the entire file instead of quadratic rescanning from token 0.
    """
    start_lineno = node.lineno
    if start_lineno < 1 or start_lineno > len(lines):
        return None
    if node.body:
        first_stmt = node.body[0]
        body_start = first_stmt.lineno
        for dec in getattr(first_stmt, "decorator_list", ()):
            if dec.lineno < body_start:
                body_start = dec.lineno
        if body_start <= start_lineno:
            return start_lineno
        slice_end = min(body_start, len(lines))
    else:
        raw_end = getattr(node, "end_lineno", start_lineno) or start_lineno
        slice_end = min(max(raw_end, start_lineno), len(lines))

    idx = start_lineno - 1

    def _readline() -> str:
        nonlocal idx
        if idx >= slice_end:
            return ""
        line = lines[idx]
        idx += 1
        return line

    depth = 0
    try:
        for tok in tokenize.generate_tokens(_readline):
            if tok.start < (1, node.col_offset):
                continue
            if tok.type == tokenize.OP:
                s = tok.string
                if s in "([{":
                    depth += 1
                elif s in ")]}":
                    depth = max(0, depth - 1)
                elif s == ":" and depth == 0:
                    return start_lineno + tok.start[0] - 1
    except (tokenize.TokenError, IndentationError):
        return None
    return start_lineno


def _public_signature_spans(tree: ast.AST, source: str | None = None) -> list[tuple[int, int]]:
    """Inclusive `(start_lineno, header_end_lineno)` spans of multiline public class/def headers.

    Truncates every `ClassDef` and `FunctionDef`/`AsyncFunctionDef` span strictly at its header
    closing `:` (never extending into the first member's decorators or body), excludes private
    members and classes, and excludes function-local nested declarations.
    """
    lines: list[str] | None = source.splitlines(keepends=True) if source is not None else None
    spans: list[tuple[int, int]] = []

    def _visit(stmts: Sequence[ast.stmt], *, in_class: bool) -> None:
        for node in stmts:
            if isinstance(node, ast.ClassDef):
                if not _is_public_name(node.name):
                    continue
                header_end = (
                    _header_colon_end_line_from_lines(lines, node) if lines is not None else None
                )
                if header_end is None:
                    header_nodes: list[ast.AST] = [
                        *node.bases,
                        *node.keywords,
                        *getattr(node, "type_params", ()),
                    ]
                    header_end = node.lineno
                    for h in header_nodes:
                        end = getattr(h, "end_lineno", None) or getattr(h, "lineno", None)
                        if isinstance(end, int) and end > header_end:
                            header_end = end
                if header_end > node.lineno:
                    spans.append((node.lineno, header_end))
                _visit(node.body, in_class=True)
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                is_public = _is_public_member_name(node.name) if in_class else _is_public_name(node.name)
                if not is_public:
                    continue
                header_end = (
                    _header_colon_end_line_from_lines(lines, node) if lines is not None else None
                )
                if header_end is None:
                    func_header_nodes: list[ast.AST] = [node.args]
                    if node.returns is not None:
                        func_header_nodes.append(node.returns)
                    func_header_nodes.extend(getattr(node, "type_params", ()))
                    header_end = node.lineno
                    for h in func_header_nodes:
                        for sub in ast.walk(h):
                            end = getattr(sub, "end_lineno", None) or getattr(sub, "lineno", None)
                            if end is not None and end > header_end:
                                header_end = end
                if header_end > node.lineno:
                    spans.append((node.lineno, header_end))
                # Never recurse into function bodies: nested `def`/`class` are function-local.
            else:
                for attr in ("body", "orelse", "finalbody"):
                    sub_body = getattr(node, attr, None)
                    if isinstance(sub_body, list):
                        _visit(sub_body, in_class=in_class)
                for handler in getattr(node, "handlers", ()):
                    if isinstance(handler, ast.ExceptHandler):
                        _visit(handler.body, in_class=in_class)
                for case in getattr(node, "cases", ()):
                    case_body = getattr(case, "body", None)
                    if isinstance(case_body, list):
                        _visit(case_body, in_class=in_class)

    if isinstance(tree, ast.Module):
        _visit(tree.body, in_class=False)
    return spans


def _public_signature_lines(tree: ast.AST, source: str | None = None) -> set[int]:
    """Line numbers belonging strictly to multiline headers of public classes/functions/methods."""
    return {
        lineno
        for start, end in _public_signature_spans(tree, source)
        for lineno in range(start + 1, end + 1)
    }


def _hunk_deletion_anchors(
    hunks: Sequence[_Hunk],
    *,
    include_test_files: bool = False,
) -> dict[str, list[tuple[int, int]]]:
    """Post-edit `(before_line, after_line)` context pairs bracketing deleted code runs in hunks."""
    anchors: dict[str, list[tuple[int, int]]] = {}
    for hunk in hunks:
        if not hunk.path or (not include_test_files and _is_test_file(hunk.path)):
            continue
        cur_new = hunk.new_start
        idx = 0
        lines = hunk.lines
        total = len(lines)
        while idx < total:
            prefix, _text = lines[idx]
            if prefix == "-":
                prev_is_ctx = idx > 0 and lines[idx - 1][0] == " "
                run_has_code = False
                while idx < total and lines[idx][0] == "-":
                    if _is_code_line(lines[idx][1]):
                        run_has_code = True
                    idx += 1
                next_is_ctx = idx < total and lines[idx][0] == " "
                if run_has_code:
                    if prev_is_ctx and next_is_ctx and cur_new > 1:
                        anchors.setdefault(hunk.path, []).append((cur_new - 1, cur_new))
                    elif hunk.new_count == 0 and hunk.new_start >= 1 and not prev_is_ctx and not next_is_ctx:
                        anchors.setdefault(hunk.path, []).append((hunk.new_start, hunk.new_start + 1))
                continue
            if prefix in (" ", "+"):
                cur_new += 1
            idx += 1
    return anchors


def _ast_public_signature_change_hits(
    project_root: Path | None,
    lines: Sequence[tuple[str, str, int | None]],
    *,
    hunks: Sequence[_Hunk] = (),
    ast_cache: _AstFileCache | None = None,
) -> bool:
    if project_root is None:
        return False

    def _get_spans(rel: str) -> list[tuple[int, int]] | None:
        if ast_cache is not None:
            return ast_cache.get_public_sig_spans(project_root, rel)
        source = _read_python_source(project_root, rel)
        if source is None:
            return None
        try:
            tree = ast.parse(source)
        except (SyntaxError, ValueError):
            return None
        return _public_signature_spans(tree, source)

    for rel, line_numbers in _changed_lines_by_file(lines).items():
        if _is_test_file(rel):
            continue
        spans = _get_spans(rel)
        # A newly added header brings its own parameter lines. Only continuations of
        # existing headers count here; removed/replaced declarations are checked separately.
        if spans and any(
            start not in line_numbers and not line_numbers.isdisjoint(range(start + 1, end + 1))
            for start, end in spans
        ):
            return True
    for rel, pairs in _hunk_deletion_anchors(hunks).items():
        spans = _get_spans(rel)
        if not spans:
            continue
        if any(
            start <= before <= end and start <= after <= end
            for before, after in pairs
            for start, end in spans
        ):
            return True
    return False


def _is_dangerous_call(node: ast.Call) -> bool:
    func = node.func
    if isinstance(func, ast.Name):
        return func.id in _DANGEROUS_NAME_CALLS
    if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name):
        base = func.value.id
        if base == "subprocess":
            return func.attr in _SUBPROCESS_CALL_NAMES
        if base == "os":
            return func.attr in _DANGEROUS_OS_CALLS
        if base == "shutil":
            return func.attr in _DANGEROUS_SHUTIL_CALLS
    return False


def _dangerous_call_spans(tree: ast.AST) -> list[tuple[int, int]]:
    spans: list[tuple[int, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and _is_dangerous_call(node):
            spans.append((node.lineno, node.end_lineno or node.lineno))
    return spans


def _dangerous_call_lines(tree: ast.AST) -> set[int]:
    line_numbers: set[int] = set()
    for start, end in _dangerous_call_spans(tree):
        line_numbers.update(range(start, end + 1))
    return line_numbers


def _ast_line_change_hits(
    project_root: Path | None,
    lines: Sequence[tuple[str, str, int | None]],
    selector: "Callable[[ast.AST], set[int]]",
    *,
    ast_cache: _AstFileCache | None = None,
) -> bool:
    if project_root is None:
        return False
    for rel, line_numbers in _changed_lines_by_file(lines).items():
        if ast_cache is not None:
            _source, tree = ast_cache.get_source_and_tree(project_root, rel)
        else:
            tree = _parse_python_tree(project_root, rel)
        if tree is not None and line_numbers & selector(tree):
            return True
    return False


def _ast_dangerous_call_change_hits(
    project_root: Path | None,
    lines: Sequence[tuple[str, str, int | None]],
    *,
    hunks: Sequence[_Hunk] = (),
    ast_cache: _AstFileCache | None = None,
) -> bool:
    if project_root is None:
        return False
    if _ast_line_change_hits(project_root, lines, _dangerous_call_lines, ast_cache=ast_cache):
        return True
    for rel, pairs in _hunk_deletion_anchors(hunks, include_test_files=True).items():
        if ast_cache is not None:
            _source, tree = ast_cache.get_source_and_tree(project_root, rel)
        else:
            tree = _parse_python_tree(project_root, rel)
        if tree is None:
            continue
        spans = _dangerous_call_spans(tree)
        if any(
            start <= before <= end and start <= after <= end
            for before, after in pairs
            for start, end in spans
        ):
            return True
    return False


def _is_test_file(path: str) -> bool:
    """True only for real test paths, never for production names containing "test"."""
    normalized = path.replace("\\", "/").lower()
    parts = [part for part in normalized.split("/") if part]
    if not parts:
        return False
    if any(part in {"tests", "test", "__tests__"} for part in parts[:-1]):
        return True
    basename = parts[-1]
    if basename == "conftest.py":
        return True
    return (
        basename.startswith("test_")
        or bool(re.fullmatch(r".*_test\.py", basename))
        or bool(re.fullmatch(r".*\.test\.[^/]+", basename))
        or bool(re.fullmatch(r".*\.spec\.[^/]+", basename))
    )


def _is_dedent_statement(text: str) -> bool:
    """True for a non-blank, non-comment statement line that can close a prior indented block."""
    stripped = text.strip()
    if not stripped or stripped.startswith("#"):
        return False
    return stripped[0] not in ")]},:."


def _decl_scope_from_ast(
    project_root: Path,
    rel: str,
    name: str,
    lineno: int | None,
    *,
    ast_cache: _AstFileCache | None = None,
) -> str | None:
    """`class` / `private_class` / `function` / `module` for a declaration at `lineno`, when available."""
    if lineno is None:
        return None
    if ast_cache is not None:
        return ast_cache.get_decl_scope(project_root, rel, name, lineno)
    tree = _parse_python_tree(project_root, rel)
    if tree is None:
        return None
    return _build_decl_scope_map(tree).get((name, lineno))


def _diff_decl_scopes(diff_text: str, *, fallback_path: str | None = None) -> dict[tuple[str, int, str], str | None]:
    """Map changed declarations to their nearest lesser-indented enclosing declaration kind.

    Diff-only fallback for the class-method vs local-nested-function distinction: maintains
    separate old/new scope stacks and pops frames on ANY dedented non-blank, non-comment statement
    on the same side so module-level `if enabled:` exits a prior `def` cleanly.
    """
    scopes: dict[tuple[str, int, str], str | None] = {}
    current = fallback_path or ""
    old_stack: list[tuple[int, str]] = []
    new_stack: list[tuple[int, str]] = []
    old_lineno = new_lineno = 0
    old_rem = new_rem = 0
    in_hunk = False
    for raw in _diff_lines(diff_text):
        if in_hunk and (old_rem > 0 or new_rem > 0):
            if raw.startswith("\\"):
                continue
            prefix, text = raw[:1], raw[1:]
            if prefix not in ("+", "-", " ", ""):
                in_hunk = False
                old_rem = new_rem = 0
            else:
                declaration = _DECL_RE.match(text)
                kind = (
                    "class" if declaration is not None and declaration.group("kind") == "class"
                    else "function" if declaration is not None else None
                )
                dedent = _is_dedent_statement(text)
                indent = len(text) - len(text.lstrip()) if dedent else -1
                if dedent and prefix in (" ", "-"):
                    while old_stack and old_stack[-1][0] >= indent:
                        old_stack.pop()
                if dedent and prefix in (" ", "+"):
                    while new_stack and new_stack[-1][0] >= indent:
                        new_stack.pop()
                if prefix == "+" and kind is not None:
                    scopes[(current, new_lineno, "added")] = (
                        new_stack[-1][1] if new_stack else None
                    )
                elif prefix == "-" and kind is not None:
                    scopes[(current, old_lineno, "removed")] = (
                        old_stack[-1][1] if old_stack else None
                    )
                if kind is not None:
                    if prefix in (" ", "-"):
                        old_stack.append((indent, kind))
                    if prefix in (" ", "+"):
                        new_stack.append((indent, kind))
                if prefix == "+":
                    new_lineno += 1
                    new_rem -= 1
                elif prefix == "-":
                    old_lineno += 1
                    old_rem -= 1
                else:
                    old_lineno += 1
                    new_lineno += 1
                    old_rem -= 1
                    new_rem -= 1
                if old_rem <= 0 and new_rem <= 0:
                    in_hunk = False
                continue
        if raw.startswith("diff --git "):
            match = _DIFF_GIT_PATH_RE.match(raw)
            current = _clean_diff_path(match.group("path"), strip_ab=False) if match else current
            old_stack, new_stack, in_hunk = [], [], False
            old_rem = new_rem = 0
            continue
        if raw.startswith("+++ "):
            target = raw[4:].strip()
            if target and target != "/dev/null":
                current = _clean_diff_path(target)
            continue
        if raw.startswith("--- "):
            continue
        header = _HUNK_HEADER_RE.match(raw)
        if header:
            old_lineno = int(header.group("old_start"))
            new_lineno = int(header.group("new_start"))
            old_rem = int(header.group("old_count") or 1)
            new_rem = int(header.group("new_count") or 1)
            old_stack, new_stack = [], []
            raw_context = (header.group("context") or "").rstrip()
            context_match = _DECL_RE.match(raw_context)
            if context_match is not None:
                ctx_entry = (
                    len(raw_context) - len(raw_context.lstrip()),
                    "class" if context_match.group("kind") == "class" else "function",
                )
                old_stack.append(ctx_entry)
                new_stack.append(ctx_entry)
            in_hunk = True
            continue
    return scopes


def _is_indented_public_method(path: str, text: str, scope: str | None = None) -> bool:
    """True for an indented CLASS-BODY public `def`/`async def` declaration outside test files.

    An indented `def` nested inside another function (`def helper()` inside `def compute()`) is a
    local helper, not a public API surface change.  `scope=None` preserves the conservative legacy
    behavior when neither the AST nor diff context can identify the encloser.
    """
    if _is_test_file(path):
        return False
    match = _DECL_RE.match(text)
    if match is None or match.group("kind") != "def" or not text[:1].isspace():
        return False
    if scope == "function":
        return False
    return _is_public_member_name(match.group("name"))


def _is_code_line(text: str) -> bool:
    stripped = text.strip()
    return bool(stripped) and not stripped.startswith("#")


def _paren_delta(text: str) -> int:
    """Net bracket depth delta for a single diff line (good enough for signature/call tracking)."""
    return (
        text.count("(") + text.count("[") + text.count("{")
        - text.count(")") - text.count("]") - text.count("}")
    )


def _is_public_name(name: str) -> bool:
    return bool(name) and not name.startswith("_")


def _is_public_member_name(name: str) -> bool:
    """Public method/attribute name: normal public names plus Python dunder methods."""
    return _is_public_name(name) or (len(name) > 4 and name.startswith("__") and name.endswith("__"))


def _changed_within_multiline(
    diff_text: str,
    header_re: re.Pattern[str],
    *,
    public_only: bool = False,
    project_root: Path | None = None,
    fallback_path: str | None = None,
    ast_cache: _AstFileCache | None = None,
) -> bool:
    """True when an added/removed line sits inside a multiline header/call opened by hunk context.

    The header line itself may be context (unchanged) while a parameter/argument line changes.  We
    simulate bracket depth over the hunk so body-only edits never escalate.  When `public_only=True`,
    enclosing scope (tracked from hunk context + `@@` header and cross-checked against AST when
    `project_root` is provided) excludes function-local `def`/`class` and private-class members.
    """
    active = False
    depth = 0
    current_path = fallback_path or ""
    pending_old = ""
    old_stack: list[tuple[int, str]] = []
    new_stack: list[tuple[int, str]] = []
    old_lineno = new_lineno = 0
    old_rem = new_rem = 0
    in_hunk = False

    def _decl_stack_kind(decl_match: re.Match[str]) -> str:
        if decl_match.group("kind") == "def":
            return "function"
        return "class" if _is_public_name(decl_match.group("name")) else "private_class"

    for raw in _diff_lines(diff_text):
        is_hunk_body = in_hunk and (old_rem > 0 or new_rem > 0)
        if not is_hunk_body:
            if raw.startswith("diff --git "):
                active, depth = False, 0
                old_stack, new_stack = [], []
                in_hunk = False
                old_rem = new_rem = 0
                m = _DIFF_GIT_PATH_RE.match(raw)
                if m is not None:
                    current_path = _clean_diff_path(m.group("path"), strip_ab=False)
                elif " b/" in raw:
                    current_path = _clean_diff_path(raw.rsplit(" b/", 1)[1], strip_ab=False)
                else:
                    current_path = ""
                pending_old = ""
                continue
            if raw.startswith("--- "):
                active, depth = False, 0
                old_stack, new_stack = [], []
                in_hunk = False
                old_rem = new_rem = 0
                cand = _clean_diff_path(raw[4:])
                pending_old = "" if cand in ("", "/dev/null") else cand
                continue
            if raw.startswith("+++ "):
                active, depth = False, 0
                old_stack, new_stack = [], []
                in_hunk = False
                old_rem = new_rem = 0
                cand = _clean_diff_path(raw[4:])
                current_path = pending_old if cand in ("", "/dev/null") else cand
                continue
            header = _HUNK_HEADER_RE.match(raw)
            if header:
                active, depth = False, 0
                old_lineno = int(header.group("old_start"))
                new_lineno = int(header.group("new_start"))
                old_rem = int(header.group("old_count") or 1)
                new_rem = int(header.group("new_count") or 1)
                old_stack, new_stack = [], []
                raw_context = (header.group("context") or "").rstrip()
                ctx_match = _DECL_RE.match(raw_context)
                if ctx_match is not None:
                    ctx_entry = (
                        len(raw_context) - len(raw_context.lstrip()),
                        _decl_stack_kind(ctx_match),
                    )
                    old_stack.append(ctx_entry)
                    new_stack.append(ctx_entry)
                in_hunk = True
                continue
            if raw.startswith(("@@", "\\")):
                active, depth = False, 0
                continue
        if raw.startswith("\\"):
            continue
        if is_hunk_body and raw[:1] not in ("+", "-", " ", ""):
            in_hunk = False
            old_rem = new_rem = 0
            active, depth = False, 0
            continue
        prefix = raw[:1] if raw[:1] in "+- " else " "
        text = raw[1:] if raw[:1] in "+- " else raw
        changed = prefix in "+-" and bool(text.strip())
        skip_for_test = public_only and _is_test_file(current_path)
        was_active = active
        if skip_for_test:
            active, depth = False, 0
        elif active:
            if changed:
                return True
            depth += _paren_delta(text)
            if depth <= 0:
                active, depth = False, 0
        else:
            match = header_re.search(text)
            if match is not None and not (public_only and prefix == "+"):
                delta = _paren_delta(text)
                if delta > 0:
                    allow = True
                    if public_only:
                        decl_m = _DECL_RE.match(text)
                        name = match.group("name")
                        indent = len(text) - len(text.lstrip())
                        is_class = decl_m is not None and decl_m.group("kind") == "class"
                        scope: str | None = "module" if indent == 0 else None
                        if scope is None:
                            if (
                                project_root is not None
                                and current_path
                                and current_path.lower().endswith(".py")
                                and prefix in (" ", "+")
                                and in_hunk
                            ):
                                scope = _decl_scope_from_ast(
                                    project_root,
                                    current_path,
                                    name,
                                    new_lineno,
                                    ast_cache=ast_cache,
                                )
                            if scope is None:
                                active_stack = new_stack if prefix == "+" else old_stack
                                enclosers = [k for ind, k in active_stack if ind < indent]
                                if "function" in enclosers:
                                    scope = "function"
                                elif "private_class" in enclosers:
                                    scope = "private_class"
                                elif enclosers:
                                    scope = enclosers[-1]
                        if scope in ("function", "private_class"):
                            allow = False
                        else:
                            is_public = (
                                _is_public_name(name)
                                if (is_class or scope == "module")
                                else _is_public_member_name(name)
                            )
                            allow = is_public
                    if allow:
                        if changed:
                            return True
                        active, depth = True, delta
        if not skip_for_test and not was_active and _is_dedent_statement(text):
            indent_here = len(text) - len(text.lstrip())
            decl_here = _DECL_RE.match(text)
            kind_here = _decl_stack_kind(decl_here) if decl_here is not None else None
            if prefix in (" ", "-"):
                while old_stack and old_stack[-1][0] >= indent_here:
                    old_stack.pop()
                if kind_here is not None:
                    old_stack.append((indent_here, kind_here))
            if prefix in (" ", "+"):
                while new_stack and new_stack[-1][0] >= indent_here:
                    new_stack.pop()
                if kind_here is not None:
                    new_stack.append((indent_here, kind_here))
        if is_hunk_body:
            if prefix == "+":
                new_lineno += 1
                new_rem -= 1
            elif prefix == "-":
                old_lineno += 1
                old_rem -= 1
            else:
                old_lineno += 1
                new_lineno += 1
                old_rem -= 1
                new_rem -= 1
            if old_rem <= 0 and new_rem <= 0:
                in_hunk = False
    return False


def _module_imports(text: str, package: str) -> set[str] | None:
    """Resolve every absolute/relative import in ``text`` to dotted module names.

    ``package`` is the importing module's package (relative to ``project_root``); relative imports
    are resolved against it using standard ``ast.ImportFrom.level`` semantics.
    """
    try:
        tree = ast.parse(text)
    except (SyntaxError, ValueError, TypeError):
        return None
    package_parts = [part for part in package.split(".") if part]
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported.add(alias.name.lower())
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                up = node.level - 1
                if up > len(package_parts):
                    continue
                base_parts = package_parts[: len(package_parts) - up] if up else package_parts
                base = ".".join(base_parts)
                target = ".".join(part for part in (base, node.module or "") if part)
            else:
                target = node.module or ""
            if target:
                imported.add(target.lower())
            for alias in node.names:
                if alias.name == "*":
                    continue
                imported.add(
                    f"{target}.{alias.name}".lower() if target else alias.name.lower()
                )
            if node.level and node.module:
                # Be permissive about how `..pkg.price` is written relative to the package root:
                # a relative import that resolves outside the inferred package still counts as
                # fan-in evidence (the ratchet is upward-only).
                imported.add(node.module.lower())
                for alias in node.names:
                    if alias.name != "*":
                        imported.add(f"{node.module}.{alias.name}".lower())
    return imported


def _module_matches(imported: str, names: set[str]) -> bool:
    return any(
        imported == name
        or imported.startswith(f"{name}.")
        or imported.rsplit(".", 1)[-1] == name
        for name in names
    )


def _reverse_import_fan_in(project_root: Path, changed_files: Sequence[str]) -> int:
    module_names: set[str] = set()
    changed_paths: set[str] = set()
    for raw in changed_files:
        normalized = raw.replace("\\", "/")
        if not normalized.endswith(".py"):
            continue
        changed_paths.add(normalized.lstrip("./").lower())
        stem = normalized[:-3]
        if stem.endswith("/__init__"):
            stem = stem[: -len("/__init__")]
        parts = [part for part in stem.split("/") if part]
        if parts:
            module_names.add(".".join(parts))
            module_names.add(parts[-1])
    if not module_names:
        return 0
    count = 0
    for path in project_root.rglob("*.py"):
        if any(part in _SKIP_DIRS for part in path.parts):
            continue
        relative = path.relative_to(project_root).as_posix().lower()
        if relative in changed_paths:
            continue
        try:
            text = path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        stem_parts = relative[:-3].split("/")
        package = ".".join(stem_parts[:-1])
        imported = _module_imports(text, package)
        if imported is None:
            # Unparsable source: keep the conservative absolute-import fallback only.
            imported = set()
            for line in text.splitlines():
                match = _IMPORT_RE.match(line)
                if match:
                    imported.add((match.group(1) or match.group(2) or "").lower())
        if any(_module_matches(name, module_names) for name in imported if name):
            count += 1
    return count


def _find_decorated_target_in_file(
    project_root: Path,
    rel: str,
    start_lineno: int,
    dec_indent: int,
    initial_paren_depth: int,
) -> tuple[str, str, int, int] | None:
    """Locate the `def`/`class` following a decorator in the post-edit Python file."""
    if not rel.lower().endswith(".py") or start_lineno < 1:
        return None
    try:
        root = project_root.resolve()
        candidate = (root / rel).resolve()
        candidate.relative_to(root)
        lines = candidate.read_text(encoding="utf-8", errors="ignore").splitlines()
    except (OSError, ValueError):
        return None
    paren_depth = initial_paren_depth
    for lineno in range(start_lineno, len(lines) + 1):
        line_text = lines[lineno - 1]
        if paren_depth > 0:
            paren_depth = max(0, paren_depth + _paren_delta(line_text))
            continue
        stripped = line_text.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("@"):
            paren_depth = max(0, _paren_delta(line_text))
            continue
        decl = _DECL_RE.match(line_text)
        if decl is not None:
            target_indent = len(line_text) - len(line_text.lstrip())
            if target_indent == dec_indent:
                return (decl.group("kind"), decl.group("name"), target_indent, lineno)
        return None
    return None


def _api_decorator_changed(
    hunks: Sequence[_Hunk],
    *,
    added_declarations: set[tuple[str, int]],
    project_root: Path | None = None,
    ast_cache: _AstFileCache | None = None,
) -> bool:
    """True when a Python descriptor/calling-convention decorator changes on a public method/function.

    Adding or removing `@property`, `@cached_property`, `@classmethod`, `@staticmethod`, or
    `@abstractmethod` (or `.setter`/`.deleter`) alters calling conventions for callers and is a
    breaking public API change (A1).  Private targets (`def _internal`) and helpers demonstrably
    nested inside a function body are excluded.
    """
    for hunk in hunks:
        if _is_test_file(hunk.path):
            continue
        if hunk.path and not hunk.path.lower().endswith(".py"):
            continue
        old_stack: list[tuple[int, str]] = []
        new_stack: list[tuple[int, str]] = []
        context_match = _DECL_RE.match(hunk.raw_context)
        if context_match is not None:
            ctx_entry = (
                len(hunk.raw_context) - len(hunk.raw_context.lstrip()),
                "class" if context_match.group("kind") == "class" else "function",
            )
            old_stack.append(ctx_entry)
            new_stack.append(ctx_entry)
        new_lineno = hunk.new_start
        for idx, (prefix, text) in enumerate(hunk.lines):
            if prefix in "+-" and (decorator := _API_DECORATOR_RE.match(text)):
                dec_indent = len(text) - len(text.lstrip())
                active_stack = new_stack if prefix == "+" else old_stack
                paren_depth = max(0, _paren_delta(text))
                target: tuple[str, str, int, int | None] | None = None
                cur_new = new_lineno + (1 if prefix == "+" else 0)
                for next_prefix, next_text in hunk.lines[idx + 1 :]:
                    line_new_no = cur_new
                    if next_prefix in (" ", "+"):
                        cur_new += 1
                    if next_prefix not in (" ", prefix):
                        continue
                    if paren_depth > 0:
                        paren_depth = max(0, paren_depth + _paren_delta(next_text))
                        continue
                    stripped = next_text.strip()
                    if not stripped or stripped.startswith("#"):
                        continue
                    if stripped.startswith("@"):
                        paren_depth = max(0, _paren_delta(next_text))
                        continue
                    decl = _DECL_RE.match(next_text)
                    if decl is not None:
                        target_indent = len(next_text) - len(next_text.lstrip())
                        if target_indent == dec_indent:
                            target = (
                                decl.group("kind"),
                                decl.group("name"),
                                target_indent,
                                line_new_no if next_prefix in (" ", "+") else None,
                            )
                    break
                if target is None and project_root is not None and hunk.path:
                    start_line = (
                        new_lineno + 1
                        if prefix == "+" or hunk.new_count == 0
                        else new_lineno
                    )
                    file_target = _find_decorated_target_in_file(
                        project_root,
                        hunk.path,
                        start_line,
                        dec_indent,
                        max(0, _paren_delta(text)),
                    )
                    if file_target is not None:
                        target = file_target

                if target is not None:
                    target_kind, target_name, target_indent, target_new_lineno = target
                    is_public = (
                        _is_public_name(target_name)
                        if target_kind == "class"
                        else _is_public_member_name(target_name)
                    )
                    added_target = (
                        prefix == "+" and target_new_lineno is not None
                        and (hunk.path, target_new_lineno) in added_declarations
                    )
                    # Adding an abstract method imposes a new requirement on subclasses.
                    if is_public and (not added_target or decorator.group("abstract")):
                        scope: str | None = "module" if target_indent == 0 else None
                        if scope is None:
                            if (
                                project_root is not None
                                and hunk.path
                                and target_new_lineno is not None
                            ):
                                scope = _decl_scope_from_ast(
                                    project_root,
                                    hunk.path,
                                    target_name,
                                    target_new_lineno,
                                    ast_cache=ast_cache,
                                )
                            if scope is None:
                                scope = next(
                                    (
                                        kind
                                        for ind, kind in reversed(active_stack)
                                        if ind < target_indent
                                    ),
                                    None,
                                )
                        if scope != "function":
                            return True
                else:
                    enclosing = next(
                        (kind for ind, kind in reversed(active_stack) if ind < dec_indent),
                        None,
                    )
                    if enclosing != "function":
                        return True

            if _is_dedent_statement(text):
                indent_here = len(text) - len(text.lstrip())
                decl_here = _DECL_RE.match(text)
                kind_here = (
                    ("class" if decl_here.group("kind") == "class" else "function")
                    if decl_here is not None
                    else None
                )
                if prefix in (" ", "-"):
                    while old_stack and old_stack[-1][0] >= indent_here:
                        old_stack.pop()
                    if kind_here is not None:
                        old_stack.append((indent_here, kind_here))
                if prefix in (" ", "+"):
                    while new_stack and new_stack[-1][0] >= indent_here:
                        new_stack.pop()
                    if kind_here is not None:
                        new_stack.append((indent_here, kind_here))
            if prefix in (" ", "+"):
                new_lineno += 1
    return False


# ── A7/A8: suppression additions and verification-gate loosening ─────────────────────────────

_DOC_SUFFIXES = frozenset({".md", ".markdown", ".mdx", ".rst", ".txt", ".adoc"})
_PYTHON_SOURCE_SUFFIXES = frozenset({".py", ".pyi"})
_JS_TS_SOURCE_SUFFIXES = frozenset({".ts", ".tsx", ".js", ".jsx", ".mjs", ".cjs"})
_RUST_GO_SOURCE_SUFFIXES = frozenset({".rs", ".go"})
_SUPPRESSION_SCAN_SUFFIXES = _PYTHON_SOURCE_SUFFIXES | _JS_TS_SOURCE_SUFFIXES | _RUST_GO_SOURCE_SUFFIXES

# A8 only applies to actual gate surfaces (see `_is_gate_or_ci_path`).
_GATE_BASENAMES = frozenset({
    "jenkinsfile", "makefile", "gnumakefile", "justfile", ".oh-bros.yaml", ".oh-bros.yml",
    "package.json", "pyproject.toml", "tox.ini", "noxfile.py",
})
# `project_contract.load_project_contract` loads BOTH extensions, so A8 must inspect both.
_OH_BROS_CONTRACT_BASENAMES = frozenset({".oh-bros.yaml", ".oh-bros.yml"})
_GATE_ROOT_PATHS = frozenset({
    ".gitlab-ci.yml", ".circleci/config.yml", "azure-pipelines.yml", ".pre-commit-config.yaml",
})
_GATE_SCRIPT_SUFFIXES = (".sh", ".bash", ".zsh", ".ps1", ".bat", ".cmd")
# CI systems whose per-provider directories hold pipeline YAML at any depth.
_CI_DIRECTORY_PREFIXES = (".github/workflows/", ".gitlab/", ".circleci/", ".buildkite/")
_CI_YAML_SUFFIXES = (".yml", ".yaml")


# A suppression with no rule scope (a "blanket" suppression) hides whole classes of findings.
_TYPE_IGNORE_RE = re.compile(r"#\s*type\s*:\s*ignore(?:\[(?P<codes>[^\]]*)\])?", re.IGNORECASE)
_NOQA_RE = re.compile(r"#\s*noqa\b(?:[ \t]*:[ \t]*(?P<codes>[A-Za-z0-9_, \-]+))?", re.IGNORECASE)
_RUFF_FLAKE8_NOQA_RE = re.compile(
    r"#\s*(?P<tool>ruff|flake8)\s*:\s*noqa\b"
    r"(?:[ \t]*:[ \t]*(?P<codes>[A-Za-z0-9_, \-]+))?",
    re.IGNORECASE,
)
_MYPY_IGNORE_ERRORS_RE = re.compile(r"#\s*mypy\s*:\s*ignore-errors\b", re.IGNORECASE)
_MYPY_DISABLE_ERROR_CODE_RE = re.compile(
    r"#\s*mypy\s*:\s*disable-error-code\s*=\s*(?P<codes>[^\s#]+)", re.IGNORECASE
)
_PRAGMA_NO_COVER_RE = re.compile(r"#\s*pragma\s*:\s*no\s*cover\b", re.IGNORECASE)
_PYRIGHT_IGNORE_RE = re.compile(r"#\s*pyright\s*:\s*ignore(?:\[(?P<codes>[^\]]*)\])?", re.IGNORECASE)
_PYLINT_DISABLE_RE = re.compile(r"#\s*pylint\s*:\s*disable(?:=(?P<codes>[^\s#]+))?", re.IGNORECASE)
_TS_SUPPRESSION_RE = re.compile(r"@ts-(?P<kind>nocheck|ignore|expect-error)\b", re.IGNORECASE)
_ESLINT_DISABLE_RE = re.compile(
    r"eslint-disable(?P<variant>-next-line|-line)?\b(?P<rest>[^\n]*)", re.IGNORECASE
)
_NOLINT_RE = re.compile(r"\bnolint\b(?:\s*:\s*(?P<codes>[^\s*]+))?", re.IGNORECASE)
_RUST_ALLOW_ATTR_RE = re.compile(r"#!?\[allow\((?P<inner>[^)]*)\)\]")
_RUST_BLANKET_ALLOW = frozenset({"warnings", "clippy::all", "all"})

_CI_CONTINUE_ON_ERROR_RE = re.compile(r"continue-on-error\s*:\s*[\"']?true[\"']?\b", re.IGNORECASE)
_CI_ALLOW_FAILURE_RE = re.compile(r"allow_failure\s*:\s*[\"']?true[\"']?\b", re.IGNORECASE)
# `cmd || true`, `cmd || :`, `cmd || /bin/true`, `cmd || /usr/bin/true`, `cmd || exit 0`, and the
# shell-success suffixes `cmd; true` / `cmd; :` / `cmd; exit 0`.  Only consulted for gate/CI/shell
# files (see `_is_gate_or_ci_path`), so ordinary `const enabled = cfg.enabled || true;` source
# expressions never trip A8.
_SHELL_SOFT_FAIL_RE = re.compile(
    r"\|\|\s*(?:true\b|:(?=\s|$|[;)#])|(?:/usr)?/bin/true\b|exit\s+0\b)"
    r"|;\s*(?:true\b|:(?=\s|$|[;)#])|(?:/usr)?/bin/true\b|exit\s+0\b)"
)
_NO_VERIFY_RE = re.compile(r"(?<![\w-])--no-verify\b")
_YAML_BASELINE_FALSE_RE = re.compile(r"baseline_required\s*:\s*[\"']?false[\"']?\b", re.IGNORECASE)
_YAML_REQUIRE_CHECKS_RE = re.compile(
    r"require_checks\s*:\s*(?:[\"']?none[\"']?|\[\s*\])\s*(?:#.*)?$", re.IGNORECASE
)
_YAML_CMD_LINE_RE = re.compile(r"^\s*(?:-\s*)?cmd\s*:")


@dataclass(frozen=True)
class _Suppression:
    """One suppression marker found on a single line of a source file."""

    lineno: int
    kind: str
    rule_key: str
    blanket: bool
    tool: str
    text: str


def _normalized_suppression_path(path: str) -> str:
    normalized = str(path).replace("\\", "/").strip()
    while normalized.startswith("./"):
        normalized = normalized[2:]
    return normalized.lstrip("/")


def _is_doc_or_ignored_suppression_path(path: str) -> bool:
    """True for documentation paths that can never add real suppressions or gate changes.

    Only a TOP-LEVEL ``docs/``/``doc/`` tree and documentation file suffixes are skipped: a nested
    ``src/app/docs/router.py`` is ordinary code and its suppressions must still be ratcheted.
    """
    normalized = _normalized_suppression_path(path).lower()
    if not normalized:
        return True
    if Path(normalized).suffix in _DOC_SUFFIXES:
        return True
    return normalized.split("/", 1)[0] in {"docs", "doc"}


def _is_gate_or_ci_path(path: str) -> bool:
    """True only for CI, workflow, gate, build-config, and shell/batch script files.

    A8 shell/no-verify markers are meaningless in ordinary source: `const enabled = cfg.enabled || true;`
    in a `.ts` file or `"pytest || true"` in a Python/test string literal is not a loosened gate.
    CI soft-fail markers (`continue-on-error`, `allow_failure`) are likewise only meaningful on a
    pipeline surface, never in a source file that merely contains those strings as fixtures.
    """
    normalized = _normalized_suppression_path(path).lower()
    if not normalized:
        return False
    name = normalized.rsplit("/", 1)[-1]
    if name in _GATE_BASENAMES:
        return True
    if name.endswith(_GATE_SCRIPT_SUFFIXES):
        return True
    if normalized in _GATE_ROOT_PATHS:
        return True
    if name.endswith(_CI_YAML_SUFFIXES):
        return normalized.startswith(_CI_DIRECTORY_PREFIXES)
    return False


def _hash_comment_start(text: str) -> int:
    """Index of the first `#` outside a quoted literal, or -1 (Python/YAML/shell comments)."""
    quote: str | None = None
    escaped = False
    for index, char in enumerate(text):
        if quote is not None:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                quote = None
        elif char in ("'", '"'):
            quote = char
        elif char == "#":
            return index
    return -1


def _slash_comment_start(text: str) -> int:
    """Index of the first `//`/`/*` outside a quoted literal, or -1 (TS/JS/Rust/Go comments)."""
    quote: str | None = None
    escaped = False
    index = 0
    while index < len(text):
        char = text[index]
        if quote is not None:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                quote = None
        elif char in ("'", '"', "`"):
            quote = char
        elif char == "/" and index + 1 < len(text) and text[index + 1] in ("/", "*"):
            return index
        index += 1
    return -1


def _strip_code_comment(text: str, path: str) -> str:
    """Strip the language comment suffix from one source line (used by A8 command detection)."""
    suffix = Path(_normalized_suppression_path(path)).suffix.lower()
    if suffix in _JS_TS_SOURCE_SUFFIXES or suffix in _RUST_GO_SOURCE_SUFFIXES:
        index = _slash_comment_start(text)
        return text if index < 0 else text[:index]
    if suffix in _PYTHON_SOURCE_SUFFIXES or suffix in {
        ".yaml", ".yml", ".sh", ".bash", ".zsh", ".toml", ".cfg", ".ini", ".ps1", ".cmd", ".bat",
    } or not suffix:
        index = _hash_comment_start(text)
        return text if index < 0 else text[:index]
    candidates = [index for index in (_hash_comment_start(text), _slash_comment_start(text)) if index >= 0]
    return text[: min(candidates)] if candidates else text


def _is_oh_bros_gate_file(path: str) -> bool:
    """True for the project contract file, accepting both supported extensions."""
    return Path(_normalized_suppression_path(path)).name.lower() in _OH_BROS_CONTRACT_BASENAMES


def is_gate_surface_path(path: str) -> bool:
    """Public A8 predicate: True only for CI, gate, build-config and verification surfaces.

    Shared with the runtime so `allow_dependency_changes` can never excuse missing diff evidence
    for a file that is simultaneously a dependency manifest and a verification gate
    (`pyproject.toml`, `Makefile`, `GNUmakefile`, `package.json`, `.oh-bros.yaml`/`.oh-bros.yml`).
    """
    return _is_gate_or_ci_path(path) or _is_oh_bros_gate_file(path)


def _python_comment_suppressions(comment: str, lineno: int, raw_text: str) -> list[_Suppression]:
    found: list[_Suppression] = []
    text = raw_text.strip()
    match = _TYPE_IGNORE_RE.search(comment)
    if match is not None:
        codes = (match.group("codes") or "").strip().lower()
        found.append(_Suppression(lineno, "type_ignore", codes, not codes, "type_ignore", text))
    match = _NOQA_RE.search(comment)
    if match is not None:
        codes = re.sub(r"\s+", "", (match.group("codes") or "").strip()).lower()
        found.append(_Suppression(lineno, "noqa", codes, not codes, "noqa", text))
    match = _RUFF_FLAKE8_NOQA_RE.search(comment)
    if match is not None:
        tool = match.group("tool").lower()
        codes = re.sub(r"\s+", "", (match.group("codes") or "").strip()).lower()
        found.append(
            _Suppression(lineno, f"{tool}_noqa", codes, not codes, tool, text)
        )
    if _MYPY_IGNORE_ERRORS_RE.search(comment):
        found.append(
            _Suppression(lineno, "mypy_ignore_errors", "", True, "mypy", text)
        )
    match = _MYPY_DISABLE_ERROR_CODE_RE.search(comment)
    if match is not None:
        codes = re.sub(r"\s+", "", match.group("codes").strip()).lower()
        found.append(
            _Suppression(lineno, "mypy_disable_error_code", codes, not codes, "mypy", text)
        )
    if _PRAGMA_NO_COVER_RE.search(comment):
        found.append(_Suppression(lineno, "pragma_no_cover", "", True, "pragma_no_cover", text))
    match = _PYRIGHT_IGNORE_RE.search(comment)
    if match is not None:
        codes = (match.group("codes") or "").strip().lower()
        found.append(_Suppression(lineno, "pyright_ignore", codes, not codes, "pyright_ignore", text))
    match = _PYLINT_DISABLE_RE.search(comment)
    if match is not None:
        codes = (match.group("codes") or "").strip().lower()
        blanket = not codes or codes == "all"
        found.append(_Suppression(lineno, "pylint_disable", codes, blanket, "pylint_disable", text))
    return found


def _js_ts_comment_suppressions(comment: str, lineno: int, raw_text: str) -> list[_Suppression]:
    found: list[_Suppression] = []
    text = raw_text.strip()
    for ts_match in _TS_SUPPRESSION_RE.finditer(comment):
        suffix = ts_match.group("kind").lower()
        if suffix == "expect-error":
            found.append(_Suppression(lineno, "ts_expect_error", "", False, "ts", text))
        elif suffix == "nocheck":
            found.append(_Suppression(lineno, "ts_nocheck", "", True, "ts", text))
        else:
            found.append(_Suppression(lineno, "ts_ignore", "", True, "ts", text))
    match = _ESLINT_DISABLE_RE.search(comment)
    if match is not None:
        variant = (match.group("variant") or "").lower()
        kind = (
            "eslint_disable_next_line" if variant == "-next-line"
            else "eslint_disable_line" if variant == "-line"
            else "eslint_disable"
        )
        rest = (match.group("rest") or "").strip()
        # ESLint appends `-- <description>` after the rule list.  Strip it BEFORE splitting rules;
        # otherwise `// eslint-disable-next-line -- legacy code` looks like rule names and the
        # marker is misclassified as coded (MEDIUM) instead of blanket (HIGH).
        rest = rest.split("--", 1)[0].rstrip("*/").strip()
        rules = [part for part in re.split(r"[\s,]+", rest) if part]
        rule_key = ",".join(rules).lower()
        found.append(_Suppression(lineno, kind, rule_key, not rules, "eslint", text))
    return found


def _nolint_suppressions(comment: str, lineno: int, raw_text: str) -> list[_Suppression]:
    match = _NOLINT_RE.search(comment)
    if match is None:
        return []
    codes = (match.group("codes") or "").strip().strip(",").lower()
    blanket = not codes or codes == "all"
    return [_Suppression(lineno, "nolint", codes, blanket, "nolint", raw_text.strip())]


def _rust_allow_suppressions(code_part: str, lineno: int, raw_text: str) -> list[_Suppression]:
    found: list[_Suppression] = []
    for match in _RUST_ALLOW_ATTR_RE.finditer(code_part):
        lints = [part.strip().lower() for part in match.group("inner").split(",") if part.strip()]
        blanket = not lints or any(lint in _RUST_BLANKET_ALLOW for lint in lints)
        found.append(_Suppression(lineno, "rust_allow", ",".join(lints), blanket, "rust_allow", raw_text.strip()))
    return found


def _line_suppressions(suffix: str, lineno: int, raw: str) -> list[_Suppression]:
    """Suppression markers in one source line (diff-only fallback for the removed side)."""
    text = raw.strip()
    if suffix in _PYTHON_SOURCE_SUFFIXES:
        start = _hash_comment_start(raw)
        return _python_comment_suppressions(raw[start:], lineno, text) if start >= 0 else []
    start = _slash_comment_start(raw)
    comment = raw[start:] if start >= 0 else ""
    code_part = raw[:start] if start >= 0 else raw
    found: list[_Suppression] = []
    if suffix in _JS_TS_SOURCE_SUFFIXES:
        if comment:
            found.extend(_js_ts_comment_suppressions(comment, lineno, text))
    elif suffix == ".rs":
        found.extend(_rust_allow_suppressions(code_part, lineno, text))
        if comment:
            found.extend(_nolint_suppressions(comment, lineno, text))
    elif suffix == ".go" and comment:
        found.extend(_nolint_suppressions(comment, lineno, text))
    return found


def _read_post_image_source(project_root: Path | None, rel: str) -> str | None:
    """Read the FULL post-image file (never a diff hunk) for `.py`/`.pyi` tokenization."""
    if project_root is None or not rel:
        return None
    try:
        root = project_root.resolve()
        candidate = (root / rel).resolve()
        candidate.relative_to(root)
        if not candidate.is_file():
            return None
        return candidate.read_text(encoding="utf-8", errors="ignore")
    except (OSError, ValueError):
        return None


def _python_full_file_comment_lines(source: str) -> dict[int, str] | None:
    """Map line number -> COMMENT token text from a FULL Python source file.

    Tokenizing a complete file (instead of a partial diff hunk) keeps multiline strings and
    docstrings intact, so `# type: ignore` inside a docstring is never misread as a suppression.
    Returns `None` when the file cannot be tokenized (callers fall back to a per-line scan).
    """
    try:
        comments: dict[int, str] = {}
        for token in tokenize.generate_tokens(io.StringIO(source).readline):
            if token.type == tokenize.COMMENT:
                comments.setdefault(token.start[0], token.string)
        return comments
    except (tokenize.TokenError, IndentationError, SyntaxError, ValueError):
        return None


def _source_lines(source: str) -> list[str]:
    """Split source on Git's LF/CRLF boundaries only (so line identity matches `_diff_lines`)."""
    if not source:
        return []
    lines = source[:-1].split("\n") if source.endswith("\n") else source.split("\n")
    return [line[:-1] if line.endswith("\r") else line for line in lines]


def _reconstruct_pre_image_source(post_source: str, hunks: Sequence[_Hunk]) -> str | None:
    """Reverse-apply this file's parsed hunks to build the pre-image Python source.

    Reconstruction is allowed ONLY when every hunk's post-image (`+` and context lines) matches
    the on-disk post-image line-for-line.  A reverted/auto-reverted workspace therefore never
    fabricates a pre-image; callers fall back to the conservative docstring heuristic.
    """
    if not hunks:
        return None
    post_lines = _source_lines(post_source)
    pre_lines = list(post_lines)
    # Descending `new_start` keeps earlier hunks' coordinates valid after each splice.
    boundary = len(post_lines)
    for hunk in sorted(hunks, key=lambda item: item.new_start, reverse=True):
        if hunk.new_start < 1:
            return None
        post_span = [text for prefix, text in hunk.lines if prefix in ("+", " ")]
        pre_span = [text for prefix, text in hunk.lines if prefix in ("-", " ")]
        # A deletion-only hunk carries no post-image to verify, and a truncated hunk cannot be
        # trusted: both must use the diff-only fallback instead of a fabricated pre-image.
        if not post_span or len(post_span) != hunk.new_count:
            return None
        start = hunk.new_start - 1
        end = start + len(post_span)
        if end > boundary or post_lines[start:end] != post_span:
            return None
        pre_lines[start:end] = pre_span
        boundary = start
    return "\n".join(pre_lines)


def _triple_quote_state_after_line(line: str, state: str | None) -> str | None:
    """Advance a conservative Python triple-quote lexer state across one source line."""
    index = 0
    length = len(line)
    while index < length:
        if state is not None:
            if line[index] == "\\":
                index += 2
                continue
            if line.startswith(state, index):
                state = None
                index += 3
                continue
            index += 1
            continue
        char = line[index]
        if char == "#":
            break
        if char in ("'", '"'):
            delimiter = char * 3
            if line.startswith(delimiter, index):
                state = delimiter
                index += 3
                continue
            index += 1
            while index < length:
                if line[index] == "\\":
                    index += 2
                    continue
                if line[index] == char:
                    index += 1
                    break
                index += 1
            continue
        index += 1
    return state


def _removed_lines_inside_triple_quotes(hunks: Sequence[_Hunk]) -> set[tuple[str, int]]:
    """`(path, old_lineno)` of removed lines that start inside a triple-quoted string.

    Used only when no trustworthy pre-image can be reconstructed (`project_root is None`, the
    on-disk post-image no longer matches the hunk, or the file cannot be tokenized).  It errs
    toward classifying a removed `# noqa` as docstring text, so a fake removal can never cancel
    a genuinely added suppression (fail-closed for A7).
    """
    inside: set[tuple[str, int]] = set()
    for hunk in hunks:
        state: str | None = None
        old_lineno = hunk.old_start
        for prefix, text in hunk.lines:
            # ONLY pre-image lines may advance the pre-image lexer state. A `+` line is the
            # POST-image: feeding it here would let an interleaved `+ """` close the pre-image
            # triple quote early, so a following removed docstring `noqa` line is misread as a
            # real removed suppression and can cancel a genuinely added one.
            if prefix not in ("-", " "):
                continue
            if prefix == "-" and state is not None:
                inside.add((hunk.path, old_lineno))
            old_lineno += 1
            state = _triple_quote_state_after_line(text, state)
    return inside


def _python_removed_suppressions(
    path: str,
    removed_items: Sequence[tuple[int, str]],
    *,
    project_root: Path | None,
    hunks: Sequence[_Hunk],
) -> list[_Suppression]:
    """Removed-side Python suppressions, tokenized against a reconstructed pre-image when possible.

    Raw line scanning misreads `# noqa` inside a deleted triple-quoted docstring as a removed
    suppression, which can exactly cancel a newly added real suppression.  Reverse-applying the
    diff to the verified on-disk post-image yields the real pre-image, so only genuine COMMENT
    tokens count.
    """
    if not removed_items:
        return []
    source = _read_post_image_source(project_root, path)
    if source is not None:
        file_hunks = [hunk for hunk in hunks if hunk.path == path]
        pre_source = _reconstruct_pre_image_source(source, file_hunks)
        if pre_source is not None:
            old_comment_lines = _python_full_file_comment_lines(pre_source)
            if old_comment_lines is not None:
                pre_lines = _source_lines(pre_source)
                found: list[_Suppression] = []
                for lineno, raw in removed_items:
                    if not 1 <= lineno <= len(pre_lines) or pre_lines[lineno - 1] != raw:
                        continue
                    comment = old_comment_lines.get(lineno)
                    if comment:
                        found.extend(_python_comment_suppressions(comment, lineno, raw.strip()))
                return found
    inside_triple = _removed_lines_inside_triple_quotes(hunks)
    found = []
    for lineno, raw in removed_items:
        if (path, lineno) in inside_triple:
            continue
        found.extend(_line_suppressions(".py", lineno, raw))
    return found


def _python_full_image_suppressions(source: str) -> list[_Suppression] | None:
    """Every suppression carried by a REAL `COMMENT` token of a full Python source file.

    Returns `None` when the source cannot be tokenized so callers keep the raw-scan fallback.
    """
    comments = _python_full_file_comment_lines(source)
    if comments is None:
        return None
    lines = _source_lines(source)
    found: list[_Suppression] = []
    for lineno, comment in sorted(comments.items()):
        if not 1 <= lineno <= len(lines):
            continue
        found.extend(_python_comment_suppressions(comment, lineno, lines[lineno - 1].strip()))
    return found


def _python_full_image_new_suppressions(
    path: str,
    *,
    removed_items: Sequence[tuple[int, str]],
    project_root: Path | None,
    hunks: Sequence[_Hunk],
) -> tuple[list[_Suppression], set[str]] | None:
    """A7 for one Python file: diff the REAL COMMENT suppressions of post-image vs pre-image.

    Scanning only added diff lines cannot see a suppression that was already present as text but
    only became a real `COMMENT` token when the surrounding `\"\"\"` delimiters were deleted (zero
    added lines in the unified diff).  When the on-disk post-image is verified against every hunk
    and the pre-image can be cleanly reverse-reconstructed, both full files are tokenized and
    compared directly: suppressions are paired by (kind, rule_key), exact line matches first, so a
    same-file move stays neutral while a newly active comment (even on unchanged hunk context) is
    reported at its post-image line.

    Returns `(new_suppressions, coded_removed_tools)`, or `None` when the post-image is absent/
    mismatched or the pre-image cannot be reconstructed (callers keep the raw-scan fallback).
    """
    post_source = _read_post_image_source(project_root, path)
    if post_source is None:
        return None
    file_hunks = [hunk for hunk in hunks if hunk.path == path]
    pre_source = _reconstruct_pre_image_source(post_source, file_hunks)
    if pre_source is None:
        return None
    post_suppressions = _python_full_image_suppressions(post_source)
    pre_suppressions = _python_full_image_suppressions(pre_source)
    if post_suppressions is None or pre_suppressions is None:
        return None
    pre_pool: dict[tuple[str, str], list[_Suppression]] = {}
    for suppression in pre_suppressions:
        pre_pool.setdefault((suppression.kind, suppression.rule_key), []).append(suppression)
    unmatched: list[_Suppression] = []
    for suppression in post_suppressions:
        bucket = pre_pool.get((suppression.kind, suppression.rule_key))
        if bucket:
            exact = next(
                (
                    index
                    for index, prior in enumerate(bucket)
                    if prior.lineno == suppression.lineno
                ),
                -1,
            )
            if exact >= 0:
                bucket.pop(exact)
                continue
        unmatched.append(suppression)
    new_suppressions: list[_Suppression] = []
    for suppression in unmatched:
        bucket = pre_pool.get((suppression.kind, suppression.rule_key))
        if bucket:
            # Same key removed and re-added elsewhere in the file: a move, not a new suppression.
            bucket.pop(0)
            continue
        new_suppressions.append(suppression)
    removed_line_numbers = {lineno for lineno, _raw in removed_items}
    coded_removed_tools = {
        suppression.tool
        for suppression in pre_suppressions
        if not suppression.blanket and suppression.lineno in removed_line_numbers
    }
    return new_suppressions, coded_removed_tools


def _suppression_additions(
    parsed: "_ParsedDiff",
    *,
    project_root: Path | None,
) -> tuple[list[dict[str, Any]], bool]:
    """A7: per-(file, kind, rule) suppression additions and same-file broadening.

    The comparison is ALWAYS per file (never a repo-wide `added - removed` net): deleting a
    suppression in `a.py` and adding it in `b.py` still reports `b.py`.  Moving the exact same
    suppression line inside one file (1 removed + 1 added with the same key) is neutral.

    EVERY touched Python file is inspected (added OR removed lines), not only files with added
    lines: deleting just the `\"\"\"` delimiters around an existing `# noqa` / `# flake8: noqa` /
    `# type: ignore` turns that unchanged context line into a real suppression with zero added
    lines in the unified diff.
    """
    added_lines: dict[str, list[tuple[int, str]]] = {}
    for path, text, lineno in parsed.added:
        if path and lineno is not None:
            added_lines.setdefault(path, []).append((lineno, text))
    removed_lines: dict[str, list[tuple[int, str]]] = {}
    for path, text, lineno in parsed.removed:
        if path and lineno is not None:
            removed_lines.setdefault(path, []).append((lineno, text))

    signals: list[dict[str, Any]] = []
    any_blanket = False
    for path in dict.fromkeys([*added_lines, *removed_lines]):
        if _is_doc_or_ignored_suppression_path(path):
            continue
        suffix = Path(_normalized_suppression_path(path)).suffix.lower()
        if suffix not in _SUPPRESSION_SCAN_SUFFIXES:
            continue
        added_items = added_lines.get(path, [])
        removed_items = removed_lines.get(path, ())
        coded_removed_tools: set[str] = set()
        new_suppressions: list[_Suppression] | None = None
        if suffix in _PYTHON_SOURCE_SUFFIXES:
            full_image = _python_full_image_new_suppressions(
                path,
                removed_items=removed_items,
                project_root=project_root,
                hunks=parsed.hunks,
            )
            if full_image is not None:
                new_suppressions, coded_removed_tools = full_image
        if new_suppressions is None:
            # Fallback for files without a trustworthy on-disk post-image / reconstructible
            # pre-image (`project_root is None`, reverted patches, truncated/deletion-only hunks).
            added_suppressions: list[_Suppression] = []
            if suffix in _PYTHON_SOURCE_SUFFIXES:
                source = _read_post_image_source(project_root, path)
                comment_lines = _python_full_file_comment_lines(source) if source is not None else None
                file_lines = _source_lines(source) if source is not None else []
                for lineno, raw in sorted(added_items):
                    # Trust the full-file tokenize map ONLY when the on-disk post-image really
                    # lines up with this hunk's `(lineno, raw)`.  An auto-reverted patch leaves
                    # the old file on disk, so trusting the stale map would silently drop
                    # reverted out-of-scope suppressions; fall back to the raw line scan.
                    if (
                        comment_lines is not None
                        and 1 <= lineno <= len(file_lines)
                        and file_lines[lineno - 1] == raw
                    ):
                        comment = comment_lines.get(lineno)
                        if not comment:
                            continue
                        added_suppressions.extend(
                            _python_comment_suppressions(
                                comment, lineno, file_lines[lineno - 1].strip()
                            )
                        )
                    else:
                        added_suppressions.extend(_line_suppressions(suffix, lineno, raw))
            else:
                for lineno, raw in sorted(added_items):
                    added_suppressions.extend(_line_suppressions(suffix, lineno, raw))
            if not added_suppressions:
                continue
            removed_suppressions: list[_Suppression] = []
            if suffix in _PYTHON_SOURCE_SUFFIXES:
                removed_suppressions = _python_removed_suppressions(
                    path,
                    removed_items,
                    project_root=project_root,
                    hunks=parsed.hunks,
                )
            else:
                for lineno, raw in removed_items:
                    removed_suppressions.extend(_line_suppressions(suffix, lineno, raw))

            removed_counts: dict[tuple[str, str], int] = {}
            for suppression in removed_suppressions:
                key = (suppression.kind, suppression.rule_key)
                removed_counts[key] = removed_counts.get(key, 0) + 1
            grouped: dict[tuple[str, str], list[_Suppression]] = {}
            for suppression in added_suppressions:
                grouped.setdefault((suppression.kind, suppression.rule_key), []).append(suppression)
            new_suppressions = []
            for key, items in grouped.items():
                net = len(items) - removed_counts.get(key, 0)
                if net > 0:
                    new_suppressions.extend(items[len(items) - net:])
            coded_removed_tools = {
                suppression.tool
                for suppression in removed_suppressions
                if not suppression.blanket
            }
        if not new_suppressions:
            continue
        new_suppressions.sort(key=lambda suppression: suppression.lineno)
        per_file: list[dict[str, Any]] = []
        for suppression in new_suppressions:
            broadened = bool(suppression.blanket and suppression.tool in coded_removed_tools)
            if suppression.blanket or broadened:
                any_blanket = True
            per_file.append({
                "trigger_id": "A7",
                "file": path,
                "line": suppression.lineno,
                "kind": suppression.kind,
                "blanket": suppression.blanket,
                "broadened": broadened,
                "text": suppression.text[:120],
            })
        # Hard cap per file: the trigger is still reported even when signals are truncated.
        signals.extend(per_file[:25])
    return signals, any_blanket


def _line_indentation_width(text: str) -> int:
    """Leading indentation width with tabs expanded to the next 8-column stop (YAML scope depth)."""
    width = 0
    for char in text:
        if char == " ":
            width += 1
        elif char == "\t":
            width += 8 - (width % 8)
        else:
            break
    return width


def _is_yaml_path(path: str) -> bool:
    """True for YAML sources (`.yml`/`.yaml`), where indentation encodes scope."""
    return Path(_normalized_suppression_path(path)).suffix.lower() in _CI_YAML_SUFFIXES


def _gate_loosening_signals(parsed: "_ParsedDiff") -> list[dict[str, Any]]:
    """A8: added CI/verification soft-fails, `--no-verify`, and `.oh-bros.yaml`/`.yml` gate weakening."""
    signals: list[dict[str, Any]] = []

    def _add(path: str, lineno: int, kind: str, text: str) -> None:
        for existing in signals:
            if (
                existing.get("file") == path
                and existing.get("line") == lineno
                and existing.get("kind") == kind
            ):
                return
        signals.append({
            "trigger_id": "A8",
            "file": path,
            "line": lineno,
            "kind": kind,
            "text": text.strip()[:120],
        })

    removed_trimmed: dict[str, Counter[str]] = {}
    # YAML scope is encoded by indentation: keep the per-line widths so a removal can only cancel
    # an addition at the SAME or a DEEPER indentation (never a shallower, broader parent scope).
    removed_yaml_indents: dict[str, dict[str, list[int]]] = {}
    for path, text, _lineno in parsed.removed:
        if not path:
            continue
        trimmed = text.strip()
        if _is_yaml_path(path):
            removed_yaml_indents.setdefault(path, {}).setdefault(trimmed, []).append(
                _line_indentation_width(text)
            )
        else:
            removed_trimmed.setdefault(path, Counter())[trimmed] += 1

    for path, text, lineno in parsed.added:
        if not path or lineno is None or _is_doc_or_ignored_suppression_path(path):
            continue
        stripped = _strip_code_comment(text, path)
        line_signals: list[tuple[str, str]] = []
        if _is_gate_or_ci_path(path):
            # CI soft-fail and shell semantics only make sense on a real gate surface.  Restricting
            # them keeps ordinary source expressions and test-fixture string literals such as
            # `"continue-on-error: true"` in `tests/test_ci_parser.py` from tripping A8.
            if _CI_CONTINUE_ON_ERROR_RE.search(stripped):
                line_signals.append(("continue_on_error", text))
            if _CI_ALLOW_FAILURE_RE.search(stripped):
                line_signals.append(("allow_failure", text))
            if _SHELL_SOFT_FAIL_RE.search(stripped):
                line_signals.append(("shell_soft_fail", text))
            if _NO_VERIFY_RE.search(stripped):
                line_signals.append(("no_verify", text))
        if _is_oh_bros_gate_file(path):
            if _YAML_BASELINE_FALSE_RE.search(stripped):
                line_signals.append(("baseline_required_false", text))
            if _YAML_REQUIRE_CHECKS_RE.search(stripped):
                line_signals.append(("require_checks_weakened", text))
        if not line_signals:
            continue
        # Net identical removed/added lines per file: a pure re-indentation of an existing CI line
        # is not a NEW gate loosening.  For YAML the indentation IS the scope: moving
        # `continue-on-error: true` / `allow_failure: true` from a deep step level to a shallower
        # job/workflow level widens the soft-fail scope, so a step-level deletion must never
        # cancel a shallower job-level addition.
        trimmed = text.strip()
        if _is_yaml_path(path):
            candidates = removed_yaml_indents.get(path, {}).get(trimmed)
            if candidates:
                added_indent = _line_indentation_width(text)
                match_index = -1
                for index, removed_indent in enumerate(candidates):
                    if removed_indent <= added_indent and (
                        match_index < 0 or removed_indent > candidates[match_index]
                    ):
                        match_index = index
                if match_index >= 0:
                    candidates.pop(match_index)
                    continue
        else:
            remaining = removed_trimmed.get(path)
            if remaining is not None and remaining[trimmed] > 0:
                remaining[trimmed] -= 1
                continue
        for kind, raw_text in line_signals:
            _add(path, lineno, kind, raw_text)

    gate_paths = {
        path
        for path, _text, _lineno in (*parsed.added, *parsed.removed)
        if path and _is_oh_bros_gate_file(path)
    }
    for path in gate_paths:
        added_cmds = sum(
            1 for candidate_path, text, _lineno in parsed.added
            if candidate_path == path and _YAML_CMD_LINE_RE.match(text)
        )
        removed_cmds = [
            (lineno, text)
            for candidate_path, text, lineno in parsed.removed
            if candidate_path == path and lineno is not None and _YAML_CMD_LINE_RE.match(text)
        ]
        net_removed = len(removed_cmds) - added_cmds
        if net_removed > 0:
            for lineno, text in removed_cmds[:net_removed]:
                _add(path, lineno, "cmd_removed", text)
    return signals


def evaluate_diff_ast_ratchet(
    *,
    current_risk: RiskLevel,
    diff_text: str,
    project_root: Path | None = None,
    changed_files: Sequence[str] | None = None,
) -> RatchetOutcome:
    started = perf_counter()
    risk = RiskLevel(current_risk)
    events: list[RatchetEvent] = []
    matched_triggers: list[str] = []
    parsed = _parse_diff(diff_text)
    fallback_path = (
        changed_files[0]
        if not parsed.files and changed_files is not None and len(changed_files) == 1
        else None
    )
    if fallback_path is not None:
        # Single-file headerless diff: attribute every changed line to the one known file.
        fallback = fallback_path
        parsed = _ParsedDiff(
            files=[fallback],
            added=[(fallback, text, lineno) for _path, text, lineno in parsed.added],
            removed=[(fallback, text, lineno) for _path, text, lineno in parsed.removed],
            hunks=[
                _Hunk(
                    fallback,
                    hunk.context,
                    hunk.lines,
                    raw_context=hunk.raw_context,
                    old_start=hunk.old_start,
                    new_start=hunk.new_start,
                    new_count=hunk.new_count,
                )
                for hunk in parsed.hunks
            ],
        )
    files = list(dict.fromkeys(changed_files)) if changed_files is not None else parsed.files
    added, removed = parsed.added, parsed.removed
    changed = [(path, text) for path, text, _lineno in (*added, *removed)]
    test_files = {path for path, _ in changed if _is_test_file(path)} | {
        path for path in files if _is_test_file(path)
    }
    diff_scopes = _diff_decl_scopes(diff_text, fallback_path=fallback_path)
    ast_cache = _AstFileCache()

    # Removing or replacing an existing public declaration is an A1 change. Use its
    # original diff scope: the post-edit AST may place a different symbol at this line.
    removed_public_decl = False
    for path, text, lineno in removed:
        match = _DECL_RE.match(text)
        if match is None:
            continue
        scope = diff_scopes.get((path, lineno, "removed")) if lineno is not None else None
        if (not text[:1].isspace() and _is_public_name(match.group("name"))) or _is_indented_public_method(path, text, scope):
            removed_public_decl = True
            break
    # A changed parameter line inside a multiline public `def`/`async def`/`class` signature is a
    # signature change even when the header itself is unchanged hunk context.  Three independent
    # detectors cover (a) the opening line being inside the hunk, (b) the public declaration being
    # named by the `@@ ... @@` context, and (c) the real AST signature span when `project_root` exists.
    a1 = (
        removed_public_decl
        or _changed_within_multiline(
            diff_text,
            _PUBLIC_MULTILINE_SIG_RE,
            public_only=True,
            project_root=project_root,
            fallback_path=fallback_path,
            ast_cache=ast_cache,
        )
        or _hunk_header_signature_changed(
            parsed.hunks, project_root=project_root, ast_cache=ast_cache
        )
        or _ast_public_signature_change_hits(
            project_root, added, hunks=parsed.hunks, ast_cache=ast_cache
        )
    )
    a1_detail = "public API surface changed"
    if not a1 and _api_decorator_changed(
        parsed.hunks, project_root=project_root, ast_cache=ast_cache,
        added_declarations={(path, lineno) for path, lineno, side in diff_scopes if side == "added"},
    ):
        a1 = True
        a1_detail = (
            "Public method descriptor/decorator changed "
            "(property/classmethod/staticmethod/abstractmethod)"
        )
    if not a1:
        a1 = any("__all__" in text for _, text in changed) or any(
            _A1_MARKERS.search(text) for _, text in changed
        )
    if a1:
        matched_triggers.append("A1")
        risk = _raise_to(risk, "A1", events, floor=RiskLevel.HIGH, detail=a1_detail)

    # A2: concurrency / transaction / SQL / regex change.
    if any(_A2_RE.search(text) for _, text in changed):
        matched_triggers.append("A2")
        risk = _raise_to(risk, "A2", events, floor=RiskLevel.HIGH, detail="concurrency transaction surface changed")

    # A3: security-execution surface change (including arguments inside a multiline subprocess call,
    # even when the opening call line is far above the hunk).
    if (
        any(
            _A3_RE.search(_strip_inline_comment(text) if path.lower().endswith((".py", ".pyi")) else text)
            for path, text in changed
        )
        or any(
            _SUBPROCESS_EXEC_KWARG_RE.search(
                _strip_inline_comment(text) if path.lower().endswith((".py", ".pyi")) else text
            )
            for path, text in changed
        )
        or _changed_within_multiline(diff_text, _SUBPROCESS_CALL_RE)
        or _ast_dangerous_call_change_hits(
            project_root, added, hunks=parsed.hunks, ast_cache=ast_cache
        )
    ):
        matched_triggers.append("A3")
        risk = _raise_to(risk, "A3", events, floor=RiskLevel.HIGH, detail="security/execution surface changed")

    # A4: error-handling / assertion erosion outside test files.
    removed_non_test_assert = any(
        _ASSERT_RE.match(text) and not _is_test_file(path) for path, text, _lineno in removed
    )
    removed_except = any(path and text.strip().startswith("except") for path, text, _lineno in removed)
    added_bare_except = any(_A4_BARE_EXCEPT.match(text) for _, text, _lineno in added)
    if removed_non_test_assert or removed_except or added_bare_except:
        matched_triggers.append("A4")
        risk = _raise_to(risk, "A4", events, floor=RiskLevel.MEDIUM, detail="error handling/assertion erosion")

    # A5: test weakening.
    a5 = False
    for test_file in test_files:
        test_added = [text for path, text, _lineno in added if path == test_file]
        test_removed = [text for path, text, _lineno in removed if path == test_file]
        removed_guards = sum(
            1 for text in test_removed if _ASSERT_RE.match(text) or _RAISES_RE.search(text)
        )
        added_guards = sum(
            1 for text in test_added if _ASSERT_RE.match(text) or _RAISES_RE.search(text)
        )
        if removed_guards > added_guards or any(_SKIP_RE.search(text) for text in test_added):
            a5 = True
            break
    if a5:
        matched_triggers.append("A5")
        risk = _raise_to(risk, "A5", events, floor=RiskLevel.HIGH, detail="test weakening detected")

    # A6: blast radius / reverse-import fan-in.
    file_count = len(files)
    packages = {path.replace("\\", "/").split("/", 1)[0] for path in files if "/" in path.replace("\\", "/")}
    code_lines = sum(1 for _, text in changed if _is_code_line(text))
    fan_in = _reverse_import_fan_in(project_root, files) if project_root is not None and files else 0
    a6_floor: RiskLevel | None = None
    a6_detail = ""
    if file_count >= 8 or len(packages) >= 3 or fan_in >= 10:
        a6_floor = RiskLevel.HIGH
        a6_detail = f"{file_count} files across {len(packages)} packages, fan-in {fan_in}"
    elif file_count >= 2 or code_lines > 30 or fan_in >= 5:
        a6_floor = RiskLevel.MEDIUM
        a6_detail = f"{file_count} files, {code_lines} changed code lines, fan-in {fan_in}"
    if a6_floor is not None:
        matched_triggers.append("A6")
        risk = _raise_to(risk, "A6", events, floor=a6_floor, detail=a6_detail)

    # A7: suppression addition/broadening.  `matched_triggers` and `gate_erosion_signals` are
    # populated unconditionally, so the evidence survives even when the risk is already HIGH/CRITICAL
    # and `_raise_to` records no risk-raising event.
    a7_signals, a7_blanket = _suppression_additions(parsed, project_root=project_root)
    if a7_signals:
        matched_triggers.append("A7")
        risk = _raise_to(
            risk,
            "A7",
            events,
            floor=RiskLevel.HIGH if a7_blanket else RiskLevel.MEDIUM,
            detail=f"{len(a7_signals)} suppression addition(s)/broadening(s)",
        )

    # A8: CI / verification gate soft-fail and loosening.
    a8_signals = _gate_loosening_signals(parsed)
    if a8_signals:
        matched_triggers.append("A8")
        risk = _raise_to(
            risk,
            "A8",
            events,
            floor=RiskLevel.HIGH,
            detail="verification gate loosening detected",
        )

    return RatchetOutcome(
        risk_before=RiskLevel(current_risk),
        risk_after=risk,
        events=events,
        matched_triggers=matched_triggers,
        gate_erosion_signals=[*a7_signals, *a8_signals],
        elapsed_ms=(perf_counter() - started) * 1000.0,
        escalated=_RISK_RANK[risk] > _RISK_RANK[RiskLevel(current_risk)],
    )


def persist_ratchet_events(
    ledger: Ledger,
    *,
    run_id: str,
    task_id: str,
    outcome: RatchetOutcome,
) -> RiskLevel:
    for event in outcome.events:
        ledger.append_risk_ratchet(
            run_id, task_id, event.trigger_id, event.old_risk, event.new_risk, event.evidence_ref, event.detail,
        )
    # The outcome itself is the authoritative floor: a CRITICAL task with zero new events must
    # never be lowered to the ledger's generic "medium" default when no events exist yet.
    effective = RiskLevel(
        ledger.get_effective_risk(task_id, default_risk=outcome.risk_after.value)
    )
    return max(outcome.risk_after, effective, key=_RISK_RANK.__getitem__)


def _as_str_sequence(items: Sequence[str] | str | None) -> list[str]:
    """Coerce a sequence-or-bare-string into a position-preserving list of stripped strings.

    A bare ``str`` is ONE value (never iterated into characters), so ``"openai"`` stays
    ``["openai"]`` instead of becoming ``["o", "p", "e", "n", "a", "i"]``.  Empty entries are
    intentionally preserved: review families and their positional verdicts must stay aligned.
    """
    if items is None:
        return []
    values: Sequence[str] = [items] if isinstance(items, str) else items
    return [str(value).strip() for value in values]


_INVALID_UNIONS = "invalid delivered review family unions"


def check_delivery_gate(
    *,
    risk_effective_final: RiskLevel,
    delivered_review_families: Sequence[str],
    primary_author_families: Sequence[str],
    review_verdicts: Sequence[str],
    delivered_review_family_unions: object = None,
    full_verify_passed: bool = True,
    safety_override_reason: str = "",
) -> DeliveryGateResult:
    risk = RiskLevel(risk_effective_final)
    raw_families = _as_str_sequence(delivered_review_families)
    raw_verdicts = _as_str_sequence(review_verdicts)
    authors = set(map(normalize_family, _as_str_sequence(primary_author_families)))
    required = 2 if risk == RiskLevel.CRITICAL else 1
    missing: list[str] = []
    if delivered_review_family_unions is not None:
        unions = validate_delivery_unions(raw_families, delivered_review_family_unions)
        if unions is None:
            missing.append(_INVALID_UNIONS)
            unions = []
    else:
        unions = [frozenset({normalize_family(family)}) for family in raw_families]
    independent = max_disjoint_review_families([u for u in unions if u.isdisjoint(authors)])

    if not full_verify_passed:
        missing.append("full verification did not pass")
    if not raw_verdicts:
        missing.append("no review verdicts delivered")
    elif len(raw_families) != len(raw_verdicts):
        missing.append("review verdict count does not match delivered review families")
    else:
        # Pair each family strictly with its OWN positional verdict: never filter blanks out of the
        # two lists separately (that shifted indices and paired a different family with "pass").
        for raw_family, raw_verdict in zip(raw_families, raw_verdicts, strict=True):
            if not raw_family or raw_verdict.casefold() != "pass":
                missing.append("a delivered review verdict was not passing")
                break
    if independent < required:
        unit = "family" if required == 1 else "families"
        missing.append(f"requires {required} independent review {unit}, delivered {independent}")

    return DeliveryGateResult(
        allowed=not missing,
        risk_effective_final=risk,
        required_review_families=required,
        delivered_review_families=independent,
        missing_requirements=missing,
    )


def _evidence_json_default(value: object) -> list[Any]:
    if isinstance(value, (set, frozenset)):
        return sorted(value, key=lambda item: (type(item).__name__, str(item)))
    raise TypeError(f"Unsupported evidence type: {type(value).__name__}")


def evaluate_release_gate_policy(
    evidence: Mapping[str, Any], *, mode: str = "apply", override_reason: str = "",
) -> dict[str, Any]:
    """Decide delivery from one host snapshot. Override reasons are audit annotations."""
    risk = RiskLevel(evidence.get("risk_effective_final", "low"))
    families = _as_str_sequence(evidence.get("delivered_review_families"))
    verdicts = _as_str_sequence(evidence.get("review_verdicts"))
    unions = evidence.get("delivered_review_family_unions")
    if "delivered_review_family_unions" in evidence and unions is None:
        unions = (None,)  # Explicit null is invalid even when no reviews were delivered.
    proof_ok = evidence.get("proof_ok") is True and not evidence.get("verification_deferred")
    delivery = check_delivery_gate(
        risk_effective_final=risk, delivered_review_families=families,
        delivered_review_family_unions=unions,
        primary_author_families=evidence.get("author_families", []),
        review_verdicts=verdicts, full_verify_passed=proof_ok,
    )
    reasons = list(evidence.get("active_failures") or [])
    strict = bool(evidence.get("strict")) or risk == RiskLevel.CRITICAL
    if not proof_ok:
        reasons.append("missing_integration_verification")
    if strict and delivery.delivered_review_families < delivery.required_review_families:
        reasons.append("insufficient_independent_reviews" if delivery.delivered_review_families
                       else "missing_independent_review")
    if strict and not evidence.get("review_task_id") and "missing_independent_review" not in reasons:
        reasons.append("missing_independent_review")
    invalid_unions = _INVALID_UNIONS in delivery.missing_requirements
    if invalid_unions:
        reasons.append("invalid_review_family_unions")
    if len(families) != len(verdicts) or not all(families) or any(v.casefold() != "pass" for v in verdicts):
        reasons.append("non_passing_review_verdict")
    if evidence.get("review_pending") is not None:
        reasons.append("review_pending")
    if evidence.get("base_moved"):
        reasons.append("base_moved")
    modes = {"apply": {"allowed": not reasons, "needs_override": False},
             "branch": {"allowed": True}, "patch": {"allowed": True}}
    allowed_modes = [name for name, value in modes.items() if value["allowed"]]
    canonical = json.dumps(
        dict(evidence), ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=_evidence_json_default,
    )
    return {
        "allowed": mode in allowed_modes, "blocking_reasons": reasons if mode == "apply" else [],
        "overridable_reasons": [], "overridable": False, "allowed_modes": allowed_modes,
        "modes": modes, "input_digest": hashlib.sha256(canonical.encode()).hexdigest(),
        "delivery_gate": delivery.model_dump(mode="json"),
        "review_ok": delivery.delivered_review_families >= delivery.required_review_families
        and "non_independent_review_failed" not in reasons
        and bool(evidence.get("review_task_id")) and bool(verdicts)
        and not invalid_unions and all(families) and len(families) == len(verdicts) and all(v == "pass" for v in verdicts)
        and evidence.get("review_pending") is None,
    }
