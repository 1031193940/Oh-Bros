"""Pure write-scope, acceptance evidence and reviewer independence rules."""

from __future__ import annotations

import ast
import hashlib
import json
import fnmatch
import math
import os
import posixpath
import re
from collections import Counter, defaultdict, deque
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from functools import lru_cache
from itertools import product
from typing import Any, NamedTuple

from oh_bros.contracts import (
    AccessMode, CheckKind, CheckMode, FailureKind, ObservedCheckKind, TaskBrief, TaskRole, TaskState,
    VerificationCheckResult,
)

_WHOLE_REPO = ("*", "**", "**/*")
_CASE_INSENSITIVE = os.name == "nt"
_READ_LINE_RANGE_RE = re.compile(r":([1-9][0-9]*(?:-[1-9][0-9]*)?(?:,[1-9][0-9]*(?:-[1-9][0-9]*)?)*)\Z", re.ASCII)


def is_virtual_read_uri(raw: str) -> bool:
    return re.match(r"^[A-Za-z][A-Za-z0-9+.-]+://", raw, re.ASCII) is not None


def is_windows_drive_relative(raw: str) -> bool:
    return re.match(r"^[A-Za-z]:(?![/\\])", raw, re.ASCII) is not None


def strip_read_line_range(raw: str) -> str:
    """Remove one OMP line selector, preserving ambiguous or malformed file names."""
    text = raw.strip()
    if not text or is_virtual_read_uri(text) or is_windows_drive_relative(text):
        return text
    match = _READ_LINE_RANGE_RE.search(text)
    if match is None:
        return text
    base = text[:match.start()]
    trimmed = base.replace("\\", "/")
    while trimmed.startswith("./"):
        trimmed = trimmed[2:]
    if len(trimmed) <= 1 or trimmed.rsplit("/", 1)[-1] in {"", ".", ".."}:
        return text
    for token in match[1].split(","):
        lo, _, hi = token.partition("-")
        # Positive decimal numbers without leading zeros can be compared without an int size limit.
        if hi and (len(lo), lo) > (len(hi), hi):
            return text
    return base


_INTAKE = {"intake", "host_intake", "host", "host_prepare", "host/prepare", "prepare", "mcp_prepare"}
_DELIVERY = {"delivery", "deliver", "host_delivery", "final_delivery", "apply"}
_INTEGRATE = {"integrate", "integration"}
_ORCHESTRATION = _INTAKE | _DELIVERY | _INTEGRATE | {
    "orchestration", "snapshot", "hydrate", "worktree", "check", "checks", "verify", "review", "decide",
}


def _span_category(phase: str) -> str:
    if phase in _ORCHESTRATION:
        return "orchestration"
    if phase in {"queue", "queue_wait"}:
        return "queue_wait"
    if phase in {"agent", "agent_exec"}:
        return "agent_exec"
    if phase in {"tool", "tool_call", "tool_exec"}:
        return "tool"
    if phase in {"agent_wrapup", "agent_model_only", "native_exec"}:
        return "model_wait"
    if phase in {"model_wait", "human_wait"}:
        return phase
    return "unknown"


def compute_critical_path_breakdown(spans: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Attribute a single run's aligned, half-open intervals along its delivery wait chain.

    A parent can be a preceding phase or a containing envelope. A nested tool belongs only
    to its own agent. Coarse agent time and uncovered gaps stay in the unknown bucket.
    """
    categories = ("tool", "human_wait", "queue_wait", "model_wait", "unknown", "orchestration")
    totals = {name: 0.0 for name in categories}
    report: dict[str, Any] = {
        **{f"{name}_s": seconds for name, seconds in totals.items()},
        "wall_clock_s": None, "orchestration_ratio": None, "queue_ratio": None,
        "orchestration_plus_queue_ratio": None, "breakdown_determinable": False,
        "end_to_end_determinable": False, "incomplete_spans": sum(s.get("end_s") is None for s in spans),
    }
    domains = {s.get("clock_domain", "host_mono") for s in spans}
    if len(domains) != 1 or not all(domains):
        return report
    if len({s.get("run_id") for s in spans}) != 1:
        return report

    rows = {s["span_id"]: s for s in spans if s.get("span_id")}
    if len(rows) != len(spans):
        return report
    intervals: dict[str, tuple[float, float]] = {}
    children: dict[str, list[str]] = defaultdict(list)
    for key, row in rows.items():
        if row.get("parent_id"):
            children[row["parent_id"]].append(key)
        if row.get("end_s") is not None:
            start, end = row["start_s"], row["end_s"]
            if not (math.isfinite(start) and math.isfinite(end) and start <= end):
                return report
            intervals[key] = (start, end)
    if not intervals:
        return report

    def latest(keys: Sequence[str]) -> str:
        return max(keys, key=lambda k: (intervals[k][1], k))

    deliveries = [key for key in intervals if rows[key]["phase"] in _DELIVERY and rows[key].get("outcome") == "ok"]
    integrations = [key for key in intervals if rows[key]["phase"] in _INTEGRATE]
    tip = latest(deliveries or integrations or list(intervals))
    path: set[str] = set()
    linked = True
    current = tip
    while current not in path:
        path.add(current)
        row = rows[current]
        waits = row.get("waits_on", row.get("waits_on_json", []))
        if isinstance(waits, str):
            try:
                waits = json.loads(waits)
            except ValueError:
                return report
        if not isinstance(waits, (list, tuple)) or any(not isinstance(k, str) for k in waits):
            return report
        if any(k not in intervals for k in waits):
            linked = False
        predecessors = [k for k in waits if k in intervals]
        if any(intervals[k][1] > intervals[current][1] for k in predecessors):
            linked = False
        parent = row.get("parent_id")
        if parent and parent not in intervals:
            linked = False
        if parent in intervals and intervals[parent][1] <= intervals[current][0]:
            predecessors.append(parent)
        if predecessors:
            current = latest(predecessors)
        elif parent in intervals:
            current = parent
        else:
            break
    else:
        linked = False

    start = min(intervals[k][0] for k in path)
    end = intervals[tip][1]
    events: dict[float, Counter[str]] = defaultdict(Counter)

    def cover(left: float, right: float, category: str) -> None:
        left, right = max(left, start), min(right, end)
        if left < right:
            events[left][category] += 1
            events[right][category] -= 1

    for key in path:
        left, right = intervals[key]
        category = _span_category(rows[key]["phase"])
        if category == "agent_exec":
            category = "unknown"
            for child in children[key]:
                if child not in intervals:
                    continue
                detail = _span_category(rows[child]["phase"])
                a, b = intervals[child]
                if detail in {"tool", "model_wait"} and left <= a < b <= right:
                    cover(a, b, detail)
                    if detail == "tool":
                        category = "model_wait"
        cover(left, right, category)

    active: Counter[str] = Counter()
    previous = start
    mixed_interval = False
    for boundary in sorted({start, end, *events}):
        category = next((name for name in categories if active[name] > 0), "unknown")
        # A measured gap has a known duration. An unsplit agent envelope lacks a breakdown.
        if boundary > previous and category == "unknown" and active["unknown"] > 0:
            mixed_interval = True
        totals[category] += boundary - previous
        active.update(events[boundary])
        previous = boundary
    wall = end - start
    has_intake = any(rows[k]["phase"] in _INTAKE and intervals[k][0] == start for k in path)
    complete = linked and not report["incomplete_spans"]
    end_to_end = bool(complete and has_intake and (deliveries or integrations))
    report.update({f"{name}_s": seconds for name, seconds in totals.items()})
    report.update(wall_clock_s=wall, breakdown_determinable=complete and not mixed_interval,
                  end_to_end_determinable=end_to_end)
    if end_to_end and wall > 0:
        report.update(orchestration_ratio=totals["orchestration"] / wall, queue_ratio=totals["queue_wait"] / wall,
                      orchestration_plus_queue_ratio=(totals["orchestration"] + totals["queue_wait"]) / wall)
    return report


_BUILD_OR_DEPENDENCY_FILENAMES = frozenset(
    {
        "cmakelists.txt",
        "cmakecache.txt",
        "requirements.txt",
        "constraints.txt",
        "pip.conf",
        "pyproject.toml",
        "setup.cfg",
        "makefile",
        "gnumakefile",
        "meson_options.txt",
        "meson.build",
        "meson.options",
        "vcpkg.json",
        "conanfile.txt",
        "go.mod",
        "go.sum",
        "cargo.toml",
        "cargo.lock",
        "package.json",
        "package-lock.json",
        "pnpm-lock.yaml",
        "yarn.lock",
        "pom.xml",
        "build.gradle",
        "build.gradle.kts",
        "settings.gradle",
        "settings.gradle.kts",
    }
)
_BUILD_OR_DEPENDENCY_TXT_RE = re.compile(
    r"^(?:requirements|constraints)[._-].+\.txt$|^.+[._-](?:requirements|constraints)\.txt$|^cmake.*\.txt$"
)


def _normalize_rel(path: Any) -> str:
    text = str(path or "").replace("\\", "/").strip()
    if not text:
        return ""
    had_trailing_slash = text.endswith("/")
    while text.startswith("./"):
        text = text[2:]
    if not text:
        return ""
    if not text.startswith("/"):
        norm = posixpath.normpath(text)
        if norm == ".":
            return ""
        if had_trailing_slash and not norm.endswith("/") and norm != ".." and not norm.startswith("../"):
            return norm + "/"
        return norm
    return text.strip("/")


def _is_build_or_dependency_path(rel: str) -> bool:
    norm = _normalize_rel(rel).lower()
    if not norm:
        return False
    parts = [part for part in norm.split("/") if part]
    if not parts:
        return False
    name = parts[-1]
    if name in _BUILD_OR_DEPENDENCY_FILENAMES:
        return True
    if name.endswith(".txt"):
        if _BUILD_OR_DEPENDENCY_TXT_RE.match(name) is not None:
            return True
        if any(seg in ("requirements", "constraints") for seg in parts[:-1]):
            return True
    return False


def normalize_pattern(pattern: str) -> str:
    p = pattern.strip().replace("\\", "/")
    while p.startswith("./"):
        p = p[2:]
    stripped = p.rstrip("/")
    if p.endswith("/") and _looks_like_file(stripped):
        return stripped + "/"
    return stripped or "*"


def _normalize_path(rel_path: str) -> str:
    p = rel_path.strip().replace("\\", "/")
    while p.startswith("./"):
        p = p[2:]
    return p.rstrip("/")


def _is_glob(p: str) -> bool:
    return any(ch in p for ch in ("*", "?", "["))


def _looks_like_file(concrete: str) -> bool:
    """A final segment with a stem and extension is file-like unless explicitly marked as a directory."""
    last = concrete.rsplit("/", 1)[-1]
    stem, dot, ext = last.rpartition(".")
    return bool(dot and stem and ext)


def _pattern_base(pat: str) -> tuple[str, bool]:
    return pat.rstrip("/"), pat.endswith("/") or not _looks_like_file(pat)


def _fold(s: str) -> str:
    return s.lower() if _CASE_INSENSITIVE else s


def _globstar_variants(pattern: str) -> Iterator[str]:
    """Yield fnmatch spellings lazily so every `**/` may independently match zero levels."""
    parts = pattern.split("**/")
    if len(parts) == 1:
        yield pattern
        return
    for separators in product(("", "**/"), repeat=len(parts) - 1):
        yield parts[0] + "".join(sep + tail for sep, tail in zip(separators, parts[1:]))


def _ancestors(path: str) -> list[str]:
    parts = path.split("/")
    return ["/".join(parts[:i]) for i in range(1, len(parts))]


def path_matches_pattern(rel_path: str, pattern: str) -> bool:
    """Match a repo-relative path. Only directory-capable patterns also authorize descendants."""
    return _matches_normalized(_fold(_normalize_path(rel_path)), _fold(normalize_pattern(pattern)))


def _matches_normalized(path: str, pattern: str) -> bool:
    base, directory = _pattern_base(pattern)
    if base in _WHOLE_REPO:
        return True
    if not path:
        return False
    if not _is_glob(base):
        return path == base or (directory and path.startswith(base + "/"))
    candidates = [path, *_ancestors(path)] if directory else [path]
    if base.count("**/") <= 1:
        return any(
            fnmatch.fnmatchcase(candidate, variant)
            for variant in _globstar_variants(base)
            for candidate in candidates
        )
    # The compact NFA matches all independent zero-directory choices in one pass.
    return any(
        _glob_reaches(tokens, candidate, prefix=False)
        for tokens in _glob_tokens(base)
        for candidate in candidates
    )


def path_matches_any(rel_path: str, patterns: list[str], *, basename_fallback: bool = False) -> bool:
    """Optionally match slash-less entries against the final path component at any depth."""
    basename = _normalize_path(rel_path).rsplit("/", 1)[-1] if basename_fallback else None
    for pattern in patterns:
        if path_matches_pattern(rel_path, pattern):
            return True
        if basename is not None and "/" not in normalize_pattern(pattern):
            if path_matches_pattern(basename, pattern):
                return True
    return False


# ── Prefix-extensibility of fnmatch globs (for zero-false-negative overlap) ─────


def _tokenize(pat: str) -> list[tuple[str, str]]:
    """Tokenize an fnmatch pattern into (`lit`|`any`|`star`|`cls`, payload) tokens."""
    tokens: list[tuple[str, str]] = []
    i, n = 0, len(pat)
    while i < n:
        ch = pat[i]
        if ch == "*":
            if not tokens or tokens[-1][0] != "star":
                tokens.append(("star", ""))
            i += 1
        elif ch == "?":
            tokens.append(("any", ""))
            i += 1
        elif ch == "[":
            j = i + 1
            if j < n and pat[j] == "!":
                j += 1
            if j < n and pat[j] == "]":
                j += 1
            while j < n and pat[j] != "]":
                j += 1
            if j >= n:
                tokens.append(("lit", ch))  # unclosed `[` is a literal (fnmatch semantics)
                i += 1
            else:
                tokens.append(("cls", pat[i : j + 1]))
                i = j + 1
        else:
            tokens.append(("lit", ch))
            i += 1
    return tokens


def _glob_tokens(pattern: str) -> Iterator[list[tuple[str, str]]]:
    """Compile the union of globstar variants without enumerating independent directory choices."""
    parts = pattern.split("**/")
    if len(parts) == 1:
        yield _tokenize(pattern)
        return
    if "[" in pattern and any(kind == "cls" and "**/" in text for kind, text in _tokenize(pattern)):
        # Removing **/ inside a character class can change its syntax. Tokenize each spelling.
        for variant in _globstar_variants(pattern):
            yield _tokenize(variant)
        return

    tokens = _tokenize(parts[0])
    for tail in parts[1:]:
        # Either skip both tokens or enter the ordinary star + slash branch.
        # The skip is available only before the star has consumed anything.
        tokens.extend((("optional", ""), ("star", ""), ("lit", "/")))
        tokens.extend(_tokenize(tail))
    yield tokens


def _epsilon_steps(tokens: list[tuple[str, str]], pos: int) -> Iterator[int]:
    if pos < len(tokens):
        kind = tokens[pos][0]
        if kind in ("star", "optional"):
            yield pos + 1
        if kind == "optional":
            yield pos + 3


def _token_accepts(token: tuple[str, str], ch: str) -> bool:
    kind, payload = token
    if kind in ("any", "star"):
        return True
    if kind == "lit":
        return payload == ch
    if kind == "cls":
        return fnmatch.fnmatchcase(ch, payload)
    return False


@lru_cache(maxsize=512)
def _tokens_intersect(a: tuple[str, str], b: tuple[str, str]) -> bool:
    """Can both consuming transitions accept the same Unicode character?"""
    if "optional" in (a[0], b[0]):
        return False
    if a[0] == "lit":
        return _token_accepts(b, a[1])
    if b[0] == "lit":
        return _token_accepts(a, b[1])
    if "cls" not in (a[0], b[0]):
        return True
    # Class membership can change only at a literal/range endpoint or immediately after it.
    # Probe these boundaries with fnmatch itself, including for negated and empty ranges.
    boundaries = {0}
    for ch in a[1] + b[1]:
        code = ord(ch)
        boundaries.add(code)
        if code < 0x10FFFF:
            boundaries.add(code + 1)
    return any(_token_accepts(a, chr(code)) and _token_accepts(b, chr(code)) for code in boundaries)


def _glob_reaches(tokens: list[tuple[str, str]], text: str, *, prefix: bool) -> bool:
    """Can this NFA accept the text, or an extension of it when checking a directory prefix?"""
    if any(tok[0] == "cls" and not _tokens_intersect(tok, ("any", "")) for tok in tokens):
        return False
    n = len(tokens)

    def closure(states: set[int]) -> set[int]:
        out = set(states)
        stack = list(states)
        while stack:
            s = stack.pop()
            for dest in _epsilon_steps(tokens, s):
                if dest not in out:
                    out.add(dest)
                    stack.append(dest)
        return out

    states = closure({0})
    for ch in text:
        nxt: set[int] = set()
        for s in states:
            if s >= n:
                continue
            tok = tokens[s]
            if tok[0] == "star":
                nxt.add(s)
            elif _token_accepts(tok, ch):
                nxt.add(s + 1)
        states = closure(nxt)
        if not states:
            return False
    # Any surviving state can be completed by some suffix (literals / `?` / non-empty classes).
    return prefix or n in states


def _glob_can_extend(pattern: str, prefix: str) -> bool:
    return any(_glob_reaches(tokens, prefix, prefix=True) for tokens in _glob_tokens(pattern))


def _concrete_vs_glob(concrete: str, glob_pat: str) -> bool:
    base, directory = _pattern_base(concrete)
    if _matches_normalized(base, glob_pat):
        return True
    if not directory:
        return False
    glob_base, _ = _pattern_base(glob_pat)
    return _glob_can_extend(glob_base, base + "/")


def _glob_forms(pat: str) -> Iterator[list[tuple[str, str]]]:
    base, directory = _pattern_base(pat)
    for tokens in _glob_tokens(base):
        yield tokens
        if directory:
            yield tokens + [("lit", "/"), ("star", "")]


def _product_steps(
    left: list[tuple[str, str]], right: list[tuple[str, str]], i: int, j: int
) -> Iterator[tuple[int, int]]:
    a = left[i] if i < len(left) else None
    b = right[j] if j < len(right) else None
    left_star = a is not None and a[0] == "star"
    right_star = b is not None and b[0] == "star"
    # A star can advance without input, or consume a character and stay in place.
    for dest in _epsilon_steps(left, i):
        yield dest, j
    for dest in _epsilon_steps(right, j):
        yield i, dest
    if a is not None and b is not None and _tokens_intersect(a, b):
        yield i if left_star else i + 1, j if right_star else j + 1


def _globs_overlap(a: str, b: str) -> bool:
    # The budget is shared by all spelling pairs. Unresolved intersections retain the lock.
    remaining = 4096
    for left in _glob_forms(a):
        for right in _glob_forms(b):
            seen = {(0, 0)}
            queue = deque(seen)
            while queue:
                if len(seen) > remaining:
                    return True
                i, j = queue.popleft()
                if i == len(left) and j == len(right):
                    return True
                for state in _product_steps(left, right, i, j):
                    if state not in seen:
                        seen.add(state)
                        queue.append(state)
            remaining -= len(seen)
    return False


def patterns_overlap(raw_a: str, raw_b: str) -> bool:
    """Return True if both patterns could authorize a common path or exceed the NFA budget."""
    a, b = _fold(normalize_pattern(raw_a)), _fold(normalize_pattern(raw_b))
    base_a, dir_a = _pattern_base(a)
    base_b, dir_b = _pattern_base(b)
    a_glob, b_glob = _is_glob(base_a), _is_glob(base_b)
    if not a_glob and not b_glob:
        return (
            base_a == base_b
            or (dir_a and base_b.startswith(base_a + "/"))
            or (dir_b and base_a.startswith(base_b + "/"))
        )
    if not a_glob:
        return _concrete_vs_glob(a, b)
    if not b_glob:
        return _concrete_vs_glob(b, a)
    return _globs_overlap(a, b)


def scopes_overlap(scope_a: list[str], scope_b: list[str]) -> list[str]:
    """Return list of overlapping `(pattern_a <-> pattern_b)` descriptions (empty if disjoint)."""
    eff_a = scope_a or ["*"]
    eff_b = scope_b or ["*"]
    hits: list[str] = []
    for pa in eff_a:
        for pb in eff_b:
            if patterns_overlap(pa, pb):
                hits.append(f"{normalize_pattern(pa)} <-> {normalize_pattern(pb)}")
    return hits


_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9:;<=>?]*[ -/]*[@-~]")
_STATIC_COMMANDS = frozenset(
    {
        "ruff", "mypy", "dmypy", "pyright", "basedpyright", "flake8", "pylint", "eslint", "biome",
        "tsc", "golangci-lint", "shellcheck", "hadolint",
    }
)
_BEHAVIORAL_COMMANDS = frozenset(
    {
        "pytest", "unittest", "nose", "tox", "nox", "jest", "vitest", "mocha", "ava", "playwright",
        "cypress", "ctest",
    }
)
_CARGO_STATIC_SUBCOMMANDS = frozenset({"check", "clippy", "fmt"})
_PACKAGE_TEST_COMMANDS = frozenset({"npm", "pnpm", "yarn", "bun"})
_SHELL_WRAPPERS = frozenset(
    {"sh", "bash", "dash", "zsh", "ksh", "cmd", "pwsh", "powershell", "powershell_ise"}
)
_RUNNER_VALUE_OPTIONS = frozenset(
    {"--extra", "--no-extra", "--group", "--no-group", "--only-group", "--with", "--with-editable",
     "--with-requirements", "--python", "--project", "--directory", "--package", "--index", "-p", "--env-file"}
)
_TRIVIAL_HEAD_COMMANDS = frozenset({"true", ":", "echo", "printf", "write-output"})
# Flags that make a test runner show help/version/collection only: zero tests execute, so the exit
# code can never carry behavioral evidence about the candidate.
_ZERO_TEST_FLAGS = frozenset(
    {
        "--help",
        "-h",
        "--version",
        "-V",
        "--collect-only",
        "--co",
        "--no-run",
        "--list-tests",
        "--listTests",
    }
)
# `go test -c` only compiles the test binary and `-list` only enumerates test names: zero tests run.
_GO_ZERO_TEST_FLAGS = frozenset({"-c", "-list", "--list"})
# Only POSITIVE, non-zero counts prove that tests actually executed. `Ran 0 tests`, `0 passed`,
# `collected 0 items` and `test result: ok. 0 passed` are green runs with zero behavioral evidence.
_TEST_COUNT_RE = re.compile(
    r"(?:\b[1-9]\d*\s+passed\b|\b[1-9]\d*\s+failed\b|\bRan\s+[1-9]\d*\s+tests?\b|"
    r"\bTests:\s*[1-9]\d*\b|\btest result:\s*ok\.\s*[1-9]\d*\s+passed\b|"
    r"^\s*---\s+(?:PASS|FAIL):)",
    re.IGNORECASE | re.MULTILINE,
)
# Explicit "nothing ran" summaries. A run reporting one of these (without any positive count) must
# never be read as behavioral evidence, even when its exit code is 0.
_ZERO_TEST_OUTPUT_RE = re.compile(
    r"(?:\bRan\s+0\s+tests?\b|\bno\s+tests?\s+ran\b|\bcollected\s+0\s+items?\b|"
    r"\b0\s+passed\b|\b0\s+tests?\b)",
    re.IGNORECASE,
)
# A `python -c` payload only EXECUTES tests when it actually invokes a runner.  A bare module
# mention (`import pytest`) runs zero tests and must never classify as behavioral.  The AST
# analyzer renders each subprocess/os.system call and matches its argv text against this pattern.
_PYTHON_PAYLOAD_TEST_RUNNER_RE = re.compile(
    r"\b(?:pytest|py\.test|unittest|nosetests?|tox|nox|jest|vitest|mocha|ava|ctest)\b"
    r"|\b(?:npm|pnpm|yarn|bun|cargo|go|dotnet|mvn|gradle)\b[^\n]*\btest\b",
    re.IGNORECASE,
)


def resolve_check_mode(check_id: str, explicit_mode: CheckMode | None) -> CheckMode:
    """Resolve effective check evaluation mode (explicit mode always wins over prefix)."""
    if explicit_mode is not None:
        return explicit_mode
    return "must_pass" if check_id.startswith("spec") else "no_regression"


def _strip_ansi(text: str) -> str:
    return _ANSI_ESCAPE_RE.sub("", text or "")


def _command_basename(command: str) -> str:
    name = command.strip().strip('"').strip("'").replace("\\", "/").rsplit("/", 1)[-1].lower()
    for suffix in (".exe", ".cmd", ".bat", ".ps1"):
        if name.endswith(suffix):
            return name[: -len(suffix)]
    return name


def _is_python_command(name: str) -> bool:
    return name == "py" or re.fullmatch(r"python(?:\d+(?:\.\d+)*)?", name) is not None


def _tokenize_command_spans(cmd: str) -> list[tuple[str, int, int]]:
    """Tokenize a shell command quote-aware, returning `(token, start, end)` for each token."""
    spans: list[tuple[str, int, int]] = []
    buffer: list[str] = []
    start = -1
    quote: str | None = None
    index = 0
    length = len(cmd)
    while index < length:
        char = cmd[index]
        if quote is not None:
            if char == quote:
                quote = None
                index += 1
                continue
            # Inside double quotes ONLY a `\"` escape is honoured. Consuming arbitrary backslashes
            # would mangle Windows paths (`"C:\Program Files\Python\python.exe"`), which then lose
            # their interpreter/static-tool basename and dodge vacuous/static classification.
            if quote == '"' and char == "\\" and index + 1 < length and cmd[index + 1] == '"':
                buffer.append('"')
                index += 2
                continue
            buffer.append(char)
            index += 1
            continue
        if char in "'\"":
            if start < 0:
                start = index
            quote = char
            index += 1
            continue
        if char.isspace():
            if start >= 0:
                spans.append(("".join(buffer), start, index))
                buffer = []
                start = -1
            index += 1
            continue
        if start < 0:
            start = index
        buffer.append(char)
        index += 1
    if start >= 0:
        spans.append(("".join(buffer), start, length))
    return spans


def _top_level_segments(cmd: str) -> list[tuple[str, str]]:
    """Split `cmd` on unquoted `;`, `|`, `|&`, `||`, `&&`, standalone `&` and newlines.

    Shell redirections are NOT separators: the `&` in `2>&1`, `0<&3`, `&>file` is part of an
    operator, not a background separator, so it never produces a standalone `&` segment.  Bash's
    two-character stderr+stdout pipe `|&` stays ONE operator (never a `|` plus a stray `&`).

    Unquoted `(...)` and `{ ... }` grouping is tracked so separators INSIDE a grouped block do not
    shatter the outer segment before `_strip_outer_grouping` can unwrap it: `pytest || { :; }` is
    two segments (`pytest` and `{ :; }`), never three.
    """
    segments: list[tuple[str, str]] = []
    separator = ""
    buffer: list[str] = []
    quote: str | None = None
    paren_depth = 0
    brace_depth = 0
    index = 0
    length = len(cmd)
    while index < length:
        char = cmd[index]
        if quote is not None:
            buffer.append(char)
            if char == quote:
                quote = None
            elif char == "\\" and quote == '"' and index + 1 < length:
                buffer.append(cmd[index + 1])
                index += 2
                continue
            index += 1
            continue
        if char in "'\"":
            quote = char
            buffer.append(char)
            index += 1
            continue
        if char == "(":
            paren_depth += 1
            buffer.append(char)
            index += 1
            continue
        if char == ")":
            paren_depth = max(0, paren_depth - 1)
            buffer.append(char)
            index += 1
            continue
        if char == "{":
            brace_depth += 1
            buffer.append(char)
            index += 1
            continue
        if char == "}":
            brace_depth = max(0, brace_depth - 1)
            buffer.append(char)
            index += 1
            continue
        if paren_depth or brace_depth:
            # A separator inside `(...)` / `{ ... }` belongs to the grouped payload.
            buffer.append(char)
            index += 1
            continue
        if cmd.startswith("|&", index):
            segments.append((separator, "".join(buffer)))
            separator = "|&"
            buffer = []
            index += 2
            continue
        if cmd.startswith("||", index) or cmd.startswith("&&", index):
            segments.append((separator, "".join(buffer)))
            separator = cmd[index : index + 2]
            buffer = []
            index += 2
            continue
        if char == "&":
            previous = cmd[index - 1] if index > 0 else ""
            following = cmd[index + 1] if index + 1 < length else ""
            if previous in "<>" or following == ">":
                buffer.append(char)  # `>&`, `<&` / `&>` redirection operators
                index += 1
                continue
            segments.append((separator, "".join(buffer)))
            separator = "&"
            buffer = []
            index += 1
            continue
        if char in ";|\n":
            segments.append((separator, "".join(buffer)))
            separator = char
            buffer = []
            index += 1
            continue
        buffer.append(char)
        index += 1
    segments.append((separator, "".join(buffer)))
    return segments


def _tokens_without_comment(segment: str) -> list[str]:
    tokens = [token for token, _start, _end in _tokenize_command_spans(segment)]
    for index, token in enumerate(tokens):
        if token.startswith("#"):
            return tokens[:index]
    return tokens


def _has_exit_masking(cmd: str) -> bool:
    """True when a top-level `||` / `;` / newline / pipe / `|&` / `&` fallback swallows the exit code.

    The following segment is inspected AFTER shell-wrapper / runner unwrapping, so
    `pytest || sh -c "true"`, `pytest || python -c "pass"`, `pytest ; echo pass`,
    `pytest\\ntrue`, `pytest | echo 1 passed`, `pytest |& true`, `pytest & exit 0` and
    `pytest & echo ok` are all masked.  A trivial no-op on the LEFT of a `||`
    (`echo "1 passed" || pytest tests/`, `true || pytest`) short-circuits the right-hand
    command, which therefore never executes: that is exit masking too.
    """
    segments = _top_level_segments(cmd)
    for index, (separator, segment) in enumerate(segments):
        if separator not in ("||", ";", "\n", "|", "|&", "&"):
            continue
        if _is_trivial_noop_segment(segment):
            return True
        # `pytest tests/ &` backgrounds the real check: the shell reports success immediately.
        if separator == "&" and not segment.strip():
            return True
        if separator == "||" and index > 0 and _is_trivial_noop_segment(segments[index - 1][1]):
            return True
    return False


def _strip_outer_quotes(text: str) -> str:
    if len(text) >= 2 and text[0] == text[-1] and text[0] in "'\"":
        return text[1:-1]
    return text


def _unwrap_shell_command(cmd: str) -> str | None:
    """Return the payload of a `sh -c` / `bash -c` / `cmd /c` / `pwsh -c` wrapper, if any."""
    spans = _tokenize_command_spans(cmd)
    if not spans or _command_basename(spans[0][0]) not in _SHELL_WRAPPERS:
        return None
    for token, _start, end in spans[1:]:
        if token.lower() in {"-c", "/c", "-command", "-lc"}:
            remainder = cmd[end:].strip()
            return _strip_outer_quotes(remainder) if remainder else None
    return None


def _unwrap_shell_chain(cmd: str) -> str:
    text = cmd.strip()
    for _ in range(4):
        inner = _unwrap_shell_command(text)
        if inner is None or not inner.strip() or inner.strip() == text:
            break
        text = inner.strip()
    return text


def _is_trivial_exit_call(call: ast.Call) -> bool:
    if call.keywords or len(call.args) > 1:
        return False
    if not call.args:
        return True
    argument = call.args[0]
    return isinstance(argument, ast.Constant) and (argument.value is None or argument.value == 0)


def _is_trivial_python_payload(payload: str) -> bool:
    """True when a `python -c` payload can only yield a no-op exit status.

    Import-only payloads (`python -c "import pytest"`) execute ZERO tests, so they are vacuous
    evidence even though they mention a test runner.  The AST body may contain only imports,
    `pass`, bare constants, `print(...)` and `exit(0)`/`quit(0)`/`sys.exit(0)`; assertions, raises,
    control flow, assignments and every other call make the payload non-trivial (fail closed).
    """
    text = payload.strip()
    if not text:
        return True
    try:
        tree = ast.parse(text, mode="exec")
    except (SyntaxError, ValueError):
        return re.fullmatch(r"(?:pass|exit\s*\(\s*0?\s*\)|print\s*\(.*\))", text, re.DOTALL) is not None
    for statement in tree.body:
        if isinstance(statement, (ast.Pass, ast.Import, ast.ImportFrom)):
            continue
        if not isinstance(statement, ast.Expr):
            return False
        value = statement.value
        if isinstance(value, ast.Constant):
            continue
        if not isinstance(value, ast.Call):
            return False
        func = value.func
        if isinstance(func, ast.Name):
            name = func.id
        elif isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name):
            name = f"{func.value.id}.{func.attr}"
        else:
            return False
        if name == "print":
            continue
        if name in {"exit", "quit", "sys.exit"}:
            if not _is_trivial_exit_call(value):
                return False
            continue
        return False
    return True


def _is_trivial_noop_tokens(tokens: list[str]) -> bool:
    if not tokens:
        return False
    head = _command_basename(tokens[0])
    arguments = tokens[1:]
    if head in {"true", ":"}:
        return True
    if head == "exit":
        return not arguments or arguments == ["0"]
    if head in _TRIVIAL_HEAD_COMMANDS:
        return True
    if _is_python_command(head) and "-c" in arguments:
        index = arguments.index("-c")
        return index + 1 < len(arguments) and _is_trivial_python_payload(arguments[index + 1])
    return False


def _is_trivial_noop(segment: str) -> bool:
    return _is_trivial_noop_tokens(_tokens_without_comment(segment))


def _is_zero_test_invocation(tokens: list[str]) -> bool:
    """True when these effective tokens invoke a test runner with help/version/list/dry-run flags.

    Such an invocation exits 0 without ever executing a test, so it is vacuous evidence no matter
    how the excerpt looks (`pytest --collect-only`, `python -m unittest --help`,
    `cargo test --no-run`, `go test -c`).
    """
    if not tokens:
        return False
    head = _command_basename(tokens[0])
    rest = tokens[1:]
    if head == "cargo":
        return "test" in rest and any(token in _ZERO_TEST_FLAGS for token in rest)
    if head == "go":
        # `go help test` prints the help text and `go test -h` / `go test --help` print usage:
        # none of them compiles or runs a test, so they are vacuous, NEVER behavioral.
        if rest[:1] == ["help"] and "test" in rest:
            return True
        return "test" in rest and any(
            token in _GO_ZERO_TEST_FLAGS
            or token in _ZERO_TEST_FLAGS
            or token.startswith("-list=")
            for token in rest
        )
    if head in _PACKAGE_TEST_COMMANDS:
        return "test" in rest and any(token in _ZERO_TEST_FLAGS for token in rest)
    if head in {"dotnet", "mvn", "gradle", "gradlew"}:
        return "test" in rest and any(token in _ZERO_TEST_FLAGS for token in rest)
    if head in _BEHAVIORAL_COMMANDS:
        return any(token in _ZERO_TEST_FLAGS for token in rest)
    return False


def _strip_outer_grouping(segment: str) -> str:
    """Strip matching outer `(...)` / `{ ...; }` wrappers from one command segment.

    Shell grouping does not change the exit status its payload produces, so `(true)`, `(exit 0)`
    and `{ :; }` must be recognised exactly like their bare forms.
    """
    text = segment.strip()
    for _ in range(4):
        if len(text) >= 2 and text[0] == "(" and text[-1] == ")":
            depth = 0
            balanced = False
            for index, char in enumerate(text):
                if char == "(":
                    depth += 1
                elif char == ")":
                    depth -= 1
                    if depth == 0:
                        balanced = index == len(text) - 1
                        break
                    if depth < 0:
                        break
            if balanced:
                text = text[1:-1].strip()
                continue
        if len(text) >= 2 and text[0] == "{" and text[-1] == "}":
            inner = text[1:-1].strip()
            if inner.endswith(";"):
                inner = inner[:-1].strip()
            text = inner
            continue
        break
    return text


def _is_trivial_noop_segment(segment: str) -> bool:
    """True when one top-level segment can only yield a masked/no-op exit status.

    Unwraps shell wrappers and package/interpreter runners (`sh -c "true"`, `uv run python -c "pass"`)
    and strips matching outer `(...)` / `{ ...; }` grouping (`pytest || (true)`) so a fallback can
    never launder a failing check through indirection.
    """
    text = segment.strip()
    if not text:
        return False
    grouped = _strip_outer_grouping(text)
    if grouped != text:
        inner_segments = [part.strip() for _separator, part in _top_level_segments(grouped)]
        inner_segments = [part for part in inner_segments if part]
        if not inner_segments:
            return False
        if len(inner_segments) > 1:
            return _is_vacuous_command(grouped, depth=1)
        text = inner_segments[0]
    if _is_trivial_noop(text):
        return True
    # A `python -c` payload that runs tests but throws away their exit status always exits 0,
    # so it is a no-op fallback exactly like `true` (e.g. `pytest || python -c "...main([])"`).
    if _segment_discards_runner_exit(text):
        return True
    tokens = _effective_command_tokens(text)
    return _is_trivial_noop_tokens(tokens) or _is_zero_test_invocation(tokens)


def _is_vacuous_command(cmd: str, *, depth: int = 0) -> bool:
    text = _strip_ansi(cmd).strip()
    if not text:
        return False
    if _has_exit_masking(text):
        return True
    # Split BEFORE unwrapping a shell wrapper: `sh -c "pytest tests/" || sh -c "true"` must be split
    # on the unquoted `||`. Unwrapping the raw text first would swallow the `||` payload and corrupt
    # the inner quotes, hiding the vacuous fallback.
    segments = [segment.strip() for _separator, segment in _top_level_segments(text)]
    segments = [segment for segment in segments if segment]
    # Exit-masking runners (`pytest.main()` discarded, `unittest.main(exit=False)`, unchecked
    # `subprocess.run(...)`) always exit 0, even after a failing run: reject them BEFORE any
    # excerpt test-count evidence is consulted.
    if any(_segment_discards_runner_exit(segment) for segment in segments):
        return True
    if segments and all(_is_trivial_noop_segment(segment) for segment in segments):
        return True
    # A shell wrapper can hide a fully masked/vacuous inner command anywhere in a chain, e.g.
    # `echo ok && sh -c "pytest tests/ || true"`.  Every segment is unwrapped, not just a
    # single-command string; recursion is bounded by the depth guard.
    if depth < 4:
        for segment in segments:
            unwrapped = _unwrap_shell_command(segment)
            if unwrapped is None:
                continue
            inner = unwrapped.strip()
            if inner and inner != segment and _is_vacuous_command(inner, depth=depth + 1):
                return True
    if len(segments) != 1:
        # A real command chained behind a no-op (`echo ok | pytest`) is not itself a no-op.
        return False
    segment = segments[0]
    # A trivial payload hidden behind package/interpreter runners (`uv run python -c "pass"`).
    tokens = _effective_command_tokens(segment)
    return _is_trivial_noop_tokens(tokens) or _is_zero_test_invocation(tokens)


def _skip_runner_options(tokens: list[str]) -> list[str]:
    index = 0
    while index < len(tokens) and tokens[index].startswith("-"):
        option = tokens[index]
        index += 1
        if option in _RUNNER_VALUE_OPTIONS and index < len(tokens):
            index += 1
    return tokens[index:]


def _python_module_tokens(tokens: list[str]) -> list[str] | None:
    """Find a Python -m invocation without consuming a script's own arguments."""
    index = 1
    while index < len(tokens):
        flag = tokens[index]
        if not flag.startswith("-") or flag in ("-", "--") or flag.startswith("-c"):
            break
        if flag == "-m":
            return tokens[index + 1:]
        if flag.startswith("-m"):
            return [flag[2:], *tokens[index + 1:]]
        index += 2 if flag in ("-W", "-X", "--check-hash-based-pycs") else 1
    return None


def _effective_command_tokens(cmd: str) -> list[str]:
    """Command tokens after stripping shell wrappers and package/interpreter runners."""
    text = _unwrap_shell_chain(_strip_ansi(cmd))
    tokens = [token for token, _start, _end in _tokenize_command_spans(text)]
    for _ in range(8):
        while tokens and re.match(r"^[A-Za-z_][A-Za-z0-9_]*=", tokens[0]):
            tokens = tokens[1:]
        if not tokens:
            break
        head = _command_basename(tokens[0])
        if head == "env":
            tokens = tokens[1:]
            continue
        if head in {"uv", "poetry", "pipenv"} and len(tokens) > 1 and tokens[1] == "run":
            tokens = _skip_runner_options(tokens[2:])
            continue
        if head in {"npx", "pnpx", "bunx"}:
            tokens = _skip_runner_options(tokens[1:])
            continue
        if head in {"pnpm", "yarn", "npm"} and len(tokens) > 2 and tokens[1] == "exec":
            tokens = _skip_runner_options(tokens[2:])
            continue
        if _is_python_command(head):
            module = _python_module_tokens(tokens)
            if module is not None:
                tokens = module
                continue
        break
    return tokens


def _command_is_static(tokens: list[str]) -> bool:
    if not tokens:
        return False
    head = _command_basename(tokens[0])
    rest = [token.lower() for token in tokens[1:]]
    if head in _STATIC_COMMANDS:
        return True
    if head == "black":
        return "--check" in rest
    if head == "isort":
        return "--check" in rest or "--check-only" in rest
    if head == "prettier":
        return "--check" in rest
    if head == "cargo":
        return bool(rest) and rest[0] in _CARGO_STATIC_SUBCOMMANDS
    return head == "go" and bool(rest) and rest[0] == "vet"


def _python_dash_c_payload(tokens: list[str]) -> str:
    """Return the `<payload>` of a `python -c <payload>` invocation (empty when absent)."""
    if not tokens or not _is_python_command(_command_basename(tokens[0])):
        return ""
    for index, token in enumerate(tokens[1:], start=1):
        if token == "-c" and index + 1 < len(tokens):
            return tokens[index + 1]
    return ""


def _dotted_name(node: ast.expr) -> str:
    """Return the dotted name of a `Name`/`Attribute` chain (empty for any other expression)."""
    parts: list[str] = []
    current: ast.expr = node
    while isinstance(current, ast.Attribute):
        parts.append(current.attr)
        current = current.value
    if isinstance(current, ast.Name):
        parts.append(current.id)
        return ".".join(reversed(parts))
    return ""


def _is_falsy_constant(node: ast.expr) -> bool:
    """True for `False`, `0`, `None`, `''` and any other literal with a falsy value."""
    return isinstance(node, ast.Constant) and not node.value


def _has_truthy_check(call: ast.Call) -> bool:
    """True only for a literal truthy `check=` keyword (`subprocess.run(..., check=True)`)."""
    return any(
        keyword.arg == "check" and isinstance(keyword.value, ast.Constant) and bool(keyword.value.value)
        for keyword in call.keywords
    )


def _call_names_test_runner(call: ast.Call) -> bool:
    """True when a subprocess/os.system call's rendered argv text names a test runner."""
    return _PYTHON_PAYLOAD_TEST_RUNNER_RE.search(ast.unparse(call)) is not None


def _runner_call_kind(call: ast.Call) -> str | None:
    """Classify one AST call as a runner invocation that does or does not carry exit status.

    `pytest.main(...)` returns its status and `unittest.main(exit=<falsy>)` returns instead of
    exiting, so both DISCARD the outcome unless it is propagated explicitly.  `unittest.main()`
    (default) and `check_call` / `check_output` raise on failure, as does `subprocess.run(check=True)`.
    """
    name = _dotted_name(call.func)
    if name == "pytest.main":
        return "pytest_main"
    if name == "unittest.main":
        falsy_exit = any(
            keyword.arg == "exit" and _is_falsy_constant(keyword.value) for keyword in call.keywords
        )
        return "unittest_main_no_exit" if falsy_exit else "unittest_main"
    if name == "subprocess.run":
        return "subprocess_checked" if _has_truthy_check(call) else "subprocess_run"
    if name in {"subprocess.check_call", "subprocess.check_output"}:
        return "subprocess_checked"
    if name in {"subprocess.call", "subprocess.Popen", "os.system", "os.popen"}:
        return "subprocess_status"
    return None


def _assigned_status_names(tree: ast.Module, call: ast.Call) -> set[str]:
    """Names bound to the runner call's return value (`rc = pytest.main(...)`)."""
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            if any(inner is call for inner in ast.walk(node.value)):
                names.update(target.id for target in node.targets if isinstance(target, ast.Name))
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            if isinstance(node.target, ast.Name) and any(inner is call for inner in ast.walk(node.value)):
                names.add(node.target.id)
    return names


def _expression_mentions(node: ast.expr, call: ast.Call, names: set[str]) -> bool:
    """True when `node` contains the runner call itself or a variable bound to its result."""
    return any(
        inner is call or (isinstance(inner, ast.Name) and inner.id in names) for inner in ast.walk(node)
    )


def _statements_exit_nonzero(statements: Sequence[ast.stmt]) -> bool:
    """True when a branch raises or calls an exit helper (making a failed status observable)."""
    return any(
        isinstance(inner, ast.Raise)
        or (
            isinstance(inner, ast.Call)
            and _dotted_name(inner.func) in {"sys.exit", "exit", "quit"}
        )
        for statement in statements
        for inner in ast.walk(statement)
    )


def _status_is_propagated(tree: ast.Module, call: ast.Call) -> bool:
    """True when a runner result is passed to an exit, raised, asserted or checked in a failing branch."""
    names = _assigned_status_names(tree, call)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            if _dotted_name(node.func) in {"sys.exit", "exit", "quit"} and any(
                _expression_mentions(argument, call, names) for argument in node.args
            ):
                return True
        elif isinstance(node, ast.Raise):
            exception = node.exc
            if (
                isinstance(exception, ast.Call)
                and _dotted_name(exception.func).rsplit(".", 1)[-1] == "SystemExit"
                and any(_expression_mentions(argument, call, names) for argument in exception.args)
            ):
                return True
        elif isinstance(node, ast.Assert):
            if _expression_mentions(node.test, call, names):
                return True
        elif isinstance(node, ast.If):
            if _expression_mentions(node.test, call, names) and (
                _statements_exit_nonzero(node.body) or _statements_exit_nonzero(node.orelse)
            ):
                return True
    return False


@dataclass(frozen=True)
class _PythonPayloadAnalysis:
    """AST verdict for one `python -c` payload."""

    invokes_runner: bool
    discards_exit: bool


def _analyze_python_payload(payload: str) -> _PythonPayloadAnalysis:
    """Inspect a `python -c` payload with a real AST (never raw regex over source text).

    String literals that merely spell `pytest.main()` / `subprocess.run(...)` are data, not calls,
    so they can never be upgraded to behavioral evidence.
    """
    text = payload.strip()
    if not text:
        return _PythonPayloadAnalysis(invokes_runner=False, discards_exit=False)
    try:
        tree = ast.parse(text, mode="exec")
    except (SyntaxError, ValueError):
        return _PythonPayloadAnalysis(invokes_runner=False, discards_exit=False)
    invokes_runner = False
    discards_exit = False
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        kind = _runner_call_kind(node)
        if kind is None:
            continue
        if kind.startswith("subprocess_") and not _call_names_test_runner(node):
            continue
        invokes_runner = True
        if kind in {"unittest_main", "subprocess_checked"}:
            continue
        if not _status_is_propagated(tree, node):
            discards_exit = True
    return _PythonPayloadAnalysis(invokes_runner=invokes_runner, discards_exit=discards_exit)


def _python_payload_discards_runner_exit(payload: str) -> bool:
    """True when a `python -c` payload executes tests but throws away their exit status.

    Such a command exits 0 even when the tests fail, so it is exit-masking evidence: it must be
    classified vacuous BEFORE any captured test-count excerpt can be trusted.
    """
    analysis = _analyze_python_payload(payload)
    return analysis.invokes_runner and analysis.discards_exit


def _segment_discards_runner_exit(segment: str) -> bool:
    """True when one command segment is a `python -c` invocation that discards a runner's status."""
    tokens = _effective_command_tokens(segment)
    return _python_payload_discards_runner_exit(_python_dash_c_payload(tokens))


def _embedded_test_runner(cmd: str, tokens: list[str]) -> bool:
    if _is_zero_test_invocation(tokens):
        # Help/version/collect-only/list invocations execute ZERO tests: they are vacuous
        # evidence and must never be upgraded to behavioral (`go help test`, `go test -h`).
        return False
    head = _command_basename(tokens[0]) if tokens else ""
    rest = [token.lower() for token in tokens[1:]]
    if head in _BEHAVIORAL_COMMANDS:
        return True
    if head in {"cargo", "go", "dotnet", "mvn", "gradle", "gradlew"}:
        return "test" in rest
    if head in _PACKAGE_TEST_COMMANDS:
        return "test" in rest
    if _is_python_command(head) and "-c" in rest:
        # Only an AST-proven runner invocation whose exit status is actually propagated counts.
        # A bare `import pytest` (or a string literal mentioning one) executes zero tests.
        analysis = _analyze_python_payload(_python_dash_c_payload(tokens))
        return analysis.invokes_runner and not analysis.discards_exit
    return False


def _excerpt_shows_test_execution(excerpt: str) -> bool:
    return _TEST_COUNT_RE.search(_strip_ansi(excerpt)) is not None


def _excerpt_is_zero_test_only(excerpt: str) -> bool:
    """True for an explicit zero-test run summary that has no positive test count.

    `Ran 0 tests`, `no tests ran`, `collected 0 items`, `0 passed` and `test result: ok. 0 passed`
    prove that NO test ran; such an excerpt is vacuous evidence even on exit code 0.  An excerpt
    that also reports a positive count (`1 passed; 0 failed`) is not zero-test-only.
    """
    text = _strip_ansi(excerpt or "")
    return _ZERO_TEST_OUTPUT_RE.search(text) is not None and _TEST_COUNT_RE.search(text) is None


def classify_check_kind(
    cmd: str, *, explicit_kind: CheckKind | None = None, excerpt: str = ""
) -> ObservedCheckKind:
    """Classify an acceptance check as behavioral, static, vacuous or unclassified.

    Step 1 is deliberately absolute: a vacuous no-op command (or an exit-masking suffix such as
    `pytest || true`) ALWAYS wins, even when an explicit `kind` says behavioral/static, because its
    exit code cannot carry evidence about the candidate. Zero-test invocations (`pytest --help`,
    `--collect-only`, `--version`, `cargo test --no-run`, ...) are vacuous for the same reason, as is
    an excerpt that reports zero executed tests (`Ran 0 tests`, `0 passed`, `collected 0 items`).
    """
    command = cmd or ""
    if _is_vacuous_command(command):
        return "vacuous"
    if _excerpt_is_zero_test_only(excerpt):
        return "vacuous"
    if explicit_kind in ("behavioral", "static"):
        return explicit_kind
    tokens = _effective_command_tokens(command)
    if _command_is_static(tokens):
        return "static"
    if _embedded_test_runner(command, tokens) or _excerpt_shows_test_execution(excerpt):
        return "behavioral"
    return "unclassified"


def _check_field(check: VerificationCheckResult | Mapping[str, Any], key: str) -> Any:
    if isinstance(check, Mapping):
        return check.get(key)
    return getattr(check, key, None)


def evaluate_refactor_behavioral_pin(
    checks: Sequence[VerificationCheckResult | Mapping[str, Any]],
    *,
    a5_triggered: bool = False,
    explicit_kinds: Mapping[str, CheckKind | None] | None = None,
) -> tuple[bool, str]:
    """C9: a refactor needs at least one GREEN behavioral (test-executing) check.

    A5 (test weakening / assertion removal) can never be compensated by any other green check.
    `explicit_kinds` lets callers supply the brief's declared `AcceptanceCriterion.kind` by check id
    for observations whose stored `kind` is empty/unclassified; the vacuous-first classifier still
    cannot be talked into accepting a no-op or exit-masked command. Defaults to `None` so existing
    two-argument callers keep working unchanged.
    """
    if a5_triggered:
        return False, "refactor_test_weakening_a5"
    declared = explicit_kinds or {}
    for check in checks:
        passed = _check_field(check, "passed")
        exit_code = _check_field(check, "exit_code")
        if passed is not True or not isinstance(exit_code, int) or isinstance(exit_code, bool) or exit_code != 0:
            continue
        cmd_text = str(_check_field(check, "cmd") or "")
        # Vacuous-first invariant: a stored/declared "behavioral" kind can never rescue a no-op,
        # zero-test (`pytest --help`) or exit-masked (`pytest || true`) command.
        if _is_vacuous_command(cmd_text):
            continue
        stored_kind = _check_field(check, "kind")
        excerpt = str(_check_field(check, "excerpt") or "")
        if stored_kind == "behavioral":
            # `_execute_check` classified this against the FULL stdout; the excerpt is only its
            # 300-char tail, so a trailing zero-test summary (Rust `Doc-tests`) must never
            # downgrade an already verified behavioral run.
            effective_kind: ObservedCheckKind = classify_check_kind(cmd_text, explicit_kind="behavioral")
        elif stored_kind == "static":
            effective_kind = classify_check_kind(cmd_text, explicit_kind="static")
        elif stored_kind == "vacuous":
            effective_kind = "vacuous"
        else:
            # Legacy/missing stored kind: the truncated excerpt is the only evidence available, so
            # a green zero-test run (`Ran 0 tests`, `0 passed`) stays vacuous.
            if _excerpt_is_zero_test_only(excerpt):
                continue
            effective_kind = classify_check_kind(
                cmd_text,
                explicit_kind=declared.get(str(_check_field(check, "id") or "")),
                excerpt=excerpt,
            )
        if effective_kind == "behavioral":
            return True, ""
    return False, "refactor_missing_behavioral_pin"

def dep_is_write(dep: Mapping[str, Any]) -> bool | None:
    """Recover an ancestor's access mode from its projection or persisted brief."""
    access: Any = str(dep.get("access") or "").strip().lower()
    if access not in (AccessMode.WRITE, AccessMode.READ_ONLY):
        try:
            raw = dep.get("brief_json")
            brief = json.loads(raw) if isinstance(raw, (str, bytes, bytearray)) else None
        except (TypeError, ValueError, RecursionError):
            return None
        access = brief.get("access") if isinstance(brief, dict) else None
    if access in (AccessMode.WRITE, AccessMode.READ_ONLY):
        return access == AccessMode.WRITE
    return None


def parse_task_dependency_ids(
    task: Mapping[str, Any], *, allow_legacy_accepted_projection: bool = False,
) -> tuple[list[str] | None, str | None]:
    if (allow_legacy_accepted_projection and "depends_on_json" not in task
            and task.get("state") == TaskState.ACCEPTED):
        return [], None
    raw = task.get("depends_on_json")
    try:
        ids = json.loads(raw) if isinstance(raw, (str, bytes, bytearray)) else None
    except (ValueError, RecursionError):
        ids = None
    if not isinstance(ids, list) or not all(isinstance(dep, str) for dep in ids):
        return None, "<corrupt_depends_on>"
    return ids, None


def unmet_transitive_dependencies(
    tasks_by_id: Mapping[str, Mapping[str, Any]], task_id: str, *,
    allow_legacy_accepted_projection: bool = False, run_id: str | None = None,
) -> list[str]:
    """Inspect one snapshot, independent of the candidate's own dispatch state.

    Keep the ledger's existing ID and corruption diagnostics. Exit markers
    distinguish a back edge from a shared ancestor without Python recursion.
    """
    if task_id not in tasks_by_id:
        return [f"<missing_task:{task_id}>"]
    if run_id is None:
        run_id = tasks_by_id[task_id].get("run_id")
    unmet: dict[str, None] = {}
    visiting: set[str] = set()
    visited: set[str] = set()
    pending = [(task_id, False)]
    while pending:
        current, leaving = pending.pop()
        if leaving:
            visiting.remove(current)
            visited.add(current)
            continue
        if current in visited:
            continue
        if current in visiting:
            unmet[f"<cycle:{current}>"] = None
            continue
        row = tasks_by_id.get(current)
        if row is None:
            unmet[current] = None
            continue
        if run_id is not None and row.get("run_id") != run_id:
            unmet[f"<cross_run:{current}>"] = None
            continue
        parents, error = parse_task_dependency_ids(row, allow_legacy_accepted_projection=allow_legacy_accepted_projection)
        if parents is None:
            return [error or "<corrupt_depends_on>"]
        if current != task_id:
            write = dep_is_write(row)
            if write is None:
                unmet[f"<unknown_access:{current}>"] = None
            elif row.get("state") != TaskState.ACCEPTED or (write and row.get("integrated") != 1):
                unmet[current] = None
        visiting.add(current)
        pending.append((current, True))
        pending.extend((parent, False) for parent in reversed(parents))
    return list(unmet)


def compute_ready_task_ids(
    tasks: Sequence[Mapping[str, Any]], *, allow_legacy_accepted_projection: bool = True,
) -> list[str]:
    by_id = {str(row["task_id"]): row for row in tasks}
    return [
        tid for tid, row in by_id.items() if row.get("state") == TaskState.PREPARED
        and not unmet_transitive_dependencies(by_id, tid, allow_legacy_accepted_projection=allow_legacy_accepted_projection)
    ]


def compute_spec_digest(briefs: list[TaskBrief]) -> str:
    """Deterministic 12-char sha1 over the selected tasks' acceptance criteria, non-goals and frozen paths.

    Binds a review verdict to the exact specification it judged (lightweight release binding): any AC change
    yields a different digest, so a stale review cannot silently vouch for a revised spec.
    """
    payload = []
    for b in briefs:
        criteria: list[dict[str, Any]] = []
        for ac in b.acceptance_criteria:
            entry: dict[str, Any] = {"id": ac.id, "text": ac.text, "check": ac.check or "", "mode": ac.mode}
            # Backward compatible: omitted `kind` keeps the historical digest byte-identical, while an
            # explicit `static`/`behavioral` kind binds the verdict to the check semantics it judged.
            if ac.kind is not None:
                entry["kind"] = ac.kind
            criteria.append(entry)
        payload.append(
            {
                "acceptance_criteria": criteria,
                "non_goals": list(b.non_goals),
                "frozen_paths": sorted(b.frozen_paths),
            }
        )
    canonical = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    return hashlib.sha1(canonical.encode("utf-8")).hexdigest()[:12]


def normalize_family(raw: object) -> str:
    family = raw.strip().casefold() if isinstance(raw, str) else ""
    return "" if family in {"unknown", "none", "null"} else family


def _families(values: Iterable[object]) -> frozenset[str]:
    return frozenset(filter(None, map(normalize_family, [values] if isinstance(values, str) else values)))


def _reject_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            raise ValueError(f"duplicate JSON key: {key!r}")
        out[key] = value
    return out


def integration_review_evidence_trusted(brief: TaskBrief, observed: Mapping[str, Any]) -> tuple[bool, str]:
    """Only full integration reviews can supply coverage for findings autoclose."""
    if brief.review_target != "integration":
        return False, "unsupported_target"
    return observed.get("review_coverage_ok") is True, "coverage"


def _decode(raw: Any, kind: type) -> Any:
    if isinstance(raw, (str, bytes, bytearray)):
        try:
            raw = json.loads(raw)
        except (ValueError, RecursionError):
            return kind()
    return raw if isinstance(raw, kind) else kind()


def extract_task_author_families(task_row: Mapping[str, Any]) -> list[str]:
    brief = _decode(task_row.get("brief_json"), dict)
    parsed = _decode(task_row.get("result_json"), dict)
    sources = [_decode(task_row.get("author_families_json"), list), brief.get("carried_author_families")]
    authors = {normalize_family(task_row.get("family"))}
    # A completed attempt's number stays on the prepared row until the next claim.
    if brief.get("handoff_mode") == "carry_diff" or (
        task_row.get("state") not in ("prepared", "queued")
        and (task_row.get("attempt") is None or parsed.get("attempt") == task_row.get("attempt"))
    ):
        observed = _decode(parsed.get("observed"), dict)
        sources.append(observed.get("author_families"))
        authors.add(normalize_family(observed.get("family")))
    for source in sources:
        if isinstance(source, (list, str)):
            authors.update(_families(source))
    return sorted(authors - {""})


def collect_target_author_families(
    tasks: Iterable[Mapping[str, Any]], *, target: str, merged_log_ids: Iterable[str] = (),
    include_accepted_unintegrated: bool = True, host_native_family: str | None = None,
) -> frozenset[str]:
    workspace = target == "workspace_diff"
    authors = set(_families([host_native_family])) if workspace else set()
    merged = set(merged_log_ids)
    for row in tasks:
        tid = row.get("task_id")
        brief = _decode(row.get("brief_json"), dict)
        if workspace or target == "integration":
            selected = (row.get("access") == "write" or brief.get("access") == "write") and (
                row.get("integrated") or tid in merged or (workspace and row.get("agent_id") == "native:self")
                or (include_accepted_unintegrated and row.get("state") == "accepted")
            )
        elif target.startswith("competing_group:"):
            group = target.removeprefix("competing_group:").strip()
            selected = bool(group) and group == (row.get("competing_group") or brief.get("competing_group"))
        else:
            selected = tid == target
        if selected:
            authors.update(extract_task_author_families(row))
    return frozenset(authors)


class IndependenceVerdict(NamedTuple):
    independent: bool
    reason: str
    normalized_family: str


_KNOWN_REVIEW_FAMILIES = {
    "openai", "anthropic", "google", "deepseek", "xai", "zhipu",
    "moonshot", "mistral", "meta", "qwen", "cohere", "amazon",
}


def validate_reviewer_families(reviewer_families: object) -> tuple[frozenset[str], bool]:
    if reviewer_families is None:
        return frozenset(), True
    if not isinstance(reviewer_families, (list, tuple, set, frozenset)):
        return frozenset(), False
    families = frozenset(map(normalize_family, reviewer_families))
    return (frozenset(), False) if "" in families else (families, True)


def reviewer_family_union(
    *, task_family: object, observed_family: object, agent_family: object = None,
    reviewer_families: object = None, strict_family_match: bool = True, allow_legacy_alias: bool = False,
) -> tuple[frozenset[str], str]:
    family, observed = normalize_family(task_family), normalize_family(observed_family)
    agent = normalize_family(agent_family)
    extra, ok = validate_reviewer_families(reviewer_families)
    if (
        not family or not ok or (agent_family is not None and not agent)
        or (not observed and (strict_family_match or observed_family is not None))
    ):
        return frozenset(), "unknown_family"
    if observed and observed != family and (
        strict_family_match or not allow_legacy_alias or observed in _KNOWN_REVIEW_FAMILIES
    ):
        return frozenset(), "family_mismatch"
    return frozenset(x for x in (family, observed, agent, *extra) if x), ""


def validate_delivery_unions(families: Sequence[str], raw: object) -> list[frozenset[str]] | None:
    """Explicit evidence must bind every union to its own delivered family."""
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes, bytearray)) or len(raw) != len(families):
        return None
    unions = []
    for family, item in zip(families, raw, strict=True):
        union, ok = validate_reviewer_families(item)
        if not ok or not union or normalize_family(family) not in union:
            return None
        unions.append(union)
    return unions


def disjoint_review_pairs(unions: Sequence[frozenset[str]]) -> list[tuple[int, int]]:
    return [
        (i, j) for i, left in enumerate(unions) if left
        for j in range(i + 1, len(unions)) if unions[j] and left.isdisjoint(unions[j])
    ]


def max_disjoint_review_families(unions: Sequence[object]) -> int:
    """Exact maximum independent set of the reviewer intersection graph."""
    groups = {u for raw in unions for u, ok in [validate_reviewer_families(raw)] if ok and u}
    conflicts = {u: frozenset(v for v in groups if v != u and not u.isdisjoint(v)) for u in groups}

    @lru_cache(maxsize=None)
    def solve(remaining: frozenset[frozenset[str]]) -> int:
        if not remaining:
            return 0
        pivot = max(remaining, key=lambda u: len(conflicts[u] & remaining))
        if not conflicts[pivot] & remaining:
            return len(remaining)
        others = remaining - {pivot}
        return max(solve(others), 1 + solve(others - conflicts[pivot]))

    return solve(frozenset(groups))


def evaluate_reviewer_independence(
    *, task_family: object, observed_family: object, author_families: Iterable[str],
    observed_independence: object = "independent", require_non_empty_authors: bool = False,
    strict_family_match: bool = True, allow_legacy_alias: bool = False, agent_family: object = None,
    reviewer_families: object = None,
) -> IndependenceVerdict:
    family, observed = normalize_family(task_family), normalize_family(observed_family)
    authors = _families(author_families)
    agent = normalize_family(agent_family) if agent_family is not None and (authors or require_non_empty_authors) else None
    extra, extra_ok = validate_reviewer_families(reviewer_families)
    reason = ""
    if observed_independence != "independent":
        reason = "degraded"
    elif not extra_ok or not family or agent == "" or (not observed and (strict_family_match or observed_family is not None)):
        reason = "unknown_family"
    elif require_non_empty_authors and not authors:
        reason = "missing_authors"
    elif family in authors or observed in authors or agent in authors or extra & authors:
        reason = "author_family"
    elif observed and observed != family and (
        strict_family_match or not allow_legacy_alias or observed in _KNOWN_REVIEW_FAMILIES
    ):
        reason = "family_mismatch"
    return IndependenceVerdict(not reason, reason, family)


class RerouteExclusionPlan(NamedTuple):
    hard_exclude: frozenset[str]
    soft_avoid: frozenset[str]
    persisted_exclude_families: frozenset[str]


def plan_reroute_exclusions(
    *, task_row: Mapping[str, Any], brief: TaskBrief, prev_failure_kind: str,
    live_author_families: Iterable[str], reroute_agent: str = "auto",
) -> RerouteExclusionPlan:
    hard = _families(brief.exclude_families)
    review = brief.role == TaskRole.VERIFY_REVIEW
    if review:
        hard |= _families(live_author_families)
    channel_failure = prev_failure_kind in (FailureKind.RATE_LIMITED, FailureKind.QUOTA_EXHAUSTED, FailureKind.AUTH_EXPIRED)
    soft = _families([task_row.get("family")]) - hard
    if reroute_agent != "auto" or (review and channel_failure):
        soft = frozenset()
    return RerouteExclusionPlan(hard, soft, hard)
