"""Deterministic write-scope overlap detection for parallel task safety.

This module is the SINGLE source of truth for write-scope semantics:

- `path_matches_pattern(rel_path, pattern)` is the runtime guard (used by `isolation._matches_scope`,
  `scope_guard` and the integrator) deciding whether one concrete repo-relative file is inside a scope entry.
- `patterns_overlap(a, b)` is the admission-time lock deciding whether two scope entries could ever both
  authorize the same file. It is designed to have ZERO false negatives w.r.t. `path_matches_pattern`.
"""

from __future__ import annotations

import fnmatch
import os
from pathlib import PurePosixPath

_WHOLE_REPO = ("*", "**", "**/*")
_CASE_INSENSITIVE = os.name == "nt"


def normalize_pattern(pattern: str) -> str:
    p = pattern.strip().replace("\\", "/")
    while p.startswith("./"):
        p = p[2:]
    return p.rstrip("/") or "*"


def _normalize_path(rel_path: str) -> str:
    p = rel_path.strip().replace("\\", "/")
    while p.startswith("./"):
        p = p[2:]
    return p.rstrip("/")


def _is_glob(p: str) -> bool:
    return any(ch in p for ch in ("*", "?", "["))


def _static_prefix(p: str) -> str:
    parts = PurePosixPath(p).parts
    prefix: list[str] = []
    for part in parts:
        if _is_glob(part):
            break
        prefix.append(part)
    return "/".join(prefix)


def _fold(s: str) -> str:
    return s.lower() if _CASE_INSENSITIVE else s


def _globstar_variants(pattern: str) -> list[str]:
    """Expand every `**/` into "present" and "absent" so `**/` matches ZERO or more directory levels."""
    variants = {pattern}
    frontier = [pattern]
    while frontier:
        nxt: list[str] = []
        for v in frontier:
            idx = v.find("**/")
            while idx != -1:
                cand = v[:idx] + v[idx + 3 :]
                if cand not in variants:
                    variants.add(cand)
                    nxt.append(cand)
                idx = v.find("**/", idx + 1)
        frontier = nxt
        if len(variants) > 64:  # pathological patterns: stay bounded
            break
    return sorted(variants)


def _ancestors(path: str) -> list[str]:
    parts = path.split("/")
    return ["/".join(parts[:i]) for i in range(1, len(parts))]


def path_matches_pattern(rel_path: str, pattern: str) -> bool:
    """Return True if repo-relative file `rel_path` is authorized by write-scope entry `pattern`.

    Semantics (shared by the runtime guard AND the admission lock):
    - `""`, `*`, `**`, `**/*` match everything;
    - a concrete entry matches the file itself or anything below it as a directory (`src` / `src/`);
    - `fnmatch` globbing (`*` crosses `/`, `?`, `[ab]`), case-insensitive on Windows;
    - `**/` matches zero or more directory levels (`src/**/*.py` matches `src/a.py`);
    - a glob matching an ancestor directory authorizes that whole subtree.
    """
    path = _fold(_normalize_path(rel_path))
    pat = _fold(normalize_pattern(pattern))
    if pat in _WHOLE_REPO:
        return True
    if not path:
        return False
    if path == pat or path.startswith(pat + "/"):
        return True
    if not _is_glob(pat):
        return False
    candidates = [path, *_ancestors(path)]
    for variant in _globstar_variants(pat):
        if variant in _WHOLE_REPO or not variant:
            return True
        for cand in candidates:
            if fnmatch.fnmatchcase(cand, variant):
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


def _token_accepts(token: tuple[str, str], ch: str) -> bool:
    kind, payload = token
    if kind == "any":
        return True
    if kind == "lit":
        return payload == ch
    if kind == "cls":
        return fnmatch.fnmatchcase(ch, payload)
    return False


def _glob_can_extend(pattern: str, prefix: str) -> bool:
    """Return True if SOME string starting with `prefix` fully matches fnmatch `pattern`."""
    tokens = _tokenize(pattern)
    n = len(tokens)

    def closure(states: set[int]) -> set[int]:
        out = set(states)
        stack = list(states)
        while stack:
            s = stack.pop()
            if s < n and tokens[s][0] == "star" and (s + 1) not in out:
                out.add(s + 1)
                stack.append(s + 1)
        return out

    states = closure({0})
    for ch in prefix:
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
    return bool(states)


def _looks_like_file(concrete: str) -> bool:
    """A last segment with an extension (`README.md`, `pyproject.toml`) is treated as a FILE, not a directory."""
    last = concrete.rsplit("/", 1)[-1]
    stem, dot, ext = last.rpartition(".")
    return bool(dot) and bool(stem) and bool(ext)


def _concrete_vs_glob(concrete: str, glob_pat: str) -> bool:
    c = _fold(concrete)
    g = _fold(glob_pat)
    # 1. The concrete path itself (or one of its ancestors) is authorized by the glob.
    if path_matches_pattern(c, g):
        return True
    if _looks_like_file(c):
        return False
    # 2. `concrete` may be a directory: could ANY file below `<concrete>/` be authorized by the glob?
    for variant in _globstar_variants(g):
        if variant in _WHOLE_REPO or not variant:
            return True
        if _glob_can_extend(variant, c + "/"):
            return True
    return False


def patterns_overlap(raw_a: str, raw_b: str) -> bool:
    """Return True if two repo-relative path/glob patterns could authorize a common file."""
    a = normalize_pattern(raw_a)
    b = normalize_pattern(raw_b)

    if a in _WHOLE_REPO or b in _WHOLE_REPO:
        return True
    if _fold(a) == _fold(b):
        return True

    a_glob, b_glob = _is_glob(a), _is_glob(b)
    if not a_glob and not b_glob:
        fa, fb = _fold(a), _fold(b)
        return fa.startswith(fb + "/") or fb.startswith(fa + "/")
    if not a_glob and b_glob:
        return _concrete_vs_glob(a, b)
    if a_glob and not b_glob:
        return _concrete_vs_glob(b, a)

    # Both globs: direct cross-match, else conservative static-prefix containment
    if fnmatch.fnmatchcase(_fold(a), _fold(b)) or fnmatch.fnmatchcase(_fold(b), _fold(a)):
        return True
    pa = _fold(_static_prefix(a))
    pb = _fold(_static_prefix(b))
    if not pa or not pb:
        return True
    return pa == pb or pa.startswith(pb + "/") or pb.startswith(pa + "/")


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
