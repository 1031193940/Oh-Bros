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
from collections import deque
from collections.abc import Iterator
from functools import lru_cache
from itertools import product

_WHOLE_REPO = ("*", "**", "**/*")
_CASE_INSENSITIVE = os.name == "nt"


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
