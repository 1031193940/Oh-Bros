"""Frozen-test anti-tampering & differential verification engine.

Frozen semantics — checks ALWAYS run against the exact pre-dispatch snapshot of `frozen_paths`:
- modified / deleted frozen files are swapped back to their frozen bytes for the duration of the checks;
- files the worker ADDED under frozen paths are moved out of the tree for the duration of the checks
  (an injected `tests/conftest.py` hook could otherwise turn every failing test green);
- worker entries are moved aside (never written through, so a planted symlink/junction cannot redirect
  the overlay outside the worktree) and moved back afterwards, preserving bytes, mode bits and links;
- artifacts created by the checks themselves are removed and edits they made are undone, so the
  candidate that is later integrated is byte-for-byte what the worker produced.

`tampered_files` = modified frozen files (EOL-only rewrites excluded), `<rel> (deleted)`, and
`<rel> (added)` for added files that can alter the test harness (conftest.py, __init__.py, runner configs,
`*.pth`, sitecustomize, ...). Other added files are hidden during checks but are not tampering.
"""

from __future__ import annotations

import ast
import fnmatch
import hashlib
import json
import os
import posixpath
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from oh_bros.check_rules import (
    _ANSI_ESCAPE_RE as _ANSI_ESCAPE_RE,
    _BEHAVIORAL_COMMANDS as _BEHAVIORAL_COMMANDS,
    _CARGO_STATIC_SUBCOMMANDS as _CARGO_STATIC_SUBCOMMANDS,
    _GO_ZERO_TEST_FLAGS as _GO_ZERO_TEST_FLAGS,
    _PACKAGE_TEST_COMMANDS as _PACKAGE_TEST_COMMANDS,
    _PYTHON_PAYLOAD_TEST_RUNNER_RE as _PYTHON_PAYLOAD_TEST_RUNNER_RE,
    _PythonPayloadAnalysis as _PythonPayloadAnalysis,
    _RUNNER_VALUE_OPTIONS as _RUNNER_VALUE_OPTIONS,
    _SHELL_WRAPPERS as _SHELL_WRAPPERS,
    _STATIC_COMMANDS as _STATIC_COMMANDS,
    _TEST_COUNT_RE as _TEST_COUNT_RE,
    _TRIVIAL_HEAD_COMMANDS as _TRIVIAL_HEAD_COMMANDS,
    _ZERO_TEST_FLAGS as _ZERO_TEST_FLAGS,
    _ZERO_TEST_OUTPUT_RE as _ZERO_TEST_OUTPUT_RE,
    _analyze_python_payload as _analyze_python_payload,
    _assigned_status_names as _assigned_status_names,
    _call_names_test_runner as _call_names_test_runner,
    _check_field as _check_field,
    _command_basename as _command_basename,
    _command_is_static as _command_is_static,
    _dotted_name as _dotted_name,
    _effective_command_tokens as _effective_command_tokens,
    _embedded_test_runner as _embedded_test_runner,
    _excerpt_is_zero_test_only as _excerpt_is_zero_test_only,
    _excerpt_shows_test_execution as _excerpt_shows_test_execution,
    _expression_mentions as _expression_mentions,
    _has_exit_masking as _has_exit_masking,
    _has_truthy_check as _has_truthy_check,
    _is_falsy_constant as _is_falsy_constant,
    _is_python_command as _is_python_command,
    _is_trivial_exit_call as _is_trivial_exit_call,
    _is_trivial_noop as _is_trivial_noop,
    _is_trivial_noop_segment as _is_trivial_noop_segment,
    _is_trivial_noop_tokens as _is_trivial_noop_tokens,
    _is_trivial_python_payload as _is_trivial_python_payload,
    _is_vacuous_command as _is_vacuous_command,
    _is_zero_test_invocation as _is_zero_test_invocation,
    _python_dash_c_payload as _python_dash_c_payload,
    _python_payload_discards_runner_exit as _python_payload_discards_runner_exit,
    _runner_call_kind as _runner_call_kind,
    _segment_discards_runner_exit as _segment_discards_runner_exit,
    _skip_runner_options as _skip_runner_options,
    _statements_exit_nonzero as _statements_exit_nonzero,
    _status_is_propagated as _status_is_propagated,
    _strip_ansi as _strip_ansi,
    _strip_outer_grouping as _strip_outer_grouping,
    _strip_outer_quotes as _strip_outer_quotes,
    _tokenize_command_spans as _tokenize_command_spans,
    _tokens_without_comment as _tokens_without_comment,
    _top_level_segments as _top_level_segments,
    _unwrap_shell_chain as _unwrap_shell_chain,
    _unwrap_shell_command as _unwrap_shell_command,
    classify_check_kind as classify_check_kind,
    evaluate_refactor_behavioral_pin as evaluate_refactor_behavioral_pin,
    resolve_check_mode as resolve_check_mode,
)
from oh_bros.contracts import (
    AcceptanceCriterion,
    CheckKind as CheckKind,
    CheckMode,
    LogicalCheck,
    ObservedCheckKind as ObservedCheckKind,
    PhysicalExecution,
    RiskLevel,
    VerificationCheckResult,
)
from oh_bros.paths import resolve_paths
from oh_bros.quality.baseline import (
    TIMEOUT_CASE,
    TIMEOUT_EXIT_CODE,
    _baseline_lock,
    _set_env_ci,
    build_pytest_slot_env,
    capture_tree_state,
    check_remaining,
    effective_allowlist_env,
    is_launch_failure,
    is_pytest_command,
    restore_tree_state,
    run_trusted_check_command,
)
from oh_bros.quality.check_plan import (
    ExecutionInputs, ResourceScheduler, build_logical_checks, fan_out_physical_result, plan_physical_executions,
    compare_subset_shadow, plan_exact_pytest_subsets,
)
from oh_bros.routing.ratchet import evaluate_diff_ast_ratchet
from oh_bros.runtime_primitives import build_shell_invocation
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.workspace.hydrate import build_isolated_env, is_path_within, remove_entry, resolve_inside
from oh_bros.workspace.isolation import _run_git, is_reparse_or_symlink
from oh_bros.workspace.project_contract import ProjectContract
from oh_bros.workspace.scope_lock import path_matches_any, path_matches_pattern, scopes_overlap

_IS_WINDOWS = os.name == "nt"
# Never walked when collecting frozen files / looking for additions (tooling + caches, any depth).
_SKIP_WALK_DIRS = frozenset(
    {
        ".git", ".venv", "node_modules", ".oh-bros-cargo-target", "__pycache__", ".pytest_cache",
        ".mypy_cache", ".ruff_cache", ".hypothesis", ".tox", ".nox",
    }
)
_GENERATED_SUFFIXES = (".pyc", ".pyo")
_GENERATED_NAMES = frozenset({".DS_Store", "Thumbs.db", "desktop.ini", ".coverage"})
# Added files with these names/patterns can change how the frozen tests are collected or executed.
_HARNESS_NAMES = frozenset(
    {
        "conftest.py", "__init__.py", "pytest.ini", ".pytest.ini", "tox.ini", "setup.cfg", "pyproject.toml",
        "sitecustomize.py", "usercustomize.py", "package.json", ".babelrc", "Cargo.toml", "build.rs",
    }
)
_HARNESS_PATTERNS = (
    "*.pth", "conftest*.py", "jest.config.*", "jest.setup.*", "vitest.config.*", "vitest.setup.*",
    "vitest.workspace.*", "vite.config.*", "babel.config.*", "setupTests.*", "karma.conf.*", ".mocharc*",
    "tsconfig*.json", "playwright.config.*",
)


@dataclass
class VerificationSummary:
    checks: list[VerificationCheckResult] = field(default_factory=list)
    preexisting_failures: list[str] = field(default_factory=list)
    newly_failed_cases: list[str] = field(default_factory=list)
    test_tampering_detected: bool = False
    tampered_files: list[str] = field(default_factory=list)
    all_passed: bool = True
    hidden_added_files: list[str] = field(default_factory=list)
    cleaned_artifacts: list[str] = field(default_factory=list)
    unrestored_artifacts: list[str] = field(default_factory=list)
    overlay_errors: list[str] = field(default_factory=list)
    diagnostics: list[str] = field(default_factory=list)
    cache_hits: dict[str, bool] = field(default_factory=dict)
    parallel_workers: int = 1
    wall_clock_s: float = 0.0
    sum_check_s: float = 0.0
    subset_shadow: dict[tuple[str, str], bool] = field(default_factory=dict)


class AffectedTestsPlan(BaseModel):
    """Hybrid affected-test selection result (fail-high to the full suite)."""

    mode: Literal["affected", "full"]
    selected_tests: list[str] = Field(default_factory=list)
    force_full_reasons: list[str] = Field(default_factory=list)
    coverage_hits: list[str] = Field(default_factory=list)
    static_hits: list[str] = Field(default_factory=list)


class ShadowComparisonResult(BaseModel):
    """Shadow full-suite falsification guard result."""

    miss_detected: bool
    missed_cases: list[str] = Field(default_factory=list)
    affected_failed: list[str] = Field(default_factory=list)
    full_failed: list[str] = Field(default_factory=list)
    quarantined_paths: list[str] = Field(default_factory=list)
    quarantine_corrupt: bool = False
    quarantine_backup: str = ""


# Any change here forces the full suite instead of a heuristic affected-test subset.
FORCE_FULL_PATH_PATTERNS: tuple[str, ...] = (
    "conftest*.py",
    "pyproject.toml",
    "setup.cfg",
    "pytest.ini",
    ".pytest.ini",
    ".oh-bros.yaml",
    "contracts.py",
    "assets/**",
    "migrations/**",
    "*.sql",
    "uv.lock",
    "package-lock.json",
    "pnpm-lock.yaml",
    "yarn.lock",
    "Cargo.lock",
    "go.sum",
    "poetry.lock",
)
_FORCE_FULL_AST_TRIGGERS = frozenset({"A1", "A5"})
# Sentinel surfaced by `load_quarantined_paths` when the durable store is unreadable/corrupt.  It
# forces the full suite so affected-only selection is never trusted on unknown quarantine state.
QUARANTINE_CORRUPT_SENTINEL = "<quarantine-corrupt>"
_DMYPY_DAEMON_CRASH_MARKERS = (
    "daemon crashed",
    "daemon stopped",
    "cannot connect to daemon",
)
_MAX_AFFECTED_IMPORT_DEPTH = 3
_AFFECTED_TEST_ROOTS = ("tests/", "test/")


def _normalize_rel(path: str) -> str:
    clean = str(path).replace("\\", "/").strip().lstrip("/")
    if not clean:
        return ""
    clean = posixpath.normpath(clean)
    if clean in ("", "."):
        return ""
    while clean.startswith("./"):
        clean = clean[2:]
    return clean


def _force_full_path_matches(rel: str) -> bool:
    normalized = _normalize_rel(rel)
    if not normalized:
        return False
    folded = _fold(normalized)
    basename = folded.rsplit("/", 1)[-1]
    for pattern in FORCE_FULL_PATH_PATTERNS:
        clean = _clean_pattern(pattern)
        if not clean:
            continue
        if "/" in clean:
            if path_matches_pattern(normalized, clean):
                return True
        elif fnmatch.fnmatchcase(basename, _fold(clean)):
            return True
    return False


def detect_force_full_triggers(
    *,
    changed_files: Sequence[str],
    diff_text: str = "",
    quarantined_paths: Sequence[str] = (),
    project_root: Path | None = None,
) -> list[str]:
    """Return deterministic reasons a full-suite run is mandatory (empty list => affected OK)."""
    reasons: list[str] = []
    rels = [_normalize_rel(path) for path in changed_files]
    rels = [rel for rel in rels if rel]
    if not rels:
        reasons.append("empty_changed_files")
    for rel in rels:
        if _force_full_path_matches(rel):
            reasons.append(f"force_full_path:{rel}")
    normalized_quarantine = {_normalize_rel(path) for path in quarantined_paths if _normalize_rel(path)}
    if QUARANTINE_CORRUPT_SENTINEL in normalized_quarantine:
        reasons.append("quarantine_corrupt")
    quarantined = {_fold(path) for path in normalized_quarantine if path != QUARANTINE_CORRUPT_SENTINEL}
    for rel in rels:
        if _fold(rel) in quarantined:
            reasons.append(f"quarantined_path:{rel}")
    if project_root is not None:
        # A changed module that no longer exists on disk was deleted or renamed; reverse-import
        # traversal cannot see it, so affected-only selection must never be trusted.
        for rel in rels:
            if not _is_python_path(rel):
                continue
            candidate = project_root.joinpath(*rel.split("/"))
            if rel.startswith("../") or not candidate.is_file() or is_reparse_or_symlink(candidate):
                reasons.append("deleted_or_renamed_module")
                break
    if diff_text.strip():
        outcome = evaluate_diff_ast_ratchet(
            current_risk=RiskLevel.LOW,
            diff_text=diff_text,
            changed_files=rels,
            project_root=project_root,
        )
        matched = list(dict.fromkeys([*outcome.matched_triggers, *(event.trigger_id for event in outcome.events)]))
        for trigger_id in matched:
            if trigger_id in _FORCE_FULL_AST_TRIGGERS:
                reasons.append(f"ast_trigger:{trigger_id}")
    return list(dict.fromkeys(reasons))


# ── Pattern matching & tree walking ─────────────────────────────────────────


def _fold(s: str) -> str:
    return s.lower() if _IS_WINDOWS else s


def _is_python_path(rel: str) -> bool:
    """`.py` suffix test that is case-insensitive on Windows filesystems."""
    return _fold(rel).endswith(".py")


def _lookup_key(rel: str) -> str:
    """Canonical filesystem lookup key: case-insensitive on Windows, exact normalized POSIX otherwise."""
    normalized = _normalize_rel(rel)
    return normalized.casefold() if _IS_WINDOWS else normalized


def _module_lookup_key(name: str) -> str:
    return name.casefold() if _IS_WINDOWS else name


def _clean_pattern(pat: str) -> str:
    clean = pat.replace("\\", "/").strip()
    while clean.startswith("./") or clean.startswith("/"):
        if clean.startswith("./"):
            clean = clean[2:]
        else:
            clean = clean[1:]
    if clean.endswith("/"):
        stripped = clean.rstrip("/")
        clean = (stripped + "/") if stripped else ""
    return clean


def _pattern_matches(rel: str, pattern: str) -> bool:
    clean = _clean_pattern(pattern)
    if not clean:
        return False
    return path_matches_pattern(rel, clean)


def _walk_files(root: Path, *, include_links: bool = False) -> list[str]:
    """Regular files under `root` (never descending into links); `include_links` also reports the link
    entries themselves (file or directory symlinks / junctions) without following them."""
    files: list[str] = []
    if not root.exists():
        return files
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dp = Path(dirpath)
        for d in list(dirnames):
            if d in _SKIP_WALK_DIRS:
                dirnames.remove(d)
            elif is_reparse_or_symlink(dp / d):
                dirnames.remove(d)
                if include_links:
                    files.append((dp / d).relative_to(root).as_posix())
        for f in filenames:
            full = dp / f
            if include_links or not is_reparse_or_symlink(full):
                files.append(full.relative_to(root).as_posix())
    return files


def _update_patterns(updates: Sequence[str] | None) -> list[str]:
    # Empty scope patterns mean the entire repository to the scope matcher.
    return [clean for p in updates or () if (clean := _clean_pattern(p))]


def _fully_allowed(pattern: str, allowed: list[str]) -> bool:
    """A glob matching the spelling of another glob need not cover all its files."""
    if not allowed:
        return False
    clean = _clean_pattern(pattern)
    if any(c in clean for c in "*?["):
        return any(_fold(clean) == _fold(p) for p in allowed)
    return path_matches_any(clean, allowed)


def find_frozen_scope_conflicts(
    write_scope: Sequence[str], frozen_paths: Sequence[str], allowed_updates: Sequence[str] | None = None,
) -> list[str]:
    """Return conflicting write entries, retaining broad scopes with partially allowed overlaps."""
    allowed = _update_patterns(allowed_updates)
    frozen = [p for p in frozen_paths if p.strip() and not _fully_allowed(p, allowed)]
    if not frozen:
        return []
    return [p for p in dict.fromkeys(write_scope) if not _fully_allowed(p, allowed) and scopes_overlap([p], frozen)]


def _collect_matching_files(
    root: Path, patterns: list[str], *, include_links: bool = False, exclude_patterns: Sequence[str] | None = None,
) -> list[str]:
    if not patterns or not root.exists():
        return []
    excluded = _update_patterns(exclude_patterns)
    matched = {
        rel
        for rel in _walk_files(root, include_links=include_links)
        if any(_pattern_matches(rel, pat) for pat in patterns)
        and (not path_matches_any(rel, excluded) or (include_links and is_reparse_or_symlink(root / rel)))
    }
    return sorted(matched)


def _is_generated_artifact(rel: str) -> bool:
    parts = rel.split("/")
    name = parts[-1]
    return (
        any(part in _SKIP_WALK_DIRS for part in parts[:-1])
        or name.endswith(_GENERATED_SUFFIXES)
        or name in _GENERATED_NAMES
        or name.startswith(".coverage.")
    )


def _is_harness_file(rel: str) -> bool:
    name = rel.rsplit("/", 1)[-1]
    return name in _HARNESS_NAMES or any(fnmatch.fnmatchcase(name, pat) for pat in _HARNESS_PATTERNS)


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _eol_insensitive_digest(data: bytes) -> str | None:
    if b"\0" in data[:8192]:
        return None  # binary: EOL normalization is meaningless
    return _sha256(data.replace(b"\r\n", b"\n"))


# ── Freeze manifest ─────────────────────────────────────────────────────────


def _load_manifest(freeze_dir: Path | None) -> dict[str, Any] | None:
    if freeze_dir is None:
        return None
    manifest_file = freeze_dir / "manifest.json"
    if not manifest_file.is_file():
        return None
    try:
        data = json.loads(manifest_file.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict) or not isinstance(data.get("files"), dict):
        return None
    if not isinstance(data.get("patterns", []), list):
        return None
    excluded = data.get("exclude_patterns", [])
    if not isinstance(excluded, list) or not all(isinstance(p, str) for p in excluded):
        return None
    data.setdefault("patterns", [])
    return data


def _snapshot_files(source_root: Path, files_dir: Path, rels: list[str], hashes: dict[str, str]) -> None:
    for rel in rels:
        src = resolve_inside(source_root, rel)
        dst = resolve_inside(files_dir, rel)
        if src is None or dst is None or is_reparse_or_symlink(src) or not src.is_file():
            continue
        data = src.read_bytes()  # hash exactly the bytes we store (no copy/hash TOCTOU)
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(data)
        try:
            shutil.copystat(src, dst)
        except OSError:
            pass
        hashes[rel] = _sha256(data)


def resolve_freeze_dir(
    run_dir: Path,
    *,
    base_commit: str | None = None,
    frozen_paths: list[str] | None = None,
    allow_frozen_path_updates: Sequence[str] | None = None,
) -> Path | None:
    """Resolve the freeze directory for a run; `None` when no frozen paths were requested.

    Returning `None` for an empty request keeps callers from passing a non-existent "default"
    freeze directory to verification, where a missing explicit snapshot must fail closed.
    """
    sorted_pats = sorted({p.strip() for p in (frozen_paths or []) if p and p.strip()})
    if not sorted_pats:
        return None
    base_root = run_dir / "frozen_tests"
    excluded = sorted(set(_update_patterns(allow_frozen_path_updates)))
    if not base_commit and not excluded:
        return base_root
    material = (base_commit or "") + "\0" + "\0".join(sorted_pats)
    if excluded:
        # Never narrow another task's snapshot, including the shared non-Git manifest.
        material += "\0\0" + "\0".join(excluded)
    digest = hashlib.sha256(material.encode("utf-8")).hexdigest()[:16]
    return base_root / digest


def freeze_test_paths(
    *,
    source_root: Path,
    run_dir: Path,
    frozen_paths: list[str],
    base_commit: str | None = None,
    allow_frozen_path_updates: Sequence[str] | None = None,
) -> Path | None:
    """Snapshot all `frozen_paths` before worker execution into `resolve_freeze_dir(...)`.

    Idempotent per freeze dir. Later tasks may extend the shared non-Git snapshot.
    An explicit update list gets a separate snapshot so exclusions never leak to other tasks.
    """
    if not frozen_paths:
        return None
    excluded = _update_patterns(allow_frozen_path_updates)
    freeze_dir = resolve_freeze_dir(run_dir, base_commit=base_commit, frozen_paths=frozen_paths,
                                    allow_frozen_path_updates=excluded)
    assert freeze_dir is not None
    manifest_file = freeze_dir / "manifest.json"
    files_dir = freeze_dir / "files"
    manifest = _load_manifest(freeze_dir)

    if manifest is not None:
        known = [str(p) for p in manifest.get("patterns", [])]
        missing = [p for p in frozen_paths if p not in known]
        if not missing:
            return freeze_dir
        hashes: dict[str, str] = dict(manifest["files"])
        new_rels = [rel for rel in _collect_matching_files(source_root, missing, exclude_patterns=excluded)
                    if rel not in hashes]
        _snapshot_files(source_root, files_dir, new_rels, hashes)
        write_text_atomic(
            manifest_file,
            json.dumps({**manifest, "patterns": known + missing, "files": hashes}, indent=2, ensure_ascii=False),
        )
        return freeze_dir

    files = _collect_matching_files(source_root, frozen_paths, exclude_patterns=excluded)
    if not files and not excluded:
        return None
    hashes = {}
    _snapshot_files(source_root, files_dir, files, hashes)
    if not hashes and not excluded:
        return None
    snapshot: dict[str, Any] = {"patterns": list(frozen_paths), "files": hashes}
    if excluded:
        snapshot["exclude_patterns"] = excluded
    write_text_atomic(
        manifest_file,
        json.dumps(snapshot, indent=2, ensure_ascii=False),
    )
    return freeze_dir


@dataclass
class _FrozenInspection:
    manifest: dict[str, Any] | None = None
    manifest_corrupt: bool = False
    manifest_missing: bool = False
    changed: list[str] = field(default_factory=list)  # bytes differ (incl. EOL-only) -> overlay needed
    modified: list[str] = field(default_factory=list)  # content tampering
    deleted: list[str] = field(default_factory=list)
    added: list[str] = field(default_factory=list)  # hidden during checks
    added_harness: list[str] = field(default_factory=list)  # tampering


def _inspect_frozen_tree(
    work_dir: Path, freeze_dir: Path | None, *, allow_frozen_path_updates: Sequence[str] | None = None,
) -> _FrozenInspection:
    manifest = _load_manifest(freeze_dir)
    # An explicitly supplied freeze directory that EXISTS but has no readable/valid manifest cannot
    # be verified: silently skipping frozen checks would let tampered tests run unopposed.  An
    # explicitly supplied directory that has VANISHED is just as unverifiable and must fail closed.
    missing = freeze_dir is not None and not freeze_dir.exists()
    corrupt = not missing and freeze_dir is not None and manifest is None
    insp = _FrozenInspection(manifest=manifest, manifest_corrupt=corrupt, manifest_missing=missing)
    if manifest is None or freeze_dir is None:
        return insp
    frozen_hashes: dict[str, str] = manifest["files"]
    excluded = _update_patterns(allow_frozen_path_updates)
    files_dir = freeze_dir / "files"
    for rel, orig_hash in sorted(frozen_hashes.items()):
        cur = resolve_inside(work_dir, rel)
        if (path_matches_any(rel, excluded) and cur is not None
                and (not os.path.lexists(cur) or (not is_reparse_or_symlink(cur) and cur.is_file()))):
            continue
        if cur is None or not os.path.lexists(cur) or is_reparse_or_symlink(cur) or not cur.is_file():
            if cur is not None and os.path.lexists(cur):
                insp.changed.append(rel)  # replaced by a link or a directory
                insp.modified.append(rel)
            else:
                insp.deleted.append(rel)
            continue
        cur_bytes = cur.read_bytes()
        if _sha256(cur_bytes) == orig_hash:
            continue
        insp.changed.append(rel)
        frozen_copy = resolve_inside(files_dir, rel)
        frozen_bytes = frozen_copy.read_bytes() if frozen_copy is not None and frozen_copy.is_file() else None
        eol_cur = _eol_insensitive_digest(cur_bytes)
        if frozen_bytes is None or eol_cur is None or eol_cur != _eol_insensitive_digest(frozen_bytes):
            insp.modified.append(rel)

    patterns = [str(p) for p in manifest.get("patterns", [])]
    # Entries explicitly left out of a scoped snapshot must not be hidden as additions.
    excluded.extend(manifest.get("exclude_patterns", []))
    for rel in _collect_matching_files(work_dir, patterns, include_links=True, exclude_patterns=excluded):
        if rel in frozen_hashes or _is_generated_artifact(rel):
            continue
        insp.added.append(rel)
        entry = work_dir.joinpath(*rel.split("/"))
        if _is_harness_file(rel) or is_reparse_or_symlink(entry):
            insp.added_harness.append(rel)  # links under frozen paths are never innocent
    return insp


def detect_test_tampering(
    *, work_dir: Path, freeze_dir: Path | None, allow_frozen_path_updates: Sequence[str] | None = None,
) -> list[str]:
    """Compare current `work_dir` files against frozen pre-dispatch hashes (see module docstring)."""
    insp = _inspect_frozen_tree(work_dir, freeze_dir, allow_frozen_path_updates=allow_frozen_path_updates)
    if insp.manifest_missing:
        return ["<frozen-snapshot-missing>"]
    return sorted(
        insp.modified
        + [f"{rel} (deleted)" for rel in insp.deleted]
        + [f"{rel} (added)" for rel in insp.added_harness]
    )


# ── Reversible overlay ──────────────────────────────────────────────────────


class _OverlayAbortError(RuntimeError):
    """Internal signal to abort `_FrozenOverlay.apply()` fail-closed without deleting an unrestorable link."""


def _contains_reparse_or_symlink(root: Path) -> bool:
    """Return True if a real directory `root` contains any nested symlink or NTFS junction."""
    if not root.is_dir() or is_reparse_or_symlink(root):
        return False
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dp = Path(dirpath)
        for d in dirnames:
            if is_reparse_or_symlink(dp / d):
                return True
        for f in filenames:
            if is_reparse_or_symlink(dp / f):
                return True
    return False


def _move(src: Path, dst: Path) -> None:
    try:
        os.replace(src, dst)
    except OSError as exc:
        if is_reparse_or_symlink(src) or (src.is_dir() and _contains_reparse_or_symlink(src)):
            raise OSError(f"Refusing cross-volume shutil.move on link-bearing path {src}: {exc}") from exc
        shutil.move(str(src), str(dst))  # cross-volume fallback for regular (non-link) entries


def _same_volume(a: Path, b: Path) -> bool:
    try:
        ra, rb = a.resolve(), b.resolve()
        if _IS_WINDOWS:
            return bool(ra.drive) and ra.drive.lower() == rb.drive.lower()
        return os.stat(ra).st_dev == os.stat(rb).st_dev
    except OSError:
        return False


def _is_in_pool(path: Path) -> bool:
    parts = [p.lower() if _IS_WINDOWS else p for p in path.parts]
    return "pool" in parts


def _pool_root_ancestor(path: Path) -> Path | None:
    cur = path
    while cur.parent != cur:
        name = cur.name.lower() if _IS_WINDOWS else cur.name
        if name == "pool":
            return cur.parent
        cur = cur.parent
    return None


def _strip_win_extended_prefix(target: str) -> str:
    """Strip Windows extended-length prefixes (`\\?\\`, `\\??\\`, UNC) from `os.readlink` output."""
    low = target.lower()
    if low.startswith(("\\\\?\\unc\\", "\\??\\unc\\")):
        return "\\\\" + target[8:]
    if target.startswith(("\\\\?\\", "\\??\\")) and len(target) >= 6 and target[4].isalpha() and target[5] == ":":
        return target[4:]
    return target


def _is_windows_junction(path: Path) -> bool:
    if not _IS_WINDOWS:
        return False
    is_junc = getattr(path, "is_junction", None)
    if callable(is_junc):
        try:
            return bool(is_junc())
        except OSError:
            return False
    return False


class _FrozenOverlay:
    """Swap frozen bytes in / hide added files, then restore the worker's exact tree."""

    def __init__(self, work_dir: Path, freeze_dir: Path, overlay: list[str], hide: list[str]) -> None:
        self.work_dir = work_dir
        self.freeze_dir = freeze_dir
        self.files_dir = freeze_dir / "files"
        self.overlay = overlay
        self.hide = hide
        self.errors: list[str] = []
        self._backup_root: Path | None = None
        self._slot_seq: int = 0
        self._moved: list[tuple[str, Path, Any]] = []  # (kind, original location, backup slot or link target)
        self._placed: list[Path] = []
        self._created_dirs: list[Path] = []

    def _create_backup_root(self) -> Path:
        # Prefer a same-volume directory outside both the candidate tree and any `pool/` bucket so
        # `os.replace` moves links atomically without colliding with concurrent WorktreePool borrowers.
        candidates: list[Path] = []
        work_parent = self.work_dir.parent
        if (
            work_parent.is_dir()
            and not _is_in_pool(work_parent)
            and _same_volume(work_parent, self.work_dir)
        ):
            candidates.append(work_parent)
        for cand in (self.freeze_dir, self.freeze_dir.parent):
            if (
                cand.is_dir()
                and not _is_in_pool(cand)
                and not is_path_within(cand, self.work_dir)
                and _same_volume(cand, self.work_dir)
            ):
                candidates.append(cand)
        above_pool = _pool_root_ancestor(self.work_dir)
        if (
            above_pool is not None
            and above_pool.is_dir()
            and not _is_in_pool(above_pool)
            and _same_volume(above_pool, self.work_dir)
        ):
            candidates.append(above_pool)
        sys_tmp = Path(tempfile.gettempdir())
        if sys_tmp.is_dir() and not _is_in_pool(sys_tmp) and _same_volume(sys_tmp, self.work_dir):
            candidates.append(sys_tmp)
        if (
            self.freeze_dir.is_dir()
            and not _is_in_pool(self.freeze_dir)
            and not is_path_within(self.freeze_dir, self.work_dir)
        ):
            candidates.append(self.freeze_dir)

        seen: set[str] = set()
        for cand in candidates:
            try:
                key = os.path.normcase(str(cand.resolve()))
            except OSError:
                key = os.path.normcase(str(cand))
            if key in seen:
                continue
            seen.add(key)
            try:
                return Path(tempfile.mkdtemp(prefix="overlay-", dir=str(cand)))
            except OSError:
                continue
        return Path(tempfile.mkdtemp(prefix="ohbros-overlay-"))

    def _backup_slot(self) -> Path:
        if self._backup_root is None:
            self._backup_root = self._create_backup_root()
        slot = self._backup_root / f"{self._slot_seq:05d}"
        self._slot_seq += 1
        return slot

    def _move_aside(self, path: Path) -> None:
        slot = self._backup_slot()
        if not is_reparse_or_symlink(path):
            try:
                os.replace(path, slot)
            except OSError as exc:
                if path.is_dir() and _contains_reparse_or_symlink(path):
                    self.errors.append(
                        f"{path}: directory containing nested link/reparse point cannot be moved cross-volume ({exc})"
                    )
                    raise _OverlayAbortError() from exc
                shutil.move(str(path), str(slot))
            self._moved.append(("moved_file", path, slot))
            return

        # Links/junctions must NEVER be passed to `shutil.move` (which copies or follows link targets).
        try:
            os.replace(path, slot)
            self._moved.append(("moved_link", path, slot))
            return
        except OSError as exc:
            if _IS_WINDOWS:
                if _is_windows_junction(path):
                    try:
                        raw_target = os.readlink(path)
                    except OSError as read_exc:
                        self.errors.append(f"{path}: unable to read NTFS junction target: {read_exc}")
                        raise _OverlayAbortError() from read_exc
                    clean_target = _strip_win_extended_prefix(raw_target)
                    if not Path(clean_target).is_dir():
                        self.errors.append(
                            f"{path}: dangling NTFS junction cannot be moved cross-volume ({exc})"
                        )
                        raise _OverlayAbortError() from exc
                    try:
                        import _winapi

                        create_junction = getattr(_winapi, "CreateJunction", None)
                    except ImportError:
                        create_junction = None
                    if create_junction is None:
                        self.errors.append(
                            f"{path}: _winapi.CreateJunction unavailable; cannot restore junction ({exc})"
                        )
                        raise _OverlayAbortError() from exc
                    remove_entry(path)
                    self._moved.append(("junction", path, clean_target))
                    return
                self.errors.append(
                    f"{path}: non-junction Windows symlink cannot be moved cross-volume ({exc})"
                )
                raise _OverlayAbortError() from exc

            try:
                raw_target = os.readlink(path)
            except OSError as read_exc:
                self.errors.append(f"{path}: unable to read symlink target: {read_exc}")
                raise _OverlayAbortError() from read_exc
            os.unlink(path)
            self._moved.append(("symlink", path, raw_target))

    def _ensure_real_parents(self, target: Path) -> None:
        cur = self.work_dir
        for part in target.relative_to(self.work_dir).parts[:-1]:
            cur = cur / part
            if os.path.lexists(cur) and (is_reparse_or_symlink(cur) or not cur.is_dir()):
                self._move_aside(cur)  # worker replaced a frozen directory by a file / link
            if not os.path.lexists(cur):
                cur.mkdir()
                self._created_dirs.append(cur)

    def apply(self) -> None:
        try:
            for rel in self.hide:
                p = resolve_inside(self.work_dir, rel)
                if p is not None and os.path.lexists(p):
                    self._move_aside(p)
            for rel in self.overlay:
                target = self.work_dir.joinpath(*rel.split("/"))
                frozen_src = resolve_inside(self.files_dir, rel)
                if frozen_src is None or not frozen_src.is_file():
                    self.errors.append(f"{rel}: frozen copy missing")
                    continue
                self._ensure_real_parents(target)
                if os.path.lexists(target):
                    self._move_aside(target)
                shutil.copy2(frozen_src, target)
                self._placed.append(target)
        except _OverlayAbortError:
            return

    def restore(self) -> None:
        for target in reversed(self._placed):
            try:
                if os.path.lexists(target):
                    remove_entry(target)
            except OSError as exc:
                self.errors.append(f"{target}: {exc}")
        for d in reversed(self._created_dirs):
            try:
                if os.path.lexists(d):
                    remove_entry(d)  # only dirs WE created (frozen copies / check artifacts inside)
            except OSError as exc:
                self.errors.append(f"{d}: {exc}")
        for kind, original, payload in reversed(self._moved):
            try:
                if os.path.lexists(original):
                    remove_entry(original)
                original.parent.mkdir(parents=True, exist_ok=True)
                if kind == "moved_file":
                    _move(payload, original)
                elif kind == "moved_link":
                    os.replace(payload, original)
                elif kind == "junction" and sys.platform == "win32":
                    import _winapi

                    _winapi.CreateJunction(str(payload), str(original))
                elif kind == "symlink":
                    os.symlink(str(payload), original)
            except OSError as exc:
                self.errors.append(f"restore {original}: {exc}")
        if self._backup_root is not None:
            shutil.rmtree(self._backup_root, ignore_errors=True)


# ── Check mode resolution & effective check merging ─────────────────────────

_NON_RED_EXIT_CODES = frozenset({0, 2, 3, 4, 5, TIMEOUT_EXIT_CODE})
_RED_TO_GREEN_MARKER = " [red_to_green requires failing baseline]"
_BASE_REPLAY_REJECT_MARKER = " [base test-patch replay did not fail cleanly]"
_CANDIDATE_ADDED_TEST_MARKER = " [candidate failed with added regression test]"

# A crashed setup/collection/import is never a clean red: it proves nothing about the candidate.
_CRASH_MARKERS = (
    "syntaxerror",
    "indentationerror",
    "taberror",
    "modulenotfounderror",
    "importerror",
    "filenotfounderror",
    "no module named",
    "cannot find module",
    "command not found",
    "error: could not compile",
    "error collecting",
    "usage: pytest",
    "unrecognized arguments:",
)
# `ERROR <nodeid>` is a fixture/setup/collection crash, never an individual assertion failure.
# Only an explicit `FAILED <nodeid>` line may waive crash/launch diagnostics.
_FAILED_NODEID_RE = re.compile(r"^\s*FAILED\s+\S+::\S+", re.MULTILINE)
_ERROR_LINE_RE = re.compile(r"^\s*ERROR\s+", re.MULTILINE)
def _has_individual_test_failure(out: str) -> bool:
    """True only for an explicit `FAILED <nodeid>` line from a test runner.

    `ERROR <nodeid>` is a fixture/setup/collection crash: a node id alone never makes it an
    individual assertion failure, so it must not waive crash diagnostics.
    """
    return _FAILED_NODEID_RE.search(out) is not None


def is_clean_red_exit(rc: int, out: str, *, cmd: str = "") -> bool:
    """Return True iff `rc`/`out` represents a genuine test/assertion failure (never pass/infra/launch).

    Syntax/import/collection/missing-tool crashes are rejected UNLESS at least one individual test case
    failed (`FAILED <nodeid>`). `ERROR <nodeid>` is a fixture/setup error, so an output with an ERROR
    line and no FAILED nodeid is never a clean red. `cmd` is optional and keyword-only so existing
    two-argument callers keep working.
    """
    _ = cmd  # accepted for command-aware diagnostics; classification stays rc/output driven
    if rc in _NON_RED_EXIT_CODES or is_launch_failure(rc, out):
        return False
    text = _strip_ansi(out)
    lowered = text.casefold()
    has_failed_case = _has_individual_test_failure(text)
    if _ERROR_LINE_RE.search(text) is not None and not has_failed_case:
        return False
    if any(marker in lowered for marker in _CRASH_MARKERS) and not has_failed_case:
        return False
    return True


def _matching_test_patch_files(changed_files: Sequence[str], contract: ProjectContract) -> list[str]:
    patterns = list(contract.verification.regression_test_paths)
    matched: list[str] = []
    for raw in changed_files:
        rel = _normalize_rel(str(raw))
        if not rel or rel.startswith("../"):
            continue
        if any(_pattern_matches(rel, pattern) for pattern in patterns) and rel not in matched:
            matched.append(rel)
    return matched


def _env_lookup(env: Mapping[str, str], name: str) -> str:
    """Case-insensitive env lookup (Windows PATH/PYTHONPATH key casing is caller-dependent)."""
    if name in env:
        return env[name]
    if _IS_WINDOWS:
        folded = name.casefold()
        for key, value in env.items():
            if key.casefold() == folded:
                return value
    return ""


def _replay_env(
    *,
    work_dir: Path,
    project_root: Path,
    tree: Path,
    extra_env: dict[str, str] | None,
) -> dict[str, str]:
    """Environment for the base-tree replay: repo venv for tooling, base tree for imports.

    The candidate repo's `.venv` is preserved (`VIRTUAL_ENV` / `UV_PROJECT_ENVIRONMENT` / `PATH`) so
    `pytest` and `uv run` launch without a cold download, but `PYTHONPATH` is forced to the extracted
    `base_commit` tree. Otherwise an editable install (`.pth` finder) in that venv still points at
    `work_dir/src` and the replay would import the FIXED candidate code instead of the old code.

    `UV_NO_SYNC=1` is ALWAYS set: `uv run` otherwise syncs `UV_PROJECT_ENVIRONMENT` in place, writing
    an editable `.pth` for the throw-away temp tree that `finally` deletes, corrupting the warm
    worktree/live-repo `.venv`. A `.venv` that is a symlink or Windows reparse point/junction is
    rejected outright so the replay can never write through a link into the real environment.
    """
    env: dict[str, str] = dict(extra_env or {})
    _set_env_ci(env, {"UV_NO_SYNC": "1"})
    venv_root = next(
        (
            root
            for root in (work_dir / ".venv", project_root / ".venv")
            if root.is_dir() and not is_reparse_or_symlink(root)
        ),
        None,
    )
    if venv_root is not None:
        venv_bin = venv_root / ("Scripts" if _IS_WINDOWS else "bin")
        _set_env_ci(env, {"VIRTUAL_ENV": str(venv_root), "UV_PROJECT_ENVIRONMENT": str(venv_root)})
        if venv_bin.is_dir():
            current_path = _env_lookup(env, "PATH") or os.environ.get("PATH", "")
            entries = [str(venv_bin)]
            entries.extend(entry for entry in current_path.split(os.pathsep) if entry.strip())
            _set_env_ci(env, {"PATH": os.pathsep.join(dict.fromkeys(entries))})
    tree_src = tree / "src"
    import_roots = [str(tree_src), str(tree)] if tree_src.is_dir() else [str(tree)]
    import_roots.extend(
        entry for entry in _env_lookup(env, "PYTHONPATH").split(os.pathsep) if entry
    )
    _set_env_ci(env, {"PYTHONPATH": os.pathsep.join(dict.fromkeys(import_roots))})
    return env


def _extract_base_tree_safely(tar: tarfile.TarFile, tree: Path) -> None:
    """Extract a `git archive` tar member-by-member without ever following a link out of `tree`.

    `TarFile.extractall(filter="data")` raises on repos with tracked escaping/absolute symlinks and
    aborts the WHOLE archive, which used to turn a red-replay into "failed to extract base tree".
    Unsafe links are skipped; safe members are still extracted so the replay remains meaningful.
    """
    for member in tar.getmembers():
        normalized = posixpath.normpath(member.name.replace("\\", "/"))
        if normalized in ("", ".") or normalized.startswith("/") or normalized.startswith("../"):
            continue
        target = resolve_inside(tree, normalized)
        if target is None:
            continue
        if member.isdir():
            if os.path.lexists(target) and (is_reparse_or_symlink(target) or not target.is_dir()):
                remove_entry(target)
            target.mkdir(parents=True, exist_ok=True)
            continue
        if member.issym():
            link = member.linkname.replace("\\", "/")
            if link.startswith("/") or re.match(r"^[A-Za-z]:", link):
                continue
            resolved = posixpath.normpath(posixpath.join(posixpath.dirname(normalized), link))
            if resolved in ("", ".", "..") or resolved.startswith("../") or resolved.startswith("/"):
                continue
            if os.path.lexists(target):
                remove_entry(target)
            target.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.symlink(link, target)
            except OSError:
                continue  # Windows without symlink privilege: omit the link, never abort the replay
            continue
        if member.islnk():
            linked = posixpath.normpath(member.linkname.replace("\\", "/"))
            source = resolve_inside(tree, linked) if linked and not linked.startswith("/") else None
            if source is None or not source.is_file() or is_reparse_or_symlink(source):
                continue
            if os.path.lexists(target):
                remove_entry(target)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, target)
            continue
        if not member.isfile():
            continue  # device / FIFO / socket entries are never needed for a test replay
        stream = tar.extractfile(member)
        if stream is None:
            continue
        if os.path.lexists(target) and (is_reparse_or_symlink(target) or target.is_dir()):
            remove_entry(target)
        target.parent.mkdir(parents=True, exist_ok=True)
        with stream, target.open("wb") as handle:
            shutil.copyfileobj(stream, handle)
        try:
            os.chmod(target, member.mode & 0o777)
        except OSError:
            pass


def replay_test_patch_on_base(
    *,
    ac: AcceptanceCriterion,
    work_dir: Path,
    project_root: Path,
    base_commit: str,
    contract: ProjectContract,
    changed_files: Sequence[str],
    extra_env: dict[str, str] | None = None,
    failed_case_ids: list[str] | None = None,
    deadline: float | None = None,
    cancel: threading.Event | None = None,
) -> tuple[bool, int | None, str]:
    """Replay ONLY the changed regression tests on a clean tree extracted at `base_commit`.

    Production edits are never copied onto the base tree: the replay must demonstrate that the new
    tests are genuinely red for the OLD code. Returns `(clean_red, rc, output)`; no matching test
    files is a clean rejection with `rc=None` and an explanatory reason.
    """
    matched = _matching_test_patch_files(changed_files, contract)
    if not matched:
        return False, None, "no test files changed for base replay"
    command = (ac.check or "").strip()
    if not command:
        return False, None, "no check command for base replay"
    tmp_root = Path(tempfile.mkdtemp(prefix="oh-bros-base-replay-"))
    try:
        archive = tmp_root / "base.tar"
        tree = tmp_root / "tree"
        tree.mkdir()
        try:
            remaining = check_remaining(deadline, cancel, 120.0)
            if remaining <= 0:
                return False, TIMEOUT_EXIT_CODE, "Base replay cancelled or deadline expired"
            archived = _run_git(
                project_root, ["archive", "--format=tar", "-o", str(archive), base_commit], timeout=remaining
            )
        except subprocess.TimeoutExpired as exc:
            return False, TIMEOUT_EXIT_CODE, str(exc)
        except (OSError, subprocess.SubprocessError) as exc:
            return False, None, f"git archive failed for base commit: {exc}"
        if archived.returncode != 0 or not archive.is_file():
            detail = (archived.stderr or archived.stdout).strip()[:300] or f"exit {archived.returncode}"
            return False, None, f"git archive failed for base commit: {detail}"
        try:
            with tarfile.open(archive, "r:") as tar:
                _extract_base_tree_safely(tar, tree)
        except (tarfile.TarError, OSError) as exc:
            return False, None, f"failed to extract base tree: {exc}"
        for rel in matched:
            source = resolve_inside(work_dir, rel)
            target = resolve_inside(tree, rel)
            if source is None or target is None:
                continue
            if not source.is_file() or is_reparse_or_symlink(source):
                if os.path.lexists(target):
                    remove_entry(target)
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            if os.path.lexists(target) and (is_reparse_or_symlink(target) or target.is_dir()):
                remove_entry(target)
            shutil.copy2(source, target)
        rc, out, failed_cases = run_trusted_check_command(
            command,
            cwd=tree,
            deadline=deadline, cancel=cancel,
            project_root=project_root,
            env_allowlist=contract.verification.env_allowlist,
            pytest_passed_cases=set() if is_pytest_command(command) else None,
            extra_env=_replay_env(
                work_dir=work_dir, project_root=project_root, tree=tree, extra_env=extra_env
            ),
        )
        if failed_case_ids is not None:
            failed_case_ids.extend(failed_cases)
        return is_clean_red_exit(rc, out, cmd=command), rc, out
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)


def merge_effective_checks(
    brief_checks: list[AcceptanceCriterion],
    contract: ProjectContract,
    *,
    scope_paths: list[str] | None = None,
    include_project_checks: bool = True,
    allow_frozen_path_updates: Sequence[str] | None = None,
) -> tuple[list[AcceptanceCriterion], list[str]]:
    """Merge brief checks with project `frozen_checks` and overlapping `path_gates`.

    Identical IDs deduplicate ONLY when stripped `cmd` and resolved `CheckMode` match (unioning
    `frozen_paths`) and any explicit non-None `kind` values agree. Any same-ID command/empty-command,
    resolved-mode or `kind` conflict raises `ValueError(f"project_check_id_conflict: {id}")`.
    Pass the same updates to freeze_test_paths or verify_with_frozen_overlay for partial glob exclusions.
    """
    if not include_project_checks:
        return list(brief_checks), []

    merged: list[AcceptanceCriterion] = []
    seen: dict[str, tuple[int, str, CheckMode, bool]] = {}
    frozen_paths: list[str] = []
    seen_frozen: set[str] = set()
    allowed = _update_patterns(allow_frozen_path_updates)

    def _add_frozen(paths: list[str]) -> None:
        for fp in paths:
            if fp not in seen_frozen and not _fully_allowed(fp, allowed):
                seen_frozen.add(fp)
                frozen_paths.append(fp)

    def _register(ac: AcceptanceCriterion, *, is_project: bool) -> None:
        cmd = (ac.check or "").strip()
        mode = resolve_check_mode(ac.id, ac.mode)
        existing = seen.get(ac.id)
        if existing is not None:
            idx, prev_cmd, prev_mode, prev_is_project = existing
            if is_project or prev_is_project:
                if not cmd or not prev_cmd or cmd != prev_cmd or mode != prev_mode:
                    raise ValueError(f"project_check_id_conflict: {ac.id}")
            elif cmd != prev_cmd or mode != prev_mode:
                raise ValueError(f"project_check_id_conflict: {ac.id}")
            existing_kind = merged[idx].kind
            if existing_kind is not None and ac.kind is not None and existing_kind != ac.kind:
                raise ValueError(f"project_check_id_conflict: {ac.id}")
            updates: dict[str, Any] = {}
            if merged[idx].mode is None and ac.mode is not None:
                updates["mode"] = ac.mode
            if existing_kind is None and ac.kind is not None:
                updates["kind"] = ac.kind
            if updates:
                merged[idx] = merged[idx].model_copy(update=updates)
            if is_project and not prev_is_project:
                seen[ac.id] = (idx, prev_cmd, prev_mode, True)
            return
        seen[ac.id] = (len(merged), cmd, mode, is_project)
        merged.append(ac)

    for ac in brief_checks:
        _register(ac, is_project=False)

    for fc in contract.verification.frozen_checks:
        _register(
            AcceptanceCriterion(id=fc.id, text=fc.id, check=fc.cmd, mode=fc.mode, kind=fc.kind),
            is_project=True,
        )
        _add_frozen(fc.frozen_paths)

    if scope_paths is not None:
        for gate in contract.verification.path_gates:
            if scopes_overlap(gate.paths, scope_paths):
                _register(
                    AcceptanceCriterion(
                        id=gate.id, text=gate.id, check=gate.cmd, mode=gate.mode, kind=gate.kind
                    ),
                    is_project=True,
                )
                _add_frozen(gate.frozen_paths)

    return merged, frozen_paths


# ── Hybrid affected-test selection ──────────────────────────────────────────


def _module_name(rel: str) -> str:
    parts = rel.split("/")
    last = parts[-1]
    folded_last = _fold(last)
    if folded_last == "__init__.py":
        parts = parts[:-1]
    elif folded_last.endswith(".py"):
        parts[-1] = last[:-3]
    return ".".join(part for part in parts if part)


def _module_aliases(rel: str) -> set[str]:
    """Dotted names a source file can be imported as.

    `src/` layout packages are importable as both `src.pkg.mod` (filesystem path) and `pkg.mod`
    (the installed/`sys.path` view), so tests importing the latter must still map back to the file.
    On Windows both the `src/` prefix and the `.py` suffix are case-insensitive.
    """
    names: set[str] = set()
    rel = rel.replace("\\", "/")
    direct = _module_name(rel)
    if direct:
        names.add(direct)
    src_len = len("src/")
    has_src_prefix = (
        rel[:src_len].casefold() == "src/" if _IS_WINDOWS else rel.startswith("src/")
    )
    if has_src_prefix:
        stripped = _module_name(rel[src_len:])
        if stripped:
            names.add(stripped)
    return names


def _is_test_module(rel: str) -> bool:
    normalized = _normalize_rel(rel)
    if _IS_WINDOWS:
        normalized = normalized.casefold()
    return _is_python_path(normalized) and normalized.startswith(_AFFECTED_TEST_ROOTS)


def _add_import_with_prefixes(targets: set[str], name: str) -> None:
    """Record a dotted import plus every package prefix (`a`, `a.b`, `a.b.c`).

    A test that imports `a.b.c` must be selected when `a/__init__.py` or `a/b/__init__.py` changes,
    not only when the leaf module changes.
    """
    parts = [part for part in name.split(".") if part]
    for index in range(1, len(parts) + 1):
        targets.add(".".join(parts[:index]))


def _parse_import_targets(rel: str, source: str) -> set[str]:
    """Return candidate dotted module names imported by the file at `rel` (relative imports resolved)."""
    try:
        tree = ast.parse(source, filename=rel)
    except (SyntaxError, ValueError):
        return set()
    module = _module_name(rel)
    is_package = _fold(rel).endswith("__init__.py")
    package_parts = module.split(".") if module else []
    if not is_package and package_parts:
        package_parts = package_parts[:-1]
    targets: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                _add_import_with_prefixes(targets, alias.name)
        elif isinstance(node, ast.ImportFrom):
            base_parts = list(package_parts)
            if node.level:
                drop = node.level - 1
                if drop > len(base_parts):
                    continue
                base_parts = base_parts[: len(base_parts) - drop]
                if node.module:
                    base = ".".join([*base_parts, node.module]) if base_parts else node.module
                else:
                    base = ".".join(base_parts)
            else:
                base = node.module or ""
            if not base:
                continue
            _add_import_with_prefixes(targets, base)
            for alias in node.names:
                if alias.name != "*":
                    _add_import_with_prefixes(targets, f"{base}.{alias.name}")
    return targets


def _build_import_graph(project_root: Path) -> tuple[set[str], dict[str, set[str]]]:
    """Map repo Python modules to importers (`imported file -> importing files`)."""
    module_files: dict[str, set[str]] = {}
    rels: list[str] = []
    for rel in _walk_files(project_root):
        if not _is_python_path(rel):
            continue
        rels.append(rel)
        for alias in _module_aliases(rel):
            module_files.setdefault(_module_lookup_key(alias), set()).add(rel)
    importers: dict[str, set[str]] = {}
    for rel in rels:
        full = project_root.joinpath(*rel.split("/"))
        try:
            source = full.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        for target in _parse_import_targets(rel, source):
            for imported in module_files.get(_module_lookup_key(target), ()):
                if _lookup_key(imported) != _lookup_key(rel):
                    importers.setdefault(_lookup_key(imported), set()).add(rel)
    return set(rels), importers


def _static_affected_tests(project_root: Path, changed_files: Sequence[str]) -> list[str]:
    rels, importers = _build_import_graph(project_root)
    rel_by_key = {_lookup_key(rel): rel for rel in rels}
    normalized_changed = [_normalize_rel(path) for path in changed_files]
    changed_py: list[str] = []
    hits: set[str] = set()
    for rel in normalized_changed:
        key = _lookup_key(rel)
        if key not in rel_by_key:
            continue
        real = rel_by_key[key]
        changed_py.append(real)
        if _is_test_module(real):
            hits.add(real)
    frontier = {_lookup_key(rel) for rel in changed_py}
    visited = set(frontier)
    for _depth in range(_MAX_AFFECTED_IMPORT_DEPTH):
        next_frontier: set[str] = set()
        for rel_key in frontier:
            for importer in importers.get(rel_key, ()):
                importer_key = _lookup_key(importer)
                if importer_key in visited:
                    continue
                visited.add(importer_key)
                next_frontier.add(importer_key)
                if _is_test_module(importer):
                    hits.add(rel_by_key.get(importer_key, importer))
        frontier = next_frontier
        if not frontier:
            break
    return sorted(hits)


def select_affected_tests(
    *,
    project_root: Path,
    changed_files: Sequence[str],
    diff_text: str = "",
    coverage_context_map: Mapping[str, Sequence[str]] | None = None,
    quarantined_paths: Sequence[str] = (),
) -> AffectedTestsPlan:
    """Pick a fail-high affected-test subset from coverage context and AST reverse imports."""
    reasons = detect_force_full_triggers(
        changed_files=changed_files,
        diff_text=diff_text,
        quarantined_paths=quarantined_paths,
        project_root=project_root,
    )
    if reasons:
        return AffectedTestsPlan(mode="full", force_full_reasons=reasons)

    normalized = [_normalize_rel(path) for path in changed_files]
    coverage_hits: set[str] = set()
    if coverage_context_map:
        coverage_map: dict[str, list[str]] = {}
        for key, tests in coverage_context_map.items():
            if not str(key).strip():
                continue
            canonical = _lookup_key(str(key))
            if not canonical:
                continue
            bucket = coverage_map.setdefault(canonical, [])
            for test in tests:
                clean = _normalize_rel(str(test))
                if clean:
                    bucket.append(clean)
        for rel in normalized:
            for test in coverage_map.get(_lookup_key(rel), ()):
                clean = _normalize_rel(str(test))
                if clean:
                    coverage_hits.add(clean)
    static_hits = set(_static_affected_tests(project_root, normalized))
    # Only direct test files that still exist as real regular files inside the tree may constrain a
    # heuristic subset: a symlink or deleted path must never suppress the full-suite fallback.
    existing_files = _walk_files(project_root)
    existing_by_key = {_lookup_key(rel): rel for rel in existing_files}

    def _existing(rel: str) -> str | None:
        return existing_by_key.get(_lookup_key(rel))

    coverage_hits = {real for test in coverage_hits if (real := _existing(test)) is not None}
    static_hits = {real for test in static_hits if (real := _existing(test)) is not None}
    selected = sorted(coverage_hits | static_hits)
    if not selected:
        return AffectedTestsPlan(mode="full", force_full_reasons=["no_affected_tests_mapped"])
    return AffectedTestsPlan(
        mode="affected",
        selected_tests=selected,
        coverage_hits=sorted(coverage_hits),
        static_hits=sorted(static_hits),
    )


# ── Shadow full-suite falsification guard ────────────────────────────────────

_QUARANTINE_THREAD_LOCK = threading.Lock()


def _read_quarantine_store(quarantine_store: Path) -> tuple[list[str], bool]:
    """Return `(paths, corrupt)`. Missing store => empty/healthy; unreadable/invalid => corrupt."""
    if not quarantine_store.exists():
        return [], False
    try:
        data: Any = json.loads(quarantine_store.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return [], True
    # Strict schema: `{}`, `[null]`, a missing `paths` key or non-string entries are all corrupt.
    # Treating them as an empty healthy set would silently disable quarantined-path force-full mode.
    if not isinstance(data, dict) or "paths" not in data:
        return [], True
    raw_paths = data.get("paths")
    if not isinstance(raw_paths, list):
        return [], True
    paths: set[str] = set()
    for item in raw_paths:
        if not isinstance(item, str) or not item.strip():
            return [], True
        clean = _normalize_rel(item)
        if clean:
            paths.add(clean)
    return sorted(paths), False


@contextmanager
def _quarantine_lock(quarantine_store: Path) -> Iterator[None]:
    """Serialize quarantine read-merge-write across threads and processes (sidecar byte lock)."""
    lock_path = quarantine_store.with_name(quarantine_store.name + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with _QUARANTINE_THREAD_LOCK, lock_path.open("a+b") as lock_file:
        lock_file.seek(0)
        if sys.platform == "win32":
            import msvcrt

            def acquire() -> None:
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            def acquire() -> None:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

        deadline = time.monotonic() + 30.0
        while True:
            try:
                acquire()
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.01)
        yield  # closing the sidecar releases the OS lock on both platforms


def load_quarantined_paths(quarantine_store: Path) -> list[str]:
    """Read the durable quarantine set; unreadable/corrupt stores fail closed via a sentinel."""
    with _quarantine_lock(quarantine_store):
        paths, corrupt = _read_quarantine_store(quarantine_store)
    if corrupt:
        return [*paths, QUARANTINE_CORRUPT_SENTINEL]
    return paths


def record_shadow_comparison(
    *,
    changed_files: Sequence[str],
    affected_failed: Sequence[str],
    full_failed: Sequence[str],
    ledger: Any | None = None,
    run_id: str = "",
    task_id: str = "",
    quarantine_store: Path | None = None,
) -> ShadowComparisonResult:
    """Compare affected vs full-suite failures and durably quarantine paths on a missed case."""
    missed_cases = sorted(set(full_failed) - set(affected_failed))
    normalized_changed = sorted({_normalize_rel(path) for path in changed_files if _normalize_rel(path)})
    result = ShadowComparisonResult(
        miss_detected=bool(missed_cases),
        missed_cases=missed_cases,
        affected_failed=sorted(set(affected_failed)),
        full_failed=sorted(set(full_failed)),
    )
    if not missed_cases:
        return result
    if quarantine_store is not None:
        with _quarantine_lock(quarantine_store):
            existing, corrupt = _read_quarantine_store(quarantine_store)
            result.quarantine_corrupt = corrupt
            writable = True
            if corrupt:
                # Back up the corrupt bytes FIRST (copy, never rename), then atomically replace the
                # store with a valid `{"corrupt": true, "paths": [...]}` document.  Renaming first
                # leaves an observable empty-file gap where affected-only mode could look healthy.
                backup = quarantine_store.with_name(
                    f"{quarantine_store.name}.corrupt-{time.time_ns()}"
                )
                try:
                    backup.write_bytes(quarantine_store.read_bytes())
                    result.quarantine_backup = str(backup)
                    existing = []
                except OSError:
                    writable = False
            quarantined = set(existing) | set(normalized_changed)
            if corrupt:
                quarantined.add(QUARANTINE_CORRUPT_SENTINEL)
            if writable:
                payload: dict[str, Any] = {"paths": sorted(quarantined)}
                if corrupt:
                    payload["corrupt"] = True
                write_text_atomic(
                    quarantine_store,
                    json.dumps(payload, indent=2, ensure_ascii=False) + "\n",
                )
            result.quarantined_paths = sorted(quarantined)
    else:
        result.quarantined_paths = normalized_changed
    if ledger is not None:
        shadow_check = VerificationCheckResult.model_construct(
            id="shadow_miss",
            cmd="shadow_guard",
            exit_code=1,
            passed=False,
            excerpt="",
            mode="shadow_guard",
            baseline_exit_code=None,
            duration_s=0.0,
        )
        ledger.record_check_runs(run_id, task_id, 0, [shadow_check])
    return result


# ── Warm dmypy daemon with transparent mypy fallback ─────────────────────────


def build_dmypy_command(
    targets: Sequence[str], *, cache_dir: Path, status_file: Path, platform: str | None = None
) -> list[str]:
    options = ["--cache-dir", str(cache_dir)]
    if platform:
        options.extend(["--platform", platform])
    return ["dmypy", "--status-file", str(status_file), "run", "--", *options, *targets]


def _default_typecheck_runner(command: list[str], *, cwd: Path) -> tuple[int, str]:
    completed = subprocess.run(
        command, cwd=cwd, capture_output=True, text=True, timeout=1800, check=False
    )
    output = (completed.stdout or "") + (completed.stderr or "")
    return int(completed.returncode), output


def run_typecheck_with_dmypy_fallback(
    *,
    targets: Sequence[str],
    cwd: Path,
    cache_dir: Path,
    status_file: Path,
    platform: str | None = None,
    dmypy_runner: Any | None = None,
    mypy_runner: Any | None = None,
) -> tuple[int, str, bool]:
    """Run the warm `dmypy` daemon, falling back to a cold `mypy` run on any daemon failure."""
    mypy_options = ["--cache-dir", str(cache_dir)]
    if platform:
        mypy_options.extend(["--platform", platform])
    mypy_command = ["mypy", *mypy_options, *targets]
    dmypy_command = build_dmypy_command(
        targets, cache_dir=cache_dir, status_file=status_file, platform=platform
    )

    def run_mypy() -> tuple[int, str, bool]:
        runner = mypy_runner or (lambda cmd: _default_typecheck_runner(cmd, cwd=cwd))
        rc, output = runner(mypy_command)
        return int(rc), str(output), False

    daemon = dmypy_runner or (lambda cmd: _default_typecheck_runner(cmd, cwd=cwd))
    try:
        rc, output = daemon(dmypy_command)
    except (OSError, subprocess.TimeoutExpired):
        return run_mypy()
    rc, output = int(rc), str(output)
    lowered = output.casefold()
    # Only 0 (success) and 1 (type errors) are trustworthy dmypy results.  Any other exit code
    # (signals, 2, 3, Windows error codes, ...) means the daemon failed and must fall back cleanly.
    if rc not in (0, 1) or any(marker in lowered for marker in _DMYPY_DAEMON_CRASH_MARKERS):
        return run_mypy()
    return rc, output, True


# ── Verification ────────────────────────────────────────────────────────────


@dataclass
class _CheckExecution:
    result: VerificationCheckResult
    preexisting: list[str]
    new_fails: list[str]
    pytest_passed_cases: set[str] | None = None
    missing_test: str = ""
    raw: dict[str, Any] = field(default_factory=dict)


def _resource_bucket(cmd: str) -> str:
    if re.search(r"(?i)fixed[-_]port|--port\b|localhost:\d|127\.0\.0\.1:\d", cmd):
        return "fixed_port"
    if re.search(r"(?i)exclusive[-_]db|--database\b|\.sqlite\b", cmd):
        return "exclusive_db"
    if is_pytest_command(cmd):
        return "heavy_pytest"
    return "static" if _command_is_static(_effective_command_tokens(cmd)) else "exclusive_db"


def _execution_plan(
    logical: Sequence[LogicalCheck], cwd: Path, env: dict[str, str], binding: str, sharing: bool,
    required: Mapping[str, Sequence[str]], slot: Path,
) -> tuple[list[PhysicalExecution], set[str]]:
    inputs = {}
    isolated = set()
    for c in logical:
        argv = tuple(t for t, _, _ in _tokenize_command_spans(c.cmd))
        exe = shutil.which(argv[0], path=_env_lookup(env, "PATH")) if argv else None
        _, safe = build_pytest_slot_env(c.cmd, slot, env, cwd=cwd)
        static = re.fullmatch(r"(?:uv run (?:--frozen |--extra dev )*)?(?:python -m )?(?:ruff check|mypy)(?: (?!-)[\w./\\:-]+)*", c.cmd)
        # Unknown extensions and output-producing options cannot be assumed read-only.
        opts = (*argv, *_env_lookup(env, "PYTEST_ADDOPTS").split())
        safe = safe and all(not arg.startswith("-") or re.fullmatch(
            r"-(?:[qvxskmp]+|r\w+|-frozen|-locked|-extra(?:=dev)?|-quiet|-verbose|-no-header|-disable-warnings|-tb=\w+|-color=\w+)", arg
        ) for arg in opts)
        if exe and (safe or static):
            isolated.add(c.logical_id)
        known = c.logical_id in isolated and _resource_bucket(c.cmd) in {"heavy_pytest", "static"}
        inputs[c.logical_id] = ExecutionInputs(
            argv, exe or "", str(build_shell_invocation(c.cmd)), deterministic=known, shareable=known,
            side_effects=not known, require_cases=c.logical_id in required,
        )
    return plan_physical_executions(
        logical, binding_sha256=binding, cwd=cwd, env_digest=_sha256(json.dumps(env, sort_keys=True).encode()),
        overlay_phase="frozen", sharing_enabled=sharing, inputs=inputs,
    ), isolated


def _execute_check(
    ac: AcceptanceCriterion,
    *,
    work_dir: Path,
    project_root: Path,
    contract: ProjectContract,
    base_info: dict[str, object] | None,
    extra_env: dict[str, str] | None,
    require_cases: bool = False,
    pytest_session: dict[str, Any] | None = None,
    physical: PhysicalExecution | None = None,
    scheduler: ResourceScheduler | None = None,
    slot: Path | None = None,
    deadline: float | None = None,
    cancel: threading.Event | None = None,
) -> _CheckExecution:
    assert ac.check is not None
    eff_mode = resolve_check_mode(ac.id, ac.mode)
    raw_rc = base_info.get("exit_code") if base_info else None
    base_rc: int | None = raw_rc if isinstance(raw_rc, int) and not isinstance(raw_rc, bool) else None
    track_cases = require_cases or (physical.require_cases if physical else eff_mode == "red_to_green" and is_pytest_command(ac.check))
    passed_cases: set[str] | None = set() if track_cases else None
    check_start = time.monotonic()
    differential = physical.pytest_differential if physical else eff_mode == "no_regression" and is_pytest_command(ac.check)
    lease = scheduler.acquire(_resource_bucket(ac.check), timeout_s=check_remaining(deadline, cancel, 600)) if scheduler else nullcontext()
    serial = physical and slot is None and is_pytest_command(ac.check)
    options: dict[str, Any] = {"slot_cache_dir": slot} if slot else {}
    if pytest_session is not None:
        options["pytest_session"] = pytest_session
    with lease, (_baseline_lock(resolve_paths().data_dir / "workspace_locks" / "pytest-serial.sqlite",
                                timeout_s=check_remaining(deadline, cancel, 600)) if serial else nullcontext()):
        rc, out, failed_cases = run_trusted_check_command(
            ac.check, deadline=deadline, cancel=cancel,
            timeout_s=None if deadline is None else max(0.0, deadline - check_start),
            cwd=work_dir, project_root=project_root, env_allowlist=contract.verification.env_allowlist,
            extra_env=extra_env, pytest_passed_cases=passed_cases, pytest_differential=differential,
            **options,
        )
    check_duration_s = round(max(0.0, time.monotonic() - check_start), 4)
    raw_failed = base_info.get("failed_cases", []) if base_info else []
    preexisting = [str(p) for p in raw_failed] if isinstance(raw_failed, (list, tuple, set)) else []
    new_fails = [c for c in failed_cases if c not in preexisting]

    excerpt = out[-300:]
    kind = classify_check_kind(ac.check, explicit_kind=ac.kind, excerpt=out)
    if eff_mode == "must_pass":
        passed = rc == 0
    elif eff_mode == "expect_red":
        passed = is_clean_red_exit(rc, out)
    elif eff_mode == "red_to_green":
        base_out = str(base_info.get("excerpt") or "") if base_info is not None else ""
        base_is_red = (
            base_info is not None
            and base_rc is not None
            and is_clean_red_exit(base_rc, base_out)
        )
        if rc == 0 and base_is_red:
            passed = True
        else:
            passed = False
            excerpt = f"{excerpt}{_RED_TO_GREEN_MARKER}"
    else:  # "no_regression"
        if rc == 0:
            passed = True
        elif (
            base_info is not None
            and base_rc is not None
            and base_rc == rc
            and rc != TIMEOUT_EXIT_CODE
            and TIMEOUT_CASE not in failed_cases
            and TIMEOUT_CASE not in preexisting
            and not is_launch_failure(rc, out)
            and preexisting
            and failed_cases
            and not new_fails
        ):
            passed = True  # still red, but only with failures that were already red at baseline
        else:
            passed = False
    if kind == "vacuous":
        # A no-op / exit-masked check can never be green evidence, whatever its (masked) exit code.
        passed = False
        excerpt = f"{excerpt} [vacuous check rejected]"

    missing_test = ""
    if rc == 4 and (missing := re.search(r"file or directory not found: ([^\r\n]+)", _strip_ansi(out))):
        path = Path(missing[1].strip().split("::")[0])
        missing_test = _lookup_key(_normalize_rel(str(path.relative_to(work_dir) if path.is_relative_to(work_dir) else path)))
    return _CheckExecution(
        result=VerificationCheckResult(
            id=ac.id,
            cmd=ac.check,
            exit_code=rc,
            passed=passed,
            excerpt=excerpt,
            mode=eff_mode,
            baseline_exit_code=base_rc,
            duration_s=check_duration_s,
            kind=kind,
        ),
        preexisting=preexisting,
        new_fails=new_fails,
        pytest_passed_cases=passed_cases,
        missing_test=missing_test,
        raw=dict(exit_code=rc, output=out, failed_cases=failed_cases, passed_cases=passed_cases) if physical else {},
    )


def _make_check_slot_root(work_dir: Path) -> Path:
    """Create the parallel-check temp root outside `work_dir`, preferring short Windows paths.

    Git for Windows rejects an over-long `$GIT_DIR` under deep system TEMP paths; prefer a
    same-drive drive-root sibling (off C: when on D:) or the configured cache.
    """
    prefix = "c-" if _IS_WINDOWS else "oh-bros-checks-"
    system_tmp = str(tempfile.gettempdir())
    system_tmp_inside = is_path_within(Path(system_tmp), work_dir)
    candidates: list[Path] = []
    if _IS_WINDOWS:
        anchor = Path(os.path.abspath(work_dir)).anchor
        candidates = [Path(anchor) / ".oh-bros-tmp"] if anchor else []
        candidates.append(resolve_paths().cache_dir / "t")
    for parent in candidates:
        if is_path_within(parent, work_dir):
            continue
        if _IS_WINDOWS and not system_tmp_inside and len(str(parent)) >= len(system_tmp):
            continue
        try:
            parent.mkdir(parents=True, exist_ok=True)
            return Path(tempfile.mkdtemp(prefix=prefix, dir=str(parent)))
        except OSError:
            continue
    if not system_tmp_inside:
        return Path(tempfile.mkdtemp(prefix=prefix))
    # System TEMP lives inside the workspace: every fallback must stay outside `work_dir`, and a slot root is never created there.
    for parent in (
        resolve_paths().cache_dir / "t",
        Path(os.path.abspath(work_dir)).parent,
        Path.home() / ".oh-bros-tmp",
    ):
        if is_path_within(parent, work_dir):
            continue
        try:
            parent.mkdir(parents=True, exist_ok=True)
            return Path(tempfile.mkdtemp(prefix=prefix, dir=str(parent)))
        except OSError:
            continue
    raise RuntimeError("No writable check-slot temp root outside work_dir is available")


def _rerun_candidate_check(
    ac: AcceptanceCriterion,
    *,
    work_dir: Path,
    project_root: Path,
    contract: ProjectContract,
    base_info: dict[str, object] | None,
    extra_env: dict[str, str] | None,
    require_cases: bool,
    summary: VerificationSummary,
    physical: PhysicalExecution | None = None,
    scheduler: ResourceScheduler | None = None,
    deadline: float | None = None,
    cancel: threading.Event | None = None,
) -> _CheckExecution:
    """Run the original check with additions visible and restore all artifacts it creates."""
    state = capture_tree_state(work_dir)
    try:
        execution = _execute_check(
            ac, work_dir=work_dir, project_root=project_root, contract=contract, base_info=base_info,
            extra_env=extra_env, require_cases=require_cases,
            physical=physical, scheduler=scheduler,
            deadline=deadline, cancel=cancel,
        )
    finally:
        cleaned, unrestorable = restore_tree_state(state)
        summary.cleaned_artifacts.extend(rel for rel in cleaned if rel not in summary.cleaned_artifacts)
        summary.unrestored_artifacts.extend(unrestorable)
    summary.newly_failed_cases.extend(case for case in execution.new_fails if case not in summary.newly_failed_cases)
    return execution


def _require_passing_cases(execution: _CheckExecution, targets: Sequence[str]) -> None:
    """Neither a zero exit nor unrelated passes can prove a failed pytest case was fixed."""
    passed = execution.pytest_passed_cases or set()
    missing = sorted(set(targets) - passed)
    result = execution.result
    if not targets or missing:
        result.passed = False
        detail = ", ".join(missing)[:200] if targets else "missing baseline case IDs"
        result.excerpt += f" [regression cases not proven: {detail}]"
    else:
        result.red_case_ids = sorted(set(targets))


def verify_with_frozen_overlay(
    *,
    work_dir: Path,
    project_root: Path,
    checks: list[AcceptanceCriterion],
    contract: ProjectContract,
    freeze_dir: Path | None = None,
    allow_frozen_path_updates: Sequence[str] | None = None,
    baseline_map: dict[str, dict[str, object]] | None = None,
    extra_env: dict[str, str] | None = None,
    direct_workspace: bool = False,
    max_parallel_checks: int = 1,
    base_commit: str | None = None,
    task_profile: str | None = None,
    changed_files: Sequence[str] | None = None,
    required_passed_cases: Mapping[str, Sequence[str]] | None = None,
    logical_checks: Sequence[LogicalCheck] | None = None,
    sharing_enabled: bool = False,
    shareable_pytest_subsets: bool | None = None,
    release_full: bool = False,
    resource_scheduler_enabled: bool = False,
    binding_sha256: str = "",
    deadline: float | None = None,
    cancel: threading.Event | None = None,
) -> VerificationSummary:
    """Run acceptance checks with frozen tests overlaid on top of candidate code (anti-test-tampering).

    Differential pass (check failed but nothing new broke) requires ALL of: a trusted baseline entry with
    the same exit code, parsed failure ids, no new ids, and no timeout / launch failure on either side.
    When `direct_workspace=True` (non-Git read-only direct mode), skip whole-tree snapshots and in-place
    overlay mutations so the live `project_root` is never walked or modified.

    When `max_parallel_checks > 1`, independent checks run concurrently in isolated per-slot temp
    directories (never sharing temp/coverage files), while the frozen overlay and tree restoration remain
    strictly applied for the whole batch. `summary.checks` always preserves the exact input order.

    `base_commit` + `changed_files` enable single-task base-tree test-patch replay: a `red_to_green`
    check that is green on the candidate but not cleanly red at baseline is re-run on a clean
    `base_commit` tree with ONLY the changed regression tests copied in. Production edits are never
    replayed, so a new test that also passes on the old code is rejected. If added files were hidden,
    checks must also pass on the restored candidate. `required_passed_cases` binds integrated pytest
    checks to the actual failing cases witnessed during the worker's red-to-green verification.
    `task_profile` is accepted for callers that scope the replay by profile.
    """
    _ = task_profile  # accepted for profile-scoped callers; replay eligibility is evidence-driven
    summary = VerificationSummary()
    # An explicitly supplied frozen snapshot MUST be validated before the direct-workspace early
    # return: `direct_workspace=True` with an empty check list previously reported success even
    # when the caller's `freeze_dir` was missing or had a corrupt manifest.
    if freeze_dir is not None:
        if not freeze_dir.exists():
            summary.all_passed = False
            summary.diagnostics.append("Explicit frozen snapshot directory is missing")
            summary.checks.append(
                VerificationCheckResult(
                    id="frozen_snapshot",
                    cmd="frozen_snapshot",
                    exit_code=-1,
                    passed=False,
                    excerpt="Explicit frozen snapshot directory is missing",
                    mode="must_pass",
                )
            )
            return summary
        if _load_manifest(freeze_dir) is None:
            summary.all_passed = False
            summary.diagnostics.append("Corrupt or unreadable frozen manifest")
            summary.checks.append(
                VerificationCheckResult(
                    id="frozen_manifest",
                    cmd="frozen_manifest",
                    exit_code=-1,
                    passed=False,
                    excerpt="Corrupt or unreadable frozen manifest",
                    mode="must_pass",
                )
            )
            return summary
    planned = sharing_enabled or resource_scheduler_enabled
    logical = list(logical_checks or ()) if planned else []
    if planned and logical_checks is None and not any(ac.mode in ("expect_red", "red_to_green") for ac in checks):
        logical = build_logical_checks([("local", ac) for ac in checks], promote_red=False)
        if len({c.original_id for c in logical}) == len(logical):
            logical = [c.model_copy(update={"logical_id": c.original_id}) for c in logical]
    if logical:
        checks = [AcceptanceCriterion(id=c.logical_id, text=c.original_id, check=c.cmd, mode=c.resolved_mode,
                  kind=c.kind if c.kind in ("static", "behavioral") else None) for c in logical]
    if direct_workspace:
        runnable = [ac for ac in checks if ac.check and ac.check.strip()]
        if runnable:
            for ac in runnable:
                summary.checks.append(
                    VerificationCheckResult(
                        id=ac.id,
                        cmd=ac.check or "",
                        exit_code=-1,
                        passed=False,
                        excerpt=(
                            "Refused to execute shell check directly inside live non-Git project_root in "
                            "direct read-only mode (no isolation/rollback boundary)."
                        ),
                        mode=resolve_check_mode(ac.id, ac.mode),
                    )
                )
            summary.all_passed = False
        summary.sum_check_s = round(sum(c.duration_s for c in summary.checks), 4)
        return summary

    insp = _inspect_frozen_tree(work_dir, freeze_dir, allow_frozen_path_updates=allow_frozen_path_updates)
    if insp.manifest_missing:
        summary.all_passed = False
        summary.diagnostics.append("Explicit frozen snapshot directory is missing")
        summary.checks.append(
            VerificationCheckResult(
                id="frozen_snapshot",
                cmd="frozen_snapshot",
                exit_code=-1,
                passed=False,
                excerpt="Explicit frozen snapshot directory is missing",
                mode="must_pass",
            )
        )
        return summary
    if insp.manifest_corrupt:
        summary.all_passed = False
        summary.diagnostics.append("Corrupt or unreadable frozen manifest")
        summary.checks.append(
            VerificationCheckResult(
                id="frozen_manifest",
                cmd="frozen_manifest",
                exit_code=-1,
                passed=False,
                excerpt="Corrupt or unreadable frozen manifest",
                mode="must_pass",
            )
        )
        return summary
    tampered = sorted(
        insp.modified
        + [f"{rel} (deleted)" for rel in insp.deleted]
        + [f"{rel} (added)" for rel in insp.added_harness]
    )
    if tampered:
        summary.test_tampering_detected = True
        summary.tampered_files = tampered
    summary.hidden_added_files = list(insp.added)

    runnable = [ac for ac in checks if ac.check and ac.check.strip()]
    if runnable and check_remaining(deadline, cancel, 1.0) <= 0:
        summary.all_passed = False
        summary.checks = [
            VerificationCheckResult(
                id=ac.id, cmd=ac.check or "", exit_code=TIMEOUT_EXIT_CODE, passed=False,
                excerpt="Cancelled or deadline expired before overlay.", mode=resolve_check_mode(ac.id, ac.mode),
            ) for ac in runnable
        ]
        return summary
    tree_state = capture_tree_state(work_dir) if runnable else None
    overlay: _FrozenOverlay | None = None
    if freeze_dir is not None and insp.manifest is not None and (insp.changed or insp.deleted or insp.added):
        overlay = _FrozenOverlay(work_dir, freeze_dir, overlay=insp.changed + insp.deleted, hide=insp.added)
    slot_root: Path | None = None
    base_map = baseline_map or {}
    required = required_passed_cases or {}
    summary.cache_hits = {
        ac.id: bool((base_map.get(ac.id) or {}).get("cache_hit", False)) for ac in runnable
    }
    replay_base = base_commit.strip() if isinstance(base_commit, str) and base_commit.strip() else ""
    replay_files = [str(path) for path in changed_files] if changed_files else []
    ordered: list[_CheckExecution] = []
    subsets: dict[str, tuple[str, tuple[str, ...]]] = {}
    sessions: dict[str, dict[str, Any]] = {}
    physical: dict[str, PhysicalExecution] = {}
    isolated: set[str] = set()
    scheduler = ResourceScheduler(resolve_paths().data_dir / "workspace_locks", max_parallel=max(1, max_parallel_checks),
                                  resource_scheduler=True) if resource_scheduler_enabled else None
    overlay_ok = True

    try:
        if overlay is not None:
            try:
                overlay.apply()
            except OSError as exc:
                overlay.errors.append(f"overlay apply failed: {exc}")
            overlay_ok = not overlay.errors

        if not overlay_ok:
            for ac in runnable:
                base_info = base_map.get(ac.id)
                raw_rc = base_info.get("exit_code") if base_info else None
                base_rc: int | None = (
                    raw_rc if isinstance(raw_rc, int) and not isinstance(raw_rc, bool) else None
                )
                summary.checks.append(
                    VerificationCheckResult(
                        id=ac.id,
                        cmd=ac.check or "",
                        exit_code=-1,
                        passed=False,
                        excerpt="Skipped: frozen-test overlay could not be applied faithfully.",
                        mode=resolve_check_mode(ac.id, ac.mode),
                        baseline_exit_code=base_rc,
                    )
                )
            summary.all_passed = False
        elif runnable:
            wall_start = time.monotonic()
            if logical:
                slot_root = _make_check_slot_root(work_dir)
                env = build_isolated_env(work_dir=work_dir, project_root=project_root)
                _set_env_ci(env, effective_allowlist_env(project_root, contract.verification.env_allowlist))
                _set_env_ci(env, extra_env or {})
                groups, isolated = _execution_plan(logical, work_dir, env, binding_sha256, sharing_enabled, required, slot_root)
                physical = {p.representative.logical_id: p for p in groups}
                runnable = [ac for ac in runnable if ac.id in physical]
            # Preserve original modes, including promoted red checks. Never remove a shadow child.
            if (contract.verification.shareable_pytest_subsets is True
                    and (shareable_pytest_subsets is None or shareable_pytest_subsets is True)
                    and not release_full and not insp.added and not tampered
                    and len({ac.id for ac in runnable}) == len(runnable)):
                candidates = list(logical_checks) if logical_checks is not None else [
                    c.model_copy(update={"logical_id": c.original_id})
                    for c in build_logical_checks([("local", ac) for ac in runnable], promote_red=False)
                ]
                active = {ac.id: ac.check for ac in runnable if resolve_check_mode(ac.id, ac.mode) == "must_pass"}
                subsets = plan_exact_pytest_subsets(
                    [c for c in candidates if active.get(c.logical_id) == c.cmd],
                    shareable_pytest_subsets=contract.verification.shareable_pytest_subsets, excluded=required,
                )
                sessions = {key: {} for child, (parent, _) in subsets.items() for key in (child, parent)}
            parallel = max_parallel_checks > 1 and len(runnable) > 1
            if parallel or physical:
                workers = max(1, min(max_parallel_checks, len(runnable)))
                if planned and any(ac.id not in isolated for ac in runnable):
                    workers = 1
                summary.parallel_workers = workers
                slot_root = slot_root or _make_check_slot_root(work_dir)

                def _run_slot(index: int, ac: AcceptanceCriterion) -> _CheckExecution:
                    assert slot_root is not None
                    slot_dir = slot_root / f"slot-{index}"
                    slot_dir.mkdir(parents=True, exist_ok=True)
                    # Build via `_set_env_ci` so slot isolation values always win even when the
                    # caller supplied a case-variant key (`COVERAGE_FILE` vs `coverage_file`).
                    slot_env: dict[str, str] = {}
                    if extra_env:
                        _set_env_ci(slot_env, extra_env)
                    _set_env_ci(slot_env, {
                        "TMPDIR": str(slot_dir),
                        "TEMP": str(slot_dir),
                        "TMP": str(slot_dir),
                        "OH_BROS_CHECK_SLOT": str(index),
                        "COVERAGE_FILE": str(slot_dir / ".coverage"),
                    })
                    return _execute_check(
                        ac,
                        work_dir=work_dir,
                        project_root=project_root,
                        contract=contract,
                        base_info=base_map.get(ac.id),
                        extra_env=extra_env if planned and ac.id not in isolated else slot_env,
                        slot=slot_dir if ac.id in isolated and is_pytest_command(ac.check or "") else None,
                        physical=physical.get(ac.id), scheduler=scheduler,
                        pytest_session=sessions.get(ac.id),
                        deadline=deadline, cancel=cancel,
                        require_cases=ac.id in required,
                    )

                executions: list[_CheckExecution | None] = [None] * len(runnable)
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    futures = {
                        pool.submit(_run_slot, index, ac): index for index, ac in enumerate(runnable)
                    }
                    for future in as_completed(futures):
                        executions[futures[future]] = future.result()
                ordered = [item for item in executions if item is not None]
            else:
                ordered = [
                    _execute_check(
                        ac,
                        work_dir=work_dir,
                        project_root=project_root,
                        contract=contract,
                        base_info=base_map.get(ac.id),
                        extra_env=extra_env,
                        scheduler=scheduler,
                        pytest_session=sessions.get(ac.id),
                        deadline=deadline, cancel=cancel,
                        require_cases=ac.id in required,
                    )
                    for ac in runnable
                ]
            wall_end = time.monotonic()
            for execution in ordered:
                summary.preexisting_failures.extend(
                    p for p in execution.preexisting if p not in summary.preexisting_failures
                )
                summary.newly_failed_cases.extend(
                    c for c in execution.new_fails if c not in summary.newly_failed_cases
                )
                summary.checks.append(execution.result)
            summary.sum_check_s = round(sum(c.duration_s for c in summary.checks), 4)
            summary.wall_clock_s = round(max(0.0, wall_end - wall_start), 4)
    finally:
        if slot_root is not None:
            shutil.rmtree(slot_root, ignore_errors=True)
        # Restore the worker's tree (moved-aside originals back in place), then undo check artifacts.
        if overlay is not None:
            overlay.restore()
            summary.overlay_errors = list(overlay.errors)
        if tree_state is not None:
            cleaned, unrestorable = restore_tree_state(tree_state)
            summary.cleaned_artifacts = cleaned
            summary.unrestored_artifacts = unrestorable

    # Base-tree replay MUST run after `overlay.restore()` + artifact cleanup: a worker-added or
    # modified regression test under a frozen path is hidden/overlaid during the checks above, so
    # replaying while the overlay is active could not read the candidate's test file at all.
    matched_test_files = _matching_test_patch_files(replay_files, contract)
    hidden_keys = {_lookup_key(rel) for rel in summary.hidden_added_files}
    hidden_regression_test = any(_lookup_key(rel) in hidden_keys for rel in matched_test_files)
    frozen_results: dict[str, bool] = {}
    if (
        ordered
        and overlay_ok
        and not summary.overlay_errors
        and not summary.unrestored_artifacts
        and not summary.test_tampering_detected
    ):
        for index, (execution, ac) in enumerate(zip(ordered, runnable, strict=True)):
            result = execution.result
            red_to_green = result.mode == "red_to_green"
            # The overlay can hide the named file (pytest 4) or the only tests (pytest 5).
            # A real failure or unrelated usage error in the frozen suite always wins.
            hidden_rerun = (
                bool(hidden_keys) and result.mode != "expect_red" and not execution.new_fails
                and (execution.missing_test in hidden_keys or result.exit_code == 5)
                and is_pytest_command(result.cmd)
            )
            if not hidden_rerun:
                if red_to_green:
                    if result.exit_code != 0 or result.kind == "vacuous":
                        continue
                elif not result.passed and not (physical and summary.hidden_added_files):
                    continue

            if summary.hidden_added_files and result.mode != "expect_red":
                if physical and not hidden_rerun:
                    # The frozen suite cannot witness cases in hidden additions. Require them on the restored tree.
                    frozen_results.update((r.id, r.passed) for r in fan_out_physical_result(
                        physical[ac.id], execution.raw, baseline=base_map, required_passed_cases=None,
                        restore_ok=True, check_required_cases=False,
                    ))
                if check_remaining(deadline, cancel, 1.0) <= 0:
                    result.passed, result.exit_code, result.excerpt = False, TIMEOUT_EXIT_CODE, "Candidate replay expired"
                    continue
                frozen_duration = result.duration_s
                execution = _rerun_candidate_check(
                    ac, work_dir=work_dir, project_root=project_root, contract=contract,
                    base_info=base_map.get(ac.id), extra_env=extra_env, require_cases=ac.id in required,
                    summary=summary, deadline=deadline, cancel=cancel,
                    physical=physical.get(ac.id), scheduler=scheduler,
                )
                ordered[index] = execution
                result = summary.checks[index] = execution.result
                summary.wall_clock_s += result.duration_s
                summary.sum_check_s += result.duration_s
                result.duration_s += frozen_duration
                if summary.unrestored_artifacts:
                    result.passed = False
                    break
                if result.kind == "vacuous":
                    continue
                if result.exit_code != 0 and not result.passed:
                    result.excerpt = result.excerpt.replace(_RED_TO_GREEN_MARKER, "") + _CANDIDATE_ADDED_TEST_MARKER
                    continue

            if physical:
                continue
            if not red_to_green:
                if result.passed and ac.id in required:
                    _require_passing_cases(execution, required[ac.id])
                continue

            targets = execution.preexisting
            # A zero exit without proven baseline failure still requires a test-patch replay.
            if not result.passed:
                if not (replay_base and matched_test_files):
                    if hidden_regression_test:
                        result.excerpt = result.excerpt.replace(_RED_TO_GREEN_MARKER, "") + _BASE_REPLAY_REJECT_MARKER
                    continue
                targets = []
                replayed_red, replay_rc, _ = replay_test_patch_on_base(
                    ac=ac, work_dir=work_dir, project_root=project_root, base_commit=replay_base,
                    contract=contract, changed_files=replay_files, extra_env=extra_env, failed_case_ids=targets,
                    deadline=deadline, cancel=cancel,
                )
                result.base_patch_replayed = True
                result.baseline_exit_code = replay_rc
                result.passed = replayed_red
                result.excerpt = result.excerpt.replace(_RED_TO_GREEN_MARKER, "")
                if not replayed_red:
                    result.excerpt += _BASE_REPLAY_REJECT_MARKER
            if result.passed and execution.pytest_passed_cases is not None:
                _require_passing_cases(execution, targets)
    if physical:
        restored = not (summary.overlay_errors or summary.unrestored_artifacts or summary.test_tampering_detected)
        results = {}
        for group, item in zip(physical.values(), ordered, strict=True):
            raw = dict(item.raw, duration_s=item.result.duration_s, exit_code=item.result.exit_code)
            for result in fan_out_physical_result(
                group, raw, baseline=base_map, required_passed_cases=required, restore_ok=restored, check_required_cases=True,
            ):
                result.passed &= frozen_results.get(result.id, True)
                prior = base_map.get(result.id, {}).get("failed_cases")
                if isinstance(prior, (list, tuple, set)):
                    summary.preexisting_failures.extend(p for p in prior if p not in summary.preexisting_failures)
                    summary.newly_failed_cases.extend(p for p in raw["failed_cases"] if p not in prior and p not in summary.newly_failed_cases)
                results[result.id] = result
        summary.checks = [results[c.logical_id] for c in logical]
    if subsets and not (summary.overlay_errors or summary.unrestored_artifacts):
        results_by_id = {r.id: r for r in summary.checks}
        for child, (parent, nodes) in subsets.items():
            if not compare_subset_shadow(
                nodes, sessions[parent], sessions[child], parent_rc=results_by_id[parent].exit_code,
                child_rc=results_by_id[child].exit_code, binding_sha256=binding_sha256,
                selector=results_by_id[child].cmd, shadow=summary.subset_shadow,
            ):
                summary.diagnostics.append(f"Pytest subset isolated for {child}")
    if summary.unrestored_artifacts:
        # Checks mutated files we could not restore: the tree no longer matches the candidate, so
        # this verification must never be exported as a passing proof.
        summary.diagnostics.append(
            "Checks left unrestorable workspace mutations: "
            + ", ".join(summary.unrestored_artifacts)
        )
    # Recompute from the authoritative post-restore state (checks + tampering + overlay/cleanup
    # failures) so replay verdicts and previously-failed checks can never be left stale.
    summary.all_passed = (
        not summary.test_tampering_detected
        and not summary.overlay_errors
        and not summary.unrestored_artifacts
        and all(check.passed for check in summary.checks)
    )
    return summary
