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
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from oh_bros.contracts import (
    AcceptanceCriterion,
    CheckKind,
    CheckMode,
    ObservedCheckKind,
    RiskLevel,
    VerificationCheckResult,
)
from oh_bros.paths import resolve_paths
from oh_bros.quality.baseline import (
    TIMEOUT_CASE,
    TIMEOUT_EXIT_CODE,
    _set_env_ci,
    capture_tree_state,
    is_launch_failure,
    restore_tree_state,
    run_trusted_check_command,
)
from oh_bros.routing.ratchet import evaluate_diff_ast_ratchet
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.workspace.hydrate import is_path_within, remove_entry, resolve_inside
from oh_bros.workspace.isolation import _run_git, is_reparse_or_symlink
from oh_bros.workspace.project_contract import ProjectContract
from oh_bros.workspace.scope_lock import path_matches_pattern, scopes_overlap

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


def _collect_matching_files(root: Path, patterns: list[str], *, include_links: bool = False) -> list[str]:
    if not patterns or not root.exists():
        return []
    matched = {
        rel
        for rel in _walk_files(root, include_links=include_links)
        if any(_pattern_matches(rel, pat) for pat in patterns)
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
) -> Path | None:
    """Resolve the freeze directory for a run; `None` when no frozen paths were requested.

    Returning `None` for an empty request keeps callers from passing a non-existent "default"
    freeze directory to verification, where a missing explicit snapshot must fail closed.
    """
    sorted_pats = sorted({p.strip() for p in (frozen_paths or []) if p and p.strip()})
    if not sorted_pats:
        return None
    base_root = run_dir / "frozen_tests"
    if not base_commit:
        return base_root
    material = base_commit + "\0" + "\0".join(sorted_pats)
    digest = hashlib.sha256(material.encode("utf-8")).hexdigest()[:16]
    return base_root / digest


def freeze_test_paths(
    *,
    source_root: Path,
    run_dir: Path,
    frozen_paths: list[str],
    base_commit: str | None = None,
) -> Path | None:
    """Snapshot all `frozen_paths` before worker execution into `resolve_freeze_dir(...)`.

    Idempotent per freeze dir; a later task that requests patterns not yet covered extends the manifest (files
    already frozen keep their original snapshot).
    """
    if not frozen_paths:
        return None
    freeze_dir = resolve_freeze_dir(run_dir, base_commit=base_commit, frozen_paths=frozen_paths)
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
        new_rels = [rel for rel in _collect_matching_files(source_root, missing) if rel not in hashes]
        _snapshot_files(source_root, files_dir, new_rels, hashes)
        write_text_atomic(
            manifest_file,
            json.dumps({"patterns": known + missing, "files": hashes}, indent=2, ensure_ascii=False),
        )
        return freeze_dir

    files = _collect_matching_files(source_root, frozen_paths)
    if not files:
        return None
    hashes = {}
    _snapshot_files(source_root, files_dir, files, hashes)
    if not hashes:
        return None
    write_text_atomic(
        manifest_file,
        json.dumps({"patterns": list(frozen_paths), "files": hashes}, indent=2, ensure_ascii=False),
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


def _inspect_frozen_tree(work_dir: Path, freeze_dir: Path | None) -> _FrozenInspection:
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
    files_dir = freeze_dir / "files"
    for rel, orig_hash in sorted(frozen_hashes.items()):
        cur = resolve_inside(work_dir, rel)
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
    for rel in _collect_matching_files(work_dir, patterns, include_links=True):
        if rel in frozen_hashes or _is_generated_artifact(rel):
            continue
        insp.added.append(rel)
        entry = work_dir.joinpath(*rel.split("/"))
        if _is_harness_file(rel) or is_reparse_or_symlink(entry):
            insp.added_harness.append(rel)  # links under frozen paths are never innocent
    return insp


def detect_test_tampering(*, work_dir: Path, freeze_dir: Path | None) -> list[str]:
    """Compare current `work_dir` files against frozen pre-dispatch hashes (see module docstring)."""
    insp = _inspect_frozen_tree(work_dir, freeze_dir)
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

_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9:;<=>?]*[ -/]*[@-~]")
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
    {"--extra", "--with", "--python", "--project", "--directory", "--package", "--index", "-p", "--env-file"}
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
# `ERROR <nodeid>` is a fixture/setup/collection crash, never an individual assertion failure.
# Only an explicit `FAILED <nodeid>` line may waive crash/launch diagnostics.
_FAILED_NODEID_RE = re.compile(r"^\s*FAILED\s+\S+::\S+", re.MULTILINE)
_ERROR_LINE_RE = re.compile(r"^\s*ERROR\s+", re.MULTILINE)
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


def _effective_command_tokens(cmd: str) -> list[str]:
    """Command tokens after stripping shell wrappers and package/interpreter runners."""
    text = _unwrap_shell_chain(_strip_ansi(cmd))
    tokens = [token for token, _start, _end in _tokenize_command_spans(text)]
    while tokens and re.match(r"^[A-Za-z_][A-Za-z0-9_]*=", tokens[0]):
        tokens = tokens[1:]
    for _ in range(8):
        if not tokens:
            break
        head = _command_basename(tokens[0])
        if head in {"uv", "poetry", "pipenv"} and len(tokens) > 1 and tokens[1] == "run":
            tokens = _skip_runner_options(tokens[2:])
            continue
        if head in {"npx", "pnpx", "bunx"}:
            tokens = _skip_runner_options(tokens[1:])
            continue
        if head in {"pnpm", "yarn", "npm"} and len(tokens) > 2 and tokens[1] == "exec":
            tokens = _skip_runner_options(tokens[2:])
            continue
        if _is_python_command(head) and len(tokens) > 2 and tokens[1] == "-m":
            tokens = tokens[2:]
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
            archived = _run_git(
                project_root, ["archive", "--format=tar", "-o", str(archive), base_commit], timeout=120.0
            )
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
        rc, out, _failed_cases = run_trusted_check_command(
            command,
            cwd=tree,
            project_root=project_root,
            env_allowlist=contract.verification.env_allowlist,
            extra_env=_replay_env(
                work_dir=work_dir, project_root=project_root, tree=tree, extra_env=extra_env
            ),
        )
        return is_clean_red_exit(rc, out, cmd=command), rc, out
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)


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



def merge_effective_checks(
    brief_checks: list[AcceptanceCriterion],
    contract: ProjectContract,
    *,
    scope_paths: list[str] | None = None,
    include_project_checks: bool = True,
) -> tuple[list[AcceptanceCriterion], list[str]]:
    """Merge brief checks with project `frozen_checks` and overlapping `path_gates`.

    Identical IDs deduplicate ONLY when stripped `cmd` and resolved `CheckMode` match (unioning
    `frozen_paths`) and any explicit non-None `kind` values agree. Any same-ID command/empty-command,
    resolved-mode or `kind` conflict raises `ValueError(f"project_check_id_conflict: {id}")`.
    """
    if not include_project_checks:
        return list(brief_checks), []

    merged: list[AcceptanceCriterion] = []
    seen: dict[str, tuple[int, str, CheckMode, bool]] = {}
    frozen_paths: list[str] = []
    seen_frozen: set[str] = set()

    def _add_frozen(paths: list[str]) -> None:
        for fp in paths:
            if fp not in seen_frozen:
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


def _execute_check(
    ac: AcceptanceCriterion,
    *,
    work_dir: Path,
    project_root: Path,
    contract: ProjectContract,
    base_info: dict[str, object] | None,
    extra_env: dict[str, str] | None,
) -> _CheckExecution:
    assert ac.check is not None
    eff_mode = resolve_check_mode(ac.id, ac.mode)
    raw_rc = base_info.get("exit_code") if base_info else None
    base_rc: int | None = raw_rc if isinstance(raw_rc, int) and not isinstance(raw_rc, bool) else None
    check_start = time.monotonic()
    rc, out, failed_cases = run_trusted_check_command(
        ac.check,
        cwd=work_dir,
        project_root=project_root,
        env_allowlist=contract.verification.env_allowlist,
        extra_env=extra_env,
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


def _baseline_is_clean_red(base_info: dict[str, object] | None) -> bool:
    if base_info is None:
        return False
    raw_rc = base_info.get("exit_code")
    if not isinstance(raw_rc, int) or isinstance(raw_rc, bool):
        return False
    return is_clean_red_exit(raw_rc, str(base_info.get("excerpt") or ""))


def _rerun_candidate_check(
    ac: AcceptanceCriterion,
    *,
    work_dir: Path,
    project_root: Path,
    contract: ProjectContract,
    extra_env: dict[str, str] | None,
) -> tuple[int, str, list[str], list[str], list[str]]:
    """Re-run `ac.check` on the restored candidate tree, then undo every artifact it created.

    Returns `(exit_code, output, failed_cases, cleaned, unrestorable)`. Used when a hidden
    worker-added test must be visible again before a `red_to_green` verdict can be certified.
    `failed_cases` are propagated into `VerificationSummary.newly_failed_cases` so the runtime
    ratchet (T5) always observes tests that only fail WITH the worker's added test visible.
    """
    state = capture_tree_state(work_dir)
    try:
        rc, out, failed_cases = run_trusted_check_command(
            ac.check or "",
            cwd=work_dir,
            project_root=project_root,
            env_allowlist=contract.verification.env_allowlist,
            extra_env=extra_env,
        )
    finally:
        cleaned, unrestorable = restore_tree_state(state)
    return rc, out, failed_cases, cleaned, unrestorable


def verify_with_frozen_overlay(
    *,
    work_dir: Path,
    project_root: Path,
    checks: list[AcceptanceCriterion],
    contract: ProjectContract,
    freeze_dir: Path | None = None,
    baseline_map: dict[str, dict[str, object]] | None = None,
    extra_env: dict[str, str] | None = None,
    direct_workspace: bool = False,
    max_parallel_checks: int = 1,
    base_commit: str | None = None,
    task_profile: str | None = None,
    changed_files: Sequence[str] | None = None,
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
    replayed, so a new test that also passes on the old code is rejected. A worker-added regression
    test hidden by the frozen overlay is re-run against the restored candidate first (with tree-state
    cleanup) and only certified when that run is green AND the base replay is cleanly red.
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

    insp = _inspect_frozen_tree(work_dir, freeze_dir)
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
    tree_state = capture_tree_state(work_dir) if runnable else None
    overlay: _FrozenOverlay | None = None
    if freeze_dir is not None and insp.manifest is not None and (insp.changed or insp.deleted or insp.added):
        overlay = _FrozenOverlay(work_dir, freeze_dir, overlay=insp.changed + insp.deleted, hide=insp.added)
    slot_root: Path | None = None
    base_map = baseline_map or {}
    summary.cache_hits = {
        ac.id: bool((base_map.get(ac.id) or {}).get("cache_hit", False)) for ac in runnable
    }
    replay_base = base_commit.strip() if isinstance(base_commit, str) and base_commit.strip() else ""
    replay_files = [str(path) for path in changed_files] if changed_files else []
    ordered: list[_CheckExecution] = []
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
            parallel = max_parallel_checks > 1 and len(runnable) > 1
            if parallel:
                workers = min(max_parallel_checks, len(runnable))
                summary.parallel_workers = workers
                slot_root = _make_check_slot_root(work_dir)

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
                        extra_env=slot_env,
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
    if (
        ordered
        and overlay_ok
        and not summary.overlay_errors
        and not summary.unrestored_artifacts
        and not summary.test_tampering_detected
    ):
        for execution, ac in zip(ordered, runnable, strict=True):
            result = execution.result
            if result.mode != "red_to_green":
                continue
            # A hidden worker-added test named DIRECTLY on the command line (`pytest tests/test_x.py`)
            # makes the frozen run exit 4/5: the file is not visible, so zero tests execute (and the
            # excerpt is classified vacuous).  That is not a real failure of the frozen suite, so let
            # the post-restore candidate re-run decide. Real test failures (rc=1 or non-empty
            # `new_fails`) are never rescued this way.
            hidden_rerun = bool(
                hidden_regression_test and result.exit_code in (4, 5) and not execution.new_fails
            )
            if result.kind == "vacuous" and not hidden_rerun:
                continue
            if result.exit_code != 0 and not hidden_rerun:
                continue
            can_replay = bool(replay_base and replay_files and matched_test_files)
            base_is_red = _baseline_is_clean_red(base_map.get(ac.id))
            if hidden_regression_test:
                # The frozen overlay HID the worker's new regression test while this check ran, so a
                # green exit proves only that the FROZEN tests pass. Re-run against the restored
                # candidate (fixed code + the worker's added test) before certifying red_to_green; the
                # run is wrapped in tree-state capture/restore so its artifacts never leak.
                (
                    cand_rc,
                    cand_out,
                    cand_failed_cases,
                    cand_cleaned,
                    cand_unrestorable,
                ) = _rerun_candidate_check(
                    ac,
                    work_dir=work_dir,
                    project_root=project_root,
                    contract=contract,
                    extra_env=extra_env,
                )
                summary.cleaned_artifacts.extend(
                    rel for rel in cand_cleaned if rel not in summary.cleaned_artifacts
                )
                summary.unrestored_artifacts.extend(
                    rel for rel in cand_unrestorable if rel not in summary.unrestored_artifacts
                )
                if cand_rc != 0 or cand_unrestorable:
                    # Surface the added-test failures to the T5 runtime ratchet even though the
                    # frozen overlay hid them from the primary check run.
                    for case in cand_failed_cases:
                        if (
                            case not in summary.preexisting_failures
                            and case not in summary.newly_failed_cases
                        ):
                            summary.newly_failed_cases.append(case)
                    result.exit_code = cand_rc
                    result.passed = False
                    result.base_patch_replayed = False
                    result.kind = classify_check_kind(
                        ac.check or "", explicit_kind=ac.kind, excerpt=cand_out
                    )
                    cleaned_excerpt = result.excerpt.replace(_RED_TO_GREEN_MARKER, "")
                    result.excerpt = f"{cleaned_excerpt}{_CANDIDATE_ADDED_TEST_MARKER}"
                    continue
                # Green WITH the worker's added test visible: normalise the hidden-run rc=4/5 (or
                # the already-green rc=0) to a green candidate run. The verdict is NOT certified
                # here: `result.passed` stays fail-closed until the baseline/replay proof below.
                result.exit_code = 0
                result.excerpt = cand_out[-300:]
                # Re-classify from the actual candidate output: the frozen run's zero-test excerpt
                # (hidden file) must not leave a passing candidate permanently vacuous.
                result.kind = classify_check_kind(
                    ac.check or "", explicit_kind=ac.kind, excerpt=cand_out
                )
                if result.kind == "vacuous":
                    result.passed = False
                    result.excerpt = f"{result.excerpt} [vacuous check rejected]"
                    continue
            if base_is_red:
                # The trusted baseline was ALREADY a clean red for this check, so the red_to_green
                # transition is proven without a base-tree replay (this also covers non-Git snapshot
                # workspaces, where no `base_commit` exists to replay).
                result.passed = True
                continue
            if not can_replay:
                # No `base_commit` is available to prove the red_to_green claim. Only a hidden
                # worker-added test needs the replay verdict rewritten; otherwise preserve the
                # fail-closed `_execute_check` result (already `passed=False` with the
                # red_to_green marker) untouched.
                if hidden_regression_test:
                    result.passed = False
                    result.base_patch_replayed = False
                    cleaned_excerpt = result.excerpt.replace(_RED_TO_GREEN_MARKER, "")
                    result.excerpt = f"{cleaned_excerpt}{_BASE_REPLAY_REJECT_MARKER}"
                continue
            replayed_red, replay_rc, _replay_out = replay_test_patch_on_base(
                ac=ac,
                work_dir=work_dir,
                project_root=project_root,
                base_commit=replay_base,
                contract=contract,
                changed_files=replay_files,
                extra_env=extra_env,
            )
            result.base_patch_replayed = True
            result.baseline_exit_code = replay_rc
            result.passed = replayed_red
            cleaned_excerpt = result.excerpt.replace(_RED_TO_GREEN_MARKER, "")
            result.excerpt = (
                cleaned_excerpt
                if replayed_red
                else f"{cleaned_excerpt}{_BASE_REPLAY_REJECT_MARKER}"
            )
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
