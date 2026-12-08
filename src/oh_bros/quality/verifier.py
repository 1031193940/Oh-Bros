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

import fnmatch
import hashlib
import json
import os
import shutil
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from oh_bros.contracts import AcceptanceCriterion, CheckMode, VerificationCheckResult
from oh_bros.quality.baseline import (
    TIMEOUT_CASE,
    TIMEOUT_EXIT_CODE,
    capture_tree_state,
    is_launch_failure,
    restore_tree_state,
    run_trusted_check_command,
)
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.workspace.hydrate import is_path_within, remove_entry, resolve_inside
from oh_bros.workspace.isolation import is_reparse_or_symlink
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


# ── Pattern matching & tree walking ─────────────────────────────────────────


def _fold(s: str) -> str:
    return s.lower() if _IS_WINDOWS else s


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
) -> Path:
    """Resolve the freeze directory for a run; keys by `(base_commit, sorted frozen_paths)` when given."""
    base_root = run_dir / "frozen_tests"
    if not base_commit:
        return base_root
    sorted_pats = sorted({p.strip() for p in (frozen_paths or []) if p and p.strip()})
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
    changed: list[str] = field(default_factory=list)  # bytes differ (incl. EOL-only) -> overlay needed
    modified: list[str] = field(default_factory=list)  # content tampering
    deleted: list[str] = field(default_factory=list)
    added: list[str] = field(default_factory=list)  # hidden during checks
    added_harness: list[str] = field(default_factory=list)  # tampering


def _inspect_frozen_tree(work_dir: Path, freeze_dir: Path | None) -> _FrozenInspection:
    insp = _FrozenInspection(manifest=_load_manifest(freeze_dir))
    if insp.manifest is None or freeze_dir is None:
        return insp
    frozen_hashes: dict[str, str] = insp.manifest["files"]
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

    patterns = [str(p) for p in insp.manifest.get("patterns", [])]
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


def resolve_check_mode(check_id: str, explicit_mode: CheckMode | None) -> CheckMode:
    """Resolve effective check evaluation mode (explicit mode always wins over prefix)."""
    if explicit_mode is not None:
        return explicit_mode
    return "must_pass" if check_id.startswith("spec") else "no_regression"


def is_clean_red_exit(rc: int, out: str) -> bool:
    """Return True iff `rc`/`out` represents a genuine test/assertion failure (never pass/infra/launch)."""
    return rc not in _NON_RED_EXIT_CODES and not is_launch_failure(rc, out)


def merge_effective_checks(
    brief_checks: list[AcceptanceCriterion],
    contract: ProjectContract,
    *,
    scope_paths: list[str] | None = None,
    include_project_checks: bool = True,
) -> tuple[list[AcceptanceCriterion], list[str]]:
    """Merge brief checks with project `frozen_checks` and overlapping `path_gates`.

    Identical IDs deduplicate ONLY when stripped `cmd` and resolved `CheckMode` match (unioning
    `frozen_paths`). Any same-ID command/empty-command or resolved-mode conflict raises
    `ValueError(f"project_check_id_conflict: {id}")`.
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
            if merged[idx].mode is None and ac.mode is not None:
                merged[idx] = merged[idx].model_copy(update={"mode": ac.mode})
            if is_project and not prev_is_project:
                seen[ac.id] = (idx, prev_cmd, prev_mode, True)
            return
        seen[ac.id] = (len(merged), cmd, mode, is_project)
        merged.append(ac)

    for ac in brief_checks:
        _register(ac, is_project=False)

    for fc in contract.verification.frozen_checks:
        _register(
            AcceptanceCriterion(id=fc.id, text=fc.id, check=fc.cmd, mode=fc.mode),
            is_project=True,
        )
        _add_frozen(fc.frozen_paths)

    if scope_paths is not None:
        for gate in contract.verification.path_gates:
            if scopes_overlap(gate.paths, scope_paths):
                _register(
                    AcceptanceCriterion(id=gate.id, text=gate.id, check=gate.cmd, mode=gate.mode),
                    is_project=True,
                )
                _add_frozen(gate.frozen_paths)

    return merged, frozen_paths


# ── Verification ────────────────────────────────────────────────────────────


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
) -> VerificationSummary:
    """Run acceptance checks with frozen tests overlaid on top of candidate code (anti-test-tampering).

    Differential pass (check failed but nothing new broke) requires ALL of: a trusted baseline entry with
    the same exit code, parsed failure ids, no new ids, and no timeout / launch failure on either side.
    When `direct_workspace=True` (non-Git read-only direct mode), skip whole-tree snapshots and in-place
    overlay mutations so the live `project_root` is never walked or modified.
    """
    summary = VerificationSummary()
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
        return summary

    insp = _inspect_frozen_tree(work_dir, freeze_dir)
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

    try:
        overlay_ok = True
        if overlay is not None:
            try:
                overlay.apply()
            except OSError as exc:
                overlay.errors.append(f"overlay apply failed: {exc}")
            overlay_ok = not overlay.errors

        base_map = baseline_map or {}
        for ac in runnable:
            assert ac.check is not None
            eff_mode = resolve_check_mode(ac.id, ac.mode)
            base_info = base_map.get(ac.id)
            raw_rc = base_info.get("exit_code") if base_info else None
            base_rc: int | None = raw_rc if isinstance(raw_rc, int) and not isinstance(raw_rc, bool) else None
            if not overlay_ok:
                summary.checks.append(
                    VerificationCheckResult(
                        id=ac.id,
                        cmd=ac.check,
                        exit_code=-1,
                        passed=False,
                        excerpt="Skipped: frozen-test overlay could not be applied faithfully.",
                        mode=eff_mode,
                        baseline_exit_code=base_rc,
                    )
                )
                summary.all_passed = False
                continue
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

            summary.preexisting_failures.extend(p for p in preexisting if p not in summary.preexisting_failures)

            new_fails = [c for c in failed_cases if c not in preexisting]
            summary.newly_failed_cases.extend(c for c in new_fails if c not in summary.newly_failed_cases)

            excerpt = out[-300:]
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
                    excerpt = f"{excerpt} [red_to_green requires failing baseline]"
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

            summary.checks.append(
                VerificationCheckResult(
                    id=ac.id,
                    cmd=ac.check,
                    exit_code=rc,
                    passed=passed,
                    excerpt=excerpt,
                    mode=eff_mode,
                    baseline_exit_code=base_rc,
                    duration_s=check_duration_s,
                )
            )
            if not passed:
                summary.all_passed = False
    finally:
        # Restore the worker's tree (moved-aside originals back in place), then undo check artifacts.
        if overlay is not None:
            overlay.restore()
            summary.overlay_errors = list(overlay.errors)
        if tree_state is not None:
            cleaned, unrestorable = restore_tree_state(tree_state)
            summary.cleaned_artifacts = cleaned
            summary.unrestored_artifacts = unrestorable

    if summary.test_tampering_detected or summary.overlay_errors:
        summary.all_passed = False
    return summary
