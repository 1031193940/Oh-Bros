"""Host-owned workspace preparation and evidence collection for native:self writers."""

from __future__ import annotations

import difflib
import errno
import fnmatch
import hashlib
import json
import os
import shutil
import stat
import sys
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from subprocess import SubprocessError
from typing import Any
from uuid import uuid4

from oh_bros.contracts import AcceptanceCriterion, AccessMode, FailureKind, ObservedReport, TaskBrief, TaskState
from oh_bros.paths import OhBrosPaths, resolve_worktree_root
from oh_bros.quality.baseline import baseline_cache_key, baseline_identity, compute_frozen_dir_digest, effective_allowlist_env, ensure_baseline
from oh_bros.quality.verifier import detect_test_tampering, freeze_test_paths, resolve_freeze_dir, verify_with_frozen_overlay
from oh_bros.runner import (
    _NON_GIT_INTEGRATION_EXCLUDES, _budget_violations, _collect_all_checks_and_frozen, _ensure_run_baseline_snapshot,
    _expand_dependency_ancestors, _file_mutex, _integrated_upstream_tip, _resolve_non_git_integration_snapshot,
)
from oh_bros.storage.artifacts import write_bytes_atomic, write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.hydrate import hydrate_workspace, prune_empty_parents, remove_entry, resolve_inside
from oh_bros.workspace.integrator import _checked_worktree, _git, export_task_patch_git
from oh_bros.workspace.isolation import (
    DEFAULT_MAX_SNAPSHOT_BYTES, DEFAULT_MAX_SNAPSHOT_FILES, IS_WINDOWS, PreparedWorkspace, WorkspaceObservation,
    WorkspaceSnapshotError, _sha256_regular_file_nofollow, cleanup_workspace, copy_tree_without_links, detect_git_repo,
    compute_diff_budget_stats, compute_workspace_diff_sha256, is_reparse_or_symlink, is_secret_filename,
    observe_workspace_changes, preflight_snapshot_budget, snapshot_directory_hashes,
)
from oh_bros.workspace.project_contract import ProjectContract, load_project_contract
from oh_bros.workspace.scope_guard import enforce_and_revert_out_of_scope
from oh_bros.workspace.scope_lock import path_matches_pattern


_SNAPSHOT_ENV_DIRS = {".venv", "node_modules", ".oh-bros-cargo-target", "__pycache__"}
_DISK_FULL_HINTS = (
    "no space left", "disk full", "not enough space", "insufficient disk", "disk quota",
    "winerror 39", "winerror 112", "winerror 1295",
)


def _is_disk_full_error(exc: BaseException) -> bool:
    """True for disk-full / quota-exhausted errors, including `shutil.Error` text aggregation."""
    if isinstance(exc, OSError) and (
        exc.errno in (errno.ENOSPC, errno.EDQUOT)
        or getattr(exc, "winerror", None) in (39, 112, 1295)
    ):
        return True
    text = str(exc).casefold()
    return any(hint in text for hint in _DISK_FULL_HINTS)


def _snapshot_limit(value: int | None, env_name: str, default: int) -> int:
    """Resolve a positive snapshot cap from the contract, then env, then the module default."""
    if value is not None and value > 0:
        return value
    raw = os.environ.get(env_name)
    if raw is not None and raw.strip():
        try:
            parsed = int(raw.strip())
        except ValueError:
            return default
        if parsed >= 1:
            return parsed
    return default


def _normalized_exclude_patterns(excludes: list[str]) -> tuple[str, ...]:
    """Normalize `snapshot_exclude` entries exactly like `isolation._normalize_excludes`."""
    patterns: list[str] = []
    for raw in excludes:
        pattern = str(raw).replace("\\", "/").strip()
        while pattern.startswith("./"):
            pattern = pattern[2:]
        pattern = pattern.strip("/")
        if pattern:
            patterns.append(pattern)
    return tuple(patterns)


def _matches_snapshot_exclude(name: str, rel_posix: str, patterns: tuple[str, ...]) -> bool:
    """Match `isolation._is_excluded` semantics while preserving hydrated `.env*` files."""
    name_cmp = name.casefold() if IS_WINDOWS else name
    rel_cmp = rel_posix.casefold() if IS_WINDOWS else rel_posix
    if name_cmp == "__pycache__" or name.lower().endswith((".pem", ".key")):
        return True
    for pattern in patterns:
        pattern_cmp = pattern.casefold() if IS_WINDOWS else pattern
        if "/" in pattern:
            if (
                path_matches_pattern(rel_posix, pattern)
                or rel_cmp == pattern_cmp
                or rel_cmp.startswith(pattern_cmp + "/")
            ):
                return True
        elif (
            fnmatch.fnmatch(name_cmp, pattern_cmp)
            or name_cmp == pattern_cmp
            or path_matches_pattern(rel_posix, pattern)
        ):
            return True
    return False


def _snapshot_ignore(work: Path, patterns: tuple[str, ...]) -> Callable[[str, list[str]], set[str]]:
    """Build the hydrated-snapshot ignore callback (keeps `.env*` unless explicitly excluded)."""
    def _ignore(directory: str, names: list[str]) -> set[str]:
        current = Path(directory)
        try:
            rel_dir = current.relative_to(work).as_posix()
        except ValueError:
            rel_dir = ""
        ignored: set[str] = set()
        for name in names:
            name_cmp = name.casefold() if IS_WINDOWS else name
            if name_cmp == ".git" or name_cmp in _SNAPSHOT_ENV_DIRS:
                ignored.add(name)
                continue
            rel = f"{rel_dir}/{name}" if rel_dir else name
            if _matches_snapshot_exclude(name, rel, patterns):
                ignored.add(name)
        return ignored
    return _ignore


def _snapshot_copy_function(work: Path, max_files: int, max_bytes: int) -> Callable[[str, str], str]:
    """Wrap `shutil.copy2` with fail-fast runtime caps and disk-full translation."""
    copied_files = 0
    copied_bytes = 0

    def _copy(src: str, dst: str) -> str:
        nonlocal copied_files, copied_bytes
        try:
            size = int(os.stat(src).st_size)
            copied_files += 1
            copied_bytes += size
            if copied_files > max_files:
                raise WorkspaceSnapshotError(
                    f"Aborted hydrated workspace snapshot of '{work}': file count exceeded runtime limit "
                    f"({max_files} files)."
                )
            if copied_bytes > max_bytes:
                raise WorkspaceSnapshotError(
                    f"Aborted hydrated workspace snapshot of '{work}': size exceeded runtime limit "
                    f"({max_bytes // (1024 * 1024)} MiB)."
                )
            return shutil.copy2(src, dst)
        except WorkspaceSnapshotError:
            raise
        except OSError as exc:
            if _is_disk_full_error(exc):
                raise WorkspaceSnapshotError(
                    f"Disk full while snapshotting hydrated workspace '{work}': {exc}"
                ) from exc
            raise
    return _copy


def _integration_snapshot_excludes(contract: ProjectContract) -> list[str]:
    excludes = list(contract.snapshot_exclude)
    for marker in _NON_GIT_INTEGRATION_EXCLUDES:
        if marker not in excludes:
            excludes.append(marker)
    return excludes


def _copy_work_to_baseline_snapshot(
    work: Path,
    target_snap: Path,
    *,
    contract: ProjectContract,
    excludes: list[str],
) -> None:
    preflight_snapshot_budget(
        work,
        target_snap.parent,
        extra_excludes=excludes,
        max_bytes=contract.max_snapshot_bytes,
        max_files=contract.max_snapshot_files,
        copies=1,
    )
    eff_max_files = _snapshot_limit(
        contract.max_snapshot_files, "OH_BROS_MAX_SNAPSHOT_FILES", DEFAULT_MAX_SNAPSHOT_FILES
    )
    eff_max_bytes = _snapshot_limit(
        contract.max_snapshot_bytes, "OH_BROS_MAX_SNAPSHOT_BYTES", DEFAULT_MAX_SNAPSHOT_BYTES
    )
    ignore = _snapshot_ignore(work, _normalized_exclude_patterns(excludes))
    copy_function = _snapshot_copy_function(work, eff_max_files, eff_max_bytes)
    try:
        shutil.copytree(work, target_snap, symlinks=True, ignore=ignore, copy_function=copy_function)
    except (OSError, shutil.Error) as exc:
        if _is_disk_full_error(exc):
            raise WorkspaceSnapshotError(
                f"Disk full while snapshotting hydrated workspace '{work}': {exc}"
            ) from exc
        raise


def _matches_excluded_dir(name: str, rel_posix: str, patterns: tuple[str, ...]) -> bool:
    if _matches_snapshot_exclude(name, rel_posix, patterns):
        return True
    for pattern in patterns:
        if pattern.endswith("/**"):
            prefix = pattern[:-3].rstrip("/")
            if prefix and path_matches_pattern(rel_posix, prefix):
                return True
    return False


def _filtered_snapshot_hashes_posix(root: Path, patterns: tuple[str, ...]) -> dict[str, str]:
    hashes: dict[str, str] = {}
    o_nofollow = getattr(os, "O_NOFOLLOW", 0)
    o_directory = getattr(os, "O_DIRECTORY", 0)
    o_cloexec = getattr(os, "O_CLOEXEC", 0)
    o_nonblock = getattr(os, "O_NONBLOCK", 0)
    dir_flags = os.O_RDONLY | o_directory | o_nofollow | o_cloexec
    file_flags = os.O_RDONLY | o_nofollow | o_nonblock | o_cloexec
    skip_dirs = _SNAPSHOT_ENV_DIRS | {".git"}
    scandir_fn: Any = os.scandir

    def _walk_fd(dir_fd: int, rel_prefix: str) -> None:
        with scandir_fn(dir_fd) as it:
            names = sorted(entry.name for entry in it)
        for name in names:
            rel = f"{rel_prefix}/{name}" if rel_prefix else name
            st = os.lstat(name, dir_fd=dir_fd)
            if stat.S_ISLNK(st.st_mode):
                continue
            if stat.S_ISDIR(st.st_mode):
                if (
                    name in skip_dirs
                    or is_secret_filename(name)
                    or _matches_excluded_dir(name, rel, patterns)
                ):
                    continue
                child_fd = os.open(name, dir_flags, dir_fd=dir_fd)
                try:
                    _walk_fd(child_fd, rel)
                finally:
                    os.close(child_fd)
            elif stat.S_ISREG(st.st_mode):
                if is_secret_filename(name) or _matches_snapshot_exclude(name, rel, patterns):
                    continue
                fd = os.open(name, file_flags, dir_fd=dir_fd)
                try:
                    fst = os.fstat(fd)
                    if not stat.S_ISREG(fst.st_mode):
                        continue
                    digest = hashlib.sha256()
                    while chunk := os.read(fd, 1024 * 1024):
                        digest.update(chunk)
                    hashes[rel] = digest.hexdigest()
                finally:
                    os.close(fd)

    root_fd = os.open(root, dir_flags)
    try:
        _walk_fd(root_fd, "")
    finally:
        os.close(root_fd)
    return hashes


def _filtered_snapshot_hashes_windows(root: Path, patterns: tuple[str, ...]) -> dict[str, str]:
    hashes: dict[str, str] = {}
    if is_reparse_or_symlink(root):
        return hashes
    root_resolved = root.resolve(strict=True)
    skip_dirs = _SNAPSHOT_ENV_DIRS | {".git"}

    def _walk_dir(cur_dir: Path, rel_prefix: str) -> None:
        with os.scandir(cur_dir) as it:
            items = sorted(((entry.name, Path(entry.path)) for entry in it), key=lambda pair: pair[0])
        for name, entry_path in items:
            name_cmp = name.casefold() if IS_WINDOWS else name
            rel = f"{rel_prefix}/{name}" if rel_prefix else name
            if is_reparse_or_symlink(entry_path):
                continue
            st = os.lstat(entry_path)
            if stat.S_ISLNK(st.st_mode):
                continue
            if stat.S_ISDIR(st.st_mode):
                if (
                    name_cmp in skip_dirs
                    or is_secret_filename(name)
                    or _matches_excluded_dir(name, rel, patterns)
                ):
                    continue
                if not entry_path.resolve(strict=True).is_relative_to(root_resolved):
                    raise OSError(errno.EPERM, "directory escapes snapshot root", os.fspath(entry_path))
                _walk_dir(entry_path, rel)
            elif stat.S_ISREG(st.st_mode):
                if is_secret_filename(name) or _matches_snapshot_exclude(name, rel, patterns):
                    continue
                if not entry_path.resolve(strict=True).is_relative_to(root_resolved):
                    raise OSError(errno.EPERM, "file escapes snapshot root", os.fspath(entry_path))
                hashes[rel] = _sha256_regular_file_nofollow(entry_path, root_resolved)

    _walk_dir(root, "")
    return hashes


def _filtered_snapshot_hashes(root: Path, excludes: list[str]) -> dict[str, str]:
    if not os.path.lexists(root) or is_reparse_or_symlink(root):
        return {}
    if not root.is_dir():
        return {}
    patterns = _normalized_exclude_patterns(excludes)
    if (
        sys.platform != "win32"
        and os.name != "nt"
        and hasattr(os, "O_NOFOLLOW")
        and hasattr(os, "O_DIRECTORY")
    ):
        return _filtered_snapshot_hashes_posix(root, patterns)
    return _filtered_snapshot_hashes_windows(root, patterns)


def _is_hydration_env_or_stamp(rel: str) -> bool:
    parts = Path(rel).parts
    if not parts:
        return True
    if parts[-1] == ".oh-bros-hydrate.stamp":
        return True
    return bool(_SNAPSHOT_ENV_DIRS.intersection(parts))


def _git_untracked_files(work: Path) -> set[str]:
    raw = _git(work, "-c", "core.quotePath=false", "status", "--porcelain=v1", "-z", "-uall")
    untracked: set[str] = set()
    fields = raw.decode("utf-8", "surrogateescape").split("\0")
    i = 0
    while i < len(fields):
        rec = fields[i]
        i += 1
        if len(rec) < 4:
            continue
        xy, path = rec[:2], rec[3:]
        if xy[0] in ("R", "C") or xy[1] in ("R", "C"):
            i += 1
            continue
        if xy == "??" and path:
            norm = path.replace("\\", "/").lstrip("/")
            if norm and norm != ".oh-bros-cargo-target" and not norm.startswith(".oh-bros-cargo-target/"):
                untracked.add(norm)
    return untracked


def _hash_git_hydrated_files(
    work: Path,
    new_untracked: set[str],
    *,
    copied_env_files: list[str],
) -> dict[str, str]:
    if not new_untracked:
        return {}
    copied_norm = {p.strip().replace("\\", "/").lstrip("/") for p in copied_env_files}
    work_resolved = work.resolve(strict=True)
    hashes: dict[str, str] = {}
    for rel in sorted(new_untracked):
        norm = rel.replace("\\", "/").lstrip("/")
        if not norm or norm in copied_norm or _is_hydration_env_or_stamp(norm):
            continue
        full = resolve_inside(work, norm)
        if full is None or is_reparse_or_symlink(full):
            continue
        try:
            st = os.lstat(full)
        except OSError:
            continue
        if not stat.S_ISREG(st.st_mode):
            continue
        try:
            hashes[norm] = _sha256_regular_file_nofollow(full, work_resolved)
        except OSError:
            continue
    return hashes


def _is_untouched_hydrated_file(work: Path, work_resolved: Path, rel: str, expected_hash: Any) -> bool:
    if not isinstance(expected_hash, str) or not expected_hash:
        return False
    norm = rel.replace("\\", "/").lstrip("/")
    full = resolve_inside(work, norm)
    if full is None or is_reparse_or_symlink(full):
        return False
    try:
        st = os.lstat(full)
        if not stat.S_ISREG(st.st_mode):
            return False
        return _sha256_regular_file_nofollow(full, work_resolved) == expected_hash
    except OSError:
        return False


def _untouched_hydrated_files(
    work: Path,
    hints: Mapping[str, Any],
    untracked: Sequence[str],
) -> set[str]:
    """Return untracked paths matching recorded hydration hashes as regular non-symlink files inside `work`."""
    raw_hydrated = hints.get("hydrated_file_hashes")
    if not isinstance(raw_hydrated, Mapping) or not raw_hydrated or not untracked:
        return set()
    hydrated_hashes: dict[str, str] = {}
    for k, v in raw_hydrated.items():
        if isinstance(k, str) and isinstance(v, str) and v:
            norm_k = k.replace("\\", "/").lstrip("/")
            if norm_k:
                hydrated_hashes[norm_k] = v
    if not hydrated_hashes:
        return set()
    try:
        work_resolved = work.resolve(strict=True)
    except OSError:
        return set()
    return {
        p
        for p in untracked
        if (norm := p.replace("\\", "/").lstrip("/")) in hydrated_hashes
        and _is_untouched_hydrated_file(work, work_resolved, norm, hydrated_hashes[norm])
    }


def _non_git_snapshot_digest(snap_dir: Path, excludes: list[str]) -> str:
    """Compute a deterministic SHA-256 digest of a non-Git snapshot's filtered file hashes."""
    payload = json.dumps(
        sorted(_filtered_snapshot_hashes(snap_dir, excludes).items()),
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _resolve_non_git_task_baseline(task_dir: Path, run_dir: Path, work: Path) -> Path:
    """Resolve the starting baseline snapshot for a non-Git native write task."""
    for candidate in (
        task_dir / "baselines" / work.name,
        work.parent / f"{work.name}.baseline",
        task_dir / "snapshots" / work.name,
    ):
        if candidate.is_dir() and not is_reparse_or_symlink(candidate):
            return candidate
    return run_dir / "baseline_snapshot"


def _invalidate_baseline_cache(
    ledger: Ledger,
    *,
    project_root: Path,
    base_keys: set[str],
    checks: list[AcceptanceCriterion],
    contract: ProjectContract,
    extra_env: dict[str, str] | None,
    frozen_digest: str,
) -> None:
    """Remove stale cached baseline rows for `base_keys` so `ensure_baseline` recomputes cleanly."""
    clean_keys = {k for k in base_keys if k}
    if not clean_keys or not checks:
        return
    repo_hash = hashlib.sha256(str(project_root.resolve()).encode("utf-8")).hexdigest()[:12]
    eff_env = effective_allowlist_env(project_root, contract.verification.env_allowlist, extra_env=extra_env)
    check_keys = [
        baseline_cache_key(
            ac,
            contract,
            project_root=project_root,
            effective_env=eff_env,
            frozen_digest=frozen_digest,
        )
        for ac in checks
        if ac.check and ac.check.strip()
    ]
    if not check_keys:
        return
    with ledger._tx(immediate=True) as conn:
        for base_key in clean_keys:
            for check_key in check_keys:
                conn.execute(
                    "DELETE FROM baselines WHERE repo_hash = ? AND base_commit = ? AND check_id = ?",
                    (repo_hash, base_key, check_key),
                )


def prepare_native_write_workspace(task_row: dict, run_row: dict, brief: TaskBrief, *,
                                   ledger: Ledger, paths: OhBrosPaths) -> dict:
    run_id, tid = task_row["run_id"], task_row["task_id"]
    run_dir = paths.runs_dir / run_id
    task_dir = run_dir / "tasks" / tid
    meta = task_dir / "native_workspace.json"
    project = Path(run_row["project_root"])
    attempt = int(task_row["attempt"]) + 1
    # An interrupted allocation must not look like a legacy main-workspace task.
    ledger.set_task_paths(tid, prompt_path=str(meta), worktree_path="")
    _, top, head = detect_git_repo(project)
    root = resolve_worktree_root(top or project, paths=paths).resolve()
    if root.is_relative_to((top or project).resolve()):
        raise ValueError("Native workspace root must be outside the project.")
    work = root / f"{run_id[:8]}-{tid}-a{attempt}-{uuid4().hex[:8]}"
    base = run_row.get("base_commit") or head
    if base:
        base = _integrated_upstream_tip(ledger, run_row, brief, top or project) or base
        root.mkdir(parents=True, exist_ok=True)
        _git(top or project, "worktree", "add", "--detach", str(work), base)
    ws = PreparedWorkspace("git_worktree" if base else "dir_snapshot", work, top or project, base, disposable=False)
    hydrated_baseline_dir: Path | None = None
    sibling_baseline_dir: Path | None = None
    try:
        contract = load_project_contract(project)
        int_snap: Path | None = None
        int_snap_digest: str | None = None
        snapshot_excludes = list(contract.snapshot_exclude)
        if not base:
            if run_dir.resolve().is_relative_to(project.resolve()):
                raise ValueError("Native snapshot storage must be outside the project.")
            baseline_snap = _ensure_run_baseline_snapshot(
                run_dir,
                project,
                paths=paths,
                extra_excludes=contract.snapshot_exclude,
                max_bytes=contract.max_snapshot_bytes,
                max_files=contract.max_snapshot_files,
            )
            int_snap = _resolve_non_git_integration_snapshot(run_row, run_dir, paths=paths)
            snapshot_source = baseline_snap
            if int_snap is not None:
                snapshot_source = int_snap
                snapshot_excludes = _integration_snapshot_excludes(contract)
            preflight_snapshot_budget(
                snapshot_source,
                work.parent,
                extra_excludes=snapshot_excludes,
                max_bytes=contract.max_snapshot_bytes,
                max_files=contract.max_snapshot_files,
                copies=1,
            )
            if int_snap is not None:
                int_snap_digest = _non_git_snapshot_digest(int_snap, snapshot_excludes)
            copy_tree_without_links(
                snapshot_source,
                work,
                extra_excludes=snapshot_excludes,
                max_bytes=contract.max_snapshot_bytes,
                max_files=contract.max_snapshot_files,
            )
        pre_git_untracked = _git_untracked_files(work) if base else set()
        hydration = hydrate_workspace(project_root=project, work_dir=work, read_only=False,
                                      attempt_dir=task_dir / f"a{attempt}", contract=contract)
        if not hydration.ok:
            raise ValueError(f"Native workspace hydration failed: {hydration.error}")
        hydrated_file_hashes = (
            _hash_git_hydrated_files(
                work,
                _git_untracked_files(work) - pre_git_untracked,
                copied_env_files=hydration.copied_env_files,
            )
            if base
            else {}
        )
        if not base and (int_snap is not None or hydration.steps_run or hydration.copied_env_files):
            # Preserve the starting tree (integration snapshot and/or hydrated files) under `baselines/`
            # AND sibling `{work.name}.baseline` so integrator + verifier always share the exact baseline.
            baselines_root = task_dir / "baselines"
            target_baseline = baselines_root / work.name
            hydrated_baseline_dir = target_baseline
            _copy_work_to_baseline_snapshot(
                work,
                target_baseline,
                contract=contract,
                excludes=snapshot_excludes,
            )
            sibling_baseline = work.parent / f"{work.name}.baseline"
            if is_reparse_or_symlink(sibling_baseline):
                raise WorkspaceSnapshotError(
                    f"Refusing symlink/reparse sibling baseline '{sibling_baseline}'."
                )
            sibling_baseline_dir = sibling_baseline
            _copy_work_to_baseline_snapshot(
                target_baseline,
                sibling_baseline,
                contract=contract,
                excludes=snapshot_excludes,
            )
        checks, patterns = _collect_all_checks_and_frozen(brief, contract)
        ws.allowed_reparse_targets.update(hydration.allowed_reparse_targets)
        with _file_mutex(paths.data_dir / "workspace_locks" / f"freeze-{run_id}.sqlite"):
            freeze_dir = freeze_test_paths(source_root=work, run_dir=run_dir, frozen_paths=patterns, base_commit=ws.base_commit)
        if contract.verification.baseline_required:
            ensure_baseline(ledger=ledger, project_root=project, base_commit=base, baseline_cwd=work,
                            checks=checks, contract=contract, extra_env=hydration.extra_env,
                            frozen_digest=compute_frozen_dir_digest(freeze_dir))
        if base and brief.handoff_mode == "carry_diff" and brief.carry_patch_path:
            _git(work, "apply", "--3way", "--whitespace=nowarn", brief.carry_patch_path)
        hints: dict[str, object] = dict(
            mode=ws.mode,
            base_commit=base,
            copied_env_files=hydration.copied_env_files,
            allowed_reparse=sorted(hydration.allowed_reparse),
            allowed_reparse_targets=ws.allowed_reparse_targets,
        )
        if base:
            hints["hydrated_file_hashes"] = hydrated_file_hashes
        if int_snap_digest is not None:
            hints["integration_snapshot_digest"] = int_snap_digest
        write_text_atomic(meta, json.dumps(hints))
        ledger.set_task_base_commit_used(tid, base)
        ledger.set_task_paths(tid, worktree_path=str(work), prompt_path=str(meta))
    except Exception:
        cleanup_workspace(ws)
        for leftover in (hydrated_baseline_dir, sibling_baseline_dir):
            if leftover is not None and leftover.exists():
                shutil.rmtree(leftover, ignore_errors=True)
        raise
    return dict(task_row, worktree_path=str(work), prompt_path=str(meta), base_commit_used=base)


def _refresh_git_native_worktree_from_integration(
    *,
    run_id: str,
    task_id: str,
    task_row: dict,
    run_row: dict,
    brief: TaskBrief,
    work: Path,
    project: Path,
    run_dir: Path,
    task_dir: Path,
    meta: Path,
    hints: dict,
    ledger: Ledger,
    paths: OhBrosPaths,
) -> tuple[str, str]:
    is_git, toplevel, _ = detect_git_repo(project)
    if not is_git or toplevel is None:
        return ("error", f"Project '{project}' is not a Git repository.")
    try:
        _checked_worktree(work, project)
    except (OSError, ValueError, RuntimeError, SubprocessError) as exc:
        return ("error", f"Invalid Git native worktree '{work}': {exc}")

    target_tip = ""
    raw_branch = str(run_row.get("integration_branch") or "").strip()
    if raw_branch:
        try:
            target_tip = _git(
                toplevel, "rev-parse", "--verify", "--quiet", f"refs/heads/{raw_branch}^{{commit}}"
            ).decode("utf-8", "replace").strip()
        except (OSError, ValueError, RuntimeError, SubprocessError) as exc:
            return ("error", f"Unable to resolve integration branch '{raw_branch}': {exc}")
        if not target_tip:
            return ("error", f"Integration branch '{raw_branch}' resolved to an empty commit.")
    elif brief.depends_on:
        getter = getattr(ledger, "get_latest_integrated_commit", None)
        dep_ids = _expand_dependency_ancestors(ledger, run_id, brief.depends_on)
        upstream = getter(run_id, dep_ids) if callable(getter) else None
        if upstream:
            try:
                target_tip = _git(
                    toplevel, "rev-parse", "--verify", "--quiet", f"{upstream}^{{commit}}"
                ).decode("utf-8", "replace").strip()
            except (OSError, ValueError, RuntimeError, SubprocessError) as exc:
                return ("error", f"Unable to resolve upstream integrated commit '{upstream}': {exc}")

    if not target_tip:
        return ("already_synced", "No Git integration branch or upstream integrated commit yet.")

    try:
        work_head = _git(work, "rev-parse", "HEAD").decode("utf-8", "replace").strip()
    except (OSError, ValueError, RuntimeError, SubprocessError) as exc:
        return ("error", f"Unable to read HEAD of native Git worktree '{work}': {exc}")

    current_base = str(task_row.get("base_commit_used") or "").strip()
    if current_base and work_head != current_base and work_head != target_tip:
        return (
            "dirty_conflict",
            f"Native Git worktree HEAD '{work_head[:12]}' diverged from base '{current_base[:12]}'.",
        )

    if current_base == target_tip and work_head == target_tip:
        return ("already_synced", f"Native Git worktree already synced at {target_tip[:12]}.")

    contract = load_project_contract(project)
    ws = PreparedWorkspace("git_worktree", work, toplevel, current_base or work_head)
    raw_targets = hints.get("allowed_reparse_targets", {})
    if isinstance(raw_targets, dict):
        ws.allowed_reparse_targets.update(raw_targets)
    copied = set(hints.get("copied_env_files", [])).intersection(
        p.strip().replace("\\", "/").lstrip("/") for p in contract.env_files_copy_allowlist
    )
    changes = observe_workspace_changes(ws, read_only=False, write_scope=brief.write_scope)
    untouched_hydrated = _untouched_hydrated_files(work, hints, changes.untracked_files)
    ignored = copied.intersection(changes.untracked_files) | untouched_hydrated
    dirty_diffs = [p for p in changes.diff_files if p not in ignored]
    dirty_untracked = [p for p in changes.untracked_files if p not in ignored]
    if dirty_diffs or dirty_untracked or changes.reparse_violations or changes.head_moved:
        return (
            "dirty_conflict",
            f"Native Git worktree '{work}' has local edits; refusing to overwrite.",
        )

    old_meta_text = meta.read_text("utf-8")
    cur_attempt = int(task_row.get("attempt") or 0)
    eff_attempt = max(1, cur_attempt if task_row.get("state") == TaskState.RUNNING.value else cur_attempt + 1)
    keep_untracked = {
        p.replace("\\", "/").lstrip("/")
        for p in changes.untracked_files
        if p not in untouched_hydrated
    }
    removed_hydrated: list[tuple[str, bytes]] = []
    checked_out = False
    pre_untracked: set[str] | None = None
    post_untracked: set[str] | None = None
    try:
        for rel in sorted(untouched_hydrated):
            norm = rel.replace("\\", "/").lstrip("/")
            full = resolve_inside(work, norm)
            if full is None or is_reparse_or_symlink(full) or not full.is_file():
                continue
            removed_hydrated.append((norm, full.read_bytes()))
            full.unlink()
            prune_empty_parents(full, work)
        checked_out = True
        _git(work, "checkout", "--detach", target_tip)
        _git(work, "reset", "--hard", target_tip)
        pre_untracked = _git_untracked_files(work)
        hydration = hydrate_workspace(
            project_root=project,
            work_dir=work,
            read_only=False,
            attempt_dir=task_dir / f"a{eff_attempt}",
            contract=contract,
        )
        if not hydration.ok:
            raise ValueError(f"Native workspace hydration failed during refresh: {hydration.error}")
        post_untracked = _git_untracked_files(work)
        new_hydrated_hashes = _hash_git_hydrated_files(
            work,
            post_untracked - pre_untracked,
            copied_env_files=hydration.copied_env_files,
        )
        checks, patterns = _collect_all_checks_and_frozen(brief, contract)
        with _file_mutex(paths.data_dir / "workspace_locks" / f"freeze-{run_id}.sqlite"):
            freeze_dir = freeze_test_paths(
                source_root=work, run_dir=run_dir, frozen_paths=patterns, base_commit=target_tip
            )
        if contract.verification.baseline_required and checks:
            frozen_digest = compute_frozen_dir_digest(freeze_dir)
            _invalidate_baseline_cache(
                ledger,
                project_root=project,
                base_keys={current_base, target_tip},
                checks=checks,
                contract=contract,
                extra_env=hydration.extra_env,
                frozen_digest=frozen_digest,
            )
            ensure_baseline(
                ledger=ledger,
                project_root=project,
                base_commit=target_tip,
                baseline_cwd=work,
                checks=checks,
                contract=contract,
                extra_env=hydration.extra_env,
                frozen_digest=frozen_digest,
            )
        new_hints: dict[str, object] = dict(
            mode="git_worktree",
            base_commit=target_tip,
            copied_env_files=hydration.copied_env_files,
            allowed_reparse=sorted(hydration.allowed_reparse),
            allowed_reparse_targets=dict(hydration.allowed_reparse_targets),
            hydrated_file_hashes=new_hydrated_hashes,
        )
        write_text_atomic(meta, json.dumps(new_hints))
        ledger.set_task_base_commit_used(task_id, target_tip)
    except Exception as exc:
        def _cleanup_new_h2_untracked() -> None:
            if pre_untracked is None:
                return
            try:
                cur_untracked = _git_untracked_files(work)
            except (OSError, ValueError, RuntimeError, SubprocessError):
                cur_untracked = set(post_untracked or ())
            for rel in sorted(cur_untracked - pre_untracked - keep_untracked):
                if _SNAPSHOT_ENV_DIRS.intersection(Path(rel).parts):
                    continue
                target = resolve_inside(work, rel)
                if target is None or not os.path.lexists(target):
                    continue
                try:
                    remove_entry(target)
                    prune_empty_parents(target, work)
                except OSError:
                    pass

        _cleanup_new_h2_untracked()
        if checked_out and work_head:
            try:
                _git(work, "checkout", "--detach", work_head)
                _git(work, "reset", "--hard", work_head)
            except (OSError, ValueError, RuntimeError, SubprocessError):
                pass
        _cleanup_new_h2_untracked()
        for orig_rel, orig_bytes in removed_hydrated:
            try:
                dst = resolve_inside(work, orig_rel)
                if dst is None:
                    continue
                if os.path.lexists(dst) and (is_reparse_or_symlink(dst) or dst.is_dir()):
                    remove_entry(dst)
                dst.parent.mkdir(parents=True, exist_ok=True)
                dst.write_bytes(orig_bytes)
            except OSError:
                pass
        try:
            write_text_atomic(meta, old_meta_text)
        except OSError:
            pass
        return ("error", str(exc))
    return ("refreshed", f"Refreshed native Git worktree to integration tip {target_tip[:12]}.")


def refresh_native_worktree_from_integration(
    run_id: str,
    task_id: str,
    ledger: Ledger,
    paths: OhBrosPaths,
) -> tuple[str, str]:
    """Refresh an untouched native write worktree (Git or non-Git) from the run's integration state.

    Returns `(status, detail)` where `status` is one of:
    - `"refreshed"`: clean worktree was updated to the latest integration snapshot / branch tip;
    - `"already_synced"`: no upstream integration yet or worktree already matches integration;
    - `"dirty_conflict"`: worktree has local edits differing from its starting baseline (refused);
    - `"error"`: invalid metadata, missing/symlinked integration snapshot, Git error, or hydration failure.
    """
    task_row = ledger.get_task(task_id)
    run_row = ledger.get_run(run_id)
    if task_row is None or run_row is None or task_row.get("run_id") != run_id:
        return ("error", f"Task '{task_id}' not found in run '{run_id}'.")
    if str(task_row.get("agent_id") or "") != "native:self":
        return ("already_synced", "Task is not a native:self writer.")
    if task_row.get("state") not in (TaskState.PREPARED.value, TaskState.RUNNING.value):
        return ("already_synced", f"Task state '{task_row.get('state')}' is not eligible for refresh.")
    try:
        brief = TaskBrief.model_validate_json(task_row["brief_json"])
    except (ValueError, TypeError) as exc:
        return ("error", f"Invalid task brief JSON: {exc}")
    if brief.access != AccessMode.WRITE:
        return ("already_synced", "Read-only native task does not use a write worktree.")

    run_dir = paths.runs_dir / run_id
    task_dir = run_dir / "tasks" / task_id
    meta = task_dir / "native_workspace.json"
    work_str = str(task_row.get("worktree_path") or "").strip()
    prompt_str = str(task_row.get("prompt_path") or "").strip()
    if not work_str or not prompt_str or Path(prompt_str) != meta or not meta.is_file():
        return ("error", "Missing native workspace metadata or worktree path.")

    project = Path(run_row["project_root"])
    work = Path(work_str)
    if (
        is_reparse_or_symlink(work)
        or not work.is_dir()
        or work.resolve() != work
        or work.is_relative_to(project.resolve())
    ):
        return ("error", f"Invalid native worktree path '{work}'.")

    try:
        old_meta_text = meta.read_text("utf-8")
        hints = json.loads(old_meta_text)
    except (OSError, ValueError) as exc:
        return ("error", f"Unable to read native workspace metadata: {exc}")
    if not isinstance(hints, dict):
        return ("error", "Invalid native workspace metadata JSON.")

    is_git_task = bool(
        run_row.get("base_commit")
        or task_row.get("base_commit_used")
        or hints.get("mode") == "git_worktree"
    )
    if is_git_task:
        return _refresh_git_native_worktree_from_integration(
            run_id=run_id,
            task_id=task_id,
            task_row=task_row,
            run_row=run_row,
            brief=brief,
            work=work,
            project=project,
            run_dir=run_dir,
            task_dir=task_dir,
            meta=meta,
            hints=hints,
            ledger=ledger,
            paths=paths,
        )

    # Non-Git: validate integration snapshot first (fails closed if missing/reparse/outside/symlinked run_dir).
    try:
        int_snap = _resolve_non_git_integration_snapshot(run_row, run_dir, paths=paths)
    except (WorkspaceSnapshotError, OSError, ValueError) as exc:
        return ("error", str(exc))
    if int_snap is None:
        return ("already_synced", "No non-Git integration snapshot yet.")

    contract = load_project_contract(project)
    snapshot_excludes = _integration_snapshot_excludes(contract)
    baselines_root = task_dir / "baselines"
    target_baseline = baselines_root / work.name
    sibling_baseline = work.parent / f"{work.name}.baseline"
    if is_reparse_or_symlink(target_baseline):
        return ("error", f"Refusing symlink/reparse task baseline '{target_baseline}'.")
    if is_reparse_or_symlink(sibling_baseline):
        return ("error", f"Refusing symlink/reparse sibling baseline '{sibling_baseline}'.")
    current_baseline = _resolve_non_git_task_baseline(task_dir, run_dir, work)
    if is_reparse_or_symlink(current_baseline) or not current_baseline.is_dir():
        return ("error", f"Missing or invalid baseline directory '{current_baseline}'.")

    # Skip redundant refresh when the worktree baseline already matches integration/snapshot
    # (so legitimate local edits on an already-synced worktree are never rejected as `dirty_conflict`).
    # Compare against the pre-hydration `integration_snapshot_digest` when recorded so custom hydration
    # outputs in `target_baseline` never trigger a false `dirty_conflict`.
    try:
        preflight_snapshot_budget(
            int_snap,
            work.parent,
            extra_excludes=snapshot_excludes,
            max_bytes=contract.max_snapshot_bytes,
            max_files=contract.max_snapshot_files,
            min_free_bytes=0,
            copies=1,
        )
        current_int_digest = _non_git_snapshot_digest(int_snap, snapshot_excludes)
        if "integration_snapshot_digest" in hints:
            recorded_int_digest = hints.get("integration_snapshot_digest")
            if (
                isinstance(recorded_int_digest, str)
                and recorded_int_digest == current_int_digest
                and target_baseline.is_dir()
                and not is_reparse_or_symlink(target_baseline)
            ):
                return ("already_synced", "Native non-Git worktree already matches integration/snapshot.")
        else:
            cur_filtered = _filtered_snapshot_hashes(current_baseline, snapshot_excludes)
            int_filtered = _filtered_snapshot_hashes(int_snap, snapshot_excludes)
            if cur_filtered == int_filtered and (
                (target_baseline.is_dir() and not is_reparse_or_symlink(target_baseline))
                or current_baseline == run_dir / "baseline_snapshot"
            ):
                return ("already_synced", "Native non-Git worktree already matches integration/snapshot.")
    except (WorkspaceSnapshotError, OSError, ValueError) as exc:
        return ("error", str(exc))

    # Refuse to overwrite if the worker has already made any edits relative to its current baseline.
    ws = PreparedWorkspace(
        "dir_snapshot",
        work,
        project,
        None,
        baseline_dir=current_baseline,
        baseline_hashes=snapshot_directory_hashes(current_baseline),
    )
    raw_targets = hints.get("allowed_reparse_targets", {})
    if isinstance(raw_targets, dict):
        ws.allowed_reparse_targets.update(raw_targets)
    copied = set(hints.get("copied_env_files", [])).intersection(
        p.strip().replace("\\", "/").lstrip("/") for p in contract.env_files_copy_allowlist
    )
    changes = observe_workspace_changes(ws, read_only=False, write_scope=brief.write_scope)
    touched_names = set(changes.diff_files) | set(changes.untracked_files)
    ignored = copied | {p for p in touched_names if _SNAPSHOT_ENV_DIRS.intersection(Path(p).parts[:-1])}
    dirty_diffs = [p for p in changes.diff_files if p not in ignored]
    dirty_untracked = [p for p in changes.untracked_files if p not in ignored]
    if dirty_diffs or dirty_untracked or changes.reparse_violations:
        return (
            "dirty_conflict",
            f"Native non-Git worktree '{work}' has local edits; refusing to overwrite.",
        )

    checks, patterns = _collect_all_checks_and_frozen(brief, contract)
    old_base_key = (
        baseline_identity(current_baseline, None)[0]
        if (contract.verification.baseline_required and checks)
        else ""
    )

    baselines_root.mkdir(parents=True, exist_ok=True)
    token = uuid4().hex[:8]
    staged_work = work.parent / f".{work.name}.refresh-{token}"
    staged_baseline = baselines_root / f".{work.name}.refresh-{token}"
    staged_sibling = work.parent / f".{work.name}.baseline-refresh-{token}"
    backup_work = work.parent / f".{work.name}.old-{token}"
    backup_baseline = baselines_root / f".{work.name}.old-{token}"
    backup_sibling = work.parent / f".{work.name}.baseline-old-{token}"

    work_moved = False
    work_swapped = False
    baseline_moved = False
    baseline_swapped = False
    sibling_moved = False
    sibling_swapped = False
    try:
        preflight_snapshot_budget(
            int_snap,
            work.parent,
            extra_excludes=snapshot_excludes,
            max_bytes=contract.max_snapshot_bytes,
            max_files=contract.max_snapshot_files,
            copies=1,
        )
        copy_tree_without_links(
            int_snap,
            staged_work,
            extra_excludes=snapshot_excludes,
            max_bytes=contract.max_snapshot_bytes,
            max_files=contract.max_snapshot_files,
        )

        # Swap staged tree into the FINAL `work` path FIRST so hydration (venvs, console scripts,
        # editable installs) runs in-place at `work` and never bakes dead `staged_work` paths.
        os.rename(work, backup_work)
        work_moved = True
        os.rename(staged_work, work)
        work_swapped = True

        cur_attempt = int(task_row.get("attempt") or 0)
        eff_attempt = max(1, cur_attempt if task_row.get("state") == TaskState.RUNNING.value else cur_attempt + 1)
        hydration = hydrate_workspace(
            project_root=project,
            work_dir=work,
            read_only=False,
            attempt_dir=task_dir / f"a{eff_attempt}",
            contract=contract,
        )
        if not hydration.ok:
            raise ValueError(f"Native workspace hydration failed during refresh: {hydration.error}")

        _copy_work_to_baseline_snapshot(
            work,
            staged_baseline,
            contract=contract,
            excludes=snapshot_excludes,
        )
        _copy_work_to_baseline_snapshot(
            staged_baseline,
            staged_sibling,
            contract=contract,
            excludes=snapshot_excludes,
        )

        if target_baseline.exists() or is_reparse_or_symlink(target_baseline):
            os.rename(target_baseline, backup_baseline)
            baseline_moved = True
        os.rename(staged_baseline, target_baseline)
        baseline_swapped = True

        if sibling_baseline.exists() or is_reparse_or_symlink(sibling_baseline):
            os.rename(sibling_baseline, backup_sibling)
            sibling_moved = True
        os.rename(staged_sibling, sibling_baseline)
        sibling_swapped = True

        with _file_mutex(paths.data_dir / "workspace_locks" / f"freeze-{run_id}.sqlite"):
            freeze_dir = freeze_test_paths(
                source_root=work, run_dir=run_dir, frozen_paths=patterns, base_commit=None
            )
        if contract.verification.baseline_required and checks:
            frozen_digest = compute_frozen_dir_digest(freeze_dir)
            new_work_key = baseline_identity(work, None)[0]
            new_snap_key = baseline_identity(target_baseline, None)[0]
            _invalidate_baseline_cache(
                ledger,
                project_root=project,
                base_keys={old_base_key, new_work_key, new_snap_key},
                checks=checks,
                contract=contract,
                extra_env=hydration.extra_env,
                frozen_digest=frozen_digest,
            )
            ensure_baseline(
                ledger=ledger,
                project_root=project,
                base_commit=None,
                baseline_cwd=work,
                checks=checks,
                contract=contract,
                extra_env=hydration.extra_env,
                frozen_digest=frozen_digest,
            )

        new_hints = dict(
            mode="dir_snapshot",
            base_commit=None,
            copied_env_files=hydration.copied_env_files,
            allowed_reparse=sorted(hydration.allowed_reparse),
            allowed_reparse_targets=dict(hydration.allowed_reparse_targets),
            integration_snapshot_digest=current_int_digest,
        )
        write_text_atomic(meta, json.dumps(new_hints))
    except Exception as exc:
        if sibling_swapped and sibling_baseline.exists():
            try:
                os.rename(sibling_baseline, staged_sibling)
            except OSError:
                pass
        if sibling_moved and backup_sibling.exists() and not sibling_baseline.exists():
            try:
                os.rename(backup_sibling, sibling_baseline)
            except OSError:
                pass
        if baseline_swapped and target_baseline.exists():
            try:
                os.rename(target_baseline, staged_baseline)
            except OSError:
                pass
        if baseline_moved and backup_baseline.exists() and not target_baseline.exists():
            try:
                os.rename(backup_baseline, target_baseline)
            except OSError:
                pass
        if work_swapped and work.exists():
            try:
                os.rename(work, staged_work)
            except OSError:
                pass
        if work_moved and backup_work.exists() and not work.exists():
            try:
                os.rename(backup_work, work)
            except OSError:
                pass
        try:
            write_text_atomic(meta, old_meta_text)
        except OSError:
            pass
        for leftover in (staged_work, staged_baseline, staged_sibling):
            if leftover.exists():
                shutil.rmtree(leftover, ignore_errors=True)
        return ("error", str(exc))

    legacy_snap = task_dir / "snapshots" / work.name
    for old_dir in (backup_work, backup_baseline, backup_sibling, legacy_snap):
        if old_dir.exists():
            shutil.rmtree(old_dir, ignore_errors=True)
    return ("refreshed", f"Refreshed native non-Git worktree '{work.name}' from integration/snapshot.")


def refresh_non_git_native_worktree_from_integration(
    run_id: str,
    task_id: str,
    ledger: Ledger,
    paths: OhBrosPaths,
) -> bool:
    """Backward-compatible wrapper returning True iff a non-Git native write worktree was refreshed."""
    task_row = ledger.get_task(task_id)
    run_row = ledger.get_run(run_id)
    if task_row is None or run_row is None or task_row.get("run_id") != run_id:
        return False
    if run_row.get("base_commit") or task_row.get("base_commit_used"):
        return False
    status, detail = refresh_native_worktree_from_integration(run_id, task_id, ledger, paths)
    if status == "error" and "integration_worktree" in detail:
        raise WorkspaceSnapshotError(detail)
    return status == "refreshed"


def _snapshot_diff(snapshot: Path, work: Path, names: list[str]) -> bytes:
    chunks = []
    for name in sorted(names):
        old, new = snapshot / name, work / name
        before = old.read_bytes() if old.is_file() else b""
        after = new.read_bytes() if new.is_file() else b""
        chunks.append(f"diff --git a/{name} b/{name}\n".encode())
        if b"\x00" in before or b"\x00" in after:
            chunks.append(f"Binary file {name} changed\n".encode())
        else:
            for rec in difflib.diff_bytes(
                difflib.unified_diff, before.splitlines(True), after.splitlines(True),
                f"a/{name}".encode() if old.exists() else b"/dev/null",
                f"b/{name}".encode() if new.exists() else b"/dev/null",
            ):
                chunks.append(rec if rec.endswith(b"\n") else rec + b"\n")
        if not chunks[-1].endswith(b"\n"):
            chunks.append(b"\n")
    return b"".join(chunks)


def _record_budget(obs: ObservedReport, ws: PreparedWorkspace, brief: TaskBrief, contract: ProjectContract) -> None:
    touched = sorted(set(obs.diff_files) | set(obs.untracked_files))
    obs.diff_sha256 = compute_workspace_diff_sha256(ws.work_dir, touched)
    stats = compute_diff_budget_stats(ws.work_dir, ws=ws, touched_files=touched, baseline_dir=ws.baseline_dir,
                                      regression_test_paths=contract.verification.regression_test_paths)
    obs.budget_violations = _budget_violations(brief, stats)
    if obs.budget_violations:
        obs.failure_signature = "diff_budget_exceeded"
        raise ValueError("diff_budget_exceeded: " + ", ".join(obs.budget_violations))


def verify_native_write_submission(task_row: dict, run_row: dict, brief: TaskBrief, *, attempt: int,
                                   raw_report: str, files_touched: list[str], duration_s: float,
                                   claimed_succeeded: bool, ledger: Ledger, paths: OhBrosPaths,
                                   ) -> tuple[TaskState, ObservedReport]:
    run_dir = paths.runs_dir / task_row["run_id"]
    task_dir = run_dir / "tasks" / task_row["task_id"]
    attempt_dir = task_dir / f"a{attempt}"
    project = Path(run_row["project_root"])
    obs = ObservedReport(agent_id=task_row["agent_id"], family=task_row["family"], model=task_row["model"],
                         effort=task_row["effort"], cwd=str(project), duration_s=round(duration_s, 2),
                         exit_code=0 if claimed_succeeded else 1, report_artifact_ref=str(attempt_dir / "report.md"))
    if not claimed_succeeded:
        obs.failure_kind = FailureKind.CRASH
    claimed_state = TaskState.SUCCEEDED if claimed_succeeded else TaskState.FAILED
    try:
        contract = load_project_contract(project)
        checks, patterns = _collect_all_checks_and_frozen(brief, contract)
        if not task_row["prompt_path"]:
            # Imported ready_task rows have no preparation receipt. Project-wide checks on those
            # rows still run at integration; a task-specific executable AC requires isolated evidence.
            if any((ac.check or "").strip() for ac in brief.acceptance_criteria):
                raise ValueError("Missing native workspace preparation for executable task checks.")
            _, top, head = detect_git_repo(project)
            root = top or project
            legacy = PreparedWorkspace("git_worktree" if head else "dir_snapshot", root, project, run_row.get("base_commit") or head,
                                       baseline_dir=run_dir / "baseline_snapshot")
            obs.diff_files = [(project / p).resolve().relative_to(root.resolve()).as_posix() for p in files_touched]
            if obs.diff_files and not head and not (run_dir / "baseline_snapshot").is_dir():
                raise ValueError("Missing native workspace baseline for reported edits.")
            _record_budget(obs, legacy, brief, contract)
            return claimed_state, obs
        meta = task_dir / "native_workspace.json"
        if Path(task_row["prompt_path"]) != meta or not meta.is_file() or not task_row["worktree_path"]:
            raise ValueError("Missing native workspace metadata or worktree.")
        hints = json.loads(meta.read_text("utf-8"))
        if not isinstance(hints, dict):
            raise ValueError("Expected an object in native workspace metadata.")
        for field in ("copied_env_files", "allowed_reparse"):
            entries = hints.get(field, [])
            if not isinstance(entries, list) or not all(isinstance(path, str) for path in entries):
                raise ValueError(f"Invalid native workspace hint: {field}")
        work = Path(task_row["worktree_path"])
        if not work.is_dir() or work.resolve() != work or work.is_relative_to(project.resolve()):
            raise ValueError("Invalid native workspace path.")
        base = task_row["base_commit_used"]
        ws = PreparedWorkspace("git_worktree" if base else "dir_snapshot", work, project, base)
        snapshot = _resolve_non_git_task_baseline(task_dir, run_dir, work)
        if base:
            _checked_worktree(work, project)
        elif snapshot.is_dir() and not is_reparse_or_symlink(snapshot):
            ws.baseline_dir = snapshot
            ws.baseline_hashes = snapshot_directory_hashes(snapshot)
        else:
            raise ValueError("Missing native workspace baseline snapshot.")
        copied = set(hints.get("copied_env_files", [])).intersection(
            p.strip().replace("\\", "/").lstrip("/") for p in contract.env_files_copy_allowlist
        )
        trusted_write_reparse: set[str] = set()  # hydrate only grants the node_modules junction to read-only tasks.
        ws.allowed_reparse = set(hints.get("allowed_reparse", [])) & trusted_write_reparse

        ws.allowed_reparse_targets.update(hints.get("allowed_reparse_targets", {}))

        def observe() -> tuple[WorkspaceObservation, set[str]]:
            changes = observe_workspace_changes(ws, read_only=False, write_scope=brief.write_scope)
            untouched_hydrated = (
                _untouched_hydrated_files(work, hints, changes.untracked_files) if base else set()
            )
            ignored = copied.intersection(changes.untracked_files) | untouched_hydrated
            if not base:
                names = set(changes.diff_files) | set(changes.untracked_files)
                ignored = copied | {p for p in names if _SNAPSHOT_ENV_DIRS.intersection(Path(p).parts[:-1])}
            changes.diff_files = [p for p in changes.diff_files if p not in ignored]
            changes.untracked_files = [p for p in changes.untracked_files if p not in ignored]
            changes.scope_violations = [p for p in changes.scope_violations if p not in ignored]
            return changes, untouched_hydrated

        freeze_dir = resolve_freeze_dir(run_dir, base_commit=ws.base_commit, frozen_paths=patterns)
        before, _ = observe()
        tampered = detect_test_tampering(work_dir=work, freeze_dir=freeze_dir)
        if (files_touched and not (before.diff_files or before.untracked_files or before.reparse_violations
                                  or before.head_moved or tampered)):
            claimed_paths = {Path(p).as_posix() for p in files_touched}
            if base:
                _, top, _ = detect_git_repo(project)
                git_root = (top or project).resolve()
                prefix = project.resolve().relative_to(git_root)
                relative_paths = set()
                for name in map(Path, claimed_paths):
                    anchor = git_root if name.is_relative_to(prefix) else project
                    relative_paths.add((anchor / name).resolve().relative_to(git_root).as_posix())
                claimed_paths = relative_paths
                status = _git(git_root, "--literal-pathspecs", "status", "--porcelain=v1", "--no-renames", "-z", "-uall",
                              "--", *sorted(claimed_paths))
                dirty = {p[3:].decode("utf-8", "surrogateescape") for p in status.split(b"\0") if p}
            else:
                main_hashes = snapshot_directory_hashes(project)
                original = snapshot_directory_hashes(run_dir / "baseline_snapshot")
                dirty = {p for p in claimed_paths if main_hashes.get(p) != original.get(p)}
            if dirty:
                if not claimed_paths.issubset(dirty):
                    raise ValueError("Some claimed main-workspace edits could not be verified.")
                if any((ac.check or "").strip() for ac in checks):
                    raise ValueError("Claimed edits are in the main workspace; executable checks require isolated edits.")
                obs.diff_files = sorted(claimed_paths)
                main = PreparedWorkspace(ws.mode, git_root if base else project, project, base, baseline_dir=run_dir / "baseline_snapshot")
                _record_budget(obs, main, brief, contract)
                return claimed_state, obs
        obs.cwd = str(work)
        reverted = enforce_and_revert_out_of_scope(
            ws, before, attempt_dir=attempt_dir, read_only=False, write_scope=brief.write_scope,
            protected_paths=contract.protected_paths, allow_dependency_changes=brief.allow_dependency_changes,
            baseline_snapshot_dir=snapshot,
        )
        after, after_untouched_hydrated = observe()
        obs.diff_files, obs.untracked_files = after.diff_files, after.untracked_files
        obs.added_lines, obs.removed_lines = after.added_lines, after.removed_lines
        obs.scope_violations = sorted(set(before.scope_violations) | set(reverted.protected_violations))
        obs.reverted_violations, obs.revert_failures = reverted.reverted_files, reverted.revert_failures
        obs.reverted_patch_ref = reverted.reverted_patch_ref
        obs.reparse_violations = sorted(set(before.reparse_violations) | set(after.reparse_violations))
        obs.head_moved = before.head_moved or after.head_moved
        obs.tampered_files, obs.test_tampering_detected = tampered, bool(tampered)
        if obs.reparse_violations or obs.head_moved or obs.revert_failures:
            raise ValueError("Native workspace failed scope, reparse or HEAD verification.")
        patch = attempt_dir / "diff.patch"
        excluded_artifacts = sorted(
            (
                copied
                | {p.replace("\\", "/").lstrip("/") for p in after_untouched_hydrated}
            ).difference(after.diff_files)
        )
        if base:
            export_task_patch_git(
                work,
                base,
                patch,
                write_scope=brief.write_scope,
                exclude_paths=tuple(excluded_artifacts),
            )
        else:
            write_bytes_atomic(patch, _snapshot_diff(snapshot, work, after.diff_files + after.untracked_files))
        obs.diff_artifact_ref = str(patch)
        _record_budget(obs, ws, brief, contract)
        manifest = attempt_dir / "hydration_manifest.json"
        if excluded_artifacts or (
            base
            and hints.get("hydrated_file_hashes")
            and manifest.is_file()
            and not is_reparse_or_symlink(manifest)
        ):
            manifest_data: dict[str, Any] = {}
            if manifest.is_file() and not is_reparse_or_symlink(manifest):
                try:
                    loaded = json.loads(manifest.read_text("utf-8"))
                    if isinstance(loaded, dict):
                        manifest_data = loaded
                except (OSError, ValueError):
                    manifest_data = {}
            if manifest_data.get("copied_env_files") != excluded_artifacts or not manifest.is_file():
                manifest_data["copied_env_files"] = excluded_artifacts
                write_text_atomic(manifest, json.dumps(manifest_data))
        extra_env = {}
        if (contract.hydration.mode != "none" and contract.hydration.rust.isolated_target_dir
                and (work / "Cargo.toml").is_file()):
            extra_env["CARGO_TARGET_DIR"] = str(work / ".oh-bros-cargo-target")
            if shutil.which("sccache"):
                extra_env["RUSTC_WRAPPER"] = "sccache"
        baseline_map = {}
        if contract.verification.baseline_required and checks:
            repo_hash = hashlib.sha256(str(project.resolve()).encode()).hexdigest()[:12]
            key = base or baseline_identity(snapshot, None)[0]
            eff_env = effective_allowlist_env(project, contract.verification.env_allowlist, extra_env=extra_env)
            frozen_digest = compute_frozen_dir_digest(freeze_dir)
            for ac in checks:
                cached = ledger.get_baseline(
                    repo_hash=repo_hash,
                    base_commit=key,
                    check_id=baseline_cache_key(ac, contract, project_root=project, effective_env=eff_env, frozen_digest=frozen_digest),
                )
                if cached is not None:
                    baseline_map[ac.id] = cached
        result = verify_with_frozen_overlay(work_dir=work, project_root=project, checks=checks, contract=contract,
                                            freeze_dir=freeze_dir, baseline_map=baseline_map, extra_env=extra_env)
        obs.checks = result.checks
        obs.tampered_files = sorted(set(tampered) | set(result.tampered_files))
        obs.test_tampering_detected = bool(obs.tampered_files) or result.test_tampering_detected
        obs.preexisting_failures, obs.newly_failed_cases = result.preexisting_failures, result.newly_failed_cases
        obs.overlay_errors, obs.unrestored_artifacts = result.overlay_errors, result.unrestored_artifacts
        obs.hidden_added_files = result.hidden_added_files
        if not result.all_passed or obs.test_tampering_detected or any(not check.passed for check in obs.checks):
            raise ValueError("Native workspace verification failed.")
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, SubprocessError) as exc:
        obs.failure_detail = f"Native workspace: {exc}"[:600]
        obs.failure_kind, obs.exit_code = FailureKind.CRASH, 1
        return TaskState.FAILED, obs
    return claimed_state, obs
