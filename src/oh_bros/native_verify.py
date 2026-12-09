"""Host-owned workspace preparation and evidence collection for native:self writers."""

from __future__ import annotations

import difflib
import errno
import fnmatch
import hashlib
import json
import os
import shutil
from collections.abc import Callable
from pathlib import Path
from subprocess import SubprocessError
from uuid import uuid4

from oh_bros.contracts import AccessMode, FailureKind, ObservedReport, TaskBrief, TaskState
from oh_bros.paths import OhBrosPaths, resolve_worktree_root
from oh_bros.quality.baseline import baseline_cache_key, baseline_identity, compute_frozen_dir_digest, effective_allowlist_env, ensure_baseline
from oh_bros.quality.verifier import detect_test_tampering, freeze_test_paths, resolve_freeze_dir, verify_with_frozen_overlay
from oh_bros.runner import (
    _NON_GIT_INTEGRATION_EXCLUDES, _budget_violations, _collect_all_checks_and_frozen, _ensure_run_baseline_snapshot,
    _file_mutex, _integrated_upstream_tip, _resolve_non_git_integration_snapshot,
)
from oh_bros.storage.artifacts import write_bytes_atomic, write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.hydrate import hydrate_workspace
from oh_bros.workspace.integrator import _checked_worktree, _git, export_task_patch_git
from oh_bros.workspace.isolation import (
    DEFAULT_MAX_SNAPSHOT_BYTES, DEFAULT_MAX_SNAPSHOT_FILES, IS_WINDOWS, PreparedWorkspace, WorkspaceSnapshotError,
    cleanup_workspace, copy_tree_without_links, detect_git_repo, compute_diff_budget_stats,
    compute_workspace_diff_sha256, is_reparse_or_symlink, is_secret_filename, observe_workspace_changes,
    preflight_snapshot_budget, snapshot_directory_hashes,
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


def _filtered_snapshot_hashes(root: Path, excludes: list[str]) -> dict[str, str]:
    patterns = _normalized_exclude_patterns(excludes)
    raw_hashes = snapshot_directory_hashes(root)
    filtered: dict[str, str] = {}
    for rel, digest in raw_hashes.items():
        parts = Path(rel).parts
        name = parts[-1] if parts else rel
        if any((part.casefold() if IS_WINDOWS else part) in _SNAPSHOT_ENV_DIRS for part in parts):
            continue
        if is_secret_filename(name):
            continue
        if _matches_snapshot_exclude(name, rel, patterns):
            continue
        filtered[rel] = digest
    return filtered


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
    hydrated_snapshot_dir: Path | None = None
    try:
        contract = load_project_contract(project)
        int_snap: Path | None = None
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
            int_snap = _resolve_non_git_integration_snapshot(run_row, run_dir)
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
            copy_tree_without_links(
                snapshot_source,
                work,
                extra_excludes=snapshot_excludes,
                max_bytes=contract.max_snapshot_bytes,
                max_files=contract.max_snapshot_files,
            )
        hydration = hydrate_workspace(project_root=project, work_dir=work, read_only=False,
                                      attempt_dir=task_dir / f"a{attempt}", contract=contract)
        if not hydration.ok:
            raise ValueError(f"Native workspace hydration failed: {hydration.error}")
        if not base and (int_snap is not None or hydration.steps_run or hydration.copied_env_files):
            # Preserve the starting tree (integration snapshot and/or hydrated files) for non-Git diffs & reverts.
            snapshots_root = task_dir / "snapshots"
            target_snap = snapshots_root / work.name
            hydrated_snapshot_dir = target_snap
            _copy_work_to_baseline_snapshot(
                work,
                target_snap,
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
        hints = dict(mode=ws.mode, base_commit=base, copied_env_files=hydration.copied_env_files,
                     allowed_reparse=sorted(hydration.allowed_reparse), allowed_reparse_targets=ws.allowed_reparse_targets)
        write_text_atomic(meta, json.dumps(hints))
        ledger.set_task_base_commit_used(tid, base)
        ledger.set_task_paths(tid, worktree_path=str(work), prompt_path=str(meta))
    except Exception:
        cleanup_workspace(ws)
        if hydrated_snapshot_dir is not None and hydrated_snapshot_dir.exists():
            shutil.rmtree(hydrated_snapshot_dir, ignore_errors=True)
        raise
    return dict(task_row, worktree_path=str(work), prompt_path=str(meta), base_commit_used=base)


def refresh_non_git_native_worktree_from_integration(
    run_id: str,
    task_id: str,
    ledger: Ledger,
    paths: OhBrosPaths,
) -> bool:
    """Atomically refresh an untouched non-Git native write worktree and its baseline from `integration/snapshot`.

    Intended to run when a DAG-prepared Stage 1 native task transitions `prepared -> running` (via
    `oh_bros_native_ack`) after Stage 0 has integrated new files into the run's non-Git snapshot.
    Returns True iff the worktree and its baseline snapshot were refreshed.
    """
    task_row = ledger.get_task(task_id)
    run_row = ledger.get_run(run_id)
    if task_row is None or run_row is None or task_row.get("run_id") != run_id:
        return False
    if str(task_row.get("agent_id") or "") != "native:self":
        return False
    if task_row.get("state") not in (TaskState.PREPARED.value, TaskState.RUNNING.value):
        return False
    if run_row.get("base_commit") or task_row.get("base_commit_used"):
        return False
    brief = TaskBrief.model_validate_json(task_row["brief_json"])
    if brief.access != AccessMode.WRITE:
        return False

    run_dir = paths.runs_dir / run_id
    task_dir = run_dir / "tasks" / task_id
    meta = task_dir / "native_workspace.json"
    work_str = str(task_row.get("worktree_path") or "").strip()
    prompt_str = str(task_row.get("prompt_path") or "").strip()
    if not work_str or not prompt_str or Path(prompt_str) != meta or not meta.is_file():
        return False

    project = Path(run_row["project_root"])
    work = Path(work_str)
    if (
        is_reparse_or_symlink(work)
        or not work.is_dir()
        or work.resolve() != work
        or work.is_relative_to(project.resolve())
    ):
        return False

    # Validate integration snapshot first (fails closed if integration_worktree is missing/reparse/outside).
    int_snap = _resolve_non_git_integration_snapshot(run_row, run_dir)
    if int_snap is None:
        return False

    hints = json.loads(meta.read_text("utf-8"))
    if not isinstance(hints, dict):
        return False

    contract = load_project_contract(project)
    snapshot_excludes = _integration_snapshot_excludes(contract)
    snapshots_root = task_dir / "snapshots"
    target_snap = snapshots_root / work.name
    current_baseline = target_snap if target_snap.is_dir() else (run_dir / "baseline_snapshot")
    if is_reparse_or_symlink(current_baseline) or not current_baseline.is_dir():
        return False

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
        return False

    # Skip redundant refresh when the worktree baseline already matches integration/snapshot.
    cur_filtered = _filtered_snapshot_hashes(current_baseline, snapshot_excludes)
    int_filtered = _filtered_snapshot_hashes(int_snap, snapshot_excludes)
    if target_snap.is_dir() and cur_filtered == int_filtered:
        return False

    snapshots_root.mkdir(parents=True, exist_ok=True)
    token = uuid4().hex[:8]
    staged_work = work.parent / f".{work.name}.refresh-{token}"
    staged_snap = snapshots_root / f".{work.name}.refresh-{token}"
    backup_work = work.parent / f".{work.name}.old-{token}"
    backup_snap = snapshots_root / f".{work.name}.old-{token}"

    work_moved = False
    work_swapped = False
    snap_moved = False
    snap_swapped = False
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
        cur_attempt = int(task_row.get("attempt") or 0)
        eff_attempt = max(1, cur_attempt if task_row.get("state") == TaskState.RUNNING.value else cur_attempt + 1)
        hydration = hydrate_workspace(
            project_root=project,
            work_dir=staged_work,
            read_only=False,
            attempt_dir=task_dir / f"a{eff_attempt}",
            contract=contract,
        )
        if not hydration.ok:
            raise ValueError(f"Native workspace hydration failed during refresh: {hydration.error}")
        _copy_work_to_baseline_snapshot(
            staged_work,
            staged_snap,
            contract=contract,
            excludes=snapshot_excludes,
        )

        # Atomic directory swap with rollback on any rename/write failure.
        os.rename(work, backup_work)
        work_moved = True
        os.rename(staged_work, work)
        work_swapped = True

        if target_snap.exists() or is_reparse_or_symlink(target_snap):
            os.rename(target_snap, backup_snap)
            snap_moved = True
        os.rename(staged_snap, target_snap)
        snap_swapped = True

        new_hints = dict(
            mode="dir_snapshot",
            base_commit=None,
            copied_env_files=hydration.copied_env_files,
            allowed_reparse=sorted(hydration.allowed_reparse),
            allowed_reparse_targets=dict(hydration.allowed_reparse_targets),
        )
        write_text_atomic(meta, json.dumps(new_hints))
    except Exception:
        if snap_swapped and target_snap.exists():
            try:
                os.rename(target_snap, staged_snap)
            except OSError:
                pass
        if snap_moved and backup_snap.exists() and not target_snap.exists():
            try:
                os.rename(backup_snap, target_snap)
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
        for leftover in (staged_work, staged_snap):
            if leftover.exists():
                shutil.rmtree(leftover, ignore_errors=True)
        raise

    for old_dir in (backup_work, backup_snap):
        if old_dir.exists():
            shutil.rmtree(old_dir, ignore_errors=True)
    return True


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
        snapshot = task_dir / "snapshots" / work.name
        if not snapshot.is_dir():
            snapshot = run_dir / "baseline_snapshot"
        if base:
            _checked_worktree(work, project)
        elif snapshot.is_dir():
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

        def observe():
            changes = observe_workspace_changes(ws, read_only=False, write_scope=brief.write_scope)
            ignored = copied.intersection(changes.untracked_files)
            if not base:
                names = set(changes.diff_files) | set(changes.untracked_files)
                ignored = copied | {p for p in names if _SNAPSHOT_ENV_DIRS.intersection(Path(p).parts[:-1])}
            changes.diff_files = [p for p in changes.diff_files if p not in ignored]
            changes.untracked_files = [p for p in changes.untracked_files if p not in ignored]
            changes.scope_violations = [p for p in changes.scope_violations if p not in ignored]
            return changes

        freeze_dir = resolve_freeze_dir(run_dir, base_commit=ws.base_commit, frozen_paths=patterns)
        before = observe()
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
        after = observe()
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
        if base:
            export_task_patch_git(work, base, patch, write_scope=brief.write_scope,
                                  exclude_paths=tuple(copied.difference(after.diff_files)))
        else:
            write_bytes_atomic(patch, _snapshot_diff(snapshot, work, after.diff_files + after.untracked_files))
        obs.diff_artifact_ref = str(patch)
        _record_budget(obs, ws, brief, contract)
        manifest = attempt_dir / "hydration_manifest.json"
        if copied and not manifest.is_file():
            write_text_atomic(manifest, json.dumps({"copied_env_files": sorted(copied)}))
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
