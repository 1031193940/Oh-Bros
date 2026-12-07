"""Topological integration worktree merger, conflict task generator, and safe apply/rollback."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import Any

from oh_bros.contracts import AccessMode, AcceptanceCriterion, TaskBrief, TaskState
from oh_bros.paths import OhBrosPaths, resolve_paths, resolve_worktree_root
from oh_bros.quality.baseline import baseline_cache_key, baseline_identity
from oh_bros.quality.verifier import verify_with_frozen_overlay
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.isolation import (
    _matches_scope,
    detect_git_repo,
    is_reparse_or_symlink,
    snapshot_directory_hashes,
)
from oh_bros.workspace.project_contract import load_project_contract

if sys.platform == "win32":
    _CREATE_NO_WINDOW = subprocess.CREATE_NO_WINDOW
else:
    _CREATE_NO_WINDOW = 0


@dataclass
class IntegrationOutcome:
    merged_tasks: list[str] = field(default_factory=list)
    pending_deps_tasks: list[str] = field(default_factory=list)
    conflicts: list[dict[str, Any]] = field(default_factory=list)
    integration_branch: str | None = None
    integration_worktree: str | None = None
    verification_passed: bool = True
    verification_detail: str = ""


def _lock_root(run: dict[str, Any]) -> Path:
    """Canonical lock key for a run's target workspace.

    Git runs lock on the repository TOPLEVEL, so a run targeting the repo root and another targeting a repo
    subdirectory serialize on the exact same apply/rollback/integration lock (they share one HEAD and index).
    """
    project = Path(run["project_root"])
    if run.get("base_commit"):
        is_git, toplevel, _ = detect_git_repo(project)
        if is_git and toplevel is not None:
            return toplevel
    return project


@contextmanager
def _locked_run(run_id: str, ledger: Ledger, paths: OhBrosPaths) -> Iterator[dict[str, Any]]:
    """Serialize workspace mutations across CLI/MCP processes without locking ledger readers."""
    run = ledger.get_run(run_id)
    if run is None:
        raise KeyError(f"Run '{run_id}' not found.")
    if Path(run_id).name != run_id or run_id in ("", ".", ".."):
        raise ValueError(f"Invalid run directory name: {run_id!r}")
    project = os.path.normcase(str(_lock_root(run).resolve()))
    lock_name = hashlib.sha256(os.fsencode(project)).hexdigest()
    lock_dir = paths.data_dir / "workspace_locks"
    lock_dir.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(lock_dir / f"{lock_name}.sqlite", timeout=300)) as lock:
        lock.execute("BEGIN IMMEDIATE")
        yield ledger.get_run(run_id) or run


def _git(
    cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
) -> bytes:
    """Keep patch payloads and NUL-delimited filenames out of text-mode pipes."""
    environment = os.environ.copy()
    for variable in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"):
        environment.pop(variable, None)
    if index is not None:
        environment["GIT_INDEX_FILE"] = str(index)
    result = subprocess.run(
        ["git", "-c", "core.longpaths=true", *args],
        cwd=cwd, input=stdin, capture_output=True, timeout=120,
        env=environment,
        creationflags=_CREATE_NO_WINDOW,
    )
    if result.returncode:
        detail = (result.stderr or result.stdout).decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"git {args[0]} failed ({result.returncode}): {detail}")
    return result.stdout


def _git_revision(worktree: Path, ref: str = "HEAD") -> str:
    return _git(worktree, "rev-parse", "--verify", ref).decode("ascii").strip()


def _checked_worktree(worktree: Path, project: Path) -> None:
    def git_path(root: Path, option: str) -> Path:
        return Path(os.fsdecode(_git(root, "rev-parse", "--path-format=absolute", option).removesuffix(b"\n")))

    if (git_path(worktree, "--show-toplevel").resolve() != worktree.resolve()
            or git_path(worktree, "--git-common-dir").resolve() != git_path(project, "--git-common-dir").resolve()
            or worktree.resolve() == git_path(project, "--show-toplevel").resolve()):
        raise ValueError(f"Expected an isolated worktree of {project}: {worktree}")


def _branch_ref(worktree: Path) -> str:
    return os.fsdecode(_git(worktree, "rev-parse", "--symbolic-full-name", "HEAD").removesuffix(b"\n"))


def _ensure_git_integration_env(
    run: dict[str, Any], *, ledger: Ledger, paths: OhBrosPaths
) -> tuple[str, Path]:
    run_id = run["run_id"]
    project = Path(run["project_root"])
    # Full run and repository identities distinguish runs sharing a human-readable prefix.
    token = hashlib.sha256(os.fsencode(str(project.resolve())) + b"\0" + run_id.encode()).hexdigest()[:16]
    branch = run.get("integration_branch") or f"oh-bros/{token}/integration"
    worktree = (Path(run["integration_worktree"]) if run.get("integration_worktree") else
                resolve_worktree_root(project, paths=paths) / f"{token}-int")
    if not (worktree / ".git").exists():
        worktree.parent.mkdir(parents=True, exist_ok=True)
        existing = _git(project, "branch", "--list", branch)
        if existing:
            _git(project, "worktree", "add", str(worktree), branch)
        else:
            _git(project, "worktree", "add", "-b", branch, str(worktree), run["base_commit"])
    _checked_worktree(worktree, project)
    if _branch_ref(worktree) != f"refs/heads/{branch}":
        raise ValueError(f"Integration worktree is not on {branch}: {worktree}")
    _git(worktree, "merge-base", "--is-ancestor", run["base_commit"], "HEAD")
    if not run.get("integration_worktree") or not run.get("integration_branch"):
        ledger.set_run_integration_info(run_id, branch=branch, worktree=str(worktree))
    return branch, worktree


_DIFF_OPTIONS = ("--binary", "--full-index", "--no-ext-diff", "--no-textconv", "--no-color",
                 "--src-prefix=a/", "--dst-prefix=b/")
_HYDRATION_DIRS = (".venv", "node_modules", ".oh-bros-cargo-target")


def _write_git_diff(worktree: Path, patch_path: Path, *refs: str, index: Path | None = None) -> bool:
    patch_path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=patch_path.parent) as scratch:
        output = Path(scratch).resolve() / "diff"
        _git(worktree, "diff", *_DIFF_OPTIONS, f"--output={output}", *refs, "--", index=index)
        output.replace(patch_path)
    return patch_path.stat().st_size > 0


def export_task_patch_git(
    task_wt: Path, base_commit: str, patch_path: Path, *, write_scope: list[str] | None = None,
    exclude_paths: tuple[str, ...] = (),
) -> bool:
    """Atomically export a byte-exact patch, including new/deleted files. Return whether it is nonempty."""
    if _git_revision(task_wt) != base_commit:
        raise ValueError(f"Task worktree HEAD differs from run base {base_commit}: {task_wt}")
    def in_scope(name: bytes) -> bool:
        path = os.fsdecode(name)
        return path not in exclude_paths and _matches_scope(path, write_scope or [])

    # Preserve staged modes and explicitly added ignored files. All staging below uses the copy.
    with TemporaryDirectory() as scratch:
        index = Path(scratch).resolve() / "index"
        source = _git(task_wt, "rev-parse", "--path-format=absolute", "--git-path", "index").removesuffix(b"\n")
        shutil.copy2(os.fsdecode(source), index)
        pathspec = ("--pathspec-from-file=-", "--pathspec-file-nul")
        if write_scope or exclude_paths:
            staged = _git(task_wt, "diff", "--cached", "--name-only", "--no-renames", "-z", base_commit, index=index)
            outside = [name for name in staged.split(b"\0") if name and not in_scope(name)]
            if outside:
                _git(task_wt, "--literal-pathspecs", "restore", "--staged", f"--source={base_commit}", *pathspec,
                     index=index, stdin=b"\0".join(outside) + b"\0")
        excludes = [f"--exclude=/{name}" for name in _HYDRATION_DIRS]
        candidates = _git(task_wt, "ls-files", "-z", "--modified", "--others", "--exclude-standard", *excludes, index=index)
        selected = [name for name in candidates.split(b"\0") if name and in_scope(name)]
        if selected:
            _git(task_wt, "--literal-pathspecs", "add", "-A", *pathspec,
                 index=index, stdin=b"\0".join(selected) + b"\0")
        return _write_git_diff(task_wt, patch_path, "--cached", base_commit, index=index)


def _record_conflict(
    run_dir: Path, task: dict[str, Any], ledger: Ledger, error: str, details: str = ""
) -> dict[str, Any]:
    task_id = task["task_id"]
    brief = TaskBrief.model_validate_json(task["brief_json"])
    pack = run_dir / "integration" / "conflicts" / f"{task_id}.md"
    diagnostic = (
        f"# Integration Conflict Diagnostic: {task_id}\n\n"
        f"- Run: {task['run_id']}\n- Goal: {brief.goal}\n- Write scope: {brief.write_scope}\n\n"
        f"## Integration error\n\n{error}\n\n{details}\n"
    ).replace("\r\n", "\n").replace("\r", "\n")
    already_recorded = False
    if pack.is_file() and pack.read_text("utf-8") == diagnostic:
        already_recorded = any(
            row["task_id"] == task_id and row["status"] == "conflict" for row in ledger.list_integrations(task["run_id"])
        )
    if not already_recorded:
        write_text_atomic(pack, diagnostic)
        write_text_atomic(pack.with_suffix(".json"), json.dumps({
            "task_id": task_id, "run_id": task["run_id"], "goal": brief.goal, "write_scope": brief.write_scope,
            "error": error, "details": details,
        }, ensure_ascii=False, indent=2))
        ledger.mark_task_integrated(run_id=task["run_id"], task_id=task_id, status="conflict",
                                    conflict_pack_ref=str(pack), detail=error[:240])
    return {
        "task_id": task_id, "error": error[:240], "conflict_pack_ref": str(pack),
        "suggested_conflict_brief": {
            "role": "implement", "risk": "high", "access": "write",
            "goal": f"Resolve integration merge conflict for task {task_id}: {brief.goal}",
            "upstream_refs": [str(pack)], "write_scope": brief.write_scope,
        },
    }


def _worker_artifacts(task: dict[str, Any], run_dir: Path) -> tuple[str, ...]:
    manifest = run_dir / "tasks" / task["task_id"] / f"a{task['attempt']}" / "hydration_manifest.json"
    copied = json.loads(manifest.read_text("utf-8")).get("copied_env_files", []) if manifest.is_file() else []
    return (".oh-bros-pool-busy", *copied)


def _integrate_single_git_task(
    task: dict[str, Any], task_wt: Path, base_commit: str, int_wt: Path, run_dir: Path, ledger: Ledger
) -> dict[str, Any] | None:
    task_id = task["task_id"]
    brief = TaskBrief.model_validate_json(task["brief_json"])
    patch = run_dir / "integration" / f"{task_id}.patch"
    excluded = _worker_artifacts(task, run_dir)
    changed = export_task_patch_git(task_wt, base_commit, patch, write_scope=brief.write_scope, exclude_paths=excluded)
    head = _git_revision(int_wt)
    if changed:
        if _git(int_wt, "status", "--porcelain=v1", "--untracked-files=no"):
            raise ValueError(f"Integration index or tracked files have local changes: {int_wt}")
        try:
            _git(int_wt, "apply", "--3way", "--index", "--whitespace=nowarn", str(patch))
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            unmerged = _git(int_wt, "ls-files", "--unmerged").decode("utf-8", errors="replace")
            # Reset only the integration worktree/index. Unrelated untracked files stay in place.
            _git(int_wt, "reset", "--hard", head)
            try:
                _git(int_wt, "apply", "--reverse", "--check", "--cached", str(patch))
            except RuntimeError:
                with patch.open("rb") as stream:
                    incoming = stream.read(6000).decode("utf-8", errors="replace")
                with TemporaryDirectory(dir=patch.parent) as scratch:
                    current_patch = Path(scratch) / "current.patch"
                    _write_git_diff(int_wt, current_patch, base_commit, head)
                    with current_patch.open("rb") as stream:
                        current = stream.read(6000).decode("utf-8", errors="replace")
                return _record_conflict(run_dir, task, ledger, f"git apply --3way --index: {exc}",
                                        f"## Unmerged index entries\n~~~text\n{unmerged}\n~~~\n"
                                        f"## Incoming task patch\n~~~diff\n{incoming}\n~~~\n"
                                        f"## Current integration diff\n~~~diff\n{current}\n~~~")
        if _git(int_wt, "diff", "--cached", "--name-only", "-z"):
            try:
                _git(int_wt, "-c", "user.name=Oh-Bros Hub", "-c", "user.email=oh-bros@local",
                     "commit", "-m", f"oh-bros({task_id}): {brief.goal[:72]}")
            except (RuntimeError, subprocess.TimeoutExpired):
                _git(int_wt, "reset", "--hard", head)
                raise
            head = _git_revision(int_wt)
    ledger.mark_task_integrated(run_id=task["run_id"], task_id=task_id, status="merged", commit_sha=head,
                                detail="" if changed else "Empty diff (no-op).")
    return None


class _FileConflict(ValueError):
    def __init__(self, conflicts: list[str]) -> None:
        self.conflicts = conflicts
        super().__init__("SHA-256 preflight or file conflict: " + "; ".join(conflicts))


def _file_path(root: Path, rel: str, *, directory: bool = False) -> Path:
    relative = Path(rel)
    if relative.anchor or not relative.parts or ".." in relative.parts:
        raise ValueError(f"Invalid snapshot path: {rel!r}")
    path = root
    for component in relative.parts:
        if is_reparse_or_symlink(path) or (path.exists() and not path.is_dir()):
            raise ValueError(f"{rel}: expected a regular parent directory at {path}")
        path = path / component
    if is_reparse_or_symlink(path) or (path.exists() and not (path.is_dir() if directory else path.is_file())):
        raise ValueError(f"{rel}: unexpected type of snapshot path at {path}")
    return path


def _sha256(path: Path) -> str | None:
    try:
        with path.open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()
    except FileNotFoundError:
        return None


_UNCHECKED = object()


def _install_file(
    source: Path, target: Path, digest: str | None, *, expected: str | None | object = _UNCHECKED
) -> None:
    def check_destination() -> None:
        if expected is not _UNCHECKED and _sha256(target) != expected:
            raise _FileConflict([f"{target} changed during copy"])

    if digest is None:
        check_destination()
        target.unlink(missing_ok=True)
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=target.parent, delete=False) as temporary:
        staged = Path(temporary.name)
    try:
        shutil.copy2(source, staged)
        if _sha256(staged) != digest:
            raise _FileConflict([f"{source} changed during copy"])
        check_destination()
        staged.replace(target)
    finally:
        staged.unlink(missing_ok=True)


def _remove_empty_dirs(root: Path, directories: set[str]) -> None:
    for rel in sorted(directories, key=lambda item: len(Path(item).parts), reverse=True):
        directory = _file_path(root, rel, directory=True)
        if directory.is_dir() and not any(directory.iterdir()):
            directory.rmdir()


@contextmanager
def _file_transaction(
    target: Path, source: Path, changes: dict[str, tuple[str | None, str | None]], backup: Path, *,
    on_prepared: Callable[[set[str]], None] | None = None,
    on_restored: Callable[[], None] | None = None,
) -> Iterator[set[str]]:
    """Check every preimage and postimage before writing. Undo completed replacements on an I/O failure."""
    if not target.is_dir() or is_reparse_or_symlink(target):
        raise _FileConflict([f"Missing or redirected target directory: {target}"])
    conflicts: list[str] = []
    for rel, (before, after) in changes.items():
        try:
            if _sha256(_file_path(target, rel)) != before:
                conflicts.append(f"{rel} (destination differs from expected SHA-256)")
            if _sha256(_file_path(source, rel)) != after:
                conflicts.append(f"{rel} (source differs from expected SHA-256)")
        except (OSError, ValueError) as exc:
            conflicts.append(str(exc))
    if conflicts:
        raise _FileConflict(conflicts)

    completed: list[str] = []
    created_dirs: set[str] = set()
    for rel, (before, _) in changes.items():
        destination = _file_path(target, rel)
        if before is not None:
            _install_file(destination, _file_path(backup, rel), before)
        parent = destination.parent
        while parent != target and not parent.exists():
            created_dirs.add(parent.relative_to(target).as_posix())
            parent = parent.parent
    if on_prepared:
        on_prepared(created_dirs)
    try:
        for rel, (before, after) in changes.items():
            destination = _file_path(target, rel)
            _install_file(_file_path(source, rel), destination, after, expected=before)
            completed.append(rel)
        yield created_dirs
    except Exception:
        for rel in reversed(completed):
            before, after = changes[rel]
            destination = _file_path(target, rel)
            if _sha256(destination) != after:
                raise RuntimeError(f"{rel} changed during recovery; originals are in {backup}")
            _install_file(_file_path(backup, rel), destination, before, expected=after)
        _remove_empty_dirs(target, created_dirs)
        if on_restored:
            on_restored()
        raise


def _integrate_non_git_task(task: dict[str, Any], task_dir: Path, run_dir: Path, ledger: Ledger) -> None:
    task_id = task["task_id"]
    brief = TaskBrief.model_validate_json(task["brief_json"])
    directory = run_dir / "integration"
    snapshot = directory / "snapshot"
    manifest_path = directory / "manifest.json"
    baseline = run_dir / "baseline_snapshot"
    if not baseline.is_dir():
        raise ValueError("Missing pre-dispatch baseline snapshot; cannot infer it from the live project.")
    directory.mkdir(parents=True, exist_ok=True)
    if not snapshot.exists():
        if manifest_path.exists():
            raise ValueError(f"Snapshot missing for existing integration manifest: {snapshot}")
        with TemporaryDirectory(dir=directory) as scratch:
            copy = Path(scratch) / "snapshot"
            shutil.copytree(baseline, copy, symlinks=True)
            copy.replace(snapshot)

    original = snapshot_directory_hashes(baseline)
    candidate = snapshot_directory_hashes(task_dir)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {"files": {}}
    files = manifest["files"]
    changes: dict[str, tuple[str | None, str | None]] = {}
    conflicts: list[str] = []
    excluded = _worker_artifacts(task, run_dir)
    for rel in sorted(original.keys() | candidate.keys()):
        before, after = original.get(rel), candidate.get(rel)
        if before == after or rel in excluded or not _matches_scope(rel, brief.write_scope):
            continue
        if before is None and rel.split("/", 1)[0] in _HYDRATION_DIRS:
            continue
        prior = files.get(rel)
        if prior:
            if prior["new_sha256"] != after:
                conflicts.append(f"{rel} (already changed by {prior['task_id']})")
            continue
        changes[rel] = (before, after)
        files[rel] = {
            "task_id": task_id, "op": "delete" if after is None else "add" if before is None else "modify",
            "baseline_sha256": before, "new_sha256": after,
        }
    if conflicts:
        raise _FileConflict(conflicts)
    with TemporaryDirectory(dir=directory) as scratch:
        with _file_transaction(snapshot, task_dir, changes, Path(scratch)):
            write_text_atomic(manifest_path, json.dumps(manifest, indent=2, ensure_ascii=False))
    ledger.set_run_integration_info(task["run_id"], worktree=str(snapshot))
    ledger.mark_task_integrated(run_id=task["run_id"], task_id=task_id, status="merged", detail=f"{len(changes)} file(s)")


def integrate_accepted_tasks(
    run_id: str, *, ledger: Ledger, paths: OhBrosPaths | None = None
) -> IntegrationOutcome:
    """Drain every newly ready accepted write task, including dependants unlocked in this call."""
    paths = paths or resolve_paths()
    with _locked_run(run_id, ledger, paths) as run:
        return _drain(run, ledger, paths)


def _drain(run: dict[str, Any], ledger: Ledger, paths: OhBrosPaths) -> IntegrationOutcome:
    run_id = run["run_id"]
    project_root = Path(run["project_root"])
    run_dir = paths.runs_dir / run_id
    base = run.get("base_commit")
    outcome = IntegrationOutcome(integration_branch=run.get("integration_branch"),
                                 integration_worktree=run.get("integration_worktree"))
    attempted: set[str] = set()
    skipped = {row["task_id"] for row in ledger.list_integrations(run_id) if row["status"] == "skipped"}
    int_wt: Path | None = None
    while True:
        tasks = ledger.list_tasks(run_id)
        candidates = []
        satisfied = set()
        outcome.pending_deps_tasks = []
        for task in tasks:
            if task["state"] != TaskState.ACCEPTED.value:
                continue
            task_id = task["task_id"]
            if task["integrated"]:
                satisfied.add(task_id)
            elif TaskBrief.model_validate_json(task["brief_json"]).access == AccessMode.READ_ONLY:
                satisfied.add(task_id)
                if task_id not in skipped:
                    ledger.mark_task_integrated(run_id=run_id, task_id=task_id, status="skipped", detail="read_only")
                    skipped.add(task_id)
            elif task_id not in attempted:
                candidates.append(task)

        ready = []
        for task in candidates:
            task_id = task["task_id"]
            # Unknown / cancelled / unaccepted / unintegrated dependencies never satisfy the gate.
            if satisfied.issuperset(json.loads(task["depends_on_json"] or "[]")):
                ready.append(task)
            else:
                outcome.pending_deps_tasks.append(task_id)
        if not ready:
            break
        for task in ready:
            task_id = task["task_id"]
            attempted.add(task_id)
            try:
                if task["attempt"] and json.loads(task.get("result_json") or "{}").get("attempt") != task["attempt"]:
                    raise ValueError("Worker has no completed result for its current attempt.")
                if not task.get("worktree_path") or not Path(task["worktree_path"]).is_dir():
                    raise ValueError("Accepted write task has no worker workspace.")
                worker = Path(task["worktree_path"])
                if base:
                    _checked_worktree(worker, project_root)
                    if int_wt is None:
                        outcome.integration_branch, int_wt = _ensure_git_integration_env(run, ledger=ledger, paths=paths)
                        outcome.integration_worktree = str(int_wt)
                    task_base = task.get("base_commit_used") or base
                    conflict = _integrate_single_git_task(task, worker, task_base, int_wt, run_dir, ledger)
                    if conflict:
                        outcome.conflicts.append(conflict)
                        continue
                else:
                    _integrate_non_git_task(task, worker, run_dir, ledger)
                    outcome.integration_worktree = str(run_dir / "integration" / "snapshot")
                outcome.merged_tasks.append(task_id)
            except (KeyError, OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                conflict = _record_conflict(run_dir, task, ledger, str(exc))
                if isinstance(exc, _FileConflict):
                    conflict["conflicts"] = exc.conflicts
                outcome.conflicts.append(conflict)

    # Retrying accept without a new tree must retain its last frozen verification result.
    verification_failure = run_dir / "integration" / "verification-failure.txt"
    if outcome.merged_tasks and outcome.integration_worktree:
        contract = load_project_contract(project_root)
        frozen_acs = [
            AcceptanceCriterion(id=fc.id, text=fc.id, check=fc.cmd)
            for fc in contract.verification.frozen_checks
        ]
        if frozen_acs:
            freeze_dir = run_dir / "frozen_tests"
            baseline_map = {}
            if contract.verification.baseline_required:
                repo_hash = hashlib.sha256(str(project_root.resolve()).encode("utf-8")).hexdigest()[:12]
                commit_key = base or baseline_identity(run_dir / "baseline_snapshot", None)[0]
                for check in frozen_acs:
                    cached = ledger.get_baseline(repo_hash=repo_hash, base_commit=commit_key,
                                                 check_id=baseline_cache_key(check, contract))
                    if cached is not None:
                        baseline_map[check.id] = cached
            ver = verify_with_frozen_overlay(
                work_dir=Path(outcome.integration_worktree),
                project_root=project_root,
                checks=frozen_acs,
                contract=contract,
                freeze_dir=freeze_dir if freeze_dir.exists() else None,
                baseline_map=baseline_map,
            )
            outcome.verification_passed = ver.all_passed
            if not ver.all_passed:
                outcome.verification_detail = (
                    f"Integration verification failed (newly_failed={ver.newly_failed_cases}, "
                    f"tampering={ver.test_tampering_detected})"
                )
        if outcome.verification_passed:
            verification_failure.unlink(missing_ok=True)
        else:
            state = _integration_state_id(run_dir, Path(outcome.integration_worktree), git=bool(base))
            write_text_atomic(
                verification_failure,
                f"{outcome.verification_detail}\nintegration_state: {state}\n",
            )
    elif verification_failure.is_file():
        outcome.verification_passed = False
        outcome.verification_detail = verification_failure.read_text("utf-8").split("\nintegration_state:", 1)[0]

    return outcome


def _integration_state_id(run_dir: Path, integration_worktree: Path, *, git: bool) -> str:
    """Identify the verified integration tree: Git HEAD of the integration worktree, else the manifest hash."""
    try:
        if git:
            return f"git:{_git_revision(integration_worktree)}"
        manifest = run_dir / "integration" / "manifest.json"
        return f"manifest-sha256:{_sha256(manifest) or 'missing'}"
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return "unknown"


def _verification_failure_reply(run_dir: Path) -> dict[str, Any] | None:
    """Refuse `apply` while the latest post-merge frozen verification of this run's integration failed."""
    marker = run_dir / "integration" / "verification-failure.txt"
    if not marker.is_file():
        return None
    try:
        detail = marker.read_text("utf-8", errors="replace").strip()
    except OSError as exc:
        detail = f"verification-failure marker unreadable: {exc}"
    return {
        "ok": False,
        "error": "integration_verification_failed",
        "detail": detail[:600],
        "marker": str(marker),
        "message": "Post-merge frozen verification failed for this run's integration; refusing to write the main "
                   "workspace. Fix the integration (new accepted task / continue) and re-integrate first.",
    }


def _check_git_overlap(project: Path, before: str, after: str) -> None:
    names = _git(project, "diff", "--name-only", "--no-renames", "-z", before, after, "--")
    status = _git(project, "status", "--porcelain=v1", "--no-renames", "--untracked-files=all", "-z")
    changed = {os.path.normcase(os.fsdecode(name)) for name in names.split(b"\0") if name}
    dirty = [os.fsdecode(entry[3:]) for entry in status.split(b"\0") if entry]
    overlap = sorted(name for name in dirty if os.path.normcase(name) in changed)
    if overlap:
        raise _FileConflict(overlap)


def _checkout_pre_apply(project: Path, branch_ref: str, base: str) -> None:
    # Checkout's two-tree merge preserves unrelated staged AND unstaged changes.
    if branch_ref == "HEAD":
        _git(project, "checkout", "--no-overwrite-ignore", "--detach", base)
    else:
        _git(project, "checkout", "--no-overwrite-ignore", "-B", branch_ref.removeprefix("refs/heads/"), base)


def _apply_git(run: dict[str, Any], run_dir: Path, mode: str, ledger: Ledger) -> dict[str, Any]:
    branch = run.get("integration_branch")
    if not branch or not run.get("integration_worktree"):
        raise ValueError("No integrated Git branch exists for this run yet.")
    project = Path(run["project_root"])
    worktree = Path(run["integration_worktree"])
    base = run["base_commit"]
    _checked_worktree(worktree, project)
    if _branch_ref(worktree) != f"refs/heads/{branch}":
        raise ValueError(f"Integration worktree is not on {branch}.")
    tip = _git_revision(worktree)
    _git(worktree, "merge-base", "--is-ancestor", base, tip)
    patch = run_dir / "integration" / "final.patch"
    _write_git_diff(worktree, patch, base, tip)
    if mode != "apply":
        if run["applied_state"] in ("unapplied", "branch_ready", "patch_exported"):
            ledger.set_run_applied(run["run_id"], applied_state="branch_ready" if mode == "branch" else "patch_exported")
        result = {"ok": True, "mode": mode, "patch": str(patch)}
        if mode == "branch":
            result["branch"] = branch
        return result

    current = _git_revision(project)
    branch_ref = _branch_ref(project)
    receipt = patch.parent / "applied-git.json"
    reply = {"ok": True, "mode": "apply", "applied_branch": branch, "rollback_ref": base}
    if run["applied_state"] in ("applied", "applying"):
        previous = json.loads(receipt.read_text("utf-8"))
        same_target = (previous.get("branch_ref") == branch_ref
                       and previous.get("tip", previous.get("applied_commit")) == tip)
        pre_apply = previous.get("pre_apply_head") or base
        if same_target and current == previous.get("applied_commit"):
            _check_git_overlap(project, pre_apply, current)
            if run["applied_state"] == "applying":
                ledger.set_run_applied(run["run_id"], applied_state="applied", rollback_ref=pre_apply)
            return {**reply, "rollback_ref": pre_apply, "already_applied": True}
        if run["applied_state"] == "applied" or not same_target:
            raise ValueError("Run already applied or its target changed. Roll it back before applying another tip.")
    if run["applied_state"] == "rolling_back":
        raise ValueError("A Git rollback was interrupted. Retry rollback before applying this run.")

    target = tip
    if current != base:
        # HEAD moved since dispatch: prove a clean 3-way result and no dirty/untracked collisions BEFORE any write.
        _check_git_overlap(project, base, tip)
        tree, conflicts = _merge_tree(project, base, current, tip)
        if conflicts:
            raise _FileConflict(conflicts)
        target = _git(project, "-c", "user.name=Oh-Bros Hub", "-c", "user.email=oh-bros@local",
                      "commit-tree", tree, "-p", current, "-p", tip,
                      "-m", f"oh-bros: apply run {run['run_id']} ({branch})").decode("ascii").strip()
    _check_git_overlap(project, current, target)
    write_text_atomic(receipt, json.dumps({"branch_ref": branch_ref, "applied_commit": target,
                                           "pre_apply_head": current, "tip": tip}))
    ledger.set_run_applied(run["run_id"], applied_state="applying", rollback_ref=current)
    try:
        _git(project, "merge", "--ff-only", "--no-autostash", "--no-overwrite-ignore", target)
    except (RuntimeError, subprocess.TimeoutExpired):
        if _git_revision(project) == current:
            ledger.set_run_applied(run["run_id"], applied_state=run["applied_state"],
                                   rollback_ref=run.get("rollback_ref"))
        raise
    ledger.set_run_applied(run["run_id"], applied_state="applied", rollback_ref=current)
    return {**reply, "rollback_ref": current, **({"merged_onto": current} if current != base else {})}


def _merge_tree(project: Path, base: str, ours: str, theirs: str) -> tuple[str, list[str]]:
    """Zero-write 3-way merge preview (`git merge-tree --write-tree`). Returns `(tree, conflicted_paths)`."""
    environment = os.environ.copy()
    for variable in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"):
        environment.pop(variable, None)
    result = subprocess.run(
        ["git", "-c", "core.longpaths=true", "merge-tree", "--write-tree", "-z", "--name-only",
         f"--merge-base={base}", ours, theirs],
        cwd=project, capture_output=True, timeout=120, env=environment,
        creationflags=_CREATE_NO_WINDOW,
    )
    fields = result.stdout.split(b"\0")
    tree = fields[0].decode("ascii", errors="replace").strip() if fields else ""
    if result.returncode == 0 and tree:
        return tree, []
    if result.returncode == 1 and tree:
        names: list[str] = []
        for raw in fields[1:]:
            if not raw:
                break  # an empty field separates conflicted paths from informational messages
            name = os.fsdecode(raw)
            if name not in names:
                names.append(name)
        return tree, names or ["(3-way merge conflict)"]
    detail = (result.stderr or result.stdout).decode("utf-8", errors="replace").strip()
    raise ValueError(f"Main repo HEAD moved ({ours[:8]} != base {base[:8]}) and no 3-way preview is "
                     f"available ({detail[:160]}). Merge the integration branch manually.")


def _apply_snapshot(run: dict[str, Any], run_dir: Path, mode: str, ledger: Ledger) -> dict[str, Any]:
    directory = run_dir / "integration"
    manifest = directory / "manifest.json"
    snapshot = directory / "snapshot"
    project = Path(run["project_root"])
    if not manifest.is_file() or not snapshot.is_dir():
        raise ValueError("No integrated non-Git snapshot exists for this run.")
    if mode == "branch":
        raise ValueError("Branch mode requires a Git repository. Use patch to export the snapshot or apply to write it.")
    if mode == "patch":
        return {"ok": True, "mode": mode, "manifest": str(manifest), "snapshot": str(snapshot)}

    if run["applied_state"] in ("applying", "rolling_back"):
        _rollback_snapshot(run, run_dir, ledger)
        recovered_run = ledger.get_run(run["run_id"])
        if recovered_run is None:
            return {"ok": False, "error": "run_not_found_after_recovery", "run_id": run["run_id"]}
        run = recovered_run
    files = json.loads(manifest.read_text("utf-8"))["files"]
    changes = {rel: (info["baseline_sha256"], info["new_sha256"]) for rel, info in files.items()}
    receipt = run_dir / "rollback_manifest.json"
    if run["applied_state"] == "applied":
        previous = json.loads(receipt.read_text("utf-8"))["ops"]
        if ({item["rel"]: item.get("new_sha256") for item in previous} ==
                {rel: after for rel, (_, after) in changes.items()}
                and all(_sha256(_file_path(project, rel)) == after for rel, (_, after) in changes.items())):
            return {"ok": True, "mode": "apply", "already_applied": True, "rollback_ref": str(receipt)}
        raise ValueError("Run already applied. Roll it back before applying another snapshot.")

    def record_prepared(created_dirs: set[str]) -> None:
        ops = [{"rel": rel, "op": files[rel]["op"], "had_orig": before is not None,
                "baseline_sha256": before, "new_sha256": after} for rel, (before, after) in changes.items()]
        write_text_atomic(receipt, json.dumps({"ops": ops, "created_dirs": sorted(created_dirs)}, ensure_ascii=False))
        ledger.set_run_applied(run["run_id"], applied_state="applying", rollback_ref=str(receipt))

    with _file_transaction(project, snapshot, changes, run_dir / "rollback_backup", on_prepared=record_prepared,
                           on_restored=lambda: ledger.set_run_applied(run["run_id"], applied_state=run["applied_state"])):
        ledger.set_run_applied(run["run_id"], applied_state="applied", rollback_ref=str(receipt))
    return {"ok": True, "mode": "apply", "applied_files": len(changes), "rollback_ref": str(receipt)}


def apply_run_to_main(
    run_id: str, *, mode: str = "branch", ledger: Ledger, paths: OhBrosPaths | None = None
) -> dict[str, Any]:
    """Deliver a branch or patch, or explicitly write integrated changes into the main workspace."""
    paths = paths or resolve_paths()
    if mode not in ("branch", "patch", "apply"):
        return {"ok": False, "error": f"Unknown apply mode: {mode}"}
    with _apply_lock(run_id, ledger) as busy:
        if busy is not None:
            return busy
        with _locked_run(run_id, ledger, paths) as run:
            if mode == "apply":
                # Zero writes to the main workspace (Git AND non-Git) while the integration is known-bad.
                refused = _verification_failure_reply(paths.runs_dir / run_id)
                if refused is not None:
                    return refused
            try:
                apply = _apply_git if run.get("base_commit") else _apply_snapshot
                return apply(run, paths.runs_dir / run_id, mode, ledger)
            except _FileConflict as exc:
                return _conflict_reply(paths.runs_dir / run_id, "apply", exc)
            except (KeyError, OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                return {"ok": False, "error": str(exc)}


@contextmanager
def _apply_lock(run_id: str, ledger: Ledger) -> Iterator[dict[str, Any] | None]:
    """Non-blocking cross-process `apply_locks` guard keyed by the normalized project root."""
    run = ledger.get_run(run_id)
    if run is None:
        raise KeyError(f"Run '{run_id}' not found.")
    project = str(_lock_root(run))
    if not hasattr(ledger, "acquire_apply_lock"):
        yield None
        return
    if not ledger.acquire_apply_lock(project, run_id, os.getpid()):
        holder = ledger.get_apply_lock(project) if hasattr(ledger, "get_apply_lock") else None
        yield {"ok": False, "error": "apply_lock_busy",
               "message": "Another process is applying/rolling back a run on this project; retry shortly.",
               "holder_run_id": (holder or {}).get("run_id")}
        return
    try:
        yield None
    finally:
        ledger.release_apply_lock(project, run_id)


def _conflict_reply(run_dir: Path, operation: str, exc: "_FileConflict") -> dict[str, Any]:
    """Persist the full conflict list so 4 KiB MCP truncation never loses it."""
    pack = run_dir / "integration" / "conflicts" / f"{operation}.json"
    try:
        write_text_atomic(pack, json.dumps({"operation": operation, "error": str(exc), "conflicts": exc.conflicts},
                                           ensure_ascii=False, indent=2))
        ref: str | None = str(pack)
    except OSError:
        ref = None
    return {"ok": False, "error": str(exc), "conflicts": exc.conflicts, "conflict_pack_ref": ref}


def _rollback_git(run: dict[str, Any], run_dir: Path, ledger: Ledger) -> dict[str, Any]:
    project = Path(run["project_root"])
    base = run["rollback_ref"]
    current = _git_revision(project)
    branch_ref = _branch_ref(project)
    receipt = run_dir / "integration" / "applied-git.json"
    if receipt.exists():
        applied = json.loads(receipt.read_text("utf-8"))
        interrupted_at_base = run["applied_state"] in ("applying", "rolling_back") and current == base
        if branch_ref != applied["branch_ref"] or (current != applied["applied_commit"] and not interrupted_at_base):
            raise ValueError("Main branch or HEAD changed since apply.")
    else:
        # Older runs recorded only the base. Recover the applied branch/tip from its fast-forward reflog.
        message = _git(project, "reflog", "show", "-1", "--format=%gs", branch_ref).decode("utf-8", "replace").strip()
        if (message != f"merge {run['integration_branch']}: Fast-forward"
                or _git_revision(project, branch_ref + "@{1}") != base):
            raise ValueError("Cannot verify the original Git apply from this branch's reflog.")
    _check_git_overlap(project, base, current)
    if current != base:
        ledger.set_run_applied(run["run_id"], applied_state="rolling_back")
        _checkout_pre_apply(project, branch_ref, base)
    ledger.set_run_applied(run["run_id"], applied_state="rolled_back")
    return {"ok": True, "restored_commit": base}


def _rollback_snapshot(run: dict[str, Any], run_dir: Path, ledger: Ledger) -> dict[str, Any]:
    project = Path(run["project_root"])
    receipt = json.loads(Path(run["rollback_ref"]).read_text("utf-8"))
    changes = {}
    legacy_files = None
    for item in receipt["ops"]:
        rel = item["rel"]
        info = item
        if "new_sha256" not in item:  # M2 manifests written before hashes were added to rollback receipts
            if legacy_files is None:
                legacy_files = json.loads((run_dir / "integration" / "manifest.json").read_text("utf-8"))["files"]
            info = legacy_files[rel]
        before, after = info["new_sha256"], info["baseline_sha256"]
        # A terminated process may already have restored a subset or never published those files.
        if run["applied_state"] in ("applying", "rolling_back") and _sha256(_file_path(project, rel)) == after:
            continue
        changes[rel] = (before, after)
    with TemporaryDirectory(dir=run_dir) as scratch:
        with _file_transaction(
            project, run_dir / "rollback_backup", changes, Path(scratch),
            on_prepared=lambda _: ledger.set_run_applied(run["run_id"], applied_state="rolling_back"),
            on_restored=lambda: ledger.set_run_applied(run["run_id"], applied_state=run["applied_state"]),
        ):
            _remove_empty_dirs(project, set(receipt.get("created_dirs", [])))
            ledger.set_run_applied(run["run_id"], applied_state="rolled_back")
    return {"ok": True, "restored_files": len(changes)}


def rollback_run(
    run_id: str, *, ledger: Ledger, paths: OhBrosPaths | None = None
) -> dict[str, Any]:
    """Restore the recorded apply only while the affected files still match its postimage."""
    paths = paths or resolve_paths()
    with _apply_lock(run_id, ledger) as busy:
        if busy is not None:
            return busy
        with _locked_run(run_id, ledger, paths) as run:
            if not run.get("rollback_ref") or run["applied_state"] in ("unapplied", "rolled_back"):
                return {"ok": False, "error": "No active apply to roll back for this run."}
            try:
                rollback = _rollback_git if run.get("base_commit") else _rollback_snapshot
                return rollback(run, paths.runs_dir / run_id, ledger)
            except _FileConflict as exc:
                return _conflict_reply(paths.runs_dir / run_id, "rollback", exc)
            except (KeyError, OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                return {"ok": False, "error": str(exc)}
