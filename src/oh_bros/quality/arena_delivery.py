"""Host-bound, attempt-local workspaces for anonymous arena judges."""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import stat
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from oh_bros.contracts import AccessMode, TaskBrief, TaskRole
from oh_bros.paths import OhBrosPaths
from oh_bros.quality.blind_review import _arena_file, _arena_rubric, _run_intent_binding, parse_competing_group_target
from oh_bros.quality.review_pack_meta import _reject_duplicate_json_keys
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.isolation import (
    PreparedWorkspace, WorkspaceSnapshotError, _sha256_regular_file_nofollow, is_reparse_or_symlink,
)


def is_arena_review(brief: TaskBrief) -> bool:
    return (brief.access == AccessMode.READ_ONLY and brief.role == TaskRole.VERIFY_REVIEW
            and not brief.files and parse_competing_group_target(brief.review_target) is not None)


def resolve_bound_arena_pack(
    refs: Sequence[Path | str], *, run_id: str, run_dir: Path, brief: TaskBrief, ledger: Ledger, paths: OhBrosPaths,
) -> tuple[Path | None, dict[str, str]]:
    """Validate only the last matching prepared reference. Never fall back to another snapshot."""
    from oh_bros.runner import _select_arena_pack

    group = parse_competing_group_target(brief.review_target)
    if brief.role != TaskRole.VERIFY_REVIEW or group is None or run_dir != paths.runs_dir / run_id:
        return None, {}
    try:
        row = ledger.get_run(run_id)
        revision, objective = _run_intent_binding(row if isinstance(row, Mapping) else None)
        return _select_arena_pack(
            [Path(ref) for ref in refs], run_dir, str(brief.review_target), group,
            intent_revision=revision, effective_objective_sha256=objective,
            live_rubric_sha256=hashlib.sha256(_arena_rubric(brief).encode()).hexdigest(),
        )
    except Exception:
        return None, {}


def _attempt_dir(run_dir: Path, task_id: str, attempt: int) -> Path:
    if not re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9_.-]*", task_id) or type(attempt) is not int or attempt < 1:
        raise WorkspaceSnapshotError("Invalid arena attempt")
    root = run_dir / "tasks" / task_id / f"a{attempt}"
    if ".." in root.parts or any(is_reparse_or_symlink(p) for p in (run_dir.parent, run_dir, root.parent.parent, root.parent, root)):
        raise WorkspaceSnapshotError("Unsafe arena attempt directory")
    return root


def _regular(path: Path) -> os.stat_result:
    info = path.lstat()
    if is_reparse_or_symlink(path) or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise WorkspaceSnapshotError("Unsafe arena file")
    return info


def _part_name(key: str) -> str:
    name = key.removeprefix("parts/")
    if (not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", name) or name.endswith(".")
            or re.fullmatch(r"(?i:con|prn|aux|nul|com\d|lpt\d)", name.split(".")[0])):
        raise WorkspaceSnapshotError("Invalid arena part name")
    return name


def _digest(record: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(record, sort_keys=True).encode()).hexdigest()


def read_workspace_record(run_dir: Path, path: Path) -> dict[str, Any]:
    """Load host metadata with the same single-link, bounded read as the sealed pack."""
    record = json.loads(_arena_file(run_dir, path, 16 << 20), object_pairs_hook=_reject_duplicate_json_keys)
    if not isinstance(record, dict):
        raise WorkspaceSnapshotError("Invalid read-only workspace record")
    return record


def allocate_arena_view(
    *, run_dir: Path, task_id: str, attempt: int, project_root: Path, pack_sha256: str, delivery_id: str,
    parts: Mapping[str, bytes] | tuple[()] = (),
) -> PreparedWorkspace:
    root = _attempt_dir(run_dir, task_id, attempt)
    if not re.fullmatch("[a-f0-9]{64}", pack_sha256) or not delivery_id:
        raise WorkspaceSnapshotError("Invalid arena delivery binding")
    root.mkdir(parents=True, exist_ok=True)
    manifest = root / "arena_view.json"
    if is_reparse_or_symlink(manifest) or manifest.exists():
        _regular(manifest)
    view = root / f"arena-view-{secrets.token_hex(6)}"
    view.mkdir(mode=0o700)
    try:
        expected: dict[str, str] = {}
        if parts:
            folder = view / "parts"
            folder.mkdir(mode=0o700)
            for key, data in parts.items():
                entry = folder / _part_name(key)
                with entry.open("xb") as stream:
                    stream.write(data)
                _regular(entry)
                entry.chmod(0o400)
                expected[entry.relative_to(view).as_posix()] = hashlib.sha256(data).hexdigest()
            folder.chmod(0o500)
        view.chmod(0o500)
        record: dict[str, Any] = {
            "view_kind": "arena", "view_id": view.name, "delivery_id": delivery_id, "pack_sha256": pack_sha256,
            "expected_files": expected, "attempt": attempt, "readonly": True, "worktree_path": str(view),
        }
        record["state_digest"] = _digest(record)
        write_text_atomic(manifest, json.dumps(record))
        return PreparedWorkspace("arena_view", view, project_root, disposable=True, readonly_manifest=manifest)
    except BaseException:
        cleanup_arena_view(root.parent, view)
        raise


def _entries(view: Path, *, readonly: bool) -> tuple[list[Path], list[Path]]:
    """Inspect the entire shallow tree before making any changes to permissions."""
    dirs = [view]
    files = []
    for folder in dirs:
        if is_reparse_or_symlink(folder) or not folder.is_dir():
            raise WorkspaceSnapshotError("Missing or unsafe arena directory")
        if readonly and os.name != "nt" and folder.stat().st_mode & 0o222:
            raise WorkspaceSnapshotError("Writable arena directory")
        for path in folder.iterdir():
            if folder == view and path.name == "parts":
                dirs.append(path)
                continue
            info = _regular(path)
            if readonly and (folder == view or info.st_mode & 0o222):
                raise WorkspaceSnapshotError("Unexpected or writable arena file")
            files.append(path)
    return dirs, files


def _verified_record(*, run_dir: Path, task_id: str, attempt: int, view: Path) -> dict[str, Any]:
    root = _attempt_dir(run_dir, task_id, attempt)
    if view.parent != root or not re.fullmatch("arena-view-[0-9a-f]{12}", view.name):
        raise WorkspaceSnapshotError("Arena view outside its bound attempt")
    try:
        record = read_workspace_record(run_dir, root / "arena_view.json")
        digest = record.pop("state_digest")
        if (record["view_kind"] != "arena" or record["view_id"] != view.name or record["attempt"] != attempt
                or record["worktree_path"] != str(view) or record["readonly"] is not True
                or not re.fullmatch("[a-f0-9]{64}", record["pack_sha256"])
                or not isinstance(record["delivery_id"], str) or not record["delivery_id"] or digest != _digest(record)):
            raise WorkspaceSnapshotError("Stale arena binding")
        expected = record["expected_files"]
        dirs, files = _entries(view, readonly=True)
        if (not isinstance(expected, dict) or len(dirs) != 1 + bool(expected)
                or {p.relative_to(view).as_posix() for p in files} != set(expected)):
            raise WorkspaceSnapshotError("Arena file set changed")
        for path in files:
            if _sha256_regular_file_nofollow(path, view.resolve()) != expected["parts/" + _part_name(path.name)]:
                raise WorkspaceSnapshotError("Arena content changed")
        return dict(record, state_digest=digest)
    except (OSError, ValueError, KeyError, TypeError, RecursionError) as exc:
        raise WorkspaceSnapshotError("Missing or invalid arena view") from exc


def verify_arena_view(*, run_dir: Path, task_id: str, attempt: int, view: Path) -> dict[str, Any]:
    record = _verified_record(run_dir=run_dir, task_id=task_id, attempt=attempt, view=view)
    return {key: record[key] for key in (
        "view_kind", "view_id", "delivery_id", "pack_sha256", "worktree_path", "state_digest",
    )}


def arena_read_path(*, run_dir: Path, task_id: str, attempt: int, view: Path, raw: str) -> Path | None:
    """Receipts name only verified files in this judge's view, including for relative reads."""
    path = Path(raw.replace("\\", "/"))
    if ".." in path.parts or (path.anchor and not path.is_absolute()):
        return None
    try:
        relative = (view / path).relative_to(view).as_posix()
        record = _verified_record(run_dir=run_dir, task_id=task_id, attempt=attempt, view=view)
    except (ValueError, OSError, WorkspaceSnapshotError):
        return None
    return view / relative if relative in record["expected_files"] else None


def cleanup_arena_view(task_dir: Path, view: Path) -> None:
    if (view.parent.parent != task_dir or not re.fullmatch(r"a[1-9][0-9]*", view.parent.name)
            or not re.fullmatch(r"arena-view-[0-9a-f]{12}", view.name) or ".." in view.parts):
        return
    try:
        if any(is_reparse_or_symlink(p) for p in (view.parent, *view.parent.parents)):
            return
        dirs, files = _entries(view, readonly=False)
        for folder in dirs:
            folder.chmod(0o700)
        for path in files:
            _regular(path)
            if os.name == "nt":
                path.chmod(0o600)
            path.unlink()
        for folder in reversed(dirs):
            folder.rmdir()
    except (OSError, WorkspaceSnapshotError):
        # Never fall back to a recursive delete on an untrusted tree.
        return
