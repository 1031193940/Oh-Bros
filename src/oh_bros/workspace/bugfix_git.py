"""Materialize one reviewed Git patch without accepting or committing a worker task."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from oh_bros.workspace.isolation import compute_workspace_diff_sha256
from oh_bros.workspace.snapshot_evidence import _checked_worktree, _git, _git_revision, export_task_patch_git

# Git fires post-index-change even when read-tree writes a private GIT_INDEX_FILE.
_NO_HOOKS = ("-c", f"core.hooksPath={os.devnull}")


def _check_source(project: Path, base: str, paths: list[str]) -> None:
    if _git_revision(project) != base:
        raise ValueError("Git baseline moved. Revalidate the fix against the current revision.")
    dirty = _git(
        project, "--no-optional-locks", "--literal-pathspecs", "status", "--porcelain=v1",
        "--no-renames", "--untracked-files=all", "--ignored=matching", "--", *paths,
    )
    if dirty:
        raise ValueError(f"Reviewed changes overlap local work: {os.fsdecode(dirty).strip()}")


def deliver_git_fix(
    project_root: Path,
    *,
    base_commit: str,
    reviewed_patch: Path,
    reviewed_sha256: str,
    branch: str,
    destination: Path,
    expected_files: list[str] | None = None,
    expected_content_sha256: str | None = None,
) -> Path:
    """Stage the exact reviewed patch in a new persistent worktree at the verified base.

    The caller verifies authorization and review evidence before passing the SHA-256
    of the reviewed diff.patch. The writer's path set and raw workspace digest
    independently bind this artifact to the content that passed its checks.
    """
    patch = reviewed_patch.read_bytes()
    if not patch or hashlib.sha256(patch).hexdigest() != reviewed_sha256:
        raise ValueError("Empty or changed Git patch. Verify and review the current candidate.")
    project = Path(os.fsdecode(_git(project_root, "rev-parse", "--show-toplevel").removesuffix(b"\n"))).resolve()
    if os.path.lexists(destination):
        raise ValueError(f"Delivery directory must be new: {destination}")
    destination = destination.resolve()
    if destination.is_relative_to(project):
        raise ValueError("Delivery worktree must be outside the source workspace.")
    if not branch or branch.startswith("-") or _git_revision(project) != base_commit:
        raise ValueError("Invalid branch name or stale Git baseline.")
    _git(project, "check-ref-format", f"refs/heads/{branch}")
    with TemporaryDirectory() as scratch:
        # A private index finds both sides of renames, even for binary or quoted paths.
        index = Path(scratch) / "index"
        _git(project, *_NO_HOOKS, "read-tree", base_commit, index=index)
        _git(project, *_NO_HOOKS, "apply", "--cached", "--whitespace=nowarn", "-", index=index, stdin=patch)
        entries = _git(project, "diff", "--cached", "--no-renames", "--name-status", "-z", base_commit, "--", index=index)
        records = entries.removesuffix(b"\0").split(b"\0") if entries else []
        paths = [os.fsdecode(name) for name in records[1::2]]
        if not paths:
            raise ValueError("Git patch contains no changes.")
        if expected_files is not None and set(paths) != set(expected_files):
            raise ValueError("Git patch paths differ from the verified writer's file set.")
        if expected_content_sha256 is not None:
            # Match Git checkout filters (including CRLF) before creating any branch.
            preview = Path(scratch) / "preview"
            preview.mkdir()
            present = b"".join(name + b"\0" for action, name in zip(records[::2], records[1::2], strict=True) if action != b"D")
            if present:
                _git(project, *_NO_HOOKS, "checkout-index", f"--prefix={preview.as_posix()}/", "-z", "--stdin",
                     index=index, stdin=present)
            if compute_workspace_diff_sha256(preview, paths) != expected_content_sha256:
                raise ValueError("Checked-out patch bytes differ from the verified writer. Check file contents and EOL filters.")
        _check_source(project, base_commit, paths)
        _git(
            project, *_NO_HOOKS, "worktree", "add", "--no-track",
            "-b", branch, "--", str(destination), base_commit,
        )
        _checked_worktree(destination, project)
        _git(destination, *_NO_HOOKS, "apply", "--index", "--whitespace=nowarn", "-", stdin=patch)
        actual = Path(scratch) / "delivered.patch"
        export_task_patch_git(destination, base_commit, actual)
        if (actual.read_bytes() != patch
                or _git(destination, "symbolic-ref", "HEAD").rstrip() != os.fsencode(f"refs/heads/{branch}")
                or (expected_content_sha256 is not None
                    and compute_workspace_diff_sha256(destination, paths) != expected_content_sha256)):
            raise ValueError(f"Git content or branch changed during delivery. Preserved worktree for inspection: {destination}")
        _check_source(project, base_commit, paths)
    return destination
