"""T20/T25. Deliver a reviewed candidate to a new branch without committing it."""

from __future__ import annotations

import hashlib
import subprocess
from pathlib import Path
from typing import NamedTuple

import pytest

from oh_bros.workspace.isolation import compute_workspace_diff_sha256
from oh_bros.workspace.snapshot_evidence import _git, _git_revision, export_task_patch_git


class Candidate(NamedTuple):
    project: Path
    base: str
    patch: Path
    digest: str
    destination: Path
    branch: str = "bugfix/verified"

    def deliver(self, files: list[str] | None = None, content_digest: str | None = None) -> Path:
        from oh_bros.workspace.bugfix_git import deliver_git_fix

        return deliver_git_fix(
            self.project, base_commit=self.base, reviewed_patch=self.patch,
            reviewed_sha256=self.digest, branch=self.branch, destination=self.destination,
            expected_files=files, expected_content_sha256=content_digest,
        )


@pytest.fixture
def candidate(tmp_path: Path) -> Candidate:
    project = tmp_path / "source"
    project.mkdir()
    _git(project, "init", "-b", "main")
    _git(project, "config", "core.autocrlf", "false")
    _git(project, "config", "core.hooksPath", str(tmp_path / "no-hooks"))
    for name in ("source.txt", "obsolete", "local.txt"):
        (project / name).write_bytes(b"original\n")
    _git(project, "add", ".")
    _git(project, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "--no-gpg-sign", "-m", "fixture")
    base = _git_revision(project)

    worker = tmp_path / "candidate"
    _git(project, "worktree", "add", "--detach", str(worker), base)
    (worker / "source.txt").write_bytes(b"corrected\n")
    (worker / "obsolete").unlink()
    (worker / "new data.bin").write_bytes(b"fixture\x00\xff")
    patch = tmp_path / "diff.patch"
    assert export_task_patch_git(worker, base, patch, write_scope=["source.txt", "obsolete", "new data.bin"])
    return Candidate(project, base, patch, hashlib.sha256(patch.read_bytes()).hexdigest(), tmp_path / "local delivery")


def _user_state(project: Path) -> tuple[bytes, ...]:
    objects = _git(project, "cat-file", "--batch-all-objects", "--batch-check=%(objecttype) %(objectname)")
    return (
        _git(project, "symbolic-ref", "HEAD"),
        _git(project, "diff", "--cached", "--binary"),
        _git(project, "diff", "--binary"),
        _git(project, "status", "--porcelain", "-uall", "-z"),
        b"\n".join(sorted(line for line in objects.splitlines() if line.startswith(b"commit "))),
    )


def test_t20_t25_exact_git_delivery_preserves_staged_unstaged_and_untracked_user_files(candidate: Candidate) -> None:
    project = candidate.project
    (project / "local.txt").write_bytes(b"staged\n")
    _git(project, "add", "local.txt")
    (project / "local.txt").write_bytes(b"unstaged\n")
    (project / "notes.txt").write_bytes(b"private notes")
    before = _user_state(project)

    delivered = candidate.deliver()

    assert delivered == candidate.destination.resolve()
    assert _git(delivered, "branch", "--show-current").decode().strip() == candidate.branch
    assert _git_revision(delivered) == _git_revision(project) == candidate.base
    assert _user_state(project) == before
    assert (project / "notes.txt").read_bytes() == b"private notes"
    assert not (delivered / "notes.txt").exists()
    assert (delivered / "local.txt").read_bytes() == b"original\n"
    assert (delivered / "source.txt").read_bytes() == b"corrected\n"
    assert (delivered / "new data.bin").read_bytes() == b"fixture\x00\xff"
    assert not (delivered / "obsolete").exists()
    actual = candidate.patch.with_name("delivered.patch")
    assert export_task_patch_git(delivered, candidate.base, actual)
    assert hashlib.sha256(actual.read_bytes()).hexdigest() == candidate.digest


@pytest.mark.parametrize("conflict", ["staged", "unstaged", "untracked", "edited_patch", "moved_head", "directory", "branch", "nested"])
def test_t20_preflight_refuses_conflicts_without_creating_a_branch_or_worktree(candidate: Candidate, conflict: str) -> None:
    project = candidate.project
    if conflict == "staged":
        _git(project, "rm", "obsolete")
    elif conflict == "unstaged":
        (project / "source.txt").write_bytes(b"user edit")
    elif conflict == "untracked":
        (project / "new data.bin").write_bytes(b"user asset")
    elif conflict == "edited_patch":
        candidate.patch.write_bytes(candidate.patch.read_bytes().replace(b"corrected", b"different"))
    elif conflict == "moved_head":
        _git(project, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "--no-gpg-sign", "--allow-empty", "-m", "new base")
    elif conflict == "directory":
        candidate.destination.mkdir()
    elif conflict == "branch":
        _git(project, "branch", candidate.branch)
    elif conflict == "nested":
        candidate = candidate._replace(destination=project / "nested")

    original = _user_state(project)
    refs = _git(project, "show-ref")
    worktrees = _git(project, "worktree", "list", "--porcelain")
    with pytest.raises((ValueError, RuntimeError)):
        candidate.deliver()
    assert _user_state(project) == original
    assert _git(project, "show-ref") == refs
    assert _git(project, "worktree", "list", "--porcelain") == worktrees
    if conflict == "directory":
        assert list(candidate.destination.iterdir()) == []
    else:
        assert not candidate.destination.exists()


def test_t25_refuses_post_apply_drift_in_the_actual_delivery(candidate: Candidate, monkeypatch: pytest.MonkeyPatch) -> None:
    original_run = subprocess.run

    def mutate_after_apply(command, *args, **kwargs):
        result = original_run(command, *args, **kwargs)
        if "apply" in command and not result.returncode and (candidate.destination / "new data.bin").is_file():
            (candidate.destination / "source.txt").write_bytes(b"changed after application")
        return result

    monkeypatch.setattr(subprocess, "run", mutate_after_apply)
    with pytest.raises((ValueError, RuntimeError)):
        candidate.deliver()
    assert _git_revision(candidate.project) == candidate.base
    assert (candidate.project / "source.txt").read_bytes() == b"original\n"
    assert (candidate.destination / "source.txt").read_bytes() == b"changed after application"


@pytest.mark.parametrize("drift", ["extra_file", "different_content"])
def test_t25_refuses_patch_not_bound_to_observed_writes(candidate: Candidate, drift: str) -> None:
    worker = candidate.project.parent / "candidate"
    observed = ["source.txt", "obsolete", "new data.bin"]
    digest = compute_workspace_diff_sha256(worker, observed)
    if drift == "extra_file":
        (worker / "not reviewed.txt").write_bytes(b"unrelated")
    else:
        (worker / "source.txt").write_bytes(b"changed after tests\n")
    assert export_task_patch_git(worker, candidate.base, candidate.patch)
    # The artifact supplied to review is internally consistent but differs from the tested version.
    candidate = candidate._replace(digest=hashlib.sha256(candidate.patch.read_bytes()).hexdigest())
    refs = _git(candidate.project, "show-ref")
    with pytest.raises(ValueError):
        candidate.deliver(observed, digest)
    assert _git(candidate.project, "show-ref") == refs
    assert not candidate.destination.exists()


def test_t25_observed_crlf_and_both_rename_paths_round_trip(candidate: Candidate) -> None:
    worker = candidate.project.parent / "candidate"
    _git(candidate.project, "config", "core.autocrlf", "true")
    _git(candidate.project, "config", "diff.renames", "true")
    (worker / "source.txt").write_bytes(b"corrected\r\n")
    (worker / "new path.txt").write_bytes(b"original\r\n")
    files = ["source.txt", "new path.txt", "new data.bin", "obsolete"]
    assert export_task_patch_git(worker, candidate.base, candidate.patch)
    assert b"rename from obsolete" in candidate.patch.read_bytes()
    candidate = candidate._replace(digest=hashlib.sha256(candidate.patch.read_bytes()).hexdigest())
    delivered = candidate.deliver(files, compute_workspace_diff_sha256(worker, files))
    assert (delivered / "source.txt").read_bytes() == b"corrected\r\n"
    assert (delivered / "new path.txt").read_bytes() == b"original\r\n"
    assert not (delivered / "obsolete").exists()
