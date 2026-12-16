"""Byte binding, provenance and exclusive consumption of carry_diff patches."""

import hashlib
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from oh_bros.contracts import AccessMode, TaskBrief
from oh_bros.quality import handoff
from oh_bros.quality.handoff import (
    build_reroute_handoff,
    carry_patch_consumed_path,
    carry_patch_meta_path,
    consume_carry_patch_bytes,
    mark_carry_patch_consumed,
    verify_carry_patch_binding,
    write_carry_patch_binding,
)

RAW = b"diff --git a/a b/a\r\n+hello\x00\xff\x1a\n"
DIGEST = hashlib.sha256(RAW).hexdigest()


@pytest.fixture
def patch_path(tmp_path: Path) -> Path:
    path = tmp_path / "carry.patch"
    path.write_bytes(RAW)
    return path


def test_binding_and_single_use(patch_path: Path) -> None:
    meta = write_carry_patch_binding(patch_path, task_id="t", attempt=1, author_families=[" B ", "a", "b", ""])
    assert meta == {
        "version": 1, "patch_sha256": DIGEST, "patch_bytes": len(RAW),
        "task_id": "t", "source_attempt": 1, "author_families": ["a", "b"],
    }
    sidecar = patch_path.with_name("carry.patch.meta.json")
    assert sidecar.read_bytes() == (json.dumps(meta, sort_keys=True, separators=(",", ":")) + "\n").encode()
    with patch.object(handoff, "write_text_atomic") as write:
        assert write_carry_patch_binding(patch_path, task_id="t", attempt=1, author_families=["a", "b"]) == meta
        write.assert_not_called()
    assert verify_carry_patch_binding(patch_path, task_id="t", require_meta=True) == (True, "", meta)
    assert mark_carry_patch_consumed(patch_path, task_id="t", attempt=2, patch_sha256=DIGEST)
    assert not mark_carry_patch_consumed(patch_path, task_id="t", attempt=3, patch_sha256="different")
    assert json.loads(patch_path.with_name("carry.patch.consumed.json").read_bytes()) == {
        "version": 1, "task_id": "t", "consumed_attempt": 2, "patch_sha256": DIGEST, "applied": False,
    }
    assert verify_carry_patch_binding(patch_path, task_id="t") == (False, "carry_patch_already_consumed", None)


def test_apply_marker_binds_task_and_worktree(patch_path: Path) -> None:
    marker = carry_patch_consumed_path(patch_path)
    worktree = str(patch_path.parent / "work")

    def check():
        return handoff.is_carry_patch_applied_to_worktree(patch_path, task_id="t", worktree_path=worktree)

    assert check() == (False, "carry_patch_not_applied")
    assert mark_carry_patch_consumed(patch_path, task_id="t", attempt=2, patch_sha256=DIGEST)
    assert check() == (False, "carry_patch_not_applied")
    with patch.object(handoff, "_is_link", side_effect=lambda path: path == marker):
        assert check() == (False, "carry_patch_symlink_rejected")
        with pytest.raises(OSError):
            handoff.mark_carry_patch_applied(
                patch_path, task_id="t", attempt=2, worktree_path=worktree, patch_sha256=DIGEST,
            )
    handoff.mark_carry_patch_applied(patch_path, task_id="t", attempt=2, worktree_path=worktree, patch_sha256=DIGEST)
    assert check() == (True, "")
    assert not mark_carry_patch_consumed(patch_path, task_id="t", attempt=3, patch_sha256=DIGEST)
    applied = json.loads(marker.read_bytes())
    for edit, reason in (
        ({"version": 2}, "consumed_corrupt"), ({"applied": 1}, "not_applied"),
        ({"task_id": "other"}, "task_mismatch"), ({"worktree_path": worktree + "-other"}, "worktree_mismatch"),
        ({"worktree_path": None}, "worktree_mismatch"),
    ):
        marker.write_bytes(json.dumps({**applied, **edit}).encode())
        assert check() == (False, "carry_patch_" + reason)
    marker.write_bytes(b"{")
    assert check() == (False, "carry_patch_consumed_corrupt")


def test_reuse_requires_bound_metadata(patch_path: Path) -> None:
    from oh_bros import runner

    def check():
        return runner._check_reused_carry_patch(
            patch_path, task_id="t", worktree=patch_path.parent, boundary=patch_path.parent,
        )

    handoff.mark_carry_patch_applied(
        patch_path, task_id="t", attempt=2, worktree_path=str(patch_path.parent), patch_sha256=DIGEST,
    )
    assert check() == ([], "carry_patch_meta_missing")
    meta = write_carry_patch_binding(patch_path, task_id="t", attempt=1, author_families=["prior"])
    assert check() == (["prior"], "")
    sidecar = carry_patch_meta_path(patch_path)
    for edit, reason in (
        ({"version": True}, "meta_corrupt"), ({"version": 2}, "meta_corrupt"),
        ({"task_id": "other"}, "task_mismatch"), ({"patch_sha256": "wrong"}, "hash_mismatch"),
        ({"author_families": "prior"}, "meta_corrupt"), ({"author_families": ["prior", 1]}, "meta_corrupt"),
    ):
        sidecar.write_bytes(json.dumps({**meta, **edit}).encode())
        assert check() == ([], "carry_patch_" + reason)
    sidecar.write_bytes(b"{")
    assert check() == ([], "carry_patch_meta_corrupt")
    sidecar.unlink()
    sidecar.mkdir()
    assert check() == ([], "carry_patch_meta_unreadable")


def test_dangling_metadata_blocks_legacy_reuse(tmp_path: Path) -> None:
    from oh_bros import runner

    missing = tmp_path / "absent.patch"
    sidecar = carry_patch_meta_path(missing)
    try:
        sidecar.symlink_to(missing)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"Cannot create symlinks: {exc}")
    assert handoff._has_link_in_ancestors(sidecar, boundary=tmp_path)
    assert runner._check_reused_carry_patch(
        missing, task_id="t", worktree=tmp_path, boundary=tmp_path,
    ) == ([], "carry_patch_meta_symlink_rejected")


def test_legacy_and_missing(patch_path: Path) -> None:
    assert verify_carry_patch_binding(patch_path, task_id="t") == (True, "", {
        "version": 0, "patch_sha256": DIGEST, "patch_bytes": len(RAW), "task_id": "t", "author_families": [],
    })
    assert verify_carry_patch_binding(patch_path, task_id="t", require_meta=True) == (
        False, "carry_patch_meta_missing", None,
    )
    patch_path.unlink()
    assert verify_carry_patch_binding(patch_path, task_id="t") == (False, "carry_patch_missing", None)


def test_consume_requires_binding_and_returns_exact_bytes(patch_path: Path) -> None:
    assert consume_carry_patch_bytes(patch_path, task_id="t", attempt=2) == (
        False, "carry_patch_meta_missing", None, None,
    )
    assert not carry_patch_consumed_path(patch_path).exists()
    meta = write_carry_patch_binding(patch_path, task_id="t", attempt=1)
    assert consume_carry_patch_bytes(patch_path, task_id="t", attempt=2) == (True, "", RAW, meta)
    assert consume_carry_patch_bytes(patch_path, task_id="t", attempt=3) == (
        False, "carry_patch_already_consumed", None, None,
    )


def test_inclusive_ancestor_boundary(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    path = runs / "run" / "handoffs" / "carry.patch"
    path.parent.mkdir(parents=True)
    path.write_bytes(RAW)
    with patch.object(handoff, "_is_link", side_effect=lambda component: component == tmp_path):
        write_carry_patch_binding(path, task_id="t", attempt=1, boundary=runs)
        assert verify_carry_patch_binding(path, task_id="t", boundary=runs)[0]
    for linked in (runs, runs / "run"):
        with patch.object(handoff, "_is_link", side_effect=lambda component: component == linked):
            assert consume_carry_patch_bytes(path, task_id="t", attempt=2, boundary=runs) == (
                False, "carry_patch_symlink_rejected", None, None,
            )
            with pytest.raises(OSError):
                mark_carry_patch_consumed(path, task_id="t", attempt=2, patch_sha256=DIGEST, boundary=runs)
    assert not carry_patch_consumed_path(path).exists()


def test_reject_descriptor_swap(patch_path: Path) -> None:
    with patch.object(os.path, "samestat", return_value=False), pytest.raises(OSError):
        handoff._read_patch_bytes_nofollow(patch_path)
    if sys.platform == "win32":
        with patch("oh_bros.storage.checkpoint._win32_final_path_for_fd", return_value="other"), pytest.raises(OSError):
            handoff._read_patch_bytes_nofollow(patch_path)


def test_tampering_and_task_mismatch(patch_path: Path) -> None:
    meta = write_carry_patch_binding(patch_path, task_id="t", attempt=1)
    assert verify_carry_patch_binding(patch_path, task_id="other") == (False, "carry_patch_task_mismatch", None)
    sidecar = carry_patch_meta_path(patch_path)
    sidecar.write_bytes(json.dumps({**meta, "patch_bytes": 0}).encode())
    assert verify_carry_patch_binding(patch_path, task_id="t") == (False, "carry_patch_hash_mismatch", None)
    write_carry_patch_binding(patch_path, task_id="t", attempt=1)
    patch_path.write_bytes(RAW.replace(b"hello", b"world"))
    assert verify_carry_patch_binding(patch_path, task_id="t") == (False, "carry_patch_hash_mismatch", None)


def test_bad_metadata_and_family_sanitization(patch_path: Path) -> None:
    meta = write_carry_patch_binding(patch_path, task_id="t", attempt=1)
    sidecar = carry_patch_meta_path(patch_path)
    for invalid in (
        b"{",
        b"[]",
        json.dumps({**meta, "version": 2}).encode(),
        json.dumps({**meta, "author_families": "a"}).encode(),
    ):
        sidecar.write_bytes(invalid)
        assert verify_carry_patch_binding(patch_path, task_id="t") == (False, "carry_patch_meta_corrupt", None)
    sidecar.write_bytes(json.dumps({**meta, "author_families": [" A ", 1, None, "a", "", "B"]}).encode())
    assert verify_carry_patch_binding(patch_path, task_id="t") == (True, "", {**meta, "author_families": ["a", "b"]})


def test_size_limit_and_non_regular_file(patch_path: Path) -> None:
    with patch.object(handoff, "_MAX_PATCH_BYTES", len(RAW) - 1):
        with pytest.raises(ValueError):
            write_carry_patch_binding(patch_path, task_id="t", attempt=1)
        assert verify_carry_patch_binding(patch_path, task_id="t")[1].startswith("carry_patch_unreadable:")
        result = build_reroute_handoff(
            run_id="r", task_row={"task_id": "t"}, feedback="", paths=SimpleNamespace(runs_dir=patch_path.parent),
            handoff_mode="carry_diff", precomputed_carry_patch_path=patch_path,
        )
        assert result.carry_patch_path is None and result.carry_patch_sha256 is None
        assert "carry_diff binding rejected" in result.handoff_doc_path.read_text(encoding="utf-8")
        assert patch_path.read_bytes() == RAW
    with pytest.raises(OSError):
        handoff._read_patch_bytes_nofollow(patch_path.parent)


@pytest.mark.parametrize("kind", ["patch", "parent", "meta", "consumed"])
def test_links_fail_closed(tmp_path: Path, patch_path: Path, kind: str) -> None:
    target = patch_path
    if kind == "parent":
        link = tmp_path / "alias"
        target = tmp_path
        patch_path = link / patch_path.name
    elif kind == "patch":
        link = patch_path = tmp_path / "alias.patch"
    elif kind == "meta":
        link = carry_patch_meta_path(patch_path)
    else:
        link = carry_patch_consumed_path(patch_path)
    try:
        link.symlink_to(target, target_is_directory=kind == "parent")
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"Cannot create symlinks: {exc}")
    assert verify_carry_patch_binding(patch_path, task_id="t") == (False, "carry_patch_symlink_rejected", None)
    with pytest.raises(OSError):
        write_carry_patch_binding(patch_path, task_id="t", attempt=1)
    if kind != "meta":
        with pytest.raises(OSError, match="Refusing symlink/reparse"):
            mark_carry_patch_consumed(patch_path, task_id="t", attempt=2, patch_sha256=DIGEST)
    result = build_reroute_handoff(
        run_id="r", task_row={"task_id": "t"}, feedback="", paths=SimpleNamespace(runs_dir=tmp_path),
        handoff_mode="carry_diff", precomputed_carry_patch_path=patch_path,
    )
    assert result.carry_patch_path is None and result.carry_patch_sha256 is None
    assert "carry_diff binding rejected" in result.handoff_doc_path.read_text(encoding="utf-8")
    assert link.is_symlink() and patch_path.read_bytes() == RAW


def test_repeated_handoff_preserves_patch_and_authors(tmp_path: Path, patch_path: Path) -> None:
    brief = TaskBrief(goal="carry", access=AccessMode.WRITE, write_scope=["src/"], carried_author_families=["Gemini"])
    row = {
        "task_id": "t", "attempt": 4, "author_families_json": '["Codex"]', "family": "Claude",
        "brief_json": brief.model_dump_json(),
    }
    for token in ("first", "second"):
        result = build_reroute_handoff(
            run_id="r", task_row=row, feedback="", paths=SimpleNamespace(runs_dir=tmp_path),
            handoff_mode="carry_diff", precomputed_carry_patch_path=patch_path, unique_token=token,
        )
        assert patch_path.read_bytes() == RAW
        assert result.carry_patch_path == str(patch_path) and result.carry_patch_sha256 == DIGEST
        lines = result.handoff_doc_path.read_text(encoding="utf-8").splitlines()
        applied = next(index for index, line in enumerate(lines) if "Partial Patch Pre-Applied" in line)
        assert lines[applied + 1] == f"- **Carry Patch SHA-256**: `{DIGEST[:16]}`"
        meta = json.loads(carry_patch_meta_path(patch_path).read_bytes())
        assert meta["author_families"] == ["claude", "codex", "gemini"]
        assert meta["source_attempt"] == 4


@pytest.mark.parametrize("reject", [False, True])
def test_fresh_export_is_bound_or_discarded(tmp_path: Path, reject: bool) -> None:
    from oh_bros.workspace import snapshot_evidence

    brief = TaskBrief(goal="carry", access=AccessMode.WRITE, write_scope=["src/"])
    row = {
        "task_id": "t", "attempt": 1, "brief_json": brief.model_dump_json(),
        "worktree_path": str(tmp_path), "base_commit_used": "a" * 40,
    }

    def export(worktree: Path, base: str, destination: Path, **kwargs: object) -> bool:
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(RAW)
        return True

    def bind(path: Path, **kwargs):
        binding = write_carry_patch_binding(path, **kwargs)
        if reject:
            raise OSError("binding failed after writing sidecar")
        return binding

    with (
        patch.object(snapshot_evidence, "_worker_artifacts", return_value=[]),
        patch.object(snapshot_evidence, "export_task_patch_git", side_effect=export) as exported,
        patch.object(handoff, "write_carry_patch_binding", side_effect=bind),
    ):
        result = build_reroute_handoff(
            run_id="r", task_row=row, feedback="", paths=SimpleNamespace(runs_dir=tmp_path), handoff_mode="carry_diff",
        )
    if reject:
        destination = exported.call_args.args[2]
        assert not destination.exists() and not carry_patch_meta_path(destination).exists()
        assert result.carry_patch_path is None and result.carry_patch_sha256 is None
        return
    assert result.carry_patch_path and result.carry_patch_sha256 == DIGEST
    valid, reason, meta = verify_carry_patch_binding(Path(result.carry_patch_path), task_id="t", require_meta=True)
    assert valid and not reason and meta and meta["patch_sha256"] == DIGEST


def test_concurrent_claims_have_one_winner(patch_path: Path) -> None:
    write_carry_patch_binding(patch_path, task_id="t", attempt=1)
    workers = 8
    barrier = Barrier(workers)

    def claim(attempt: int) -> bool:
        barrier.wait(timeout=10)
        return mark_carry_patch_consumed(patch_path, task_id="t", attempt=attempt, patch_sha256=DIGEST)

    with ThreadPoolExecutor(max_workers=workers) as executor:
        results = list(executor.map(claim, range(2, 2 + workers)))
    assert results.count(True) == 1 and results.count(False) == workers - 1
    marker = json.loads(carry_patch_consumed_path(patch_path).read_bytes())
    assert marker["consumed_attempt"] == results.index(True) + 2
