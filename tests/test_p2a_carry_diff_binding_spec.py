"""Byte binding, provenance and exclusive consumption of carry_diff patches."""

import hashlib
import json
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
        "version": 1, "task_id": "t", "consumed_attempt": 2, "patch_sha256": DIGEST,
    }
    assert verify_carry_patch_binding(patch_path, task_id="t") == (False, "carry_patch_already_consumed", None)


def test_legacy_and_missing(patch_path: Path) -> None:
    assert verify_carry_patch_binding(patch_path, task_id="t") == (True, "", {
        "version": 0, "patch_sha256": DIGEST, "patch_bytes": len(RAW), "task_id": "t", "author_families": [],
    })
    assert verify_carry_patch_binding(patch_path, task_id="t", require_meta=True) == (
        False, "carry_patch_meta_missing", None,
    )
    patch_path.unlink()
    assert verify_carry_patch_binding(patch_path, task_id="t") == (False, "carry_patch_missing", None)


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


def test_fresh_export_is_bound(tmp_path: Path) -> None:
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

    with (
        patch.object(snapshot_evidence, "_worker_artifacts", return_value=[]),
        patch.object(snapshot_evidence, "export_task_patch_git", side_effect=export),
    ):
        result = build_reroute_handoff(
            run_id="r", task_row=row, feedback="", paths=SimpleNamespace(runs_dir=tmp_path), handoff_mode="carry_diff",
        )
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
