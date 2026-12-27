from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

import pytest

from oh_bros.contracts import AcceptanceCriterion, TaskBrief
from oh_bros.workspace import context_pack
from oh_bros.workspace.project_contract import ProjectContract


def build(root: Path, brief: TaskBrief, **options: Any) -> context_pack.ContextPack:
    return context_pack.build_context_pack(
        work_dir=root, project_root=root, base_commit="head", assume_clean=True,
        brief=brief, contract=ProjectContract(), **options,
    )


def test_v4_invalidates_v2_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    brief = TaskBrief(goal="version")
    assert context_pack._PACK_FORMAT_VERSION == "v4"
    current = build(tmp_path, brief)
    monkeypatch.setattr(context_pack, "_PACK_FORMAT_VERSION", "v2")
    assert build(tmp_path, brief).pack_id != current.pack_id


def test_full_and_outline_deliveries_survive_cache(tmp_path: Path) -> None:
    small = "café\r\n".encode()
    large = b"one\ntwo\nthree\n"
    (tmp_path / "z.txt").write_bytes(small)
    (tmp_path / "a.txt").write_bytes(large)
    brief = TaskBrief(goal="delivery", write_scope=["z.txt"], files=["a.txt"])
    cache = tmp_path / "packs"
    pack = build(tmp_path, brief, max_lines_per_file=2, cache_dir=cache)
    assert not pack.cache_hit
    assert [d.path for d in pack.deliveries] == pack.included_files == ["z.txt", "a.txt"]
    full, outline = pack.deliveries
    assert full.representation == "full" and full.reason is None
    assert full.content_sha256 == hashlib.sha256(small).hexdigest()
    assert full.rendered_bytes == len("#### `z.txt`\n```txt\ncafé\n```".encode())
    assert outline.representation == "outline" and outline.reason == "lines>2"
    assert outline.content_sha256 == hashlib.sha256(large).hexdigest()
    assert outline.rendered_bytes == len(pack.rendered_markdown.split("### Additional Files\n\n")[1].encode())
    assert pack.delivered_body_files() == ["z.txt"]

    cached = build(tmp_path, brief, max_lines_per_file=2, cache_dir=cache)
    assert cached.cache_hit and cached.deliveries == pack.deliveries
    assert cached.delivered_body_files() == ["z.txt"]


@pytest.mark.parametrize("invalid", [b"\x00", b"\xff"])
def test_unavailable_never_serializes_content(tmp_path: Path, invalid: bytes) -> None:
    (tmp_path / "bad.dat").write_bytes(b"PRIVATE_SENTINEL" + invalid)
    pack = build(tmp_path, TaskBrief(goal="binary", write_scope=["bad.dat"]))
    assert pack.included_files == ["bad.dat"]
    (delivery,) = pack.deliveries
    assert delivery.path == "bad.dat" and delivery.representation == "unavailable"
    assert delivery.reason == "unreadable" and delivery.content_sha256 is None
    assert delivery.rendered_bytes == 0 and pack.delivered_body_files() == []
    assert pack.rendered_markdown == ""
    assert "PRIVATE_SENTINEL" not in pack.model_dump_json()


def test_byte_cap_preserves_utf8_and_full_file_hash(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(context_pack, "_MAX_FILE_BYTES", 1024)
    full_bytes = b"x\n" + b"y" * 1021 + "雪".encode() + b"z" * 1024
    (tmp_path / "large.txt").write_bytes(full_bytes)
    brief = TaskBrief(goal="preview", write_scope=["large.txt"])
    pack = build(tmp_path, brief)
    (delivery,) = pack.deliveries
    assert pack.truncated is True and "雪" in pack.rendered_markdown and "zzz" not in pack.rendered_markdown
    assert delivery.representation == "ranges" and delivery.reason == "bytes>1024"
    assert delivery.content_sha256 == hashlib.sha256(full_bytes).hexdigest()
    outline = build(tmp_path, brief, max_lines_per_file=1).deliveries[0]
    assert outline.representation == "outline" and outline.reason == "lines>1;bytes>1024"


def test_budget_uses_block_spans_and_emitted_utf8_bytes(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_bytes(b"#### `c.txt`")
    second = ("雪  " + "x" * 80).encode()
    (tmp_path / "b.txt").write_bytes(second)
    (tmp_path / "c.txt").write_bytes(b"hidden")
    brief = TaskBrief(goal="clip", write_scope=["a.txt", "b.txt", "c.txt"])
    first_block = "#### `a.txt`\n```txt\n#### `c.txt`\n```"
    second_slice = "#### `b.txt`\n```txt\n雪"
    marker = "\n... [truncated]"
    prefix = f"### Write-Scope Files\n\n{first_block}\n\n"
    # The two spaces after the multibyte character are stripped before the marker.
    budget = len(prefix + second_slice + "  " + marker)
    pack = build(tmp_path, brief, max_chars=budget)
    assert pack.truncated and pack.rendered_markdown == prefix + second_slice + marker
    first, clipped, omitted = pack.deliveries
    assert first.representation == "full" and first.rendered_bytes == len(first_block.encode())
    assert clipped.representation == "ranges" and clipped.reason == "budget_truncated"
    assert clipped.rendered_bytes == len(second_slice.encode())
    assert clipped.content_sha256 == hashlib.sha256(second).hexdigest()
    assert omitted.representation == "omitted" and omitted.reason == "budget_omitted"
    assert omitted.rendered_bytes == 0 and omitted.content_sha256 == hashlib.sha256(b"hidden").hexdigest()
    assert pack.delivered_body_files() == ["a.txt", "b.txt"]

    partial_header = build(tmp_path, brief, max_chars=len(prefix + "#### `b" + marker))
    assert partial_header.deliveries[1].representation == "omitted"
    assert partial_header.deliveries[1].rendered_bytes == 0


def test_clipped_outline_and_dropped_section(tmp_path: Path) -> None:
    (tmp_path / "long.txt").write_bytes(b"first\nsecond")
    (tmp_path / "extra.txt").write_bytes(b"extra")
    brief = TaskBrief(goal="outline", write_scope=["long.txt"], files=["extra.txt"])
    emitted = "#### `long.txt`\n`2 lines`"
    budget = len(f"### Write-Scope Files\n\n{emitted}\n... [truncated]")
    pack = build(tmp_path, brief, max_lines_per_file=1, max_chars=budget)
    outline, dropped = pack.deliveries
    assert outline.representation == "outline" and outline.reason == "budget_truncated"
    assert outline.rendered_bytes == len(emitted.encode())
    assert dropped.representation == "omitted" and dropped.rendered_bytes == 0
    assert pack.delivered_body_files() == []


def test_grading_command_deduplication_and_cache_key(tmp_path: Path) -> None:
    brief = TaskBrief(goal="checks")
    checks = [
        AcceptanceCriterion(id="lint", text="lint", check="run-lint"),
        AcceptanceCriterion(id="unit", text="unit", check="run-tests"),
    ]
    normal = build(tmp_path, brief, all_checks=checks)
    empty = build(tmp_path, brief, all_checks=checks, omit_grading_check_ids=[])
    compact = build(tmp_path, brief, all_checks=checks, omit_grading_check_ids=["lint", "other"])
    reordered = build(tmp_path, brief, all_checks=checks, omit_grading_check_ids=["other", "lint"])
    single = build(tmp_path, brief, all_checks=checks, omit_grading_check_ids=["lint"])
    duplicate = build(tmp_path, brief, all_checks=checks, omit_grading_check_ids=["lint", "lint"])
    assert single.pack_id == duplicate.pack_id
    assert normal.pack_id == empty.pack_id != compact.pack_id == reordered.pack_id
    assert normal.grading_checks == compact.grading_checks
    assert "run-lint" in normal.rendered_markdown and "run-lint" not in compact.rendered_markdown
    assert "- `lint` (no_regression): (see Acceptance Criteria)" in compact.rendered_markdown
    assert "- `unit` (no_regression): `run-tests`" in compact.rendered_markdown
