import json
from pathlib import Path

import pytest

from oh_bros.storage.artifacts import read_artifact_slice


def _page_size(page: dict) -> int:
    return len(json.dumps({"ok": True, **page}, ensure_ascii=False, separators=(",", ":")).encode())


@pytest.mark.parametrize("limit", [1, 64])
@pytest.mark.parametrize("character", ["é", "中", "😀"])
def test_utf8_page_rewinds_each_partial_prefix(tmp_path: Path, character: str, limit: int) -> None:
    path = tmp_path / "report.txt"
    for partial_bytes in range(1, len(character.encode())):
        prefix = "x" * (64 - partial_bytes)
        original = prefix + character
        path.write_bytes(original.encode())
        first = read_artifact_slice(path, limit=limit)
        assert first["bytes_read"] == first["next_offset"] == len(prefix)
        second = read_artifact_slice(path, offset=first["next_offset"], limit=limit)
        assert first["content"] + second["content"] == original
        assert second["bytes_read"] == len(character.encode())
        assert not second["has_more"] and second["next_offset"] is None
        assert "encoding_lossy" not in first and "encoding_lossy" not in second


def test_json_budget_cuts_inside_emoji(tmp_path: Path) -> None:
    path = tmp_path / "report.txt"
    prefix = '"' * 64
    original = prefix + "😀" + "x" * 62
    path.write_bytes(original.encode())
    # The first binary-search probe is 65 bytes. A replacement fits, a full emoji does not.
    budget = _page_size(read_artifact_slice(path, limit=64)) + 3
    page = read_artifact_slice(path, max_json_bytes=budget)
    assert _page_size(page) <= budget
    assert page["bytes_read"] == page["next_offset"] == 64
    assert "encoding_lossy" not in page
    assert page["content"] + read_artifact_slice(path, offset=page["next_offset"])["content"] == original


def test_corrupt_bytes_and_incomplete_eof_are_lossy(tmp_path: Path) -> None:
    path = tmp_path / "report.txt"
    path.write_bytes(b"abc\xffdef" + b"x" * 56 + "中".encode() + b"\xf0\x9f")
    first = read_artifact_slice(path, limit=64)
    assert first["encoding_lossy"] is True
    assert first["content"] == "abc\ufffddef" + "x" * 56
    assert first["bytes_read"] == first["next_offset"] == 63
    second = read_artifact_slice(path, offset=first["next_offset"])
    assert second["encoding_lossy"] is True
    assert second["content"] == "中\ufffd"
    assert second["bytes_read"] == 5 and second["next_offset"] is None


def test_budget_fits_only_the_leading_emoji(tmp_path: Path) -> None:
    path = tmp_path / "report.txt"
    path.write_bytes("😀x".encode())
    expected = dict(read_artifact_slice(path), content="😀", bytes_read=4, has_more=True, next_offset=4)
    assert read_artifact_slice(path, max_json_bytes=_page_size(expected)) == expected


def test_lossy_flag_counts_toward_json_budget(tmp_path: Path) -> None:
    path = tmp_path / "report.txt"
    path.write_bytes(b"\xff" + b"x" * 100)
    expected = read_artifact_slice(path, limit=64)
    assert expected["encoding_lossy"] is True
    assert read_artifact_slice(path, max_json_bytes=_page_size(expected)) == expected


def test_minimum_page_makes_progress_even_when_metadata_exceeds_budget(tmp_path: Path) -> None:
    path = tmp_path / "report.txt"
    path.write_bytes(b"\xff" * 65)
    page = read_artifact_slice(path, limit=1, max_json_bytes=1)
    assert page["encoding_lossy"] is True
    assert page["bytes_read"] == page["next_offset"] == 1
