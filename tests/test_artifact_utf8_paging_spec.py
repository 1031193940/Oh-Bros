"""Byte cursors survive UTF-8 cuts and JSON envelope shrinking."""

import json

import pytest

from oh_bros.storage.artifacts import _PRESERVED_REF_KEYS, cap_mcp_json, read_artifact_slice


def _size(payload):
    return len(json.dumps({"ok": True, **payload}, ensure_ascii=False, separators=(",", ":")).encode())


@pytest.mark.parametrize("unit", ["", "é", "中", "🙂", "e\u0301", "�", '"\x00\\\n\t中文🙂'])
@pytest.mark.parametrize("limit", [1, 65, 10000])
def test_lossless_pages(tmp_path, unit, limit):
    path = tmp_path / "file"
    raw = ("x" * 63 + unit * 150).encode() if unit else b""
    assert not read_artifact_slice(path)["exists"]
    path.write_bytes(raw)
    offset = 0
    while offset < len(raw):
        page = read_artifact_slice(path, offset=offset, limit=limit, max_json_bytes=512)
        assert "encoding_lossy" not in page and _size(page) <= 512
        assert page["bytes_read"] > 0 and page["offset"] == offset
        end = offset + page["bytes_read"]
        assert page["content"].encode() == raw[offset:end]
        assert page["has_more"] == (end < len(raw))
        assert page["next_offset"] == (end if end < len(raw) else None)
        offset = end
    assert offset == len(raw)
    for pos in (offset, offset + 5):
        page = read_artifact_slice(path, offset=pos)
        assert page["bytes_read"] == 0 and page["content"] == "" and not page["has_more"] and page["next_offset"] is None


@pytest.mark.parametrize("char", ["é", "中", "🙂"])
def test_minimum_page(tmp_path, char):
    path = tmp_path / "a"
    path.write_bytes((char + "字" * 100).encode())
    width = len(char.encode())
    single = dict(read_artifact_slice(path), bytes_read=width, has_more=True, content=char, next_offset=width)
    assert read_artifact_slice(path, limit=1, max_json_bytes=_size(single)) == single


@pytest.mark.parametrize("bad", [b"\x80", b"\xf0\x80\x80\x80", b"\xed\xa0\x80", b"\xff", b"\xe2\x82"])
def test_malformed_not_mistaken_for_boundary(tmp_path, bad):
    path = tmp_path / "file"
    prefix = bad.ljust(63, b"a")
    path.write_bytes(prefix + "🙂".encode())
    first = read_artifact_slice(path, limit=64)
    assert first["encoding_lossy"] is True and first["bytes_read"] == first["next_offset"] == 63
    assert first["content"] == prefix.decode(errors="replace")
    last = read_artifact_slice(path, offset=first["next_offset"])
    assert last["content"] == "🙂" and "encoding_lossy" not in last


def test_last_resort_order_and_byte_limits():
    assert _PRESERVED_REF_KEYS == (
        "error", "run_id", "task_id", "plan_ref", "conflict_pack_ref", "mission_artifact_ref",
        "pending_decision_count", "mission_ref", "roster_ref", "handoff_ref", "blind_review_pack",
        "arena_meta_ref", "review_pack_mode", "reader_brief", "digest",
    )
    payload = dict.fromkeys(_PRESERVED_REF_KEYS, "id")
    payload.update(blob="x" * 10000, plan_ref="p" * 800, mission_ref="m" * 700,
                   pending_decision_count=3, reader_brief="中" * 400)
    capped = json.loads(cap_mcp_json(payload))
    assert capped["reader_brief"] == "中" * 79 + "…"
    assert capped["mission_ref"] == "m" * 600 and capped["plan_ref"] == payload["plan_ref"]
    assert capped["pending_decision_count"] == 3
    del capped["summary"]
    middle = [k for k in reversed(_PRESERVED_REF_KEYS) if k not in ("reader_brief", "run_id", "plan_ref")]
    for key in ["reader_brief", "run_id", *middle, "plan_ref"]:
        assert json.loads(cap_mcp_json(payload, max_bytes=_size(capped))) == capped
        del capped[key]
    assert json.loads(cap_mcp_json(payload, max_bytes=_size(capped))) == capped
