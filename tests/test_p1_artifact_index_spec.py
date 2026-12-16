import hashlib
import json
import os
from pathlib import Path
from unittest.mock import patch

from oh_bros.storage.artifacts import index_artifact_file, read_artifact_section


def _page_size(page: dict) -> int:
    return len(json.dumps({"ok": True, **page}, ensure_ascii=False, separators=(",", ":")).encode())


def test_markdown_hierarchy_and_fences(tmp_path: Path) -> None:
    path = tmp_path / "report.md"
    prefix = "# 报告\r\n   ```python\r\n# comment\r\n   ```\r\n ~~~\n## hidden\n ~~~\n"
    parent = "##\tSection 2 ## \r\n### 2.1\r\n一\r\n### 2.2\n二\n"
    raw = (prefix + parent + "## End").encode()
    path.write_bytes(raw)
    sections = index_artifact_file(path)["sections"]
    assert [entry["title"] for entry in sections] == ["报告", "Section 2", "2.1", "2.2", "End"]
    assert [entry["level"] for entry in sections] == [1, 2, 3, 3, 2]
    assert sections[0]["end_offset"] == len(raw)
    assert sections[1]["start_offset"] == len(prefix.encode())
    assert sections[1]["end_offset"] == sections[3]["end_offset"] == raw.index(b"## End")
    assert sections[2]["end_offset"] == sections[3]["start_offset"]
    assert read_artifact_section(path, " S2 ")["content"] == parent
    assert read_artifact_section(path, "2.1")["content"] == "### 2.1\r\n一\r\n"


def test_plain_and_fenced_diff(tmp_path: Path) -> None:
    first = "diff --git a/old b/目录/new.py\r\n# ignore\r\n"
    second = "diff --git a/b b/b\n+line\n"
    for name, prefix, suffix in [("diff.patch", "", ""), ("blind-1.md", "# Files\n```diff\n", "```\n## End\n")]:
        path = tmp_path / name
        path.write_bytes((prefix + first + second + suffix).encode())
        sections = index_artifact_file(path)["sections"]
        files = [entry for entry in sections if entry["kind"] == "diff_file"]
        assert [entry["title"] for entry in files] == ["目录/new.py", "b"]
        assert files[0]["end_offset"] == files[1]["start_offset"]
        assert read_artifact_section(path, "new.py")["content"] == first
        assert read_artifact_section(path, "b")["content"] == second
        assert sections[-1]["title"] == ("End" if suffix else "b")


def test_expected_hash_bypasses_same_stat_cache(tmp_path: Path) -> None:
    path = tmp_path / "report.md"
    path.write_bytes(b"# Old\n")
    timestamp = path.stat().st_mtime_ns
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    assert index_artifact_file(path, expected_sha256=digest)["sha256"] == digest
    assert read_artifact_section(path, "s1", expected_sha256=f" {digest.upper()} ")["content"] == "# Old\n"
    for reader, args in [(read_artifact_section, ("Old",)), (index_artifact_file, ())]:
        path.write_bytes(b"# Old\n")
        os.utime(path, ns=(timestamp, timestamp))
        index_artifact_file(path, expected_sha256=digest)
        path.write_bytes(b"# New\n")
        os.utime(path, ns=(timestamp, timestamp))
        actual = hashlib.sha256(path.read_bytes()).hexdigest()
        result = reader(path, *args, expected_sha256=digest)
        assert result["stale_artifact"] and result["actual_sha256"] == actual
        assert result["expected_sha256"] == digest and not result.get("content")


def test_replacement_between_scan_and_page(tmp_path: Path) -> None:
    path, other = tmp_path / "one.md", tmp_path / "two.md"
    path.write_bytes(b"# Title\nold")
    other.write_bytes(b"# Title\nnew")
    for expected in (None, hashlib.sha256(path.read_bytes()).hexdigest()):
        with path.open("rb") as original, other.open("rb") as replacement:
            with patch.object(Path, "open", side_effect=[original, replacement]):
                page = read_artifact_section(path, "s1", expected_sha256=expected)
        assert page["stale_artifact"] and page["content"] == "" and page["bytes_read"] == 0


def test_resolution_and_short_section(tmp_path: Path) -> None:
    path = tmp_path / "report.md"
    assert not read_artifact_section(path, "s1")["exists"] and not index_artifact_file(path)["exists"]
    path.write_bytes(b"# S2\n# Foo\nx\n# FooBar\nsecret")
    for query in ("s2", "FOO"):
        page = read_artifact_section(path, query, limit=1)
        assert page["section_id"] == "s2" and page["content"] == "# Foo\nx\n"
        assert page["bytes_read"] == page["section_bytes"] == 8 and page["next_offset"] is None
    assert read_artifact_section(path, "s2", offset=100)["content"] == ""
    assert read_artifact_section(path, "BaR")["section_title"] == "FooBar"
    for query in ("  ", "absent"):
        assert read_artifact_section(path, query)["error"] == "section_not_found"
    ambiguous = read_artifact_section(path, "oo")
    assert ambiguous["error"] == "section_ambiguous"
    assert ambiguous["candidates"] == [{"id": "s2", "title": "Foo"}, {"id": "s3", "title": "FooBar"}]


def test_utf8_relative_pagination_and_json_escapes(tmp_path: Path) -> None:
    path = tmp_path / "report.md"
    section = "## 中文\n" + ("你好🌍" * 30 + "\x01" * 100) * 4 + "\n"
    path.write_bytes(("前言\n" + section + "## Hidden").encode())
    partial = read_artifact_section(path, "s1", offset=4, limit=64)
    assert partial["content"].encode() == section.encode()[6:partial["next_offset"]]
    assert partial["next_offset"] == 4 + partial["bytes_read"]
    offset = 0
    while True:
        page = read_artifact_section(path, "s1", offset=offset, limit=257, max_json_bytes=768)
        assert _page_size(page) <= 768 and page["section_offset"] == offset
        assert page["section_bytes"] == len(section.encode()) and 0 < page["bytes_read"] <= 257
        end = offset + page["bytes_read"]
        assert page["content"].encode() == section.encode()[offset:end]
        if not page["has_more"]:
            assert page["next_offset"] is None and end == len(section.encode())
            break
        assert page["next_offset"] == end
        offset = page["next_offset"]


def test_long_line_continuations(tmp_path: Path) -> None:
    path = tmp_path / "long.md"
    raw = b"x" * (256 * 1024) + b"# fake\n# Real\n"
    path.write_bytes(raw)
    result = index_artifact_file(path)
    assert result["sha256"] == hashlib.sha256(raw).hexdigest() and result["total_bytes"] == len(raw)
    assert result["total_sections"] == 1 and result["sections"][0]["start_offset"] == raw.index(b"# Real")


def test_index_limits_and_cache_isolation(tmp_path: Path) -> None:
    path = tmp_path / "report.md"
    path.write_bytes(b"# Section\n" * 100)
    result = index_artifact_file(path, max_json_bytes=1024)
    assert result["sections_truncated"] and result["total_sections"] == 100 and _page_size(result) <= 1024
    result["sections"][0]["title"] = "edited"
    assert len(index_artifact_file(path)["sections"]) == 100
    assert read_artifact_section(path, "s1")["section_title"] == "Section"
    path.write_bytes(b"# Section\n" * 501)
    result = index_artifact_file(path, max_json_bytes=100_000)
    assert result["sections_truncated"] and result["total_sections"] == 501 and len(result["sections"]) == 500
    assert result["sections"][-1]["bytes"] == len(b"# Section\n")
