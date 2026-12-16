"""G12 regression coverage for single-line blind pack headers and prompt budgets."""

import io
import json
from pathlib import Path
from unittest.mock import patch

from oh_bros.quality import blind_review as blind


NOTICE = (
    "Some P0/P1 omitted files were truncated from the prompt view; "
    "full coverage cannot pass without inspecting the complete manifest.\n"
)


def test_normal_pack_preserves_prompt_bytes_and_inline_metadata(tmp_path):
    pack = tmp_path / "blind-small.md"
    names = ["src/测试.py", "quoted\".py"]
    header = blind._omitted_header(names)
    assert header == ["p0_p1_omitted_files: " + json.dumps(names)]
    pack.write_bytes((
        '# Blind\r\nreview_target: integration\r\napproved_checks: {"B":"secret","A":"cmd"}\r\n'
        'target_diff_files: ["file"]\r\n' + header[0] + '\r\n\r\n## Diff\r\nomitted_files: body'
    ).encode())
    expected = (
        '# Blind\nreview_target: integration\napproved_check_ids: ["A", "B"]\n'
        f'omitted_p0_p1_files: {json.dumps(names, ensure_ascii=False)}\n\n## Diff\nomitted_files: body'
    )
    assert blind.render_blind_pack_for_prompt(pack, p0_p1_omitted_cap=2).encode() == expected.encode()
    assert json.loads(blind.parse_blind_review_pack_metadata(pack)["target_diff_files"]) == ["file"]


def test_giant_machine_line_is_drained_in_bounded_reads(tmp_path):
    pack = tmp_path / "blind-large.md"
    pack.write_bytes(b'# Blind\nomitted_files: [' + b'"a",' * (5 * 2**18) + b'"z"]\nnext: kept\n\nbody\n')
    original_open = Path.open

    class GuardedReader(io.BufferedReader):
        def readline(self, size=-1):
            assert 0 < size <= 65_536
            return super().readline(size)

        def read(self, size=-1):
            assert 0 < size <= 65_536
            return super().read(size)

    def guarded_open(path, mode):
        assert path == pack and mode == "rb"
        return GuardedReader(original_open(path, mode, buffering=0))

    with patch.object(Path, "read_text", side_effect=AssertionError), patch.object(Path, "open", guarded_open):
        metadata = blind.parse_blind_review_pack_metadata(pack, max_stream_bytes=65_536)
        assert "omitted_files" not in metadata and metadata["next"] == "kept"
        prompt = blind.render_blind_pack_for_prompt(pack, max_stream_bytes=65_536, p0_p1_omitted_cap=4)
    assert prompt == "# Blind\nnext: kept\napproved_check_ids: []\n\nbody\n"


def test_omission_cap_is_prompt_only(tmp_path):
    pack = tmp_path / "blind-cap.md"
    names = [f"src/{number}.py" for number in range(10)]
    original = ("# Blind\np0_p1_omitted_files: " + json.dumps(names) + "\n\nbody").encode()
    pack.write_bytes(original)
    prompt = blind.render_blind_pack_for_prompt(pack, p0_p1_omitted_cap=4)
    assert f"omitted_p0_p1_files: {json.dumps(names[:4])}\n" in prompt
    assert "omitted_p0_p1_total: 10\nomitted_p0_p1_truncated: true\n" + NOTICE in prompt
    assert names[4] not in prompt and pack.read_bytes() == original
    assert json.loads(blind.parse_blind_review_pack_metadata(pack)["p0_p1_omitted_files"]) == names


def test_unreadable_summaries_never_claim_empty_coverage(tmp_path):
    pack = tmp_path / "blind-unavailable.md"
    pack.write_bytes(b'# Blind\np0_p1_omitted_files: ["' + b"x" * 200 + b'"]\napproved_checks: {"id":"'
                     + b"y" * 200 + b'"}\n\nbody')
    prompt = blind.render_blind_pack_for_prompt(pack, max_stream_bytes=64)
    assert "omitted_p0_p1_truncated: true\n" + NOTICE in prompt
    assert "omitted_p0_p1_files: []" not in prompt and "approved_check_ids: []" not in prompt
    assert "Approved checks unavailable" in prompt and prompt.endswith("\n\nbody")
    assert "p0_p1_omitted_files" not in blind.parse_blind_review_pack_metadata(pack, max_stream_bytes=64)


def test_body_truncates_only_at_complete_utf8_characters(tmp_path):
    pack = tmp_path / "blind-body.md"
    pack.write_bytes(("# Blind\n\n" + "测" * 100).encode())
    prompt = blind.render_blind_pack_for_prompt(pack, max_stream_bytes=65)
    assert "\n\n" + "测" * 21 + "\n" in prompt and "\ufffd" not in prompt
    assert "body exceeded max_stream_bytes" in prompt and "full coverage cannot pass" in prompt


def test_disk_preview_requires_matching_complete_manifest(tmp_path):
    pack = tmp_path / "blind-preview.md"
    names = [f"src/{number}.py" for number in range(2_001)]
    header = blind._omitted_header(names)
    assert json.loads(header[0].partition(": ")[2]) == names[:50]
    assert header[1:] == ["p0_p1_omitted_total: 2001", "p0_p1_omitted_truncated: true"]
    pack.write_bytes(("\n".join(["# Blind", "diff_sha256: abc", *header, "", "body"])).encode())
    manifest = blind.pack_manifest_path(pack)
    original = json.dumps({"diff_sha256": "abc", "p0_p1_omitted_files": names}).encode()
    manifest.write_bytes(original)
    assert json.loads(blind.parse_blind_review_pack_metadata(pack)["p0_p1_omitted_files"]) == names
    assert "omitted_p0_p1_total: 2001\n" in blind.render_blind_pack_for_prompt(pack)
    assert manifest.read_bytes() == original
    manifest.write_bytes(original.replace(b"abc", b"bad"))
    assert "p0_p1_omitted_files" not in blind.parse_blind_review_pack_metadata(pack)
    assert NOTICE in blind.render_blind_pack_for_prompt(pack)
