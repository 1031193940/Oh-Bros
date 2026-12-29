"""Arena Pack v2.1 documentation and packaged skill parity."""

import re
from hashlib import sha256
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SKILL = ROOT / "plugins/oh-bros/skills/bros-arena/SKILL.md"
PACKAGED = ROOT / "src/oh_bros/assets/plugin/skills/bros-arena/SKILL.md"


def _phase(text: str, letter: str) -> str:
    section = text.split(f"## Phase {letter} ", 1)[1].split("\n## ", 1)[0]
    return " ".join(section.split())


def test_arena_skill_mirrors_are_identical_and_lf_only() -> None:
    public, packaged = SKILL.read_bytes(), PACKAGED.read_bytes()
    assert b"\r" not in public
    assert b"\r" not in packaged
    assert sha256(public).digest() == sha256(packaged).digest()
    assert public == packaged


def test_arena_skill_keeps_phase_boundaries_and_executor_instructions() -> None:
    text = SKILL.read_text(encoding="utf-8")
    assert "`Frame` → `Fan out` → `Cross-judge` → `Pick` → `Graft` → `Verify`" in text
    assert "strictly hidden" in _phase(text, "A")
    assert "competing_group" in _phase(text, "B")
    for phase in (_phase(text, "B"), _phase(text, "C")):
        for token in (
            "oh-bros exec <task_id>", "oh_bros_native_ack", "lease_token",
            "expected_attempt", "expected_revision", "oh_bros_report_submit",
        ):
            assert token in phase
    code, design = _phase(text, "F").split('**Design / architecture arenas (`role="design", access="read_only"`)**')
    assert '**Code arenas (`access="write"`)**' in code
    assert "before `oh-bros apply`" in code
    assert "no code-diff `bros-review` and no `oh-bros apply`" in design


def test_arena_skill_documents_report_size_and_verified_review() -> None:
    text = SKILL.read_text(encoding="utf-8")
    fan_out = _phase(text, "B")
    for token in ("15,000–25,000 characters", "3,500 words", "soft target", "sidecars", "losslessly"):
        assert token in fan_out

    judge = _phase(text, "C")
    for token in (
        'review_target="competing_group:<group_name>"',
        "immutable", "runs/<run_id>/arena/snapshots/<binding_sha256>/",
        "runs/<run_id>/arena/<group_name>.meta.json", "arena_meta_ref", "host-sealed",
        "reviews/blind-arena-*", "inaccessible via `oh_bros_artifact`", "immutable closed state",
        "`findings_logged`", "`cancelled`", "`superseded`", "can reopen and keep the group sealed",
        "Mode I", "Mode P", "Mode B", "arena_delivery_mode",
        "arena_candidates_covered", "arena_candidates_total",
        'oh_bros_status(run_id, view="focus")', "arena_cov", 'arena_verdict="pass"',
        "result_json.observed", 'review_verdict="pass"', "review_coverage_ok=true",
        "oh_bros_arena_result(run_id, competing_group)", "sealed=true", "`binding_sha256`", "`task_id`",
    ):
        assert token in judge


def test_readme_lists_arena_result_among_ten_server_tools() -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    match = re.search(r"Stateless 10-tool MCP server \(([^)]+)\)", readme)
    assert match is not None
    tools = set(re.findall(r"`(oh_bros_\w+)`", match.group(1)))
    assert len(tools) == 10
    assert "oh_bros_arena_result" in tools
