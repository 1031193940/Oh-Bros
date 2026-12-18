"""Spec tests for Slice A open-question normalization in report parsing."""

from __future__ import annotations

import json

import pytest

from oh_bros.quality.report_parser import (
    _ASSUMPTION_RE,
    normalize_open_question,
    parse_claimed_report,
)


@pytest.mark.parametrize(
    "value",
    [
        "assumption: ok",
        "**Assumption**: x",
        "`assumption: x`",
        "*_assumption_*: reversible",
        "**assumption:** keep the public API",
    ],
)
def test_assumption_re_positive(value: str) -> None:
    assert _ASSUMPTION_RE.match(value)


@pytest.mark.parametrize(
    "value",
    [
        "a\u017f\u017fumption: x",
        "assumpt\u0130on: x",
        "假设：x",
        "assumption:",
        "**assumption:**",
        "assumption:   ",
        "assumption: \u3000",
        "assumption: ***",
        "assumption: `_`",
    ],
)
def test_assumption_re_negative(value: str) -> None:
    assert not _ASSUMPTION_RE.match(value)


def test_normalize_open_question_placeholders() -> None:
    assert normalize_open_question(None) == ""
    assert normalize_open_question("") == ""
    assert normalize_open_question("   ") == ""
    for placeholder in ("none", "None.", "**none**", "__none__", "*none*", "_none_", "`none`", "N/A", "n/a", "无", "无。"):
        assert normalize_open_question(placeholder) == "", placeholder


def test_normalize_open_question_preserves_real_questions() -> None:
    assert normalize_open_question("**real question**") == "**real question**"
    assert normalize_open_question("**none") == "**none"
    assert normalize_open_question("none; what?") == "none; what?"
    assert normalize_open_question("none; assumption: ok") == "assumption: ok"
    assert normalize_open_question("_none; assumption: ok_") == "assumption: ok"
    assert normalize_open_question({"question": "x"}) == "{'question': 'x'}"


def test_markdown_open_questions_normalization() -> None:
    raw = (
        "## Status\n"
        "done\n\n"
        "## Summary\n"
        "All good.\n\n"
        "## Open Questions\n"
        "- **none**\n"
        "* `N/A`\n"
        "1. 无。\n"
        "- None.\n"
        "- _none; assumption: ok_\n"
        "- **none\n"
        "- **real question**\n"
        "- none; what?\n"
    )
    parsed = parse_claimed_report(raw)
    assert parsed.parse_mode == "markdown"
    assert parsed.open_questions == [
        "assumption: ok",
        "**none",
        "**real question**",
        "none; what?",
    ]


def test_json_open_questions_normalization() -> None:
    payload = {
        "status": "done",
        "summary": "All good.",
        "open_questions": [
            "none",
            "n/a",
            "无。",
            "none; assumption: keep",
            "**real question**",
            "**none",
            "",
            None,
            {"question": "none"},
            {"question": "none; assumption: keep dict"},
            {"question": "**real question**"},
            {"question": None},
            {"question": "   "},
        ],
    }
    parsed = parse_claimed_report(json.dumps(payload))
    assert parsed.parse_mode == "json"
    assert parsed.open_questions == [
        "assumption: keep",
        "**real question**",
        "**none",
        "assumption: keep dict",
        "**real question**",
    ]
