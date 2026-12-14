"""M4 Wave 2A: T3 line budget counts non-test changed lines only."""

from pathlib import Path

import pytest

from oh_bros.contracts import RiskLevel
from oh_bros.routing.ratchet import evaluate_runtime_ratchet
from test_v05_phase2_risk_review_spec import brief, observed


def _evaluate(report, *, cap=100, risk=RiskLevel.LOW):
    return evaluate_runtime_ratchet(
        current_risk=risk, brief=brief(max_changed_lines=cap), observed=report
    )


def _diff_block(path: str, count: int) -> list[str]:
    return [
        f"diff --git a/{path} b/{path}",
        "new file mode 100644",
        "--- /dev/null",
        f"+++ b/{path}",
        f"@@ -0,0 +1,{count} @@",
        *(f"+line {index}" for index in range(count)),
    ]


def _write_artifact(tmp_path: Path, *, test_lines: int, source_lines: int) -> str:
    lines: list[str] = []
    if test_lines:
        lines += _diff_block("tests/test_m4_t3_sample.py", test_lines)
    if source_lines:
        lines += _diff_block("src/m4_t3_sample.py", source_lines)
    artifact = tmp_path / "change.patch"
    artifact.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return str(artifact)


def test_explicit_non_test_count_wins_over_large_test_total():
    """500+ test lines and 20 source lines must not trip a 100-line cap."""
    report = observed(
        non_test_changed_lines=20,
        added_lines=500,
        removed_lines=20,
        diff_files=["tests/test_m4_bulk.py", "src/m4_feature.py"],
    )
    result = _evaluate(report)
    assert "T3" not in result.matched_triggers
    assert result.risk_after == RiskLevel.LOW


@pytest.mark.parametrize(
    "risk,expected",
    [
        (RiskLevel.LOW, RiskLevel.MEDIUM),
        (RiskLevel.MEDIUM, RiskLevel.HIGH),
        (RiskLevel.HIGH, RiskLevel.HIGH),
        (RiskLevel.CRITICAL, RiskLevel.CRITICAL),
    ],
)
def test_explicit_non_test_count_over_cap_escalates_once(risk, expected):
    report = observed(non_test_changed_lines=150)
    result = _evaluate(report, risk=risk)
    assert "T3" in result.matched_triggers
    assert result.risk_after == expected
    if expected != risk:
        event = next(event for event in result.events if event.trigger_id == "T3")
        assert event.detail == "150 non-test changed lines > 100"


def test_diff_artifact_ignores_test_only_bulk(tmp_path):
    """200 test lines + 10 source lines stays under the cap even when totals are huge."""
    ref = _write_artifact(tmp_path, test_lines=200, source_lines=10)
    report = observed(diff_artifact_ref=ref, added_lines=999, removed_lines=999)
    result = _evaluate(report)
    assert "T3" not in result.matched_triggers
    assert result.risk_after == RiskLevel.LOW


def test_diff_artifact_counts_non_test_lines_only(tmp_path):
    """200 test lines + 150 source lines trips T3 on the 150 source lines alone."""
    ref = _write_artifact(tmp_path, test_lines=200, source_lines=150)
    report = observed(diff_artifact_ref=ref)
    result = _evaluate(report)
    assert "T3" in result.matched_triggers
    event = next(event for event in result.events if event.trigger_id == "T3")
    assert event.detail == "150 non-test changed lines > 100"


def test_all_test_diff_files_contribute_zero_lines():
    report = observed(diff_files=["tests/test_foo.py"], added_lines=300)
    result = _evaluate(report)
    assert "T3" not in result.matched_triggers
    assert result.risk_after == RiskLevel.LOW


def test_all_test_untracked_files_contribute_zero_lines():
    report = observed(untracked_files=["tests/test_foo.py", "tests/helpers/conftest.py"], added_lines=300)
    result = _evaluate(report)
    assert "T3" not in result.matched_triggers
    assert result.risk_after == RiskLevel.LOW


def test_mixed_touched_files_fall_back_to_total_lines():
    report = observed(diff_files=["src/app.py", "tests/test_foo.py"], added_lines=101)
    result = _evaluate(report)
    assert "T3" in result.matched_triggers


def test_missing_artifact_falls_back_to_all_test_detection(tmp_path):
    report = observed(
        diff_artifact_ref=str(tmp_path / "missing.patch"),
        diff_files=["tests/test_foo.py"],
        added_lines=300,
    )
    result = _evaluate(report)
    assert "T3" not in result.matched_triggers
    assert result.risk_after == RiskLevel.LOW


def test_legacy_total_lines_still_trigger_without_file_metadata():
    report = observed(added_lines=50, removed_lines=60, diff_files=[])
    result = _evaluate(report)
    assert "T3" in result.matched_triggers
    event = next(event for event in result.events if event.trigger_id == "T3")
    assert event.detail == "110 non-test changed lines > 100"
