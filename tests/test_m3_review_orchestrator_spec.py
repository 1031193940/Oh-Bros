"""M3 Wave 1B spec: delta re-review hardening, truncated fail-closed, and convergence caps."""

import json
from pathlib import Path

import pytest

from oh_bros.contracts import RiskLevel
from oh_bros.quality.blind_review import parse_blind_review_pack_metadata
from oh_bros.quality.review_orchestrator import (
    _HIGH_AST_TRIGGERS,
    ConvergenceDecision,
    ReviewerOutcome,
    _outcome_evidence,
    build_delta_rereview_pack,
    check_delta_rereview_eligibility,
    evaluate_early_stop,
    evaluate_review_convergence,
    evaluate_review_evidence,
    extract_cited_criterion_ids,
)

PASS_TEXT = "Inspected src/a.py:2.\nVerdict: pass"
BASE_DELTA = dict(
    round_index=1,
    prev_spec_digest="spec-1",
    cur_spec_digest="spec-1",
    prev_files=["pkg/mod.py", "pkg/api.py", ".github/workflows/ci.yml"],
    delta_files=["pkg/mod.py"],
    delta_loc=5,
    prev_findings_count=0,
    prev_was_full_unsharded=True,
    delta_diff_text="",
    prev_risk=RiskLevel.HIGH,
    new_high_or_blocker_in_delta=False,
)

NOQA_ADDITION_DIFF = """diff --git a/pkg/mod.py b/pkg/mod.py
--- a/pkg/mod.py
+++ b/pkg/mod.py
@@ -1,1 +1,2 @@
 x = 1
+y = 2  # noqa
"""

MASKED_A8_DIFF = """diff --git a/pkg/api.py b/pkg/api.py
--- a/pkg/api.py
+++ b/pkg/api.py
@@ -1,1 +1,2 @@
 x = 1
+__all__ = ["x"]
diff --git a/.github/workflows/ci.yml b/.github/workflows/ci.yml
--- a/.github/workflows/ci.yml
+++ b/.github/workflows/ci.yml
@@ -1,1 +1,2 @@
 name: ci
+continue-on-error: true
"""

DELETION_A7_DIFF = """diff --git a/pkg/mod.py b/pkg/mod.py
--- a/pkg/mod.py
+++ b/pkg/mod.py
@@ -1,4 +1,2 @@
 x = 1
-\"\"\"
 # noqa
-\"\"\"
"""


def _delta(**overrides):
    return check_delta_rereview_eligibility(**{**BASE_DELTA, **overrides})


def test_criterion_markers_accept_namespaced_colon_ids() -> None:
    text = (
        "criterion_id: t-0123456789:unit.\n"
        "[ac:t-0123456789:unit], and [ac:AC-1.2]\n"
        "criterion = `plain.id`"
    )
    assert extract_cited_criterion_ids(text) == [
        "t-0123456789:unit",
        "AC-1.2",
        "plain.id",
    ]


def test_truncated_pass_without_coverage_context_fails_closed() -> None:
    outcome = ReviewerOutcome(
        agent_id="reader",
        family="one",
        review_text=PASS_TEXT,
        diff_truncated=True,
        tool_use_count=1,
    )
    check = _outcome_evidence(outcome)
    assert check.effective_verdict == "unverified"
    assert check.evidence_ok is False
    assert check.coverage_ok is False
    assert "missing_coverage_context_for_truncated_diff" in check.reasons
    assert evaluate_early_stop([outcome], risk_effective=RiskLevel.HIGH).action == "continue"


def test_truncated_concrete_high_still_cancels_peers_without_coverage_context() -> None:
    outcome = ReviewerOutcome(
        agent_id="reader",
        family="one",
        review_text=(
            "## Findings\n"
            "- [blocker][bug] src/a.py:4 returns the wrong result\n"
            "Verdict: fail"
        ),
        diff_truncated=True,
    )
    check = _outcome_evidence(outcome)
    assert check.has_concrete_high_or_blocker is True
    assert check.effective_verdict == "fail"
    assert evaluate_early_stop([outcome], risk_effective=RiskLevel.HIGH).action == (
        "cancel_peers_and_fix"
    )


def test_truncated_pass_with_precomputed_evidence_is_unchanged() -> None:
    evidence = evaluate_review_evidence(
        PASS_TEXT, diff_truncated=True, supports_tool_events=False
    )
    outcome = ReviewerOutcome(agent_id="reader", family="one", evidence=evidence)
    assert evaluate_early_stop([outcome], risk_effective=RiskLevel.HIGH).action == "approve"


def test_truncated_pass_with_coverage_context_uses_full_evaluation() -> None:
    outcome = ReviewerOutcome(
        agent_id="reader",
        family="one",
        review_text=PASS_TEXT,
        diff_truncated=True,
        target_diff_files=["src/a.py"],
        omitted_files=["src/a.py"],
        read_files=["src/a.py"],
    )
    check = _outcome_evidence(outcome)
    assert check.effective_verdict == "pass"
    assert check.coverage_ok is True
    assert evaluate_early_stop([outcome], risk_effective=RiskLevel.HIGH).action == "approve"


def test_high_ast_trigger_set_stays_complete() -> None:
    assert {"A1", "A2", "A3", "A5", "A7", "A8"} <= _HIGH_AST_TRIGGERS


def test_delta_uses_matched_triggers_for_medium_a7() -> None:
    decision = _delta(delta_diff_text=NOQA_ADDITION_DIFF)
    assert "A7" in decision.triggered_ast_signals
    assert decision.eligible is False
    assert "A7" in decision.escalation_reason


def test_delta_matched_triggers_catch_a8_masked_by_earlier_high() -> None:
    decision = _delta(
        prev_files=["pkg/api.py", ".github/workflows/ci.yml"],
        delta_files=["pkg/api.py", ".github/workflows/ci.yml"],
        delta_diff_text=MASKED_A8_DIFF,
    )
    assert "A1" in decision.triggered_ast_signals
    assert "A8" in decision.triggered_ast_signals
    assert decision.eligible is False


def test_delta_deletion_a7_requires_project_root(tmp_path: Path) -> None:
    source = tmp_path / "pkg" / "mod.py"
    source.parent.mkdir(parents=True)
    source.write_text('x = 1\n# noqa\n', encoding="utf-8")

    without_root = _delta(delta_diff_text=DELETION_A7_DIFF)
    assert "A7" not in without_root.triggered_ast_signals
    assert without_root.eligible is True

    with_root = _delta(delta_diff_text=DELETION_A7_DIFF, project_root=tmp_path)
    assert "A7" in with_root.triggered_ast_signals
    assert with_root.eligible is False


def test_delta_contract_spec_digest_changes_escalate() -> None:
    unchanged = _delta(prev_contract_spec_digest="contract-1", cur_contract_spec_digest="contract-1")
    assert unchanged.eligible is True

    contract_changed = _delta(
        prev_contract_spec_digest="contract-1", cur_contract_spec_digest="contract-2"
    )
    assert contract_changed.eligible is False
    assert "spec digest changed" in contract_changed.escalation_reason

    spec_changed = _delta(
        cur_spec_digest="spec-2",
        prev_contract_spec_digest="contract-1",
        cur_contract_spec_digest="contract-1",
    )
    assert spec_changed.eligible is False


def test_delta_pack_metadata_round_trips_through_standard_parser(tmp_path: Path) -> None:
    pack = build_delta_rereview_pack(
        prior_findings=["[high] prior finding"],
        delta_diff=NOQA_ADDITION_DIFF,
        cumulative_hunks=None,
        regression_proof="pytest: 3 passed",
        review_target="integration",
        diff_sha256="diff-sha",
        spec_digest="spec-1",
        contract_spec_digest="contract-1",
        integration_state_id="state-1",
        truncated=True,
        target_diff_files=["pkg/mod.py"],
        omitted_files=["pkg/mod.py"],
        p0_p1_omitted_files=["pkg/mod.py"],
        approved_checks={"AC-1": "pass"},
        approved_check_specs={
            "AC-1": {"cmd": "pytest -q", "mode": "required", "kind": "behavioral"}
        },
        contract_sha256="contract-sha",
        threat_model="Claude Code controls the input path.",
        out_of_scope_assumptions=["Legacy callers keep the old contract."],
        accepted_risks=["Network flakes are retried."],
    )
    pack_path = tmp_path / "delta-pack.md"
    pack_path.write_text(pack, encoding="utf-8")
    meta = parse_blind_review_pack_metadata(pack_path)

    assert meta["review_target"] == "integration"
    assert meta["diff_sha256"] == "diff-sha"
    assert meta["spec_digest"] == "spec-1"
    assert meta["contract_spec_digest"] == "contract-1"
    assert meta["integration_state_id"] == "state-1"
    assert meta["truncated"] == "true"
    assert json.loads(meta["target_diff_files"]) == ["pkg/mod.py"]
    assert json.loads(meta["omitted_files"]) == ["pkg/mod.py"]
    assert json.loads(meta["p0_p1_omitted_files"]) == ["pkg/mod.py"]
    assert json.loads(meta["approved_checks"]) == {"AC-1": "pass"}
    assert json.loads(meta["approved_check_specs"]) == {
        "AC-1": {"cmd": "pytest -q", "mode": "required", "kind": "behavioral"}
    }
    assert meta["contract_sha256"] == "contract-sha"
    assert "## Threat Model & Accepted Risk Scope" in pack
    assert "Legacy callers keep the old contract." in pack
    assert "Network flakes are retried." in pack
    assert "never exempt a real high/blocker finding" in pack
    assert "[REDACTED_AUTHOR]" in pack
    assert "Claude Code" not in pack


def test_delta_pack_without_new_metadata_keeps_legacy_shape() -> None:
    pack = build_delta_rereview_pack(
        prior_findings=[],
        delta_diff=NOQA_ADDITION_DIFF,
        cumulative_hunks=None,
        regression_proof="pytest: 1 passed",
    )
    assert pack.startswith("# Delta Re-Review Pack")
    assert "review_target:" not in pack
    assert "## Threat Model & Accepted Risk Scope" not in pack


@pytest.mark.parametrize(("risk", "checkpoint"), [
    (RiskLevel.LOW, 2), (RiskLevel.MEDIUM, 2), (RiskLevel.HIGH, 3), (RiskLevel.CRITICAL, 3),
])
def test_convergence_checkpoint_advises_without_halting(risk, checkpoint):
    assert evaluate_review_convergence(risk_effective=risk, round_count=checkpoint - 1).trigger == "none"
    decision = evaluate_review_convergence(risk_effective=risk, round_count=checkpoint)
    assert not decision.should_halt and decision.trigger == "checkpoint"
    assert decision.reason


@pytest.mark.parametrize("risk", [RiskLevel.LOW, RiskLevel.MEDIUM])
def test_convergence_low_medium_cap_is_five_rounds(risk: RiskLevel) -> None:
    before = evaluate_review_convergence(risk_effective=risk, round_count=4)
    assert isinstance(before, ConvergenceDecision)
    assert before.should_halt is False
    assert before.round_limit == 5

    for count in (5, 6):
        capped = evaluate_review_convergence(risk_effective=risk, round_count=count)
        assert capped.should_halt is True
        assert capped.trigger == "round_cap_low_medium"
        assert capped.round_limit == 5
        assert len(capped.recommended_options) == 3
        assert all(option[:2] in {"A.", "B.", "C."} for option in capped.recommended_options)


@pytest.mark.parametrize("risk", [RiskLevel.HIGH, RiskLevel.CRITICAL])
def test_convergence_high_critical_cap_is_eight_rounds(risk: RiskLevel) -> None:
    assert ConvergenceDecision().round_limit == 8
    before = evaluate_review_convergence(risk_effective=risk, round_count=7)
    assert before.should_halt is False
    assert before.round_limit == 8

    for count in (8, 9):
        capped = evaluate_review_convergence(risk_effective=risk, round_count=count)
        assert capped.should_halt is True
        assert capped.trigger == "round_cap_high_critical"
        assert capped.round_limit == 8
        assert len(capped.recommended_options) == 3


def test_convergence_growth_oscillation_ignores_test_files() -> None:
    decision = evaluate_review_convergence(
        risk_effective=RiskLevel.HIGH,
        round_count=1,
        wave1_source_additions={"src/big.py": 100, "src/stable.py": 10, "tests/test_big.py": 100},
        current_source_additions={"src/big.py": 251, "src/stable.py": 25, "tests/test_big.py": 1000},
        recent_rounds_high_files=[
            ["src/big.py", "src/stable.py", "tests/test_big.py"],
            ["src/big.py", "src/stable.py", "tests/test_big.py"],
        ],
    )
    assert decision.should_halt is True
    assert decision.trigger == "file_growth_oscillation"
    assert decision.oscillating_files == ["src/big.py"]
    assert len(decision.recommended_options) == 3


def test_convergence_growth_must_exceed_2_5x_and_repeat_in_both_rounds() -> None:
    exactly = evaluate_review_convergence(
        risk_effective=RiskLevel.HIGH,
        round_count=0,
        wave1_source_additions={"src/big.py": 100},
        current_source_additions={"src/big.py": 250},
        recent_rounds_high_files=[["src/big.py"], ["src/big.py"]],
    )
    assert exactly.should_halt is False
    assert exactly.trigger == "none"

    one_round = evaluate_review_convergence(
        risk_effective=RiskLevel.HIGH,
        round_count=0,
        wave1_source_additions={"src/big.py": 100},
        current_source_additions={"src/big.py": 1000},
        recent_rounds_high_files=[["other.py"], ["src/big.py"]],
    )
    assert one_round.should_halt is False
    assert one_round.trigger == "none"


def test_convergence_normalizes_backslashes_and_honors_custom_test_patterns() -> None:
    decision = evaluate_review_convergence(
        risk_effective=RiskLevel.HIGH,
        round_count=0,
        wave1_source_additions={"src\\big.py": 10, "src\\generated\\gen.py": 10},
        current_source_additions={"src/big.py": 100, "src/generated/gen.py": 100},
        recent_rounds_high_files=[
            ["src\\big.py", "src\\generated\\gen.py"],
            ["src/big.py", "src/generated/gen.py"],
        ],
        test_path_patterns=["**/generated/**"],
    )
    assert decision.trigger == "file_growth_oscillation"
    assert decision.oscillating_files == ["src/big.py"]


def test_convergence_round_cap_populates_oscillating_files() -> None:
    decision = evaluate_review_convergence(
        risk_effective=RiskLevel.MEDIUM,
        round_count=5,
        wave1_source_additions={"src/big.py": 10},
        current_source_additions={"src/big.py": 100},
        recent_rounds_high_files=[["src/big.py"], ["src/big.py"]],
    )
    assert decision.should_halt is True
    assert decision.trigger == "round_cap_low_medium"
    assert decision.oscillating_files == ["src/big.py"]


@pytest.mark.parametrize(("risk", "round_count"), [
    (RiskLevel.MEDIUM, 4),
    (RiskLevel.HIGH, 3),
    (RiskLevel.CRITICAL, 3),
    (RiskLevel.HIGH, 7),
    (RiskLevel.CRITICAL, 7),
])
def test_convergence_oscillation_fires_before_cap_near_round_limit(
    risk: RiskLevel, round_count: int
) -> None:
    decision = evaluate_review_convergence(
        risk_effective=risk,
        round_count=round_count,
        wave1_source_additions={"src/big.py": 10},
        current_source_additions={"src/big.py": 100},
        recent_rounds_high_files=[["src/big.py"], ["src/big.py"]],
    )
    assert decision.should_halt is True
    assert decision.trigger == "file_growth_oscillation"
    assert decision.oscillating_files == ["src/big.py"]


@pytest.mark.parametrize("risk", [RiskLevel.HIGH, RiskLevel.CRITICAL])
def test_convergence_round_cap_takes_precedence_with_oscillating_files(risk: RiskLevel) -> None:
    decision = evaluate_review_convergence(
        risk_effective=risk,
        round_count=8,
        wave1_source_additions={"src/big.py": 10},
        current_source_additions={"src/big.py": 100},
        recent_rounds_high_files=[["src/big.py"], ["src/big.py"]],
    )
    assert decision.should_halt is True
    assert decision.trigger == "round_cap_high_critical"
    assert decision.oscillating_files == ["src/big.py"]
