"""S6–S8 acceptance tests for the host's bugfix-only review decision."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing

import pytest

from oh_bros.contracts import AcceptanceCriterion, TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.quality.blind_review import build_blind_review_pack
from oh_bros.storage.sqlite_ledger import Ledger

PATCH = "a" * 64
REVISED = "b" * 64
SOURCE = "src/owner.py"


def _finding(origin="introduced", severity="medium", **fields):
    return {
        "origin": origin, "severity": severity, "location": f"{SOURCE}:5",
        "detail": "destroyed owner receives the next callback",
        "evidence": "test_release sends a callback after destroy", **fields,
    }


def _review(*findings, **fields):
    return {
        "family": "reader", "verdict": "pass", "coverage_ok": True, "candidate_id": PATCH,
        "findings": list(findings), **fields,
    }


def _assess(**overrides):
    from oh_bros.quality.bugfix_review import evaluate_bugfix_review

    case = {
        "candidate_id": PATCH, "risk": "medium", "authors": ["writer"],
        "reviews": [_review()], "changes": {SOURCE: ["unsubscribe before release"]},
        "changed_files": [SOURCE], "checks_passed": True, "round_count": 1,
        "verification": {"candidate_id": PATCH, "passed": ["test_release red to green"]},
    }
    return evaluate_bugfix_review(**{**case, **overrides})


@pytest.mark.parametrize("changes, files", [
    ({SOURCE: ["unsubscribe before release", "   "]}, [SOURCE]),
    ({SOURCE: ["unsubscribe before release"]}, [SOURCE, "debug.log"]),
    ({SOURCE: []}, [SOURCE]),
    ({}, []),
])
def test_t13_cumulative_diff_needs_a_reason_for_each_change(changes, files):
    result = _assess(changes=changes, changed_files=files)
    assert result["action"] == "rework" and result["reasons"]


@pytest.mark.parametrize("severity", ["Medium", "high", "blocker"])
@pytest.mark.parametrize("origin", ["introduced", "aggravated", "unresolved", "required"])
def test_t14_verified_issues_override_even_a_passing_review(severity, origin):
    result = _assess(reviews=[_review(_finding(origin, severity))])
    assert (result["review"], result["action"]) == ("Fail", "rework")
    assert len(result["remaining"]) == 1


def test_t15_rework_is_scoped_by_cause_not_file_or_age():
    introduced, aggravated = _finding(severity="high"), _finding("aggravated", location="src/sub.py:7")
    old = _finding("unrelated", evidence="same failure before and after, outside callback path")
    result = _assess(reviews=[_review(introduced, aggravated, old)])
    assert [issue["origin"] for issue in result["remaining"]] == ["introduced", "aggravated"]
    assert [issue["origin"] for issue in result["reported"]] == ["unrelated"]
    assert _assess(reviews=[_review(old, _finding(severity="low"))])["action"] == "deliver"
    veto = _assess(reviews=[_review(old, verdict="fail")])
    assert (veto["review"], veto["action"]) == ("Fail", "adjudicate")


@pytest.mark.parametrize("fields", [
    {"origin": "uncertain"}, {"evidence": " "}, {"origin": "unrelated", "evidence": ""},
    {"origin": "deferred"}, {"origin": "accepted_risk"}, {"origin": "refuted", "evidence": ""},
])
def test_t15_unsupported_or_deferred_finding_is_not_cleared(fields):
    result = _assess(reviews=[_review(_finding(**fields))])
    assert result["review"] != "Pass" and result["action"] == "adjudicate"


@pytest.mark.parametrize("missing_field", ["origin", "evidence"])
def test_t15_missing_finding_evidence_blocks_pass(missing_field):
    issue = _finding()
    del issue[missing_field]
    result = _assess(reviews=[_review(issue)])
    assert result["review"] != "Pass" and result["action"] == "adjudicate"


def test_t16_rechallenge_on_growth_and_honor_existing_stop_conditions():
    pending = [_review(_finding())]
    for before_cap in ({"round_count": 4}, {"risk": "high", "round_count": 7}):
        assert _assess(reviews=pending, scope_growth=True, **before_cap)["action"] == "rechallenge"
    for boundary in ({"round_count": 5}, {"risk": "high", "round_count": 8},
                     {"stop_reason": "same_root_cause_x2"}):
        result = _assess(reviews=pending, scope_growth=True, **boundary)
        assert result["action"] == "stop" and result["reasons"]
        assert _assess(reviews=[_review(_finding(origin="uncertain"))], **boundary)["action"] == "stop"
    for before_cap in ({"round_count": 4}, {"risk": "high", "round_count": 7}):
        assert _assess(reviews=pending, **before_cap)["action"] == "rework"
    for capped in ({"round_count": 5}, {"risk": "high", "round_count": 8}):
        assert _assess(**capped)["action"] == "deliver"


@pytest.mark.parametrize("reviews", [
    [], [_review(candidate_id=REVISED)], [_review(family="WRITER")], [_review(family="unknown")],
    [_review(coverage_ok=False)], [_review(verdict="unverified")], [_review(tier="workhorse")],
])
def test_t17_current_independent_review_is_required(reviews):
    result = _assess(reviews=reviews)
    assert result["review"] == "Unverified" and result["action"] == "review"


@pytest.mark.parametrize("authors", [[], [""], ["unknown"], ["first", "Reader"]])
def test_t17_incomplete_or_conflicting_authorship_cannot_pass(authors):
    result = _assess(authors=authors, reviews=[_review(), _review(family="different")])
    assert result["review"] == "Unverified" and result["action"] != "deliver"


def test_t17_critical_needs_two_independent_highest_effort_families():
    first = _review(effort="xhigh")
    for second in (first, _review(family="other", effort="high"), _review(family="writer", effort="xhigh")):
        assert _assess(reviews=[first, second], risk="critical")["review"] == "Unverified"
    reviews = [first, _review(family="other", effort="xhigh")]
    assert _assess(reviews=reviews, risk="critical")["review"] == "Pass"


@pytest.mark.parametrize("signals, expected", [
    ({"passed": ["editor test"], "blocked": ["no device"]}, "Partially Verified"),
    ({"passed": ["editor test"], "missing": ["GPU capture"]}, "Partially Verified"),
    ({"blocked": ["no device"]}, "Blocked"),
    ({"passed": ["device and editor test"]}, "Verified"),
    ({}, "Unverified"),
    ({"passed": ["   "]}, "Unverified"),
    ({"candidate_id": REVISED, "passed": ["different build"]}, "Unverified"),
    ({"passed": ["editor test"], "failed": ["device test"], "blocked": ["no capture"]}, "Failed"),
])
def test_t18_t19_verification_never_inherits_review_or_build_status(signals, expected):
    result = _assess(verification={"candidate_id": PATCH, **signals})
    assert (result["review"], result["verification"]) == ("Pass", expected)
    if expected == "Failed":
        assert result["action"] == "rework"
    assert _assess(checks_passed=False)["action"] != "deliver"


@pytest.mark.parametrize("signals", [
    {"candidate_id": REVISED, "passed": ["prior build"]},
    {"candidate_id": PATCH, "passed": ["editor"], "failed": "device crash"},
])
def test_t19_stale_or_malformed_observations_cannot_enable_handoff(signals):
    result = _assess(verification=signals)
    assert result["verification"] == "Unverified" and result["action"] != "deliver"


def test_t22_blind_pack_retains_history_contract_but_omits_private_context(tmp_path):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    brief = TaskBrief(
        goal="Retire stale callback", access="write", task_profile="bugfix", write_scope=[SOURCE],
        background="CANDIDATE_RANKING_AND_AUTHOR", non_goals=["Keep public event API"],
        acceptance_criteria=[AcceptanceCriterion(id="compat", text="Preserve the previous LOD fallback")],
    )
    task, _ = ledger.prepare_task(
        run_id="r-bugfix", request_id="write", project_root=str(tmp_path), brief=brief,
        agent_id="PRIVATE_AUTHOR", family="PRIVATE_FAMILY", model=None, effort=None,
    )
    patch = tmp_path / "candidate.patch"
    patch.write_text(f"diff --git a/{SOURCE} b/{SOURCE}\n--- a/{SOURCE}\n+++ b/{SOURCE}\n@@ -1 +1 @@\n-old\n+fixed\n")
    observed = {"diff_files": [SOURCE], "diff_artifact_ref": str(patch)}
    with closing(sqlite3.connect(ledger.db_path)) as connection, connection:
        connection.execute(
            "UPDATE tasks SET result_json=? WHERE task_id=?",
            (json.dumps({"observed": observed, "claimed": {"summary": "AUTHOR_SELF_EVALUATION"}}), task["task_id"]),
        )
    pack = build_blind_review_pack("r-bugfix", target=task["task_id"], ledger=ledger, paths=paths)
    text = pack.pack_path.read_text(encoding="utf-8")
    assert "Preserve the previous LOD fallback" in text and "Keep public event API" in text
    assert "+fixed" in text
    for private in ("CANDIDATE_RANKING_AND_AUTHOR", "PRIVATE_AUTHOR", "PRIVATE_FAMILY", "AUTHOR_SELF_EVALUATION"):
        assert private not in text


def test_t25_rework_requires_both_new_review_and_new_verification():
    assert _assess(reviews=[_review(_finding())])["action"] == "rework"
    repaired = {"candidate_id": REVISED, "round_count": 2}
    assert _assess(**repaired)["review"] == "Unverified"
    repaired["reviews"] = [_review(candidate_id=REVISED)]
    assert _assess(**repaired)["verification"] == "Unverified"
    repaired["verification"] = {"candidate_id": REVISED, "passed": ["test_release: 1 passed"]}
    result = _assess(**repaired)
    assert (result["review"], result["verification"], result["action"]) == ("Pass", "Verified", "deliver")
