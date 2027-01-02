"""Host-side decision for a single bugfix candidate. Never grants integration review_ok."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from oh_bros.contracts import RiskLevel
from oh_bros.quality.independence import evaluate_reviewer_independence, normalize_family, reviewer_family_union
from oh_bros.quality.review_orchestrator import evaluate_review_convergence
from oh_bros.routing.ratchet import check_delivery_gate


def _text(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""


def _verification_status(candidate_id: str, observations: Mapping[str, Any]) -> str | None:
    """Only behavior observations count. A passing build supplies no such evidence."""
    if not observations:
        return "Unverified"
    if not candidate_id or observations.get("candidate_id") != candidate_id:
        return None
    recorded = set()
    for field in ("passed", "failed", "missing", "blocked"):
        entries = observations.get(field, [])
        if not isinstance(entries, list) or not all(isinstance(entry, str) for entry in entries):
            return None
        if any(_text(entry) for entry in entries):
            recorded.add(field)
    if "failed" in recorded:
        return "Failed"
    if "passed" in recorded:
        return "Partially Verified" if recorded & {"missing", "blocked"} else "Verified"
    return "Blocked" if "blocked" in recorded else "Unverified"


def evaluate_bugfix_review(
    *,
    candidate_id: str,
    risk: str,
    authors: Sequence[str],
    reviews: Sequence[Mapping[str, Any]],
    changes: Mapping[str, list[str]],
    changed_files: Sequence[str],
    checks_passed: bool,
    verification: Mapping[str, Any],
    round_count: int,
    scope_growth: bool = False,
    stop_reason: str = "",
) -> dict[str, Any]:
    """Combine current engine verdicts with the host's per-finding evidence and diff rationale.

    The caller supplies the actual cumulative file list and qualified reviewer records.
    A deliver decision permits local handoff only. Resolution also requires the host to
    establish a root fix, verified behavior and a matching final delivery.
    """
    effective_risk = RiskLevel(risk)
    status = _verification_status(candidate_id, verification)
    reasons: list[str] = []
    remaining = []
    reported = []
    families = []
    unions = []
    verdicts = []
    efforts = ("xhigh", "max") if effective_risk == RiskLevel.CRITICAL else ("high", "xhigh", "max")
    unresolved_finding = False
    incomplete_review = not authors or not all(map(normalize_family, authors))
    for review in reviews:
        if review.get("candidate_id") != candidate_id:
            continue
        task_family = review.get("task_family", review.get("family"))
        extra = review.get("reviewer_families")
        eligibility = evaluate_reviewer_independence(
            task_family=task_family, observed_family=review.get("family"), reviewer_families=extra,
            author_families=authors, observed_independence=review.get("review_independence", "independent"),
            require_non_empty_authors=True,
        )
        families.append(eligibility.normalized_family)
        union, _ = reviewer_family_union(
            task_family=task_family, observed_family=review.get("family"), reviewer_families=extra,
        )
        unions.append(union)
        verdicts.append(_text(review.get("verdict")).casefold())
        if (
            not eligibility.independent
            or review.get("coverage_ok") is not True
            or review.get("tier", "flagship") != "flagship"
            or review.get("effort", "high") not in efforts
        ):
            incomplete_review = True
        findings = review.get("findings")
        if not isinstance(findings, list):
            unresolved_finding = True
            continue
        for finding in findings:
            if not isinstance(finding, Mapping):
                unresolved_finding = True
                continue
            severity = _text(finding.get("severity")).casefold()
            origin = _text(finding.get("origin"))
            if severity in {"low", "info"}:
                reported.append(finding)
            elif not _text(finding.get("evidence")) or severity not in {"medium", "high", "blocker"}:
                unresolved_finding = True
            elif origin in {"unrelated", "refuted"}:
                reported.append(finding)
            elif origin in {"introduced", "aggravated", "unresolved", "required"}:
                remaining.append(finding)
            else:
                unresolved_finding = True

    gate = check_delivery_gate(
        risk_effective_final=effective_risk, delivered_review_families=families,
        delivered_review_family_unions=unions,
        primary_author_families=authors, review_verdicts=verdicts,
    )
    reasons.extend(gate.missing_requirements)
    if incomplete_review or unresolved_finding or not _text(candidate_id):
        reasons.append("Incomplete review coverage, independence or finding evidence")
    if remaining or "fail" in verdicts:
        review_status = "Fail"
        reasons.append("In-scope findings remain" if remaining else "A current review failed")
    else:
        review_status = "Unverified" if reasons else "Pass"

    minimal = bool(changed_files) and set(changes) == set(changed_files) and all(
        isinstance(entries, list) and entries and all(_text(entry) for entry in entries)
        for entries in changes.values()
    )
    if not minimal:
        reasons.append("Remove or justify every outstanding change in the cumulative diff")
    if checks_passed is not True:
        reasons.append("Required project checks have not passed")
    if status == "Failed":
        reasons.append("Behavior still fails or regressed")

    if status is None:
        action = "stop"
        reasons.append("Behavior observations are malformed or refer to a different candidate")
    elif scope_growth:
        action = "rechallenge"
        reasons.append("Scope or complexity increased: revisit the plan")
    elif not minimal or remaining or status == "Failed" or checks_passed is not True:
        action = "rework"
    elif unresolved_finding or review_status == "Fail":
        action = "adjudicate"
        reasons.append("Check existing findings against the baseline. An outstanding fail still blocks delivery.")
    elif review_status != "Pass":
        action = "review"
    else:
        action = "deliver"

    guard = evaluate_review_convergence(risk_effective=effective_risk, round_count=round_count)
    if stop_reason or (action != "deliver" and guard.should_halt):
        action = "stop"
        reasons.append(stop_reason or guard.reason)
    return {
        "review": review_status, "verification": status or "Unverified", "action": action,
        "remaining": remaining, "reported": reported, "reasons": reasons,
    }
