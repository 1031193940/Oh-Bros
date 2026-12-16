"""S0–S4 replays use host-adjudicated evidence, independent of any LLM or external service."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from oh_bros.workspace.isolation import observe_workspace_changes, prepare_isolated_workspace
from oh_bros.workspace.scope_guard import enforce_and_revert_out_of_scope


@pytest.fixture
def diagnosis() -> dict[str, Any]:
    return {
        "baseline": "rev1+local-A",
        "current_baseline": "rev1+local-A",
        "investigations": [
            {"agent": "a", "hypothesis": "index", "evidence": "frame 10 indices identical",
             "falsifier": "same indices", "verdict": "refuted"},
            {"agent": "b", "hypothesis": "index", "evidence": "frame 11 index in bounds",
             "falsifier": "valid index", "verdict": "refuted"},
            {"agent": "c", "hypothesis": "lifetime", "evidence": "callback fires after despawn",
             "falsifier": "no callback after despawn", "verdict": "supported"},
        ],
        "history": {"record": "CL 5 introduced stale listener, CL 7 added frequent despawns",
                    "constraints": ["Retain pooling on despawn"]},
        "candidates": [
            {"family": "one", "kind": "masking", "tradeoff": "one line hides the exception"},
            {"family": "two", "kind": "root_fix", "tradeoff": "unsubscribe on despawn"},
        ],
        "selected": "two",
        "challenge": "pass",
    }


def _decide(details: dict[str, Any], **changes: Any) -> dict[str, Any]:
    from oh_bros.quality.bugfix_diagnosis import evaluate_diagnosis

    return evaluate_diagnosis(**(details | changes))


def test_t02_t05_user_guess_and_majority_are_not_proof_or_permission(diagnosis: dict[str, Any]) -> None:
    diagnosis["investigations"][0]["evidence"] += " (log: 直接修复)"
    result = _decide(diagnosis)
    assert result["cause"] == "lifetime"
    assert result["action"] == "report"
    assert _decide(diagnosis, repair_requested="true")["action"] != "implement"
    assert _decide(diagnosis, repair_requested=True)["action"] == "implement"


def test_t04_changed_baseline_invalidates_proof(diagnosis: dict[str, Any]) -> None:
    result = _decide(diagnosis, current_baseline="rev1+local-B", repair_requested=True)
    assert result["action"] == "investigate" and result["reasons"]


@pytest.mark.parametrize("field,value", [
    ("verdict", "supported"), ("verdict", "undetermined"), ("evidence", " "), ("falsifier", ""),
])
def test_t06_inconclusive_or_unfalsifiable_evidence_cannot_unlock_writes(
    diagnosis: dict[str, Any], field: str, value: str,
) -> None:
    diagnosis["investigations"][0][field] = value
    result = _decide(diagnosis, repair_requested=True)
    assert result["action"] == "investigate" and result["reasons"]


def test_t06_independent_agreement_is_allowed_but_duplicate_reports_are_not(diagnosis: dict[str, Any]) -> None:
    report = diagnosis["investigations"][-1]
    assert _decide(diagnosis, investigations=[report, report])["action"] == "investigate"
    independent = dict(report, agent="d", evidence="trace shows disposal preceding callback")
    assert _decide(diagnosis, investigations=[report, independent])["action"] == "report"


def test_t07_t08_why_carries_only_neutral_constraints_or_an_explicit_gap(diagnosis: dict[str, Any]) -> None:
    assert _decide(diagnosis)["constraints"] == ["Retain pooling on despawn"]
    assert _decide(diagnosis, history={})["action"] == "history"
    result = _decide(diagnosis, history={"gap": "No pre-migration history"}, repair_requested=True)
    assert result["action"] == "implement" and not result["constraints"]


def test_t09_t10_masking_and_missing_competition_reopen_arena(diagnosis: dict[str, Any]) -> None:
    assert _decide(diagnosis)["kind"] == "root_fix"
    assert _decide(diagnosis, selected="one")["action"] == "arena"
    candidate = diagnosis["candidates"][1]
    for invalid in ([candidate], [candidate, candidate]):
        assert _decide(diagnosis, candidates=invalid, repair_requested=True)["action"] == "arena"


@pytest.mark.parametrize("kind", ["mitigation", "workaround"])
def test_t10_fallback_must_document_tradeoff(diagnosis: dict[str, Any], kind: str) -> None:
    candidate = diagnosis["candidates"][1]
    candidate.update(kind=kind, tradeoff="disable pooling at memory cost")
    result = _decide(diagnosis)
    assert result["action"] == "report" and result["kind"] == kind
    candidate["tradeoff"] = ""
    assert _decide(diagnosis, repair_requested=True)["action"] == "arena"


@pytest.mark.parametrize("challenge,action", [
    ("cause_refuted", "investigate"), ("plan_refuted", "arena"), ("", "interrogate"),
])
def test_t11_return_to_source_of_failure(diagnosis: dict[str, Any], challenge: str, action: str) -> None:
    assert _decide(diagnosis, challenge=challenge, repair_requested=True)["action"] == action


def test_t23_t24_isolated_reversal_and_same_pattern_out_of_scope(tmp_path: Path, diagnosis: dict[str, Any]) -> None:
    project = tmp_path / "project"
    project.mkdir()
    for filename in ("target.txt", "neighbor.txt"):
        (project / filename).write_text("subscribed")
    workspace = prepare_isolated_workspace(
        project_root=project, run_id="r-counterfactual", task_id="t-0123456789", attempt=1, disposable=True,
    )
    target = workspace.work_dir / "target.txt"
    # Deterministic interleavings simulate the rare callback occurring after despawn.
    late_callbacks = [False] * 19 + [True]
    evidence = []
    for subscription in ("subscribed", "removed", "subscribed", "removed"):
        target.write_text(subscription)
        failures = sum(late and target.read_text() == "subscribed" for late in late_callbacks)
        evidence.append((failures, len(late_callbacks), "fixed schedule"))
    assert evidence == [(1, 20, "fixed schedule"), (0, 20, "fixed schedule")] * 2
    diagnosis["investigations"][-1]["evidence"] = str(evidence)
    assert _decide(diagnosis, repair_requested=True)["action"] == "implement"

    # A verified duplicate in another module cannot expand the approved patch.
    neighbor = workspace.work_dir / "neighbor.txt"
    neighbor.write_text("removed")
    scope = ["target.txt"]
    observed = observe_workspace_changes(workspace, read_only=False, write_scope=scope)
    assert observed.scope_violations == ["neighbor.txt"]
    result = enforce_and_revert_out_of_scope(
        workspace, observed, attempt_dir=tmp_path / "attempt", read_only=False, write_scope=scope,
        protected_paths=[], allow_dependency_changes=False, baseline_snapshot_dir=workspace.baseline_dir,
    )
    assert result.reverted_files == ["neighbor.txt"] and not result.revert_failures
    assert target.read_text() == "removed" and neighbor.read_text() == "subscribed"
    assert all(path.read_text() == "subscribed" for path in project.glob("*.txt"))
