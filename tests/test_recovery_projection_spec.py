"""Slice B spec tests for recovery, review convergence, and fail-closed projections."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from oh_bros.storage.human_view import sanitize_inline_text
from oh_bros.storage.mission_view import (
    _evidence_index,
    _has_integration_context,
    _latest_reviews_by_family,
    _required_review_families,
    _strict_independent_review_ok,
    current_integration_verified,
    project_review_convergence,
    render_mission_markdown,
    split_open_questions,
    update_mission_file,
)

_BASE_GATE: dict[str, Any] = {
    "state_id": "state-1",
    "integration_verified": True,
    "spec_digest": "spec-1",
    "review_policy_digest": "policy-1",
    "contract_sha256": "contract-1",
    "author_families": ["Author"],
    "proof_ok": True,
    "proof_passed": True,
    "verification_deferred": False,
    "active_failures": [],
    "review_ok": True,
    "review_pending": None,
    "required_review_families": 1,
}


def _gate(**changes: Any) -> dict[str, Any]:
    return {**_BASE_GATE, **changes}


def _review_row(
    task_id: str = "rv1",
    family: str = "reviewer",
    *,
    observed_family: str | None = None,
    created_at: str = "2026-01-02T00:00:00+00:00",
    attempt: int = 1,
    state: str = "succeeded",
    role: str = "verify_review",
    review_target: str = "integration",
    review_paths: list[str] | None = None,
    observed_changes: dict[str, Any] | None = None,
    flat_changes: dict[str, Any] | None = None,
    include_attempt: bool = True,
    brief_override: str | None = None,
    brief_missing: bool = False,
) -> dict[str, Any]:
    brief: dict[str, Any] = {"review_target": review_target}
    if review_paths is not None:
        brief["review_paths"] = review_paths
    observed: dict[str, Any] = {
        "review_target": "integration",
        "integration_state_id": "state-1",
        "spec_digest": "spec-1",
        "review_policy_digest": "policy-1",
        "contract_sha256": "contract-1",
        "family": family if observed_family is None else observed_family,
        "review_verdict": "pass",
        "review_coverage_ok": True,
    }
    if observed_changes:
        observed.update(observed_changes)
    result: dict[str, Any] = {"observed": observed, "claimed": {}}
    if include_attempt:
        result["attempt"] = attempt
    if flat_changes:
        result.update(flat_changes)
    row: dict[str, Any] = {
        "run_id": "r-test",
        "task_id": task_id,
        "role": role,
        "family": family,
        "state": state,
        "attempt": attempt,
        "created_at": created_at,
        "result_json": json.dumps(result),
        "brief_json": json.dumps(brief) if brief_override is None else brief_override,
    }
    if brief_missing:
        row.pop("brief_json")
    return row


@pytest.mark.parametrize(
    "run,tasks",
    [
        ({"integration_worktree": "/tmp/wt"}, []),
        ({"integration_branch": "oh-bros/integration/r-test"}, []),
        ({"integration_verify_gen": 1}, []),
        ({}, [{"task_id": "t1", "access": "write", "integrated": 1}]),
        ({"applied_state": "applying"}, []),
        ({"applied_state": "applied"}, []),
        ({"applied_state": "rolling_back"}, []),
        ({"applied_state": "rolled_back"}, []),
        ({"status": "applied"}, []),
    ],
)
def test_has_integration_context_positive(run: dict[str, Any], tasks: list[dict[str, Any]]) -> None:
    assert _has_integration_context(run, tasks) is True


@pytest.mark.parametrize(
    "run,tasks",
    [
        ({"base_commit": "a" * 40, "status": "completed_ready_for_apply"}, []),
        ({"applied_state": "unapplied", "status": "running"}, []),
        ({"integration_worktree": "  ", "integration_branch": ""}, []),
        ({"integration_verify_gen": 0}, []),
        ({"integration_verify_gen": True}, []),
        ({"integration_verify_gen": "1"}, []),
        ({}, [{"task_id": "t1", "access": "read_only", "integrated": 1}]),
        (
            {},
            [{
                "task_id": "t1",
                "integrated": 1,
                "brief_json": json.dumps({"access": "read_only"}),
            }],
        ),
        ({}, [{"task_id": "t1", "access": "write", "integrated": 0}]),
        ({"status": "running"}, [{"task_id": "t1", "access": "write", "integrated": False}]),
    ],
)
def test_has_integration_context_negative(run: dict[str, Any], tasks: list[dict[str, Any]]) -> None:
    assert _has_integration_context(run, tasks) is False


def test_current_integration_verified_uses_current_state_proof_only() -> None:
    gate: dict[str, Any] = {
        "state_id": "state-1",
        "proof_ok": True,
        "proof_passed": True,
        "verification_deferred": False,
        "active_failures": [],
    }
    assert current_integration_verified(gate) is True
    assert current_integration_verified({**gate, "verify_gen": 9, "integration_verify_gen": 3}) is True
    assert current_integration_verified({**gate, "effective_checks": []}) is True
    assert current_integration_verified({**gate, "base_moved": True}) is True
    for changes in (
        {"proof_passed": False},
        {"proof_ok": False},
        {"verification_deferred": True},
        {"active_failures": ["lint"]},
        {"state_id": "  "},
        {"state_id": None},
        {"active_failures": None},
    ):
        assert current_integration_verified({**gate, **changes}) is False, changes
    assert current_integration_verified(None) is False
    gate.pop("proof_passed")
    assert current_integration_verified(gate) is False


def test_latest_reviews_ordering_and_newer_failure_beats_older_pass() -> None:
    older_pass = _review_row("old", "reviewer", created_at="2026-01-01T00:00:00+00:00", attempt=1)
    newer_fail = _review_row(
        "new", "reviewer", created_at="2026-01-03T00:00:00+00:00", attempt=2,
        observed_changes={"review_verdict": "fail"},
    )
    latest = _latest_reviews_by_family(_gate(), [older_pass, newer_fail])
    assert set(latest) == {"reviewer"}
    assert latest["reviewer"] == {
        "task_id": "new", "verdict": "fail", "coverage_ok": True, "passed": False,
    }
    same_time_fail = _review_row(
        "high-attempt", "reviewer", created_at="2026-01-03T00:00:00+00:00", attempt=3,
        observed_changes={"review_verdict": "fail"},
    )
    assert _latest_reviews_by_family(
        _gate(), [older_pass, newer_fail, same_time_fail]
    )["reviewer"]["task_id"] == "high-attempt"


def test_latest_reviews_rejects_unbound_or_malformed_evidence() -> None:
    gate = _gate()
    good = _review_row("good", "reviewer")
    assert _latest_reviews_by_family(gate, [good])["reviewer"]["passed"] is True
    rejected = [
        _review_row("no-attempt", "reviewer", include_attempt=False),
        _review_row("wrong-attempt", "reviewer", flat_changes={"attempt": 9}),
        _review_row("wrong-run", "reviewer", flat_changes={"run_id": "other"}),
        _review_row("wrong-task", "reviewer", flat_changes={"task_id": "other"}),
        _review_row("sharded", "reviewer", review_paths=["src/a.py"]),
        _review_row("wrong-target", "reviewer", review_target="workspace_diff"),
        _review_row("bad-brief", "reviewer", brief_override="not json"),
        _review_row("missing-brief", "reviewer", brief_missing=True),
        _review_row("running", "reviewer", state="running"),
        _review_row("implementer", "reviewer", role="implement"),
        _review_row("empty-family", "", observed_family=""),
        _review_row("unknown-family", "unknown", observed_family="unknown"),
        _review_row("author-family", "author", observed_family="author"),
        _review_row("author-observed", "reviewer", observed_family="Author"),
        _review_row("family-mismatch", "reviewer", observed_family="other"),
    ]
    missing_family = _review_row("missing-observed-family", "reviewer")
    missing_family_result = json.loads(missing_family["result_json"])
    missing_family_result["observed"].pop("family")
    missing_family["result_json"] = json.dumps(missing_family_result)
    rejected.append(missing_family)
    for row in rejected:
        assert _latest_reviews_by_family(gate, [row]) == {}, row["task_id"]
    for field, value in (
        ("review_target", "workspace_diff"),
        ("integration_state_id", "other"),
        ("spec_digest", "other"),
        ("review_policy_digest", "other"),
        ("contract_sha256", "other"),
    ):
        row = _review_row(f"bad-{field}", "reviewer", observed_changes={field: value})
        assert _latest_reviews_by_family(gate, [row]) == {}, field
    no_contract = _review_row("no-contract", "reviewer", observed_changes={"contract_sha256": ""})
    assert _latest_reviews_by_family(gate, [no_contract]) == {}
    missing_contract = _review_row("missing-contract", "reviewer")
    missing_contract_result = json.loads(missing_contract["result_json"])
    missing_contract_result["observed"].pop("contract_sha256")
    missing_contract["result_json"] = json.dumps(missing_contract_result)
    assert _latest_reviews_by_family(gate, [missing_contract]) == {}
    for malformed in (
        None,
        _gate(state_id=" "),
        _gate(spec_digest=""),
        _gate(review_policy_digest=None),
        _gate(contract_sha256=None),
        _gate(author_families="author"),
        _gate(author_families=[1]),
        _gate(author_families=None),
    ):
        assert _latest_reviews_by_family(malformed, [good]) == {}, malformed


def test_strict_independent_review_requires_coverage_and_no_pending() -> None:
    row = _review_row("rv1", "reviewer")
    assert _strict_independent_review_ok(_gate(), [row]) is True
    for coverage in (None, False):
        bad = _review_row("rv1", "reviewer", observed_changes={"review_coverage_ok": coverage})
        assert _strict_independent_review_ok(_gate(), [bad]) is False
    assert _strict_independent_review_ok(_gate(review_pending={"family": "reviewer2"}), [row]) is False
    assert _strict_independent_review_ok(_gate(integration_verified=False), [row]) is False
    assert _strict_independent_review_ok(_gate(review_ok=False), [row]) is False
    second = _review_row("rv2", "reviewer2")
    assert _strict_independent_review_ok(_gate(required_review_families=2), [row]) is False
    assert _strict_independent_review_ok(_gate(required_review_families=2), [row, second]) is True
    assert _strict_independent_review_ok(_gate(required_review_families=True), [row]) is False
    assert _strict_independent_review_ok(_gate(required_review_families="bad"), [row]) is False
    assert _strict_independent_review_ok(None, [row]) is False
    assert _required_review_families(_gate(required_review_families=None)) == 1
    assert _required_review_families(_gate(required_review_families=False)) is None


def test_strict_independent_review_rejects_unbound_contract_and_family() -> None:
    assert _strict_independent_review_ok(
        _gate(), [_review_row(observed_changes={"contract_sha256": ""})]
    ) is False
    assert _strict_independent_review_ok(_gate(), [_review_row(observed_family="")]) is False
    assert _strict_independent_review_ok(_gate(), [_review_row(observed_family="unknown")]) is False
    assert project_review_convergence(
        _convergence(),
        _gate(review_ok=False, required_review_families=2),
        [_review_row(observed_family="")],
        raw_rounds=_raw_rounds(),
    ) is not None


def _convergence(**changes: Any) -> dict[str, Any]:
    return {
        "should_halt": True,
        "trigger": "round_cap_high_critical",
        "round_count": 8,
        "round_limit": 8,
        "oscillating_files": [],
        **changes,
    }


def _raw_rounds(state_id: str = "state-1") -> list[list[tuple[Any, ...]]]:
    return [[("task", "brief", "claimed", {"integration_state_id": state_id})]]


def test_projection_partial_pending_family_exception_hides_round_cap() -> None:
    gate = _gate(
        required_review_families=2,
        review_pending={"family": "reviewer2"},
        review_verdicts=["pass"],
        delivered_review_families=["reviewer"],
    )
    tasks = [_review_row("rv1", "reviewer")]
    assert project_review_convergence(_convergence(), gate, tasks, raw_rounds=_raw_rounds()) is None


def test_projection_partial_family_blocks_on_legacy_failures_and_gate_verdicts() -> None:
    strict_pass = _review_row("rv1", "reviewer", created_at="2026-01-01T00:00:00+00:00")
    base_gate = _gate(required_review_families=2, review_ok=False)

    # (a) Family 2 legacy fail with empty or missing contract_sha256 keeps halt (with and without gate verdict lists).
    fam2_empty_contract = _review_row(
        "rv2-empty-c", "reviewer2", observed_changes={"review_verdict": "fail", "contract_sha256": ""}
    )
    fam2_missing_contract = _review_row("rv2-miss-c", "reviewer2", observed_changes={"review_verdict": "fail"})
    parsed_mc = json.loads(fam2_missing_contract["result_json"])
    parsed_mc["observed"].pop("contract_sha256")
    fam2_missing_contract["result_json"] = json.dumps(parsed_mc)
    for legacy_row in (fam2_empty_contract, fam2_missing_contract):
        assert project_review_convergence(
            _convergence(), base_gate, [strict_pass, legacy_row], raw_rounds=_raw_rounds()
        ) == _convergence()
        assert project_review_convergence(
            _convergence(),
            _gate(
                required_review_families=2,
                review_ok=False,
                review_verdicts=["pass", "fail"],
                delivered_review_families=["reviewer", "reviewer2"],
            ),
            [strict_pass, legacy_row],
            raw_rounds=_raw_rounds(),
        ) == _convergence()

    # (b) Newer legacy fail on family 1 superseding family 1 older strict pass keeps halt.
    fam1_newer_legacy_fail = _review_row(
        "rv1-new-fail",
        "reviewer",
        created_at="2026-01-03T00:00:00+00:00",
        attempt=2,
        observed_changes={"review_verdict": "fail", "contract_sha256": ""},
    )
    assert project_review_convergence(
        _convergence(), base_gate, [strict_pass, fam1_newer_legacy_fail], raw_rounds=_raw_rounds()
    ) == _convergence()

    # (c) Gate reporting non-pass verdict, extra delivered family, or malformed verdict sequence keeps halt.
    for blocking_gate in (
        _gate(required_review_families=2, review_ok=False, review_verdicts=["pass", "fail"]),
        _gate(required_review_families=2, review_ok=False, delivered_review_families=["reviewer", "reviewer2"]),
        _gate(required_review_families=2, review_ok=False, review_verdicts="pass"),
        _gate(required_review_families=2, review_ok=False, delivered_review_families="reviewer"),
    ):
        assert project_review_convergence(
            _convergence(), blocking_gate, [strict_pass], raw_rounds=_raw_rounds()
        ) == _convergence()

    # (d) Family 2 legacy fail with missing brief_json, brief omitting review_target, missing observed.family, or missing result.attempt keeps halt.
    fam2_no_brief = _review_row(
        "rv2-no-brief", "reviewer2", brief_missing=True, observed_changes={"review_verdict": "fail"}
    )
    fam2_brief_no_target = _review_row(
        "rv2-brief-notarget", "reviewer2", brief_override="{}", observed_changes={"review_verdict": "fail"}
    )
    fam2_no_obs_fam = _review_row("rv2-no-ofam", "reviewer2", observed_changes={"review_verdict": "fail"})
    parsed_of = json.loads(fam2_no_obs_fam["result_json"])
    parsed_of["observed"].pop("family")
    fam2_no_obs_fam["result_json"] = json.dumps(parsed_of)
    fam2_no_attempt = _review_row(
        "rv2-no-att", "reviewer2", include_attempt=False, observed_changes={"review_verdict": "fail"}
    )
    for legacy_row in (fam2_no_brief, fam2_brief_no_target, fam2_no_obs_fam, fam2_no_attempt):
        assert project_review_convergence(
            _convergence(), base_gate, [strict_pass, legacy_row], raw_rounds=_raw_rounds()
        ) == _convergence()


def test_projection_full_family_blocks_on_newer_legacy_failure_and_allows_newer_strict_pass() -> None:
    older_pass_f1 = _review_row("rv1-old", "reviewer", created_at="2026-01-01T00:00:00+00:00", attempt=1)
    strict_pass_f2 = _review_row("rv2-ok", "reviewer2", created_at="2026-01-01T00:00:00+00:00", attempt=1)

    newer_legacy_failures = [
        _review_row(
            "rv1-new-empty-ofam",
            "reviewer",
            observed_family="",
            created_at="2026-01-03T00:00:00+00:00",
            attempt=2,
            observed_changes={"review_verdict": "fail"},
        ),
        _review_row(
            "rv1-new-empty-c-nocov",
            "reviewer",
            created_at="2026-01-03T00:00:00+00:00",
            attempt=2,
            observed_changes={"review_verdict": "fail", "contract_sha256": "", "review_coverage_ok": None},
        ),
        _review_row(
            "rv1-new-no-brief",
            "reviewer",
            created_at="2026-01-03T00:00:00+00:00",
            attempt=2,
            brief_missing=True,
            observed_changes={"review_verdict": "fail"},
        ),
    ]
    for newer_fail in newer_legacy_failures:
        # Single-family full pass path (required=1)
        g1 = _gate(required_review_families=1, review_ok=True)
        assert _strict_independent_review_ok(g1, [older_pass_f1, newer_fail]) is False
        assert project_review_convergence(
            _convergence(), g1, [older_pass_f1, newer_fail], raw_rounds=_raw_rounds()
        ) == _convergence()
        # Multi-family full pass path (required=2)
        g2 = _gate(required_review_families=2, review_ok=True)
        assert _strict_independent_review_ok(g2, [older_pass_f1, strict_pass_f2, newer_fail]) is False
        assert project_review_convergence(
            _convergence(), g2, [older_pass_f1, strict_pass_f2, newer_fail], raw_rounds=_raw_rounds()
        ) == _convergence()

    # Converse: older legacy fail superseded by a newer strict pass passes cleanly.
    older_legacy_fail = _review_row(
        "rv1-old-fail",
        "reviewer",
        observed_family="",
        created_at="2026-01-01T00:00:00+00:00",
        attempt=1,
        observed_changes={"review_verdict": "fail", "contract_sha256": ""},
    )
    newer_strict_pass = _review_row("rv1-new-pass", "reviewer", created_at="2026-01-04T00:00:00+00:00", attempt=2)
    assert _strict_independent_review_ok(_gate(required_review_families=1), [older_legacy_fail, newer_strict_pass]) is True
    assert project_review_convergence(
        _convergence(), _gate(required_review_families=1), [older_legacy_fail, newer_strict_pass], raw_rounds=_raw_rounds()
    ) is None


def test_projection_and_strict_review_reject_asymmetric_or_mismatched_gate_lists() -> None:
    strict_pass = _review_row("rv1", "reviewer")
    bad_list_kwargs: list[dict[str, Any]] = [
        {"review_verdicts": [], "delivered_review_families": ["reviewer"]},
        {"review_verdicts": ["pass"], "delivered_review_families": []},
        {"review_verdicts": ["pass"]},
        {"delivered_review_families": ["reviewer"]},
        {"review_verdicts": ["pass"], "delivered_review_families": ["reviewer", "reviewer"]},
        {"review_verdicts": ["pass", "pass"], "delivered_review_families": ["reviewer", "reviewer"]},
    ]
    for extra in bad_list_kwargs:
        # Full-family path (required=1)
        g_full = _gate(required_review_families=1, review_ok=True, **extra)
        assert _strict_independent_review_ok(g_full, [strict_pass]) is False, extra
        assert project_review_convergence(
            _convergence(), g_full, [strict_pass], raw_rounds=_raw_rounds()
        ) == _convergence(), extra
        # Partial-family path (required=2)
        g_partial = _gate(required_review_families=2, review_ok=False, **extra)
        assert project_review_convergence(
            _convergence(), g_partial, [strict_pass], raw_rounds=_raw_rounds()
        ) == _convergence(), extra


def test_projection_keeps_round_cap_when_not_currently_verified() -> None:
    gate = _gate(proof_passed=False)
    tasks = [_review_row("rv1", "reviewer")]
    assert project_review_convergence(_convergence(), gate, tasks, raw_rounds=_raw_rounds()) == _convergence()


def test_projection_keeps_round_cap_when_a_required_family_fails() -> None:
    gate = _gate(required_review_families=2)
    tasks = [
        _review_row("rv1", "reviewer"),
        _review_row("rv2", "reviewer2", observed_changes={"review_verdict": "fail"}),
    ]
    assert project_review_convergence(_convergence(), gate, tasks, raw_rounds=_raw_rounds()) == _convergence()


def test_projection_hides_round_cap_when_all_required_families_pass() -> None:
    gate = _gate(required_review_families=2)
    tasks = [_review_row("rv1", "reviewer"), _review_row("rv2", "reviewer2")]
    assert project_review_convergence(_convergence(), gate, tasks, raw_rounds=_raw_rounds()) is None


def test_projection_keeps_round_cap_when_newer_review_fails() -> None:
    gate = _gate()
    older = _review_row("old", "reviewer", created_at="2026-01-01T00:00:00+00:00")
    newer = _review_row(
        "new", "reviewer", created_at="2026-01-02T00:00:00+00:00", attempt=2,
        observed_changes={"review_verdict": "fail"},
    )
    assert project_review_convergence(_convergence(), gate, [older, newer], raw_rounds=_raw_rounds()) == _convergence()


def test_projection_keeps_round_cap_on_latest_round_state_mismatch() -> None:
    gate = _gate()
    tasks = [_review_row("rv1", "reviewer")]
    assert project_review_convergence(
        _convergence(), gate, tasks, raw_rounds=_raw_rounds("other-state")
    ) == _convergence()


def test_projection_never_hides_oscillation_even_with_zero_rounds() -> None:
    gate = _gate()
    tasks = [_review_row("rv1", "reviewer")]
    decision = _convergence(round_count=0, trigger="round_cap_low_medium", oscillating_files=["src/a.py"])
    assert project_review_convergence(decision, gate, tasks, raw_rounds=_raw_rounds()) == decision


def test_projection_keeps_round_cap_when_integration_verified_false() -> None:
    gate = _gate(integration_verified=False)
    tasks = [_review_row("rv1", "reviewer")]
    assert project_review_convergence(_convergence(), gate, tasks, raw_rounds=_raw_rounds()) == _convergence()


def test_projection_hides_round_cap_for_strict_pass_with_base_moved() -> None:
    gate = _gate(base_moved=True)
    tasks = [_review_row("rv1", "reviewer")]
    assert project_review_convergence(_convergence(), gate, tasks, raw_rounds=_raw_rounds()) is None


def test_projection_supports_models_and_does_not_mutate_inputs() -> None:
    class DecisionModel:
        def __init__(self, data: dict[str, Any]) -> None:
            self._data = data

        def model_dump(self) -> dict[str, Any]:
            return dict(self._data)

    decision = _convergence()
    gate = _gate(integration_verified=False)
    tasks = [_review_row("rv1", "reviewer")]
    decision_before = json.dumps(decision, sort_keys=True)
    gate_before = json.dumps(gate, sort_keys=True)
    assert project_review_convergence(decision, gate, tasks, raw_rounds=_raw_rounds()) == _convergence()
    assert json.dumps(decision, sort_keys=True) == decision_before
    assert json.dumps(gate, sort_keys=True) == gate_before
    assert project_review_convergence(
        DecisionModel(_convergence()), _gate(), tasks, raw_rounds=_raw_rounds()
    ) is None
    assert project_review_convergence(
        _convergence(should_halt=False), _gate(), tasks, raw_rounds=_raw_rounds()
    ) is None
    oscillation = _convergence(trigger="file_growth_oscillation", oscillating_files=[])
    assert project_review_convergence(oscillation, _gate(), tasks, raw_rounds=_raw_rounds()) == oscillation


def test_update_mission_file_fails_closed_with_integration_context(tmp_path: Path) -> None:
    run_dir = tmp_path / "runs" / "r-test"
    run_dir.mkdir(parents=True)
    run = {
        "run_id": "r-test", "objective": "x", "project_root": "/project", "base_commit": None,
        "status": "running", "updated_at": "now", "integration_branch": "oh-bros/integration/r-test",
    }
    checkpoint = {"state": {"status": "completed_ready_for_apply", "batch_verified": True}}
    mission = update_mission_file(run_dir, run=run, tasks=[], runtime_checkpoint=checkpoint).read_text(
        encoding="utf-8"
    )
    assert "尚未确认检查通过" in mission and "批量检查已通过" not in mission
    assert "暂不可应用" in mission and "已就绪" not in mission
    explicit = update_mission_file(
        run_dir, run=run, tasks=[], runtime_checkpoint=checkpoint,
        integration_verified=True, delivery_ready=True,
    ).read_text(encoding="utf-8")
    assert "批量检查已通过" in explicit and "已就绪，等待应用" in explicit
    partial = update_mission_file(
        run_dir, run=run, tasks=[], runtime_checkpoint=checkpoint, integration_verified=True,
    ).read_text(encoding="utf-8")
    assert "批量检查已通过" in partial and "暂不可应用" in partial


def test_update_mission_file_legacy_without_integration_context(tmp_path: Path) -> None:
    run_dir = tmp_path / "runs" / "legacy"
    run_dir.mkdir(parents=True)
    run = {
        "run_id": "r-test", "objective": "x", "project_root": "/project",
        "base_commit": "a" * 40, "status": "completed_ready_for_apply", "updated_at": "now",
    }
    checkpoint = {"state": {"status": "completed_ready_for_apply", "batch_verified": True}}
    mission = update_mission_file(run_dir, run=run, tasks=[], runtime_checkpoint=checkpoint).read_text(
        encoding="utf-8"
    )
    assert "批量检查已通过" in mission and "已就绪，等待应用" in mission


def test_evidence_index_and_mission_preserve_all_oscillating_files() -> None:
    paths = [f"src/file_{index}.py" for index in range(8)] + ["src/[evil]<x>.py"]
    convergence = {
        "should_halt": True, "trigger": "file_growth_oscillation", "round_count": 8,
        "round_limit": 8, "oscillating_files": paths,
    }
    lines = _evidence_index("r-test", [], [], convergence)
    joined = "\n".join(lines)
    assert any("Oscillating files" in line for line in lines)
    for path in paths[:8]:
        assert path in joined
    assert sanitize_inline_text("src/[evil]<x>.py") in joined
    assert "[evil]" not in joined
    run = {
        "run_id": "r-test", "objective": "x", "project_root": "/project", "base_commit": None,
        "status": "running", "updated_at": "now",
    }
    mission = render_mission_markdown(run=run, tasks=[], review_convergence=convergence)
    for path in paths[:8]:
        assert path in mission


def test_split_open_questions_normalizes_placeholders_and_rejects_bad_assumptions() -> None:
    raw = [
        "none", "None.", "**none**", "`N/A`", "无。", "", None, "   ",
        "none; assumption: ok", "_none; assumption: keep_", "**Assumption**: keep API",
        "aſſumption: x", "assumptİon: y", "assumption:", "**assumption:**", "假设：z",
        "assumption: \u3000", "assumption: ***",
    ]
    questions, assumptions = split_open_questions(raw)
    assert questions == [
        "aſſumption: x", "assumptİon: y", "assumption:", "**assumption:**", "假设：z",
        "assumption:", "assumption: ***",
    ]
    assert assumptions == ["assumption: ok", "assumption: keep", "**Assumption**: keep API"]
