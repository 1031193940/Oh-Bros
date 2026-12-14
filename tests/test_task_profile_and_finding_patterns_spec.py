"""Spec tests for TaskProfile normalization / worker hints and Ledger review finding-pattern wiring.

Covers Item 3 (non-breaking, free-form `TaskBrief.task_profile` normalization plus a minimal
canonical-profile hint in the worker prompt) and Item 4 (high/blocker review findings recorded as
recurring, advisory-only `finding_patterns` from both CLI and native result commits, deduplicated
per reviewed target).
"""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from oh_bros.audit import compute_audit_report
from oh_bros.contracts import (
    AcceptanceCriterion, AccessMode, ClaimedReport, DecisionKind, ObservedReport, ParsedFinding,
    TaskBrief, TaskExecutionResult, TaskProfile, TaskRole, TaskState, VerificationCheckResult,
    normalize_task_profile,
)
from oh_bros.quality.report_parser import render_worker_prompt
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger

RUN = "r-profile-findings"
_HIGH = ParsedFinding(
    severity="high", kind="counterexample", location="src/oh_bros/cli.py:421",
    detail="Unhandled empty ledger crashes the CLI",
)


# ── Item 3: TaskProfile normalization + worker hints ───────────────────────


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("bugfix", "bugfix"), ("bug-fix", "bugfix"), ("BUG_FIX", "bugfix"), ("bug--fix", "bugfix"),
        ("Bug Fix", "bugfix"), (" bugfix ", "bugfix"), ("fix-bug", "bugfix"), ("fix_bug", "bugfix"),
        ("refactor", "refactor"), ("refactoring", "refactor"),
        ("perf", "perf"), ("performance", "perf"), ("perf-issue", "perf"), ("perf_issue", "perf"),
        ("hillclimb", "perf"),
        ("investigation", "investigation"), ("investigate", "investigation"), ("forensics", "investigation"),
        ("default", "default"), ("DEFAULT", "default"),
        # Custom/unknown profiles pass through trimmed, never fail-closed:
        ("backend-heavy", "backend-heavy"), ("core", "core"), (" Backend-Heavy ", "Backend-Heavy"),
        ("custom profile 42", "custom profile 42"),
        # Separator collapsing to `-` must not turn malformed lookalikes into canonical aliases:
        ("p-erf", "p-erf"), ("p erf", "p erf"),
        # Leading/trailing separators are preserved: legacy custom profiles never collide with aliases.
        ("-bugfix-", "-bugfix-"), ("_bugfix_", "_bugfix_"), ("--bugfix--", "--bugfix--"),
        # Surrounding whitespace is trimmed before matching, so padded canonical aliases still normalize.
        (" bug-fix ", "bugfix"), ("\tBUG_FIX\n", "bugfix"),
        (None, None), ("", None), ("   ", None),
    ],
)
def test_normalize_task_profile_aliases_and_passthrough(raw: str | None, expected: str | None) -> None:
    assert normalize_task_profile(raw) == expected


def test_task_profile_enum_members_are_canonical() -> None:
    assert [p.value for p in TaskProfile] == ["default", "bugfix", "refactor", "perf", "investigation"]
    assert normalize_task_profile("bug-fix") == TaskProfile.BUGFIX.value


def _brief(profile: str | None = None, access: AccessMode = AccessMode.WRITE) -> TaskBrief:
    return TaskBrief(
        goal="exercise the profile contracts", access=access,
        write_scope=["src/a.py"] if access == AccessMode.WRITE else [], task_profile=profile,
    )


def _render(brief: TaskBrief) -> str:
    return render_worker_prompt(brief, task_id="t-prompt", attempt=1, workspace_dir=".")


@pytest.mark.parametrize(
    ("profile", "phrase"),
    [
        ("bugfix", "reproduce the failing behavior"), ("bug-fix", "add/update a regression test"),
        ("BUG_FIX", "red_to_green"), ("refactor", "lock existing observable behavior"),
        ("refactoring", "keep behavior unchanged"), ("perf", "measure before/after"),
        ("performance", "spread/variance"), ("hillclimb", "sample spread/variance"),
        ("investigation", "state hypotheses"), ("investigate", "falsification conditions"),
        ("forensics", "primary-source evidence"),
    ],
)
def test_render_worker_prompt_emits_one_minimal_canonical_hint(profile: str, phrase: str) -> None:
    base_prompt = _render(_brief())
    prompt = _render(_brief(profile))
    added = set(prompt.splitlines()) - set(base_prompt.splitlines())
    assert len(prompt.splitlines()) == len(base_prompt.splitlines()) + 1
    assert len(added) == 1
    hint = added.pop()
    assert phrase in hint and len(hint.strip().splitlines()) == 1


@pytest.mark.parametrize(
    "profile", [None, "", "default", "DEFAULT", "backend-heavy", "core", "custom thing", "-bugfix-", "_bugfix_"]
)
def test_render_worker_prompt_emits_no_hint_for_default_or_custom_profiles(profile: str | None) -> None:
    assert _render(_brief(profile)) == _render(_brief())


def _make_ac(ac_id: str, *, check: str, mode: str | None = None) -> AcceptanceCriterion:
    payload: dict[str, Any] = {"id": ac_id, "text": "criterion", "check": check}
    if mode is not None:
        payload["mode"] = mode
    return AcceptanceCriterion.model_validate(payload)


def _make_check(check_id: str, *, mode: str | None = None) -> VerificationCheckResult:
    payload: dict[str, Any] = {"id": check_id, "cmd": "pytest -q", "exit_code": 0, "passed": True, "excerpt": ""}
    if mode is not None:
        payload["mode"] = mode
    return VerificationCheckResult.model_validate(payload)


def _prepare(
    ledger: Ledger, repo: Path, request_id: str, *, role: TaskRole = TaskRole.IMPLEMENT,
    access: AccessMode = AccessMode.WRITE, write_scope: list[str] | None = None,
    task_profile: str | None = None, review_target: str | None = None,
    acceptance_criteria: list[AcceptanceCriterion] | None = None,
    agent_id: str = "codex", family: str = "openai", run_id: str = RUN,
) -> dict[str, Any]:
    brief = TaskBrief(
        role=role, goal=f"goal {request_id}", access=access,
        write_scope=list(write_scope) if write_scope is not None else (["src/a.py"] if access == AccessMode.WRITE else []),
        task_profile=task_profile, review_target=review_target,
        acceptance_criteria=list(acceptance_criteria or []),
    )
    row, created = ledger.prepare_task(
        run_id=run_id, request_id=request_id, project_root=str(repo), brief=brief,
        agent_id=agent_id, family=family, model=None, effort=None,
    )
    assert created is True
    return row


def _commit(
    ledger: Ledger, task_id: str, *, state: TaskState = TaskState.SUCCEEDED,
    findings: list[ParsedFinding] | None = None, diff_files: list[str] | None = None,
    untracked_files: list[str] | None = None, checks: list[VerificationCheckResult] | None = None,
    agent_id: str = "codex", family: str = "openai", run_id: str = RUN,
    expect_success: bool = True,
) -> None:
    attempt, slot = ledger.claim_task_attempt(task_id=task_id, account_key=f"acct-{task_id}", pid=os.getpid())
    result = TaskExecutionResult(
        run_id=run_id, task_id=task_id, attempt=attempt, state=state,
        claimed=ClaimedReport(
            status="done" if state == TaskState.SUCCEEDED else "failed", summary="ok",
            findings=list(findings or []),
        ),
        observed=ObservedReport(
            agent_id=agent_id, family=family, cwd=".", exit_code=0, duration_s=0.1,
            diff_files=list(diff_files or []), untracked_files=list(untracked_files or []),
            checks=list(checks or []),
        ),
    )
    assert ledger.commit_attempt_result(result=result, slot_id=slot) is expect_success


def _accept(ledger: Ledger, task_id: str) -> dict[str, Any]:
    task = ledger.get_task(task_id)
    assert task is not None
    return ledger.record_decision(
        run_id=RUN, task_id=task_id, expected_revision=int(task["revision"]), decision=DecisionKind.ACCEPT
    )


@pytest.mark.parametrize("alias", ["bug-fix", "BUG_FIX", "bug fix"])
def test_accept_gate_blocks_bugfix_aliases_without_regression_guard(tmp_path: Path, alias: str) -> None:
    ledger = Ledger(tmp_path / "bugfix_alias.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(
        ledger, repo, f"bugfix-{alias}", write_scope=["src/bug1.py"], task_profile=alias,
        acceptance_criteria=[_make_ac("lint", check="ruff check")],
    )
    task_id = str(row["task_id"])
    _commit(ledger, task_id, diff_files=["src/bug1.py"], checks=[_make_check("lint")])
    with pytest.raises(ConflictError, match="missing_regression_guard"):
        _accept(ledger, task_id)


def test_accept_gate_admits_regression_guards_and_custom_profiles(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "bugfix_guard_ok.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    file_guard = _prepare(
        ledger, repo, "bugfix-file-guard", write_scope=["src/bug2.py"], task_profile="bug-fix",
        acceptance_criteria=[_make_ac("lint", check="ruff check")],
    )
    file_guard_id = str(file_guard["task_id"])
    _commit(
        ledger, file_guard_id, diff_files=["src/bug2.py"], untracked_files=["tests/test_bug2.py"],
        checks=[_make_check("lint")],
    )
    assert _accept(ledger, file_guard_id)["state"] == TaskState.ACCEPTED.value

    red_to_green = _prepare(
        ledger, repo, "bugfix-red-to-green", write_scope=["src/bug3.py"], task_profile="BUG_FIX",
        acceptance_criteria=[_make_ac("verify-fix", check="pytest -q", mode="red_to_green")],
    )
    red_to_green_id = str(red_to_green["task_id"])
    _commit(ledger, red_to_green_id, diff_files=["src/bug3.py"], checks=[_make_check("verify-fix", mode="red_to_green")])
    assert _accept(ledger, red_to_green_id)["state"] == TaskState.ACCEPTED.value

    custom = _prepare(
        ledger, repo, "custom-profile", write_scope=["src/backend.py"], task_profile="backend-heavy",
        acceptance_criteria=[_make_ac("lint", check="ruff check")],
    )
    custom_id = str(custom["task_id"])
    _commit(ledger, custom_id, diff_files=["src/backend.py"], checks=[_make_check("lint")])
    stored = ledger.get_task(custom_id)
    assert stored is not None
    assert TaskBrief.model_validate_json(str(stored["brief_json"])).task_profile == "backend-heavy"
    assert _accept(ledger, custom_id)["state"] == TaskState.ACCEPTED.value


@pytest.mark.parametrize("custom_profile", ["-bugfix-", "_bugfix_"])
def test_accept_gate_treats_leading_trailing_separator_profiles_as_custom(
    tmp_path: Path, custom_profile: str
) -> None:
    ledger = Ledger(tmp_path / "bugfix_sep_custom.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(
        ledger, repo, f"custom-sep-{custom_profile}", write_scope=["src/sep.py"],
        task_profile=custom_profile, acceptance_criteria=[_make_ac("lint", check="ruff check")],
    )
    task_id = str(row["task_id"])
    _commit(ledger, task_id, diff_files=["src/sep.py"], checks=[_make_check("lint")])
    stored = ledger.get_task(task_id)
    assert stored is not None
    assert TaskBrief.model_validate_json(str(stored["brief_json"])).task_profile == custom_profile
    # Must NOT trip the canonical bugfix `missing_regression_guard` accept gate.
    assert _accept(ledger, task_id)["state"] == TaskState.ACCEPTED.value


# ── Item 4: review findings -> finding_patterns (CLI + native) ─────────────


def _patterns(ledger: Ledger, repo: Path) -> list[dict[str, Any]]:
    return ledger.list_finding_patterns(str(repo), min_occurrences=1)


def _review(ledger: Ledger, repo: Path, request_id: str, target: str, *, agent_id: str = "codex",
            family: str = "openai") -> dict[str, Any]:
    return _prepare(
        ledger, repo, request_id, role=TaskRole.VERIFY_REVIEW, access=AccessMode.READ_ONLY,
        write_scope=[], review_target=target, agent_id=agent_id, family=family,
    )


def test_cli_review_records_only_high_blocker_non_style_findings(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "cli_findings.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    review = _review(ledger, repo, "review-cli", "t-reviewed-cli")
    _commit(
        ledger, str(review["task_id"]),
        findings=[
            _HIGH,
            ParsedFinding(severity="blocker", kind="gate", location="src/oh_bros/audit.py:12:3",
                          detail="Missing advisory-only gate"),
            ParsedFinding(severity="medium", kind="counterexample", location="src/m.py:1", detail="m"),
            ParsedFinding(severity="low", kind="missing_evidence", location="src/l.py:1", detail="l"),
            ParsedFinding(severity="info", kind="gate", location="src/i.py:1", detail="i"),
            ParsedFinding(severity="high", kind="style", location="src/s.py:1", detail="style nit"),
            ParsedFinding(severity="blocker", kind="nit", location="src/n.py:1", detail="nit"),
        ],
    )
    patterns = _patterns(ledger, repo)
    assert {str(p["pattern_key"]) for p in patterns} == {
        "finding:counterexample:src/oh_bros/cli.py", "finding:gate:src/oh_bros/audit.py"
    }
    assert all(int(p["occurrences"]) == 1 for p in patterns)
    assert {str(p["severity"]) for p in patterns} == {"high", "blocker"}
    assert {str(p["category"]) for p in patterns} == {"review_finding"}


def test_findings_ignored_for_non_review_roles_and_failed_review_attempts(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "ignored_findings.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    implement = _prepare(ledger, repo, "implement-with-findings", write_scope=["src/impl.py"])
    _commit(ledger, str(implement["task_id"]), findings=[_HIGH], diff_files=["src/impl.py"])
    failed_review = _review(ledger, repo, "review-failed", "t-reviewed-failed")
    _commit(ledger, str(failed_review["task_id"]), state=TaskState.FAILED, findings=[_HIGH])
    assert _patterns(ledger, repo) == []


def test_review_findings_dedupe_per_reviewed_target_then_increment_across_targets(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "review_dedupe.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    first = _review(ledger, repo, "review-a", "t-reviewed-shared")
    first_id = str(first["task_id"])
    _commit(ledger, first_id, findings=[_HIGH])
    assert [(p["pattern_key"], int(p["occurrences"])) for p in _patterns(ledger, repo)] == [
        ("finding:counterexample:src/oh_bros/cli.py", 1)
    ]

    # Retry the SAME reviewer task (continue -> fresh attempt) on the same reviewed target.
    task = ledger.get_task(first_id)
    assert task is not None
    ledger.record_decision(
        run_id=RUN, task_id=first_id, expected_revision=int(task["revision"]),
        decision=DecisionKind.CONTINUE,
    )
    _commit(ledger, first_id, findings=[_HIGH])

    # A second cross-family reviewer flagging the same defect on the SAME target adds no occurrence.
    second = _review(ledger, repo, "review-b", "t-reviewed-shared", agent_id="gemini", family="google")
    _commit(ledger, str(second["task_id"]), findings=[_HIGH], agent_id="gemini", family="google")
    assert [(p["pattern_key"], int(p["occurrences"])) for p in _patterns(ledger, repo)] == [
        ("finding:counterexample:src/oh_bros/cli.py", 1)
    ]

    # A DIFFERENT reviewed task re-flagging the same defect increments occurrences to 2.
    third = _review(ledger, repo, "review-c", "t-reviewed-distinct", agent_id="claude", family="anthropic")
    _commit(ledger, str(third["task_id"]), findings=[_HIGH], agent_id="claude", family="anthropic")
    assert [(p["pattern_key"], int(p["occurrences"])) for p in _patterns(ledger, repo)] == [
        ("finding:counterexample:src/oh_bros/cli.py", 2)
    ]


def test_finding_targets_strip_line_column_range_and_anchor_suffixes(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "finding_targets.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    review = _review(ledger, repo, "review-targets", "t-reviewed-targets")
    locations = [
        "src/a.py:12", "src/./a.py:12", "src/a.py:12:4", "src/a.py:10-25", "src/a.py:10:1-25:4",
        "src/a.py#L10", "src/a.py#L10-L25", "src/a.py:L10", "src/a.py:L10-L25", "./src/a.py:12:4",
    ]
    _commit(
        ledger, str(review["task_id"]),
        findings=[
            ParsedFinding(severity="high", kind="counterexample", location=location, detail=f"at {location}")
            for location in locations
        ],
    )
    # Every line/column/range/anchor spelling and `src/./a.py` collapse to ONE coarse pattern.
    assert [(p["pattern_key"], int(p["occurrences"])) for p in _patterns(ledger, repo)] == [
        ("finding:counterexample:src/a.py", 1)
    ]

    # Windows separators and a leading-dot path also normalize to the same repo-relative target.
    second = _review(ledger, repo, "review-targets-2", "t-reviewed-targets-2")
    _commit(
        ledger, str(second["task_id"]),
        findings=[
            ParsedFinding(severity="high", kind="gate", location=".\\src\\b.py:10:1-25:4", detail="b1"),
            ParsedFinding(severity="high", kind="gate", location="./src/b.py:L10-L25", detail="b2"),
        ],
    )
    assert [(p["pattern_key"], int(p["occurrences"])) for p in _patterns(ledger, repo)] == [
        ("finding:counterexample:src/a.py", 1),
        ("finding:gate:src/b.py", 1),
    ]


def test_same_target_findings_dedupe_to_highest_severity(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "severity_dedupe.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    review = _review(ledger, repo, "review-severity", "t-reviewed-severity")
    _commit(
        ledger, str(review["task_id"]),
        findings=[
            ParsedFinding(severity="high", kind="counterexample", location="src/a.py:12", detail="high first"),
            ParsedFinding(severity="blocker", kind="counterexample", location="src/a.py:12", detail="blocker second"),
            ParsedFinding(severity="blocker", kind="gate", location="src/b.py:1", detail="blocker first"),
            ParsedFinding(severity="high", kind="gate", location="src/b.py:1", detail="high second"),
        ],
    )
    patterns = {str(p["pattern_key"]): p for p in _patterns(ledger, repo)}
    assert set(patterns) == {"finding:counterexample:src/a.py", "finding:gate:src/b.py"}
    assert all(int(p["occurrences"]) == 1 for p in patterns.values())
    # Severity is the max regardless of input order; the winning finding supplies the summary.
    assert patterns["finding:counterexample:src/a.py"]["severity"] == "blocker"
    assert patterns["finding:counterexample:src/a.py"]["summary"] == "blocker second"
    assert patterns["finding:gate:src/b.py"]["severity"] == "blocker"
    assert patterns["finding:gate:src/b.py"]["summary"] == "blocker first"


def test_review_findings_fail_closed_on_mismatched_or_empty_run_id(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "run_mismatch.db")
    repo = tmp_path / "repo"
    other_repo = tmp_path / "other_repo"
    repo.mkdir()
    other_repo.mkdir()
    # An unrelated run whose project root is a DIFFERENT repo.
    _prepare(ledger, other_repo, "other-run-task", write_scope=["src/other.py"], run_id="r-other")

    # CLI commit whose caller-supplied run_id disagrees with the task's authoritative run is rejected.
    review = _review(ledger, repo, "review-mismatch", "t-reviewed-mismatch")
    _commit(
        ledger, str(review["task_id"]), findings=[_HIGH], run_id="r-other", expect_success=False
    )
    assert _patterns(ledger, repo) == []
    assert _patterns(ledger, other_repo) == []

    # An EMPTY caller run_id is rejected too: it must never silently fall back to the task's run.
    empty = _review(ledger, repo, "review-empty", "t-reviewed-empty")
    _commit(ledger, str(empty["task_id"]), findings=[_HIGH], run_id="", expect_success=False)
    assert _patterns(ledger, repo) == []


def test_native_submit_review_records_findings_and_ignores_non_review_roles(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "native_findings.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    review = _review(ledger, repo, "native-review", "t-reviewed-native", agent_id="native:research", family="google")
    ledger.submit_native_result(
        TaskExecutionResult(
            run_id=RUN, task_id=str(review["task_id"]), attempt=1, state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", findings=[
                _HIGH,
                ParsedFinding(severity="blocker", kind="gate", location="src/oh_bros/audit.py:12:3",
                              detail="Missing gate"),
                ParsedFinding(severity="medium", kind="counterexample", location="src/m.py:1", detail="m"),
            ]),
            observed=ObservedReport(agent_id="native:research", family="google", cwd=".", exit_code=0,
                                    duration_s=0.1),
        ),
        lease_token=review["lease_token"],
    )
    patterns = _patterns(ledger, repo)
    assert {str(p["pattern_key"]) for p in patterns} == {
        "finding:counterexample:src/oh_bros/cli.py", "finding:gate:src/oh_bros/audit.py"
    }
    assert all(int(p["occurrences"]) == 1 for p in patterns)

    explore = _prepare(ledger, repo, "native-explore", role=TaskRole.EXPLORE, access=AccessMode.READ_ONLY,
                       write_scope=[], agent_id="native:research", family="google")
    ledger.submit_native_result(
        TaskExecutionResult(
            run_id=RUN, task_id=str(explore["task_id"]), attempt=1, state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", findings=[_HIGH]),
            observed=ObservedReport(agent_id="native:research", family="google", cwd=".", exit_code=0,
                                    duration_s=0.1),
        ),
        lease_token=explore["lease_token"],
    )
    assert len(_patterns(ledger, repo)) == 2


def test_recurring_review_findings_surface_as_advisory_only_in_audit(tmp_path: Path) -> None:
    db_path = tmp_path / "audit_findings.db"
    ledger = Ledger(db_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    for index, target in enumerate(("t-reviewed-one", "t-reviewed-two")):
        review = _review(ledger, repo, f"audit-review-{index}", target, agent_id=f"reviewer-{index}",
                         family="openai" if index == 0 else "anthropic")
        _commit(ledger, str(review["task_id"]), findings=[_HIGH])

    report = compute_audit_report(db_path, repo=repo, min_occurrences=2)
    assert report["ok"] is True
    alerts = [
        alert for alert in report["promotion_alerts"]
        if alert["pattern_key"] == "finding:counterexample:src/oh_bros/cli.py"
    ]
    assert len(alerts) == 1
    assert alerts[0]["source"] == "finding_patterns"
    assert int(alerts[0]["occurrences"]) == 2
    assert alerts[0]["severity"] == "high"
    assert alerts[0]["advisory_only"] is True


@pytest.mark.parametrize("bad_run_id", ["r-owner-b", ""])
def test_commit_attempt_result_rejects_foreign_or_empty_run_id_before_any_mutation(
    tmp_path: Path, bad_run_id: str
) -> None:
    ledger = Ledger(tmp_path / "commit_run_ownership.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    run_b = "r-owner-b"
    # Run B exists; a commit bound to run B or to an EMPTY run must not mutate either run.
    _prepare(ledger, repo, "run-b-task", write_scope=["src/b.py"], run_id=run_b)
    run_b_row = ledger.get_run(run_b)
    assert run_b_row is not None

    review = _review(ledger, repo, "review-owner-a", "t-reviewed-owner")
    run_a_row = ledger.get_run(RUN)
    assert run_a_row is not None
    task_id = str(review["task_id"])
    attempt, slot = ledger.claim_task_attempt(
        task_id=task_id, account_key=f"acct-{task_id}", pid=os.getpid()
    )
    before = ledger.get_task(task_id)
    assert before is not None

    result = TaskExecutionResult(
        run_id=bad_run_id, task_id=task_id, attempt=attempt, state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", findings=[_HIGH]),
        observed=ObservedReport(agent_id="codex", family="openai", cwd=".", exit_code=0,
                                duration_s=0.1),
    )
    assert ledger.commit_attempt_result(result=result, slot_id=slot) is False

    # Task A's row (state/revision/result_json/updated_at) is byte-for-byte untouched.
    assert ledger.get_task(task_id) == before
    assert before["result_json"] is None
    assert int(before["revision"]) == int(review["revision"]) + 1  # claim bumped revision; commit must not.
    # Both runs' rows are untouched, no telemetry/finding pattern, and the lease is NOT deleted.
    assert ledger.get_run(run_b) == run_b_row
    assert ledger.get_run(RUN) == run_a_row
    telemetry = ledger.list_telemetry_summary(10)
    assert int(telemetry["totals"]["count"]) == 0
    assert [row for row in telemetry["recent"] if row["run_id"] in (run_b, RUN)] == []
    assert _patterns(ledger, repo) == []
    assert [lease["slot_id"] for lease in ledger.list_active_leases()] == [slot]


def test_cross_reviewer_severity_upgrade_is_commutative_without_double_counting(
    tmp_path: Path,
) -> None:
    for order, severities in enumerate((("high", "blocker"), ("blocker", "high"))):
        ledger = Ledger(tmp_path / f"cross_reviewer_{order}.db")
        repo = tmp_path / f"repo_{order}"
        repo.mkdir()
        for index, severity in enumerate(severities):
            agent, family = (("codex", "openai") if index == 0 else ("gemini", "google"))
            review = _review(ledger, repo, f"review-{order}-{index}", "t-reviewed-cross",
                             agent_id=agent, family=family)
            _commit(
                ledger, str(review["task_id"]),
                findings=[ParsedFinding(severity=severity, kind="counterexample",
                                        location=f"src/shared.py:{index + 1}",
                                        detail=f"{severity} finding")],
                agent_id=agent, family=family,
            )
        patterns = _patterns(ledger, repo)
        # One reviewed target -> one occurrence regardless of cross-reviewer commit order.
        assert [(p["pattern_key"], int(p["occurrences"]), str(p["severity"])) for p in patterns] == [
            ("finding:counterexample:src/shared.py", 1, "blocker")
        ]
        assert patterns[0]["summary"] == "blocker finding"


@pytest.mark.parametrize(
    "sequence",
    [
        (("A", "blocker"), ("B", "high"), ("A", "high")),
        (("A", "high"), ("B", "high"), ("A", "blocker")),
    ],
)
def test_interleaved_cross_target_finding_severity_is_monotonic(
    tmp_path: Path, sequence: tuple[tuple[str, str], ...]
) -> None:
    ledger = Ledger(tmp_path / "interleaved.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    for index, (target, severity) in enumerate(sequence):
        agent, family = ("codex", "openai") if index % 2 == 0 else ("gemini", "google")
        review = _review(ledger, repo, f"review-{index}", target, agent_id=agent, family=family)
        _commit(
            ledger, str(review["task_id"]), agent_id=agent, family=family,
            findings=[ParsedFinding(severity=severity, kind="counterexample",
                                    location="src/shared.py:1", detail=f"{severity} finding on {target}")],
        )
    # A and B are distinct reviewed targets (occurrences == 2), but severity is monotonic:
    # whichever order the targets are committed, `blocker` can never be downgraded.
    patterns = _patterns(ledger, repo)
    assert [(p["pattern_key"], int(p["occurrences"]), str(p["severity"])) for p in patterns] == [
        ("finding:counterexample:src/shared.py", 2, "blocker")
    ]


def test_duplicate_finding_event_upgrades_severity_case_insensitively(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "dup_severity.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    kwargs: dict[str, Any] = {
        "pattern_key": "finding:gate:src/x.py", "event_key": "evt-1",
        "category": "review_finding", "run_id": "r-direct",
    }
    first = ledger.record_finding_pattern(repo, severity="high", **kwargs)
    assert str(first["severity"]) == "high"
    assert int(first["occurrences"]) == 1

    # Duplicate events never double-count, but mixed-case severity still upgrades monotonically.
    upgraded = ledger.record_finding_pattern(repo, severity="Blocker", **kwargs)
    assert int(upgraded["occurrences"]) == 1
    assert str(upgraded["severity"]) == "blocker"

    # A later lower/equal-rank duplicate must never downgrade the stored severity.
    downgrade = ledger.record_finding_pattern(repo, severity=" HIGH ", **kwargs)
    assert int(downgrade["occurrences"]) == 1
    assert str(downgrade["severity"]) == "blocker"


# ── Round 6 surgical regressions: SQL trim parity / hyphenated style kind ────


def test_legacy_tab_wrapped_blocker_severity_is_not_downgraded(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "legacy_tab_severity.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    pattern_key = "finding:gate:src/shared.py"
    ledger.record_finding_pattern(
        repo,
        pattern_key=pattern_key,
        event_key="evt-legacy",
        category="review_finding",
        severity="blocker",
        summary="legacy blocker",
        run_id="r-legacy",
    )
    # Legacy rows may carry whitespace Python `.strip()` knows but SQLite's one-arg `trim()` does not.
    with sqlite3.connect(str(ledger.db_path)) as conn:
        conn.execute(
            "UPDATE finding_patterns SET severity = ? WHERE pattern_key = ?",
            ("\tBLOCKER\t", pattern_key),
        )

    second = _review(ledger, repo, "review-after-legacy", "t-reviewed-second")
    _commit(
        ledger, str(second["task_id"]),
        findings=[
            ParsedFinding(severity="high", kind="gate", location="src/shared.py:1",
                          detail="high after legacy")
        ],
    )
    patterns = _patterns(ledger, repo)
    assert len(patterns) == 1
    assert int(patterns[0]["occurrences"]) == 2
    # rank(blocker) must still beat the incoming `high` in the ON CONFLICT SQL path.
    assert str(patterns[0]["severity"]).strip().casefold() == "blocker"


def test_hyphenated_style_nit_kind_is_filtered_like_underscore_and_space(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "style_nit_kinds.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    review = _review(ledger, repo, "review-style-nit", "t-reviewed-style")
    _commit(
        ledger, str(review["task_id"]),
        findings=[
            ParsedFinding(severity="high", kind="style-nit", location="src/hyphen.py:1",
                          detail="hyphen"),
            ParsedFinding(severity="high", kind="style_nit", location="src/underscore.py:1",
                          detail="underscore"),
            ParsedFinding(severity="blocker", kind="style nit", location="src/space.py:1",
                          detail="space"),
        ],
    )
    assert _patterns(ledger, repo) == []


def test_repeated_separator_style_nit_kinds_are_filtered_like_style_nit(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "style_nit_repeated_separators.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    review = _review(ledger, repo, "review-style-separators", "t-reviewed-style-sep")
    _commit(
        ledger, str(review["task_id"]),
        findings=[
            ParsedFinding(severity="high", kind="style--nit", location="src/double_hyphen.py:1",
                          detail="double hyphen"),
            ParsedFinding(severity="blocker", kind="style - nit", location="src/spaced_hyphen.py:1",
                          detail="spaced hyphen"),
        ],
    )
    assert _patterns(ledger, repo) == []


def test_legacy_nbsp_wrapped_blocker_severity_is_not_downgraded(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "legacy_nbsp_severity.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    pattern_key = "finding:gate:src/shared.py"
    ledger.record_finding_pattern(
        repo, pattern_key=pattern_key, event_key="evt-legacy-nbsp", category="review_finding",
        severity="blocker", summary="legacy blocker", run_id="r-legacy",
    )
    # U+00A0 is whitespace to Python `.strip()` but not to SQLite's ASCII-only `trim()`.
    with sqlite3.connect(str(ledger.db_path)) as conn:
        conn.execute(
            "UPDATE finding_patterns SET severity = ? WHERE pattern_key = ?",
            ("\u00a0BLOCKER\u00a0", pattern_key),
        )

    second = _review(ledger, repo, "review-after-legacy-nbsp", "t-reviewed-second")
    _commit(
        ledger, str(second["task_id"]),
        findings=[
            ParsedFinding(severity="high", kind="gate", location="src/shared.py:1",
                          detail="high after legacy")
        ],
    )
    patterns = _patterns(ledger, repo)
    assert len(patterns) == 1 and int(patterns[0]["occurrences"]) == 2
    # Python-side ranking must keep the legacy blocker ahead of the incoming `high`.
    assert str(patterns[0]["severity"]).strip().casefold() == "blocker"
