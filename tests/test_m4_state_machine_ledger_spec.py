"""M4 Wave 1A spec: explicit terminal decisions, attempt-phase attribution, and run objectives.

Covers the state machine (`acknowledge_findings` -> `findings_logged`, `supersede` -> `superseded`),
the idempotent pre-M4 v6 `attempt_phases.agent_id` upgrade, native phase persistence, run-objective
binding, and read-only audit semantics for the two new terminal states.
"""

from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from oh_bros.audit import compute_audit_report
from oh_bros.contracts import (
    AccessMode,
    ClaimedReport,
    DecisionKind,
    ObservedReport,
    RiskLevel,
    TaskBrief,
    TaskExecutionResult,
    TaskRole,
    TaskState,
)
from oh_bros.storage import mission_view, sqlite_ledger
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger
from oh_bros.workspace import integrator, worktree_pool

RUN = "r-m4-wave1a"


# ── Helpers ─────────────────────────────────────────────────────────────────


def _sql_columns(db: Path, table: str) -> set[str]:
    conn = sqlite3.connect(str(db))
    try:
        return {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    finally:
        conn.close()


def _sql_rows(db: Path, query: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    conn = sqlite3.connect(str(db))
    conn.row_factory = sqlite3.Row
    try:
        return [dict(row) for row in conn.execute(query, params).fetchall()]
    finally:
        conn.close()


def _sql_exec(db: Path, query: str, params: tuple[Any, ...] = ()) -> None:
    conn = sqlite3.connect(str(db))
    try:
        conn.execute(query, params)
        conn.commit()
    finally:
        conn.close()


def _brief(request_id: str, *, access: AccessMode = AccessMode.WRITE) -> TaskBrief:
    return TaskBrief(
        role=TaskRole.IMPLEMENT,
        goal=f"goal {request_id}",
        access=access,
        write_scope=[f"src/{request_id}.py"] if access == AccessMode.WRITE else [],
    )


def _prep(
    ledger: Ledger,
    repo: Path,
    request_id: str,
    *,
    access: AccessMode = AccessMode.WRITE,
    role: TaskRole = TaskRole.IMPLEMENT,
    agent_id: str = "codex",
    family: str = "openai",
) -> dict[str, Any]:
    brief = _brief(request_id, access=access)
    brief.role = role
    row, created = ledger.prepare_task(
        run_id=RUN,
        request_id=request_id,
        project_root=str(repo),
        brief=brief,
        agent_id=agent_id,
        family=family,
        model=None,
        effort=None,
    )
    assert created is True
    return row


def _task(ledger: Ledger, task_id: str) -> dict[str, Any]:
    row = ledger.get_task(task_id)
    assert row is not None
    return row


def _observed(agent_id: str = "codex", *, duration_s: float = 0.25, **extra: Any) -> ObservedReport:
    return ObservedReport(
        agent_id=agent_id,
        family="openai" if not agent_id.startswith("native:") else "google",
        cwd=".",
        exit_code=0,
        duration_s=duration_s,
        **extra,
    )


def _commit(
    ledger: Ledger,
    task_id: str,
    *,
    observed: ObservedReport | None = None,
    phase_timings: dict[str, Any] | None = None,
) -> TaskExecutionResult:
    attempt, slot = ledger.claim_task_attempt(task_id=task_id, account_key="acct-m4", pid=os.getpid())
    result = TaskExecutionResult(
        run_id=RUN,
        task_id=task_id,
        attempt=attempt,
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="ok"),
        observed=observed or _observed(),
    )
    assert ledger.commit_attempt_result(result=result, slot_id=slot, phase_timings=phase_timings) is True
    return result


def _decide(ledger: Ledger, task_id: str, decision: DecisionKind) -> dict[str, Any]:
    return ledger.record_decision(
        run_id=RUN,
        task_id=task_id,
        expected_revision=int(_task(ledger, task_id)["revision"]),
        decision=decision,
    )


def _insert_stale_lease_and_queue(db: Path, task_id: str, attempt: int) -> None:
    _sql_exec(
        db,
        "INSERT INTO leases(slot_id, account_key, task_id, attempt, pid, heartbeat_at, expires_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        (f"stale-{task_id}", "acct-m4", task_id, attempt, os.getpid(), "2026-01-01T00:00:00+00:00",
         "2099-01-01T00:00:00+00:00"),
    )
    _sql_exec(
        db,
        "INSERT INTO lease_queue(task_id, bucket_key, pid, enqueued_at, heartbeat_at, expires_at) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (task_id, "acct-m4", os.getpid(), "2026-01-01T00:00:00+00:00", "2026-01-01T00:00:00+00:00",
         "2099-01-01T00:00:00+00:00"),
    )


# ── Contracts ───────────────────────────────────────────────────────────────


def test_contracts_expose_m4_terminal_states_and_optional_non_test_lines() -> None:
    assert TaskState.FINDINGS_LOGGED.value == "findings_logged"
    assert TaskState.SUPERSEDED.value == "superseded"
    assert DecisionKind.ACKNOWLEDGE_FINDINGS.value == "acknowledge_findings"
    assert DecisionKind.SUPERSEDE.value == "supersede"

    assert TaskState.FINDINGS_LOGGED.value not in sqlite_ledger.ACTIVE_SCOPE_STATES
    assert TaskState.SUPERSEDED.value not in sqlite_ledger.ACTIVE_SCOPE_STATES
    assert TaskState.FINDINGS_LOGGED.value not in sqlite_ledger.CLAIMABLE_STATES
    assert TaskState.SUPERSEDED.value not in sqlite_ledger.CLAIMABLE_STATES
    assert TaskState.FINDINGS_LOGGED.value in sqlite_ledger.TERMINAL_TASK_STATES
    assert TaskState.SUPERSEDED.value in sqlite_ledger.TERMINAL_TASK_STATES
    assert TaskState.ACCEPTED.value not in sqlite_ledger.DECISION_IMMUTABLE_STATES
    assert TaskState.CANCELLED.value in sqlite_ledger.DECISION_IMMUTABLE_STATES
    assert TaskState.FINDINGS_LOGGED.value in sqlite_ledger.DECISION_IMMUTABLE_STATES
    assert TaskState.SUPERSEDED.value in sqlite_ledger.DECISION_IMMUTABLE_STATES

    observed = _observed()
    assert observed.non_test_changed_lines is None
    legacy = observed.model_dump()
    legacy.pop("non_test_changed_lines")
    assert ObservedReport.model_validate(legacy).non_test_changed_lines is None
    assert ObservedReport.model_validate({**legacy, "non_test_changed_lines": 37}).non_test_changed_lines == 37


# ── Explicit terminal decisions ─────────────────────────────────────────────


def test_acknowledge_findings_is_terminal_and_preserves_integration(tmp_path: Path) -> None:
    db = tmp_path / "ack.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = str(_prep(ledger, repo, "ack")["task_id"])
    result = _commit(ledger, task_id)
    attempt = int(_task(ledger, task_id)["attempt"])

    _sql_exec(
        db,
        "UPDATE tasks SET integrated = 1, integration_commit = 'abc123' WHERE task_id = ?",
        (task_id,),
    )
    _insert_stale_lease_and_queue(db, task_id, attempt)
    assert len(_sql_rows(db, "SELECT * FROM scope_leases WHERE task_id = ?", (task_id,))) == 1

    decided = _decide(ledger, task_id, DecisionKind.ACKNOWLEDGE_FINDINGS)
    assert decided["state"] == TaskState.FINDINGS_LOGGED.value
    assert int(decided["attempt"]) == attempt
    assert int(decided["integrated"]) == 1
    assert decided["integration_commit"] == "abc123"
    assert _sql_rows(db, "SELECT * FROM leases WHERE task_id = ?", (task_id,)) == []
    assert _sql_rows(db, "SELECT * FROM lease_queue WHERE task_id = ?", (task_id,)) == []
    assert _sql_rows(db, "SELECT * FROM scope_leases WHERE task_id = ?", (task_id,)) == []

    with pytest.raises(ConflictError, match="terminal state 'findings_logged'"):
        _decide(ledger, task_id, DecisionKind.CANCEL)
    assert ledger.commit_attempt_result(result=result, slot_id=f"stale-{task_id}") is False
    assert _task(ledger, task_id)["state"] == TaskState.FINDINGS_LOGGED.value


def test_supersede_is_terminal_and_rejects_integrated_tasks(tmp_path: Path) -> None:
    db = tmp_path / "supersede.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = str(_prep(ledger, repo, "supersede")["task_id"])
    result = _commit(ledger, task_id)
    attempt = int(_task(ledger, task_id)["attempt"])

    _insert_stale_lease_and_queue(db, task_id, attempt)
    assert _sql_rows(db, "SELECT * FROM scope_leases WHERE task_id = ?", (task_id,))

    decided = _decide(ledger, task_id, DecisionKind.SUPERSEDE)
    assert decided["state"] == TaskState.SUPERSEDED.value
    assert int(decided["integrated"]) == 0
    assert _sql_rows(db, "SELECT * FROM leases WHERE task_id = ?", (task_id,)) == []
    assert _sql_rows(db, "SELECT * FROM lease_queue WHERE task_id = ?", (task_id,)) == []
    assert _sql_rows(db, "SELECT * FROM scope_leases WHERE task_id = ?", (task_id,)) == []

    with pytest.raises(ConflictError, match="terminal state 'superseded'"):
        _decide(ledger, task_id, DecisionKind.ACKNOWLEDGE_FINDINGS)
    assert ledger.commit_attempt_result(result=result, slot_id=f"stale-{task_id}") is False
    assert _task(ledger, task_id)["state"] == TaskState.SUPERSEDED.value

    integrated = _prep(ledger, repo, "integrated")["task_id"]
    _sql_exec(db, "UPDATE tasks SET integrated=1, integration_commit='def456' WHERE task_id=?", (integrated,))
    before = _task(ledger, integrated)
    with pytest.raises(ConflictError, match="cannot_supersede_integrated_task"):
        _decide(ledger, integrated, DecisionKind.SUPERSEDE)
    assert _task(ledger, integrated) == before


def test_terminal_native_decision_fences_late_submit_and_releases_lease(tmp_path: Path) -> None:
    db = tmp_path / "native-terminal.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()
    prep = _prep(
        ledger,
        repo,
        "native-ack",
        access=AccessMode.READ_ONLY,
        role=TaskRole.EXPLORE,
        agent_id="native:research",
        family="google",
    )
    task_id = str(prep["task_id"])
    assert ledger.ack_native_task(RUN, task_id, lease_token=prep["lease_token"])["state"] == TaskState.RUNNING.value
    assert len(_sql_rows(db, "SELECT * FROM leases WHERE task_id = ?", (task_id,))) == 1

    decided = _decide(ledger, task_id, DecisionKind.SUPERSEDE)
    assert decided["state"] == TaskState.SUPERSEDED.value
    assert _sql_rows(db, "SELECT * FROM leases WHERE task_id = ?", (task_id,)) == []

    late = TaskExecutionResult(
        run_id=RUN,
        task_id=task_id,
        attempt=int(decided["attempt"]),
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="late"),
        observed=_observed("native:research"),
    )
    with pytest.raises(ConflictError, match="terminal state 'superseded'"):
        ledger.submit_native_result(late)
    assert _task(ledger, task_id)["state"] == TaskState.SUPERSEDED.value


# ── attempt_phases.agent_id upgrade + native persistence ───────────────────


def test_pre_m4_v6_attempt_phases_upgrade_is_idempotent(tmp_path: Path) -> None:
    db = tmp_path / "legacy-v6.db"
    conn = sqlite3.connect(str(db))
    try:
        conn.executescript(
            """
            CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            INSERT INTO schema_meta(key, value) VALUES ('version', '6');
            CREATE TABLE attempt_phases (
                id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, task_id TEXT NOT NULL,
                attempt INTEGER NOT NULL, prepare_s REAL NOT NULL DEFAULT 0.0,
                worktree_s REAL NOT NULL DEFAULT 0.0, hydrate_s REAL NOT NULL DEFAULT 0.0,
                ttft_s REAL NOT NULL DEFAULT 0.0, agent_exec_s REAL NOT NULL DEFAULT 0.0,
                checks_s REAL NOT NULL DEFAULT 0.0, integration_s REAL NOT NULL DEFAULT 0.0,
                total_s REAL NOT NULL DEFAULT 0.0, dead_air_s REAL NOT NULL DEFAULT 0.0,
                process_warm_hit INTEGER NOT NULL DEFAULT 0, session_resume_hit INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL, UNIQUE(task_id, attempt)
            );
            INSERT INTO attempt_phases(run_id, task_id, attempt, total_s, created_at)
            VALUES ('r-old', 't-old', 1, 4.0, '2026-01-01T00:00:00+00:00');
            """
        )
        conn.commit()
    finally:
        conn.close()

    assert sqlite_ledger.SCHEMA_VERSION == 7
    Ledger(db)
    Ledger(db)  # idempotent second open
    assert "agent_id" in _sql_columns(db, "attempt_phases")
    assert _sql_rows(db, "SELECT * FROM attempt_phases WHERE task_id = 't-old'")[0]["agent_id"] == ""
    assert _sql_rows(db, "SELECT value FROM schema_meta WHERE key = 'version'") == [{"value": "7"}]


def test_commit_attempt_result_persists_agent_id_and_timings(tmp_path: Path) -> None:
    db = tmp_path / "commit-phases.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = str(_prep(ledger, repo, "phases")["task_id"])

    result = _commit(
        ledger,
        task_id,
        observed=_observed("codex", duration_s=0.5),
        phase_timings={"prepare_s": 1.25, "agent_exec_s": 2.5, "total_s": 4.0, "process_warm_hit": True},
    )
    rows = ledger.get_attempt_phases(task_id, result.attempt)
    assert len(rows) == 1
    assert rows[0]["agent_id"] == "codex"
    assert rows[0]["prepare_s"] == pytest.approx(1.25)
    assert rows[0]["agent_exec_s"] == pytest.approx(2.5)
    assert rows[0]["total_s"] == pytest.approx(4.0)
    assert rows[0]["process_warm_hit"] == 1

    ledger.record_attempt_phases(
        RUN, task_id, result.attempt, {"prepare_s": 9.0, "agent_id": "fallback"}, agent_id=None
    )
    rows = ledger.get_attempt_phases(task_id, result.attempt)
    assert len(rows) == 1 and rows[0]["agent_id"] == "fallback"
    assert rows[0]["prepare_s"] == pytest.approx(9.0)


def test_submit_native_result_persists_phase_timings_and_agent_id(tmp_path: Path) -> None:
    db = tmp_path / "native-phases.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()

    explicit = _prep(ledger, repo, "native-explicit", access=AccessMode.READ_ONLY,
          role=TaskRole.EXPLORE, agent_id="native:research", family="google")
    explicit_id = str(explicit["task_id"])
    ledger.submit_native_result(
        TaskExecutionResult(
            run_id=RUN,
            task_id=explicit_id,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="explicit"),
            observed=_observed("native:research", duration_s=0.9),
        ),
        phase_timings={"ttft_s": 0.3, "agent_exec_s": 2.0, "total_s": 2.4},
        lease_token=explicit["lease_token"],
    )
    rows = ledger.get_attempt_phases(explicit_id, 1)
    assert len(rows) == 1
    assert rows[0]["agent_id"] == "native:research"
    assert rows[0]["ttft_s"] == pytest.approx(0.3)
    assert rows[0]["total_s"] == pytest.approx(2.4)

    observed = _prep(ledger, repo, "native-observed", access=AccessMode.READ_ONLY,
          role=TaskRole.EXPLORE, agent_id="native:research", family="google")
    observed_id = str(observed["task_id"])
    ledger.submit_native_result(
        TaskExecutionResult(
            run_id=RUN,
            task_id=observed_id,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="observed"),
            observed=_observed("native:research", phase_timings={"hydrate_s": 1.5, "total_s": 3.0}),
        ),
        lease_token=observed["lease_token"],
    )
    rows = ledger.get_attempt_phases(observed_id, 1)
    assert len(rows) == 1
    assert rows[0]["agent_id"] == "native:research"
    assert rows[0]["hydrate_s"] == pytest.approx(1.5)

    fallback = _prep(ledger, repo, "native-fallback", access=AccessMode.READ_ONLY,
          role=TaskRole.EXPLORE, agent_id="native:browser", family="google")
    fallback_id = str(fallback["task_id"])
    ledger.submit_native_result(
        TaskExecutionResult(
            run_id=RUN,
            task_id=fallback_id,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="fallback"),
            observed=_observed("native:browser", duration_s=1.75),
        ),
        lease_token=fallback["lease_token"],
    )
    rows = ledger.get_attempt_phases(fallback_id, 1)
    assert len(rows) == 1
    assert rows[0]["agent_id"] == "native:browser"
    assert rows[0]["total_s"] == pytest.approx(1.75)
    assert rows[0]["agent_exec_s"] == pytest.approx(1.75)


# ── Run objectives ──────────────────────────────────────────────────────────


def test_set_run_objective_and_ensure_run_objective_binding(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "objective.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    assert ledger.ensure_run("r-objective", str(repo), objective="initial")["objective"] == "initial"
    assert ledger.ensure_run("r-objective", str(repo), objective="ignored")["objective"] == "initial"
    ledger.set_run_objective("r-objective", "also-ignored")
    assert _task_run_objective(ledger, "r-objective") == "initial"
    ledger.set_run_objective("r-objective", "replaced", overwrite=True)
    assert _task_run_objective(ledger, "r-objective") == "replaced"

    assert ledger.ensure_run("r-blank", str(repo), objective="")["objective"] == ""
    assert ledger.ensure_run("r-blank", str(repo), objective="filled by ensure")["objective"] == "filled by ensure"
    ledger.set_run_objective("r-blank", "not-overwritten")
    assert _task_run_objective(ledger, "r-blank") == "filled by ensure"

    assert ledger.ensure_run("r-set-blank", str(repo), objective="")["objective"] == ""
    ledger.set_run_objective("r-set-blank", "first objective")
    assert _task_run_objective(ledger, "r-set-blank") == "first objective"
    with pytest.raises(KeyError):
        ledger.set_run_objective("r-missing", "nope")


def _task_run_objective(ledger: Ledger, run_id: str) -> str:
    run = ledger.get_run(run_id)
    assert run is not None
    return str(run["objective"])


# ── Audit semantics ─────────────────────────────────────────────────────────


def _audit_result(task_id: str, *, review_verdict: str = "", failure_signature: str = "") -> str:
    return json.dumps(
        {
            "run_id": RUN,
            "task_id": task_id,
            "attempt": 1,
            "state": "findings_logged",
            "claimed": {"status": "done", "summary": "done"},
            "observed": {
                "agent_id": "codex", "family": "openai", "cwd": ".", "exit_code": 0, "duration_s": 0.1,
                "review_verdict": review_verdict, "failure_signature": failure_signature,
            },
        }
    )


def test_audit_counts_findings_logged_as_completed_review_outcome(tmp_path: Path) -> None:
    db = tmp_path / "audit-findings.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()
    ledger.ensure_run(RUN, str(repo), objective="audit findings")

    pass_id = str(_prep(ledger, repo, "rev-pass", access=AccessMode.READ_ONLY, role=TaskRole.VERIFY_REVIEW)["task_id"])
    fail_id = str(_prep(ledger, repo, "rev-fail", access=AccessMode.READ_ONLY, role=TaskRole.VERIFY_REVIEW)["task_id"])
    for task_id, verdict in ((pass_id, "pass"), (fail_id, "fail")):
        _sql_exec(
            db,
            "UPDATE tasks SET state = 'findings_logged', attempt = 1, result_json = ? WHERE task_id = ?",
            (_audit_result(task_id, review_verdict=verdict), task_id),
        )

    report = compute_audit_report(db, repo=repo)
    assert (report["ok"], report["db_exists"], report["error"]) == (True, True, None)
    assert report["metrics"] == {
        "total_runs": 1,
        "total_executed_tasks": 2,
        "total_write_tasks": 0,
        "total_review_tasks": 2,
        "first_pass_yield": 1.0,
        "retry_heal_rate": 0.0,
        "review_rejection_rate": 0.5,
        "budget_exceeded_rate": None,
        "repeated_finding_count": 0,
    }


def test_audit_excludes_superseded_from_denominators_and_signature_alerts(tmp_path: Path) -> None:
    db = tmp_path / "audit-superseded.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()
    ledger.ensure_run(RUN, str(repo), objective="audit superseded")

    for request_id in ("super-a", "super-b"):
        task_id = str(_prep(ledger, repo, request_id)["task_id"])
        _sql_exec(
            db,
            "UPDATE tasks SET state = 'superseded', attempt = 1, result_json = ?, "
            "last_failure_sig = 'shared-sig' WHERE task_id = ?",
            (_audit_result(task_id, failure_signature="shared-sig"), task_id),
        )

    report = compute_audit_report(db, repo=repo)
    assert (report["ok"], report["db_exists"], report["error"]) == (True, True, None)
    assert report["promotion_alerts"] == []
    assert report["metrics"] == {
        "total_runs": 1,
        "total_executed_tasks": 0,
        "total_write_tasks": 0,
        "total_review_tasks": 0,
        "first_pass_yield": None,
        "retry_heal_rate": None,
        "review_rejection_rate": None,
        "budget_exceeded_rate": None,
        "repeated_finding_count": 0,
    }


# ── M4 R1 regressions: accepted reopen + terminal queue guard ────────────────


def test_accepted_task_can_be_reopened_with_continue(tmp_path: Path) -> None:
    db = tmp_path / "reopen-accepted.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = str(_prep(ledger, repo, "reopen-accepted")["task_id"])
    _commit(ledger, task_id)
    accepted = ledger.record_decision(
        run_id=RUN,
        task_id=task_id,
        expected_revision=int(_task(ledger, task_id)["revision"]),
        decision=DecisionKind.ACCEPT,
        override_reason="deterministic test evidence",
    )
    assert accepted["state"] == TaskState.ACCEPTED.value

    reopened = ledger.record_decision(
        run_id=RUN,
        task_id=task_id,
        expected_revision=int(accepted["revision"]),
        decision=DecisionKind.CONTINUE,
        feedback="reopen the accepted task after a merge conflict",
    )

    assert reopened["state"] == TaskState.PREPARED.value
    assert int(reopened["integrated"]) == 0
    assert int(reopened["continue_count"]) == 1


@pytest.mark.parametrize(
    ("decision", "state"),
    [
        (DecisionKind.ACKNOWLEDGE_FINDINGS, TaskState.FINDINGS_LOGGED.value),
        (DecisionKind.SUPERSEDE, TaskState.SUPERSEDED.value),
    ],
)
def test_enqueue_task_wait_rejects_findings_logged_and_superseded(
    tmp_path: Path, decision: DecisionKind, state: str
) -> None:
    db = tmp_path / f"queue-{state}.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = str(_prep(ledger, repo, f"queue-{state}")["task_id"])
    _commit(ledger, task_id)
    decided = _decide(ledger, task_id, decision)
    assert decided["state"] == state

    with pytest.raises(ConflictError, match=f"state '{state}'"):
        ledger.enqueue_task_wait(task_id=task_id, bucket_key="acct-m4", pid=os.getpid())

    assert _sql_rows(db, "SELECT * FROM lease_queue WHERE task_id = ?", (task_id,)) == []


# ── M4 R1 regressions: stale interrupts + pooled worktree leases ─────────────


def _projection_task(task_id: str, state: str) -> dict[str, Any]:
    return {
        "task_id": task_id,
        "run_id": RUN,
        "request_id": f"req-{task_id}",
        "role": TaskRole.IMPLEMENT.value,
        "agent_id": "codex",
        "family": "openai",
        "state": state,
        "revision": 3,
        "attempt": 1,
        "brief_json": _brief(task_id).model_dump_json(),
        "result_json": json.dumps({"claimed": {"status": "done"}, "observed": {}}),
        "created_at": "2026-01-01T00:00:00+00:00",
        "updated_at": "2026-01-01T00:00:00+00:00",
    }


def _projection_interrupt(task_id: str, *, reason: str = "needs_decision", **payload: Any) -> dict[str, Any]:
    return {
        "run_id": RUN,
        "state": {
            "status": "interrupted_one_way_door",
            "interrupt": {
                "reason": reason,
                "task_id": task_id,
                "detail": "Resolve before continuing.",
                "escalation_payload": payload,
            },
        },
    }


@pytest.mark.parametrize("state", [TaskState.FINDINGS_LOGGED.value, TaskState.SUPERSEDED.value])
def test_mission_view_treats_findings_logged_and_superseded_interrupts_as_resolved(state: str) -> None:
    task_id = "t-finalized"
    projection = mission_view.build_human_decisions_projection(
        run={"run_id": RUN},
        tasks=[_projection_task(task_id, state)],
        runtime_checkpoint=_projection_interrupt(task_id),
    )
    assert projection["pending_human_decisions"] == []


def test_mission_view_treats_superseded_merge_conflict_as_resolved() -> None:
    task_id = "t-superseded-conflict"
    projection = mission_view.build_human_decisions_projection(
        run={"run_id": RUN},
        tasks=[_projection_task(task_id, TaskState.SUPERSEDED.value)],
        runtime_checkpoint=_projection_interrupt(
            task_id, reason="merge_conflict", conflicts=[{"task_id": task_id}]
        ),
    )
    assert projection["pending_human_decisions"] == []


@pytest.mark.parametrize(
    "state",
    [TaskState.CANCELLED.value, TaskState.FINDINGS_LOGGED.value, TaskState.SUPERSEDED.value],
)
def test_worktree_pool_releases_task_lease_for_finalized_states(tmp_path: Path, state: str) -> None:
    db = tmp_path / f"lease-{state}.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = str(_prep(ledger, repo, f"lease-{state}")["task_id"])
    _sql_exec(db, "UPDATE tasks SET state = ? WHERE task_id = ?", (state, task_id))
    lock = tmp_path / "slot.lock"
    lock.write_text(
        json.dumps({"pid": 555, "task_id": task_id, "lease_mode": "task"}), encoding="utf-8"
    )

    assert worktree_pool.WorktreePool(ledger)._lock_is_live(lock) is False


# ── M4 R1 regressions: findings_logged reviews count toward the release gate ─


def _prepare_gate_review(ledger: Ledger, project: Path, run_id: str, key: str) -> str:
    brief = TaskBrief(
        role=TaskRole.VERIFY_REVIEW,
        risk=RiskLevel.LOW,
        goal=f"review {key}",
        access=AccessMode.READ_ONLY,
        review_target="integration",
        upstream_refs=["blind-integration-full.md"],
    )
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id=key,
        project_root=str(project),
        brief=brief,
        agent_id="native:research",
        family="reviewer",
        model=None,
        effort=None,
    )
    return str(row["task_id"])


@pytest.mark.parametrize(("verdict", "delta", "expected_ok"), [
    ("pass", False, True), ("fail", False, False), ("pass", True, False), ("fail", True, False),
])
def test_release_gate_counts_findings_logged_reviews(
    tmp_path: Path, verdict: str, delta: bool, expected_ok: bool
) -> None:
    db = tmp_path / f"gate-{verdict}.db"
    ledger = Ledger(db)
    project = tmp_path / f"project-{verdict}"
    project.mkdir()
    run_id = f"r-gate-{verdict}"
    ledger.ensure_run(run_id, str(project))
    int_wt = tmp_path / f"int-{verdict}"
    int_wt.mkdir()
    run_dir = tmp_path / f"run-{verdict}"
    (run_dir / "integration").mkdir(parents=True)
    (run_dir / "integration" / "manifest.json").write_text(
        json.dumps({"files": {}}), encoding="utf-8"
    )
    ledger.set_run_integration_info(run_id, worktree=str(int_wt))

    contract = integrator.load_project_contract(project)
    state_id = integrator._integration_state_id(run_dir, int_wt, git=False)
    spec_digest = integrator.compute_spec_digest([])
    ledger.record_integration_verification(
        run_id, integration_state_id=state_id, spec_digest=spec_digest, passed=True, checks=[],
    )
    task_id = _prepare_gate_review(ledger, project, run_id, f"rev-{verdict}")
    if delta:
        _sql_exec(db, """UPDATE tasks SET brief_json=json_set(brief_json, '$.upstream_refs',
                  json_array('blind-delta-repair.md')) WHERE task_id=?""", (task_id,))
    result = {
        "run_id": run_id,
        "task_id": task_id,
        "attempt": 1,
        "state": TaskState.FINDINGS_LOGGED.value,
        "claimed": {"status": "done", "summary": "reviewed"},
        "observed": {
            "agent_id": "native:research",
            "family": "reviewer",
            "cwd": ".",
            "exit_code": 0,
            "duration_s": 0.1,
            "review_target": "integration",
            "integration_state_id": state_id,
            "spec_digest": spec_digest,
            "review_policy_digest": integrator.compute_review_policy_digest(contract, []),
            "contract_sha256": integrator.compute_contract_sha256(project) or "none",
            "review_verdict": verdict,
            "review_coverage_ok": True,
        },
    }
    _sql_exec(
        db,
        "UPDATE tasks SET state = 'findings_logged', attempt = 1, result_json = ? WHERE task_id = ?",
        (json.dumps(result), task_id),
    )

    run = ledger.get_run(run_id)
    assert run is not None
    gate = integrator._evaluate_release_gate(run, run_dir, ledger)

    assert gate["review_verdicts"] == ([] if delta else [verdict])
    assert gate["review_ok"] is expected_ok
    assert gate["review_pending"] is None


def test_has_pending_native_review_treats_findings_logged_review_as_completed() -> None:
    write_brief = TaskBrief(role=TaskRole.IMPLEMENT, access=AccessMode.WRITE, goal="native write")
    review_brief = TaskBrief(
        role=TaskRole.VERIFY_REVIEW,
        access=AccessMode.READ_ONLY,
        goal="native review",
        review_target="workspace_diff",
    )
    tasks = [
        {
            "task_id": "t-write",
            "agent_id": "native:self",
            "family": "google",
            "role": TaskRole.IMPLEMENT.value,
            "state": TaskState.SUCCEEDED.value,
            "brief_json": write_brief.model_dump_json(),
            "result_json": json.dumps({"completed_at": "2026-01-01T00:00:01+00:00"}),
            "updated_at": "2026-01-01T00:00:01+00:00",
        },
        {
            "task_id": "t-review",
            "agent_id": "native:research",
            "family": "anthropic",
            "role": TaskRole.VERIFY_REVIEW.value,
            "state": TaskState.FINDINGS_LOGGED.value,
            "brief_json": review_brief.model_dump_json(),
            "result_json": json.dumps({
                "completed_at": "2026-01-01T00:00:02+00:00",
                "observed": {
                    "family": "anthropic", "review_verdict": "pass",
                    "review_coverage_ok": True, "review_independence": "independent",
                },
            }),
            "updated_at": "2026-01-01T00:00:02+00:00",
        },
    ]

    assert integrator._has_pending_native_review(tasks) is None
    tasks[1]["state"] = TaskState.SUCCEEDED.value
    assert integrator._has_pending_native_review(tasks) is None
    tasks[1]["state"] = TaskState.RUNNING.value
    assert integrator._has_pending_native_review(tasks) == "workspace_diff"
