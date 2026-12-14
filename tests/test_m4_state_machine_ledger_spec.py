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
    TaskBrief,
    TaskExecutionResult,
    TaskRole,
    TaskState,
)
from oh_bros.storage import sqlite_ledger
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger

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


def test_supersede_is_terminal_and_preserves_integration(tmp_path: Path) -> None:
    db = tmp_path / "supersede.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = str(_prep(ledger, repo, "supersede")["task_id"])
    result = _commit(ledger, task_id)
    attempt = int(_task(ledger, task_id)["attempt"])

    _sql_exec(
        db,
        "UPDATE tasks SET integrated = 1, integration_commit = 'def456' WHERE task_id = ?",
        (task_id,),
    )
    _insert_stale_lease_and_queue(db, task_id, attempt)

    decided = _decide(ledger, task_id, DecisionKind.SUPERSEDE)
    assert decided["state"] == TaskState.SUPERSEDED.value
    assert int(decided["integrated"]) == 1
    assert decided["integration_commit"] == "def456"
    assert _sql_rows(db, "SELECT * FROM leases WHERE task_id = ?", (task_id,)) == []
    assert _sql_rows(db, "SELECT * FROM lease_queue WHERE task_id = ?", (task_id,)) == []
    assert _sql_rows(db, "SELECT * FROM scope_leases WHERE task_id = ?", (task_id,)) == []

    with pytest.raises(ConflictError, match="terminal state 'superseded'"):
        _decide(ledger, task_id, DecisionKind.ACKNOWLEDGE_FINDINGS)
    assert ledger.commit_attempt_result(result=result, slot_id=f"stale-{task_id}") is False
    assert _task(ledger, task_id)["state"] == TaskState.SUPERSEDED.value


def test_terminal_native_decision_fences_late_submit_and_releases_lease(tmp_path: Path) -> None:
    db = tmp_path / "native-terminal.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = str(
        _prep(
            ledger,
            repo,
            "native-ack",
            access=AccessMode.READ_ONLY,
            role=TaskRole.EXPLORE,
            agent_id="native:research",
            family="google",
        )["task_id"]
    )
    assert ledger.ack_native_task(RUN, task_id)["state"] == TaskState.RUNNING.value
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

    assert sqlite_ledger.SCHEMA_VERSION == 6
    Ledger(db)
    Ledger(db)  # idempotent second open
    assert "agent_id" in _sql_columns(db, "attempt_phases")
    assert _sql_rows(db, "SELECT * FROM attempt_phases WHERE task_id = 't-old'")[0]["agent_id"] == ""
    assert _sql_rows(db, "SELECT value FROM schema_meta WHERE key = 'version'") == [{"value": "6"}]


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

    explicit_id = str(
        _prep(ledger, repo, "native-explicit", access=AccessMode.READ_ONLY,
              role=TaskRole.EXPLORE, agent_id="native:research", family="google")["task_id"]
    )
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
    )
    rows = ledger.get_attempt_phases(explicit_id, 1)
    assert len(rows) == 1
    assert rows[0]["agent_id"] == "native:research"
    assert rows[0]["ttft_s"] == pytest.approx(0.3)
    assert rows[0]["total_s"] == pytest.approx(2.4)

    observed_id = str(
        _prep(ledger, repo, "native-observed", access=AccessMode.READ_ONLY,
              role=TaskRole.EXPLORE, agent_id="native:research", family="google")["task_id"]
    )
    ledger.submit_native_result(
        TaskExecutionResult(
            run_id=RUN,
            task_id=observed_id,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="observed"),
            observed=_observed("native:research", phase_timings={"hydrate_s": 1.5, "total_s": 3.0}),
        )
    )
    rows = ledger.get_attempt_phases(observed_id, 1)
    assert len(rows) == 1
    assert rows[0]["agent_id"] == "native:research"
    assert rows[0]["hydrate_s"] == pytest.approx(1.5)

    fallback_id = str(
        _prep(ledger, repo, "native-fallback", access=AccessMode.READ_ONLY,
              role=TaskRole.EXPLORE, agent_id="native:browser", family="google")["task_id"]
    )
    ledger.submit_native_result(
        TaskExecutionResult(
            run_id=RUN,
            task_id=fallback_id,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="fallback"),
            observed=_observed("native:browser", duration_s=1.75),
        )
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
