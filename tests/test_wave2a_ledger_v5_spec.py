"""Frozen cross-family specification tests for Wave 2A-2 Track T2-1 (SQLite v5 Ledger).

Covers AC2-1.1 through AC2-1.5 from ``docs/dev/v0.3-wave2-contracts.md``:
- AC2-1.1: Atomic v4 -> v5 schema migration, backfill of ``scope_leases`` / ``tasks.access`` /
  ``tasks.competing_group``, idempotent re-open, and fresh/decision persistence.
- AC2-1.2: ``competing_group`` scope-lock carve-out (prepare + ``_refresh_scope_leases``),
  non-member rejection, atomic single-winner (no ``override_reason`` bypass), and serialized
  ``depends_on`` follow-up allowance.
- AC2-1.3: ``ack_native_task`` lifecycle, per-repo ``max_parallel_writers`` (without head-of-line
  blocking in ``lease_queue``), and safe dead-PID zombie recovery with attempt fencing.
- AC2-1.4: Unified ``_assert_accept_evidence`` (CLI + native missing-checks parity, diff budget
  gate, bugfix regression guard including upstream accepted ``depends_on``, and mode-aware checks).
- AC2-1.5: ``integration_verifications`` exact triple key + upsert, ``finding_patterns`` true
  event idempotency + ``min_occurrences``, and ``record_apply_override``.

Hermetic (``tmp_path`` SQLite DBs, mocked PID liveness, no live subprocesses/LLMs). New T2-1
``Ledger`` methods are called inside test bodies and T2-2 model fields are constructed via
``model_validate`` so ``pytest --collect-only`` exits 0 cleanly on baseline and fails RED until
T2-2 + T2-1 land.
"""

from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    ClaimedReport,
    DecisionKind,
    FailureKind,
    ObservedReport,
    TaskBrief,
    TaskExecutionResult,
    TaskRole,
    TaskState,
    VerificationCheckResult,
)
from oh_bros.storage import sqlite_ledger
from oh_bros.storage.sqlite_ledger import (
    ConflictError,
    LeaseUnavailableError,
    Ledger,
    ScopeConflictError,
    normalize_project_root,
)

RUN = "r-wave2a-v5"

# Exact standalone v4 DDL (pre-v5): intentionally omits the 3 v5 tables
# (`integration_verifications`, `finding_patterns`, `finding_pattern_events`) and the 3 v5 columns
# (`tasks.competing_group`, `tasks.access`, `runs.apply_override_reason`).
_GENUINE_V4_DDL = """
CREATE TABLE schema_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE runs (
    run_id TEXT PRIMARY KEY,
    project_root TEXT NOT NULL,
    objective TEXT NOT NULL DEFAULT '',
    base_commit TEXT,
    status TEXT NOT NULL DEFAULT 'active',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    integration_branch TEXT,
    integration_worktree TEXT,
    applied_state TEXT NOT NULL DEFAULT 'unapplied',
    rollback_ref TEXT,
    norm_project_root TEXT
);

CREATE TABLE tasks (
    task_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    role TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    family TEXT NOT NULL,
    model TEXT,
    effort TEXT,
    state TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1,
    attempt INTEGER NOT NULL DEFAULT 0,
    brief_json TEXT NOT NULL,
    prompt_path TEXT,
    worktree_path TEXT,
    session_id TEXT,
    result_json TEXT,
    digest TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    depends_on_json TEXT NOT NULL DEFAULT '[]',
    integrated INTEGER NOT NULL DEFAULT 0,
    integration_commit TEXT,
    queued_at TEXT,
    queue_bucket TEXT,
    queue_waited_s REAL NOT NULL DEFAULT 0.0,
    provider TEXT,
    provider_channel TEXT,
    account_fingerprint TEXT DEFAULT 'default',
    tier TEXT,
    base_commit_used TEXT,
    integrated_attempt INTEGER NOT NULL DEFAULT 0,
    last_failure_sig TEXT NOT NULL DEFAULT '',
    failure_streak INTEGER NOT NULL DEFAULT 0,
    last_counted_attempt INTEGER NOT NULL DEFAULT 0,
    continue_count INTEGER NOT NULL DEFAULT 0,
    UNIQUE(run_id, request_id),
    FOREIGN KEY(run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE leases (
    slot_id TEXT PRIMARY KEY,
    account_key TEXT NOT NULL,
    task_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    pid INTEGER NOT NULL,
    heartbeat_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

CREATE TABLE agents_cache (
    agent_id TEXT PRIMARY KEY,
    record_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE circuit_breakers (
    breaker_key TEXT PRIMARY KEY,
    record_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    decision TEXT NOT NULL,
    feedback TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    failure_sig TEXT NOT NULL DEFAULT '',
    override_reason TEXT NOT NULL DEFAULT ''
);

CREATE TABLE telemetry (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_id TEXT NOT NULL,
    family TEXT NOT NULL,
    role TEXT NOT NULL,
    model TEXT,
    effort TEXT,
    attempt INTEGER NOT NULL,
    succeeded INTEGER NOT NULL,
    scope_violated INTEGER NOT NULL DEFAULT 0,
    tool_degraded INTEGER NOT NULL DEFAULT 0,
    failure_kind TEXT NOT NULL DEFAULT 'none',
    duration_s REAL NOT NULL DEFAULT 0.0,
    created_at TEXT NOT NULL
);

CREATE TABLE scope_leases (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    pattern TEXT NOT NULL,
    acquired_at TEXT NOT NULL,
    FOREIGN KEY(run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE baselines (
    repo_hash TEXT NOT NULL,
    base_commit TEXT NOT NULL,
    check_id TEXT NOT NULL,
    exit_code INTEGER NOT NULL,
    failed_cases_json TEXT NOT NULL DEFAULT '[]',
    excerpt TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    PRIMARY KEY (repo_hash, base_commit, check_id)
);

CREATE TABLE integration_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    status TEXT NOT NULL,
    commit_sha TEXT,
    conflict_pack_ref TEXT,
    detail TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);

CREATE TABLE cleanup_queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    path TEXT NOT NULL UNIQUE,
    mode TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    retries INTEGER NOT NULL DEFAULT 0,
    next_retry_at TEXT NOT NULL
);

CREATE TABLE lease_queue (
    ticket INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL UNIQUE,
    bucket_key TEXT NOT NULL,
    pid INTEGER NOT NULL,
    enqueued_at TEXT NOT NULL,
    heartbeat_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

CREATE TABLE apply_locks (
    norm_project_root TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    pid INTEGER NOT NULL,
    acquired_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);
"""


# ── Helpers ─────────────────────────────────────────────────────────────────


def _iso_offset(*, seconds: float) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


def _parse_iso(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def _extract_checks(rec: dict[str, Any]) -> list[dict[str, Any]]:
    if "checks" in rec and isinstance(rec["checks"], list):
        return rec["checks"]
    return list(json.loads(str(rec["checks_json"])))


def _require_task(ledger: Ledger, task_id: str) -> dict[str, Any]:
    row = ledger.get_task(task_id)
    assert row is not None
    return row


def _sql_tables(db: Path) -> set[str]:
    conn = sqlite3.connect(str(db))
    try:
        rows = conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
        return {str(r[0]) for r in rows}
    finally:
        conn.close()


def _sql_columns(db: Path, table: str) -> set[str]:
    conn = sqlite3.connect(str(db))
    try:
        rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
        return {str(r[1]) for r in rows}
    finally:
        conn.close()


def _sql_rows(db: Path, query: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    conn = sqlite3.connect(str(db))
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(query, params).fetchall()]
    finally:
        conn.close()


def _sql_exec(db: Path, query: str, params: tuple[Any, ...] = ()) -> None:
    conn = sqlite3.connect(str(db))
    try:
        conn.execute(query, params)
        conn.commit()
    finally:
        conn.close()


def _make_ac(
    ac_id: str,
    *,
    text: str = "criterion",
    check: str | None = None,
    mode: str | None = None,
) -> AcceptanceCriterion:
    payload: dict[str, Any] = {"id": ac_id, "text": text, "check": check}
    if mode is not None:
        payload["mode"] = mode
    return AcceptanceCriterion.model_validate(payload)


def _make_check(
    check_id: str,
    *,
    cmd: str = "pytest -q",
    exit_code: int = 0,
    passed: bool = True,
    mode: str | None = None,
    excerpt: str = "",
) -> VerificationCheckResult:
    payload: dict[str, Any] = {
        "id": check_id,
        "cmd": cmd,
        "exit_code": exit_code,
        "passed": passed,
        "excerpt": excerpt,
    }
    if mode is not None:
        payload["mode"] = mode
    return VerificationCheckResult.model_validate(payload)


def _make_observed(
    *,
    agent_id: str = "codex",
    family: str = "openai",
    cwd: str = ".",
    exit_code: int = 0,
    duration_s: float = 0.2,
    failure_kind: FailureKind = FailureKind.NONE,
    diff_files: list[str] | None = None,
    untracked_files: list[str] | None = None,
    checks: list[VerificationCheckResult] | None = None,
    budget_violations: list[str] | None = None,
    **extra: Any,
) -> ObservedReport:
    payload: dict[str, Any] = {
        "agent_id": agent_id,
        "family": family,
        "cwd": cwd,
        "exit_code": exit_code,
        "duration_s": duration_s,
        "failure_kind": failure_kind,
        "diff_files": list(diff_files or []),
        "untracked_files": list(untracked_files or []),
        "checks": [c.model_dump(mode="json") for c in (checks or [])],
        **extra,
    }
    if budget_violations is not None:
        payload["budget_violations"] = list(budget_violations)
    return ObservedReport.model_validate(payload)


def _prep(
    ledger: Ledger,
    project_root: Path,
    request_id: str,
    *,
    run_id: str = RUN,
    access: AccessMode = AccessMode.WRITE,
    write_scope: list[str] | None = None,
    competing_group: str | None = None,
    depends_on: list[str] | None = None,
    role: TaskRole = TaskRole.IMPLEMENT,
    agent_id: str = "codex",
    family: str = "openai",
    task_profile: str | None = None,
    acceptance_criteria: list[AcceptanceCriterion] | None = None,
    provider_channel: str | None = None,
) -> dict[str, Any]:
    brief = TaskBrief(
        role=role,
        goal=f"goal {request_id}",
        access=access,
        write_scope=list(write_scope) if write_scope is not None else (["src/a.py"] if access == AccessMode.WRITE else []),
        competing_group=competing_group,
        depends_on=list(depends_on or []),
        task_profile=task_profile,
        acceptance_criteria=list(acceptance_criteria or []),
    )
    row, created = ledger.prepare_task(
        run_id=run_id,
        request_id=request_id,
        project_root=str(project_root),
        brief=brief,
        agent_id=agent_id,
        family=family,
        model=None,
        effort=None,
        provider_channel=provider_channel,
    )
    assert created is True
    return row


def _commit_cli_attempt(
    ledger: Ledger,
    task_id: str,
    *,
    run_id: str = RUN,
    state: TaskState = TaskState.SUCCEEDED,
    account_key: str = "acct-default",
    agent_id: str = "codex",
    family: str = "openai",
    diff_files: list[str] | None = None,
    untracked_files: list[str] | None = None,
    checks: list[VerificationCheckResult] | None = None,
    budget_violations: list[str] | None = None,
) -> TaskExecutionResult:
    attempt, slot = ledger.claim_task_attempt(task_id=task_id, account_key=account_key, pid=os.getpid())
    res = TaskExecutionResult(
        run_id=run_id,
        task_id=task_id,
        attempt=attempt,
        state=state,
        claimed=ClaimedReport(status="done" if state == TaskState.SUCCEEDED else "failed", summary="ok"),
        observed=_make_observed(
            agent_id=agent_id,
            family=family,
            diff_files=diff_files,
            untracked_files=untracked_files,
            checks=checks,
            budget_violations=budget_violations,
        ),
    )
    assert ledger.commit_attempt_result(result=res, slot_id=slot) is True
    return res


def _decide(
    ledger: Ledger,
    task_id: str,
    decision: DecisionKind,
    *,
    run_id: str = RUN,
    **kwargs: Any,
) -> dict[str, Any]:
    task = ledger.get_task(task_id)
    assert task is not None
    return ledger.record_decision(
        run_id=run_id,
        task_id=task_id,
        expected_revision=int(task["revision"]),
        decision=decision,
        **kwargs,
    )


# ── AC2-1.1: v4 -> v5 Migration, Backfill & Fresh-Task Persistence ──────────


def test_ac2_1_1_v4_to_v5_migration_backfill_and_scope_lock(tmp_path: Path) -> None:
    db = tmp_path / "legacy_v4.db"
    repo = tmp_path / "repo"
    repo.mkdir()
    norm_root = normalize_project_root(repo)

    write_brief = TaskBrief(
        goal="Edit conf.d directory",
        access=AccessMode.WRITE,
        write_scope=["conf.d/"],
        competing_group="g0",
    )
    ro_brief = TaskBrief(
        goal="Inspect docs",
        role=TaskRole.EXPLORE,
        access=AccessMode.READ_ONLY,
        competing_group=None,
    )

    conn = sqlite3.connect(str(db))
    try:
        conn.executescript(_GENUINE_V4_DDL)
        conn.execute("INSERT INTO schema_meta(key, value) VALUES ('version', '4')")
        conn.execute(
            """
            INSERT INTO runs(run_id, project_root, objective, status, created_at, updated_at, norm_project_root)
            VALUES ('r-v4', ?, 'legacy v4 run', 'active', '2026-01-01T00:00:00+00:00',
                    '2026-01-01T00:00:00+00:00', ?)
            """,
            (str(repo), norm_root),
        )
        conn.execute(
            """
            INSERT INTO tasks(task_id, run_id, request_id, role, agent_id, family, state, revision, attempt,
                              brief_json, created_at, updated_at)
            VALUES ('t-v4-w', 'r-v4', 'req-w', 'implement', 'codex', 'openai', 'prepared', 1, 0,
                    ?, '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00')
            """,
            (write_brief.model_dump_json(),),
        )
        conn.execute(
            """
            INSERT INTO tasks(task_id, run_id, request_id, role, agent_id, family, state, revision, attempt,
                              brief_json, created_at, updated_at)
            VALUES ('t-v4-ro', 'r-v4', 'req-ro', 'explore', 'native:research', 'google', 'succeeded', 2, 1,
                    ?, '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00')
            """,
            (ro_brief.model_dump_json(),),
        )
        # Legacy pre-Wave-1B scope_leases row stripped the trailing slash from `conf.d/`.
        conn.execute(
            """
            INSERT INTO scope_leases(run_id, task_id, pattern, acquired_at)
            VALUES ('r-v4', 't-v4-w', 'conf.d', '2026-01-01T00:00:00+00:00')
            """
        )
        conn.commit()
    finally:
        conn.close()

    # Pre-condition sanity: seeded DB is genuinely v4 before opening Ledger.
    pre_tables = _sql_tables(db)
    assert not ({"integration_verifications", "finding_patterns", "finding_pattern_events"} & pre_tables)
    assert not ({"competing_group", "access"} & _sql_columns(db, "tasks"))
    assert "apply_override_reason" not in _sql_columns(db, "runs")
    assert _sql_rows(db, "SELECT pattern FROM scope_leases WHERE task_id = 't-v4-w'") == [{"pattern": "conf.d"}]

    # Open twice to assert both migration and idempotency.
    ledger: Ledger | None = None
    for _ in range(2):
        ledger = Ledger(db)
        assert sqlite_ledger.SCHEMA_VERSION == 6
        meta = _sql_rows(db, "SELECT value FROM schema_meta WHERE key = 'version'")
        assert meta == [{"value": "6"}]
        tables = _sql_tables(db)
        assert {"integration_verifications", "finding_patterns", "finding_pattern_events"} <= tables
        assert {"competing_group", "access"} <= _sql_columns(db, "tasks")
        assert "apply_override_reason" in _sql_columns(db, "runs")

        leases = [r["pattern"] for r in ledger.list_scope_leases("r-v4") if r["task_id"] == "t-v4-w"]
        assert leases == ["conf.d/"]

        w_row = ledger.get_task("t-v4-w")
        assert w_row is not None
        assert w_row["competing_group"] == "g0"
        assert w_row["access"] == "write"

        ro_row = ledger.get_task("t-v4-ro")
        assert ro_row is not None
        assert ro_row["competing_group"] == ""
        assert ro_row["access"] == "read_only"

        run_row = ledger.get_run("r-v4")
        assert run_row is not None
        assert run_row["apply_override_reason"] == ""

    assert ledger is not None
    # Because `scope_leases` was rebuilt to `conf.d/`, an overlapping non-member writer must be rejected.
    with pytest.raises(ScopeConflictError):
        _prep(
            ledger,
            repo,
            "req-clash",
            run_id="r-v4",
            access=AccessMode.WRITE,
            write_scope=["conf.d/x.conf"],
            competing_group=None,
        )


def test_ac2_1_1_fresh_task_and_decision_persist_access_and_competing_group(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "fresh_v5.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    w_row = _prep(
        ledger,
        repo,
        "fresh-w",
        access=AccessMode.WRITE,
        write_scope=["src/alpha.py"],
        competing_group="  grp-alpha  ",
    )
    assert w_row["access"] == "write"
    assert w_row["competing_group"] == "grp-alpha"

    ro_row = _prep(
        ledger,
        repo,
        "fresh-ro",
        role=TaskRole.EXPLORE,
        access=AccessMode.READ_ONLY,
        write_scope=[],
        competing_group=None,
    )
    assert ro_row["access"] == "read_only"
    assert ro_row["competing_group"] == ""

    # Updating brief via record_decision(CONTINUE, new_brief=...) updates both columns.
    promoted_brief = TaskBrief(
        role=TaskRole.IMPLEMENT,
        goal="now writing",
        access=AccessMode.WRITE,
        write_scope=["src/beta.py"],
        competing_group="grp-beta",
    )
    updated = _decide(ledger, str(ro_row["task_id"]), DecisionKind.CONTINUE, new_brief=promoted_brief)
    assert updated["access"] == "write"
    assert updated["competing_group"] == "grp-beta"
    assert [r["pattern"] for r in ledger.list_scope_leases(RUN) if r["task_id"] == ro_row["task_id"]] == [
        "src/beta.py"
    ]

    # Switching back via REROUTE with competing_group=None normalizes competing_group to "" and updates access.
    demoted_brief = TaskBrief(
        role=TaskRole.EXPLORE,
        goal="back to read-only",
        access=AccessMode.READ_ONLY,
        write_scope=[],
        competing_group=None,
    )
    demoted = _decide(ledger, str(ro_row["task_id"]), DecisionKind.REROUTE, new_brief=demoted_brief)
    assert demoted["access"] == "read_only"
    assert demoted["competing_group"] == ""
    assert [r for r in ledger.list_scope_leases(RUN) if r["task_id"] == ro_row["task_id"]] == []


# ── AC2-1.2: competing_group Carve-Out & Atomic Single-Winner ───────────────


def test_ac2_1_2_competing_group_scope_carveout_refresh_and_non_member_block(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "cg_scope.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    c1 = _prep(ledger, repo, "cg-1", write_scope=["src/a.py"], competing_group="g1")
    c2 = _prep(ledger, repo, "cg-2", write_scope=["src/a.py"], competing_group="g1")
    assert c1["task_id"] != c2["task_id"]

    # Non-member with empty competing_group overlapping src/a.py raises ScopeConflictError.
    with pytest.raises(ScopeConflictError):
        _prep(ledger, repo, "non-member-empty", write_scope=["src/a.py"], competing_group=None)

    # Non-member with a different competing_group overlapping src/a.py raises ScopeConflictError.
    with pytest.raises(ScopeConflictError):
        _prep(ledger, repo, "non-member-other", write_scope=["src/a.py"], competing_group="g2")

    # `_refresh_scope_leases` via record_decision(CONTINUE, new_brief=...) preserves competing_group carve-out.
    expanded_same_group = TaskBrief(
        goal="expand scope within g1",
        access=AccessMode.WRITE,
        write_scope=["src/a.py", "src/b.py"],
        competing_group="g1",
    )
    refreshed = _decide(ledger, str(c2["task_id"]), DecisionKind.CONTINUE, new_brief=expanded_same_group)
    assert refreshed["competing_group"] == "g1"
    c2_patterns = [r["pattern"] for r in ledger.list_scope_leases(RUN) if r["task_id"] == c2["task_id"]]
    assert c2_patterns == ["src/a.py", "src/b.py"]

    # Leaving competing_group `g1` while still overlapping `c1` must fail with ScopeConflictError atomically.
    rev_before = int(refreshed["revision"])
    leaving_group = TaskBrief(
        goal="switch to g2 while overlapping c1",
        access=AccessMode.WRITE,
        write_scope=["src/a.py", "src/c.py"],
        competing_group="g2",
    )
    with pytest.raises(ScopeConflictError):
        _decide(ledger, str(c2["task_id"]), DecisionKind.CONTINUE, new_brief=leaving_group)
    c2_after = ledger.get_task(str(c2["task_id"]))
    assert c2_after is not None
    assert int(c2_after["revision"]) == rev_before
    assert c2_after["competing_group"] == "g1"


def test_ac2_1_2_competing_group_atomic_single_winner_and_serialized_followup(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "cg_winner.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    ok_ac = [_make_ac("unit", check="pytest -q")]
    ok_check = [_make_check("unit", exit_code=0, passed=True)]

    c1 = _prep(ledger, repo, "cand-1", write_scope=["src/a.py"], competing_group="g1", acceptance_criteria=ok_ac)
    c2 = _prep(ledger, repo, "cand-2", write_scope=["src/a.py"], competing_group="g1", acceptance_criteria=ok_ac)
    tid1, tid2 = str(c1["task_id"]), str(c2["task_id"])

    _commit_cli_attempt(ledger, tid1, diff_files=["src/a.py"], checks=ok_check)
    _commit_cli_attempt(ledger, tid2, diff_files=["src/a.py"], checks=ok_check)

    # Accepting candidate 1 succeeds.
    acc1 = _decide(ledger, tid1, DecisionKind.ACCEPT)
    assert acc1["state"] == TaskState.ACCEPTED.value

    rev2_before = int(_require_task(ledger, tid2)["revision"])

    # Accepting candidate 2 WITHOUT override_reason is rejected.
    with pytest.raises(ConflictError, match="competing_group_already_accepted"):
        _decide(ledger, tid2, DecisionKind.ACCEPT)
    assert _require_task(ledger, tid2)["state"] == TaskState.SUCCEEDED.value
    assert int(_require_task(ledger, tid2)["revision"]) == rev2_before

    # Accepting candidate 2 WITH non-empty override_reason is STILL rejected (no override bypass!).
    with pytest.raises(ConflictError, match="competing_group_already_accepted"):
        _decide(ledger, tid2, DecisionKind.ACCEPT, override_reason="try bypass")
    assert _require_task(ledger, tid2)["state"] == TaskState.SUCCEEDED.value
    assert int(_require_task(ledger, tid2)["revision"]) == rev2_before

    # A serialized follow-up task with `depends_on=[cand1]` in the same competing_group IS allowed to accept.
    followup = _prep(
        ledger,
        repo,
        "cand-followup",
        write_scope=["src/a.py"],
        competing_group="g1",
        depends_on=[tid1],
        acceptance_criteria=ok_ac,
    )
    ftid = str(followup["task_id"])
    _commit_cli_attempt(ledger, ftid, diff_files=["src/a.py"], checks=ok_check)
    acc_f = _decide(ledger, ftid, DecisionKind.ACCEPT)
    assert acc_f["state"] == TaskState.ACCEPTED.value

    # Same competing_group name in a DIFFERENT run_id is independent and allowed to accept.
    other_run_cand = _prep(
        ledger,
        repo,
        "other-run-cand",
        run_id="r-other-cg",
        write_scope=["src/a.py"],
        competing_group="g1",
        acceptance_criteria=ok_ac,
    )
    otid = str(other_run_cand["task_id"])
    _commit_cli_attempt(ledger, otid, run_id="r-other-cg", diff_files=["src/a.py"], checks=ok_check)
    acc_o = _decide(ledger, otid, DecisionKind.ACCEPT, run_id="r-other-cg")
    assert acc_o["state"] == TaskState.ACCEPTED.value


# ── AC2-1.3: ack_native_task, max_parallel_writers, & Safe Zombie Recovery ──


def test_ac2_1_3_ack_native_task_lifecycle_writer_cap_and_submit_cleanup(tmp_path: Path) -> None:
    db = tmp_path / "native_ack.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()

    nat1 = _prep(
        ledger,
        repo,
        "nat-w1",
        access=AccessMode.WRITE,
        write_scope=["src/n1.py"],
        agent_id="native:self",
        family="google",
    )
    nat2 = _prep(
        ledger,
        repo,
        "nat-w2",
        access=AccessMode.WRITE,
        write_scope=["src/n2.py"],
        agent_id="native:self",
        family="google",
    )
    nat_ro = _prep(
        ledger,
        repo,
        "nat-ro",
        role=TaskRole.EXPLORE,
        access=AccessMode.READ_ONLY,
        write_scope=[],
        agent_id="native:research",
        family="google",
    )
    tid1, tid2, tid_ro = str(nat1["task_id"]), str(nat2["task_id"]), str(nat_ro["task_id"])
    rev1_init = int(nat1["revision"])

    # Ack transitions PREPARED -> RUNNING with a live lease (using default pid=None -> live current PID).
    acked = ledger.ack_native_task(RUN, tid1, lease_ttl_s=60, max_parallel_writers=1, lease_token=nat1["lease_token"])
    assert acked["state"] == TaskState.RUNNING.value
    assert int(acked["revision"]) == rev1_init + 1
    leases1 = _sql_rows(db, "SELECT * FROM leases WHERE task_id = ?", (tid1,))
    assert len(leases1) == 1
    assert str(leases1[0]["slot_id"]).startswith(f"native-{tid1}-")
    first_exp = str(leases1[0]["expires_at"])

    # Immediate zombie recovery must NOT reap a freshly acked live native task.
    ledger.recover_zombie_tasks()
    assert _require_task(ledger, tid1)["state"] == TaskState.RUNNING.value
    assert len(_sql_rows(db, "SELECT * FROM leases WHERE task_id = ?", (tid1,))) == 1

    # Backdate heartbeat slightly so repeat ack visibly refreshes BOTH heartbeat_at and expires_at.
    old_hb = _iso_offset(seconds=-30)
    _sql_exec(db, "UPDATE leases SET heartbeat_at = ? WHERE task_id = ?", (old_hb, tid1))

    # Repeat ack on RUNNING refreshes heartbeat/expires_at idempotently without duplicating leases.
    acked_again = ledger.ack_native_task(RUN, tid1, lease_ttl_s=600, max_parallel_writers=1, lease_token=acked["lease_token"])
    assert acked_again["state"] == TaskState.RUNNING.value
    leases1_refreshed = _sql_rows(db, "SELECT * FROM leases WHERE task_id = ?", (tid1,))
    assert len(leases1_refreshed) == 1
    assert _parse_iso(str(leases1_refreshed[0]["heartbeat_at"])) > _parse_iso(old_hb)
    assert _parse_iso(str(leases1_refreshed[0]["expires_at"])) > _parse_iso(first_exp)

    # Second concurrent native writer on the same repo hits max_parallel_writers=1.
    with pytest.raises(ConflictError, match="writer_cap_reached"):
        ledger.ack_native_task(RUN, tid2, lease_ttl_s=300, max_parallel_writers=1, lease_token=nat2["lease_token"])
    assert _require_task(ledger, tid2)["state"] == TaskState.PREPARED.value
    assert _sql_rows(db, "SELECT * FROM leases WHERE task_id = ?", (tid2,)) == []

    # Read-only native task on the same repo is NOT blocked by max_parallel_writers=1.
    acked_ro = ledger.ack_native_task(RUN, tid_ro, lease_ttl_s=300, max_parallel_writers=1, lease_token=nat_ro["lease_token"])
    assert acked_ro["state"] == TaskState.RUNNING.value

    # submit_native_result succeeds cleanly from RUNNING and deletes the lease row.
    sub1 = ledger.submit_native_result(
        TaskExecutionResult(
            run_id=RUN,
            task_id=tid1,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="native work done"),
            observed=_make_observed(agent_id="native:self", family="google", diff_files=["src/n1.py"]),
        ),
        lease_token=acked["lease_token"],
    )
    assert sub1["state"] == TaskState.SUCCEEDED.value
    assert int(sub1["attempt"]) >= 1
    assert _sql_rows(db, "SELECT * FROM leases WHERE task_id = ?", (tid1,)) == []

    # Once nat1 released its writer lease, nat2 can be acked under max_parallel_writers=1.
    acked2 = ledger.ack_native_task(RUN, tid2, lease_ttl_s=300, max_parallel_writers=1, lease_token=nat2["lease_token"])
    assert acked2["state"] == TaskState.RUNNING.value

    # Terminal states reject ack_native_task with ConflictError.
    with pytest.raises(ConflictError):
        ledger.ack_native_task(RUN, tid1)  # SUCCEEDED
    _decide(ledger, tid1, DecisionKind.ACCEPT)
    with pytest.raises(ConflictError):
        ledger.ack_native_task(RUN, tid1)  # ACCEPTED
    _decide(ledger, tid2, DecisionKind.CANCEL)
    with pytest.raises(ConflictError):
        ledger.ack_native_task(RUN, tid2)  # CANCELLED

    # Backward compatibility: submit_native_result still succeeds directly from PREPARED.
    nat_direct = _prep(
        ledger,
        repo,
        "nat-direct",
        role=TaskRole.EXPLORE,
        access=AccessMode.READ_ONLY,
        write_scope=[],
        agent_id="native:research",
        family="google",
    )
    sub_direct = ledger.submit_native_result(
        TaskExecutionResult(
            run_id=RUN,
            task_id=str(nat_direct["task_id"]),
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="direct submit"),
            observed=_make_observed(agent_id="native:research", family="google"),
        ),
        lease_token=nat_direct["lease_token"],
    )
    assert sub_direct["state"] == TaskState.SUCCEEDED.value


def test_ac2_1_3_safe_zombie_recovery_reaps_dead_pid_and_spares_live_pid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "zombies.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()

    dead_pid = 999999
    live_pid = 888888
    monkeypatch.setattr(sqlite_ledger, "pid_is_alive", lambda pid: pid != dead_pid and pid > 0)

    t_dead = str(_prep(ledger, repo, "z-dead", write_scope=["src/d1.py"])["task_id"])
    t_live = str(_prep(ledger, repo, "z-live", write_scope=["src/d2.py"])["task_id"])
    t_qdead = str(_prep(ledger, repo, "z-qdead", write_scope=["src/d3.py"])["task_id"])

    dead_att, dead_slot = ledger.claim_task_attempt(task_id=t_dead, account_key="acct-1", pid=dead_pid, lease_ttl_s=120)
    dead_rev = int(_require_task(ledger, t_dead)["revision"])

    live_att, live_slot = ledger.claim_task_attempt(task_id=t_live, account_key="acct-2", pid=live_pid, lease_ttl_s=120)
    live_rev = int(_require_task(ledger, t_live)["revision"])

    ledger.enqueue_task_wait(task_id=t_qdead, bucket_key="acct-3", pid=dead_pid, ttl_s=60)

    # Expire both leases slightly past expires_at (NOT > 2x TTL):
    # heartbeat = now - 60s, expires_at = now - 5s -> ttl = 55s, 2*ttl = 110s > 60s (and 2*120s = 240s > 60s).
    hb_recent = _iso_offset(seconds=-60)
    exp_past = _iso_offset(seconds=-5)
    _sql_exec(db, "UPDATE leases SET heartbeat_at = ?, expires_at = ? WHERE slot_id = ?", (hb_recent, exp_past, dead_slot))
    _sql_exec(db, "UPDATE leases SET heartbeat_at = ?, expires_at = ? WHERE slot_id = ?", (hb_recent, exp_past, live_slot))
    _sql_exec(db, "UPDATE lease_queue SET expires_at = ? WHERE task_id = ?", (exp_past, t_qdead))

    ledger.recover_zombie_tasks()

    # Dead-PID expired lease is reaped -> task INTERRUPTED with bumped attempt & revision.
    assert _sql_rows(db, "SELECT * FROM leases WHERE task_id = ?", (t_dead,)) == []
    dead_row = ledger.get_task(t_dead)
    assert dead_row is not None
    assert dead_row["state"] == TaskState.INTERRUPTED.value
    assert int(dead_row["attempt"]) == dead_att + 1
    assert int(dead_row["revision"]) == dead_rev + 1

    # Late commit for the old attempt is fenced out!
    late_res = TaskExecutionResult(
        run_id=RUN,
        task_id=t_dead,
        attempt=dead_att,
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="late"),
        observed=_make_observed(diff_files=["src/d1.py"]),
    )
    assert ledger.commit_attempt_result(result=late_res, slot_id=dead_slot) is False
    assert _require_task(ledger, t_dead)["state"] == TaskState.INTERRUPTED.value

    # Live-PID non-2x-stale lease is NOT falsely reaped!
    live_row = ledger.get_task(t_live)
    assert live_row is not None
    assert live_row["state"] == TaskState.RUNNING.value
    assert int(live_row["attempt"]) == live_att
    assert int(live_row["revision"]) == live_rev
    assert len(_sql_rows(db, "SELECT * FROM leases WHERE task_id = ?", (t_live,))) == 1

    # Dead-PID expired lease_queue ticket is deleted.
    assert _sql_rows(db, "SELECT * FROM lease_queue WHERE task_id = ?", (t_qdead,)) == []

    # Safety valve: even with a live PID, heartbeat far older than 2 * lease_ttl IS reaped.
    _sql_exec(
        db,
        "UPDATE leases SET heartbeat_at = ?, expires_at = ? WHERE slot_id = ?",
        (_iso_offset(seconds=-3600), _iso_offset(seconds=-3480), live_slot),
    )
    ledger.recover_zombie_tasks()
    live_after = ledger.get_task(t_live)
    assert live_after is not None
    assert live_after["state"] == TaskState.INTERRUPTED.value
    assert int(live_after["attempt"]) == live_att + 1
    assert _sql_rows(db, "SELECT * FROM leases WHERE task_id = ?", (t_live,)) == []

    # Reaping also runs automatically inside `claim_task_attempt` to unblock capacity.
    t_block = str(_prep(ledger, repo, "z-block", write_scope=["src/d4.py"])["task_id"])
    t_next = str(_prep(ledger, repo, "z-next", write_scope=["src/d5.py"])["task_id"])
    blk_att, blk_slot = ledger.claim_task_attempt(
        task_id=t_block, account_key="acct-single", pid=dead_pid, max_per_account=1, lease_ttl_s=120
    )
    blk_rev = int(_require_task(ledger, t_block)["revision"])
    _sql_exec(
        db,
        "UPDATE leases SET heartbeat_at = ?, expires_at = ? WHERE slot_id = ?",
        (_iso_offset(seconds=-60), _iso_offset(seconds=-5), blk_slot),
    )
    next_att, _ = ledger.claim_task_attempt(
        task_id=t_next, account_key="acct-single", pid=os.getpid(), max_per_account=1
    )
    assert next_att == 1
    blk_after = ledger.get_task(t_block)
    assert blk_after is not None
    assert blk_after["state"] == TaskState.INTERRUPTED.value
    assert int(blk_after["attempt"]) == blk_att + 1
    assert int(blk_after["revision"]) == blk_rev + 1


def test_ac2_1_3_max_parallel_writers_per_repo_and_no_hol_blocking_in_queue(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "writer_cap.db")
    repo_a = tmp_path / "repo_a"
    repo_b = tmp_path / "repo_b"
    repo_c = tmp_path / "repo_c"
    for d in (repo_a, repo_b, repo_c):
        d.mkdir()

    # Part 1: Direct claim_task_attempt per-repo writer cap.
    w1_a = str(_prep(ledger, repo_a, "w1-a", run_id="r-a1", write_scope=["src/a.py"])["task_id"])
    w2_a = str(_prep(ledger, repo_a, "w2-a", run_id="r-a1", write_scope=["src/b.py"])["task_id"])
    w_a_other_run = str(_prep(ledger, repo_a / ".", "w-a-r2", run_id="r-a2", write_scope=["src/c.py"])["task_id"])
    ro_a = str(
        _prep(ledger, repo_a, "ro-a", run_id="r-a1", role=TaskRole.EXPLORE, access=AccessMode.READ_ONLY, write_scope=[])[
            "task_id"
        ]
    )
    w1_b = str(_prep(ledger, repo_b, "w1-b", run_id="r-b1", write_scope=["src/a.py"])["task_id"])

    _, slot_w1_a = ledger.claim_task_attempt(
        task_id=w1_a, account_key="acct-1", pid=os.getpid(), max_per_account=8, max_global=16, max_parallel_writers=1
    )
    # 2nd concurrent write lease on the SAME repo (same run OR different run) is blocked.
    with pytest.raises(LeaseUnavailableError):
        ledger.claim_task_attempt(
            task_id=w2_a, account_key="acct-2", pid=os.getpid(), max_per_account=8, max_global=16, max_parallel_writers=1
        )
    with pytest.raises(LeaseUnavailableError):
        ledger.claim_task_attempt(
            task_id=w_a_other_run,
            account_key="acct-3",
            pid=os.getpid(),
            max_per_account=8,
            max_global=16,
            max_parallel_writers=1,
        )

    # Concurrent READ_ONLY lease on the SAME repo is admitted.
    _, slot_ro_a = ledger.claim_task_attempt(
        task_id=ro_a, account_key="acct-1", pid=os.getpid(), max_per_account=8, max_global=16, max_parallel_writers=1
    )
    # Concurrent WRITE lease on a DIFFERENT repo is admitted.
    _, slot_w1_b = ledger.claim_task_attempt(
        task_id=w1_b, account_key="acct-1", pid=os.getpid(), max_per_account=8, max_global=16, max_parallel_writers=1
    )
    for slot in (slot_w1_a, slot_ro_a, slot_w1_b):
        ledger.release_lease(slot)

    # Competing group candidates each consume 1 writer slot: cap=1 serializes, cap=2 allows parallel.
    cg1 = str(_prep(ledger, repo_c, "cg-cap-1", run_id="r-c", write_scope=["src/x.py"], competing_group="gc")["task_id"])
    cg2 = str(_prep(ledger, repo_c, "cg-cap-2", run_id="r-c", write_scope=["src/x.py"], competing_group="gc")["task_id"])
    _, slot_cg1 = ledger.claim_task_attempt(
        task_id=cg1, account_key="acct-c", pid=os.getpid(), max_per_account=4, max_global=16, max_parallel_writers=1
    )
    with pytest.raises(LeaseUnavailableError):
        ledger.claim_task_attempt(
            task_id=cg2, account_key="acct-c", pid=os.getpid(), max_per_account=4, max_global=16, max_parallel_writers=1
        )
    _, slot_cg2 = ledger.claim_task_attempt(
        task_id=cg2, account_key="acct-c", pid=os.getpid(), max_per_account=4, max_global=16, max_parallel_writers=2
    )
    ledger.release_lease(slot_cg1)
    ledger.release_lease(slot_cg2)

    # Part 2: Queueing in `lease_queue` must NOT head-of-line block read-only or different-repo tasks.
    repo_q1 = tmp_path / "repo_q1"
    repo_q2 = tmp_path / "repo_q2"
    repo_q1.mkdir()
    repo_q2.mkdir()
    bucket = "shared-bucket"

    holder = str(_prep(ledger, repo_q1, "q-holder", run_id="r-q1", write_scope=["src/h.py"])["task_id"])
    q_w1 = str(_prep(ledger, repo_q1, "q-w1", run_id="r-q1", write_scope=["src/1.py"])["task_id"])
    q_w2 = str(_prep(ledger, repo_q1, "q-w2", run_id="r-q1", write_scope=["src/2.py"])["task_id"])
    q_ro = str(
        _prep(ledger, repo_q1, "q-ro", run_id="r-q1", role=TaskRole.EXPLORE, access=AccessMode.READ_ONLY, write_scope=[])[
            "task_id"
        ]
    )
    q_other = str(_prep(ledger, repo_q2, "q-other", run_id="r-q2", write_scope=["src/o.py"])["task_id"])

    _, holder_slot = ledger.claim_task_attempt(
        task_id=holder, account_key=bucket, pid=os.getpid(), max_per_account=6, max_global=16, max_parallel_writers=1
    )
    # Enqueue writers first, then read-only and different-repo behind them in the SAME bucket.
    t_w1 = ledger.enqueue_task_wait(task_id=q_w1, bucket_key=bucket, pid=os.getpid())
    t_w2 = ledger.enqueue_task_wait(task_id=q_w2, bucket_key=bucket, pid=os.getpid())
    t_ro = ledger.enqueue_task_wait(task_id=q_ro, bucket_key=bucket, pid=os.getpid())
    t_other = ledger.enqueue_task_wait(task_id=q_other, bucket_key=bucket, pid=os.getpid())
    assert t_w1 < t_w2 < t_ro < t_other

    claim_kw = dict(bucket_key=bucket, pid=os.getpid(), max_global=16, max_bucket=6, max_parallel_writers=1)
    assert ledger.try_claim_queued_attempt(task_id=q_w1, **claim_kw) is None
    assert ledger.try_claim_queued_attempt(task_id=q_w2, **claim_kw) is None

    # Read-only on repo_q1 and writer on repo_q2 bypass the writer-cap-blocked q_w1/q_w2.
    ro_claimed = ledger.try_claim_queued_attempt(task_id=q_ro, **claim_kw)
    assert ro_claimed is not None
    other_claimed = ledger.try_claim_queued_attempt(task_id=q_other, **claim_kw)
    assert other_claimed is not None

    # Release holder: same-repo writers stay strictly FIFO (q_w2 must NOT jump ahead of q_w1).
    ledger.release_lease(holder_slot)
    assert ledger.try_claim_queued_attempt(task_id=q_w2, **claim_kw) is None
    w1_claimed = ledger.try_claim_queued_attempt(task_id=q_w1, **claim_kw)
    assert w1_claimed is not None


# ── AC2-1.4: Unified _assert_accept_evidence (CLI + Native Parity & Guards) ─


def test_ac2_1_4_cli_and_native_missing_checks_and_diff_budget_gate(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "accept_parity.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    # (a) CLI write task missing a required executable check is rejected (`missing_checks`).
    cli_missing = _prep(
        ledger,
        repo,
        "cli-miss",
        write_scope=["src/m1.py"],
        acceptance_criteria=[
            _make_ac("unit", text="run pytest", check="pytest -q"),
            _make_ac("doc-note", text="non-executable AC", check=None),
        ],
    )
    tid_miss = str(cli_missing["task_id"])
    _commit_cli_attempt(ledger, tid_miss, diff_files=["src/m1.py"], checks=[])
    with pytest.raises(ConflictError, match="missing_checks"):
        _decide(ledger, tid_miss, DecisionKind.ACCEPT)

    # Providing the executable check satisfies brief requirements, while missing expected_check_ids still rejects.
    cli_ok = _prep(
        ledger,
        repo,
        "cli-ok",
        write_scope=["src/m2.py"],
        acceptance_criteria=[
            _make_ac("unit", text="run pytest", check="pytest -q"),
            _make_ac("doc-note", text="non-executable AC", check=None),
        ],
    )
    tid_ok = str(cli_ok["task_id"])
    _commit_cli_attempt(ledger, tid_ok, diff_files=["src/m2.py"], checks=[_make_check("unit", exit_code=0, passed=True)])
    with pytest.raises(ConflictError, match="missing_checks"):
        _decide(ledger, tid_ok, DecisionKind.ACCEPT, expected_check_ids=["gate-mypy"])
    assert _decide(ledger, tid_ok, DecisionKind.ACCEPT)["state"] == TaskState.ACCEPTED.value

    # Native isolated write task maintains parity on `missing_checks`.
    nat_miss = _prep(
        ledger,
        repo,
        "nat-miss",
        write_scope=["src/m3.py"],
        agent_id="native:self",
        family="google",
        acceptance_criteria=[_make_ac("unit", text="run pytest", check="pytest -q")],
    )
    tid_nat = str(nat_miss["task_id"])
    ledger.submit_native_result(
        TaskExecutionResult(
            run_id=RUN,
            task_id=tid_nat,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="native"),
            observed=_make_observed(agent_id="native:self", family="google", diff_files=["src/m3.py"], checks=[]),
        ),
        lease_token=nat_miss["lease_token"],
    )
    with pytest.raises(ConflictError, match="missing_checks"):
        _decide(ledger, tid_nat, DecisionKind.ACCEPT)

    # (b) Write task with non-empty `budget_violations` is rejected (`diff_budget_exceeded`).
    cli_budget = _prep(
        ledger,
        repo,
        "cli-budget",
        write_scope=["src/m4.py"],
        acceptance_criteria=[_make_ac("unit", check="pytest -q")],
    )
    tid_budget = str(cli_budget["task_id"])
    _commit_cli_attempt(
        ledger,
        tid_budget,
        diff_files=["src/m4.py"],
        checks=[_make_check("unit", exit_code=0, passed=True)],
        budget_violations=["non_test_lines=610 > 500"],
    )
    with pytest.raises(ConflictError, match="diff_budget_exceeded"):
        _decide(ledger, tid_budget, DecisionKind.ACCEPT)
    assert (
        _decide(ledger, tid_budget, DecisionKind.ACCEPT, override_reason="Approved large migration")["state"]
        == TaskState.ACCEPTED.value
    )


def test_ac2_1_4_bugfix_regression_guard_and_upstream_depends_on(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "bugfix_guard.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    # (a) Bugfix write task with zero regression guard (no test file, no red_to_green/spec* check) is rejected.
    bf_none = _prep(
        ledger,
        repo,
        "bf-none",
        write_scope=["src/bug1.py"],
        task_profile="bugfix",
        acceptance_criteria=[_make_ac("lint", check="ruff check")],
    )
    tid_none = str(bf_none["task_id"])
    _commit_cli_attempt(
        ledger,
        tid_none,
        diff_files=["src/bug1.py"],
        checks=[_make_check("lint", cmd="ruff check", exit_code=0, passed=True)],
    )
    with pytest.raises(ConflictError, match="missing_regression_guard"):
        _decide(ledger, tid_none, DecisionKind.ACCEPT)

    # (b) Bugfix write task with ONLY an `expect_red` check (rc=1, passed=True) is STILL rejected.
    bf_only_red = _prep(
        ledger,
        repo,
        "bf-only-red",
        write_scope=["src/bug2.py"],
        task_profile="bugfix",
        acceptance_criteria=[_make_ac("spec-repro", check="pytest -q", mode="expect_red")],
    )
    tid_only_red = str(bf_only_red["task_id"])
    _commit_cli_attempt(
        ledger,
        tid_only_red,
        diff_files=["src/bug2.py"],
        checks=[_make_check("spec-repro", exit_code=1, passed=True, mode="expect_red")],
    )
    with pytest.raises(ConflictError, match="missing_regression_guard"):
        _decide(ledger, tid_only_red, DecisionKind.ACCEPT)

    # (c) Bugfix implementer whose ACCEPTED upstream `depends_on` task touched `tests/test_bug.py` IS admitted.
    up_spec = _prep(
        ledger,
        repo,
        "up-spec",
        write_scope=["tests/test_bug.py"],
        acceptance_criteria=[_make_ac("spec-red", check="pytest tests/test_bug.py", mode="expect_red")],
    )
    tid_up = str(up_spec["task_id"])
    _commit_cli_attempt(
        ledger,
        tid_up,
        untracked_files=["tests/test_bug.py"],
        checks=[_make_check("spec-red", cmd="pytest tests/test_bug.py", exit_code=1, passed=True, mode="expect_red")],
    )
    bf_impl = _prep(
        ledger,
        repo,
        "bf-impl",
        write_scope=["src/bug3.py"],
        task_profile="bugfix",
        depends_on=[tid_up],
        acceptance_criteria=[_make_ac("unit", check="pytest -q")],
    )
    tid_impl = str(bf_impl["task_id"])
    _commit_cli_attempt(
        ledger,
        tid_impl,
        diff_files=["src/bug3.py"],
        checks=[_make_check("unit", exit_code=0, passed=True)],
    )
    # While upstream `tid_up` is still only SUCCEEDED (not ACCEPTED), `tid_impl` lacks an accepted guard.
    with pytest.raises(ConflictError, match="missing_regression_guard"):
        _decide(ledger, tid_impl, DecisionKind.ACCEPT)

    # Once upstream `tid_up` is ACCEPTED, `tid_impl` IS admitted cleanly.
    assert _decide(ledger, tid_up, DecisionKind.ACCEPT)["state"] == TaskState.ACCEPTED.value
    assert _decide(ledger, tid_impl, DecisionKind.ACCEPT)["state"] == TaskState.ACCEPTED.value

    # (d) Bugfix write task whose `red_to_green` check passed with rc == 0 IS admitted.
    bf_r2g = _prep(
        ledger,
        repo,
        "bf-r2g",
        write_scope=["src/bug4.py"],
        task_profile="bugfix",
        acceptance_criteria=[_make_ac("verify-fix", check="pytest -q", mode="red_to_green")],
    )
    tid_r2g = str(bf_r2g["task_id"])
    _commit_cli_attempt(
        ledger,
        tid_r2g,
        diff_files=["src/bug4.py"],
        checks=[_make_check("verify-fix", exit_code=0, passed=True, mode="red_to_green")],
    )
    assert _decide(ledger, tid_r2g, DecisionKind.ACCEPT)["state"] == TaskState.ACCEPTED.value

    # (e) Custom `regression_test_paths` passed into `record_decision` is honored without reading YAML in TX.
    bf_custom = _prep(
        ledger,
        repo,
        "bf-custom",
        write_scope=["src/bug5.py", "specs/repro_bug.py"],
        task_profile="bugfix",
        acceptance_criteria=[_make_ac("lint", check="ruff check")],
    )
    tid_custom = str(bf_custom["task_id"])
    _commit_cli_attempt(
        ledger,
        tid_custom,
        diff_files=["src/bug5.py"],
        untracked_files=["specs/repro_bug.py"],
        checks=[_make_check("lint", cmd="ruff check", exit_code=0, passed=True)],
    )
    with pytest.raises(ConflictError, match="missing_regression_guard"):
        _decide(ledger, tid_custom, DecisionKind.ACCEPT)
    assert (
        _decide(ledger, tid_custom, DecisionKind.ACCEPT, regression_test_paths=["specs/**"])["state"]
        == TaskState.ACCEPTED.value
    )


def test_ac2_1_4_mode_aware_expect_red_beats_spec_prefix_and_enforces_rc0(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "modes.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    # Explicit `mode="expect_red"` beats the `spec` prefix -> passed=True, exit_code=1 IS admitted!
    spec_red = _prep(
        ledger,
        repo,
        "spec-red-task",
        write_scope=["tests/test_spec_red.py"],
        acceptance_criteria=[_make_ac("spec-red", check="pytest tests/test_spec_red.py", mode="expect_red")],
    )
    tid_red = str(spec_red["task_id"])
    _commit_cli_attempt(
        ledger,
        tid_red,
        untracked_files=["tests/test_spec_red.py"],
        checks=[_make_check("spec-red", cmd="pytest tests/test_spec_red.py", exit_code=1, passed=True, mode="expect_red")],
    )
    assert _decide(ledger, tid_red, DecisionKind.ACCEPT)["state"] == TaskState.ACCEPTED.value

    # Implicit `spec*` (mode=None -> resolves to `must_pass`) still requires literal exit_code == 0.
    spec_implicit = _prep(
        ledger,
        repo,
        "spec-implicit",
        write_scope=["src/s1.py"],
        acceptance_criteria=[_make_ac("spec-green", check="pytest -q", mode=None)],
    )
    tid_imp = str(spec_implicit["task_id"])
    _commit_cli_attempt(
        ledger,
        tid_imp,
        diff_files=["src/s1.py"],
        checks=[_make_check("spec-green", exit_code=1, passed=True)],
    )
    with pytest.raises(ConflictError, match="failed_checks"):
        _decide(ledger, tid_imp, DecisionKind.ACCEPT)

    # Explicit `mode="red_to_green"` requires literal exit_code == 0 even when passed=True.
    r2g_nonzero = _prep(
        ledger,
        repo,
        "r2g-nonzero",
        write_scope=["src/s2.py"],
        acceptance_criteria=[_make_ac("fix-check", check="pytest -q", mode="red_to_green")],
    )
    tid_r2g_bad = str(r2g_nonzero["task_id"])
    _commit_cli_attempt(
        ledger,
        tid_r2g_bad,
        diff_files=["src/s2.py"],
        checks=[_make_check("fix-check", exit_code=1, passed=True, mode="red_to_green")],
    )
    with pytest.raises(ConflictError, match="failed_checks"):
        _decide(ledger, tid_r2g_bad, DecisionKind.ACCEPT)


# ── AC2-1.5: integration_verifications, finding_patterns, apply_override ────


def test_ac2_1_5_integration_verifications_triple_key_and_upsert(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "int_verif.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    ledger.ensure_run(RUN, str(repo))
    ledger.ensure_run("r-other", str(repo))

    checks_v1 = [{"id": "unit", "cmd": "pytest -q", "exit_code": 1, "passed": False, "excerpt": "1 failed"}]
    checks_v2 = [{"id": "unit", "cmd": "pytest -q", "exit_code": 0, "passed": True, "excerpt": "5 passed"}]

    ledger.record_integration_verification(
        RUN,
        integration_state_id="state-aaa",
        spec_digest="spec-111",
        passed=False,
        checks=checks_v1,
        detail="initial red",
    )

    hit = ledger.get_integration_verification(RUN, integration_state_id="state-aaa", spec_digest="spec-111")
    assert hit is not None
    assert hit["run_id"] == RUN
    assert hit["integration_state_id"] == "state-aaa"
    assert hit["spec_digest"] == "spec-111"
    assert bool(hit["passed"]) is False
    assert hit["detail"] == "initial red"
    assert _extract_checks(hit) == checks_v1

    # Strict triple-key matching: any differing component returns None.
    assert ledger.get_integration_verification(RUN, integration_state_id="state-aaa", spec_digest="spec-222") is None
    assert ledger.get_integration_verification(RUN, integration_state_id="state-bbb", spec_digest="spec-111") is None
    assert (
        ledger.get_integration_verification("r-other", integration_state_id="state-aaa", spec_digest="spec-111") is None
    )

    # Re-recording the exact same triple upserts cleanly in place (no duplicate row).
    ledger.record_integration_verification(
        RUN,
        integration_state_id="state-aaa",
        spec_digest="spec-111",
        passed=True,
        checks=checks_v2,
        detail="repaired green",
    )
    upserted = ledger.get_integration_verification(RUN, integration_state_id="state-aaa", spec_digest="spec-111")
    assert upserted is not None
    assert bool(upserted["passed"]) is True
    assert upserted["detail"] == "repaired green"
    assert _extract_checks(upserted) == checks_v2
    assert len(ledger.list_integration_verifications(RUN)) == 1

    # Recording a different spec_digest under the same (run_id, integration_state_id) stores a distinct record.
    ledger.record_integration_verification(
        RUN,
        integration_state_id="state-aaa",
        spec_digest="spec-222",
        passed=False,
        checks=checks_v1,
        detail="new spec red",
    )
    assert len(ledger.list_integration_verifications(RUN)) == 2
    rec_111 = ledger.get_integration_verification(RUN, integration_state_id="state-aaa", spec_digest="spec-111")
    rec_222 = ledger.get_integration_verification(RUN, integration_state_id="state-aaa", spec_digest="spec-222")
    assert rec_111 is not None and bool(rec_111["passed"]) is True
    assert rec_222 is not None and bool(rec_222["passed"]) is False


def test_ac2_1_5_finding_patterns_true_event_idempotency_and_min_occurrences(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "patterns.db")
    repo = tmp_path / "repo"
    other_repo = tmp_path / "other_repo"
    repo.mkdir()
    other_repo.mkdir()

    first = ledger.record_finding_pattern(
        str(repo),
        pattern_key="missing-utf8-encoding",
        event_key="r1:t1:a1:f1",
        category="correctness",
        severity="high",
        summary="Always specify encoding='utf-8' on text I/O",
        suggested_check="ruff check --select PLW1514",
        run_id="r1",
    )
    assert int(first["occurrences"]) == 1
    assert first["pattern_key"] == "missing-utf8-encoding"

    # Re-recording the exact SAME event_key (even via unnormalized path spelling) keeps occurrences == 1!
    dup = ledger.record_finding_pattern(
        str(repo / "."),
        pattern_key="missing-utf8-encoding",
        event_key="r1:t1:a1:f1",
        category="correctness",
        severity="high",
        summary="Always specify encoding='utf-8' on text I/O",
        suggested_check="ruff check --select PLW1514",
        run_id="r1",
    )
    assert int(dup["occurrences"]) == 1
    assert ledger.list_finding_patterns(str(repo), min_occurrences=2) == []

    # Second distinct event_key increments occurrences to 2.
    second = ledger.record_finding_pattern(
        str(repo),
        pattern_key="missing-utf8-encoding",
        event_key="r2:t2:a1:f1",
        category="correctness",
        severity="high",
        summary="Always specify encoding='utf-8' on text I/O",
        suggested_check="ruff check --select PLW1514",
        run_id="r2",
    )
    assert int(second["occurrences"]) == 2

    # Another pattern with only 1 occurrence is filtered out by min_occurrences=2.
    ledger.record_finding_pattern(
        str(repo),
        pattern_key="one-off-nit",
        event_key="r2:t3:a1:f1",
        category="style",
        severity="low",
        summary="Single occurrence",
        run_id="r2",
    )

    recurring = ledger.list_finding_patterns(str(repo), min_occurrences=2)
    assert [p["pattern_key"] for p in recurring] == ["missing-utf8-encoding"]
    assert int(recurring[0]["occurrences"]) == 2

    all_pats = ledger.list_finding_patterns(str(repo), min_occurrences=1)
    assert {p["pattern_key"] for p in all_pats} == {"missing-utf8-encoding", "one-off-nit"}
    assert ledger.list_finding_patterns(str(other_repo), min_occurrences=1) == []


def test_ac2_1_5_record_apply_override_persists_reason_and_audit(tmp_path: Path) -> None:
    db = tmp_path / "apply_override.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()
    ledger.ensure_run(RUN, str(repo))

    before = ledger.get_run(RUN)
    assert before is not None
    assert before["apply_override_reason"] == ""

    reason = "Emergency hotfix approved by on-call lead"
    ledger.record_apply_override(RUN, reason=reason, detail="reviewer temporarily offline")

    after = ledger.get_run(RUN)
    assert after is not None
    assert after["apply_override_reason"] == reason

    # An audit row referencing the override must be appended (in `decisions` or `integration_log`).
    decision_rows = _sql_rows(db, "SELECT * FROM decisions WHERE run_id = ?", (RUN,))
    integration_rows = _sql_rows(db, "SELECT * FROM integration_log WHERE run_id = ?", (RUN,))
    audit_rows = decision_rows + integration_rows
    assert audit_rows, "record_apply_override must append an audit row"
    assert any(reason in json.dumps(row, ensure_ascii=False) for row in audit_rows)
