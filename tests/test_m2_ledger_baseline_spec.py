"""M2 Wave 1 foundation spec: timeout salvage, author attribution, verification CAS and baseline routing.

Covers the locked interfaces consumed by the parallel Wave 2 slices:

* new ``TaskBrief`` / ``ObservedReport`` fields and defaults;
* fresh + legacy ``integration_verifications`` schema migration on the dual
  ``(run_id, integration_state_id, spec_digest, verification_level)`` key;
* ``bump_integration_verify_gen`` / ``get_integration_verify_gen`` plus ``expected_gen`` CAS;
* ``extract_task_author_families`` and ``tasks.author_families_json`` persistence across
  prepare / attempt commit / native submit / reroute handoff modes;
* ``_assert_accept_evidence`` salvaged-timeout exception with every other evidence gate intact;
* ``filter_prespawn_baseline_checks`` implicit-mode routing through ``resolve_check_mode``.
"""

from __future__ import annotations

import json
import os
import sqlite3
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
from oh_bros.quality.baseline import filter_prespawn_baseline_checks
from oh_bros.storage import sqlite_ledger
from oh_bros.storage.sqlite_ledger import (
    ConflictError,
    Ledger,
    extract_task_author_families,
)

RUN = "r-m2-wave1"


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


def _unique_index_columns(db: Path, table: str) -> list[list[str]]:
    conn = sqlite3.connect(str(db))
    try:
        found: list[list[str]] = []
        for index in conn.execute(f"PRAGMA index_list({table})").fetchall():
            if not int(index[2]):
                continue
            cols = [str(row[2]) for row in conn.execute(f"PRAGMA index_info({index[1]})").fetchall()]
            found.append(cols)
        return found
    finally:
        conn.close()


def _make_ac(ac_id: str, *, check: str | None = None, mode: str | None = None) -> AcceptanceCriterion:
    payload: dict[str, Any] = {"id": ac_id, "text": "criterion", "check": check}
    if mode is not None:
        payload["mode"] = mode
    return AcceptanceCriterion.model_validate(payload)


def _make_brief(
    request_id: str,
    *,
    access: AccessMode = AccessMode.WRITE,
    write_scope: list[str] | None = None,
    carried_author_families: list[str] | None = None,
    handoff_mode: str = "clean_base",
    acceptance_criteria: list[AcceptanceCriterion] | None = None,
) -> TaskBrief:
    return TaskBrief(
        role=TaskRole.IMPLEMENT,
        goal=f"goal {request_id}",
        access=access,
        write_scope=write_scope if write_scope is not None else (["src/a.py"] if access == AccessMode.WRITE else []),
        carried_author_families=list(carried_author_families or []),
        handoff_mode=handoff_mode,
        acceptance_criteria=list(acceptance_criteria or []),
    )


def _prep(
    ledger: Ledger,
    repo: Path,
    request_id: str,
    *,
    access: AccessMode = AccessMode.WRITE,
    write_scope: list[str] | None = None,
    carried_author_families: list[str] | None = None,
    handoff_mode: str = "clean_base",
    acceptance_criteria: list[AcceptanceCriterion] | None = None,
    agent_id: str = "codex",
    family: str = "openai",
) -> dict[str, Any]:
    brief = _make_brief(
        request_id,
        access=access,
        write_scope=write_scope,
        carried_author_families=carried_author_families,
        handoff_mode=handoff_mode,
        acceptance_criteria=acceptance_criteria,
    )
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


def _author_families(ledger: Ledger, task_id: str) -> list[str]:
    return list(json.loads(str(_task(ledger, task_id)["author_families_json"])))


def _check(
    check_id: str = "spec-unit",
    *,
    cmd: str = "pytest -q",
    exit_code: int = 0,
    passed: bool = True,
) -> VerificationCheckResult:
    return VerificationCheckResult(id=check_id, cmd=cmd, exit_code=exit_code, passed=passed)


def _observed(
    *,
    family: str = "openai",
    author_families: list[str] | None = None,
    salvaged_from_timeout: bool = False,
    failure_kind: FailureKind = FailureKind.NONE,
    checks: list[VerificationCheckResult] | None = None,
    **extra: Any,
) -> ObservedReport:
    return ObservedReport(
        agent_id="codex",
        family=family,
        cwd=".",
        exit_code=0,
        duration_s=0.2,
        failure_kind=failure_kind,
        author_families=list(author_families or []),
        salvaged_from_timeout=salvaged_from_timeout,
        checks=list(checks or []),
        **extra,
    )


def _commit(
    ledger: Ledger,
    task_id: str,
    *,
    state: TaskState = TaskState.SUCCEEDED,
    observed: ObservedReport | None = None,
) -> TaskExecutionResult:
    attempt, slot = ledger.claim_task_attempt(task_id=task_id, account_key="acct-default", pid=os.getpid())
    result = TaskExecutionResult(
        run_id=RUN,
        task_id=task_id,
        attempt=attempt,
        state=state,
        claimed=ClaimedReport(status="done", summary="ok"),
        observed=observed or _observed(),
    )
    assert ledger.commit_attempt_result(result=result, slot_id=slot) is True
    return result


def _decide(ledger: Ledger, task_id: str, decision: DecisionKind, **kwargs: Any) -> dict[str, Any]:
    return ledger.record_decision(
        run_id=RUN,
        task_id=task_id,
        expected_revision=int(_task(ledger, task_id)["revision"]),
        decision=decision,
        **kwargs,
    )


# ── Contracts ───────────────────────────────────────────────────────────────


def test_task_brief_and_observed_report_new_fields_and_defaults() -> None:
    brief = TaskBrief(goal="g")
    assert brief.salvage_on_timeout is True
    assert brief.carried_author_families == []

    explicit_brief = TaskBrief(
        goal="g",
        salvage_on_timeout=False,
        carried_author_families=["OpenAI", "Anthropic"],
    )
    assert explicit_brief.salvage_on_timeout is False
    assert explicit_brief.carried_author_families == ["OpenAI", "Anthropic"]

    observed = _observed()
    assert observed.salvaged_from_timeout is False
    assert observed.author_families == []

    explicit_observed = _observed(
        author_families=["OpenAI", "Anthropic"],
        salvaged_from_timeout=True,
        failure_kind=FailureKind.TIMEOUT,
    )
    assert explicit_observed.salvaged_from_timeout is True
    assert explicit_observed.author_families == ["OpenAI", "Anthropic"]
    assert explicit_observed.failure_kind == FailureKind.TIMEOUT


# ── integration_verifications schema + generation CAS ───────────────────────


def test_schema_version_stays_six_and_fresh_schema_has_wave1_columns(tmp_path: Path) -> None:
    assert sqlite_ledger.SCHEMA_VERSION == 6
    db = tmp_path / "fresh.db"
    Ledger(db)

    assert "integration_verify_gen" in _sql_columns(db, "runs")
    assert "author_families_json" in _sql_columns(db, "tasks")
    assert "verification_level" in _sql_columns(db, "integration_verifications")
    assert [
        "run_id",
        "integration_state_id",
        "spec_digest",
        "verification_level",
    ] in _unique_index_columns(db, "integration_verifications")


def _make_legacy_db(db: Path, *, with_level: bool) -> None:
    level_column = "verification_level TEXT NOT NULL DEFAULT 'full',\n    " if with_level else ""
    conn = sqlite3.connect(str(db))
    try:
        conn.executescript(
            f"""
            CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            INSERT INTO schema_meta(key, value) VALUES ('version', '6');
            CREATE TABLE integration_verifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL,
                integration_state_id TEXT NOT NULL, spec_digest TEXT NOT NULL DEFAULT '',
                passed INTEGER NOT NULL, checks_json TEXT NOT NULL DEFAULT '[]',
                detail TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL,
                {level_column}UNIQUE(run_id, integration_state_id, spec_digest)
            );
            CREATE INDEX idx_int_verif_run_state
                ON integration_verifications(run_id, integration_state_id, spec_digest);
            """
        )
        if with_level:
            conn.execute(
                """INSERT INTO integration_verifications(
                       run_id, integration_state_id, spec_digest, passed, checks_json, detail, created_at,
                       verification_level
                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (RUN, "state-legacy", "spec-legacy", 1, "[]", "legacy", "2025-01-01T00:00:00+00:00", "incremental"),
            )
        else:
            conn.execute(
                """INSERT INTO integration_verifications(
                       run_id, integration_state_id, spec_digest, passed, checks_json, detail, created_at
                   ) VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (RUN, "state-legacy", "spec-legacy", 1, "[]", "legacy", "2025-01-01T00:00:00+00:00"),
            )
        conn.commit()
    finally:
        conn.close()


@pytest.mark.parametrize("with_level", [False, True], ids=["pre_level_table", "level_but_old_unique"])
def test_legacy_integration_verifications_table_is_rebuilt(tmp_path: Path, with_level: bool) -> None:
    db = tmp_path / f"legacy_{with_level}.db"
    _make_legacy_db(db, with_level=with_level)

    ledger = Ledger(db)
    columns = _sql_columns(db, "integration_verifications")
    assert "verification_level" in columns
    assert [
        "run_id",
        "integration_state_id",
        "spec_digest",
        "verification_level",
    ] in _unique_index_columns(db, "integration_verifications")

    rows = _sql_rows(db, "SELECT * FROM integration_verifications")
    assert len(rows) == 1
    preserved_level = "incremental" if with_level else "full"
    assert rows[0]["verification_level"] == preserved_level
    assert rows[0]["detail"] == "legacy"
    assert rows[0]["spec_digest"] == "spec-legacy"

    repo = tmp_path / "repo"
    repo.mkdir()
    ledger.ensure_run(RUN, str(repo))
    other_level = "full" if preserved_level == "incremental" else "incremental"
    assert (
        ledger.record_integration_verification(
            RUN,
            integration_state_id="state-legacy",
            spec_digest="spec-legacy",
            passed=False,
            checks=[],
            detail="second level",
            verification_level=other_level,
        )
        is True
    )
    full_or_inc = ledger.get_integration_verification(
        RUN, integration_state_id="state-legacy", spec_digest="spec-legacy", verification_level=preserved_level
    )
    assert full_or_inc is not None and full_or_inc["detail"] == "legacy"
    other = ledger.get_integration_verification(
        RUN, integration_state_id="state-legacy", spec_digest="spec-legacy", verification_level=other_level
    )
    assert other is not None and other["detail"] == "second level"
    assert len(ledger.list_integration_verifications(RUN)) == 2

    # Re-opening an already-migrated DB is a no-op and never duplicates rows.
    Ledger(db)
    assert len(_sql_rows(db, "SELECT * FROM integration_verifications")) == 2


def test_generation_bump_and_expected_gen_cas(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "cas.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    ledger.ensure_run(RUN, str(repo))

    assert ledger.get_integration_verify_gen(RUN) == 0
    assert ledger.bump_integration_verify_gen(RUN) == 1
    assert ledger.bump_integration_verify_gen(RUN) == 2
    assert ledger.get_integration_verify_gen(RUN) == 2

    with pytest.raises(KeyError):
        ledger.bump_integration_verify_gen("r-missing")
    with pytest.raises(KeyError):
        ledger.get_integration_verify_gen("r-missing")

    # Current generation accepts the write.
    assert (
        ledger.record_integration_verification(
            RUN,
            integration_state_id="state-1",
            spec_digest="spec-1",
            passed=True,
            checks=[{"id": "spec-unit", "passed": True}],
            expected_gen=2,
        )
        is True
    )
    # A newer bump makes the captured generation stale: no write, no overwrite.
    assert ledger.bump_integration_verify_gen(RUN) == 3
    assert (
        ledger.record_integration_verification(
            RUN,
            integration_state_id="state-1",
            spec_digest="spec-1",
            passed=False,
            checks=[],
            expected_gen=2,
        )
        is False
    )
    current = ledger.get_integration_verification(
        RUN, integration_state_id="state-1", spec_digest="spec-1"
    )
    assert current is not None and bool(current["passed"]) is True

    # Full and incremental proofs coexist on the same triple.
    assert (
        ledger.record_integration_verification(
            RUN,
            integration_state_id="state-1",
            spec_digest="spec-1",
            passed=False,
            checks=[],
            verification_level="incremental",
            expected_gen=3,
        )
        is True
    )
    full = ledger.get_integration_verification(
        RUN, integration_state_id="state-1", spec_digest="spec-1", verification_level="full"
    )
    incremental = ledger.get_integration_verification(
        RUN, integration_state_id="state-1", spec_digest="spec-1", verification_level="incremental"
    )
    assert full is not None and bool(full["passed"]) is True
    assert incremental is not None and bool(incremental["passed"]) is False

    for invalid in ("partial", "", "FULL"):
        with pytest.raises(ValueError):
            ledger.record_integration_verification(
                RUN,
                integration_state_id="state-1",
                spec_digest="spec-1",
                passed=True,
                checks=[],
                verification_level=invalid,
            )
        with pytest.raises(ValueError):
            ledger.get_integration_verification(
                RUN, integration_state_id="state-1", spec_digest="spec-1", verification_level=invalid
            )


# ── Author-family attribution ───────────────────────────────────────────────


def test_extract_task_author_families_unions_every_source() -> None:
    brief = TaskBrief(goal="g", carried_author_families=["Anthropic", "  OpenAI  ", ""])
    result = TaskExecutionResult(
        run_id=RUN,
        task_id="t-synthetic",
        attempt=1,
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done"),
        observed=_observed(family="Qwen", author_families=["DeepSeek", "openai"]),
    )
    task_row = {
        "family": "OpenAI",
        "brief_json": brief.model_dump_json(),
        "author_families_json": json.dumps(["Google", "", "ANTHROPIC"]),
        "result_json": result.model_dump_json(),
    }
    assert extract_task_author_families(task_row) == [
        "anthropic",
        "deepseek",
        "google",
        "openai",
        "qwen",
    ]

    # Malformed persisted JSON never raises and still harvests the other sources.
    broken = dict(task_row, author_families_json="{not-json", result_json="not-json")
    assert extract_task_author_families(broken) == ["anthropic", "openai"]


def test_prepare_task_persists_author_families_for_write_and_read_only(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "prepare.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    write_row = _prep(
        ledger,
        repo,
        "write-task",
        access=AccessMode.WRITE,
        carried_author_families=["Anthropic", "  OPENAI "],
        family="openai",
    )
    assert _author_families(ledger, str(write_row["task_id"])) == ["anthropic", "openai"]

    read_row = _prep(
        ledger,
        repo,
        "read-task",
        access=AccessMode.READ_ONLY,
        write_scope=[],
        carried_author_families=["Google"],
        family="openai",
    )
    assert _author_families(ledger, str(read_row["task_id"])) == ["google"]
    assert extract_task_author_families(_task(ledger, str(read_row["task_id"]))) == ["google", "openai"]


def test_complete_attempt_merges_persisted_carried_and_observed_families(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "complete.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    row = _prep(ledger, repo, "complete-task", carried_author_families=["Anthropic"], family="openai")
    task_id = str(row["task_id"])
    _commit(ledger, task_id, observed=_observed(family="Meta", author_families=["Qwen", "anthropic"]))

    assert _author_families(ledger, task_id) == ["anthropic", "meta", "openai", "qwen"]
    assert extract_task_author_families(_task(ledger, task_id)) == [
        "anthropic",
        "meta",
        "openai",
        "qwen",
    ]


def test_submit_native_result_merges_persisted_carried_and_observed_families(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "native.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    row = _prep(
        ledger,
        repo,
        "native-task",
        access=AccessMode.READ_ONLY,
        write_scope=[],
        carried_author_families=["Anthropic"],
        family="openai",
        agent_id="native:self",
    )
    task_id = str(row["task_id"])
    result = TaskExecutionResult(
        run_id=RUN,
        task_id=task_id,
        attempt=1,
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done"),
        observed=_observed(family="DeepSeek", author_families=["Mistral"]).model_copy(update={"agent_id": "native:self"}),
    )
    stored = ledger.submit_native_result(result, lease_token=row["lease_token"])
    assert _author_families(ledger, str(stored["task_id"])) == [
        "anthropic",
        "deepseek",
        "mistral",
        "openai",
    ]


def test_reroute_carry_diff_preserves_previous_authors(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "carry.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    row = _prep(ledger, repo, "carry-task", carried_author_families=["Anthropic"], family="openai")
    task_id = str(row["task_id"])
    new_brief = _make_brief(
        "carry-task",
        access=AccessMode.WRITE,
        carried_author_families=["Google"],
        handoff_mode="carry_diff",
    )
    updated = _decide(
        ledger,
        task_id,
        DecisionKind.REROUTE,
        new_brief=new_brief,
        new_family="DeepSeek",
    )
    assert updated["state"] == TaskState.PREPARED.value
    assert _author_families(ledger, task_id) == ["anthropic", "deepseek", "google", "openai"]


def test_reroute_clean_base_recomputes_authors(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "clean.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    row = _prep(ledger, repo, "clean-task", carried_author_families=["Anthropic"], family="openai")
    task_id = str(row["task_id"])
    new_brief = _make_brief(
        "clean-task",
        access=AccessMode.WRITE,
        carried_author_families=["Google"],
        handoff_mode="clean_base",
    )
    _decide(
        ledger,
        task_id,
        DecisionKind.REROUTE,
        new_brief=new_brief,
        new_family="DeepSeek",
    )
    assert _author_families(ledger, task_id) == ["deepseek", "google"]

    read_row = _prep(
        ledger,
        repo,
        "clean-read-task",
        access=AccessMode.READ_ONLY,
        write_scope=[],
        carried_author_families=["Mistral"],
        family="openai",
    )
    read_task_id = str(read_row["task_id"])
    read_brief = _make_brief(
        "clean-read-task",
        access=AccessMode.READ_ONLY,
        write_scope=[],
        carried_author_families=["Google"],
        handoff_mode="clean_base",
    )
    _decide(
        ledger,
        read_task_id,
        DecisionKind.REROUTE,
        new_brief=read_brief,
        new_family="DeepSeek",
    )
    # A read-only clean_base reroute records carried authors only (no new author family).
    assert _author_families(ledger, read_task_id) == ["google"]


# ── Salvaged timeout accept gate ────────────────────────────────────────────


def _salvaged_needs_decision_task(
    ledger: Ledger,
    repo: Path,
    request_id: str,
    *,
    salvaged: bool = True,
    failure_kind: FailureKind = FailureKind.TIMEOUT,
    checks: list[VerificationCheckResult] | None = None,
    **observed_extra: Any,
) -> str:
    row = _prep(
        ledger,
        repo,
        request_id,
        acceptance_criteria=[_make_ac("spec-unit", check="pytest -q")],
    )
    task_id = str(row["task_id"])
    _commit(
        ledger,
        task_id,
        state=TaskState.NEEDS_DECISION,
        observed=_observed(
            salvaged_from_timeout=salvaged,
            failure_kind=failure_kind,
            checks=checks if checks is not None else [_check()],
            **observed_extra,
        ),
    )
    assert _task(ledger, task_id)["state"] == TaskState.NEEDS_DECISION.value
    return task_id


def test_accept_allows_salvaged_timeout_needs_decision_with_green_checks(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "salvage.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    task_id = _salvaged_needs_decision_task(ledger, repo, "salvage-ok")
    accepted = _decide(ledger, task_id, DecisionKind.ACCEPT)
    assert accepted["state"] == TaskState.ACCEPTED.value


def test_accept_still_blocks_non_salvaged_needs_decision(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "no-salvage.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    task_id = _salvaged_needs_decision_task(ledger, repo, "salvage-off", salvaged=False)
    with pytest.raises(ConflictError, match="needs_decision"):
        _decide(ledger, task_id, DecisionKind.ACCEPT)


def test_accept_still_blocks_salvaged_non_timeout_failure(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "crash.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    task_id = _salvaged_needs_decision_task(
        ledger,
        repo,
        "salvage-crash",
        failure_kind=FailureKind.CRASH,
    )
    with pytest.raises(ConflictError, match="needs_decision"):
        _decide(ledger, task_id, DecisionKind.ACCEPT)


def test_accept_still_blocks_tampered_salvaged_task(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "tampered.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    task_id = _salvaged_needs_decision_task(
        ledger,
        repo,
        "salvage-tampered",
        test_tampering_detected=True,
    )
    with pytest.raises(ConflictError, match="test_tampering_detected"):
        _decide(ledger, task_id, DecisionKind.ACCEPT)


def test_accept_still_blocks_failing_check_salvaged_task(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "red.db")
    repo = tmp_path / "repo"
    repo.mkdir()

    task_id = _salvaged_needs_decision_task(
        ledger,
        repo,
        "salvage-red",
        checks=[_check(exit_code=1, passed=True)],
    )
    with pytest.raises(ConflictError, match="failed_checks"):
        _decide(ledger, task_id, DecisionKind.ACCEPT)


# ── Baseline prespawn routing ───────────────────────────────────────────────


def test_filter_prespawn_baseline_checks_resolves_implicit_modes() -> None:
    implicit_spec = _make_ac("spec-implicit")
    implicit_legacy = _make_ac("legacy-implicit")
    explicit_nr_spec = _make_ac("spec-explicit", mode="no_regression")
    explicit_r2g = _make_ac("fix-check", mode="red_to_green")
    explicit_mp_legacy = _make_ac("legacy-explicit", mode="must_pass")
    unknown_mode = AcceptanceCriterion.model_construct(
        id="future-check", text="future", check="pytest -q", mode="future_mode", kind=None
    )

    prespawn, cache_only = filter_prespawn_baseline_checks(
        [
            implicit_spec,
            implicit_legacy,
            explicit_nr_spec,
            explicit_r2g,
            explicit_mp_legacy,
            unknown_mode,
        ]
    )

    prespawn_ids = [ac.id for ac in prespawn]
    cache_only_ids = [ac.id for ac in cache_only]
    assert cache_only_ids == ["spec-implicit", "legacy-explicit"]
    assert prespawn_ids == ["legacy-implicit", "spec-explicit", "fix-check", "future-check"]
