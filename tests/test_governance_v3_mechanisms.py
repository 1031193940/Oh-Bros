"""v3.0 governance mechanisms: NEEDS_DECISION, ACCEPT evidence gate, max_continues cap, same-root-cause breaker,
review_pending indicator, failure signatures, spec digest and the schema v3 -> v4 migration."""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from oh_bros import mcp_server
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    ClaimedReport,
    DecisionKind,
    FailureKind,
    ObservedReport,
    TaskBrief,
    TaskExecutionResult,
    TaskState,
    VerificationCheckResult,
)
from oh_bros.paths import resolve_paths
from oh_bros.quality.blind_review import build_blind_review_pack, compute_spec_digest
from oh_bros.runner import _build_digest, compute_failure_signature, execute_task
from oh_bros.storage import sqlite_ledger
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger

RUN = "r-gov"


# ── Helpers ─────────────────────────────────────────────────────────────────


def _init_git_repo(repo: Path) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    for args in (
        ["init"],
        ["config", "user.name", "Test User"],
        ["config", "user.email", "test@local"],
        ["config", "core.autocrlf", "false"],
    ):
        subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True)
    (repo / "src").mkdir(exist_ok=True)
    (repo / "src" / "math_mod.py").write_text("def add(a, b):\n    return a - b\n", encoding="utf-8")
    (repo / "src" / "other.py").write_text("VAL = 1\n", encoding="utf-8")
    (repo / ".oh-bros.yaml").write_text("version: 1\nhydration:\n  mode: none\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)
    return subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()


def _env(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(tmp_path / "wt"))
    monkeypatch.delenv("OH_BROS_DEPTH", raising=False)


def _add_mock_agent(tmp_path: Path, script: Path, agent_id: str, family: str) -> None:
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    custom = cfg_dir / "custom_agents.yaml"
    existing = custom.read_text(encoding="utf-8") if custom.exists() else "agents:\n"
    esc = lambda p: str(p).replace("\\", "\\\\")  # noqa: E731
    custom.write_text(
        existing
        + f"  {agent_id}:\n"
        f"    display_name: {agent_id}\n"
        f"    vendor: {family}\n"
        f"    family: {family}\n"
        f'    command: "{esc(sys.executable)}"\n'
        f'    args: ["{esc(script)}"]\n'
        "    capabilities: [code_read, code_write]\n",
        encoding="utf-8",
    )


def _ledger() -> Ledger:
    return Ledger(resolve_paths().db_path)


def _status(run_id: str) -> dict:
    raw = mcp_server.oh_bros_status(run_id)
    assert len(raw.encode("utf-8")) <= 4096
    return json.loads(raw)


def _task_entry(run_id: str, task_id: str) -> dict:
    return next(t for t in _status(run_id)["tasks"] if t["id"] == task_id)


def _rev(task_id: str) -> int:
    return int(_ledger().get_task(task_id)["revision"])


def _prep(
    ledger: Ledger, tmp_path: Path, request_id: str, *, write_scope: list[str] | None = None, agent_id: str = "mock-x"
) -> str:
    brief = TaskBrief(
        goal=f"goal {request_id}",
        access=AccessMode.WRITE if write_scope else AccessMode.READ_ONLY,
        write_scope=write_scope or [],
    )
    row, _ = ledger.prepare_task(
        run_id=RUN, request_id=request_id, project_root=str(tmp_path), brief=brief,
        agent_id=agent_id, family="fam_x", model=None, effort=None,
    )
    return str(row["task_id"])


def _attempt(
    ledger: Ledger,
    task_id: str,
    state: TaskState,
    *,
    sig: str = "",
    kind: FailureKind = FailureKind.NONE,
    claimed_status: str = "done",
    **obs_fields,
) -> TaskExecutionResult:
    attempt, slot = ledger.claim_task_attempt(task_id=task_id, account_key="acct", pid=os.getpid())
    res = TaskExecutionResult(
        run_id=RUN,
        task_id=task_id,
        attempt=attempt,
        state=state,
        claimed=ClaimedReport(status=claimed_status, summary="s"),
        observed=ObservedReport(
            agent_id="mock-x", family="fam_x", cwd=".", exit_code=0, duration_s=0.1,
            failure_kind=kind, failure_signature=sig, **obs_fields,
        ),
    )
    assert ledger.commit_attempt_result(result=res, slot_id=slot)
    return res


def _decide(ledger: Ledger, task_id: str, decision: DecisionKind, **kw) -> dict:
    return ledger.record_decision(
        run_id=RUN, task_id=task_id, expected_revision=int(ledger.get_task(task_id)["revision"]),
        decision=decision, **kw,
    )


def _decisions(ledger: Ledger, task_id: str) -> list[dict]:
    conn = sqlite3.connect(str(ledger.db_path))
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute("SELECT * FROM decisions WHERE task_id = ? ORDER BY id", (task_id,))]
    finally:
        conn.close()


# ── 1. Schema v3 -> v4 migration ────────────────────────────────────────────


def test_schema_v3_to_v7_migration_is_idempotent_and_preserves_rows(tmp_path: Path) -> None:
    db = tmp_path / "legacy.db"
    conn = sqlite3.connect(str(db))
    conn.executescript(sqlite_ledger.SCHEMA_SQL)
    for table, column, col_def in sqlite_ledger._COLUMN_MIGRATIONS:
        if column == "last_failure_sig":  # First v4 column. Only replay the v2/v3 migrations.
            break
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {col_def}")
    conn.execute("INSERT INTO schema_meta(key, value) VALUES ('version', '3')")
    conn.execute(
        "INSERT INTO runs(run_id, project_root, objective, status, created_at, updated_at, norm_project_root) "
        "VALUES ('r-old', ?, 'legacy', 'active', 'now', 'now', ?)",
        (str(tmp_path), str(tmp_path)),
    )
    conn.execute(
        "INSERT INTO tasks(task_id, run_id, request_id, role, agent_id, family, state, revision, attempt, brief_json, "
        "created_at, updated_at) VALUES ('t-old', 'r-old', 'q', 'implement', 'mock-x', 'fam_x', 'failed', 7, 3, ?, "
        "'now', 'now')",
        (TaskBrief(goal="legacy").model_dump_json(),),
    )
    conn.execute(
        "INSERT INTO decisions(run_id, task_id, revision, decision, feedback, created_at) "
        "VALUES ('r-old', 't-old', 7, 'continue', 'old feedback', 'now')"
    )
    conn.commit()
    conn.close()

    for _ in range(2):  # second open must be a clean no-op
        ledger = Ledger(db)
        conn = sqlite3.connect(str(db))
        conn.row_factory = sqlite3.Row
        try:
            assert conn.execute("SELECT value FROM schema_meta WHERE key='version'").fetchone()[0] == "7"
            task_cols = {r["name"] for r in conn.execute("PRAGMA table_info(tasks)")}
            dec_cols = {r["name"] for r in conn.execute("PRAGMA table_info(decisions)")}
            dec = dict(conn.execute("SELECT * FROM decisions WHERE task_id='t-old'").fetchone())
        finally:
            conn.close()
        assert {"last_failure_sig", "failure_streak", "last_counted_attempt", "continue_count"} <= task_cols
        assert {"failure_sig", "override_reason"} <= dec_cols
        row = ledger.get_task("t-old")
        assert (row["state"], row["revision"], row["attempt"]) == ("failed", 7, 3)
        assert (row["last_failure_sig"], row["failure_streak"], row["last_counted_attempt"], row["continue_count"]) == (
            "", 0, 0, 0,
        )
        assert (dec["feedback"], dec["failure_sig"], dec["override_reason"]) == ("old feedback", "", "")
    assert sqlite_ledger.SCHEMA_VERSION == 7


# ── 2. NEEDS_DECISION ───────────────────────────────────────────────────────


def test_cli_needs_decision_keeps_scope_blocks_accept_and_exec_then_resumes_after_continue(
    tmp_path: Path, monkeypatch
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    _env(tmp_path, monkeypatch)
    counter = tmp_path / "counter.txt"
    worker = tmp_path / "asker.py"
    worker.write_text(
        "import pathlib\n"
        f"c = pathlib.Path(r'{counter}')\n"
        "n = int(c.read_text()) if c.exists() else 0\n"
        "c.write_text(str(n + 1))\n"
        "pathlib.Path('src/math_mod.py').write_text('def add(a, b):\\n    return a + b\\n', encoding='utf-8')\n"
        "if n == 0:\n"
        "    print('## Status\\nneeds_decision\\n## Summary\\nNeed a call on the API shape\\n'\n"
        "          '## Open Questions\\n- Keep the old signature or break it?')\n"
        "else:\n"
        "    print('## Status\\ndone\\n## Summary\\nApplied option A')\n",
        encoding="utf-8",
    )
    _add_mock_agent(tmp_path, worker, "mock-a", "fam_a")

    prep = json.loads(
        mcp_server.oh_bros_prepare(
            run_id=RUN, request_id="nd-1", project_root=str(repo), goal="Fix add",
            risk="low", access="write", agent="mock-a", write_scope=["src/math_mod.py"],
        )
    )
    assert prep["ok"] is True, prep
    tid = prep["task_id"]

    res = execute_task(tid)
    assert res.state == TaskState.NEEDS_DECISION
    assert res.observed.failure_kind == FailureKind.NONE
    assert res.observed.failure_signature == ""
    assert "cs=needs_decision" in res.digest and len(res.digest.encode("utf-8")) <= 512

    ledger = _ledger()
    row = ledger.get_task(tid)
    assert row["state"] == "needs_decision"
    conn = sqlite3.connect(str(ledger.db_path))
    try:
        assert conn.execute("SELECT COUNT(*) FROM leases WHERE task_id = ?", (tid,)).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM scope_leases WHERE task_id = ?", (tid,)).fetchone()[0] >= 1
    finally:
        conn.close()
    assert tid in {t["task_id"] for t in ledger.list_pending_tasks(RUN)}

    # The kept write-scope lease still blocks an overlapping parallel writer.
    clash = json.loads(
        mcp_server.oh_bros_prepare(
            run_id=RUN, request_id="nd-2", project_root=str(repo), goal="Parallel edit",
            risk="low", access="write", agent="mock-a", write_scope=["src/"],
        )
    )
    assert clash["ok"] is False and clash["error"] == "write_scope_conflict"

    entry = _task_entry(RUN, tid)
    assert entry["cs"] == "needs_decision" and entry["state"] == "needs_decision"
    assert entry["open_questions"]

    # Direct accept is blocked; direct re-exec / claim / queue is blocked until a decision is recorded.
    blocked = json.loads(mcp_server.oh_bros_decide(RUN, tid, _rev(tid), "accept"))
    assert blocked["ok"] is False and "needs_decision" in blocked["error"]
    with pytest.raises(ConflictError, match="needs_decision"):
        execute_task(tid)
    with pytest.raises(ConflictError, match="needs_decision"):
        ledger.claim_task_attempt(task_id=tid, account_key="acct", pid=os.getpid())
    with pytest.raises(ConflictError, match="needs_decision"):
        ledger.enqueue_task_wait(task_id=tid, bucket_key="b", pid=os.getpid())
    with pytest.raises(ConflictError, match="needs_decision"):
        ledger.try_claim_queued_attempt(task_id=tid, bucket_key="b", pid=os.getpid())
    assert ledger.get_task(tid)["state"] == "needs_decision"

    cont = json.loads(mcp_server.oh_bros_decide(RUN, tid, _rev(tid), "continue", feedback="Keep the old signature."))
    assert cont["ok"] is True and cont["state"] == "prepared", cont
    assert ledger.get_continue_decision_feedback(RUN, tid, _rev(tid)) == "Keep the old signature."
    assert "Keep the old signature." not in ledger.get_task(tid)["brief_json"]

    res2 = execute_task(tid)
    assert res2.state == TaskState.SUCCEEDED and res2.attempt == 2
    assert "Keep the old signature." in Path(ledger.get_task(tid)["prompt_path"]).read_text(encoding="utf-8")
    assert "cs=" not in res2.digest
    acc = json.loads(mcp_server.oh_bros_decide(RUN, tid, _rev(tid), "accept"))
    assert acc["ok"] is True and acc["state"] == "accepted", acc


def test_native_report_submit_needs_decision_maps_to_needs_decision_state(tmp_path: Path, monkeypatch) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    _env(tmp_path, monkeypatch)
    prep = json.loads(
        mcp_server.oh_bros_prepare(
            run_id=RUN, request_id="nat-nd", project_root=str(repo), goal="Research the API",
            role="explore", access="read_only", agent="native:research",
        )
    )
    assert prep["ok"] is True, prep
    tid = prep["task_id"]
    sub = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id=RUN, task_id=tid,
            raw_report="## Status\nneeds_decision\n## Summary\nTwo viable designs\n## Open Questions\n- A or B?",
            lease_token=prep["lease_token"],
        )
    )
    assert sub["ok"] is True and sub["state"] == "needs_decision", sub
    assert "cs=needs_decision" in _ledger().get_task(tid)["digest"]
    assert _task_entry(RUN, tid)["cs"] == "needs_decision"

    blocked = json.loads(mcp_server.oh_bros_decide(RUN, tid, _rev(tid), "accept"))
    assert blocked["ok"] is False
    ok = json.loads(mcp_server.oh_bros_decide(RUN, tid, _rev(tid), "accept", override_reason="User picked design A"))
    assert ok["ok"] is True and ok["state"] == "accepted", ok
    [dec] = _decisions(_ledger(), tid)
    assert dec["override_reason"] == "User picked design A"
    assert "User picked design A" in dec["feedback"]


# ── 3. ACCEPT evidence hard gate ────────────────────────────────────────────


def test_accept_evidence_gate_blocks_non_green_evidence_and_allows_audited_override(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "gate.db")
    failing_check = VerificationCheckResult(id="unit", cmd="pytest", exit_code=1, passed=False)
    cases = {
        "failed": dict(state=TaskState.FAILED, kind=FailureKind.CRASH, sig="abc"),
        "interrupted": dict(state=TaskState.INTERRUPTED, kind=FailureKind.QUOTA_EXHAUSTED),
        "tampered": dict(state=TaskState.SUCCEEDED, test_tampering_detected=True),
        "red_check": dict(state=TaskState.SUCCEEDED, checks=[failing_check]),
        "head_moved": dict(state=TaskState.SUCCEEDED, head_moved=True),
        "needs_decision": dict(state=TaskState.NEEDS_DECISION, claimed_status="needs_decision"),
    }
    tids: dict[str, str] = {}
    for name, spec in cases.items():
        tid = _prep(ledger, tmp_path, name)
        _attempt(ledger, tid, **spec)
        tids[name] = tid
        with pytest.raises(ConflictError):
            _decide(ledger, tid, DecisionKind.ACCEPT)
        assert ledger.get_task(tid)["state"] == spec["state"].value

    # Worker self-reported `blocked` while observed green: needs explicit feedback (or override).
    blocked = _prep(ledger, tmp_path, "claimed_blocked")
    _attempt(ledger, blocked, TaskState.SUCCEEDED, claimed_status="blocked")
    with pytest.raises(ConflictError, match="needs_decision/blocked"):
        _decide(ledger, blocked, DecisionKind.ACCEPT)
    assert _decide(ledger, blocked, DecisionKind.ACCEPT, feedback="Blocker is out of scope; ok.")["state"] == "accepted"

    # Green evidence accepts without any override.
    green = _prep(ledger, tmp_path, "green")
    _attempt(ledger, green, TaskState.SUCCEEDED, checks=[failing_check.model_copy(update={"passed": True, "exit_code": 0})])
    assert _decide(ledger, green, DecisionKind.ACCEPT)["state"] == "accepted"

    # Prepared task with no work and no worktree stays non-acceptable.
    fresh = _prep(ledger, tmp_path, "fresh")
    with pytest.raises(ConflictError):
        _decide(ledger, fresh, DecisionKind.ACCEPT, override_reason="nothing to accept")

    # An explicit override_reason accepts and is recorded in the audit trail.
    for name in ("failed", "tampered", "red_check"):
        row = _decide(ledger, tids[name], DecisionKind.ACCEPT, override_reason=f"Known flaky: {name}")
        assert row["state"] == "accepted"
        dec = _decisions(ledger, tids[name])[-1]
        assert dec["decision"] == "accept"
        assert dec["override_reason"] == f"Known flaky: {name}"
        assert f"Known flaky: {name}" in dec["feedback"]
    assert _decisions(ledger, tids["failed"])[-1]["failure_sig"] == "abc"


# ── 4. max_continues = 2 ────────────────────────────────────────────────────


def test_max_continues_cap_override_and_reroute_reset(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "cont.db")
    tid = _prep(ledger, tmp_path, "c")
    _attempt(ledger, tid, TaskState.SUCCEEDED)

    assert _decide(ledger, tid, DecisionKind.CONTINUE, feedback="tweak 1")["continue_count"] == 1
    assert _decide(ledger, tid, DecisionKind.CONTINUE, feedback="tweak 2")["continue_count"] == 2
    rev_before = ledger.get_task(tid)["revision"]
    with pytest.raises(ConflictError, match="max_continues_reached"):
        _decide(ledger, tid, DecisionKind.CONTINUE, feedback="tweak 3")
    assert ledger.get_task(tid)["revision"] == rev_before  # rejected atomically

    row = _decide(ledger, tid, DecisionKind.CONTINUE, feedback="tweak 3", override_reason="One last nit")
    assert row["continue_count"] == 3
    assert _decisions(ledger, tid)[-1]["override_reason"] == "One last nit"

    assert _decide(ledger, tid, DecisionKind.REROUTE)["continue_count"] == 0
    assert _decide(ledger, tid, DecisionKind.CONTINUE)["continue_count"] == 1


# ── 5. Same-root-cause 2x circuit breaker ───────────────────────────────────


def test_compute_failure_signature_is_deterministic_and_ignores_infra() -> None:
    red = VerificationCheckResult(id="unit", cmd="pytest", exit_code=1, passed=False)
    green = VerificationCheckResult(id="lint", cmd="ruff", exit_code=0, passed=True)
    base = dict(
        checks=[], newly_failed_cases=[], test_tampering=False, scope_violations=[],
        revert_failures=[], reparse_violations=[], head_moved=False,
    )
    for kind in (
        FailureKind.TRANSIENT_ERROR, FailureKind.RATE_LIMITED, FailureKind.QUOTA_EXHAUSTED, FailureKind.AUTH_EXPIRED,
        FailureKind.LEASE_TIMEOUT, FailureKind.CANCELLED, FailureKind.UNINSTALLED,
    ):
        assert compute_failure_signature(failure_kind=kind, **{**base, "checks": [red]}) == ""
    assert compute_failure_signature(failure_kind=FailureKind.NONE, **{**base, "checks": [green]}) == ""
    # Auto-reverted scope violations alone are not a failure.
    assert compute_failure_signature(failure_kind=FailureKind.NONE, **{**base, "scope_violations": ["x.py"]}) == ""

    a = compute_failure_signature(
        failure_kind=FailureKind.NONE, **{**base, "checks": [green, red], "newly_failed_cases": ["t::b", "t::a"]}
    )
    b = compute_failure_signature(
        failure_kind=FailureKind.NONE, **{**base, "checks": [red, green], "newly_failed_cases": ["t::a", "t::b"]}
    )
    assert a == b and len(a) == 12 and int(a, 16) >= 0
    assert a != compute_failure_signature(failure_kind=FailureKind.NONE, **{**base, "checks": [red]})
    assert compute_failure_signature(failure_kind=FailureKind.CRASH, **base) != ""
    assert compute_failure_signature(failure_kind=FailureKind.NONE, **{**base, "test_tampering": True}) != ""
    assert compute_failure_signature(failure_kind=FailureKind.NONE, **{**base, "head_moved": True}) != ""


def test_failure_streak_counts_identical_signatures_once_and_never_on_infra(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "streak.db")
    tid = _prep(ledger, tmp_path, "s")

    def state() -> tuple[str, int]:
        row = ledger.get_task(tid)
        return row["last_failure_sig"], row["failure_streak"]

    first = _attempt(ledger, tid, TaskState.FAILED, sig="sigA", kind=FailureKind.CRASH)
    assert state() == ("sigA", 1)
    # Re-committing the SAME attempt never double counts.
    assert ledger.commit_attempt_result(result=first)
    assert state() == ("sigA", 1)
    # Infra / transient failures (empty signature) leave the streak untouched.
    for kind in (FailureKind.QUOTA_EXHAUSTED, FailureKind.RATE_LIMITED, FailureKind.LEASE_TIMEOUT):
        sig = compute_failure_signature(
            failure_kind=kind, checks=[], newly_failed_cases=[], test_tampering=False, scope_violations=[],
            revert_failures=[], reparse_violations=[], head_moved=False,
        )
        assert sig == ""
        _attempt(ledger, tid, TaskState.INTERRUPTED, sig=sig, kind=kind)
        assert state() == ("sigA", 1)
    _attempt(ledger, tid, TaskState.FAILED, sig="sigB", kind=FailureKind.CRASH)
    assert state() == ("sigB", 1)
    _attempt(ledger, tid, TaskState.FAILED, sig="sigB", kind=FailureKind.CRASH)
    assert state() == ("sigB", 2)

    with pytest.raises(ConflictError, match="same_root_cause_x2"):
        _decide(ledger, tid, DecisionKind.CONTINUE, feedback="try again")
    with pytest.raises(ConflictError, match="same_root_cause_x2"):
        _decide(ledger, tid, DecisionKind.REROUTE)
    row = _decide(ledger, tid, DecisionKind.REROUTE, spec_changed=True)
    assert row["failure_streak"] == 0 and row["state"] == "prepared"
    assert _decisions(ledger, tid)[-1]["failure_sig"] == "sigB"

    # Override path on a second task; a success always clears the streak.
    other = _prep(ledger, tmp_path, "s2")
    for _ in range(2):
        _attempt(ledger, other, TaskState.FAILED, sig="sigC", kind=FailureKind.CRASH)
    assert ledger.get_task(other)["failure_streak"] == 2
    assert _decide(ledger, other, DecisionKind.REROUTE, override_reason="Infra fixed by user")["failure_streak"] == 0
    _attempt(ledger, other, TaskState.FAILED, sig="sigC", kind=FailureKind.CRASH)
    _attempt(ledger, other, TaskState.SUCCEEDED)
    assert (ledger.get_task(other)["failure_streak"], ledger.get_task(other)["last_failure_sig"]) == (0, "")


def test_same_root_cause_end_to_end_status_halt_and_decide_gates(tmp_path: Path, monkeypatch) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    _env(tmp_path, monkeypatch)
    crasher = tmp_path / "crasher.py"
    crasher.write_text(
        "import sys\nprint('## Status\\nfailed\\n## Summary\\nassertion mismatch in add')\nsys.exit(3)\n",
        encoding="utf-8",
    )
    healthy = tmp_path / "healthy.py"
    healthy.write_text("print('## Status\\ndone\\n## Summary\\nok')\n", encoding="utf-8")
    _add_mock_agent(tmp_path, crasher, "mock-a", "fam_a")
    _add_mock_agent(tmp_path, healthy, "mock-b", "fam_b")  # mock-a's channel breaker opens after the crashes
    prep = json.loads(
        mcp_server.oh_bros_prepare(
            run_id=RUN, request_id="crash", project_root=str(repo), goal="Fix add", agent="mock-a",
        )
    )
    assert prep["ok"] is True, prep
    tid = prep["task_id"]

    r1 = execute_task(tid)
    r2 = execute_task(tid)
    assert r1.state == r2.state == TaskState.FAILED
    assert r1.observed.failure_kind == FailureKind.CRASH
    assert r1.observed.failure_signature and r1.observed.failure_signature == r2.observed.failure_signature
    assert _ledger().get_task(tid)["failure_streak"] == 2
    assert _task_entry(RUN, tid)["halt"] == "same_cause"

    cont = json.loads(mcp_server.oh_bros_decide(RUN, tid, _rev(tid), "continue", feedback="retry"))
    assert cont["ok"] is False and "same_root_cause_x2" in cont["error"]
    verbatim = json.loads(mcp_server.oh_bros_decide(RUN, tid, _rev(tid), "reroute", reroute_agent="mock-b"))
    assert verbatim["ok"] is False and "same_root_cause_x2" in verbatim["error"], verbatim
    rework = json.loads(
        mcp_server.oh_bros_decide(
            RUN, tid, _rev(tid), "reroute", reroute_agent="mock-b", rework_reason="add() must use +, not -",
        )
    )
    assert rework["ok"] is True and rework["state"] == "prepared", rework
    assert _ledger().get_task(tid)["failure_streak"] == 0
    assert "halt" not in _task_entry(RUN, tid)


def test_reroute_spec_changed_detection() -> None:
    brief = TaskBrief(goal="g", acceptance_criteria=[AcceptanceCriterion(id="AC1", text="x")])
    row = {"tier": "workhorse", "brief_json": brief.model_dump_json()}
    # Handoff/session bookkeeping alone is NOT a spec change.
    bookkeeping = brief.model_copy(
        update={"session_mode": "fresh", "background": "handoff", "upstream_refs": ["h.md"], "exclude_families": ["f"]}
    )
    assert not mcp_server._reroute_spec_changed(row, bookkeeping, new_tier="workhorse", rework_reason="", escalated_from=None)
    assert mcp_server._reroute_spec_changed(row, bookkeeping, new_tier="workhorse", rework_reason="why", escalated_from=None)
    assert mcp_server._reroute_spec_changed(row, bookkeeping, new_tier="flagship", rework_reason="", escalated_from=None)
    changed_ac = brief.model_copy(update={"acceptance_criteria": [AcceptanceCriterion(id="AC1", text="y")]})
    assert mcp_server._reroute_spec_changed(row, changed_ac, new_tier="workhorse", rework_reason="", escalated_from=None)


# ── 6. review_pending indicator ─────────────────────────────────────────────


def test_review_pending_after_native_self_write_until_independent_workspace_review(tmp_path: Path, monkeypatch) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    _env(tmp_path, monkeypatch)
    reviewer = tmp_path / "reviewer.py"
    reviewer.write_text(
        "print('## Status\\ndone\\n## Summary\\nInspected src/other.py:1.\\nVerdict: pass\\n## Findings\\n- none')\n",
        encoding="utf-8",
    )
    _add_mock_agent(tmp_path, reviewer, "mock-rev", "fam_r")

    assert "review_pending" not in json.loads(
        mcp_server.oh_bros_status(None)
    )  # global listing never carries the run-level flag

    selfp = json.loads(
        mcp_server.oh_bros_prepare(
            run_id=RUN, request_id="self-1", project_root=str(repo), goal="Edit other.py directly",
            risk="low", access="write", agent="native:self", write_scope=["src/other.py"],
        )
    )
    assert selfp["ok"] is True, selfp
    assert "review_pending" not in _status(RUN)  # nothing submitted yet -> 0 bytes
    (repo / "src" / "other.py").write_text("VAL = 2\n", encoding="utf-8")
    sub = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id=RUN, task_id=selfp["task_id"], raw_report="## Status\ndone\n## Summary\nBumped VAL",
            files_touched=["src/other.py"],
            lease_token=selfp["lease_token"],
        )
    )
    assert sub["ok"] is True and sub["state"] == "succeeded", sub
    assert _status(RUN)["review_pending"] == "workspace_diff"

    rev = json.loads(
        mcp_server.oh_bros_prepare(
            run_id=RUN, request_id="rev-ws", project_root=str(repo), goal="Review live workspace diff",
            role="verify_review", access="read_only", review_target="workspace_diff",
            agent="mock-rev",  # pinned: never auto-route to a real CLI installed on the test machine
        )
    )
    assert rev["ok"] is True and rev["family"] == "fam_r", rev
    assert _status(RUN)["review_pending"] == "workspace_diff"  # prepared, not completed yet
    assert execute_task(rev["task_id"]).state == TaskState.SUCCEEDED
    assert "review_pending" not in _status(RUN)


# ── 7. Spec digest + digest compactness ─────────────────────────────────────


def test_spec_digest_in_blind_review_pack_and_changes_with_ac(tmp_path: Path, monkeypatch) -> None:
    _env(tmp_path, monkeypatch)
    ledger = _ledger()
    ac1 = [AcceptanceCriterion(id="AC1", text="add returns a+b", check="pytest -q")]
    brief = TaskBrief(goal="Fix add", acceptance_criteria=ac1, non_goals=["no refactor"], frozen_paths=["tests/"])
    row, _ = ledger.prepare_task(
        run_id=RUN, request_id="spec", project_root=str(tmp_path), brief=brief,
        agent_id="mock-x", family="fam_x", model=None, effort=None,
    )
    digest = compute_spec_digest([brief])
    assert len(digest) == 12 and digest == compute_spec_digest([TaskBrief.model_validate_json(brief.model_dump_json())])
    changed = brief.model_copy(update={"acceptance_criteria": [AcceptanceCriterion(id="AC1", text="add returns b+a")]})
    assert compute_spec_digest([changed]) != digest
    assert compute_spec_digest([brief.model_copy(update={"goal": "other wording"})]) == digest  # AC-bound only

    pack = build_blind_review_pack(RUN, target=row["task_id"], ledger=ledger)
    text = pack.pack_path.read_text(encoding="utf-8")
    assert f"- **Spec Digest**: `{digest}`" in text


def test_digest_claimed_status_suffix_stays_within_512_bytes() -> None:
    res = TaskExecutionResult(
        run_id=RUN, task_id="t-x", attempt=1, state=TaskState.NEEDS_DECISION,
        claimed=ClaimedReport(status="needs_decision", summary="问题" * 400),
        observed=ObservedReport(agent_id="mock-x", family="fam_x", cwd=".", exit_code=0, duration_s=1.0),
    )
    line = _build_digest(res)
    assert " cs=needs_decision " in line and len(line.encode("utf-8")) <= 512
    done = res.model_copy(update={"claimed": ClaimedReport(status="done", summary="ok"), "state": TaskState.SUCCEEDED})
    assert "cs=" not in _build_digest(done)
