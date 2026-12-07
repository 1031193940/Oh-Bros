"""Frozen cross-family specification tests for Wave 3A Track T3-2 (read-only audit).

Covers AC3-2.1 through AC3-2.3 from ``docs/dev/v0.3-wave3-contracts.md`` (Rev 2):
- AC3-2.1: exact zeroed report for a missing DB (never creating it), genuine v4 DB with NULL
  ``runs.norm_project_root`` plus legacy ``claimed.summary`` verdicts (schema stays ``'4'``),
  v5 DB, fail-soft corrupt DB, relative ``db_path``, and no DB / ``.oh-bros.yaml`` mutation.
- AC3-2.2: ``--repo`` isolation, exclusion of never-started tasks, and exact 4-decimal rates.
- AC3-2.3: persisted + synthesized ``promotion_alerts`` merge/precedence, deterministic sort,
  and ``--min-occurrences`` filtering through both ``--json`` and human-readable CLI output.

``oh_bros.audit`` is imported lazily inside each test so ``pytest --collect-only`` exits ``0`` on
the pre-T3-2 baseline while every behavioral assertion fails RED until the track lands.
"""

from __future__ import annotations

import importlib
import json
import os
import sqlite3
from pathlib import Path
from typing import Any

from oh_bros import cli
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger, normalize_project_root

TS = "2026-01-01T00:00:00+00:00"

_ZEROED_REPORT: dict[str, Any] = {
    "ok": True,
    "db_exists": False,
    "repo": None,
    "metrics": {
        "total_runs": 0,
        "total_executed_tasks": 0,
        "total_write_tasks": 0,
        "total_review_tasks": 0,
        "first_pass_yield": None,
        "retry_heal_rate": None,
        "review_rejection_rate": None,
        "budget_exceeded_rate": None,
        "repeated_finding_count": 0,
    },
    "promotion_alerts": [],
    "error": None,
}

# Genuine standalone v4 DDL for the tables audit reads. It intentionally omits the v5
# ``finding_patterns`` table and the ``tasks.access`` column, and leaves
# ``runs.norm_project_root`` nullable.
_V4_DDL = """
CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE runs (run_id TEXT PRIMARY KEY, project_root TEXT NOT NULL, objective TEXT NOT NULL DEFAULT '', base_commit TEXT, status TEXT NOT NULL DEFAULT 'active', created_at TEXT NOT NULL, updated_at TEXT NOT NULL, integration_branch TEXT, integration_worktree TEXT, applied_state TEXT NOT NULL DEFAULT 'unapplied', rollback_ref TEXT, norm_project_root TEXT);
CREATE TABLE tasks (task_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, request_id TEXT NOT NULL, role TEXT NOT NULL, agent_id TEXT NOT NULL, family TEXT NOT NULL, model TEXT, effort TEXT, state TEXT NOT NULL, revision INTEGER NOT NULL DEFAULT 1, attempt INTEGER NOT NULL DEFAULT 0, brief_json TEXT NOT NULL, prompt_path TEXT, worktree_path TEXT, session_id TEXT, result_json TEXT, digest TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, updated_at TEXT NOT NULL, depends_on_json TEXT NOT NULL DEFAULT '[]', integrated INTEGER NOT NULL DEFAULT 0, integration_commit TEXT, queued_at TEXT, queue_bucket TEXT, queue_waited_s REAL NOT NULL DEFAULT 0.0, provider TEXT, provider_channel TEXT, account_fingerprint TEXT DEFAULT 'default', tier TEXT, base_commit_used TEXT, integrated_attempt INTEGER NOT NULL DEFAULT 0, last_failure_sig TEXT NOT NULL DEFAULT '', failure_streak INTEGER NOT NULL DEFAULT 0, last_counted_attempt INTEGER NOT NULL DEFAULT 0, continue_count INTEGER NOT NULL DEFAULT 0, UNIQUE(run_id, request_id), FOREIGN KEY(run_id) REFERENCES runs(run_id) ON DELETE CASCADE);
CREATE TABLE decisions (id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, task_id TEXT NOT NULL, revision INTEGER NOT NULL, decision TEXT NOT NULL, feedback TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, failure_sig TEXT NOT NULL DEFAULT '', override_reason TEXT NOT NULL DEFAULT '');
CREATE TABLE telemetry (id INTEGER PRIMARY KEY AUTOINCREMENT, agent_id TEXT NOT NULL, family TEXT NOT NULL, role TEXT NOT NULL, model TEXT, effort TEXT, attempt INTEGER NOT NULL, succeeded INTEGER NOT NULL, scope_violated INTEGER NOT NULL DEFAULT 0, tool_degraded INTEGER NOT NULL DEFAULT 0, failure_kind TEXT NOT NULL DEFAULT 'none', duration_s REAL NOT NULL DEFAULT 0.0, created_at TEXT NOT NULL);
"""


# ── Helpers ─────────────────────────────────────────────────────────────────

def _report(db: Path, **kwargs: Any) -> dict[str, Any]:
    """Import audit lazily and call the public entrypoint (fails RED when the module is absent)."""
    return dict(importlib.import_module("oh_bros.audit").compute_audit_report(db, **kwargs))


def _cli_json(capsys: Any, argv: list[str]) -> tuple[int, dict[str, Any]]:
    rc = cli.main(argv)
    return rc, json.loads(capsys.readouterr().out)


def _connect(db: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db))
    conn.row_factory = sqlite3.Row
    return conn


def _create_v5(db: Path) -> None:
    db.parent.mkdir(parents=True, exist_ok=True)
    Ledger(db)
    conn = sqlite3.connect(str(db))
    try:
        conn.execute("PRAGMA journal_mode = DELETE")
    finally:
        conn.close()


def _create_v4(db: Path) -> None:
    db.parent.mkdir(parents=True, exist_ok=True)
    conn = _connect(db)
    try:
        conn.executescript(_V4_DDL)
        conn.execute("INSERT INTO schema_meta(key, value) VALUES ('version', '4')")
        conn.commit()
    finally:
        conn.close()


def _tables(db: Path) -> set[str]:
    conn = _connect(db)
    try:
        return {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    finally:
        conn.close()


def _columns(db: Path, table: str) -> set[str]:
    conn = _connect(db)
    try:
        return {str(r[1]) for r in conn.execute(f"PRAGMA table_info({table})")}
    finally:
        conn.close()


def _scalar(db: Path, query: str, params: tuple[Any, ...] = ()) -> Any:
    conn = _connect(db)
    try:
        row = conn.execute(query, params).fetchone()
        return row[0] if row is not None else None
    finally:
        conn.close()


def _result(task_id: str, run_id: str, state: str, attempt: int, **kwargs: Any) -> dict[str, Any]:
    observed: dict[str, Any] = {
        "agent_id": "codex",
        "family": "openai",
        "cwd": ".",
        "exit_code": 0,
        "duration_s": 0.1,
        "inner_heal_rounds": kwargs.pop("inner_heal_rounds", 0),
        "budget_violations": list(kwargs.pop("budget_violations", [])),
        "failure_signature": kwargs.pop("failure_signature", ""),
    }
    verdict = kwargs.pop("review_verdict", None)
    if verdict is not None:
        observed["review_verdict"] = verdict
    summary = kwargs.pop("summary", "done")
    if kwargs:
        raise AssertionError(f"unexpected result kwargs: {sorted(kwargs)}")
    return {
        "run_id": run_id,
        "task_id": task_id,
        "attempt": attempt,
        "state": state,
        "claimed": {"status": "done", "summary": summary},
        "observed": observed,
        "digest": "",
        "completed_at": TS,
    }


def _insert_run(conn: sqlite3.Connection, run_id: str, project_root: Path, *, norm_root: str | None = None) -> None:
    conn.execute(
        "INSERT INTO runs(run_id, project_root, norm_project_root, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
        (run_id, str(project_root), norm_root, TS, TS),
    )


def _insert_task(conn: sqlite3.Connection, *, task_id: str, run_id: str, state: str, attempt: int,
                 role: str, access: str, result: dict[str, Any] | None, continue_count: int,
                 last_failure_sig: str, v4: bool) -> None:
    brief = {"role": role, "goal": task_id, "access": access, "write_scope": []}
    columns = ["task_id", "run_id", "request_id", "role", "agent_id", "family", "state", "revision",
               "attempt", "brief_json", "result_json", "digest", "created_at", "updated_at",
               "last_failure_sig", "continue_count"]
    values: list[Any] = [task_id, run_id, task_id, role, "codex", "openai", state, 1, attempt,
                         json.dumps(brief), json.dumps(result) if result is not None else None,
                         "", TS, TS, last_failure_sig, continue_count]
    if not v4:
        columns.append("access")
        values.append(access)
    placeholders = ", ".join("?" for _ in columns)
    conn.execute(f"INSERT INTO tasks({', '.join(columns)}) VALUES ({placeholders})", values)


def _add_task(conn: sqlite3.Connection, run_id: str, task_id: str, state: str, attempt: int, *,
              role: str = "implement", access: str = "write", continue_count: int = 0,
              last_failure_sig: str = "", decisions: tuple[str, ...] = (), result: bool = True,
              v4: bool = False, **result_kwargs: Any) -> None:
    payload = _result(task_id, run_id, state, attempt, **result_kwargs) if result else None
    _insert_task(conn, task_id=task_id, run_id=run_id, state=state, attempt=attempt, role=role,
                 access=access, result=payload, continue_count=continue_count,
                 last_failure_sig=last_failure_sig, v4=v4)
    for decision in decisions:
        conn.execute("INSERT INTO decisions(run_id, task_id, revision, decision, created_at) VALUES (?, ?, ?, ?, ?)",
                     (run_id, task_id, 1, decision, TS))


def _insert_pattern(conn: sqlite3.Connection, norm_root: str, pattern_key: str, occurrences: int, *,
                    category: str = "", severity: str = "medium", summary: str = "",
                    suggested_check: str = "", last_run_id: str = "r-a") -> None:
    conn.execute(
        "INSERT INTO finding_patterns(norm_project_root, pattern_key, category, severity, summary, "
        "suggested_check, occurrences, last_run_id, last_seen_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (norm_root, pattern_key, category, severity, summary, suggested_check, occurrences,
         last_run_id, TS, TS),
    )


def _add_sig_tasks(conn: sqlite3.Connection, run_id: str, prefix: str, sig: str, count: int) -> None:
    for index in range(count):
        _add_task(conn, run_id, f"{prefix}-{index}", "failed", 1, failure_signature=sig, last_failure_sig=sig)


def _alert(pattern_key: str, norm_root: str, source: str, occurrences: int, severity: str,
           category: str, summary: str, suggested_check: str = "") -> dict[str, Any]:
    return {
        "pattern_key": pattern_key, "norm_project_root": norm_root, "source": source,
        "occurrences": occurrences, "severity": severity, "category": category, "summary": summary,
        "suggested_check": suggested_check, "last_run_id": "r-a", "advisory_only": True,
    }


def _sig_summary(sig: str, count: int) -> str:
    return f"Recurring failure signature '{sig}' observed across {count} task(s)"


# ── AC3-2.1: missing DB, v4/legacy compatibility, corrupt DB ────────────────

def test_ac3_2_1_missing_db_is_exact_zeroed_and_never_created(tmp_path: Path, capsys: Any) -> None:
    db = tmp_path / "nested" / "missing.sqlite"
    assert _report(db) == _ZEROED_REPORT
    assert not db.exists() and not db.parent.exists()

    relative_missing = Path("relative-missing.sqlite")
    assert _report(relative_missing) == _ZEROED_REPORT
    assert not relative_missing.exists()

    cli_db = resolve_paths().db_path
    rc, payload = _cli_json(capsys, ["audit", "--json"])
    assert rc == 0
    assert payload == _ZEROED_REPORT
    assert not cli_db.exists()


def test_ac3_2_1_v4_null_norm_root_and_legacy_summary_stay_v4_read_only(tmp_path: Path, capsys: Any) -> None:
    repo = tmp_path / "repo-v4"
    repo.mkdir()
    contract_path = repo / ".oh-bros.yaml"
    contract_path.write_text("verification: {}\n", encoding="utf-8")
    contract_bytes = contract_path.read_bytes()

    db = resolve_paths().db_path
    _create_v4(db)
    conn = _connect(db)
    try:
        _insert_run(conn, "r-v4", repo)
        _add_task(conn, "r-v4", "t-v4-fp", "succeeded", 1, v4=True)
        _add_task(conn, "r-v4", "t-v4-failed", "failed", 1, v4=True)
        _add_task(conn, "r-v4", "t-v4-rev-fail", "succeeded", 1, role="verify_review", access="read_only",
                  v4=True, summary="Reviewed the diff\n\nfail")
        _add_task(conn, "r-v4", "t-v4-rev-pass", "succeeded", 1, role="verify_review", access="read_only",
                  v4=True, summary="Reviewed the diff\n\npass")
        _add_task(conn, "r-v4", "t-v4-prepared", "prepared", 0, result=False, v4=True)
        conn.commit()
    finally:
        conn.close()

    assert "finding_patterns" not in _tables(db)
    assert "access" not in _columns(db, "tasks")
    before = db.read_bytes()
    expected = {
        "total_runs": 1, "total_executed_tasks": 4, "total_write_tasks": 2, "total_review_tasks": 2,
        "first_pass_yield": 0.75, "retry_heal_rate": 0.0, "review_rejection_rate": 0.5,
        "budget_exceeded_rate": 0.0, "repeated_finding_count": 0,
    }
    report = _report(db, repo=repo)
    assert (report["ok"], report["db_exists"], report["error"], report["metrics"]) == (True, True, None, expected)
    assert _scalar(db, "SELECT value FROM schema_meta WHERE key = 'version'") == "4"
    assert "finding_patterns" not in _tables(db) and "access" not in _columns(db, "tasks")
    assert db.read_bytes() == before and contract_path.read_bytes() == contract_bytes

    rc, payload = _cli_json(capsys, ["audit", "--json", "--repo", str(repo)])
    assert rc == 0
    assert (payload["ok"], payload["db_exists"], payload["metrics"]) == (True, True, expected)
    assert _scalar(db, "SELECT value FROM schema_meta WHERE key = 'version'") == "4"
    assert db.read_bytes() == before and contract_path.read_bytes() == contract_bytes


def test_ac3_2_1_corrupt_db_fails_soft_and_cli_exits_one(tmp_path: Path, capsys: Any) -> None:
    db = resolve_paths().db_path
    db.parent.mkdir(parents=True, exist_ok=True)
    db.write_bytes(b"this is definitely not a sqlite database\x00\x01\x02")
    before = db.read_bytes()

    report = _report(db)
    assert (report["ok"], report["db_exists"], isinstance(report["error"], str), bool(report["error"]),
            isinstance(report["metrics"], dict)) == (False, True, True, True, True)
    assert db.read_bytes() == before
    assert cli.main(["audit", "--json"]) == 1
    capsys.readouterr()
    assert db.read_bytes() == before


# ── AC3-2.2: repo isolation, executed denominators, exact rates ─────────────

def test_ac3_2_2_repo_isolation_exact_metrics_and_relative_path(
    tmp_path: Path, monkeypatch: Any, capsys: Any
) -> None:
    repo_a, repo_b = tmp_path / "repo-a", tmp_path / "repo-b"
    repo_a.mkdir()
    repo_b.mkdir()
    norm_a, norm_b = normalize_project_root(repo_a), normalize_project_root(repo_b)

    db = resolve_paths().db_path
    _create_v5(db)
    conn = _connect(db)
    try:
        _insert_run(conn, "r-a", repo_a, norm_root=norm_a)
        _insert_run(conn, "r-b", repo_b, norm_root=norm_b)

        # 7 executed repo-a tasks: 3 first-pass, 3 retried/healed, 3 write, 3 review.
        _add_task(conn, "r-a", "t-a-fp", "succeeded", 1)
        _add_task(conn, "r-a", "t-a-retry", "succeeded", 2, last_failure_sig="diff_budget_exceeded: 900 > 500")
        _add_task(conn, "r-a", "t-a-heal", "accepted", 1, continue_count=1, inner_heal_rounds=1,
                  budget_violations=["non_test_lines=610 > 500"])
        _add_task(conn, "r-a", "t-a-cont", "failed", 1, access="read_only", decisions=("continue",))
        # Verdict-based rejection with a healthy state proves `observed.review_verdict` is honored.
        _add_task(conn, "r-a", "t-a-rev-pass", "succeeded", 1, role="verify_review", access="read_only",
                  review_verdict="pass")
        _add_task(conn, "r-a", "t-a-rev-verdictfail", "succeeded", 1, role="verify_review", access="read_only",
                  review_verdict="fail")
        # State-based rejection with a passing verdict proves the `state == 'failed'` branch.
        _add_task(conn, "r-a", "t-a-rev-statefail", "failed", 1, role="verify_review", access="read_only",
                  review_verdict="pass")

        # Never-started / queue-timeout / state- or evidence-excluded rows must not enter denominators.
        _add_task(conn, "r-a", "t-a-prepared", "prepared", 0, result=False)
        _add_task(conn, "r-a", "t-a-queued", "queued", 0, result=False)
        _add_task(conn, "r-a", "t-a-cancelled", "cancelled", 0, result=False)
        _add_task(conn, "r-a", "t-a-queue-timeout", "queued", 1, result=False)
        _add_task(conn, "r-a", "t-a-prepared-exec", "prepared", 1)
        _add_task(conn, "r-a", "t-a-cancelled-exec", "cancelled", 1)
        _add_task(conn, "r-a", "t-a-attempt0", "succeeded", 0)
        _add_task(conn, "r-a", "t-a-null-result", "succeeded", 1, result=False)

        # Same DB, second repo: any unscoped query would visibly skew every rate.
        _add_task(conn, "r-b", "t-b-fp", "succeeded", 1)
        _add_task(conn, "r-b", "t-b-retry", "succeeded", 3)
        _add_task(conn, "r-b", "t-b-fail", "failed", 1, budget_violations=["too big"], failure_signature="beta")
        _add_task(conn, "r-b", "t-b-rev", "failed", 1, role="verify_review", access="read_only", review_verdict="fail")
        conn.commit()
    finally:
        conn.close()

    expected = {
        "total_runs": 1, "total_executed_tasks": 7, "total_write_tasks": 3, "total_review_tasks": 3,
        "first_pass_yield": 0.4286, "retry_heal_rate": 0.4286, "review_rejection_rate": 0.6667,
        "budget_exceeded_rate": 0.6667, "repeated_finding_count": 0,
    }
    before = db.read_bytes()
    report = _report(db, repo=repo_a)
    assert (report["ok"], report["db_exists"], report["error"], report["metrics"]) == (True, True, None, expected)
    assert _scalar(db, "SELECT value FROM schema_meta WHERE key = 'version'") == "5"
    assert db.read_bytes() == before and not (repo_a / ".oh-bros.yaml").exists()

    # Anchor cwd inside the DB's own directory tree so `relpath` is cross-drive safe on Windows.
    monkeypatch.chdir(db.parent.parent)
    relative_db = Path(os.path.relpath(db, Path.cwd()))
    assert _report(relative_db, repo=repo_a)["metrics"] == expected

    rc, payload = _cli_json(capsys, ["audit", "--json", "--repo", str(repo_a)])
    assert rc == 0 and payload["ok"] is True and payload["metrics"] == expected
    assert db.read_bytes() == before


# ── AC3-2.3: promotion_alerts merge, precedence, sorting, CLI filter ────────

def test_ac3_2_3_promotion_alerts_merge_sort_and_min_occurrences(tmp_path: Path, capsys: Any) -> None:
    repo_a, repo_b, repo_c = tmp_path / "repo-a", tmp_path / "repo-b", tmp_path / "repo-c"
    for repo in (repo_a, repo_b, repo_c):
        repo.mkdir()
    norm_a, norm_b, norm_c = (normalize_project_root(repo) for repo in (repo_a, repo_b, repo_c))

    db = resolve_paths().db_path
    _create_v5(db)
    conn = _connect(db)
    try:
        _insert_run(conn, "r-a", repo_a, norm_root=norm_a)
        _insert_run(conn, "r-b", repo_b, norm_root=norm_b)
        _insert_run(conn, "r-c", repo_c, norm_root=norm_c)
        _add_sig_tasks(conn, "r-a", "t-a-alpha", "alpha", 3)
        _add_sig_tasks(conn, "r-a", "t-a-delta", "delta", 2)
        _add_sig_tasks(conn, "r-a", "t-a-beta", "beta", 3)
        _add_sig_tasks(conn, "r-a", "t-a-eps", "epsilon", 2)
        _add_sig_tasks(conn, "r-b", "t-b-alpha", "alpha", 4)
        _add_sig_tasks(conn, "r-c", "t-c-beta", "beta", 3)

        # Persisted `sig:alpha` beats synthesized alpha; persisted raw `delta` beats `sig:delta`.
        _insert_pattern(conn, norm_a, "sig:alpha", 5, category="recurring_failure", severity="high",
                        summary="Persisted alpha", suggested_check="check-alpha")
        _insert_pattern(conn, norm_a, "delta", 4, category="recurring_failure", severity="low",
                        summary="Persisted delta", suggested_check="check-delta")
        _insert_pattern(conn, norm_a, "lint", 2, category="lint", severity="low", summary="Persisted lint")
        _insert_pattern(conn, norm_a, "low", 1, category="lint", summary="Below threshold")
        _insert_pattern(conn, norm_b, "sig:alpha", 10, category="recurring_failure", summary="Repo b alpha",
                        last_run_id="r-b")
        _insert_pattern(conn, norm_b, "b-other", 6, category="recurring_failure", summary="Repo b other",
                        last_run_id="r-b")
        conn.commit()
    finally:
        conn.close()

    expected = [
        _alert("sig:alpha", norm_a, "finding_patterns", 5, "high", "recurring_failure",
               "Persisted alpha", "check-alpha"),
        _alert("delta", norm_a, "finding_patterns", 4, "low", "recurring_failure",
               "Persisted delta", "check-delta"),
        _alert("sig:beta", norm_a, "failure_signatures", 3, "medium", "recurring_failure", _sig_summary("beta", 3)),
        _alert("lint", norm_a, "finding_patterns", 2, "low", "lint", "Persisted lint"),
        _alert("sig:epsilon", norm_a, "failure_signatures", 2, "medium", "recurring_failure",
               _sig_summary("epsilon", 2)),
    ]
    report = _report(db, repo=repo_a)
    assert report["ok"] is True
    assert report["metrics"]["review_rejection_rate"] is None  # zero review denominator
    assert report["promotion_alerts"] == expected
    assert report["metrics"]["repeated_finding_count"] == len(report["promotion_alerts"]) == 5
    keys = [alert["pattern_key"] for alert in report["promotion_alerts"]]
    assert keys.count("sig:alpha") == 1 and "sig:delta" not in keys

    assert [a["pattern_key"] for a in _report(db, repo=repo_a, min_occurrences=3)["promotion_alerts"]] == [
        "sig:alpha", "delta", "sig:beta",
    ]
    filtered_four = _report(db, repo=repo_a, min_occurrences=4)
    assert [a["pattern_key"] for a in filtered_four["promotion_alerts"]] == ["sig:alpha", "delta"]
    assert filtered_four["metrics"]["repeated_finding_count"] == 2

    rc, payload = _cli_json(capsys, ["audit", "--json", "--repo", str(repo_a), "--min-occurrences", "3"])
    assert rc == 0
    assert [a["pattern_key"] for a in payload["promotion_alerts"]] == ["sig:alpha", "delta", "sig:beta"]
    assert payload["metrics"]["repeated_finding_count"] == 3

    assert cli.main(["audit", "--repo", str(repo_a)]) == 0
    assert capsys.readouterr().out.strip()
    assert cli.main(["audit", "--repo", str(repo_a), "--min-occurrences", "3"]) == 0
    filtered_human = capsys.readouterr().out
    assert filtered_human.strip() and "epsilon" not in filtered_human.lower()

    # Global (unscoped) alerts still obey `(-occurrences, pattern_key, norm_project_root)`.
    global_alerts = _report(db)["promotion_alerts"]
    sort_keys = [(-a["occurrences"], a["pattern_key"], a["norm_project_root"]) for a in global_alerts]
    assert sort_keys == sorted(sort_keys)
    beta_roots = [a["norm_project_root"] for a in global_alerts if a["pattern_key"] == "sig:beta"]
    assert beta_roots == sorted([norm_a, norm_c])
