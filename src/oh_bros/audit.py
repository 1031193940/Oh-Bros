"""Read-only audit of task outcomes and recurring findings in a v4 or v5 ledger."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from oh_bros.check_rules import compute_critical_path_breakdown
from oh_bros.quality.report_parser import _verdict_from_summary
from oh_bros.storage.sqlite_ledger import normalize_project_root

_SUCCESS = {"succeeded", "accepted", "findings_logged"}
_REVIEW_STATES = _SUCCESS | {"failed"}
_EXECUTED_STATES = _REVIEW_STATES | {"interrupted", "needs_decision"}
# Terminal replacements are deliberately absent from every denominator and signature count: a superseded
# task's failure/retry history must not inflate the active run's rates or recurring-finding alerts.


def _rate(count: int, total: int) -> float | None:
    return round(count / total, 4) if total else None


@dataclass
class _Counts:
    runs: int = 0
    executed: int = 0
    writes: int = 0
    reviews: int = 0
    first_pass: int = 0
    retried: int = 0
    rejected: int = 0
    over_budget: int = 0

    def record(self, task: sqlite3.Row, signature: str) -> None:
        state = task["state"]
        if task["role"] == "verify_review" and state in _REVIEW_STATES:
            self.reviews += 1
            verdict = (
                str(task["verdict"] or "").strip() or _verdict_from_summary(str(task["summary"] or ""))
            ).casefold()
            if state == "failed" or verdict == "fail":
                self.rejected += 1

        attempt = int(task["attempt"] or 0)
        if attempt < 1 or not task["has_result"] or state not in _EXECUTED_STATES:
            return
        self.executed += 1
        continues = int(task["continue_count"] or 0)
        try:
            heals = int(task["inner_heal_rounds"] or 0)
        except (TypeError, ValueError):
            heals = 0
        if attempt > 1 or continues > 0 or heals > 0 or task["retry_decision"]:
            self.retried += 1
        elif state in _SUCCESS and attempt == 1 and continues == 0 and heals == 0:
            self.first_pass += 1
        if task["access"] == "write":
            self.writes += 1
            if task["budget_violations"] or "diff_budget_exceeded" in signature:
                self.over_budget += 1

    def metrics(self, alert_count: int) -> dict[str, int | float | None]:
        return {
            "total_runs": self.runs,
            "total_executed_tasks": self.executed,
            "total_write_tasks": self.writes,
            "total_review_tasks": self.reviews,
            "first_pass_yield": _rate(self.first_pass, self.executed),
            "retry_heal_rate": _rate(self.retried, self.executed),
            "review_rejection_rate": _rate(self.rejected, self.reviews),
            "budget_exceeded_rate": _rate(self.over_budget, self.writes),
            "repeated_finding_count": alert_count,
        }


# Each (root, signature) maps to its task count and latest (task update time, run ID).
_Signatures = dict[tuple[str, str], tuple[int, tuple[str, str]]]


def _promotion_alerts(
    conn: sqlite3.Connection, repo: str | None, minimum: int, signatures: _Signatures,
) -> list[dict[str, Any]]:
    alerts: list[dict[str, Any]] = []
    persisted: set[tuple[str, str]] = set()
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='finding_patterns'").fetchone():
        query = """SELECT pattern_key, norm_project_root, occurrences, severity, category,
                          summary, suggested_check, last_run_id FROM finding_patterns"""
        if repo is not None:
            query += " WHERE norm_project_root = ?"
        for row in conn.execute(query, (repo,) if repo is not None else ()):
            persisted.add((row["norm_project_root"], row["pattern_key"]))
            count = int(row["occurrences"])
            if count >= minimum:
                alerts.append({**dict(row), "occurrences": count, "source": "finding_patterns", "advisory_only": True})

    for (root, sig), (count, (_, last_run_id)) in signatures.items():
        key = f"sig:{sig}"
        if count < minimum or (root, sig) in persisted or (root, key) in persisted:
            continue
        alerts.append({
            "pattern_key": key,
            "norm_project_root": root,
            "source": "failure_signatures",
            "occurrences": count,
            "severity": "medium",
            "category": "recurring_failure",
            "summary": f"Recurring failure signature '{sig}' observed across {count} task(s)",
            "suggested_check": "",
            "last_run_id": last_run_id,
            "advisory_only": True,
        })
    alerts.sort(key=lambda a: (-a["occurrences"], a["pattern_key"], a["norm_project_root"]))
    return alerts


def _read_snapshot(
    conn: sqlite3.Connection, repo: str | None, minimum: int,
) -> tuple[_Counts, list[dict[str, Any]]]:
    conn.row_factory = sqlite3.Row
    conn.create_function("normalize_root", 1, normalize_project_root)
    run_columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    task_columns = {row["name"] for row in conn.execute("PRAGMA table_info(tasks)")}
    root = "normalize_root(project_root)"
    if "norm_project_root" in run_columns:
        root = f"coalesce(nullif(norm_project_root, ''), {root})"
    runs = f"SELECT run_id, {root} AS root FROM runs"
    if repo is not None:
        runs += f" WHERE {root} = ?"
    params = (repo,) if repo is not None else ()
    counts = _Counts(runs=conn.execute(f"SELECT count(*) FROM ({runs})", params).fetchone()[0])

    access = (
        "t.access"
        if "access" in task_columns
        else "CASE WHEN json_valid(t.brief_json) THEN json_extract(t.brief_json, '$.access') END"
    )
    # IN tests decision membership without multiplying task rows on repeated decisions.
    tasks = conn.execute(f"""
        WITH scoped_runs AS ({runs})
        SELECT r.root, t.run_id, t.updated_at, t.state, t.role, t.attempt, t.continue_count,
               t.result_json IS NOT NULL AS has_result, {access} AS access,
               t.task_id IN (SELECT task_id FROM decisions WHERE decision IN ('continue', 'reroute')) AS retry_decision,
               coalesce(
                   CASE WHEN json_valid(t.result_json)
                        THEN json_extract(t.result_json, '$.observed.inner_heal_rounds') END,
                   0
               ) AS inner_heal_rounds,
               CASE WHEN json_valid(t.result_json)
                         AND json_type(t.result_json, '$.observed.budget_violations') = 'array'
                    THEN json_array_length(t.result_json, '$.observed.budget_violations') END AS budget_violations,
               CASE WHEN json_valid(t.result_json)
                    THEN json_extract(t.result_json, '$.observed.review_verdict') END AS verdict,
               CASE WHEN json_valid(t.result_json)
                    THEN json_extract(t.result_json, '$.claimed.summary') END AS summary,
               CASE WHEN json_valid(t.result_json)
                    THEN json_extract(t.result_json, '$.observed.failure_signature') END AS obs_signature,
               t.last_failure_sig AS last_signature
        FROM scoped_runs AS r JOIN tasks AS t ON t.run_id = r.run_id
    """, params)
    signatures: _Signatures = {}
    for task in tasks:
        sig = str(task["obs_signature"] or "").strip() or str(task["last_signature"] or "").strip()
        counts.record(task, sig)
        if sig and task["state"] != "superseded":
            key = (task["root"], sig)
            count, latest = signatures.get(key, (0, ("", "")))
            signatures[key] = (count + 1, max(latest, (task["updated_at"], task["run_id"])))
    return counts, _promotion_alerts(conn, repo, minimum, signatures)


def compute_audit_report(
    db_path: Path, *, repo: Path | str | None = None, min_occurrences: int = 2,
) -> dict[str, Any]:
    """Summarize a single ledger snapshot without initializing or migrating it."""
    report: dict[str, Any] = {
        "ok": True, "db_exists": False, "repo": None, "metrics": _Counts().metrics(0),
        "promotion_alerts": [], "error": None,
    }
    db_exists = False
    try:
        norm_repo = normalize_project_root(repo) if repo is not None else None
        report["repo"] = norm_repo
        db_path = Path(db_path).resolve()
        if not db_path.is_file():
            return report
        db_exists = True
        with closing(sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True, timeout=2.0)) as conn:
            conn.execute("BEGIN")
            counts, alerts = _read_snapshot(conn, norm_repo, min_occurrences)
        report.update(db_exists=True, metrics=counts.metrics(len(alerts)), promotion_alerts=alerts)
    except (sqlite3.Error, OSError, ValueError) as exc:
        report.update(ok=False, db_exists=db_exists, error=str(exc))
    return report


def _nonneg_int(value: Any) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else 0


def _row_io_tokens(row: dict[str, Any]) -> int:
    return _nonneg_int(row.get("input_tokens")) + _nonneg_int(row.get("output_tokens"))


def _host_row_complete(row: dict[str, Any]) -> bool:
    return all(
        isinstance(row.get(field), int) and not isinstance(row.get(field), bool)
        for field in ("input_tokens", "output_tokens")
    )


def _telemetry_rows(ledger: Any, run_id: str) -> list[dict[str, Any]]:
    tx = getattr(ledger, "_tx", None)
    if callable(tx):
        with tx() as conn:
            return [dict(row) for row in conn.execute("SELECT * FROM telemetry WHERE run_id = ?", (run_id,))]
    db_path = getattr(ledger, "db_path", None)
    if db_path is None:
        return []
    with closing(sqlite3.connect(str(db_path), timeout=2.0)) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(row) for row in conn.execute("SELECT * FROM telemetry WHERE run_id = ?", (run_id,))]


def compute_run_critical_path(ledger: Any, run_id: str) -> dict[str, Any]:
    """Project F14 spans for one run onto the critical-path breakdown."""
    list_spans = getattr(ledger, "list_spans", None)
    spans = list_spans(run_id) if callable(list_spans) else []
    return compute_critical_path_breakdown(spans)


def compute_run_token_kpis(
    ledger: Any, run_id: str, *, unique_successful_deliveries: int | None = None,
) -> dict[str, Any]:
    """Agent-only and end-to-end token KPIs sharing one successful-delivery denominator."""
    try:
        worker_rows = _telemetry_rows(ledger, run_id)
    except sqlite3.Error:
        worker_rows = []
    list_host = getattr(ledger, "list_host_usage", None)
    try:
        host_rows = list(list_host(run_id)) if callable(list_host) else []
    except (sqlite3.Error, OSError, TypeError, ValueError):
        host_rows = []

    if unique_successful_deliveries is None:
        list_tasks = getattr(ledger, "list_tasks", None)
        tasks = list_tasks(run_id) if callable(list_tasks) else []
        unique_successful_deliveries = len({
            str(task.get("task_id")) for task in tasks if task.get("state") in _SUCCESS
        })
    deliveries = max(0, int(unique_successful_deliveries))

    agent_only_total = sum(_row_io_tokens(row) for row in worker_rows)
    host_total = sum(_row_io_tokens(row) for row in host_rows)
    host_complete = bool(host_rows) and all(_host_row_complete(row) for row in host_rows)
    end_to_end_total = agent_only_total + host_total
    rounds_total = sum(_nonneg_int(row.get("rounds_total")) for row in worker_rows)
    rounds_missing = sum(_nonneg_int(row.get("rounds_missing_usage")) for row in worker_rows)
    agent_only_kpi = None if deliveries == 0 else agent_only_total / deliveries
    end_to_end_kpi = (
        None if deliveries == 0 or not host_complete else end_to_end_total / deliveries
    )
    return {
        "agent_only_total_tokens": agent_only_total,
        "agent_only_kpi": agent_only_kpi,
        "host_total_tokens": host_total,
        "host_usage_count": len(host_rows),
        "end_to_end_total_tokens": end_to_end_total,
        "end_to_end_determinable": host_complete,
        "end_to_end_kpi": end_to_end_kpi,
        "unique_successful_deliveries": deliveries,
        "rounds_total": rounds_total,
        "rounds_missing_usage": rounds_missing,
        "known_lower_bound_tokens": agent_only_total,
    }
