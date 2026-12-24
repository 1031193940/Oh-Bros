"""Read-only audit of task outcomes and recurring findings in a v4 or v5 ledger."""

from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from collections.abc import Iterator, Mapping
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from oh_bros.check_rules import compute_critical_path_breakdown
from oh_bros.quality.report_parser import _verdict_from_summary
from oh_bros.storage.sqlite_ledger import Ledger, normalize_project_root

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


def _task_access_sql(conn: sqlite3.Connection | None) -> str:
    if conn is not None and conn.execute("SELECT 1 FROM pragma_table_info('tasks') WHERE name='access'").fetchone():
        return "t.access"
    return "CASE WHEN json_valid(t.brief_json) THEN json_extract(t.brief_json, '$.access') END"


def _read_snapshot(
    conn: sqlite3.Connection, repo: str | None, minimum: int,
) -> tuple[_Counts, list[dict[str, Any]]]:
    conn.row_factory = sqlite3.Row
    conn.create_function("normalize_root", 1, normalize_project_root)
    run_columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    root = "normalize_root(project_root)"
    if "norm_project_root" in run_columns:
        root = f"coalesce(nullif(norm_project_root, ''), {root})"
    runs = f"SELECT run_id, {root} AS root FROM runs"
    if repo is not None:
        runs += f" WHERE {root} = ?"
    params = (repo,) if repo is not None else ()
    counts = _Counts(runs=conn.execute(f"SELECT count(*) FROM ({runs})", params).fetchone()[0])

    access = _task_access_sql(conn)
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
    db_path: Path, *, repo: Path | str | None = None, min_occurrences: int = 2, run_id: str | None = None,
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
        db_exists = db_path.is_file()
        with _audit_connection(db_path) as conn:
            if run_id is not None:
                report.update(run_id=run_id, critical_path=compute_run_critical_path(conn, run_id),
                              token_kpis=compute_run_token_kpis(conn, run_id))
            if conn is None:
                return report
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
    """Worker usage must meet the same input/output requirements as host usage."""
    return all(
        isinstance(row.get(field), int) and not isinstance(row.get(field), bool) and row[field] >= 0
        for field in ("input_tokens", "output_tokens")
    )


_AuditSource = Ledger | Path | str | sqlite3.Connection | None


@contextmanager
def _audit_connection(source: _AuditSource) -> Iterator[sqlite3.Connection | None]:
    if source is None or isinstance(source, sqlite3.Connection):
        yield source
        return
    path = Path(source.db_path if isinstance(source, Ledger) else source).resolve()
    if not path.is_file():
        yield None
        return
    with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=2.0)) as conn:
        conn.execute("BEGIN")
        yield conn


def _query_rows(conn: sqlite3.Connection | None, query: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
    if conn is None:
        return []
    with closing(conn.cursor()) as cursor:
        cursor.row_factory = sqlite3.Row
        try:
            return [dict(row) for row in cursor.execute(query, params)]
        except sqlite3.OperationalError as exc:
            if str(exc).startswith(("no such table:", "no such column:")):
                return []
            raise


def _run_rows(conn: sqlite3.Connection | None, query: str, run_id: str) -> list[dict[str, Any]]:
    return _query_rows(conn, query, (run_id,))


def _telemetry_rows(ledger: _AuditSource, run_id: str) -> list[dict[str, Any]]:
    with _audit_connection(ledger) as conn:
        return _run_rows(conn, "SELECT * FROM telemetry WHERE run_id = ?", run_id)


def compute_run_critical_path(ledger: _AuditSource, run_id: str) -> dict[str, Any]:
    """Project F14 spans for one run onto the critical-path breakdown."""
    with _audit_connection(ledger) as conn:
        spans = _run_rows(conn, "SELECT * FROM execution_spans WHERE run_id = ?", run_id)
    return compute_critical_path_breakdown(spans)


def compute_run_token_kpis(
    ledger: _AuditSource, run_id: str, *, unique_successful_deliveries: int | None = None,
) -> dict[str, Any]:
    """Agent-only and end-to-end token KPIs sharing one successful-delivery denominator."""
    with _audit_connection(ledger) as conn:
        worker_rows = _telemetry_rows(conn, run_id)
        host_rows = _run_rows(
            conn, "SELECT input_tokens, output_tokens, attribution FROM host_usage WHERE run_id = ?", run_id,
        )
        conflicts = _run_rows(conn, """
            SELECT COUNT(DISTINCT host_call_id) AS n FROM host_usage
            WHERE run_id = ?1 AND host_call_id IN (SELECT host_call_id FROM host_usage WHERE run_id != ?1)
        """, run_id)
        host_conflicts = conflicts[0]["n"] if conflicts else 0
        access = _task_access_sql(conn)
        reports = _run_rows(conn, f"""
            SELECT count(DISTINCT task_id) FILTER (WHERE state IN ('accepted', 'findings_logged')) AS accepted,
                   count(DISTINCT task_id) AS completed
            FROM tasks t WHERE run_id = ? AND {access} != 'write' AND role != 'verify_review'
              AND state IN ('succeeded', 'accepted', 'findings_logged')
        """, run_id)
        run = _run_rows(conn, "SELECT applied_state FROM runs WHERE run_id = ?", run_id)
        deliveries = unique_successful_deliveries
        if deliveries is None:
            counts = _run_rows(conn, f"""
                SELECT count(DISTINCT t.task_id) AS n FROM tasks t JOIN runs r ON r.run_id = t.run_id
                WHERE t.run_id = ? AND {access} = 'write' AND t.role != 'verify_review'
                  AND t.state = 'accepted' AND t.integrated = 1 AND r.applied_state = 'applied'
                  AND (coalesce(r.rollback_ref, '') NOT LIKE 'manual%' OR r.rollback_ref LIKE 'manual-verified:%')
                  AND 1 = (SELECT v.passed FROM integration_verifications v
                           WHERE v.run_id = r.run_id AND v.verification_level = 'full'
                           ORDER BY v.created_at DESC, v.id DESC LIMIT 1)
            """, run_id)
            deliveries = counts[0]["n"] if counts else 0

    agent_only_total = sum(_row_io_tokens(row) for row in worker_rows)
    host_total = sum(_row_io_tokens(row) for row in host_rows)
    host_complete = bool(host_rows) and all(_host_row_complete(row) for row in host_rows)
    lower_bound = agent_only_total + host_total
    rounds_total = sum(_nonneg_int(row.get("rounds_total")) for row in worker_rows)
    rounds_missing = sum(_nonneg_int(row.get("rounds_missing_usage")) for row in worker_rows)
    worker_missing = sum(not _host_row_complete(row) for row in worker_rows)
    worker_complete = bool(worker_rows) and rounds_missing == 0 and worker_missing == 0
    strict_complete = host_complete and worker_complete
    end_to_end_total = lower_bound if strict_complete else None

    # Empty attribution is the legacy single-run marker. Promotion also requires unambiguous ownership.
    attributed = sum(row["attribution"] != "unattributed" and _host_row_complete(row) for row in host_rows)
    unattributed = sum(row["attribution"] == "unattributed" for row in host_rows)
    attribution_complete = attributed > 0 and unattributed == 0 and host_conflicts == 0
    usage_conflicts = sum(bool(row.get("usage_conflict_json")) for row in worker_rows)
    blocking_reasons = [reason for reason, blocked in (
        ("host_usage_missing", not host_rows),
        ("host_usage_missing_fields", bool(host_rows) and not host_complete),
        ("host_usage_unattributed", unattributed > 0),
        ("host_usage_conflict", host_conflicts > 0),
        ("worker_usage_missing", not worker_rows),
        ("worker_missing_fields", worker_missing > 0),
        ("rounds_missing_usage", rounds_missing > 0),
        ("usage_conflict", usage_conflicts > 0),
    ) if blocked]
    agent_only_kpi = agent_only_total / deliveries if deliveries > 0 else None
    end_to_end_kpi = (
        end_to_end_total / deliveries if deliveries > 0 and end_to_end_total is not None else None
    )
    return {
        "agent_only_total_tokens": agent_only_total,
        "agent_only_kpi": agent_only_kpi,
        "host_total_tokens": host_total,
        "host_usage_count": len(host_rows),
        "host_usage_status": "available" if host_complete else ("partial" if host_rows else "unavailable"),
        "end_to_end_total_tokens": end_to_end_total,
        "end_to_end_determinable": end_to_end_total is not None,
        "strict_end_to_end_complete": strict_complete,
        "host_usage_attributed_count": attributed,
        "host_usage_unattributed_count": unattributed,
        "host_usage_conflict_count": host_conflicts,
        "worker_missing_field_rows": worker_missing,
        "usage_conflict_count": usage_conflicts,
        "host_attribution_complete": attribution_complete,
        "promotion_evidence_complete": strict_complete and attribution_complete and usage_conflicts == 0,
        "promotion_blocking_reasons": blocking_reasons,
        "end_to_end_kpi": end_to_end_kpi,
        "unique_successful_deliveries": deliveries,
        "branch_ready_runs": int(bool(run) and run[0]["applied_state"] == "branch_ready"),
        "read_only_accepted_reports": reports[0]["accepted"] if reports else 0,
        "read_only_completed_reports": reports[0]["completed"] if reports else 0,
        "rounds_total": rounds_total,
        "rounds_missing_usage": rounds_missing,
        "known_lower_bound_tokens": lower_bound,
    }


_USAGE_INT_KEYS = ("event_count", "input_tokens", "cached_input_tokens", "uncached_input_tokens",
                    "cache_write_tokens", "output_tokens", "reasoning_output_tokens", "total_tokens", "net_tokens")


def _new_usage_bucket() -> dict[str, Any]:
    return {**dict.fromkeys(_USAGE_INT_KEYS, 0), "cost_usd": 0.0}


def _add_usage_row(bucket: dict[str, Any], row: Mapping[str, Any]) -> None:
    in_tok, cached_tok = _nonneg_int(row.get("input_tokens")), _nonneg_int(row.get("cached_input_tokens"))
    bucket["event_count"] += 1
    bucket["input_tokens"] += in_tok
    bucket["cached_input_tokens"] += cached_tok
    bucket["uncached_input_tokens"] += in_tok - cached_tok
    for k in _USAGE_INT_KEYS[4:]:
        bucket[k] += _nonneg_int(row.get(k))
    if isinstance(cost := row.get("cost_usd"), (int, float)) and not isinstance(cost, bool) and cost >= 0:
        bucket["cost_usd"] = round(bucket["cost_usd"] + float(cost), 8)


def _usage_accountable(row: Mapping[str, Any]) -> bool:
    return (row.get("isolation_reason") is None and row.get("completeness") == "complete"
            and row.get("counter_scope") != "partial_steps"
            and all(isinstance(row.get(k), int) and not isinstance(row.get(k), bool) and row[k] >= 0
                    for k in ("input_tokens", "cached_input_tokens", "output_tokens", "total_tokens", "net_tokens")))


def compute_evidence_delivery_savings(
    ledger: _AuditSource, *, baseline_run_id: str, candidate_run_id: str,
) -> dict[str, int]:
    """Positive savings, bounded by complete worker usage deltas, including retries and output.

    Pair host receipts by metadata.pair_id and source. A duplicate -> omitted establishes
    eligibility for later cache_read -> omitted at that position. C full -> cache_hit requires
    explicit enabled metadata. For B, pair each original_task_id and its proof_digest, then
    charge the entire task trajectories once, irrespective of receipt multiplicity.
    """
    runs = (baseline_run_id, candidate_run_id)
    result = dict.fromkeys(("s8_a_first_input", "s8_a_cached_reads", "s8_b_total", "s8_b_net",
                            "s8_c_cache_shift", "total_tokens_saved", "net_tokens_saved"), 0)
    with _audit_connection(ledger) as conn:
        usage = _query_rows(conn, "SELECT * FROM usage_events WHERE run_id IN (?,?) AND source='worker'", runs)
        receipts = _query_rows(conn, "SELECT * FROM evidence_delivery WHERE run_id IN (?,?) ORDER BY usage_event_id", runs)
    events = {u["id"]: u for u in usage}
    if (baseline_run_id == candidate_run_id or {u["run_id"] for u in usage} != set(runs)
            or any(not _usage_accountable(u) or not u["lifecycle_id"] for u in usage)):
        return result

    def delta(rows: list[dict[str, Any]], field: str) -> int:
        return sum(r[field] if r["run_id"] == baseline_run_id else -r[field] for r in rows)

    pairs: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
    identity = ("run_id", "task_id", "attempt", "session_key", "counter_epoch")
    for row in receipts:
        try:
            meta = json.loads(row["metadata_json"])
        except (ValueError, TypeError):
            continue
        event = events.get(row["usage_event_id"])
        if (not event or any(row[k] != event[k] for k in identity) or row["transport_confirmed"] != 1
                or not row["source_digest"] or row["role"] not in ("implement", "worker")
                or not isinstance(meta, dict) or not isinstance(meta.get("pair_id"), str) or not meta["pair_id"]
                or meta.get("bypass_reason") is not None or meta.get("session_active", True) is not True):
            continue
        original = meta.get("original_task_id", row["task_id"])
        if not isinstance(original, str) or not original:
            continue
        row["meta"] = meta
        row["event"] = event
        key = (row["strategy"], meta["pair_id"], original, event["adapter"], event["phase_id"],
               row["source_digest"], row["rel_path"], row["start_line"], row["end_line"])
        pairs[key].append(row)

    trajectories: dict[str, set[str]] = {run: set() for run in runs}
    matched = 0
    spans = []
    for key, rows in pairs.items():
        if len(rows) != 2 or {r["run_id"] for r in rows} != set(runs):
            continue
        a, b = sorted(rows, key=lambda r: r["run_id"] == candidate_run_id)
        strategy, _, original, *_ = key
        if strategy == "S8-B":
            proof = a["meta"].get("proof_digest")
            if (a["task_id"] == original and isinstance(proof, str) and proof and proof == b["meta"].get("proof_digest")
                    and a["delivered_mode"] == "full" and b["delivered_mode"] == "merged"):
                matched += 2
                for r in rows:
                    trajectories[r["run_id"]].add(r["task_id"])
        elif (a["task_id"] == b["task_id"] == original and a["attempt"] == b["attempt"]
              and strategy in ("S8-A", "S8-C")):
            spans.append((a, b))

    claimed: set[int] = set()
    if (matched == sum(r["strategy"] == "S8-B" for r in receipts)
            and len(trajectories[baseline_run_id]) > len(trajectories[candidate_run_id]) > 0):
        trace = [u for u in usage if u["task_id"] in trajectories[u["run_id"]]]
        if sum(1 if u["run_id"] == baseline_run_id else -1 for u in trace) > 0:
            claimed = {u["id"] for u in trace}
            result["s8_b_total"] = delta(trace, "total_tokens")
            result["s8_b_net"] = delta(trace, "net_tokens")

    # A request can have several spans, but its provider delta has only one budget.
    partners: dict[int, int] = {}
    used: dict[int, list[tuple[int, int]]] = defaultdict(list)
    first: dict[tuple[Any, ...], tuple[int, int]] = {}
    spent: dict[tuple[int, str], int] = defaultdict(int)
    for a, b in sorted(spans, key=lambda pair: pair[0]["usage_event_id"]):
        left, right = a["event"], b["event"]
        i, j = left["id"], right["id"]
        lo, hi = a["token_span_start"], a["token_span_end"]
        if (i in claimed or j in claimed or partners.get(i, j) != j or partners.get(j, i) != i
                or not isinstance(lo, int) or not isinstance(hi, int) or not 0 <= lo < hi <= left["input_tokens"]
                or (lo, hi) != (b["token_span_start"], b["token_span_end"])
                or any(lo < end and start < hi for start, end in used.get(i, []))):
            continue
        inputs = left["input_tokens"] - right["input_tokens"]
        cached = left["cached_input_tokens"] - right["cached_input_tokens"]
        position = (a["task_id"], a["attempt"], a["session_key"], a["counter_epoch"], b["session_key"],
                    b["counter_epoch"], a["source_digest"], a["rel_path"], a["start_line"], a["end_line"], lo, hi)
        if a["strategy"] == "S8-A" and b["delivered_mode"] == "omitted":
            if a["delivered_mode"] == "duplicate" and position not in first:
                bucket, limit = "s8_a_first_input", inputs - cached
            elif a["delivered_mode"] == "cache_read" and position in first:
                prev_i, prev_j = first[position]
                if i <= prev_i or j <= prev_j:
                    continue
                bucket, limit = "s8_a_cached_reads", cached
            else:
                continue
            limit = min(limit - spent[i, bucket], inputs - spent[i, "input"])
        elif (a["strategy"] == "S8-C" and inputs == 0 and left["output_tokens"] == right["output_tokens"]
              and a["delivered_mode"] == "full" and b["delivered_mode"] == "cache_hit"
              and b["meta"].get("enabled") is True):
            bucket, limit = "s8_c_cache_shift", -cached - spent[i, "s8_c_cache_shift"]
        else:
            continue
        amount = min(hi - lo, limit)
        if amount > 0:
            if bucket == "s8_a_first_input":
                first[position] = (i, j)
            partners[i], partners[j] = j, i
            used[i].append((lo, hi))
            spent[i, bucket] += amount
            spent[i, "input"] += amount
            result[bucket] += amount
    # Limit each pair independently before applying the run-wide cap for extra calls.
    total, net = result["s8_b_total"], result["s8_b_net"]
    for i in used:
        request = [events[i], events[partners[i]]]
        cold = spent[i, "s8_a_first_input"]
        total += min(cold + spent[i, "s8_a_cached_reads"], delta(request, "total_tokens"))
        net += min(cold + spent[i, "s8_c_cache_shift"], delta(request, "net_tokens"))
    result["total_tokens_saved"] = max(0, min(total, delta(usage, "total_tokens")))
    result["net_tokens_saved"] = max(0, min(net, delta(usage, "net_tokens")))
    return result


def _reconcile_tags(row: Mapping[str, Any]) -> tuple[tuple[Any, ...], ...]:
    s = ("s", row.get("source"), row.get("adapter"), row.get("session_key"), row.get("counter_epoch"))
    if row.get("task_id") is not None and row.get("attempt") is not None:
        return (s, ("a", row.get("source"), row.get("adapter"), row.get("run_id"), row.get("task_id"), row.get("attempt")))
    return (s,)


def compute_lifecycle_token_kpis(
    ledger: _AuditSource, lifecycle_id: str | None = None, *, run_id: str | None = None,
) -> dict[str, Any]:
    """Aggregate normalized v2 `usage_events` by lifecycle_id and/or run_id without mutating the DB."""
    filters = [(c, v) for c, v in (("lifecycle_id", lifecycle_id), ("run_id", run_id)) if v is not None]
    where = " WHERE " + " AND ".join(f"{c} = ?" for c, _ in filters) if filters else ""
    with _audit_connection(ledger) as conn:
        rows = _query_rows(conn, "SELECT * FROM usage_events" + where + " ORDER BY id", tuple(v for _, v in filters))
    cum_max: dict[tuple[Any, ...], int] = {}
    for row in rows:
        if _usage_accountable(row) and row.get("counter_scope") == "session_cumulative":
            for tag in _reconcile_tags(row):
                cum_max[tag] = max(cum_max.get(tag, -1), int(row.get("id") or 0))
    totals = _new_usage_bucket()
    groups: dict[str, dict[str, dict[str, Any]]] = {k: {} for k in ("source", "phase_id", "run_id", "adapter")}
    reasons: dict[str, int] = {}
    accounted = isolated = reconciled_partial = unreconciled_partial = 0
    for row in rows:
        if _usage_accountable(row):
            accounted += 1
            _add_usage_row(totals, row)
            for col, mapping in groups.items():
                _add_usage_row(mapping.setdefault(str(row.get(col) or "unknown"), _new_usage_bucket()), row)
        elif row.get("counter_scope") == "partial_steps":
            if any(cum_max.get(tag, -1) > int(row.get("id") or 0) for tag in _reconcile_tags(row)):
                reconciled_partial += 1
            else:
                unreconciled_partial += 1
                isolated += 1
                reasons["partial_steps_unreconciled"] = reasons.get("partial_steps_unreconciled", 0) + 1
        else:
            isolated += 1
            r = str(row.get("isolation_reason") or "incomplete")
            reasons[r] = reasons.get(r, 0) + 1
    complete = accounted > 0 and isolated == 0
    host_b, worker_b = groups["source"].get("host", _new_usage_bucket()), groups["source"].get("worker", _new_usage_bucket())
    return {
        "lifecycle_id": lifecycle_id, "run_id": run_id,
        "run_ids": sorted({str(r["run_id"]) for r in rows if r.get("run_id")}),
        **{k: v for k, v in totals.items() if k != "event_count"},
        "event_count": len(rows), "accounted_event_count": accounted, "isolated_event_count": isolated,
        "reconciled_partial_steps_count": reconciled_partial, "unreconciled_partial_steps_count": unreconciled_partial,
        "isolation_reasons": dict(sorted(reasons.items())), "complete": complete, "certifiable": complete,
        "blocking_reasons": (["no_usage_events"] if accounted == 0 and isolated == 0 else []) + sorted(reasons),
        "host_total_tokens": host_b["total_tokens"], "host_net_tokens": host_b["net_tokens"],
        "worker_total_tokens": worker_b["total_tokens"], "worker_net_tokens": worker_b["net_tokens"],
        "by_source": groups["source"], "by_phase": groups["phase_id"],
        "by_run": groups["run_id"], "by_adapter": groups["adapter"],
    }
