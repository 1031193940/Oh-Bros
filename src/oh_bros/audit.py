"""Read-only audit of task outcomes and recurring findings in a v4 or v5 ledger."""

from __future__ import annotations

import json
import math
import sqlite3
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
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
                              token_kpis=compute_run_token_kpis(conn, run_id),
                              lifecycle_token_kpis=compute_lifecycle_token_kpis(conn, run_id=run_id))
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
        # Phase 4 R2-09: ignore S8-B planning rows (`strategy="S8-B-plan"` or legacy `attempt == 0`).
        if row["strategy"] == "S8-B-plan" or (row["strategy"] == "S8-B" and int(row.get("attempt") or 0) == 0):
            continue
        row["meta"] = meta
        row["event"] = event
        # Support cross-run stable experiment key `(pair_id, delivery_unit_id, logical_slice_id, attempt)`
        # so distinct runs with distinct global `tasks.task_id` primary keys still pair cleanly!
        unit_id = meta.get("delivery_unit_id")
        slice_id = meta.get("logical_slice_id")
        if isinstance(unit_id, str) and unit_id and isinstance(slice_id, str) and slice_id:
            stable_entity: Any = ("exp", unit_id, slice_id, int(row["attempt"]))
            row["_stable_key"] = stable_entity
        else:
            stable_entity = original
            row["_stable_key"] = None
        key = (row["strategy"], meta["pair_id"], stable_entity, event["adapter"], event["phase_id"],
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
            entity_ok = (a["_stable_key"] is not None and a["_stable_key"] == b["_stable_key"]) or (a["task_id"] == original)
            if (entity_ok and isinstance(proof, str) and proof and proof == b["meta"].get("proof_digest")
                    and a["delivered_mode"] == "full" and b["delivered_mode"] == "merged"):
                matched += 2
                for r in rows:
                    trajectories[r["run_id"]].add(r["task_id"])
        elif strategy in ("S8-A", "S8-C"):
            stable_ok = (
                (a["_stable_key"] is not None and a["_stable_key"] == b["_stable_key"])
                or (a["task_id"] == b["task_id"] == original and a["attempt"] == b["attempt"])
            )
            if stable_ok:
                spans.append((a, b))

    claimed: set[int] = set()
    s8_b_exec_total = sum(
        r["strategy"] == "S8-B" and int(r.get("attempt") or 0) > 0 for r in receipts
    )
    if (matched == s8_b_exec_total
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
    return _lifecycle_usage(rows, lifecycle_id, run_id)


def _lifecycle_usage(rows: list[dict[str, Any]], lifecycle_id: str | None, run_id: str | None) -> dict[str, Any]:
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


_LIFECYCLE_LIMITS = {"W": 632.0, "T": 210_000_000, "N": 9_090_000}
_FIXED_LABELS = ("inputs", "hardware", "dependencies", "model", "family", "budget", "human_boundaries")
_FIXED_LISTS = ("tasks", "business_outputs", "deliveries", "failures", "cancellations", "reopens")


def _label(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _lifecycle_arm(conn: sqlite3.Connection | None, arm: Mapping[str, Any]) -> dict[str, Any]:
    """Reconcile independent meter totals against the ledger's unique normalized events."""
    lid = arm["lifecycle_id"]
    if not _label(lid) or arm["provenance"] != "measured":
        raise ValueError("missing measured lifecycle")
    if not all(_label(arm[k]) for k in _FIXED_LABELS) or arm["cache_state"] not in ("cold", "hot"):
        raise ValueError("invalid conditions")
    for key in (*_FIXED_LISTS, "run_ids"):
        items = arm[key]
        if not isinstance(items, list) or not all(map(_label, items)) or (
            not items and key not in ("failures", "cancellations", "reopens")
        ):
            raise ValueError(f"invalid {key}")
    coverage = arm["ac_coverage"]
    if not isinstance(coverage, dict) or not coverage or not all(
        _label(k) and type(v) is int and v > 0 for k, v in coverage.items()
    ):
        raise ValueError("missing AC evidence")
    if not all(type(arm[k]) in (float, int) and math.isfinite(arm[k]) and arm[k] >= 0
               for k in ("started_at", "W", "foreground_minutes", "background_minutes")) or not arm["W"]:
        raise ValueError("invalid wall clock")
    expected = arm["event_counts"]
    if (not isinstance(expected, dict) or set(expected) != {"host", "worker"}
            or not all(type(v) is int and v > 0 for v in (arm["T"], arm["N"], *expected.values()))):
        raise ValueError("invalid counters")
    rows = _query_rows(conn, "SELECT * FROM usage_events WHERE lifecycle_id=? ORDER BY id", (lid,))
    usage = _lifecycle_usage(rows, lid, None)
    errors = list(usage["blocking_reasons"])
    if len(usage["run_ids"]) != 9 or sorted(arm["run_ids"]) != usage["run_ids"] or len(usage["by_run"]) != 9:
        errors.append("run coverage")
    elif _query_rows(conn, """SELECT 1 FROM usage_events WHERE run_id IN (?,?,?,?,?,?,?,?,?)
                               AND lifecycle_id != ? LIMIT 1""", (*arm["run_ids"], lid)):
        errors.append("usage split across lifecycles")
    if arm["delivery_gate_passed"] is not True:
        errors.append("delivery gate")
    identities = set()
    for row in rows:
        identity = tuple(row[k] for k in ("source", "adapter", "session_key", "counter_epoch", "counter_stream", "event_id"))
        if (identity in identities or row["run_id"] not in arm["run_ids"]
                or not all(_label(row[k]) for k in ("session_key", "counter_stream", "event_id", "adapter", "phase_id"))):
            errors.append("duplicate or invalid usage identity")
            break
        identities.add(identity)
        if row["counter_scope"] == "partial_steps":
            continue  # Only later reconciled snapshots qualify in _lifecycle_usage.
        if (not _usage_accountable(row) or row["counter_scope"] not in ("turn_delta", "session_cumulative")
                or row["source"] not in ("host", "worker") or row["adapter"] == "unknown"
                or (row["counter_scope"] == "session_cumulative" and type(row["sequence"]) is not int)
                or (row.get("reasoning_output_tokens") or 0) > row["output_tokens"]
                or (row.get("cache_write_tokens") or 0) > row["input_tokens"] - row["cached_input_tokens"]
                or row["cached_input_tokens"] > row["input_tokens"]
                or row["total_tokens"] != row["input_tokens"] + row["output_tokens"]
                or row["net_tokens"] != row["total_tokens"] - row["cached_input_tokens"]):
            errors.append("invalid usage event")
            break
    raw = {k: arm[k] for k in ("lifecycle_id", "started_at", "W", "T", "N", "foreground_minutes",
                               "background_minutes", "run_ids", "ac_coverage", "event_counts", *_FIXED_LISTS)}
    for side in ("host", "worker"):
        b = usage["by_source"].get(side, _new_usage_bucket())
        raw[side] = dict(U=b["uncached_input_tokens"], R=b["cached_input_tokens"], O=b["output_tokens"],
                         event_count=b["event_count"])
        if b["event_count"] != expected[side] or not b["total_tokens"]:
            errors.append(f"{side} usage incomplete")
    residual = dict(W=math.fsum((arm["W"], -arm["foreground_minutes"], -arm["background_minutes"])),
                    T=arm["T"] - usage["total_tokens"], N=arm["N"] - usage["net_tokens"])
    if abs(residual["W"]) > 1e-9 or residual["T"] or residual["N"]:
        errors.append("unreconciled totals")
    return dict(raw, deduplicated_event_count=usage["accounted_event_count"], unattributed_residual=residual,
                errors=errors)


def _evaluate_lifecycle_pairs(ledger: _AuditSource, pairs: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Evaluate all ordered pairs in a single audit snapshot. Never average away a failed arm."""
    reports: list[dict[str, Any]] = []
    if not isinstance(pairs, (list, tuple)):
        return dict(status="unverified", certified=False, pairs=[], missing=["ordered pairs required"])
    missing = ["need at least three measured pairs"] if len(pairs) < 3 else []
    fixed: dict[str, Any] = {}
    seen: set[str] = set()
    previous_first = ""
    previous_end = 0.0
    with _audit_connection(ledger) as conn:
        for index, pair in enumerate(pairs, 1):
            errors: list[str] = []
            report: dict[str, Any] = dict(pair=index, errors=errors)
            reports.append(report)
            try:
                for name in ("baseline", "candidate"):
                    arm = pair[name]
                    metrics = report[name] = _lifecycle_arm(conn, arm)
                    errors.extend(f"{name}: {reason}" for reason in metrics["errors"])
                    if arm["lifecycle_id"] in seen:
                        errors.append("repeated lifecycle")
                    seen.add(arm["lifecycle_id"])
                    for key in (*_FIXED_LABELS, *_FIXED_LISTS, "cache_state"):
                        if fixed.setdefault(key, arm[key]) != arm[key]:
                            errors.append(f"non-equivalent {key}")
                order = sorted(("baseline", "candidate"), key=lambda n: report[n]["started_at"])
                report["order"] = order
                if order[0] == previous_first or ("order" in pair and pair["order"] != order):
                    errors.append("non-alternating order")
                previous_first = order[0]
                for name in order:
                    if report[name]["started_at"] < previous_end:
                        errors.append("overlapping or reordered runs")
                    previous_end = report[name]["started_at"] + report[name]["W"] * 60
                ac = pair["baseline"]["ac_coverage"]
                candidate = pair["candidate"]["ac_coverage"]
                if fixed.setdefault("ac", ac) != ac or any(candidate.get(k, 0) < v for k, v in ac.items()):
                    errors.append("AC coverage reduced or baseline changed")
                base, cand = report["baseline"], report["candidate"]
                report["savings"] = {k: base[k] - cand[k] for k in _LIFECYCLE_LIMITS}
                report["net_reduction"] = {k: v / base[k] for k, v in report["savings"].items()}
                for k, limit in _LIFECYCLE_LIMITS.items():
                    if cand[k] > limit or 2 * cand[k] > base[k]:
                        errors.append(f"{k} gate")
            except (KeyError, TypeError, ValueError, OverflowError, sqlite3.Error) as exc:
                missing.append(f"pair {index}: {exc}")
    status = "unverified" if missing else "failed" if any(r["errors"] for r in reports) else "certified"
    return dict(status=status, certified=status == "certified", pairs=reports, missing=missing,
                conditions={k: v for k, v in fixed.items() if k in (*_FIXED_LABELS, "cache_state")})


def reconcile_expected_dispatches(
    ledger: _AuditSource,
    run_dir: Path,
    run_id: str,
) -> dict[str, Any]:
    """Bidirectionally reconcile `<run_dir>/dispatch_journal.jsonl` against ledger usage/spans (R2-09).

    - Proven `pre_dispatch_abort` records are excluded from the expected sent denominator.
    - Missing terminal state (dangling `intent`), conflicting terminal states, `unknown`,
      corrupt journal lines, sent dispatches missing usage, or worker usage lacking a sent
      dispatch record all set `certifiable = False`.
    """
    from oh_bros.storage.dispatch_journal import build_expected_dispatches

    journal = build_expected_dispatches(run_dir)
    errors = list(journal["errors"])
    with _audit_connection(ledger) as conn:
        usage_rows = _query_rows(
            conn,
            "SELECT id, task_id, attempt, source, completeness, isolation_reason FROM usage_events WHERE run_id = ?",
            (run_id,),
        )
    worker_usage_keys: set[tuple[str, int]] = set()
    partial_usage_ids: list[int] = []
    for row in usage_rows:
        if row.get("source") == "worker" and row.get("task_id") and row.get("attempt") is not None:
            worker_usage_keys.add((str(row["task_id"]), int(row["attempt"])))
        if row.get("completeness") != "complete" or row.get("isolation_reason"):
            partial_usage_ids.append(int(row["id"]))

    sent_keys = {(str(d["task_id"]), int(d["attempt"])) for d in journal["expected_sent"]}
    missing_usage = sorted(sent_keys - worker_usage_keys)
    unlogged_usage = sorted(worker_usage_keys - sent_keys) if journal["exists"] else []
    if missing_usage:
        errors.append(f"sent_without_usage:{missing_usage}")
    if unlogged_usage:
        errors.append(f"usage_without_sent_dispatch:{unlogged_usage}")
    if partial_usage_ids:
        errors.append(f"partial_or_isolated_usage:{partial_usage_ids}")

    certifiable = (
        bool(journal["certifiable"])
        and not missing_usage
        and not unlogged_usage
        and not partial_usage_ids
    )
    return {
        "run_id": run_id,
        "journal_exists": journal["exists"],
        "certifiable": certifiable,
        "expected_sent_count": len(journal["expected_sent"]),
        "aborted_pre_dispatch_count": len(journal["aborted_pre_dispatch"]),
        "missing_usage": missing_usage,
        "unlogged_usage": unlogged_usage,
        "partial_usage_ids": partial_usage_ids,
        "errors": errors,
    }
