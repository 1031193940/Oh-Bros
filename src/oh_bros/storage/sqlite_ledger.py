"""SQLite WAL ledger with idempotent task creation, revision CAS, fencing leases and an aging priority lease queue.

Schema history:
- v1: M1 tables (runs/tasks/leases/agents_cache/circuit_breakers/decisions/telemetry)
- v2: M2 columns + scope_leases / baselines / integration_log / cleanup_queue
- v3: FIFO shared-pool `lease_queue`, cross-process `apply_locks`, normalized project roots, provider-channel
      columns and queue/integration bookkeeping columns.
- v4: governance columns — same-root-cause streak (`last_failure_sig`, `failure_streak`, `last_counted_attempt`),
      `continue_count` cap, and decision audit (`decisions.failure_sig`, `decisions.override_reason`).
- v5: Integration proofs, recurring findings, task access, and competing groups.
- v6: Per-attempt phase timings (`attempt_phases`), per-check runs (`check_runs`), monotonic `risk_ratchet`,
      and enriched `telemetry` (`task_id`, `run_id`, `tool_use_count`, `input_tokens`, `output_tokens`).
- v7: Mission queue, run ownership, logical workspaces and lease priorities.
"""

from __future__ import annotations

import hashlib
import json
import os
import posixpath
import re
import secrets
import sqlite3
import sys
import threading
import time
import uuid
from contextlib import closing, contextmanager, nullcontext, suppress
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from functools import cache
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping, Sequence

from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AttemptPhaseTimings,
    BreakerState,
    CircuitBreakerRecord,
    DecisionKind,
    FailureKind,
    IntegrationObservationRecord,
    ProjectContract,
    RiskLevel,
    SelfCheckReceipt,
    TaskBrief,
    TaskExecutionResult,
    TASK_DIGEST_MAX_BYTES,
    TaskProfile,
    TaskRole,
    TaskState,
    UsageEvent,
    VerificationCheckResult,
    load_perf_rollout_config,
    normalize_task_profile,
    utc_now_iso,
    validate_run_id as validate_run_id,
)
from oh_bros.contracts import VerificationConfig
from oh_bros.check_rules import (
    parse_task_dependency_ids, unmet_transitive_dependencies,
    classify_check_kind, evaluate_refactor_behavioral_pin, normalize_pattern,
    path_matches_any, resolve_check_mode, scopes_overlap, compute_spec_digest,
    collect_target_author_families, disjoint_review_pairs, evaluate_reviewer_independence,
    integration_review_evidence_trusted, reviewer_family_union,
    extract_task_author_families as extract_task_author_families, normalize_family,
)
from oh_bros.paths import OhBrosPaths
from oh_bros.runtime_primitives import _next_liveness_record
from oh_bros.storage import host_context
from oh_bros.storage.host_context import (
    _UNRESOLVED_JOB_TASKS,
    STOPPING_INTENT_ACTIONS,
    append_intent_log_entry,
    compute_effective_objective_sha256,
    read_intent_log,
    resolve_intent_state,
    validate_intent_amendment,
)

SCHEMA_VERSION = 7
FEATURE_CAPABILITIES: dict[str, tuple[int, dict[str, Any]]] = {
    "async_integration": (1, {"mode": "one_shot_drain", "pending_merge_fenced": True}),
    "atomic_lineage_v2_1": (1, {"atomic_decisions": True, "supersede_lineage": True}),
}
LEASE_QUEUE_AGING_SECONDS = 120.0

MAX_CONTINUES = 2
SAME_ROOT_CAUSE_LIMIT = 2
FENCE_LEASE_PREFIX = "__fence__:"
_ADJUDICATION_DISPOSITIONS = frozenset({"accepted_risk", "out_of_scope", "deferred", "false_positive"})
_ADJUDICATION_SEVERITIES = ("blocker", "high", "medium", "low", "info")

# `oh_bros_prepare_dag` installs its per-batch `created_out` list here. `prepare_task` records a
# task ID at the exact instant the INSERT commits, so a crash between creation and the prepare
# receipt (ratchet/triage/worktree steps) can never strand a task outside the DAG rollback set.
_CREATED_TASK_SINK: ContextVar[list[str] | None] = ContextVar(
    "oh_bros_created_task_sink", default=None
)


def _record_created_task(task_id: str) -> None:
    sink = _CREATED_TASK_SINK.get()
    if sink is not None and task_id not in sink:
        sink.append(task_id)

# Write tasks in these states still own their write-scope lease (retryable / undecided / in flight).
ACTIVE_SCOPE_STATES: tuple[str, ...] = (
    TaskState.PREPARED.value,
    TaskState.QUEUED.value,
    TaskState.RUNNING.value,
    TaskState.SUCCEEDED.value,
    TaskState.INTERRUPTED.value,
    TaskState.FAILED.value,
    TaskState.NEEDS_DECISION.value,
)
# States from which a new attempt may be claimed.
CLAIMABLE_STATES: tuple[str, ...] = (
    TaskState.PREPARED.value,
    TaskState.QUEUED.value,
    TaskState.INTERRUPTED.value,
    TaskState.FAILED.value,
)
# Immutable terminal outcomes: a late attempt commit / decision must never overwrite these.
TERMINAL_TASK_STATES: tuple[str, ...] = (
    TaskState.CANCELLED.value,
    TaskState.ACCEPTED.value,
    TaskState.FINDINGS_LOGGED.value,
    TaskState.SUPERSEDED.value,
)
# Terminal decisions that must never be overwritten by a late decision. `accepted` is intentionally
# excluded: an accepted (merged) task may still be reopened via continue/reroute/cancel for
# merge-conflict recovery, while worker commits and queueing remain guarded by TERMINAL_TASK_STATES.
DECISION_IMMUTABLE_STATES: tuple[str, ...] = (
    TaskState.CANCELLED.value,
    TaskState.FINDINGS_LOGGED.value,
    TaskState.SUPERSEDED.value,
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS schema_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    project_root TEXT NOT NULL,
    objective TEXT NOT NULL DEFAULT '',
    base_commit TEXT,
    status TEXT NOT NULL DEFAULT 'active',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    integration_verify_gen INTEGER NOT NULL DEFAULT 0,
    lifecycle_id TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS run_leases (
    run_id TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
    owner_id TEXT NOT NULL,
    holder_kind TEXT NOT NULL DEFAULT 'host',
    acquired_at TEXT NOT NULL,
    heartbeat_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    takeover_reason TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS context_changes (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    entity_kind TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 0,
    attempt INTEGER NOT NULL DEFAULT 0,
    change_kind TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_context_changes_run_seq ON context_changes(run_id, seq);

CREATE TABLE IF NOT EXISTS tasks (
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
    author_families_json TEXT NOT NULL DEFAULT '[]',
    UNIQUE(run_id, request_id),
    FOREIGN KEY(run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_tasks_run_state ON tasks(run_id, state);

CREATE TABLE IF NOT EXISTS native_dispatch_grants (
    token_sha256 TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
    agent_id TEXT NOT NULL,
    purpose TEXT NOT NULL CHECK (purpose IN ('prepare', 'running')),
    target_attempt INTEGER NOT NULL,
    expected_revision INTEGER NOT NULL,
    issued_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    consumed_at TEXT,
    consumed_payload_sha256 TEXT,
    consumed_response_json TEXT,
    invalidated_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_native_dispatch_active ON native_dispatch_grants(task_id)
    WHERE consumed_at IS NULL AND invalidated_at IS NULL;

CREATE TABLE IF NOT EXISTS leases (
    slot_id TEXT PRIMARY KEY,
    account_key TEXT NOT NULL,
    task_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    pid INTEGER NOT NULL,
    heartbeat_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_leases_account ON leases(account_key);

CREATE TABLE IF NOT EXISTS agents_cache (
    agent_id TEXT PRIMARY KEY,
    record_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS circuit_breakers (
    breaker_key TEXT PRIMARY KEY,
    record_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS half_open_probes (
    breaker_key TEXT PRIMARY KEY REFERENCES circuit_breakers(breaker_key) ON DELETE CASCADE,
    owner TEXT NOT NULL,
    expires_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    decision TEXT NOT NULL,
    feedback TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS telemetry (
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
    created_at TEXT NOT NULL,
    cached_input_tokens INTEGER,
    reasoning_output_tokens INTEGER
);

CREATE INDEX IF NOT EXISTS idx_telemetry_agent_role ON telemetry(agent_id, role);

CREATE TABLE IF NOT EXISTS execution_spans (
    span_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, task_id TEXT, attempt INTEGER, parent_id TEXT,
    waits_on_json TEXT NOT NULL DEFAULT '[]', phase TEXT NOT NULL, clock_domain TEXT NOT NULL DEFAULT 'host_mono',
    start_s REAL NOT NULL, end_s REAL, outcome TEXT NOT NULL DEFAULT 'ok', created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_execution_spans_run ON execution_spans(run_id, start_s);

CREATE TABLE IF NOT EXISTS host_usage (
    id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, host_call_id TEXT NOT NULL,
    attribution TEXT NOT NULL DEFAULT '', input_tokens INTEGER, cached_input_tokens INTEGER, output_tokens INTEGER,
    reasoning_output_tokens INTEGER, cost_usd REAL, source TEXT NOT NULL DEFAULT '',
    outcome TEXT NOT NULL DEFAULT 'ok', created_at TEXT NOT NULL, UNIQUE(run_id, host_call_id)
);

CREATE TABLE IF NOT EXISTS telemetry_legacy_archive (
    original_id INTEGER PRIMARY KEY, task_id TEXT, attempt INTEGER, row_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS issued_attempts (
    task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE, attempt INTEGER NOT NULL,
    PRIMARY KEY(task_id, attempt)
);

CREATE TABLE IF NOT EXISTS scope_leases (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    pattern TEXT NOT NULL,
    acquired_at TEXT NOT NULL,
    FOREIGN KEY(run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_scope_leases_run ON scope_leases(run_id, task_id);

CREATE TABLE IF NOT EXISTS integration_verifications (
    id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, integration_state_id TEXT NOT NULL,
    spec_digest TEXT NOT NULL DEFAULT '', passed INTEGER NOT NULL, checks_json TEXT NOT NULL DEFAULT '[]',
    detail TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL,
    verification_level TEXT NOT NULL DEFAULT 'full',
    UNIQUE(run_id, integration_state_id, spec_digest, verification_level)
);

CREATE TABLE IF NOT EXISTS finding_patterns (
    id INTEGER PRIMARY KEY AUTOINCREMENT, norm_project_root TEXT NOT NULL, pattern_key TEXT NOT NULL,
    category TEXT NOT NULL DEFAULT '', severity TEXT NOT NULL DEFAULT 'medium', summary TEXT NOT NULL DEFAULT '',
    suggested_check TEXT NOT NULL DEFAULT '', occurrences INTEGER NOT NULL DEFAULT 1, last_run_id TEXT NOT NULL DEFAULT '',
    last_seen_at TEXT NOT NULL, created_at TEXT NOT NULL, UNIQUE(norm_project_root, pattern_key)
);
CREATE TABLE IF NOT EXISTS finding_pattern_events (
    norm_project_root TEXT NOT NULL, pattern_key TEXT NOT NULL, event_key TEXT NOT NULL, created_at TEXT NOT NULL,
    PRIMARY KEY(norm_project_root, pattern_key, event_key)
);

CREATE TABLE IF NOT EXISTS finding_adjudications (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    finding_key TEXT NOT NULL,
    severity TEXT NOT NULL DEFAULT 'medium',
    disposition TEXT NOT NULL,
    rationale TEXT NOT NULL DEFAULT '',
    decided_by TEXT NOT NULL DEFAULT 'user',
    created_at TEXT NOT NULL,
    UNIQUE(run_id, finding_key),
    FOREIGN KEY(run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_finding_adjudications_run
    ON finding_adjudications(run_id, finding_key);

CREATE TABLE IF NOT EXISTS baselines (
    repo_hash TEXT NOT NULL,
    base_commit TEXT NOT NULL,
    check_id TEXT NOT NULL,
    exit_code INTEGER NOT NULL,
    failed_cases_json TEXT NOT NULL DEFAULT '[]',
    excerpt TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    PRIMARY KEY (repo_hash, base_commit, check_id)
);

CREATE TABLE IF NOT EXISTS integration_log (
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

CREATE TABLE IF NOT EXISTS cleanup_queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    path TEXT NOT NULL UNIQUE,
    mode TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    retries INTEGER NOT NULL DEFAULT 0,
    next_retry_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lease_queue (
    ticket INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL UNIQUE,
    bucket_key TEXT NOT NULL,
    pid INTEGER NOT NULL,
    enqueued_at TEXT NOT NULL,
    heartbeat_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_lease_queue_bucket_ticket ON lease_queue(bucket_key, ticket);

CREATE TABLE IF NOT EXISTS apply_locks (
    norm_project_root TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    pid INTEGER NOT NULL,
    acquired_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS attempt_phases (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    agent_id TEXT NOT NULL DEFAULT '',
    prepare_s REAL NOT NULL DEFAULT 0.0,
    worktree_s REAL NOT NULL DEFAULT 0.0,
    hydrate_s REAL NOT NULL DEFAULT 0.0,
    ttft_s REAL NOT NULL DEFAULT 0.0,
    agent_exec_s REAL NOT NULL DEFAULT 0.0,
    checks_s REAL NOT NULL DEFAULT 0.0,
    replay_s REAL NOT NULL DEFAULT 0.0,
    integration_s REAL NOT NULL DEFAULT 0.0,
    total_s REAL NOT NULL DEFAULT 0.0,
    dead_air_s REAL NOT NULL DEFAULT 0.0,
    process_warm_hit INTEGER NOT NULL DEFAULT 0,
    session_resume_hit INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    UNIQUE(task_id, attempt)
);

CREATE INDEX IF NOT EXISTS idx_attempt_phases_run_task ON attempt_phases(run_id, task_id);

CREATE TABLE IF NOT EXISTS check_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    check_id TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT '',
    exit_code INTEGER NOT NULL,
    passed INTEGER NOT NULL,
    duration_s REAL NOT NULL DEFAULT 0.0,
    cache_hit INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_check_runs_task_attempt ON check_runs(task_id, attempt);

CREATE TABLE IF NOT EXISTS risk_ratchet (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    trigger_id TEXT NOT NULL,
    old_risk TEXT NOT NULL,
    new_risk TEXT NOT NULL,
    evidence_ref TEXT NOT NULL DEFAULT '',
    detail TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_risk_ratchet_task ON risk_ratchet(task_id, id);

CREATE TABLE IF NOT EXISTS queue_global_config (
    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    max_concurrent INTEGER NOT NULL DEFAULT 1 CHECK (max_concurrent IN (1,2)),
    paused INTEGER NOT NULL DEFAULT 0 CHECK (paused IN (0,1)),
    cooldown_until TEXT,
    cooldown_reason TEXT NOT NULL DEFAULT '',
    watcher_pid INTEGER,
    watcher_expires_at TEXT,
    updated_at TEXT NOT NULL
);
INSERT OR IGNORE INTO queue_global_config(singleton_id, updated_at)
VALUES (1, strftime('%Y-%m-%dT%H:%M:%fZ','now'));

CREATE TABLE IF NOT EXISTS queue_workspace_policies (
    norm_project_root TEXT PRIMARY KEY NOT NULL,
    project_root TEXT NOT NULL,
    paused INTEGER NOT NULL DEFAULT 0 CHECK (paused IN (0,1)),
    p4_staging_client TEXT,
    last_seen_head TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS queue_items (
    item_id TEXT PRIMARY KEY NOT NULL,
    norm_project_root TEXT NOT NULL REFERENCES queue_workspace_policies(norm_project_root),
    subdir_hint TEXT NOT NULL DEFAULT '',
    prompt TEXT NOT NULL,
    sort_key INTEGER NOT NULL,
    revision INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL DEFAULT 'queued'
        CHECK (state IN ('queued','deferred','running','handed_off','deleted')),
    defer_reason TEXT NOT NULL DEFAULT '' CHECK (defer_reason IN
        ('','manual_hold','waiting_conflict','waiting_dirty_workspace','missing_project_binding')),
    edit_lock_until TEXT,
    edit_owner TEXT,
    ignored_blockers_json TEXT NOT NULL DEFAULT '[]',
    scope_released INTEGER NOT NULL DEFAULT 0 CHECK (scope_released IN (0,1)),
    dispatch_token TEXT UNIQUE,
    dispatch_gen INTEGER NOT NULL DEFAULT 0 CHECK (dispatch_gen >= 0),
    dispatch_phase TEXT NOT NULL DEFAULT '' CHECK (dispatch_phase IN ('','creating','active')),
    dispatch_deadline TEXT,
    conversation_id TEXT UNIQUE,
    run_id TEXT REFERENCES runs(run_id),
    isolation_path TEXT,
    isolation_ref TEXT,
    base_fingerprint TEXT,
    last_verified_fp TEXT,
    last_verified_ok INTEGER NOT NULL DEFAULT 0 CHECK (last_verified_ok IN (0,1)),
    outcome TEXT CHECK (outcome IN ('review','decision','interrupted')),
    replaced_item_id TEXT UNIQUE REFERENCES queue_items(item_id),
    requeue_requested INTEGER NOT NULL DEFAULT 0 CHECK (requeue_requested IN (0,1)),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    CHECK ((state = 'deferred') = (defer_reason <> '')),
    CHECK (requeue_requested = 0 OR state = 'running'),
    CHECK ((state = 'handed_off') = (outcome IS NOT NULL)),
    CHECK (state <> 'running' OR
           (dispatch_token IS NOT NULL AND dispatch_gen > 0 AND scope_released = 0)),
    CHECK ((state = 'running' AND dispatch_phase = 'creating'
            AND dispatch_deadline IS NOT NULL AND conversation_id IS NULL)
        OR (state = 'running' AND dispatch_phase = 'active'
            AND dispatch_deadline IS NULL AND conversation_id IS NOT NULL)
        OR (state <> 'running' AND dispatch_phase = '' AND dispatch_deadline IS NULL))
);
CREATE INDEX IF NOT EXISTS idx_queue_pick ON queue_items(state, sort_key, item_id);
CREATE INDEX IF NOT EXISTS idx_queue_occupancy
    ON queue_items(norm_project_root, state, scope_released);
CREATE INDEX IF NOT EXISTS idx_queue_deadline ON queue_items(dispatch_phase, dispatch_deadline);

CREATE TABLE IF NOT EXISTS queue_item_scopes (
    item_id TEXT NOT NULL REFERENCES queue_items(item_id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    scope_kind TEXT NOT NULL CHECK (scope_kind IN
        ('symbol_span','module_header_span','public_sig_write','public_sig_read','whole_file','whole_repo')),
    relpath TEXT NOT NULL DEFAULT '',
    symbol_key TEXT NOT NULL DEFAULT '',
    start_line INTEGER,
    end_line INTEGER,
    source TEXT NOT NULL CHECK (source IN ('estimated','measured')),
    PRIMARY KEY (item_id, ordinal),
    CHECK ((start_line IS NULL AND end_line IS NULL) OR
           (start_line IS NOT NULL AND end_line IS NOT NULL AND start_line >= 1 AND end_line >= start_line))
);
CREATE INDEX IF NOT EXISTS idx_queue_scope_path ON queue_item_scopes(relpath, scope_kind);

CREATE TABLE IF NOT EXISTS usage_events (
    id INTEGER PRIMARY KEY, lifecycle_id TEXT NOT NULL, phase_id TEXT NOT NULL,
    run_id TEXT NOT NULL, task_id TEXT, attempt INTEGER,
    source TEXT NOT NULL, adapter TEXT NOT NULL, session_key TEXT NOT NULL,
    counter_epoch INTEGER NOT NULL, counter_stream TEXT NOT NULL,
    event_id TEXT NOT NULL, sequence INTEGER, counter_scope TEXT NOT NULL, completeness TEXT NOT NULL,
    raw_json TEXT NOT NULL, isolation_reason TEXT, created_at TEXT NOT NULL,
    input_tokens INTEGER, cached_input_tokens INTEGER, cache_write_tokens INTEGER,
    output_tokens INTEGER, reasoning_output_tokens INTEGER, cost_usd REAL,
    total_tokens INTEGER, net_tokens INTEGER,
    UNIQUE(source, adapter, session_key, counter_epoch, counter_stream, event_id)
);
CREATE INDEX IF NOT EXISTS idx_usage_run ON usage_events(run_id, task_id, attempt);
CREATE INDEX IF NOT EXISTS idx_usage_lifecycle ON usage_events(lifecycle_id, phase_id);

CREATE TABLE IF NOT EXISTS evidence_delivery (
    id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, task_id TEXT NOT NULL,
    attempt INTEGER NOT NULL, role TEXT NOT NULL, session_key TEXT NOT NULL, counter_epoch INTEGER NOT NULL,
    strategy TEXT NOT NULL, source_digest TEXT NOT NULL, rel_path TEXT, start_line INTEGER, end_line INTEGER,
    token_span_start INTEGER, token_span_end INTEGER, delivered_mode TEXT NOT NULL,
    transport_confirmed INTEGER NOT NULL DEFAULT 0, usage_event_id INTEGER, metadata_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_evidence_run ON evidence_delivery(run_id, task_id, attempt);

CREATE TABLE IF NOT EXISTS usage_watermarks (
    source TEXT NOT NULL, adapter TEXT NOT NULL, session_key TEXT NOT NULL,
    counter_epoch INTEGER NOT NULL, counter_stream TEXT NOT NULL,
    sequence INTEGER NOT NULL, event_id TEXT NOT NULL, raw_json TEXT NOT NULL,
    PRIMARY KEY(source, adapter, session_key, counter_epoch, counter_stream)
);

CREATE TABLE IF NOT EXISTS integration_jobs (
    job_id TEXT PRIMARY KEY NOT NULL, run_id TEXT NOT NULL, idempotency_key TEXT NOT NULL,
    payload_digest TEXT NOT NULL, receipt_json TEXT NOT NULL, mode TEXT NOT NULL, batch_json TEXT NOT NULL,
    intent_revision INTEGER NOT NULL, requested_state_id TEXT NOT NULL, spec_digest TEXT NOT NULL,
    verify_gen INTEGER NOT NULL, state TEXT NOT NULL, owner TEXT, lease_until TEXT,
    fence INTEGER NOT NULL DEFAULT 0, phase_log_ref TEXT, failure_kind TEXT,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL, UNIQUE(run_id, idempotency_key)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_integration_jobs_active ON integration_jobs(run_id)
    WHERE state IN ('queued','claimed','merging','verifying');
CREATE TABLE IF NOT EXISTS decision_idempotency (
    run_id TEXT NOT NULL, idempotency_key TEXT NOT NULL, payload_digest TEXT NOT NULL,
    job_id TEXT NOT NULL, receipt_json TEXT NOT NULL, created_at TEXT NOT NULL,
    PRIMARY KEY(run_id, idempotency_key)
);
CREATE TABLE IF NOT EXISTS pending_merge (
    run_id TEXT NOT NULL, task_id TEXT NOT NULL, revision INTEGER NOT NULL, job_id TEXT NOT NULL,
    pattern TEXT NOT NULL, candidate_digest TEXT NOT NULL, PRIMARY KEY(run_id, task_id, revision, pattern)
);
CREATE TABLE IF NOT EXISTS integration_observations (
    run_id TEXT NOT NULL, state_id TEXT NOT NULL, spec_digest TEXT NOT NULL, verify_gen INTEGER NOT NULL,
    logical_id TEXT NOT NULL, execution_id TEXT NOT NULL, binding_json TEXT NOT NULL,
    result_json TEXT NOT NULL, evidence_digest TEXT NOT NULL,
    PRIMARY KEY(run_id, state_id, spec_digest, verify_gen, logical_id)
);
CREATE TABLE IF NOT EXISTS selfcheck_receipts (
    task_id TEXT NOT NULL, attempt INTEGER NOT NULL, seq INTEGER NOT NULL, fence TEXT NOT NULL,
    input_digest TEXT NOT NULL, binding_sha256 TEXT NOT NULL, candidate_fingerprint TEXT NOT NULL,
    receipt_json TEXT NOT NULL, created_at TEXT NOT NULL,
    PRIMARY KEY(task_id, attempt, seq)
);
CREATE TABLE IF NOT EXISTS review_plans (
    plan_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, state_id TEXT NOT NULL, spec_digest TEXT NOT NULL,
    manifest_json TEXT NOT NULL, shards_json TEXT NOT NULL, cross_domain_shard_json TEXT NOT NULL,
    coverage_json TEXT NOT NULL DEFAULT '{}', cursor_idx INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_review_plans_state ON review_plans(run_id, state_id, spec_digest);
CREATE TABLE IF NOT EXISTS review_findings (
    finding_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, round_index INTEGER NOT NULL, source_task_id TEXT NOT NULL,
    severity TEXT NOT NULL, kind TEXT NOT NULL, location TEXT NOT NULL, evidence_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open', adjudication_reason TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_review_findings_run ON review_findings(run_id, round_index);
CREATE TABLE IF NOT EXISTS review_replay_cursors (
    task_id TEXT NOT NULL, attempt INTEGER NOT NULL, binding_sha256 TEXT NOT NULL,
    pending_json TEXT NOT NULL, completed_json TEXT NOT NULL, updated_at TEXT NOT NULL,
    PRIMARY KEY(task_id, attempt)
);
CREATE TABLE IF NOT EXISTS feature_capabilities (
    feature TEXT PRIMARY KEY NOT NULL, version INTEGER NOT NULL, capabilities_json TEXT NOT NULL
);
"""

# (table, column, definition) — applied idempotently inside ONE `BEGIN IMMEDIATE` migration transaction.
_COLUMN_MIGRATIONS: tuple[tuple[str, str, str], ...] = (
    # v2
    ("runs", "integration_branch", "TEXT"),
    ("runs", "integration_worktree", "TEXT"),
    ("runs", "applied_state", "TEXT NOT NULL DEFAULT 'unapplied'"),
    ("runs", "rollback_ref", "TEXT"),
    ("tasks", "depends_on_json", "TEXT NOT NULL DEFAULT '[]'"),
    ("tasks", "integrated", "INTEGER NOT NULL DEFAULT 0"),
    ("tasks", "integration_commit", "TEXT"),
    # v3
    ("runs", "norm_project_root", "TEXT"),
    ("tasks", "queued_at", "TEXT"),
    ("tasks", "queue_bucket", "TEXT"),
    ("tasks", "queue_waited_s", "REAL NOT NULL DEFAULT 0.0"),
    ("tasks", "provider", "TEXT"),
    ("tasks", "provider_channel", "TEXT"),
    ("tasks", "account_fingerprint", "TEXT DEFAULT 'default'"),
    ("tasks", "tier", "TEXT"),
    ("tasks", "base_commit_used", "TEXT"),
    ("tasks", "integrated_attempt", "INTEGER NOT NULL DEFAULT 0"),
    # v4
    ("tasks", "last_failure_sig", "TEXT NOT NULL DEFAULT ''"),
    ("tasks", "failure_streak", "INTEGER NOT NULL DEFAULT 0"),
    ("tasks", "last_counted_attempt", "INTEGER NOT NULL DEFAULT 0"),
    ("tasks", "continue_count", "INTEGER NOT NULL DEFAULT 0"),
    ("decisions", "failure_sig", "TEXT NOT NULL DEFAULT ''"),
    ("decisions", "override_reason", "TEXT NOT NULL DEFAULT ''"),
    # v5
    ("tasks", "competing_group", "TEXT NOT NULL DEFAULT ''"),
    ("tasks", "access", "TEXT NOT NULL DEFAULT ''"),
    ("runs", "apply_override_reason", "TEXT NOT NULL DEFAULT ''"),
    # v6
    ("telemetry", "task_id", "TEXT NOT NULL DEFAULT ''"),
    ("telemetry", "run_id", "TEXT NOT NULL DEFAULT ''"),
    ("telemetry", "tool_use_count", "INTEGER NOT NULL DEFAULT 0"),
    ("telemetry", "input_tokens", "INTEGER"),
    ("telemetry", "output_tokens", "INTEGER"),
    # Wave 1B token accounting detail; deliberately does not bump SCHEMA_VERSION.
    ("telemetry", "cached_input_tokens", "INTEGER"),
    ("telemetry", "reasoning_output_tokens", "INTEGER"),
    ("telemetry", "cost_usd", "REAL"),
    ("telemetry", "rounds_total", "INTEGER"),
    ("telemetry", "rounds_missing_usage", "INTEGER"),
    ("telemetry", "missing_fields_json", "TEXT"),
    ("telemetry", "usage_conflict_json", "TEXT"),
    ("telemetry", "attribution_status", "TEXT"),
    ("telemetry", "context_json", "TEXT"),
    # M2 Wave 1: integration verification CAS generation + task author-family attribution.
    ("runs", "integration_verify_gen", "INTEGER NOT NULL DEFAULT 0"),
    ("tasks", "author_families_json", "TEXT NOT NULL DEFAULT '[]'"),
    # M4 Wave 1A: native phase attribution on the existing v6 attempt_phases table.
    ("attempt_phases", "agent_id", "TEXT NOT NULL DEFAULT ''"),
    ("decisions", "expanded_write_scope_json", "TEXT"),
    ("runs", "intent_revision", "INTEGER NOT NULL DEFAULT 0"),
    ("runs", "last_stopping_intent_revision", "INTEGER NOT NULL DEFAULT 0"),
    ("runs", "effective_objective_sha256", "TEXT NOT NULL DEFAULT ''"),
    ("runs", "active_amendments_json", "TEXT NOT NULL DEFAULT '[]'"),
    ("tasks", "intent_stale", "INTEGER NOT NULL DEFAULT 0"),
    ("tasks", "intent_stale_stopping", "INTEGER NOT NULL DEFAULT 0"),
    ("tasks", "last_intent_revision", "INTEGER NOT NULL DEFAULT 0"),
    ("tasks", "logged_state_digest", "TEXT NOT NULL DEFAULT ''"),
    ("runs", "logged_task_count", "INTEGER NOT NULL DEFAULT 0"),
    ("runs", "retry_count", "INTEGER NOT NULL DEFAULT 0"),
    ("runs", "max_run_retries", "INTEGER NOT NULL DEFAULT 0"),
    # v7
    ("runs", "owner_conversation_id", "TEXT NOT NULL DEFAULT ''"),
    ("runs", "origin_kind", "TEXT NOT NULL DEFAULT 'interactive' CHECK (origin_kind IN ('interactive','queue'))"),
    ("runs", "queue_item_id", "TEXT NOT NULL DEFAULT ''"),
    ("runs", "queue_dispatch_gen", "INTEGER NOT NULL DEFAULT 0"),
    ("runs", "logical_workspace_root", "TEXT NOT NULL DEFAULT ''"),
    ("lease_queue", "priority", "INTEGER NOT NULL DEFAULT 0"),
    ("runs", "lifecycle_id", "TEXT NOT NULL DEFAULT ''"),
    ("attempt_phases", "replay_s", "REAL NOT NULL DEFAULT 0"),
    ("tasks", "superseded_by", "TEXT NOT NULL DEFAULT ''"),
    ("tasks", "supersedes_task_id", "TEXT NOT NULL DEFAULT ''"),
    ("decisions", "superseded_by", "TEXT NOT NULL DEFAULT ''"),
)

_RISK_RANK: dict[str, int] = {
    RiskLevel.LOW.value: 0,
    RiskLevel.MEDIUM.value: 1,
    RiskLevel.HIGH.value: 2,
    RiskLevel.CRITICAL.value: 3,
}

_PHASE_SECOND_KEYS: tuple[str, ...] = (
    "prepare_s",
    "worktree_s",
    "hydrate_s",
    "ttft_s",
    "agent_exec_s",
    "checks_s",
    "replay_s",
    "integration_s",
    "total_s",
    "dead_air_s",
)
_PHASE_HIT_KEYS: tuple[str, ...] = (
    "process_warm_hit",
    "session_resume_hit",
)


def _normalize_risk(risk: str | RiskLevel) -> str:
    raw = risk.value if isinstance(risk, RiskLevel) else str(risk).strip().lower()
    if raw not in _RISK_RANK:
        raise ValueError(f"Invalid risk level: {risk!r}")
    return raw


class ConflictError(RuntimeError):
    """Raised on idempotency mismatch or revision CAS failure."""


class _ContextDecisionRequired(ConflictError):
    """Pre-claim refusal that must retain the queue ticket deletion."""


class ScopeConflictError(ConflictError):
    """Raised when a parallel write task's write_scope overlaps an active lease."""

    def __init__(self, message: str, conflicts: list[dict[str, Any]]) -> None:
        super().__init__(message)
        self.conflicts = conflicts


class LeaseUnavailableError(RuntimeError):
    """Raised when concurrency slots for an account are full."""


# ── Public helpers ─────────────────────────────────────────────────────────────


def normalize_project_root(path: str | Path) -> str:
    """Canonical project identity: same repo via different casing / slashes / symlinks compares equal."""
    real = os.path.realpath(str(Path(str(path)).expanduser()))
    if os.name == "nt":
        real = os.path.normcase(real)
    return real


def pid_is_alive(pid: int) -> bool:
    """Return True if `pid` refers to a live process (conservatively True when undeterminable)."""
    if pid <= 0:
        return False
    if pid == os.getpid():
        return True
    if sys.platform == "win32":
        try:
            import ctypes
            from ctypes import wintypes

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.OpenProcess.restype = wintypes.HANDLE
            kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
            kernel32.GetExitCodeProcess.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
            kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
            handle = kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
            if not handle:
                return ctypes.get_last_error() == 5  # ERROR_ACCESS_DENIED -> exists, not ours
            try:
                code = wintypes.DWORD()
                if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                    return True
                return code.value == 259  # STILL_ACTIVE
            finally:
                kernel32.CloseHandle(handle)
        except Exception:  # never steal a lock when liveness is unknown
            return True
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:
        return True
    return True


def _now() -> datetime:
    return datetime.now(timezone.utc)


@cache
def host_monotonic_clock_domain() -> str:
    """Keep monotonic spans comparable across processes, but separate across boots."""
    try:
        if sys.platform == "win32":
            import ctypes

            # SystemTimeOfDayInformation begins with BootTime (a LARGE_INTEGER).
            info = (ctypes.c_longlong * 6)()
            query = ctypes.windll.ntdll.NtQuerySystemInformation
            if query(3, ctypes.byref(info), ctypes.sizeof(info), None) == 0 and info[0] > 0:
                return f"host_mono:{info[0]}"
        elif sys.platform.startswith("linux"):
            boot_id = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
            if boot_id:
                return f"host_mono:{boot_id}"
    except (AttributeError, OSError, UnicodeError):
        pass
    return "host_mono"


def _iso(dt: datetime) -> str:
    return dt.isoformat()


def _queue_timestamp() -> str:
    return _now().astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def compute_task_logged_state_digest(row: Mapping[str, Any] | sqlite3.Row) -> str:
    """Fingerprint task inputs to focus status, excluding independently updated paths and intent flags."""
    def _col(name: str, default: Any = "") -> Any:
        try:
            value = row[name]
        except (KeyError, IndexError):
            return default
        return default if value is None else value

    values = (
        str(_col("task_id")), str(_col("run_id")), str(_col("state")),
        int(_col("revision", 0)), int(_col("attempt", 0)), int(_col("integrated", 0)),
        str(_col("brief_json")), str(_col("result_json")), str(_col("digest")),
        str(_col("author_families_json")),
    )
    canonical = json.dumps(values, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def _brief_from_json(raw: str | None) -> TaskBrief | None:
    if not raw:
        return None
    try:
        return TaskBrief.model_validate_json(raw)
    except Exception:  # corrupt/legacy briefs never break ledger bookkeeping
        return None


def _needs_decision_msg(task_id: str) -> str:
    return (
        f"Task '{task_id}' is awaiting an orchestrator decision (needs_decision); resolve it first via "
        "`oh_bros_decide` (continue with feedback | reroute | cancel)."
    )


def _budget_decision_msg(task_id: str) -> str:
    return (
        f"Task '{task_id}' hit its tool-call budget and requires an explicit continue/reroute/cancel "
        "decision before re-claiming."
    )


def _context_decision_msg(task_id: str) -> str:
    return (
        f"Task '{task_id}' requires an explicit context decision (requires_context_decision) "
        "before re-claiming: continue, reroute or cancel."
    )


def _current_interrupted_observed(row: Mapping[str, Any] | sqlite3.Row) -> Mapping[str, Any]:
    """Continue/reroute preserves result_json, even if the next attempt loses its lease."""
    try:
        if row["state"] != TaskState.INTERRUPTED.value:
            return {}
        raw = row["result_json"]
        if not isinstance(raw, str) or not raw.strip():
            return {}
        parsed = json.loads(raw)
    except (KeyError, IndexError, TypeError, ValueError, RecursionError):
        return {}
    if not isinstance(parsed, Mapping):
        return {}
    try:
        row_attempt_raw = row["attempt"]
    except (KeyError, IndexError):
        row_attempt_raw = None
    row_attempt = (
        row_attempt_raw
        if isinstance(row_attempt_raw, int) and not isinstance(row_attempt_raw, bool) and row_attempt_raw > 0
        else None
    )
    res_attempt_raw = parsed.get("attempt")
    res_attempt = (
        res_attempt_raw
        if isinstance(res_attempt_raw, int) and not isinstance(res_attempt_raw, bool) and res_attempt_raw > 0
        else None
    )
    if row_attempt is not None and res_attempt is not None and res_attempt < row_attempt:
        # A later attempt was claimed and then interrupted without overwriting `result_json`:
        # the stored observation belongs to an earlier attempt, so it cannot gate this one.
        return {}
    observed = parsed.get("observed")
    return observed if isinstance(observed, Mapping) else {}


def _row_requires_context_decision(row: Mapping[str, Any] | sqlite3.Row) -> bool:
    context = _current_interrupted_observed(row).get("context")
    return isinstance(context, Mapping) and context.get("requires_context_decision") is True


def _row_requires_budget_decision(row: Mapping[str, Any] | sqlite3.Row) -> bool:
    budget = _current_interrupted_observed(row).get("tool_budget")
    if not isinstance(budget, Mapping):
        return False
    return budget.get("requires_budget_decision") is True


def _write_patterns(brief: TaskBrief) -> list[str]:
    out: list[str] = []
    for p in brief.write_scope or ["*"]:
        norm = normalize_pattern(p)
        if norm not in out:
            out.append(norm)
    return out


def _json_list(value: Any) -> list[Any]:
    """Best-effort decode of a JSON-encoded list; malformed/legacy values yield an empty list."""
    if isinstance(value, list):
        return value
    if not isinstance(value, str) or not value.strip():
        return []
    try:
        parsed = json.loads(value)
    except (TypeError, ValueError, RecursionError):
        return []
    return parsed if isinstance(parsed, list) else []


def _collect_author_families(value: Any, out: set[str]) -> None:
    """Add normalized non-empty family names from a string or iterable into `out`."""
    values: Any = [value] if isinstance(value, str) else value
    if not isinstance(values, (list, tuple, set, frozenset)):
        return
    for item in values:
        if normalized := normalize_family(item):
            out.add(normalized)


def _merge_author_families(existing_json: Any, *values: Any) -> list[str]:
    """Union the persisted JSON list with extra family sources, returning sorted unique values."""
    families: set[str] = set()
    _collect_author_families(_json_list(existing_json), families)
    for value in values:
        _collect_author_families(value, families)
    return sorted(families)


# Review findings with these (sanitized) kinds are style nits and never become recurring patterns.
_STYLE_FINDING_KINDS = frozenset(
    {"style", "style_nit", "nit", "nits", "nitpick", "cosmetic", "format", "formatting", "naming"}
)
# Common line/column/range/GitHub-anchor suffixes: `:12`, `:12:4`, `:10-25`, `:10:1-25:4`,
# `#L10`, `#L10-L25`, `:L10`, `:L10-L25`.
_LOCATION_SUFFIX_RE = re.compile(
    r"(?:#L\d+(?:C\d+)?(?:-L\d+(?:C\d+)?)?"
    r"|:L?\d+(?::\d+)?(?:-L?\d+(?::\d+)?)?)$",
    re.IGNORECASE,
)
_FINDING_KIND_RE = re.compile(r"[^a-z0-9_-]+")
# Monotonic severity ranking: blocker > high > medium > low > info/other (unknown == lowest).
_FINDING_SEVERITY_RANK: dict[str, int] = {
    "blocker": 4,
    "high": 3,
    "medium": 2,
    "low": 1,
    "info": 0,
}
# Only high/blocker review findings become recurring advisory patterns.
_TRACKED_FINDING_SEVERITIES: frozenset[str] = frozenset({"high", "blocker"})


def _sanitize_finding_kind(kind: str) -> str:
    sanitized = _FINDING_KIND_RE.sub("_", (kind or "").strip().casefold()).strip("_-")
    # `ParsedFinding.kind` defaults to `note`; a coarse pattern needs a meaningful fallback.
    return "issue" if sanitized in ("", "note") else sanitized


def _normalize_finding_target(location: str, detail: str) -> str:
    """Coarse, stable target: repo-relative POSIX path with any location suffix stripped."""
    raw = (location or "").strip().strip("`").strip()
    target = _LOCATION_SUFFIX_RE.sub("", raw).replace("\\", "/").strip()
    # Collapse `src/./a.py` / `./src/a.py` (and redundant separators) to `src/a.py`.
    target = posixpath.normpath(target) if target else ""
    if target in ("", "."):
        target = ""
    if target:
        return target
    normalized_detail = " ".join((detail or "").split()).casefold() or "unspecified"
    return hashlib.sha256(normalized_detail.encode("utf-8")).hexdigest()[:12]


def _record_finding_pattern_in_tx(
    conn: sqlite3.Connection,
    *,
    norm_project_root: str,
    pattern_key: str,
    event_key: str,
    category: str,
    severity: str,
    summary: str,
    suggested_check: str,
    run_id: str,
    now: str,
) -> None:
    """Idempotently record one pattern event and bump its aggregate row inside an open transaction.

    Severity is monotonic and case-insensitive across BOTH the event bump and duplicate events
    (`blocker > high > medium > low > info/other`): commit/reviewer order can never downgrade a
    stored severity. Ranking is computed in Python for both paths so ANY Unicode whitespace
    (e.g. U+00A0) is normalized identically instead of by SQLite's ASCII-only `trim()`.
    """
    severity_norm = severity.strip().casefold() or "info"
    incoming_rank = _FINDING_SEVERITY_RANK.get(severity_norm, 0)
    event = conn.execute(
        "INSERT OR IGNORE INTO finding_pattern_events(norm_project_root, pattern_key, event_key, created_at) "
        "VALUES (?, ?, ?, ?)",
        (norm_project_root, pattern_key, event_key, now),
    )
    existing = conn.execute(
        "SELECT severity FROM finding_patterns WHERE norm_project_root = ? AND pattern_key = ?",
        (norm_project_root, pattern_key),
    ).fetchone()
    existing_severity = str(existing["severity"]).strip().casefold() if existing is not None else ""
    stored_rank = _FINDING_SEVERITY_RANK.get(existing_severity, 0)
    effective_severity = severity_norm
    if existing is not None and incoming_rank < stored_rank:
        effective_severity = existing_severity or str(existing["severity"])
    if event.rowcount:
        if existing is None:
            conn.execute(
                "INSERT INTO finding_patterns(norm_project_root, pattern_key, category, severity, summary, "
                "suggested_check, last_run_id, last_seen_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (norm_project_root, pattern_key, category, severity_norm, summary, suggested_check,
                 run_id, now, now),
            )
        else:
            conn.execute(
                "UPDATE finding_patterns SET occurrences = occurrences + 1, category = ?, severity = ?, "
                "summary = ?, suggested_check = ?, last_run_id = ?, last_seen_at = ? "
                "WHERE norm_project_root = ? AND pattern_key = ?",
                (category, effective_severity, summary, suggested_check, run_id, now,
                 norm_project_root, pattern_key),
            )
        return
    # Duplicate event (a second cross-family reviewer on the same target): never bump
    # `occurrences`, but take the max severity so cross-reviewer commit order is commutative.
    if existing is not None and incoming_rank >= stored_rank:
        conn.execute(
            "UPDATE finding_patterns SET severity = ?, summary = ?, last_seen_at = ? "
            "WHERE norm_project_root = ? AND pattern_key = ?",
            (severity_norm, summary, now, norm_project_root, pattern_key),
        )


def _has_review_findings_in_tx(conn: sqlite3.Connection, run_id: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM review_findings WHERE run_id = ? LIMIT 1",
            (run_id,),
        ).fetchone()
        is not None
    )


def _review_ref_names(refs: Sequence[Any]) -> list[str]:
    return [Path(ref.replace("\\", "/")).name for ref in refs if isinstance(ref, str) and ref.strip()]


def _is_diagnostic_review_brief(brief: TaskBrief) -> bool:
    if brief.review_paths:
        return True
    names = _review_ref_names(brief.upstream_refs)
    return any(
        name.startswith("blind-delta-") or name.startswith("blind-integration-focused-")
        for name in names
    )


def _is_full_integration_pack_brief(brief: TaskBrief) -> bool:
    if _is_diagnostic_review_brief(brief):
        return False
    names = _review_ref_names(brief.upstream_refs)
    return any(name.startswith("blind-integration-") for name in names)


def _review_task_order_key(row: Mapping[str, Any]) -> tuple[str, int, str]:
    try:
        attempt_num = int(row.get("attempt") or 0)
    except (TypeError, ValueError):
        attempt_num = 0
    return (str(row.get("created_at") or ""), attempt_num, str(row.get("task_id") or ""))


def _autoresolve_prior_review_findings_in_tx(
    conn: sqlite3.Connection,
    *,
    task_row: sqlite3.Row | Mapping[str, Any],
    brief: TaskBrief,
    result: TaskExecutionResult,
    now: str,
) -> int:
    """Fail-closed auto-resolution of prior-state `review_findings` after a clean passing FULL review."""
    obs = result.observed
    task_dict = dict(task_row)
    run_id = str(task_dict.get("run_id") or "")
    task_id = str(task_dict.get("task_id") or "")
    if not run_id or not task_id:
        return 0
    if result.run_id and str(result.run_id) != run_id:
        return 0
    if str(result.task_id) != task_id:
        return 0
    if result.state not in (
        TaskState.SUCCEEDED,
        TaskState.NEEDS_DECISION,
        TaskState.ACCEPTED,
        TaskState.FINDINGS_LOGGED,
    ):
        return 0

    # [1] Passing FULL integration review with confirmed coverage and non-empty state/spec binding.
    state_id = obs.integration_state_id if isinstance(obs.integration_state_id, str) else ""
    spec_digest = obs.spec_digest if isinstance(obs.spec_digest, str) else ""
    if (
        brief.review_target != "integration"
        or obs.review_target != "integration"
        or str(obs.review_verdict or "").strip().casefold() != "pass"
        or obs.review_coverage_ok is not True
        or not state_id.strip()
        or not spec_digest.strip()
    ):
        return 0

    # [2] Zero blocking (`high`/`blocker`) findings claimed in this review result.
    if any(
        str(finding.severity or "").strip().casefold() in ("high", "blocker")
        for finding in result.claimed.findings
    ):
        return 0

    # [3] Unsharded FULL non-delta non-focused integration pack.
    if not _is_full_integration_pack_brief(brief):
        return 0

    # [4] No unresolved async `integration_jobs` for this run.
    if conn.execute(_UNRESOLVED_JOB_TASKS, (run_id,)).fetchone() is not None:
        return 0

    # [5] Latest `integration_verifications` row is passing FULL for this exact (state_id, spec_digest),
    #     and the review task was created at/after that proof.
    proof_row = conn.execute(
        """
        SELECT id, integration_state_id, spec_digest, passed, verification_level, created_at
        FROM integration_verifications
        WHERE run_id = ?
        ORDER BY id DESC
        LIMIT 1
        """,
        (run_id,),
    ).fetchone()
    if proof_row is None:
        return 0
    if (
        int(proof_row["passed"]) != 1
        or str(proof_row["verification_level"] or "") != "full"
        or str(proof_row["integration_state_id"] or "") != state_id
        or str(proof_row["spec_digest"] or "") != spec_digest
    ):
        return 0
    proof_created_at = str(proof_row["created_at"] or "")
    task_created_at = str(task_dict.get("created_at") or "")
    if not task_created_at or task_created_at < proof_created_at:
        return 0

    # [6] Latest adjudication timestamp <= task_created_at, and matching review_plans manifest if any exist.
    adj_row = conn.execute(
        "SELECT MAX(created_at) AS latest_created_at FROM finding_adjudications WHERE run_id = ?",
        (run_id,),
    ).fetchone()
    latest_adj_created_at = str(adj_row["latest_created_at"] or "") if adj_row is not None else ""
    if latest_adj_created_at and task_created_at < latest_adj_created_at:
        return 0

    cur_policy_digest = str(obs.review_policy_digest or "")
    cur_contract_sha = str(obs.contract_sha256 or "")
    plan_rows = conn.execute(
        "SELECT manifest_json FROM review_plans WHERE run_id = ? AND state_id = ? AND spec_digest = ?",
        (run_id, state_id, spec_digest),
    ).fetchall()
    if plan_rows:
        plan_matched = False
        for plan_row in plan_rows:
            try:
                manifest = json.loads(plan_row["manifest_json"])
            except (TypeError, ValueError, RecursionError):
                continue
            if (
                isinstance(manifest, dict)
                and manifest.get("policy") == cur_policy_digest
                and manifest.get("contract") == cur_contract_sha
            ):
                plan_matched = True
                break
        if not plan_matched:
            return 0

    # [7] Reviewer independence against all integrated write tasks (including carried/observed authors).
    review_run = conn.execute("SELECT 1 FROM runs WHERE run_id = ?", (run_id,)).fetchone()
    if review_run is None:
        return 0
    run_tasks = [
        dict(row)
        for row in conn.execute(
            """
            SELECT task_id, role, state, family, access, attempt, created_at, last_intent_revision,
                   brief_json, result_json, author_families_json, integrated
            FROM tasks
            WHERE run_id = ?
            """,
            (run_id,),
        ).fetchall()
    ]
    integrated_writers: list[tuple[dict[str, Any], TaskBrief | None]] = []
    for row_dict in run_tasks:
        if not row_dict.get("integrated"):
            continue
        raw_brief = row_dict.get("brief_json")
        row_brief = _brief_from_json(raw_brief if isinstance(raw_brief, str) else None)
        if isinstance(raw_brief, str) and raw_brief.strip() and row_brief is None:
            return 0
        if row_dict.get("access") == "write" or (row_brief and row_brief.access == AccessMode.WRITE):
            integrated_writers.append((row_dict, row_brief))

    writer_families = collect_target_author_families(
        run_tasks, target="integration", include_accepted_unintegrated=False,
    )
    current = evaluate_reviewer_independence(
        task_family=task_dict.get("family"), observed_family=obs.family,
        author_families=writer_families, observed_independence=obs.review_independence,
        reviewer_families=obs.author_families,
        require_non_empty_authors=True,
    )
    task_fam = current.normalized_family
    if not current.independent:
        return 0

    # [8] Zero unresolved blocking findings on CURRENT state_id, scan review tasks in integrator order,
    #     enforce no newer diagnostic review, no failing/unverified parallel family, and CRITICAL 2-family quorum.
    unresolved_current = conn.execute(
        """
        SELECT 1 FROM review_findings
        WHERE run_id = ?
          AND lower(trim(severity)) IN ('high', 'blocker')
          AND status NOT IN ('resolved', 'adjudicated')
          AND json_valid(evidence_json)
          AND json_extract(evidence_json, '$.state_id') = ?
        LIMIT 1
        """,
        (run_id, state_id),
    ).fetchone()
    if unresolved_current is not None:
        return 0

    is_critical = any(
        w_brief is not None and w_brief.risk == RiskLevel.CRITICAL
        for _, w_brief in integrated_writers
    )
    if not is_critical and integrated_writers:
        writer_ids = [str(w_dict["task_id"]) for w_dict, _ in integrated_writers]
        placeholders = ",".join("?" for _ in writer_ids)
        crit_row = conn.execute(
            f"SELECT 1 FROM risk_ratchet WHERE task_id IN ({placeholders}) "
            "AND LOWER(TRIM(new_risk)) = 'critical' LIMIT 1",
            tuple(writer_ids),
        ).fetchone()
        is_critical = crit_row is not None
    required_families = 2 if is_critical else 1

    min_review_created_at = max(proof_created_at, latest_adj_created_at)
    review_states = (
        TaskState.SUCCEEDED.value,
        TaskState.ACCEPTED.value,
        TaskState.FINDINGS_LOGGED.value,
    )
    ordered_reviews = sorted(
        (
            row_dict
            for row_dict in run_tasks
            if str(row_dict.get("role") or "") == TaskRole.VERIFY_REVIEW.value
            and str(row_dict.get("state") or "") in review_states
            and isinstance(row_dict.get("result_json"), str)
            and bool(str(row_dict.get("result_json") or "").strip())
        ),
        key=_review_task_order_key,
        reverse=True,
    )
    latest_by_family: dict[str, tuple[str, str, frozenset[str]]] = {}
    for rev_dict in ordered_reviews:
        rev_created_at = str(rev_dict.get("created_at") or "")
        if not rev_created_at or rev_created_at < min_review_created_at:
            continue
        rev_raw_brief = rev_dict.get("brief_json")
        rev_brief = _brief_from_json(rev_raw_brief if isinstance(rev_raw_brief, str) else None)
        if rev_brief is None or rev_brief.review_target != "integration":
            continue
        try:
            rev_result_obj = json.loads(str(rev_dict["result_json"]))
        except (TypeError, ValueError, RecursionError):
            continue
        if not isinstance(rev_result_obj, dict):
            continue
        rev_obs = rev_result_obj.get("observed")
        if not isinstance(rev_obs, dict):
            continue
        rev_contract_sha = str(rev_obs.get("contract_sha256") or "")
        if (
            rev_obs.get("review_target") != "integration"
            or rev_obs.get("integration_state_id") != state_id
            or rev_obs.get("spec_digest") != spec_digest
            or str(rev_obs.get("review_policy_digest") or "") != cur_policy_digest
            or (cur_contract_sha and rev_contract_sha and rev_contract_sha != cur_contract_sha)
        ):
            continue
        if _is_diagnostic_review_brief(rev_brief):
            # Older passes on this same tree predate the diagnostic round.
            break
        if not _is_full_integration_pack_brief(rev_brief):
            continue
        reviewer = evaluate_reviewer_independence(
            task_family=rev_dict.get("family"), observed_family=rev_obs.get("family"),
            author_families=writer_families, observed_independence=rev_obs.get("review_independence", "independent"),
            reviewer_families=rev_obs.get("author_families"),
        )
        rev_fam = reviewer.normalized_family
        if not rev_fam or rev_fam in writer_families or rev_fam in latest_by_family:
            continue
        rev_verdict = str(rev_obs.get("review_verdict") or "").strip().casefold() or "unknown"
        if rev_verdict == "pass":
            rev_claimed = rev_result_obj.get("claimed")
            rev_findings = rev_claimed.get("findings") if isinstance(rev_claimed, dict) else []
            has_blocking = isinstance(rev_findings, list) and any(
                isinstance(item, dict)
                and str(item.get("severity") or "").strip().casefold() in ("high", "blocker")
                for item in rev_findings
            )
            if (
                not integration_review_evidence_trusted(rev_brief, rev_obs)[0]
                or has_blocking
                or rev_contract_sha != cur_contract_sha
            ):
                rev_verdict = "unverified"
        if not reviewer.independent:
            if reviewer.reason == "author_family" or (rev_verdict == "pass" and reviewer.reason != "degraded"):
                continue
            # A newer external veto must not expose an older pass from this family.
            return 0
        if rev_verdict != "pass":
            return 0
        union, _ = reviewer_family_union(
            task_family=rev_fam, observed_family=rev_obs.get("family"), reviewer_families=rev_obs.get("author_families"),
        )
        latest_by_family[rev_fam] = (str(rev_dict["task_id"]), rev_created_at, union)

    current_entry = latest_by_family.get(task_fam)
    if current_entry is None or current_entry[0] != task_id:
        return 0
    cutoff_ts = task_created_at
    if required_families >= 2:
        items = list(latest_by_family.values())
        pairs = disjoint_review_pairs([entry[2] for entry in items])
        if not pairs:
            return 0
        cutoff_ts = min(task_created_at, max(min(items[i][1], items[j][1]) for i, j in pairs))

    # [9] Surgical UPDATE on prior-state unresolved findings updated at/before cutoff_ts.
    cur = conn.execute(
        """
        UPDATE review_findings
        SET status = 'resolved', updated_at = ?
        WHERE run_id = ?
          AND status IN ('open', 'confirmed', 'fixing', 'fixed_pending_verification')
          AND json_valid(evidence_json)
          AND json_extract(evidence_json, '$.state_id') IS NOT NULL
          AND typeof(json_extract(evidence_json, '$.state_id')) = 'text'
          AND trim(json_extract(evidence_json, '$.state_id')) != ''
          AND json_extract(evidence_json, '$.state_id') != ?
          AND updated_at <= ?
        """,
        (now, run_id, state_id, cutoff_ts),
    )
    return int(cur.rowcount)


def _record_review_evidence(
    conn: sqlite3.Connection,
    brief: TaskBrief,
    result: TaskExecutionResult,
    now: str,
    *,
    task_row: sqlite3.Row | Mapping[str, Any] | None = None,
) -> None:
    resolved_task_row: sqlite3.Row | Mapping[str, Any] | None = task_row
    if resolved_task_row is None:
        resolved_task_row = conn.execute(
            "SELECT * FROM tasks WHERE task_id = ?",
            (result.task_id,),
        ).fetchone()
    run_id = str(resolved_task_row["run_id"]) if resolved_task_row is not None else str(result.run_id)
    if result.run_id and str(result.run_id) != run_id:
        return
    obs = result.observed
    binding = (run_id, obs.integration_state_id, obs.spec_digest)
    source = f"{result.task_id}:{result.attempt}"
    delta = any(
        Path(ref.replace("\\", "/")).name.startswith("blind-delta-")
        for ref in brief.upstream_refs
        if isinstance(ref, str)
    )
    evidence = dict(
        paths=brief.review_paths,
        delta=delta,
        state_id=obs.integration_state_id,
        spec_digest=obs.spec_digest,
        verdict=obs.review_verdict,
        coverage_ok=obs.review_coverage_ok,
        diff_sha256=obs.diff_sha256,
    )
    for plan in conn.execute(
        "SELECT * FROM review_plans WHERE run_id=? AND state_id=? AND spec_digest=?", binding
    ):
        try:
            manifest = json.loads(plan["manifest_json"])
            coverage = json.loads(plan["coverage_json"])
        except (TypeError, ValueError, RecursionError):
            continue
        if (
            delta
            or not isinstance(manifest, dict)
            or not isinstance(coverage, dict)
            or manifest.get("policy") != obs.review_policy_digest
            or manifest.get("contract") != obs.contract_sha256
        ):
            continue
        coverage[source] = evidence
        conn.execute(
            "UPDATE review_plans SET coverage_json=?,updated_at=? WHERE plan_id=?",
            (json.dumps(coverage), now, plan["plan_id"]),
        )
    if result.claimed.findings:
        # Count prior distinct reviewed trees, never individual shards or parallel reviewers.
        index = conn.execute(
            """SELECT count(DISTINCT json_extract(result_json,'$.observed.integration_state_id')) FROM tasks
               WHERE run_id=? AND role='verify_review' AND json_valid(result_json)
               AND json_extract(result_json,'$.observed.review_target')='integration'
               AND json_extract(result_json,'$.observed.integration_state_id') IS NOT ?""",
            binding[:2],
        ).fetchone()[0]
        for ordinal, finding in enumerate(result.claimed.findings):
            key = hashlib.sha256(json.dumps([run_id, source, ordinal]).encode()).hexdigest()
            payload = json.dumps({**evidence, "finding": finding.model_dump(), "attempt": result.attempt})
            conn.execute(
                """INSERT INTO review_findings(finding_id,run_id,round_index,source_task_id,severity,kind,
                   location,evidence_json,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(finding_id) DO NOTHING""",
                (
                    key,
                    run_id,
                    index,
                    result.task_id,
                    finding.severity.strip().casefold(),
                    finding.kind,
                    finding.location,
                    payload,
                    now,
                    now,
                ),
            )
    if resolved_task_row is not None:
        _autoresolve_prior_review_findings_in_tx(
            conn, task_row=resolved_task_row, brief=brief, result=result, now=now
        )


def _record_review_finding_patterns_in_tx(
    conn: sqlite3.Connection,
    *,
    task_row: sqlite3.Row,
    result: TaskExecutionResult,
    now: str,
) -> int:
    """Record high/blocker review findings as recurring, advisory-only patterns.

    Runs inside the caller's result-commit transaction. Every lookup and event key is anchored on
    the *authoritative* ``tasks.run_id`` (never the caller-supplied ``result.run_id``); a mismatched
    ``result.run_id`` fails closed so a CLI commit can never write findings into another run's
    project. The event key is anchored on the *reviewed target* (never the attempt or reviewer), so
    retries and multiple cross-family reviewers that flag the same defect on the same write task /
    integration target contribute at most one occurrence. Findings sharing one ``(kind, target)``
    pattern within a single review are deduplicated to the highest severity (``blocker`` > ``high``)
    rather than first-input order. Returns the number of distinct patterns touched.
    """
    if str(task_row["role"]) != TaskRole.VERIFY_REVIEW.value:
        return 0
    if result.state != TaskState.SUCCEEDED:
        return 0
    run_id = str(task_row["run_id"])
    if result.run_id and str(result.run_id) != run_id:
        return 0
    brief = _brief_from_json(task_row["brief_json"])
    if (
        brief
        and brief.review_target == "integration"
        and (load_perf_rollout_config().review_plan_v2 or _has_review_findings_in_tx(conn, run_id))
    ):
        _record_review_evidence(conn, brief, result, now, task_row=task_row)
        if brief.review_paths:
            return 0
    selected = [
        finding
        for finding in result.claimed.findings
        if finding.severity.strip().casefold() in _TRACKED_FINDING_SEVERITIES
        and re.sub(r"[-_]+", "_", _sanitize_finding_kind(finding.kind)) not in _STYLE_FINDING_KINDS
    ]
    if not selected:
        return 0
    run_row = conn.execute(
        "SELECT project_root, norm_project_root FROM runs WHERE run_id = ?", (run_id,)
    ).fetchone()
    if run_row is None:
        return 0
    norm_root = str(run_row["norm_project_root"] or "").strip()
    if not norm_root:
        project_root = str(run_row["project_root"] or "").strip()
        if not project_root:
            return 0
        norm_root = normalize_project_root(project_root)

    review_target = ((brief.review_target if brief is not None else None) or "").strip()
    event_key = f"{run_id}:{review_target or str(task_row['task_id'])}"
    # pattern_key -> (severity rank, severity, summary); a later finding upgrades only on higher severity.
    best: dict[str, tuple[int, str, str]] = {}
    for finding in selected:
        severity = finding.severity.strip().casefold()
        pattern_key = (
            f"finding:{_sanitize_finding_kind(finding.kind)}:"
            f"{_normalize_finding_target(finding.location, finding.detail)}"
        )
        rank = _FINDING_SEVERITY_RANK[severity]
        current = best.get(pattern_key)
        if current is not None and current[0] >= rank:
            continue
        best[pattern_key] = (rank, severity, " ".join((finding.detail or "").split())[:300])

    for pattern_key, (_, severity, summary) in best.items():
        _record_finding_pattern_in_tx(
            conn,
            norm_project_root=norm_root,
            pattern_key=pattern_key,
            event_key=event_key,
            category="review_finding",
            severity=severity,
            summary=summary,
            suggested_check="",
            run_id=run_id,
            now=now,
        )
    return len(best)


_DOC_SUFFIXES = (".md", ".mdx", ".rst", ".txt", ".adoc")


def _is_doc_path(rel: str) -> bool:
    normalized = str(rel).replace("\\", "/").strip().lstrip("/").lower()
    if not normalized:
        return False
    parts = normalized.split("/")
    if parts[0] in {"docs", "doc"}:
        return True
    name = parts[-1]
    if name.startswith(("readme", "changelog", "license", "notice", "contributing")):
        return True
    return name.endswith(_DOC_SUFFIXES)


def _observation_a5_triggered(observed: dict[str, Any]) -> bool:
    """True when the observed runtime ratchet recorded the A5 test-weakening trigger."""
    raw_triggers = observed.get("matched_ratchet_triggers") or []
    if isinstance(raw_triggers, list):
        for trigger in raw_triggers:
            if str(trigger).strip().upper() == "A5":
                return True
    raw_events = observed.get("ratchet_events") or []
    if isinstance(raw_events, list):
        for event in raw_events:
            if isinstance(event, str):
                if event.strip().upper() == "A5":
                    return True
                continue
            if isinstance(event, dict):
                for value in event.values():
                    if isinstance(value, str) and value.strip().upper() == "A5":
                        return True
    return False


def _non_doc_files_modified(observed: dict[str, Any]) -> bool:
    for key in ("diff_files", "untracked_files"):
        files = observed.get(key) or []
        if isinstance(files, list) and any(
            isinstance(path, str) and path.strip() and not _is_doc_path(path) for path in files
        ):
            return True
    return False


_WATERMARK_WHERE = "source=? AND adapter=? AND session_key=? AND counter_epoch=? AND counter_stream=?"
_COUNTERS = ("input_tokens", "cached_input_tokens", "cache_write_tokens", "output_tokens",
             "reasoning_output_tokens", "cost_usd")


def _watermark_key(event: UsageEvent) -> tuple[str, str, str, int, str]:
    return event.source, event.adapter, event.session_key, event.counter_epoch, event.counter_stream


def _usage_delta(event: UsageEvent, previous: UsageEvent | None) -> tuple[dict[str, Any], str | None]:
    """Difference raw counters before applying inclusion rules. Never publish partial deltas."""
    semantics = event.semantics
    if event.source == "unknown" or event.adapter == "unknown" or semantics is None or event.counter_scope == "unknown":
        return {}, "unknown_source_or_semantics"
    if event.completeness != "complete" or event.counter_scope == "partial_steps":
        if event.counter_stream == "acp_usage" and event.cached_input_tokens is None:
            return {}, "acp_cached_tokens_missing"
        return {}, "incomplete"
    if previous is not None:
        if previous.sequence is None or event.sequence is None or event.sequence <= previous.sequence:
            return {}, "out_of_order"
        if previous.counter_scope != event.counter_scope or previous.semantics != semantics:
            return {}, "changed_semantics"
    values = event.model_dump(include=set(_COUNTERS), exclude_none=True)
    if event.counter_scope == "session_cumulative":
        if event.sequence is None:
            return {}, "missing_sequence"
        if previous is None:
            if not event.new_session:
                return {}, "missing_previous"
        else:
            if event.new_session:
                return {}, "unconfirmed_reset"
            prior = previous.model_dump(include=set(_COUNTERS), exclude_none=True)
            if previous.completeness != "complete" or prior.keys() != values.keys():
                return {}, "incomplete_counters"
            values = {key: value - prior[key] for key, value in values.items()}
            if any(value < 0 for value in values.values()):
                return {}, "regression"
    try:
        if not semantics.input_includes_cache_read:
            values["input_tokens"] += values["cached_input_tokens"]
        if not semantics.input_includes_cache_write:
            values["input_tokens"] += values["cache_write_tokens"]
        if not semantics.output_includes_reasoning:
            values["output_tokens"] += values["reasoning_output_tokens"]
        uncached = values["input_tokens"] - values["cached_input_tokens"]
        values["total_tokens"] = values["input_tokens"] + values["output_tokens"]
        values["net_tokens"] = uncached + values["output_tokens"]
    except KeyError:
        return {}, "incomplete_counters"
    if (uncached < values.get("cache_write_tokens", 0) or values["total_tokens"] >= 2**63
            or values["output_tokens"] < values.get("reasoning_output_tokens", 0)):
        return {}, "inconsistent_counters"
    return values, None


_USAGE_FIELDS = ("input_tokens", "cached_input_tokens", "output_tokens", "reasoning_output_tokens", "cost_usd",
                 "rounds_total", "rounds_missing_usage")


def _archive_telemetry(conn: sqlite3.Connection, row: sqlite3.Row) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO telemetry_legacy_archive(original_id, task_id, attempt, row_json) VALUES(?,?,?,?)",
        (row["id"], row["task_id"], row["attempt"], json.dumps(dict(row))),
    )


def _merge_usage(existing: sqlite3.Row, incoming: Mapping[str, Any]) -> dict[str, Any]:
    """Keep each first reported value and audit distinct alternatives, including an explicit zero."""
    changes: dict[str, Any] = {}
    conflicts = json.loads(existing["usage_conflict_json"] or "{}")
    for field in _USAGE_FIELDS:
        known, new = existing[field], incoming.get(field)
        if new is None or new == known:
            continue
        if known is None:
            changes[field] = new
        else:
            alternatives = conflicts.setdefault(field, [known])
            if new not in alternatives:
                alternatives.append(new)
                changes["usage_conflict_json"] = json.dumps(conflicts, sort_keys=True)
    missing = incoming.get("missing_fields_json")
    if missing is not None:
        known_missing = existing["missing_fields_json"]
        if known_missing is not None:
            missing = json.dumps(sorted(set(json.loads(known_missing)).intersection(json.loads(missing))))
        if missing != known_missing:
            changes["missing_fields_json"] = missing
    return changes


def _update_telemetry(conn: sqlite3.Connection, row_id: int, changes: Mapping[str, Any]) -> None:
    if changes:
        assignments = ", ".join(f"{field} = ?" for field in changes)
        conn.execute(f"UPDATE telemetry SET {assignments} WHERE id = ?", (*changes.values(), row_id))


def _upsert_telemetry(
    conn: sqlite3.Connection, values: dict[str, Any], *, authoritative: bool = False, context_json: str | None = None,
) -> None:
    """Caller owns the immediate transaction and has checked issuance and ownership for keyed rows."""
    if values.get("context_json") is None:
        values = {**values, "context_json": context_json}
    row = conn.execute("SELECT * FROM telemetry WHERE task_id = ? AND task_id != '' AND attempt = ?",
                       (values["task_id"], values["attempt"])).fetchone()
    if row is None:
        columns = ", ".join(values)
        placeholders = ", ".join("?" for _ in values)
        conn.execute(f"INSERT INTO telemetry({columns}) VALUES({placeholders})", tuple(values.values()))
        return
    if row["run_id"] != values["run_id"]:
        # A pre-P5 caller could write another run's identity. Preserve its evidence separately.
        _archive_telemetry(conn, row)
        _update_telemetry(conn, row["id"], {**values, "usage_conflict_json": None})
        return
    changes = _merge_usage(row, values)
    if values["context_json"] is not None and values["context_json"] != row["context_json"]:
        changes["context_json"] = values["context_json"]
    if authoritative:
        for field in ("agent_id", "family", "role", "model", "effort", "succeeded", "scope_violated",
                      "tool_degraded", "failure_kind", "duration_s", "tool_use_count"):
            if row[field] != values[field]:
                changes[field] = values[field]
    _update_telemetry(conn, row["id"], changes)


def _result_telemetry(result: TaskExecutionResult, role: str, now: str) -> dict[str, Any]:
    obs = result.observed
    return dict(task_id=result.task_id, run_id=result.run_id, attempt=result.attempt,
                agent_id=obs.agent_id, family=obs.family, role=role, model=obs.model, effort=obs.effort,
                succeeded=result.state == TaskState.SUCCEEDED, scope_violated=bool(obs.scope_violations),
                tool_degraded=obs.tool_degraded, failure_kind=obs.failure_kind.value, duration_s=obs.duration_s,
                created_at=now, tool_use_count=obs.tool_use_count, attribution_status="known",
                context_json=obs.context.model_dump_json() if obs.context is not None else None,
                missing_fields_json=json.dumps(sorted(set(obs.missing_fields))) if obs.missing_fields is not None else None,
                **{field: getattr(obs, field) for field in _USAGE_FIELDS})


def _attempt_issued(conn: sqlite3.Connection, run_id: str, task_id: str, attempt: int) -> bool:
    return conn.execute(
        """SELECT 1 FROM issued_attempts i JOIN tasks t USING(task_id)
           WHERE t.run_id = ? AND i.task_id = ? AND i.attempt = ?""", (run_id, task_id, attempt),
    ).fetchone() is not None


def _migrate_telemetry(conn: sqlite3.Connection) -> None:
    keyed_attempt = "task_id IS NOT NULL AND task_id != '' AND attempt IS NOT NULL"
    index_sql = f"CREATE UNIQUE INDEX IF NOT EXISTS idx_telemetry_task_attempt ON telemetry(task_id, attempt) WHERE {keyed_attempt}"
    existing = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_telemetry_task_attempt'"
    ).fetchone()
    if existing:
        # The earlier index also covered empty IDs. Only its predicate needs upgrading.
        if not existing["sql"].endswith(keyed_attempt):
            conn.execute("DROP INDEX idx_telemetry_task_attempt")
            conn.execute(index_sql)
        return
    # Index the lookups below even for a large v6 history. The final unique index replaces this one.
    conn.execute("CREATE INDEX idx_telemetry_migrating ON telemetry(task_id, attempt)")

    # A fence can advance tasks.attempt without issuing that number. Recover only witnessed claims.
    conn.execute("""INSERT OR IGNORE INTO issued_attempts
                    SELECT task_id, attempt FROM tasks WHERE state='running' AND attempt > 0
                    UNION SELECT l.task_id, l.attempt FROM leases l JOIN tasks t USING(task_id)
                          WHERE l.attempt BETWEEN 1 AND t.attempt
                    UNION SELECT p.task_id, p.attempt FROM attempt_phases p JOIN tasks t USING(task_id, run_id)
                          WHERE p.attempt BETWEEN 1 AND t.attempt
                    UNION SELECT task_id, target_attempt FROM native_dispatch_grants WHERE purpose='running'""")
    for t in conn.execute("SELECT task_id, run_id, attempt, result_json FROM tasks WHERE result_json IS NOT NULL"):
        try:
            stored = json.loads(t["result_json"])
        except ValueError:
            continue
        if (isinstance(stored, dict) and stored.get("task_id") == t["task_id"] and stored.get("run_id") == t["run_id"]
                and isinstance(stored.get("attempt"), int) and 0 < stored["attempt"] <= t["attempt"]
                and conn.execute("SELECT 1 FROM telemetry WHERE task_id=? AND run_id=? AND attempt=?",
                                 (t["task_id"], t["run_id"], stored["attempt"])).fetchone()):
            conn.execute("INSERT OR IGNORE INTO issued_attempts VALUES(?,?)", (t["task_id"], stored["attempt"]))

    duplicates = conn.execute(f"""SELECT task_id, attempt FROM telemetry WHERE {keyed_attempt}
                                  GROUP BY task_id, attempt HAVING count(*) > 1""").fetchall()
    for task_id, attempt in duplicates:
        rows = conn.execute("""SELECT * FROM telemetry WHERE task_id=? AND attempt=?
                               ORDER BY CASE WHEN run_id=(SELECT run_id FROM tasks WHERE task_id=?) THEN 0 ELSE 1 END, id""",
                            (task_id, attempt, task_id)).fetchall()
        first = rows[0]
        for row in rows:
            _archive_telemetry(conn, row)
        known = _attempt_issued(conn, first["run_id"], task_id, attempt)
        canonical = first
        for row in rows[1:]:
            same_owner = all(row[f] == first[f] for f in ("run_id", "agent_id", "family", "role"))
            same_result = all(row[f] == first[f] for f in (
                "model", "effort", "succeeded", "scope_violated", "tool_degraded", "failure_kind", "duration_s",
                "tool_use_count",
            ))
            if same_owner:
                changes = _merge_usage(canonical, dict(row))
                _update_telemetry(conn, first["id"], changes)
                canonical = conn.execute("SELECT * FROM telemetry WHERE id=?", (first["id"],)).fetchone()
            known = known and same_owner and same_result and not canonical["usage_conflict_json"]
            conn.execute("DELETE FROM telemetry WHERE id=?", (row["id"],))
        _update_telemetry(conn, first["id"], {"attribution_status": "known" if known else "unknown"})
    conn.execute("""UPDATE telemetry SET attribution_status = CASE WHEN EXISTS (
                      SELECT 1 FROM issued_attempts i JOIN tasks t USING(task_id)
                      WHERE i.task_id=telemetry.task_id AND i.attempt=telemetry.attempt AND t.run_id=telemetry.run_id
                    ) THEN 'known' ELSE 'unknown' END
                    WHERE task_id IS NOT NULL AND task_id != '' AND attribution_status IS NULL""")
    conn.execute("DROP INDEX idx_telemetry_migrating")
    conn.execute(index_sql)


_PENDING = """SELECT p.*, r.norm_project_root FROM pending_merge p
    JOIN tasks t USING(run_id,task_id) JOIN runs r USING(run_id)
    WHERE t.state='accepted' AND t.integrated=0"""
_ACTIVE_JOB = "SELECT * FROM integration_jobs WHERE run_id=? AND state IN ('queued','claimed','merging','verifying')"


def touch_integration_wake_marker(paths: OhBrosPaths) -> None:
    with suppress(OSError):
        marker = paths.data_dir / "runtime/integration.wake"
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.touch()


def renew_integration_job_loop(ledger: Ledger, job: dict[str, Any], stop: threading.Event) -> None:
    while not stop.wait(10):
        if not ledger.renew_integration_job(job):
            return


def proven_successful_closure(
    task_row: Mapping[str, Any], events: Sequence[Mapping[str, Any]],
) -> tuple[bool, str]:
    """Prove a continuous revision chain from the last success to the current archive state."""
    missing = (False, "arena_task_not_succeeded")
    reopened = (False, "arena_attempt_reopened")
    close = {"accepted": "decision_accept", "findings_logged": "decision_acknowledge_findings"}
    state = str(task_row.get("state"))
    try:
        attempt = int(task_row.get("attempt") or 0)
        revision = int(task_row.get("revision") or 0)
        if state not in close or attempt < 1 or revision < 1:
            return missing
        for index in reversed(range(len(events))):
            event = events[index]
            if (event.get("change_kind") in ("attempt_succeeded", "native_succeeded")
                    and int(event.get("attempt") or 0) == attempt):
                expected = int(event.get("revision") or 0)
                if expected < 1:
                    return missing
                break
        else:
            return missing
        last_close: str | None = None
        for event in events[index + 1:]:
            kind = event.get("change_kind")
            if kind in ("risk_ratchet", "task_integrated", "task_intent_stale", "task_intent_synced"):
                if int(event.get("revision") or 0) != expected:
                    return reopened
                continue
            if kind != "supersedes_task" and kind not in close.values():
                return reopened
            expected += 1
            if int(event.get("attempt") or 0) != attempt or int(event.get("revision") or 0) != expected:
                return reopened
            if kind != "supersedes_task":
                last_close = kind
        if expected != revision:
            return reopened
        return (True, "") if last_close == close[state] else missing
    except (TypeError, ValueError, OverflowError):
        return missing


class Ledger:
    _integration_job: dict[str, Any] | None = None  # Bound only on a drain's private ledger.
    _read_only_tables: set[str] | None = None  # Some connection adapters bypass __init__.

    def __init__(self, db_path: Path, *, read_only: bool = False) -> None:
        self.db_path = db_path
        if read_only:
            self._read_only_tables = set()
            if db_path.exists():
                with closing(self._connect_readonly()) as conn:
                    self._read_only_tables = {row[0] for row in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type = 'table'"
                    )}
            return
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _connect_readonly(self) -> sqlite3.Connection:
        uri = self.db_path.absolute().as_uri() + "?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        return conn

    def _connect(self) -> sqlite3.Connection:
        if self._read_only_tables is not None:
            return self._connect_readonly()
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = NORMAL;")
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.execute("PRAGMA busy_timeout = 5000;")
        return conn

    @contextmanager
    def _tx(self, *, immediate: bool = False) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE" if immediate else "BEGIN")
            yield conn
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            conn.close()

    # ── Schema / migrations ────────────────────────────────────────────────

    def _init_db(self) -> None:
        conn = self._connect()
        try:
            try:
                # executescript commits any prior transaction. Begin inside the script so DDL rolls back too.
                conn.executescript("BEGIN IMMEDIATE;\n" + SCHEMA_SQL)
                prior = conn.execute("SELECT value FROM schema_meta WHERE key = 'version'").fetchone()
                try:
                    prior_version = int(prior["value"]) if prior else None
                except (TypeError, ValueError):
                    prior_version = None
                for table, column, col_def in _COLUMN_MIGRATIONS:
                    self._ensure_column(conn, table, column, col_def)
                conn.execute("CREATE INDEX IF NOT EXISTS idx_runs_lifecycle ON runs(lifecycle_id)")
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_lease_queue_priority "
                    "ON lease_queue(bucket_key, priority DESC, ticket ASC)"
                )
                _migrate_telemetry(conn)
                self._migrate_integration_verifications_level(conn)
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_int_verif_run_state "
                    "ON integration_verifications(run_id, integration_state_id, spec_digest, verification_level)"
                )
                self._backfill_norm_project_roots(conn)
                if prior_version is not None and prior_version < 5:
                    self._backfill_v5_tasks(conn)
                if prior_version is None or prior_version < SCHEMA_VERSION:
                    conn.execute(
                        "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('version', ?)",
                        (str(SCHEMA_VERSION),),
                    )
                conn.execute("COMMIT")
            except Exception:
                try:
                    conn.execute("ROLLBACK")
                except Exception:
                    pass
                raise
        finally:
            conn.close()

    @staticmethod
    def _ensure_column(conn: sqlite3.Connection, table: str, column: str, col_def: str) -> None:
        cols = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
        if column in cols:
            return
        try:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {col_def}")
        except sqlite3.OperationalError as exc:
            if "duplicate column name" not in str(exc).lower():
                raise

    @staticmethod
    def _migrate_integration_verifications_level(conn: sqlite3.Connection) -> None:
        """Rebuild legacy `integration_verifications` tables onto the 4-column unique key.

        A plain `ALTER TABLE ADD COLUMN` cannot widen a SQLite UNIQUE constraint, so a table created
        before M2 Wave 1 must be rebuilt. Existing rows are preserved with `verification_level='full'`.
        The whole rebuild runs inside `_init_db()`'s `BEGIN IMMEDIATE` transaction and is idempotent.
        """
        table = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'integration_verifications'"
        ).fetchone()
        if table is None:
            return
        cols = {str(row["name"]) for row in conn.execute("PRAGMA table_info(integration_verifications)").fetchall()}
        has_level = "verification_level" in cols
        create_sql = re.sub(r"\s+", " ", str(table["sql"] or "")).casefold()
        has_four_part_unique = (
            "unique(run_id, integration_state_id, spec_digest, verification_level)" in create_sql
        )
        if not has_four_part_unique:
            for index in conn.execute("PRAGMA index_list(integration_verifications)").fetchall():
                if not int(index["unique"]):
                    continue
                index_cols = [
                    str(row["name"])
                    for row in conn.execute(f"PRAGMA index_info({index['name']})").fetchall()
                ]
                if index_cols == ["run_id", "integration_state_id", "spec_digest", "verification_level"]:
                    has_four_part_unique = True
                    break
        if has_level and has_four_part_unique:
            return

        conn.execute("DROP TABLE IF EXISTS integration_verifications_new")
        conn.execute(
            """
            CREATE TABLE integration_verifications_new (
                id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL,
                integration_state_id TEXT NOT NULL, spec_digest TEXT NOT NULL DEFAULT '',
                passed INTEGER NOT NULL, checks_json TEXT NOT NULL DEFAULT '[]',
                detail TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL,
                verification_level TEXT NOT NULL DEFAULT 'full',
                UNIQUE(run_id, integration_state_id, spec_digest, verification_level)
            )
            """
        )
        level_expr = "COALESCE(NULLIF(verification_level, ''), 'full')" if has_level else "'full'"
        conn.execute(
            f"""
            INSERT INTO integration_verifications_new(
                id, run_id, integration_state_id, spec_digest, passed, checks_json, detail, created_at,
                verification_level
            )
            SELECT id, run_id, integration_state_id, spec_digest, passed, checks_json, detail, created_at,
                   {level_expr}
            FROM integration_verifications
            """
        )
        conn.execute("DROP TABLE integration_verifications")
        conn.execute("ALTER TABLE integration_verifications_new RENAME TO integration_verifications")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_int_verif_run_state "
            "ON integration_verifications(run_id, integration_state_id, spec_digest, verification_level)"
        )


    @staticmethod
    def _backfill_norm_project_roots(conn: sqlite3.Connection) -> None:
        rows = conn.execute(
            "SELECT run_id, project_root FROM runs WHERE norm_project_root IS NULL"
        ).fetchall()
        for r in rows:
            try:
                norm = normalize_project_root(str(r["project_root"]))
            except (OSError, ValueError):
                norm = str(r["project_root"])
            conn.execute("UPDATE runs SET norm_project_root = ? WHERE run_id = ?", (norm, r["run_id"]))

    @staticmethod
    def _backfill_v5_tasks(conn: sqlite3.Connection) -> None:
        rows = conn.execute("SELECT task_id, run_id, state, brief_json, created_at FROM tasks").fetchall()
        for r in rows:
            brief = _brief_from_json(r["brief_json"])
            if brief is None:
                continue  # Preserve existing locks when a legacy brief cannot be decoded.
            conn.execute(
                "UPDATE tasks SET competing_group = ?, access = ? WHERE task_id = ?",
                ((brief.competing_group or "").strip(), brief.access.value, r["task_id"]),
            )
            conn.execute("DELETE FROM scope_leases WHERE task_id = ?", (r["task_id"],))
            if r["state"] not in ACTIVE_SCOPE_STATES or brief.access != AccessMode.WRITE:
                continue
            for pat in _write_patterns(brief):
                conn.execute(
                    "INSERT INTO scope_leases(run_id, task_id, pattern, acquired_at) VALUES (?, ?, ?, ?)",
                    (r["run_id"], r["task_id"], pat, r["created_at"] or utc_now_iso()),
                )

    # ── Runs ────────────────────────────────────────────────────────────────

    @staticmethod
    def _assert_no_case_collision(conn: sqlite3.Connection, run_id: str) -> None:
        """Run directories live on case-insensitive filesystems (Windows/macOS): `Demo` and `demo` would share
        `runs/<run_id>/` artifacts, baselines and integration state. Reject the colliding id up front."""
        clash = conn.execute(
            "SELECT run_id FROM runs WHERE LOWER(run_id) = LOWER(?) AND run_id != ? LIMIT 1",
            (run_id, run_id),
        ).fetchone()
        if clash is not None:
            existing_id = str(clash["run_id"])
            raise ConflictError(
                f"Case-insensitive run_id collision: '{run_id}' conflicts with existing run '{existing_id}'"
            )

    @staticmethod
    def _assert_run_project_root(run_row: sqlite3.Row, norm_root: str) -> None:
        """Reject reusing a `run_id` from a different project root inside the caller's IMMEDIATE tx.

        This check must stay atomic with the run lookup: two concurrent first-time preparations for
        the same `run_id` from different repositories would otherwise both observe "no run" and race
        to bind the id. `norm_project_root` is backfilled for pre-v3 rows.
        """
        stored = run_row["norm_project_root"]
        if stored is None:
            try:
                stored = normalize_project_root(str(run_row["project_root"]))
            except (OSError, RuntimeError, TypeError, ValueError):
                stored = str(run_row["project_root"])
        if str(stored) != norm_root:
            raise ValueError(
                f"project_root_mismatch: run '{run_row['run_id']}' is bound to "
                f"{run_row['project_root']!r}, not the requested project root."
            )

    @staticmethod
    def _stamp_task_logged_state(conn: sqlite3.Connection, task_id: str, run_id: str) -> None:
        row = conn.execute("SELECT * FROM tasks WHERE task_id = ? AND run_id = ?", (task_id, run_id)).fetchone()
        if row is not None:
            conn.execute(
                "UPDATE tasks SET logged_state_digest = ? WHERE task_id = ?",
                (compute_task_logged_state_digest(row), task_id),
            )
        conn.execute(
            "UPDATE runs SET logged_task_count = (SELECT COUNT(*) FROM tasks WHERE run_id = ?) WHERE run_id = ?",
            (run_id, run_id),
        )

    @staticmethod
    def _record_context_change(
        conn: sqlite3.Connection, *, run_id: str, entity_kind: str, entity_id: str,
        revision: int = 0, attempt: int = 0, change_kind: str, created_at: str | None = None,
    ) -> int:
        if entity_kind == "task":
            Ledger._stamp_task_logged_state(conn, entity_id, run_id)
        cursor = conn.execute(
            """INSERT INTO context_changes(run_id, entity_kind, entity_id, revision, attempt, change_kind, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (run_id, entity_kind, entity_id, revision, attempt, change_kind, created_at or utc_now_iso()),
        )
        return int(cursor.lastrowid or 0)

    @staticmethod
    def _record_task_change(conn: sqlite3.Connection, task_id: str, change_kind: str, now: str) -> None:
        task = conn.execute(
            "SELECT run_id, revision, attempt FROM tasks WHERE task_id = ?", (task_id,),
        ).fetchone()
        if task is not None:
            Ledger._record_context_change(
                conn, run_id=task["run_id"], entity_kind="task", entity_id=task_id,
                revision=task["revision"], attempt=task["attempt"], change_kind=change_kind, created_at=now,
            )

    def _status_snapshot(self, run_id: str) -> tuple[dict[str, Any] | None, int, list[dict[str, Any]], list[str]]:
        """Read the count, sequence and rows from one snapshot so concurrent prepares don't cause resets."""
        with self._tx() as conn:
            run = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            latest = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM context_changes WHERE run_id = ?", (run_id,),
            ).fetchone()[0]
            tasks = self.list_tasks(run_id, _conn=conn)
            # A later logged write refreshes COUNT(*) even if a different task was deleted out of band.
            missing = conn.execute(
                """SELECT entity_id FROM context_changes WHERE run_id = ? AND entity_kind = 'task'
                   EXCEPT SELECT task_id FROM tasks WHERE run_id = ? ORDER BY 1""",
                (run_id, run_id),
            )
            return dict(run) if run else None, int(latest), tasks, [row[0] for row in missing]

    def arena_closure_snapshot(
        self, run_id: str, *, task_ids: Sequence[str] = (), competing_group: str | None = None,
    ) -> dict[str, Any]:
        """Read judge rows, group membership and complete task histories at one SQLite snapshot."""
        with self._tx() as conn:
            rows = conn.execute(
                """SELECT * FROM tasks WHERE run_id=? AND
                   (task_id IN (SELECT value FROM json_each(?)) OR trim(competing_group)=?)""",
                (run_id, json.dumps(list(task_ids)), competing_group),
            )
            tasks = {row["task_id"]: dict(row) for row in rows}
            group = [row for row in tasks.values() if (row["competing_group"] or "").strip() == competing_group]
            events: dict[str, list[dict[str, Any]]] = {tid: [] for tid in tasks}
            for event in conn.execute(
                """SELECT * FROM context_changes WHERE run_id=? AND entity_kind='task'
                   AND entity_id IN (SELECT value FROM json_each(?)) ORDER BY seq ASC""",
                (run_id, json.dumps(list(tasks))),
            ):
                events[event["entity_id"]].append(dict(event))
            return {
                "tasks_by_id": tasks, "group_tasks": group,
                "proven_closures": {tid: proven_successful_closure(row, events[tid]) for tid, row in tasks.items()},
            }

    def list_context_changes(self, run_id: str, *, after_seq: int = 0, limit: int = 200) -> list[dict[str, Any]]:
        with self._tx() as conn:
            rows = conn.execute(
                "SELECT * FROM context_changes WHERE run_id = ? AND seq > ? ORDER BY seq ASC LIMIT ?",
                (run_id, after_seq, max(1, min(int(limit), 2000))),
            )
            return [dict(row) for row in rows]

    def latest_context_change_seq(self, run_id: str) -> int:
        with self._tx() as conn:
            return int(conn.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM context_changes WHERE run_id = ?", (run_id,)
            ).fetchone()[0])

    @staticmethod
    def _cached_amendments(row: sqlite3.Row) -> list[dict[str, Any]]:
        try:
            entries = json.loads(row["active_amendments_json"])
        except (ValueError, TypeError, RecursionError):
            return []
        if not isinstance(entries, list):
            return []
        return resolve_intent_state([entry for entry in entries if isinstance(entry, dict)])[0]

    def append_intent_amendment(
        self, run_id: str, *, run_dir: Path | None = None, source: str, action: str, text: str,
        target: str = "run", old_ref: str | None = None, reason: str = "", created_at: str | None = None,
    ) -> dict[str, Any]:
        validate_intent_amendment(source, action, target, text, old_ref)
        with self._tx(immediate=True) as conn:
            row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if row is None:
                raise KeyError(f"Run '{run_id}' not found")
            now = created_at or utc_now_iso()
            previous_revision = int(row["intent_revision"] or 0)
            revision = previous_revision + 1
            prior = (
                read_intent_log(run_dir, max_rev=previous_revision)
                if run_dir is not None else self._cached_amendments(row)
            )
            entry: dict[str, Any] = {
                "rev": revision, "source": source, "target": target.strip(), "action": action,
                "text": text.strip(), "reason": (reason or "").strip(), "created_at": now,
            }
            if old_ref and old_ref.strip():
                entry["old_ref"] = old_ref.strip()
            active, superseded = resolve_intent_state([*prior, entry])
            digest = compute_effective_objective_sha256(str(row["objective"] or ""), active)
            if run_dir is not None:
                append_intent_log_entry(run_dir, entry)
            stopping = action in STOPPING_INTENT_ACTIONS
            conn.execute(
                """UPDATE runs SET intent_revision = ?, effective_objective_sha256 = ?,
                   last_stopping_intent_revision = MAX(last_stopping_intent_revision, ?),
                   active_amendments_json = ?, updated_at = ? WHERE run_id = ?""",
                (revision, digest, revision if stopping else 0,
                 json.dumps(active, ensure_ascii=False, separators=(",", ":")), now, run_id),
            )
            self._record_context_change(
                conn, run_id=run_id, entity_kind="run", entity_id=run_id,
                revision=revision, change_kind=f"intent_{action}", created_at=now,
            )
            running = conn.execute(
                "SELECT task_id, revision, attempt FROM tasks WHERE run_id = ? AND state = 'running' ORDER BY task_id",
                (run_id,),
            ).fetchall()
            for task in running:
                conn.execute(
                    """UPDATE tasks SET intent_stale = 1, intent_stale_stopping = MAX(intent_stale_stopping, ?),
                       updated_at = ? WHERE task_id = ?""",
                    (int(stopping), now, task["task_id"]),
                )
                self._record_context_change(
                    conn, run_id=run_id, entity_kind="task", entity_id=task["task_id"],
                    revision=task["revision"], attempt=task["attempt"], change_kind="task_intent_stale", created_at=now,
                )
            return {
                "ok": True, "run_id": run_id, "previous_revision": previous_revision, "intent_revision": revision,
                "effective_objective_sha256": digest, "entry": entry, "active_amendments": active,
                "superseded_amendments": superseded, "stale_running_task_ids": [task["task_id"] for task in running],
                "stopping_action": stopping,
            }

    def get_run_intent_revision(self, run_id: str) -> int:
        return self.list_runs_intent_revisions([run_id]).get(run_id, 0)

    def list_runs_intent_revisions(self, run_ids: Sequence[str]) -> dict[str, int]:
        if not run_ids:
            return {}
        placeholders = ",".join("?" for _ in run_ids)
        with self._tx() as conn:
            rows = conn.execute(f"SELECT run_id, intent_revision FROM runs WHERE run_id IN ({placeholders})", run_ids)
            return {row["run_id"]: int(row["intent_revision"]) for row in rows}

    def mark_task_intent_synced(
        self, task_id: str, *, intent_revision: int, _conn: sqlite3.Connection | None = None,
        _now: str | None = None, record_change: bool = True,
    ) -> None:
        with nullcontext(_conn) if _conn is not None else self._tx(immediate=True) as conn:
            now = _now or utc_now_iso()
            updated = conn.execute(
                """UPDATE tasks SET last_intent_revision = :revision,
                   intent_stale = CASE WHEN runs.intent_revision > :revision THEN intent_stale ELSE 0 END,
                   intent_stale_stopping = CASE WHEN runs.intent_revision > :revision
                                                THEN intent_stale_stopping ELSE 0 END,
                   updated_at = :now FROM runs WHERE tasks.run_id = runs.run_id AND tasks.task_id = :task_id
                   AND (last_intent_revision < :revision
                        OR (last_intent_revision = :revision AND runs.intent_revision <= :revision
                            AND (intent_stale != 0 OR intent_stale_stopping != 0)))""",
                {"revision": intent_revision, "now": now, "task_id": task_id},
            )
            if updated.rowcount and record_change:
                self._record_task_change(conn, task_id, "task_intent_synced", now)

    def is_task_intent_stale(self, task_id: str) -> bool:
        with self._tx() as conn:
            row = conn.execute("SELECT intent_stale FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            return bool(row and row["intent_stale"])

    def _update_run_objective(
        self, conn: sqlite3.Connection, row: sqlite3.Row, objective: str, now: str, run_dir: Path | None,
    ) -> None:
        revision = int(row["intent_revision"] or 0)
        digest = str(row["effective_objective_sha256"] or "")
        active = self._cached_amendments(row)
        if revision > 0 or digest:
            if not active and run_dir is not None:
                active, _ = resolve_intent_state(read_intent_log(run_dir, max_rev=revision))
            digest = compute_effective_objective_sha256(objective, active)
        conn.execute(
            """UPDATE runs SET objective = ?, effective_objective_sha256 = ?, active_amendments_json = ?,
               updated_at = ? WHERE run_id = ?""",
            (objective, digest, json.dumps(active, ensure_ascii=False, separators=(",", ":")), now, row["run_id"]),
        )
        self._record_context_change(
            conn, run_id=row["run_id"], entity_kind="run", entity_id=row["run_id"],
            revision=revision, change_kind="run_objective_set", created_at=now,
        )

    # ── Mission queue ───────────────────────────────────────────────────────

    def get_queue_global_config(self) -> dict[str, Any]:
        with self._tx() as conn:
            return dict(conn.execute("SELECT * FROM queue_global_config WHERE singleton_id=1").fetchone())

    def update_queue_global_config(self, **changes: Any) -> dict[str, Any]:
        allowed = {"max_concurrent", "paused", "cooldown_until", "cooldown_reason", "watcher_pid", "watcher_expires_at"}
        if unknown := changes.keys() - allowed:
            raise ValueError(f"Unknown queue config fields: {sorted(unknown)}")
        changes["updated_at"] = _queue_timestamp()
        assignments = ", ".join(f"{key}=?" for key in changes)
        with self._tx(immediate=True) as conn:
            conn.execute(f"UPDATE queue_global_config SET {assignments} WHERE singleton_id=1", tuple(changes.values()))
            return dict(conn.execute("SELECT * FROM queue_global_config WHERE singleton_id=1").fetchone())

    def upsert_queue_workspace_policy(
        self, norm_project_root: str, project_root: str, **changes: Any,
    ) -> dict[str, Any]:
        """Refresh a workspace without resetting omitted policy fields (especially pause)."""
        if unknown := changes.keys() - {"paused", "p4_staging_client", "last_seen_head"}:
            raise ValueError(f"Unknown workspace policy fields: {sorted(unknown)}")
        changes.update(project_root=project_root, updated_at=_queue_timestamp())
        columns = ", ".join(changes)
        values = ", ".join("?" for _ in changes)
        assignments = ", ".join(f"{key}=excluded.{key}" for key in changes)
        with self._tx(immediate=True) as conn:
            conn.execute(
                f"INSERT INTO queue_workspace_policies(norm_project_root, {columns}) VALUES (?, {values}) "
                f"ON CONFLICT(norm_project_root) DO UPDATE SET {assignments}",
                (norm_project_root, *changes.values()),
            )
            return dict(conn.execute(
                "SELECT * FROM queue_workspace_policies WHERE norm_project_root=?", (norm_project_root,),
            ).fetchone())

    def get_queue_workspace_policy(self, norm_project_root: str) -> dict[str, Any] | None:
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM queue_workspace_policies WHERE norm_project_root=?", (norm_project_root,),
            ).fetchone()
            return dict(row) if row else None

    def create_queue_item(
        self, *, item_id: str, norm_project_root: str, prompt: str, sort_key: int,
        subdir_hint: str = "", project_root: str | None = None, **fields: Any,
    ) -> dict[str, Any]:
        """Register the workspace and item atomically. Verification evidence is never caller-supplied."""
        allowed = {
            "state", "defer_reason", "edit_lock_until", "edit_owner", "ignored_blockers_json", "scope_released",
            "dispatch_token", "dispatch_gen", "dispatch_phase", "dispatch_deadline", "conversation_id",
            "isolation_path", "isolation_ref", "base_fingerprint", "outcome", "replaced_item_id", "requeue_requested",
        }
        if unknown := fields.keys() - allowed:
            raise ValueError(f"Unknown queue item fields: {sorted(unknown)}")
        if fields.get("isolation_path") is not None:
            fields["isolation_path"] = normalize_project_root(fields["isolation_path"])
        now = _queue_timestamp()
        fields.update(item_id=item_id, norm_project_root=norm_project_root, prompt=prompt, sort_key=sort_key,
                      subdir_hint=subdir_hint, created_at=now, updated_at=now)
        with self._tx(immediate=True) as conn:
            conn.execute(
                "INSERT INTO queue_workspace_policies(norm_project_root, project_root, updated_at) "
                "VALUES (?, ?, ?) ON CONFLICT(norm_project_root) DO NOTHING",
                (norm_project_root, project_root or norm_project_root, now),
            )
            conn.execute(
                f"INSERT INTO queue_items({', '.join(fields)}) VALUES ({', '.join('?' for _ in fields)})",
                tuple(fields.values()),
            )
            return dict(conn.execute("SELECT * FROM queue_items WHERE item_id=?", (item_id,)).fetchone())

    def get_queue_item(self, item_id: str) -> dict[str, Any] | None:
        with self._tx() as conn:
            row = conn.execute("SELECT * FROM queue_items WHERE item_id=?", (item_id,)).fetchone()
            return dict(row) if row else None

    def list_queue_items(
        self, *, norm_project_root: str | None = None, state: str | None = None,
    ) -> list[dict[str, Any]]:
        with self._tx() as conn:
            rows = conn.execute(
                """SELECT * FROM queue_items WHERE (? IS NULL OR norm_project_root=?)
                   AND (? IS NULL OR state=?) ORDER BY sort_key, item_id""",
                (norm_project_root, norm_project_root, state, state),
            )
            return [dict(row) for row in rows]

    def replace_queue_item_scopes(self, item_id: str, scopes: Sequence[Mapping[str, Any]]) -> None:
        with self._tx(immediate=True) as conn:
            self._replace_queue_item_scopes_in_tx(conn, item_id, scopes)

    @staticmethod
    def _replace_queue_item_scopes_in_tx(
        conn: sqlite3.Connection, item_id: str, scopes: Sequence[Mapping[str, Any]],
    ) -> None:
        conn.execute("DELETE FROM queue_item_scopes WHERE item_id=?", (item_id,))
        conn.executemany(
            """INSERT INTO queue_item_scopes(item_id, ordinal, scope_kind, relpath, symbol_key,
               start_line, end_line, source) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            ((item_id, s.get("ordinal", i), s["scope_kind"], s.get("relpath", ""), s.get("symbol_key", ""),
              s.get("start_line"), s.get("end_line"), s["source"]) for i, s in enumerate(scopes)),
        )

    def list_queue_item_scopes(self, item_id: str) -> list[dict[str, Any]]:
        with self._tx() as conn:
            return [dict(row) for row in conn.execute(
                "SELECT * FROM queue_item_scopes WHERE item_id=? ORDER BY ordinal", (item_id,),
            )]

    @staticmethod
    def _isolation_item(conn: sqlite3.Connection, norm_root: str) -> sqlite3.Row | None:
        rows = conn.execute(
            """SELECT * FROM queue_items WHERE isolation_path=?
               AND (state='running' OR (state='handed_off' AND scope_released=0)) LIMIT 2""",
            (norm_root,),
        ).fetchall()
        if len(rows) > 1:
            raise ConflictError("Ambiguous queue isolation path")
        return rows[0] if rows else None

    def get_queue_item_for_isolation(self, project_root: str | Path) -> dict[str, Any] | None:
        norm_root = normalize_project_root(project_root)
        with self._tx() as conn:
            item = self._isolation_item(conn, norm_root)
            return dict(item) if item else None

    def list_queue_runs(self, item_id: str, dispatch_gen: int) -> list[dict[str, Any]]:
        """The card's run_id is a navigation pointer, not the set of runs for this dispatch."""
        with self._tx() as conn:
            return [dict(row) for row in conn.execute(
                """SELECT * FROM runs WHERE origin_kind='queue' AND queue_item_id=? AND queue_dispatch_gen=?
                   ORDER BY created_at, run_id""",
                (item_id, dispatch_gen),
            )]

    def bind_interactive_run_owner(self, run_id: str, owner_conversation_id: str) -> bool:
        """First owner wins. A replay by the same owner is also successful."""
        if not owner_conversation_id.strip():
            raise ValueError("An owner conversation ID is required")
        with self._tx(immediate=True) as conn:
            changed = conn.execute(
                """UPDATE runs SET owner_conversation_id=?
                   WHERE run_id=? AND origin_kind='interactive' AND owner_conversation_id=''""",
                (owner_conversation_id, run_id),
            ).rowcount
            return bool(changed) or conn.execute(
                "SELECT 1 FROM runs WHERE run_id=? AND origin_kind='interactive' AND owner_conversation_id=?",
                (run_id, owner_conversation_id),
            ).fetchone() is not None

    def _insert_run(
        self, conn: sqlite3.Connection, *, run_id: str, project_root: str, norm_root: str,
        logical_workspace_root: str | None, item: sqlite3.Row | None, objective: str,
        base_commit: str | None, now: str,
    ) -> None:
        self._assert_no_case_collision(conn, run_id)
        logical_root = item["norm_project_root"] if item else logical_workspace_root or norm_root
        running = item if item and item["state"] == "running" else None
        if running and running["requeue_requested"]:
            raise ConflictError("Queue item has requeue_requested=1")
        conn.execute(
            """INSERT INTO runs(run_id, project_root, objective, base_commit, status, created_at, updated_at,
                   norm_project_root, logical_workspace_root, origin_kind, queue_item_id,
                   queue_dispatch_gen, owner_conversation_id)
               VALUES (?, ?, ?, ?, 'active', ?, ?, ?, ?, ?, ?, ?, COALESCE(?, ''))""",
            (run_id, project_root, objective, base_commit, now, now, norm_root, logical_root,
             "queue" if running else "interactive", running["item_id"] if running else "",
             running["dispatch_gen"] if running else 0, running["conversation_id"] if running else None),
        )
        if running:
            conn.execute("UPDATE queue_items SET run_id=?, updated_at=? WHERE item_id=?",
                         (run_id, _queue_timestamp(), running["item_id"]))
        self._record_context_change(
            conn, run_id=run_id, entity_kind="run", entity_id=run_id, change_kind="run_created", created_at=now,
        )

    def ensure_run(
        self,
        run_id: str,
        project_root: str,
        objective: str = "",
        base_commit: str | None = None,
        *, run_dir: Path | None = None, logical_workspace_root: str | None = None,
    ) -> dict[str, Any]:
        validate_run_id(run_id)
        now = utc_now_iso()
        norm_root = normalize_project_root(project_root)
        with self._tx(immediate=True) as conn:
            item = self._isolation_item(conn, norm_root)
            row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if row is not None:
                self._assert_run_project_root(row, norm_root)
                # Preserve an existing objective; only fill it when it is still blank.
                if objective.strip() and not str(row["objective"] or "").strip():
                    self._update_run_objective(conn, row, objective, now, run_dir)
                    row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
                return dict(row)
            self._insert_run(
                conn, run_id=run_id, project_root=project_root, norm_root=norm_root,
                logical_workspace_root=logical_workspace_root, item=item,
                objective=objective, base_commit=base_commit, now=now,
            )
            row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            return dict(row)

    def set_run_objective(
        self, run_id: str, objective: str, *, overwrite: bool = False, run_dir: Path | None = None,
    ) -> None:
        """Bind a run-level objective, preserving a non-empty one unless `overwrite=True`."""
        with self._tx(immediate=True) as conn:
            row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if row is None:
                raise KeyError(f"Run '{run_id}' not found")
            if not overwrite and str(row["objective"] or "").strip():
                return
            self._update_run_objective(conn, row, objective, utc_now_iso(), run_dir)

    def set_run_lifecycle_id(self, run_id: str, lifecycle_id: str) -> None:
        if not lifecycle_id.strip():
            raise ValueError("empty lifecycle_id")
        with self._tx(immediate=True) as conn:
            row = conn.execute("SELECT lifecycle_id FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if row is None:
                raise KeyError(run_id)
            if row["lifecycle_id"] and row["lifecycle_id"] != lifecycle_id:
                raise ConflictError("run already belongs to another lifecycle")
            conn.execute("UPDATE runs SET lifecycle_id=? WHERE run_id=?", (lifecycle_id, run_id))

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    @staticmethod
    def _run_retry_counts(conn: sqlite3.Connection, run_id: str) -> tuple[int, int]:
        row = conn.execute(
            "SELECT retry_count, max_run_retries FROM runs WHERE run_id = ?", (run_id,),
        ).fetchone()
        if row is None:
            raise KeyError(f"Run '{run_id}' not found")
        return row["retry_count"], row["max_run_retries"]

    def set_run_max_retries(self, run_id: str, max_run_retries: int) -> dict[str, int]:
        if type(max_run_retries) is not int or max_run_retries < 0:
            raise ValueError("max_run_retries must be a non-negative integer.")
        with self._tx(immediate=True) as conn:
            retry_count, _ = self._run_retry_counts(conn, run_id)
            now = utc_now_iso()
            conn.execute(
                "UPDATE runs SET max_run_retries = ?, updated_at = ? WHERE run_id = ?",
                (max_run_retries, now, run_id),
            )
            self._record_context_change(
                conn, run_id=run_id, entity_kind="run", entity_id=run_id, revision=0, attempt=0,
                change_kind="run_retry_budget_updated", created_at=now,
            )
            return {"retry_count": retry_count, "max_run_retries": max_run_retries}

    def get_run_retry_budget(self, run_id: str) -> dict[str, int | None]:
        with self._tx() as conn:
            retry_count, max_run_retries = self._run_retry_counts(conn, run_id)
            return {
                "retry_count": retry_count,
                "max_run_retries": max_run_retries,
                "remaining": None if max_run_retries == 0 else max(0, max_run_retries - retry_count),
            }

    @staticmethod
    def _validate_run_lease(owner_id: str, ttl_s: int) -> str:
        if not isinstance(owner_id, str) or not owner_id.strip():
            raise ValueError("owner_id must be non-empty.")
        if type(ttl_s) is not int or not 1 <= ttl_s <= 86400 * 7:
            raise ValueError("ttl_s must be an integer between 1 and 604800.")
        return owner_id.strip()

    @staticmethod
    def _read_run_lease(conn: sqlite3.Connection, run_id: str, now: datetime) -> dict[str, Any] | None:
        row = conn.execute("SELECT * FROM run_leases WHERE run_id = ?", (run_id,)).fetchone()
        if row is None:
            return None
        expires = _parse_iso(row["expires_at"])
        if expires is None:
            raise ValueError(f"Invalid run lease expiry for run '{run_id}'.")
        return {**dict(row), "expired": expires <= now}

    @staticmethod
    def _run_lease_conflict(lease: dict[str, Any]) -> ConflictError:
        return ConflictError(
            f"run_lease_held: run '{lease['run_id']}' is leased by '{lease['owner_id']}' until {lease['expires_at']}"
        )

    def acquire_run_lease(
        self, run_id: str, *, owner_id: str, holder_kind: str = "host", ttl_s: int = 1800,
        force: bool = False, takeover_reason: str = "",
    ) -> dict[str, Any]:
        owner_id = self._validate_run_lease(owner_id, ttl_s)
        if not isinstance(holder_kind, str) or holder_kind.strip() not in ("host", "runtime", "cli"):
            raise ValueError("holder_kind must be host, runtime or cli.")
        with self._tx(immediate=True) as conn:
            if conn.execute("SELECT 1 FROM runs WHERE run_id = ?", (run_id,)).fetchone() is None:
                raise KeyError(f"Run '{run_id}' not found")
            now = _now()
            timestamp = _iso(now)
            previous = self._read_run_lease(conn, run_id, now)
            acquired_at = timestamp
            reason = ""
            change_kind = "run_lease_acquired"
            if previous and not previous["expired"]:
                if previous["owner_id"] == owner_id:
                    acquired_at = previous["acquired_at"]
                    reason = previous["takeover_reason"]
                    change_kind = ""
                else:
                    if not force:
                        raise self._run_lease_conflict(previous)
                    reason = takeover_reason.strip()
                    if not reason:
                        raise ValueError("takeover_reason is required when force-taking over an active run lease.")
                    change_kind = "run_lease_taken_over"

            lease = {
                "run_id": run_id, "owner_id": owner_id, "holder_kind": holder_kind.strip(),
                "acquired_at": acquired_at, "heartbeat_at": timestamp,
                "expires_at": _iso(now + timedelta(seconds=ttl_s)), "takeover_reason": reason,
            }
            conn.execute(
                """INSERT INTO run_leases(run_id, owner_id, holder_kind, acquired_at, heartbeat_at,
                                          expires_at, takeover_reason)
                   VALUES (:run_id, :owner_id, :holder_kind, :acquired_at, :heartbeat_at, :expires_at, :takeover_reason)
                   ON CONFLICT(run_id) DO UPDATE SET owner_id = excluded.owner_id, holder_kind = excluded.holder_kind,
                       acquired_at = excluded.acquired_at, heartbeat_at = excluded.heartbeat_at,
                       expires_at = excluded.expires_at, takeover_reason = excluded.takeover_reason""",
                lease,
            )
            if change_kind:
                self._record_context_change(
                    conn, run_id=run_id, entity_kind="run", entity_id=run_id, change_kind=change_kind,
                    created_at=timestamp,
                )
            return {**lease, "expired": False}

    def list_active_run_leases(
        self, *, owner_id: str | None = None, now_iso: str | None = None,
    ) -> list[dict[str, Any]]:
        now = _now() if now_iso is None else _parse_iso(now_iso)
        if now is None:
            raise ValueError("Invalid now_iso for run leases")
        with self._tx() as conn:
            rows = conn.execute(
                "SELECT * FROM run_leases WHERE (? IS NULL OR owner_id = ?) ORDER BY run_id", (owner_id, owner_id),
            )
            return [dict(row, expired=False) for row in rows
                    if (expires := _parse_iso(row["expires_at"])) is not None and expires > now]

    def renew_run_lease(self, run_id: str, *, owner_id: str, ttl_s: int = 1800) -> dict[str, Any]:
        owner_id = self._validate_run_lease(owner_id, ttl_s)
        with self._tx(immediate=True) as conn:
            now = _now()
            lease = self._read_run_lease(conn, run_id, now)
            if not lease or lease["owner_id"] != owner_id or lease["expired"]:
                raise ConflictError(f"run_lease_not_held: run '{run_id}' has no active lease held by '{owner_id}'")
            lease["heartbeat_at"] = _iso(now)
            lease["expires_at"] = _iso(now + timedelta(seconds=ttl_s))
            conn.execute(
                "UPDATE run_leases SET heartbeat_at = ?, expires_at = ? WHERE run_id = ?",
                (lease["heartbeat_at"], lease["expires_at"], run_id),
            )
            return lease

    def release_run_lease(self, run_id: str, *, owner_id: str, force: bool = False) -> bool:
        with self._tx(immediate=True) as conn:
            now = _now()
            lease = self._read_run_lease(conn, run_id, now)
            if lease is None:
                return False
            if lease["owner_id"] != owner_id.strip() and not force and not lease["expired"]:
                raise self._run_lease_conflict(lease)
            conn.execute("DELETE FROM run_leases WHERE run_id = ?", (run_id,))
            self._record_context_change(
                conn, run_id=run_id, entity_kind="run", entity_id=run_id,
                change_kind="run_lease_released", created_at=_iso(now),
            )
            return True

    def get_run_lease(self, run_id: str, *, include_expired: bool = False) -> dict[str, Any] | None:
        with self._tx() as conn:
            lease = self._read_run_lease(conn, run_id, _now())
            if lease and lease["expired"] and not include_expired:
                return None
            return lease

    def list_runs(self, limit: int = 20) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT * FROM runs ORDER BY updated_at DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    # ── Tasks (Idempotent prepare + CAS) ────────────────────────────────────

    @staticmethod
    def _active_write_holders(
        conn: sqlite3.Connection, run_id: str, *, exclude_task_id: str | None = None
    ) -> dict[str, dict[str, Any]]:
        placeholders = ",".join("?" for _ in ACTIVE_SCOPE_STATES)
        rows = conn.execute(
            f"""
            SELECT sl.task_id, sl.pattern, t.depends_on_json, t.competing_group, t.state, sl.id, sl.run_id
            FROM scope_leases sl
            JOIN tasks t ON t.task_id = sl.task_id
            WHERE sl.run_id = ?
              AND t.state IN ({placeholders})
            UNION ALL
            SELECT task_id, pattern, '[]', NULL, 'accepted', NULL, run_id FROM ({_PENDING})
            WHERE norm_project_root=(SELECT norm_project_root FROM runs WHERE run_id=?)
            ORDER BY 6
            """,
            (run_id, *ACTIVE_SCOPE_STATES, run_id),
        ).fetchall()
        holders: dict[str, dict[str, Any]] = {}
        for r in rows:
            tid = str(r["task_id"])
            if exclude_task_id is not None and tid == exclude_task_id:
                continue
            entry = holders.setdefault(
                tid,
                {
                    "patterns": [],
                    "depends_on": [],
                    "run_id": r["run_id"],
                    "competing_group": r["competing_group"],
                    "state": str(r["state"]),
                },
            )
            entry["patterns"].append(str(r["pattern"]))
            if not entry["depends_on"]:
                try:
                    entry["depends_on"] = list(json.loads(r["depends_on_json"] or "[]"))
                except (TypeError, ValueError):
                    entry["depends_on"] = []
        return holders

    @staticmethod
    def _transitive_dependency_ancestors(
        conn: sqlite3.Connection, run_id: str, depends_on: list[str]
    ) -> set[str]:
        """Return every transitive `depends_on` ancestor of `depends_on` within `run_id`.

        Parallel write-scope safety only requires *serialization*, so a task that transitively
        depends on an active writer (A -> B -> C) must be allowed to reuse that writer's scope:
        the DAG guarantees C never runs until A and B have completed.
        """
        rows = conn.execute(
            "SELECT task_id, depends_on_json FROM tasks WHERE run_id = ?", (run_id,)
        ).fetchall()
        parents: dict[str, list[str]] = {}
        for row in rows:
            try:
                raw = json.loads(row["depends_on_json"] or "[]")
            except (TypeError, ValueError):
                raw = []
            parents[str(row["task_id"])] = [str(dep) for dep in raw] if isinstance(raw, list) else []
        ancestors: set[str] = set()
        stack = [str(dep) for dep in depends_on]
        while stack:  # `ancestors` doubles as the visited set, so cycles terminate.
            dep = stack.pop()
            if dep in ancestors:
                continue
            ancestors.add(dep)
            stack.extend(parents.get(dep, []))
        return ancestors

    @staticmethod
    def _transitive_dependency_descendants(
        conn: sqlite3.Connection, run_id: str, task_id: str
    ) -> set[str]:
        """Return every task that transitively depends on `task_id` within `run_id`.

        Retrying `A` in `A -> B -> C` must not be treated as a parallel scope conflict with `C`:
        the DAG already serializes `C` behind `A`, so the retry reuses the same scope safely.
        """
        rows = conn.execute(
            "SELECT task_id, depends_on_json FROM tasks WHERE run_id = ?", (run_id,)
        ).fetchall()
        children: dict[str, list[str]] = {}
        for row in rows:
            try:
                raw = json.loads(row["depends_on_json"] or "[]")
            except (TypeError, ValueError):
                raw = []
            if not isinstance(raw, list):
                continue
            for dep in raw:
                children.setdefault(str(dep), []).append(str(row["task_id"]))
        descendants: set[str] = set()
        stack = list(children.get(str(task_id), []))
        while stack:  # `descendants` doubles as the visited set, so cycles terminate.
            child = stack.pop()
            if child in descendants:
                continue
            descendants.add(child)
            stack.extend(children.get(child, []))
        return descendants

    def _holder_actively_running(
        self, conn: sqlite3.Connection, holder_id: str, info: dict[str, Any]
    ) -> bool:
        """True when a write holder is executing now (RUNNING state or a non-stale execution lease).

        A transitive descendant is only exempt from a retry's overlap check while it is *not*
        actively running: retrying `A` must never reuse scope concurrently with a live `C`.
        """
        if str(info.get("state")) == TaskState.RUNNING.value:
            return True
        rows = conn.execute("SELECT * FROM leases WHERE task_id = ?", (holder_id,)).fetchall()
        now = _now()
        return any(not self._lease_is_stale(row, now) for row in rows)

    def _check_same_run_overlaps(
        self,
        conn: sqlite3.Connection,
        *,
        run_id: str,
        write_scope: list[str],
        depends_on: list[str],
        competing_group: str = "",
        self_task_id: str | None = None,
    ) -> None:
        holders = self._active_write_holders(conn, run_id, exclude_task_id=self_task_id)
        dep_set = self._transitive_dependency_ancestors(conn, run_id, depends_on)
        descendants = (
            self._transitive_dependency_descendants(conn, run_id, self_task_id)
            if self_task_id is not None
            else set()
        )
        conflicts: list[dict[str, Any]] = []
        for holder_id, info in holders.items():
            exempt_descendant = holder_id in descendants and not self._holder_actively_running(
                conn, holder_id, info
            )
            if (
                (holder_id in dep_set and info["run_id"] == run_id)
                or (exempt_descendant and info["state"] != "accepted")
                or (competing_group and competing_group == info["competing_group"])
            ):
                continue
            overlaps = scopes_overlap(write_scope, info["patterns"])
            if overlaps:
                conflicts.append({"task_id": holder_id, "overlaps": overlaps})
        if conflicts:
            raise ScopeConflictError(
                f"write_scope overlaps active write task(s) without `depends_on`: {conflicts}",
                conflicts=conflicts,
            )

    def prepare_task(
        self,
        *,
        run_id: str,
        request_id: str,
        project_root: str,
        brief: TaskBrief,
        agent_id: str,
        family: str,
        model: str | None,
        effort: str | None,
        agent_family: str | None = None,
        objective: str = "",
        base_commit: str | None = None,
        provider: str | None = None,
        provider_channel: str | None = None,
        account_fingerprint: str = "default",
        tier: str | None = None,
        logical_workspace_root: str | None = None,
        _native_tasks_dir: Path | None = None,
    ) -> tuple[dict[str, Any], bool]:
        """Idempotently register a task. Returns `(task_row, created_new)`."""
        validate_run_id(run_id)
        brief_json = brief.model_dump_json()
        now = utc_now_iso()
        norm_root = normalize_project_root(project_root)
        with self._tx(immediate=True) as conn:
            item = self._isolation_item(conn, norm_root)
            run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if run_row is None:
                self._insert_run(
                    conn, run_id=run_id, project_root=project_root, norm_root=norm_root,
                    logical_workspace_root=logical_workspace_root, item=item,
                    objective=objective or brief.goal, base_commit=base_commit, now=now,
                )
            else:
                self._assert_run_project_root(run_row, norm_root)

            existing = conn.execute(
                "SELECT * FROM tasks WHERE run_id = ? AND request_id = ?",
                (run_id, request_id),
            ).fetchone()
            if existing is not None:
                # Semantic (not byte) comparison: a pre-upgrade serialization lacks newer default fields.
                stored = _brief_from_json(existing["brief_json"])
                if stored is None or stored.idempotency_view() != brief.idempotency_view():
                    raise ConflictError(
                        f"Idempotency conflict: request_id '{request_id}' already exists in run '{run_id}' with different brief."
                    )
                return dict(existing), False

            if item and item["requeue_requested"]:
                raise ConflictError("Queue item has requeue_requested=1")

            # Enforce parallel write-scope locks unless explicitly serialized via `depends_on`
            competing_group = (brief.competing_group or "").strip()
            if brief.access == AccessMode.WRITE:
                self._check_same_run_overlaps(
                    conn, run_id=run_id, write_scope=brief.write_scope, depends_on=brief.depends_on,
                    competing_group=competing_group,
                )

            task_id = f"t-{uuid.uuid4().hex[:10]}"
            author_families = _merge_author_families(
                [],
                brief.carried_author_families,
                [family, agent_family] if brief.access == AccessMode.WRITE or competing_group else [],
            )
            conn.execute(
                """
                INSERT INTO tasks(
                    task_id, run_id, request_id, role, agent_id, family, model, effort,
                    state, revision, attempt, brief_json, depends_on_json, created_at, updated_at,
                    provider, provider_channel, account_fingerprint, tier, competing_group, access,
                    author_families_json, last_intent_revision
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    task_id,
                    run_id,
                    request_id,
                    brief.role.value,
                    agent_id,
                    family,
                    model,
                    effort,
                    TaskState.PREPARED.value,
                    brief_json,
                    json.dumps(brief.depends_on),
                    now,
                    now,
                    provider,
                    provider_channel,
                    account_fingerprint or "default",
                    tier,
                    competing_group,
                    brief.access.value,
                    json.dumps(author_families),
                    run_row["intent_revision"] if run_row is not None else 0,
                ),
            )
            self._record_context_change(
                conn, run_id=run_id, entity_kind="task", entity_id=task_id,
                revision=1, change_kind="task_prepared", created_at=now,
            )
            if _native_tasks_dir is not None:
                conn.execute("UPDATE tasks SET prompt_path = ? WHERE task_id = ?",
                             (str(_native_tasks_dir / task_id / "native_workspace.json"), task_id))
            if brief.access == AccessMode.WRITE:
                for pat in _write_patterns(brief):
                    conn.execute(
                        "INSERT INTO scope_leases(run_id, task_id, pattern, acquired_at) VALUES (?, ?, ?, ?)",
                        (run_id, task_id, pat, now),
                    )
            conn.execute("UPDATE runs SET updated_at = ? WHERE run_id = ?", (now, run_id))
            row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            _record_created_task(task_id)
            receipt = dict(row)
            if agent_id.startswith("native:"):
                receipt.update(self._issue_native_grant(conn, row, "prepare", max(brief.timeout_s * 2, 3600)))
            return receipt, True

    def list_pending_merges(self, run_id: str) -> list[dict[str, Any]]:
        with self._tx() as conn:
            return [dict(row) for row in conn.execute(_PENDING + " AND p.run_id=?", (run_id,))]

    @staticmethod
    def _check_pending_writes(conn: sqlite3.Connection, task: sqlite3.Row | dict[str, Any]) -> None:
        if task["access"] == AccessMode.WRITE.value:
            scope = _write_patterns(TaskBrief.model_validate_json(task["brief_json"]))
            rows = conn.execute(_PENDING + """ AND p.task_id<>? AND r.norm_project_root=
                (SELECT norm_project_root FROM runs WHERE run_id=?)""", (task["task_id"], task["run_id"]))
            if any(scopes_overlap(scope, [r["pattern"]]) for r in rows):
                raise ConflictError("pending_merge_scope_conflict")

    def find_cross_run_scope_overlaps(
        self,
        *,
        run_id: str,
        project_root: str | Path,
        write_scope: list[str],
    ) -> list[dict[str, Any]]:
        """Ordinary cross-run overlaps warn. Pending merges also block at registration."""
        norm_root = normalize_project_root(project_root)
        placeholders = ",".join("?" for _ in ACTIVE_SCOPE_STATES)
        conn = self._connect()
        try:
            rows = conn.execute(
                f"""
                SELECT sl.run_id, sl.task_id, sl.pattern, t.state, sl.id
                FROM scope_leases sl
                JOIN tasks t ON t.task_id = sl.task_id
                JOIN runs r ON r.run_id = sl.run_id
                WHERE sl.run_id != ?
                  AND r.norm_project_root = ?
                  AND r.status != 'cancelled' AND r.applied_state != 'applied'
                  AND t.state IN ({placeholders})
                UNION ALL
                SELECT run_id, task_id, pattern, 'accepted', NULL FROM ({_PENDING})
                WHERE run_id != ? AND norm_project_root = ?
                ORDER BY 5
                """,
                (run_id, norm_root, *ACTIVE_SCOPE_STATES, run_id, norm_root),
            ).fetchall()
        finally:
            conn.close()
        grouped: dict[tuple[str, str], dict[str, Any]] = {}
        for r in rows:
            key = (str(r["run_id"]), str(r["task_id"]))
            entry = grouped.setdefault(
                key, {"run_id": key[0], "task_id": key[1], "state": str(r["state"]), "patterns": []}
            )
            entry["patterns"].append(str(r["pattern"]))
        out: list[dict[str, Any]] = []
        for entry in grouped.values():
            overlaps = scopes_overlap(write_scope, entry["patterns"])
            if overlaps:
                out.append(
                    {"run_id": entry["run_id"], "task_id": entry["task_id"], "state": entry["state"], "overlaps": overlaps}
                )
        return out

    def find_task_by_request(self, run_id: str, request_id: str) -> dict[str, Any] | None:
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM tasks WHERE run_id = ? AND request_id = ?", (run_id, request_id)
            ).fetchone()
            return dict(row) if row else None

    def get_task(self, task_id: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    def list_tasks(self, run_id: str | None = None, *, _conn: sqlite3.Connection | None = None) -> list[dict[str, Any]]:
        conn = _conn if _conn is not None else self._connect()
        try:
            if run_id:
                rows = conn.execute(
                    "SELECT * FROM tasks WHERE run_id = ? ORDER BY created_at ASC", (run_id,)
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM tasks ORDER BY updated_at DESC LIMIT 50").fetchall()
            return [dict(r) for r in rows]
        finally:
            if _conn is None:
                conn.close()

    def bugfix_evaluation_snapshot(
        self, task_id: str, *, regression_test_paths: Sequence[str], expected_check_ids: Sequence[str],
        load_contract: Callable[[Path], Any] | None = None,
        resolve_checks: Callable[[TaskBrief, Any], Sequence[Any]] | None = None,
    ) -> dict[str, Any]:
        """Bind the writer, its review history and the acceptance gate to one read snapshot."""
        with self._tx() as conn:
            row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if (row is None or row["state"] != "succeeded" or row["superseded_by"] != ""
                    or int(row["integrated"]) != 0):
                raise ConflictError("Expected the latest successful unintegrated writer attempt")
            run_id = row["run_id"]
            run = conn.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if run is None:
                raise ConflictError("Missing bugfix run")
            tasks = self.list_tasks(run_id, _conn=conn)
            by_id = {task["task_id"]: task for task in tasks}
            lineage: dict[str, None] = {}
            current = task_id
            while current:
                if current in lineage or current not in by_id or len(lineage) >= len(tasks):
                    raise ConflictError("Cyclic or missing bugfix writer lineage")
                lineage[current] = None
                current = by_id[current]["supersedes_task_id"]

            # The project root and scope must come from these same rows, not a preliminary lookup.
            brief = TaskBrief.model_validate_json(row["brief_json"])
            contract = load_contract(Path(run["project_root"])) if load_contract is not None else ProjectContract()
            checks = resolve_checks(brief, contract) if resolve_checks is not None else brief.acceptance_criteria
            self._assert_accept_evidence(
                conn, row, task_id=task_id, feedback="",
                regression_test_paths=list(regression_test_paths or contract.verification.regression_test_paths),
                expected_check_ids=[*expected_check_ids, *(check.id for check in checks if check.check)],
            )
            writer = TaskExecutionResult.model_validate_json(row["result_json"])
            adjudications = conn.execute(
                "SELECT * FROM finding_adjudications WHERE run_id=? ORDER BY finding_key", (run_id,),
            )
            seq = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM context_changes WHERE run_id=?", (run_id,),
            ).fetchone()[0]
            return {
                "run_row": dict(run), "writer_row": dict(row), "all_run_tasks": tasks,
                "lineage_ids": tuple(lineage), "adjudications": [dict(item) for item in adjudications],
                "effective_risk": self._effective_risk_in_tx(conn, task_id, writer.observed.risk_effective or brief.risk),
                "context_seq": seq, "brief": brief, "writer": writer, "contract": contract,
            }

    @staticmethod
    def _bugfix_delivery_attempt(
        conn: sqlite3.Connection, *, run_id: str, task_id: str, expected_revision: int, expected_intent_revision: int,
    ) -> int | None:
        row = conn.execute(
            """SELECT t.attempt FROM tasks t JOIN runs r ON r.run_id=t.run_id
               WHERE t.run_id=? AND t.task_id=? AND t.revision=? AND t.state='succeeded'
                 AND t.superseded_by='' AND t.integrated=0 AND r.intent_revision=?""",
            (run_id, task_id, expected_revision, expected_intent_revision),
        ).fetchone()
        return int(row[0]) if row else None

    @contextmanager
    def _bugfix_p4_lock(
        self, project_root: Path, *, run_id: str, task_id: str, expected_revision: int, expected_intent_revision: int,
    ) -> Iterator[None]:
        # Apply locks are reentrant for the same run and pid. Give each handoff its own owner.
        owner = f"{run_id}:bugfix:{uuid.uuid4().hex}"
        if not self.acquire_apply_lock(project_root, owner, os.getpid()):
            raise ConflictError("Project apply lock is busy")
        try:
            # Avoid touching the client for an already stale candidate. Recheck at audit time.
            with self._tx() as conn:
                if self._bugfix_delivery_attempt(
                    conn, run_id=run_id, task_id=task_id, expected_revision=expected_revision,
                    expected_intent_revision=expected_intent_revision,
                ) is None:
                    raise ConflictError("Writer or run intent changed before P4 delivery")
            yield
        finally:
            self.release_apply_lock(project_root, owner)

    def commit_bugfix_delivery_cas(
        self, *, run_id: str, task_id: str, expected_revision: int, expected_intent_revision: int, detail: str = "",
    ) -> bool:
        """Audit local handoff without accepting or integrating the writer."""
        with self._tx(immediate=True) as conn:
            attempt = self._bugfix_delivery_attempt(
                conn, run_id=run_id, task_id=task_id, expected_revision=expected_revision,
                expected_intent_revision=expected_intent_revision,
            )
            if attempt is None:
                return False
            self._record_context_change(
                conn, run_id=run_id, entity_kind="bugfix_delivery", entity_id=task_id,
                revision=expected_revision, attempt=attempt, change_kind="bugfix_delivered",
            )
            return True

    def list_pending_tasks(self, run_id: str | None = None) -> list[dict[str, Any]]:
        """Tasks that are prepared/queued (not yet executed) or finished but undecided."""
        conn = self._connect()
        try:
            states = (
                TaskState.PREPARED.value,
                TaskState.QUEUED.value,
                TaskState.RUNNING.value,
                TaskState.SUCCEEDED.value,
                TaskState.INTERRUPTED.value,
                TaskState.NEEDS_DECISION.value,
            )
            placeholders = ",".join("?" for _ in states)
            if run_id:
                rows = conn.execute(
                    f"SELECT * FROM tasks WHERE run_id = ? AND state IN ({placeholders}) ORDER BY created_at ASC",
                    (run_id, *states),
                ).fetchall()
            else:
                rows = conn.execute(
                    f"SELECT * FROM tasks WHERE state IN ({placeholders}) ORDER BY updated_at DESC LIMIT 30",
                    states,
                ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def set_task_paths(
        self,
        task_id: str,
        *,
        prompt_path: str | None = None,
        worktree_path: str | None = None,
    ) -> None:
        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            if prompt_path is not None and worktree_path is not None:
                conn.execute(
                    "UPDATE tasks SET prompt_path = ?, worktree_path = ?, updated_at = ? WHERE task_id = ?",
                    (prompt_path, worktree_path, now, task_id),
                )
            elif prompt_path is not None:
                conn.execute(
                    "UPDATE tasks SET prompt_path = ?, updated_at = ? WHERE task_id = ?",
                    (prompt_path, now, task_id),
                )
            elif worktree_path is not None:
                conn.execute(
                    "UPDATE tasks SET worktree_path = ?, updated_at = ? WHERE task_id = ?",
                    (worktree_path, now, task_id),
                )

    def clear_task_worktree_path(
        self,
        task_id: str,
        *,
        attempt: int,
        expected_worktree_path: str,
    ) -> bool:
        """Atomically clear `worktree_path` only when both `attempt` and `worktree_path` still match."""
        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            cur = conn.execute(
                "UPDATE tasks SET worktree_path = '', updated_at = ? "
                "WHERE task_id = ? AND attempt = ? AND worktree_path = ?",
                (now, task_id, attempt, expected_worktree_path),
            )
            return cur.rowcount > 0

    def set_task_base_commit_used(self, task_id: str, base_commit: str | None, *, attempt: int | None = None) -> bool:
        """Record which commit the worker workspace was actually created from (fenced by `attempt`)."""
        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            if attempt is None:
                cur = conn.execute(
                    "UPDATE tasks SET base_commit_used = ?, updated_at = ? WHERE task_id = ?",
                    (base_commit, now, task_id),
                )
            else:
                cur = conn.execute(
                    "UPDATE tasks SET base_commit_used = ?, updated_at = ? WHERE task_id = ? AND attempt = ?",
                    (base_commit, now, task_id, attempt),
                )
            return cur.rowcount > 0

    # ── Fencing Token Concurrency Leases ────────────────────────────────────

    @staticmethod
    def _lease_is_stale(lease: sqlite3.Row, now: datetime) -> bool:
        expires = _parse_iso(lease["expires_at"])
        if expires is None:
            return str(lease["expires_at"] or "") <= _iso(now)
        if expires > now:
            return False
        heartbeat = _parse_iso(lease["heartbeat_at"])
        if heartbeat is None or now - heartbeat > 2 * (expires - heartbeat):
            return True
        return not pid_is_alive(lease["pid"])

    @staticmethod
    def _interrupt_if_unleased(conn: sqlite3.Connection, task_id: str, attempt: int, now_iso: str) -> None:
        changed = conn.execute(
            """UPDATE tasks SET state = ?, attempt = attempt + 1, revision = revision + 1, updated_at = ?
               WHERE task_id = ? AND attempt = ? AND state = ?
                 AND NOT EXISTS (SELECT 1 FROM leases WHERE task_id = tasks.task_id AND attempt = tasks.attempt)""",
            (TaskState.INTERRUPTED.value, now_iso, task_id, attempt, TaskState.RUNNING.value),
        )
        if changed.rowcount:
            Ledger._record_task_change(conn, task_id, "task_interrupted_unleased", now_iso)
            conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))
            conn.execute(
                """UPDATE execution_spans SET end_s = ?, outcome = 'interrupted'
                   WHERE task_id = ? AND (attempt = ? OR attempt IS NULL) AND end_s IS NULL""",
                (time.monotonic(), task_id, attempt),
            )

    @staticmethod
    def _reap_stale_leases_and_zombies(conn: sqlite3.Connection, now_iso: str) -> None:
        now = _parse_iso(now_iso) or _now()
        leases = conn.execute("SELECT * FROM leases").fetchall()
        for lease in leases:
            if not Ledger._lease_is_stale(lease, now):
                continue
            if str(lease["account_key"]).startswith(FENCE_LEASE_PREFIX):
                conn.execute(
                    "DELETE FROM leases WHERE task_id = ? AND attempt = ?",
                    (lease["task_id"], lease["attempt"]),
                )
            else:
                conn.execute("DELETE FROM leases WHERE slot_id = ?", (lease["slot_id"],))
            Ledger._interrupt_if_unleased(conn, lease["task_id"], lease["attempt"], now_iso)
        tickets = conn.execute("SELECT ticket, pid, heartbeat_at, expires_at FROM lease_queue").fetchall()
        for ticket in tickets:
            if Ledger._lease_is_stale(ticket, now):
                conn.execute("DELETE FROM lease_queue WHERE ticket = ?", (ticket["ticket"],))

    def recover_zombie_tasks(self) -> None:
        with self._tx(immediate=True) as conn:
            now_iso = _iso(_now())
            self._reap_stale_leases_and_zombies(conn, now_iso)
            # Older CLI runners could remove their own last lease on Ctrl+C.
            running = conn.execute(
                "SELECT task_id, attempt FROM tasks WHERE state = ? AND agent_id NOT LIKE 'native:%'",
                (TaskState.RUNNING.value,),
            ).fetchall()
            for task in running:
                self._interrupt_if_unleased(conn, task["task_id"], task["attempt"], now_iso)

    @contextmanager
    def _claim_or_enqueue_tx(self) -> Iterator[sqlite3.Connection]:
        # Only the preflight ticket cleanup may commit on a context refusal.
        with self._tx(immediate=True) as conn:
            try:
                yield conn
                return
            except _ContextDecisionRequired as exc:
                refusal = exc
        raise refusal

    @contextmanager
    def _claim_tx(
        self, task_id: str,
    ) -> Iterator[tuple[sqlite3.Connection, datetime, sqlite3.Row]]:
        """Fence abandoned attempts even when the subsequent claim is refused."""
        refusal: ConflictError | LeaseUnavailableError | None = None
        with self._claim_or_enqueue_tx() as conn:
            task = conn.execute(
                """SELECT t.*, r.status AS run_status FROM tasks t JOIN runs r ON r.run_id = t.run_id
                   WHERE t.task_id = ?""", (task_id,),
            ).fetchone()
            if task is None:
                raise KeyError(f"Task '{task_id}' not found")
            was_running = task["state"] == TaskState.RUNNING.value
            if not was_running:
                self._assert_claimable(conn, task, task_id)
            now = _now()
            self._reap_stale_leases_and_zombies(conn, _iso(now))
            if was_running and not task["agent_id"].startswith("native:"):
                self._interrupt_if_unleased(conn, task_id, task["attempt"], _iso(now))
            conn.execute("SAVEPOINT claim")
            try:
                if was_running:
                    raise ConflictError(f"Task '{task_id}' was running at claim time and cannot start a new attempt.")
                yield conn, now, task
            except (ConflictError, LeaseUnavailableError) as exc:
                conn.execute("ROLLBACK TO claim")
                refusal = exc
        if refusal is not None:
            raise refusal

    @staticmethod
    def _writer_cap_reached(conn: sqlite3.Connection, task: sqlite3.Row, limit: int | None) -> bool:
        if limit is None or task["access"] != AccessMode.WRITE.value:
            return False
        count = conn.execute(
            """SELECT COUNT(DISTINCT l.task_id) FROM leases l JOIN tasks t ON t.task_id = l.task_id
               JOIN runs r ON r.run_id = t.run_id WHERE t.access = 'write'
               AND COALESCE(NULLIF(r.logical_workspace_root, ''), r.norm_project_root) =
                   (SELECT COALESCE(NULLIF(logical_workspace_root, ''), norm_project_root)
                    FROM runs WHERE run_id = ?)""",
            (task["run_id"],),
        ).fetchone()[0]
        return int(count) >= limit

    @staticmethod
    def _active_channel_lease_count(conn: sqlite3.Connection, *, bucket_key: str | None = None) -> int:
        prefix_len = len(FENCE_LEASE_PREFIX)
        if bucket_key is None:
            row = conn.execute(
                "SELECT COUNT(*) FROM leases WHERE substr(account_key, 1, ?) != ?",
                (prefix_len, FENCE_LEASE_PREFIX),
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT COUNT(*) FROM leases WHERE account_key = ? AND substr(account_key, 1, ?) != ?",
                (bucket_key, prefix_len, FENCE_LEASE_PREFIX),
            ).fetchone()
        return int(row[0])

    @staticmethod
    def _assert_claimable(conn: sqlite3.Connection, task: sqlite3.Row, task_id: str) -> None:
        if task["state"] == TaskState.CANCELLED.value or task["run_status"] == "cancelled":
            conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))
            raise ConflictError(f"Task '{task_id}' or its run was cancelled")
        if task["state"] == TaskState.NEEDS_DECISION.value:
            conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))
            raise ConflictError(_needs_decision_msg(task_id))
        if _row_requires_budget_decision(task):
            conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))
            raise ConflictError(_budget_decision_msg(task_id))
        if _row_requires_context_decision(task):
            conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))
            raise _ContextDecisionRequired(_context_decision_msg(task_id))
        if task["state"] not in CLAIMABLE_STATES:
            conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))
            raise ConflictError(
                f"Task '{task_id}' is in state '{task['state']}' and cannot start a new attempt."
            )

    @staticmethod
    def _insert_claim(
        conn: sqlite3.Connection,
        task: sqlite3.Row,
        *,
        account_key: str,
        pid: int,
        now_dt: datetime,
        lease_ttl_s: int,
        slot_prefix: str = "lease",
    ) -> tuple[int, str]:
        task_id = str(task["task_id"])
        Ledger._check_pending_writes(conn, task)
        if task["depends_on_json"] != "[]":
            # Direct claims allow synchronous prerequisites. Async merges stay fenced through verification.
            run_id = task["run_id"]
            blocked = {r["task_id"] for r in conn.execute(_PENDING + " AND p.run_id=?", (run_id,))}
            blocked.update(r["tid"] for r in conn.execute(_UNRESOLVED_JOB_TASKS, (run_id,)))
            if blocked:
                parents = Ledger._parse_dependency_ids(task["depends_on_json"]) or []
                if blocked.intersection(Ledger._transitive_dependency_ancestors(conn, run_id, parents)):
                    raise ConflictError("unmet_dependencies")
        next_attempt = int(task["attempt"]) + 1
        slot_id = f"{slot_prefix}-{task_id}-{next_attempt}"
        now_iso = _iso(now_dt)
        exp_iso = _iso(now_dt + timedelta(seconds=lease_ttl_s))
        queued_at = _parse_iso(task["queued_at"]) if "queued_at" in task.keys() else None
        waited_s = round(max(0.0, (now_dt - queued_at).total_seconds()), 3) if queued_at else 0.0
        conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))
        conn.execute("DELETE FROM leases WHERE slot_id = ?", (slot_id,))
        conn.execute(
            """
            INSERT INTO leases(slot_id, account_key, task_id, attempt, pid, heartbeat_at, expires_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (slot_id, account_key, task_id, next_attempt, pid, now_iso, exp_iso),
        )
        conn.execute(
            """
            UPDATE tasks
            SET state = ?, attempt = ?, revision = revision + 1, queue_waited_s = ?, updated_at = ?
            WHERE task_id = ?
            """,
            (TaskState.RUNNING.value, next_attempt, waited_s, now_iso, task_id),
        )
        conn.execute("INSERT INTO issued_attempts VALUES(?,?)", (task_id, next_attempt))
        Ledger._record_context_change(
            conn, run_id=task["run_id"], entity_kind="task", entity_id=task_id,
            revision=task["revision"] + 1, attempt=next_attempt, change_kind="task_claimed", created_at=now_iso,
        )
        return next_attempt, slot_id

    def claim_task_attempt(
        self,
        *,
        task_id: str,
        account_key: str,
        pid: int,
        max_per_account: int = 2,
        max_global: int = 4,
        lease_ttl_s: int = 120,
        max_parallel_writers: int | None = None,
    ) -> tuple[int, str]:
        """Atomically claim a concurrency slot and increment attempt fencing token (no queueing).

        Returns `(attempt_number, slot_id)`; raises `LeaseUnavailableError` when slots are full.
        """
        with self._claim_tx(task_id) as (conn, now_dt, task):
            if self._writer_cap_reached(conn, task, max_parallel_writers):
                raise LeaseUnavailableError("writer_cap_reached")

            global_count = self._active_channel_lease_count(conn)
            if global_count >= max_global:
                raise LeaseUnavailableError(
                    f"Global concurrency limit reached ({global_count}/{max_global})."
                )
            per_account = min(max_global, max_per_account)
            acct_count = self._active_channel_lease_count(conn, bucket_key=account_key)
            if acct_count >= per_account:
                raise LeaseUnavailableError(
                    f"Account '{account_key}' concurrency limit reached ({acct_count}/{per_account})."
                )
            return self._insert_claim(
                conn, task, account_key=account_key, pid=pid, now_dt=now_dt, lease_ttl_s=lease_ttl_s
            )

    def try_claim_attempt_fence(
        self,
        *,
        task_id: str,
        pid: int,
        lease_ttl_s: int = 90,
        max_parallel_writers: int | None = None,
    ) -> tuple[int, str] | None:
        """Atomically claim a per-attempt execution fence without consuming model-channel quota.

        Returns `(attempt, fence_slot_id)` on success, or `None` when `max_parallel_writers` is reached.
        """
        with self._claim_tx(task_id) as (conn, now_dt, task):
            if self._writer_cap_reached(conn, task, max_parallel_writers):
                return None
            return self._insert_claim(
                conn,
                task,
                account_key=f"{FENCE_LEASE_PREFIX}{task_id}",
                pid=pid,
                now_dt=now_dt,
                lease_ttl_s=lease_ttl_s,
                slot_prefix="fence",
            )

    @staticmethod
    def _refresh_lease_ticket(
        conn: sqlite3.Connection, task_id: str, bucket_key: str, pid: int, now: datetime, ttl_s: int,
    ) -> int:
        """Keep the original ticket, enqueue time and any promotion across heartbeats."""
        stamp = _iso(now)
        expires = _iso(now + timedelta(seconds=ttl_s))
        existing = conn.execute("SELECT ticket FROM lease_queue WHERE task_id=?", (task_id,)).fetchone()
        if existing:
            conn.execute(
                "UPDATE lease_queue SET bucket_key=?, pid=?, heartbeat_at=?, expires_at=? WHERE task_id=?",
                (bucket_key, pid, stamp, expires, task_id),
            )
            return int(existing["ticket"])
        cur = conn.execute(
            """INSERT INTO lease_queue(task_id, bucket_key, pid, enqueued_at, heartbeat_at, expires_at, priority)
               SELECT t.task_id, ?, ?, ?, ?, ?, CASE WHEN r.origin_kind='queue' THEN 0 ELSE 1 END
               FROM tasks t JOIN runs r ON r.run_id=t.run_id WHERE t.task_id=?""",
            (bucket_key, pid, stamp, stamp, expires, task_id),
        )
        return int(cur.lastrowid or 0)

    @staticmethod
    def _age_lease_tickets(conn: sqlite3.Connection, bucket_key: str, now: datetime) -> None:
        cutoff = _iso(now - timedelta(seconds=LEASE_QUEUE_AGING_SECONDS))
        conn.execute(
            "UPDATE lease_queue SET priority=1 WHERE bucket_key=? AND priority=0 AND enqueued_at<=?",
            (bucket_key, cutoff),
        )

    def try_acquire_channel_lease(
        self,
        *,
        task_id: str,
        attempt: int,
        bucket_key: str,
        pid: int,
        max_global: int = 6,
        max_bucket: int = 2,
        lease_ttl_s: int = 90,
        queue_ttl_s: int = 60,
        max_parallel_writers: int | None = None,
    ) -> str | None:
        """Atomically acquire a scarce model-channel lease for an already-fenced `RUNNING` attempt.

        Returns `channel_slot_id` on success, `None` when busy or behind another eligible waiter,
        and raises `ConflictError` if the task is no longer `RUNNING` at `attempt`.
        """
        if bucket_key.startswith(FENCE_LEASE_PREFIX):
            raise ValueError(f"bucket_key cannot start with internal fence prefix {FENCE_LEASE_PREFIX!r}")
        refusal: ConflictError | None = None
        channel_slot_id: str | None = None
        with self._tx(immediate=True) as conn:
            now_dt = _now()
            now_iso = _iso(now_dt)
            self._reap_stale_leases_and_zombies(conn, now_iso)
            task = conn.execute(
                """SELECT t.task_id, t.state, t.attempt, r.status AS run_status
                   FROM tasks t JOIN runs r ON r.run_id = t.run_id
                   WHERE t.task_id = ?""",
                (task_id,),
            ).fetchone()
            if task is None:
                raise KeyError(f"Task '{task_id}' not found")
            if (
                task["state"] != TaskState.RUNNING.value
                or int(task["attempt"]) != int(attempt)
                or task["run_status"] == "cancelled"
            ):
                # A stale attempt must NEVER delete a newer attempt's queue ticket (attempt fencing).
                if int(task["attempt"]) == int(attempt):
                    conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))
                refusal = ConflictError(
                    f"Task '{task_id}' attempt {attempt} is no longer active "
                    f"(state='{task['state']}', attempt={task['attempt']})."
                )
            else:
                self._refresh_lease_ticket(conn, task_id, bucket_key, pid, now_dt, queue_ttl_s)
                self._age_lease_tickets(conn, bucket_key, now_dt)
                # Pick the first eligible candidate. An already-fenced `running` writer is always eligible;
                # a non-running writer that would exceed the per-repo writer cap is skipped so it can never
                # head-of-line deadlock an already-running fenced writer holding the only writer slot.
                candidates = conn.execute(
                    """SELECT q.task_id, t.run_id, t.access, t.state FROM lease_queue q
                       JOIN tasks t ON t.task_id = q.task_id
                       WHERE q.bucket_key = ?
                         AND t.state IN ('prepared', 'queued', 'interrupted', 'failed', 'running')
                       ORDER BY q.priority DESC, q.ticket ASC""",
                    (bucket_key,),
                ).fetchall()
                head = None
                for cand in candidates:
                    if cand["state"] == TaskState.RUNNING.value:
                        head = cand
                        break
                    if max_parallel_writers is not None:
                        if self._writer_cap_reached(conn, cand, max_parallel_writers):
                            continue
                    elif (
                        cand["access"] == AccessMode.WRITE.value
                        and self._writer_cap_reached(conn, cand, 1)
                    ):
                        # Legacy default: unconditionally break the hold-and-wait deadlock between an
                        # already-fenced running writer and this queued non-running writer on the same repo.
                        continue
                    head = cand
                    break
                at_head = head is None or str(head["task_id"]) == task_id
                effective_bucket_limit = max(1, min(max_global, max_bucket))
                global_count = self._active_channel_lease_count(conn)
                bucket_count = self._active_channel_lease_count(conn, bucket_key=bucket_key)
                if at_head and max_global > 0 and global_count < max_global and bucket_count < effective_bucket_limit:
                    channel_slot_id = f"channel-{task_id}-{int(attempt)}-{uuid.uuid4().hex[:8]}"
                    exp_iso = _iso(now_dt + timedelta(seconds=lease_ttl_s))
                    conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))
                    conn.execute(
                        """
                        INSERT INTO leases(slot_id, account_key, task_id, attempt, pid, heartbeat_at, expires_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (channel_slot_id, bucket_key, task_id, int(attempt), pid, now_iso, exp_iso),
                    )
        if refusal is not None:
            raise refusal
        return channel_slot_id

    # ── Priority shared-pool queue ───────────────────────────────────────────────

    def enqueue_task_wait(self, *, task_id: str, bucket_key: str, pid: int, ttl_s: int = 60) -> int:
        """Enqueue (or refresh) a waiting ticket for `bucket_key`. Returns the (stable) ticket number."""
        now_dt = _now()
        now_iso = _iso(now_dt)
        with self._claim_or_enqueue_tx() as conn:
            task = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if task is None:
                raise KeyError(f"Task '{task_id}' not found")
            run = conn.execute("SELECT status FROM runs WHERE run_id = ?", (task["run_id"],)).fetchone()
            state = str(task["state"])
            if state in (*TERMINAL_TASK_STATES, TaskState.SUCCEEDED.value) or (
                run is not None and run["status"] == "cancelled"
            ):
                conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))
                raise ConflictError(f"Task '{task_id}' is in state '{state}' and cannot be queued.")
            if state == TaskState.NEEDS_DECISION.value:
                conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))
                raise ConflictError(_needs_decision_msg(task_id))
            if _row_requires_budget_decision(task):
                conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))
                raise ConflictError(_budget_decision_msg(task_id))
            if _row_requires_context_decision(task):
                conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))
                raise _ContextDecisionRequired(_context_decision_msg(task_id))
            if state == TaskState.RUNNING.value:
                raise ConflictError(f"Task '{task_id}' is already running.")
            if state in (TaskState.PREPARED.value, TaskState.INTERRUPTED.value, TaskState.FAILED.value):
                conn.execute(
                    """
                    UPDATE tasks
                    SET state = ?, queued_at = ?, queue_bucket = ?, queue_waited_s = 0.0, updated_at = ?
                    WHERE task_id = ?
                    """,
                    (TaskState.QUEUED.value, now_iso, bucket_key, now_iso, task_id),
                )
                self._record_task_change(conn, task_id, "task_queued", now_iso)
            elif not task["queued_at"]:
                conn.execute(
                    "UPDATE tasks SET queued_at = ?, queue_bucket = ? WHERE task_id = ?",
                    (now_iso, bucket_key, task_id),
                )
            return self._refresh_lease_ticket(conn, task_id, bucket_key, pid, now_dt, ttl_s)

    def try_claim_queued_attempt(
        self,
        *,
        task_id: str,
        bucket_key: str,
        pid: int,
        max_global: int = 6,
        max_bucket: int = 2,
        lease_ttl_s: int = 120,
        queue_ttl_s: int = 60,
        max_parallel_writers: int | None = None,
    ) -> tuple[int, str] | None:
        """In ONE `BEGIN IMMEDIATE` TX: claim a slot iff this task heads its bucket and capacity allows.

        Returns `(attempt, slot_id)` on success, `None` while still waiting (ticket heartbeat refreshed).
        """
        with self._claim_tx(task_id) as (conn, now_dt, task):
            # Re-verify the transitive dependency gate INSIDE this BEGIN IMMEDIATE transaction: an
            # ancestor may have been reopened via `continue` while this descendant sat in the waiting
            # queue. Refusing here (rather than trusting the pre-queue snapshot) prevents a stale
            # claim that would run a task whose upstream write was never re-integrated.
            unmet = self._unmet_dependencies_in_tx(conn, task_id)
            if unmet:
                raise ConflictError(f"Task '{task_id}' has unmet dependencies: {unmet}")
            stored_channel = task["provider_channel"] if "provider_channel" in task.keys() else None
            if stored_channel and str(stored_channel) != bucket_key:
                # `reroute` switched channel/agent while this runner was waiting: its bucket (and every routing
                # input it captured pre-queue) is stale. Never claim on the old channel's capacity.
                conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))
                raise ConflictError(
                    f"Task '{task_id}' was rerouted to another channel/agent while queued "
                    f"(queued on '{bucket_key}', now '{stored_channel}'); re-run `oh-bros exec {task_id}`."
                )

            self._refresh_lease_ticket(conn, task_id, bucket_key, pid, now_dt, queue_ttl_s)
            self._age_lease_tickets(conn, bucket_key, now_dt)
            candidates = conn.execute(
                """SELECT t.task_id, t.run_id, t.access FROM lease_queue q JOIN tasks t ON t.task_id = q.task_id
                   WHERE q.bucket_key = ? ORDER BY q.priority DESC, q.ticket ASC""",
                (bucket_key,),
            )
            head = next((t for t in candidates if not self._writer_cap_reached(conn, t, max_parallel_writers)), None)
            if head is None or head["task_id"] != task_id:
                return None

            effective_bucket_limit = max(1, min(max_global, max_bucket))
            global_count = self._active_channel_lease_count(conn)
            bucket_count = self._active_channel_lease_count(conn, bucket_key=bucket_key)
            if global_count >= max_global or bucket_count >= effective_bucket_limit:
                return None

            return self._insert_claim(
                conn, task, account_key=bucket_key, pid=pid, now_dt=now_dt, lease_ttl_s=lease_ttl_s
            )

    def get_queue_status(self, task_id: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute("SELECT * FROM lease_queue WHERE task_id = ?", (task_id,)).fetchone()
            if row is None:
                return None
            pos = conn.execute(
                """SELECT COUNT(*) FROM lease_queue WHERE bucket_key=?
                   AND (priority > ? OR (priority = ? AND ticket < ?))""",
                (row["bucket_key"], row["priority"], row["priority"], row["ticket"]),
            ).fetchone()[0]
            task = conn.execute("SELECT queued_at FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            since = _parse_iso(task["queued_at"] if task else None) or _parse_iso(row["enqueued_at"])
            waited = round(max(0.0, (_now() - since).total_seconds()), 3) if since else 0.0
            return {
                "ticket": int(row["ticket"]),
                "bucket_key": str(row["bucket_key"]),
                "queue_pos": int(pos),
                "waited_s": waited,
            }
        finally:
            conn.close()

    def dequeue_task(
        self, task_id: str, *, attempt: int | None = None, pid: int | None = None
    ) -> None:
        """Remove this task's waiting ticket, optionally fenced by `attempt` and owning `pid`.

        A stale attempt (or a different process) must never delete a newer attempt's queue ticket.
        """
        with self._tx(immediate=True) as conn:
            if attempt is not None:
                row = conn.execute("SELECT attempt FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
                if row is not None and int(row["attempt"]) != int(attempt):
                    return
            if pid is not None:
                conn.execute(
                    "DELETE FROM lease_queue WHERE task_id = ? AND pid = ?", (task_id, pid)
                )
            else:
                conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))

    def commit_queue_timeout(self, result: TaskExecutionResult, *, queue_waited_s: float = 0.0) -> bool:
        """Record a lease-wait timeout WITHOUT consuming an attempt or polluting agent telemetry."""
        with self._tx(immediate=True) as conn:
            now = utc_now_iso()
            task = conn.execute(
                "SELECT state, attempt FROM tasks WHERE task_id = ?", (result.task_id,)
            ).fetchone()
            if task is None or int(task["attempt"]) != result.attempt:
                return False
            if task["state"] not in (TaskState.QUEUED.value, TaskState.PREPARED.value):
                return False
            conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (result.task_id,))
            conn.execute(
                """
                UPDATE tasks
                SET state = ?, revision = revision + 1, result_json = ?, digest = ?,
                    queue_waited_s = ?, updated_at = ?
                WHERE task_id = ? AND attempt = ?
                """,
                (
                    result.state.value,
                    result.model_dump_json(),
                    result.digest,
                    float(queue_waited_s),
                    now,
                    result.task_id,
                    result.attempt,
                ),
            )
            self._record_task_change(conn, result.task_id, "queue_timeout", now)
            conn.execute("UPDATE runs SET updated_at = ? WHERE run_id = ?", (now, result.run_id))
            return True

    def refresh_lease(self, slot_id: str, lease_ttl_s: int = 120, *, ttl_s: int | None = None) -> bool:
        effective_ttl = lease_ttl_s if ttl_s is None else ttl_s
        with self._tx(immediate=True) as conn:
            now_dt = _now()
            now_iso = _iso(now_dt)
            exp_iso = _iso(now_dt + timedelta(seconds=effective_ttl))
            lease = conn.execute("SELECT * FROM leases WHERE slot_id = ?", (slot_id,)).fetchone()
            if lease is None:
                return False
            if self._lease_is_stale(lease, now_dt):
                # NEVER resurrect an expired/reaped lease: reap it here exactly like the zombie reaper.
                if str(lease["account_key"]).startswith(FENCE_LEASE_PREFIX):
                    conn.execute(
                        "DELETE FROM leases WHERE task_id = ? AND attempt = ?",
                        (lease["task_id"], lease["attempt"]),
                    )
                else:
                    conn.execute("DELETE FROM leases WHERE slot_id = ?", (slot_id,))
                self._interrupt_if_unleased(conn, lease["task_id"], lease["attempt"], now_iso)
                return False
            task = conn.execute(
                """SELECT t.state, t.attempt, r.status AS run_status
                   FROM tasks t JOIN runs r ON r.run_id = t.run_id
                   WHERE t.task_id = ?""",
                (lease["task_id"],),
            ).fetchone()
            if (
                task is None
                or task["state"] != TaskState.RUNNING.value
                or int(task["attempt"]) != int(lease["attempt"])
                or task["run_status"] == "cancelled"
            ):
                conn.execute("DELETE FROM leases WHERE slot_id = ?", (slot_id,))
                return False
            cur = conn.execute(
                "UPDATE leases SET heartbeat_at = ?, expires_at = ? WHERE slot_id = ?",
                (now_iso, exp_iso, slot_id),
            )
            return cur.rowcount > 0

    def release_lease(self, slot_id: str) -> None:
        with self._tx(immediate=True) as conn:
            conn.execute("DELETE FROM leases WHERE slot_id = ?", (slot_id,))

    def commit_attempt_result(
        self,
        *,
        result: TaskExecutionResult,
        slot_id: str | None = None,
        phase_timings: dict[str, Any] | AttemptPhaseTimings | None = None,
        checks: list[VerificationCheckResult] | None = None,
        cache_hits: dict[str, bool] | None = None,
        synced_intent_revision: int | None = None,
        expected_intent_revision: int | None = None,
    ) -> bool:
        """Commit terminal attempt state, telemetry, phase timings, and check runs atomically.

        Fenced by `attempt` so stale/disconnected runners can never overwrite newer attempts.
        """
        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            task = conn.execute(
                """
                SELECT task_id, run_id, revision, attempt, state, role, brief_json, family, access, result_json, session_id,
                       author_families_json, last_failure_sig, failure_streak, last_counted_attempt, created_at
                FROM tasks WHERE task_id = ?
                """,
                (result.task_id,),
            ).fetchone()
            if task is None:
                return False
            if str(task["run_id"]) != str(result.run_id or ""):
                # Ownership is checked before ANY task/telemetry/lease mutation, mirroring
                # `submit_native_result`: a result for run B — including one with an EMPTY caller
                # run_id — can never commit into run A.
                return False
            if not _attempt_issued(conn, result.run_id, result.task_id, result.attempt):
                return False
            current = task["attempt"] == result.attempt and task["state"] == TaskState.RUNNING.value
            if not current:
                telemetry = _result_telemetry(result, task["role"], now)
                replay = (task["attempt"] == result.attempt and task["state"] == result.state.value
                          and task["result_json"] == result.model_dump_json())
                if not replay:
                    # Charge late usage once. Existing authoritative outcomes are never replaced.
                    telemetry.update(succeeded=False, failure_kind=FailureKind.CANCELLED.value)
                _upsert_telemetry(conn, telemetry)
                return bool(replay)
            # Recheck under the write lock before deriving any authoritative outcome.
            worker_succeeded = result.state == TaskState.SUCCEEDED
            if expected_intent_revision is not None and worker_succeeded:
                run_row = conn.execute(
                    "SELECT intent_revision, last_stopping_intent_revision FROM runs WHERE run_id = ?",
                    (result.run_id,),
                ).fetchone()
                if run_row is not None and int(run_row["last_stopping_intent_revision"] or 0) > expected_intent_revision:
                    now_rev = int(run_row["intent_revision"] or expected_intent_revision)
                    prefix = (
                        f"Run intent_revision changed ({expected_intent_revision} -> {now_rev}) "
                        "with tighten/supersede during attempt; "
                    )
                    detail = (prefix + str(result.observed.failure_detail or "")).strip()[:400]
                    result.state = TaskState.NEEDS_DECISION
                    result.observed = result.observed.model_copy(update={"failure_detail": detail})
                    amended = result.digest.replace("state=succeeded", "state=needs_decision", 1)
                    result.digest = amended.encode()[:TASK_DIGEST_MAX_BYTES].decode(errors="ignore")
            _upsert_telemetry(conn, _result_telemetry(result, task["role"], now), authoritative=True)

            # Same-root-cause streak: each attempt is counted at most once; infra / transient failures (empty
            # signature) never touch the streak, so they can never falsely trip the root-cause halt.
            last_sig = str(task["last_failure_sig"] or "")
            streak = int(task["failure_streak"] or 0)
            counted = int(task["last_counted_attempt"] or 0)
            sig = str(getattr(result.observed, "failure_signature", "") or "")
            if counted != result.attempt:
                if result.state == TaskState.SUCCEEDED:
                    last_sig, streak, counted = "", 0, result.attempt
                elif sig:
                    streak = streak + 1 if sig == last_sig else 1
                    last_sig, counted = sig, result.attempt

            stored_brief = _brief_from_json(task["brief_json"])
            author_families = _merge_author_families(
                task["author_families_json"],
                stored_brief.carried_author_families if stored_brief is not None else [],
                result.observed.author_families,
                result.observed.family,
                task["family"],
            )

            updated = conn.execute(
                """
                UPDATE tasks
                SET state = ?,
                    revision = revision + 1,
                    session_id = COALESCE(?, session_id),
                    result_json = ?,
                    digest = ?,
                    last_failure_sig = ?,
                    failure_streak = ?,
                    last_counted_attempt = ?,
                    author_families_json = ?,
                    updated_at = ?
                WHERE task_id = ? AND attempt = ? AND state = 'running'
                """,
                (
                    result.state.value,
                    result.observed.session_id,
                    result.model_dump_json(),
                    result.digest,
                    last_sig,
                    streak,
                    counted,
                    json.dumps(author_families),
                    now,
                    result.task_id,
                    result.attempt,
                ),
            )
            if updated.rowcount > 0 and synced_intent_revision is not None:
                previous_session = str(task["session_id"] or "").strip()
                dispatched_session = (result.observed.session_id or "").strip()
                # Only a successful full resume can deliver intent to the retained session.
                context = result.observed.context
                full_resume = (
                    worker_succeeded and stored_brief is not None and stored_brief.session_mode == "resume"
                    and (stored_brief.resume_session_id or previous_session).strip() == previous_session
                    and (context is None or context.prompt_mode in ("resume_full_brief", "blind_review"))
                )
                if not previous_session or (dispatched_session and dispatched_session != previous_session) or full_resume:
                    self.mark_task_intent_synced(
                        result.task_id, intent_revision=synced_intent_revision,
                        _conn=conn, _now=now, record_change=False,
                    )
            conn.execute(
                "DELETE FROM leases WHERE task_id = ? AND attempt = ?",
                (result.task_id, result.attempt),
            )
            conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (result.task_id,))

            if phase_timings:
                self.record_attempt_phases(
                    result.run_id,
                    result.task_id,
                    result.attempt,
                    phase_timings,
                    agent_id=result.observed.agent_id,
                    _conn=conn,
                    _now=now,
                )
            if checks:
                self.record_check_runs(
                    result.run_id, result.task_id, result.attempt, checks, cache_hits=cache_hits, _conn=conn, _now=now
                )
            if task["role"] == TaskRole.VERIFY_REVIEW.value and result.state == TaskState.SUCCEEDED:
                _record_review_finding_patterns_in_tx(conn, task_row=task, result=result, now=now)
            conn.execute(
                "UPDATE runs SET updated_at = ? WHERE run_id = ?", (now, result.run_id)
            )
            self._record_context_change(
                conn, run_id=result.run_id, entity_kind="task", entity_id=result.task_id,
                revision=task["revision"] + 1, attempt=result.attempt,
                change_kind=f"attempt_{result.state.value}", created_at=now,
            )
            return True

    def get_feature_capability(
        self, feature: str, *, conn: sqlite3.Connection | None = None,
    ) -> dict[str, Any] | None:
        with (nullcontext(conn) if conn else self._tx()) as db:
            row = db.execute("SELECT * FROM feature_capabilities WHERE feature=?", (feature,)).fetchone()
            return dict(row) if row else None

    @staticmethod
    def _matches_feature_capability(row: dict[str, Any], version: int, capabilities: dict[str, Any]) -> bool:
        if row["version"] != version or not isinstance(row["capabilities_json"], str):
            return False
        try:
            stored = json.loads(row["capabilities_json"])
            # Compare canonical JSON so numeric 1 cannot stand in for true.
            return json.dumps(stored, sort_keys=True) == json.dumps(capabilities, sort_keys=True)
        except (ValueError, RecursionError):
            return False

    def register_feature_capability(
        self, feature: str, *, version: int | None = None, capabilities: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if version is None or capabilities is None:
            defaults = FEATURE_CAPABILITIES.get(feature)
            if defaults is None:
                raise ValueError("unknown_feature_capability")
            if version is None:
                version = defaults[0]
            if capabilities is None:
                capabilities = defaults[1]
        with self._tx(immediate=True) as conn:
            row = self.get_feature_capability(feature, conn=conn)
            if row is not None:
                if not self._matches_feature_capability(row, version, capabilities):
                    raise ConflictError("feature_capability_version_conflict")
                return row
            return dict(conn.execute(
                "INSERT INTO feature_capabilities(feature, version, capabilities_json) VALUES (?,?,?) RETURNING *",
                (feature, version, json.dumps(capabilities, sort_keys=True)),
            ).fetchone())

    def is_feature_capability_compatible(
        self, feature: str, *, conn: sqlite3.Connection | None = None,
    ) -> bool:
        expected = FEATURE_CAPABILITIES.get(feature)
        if expected is None:
            return False
        row = self.get_feature_capability(feature, conn=conn)
        return row is not None and self._matches_feature_capability(row, *expected)

    # ── Decisions (Revision CAS) ────────────────────────────────────────────

    def decision_receipt(self, run_id: str, key: str, digest: str, *, conn: sqlite3.Connection | None = None) -> str | None:
        with (nullcontext(conn) if conn else self._tx()) as db:
            row = db.execute("SELECT * FROM decision_idempotency WHERE run_id=? AND idempotency_key=?", (run_id, key)).fetchone()
            if row and row["payload_digest"] != digest:
                raise ConflictError("idempotency_payload_mismatch")
            return row["receipt_json"] if row else None

    def _enqueue_integration(self, conn: sqlite3.Connection, task: sqlite3.Row, key: str, digest: str, scope: str) -> str:
        if not self.is_feature_capability_compatible("async_integration", conn=conn):
            raise ConflictError("async_integration_capability_mismatch")
        rid, tid, rev = task["run_id"], task["task_id"], task["revision"]
        run = conn.execute("SELECT * FROM runs WHERE run_id=?", (rid,)).fetchone()
        if run["status"] == "cancelled" or run["applied_state"] == "applied" or self._unmet_dependencies_in_tx(conn, tid):
            raise ConflictError("integration_not_ready")
        brief = TaskBrief.model_validate_json(task["brief_json"])
        if not key.strip() or task["integrated"] or brief.access != AccessMode.WRITE or task["state"] != "accepted":
            raise ConflictError("invalid_async_accept")
        jid, now = uuid.uuid4().hex, utc_now_iso()
        candidate = compute_task_logged_state_digest(task)
        batch = json.dumps(dict(task_id=tid, revision=rev, attempt=task["attempt"], candidate_digest=candidate, verify_scope=scope))
        seq = self._record_context_change(conn, run_id=rid, entity_kind="integration_job", entity_id=jid, change_kind="queued")
        receipt = json.dumps(dict(ok=True, run_id=rid, task_id=tid, decision="accept", state="accepted", revision=rev,
                                  job_id=jid, verification_passed=None, after_seq=seq, integration={"state": "queued", "verification_passed": None}))
        tip = conn.execute("SELECT commit_sha FROM integration_log WHERE run_id=? AND status='merged' ORDER BY seq DESC LIMIT 1", (rid,)).fetchone()
        conn.execute("""INSERT INTO integration_jobs(job_id,run_id,idempotency_key,payload_digest,receipt_json,mode,
            batch_json,intent_revision,requested_state_id,spec_digest,verify_gen,state,phase_log_ref,created_at,updated_at)
            VALUES (?,?,?,?,?,'merge_verify',?,?,?,?,?,'queued',?,?,?)""",
            (jid, rid, key, digest, receipt, batch, run["intent_revision"], (tip and tip[0]) or run["base_commit"] or "",
             compute_spec_digest([brief]), run["integration_verify_gen"], f"logs/integrate-{jid}.log", now, now))
        conn.executemany("INSERT INTO pending_merge VALUES (?,?,?,?,?,?)",
                         [(rid, tid, rev, jid, pat, candidate) for pat in _write_patterns(brief)])
        conn.execute("INSERT INTO decision_idempotency VALUES (?,?,?,?,?,?)", (rid, key, digest, jid, receipt, now))
        return receipt

    def get_integration_job(self, job_id: str) -> dict[str, Any] | None:
        with self._tx() as conn:
            row = conn.execute("SELECT * FROM integration_jobs WHERE job_id=?", (job_id,)).fetchone()
            return dict(row) if row else None

    def claim_integration_job(self, run_id: str, owner: str) -> dict[str, Any] | None:
        with self._tx(immediate=True) as conn:
            if not self.is_feature_capability_compatible("async_integration", conn=conn):
                raise ConflictError("async_integration_capability_mismatch")
            now = _now()
            row = conn.execute(_ACTIVE_JOB, (run_id,)).fetchone()
            if not row or (row["state"] != "queued" and (row["lease_until"] or "") > _iso(now)):
                return None
            job = conn.execute("""UPDATE integration_jobs SET state='claimed',owner=?,fence=fence+1,
                lease_until=?,updated_at=? WHERE job_id=? RETURNING *""",
                (owner, _iso(now + timedelta(seconds=30)), _iso(now), row["job_id"])).fetchone()
            self._record_context_change(conn, run_id=run_id, entity_kind="integration_job", entity_id=row["job_id"], change_kind="claimed")
            return dict(job)

    def renew_integration_job(self, job: dict[str, Any]) -> bool:
        with self._tx(immediate=True) as conn:
            now = _now()
            return bool(conn.execute("""UPDATE integration_jobs SET lease_until=?,updated_at=?
                WHERE job_id=? AND owner=? AND fence=? AND lease_until>?""",
                (_iso(now + timedelta(seconds=30)), _iso(now), job["job_id"], job["owner"], job["fence"], _iso(now))).rowcount)

    @staticmethod
    def _check_job(conn: sqlite3.Connection, job: dict[str, Any], *, check_run: bool = True) -> None:
        row = conn.execute(_ACTIVE_JOB, (job["run_id"],)).fetchone()
        if not row or any(row[k] != job[k] for k in ("job_id", "state", "owner", "fence")) or (row["lease_until"] or "") <= _iso(_now()):
            raise ConflictError("integration_lease_lost")
        if not check_run:
            return
        batch = json.loads(row["batch_json"])
        task = conn.execute("SELECT * FROM tasks WHERE task_id=?", (batch["task_id"],)).fetchone()
        if not task or compute_task_logged_state_digest(dict(task, integrated=0)) != batch["candidate_digest"]:
            raise ConflictError("integration_batch_changed")
        if Ledger._unmet_dependencies_in_tx(conn, task["task_id"]):
            raise ConflictError("integration_dependencies_changed")
        if not conn.execute("""SELECT 1 FROM runs WHERE run_id=? AND status!='cancelled' AND applied_state!='applied'
                AND intent_revision=? AND integration_verify_gen=?""", (row["run_id"], row["intent_revision"], row["verify_gen"])).fetchone():
            raise ConflictError("integration_state_changed")

    def transition_integration_job(self, job: dict[str, Any], state: str, *, failure_kind: str | None = None,
                                   batch: dict[str, Any] | None = None) -> dict[str, Any]:
        edges = {"claimed": "merging", "merging": "verifying", "verifying": "passed"}
        if state != edges.get(job["state"]) and state not in ("failed", "stale", "cancelled"):
            raise ConflictError("invalid_integration_transition")
        with self._tx(immediate=True) as conn:
            self._check_job(conn, job, check_run=state not in ("failed", "stale", "cancelled"))
            if state == "passed" and not conn.execute("""SELECT 1 FROM integration_jobs
                    WHERE job_id=? AND json_extract(batch_json,'$.verified_fence')=fence""", (job["job_id"],)).fetchone():
                raise ConflictError("integration_proof_missing")
            row = conn.execute("""UPDATE integration_jobs SET state=?,failure_kind=?,updated_at=?,batch_json=?,
                lease_until=CASE WHEN ? THEN lease_until END WHERE job_id=? RETURNING *""",
                (state, failure_kind, utc_now_iso(), json.dumps(batch) if batch else job["batch_json"],
                 state in edges, job["job_id"])).fetchone()
            self._record_context_change(conn, run_id=job["run_id"], entity_kind="integration_job", entity_id=job["job_id"], change_kind=state)
            return dict(row)

    @staticmethod
    def _check_supersede(
        conn: sqlite3.Connection, task: sqlite3.Row, replacement_id: str, override: str,
    ) -> int | None:
        """Validate the decision and return the replacement's current revision, if any."""
        run_id, task_id = task["run_id"], task["task_id"]
        if not replacement_id:
            if not override and conn.execute(
                """SELECT 1 FROM tasks WHERE run_id=? AND state NOT IN ('cancelled','superseded','findings_logged')
                   AND ? IN (SELECT value FROM json_each(depends_on_json)) LIMIT 1""",
                (run_id, task_id),
            ).fetchone():
                raise ConflictError("supersede_breaks_dependents")
            return None

        replacement = conn.execute(
            "SELECT * FROM tasks WHERE run_id=? AND task_id=?", (run_id, replacement_id),
        ).fetchone()
        if replacement is None:
            raise ConflictError("supersede_replacement_not_found")
        # Check the full forward chain before terminal state so A -> B -> A reports a cycle.
        seen = {task_id}
        link = replacement
        while True:
            if link["task_id"] in seen:
                raise ConflictError("supersede_cycle_detected")
            seen.add(link["task_id"])
            if not link["superseded_by"]:
                break
            link = conn.execute(
                "SELECT task_id, superseded_by FROM tasks WHERE run_id=? AND task_id=?",
                (run_id, link["superseded_by"]),
            ).fetchone()
            if link is None:
                raise ConflictError("supersede_replacement_not_found")
        if replacement["state"] in ("cancelled", "superseded"):
            raise ConflictError("supersede_replacement_terminal")
        if (replacement["role"], replacement["access"]) != (task["role"], task["access"]):
            raise ConflictError("supersede_replacement_mismatch")
        if replacement["supersedes_task_id"] or conn.execute(
            "SELECT 1 FROM tasks WHERE superseded_by=? AND task_id!=? LIMIT 1", (replacement_id, task_id),
        ).fetchone():
            raise ConflictError("supersede_replacement_in_use")
        # UNION visits each reachable ID once, even if stored dependencies contain cycles.
        if conn.execute(
            """WITH RECURSIVE deps(task_id) AS (
                   SELECT ?
                   UNION
                   SELECT dep.value FROM deps
                   JOIN tasks t ON t.task_id = deps.task_id AND t.run_id = ?
                   JOIN json_each(t.depends_on_json) dep
               )
               SELECT 1 FROM deps WHERE task_id = ? LIMIT 1""",
            (replacement_id, run_id, task_id),
        ).fetchone():
            raise ConflictError("supersede_replacement_depends_on_task")
        return int(replacement["revision"])

    def record_decision(
        self,
        *,
        run_id: str,
        task_id: str,
        expected_revision: int,
        decision: DecisionKind,
        feedback: str = "",
        new_brief: TaskBrief | None = None,
        new_agent_id: str | None = None,
        new_family: str | None = None,
        new_agent_family: str | None = None,
        new_model: str | None = None,
        new_effort: str | None = None,
        new_provider: str | None = None,
        new_provider_channel: str | None = None,
        new_account_fingerprint: str | None = None,
        new_tier: str | None = None,
        clear_session: bool = False,
        override_reason: str = "",
        spec_changed: bool = False,
        regression_test_paths: list[str] | None = None,
        expected_check_ids: list[str] | None = None,
        expanded_write_scope: Sequence[str] | None = None,
        async_request: tuple[str, str, str] | None = None,
        adjudications: Sequence[Mapping[str, Any]] | None = None,
        risk_ratchet_events: Sequence[Mapping[str, Any]] | None = None,
        liveness_strike: Mapping[str, Any] | None = None,
        liveness_strike_recorder: Callable[..., Any] | None = None,
        superseded_by: str | None = None,
    ) -> dict[str, Any]:
        if superseded_by is not None and decision != DecisionKind.SUPERSEDE:
            raise ValueError("superseded_by is only allowed with decision='supersede'")
        replacement_id = (superseded_by or "").strip()
        now = utc_now_iso()
        override = (override_reason or "").strip()
        with self._tx(immediate=True) as conn:
            task = conn.execute(
                "SELECT * FROM tasks WHERE task_id = ? AND run_id = ?",
                (task_id, run_id),
            ).fetchone()
            if task is None:
                raise KeyError(f"Task '{task_id}' not found in run '{run_id}'")
            if async_request and decision != DecisionKind.ACCEPT:
                raise ConflictError("invalid_async_accept")
            if async_request and (prior := self.decision_receipt(run_id, *async_request[:2], conn=conn)):
                return {"async_receipt": prior}
            if int(task["revision"]) != expected_revision:
                raise ConflictError(
                    f"Revision mismatch for task '{task_id}': expected {expected_revision}, actual {task['revision']}."
                )
            state = str(task["state"])
            active = conn.execute(_ACTIVE_JOB, (run_id,)).fetchone()
            # The unique active job must be checked before accepted-task recovery can cancel it.
            if decision == DecisionKind.SUPERSEDE and (
                int(task["integrated"]) == 1 or (active and json.loads(active["batch_json"])["task_id"] == task_id)
            ):
                raise ConflictError("cannot_supersede_integrated_task")
            if decision == DecisionKind.ACCEPT:
                self._check_pending_writes(conn, task)
                if active or conn.execute("SELECT 1 FROM pending_merge WHERE task_id=?", (task_id,)).fetchone():
                    raise ConflictError("integration_job_in_flight")
            elif state == "accepted":
                if active and active["state"] != "queued":
                    raise ConflictError("integration_job_in_flight")
                if active and json.loads(active["batch_json"])["task_id"] == task_id:
                    conn.execute("UPDATE integration_jobs SET state='cancelled',fence=fence+1,updated_at=? WHERE job_id=?", (now, active["job_id"]))
                    self._record_context_change(conn, run_id=run_id, entity_kind="integration_job", entity_id=active["job_id"], change_kind="cancelled")
                conn.execute("DELETE FROM pending_merge WHERE task_id=?", (task_id,))
            group = (new_brief.competing_group or "").strip() if new_brief is not None else task["competing_group"]
            depends_on_json = json.dumps(new_brief.depends_on) if new_brief is not None else task["depends_on_json"]
            if state in DECISION_IMMUTABLE_STATES:
                raise ConflictError(
                    f"Task '{task_id}' is in terminal state '{state}'; no further decisions are allowed."
                )
            prior_replacement_revision = None
            if decision == DecisionKind.SUPERSEDE:
                prior_replacement_revision = self._check_supersede(conn, task, replacement_id, override)
            if decision == DecisionKind.ACCEPT:
                # Check both memberships if this decision also changes the brief.
                for candidate_group, deps in {(task["competing_group"], task["depends_on_json"]), (group, depends_on_json)}:
                    if candidate_group and conn.execute(
                        """SELECT 1 FROM tasks WHERE run_id = ? AND competing_group = ? AND state = 'accepted'
                           AND task_id != ? AND task_id NOT IN (SELECT value FROM json_each(?)) LIMIT 1""",
                        (run_id, candidate_group, task_id, deps),
                    ).fetchone():
                        raise ConflictError("competing_group_already_accepted")
                if state == TaskState.QUEUED.value:
                    raise ConflictError(f"Task '{task_id}' is still queued; nothing to accept yet.")
                if state == TaskState.PREPARED.value and not (task["worktree_path"] or task["result_json"]):
                    raise ConflictError(f"Task '{task_id}' has not produced any work yet; nothing to accept.")
                if not override:
                    self._assert_accept_evidence(conn, task, task_id=task_id, feedback=feedback,
                                                 regression_test_paths=regression_test_paths,
                                                 expected_check_ids=expected_check_ids)

            failure_streak = int(task["failure_streak"] or 0)
            continue_count = int(task["continue_count"] or 0)
            reset_streak = False
            if decision == DecisionKind.CONTINUE:
                if not override and failure_streak >= SAME_ROOT_CAUSE_LIMIT:
                    raise ConflictError(
                        "same_root_cause_x2: identical deterministic failure occurred twice; modify brief/AC/scope, "
                        "escalate tier via reroute, supply override_reason, or cancel."
                    )
                if not override and continue_count >= MAX_CONTINUES:
                    raise ConflictError(
                        f"max_continues_reached ({MAX_CONTINUES}): reroute, change spec/AC/write_scope, "
                        "or provide override_reason."
                    )
                continue_count += 1
            elif decision == DecisionKind.REROUTE:
                if not override and not spec_changed and failure_streak >= SAME_ROOT_CAUSE_LIMIT:
                    raise ConflictError(
                        "same_root_cause_x2: identical deterministic failure occurred twice; a verbatim same-tier "
                        "reroute is blocked. Pass rework_reason / escalate the tier / change brief, AC or "
                        "write_scope, supply override_reason, or cancel."
                    )
                continue_count = 0
                reset_streak = bool(override or spec_changed)

            is_retry = decision in (DecisionKind.CONTINUE, DecisionKind.REROUTE)
            if is_retry:
                retry_count, max_run_retries = self._run_retry_counts(conn, run_id)
                if not override and max_run_retries > 0 and retry_count >= max_run_retries:
                    raise ConflictError(
                        f"run_retry_budget_exhausted: run '{run_id}' reached {retry_count}/{max_run_retries} "
                        "retries; supply override_reason or cancel."
                    )

            # Fence out any in-flight / queued runner: its late commit must never overwrite this decision.
            next_attempt = int(task["attempt"])
            if state in (TaskState.RUNNING.value, TaskState.QUEUED.value):
                next_attempt += 1
                conn.execute("DELETE FROM leases WHERE task_id = ?", (task_id,))
            conn.execute("DELETE FROM lease_queue WHERE task_id = ?", (task_id,))

            reset_integration = False
            if decision == DecisionKind.ACCEPT:
                next_state = TaskState.ACCEPTED.value
                conn.execute("DELETE FROM leases WHERE task_id = ?", (task_id,))
                conn.execute("DELETE FROM scope_leases WHERE task_id = ?", (task_id,))
            elif decision == DecisionKind.ACKNOWLEDGE_FINDINGS:
                # Completed read-only task (review/explore/design): immutable, releases leases, keeps integration proof.
                next_state = TaskState.FINDINGS_LOGGED.value
                conn.execute("DELETE FROM leases WHERE task_id = ?", (task_id,))
                conn.execute("DELETE FROM scope_leases WHERE task_id = ?", (task_id,))
            elif decision == DecisionKind.SUPERSEDE:
                next_state = TaskState.SUPERSEDED.value
                if prior_replacement_revision is not None:
                    conn.execute(
                        "UPDATE tasks SET supersedes_task_id=?, revision=revision+1, updated_at=? WHERE task_id=?",
                        (task_id, now, replacement_id),
                    )
                    conn.execute(
                        """UPDATE native_dispatch_grants SET expected_revision = expected_revision + 1
                           WHERE run_id = ? AND task_id = ? AND invalidated_at IS NULL
                             AND consumed_at IS NULL AND expected_revision = ?""",
                        (run_id, replacement_id, prior_replacement_revision),
                    )
                    self._record_task_change(conn, replacement_id, "supersedes_task", now)
                conn.execute("DELETE FROM leases WHERE task_id = ?", (task_id,))
                conn.execute("DELETE FROM scope_leases WHERE task_id = ?", (task_id,))
            elif decision == DecisionKind.CANCEL:
                next_state = TaskState.CANCELLED.value
                conn.execute("DELETE FROM leases WHERE task_id = ?", (task_id,))
                conn.execute("DELETE FROM scope_leases WHERE task_id = ?", (task_id,))
            else:
                # CONTINUE or REROUTE returns task to PREPARED for next `oh-bros exec <task_id>`
                next_state = TaskState.PREPARED.value
                reset_integration = True

            updated_brief_json = new_brief.model_dump_json() if new_brief else task["brief_json"]

            author_families_json_update: str | None = None
            if decision == DecisionKind.REROUTE:
                source_brief = new_brief or _brief_from_json(task["brief_json"])
                is_write = (source_brief.access if source_brief else task["access"]) == AccessMode.WRITE
                carry_diff = new_brief is not None and new_brief.handoff_mode == "carry_diff"
                families = _merge_author_families(
                    task["author_families_json"] if carry_diff else [],
                    task["family"] if carry_diff else None,
                    source_brief.carried_author_families if source_brief else [],
                    [new_family, new_agent_family] if is_write or group else [],
                )
                author_families_json_update = json.dumps(families)

            if is_retry and (new_brief is not None or state == "accepted"):
                self._refresh_scope_leases(conn, run_id=run_id, task_id=task_id, brief=new_brief or TaskBrief.model_validate_json(updated_brief_json), now=now)

            conn.execute(
                """
                UPDATE tasks
                SET state = ?,
                    revision = revision + 1,
                    attempt = ?,
                    brief_json = ?,
                    depends_on_json = ?,
                    competing_group = ?, access = ?,
                    agent_id = COALESCE(?, agent_id),
                    family = COALESCE(?, family),
                    model = COALESCE(?, model),
                    effort = COALESCE(?, effort),
                    provider = COALESCE(?, provider),
                    provider_channel = COALESCE(?, provider_channel),
                    account_fingerprint = COALESCE(?, account_fingerprint),
                    tier = COALESCE(?, tier),
                    author_families_json = COALESCE(?, author_families_json),
                    session_id = CASE WHEN ? THEN NULL ELSE session_id END,
                    integrated = CASE WHEN ? THEN 0 ELSE integrated END,
                    integration_commit = CASE WHEN ? THEN NULL ELSE integration_commit END,
                    integrated_attempt = CASE WHEN ? THEN 0 ELSE integrated_attempt END,
                    superseded_by = ?,
                    continue_count = ?,
                    failure_streak = CASE WHEN ? THEN 0 ELSE failure_streak END,
                    updated_at = ?
                WHERE task_id = ?
                """,
                (
                    next_state,
                    next_attempt,
                    updated_brief_json,
                    depends_on_json,
                    group, new_brief.access.value if new_brief is not None else task["access"],
                    new_agent_id,
                    new_family,
                    new_model,
                    new_effort,
                    new_provider,
                    new_provider_channel,
                    new_account_fingerprint,
                    new_tier,
                    author_families_json_update,
                    1 if clear_session else 0,
                    1 if reset_integration else 0,
                    1 if reset_integration else 0,
                    1 if reset_integration else 0,
                    replacement_id or task["superseded_by"],
                    continue_count,
                    1 if reset_streak else 0,
                    now,
                    task_id,
                ),
            )
            # Only a new native dispatch grant acknowledges current intent. CLI resumes need the old revision.
            if next_state == TaskState.PREPARED.value and str(new_agent_id or task["agent_id"]).startswith("native:"):
                conn.execute(
                    """UPDATE tasks SET last_intent_revision = (SELECT intent_revision FROM runs WHERE run_id = ?),
                       intent_stale = 0, intent_stale_stopping = 0 WHERE task_id = ?""",
                    (run_id, task_id),
                )
            audit_feedback = feedback if (decision == DecisionKind.CONTINUE or feedback.strip() or not override) else f"[override_reason] {override}"
            conn.execute(
                """
                INSERT INTO decisions(run_id, task_id, revision, decision, feedback, created_at,
                                      failure_sig, override_reason, expanded_write_scope_json, superseded_by)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    task_id,
                    expected_revision + 1,
                    decision.value,
                    audit_feedback,
                    now,
                    str(task["last_failure_sig"] or ""),
                    override,
                    json.dumps(list(expanded_write_scope))
                    if decision == DecisionKind.CONTINUE and expanded_write_scope else None,
                    replacement_id,
                ),
            )
            self._record_context_change(
                conn, run_id=run_id, entity_kind="task", entity_id=task_id, revision=expected_revision + 1,
                attempt=next_attempt, change_kind=f"decision_{decision.value}", created_at=now,
            )
            if is_retry:
                conn.execute(
                    "UPDATE runs SET updated_at = ?, retry_count = retry_count + 1 WHERE run_id = ?", (now, run_id),
                )
            else:
                conn.execute("UPDATE runs SET updated_at = ? WHERE run_id = ?", (now, run_id))
            row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if (
                decision == DecisionKind.ACKNOWLEDGE_FINDINGS
                and str(row["role"]) == TaskRole.VERIFY_REVIEW.value
                and state not in (TaskState.PREPARED.value, TaskState.QUEUED.value, TaskState.RUNNING.value)
            ):
                raw_result = row["result_json"]
                if isinstance(raw_result, str) and raw_result.strip():
                    try:
                        parsed_result: TaskExecutionResult | None = TaskExecutionResult.model_validate_json(raw_result)
                    except Exception:
                        parsed_result = None
                    if (
                        parsed_result is not None
                        and str(parsed_result.task_id) == str(row["task_id"])
                        and str(parsed_result.run_id) == str(row["run_id"])
                    ):
                        ack_brief = _brief_from_json(row["brief_json"])
                        if (
                            ack_brief is not None
                            and ack_brief.review_target == "integration"
                            and (load_perf_rollout_config().review_plan_v2 or _has_review_findings_in_tx(conn, run_id))
                        ):
                            _record_review_evidence(conn, ack_brief, parsed_result, now, task_row=row)
            conn.execute(
                """UPDATE native_dispatch_grants SET invalidated_at = ?
                   WHERE task_id = ? AND consumed_at IS NULL AND invalidated_at IS NULL""",
                (now, task_id),
            )
            receipt = dict(row)
            if prior_replacement_revision is not None:
                receipt["replacement_revision"] = prior_replacement_revision + 1
            if async_request:
                receipt["async_receipt"] = self._enqueue_integration(conn, row, *async_request)
            if next_state == TaskState.PREPARED.value and row["agent_id"].startswith("native:"):
                brief = new_brief or TaskBrief.model_validate_json(row["brief_json"])
                receipt.update(self._issue_native_grant(conn, row, "prepare", max(brief.timeout_s * 2, 3600)))
            writes = _DecisionWrites(self.db_path, conn)
            for item in adjudications or ():
                writes.record_finding_adjudication(run_id, **item)
            for event in risk_ratchet_events or ():
                writes.append_risk_ratchet(run_id, task_id, attempt=None, **event)
            if liveness_strike is not None:
                if liveness_strike_recorder is not None:
                    liveness_strike_recorder(writes, task_id=task_id, **liveness_strike)
                else:
                    rec, should_save = _next_liveness_record(
                        self._get_breaker_in_tx(conn, liveness_strike["key"]), task_id=task_id, **liveness_strike,
                    )
                    if should_save:
                        self._save_breaker_in_tx(conn, rec)
            return receipt

    @staticmethod
    def _has_regression_file(
        conn: sqlite3.Connection, task: sqlite3.Row, observed: dict[str, Any], regression_test_paths: list[str] | None,
    ) -> bool:
        paths = VerificationConfig().regression_test_paths if regression_test_paths is None else regression_test_paths
        # Config manifests (`pyproject.toml`, `.oh-bros.yaml`) are never regression evidence: a bugfix
        # can only be guarded by a changed test file or a genuine red_to_green/spec behavioral check.
        patterns = list(paths)

        def matches(report: dict[str, Any]) -> bool:
            for key in ("diff_files", "untracked_files"):
                files = report.get(key) or []
                if isinstance(files, list) and any(path_matches_any(p, patterns) for p in files if isinstance(p, str)):
                    return True
            return False

        if matches(observed):
            return True
        upstream = conn.execute(
            """SELECT result_json FROM tasks WHERE run_id = ? AND state = 'accepted' AND result_json IS NOT NULL
               AND task_id IN (SELECT value FROM json_each(?))""", (task["run_id"], task["depends_on_json"]),
        )
        for row in upstream:
            try:
                report = TaskExecutionResult.model_validate_json(row["result_json"]).observed
            except ValueError:
                continue
            if matches(report.model_dump(include={"diff_files", "untracked_files"})):
                return True
        return False

    @staticmethod
    def _is_salvaged_timeout(task: sqlite3.Row) -> bool:
        """True when `result_json` is a host-salvaged timeout result allowed to bypass `needs_decision`."""
        raw = task["result_json"]
        if not isinstance(raw, str) or not raw.strip():
            return False
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError, RecursionError):
            return False
        if not isinstance(parsed, dict):
            return False
        observed = parsed.get("observed")
        if not isinstance(observed, dict) or observed.get("salvaged_from_timeout") is not True:
            return False
        return str(observed.get("failure_kind") or "") in (
            FailureKind.TIMEOUT.value,
            FailureKind.IDLE_TIMEOUT.value,
        )

    @staticmethod
    def _assert_accept_evidence(
        conn: sqlite3.Connection, task: sqlite3.Row, *, task_id: str, feedback: str,
        regression_test_paths: list[str] | None, expected_check_ids: list[str] | None,
    ) -> None:
        """Evidence hard gate for `accept` (bypassed only by an explicit, audited `override_reason`)."""
        state = str(task["state"])
        if state in (
            TaskState.FAILED.value,
            TaskState.INTERRUPTED.value,
            TaskState.RUNNING.value,
            TaskState.QUEUED.value,
            TaskState.CANCELLED.value,
        ):
            raise ConflictError(
                f"accept_blocked: task '{task_id}' is in state '{state}'; resolve via continue/reroute/cancel "
                "or provide an explicit override_reason."
            )
        if state == TaskState.NEEDS_DECISION.value and not Ledger._is_salvaged_timeout(task):
            raise ConflictError(
                f"accept_blocked: task '{task_id}' is in state '{state}'; resolve via continue/reroute/cancel "
                "or provide an explicit override_reason."
            )
        raw = task["result_json"]
        brief = _brief_from_json(task["brief_json"])
        if brief is None and task["agent_id"] == "native:self" and state == TaskState.SUCCEEDED.value:
            raise ConflictError(f"accept_blocked: task '{task_id}' has an invalid stored brief.")
        required = {ac.id for ac in brief.acceptance_criteria if (ac.check or "").strip()} if brief else set()
        required.update(expected_check_ids or [])
        is_write = brief.access == AccessMode.WRITE if brief is not None else task["access"] == AccessMode.WRITE.value
        bugfix = (
            is_write
            and brief is not None
            and normalize_task_profile(brief.task_profile) == TaskProfile.BUGFIX.value
        )
        if state == TaskState.PREPARED.value and not (
            task["worktree_path"] and not task["prompt_path"] and not raw and brief and not required
        ):
            raise ConflictError(
                f"accept_blocked: task '{task_id}' is prepared without fresh observed evidence; run "
                "`oh-bros exec` first or provide an explicit override_reason."
            )
        if not raw:
            if state != TaskState.PREPARED.value and (required or (task["agent_id"] == "native:self" and task["prompt_path"])):
                raise ConflictError(f"accept_blocked: task '{task_id}' has no observed evidence.")
            if bugfix and not Ledger._has_regression_file(conn, task, {}, regression_test_paths):
                raise ConflictError("accept_blocked: missing_regression_guard")
            return
        try:
            res = json.loads(raw)
            if not isinstance(res, dict):
                raise ValueError("result_json is not an object")
        except (TypeError, ValueError, RecursionError) as exc:
            raise ConflictError(
                f"accept_blocked: task '{task_id}' has unreadable observed evidence ({type(exc).__name__}); "
                "provide an explicit override_reason."
            ) from exc
        full_fence = not str(task["agent_id"]).startswith("native:") or is_write
        arena_judge = (task["role"] == "verify_review" and brief is not None
                       and (brief.review_target or "").startswith("competing_group:"))
        if full_fence or arena_judge:
            try:
                res_attempt = int(res.get("attempt", 0))
            except (TypeError, ValueError):
                res_attempt = -1
            if res_attempt != int(task["attempt"]):
                raise ConflictError(
                    f"accept_blocked: observed evidence is from attempt {res_attempt} but task '{task_id}' is at "
                    f"attempt {task['attempt']} (fencing mismatch)."
                )
        if full_fence:
            obs = res.get("observed") or {}
            if not isinstance(obs, dict) or not isinstance(obs.get("checks", []), list):
                raise ConflictError(f"accept_blocked: invalid observed evidence for task '{task_id}'.")
            reasons: list[str] = []
            if obs.get("test_tampering_detected"):
                reasons.append("test_tampering_detected")
            if obs.get("revert_failures"):
                reasons.append("revert_failures")
            if obs.get("reparse_violations"):
                reasons.append("reparse_violations")
            if obs.get("head_moved"):
                reasons.append("head_moved")
            if obs.get("budget_violations"):
                reasons.append("diff_budget_exceeded")
            if obs.get("overlay_errors"):
                reasons.append("overlay_errors")
            if obs.get("unrestored_artifacts"):
                reasons.append("unrestored_artifacts")

            modes = {ac.id: ac.mode for ac in brief.acceptance_criteria} if brief else {}
            explicit_kinds = {ac.id: ac.kind for ac in brief.acceptance_criteria} if brief else {}
            observed_ids: set[str] = set()
            failed_checks: list[str] = []
            vacuous_checks: list[str] = []
            regression_check = False
            for check in obs.get("checks", []):
                if not isinstance(check, dict):
                    reasons.append("invalid_check")
                    continue
                check_id = str(check.get("id", "?"))
                observed_ids.add(check_id)
                explicit = modes.get(check_id, check.get("mode") or None)
                mode = resolve_check_mode(check_id, explicit)
                rc = check.get("exit_code")
                green = isinstance(rc, int) and not isinstance(rc, bool) and rc == 0
                stored_kind = check.get("kind")
                command = str(check.get("cmd") or "")
                excerpt = str(check.get("excerpt") or "")
                if stored_kind == "vacuous":
                    effective_kind = "vacuous"
                elif stored_kind in ("behavioral", "static"):
                    # The verifier classified `kind` against the FULL stdout; `excerpt` is only the
                    # last 300 chars and may end in a zero-test summary (Rust `Doc-tests`), which
                    # must never downgrade an already verified run.
                    effective_kind = classify_check_kind(command, explicit_kind=stored_kind)
                else:
                    effective_kind = classify_check_kind(
                        command, explicit_kind=explicit_kinds.get(check_id), excerpt=excerpt
                    )
                if effective_kind == "vacuous":
                    vacuous_checks.append(check_id)
                if check.get("passed") is not True or (mode in ("must_pass", "red_to_green") and not green):
                    failed_checks.append(check_id)
                elif green and mode == "red_to_green":
                    # Explicit red_to_green evidence is valid only when the check actually exercised
                    # behavior: a masked no-op OR a static/unclassified command proves nothing.
                    if effective_kind == "behavioral":
                        regression_check = True
                elif green and explicit is None and check_id.startswith("spec"):
                    # A `spec*` id is only regression evidence when it actually exercised behavior;
                    # `spec-lint` running `ruff check` is static (and `spec-compile` unclassified)
                    # and must not satisfy the guard.
                    if effective_kind == "behavioral":
                        regression_check = True
            if is_write and (missing := required - observed_ids):
                reasons.append(f"missing_checks={sorted(missing)[:5]}")
            if vacuous_checks:
                reasons.append("vacuous_check")
            if bugfix and not regression_check and not Ledger._has_regression_file(conn, task, obs, regression_test_paths):
                reasons.append("missing_regression_guard")
            if (
                is_write
                and brief is not None
                and normalize_task_profile(brief.task_profile) == TaskProfile.REFACTOR.value
            ):
                a5_triggered = _observation_a5_triggered(obs)
                observed_checks = obs.get("checks", [])
                if a5_triggered or observed_checks or _non_doc_files_modified(obs):
                    pin_ok, pin_reason = evaluate_refactor_behavioral_pin(
                        observed_checks, a5_triggered=a5_triggered, explicit_kinds=explicit_kinds
                    )
                    if not pin_ok:
                        reasons.append(pin_reason)
            if failed_checks:
                reasons.append(f"failed_checks={failed_checks[:5]}")
            if reasons:
                raise ConflictError(
                    f"accept_blocked: observed evidence for task '{task_id}' is not green ({', '.join(reasons)}); "
                    "provide an explicit override_reason to accept anyway."
                )
        claimed_status = str((res.get("claimed") or {}).get("status") or "")
        if claimed_status in ("needs_decision", "blocked") and not feedback.strip():
            raise ConflictError(
                "Task reported needs_decision/blocked; resolve via continue/reroute or provide explicit "
                "override_reason/feedback"
            )

    def _refresh_scope_leases(
        self, conn: sqlite3.Connection, *, run_id: str, task_id: str, brief: TaskBrief, now: str
    ) -> None:
        if brief.access != AccessMode.WRITE:
            conn.execute("DELETE FROM scope_leases WHERE task_id = ?", (task_id,))
            return
        wanted = _write_patterns(brief)
        current = [
            str(r["pattern"])
            for r in conn.execute(
                "SELECT pattern FROM scope_leases WHERE task_id = ? ORDER BY id ASC", (task_id,)
            ).fetchall()
        ]
        self._check_same_run_overlaps(
            conn, run_id=run_id, write_scope=brief.write_scope, depends_on=brief.depends_on,
            competing_group=(brief.competing_group or "").strip(), self_task_id=task_id,
        )
        if current == wanted:
            return
        conn.execute("DELETE FROM scope_leases WHERE task_id = ?", (task_id,))
        for pat in wanted:
            conn.execute(
                "INSERT INTO scope_leases(run_id, task_id, pattern, acquired_at) VALUES (?, ?, ?, ?)",
                (run_id, task_id, pat, now),
            )

    # ── Cross-process `apply` lock (per normalized project root) ────────────

    def acquire_apply_lock(self, project_root: str | Path, run_id: str, pid: int, ttl_s: int = 120) -> bool:
        """Serialize `apply_run_to_main` across processes for one normalized project root."""
        norm_root = normalize_project_root(project_root)
        now_dt = _now()
        now_iso = _iso(now_dt)
        exp_iso = _iso(now_dt + timedelta(seconds=ttl_s))
        with self._tx(immediate=True) as conn:
            conn.execute("DELETE FROM apply_locks WHERE expires_at <= ?", (now_iso,))
            row = conn.execute(
                "SELECT run_id, pid FROM apply_locks WHERE norm_project_root = ?", (norm_root,)
            ).fetchone()
            if row is not None:
                if str(row["run_id"]) == run_id and int(row["pid"]) == pid:
                    conn.execute(
                        "UPDATE apply_locks SET expires_at = ? WHERE norm_project_root = ?", (exp_iso, norm_root)
                    )
                    return True
                if pid_is_alive(int(row["pid"])):
                    return False
                # Holder process died mid-apply: recover the lock (the apply itself is resumable/idempotent).
                conn.execute("DELETE FROM apply_locks WHERE norm_project_root = ?", (norm_root,))
            conn.execute(
                """
                INSERT INTO apply_locks(norm_project_root, run_id, pid, acquired_at, expires_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (norm_root, run_id, pid, now_iso, exp_iso),
            )
            return True

    def release_apply_lock(self, project_root: str | Path, run_id: str) -> None:
        norm_root = normalize_project_root(project_root)
        with self._tx(immediate=True) as conn:
            conn.execute(
                "DELETE FROM apply_locks WHERE norm_project_root = ? AND run_id = ?", (norm_root, run_id)
            )

    def get_apply_lock(self, project_root: str | Path) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT * FROM apply_locks WHERE norm_project_root = ? AND expires_at > ?",
                (normalize_project_root(project_root), utc_now_iso()),
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    # ── Discovery Cache & Circuit Breakers ──────────────────────────────────

    def save_agent_record(self, record: AgentRecord) -> None:
        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            conn.execute(
                """
                INSERT INTO agents_cache(agent_id, record_json, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(agent_id) DO UPDATE SET
                    record_json = excluded.record_json,
                    updated_at = excluded.updated_at
                """,
                (record.agent_id, record.model_dump_json(), now),
            )

    def get_agent_record(self, agent_id: str) -> AgentRecord | None:
        if self._read_only_tables is not None and "agents_cache" not in self._read_only_tables:
            return None
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT record_json FROM agents_cache WHERE agent_id = ?", (agent_id,)
            ).fetchone()
            if not row:
                return None
            return AgentRecord.model_validate_json(row["record_json"])
        finally:
            conn.close()

    def list_agent_records(self) -> list[AgentRecord]:
        conn = self._connect()
        try:
            rows = conn.execute("SELECT record_json FROM agents_cache ORDER BY agent_id").fetchall()
            return [AgentRecord.model_validate_json(r["record_json"]) for r in rows]
        finally:
            conn.close()

    @staticmethod
    def _save_breaker_in_tx(conn: sqlite3.Connection, record: CircuitBreakerRecord) -> None:
        conn.execute(
            """INSERT INTO circuit_breakers(breaker_key, record_json, updated_at)
               VALUES (?, ?, ?)
               ON CONFLICT(breaker_key) DO UPDATE SET
                   record_json = excluded.record_json, updated_at = excluded.updated_at""",
            (record.key, record.model_dump_json(), utc_now_iso()),
        )
        if record.state != BreakerState.HALF_OPEN:
            conn.execute("DELETE FROM half_open_probes WHERE breaker_key = ?", (record.key,))

    def save_breaker(self, record: CircuitBreakerRecord) -> None:
        with self._tx(immediate=True) as conn:
            self._save_breaker_in_tx(conn, record)

    @staticmethod
    def _get_breaker_in_tx(conn: sqlite3.Connection, breaker_key: str) -> CircuitBreakerRecord | None:
        row = conn.execute(
            "SELECT record_json FROM circuit_breakers WHERE breaker_key = ?", (breaker_key,)
        ).fetchone()
        return CircuitBreakerRecord.model_validate_json(row["record_json"]) if row else None

    def breaker_snapshot(self, keys: Sequence[str]) -> dict[str, str]:
        """Capture existing records in one read, preserving the exact JSON for comparison."""
        if self._read_only_tables is not None and "circuit_breakers" not in self._read_only_tables:
            return {}
        with self._tx() as conn:
            return dict(conn.execute(
                "SELECT breaker_key, record_json FROM circuit_breakers WHERE breaker_key IN (SELECT value FROM json_each(?))",
                (json.dumps(keys),),
            ))

    def active_half_open_probe_keys(self, keys: Sequence[str], *, now: str | None = None) -> set[str]:
        """Observe live leases without claiming a slot or expiring any rows."""
        if not keys or not self.db_path.exists():
            return set()
        with closing(self._connect_readonly()) as conn:
            if not conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'half_open_probes'"
            ).fetchone():
                return set()
            # Probe leases use Unix seconds (REAL), unlike the ledger's ISO timestamps.
            cutoff = time.time()
            if now is not None:
                instant = _parse_iso(now)
                cutoff = instant.timestamp() if instant is not None else float(now)
            return {row[0] for row in conn.execute(
                """SELECT breaker_key FROM half_open_probes
                   WHERE expires_at > ? AND breaker_key IN (SELECT value FROM json_each(?))""",
                (cutoff, json.dumps(keys)),
            )}

    def close_unchanged_breakers(self, snapshot: Mapping[str, str]) -> None:
        """Recover only rows unchanged since the request began, even on a coarse clock."""
        if not snapshot:
            return
        with self._tx(immediate=True) as conn:
            now = utc_now_iso()
            for key, raw in snapshot.items():
                changed = conn.execute(
                    """UPDATE circuit_breakers SET record_json = ?, updated_at = ?
                       WHERE breaker_key = ? AND record_json = ?""",
                    (CircuitBreakerRecord(key=key).model_dump_json(), now, key, raw),
                )
                if changed.rowcount:
                    conn.execute("DELETE FROM half_open_probes WHERE breaker_key = ?", (key,))

    def get_breaker(self, breaker_key: str) -> CircuitBreakerRecord | None:
        conn = self._connect()
        try:
            return self._get_breaker_in_tx(conn, breaker_key)
        finally:
            conn.close()

    def list_breakers(self) -> list[CircuitBreakerRecord]:
        if self._read_only_tables is not None and "circuit_breakers" not in self._read_only_tables:
            return []
        conn = self._connect()
        try:
            rows = conn.execute("SELECT record_json FROM circuit_breakers").fetchall()
            return [CircuitBreakerRecord.model_validate_json(r["record_json"]) for r in rows]
        finally:
            conn.close()

    def delete_breaker(self, breaker_key: str) -> bool:
        with self._tx(immediate=True) as conn:
            cur = conn.execute(
                "DELETE FROM circuit_breakers WHERE breaker_key = ?", (breaker_key,)
            )
            return cur.rowcount > 0

    def delete_breaker_if_matches(self, key: str, *, failure_kind: str, opened_at: str | None = None) -> bool:
        """Remove only the observed failure, even if a probe raced with another writer."""
        sql = "DELETE FROM circuit_breakers WHERE breaker_key = ? AND json_extract(record_json, '$.failure_kind') = ?"
        params = [key, failure_kind]
        if opened_at is not None:
            sql += " AND COALESCE(json_extract(record_json, '$.opened_at'), '') = ?"
            params.append(opened_at)
        with self._tx(immediate=True) as conn:
            return conn.execute(sql, params).rowcount > 0

    # ── Raw Telemetry Scorecards (No black-box math!) ───────────────────────

    def list_active_leases(self) -> list[dict[str, Any]]:
        with self._tx() as conn:
            rows = conn.execute(
                """SELECT l.*, t.run_id, t.agent_id, t.role, t.state FROM leases l
                   LEFT JOIN tasks t ON t.task_id = l.task_id ORDER BY l.slot_id""",
            )
            now = _now()
            return [dict(row) for row in rows if not self._lease_is_stale(row, now)]

    def list_lease_queue(self) -> list[dict[str, Any]]:
        with self._tx() as conn:
            now = _now()
            rows = conn.execute("SELECT * FROM lease_queue q ORDER BY q.priority DESC, q.ticket ASC")
            return [dict(row) for row in rows if not self._lease_is_stale(row, now)]

    def list_scope_leases(self, run_id: str | None = None) -> list[dict[str, Any]]:
        with self._tx() as conn:
            rows = conn.execute("SELECT * FROM scope_leases WHERE (? IS NULL OR run_id = ?) ORDER BY id", (run_id, run_id))
            return [dict(row) for row in rows]

    def get_continue_decision_feedback(self, run_id: str, task_id: str, revision: int) -> str | None:
        """Return even empty feedback verbatim. A missing revision has no decision."""
        with self._tx() as conn:
            row = conn.execute(
                """SELECT feedback FROM decisions
                   WHERE run_id = ? AND task_id = ? AND revision = ? AND decision = 'continue'""",
                (run_id, task_id, revision),
            ).fetchone()
            return str(row["feedback"]) if row is not None else None

    def list_decisions(self, run_id: str, task_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        with self._tx() as conn:
            rows = conn.execute(
                """SELECT * FROM decisions WHERE run_id = ? AND (? IS NULL OR task_id = ?) ORDER BY id DESC LIMIT ?""",
                (run_id, task_id, task_id, max(0, limit)),
            )
            return [dict(row) for row in rows]

    def list_authorized_scope_expansions(self, run_id: str, task_id: str) -> list[str]:
        """Replay all audited additions in decision order, failing closed on malformed history."""
        with self._tx() as conn:
            rows = conn.execute(
                """SELECT expanded_write_scope_json FROM decisions
                   WHERE run_id = ? AND task_id = ? AND decision = 'continue'
                     AND expanded_write_scope_json IS NOT NULL ORDER BY id""",
                (run_id, task_id),
            )
            additions: list[str] = []
            for row in rows:
                paths = _json_list(row["expanded_write_scope_json"])
                if not paths or not all(isinstance(path, str) and path.strip() for path in paths):
                    return []
                additions.extend(paths)
            return list(dict.fromkeys(additions))

    def record_span(
        self, run_id: str, phase: str, start_s: float, *, span_id: str | None = None,
        task_id: str | None = None, attempt: int | None = None, parent_id: str | None = None,
        waits_on: Sequence[str] = (), clock_domain: str | None = None, end_s: float | None = None, outcome: str = "ok",
    ) -> str:
        if end_s is not None and end_s < start_s:
            raise ValueError("end_s precedes start_s")
        key = span_id or uuid.uuid4().hex
        if clock_domain is None:
            clock_domain = host_monotonic_clock_domain()
        with self._tx(immediate=True) as conn:
            conn.execute(
                """INSERT INTO execution_spans(span_id,run_id,task_id,attempt,parent_id,waits_on_json,phase,
                                               clock_domain,start_s,end_s,outcome,created_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                (key, run_id, task_id, attempt, parent_id, json.dumps(list(waits_on)), phase,
                 clock_domain, start_s, end_s, outcome, utc_now_iso()),
            )
        return key

    def finish_span(self, span_id: str, end_s: float, *, outcome: str = "ok", task_id: str | None = None) -> bool:
        """Close an open interval once, preserving the first observed end and outcome on replay."""
        with self._tx(immediate=True) as conn:
            return conn.execute(
                """UPDATE execution_spans SET end_s=?, outcome=?, task_id=coalesce(task_id, ?)
                   WHERE span_id=? AND end_s IS NULL AND start_s <= ?""",
                (end_s, outcome, task_id, span_id, end_s),
            ).rowcount == 1

    def list_spans(self, run_id: str) -> list[dict[str, Any]]:
        with self._tx() as conn:
            rows = conn.execute("SELECT * FROM execution_spans WHERE run_id=? ORDER BY start_s,span_id", (run_id,))
            return [dict(row, waits_on=json.loads(row["waits_on_json"])) for row in rows]

    def record_host_usage(
        self, run_id: str, host_call_id: str, *, attribution: str = "", input_tokens: int | None = None,
        cached_input_tokens: int | None = None, output_tokens: int | None = None,
        reasoning_output_tokens: int | None = None, cost_usd: float | None = None,
        source: str = "", outcome: str = "ok",
    ) -> None:
        self.record_host_usage_checked(
            run_id, host_call_id, attribution=attribution, input_tokens=input_tokens,
            cached_input_tokens=cached_input_tokens, output_tokens=output_tokens,
            reasoning_output_tokens=reasoning_output_tokens, cost_usd=cost_usd, source=source, outcome=outcome,
        )

    def record_host_usage_checked(
        self, run_id: str, host_call_id: str, *, attribution: str = "", input_tokens: int | None = None,
        cached_input_tokens: int | None = None, output_tokens: int | None = None,
        reasoning_output_tokens: int | None = None, cost_usd: float | None = None,
        source: str = "", outcome: str = "ok",
    ) -> dict[str, Any]:
        """Serialize attribution across runs while allowing existing rows to fill missing usage."""
        with self._tx(immediate=True) as conn:
            other = conn.execute(
                "SELECT run_id FROM host_usage WHERE host_call_id=? AND run_id<>? ORDER BY id LIMIT 1",
                (host_call_id, run_id),
            ).fetchone()
            if other and not conn.execute(
                "SELECT 1 FROM host_usage WHERE run_id=? AND host_call_id=?", (run_id, host_call_id),
            ).fetchone():
                return {"recorded": False, "duplicate_run_id": other["run_id"], "conflict": True}
            conn.execute(
                """INSERT INTO host_usage(run_id,host_call_id,attribution,input_tokens,cached_input_tokens,
                           output_tokens,reasoning_output_tokens,cost_usd,source,outcome,created_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(run_id,host_call_id) DO UPDATE SET
                     input_tokens=coalesce(input_tokens,excluded.input_tokens),
                     cached_input_tokens=coalesce(cached_input_tokens,excluded.cached_input_tokens),
                     output_tokens=coalesce(output_tokens,excluded.output_tokens),
                     reasoning_output_tokens=coalesce(reasoning_output_tokens,excluded.reasoning_output_tokens),
                     cost_usd=coalesce(cost_usd,excluded.cost_usd),
                     attribution=coalesce(nullif(attribution,''),excluded.attribution),
                     source=coalesce(nullif(source,''),excluded.source)""",
                (run_id, host_call_id, attribution, input_tokens, cached_input_tokens, output_tokens,
                 reasoning_output_tokens, cost_usd, source, outcome, utc_now_iso()),
            )
            return {"recorded": True, "duplicate_run_id": other["run_id"] if other else None, "conflict": bool(other)}

    def find_host_call_run_id(self, host_call_id: str) -> str | None:
        with self._tx() as conn:
            row = conn.execute(
                "SELECT run_id FROM host_usage WHERE host_call_id=? ORDER BY id LIMIT 1", (host_call_id,),
            ).fetchone()
            return row["run_id"] if row else None

    def list_host_usage_cross_run_conflicts(self, run_id: str) -> int:
        """Count this run's distinct calls also present in another run in legacy data."""
        with self._tx() as conn:
            return int(conn.execute(
                """SELECT COUNT(*) FROM host_usage WHERE run_id=? AND host_call_id IN
                   (SELECT host_call_id FROM host_usage WHERE run_id<>?)""", (run_id, run_id),
            ).fetchone()[0])

    def list_host_usage(self, run_id: str) -> list[dict[str, Any]]:
        with self._tx() as conn:
            return [dict(row) for row in conn.execute("SELECT * FROM host_usage WHERE run_id=? ORDER BY id", (run_id,))]

    def list_telemetry_summary(self, limit_recent: int = 50) -> dict[str, Any]:
        stats = "count(*) AS count, coalesce(sum(succeeded), 0) AS succeeded, coalesce(avg(duration_s), 0.0) AS avg_duration_s"
        with self._tx() as conn:
            totals = conn.execute(f"SELECT {stats} FROM telemetry").fetchone()
            groups = conn.execute(f"SELECT agent_id, family, {stats} FROM telemetry GROUP BY agent_id, family ORDER BY agent_id, family")
            recent = conn.execute("SELECT * FROM telemetry ORDER BY id DESC LIMIT ?", (max(0, limit_recent),))
            return {"by_agent": [dict(row) for row in groups], "recent": [dict(row) for row in recent], "totals": dict(totals)}

    def record_telemetry(
        self,
        *,
        agent_id: str,
        family: str,
        role: str,
        attempt: int = 0,
        succeeded: bool = False,
        model: str | None = None,
        effort: str | None = None,
        scope_violated: bool = False,
        tool_degraded: bool = False,
        failure_kind: str | FailureKind = FailureKind.NONE,
        duration_s: float = 0.0,
        created_at: str | None = None,
        task_id: str | None = None,
        run_id: str = "",
        tool_use_count: int = 0,
        input_tokens: int | None = None,
        output_tokens: int | None = None,
        cached_input_tokens: int | None = None,
        reasoning_output_tokens: int | None = None,
        cost_usd: float | None = None,
        rounds_total: int | None = None,
        rounds_missing_usage: int | None = None,
        missing_fields: Sequence[str] | None = None,
        context_json: str | None = None,
    ) -> None:
        """Merge usage for an issued attempt. Anonymous observations remain independent rows."""
        with self._tx(immediate=True) as conn:
            if task_id and not _attempt_issued(conn, run_id, task_id, attempt):
                raise ConflictError("telemetry requires an issued attempt belonging to this run")
            _upsert_telemetry(conn, dict(
                agent_id=agent_id, family=family, role=role, attempt=attempt, succeeded=succeeded,
                model=model, effort=effort, scope_violated=scope_violated, tool_degraded=tool_degraded,
                failure_kind=str(failure_kind), duration_s=duration_s, created_at=created_at or utc_now_iso(),
                task_id=task_id or "", run_id=run_id, tool_use_count=tool_use_count, input_tokens=input_tokens,
                output_tokens=output_tokens, cached_input_tokens=cached_input_tokens,
                reasoning_output_tokens=reasoning_output_tokens, cost_usd=cost_usd, rounds_total=rounds_total,
                rounds_missing_usage=rounds_missing_usage, attribution_status="known" if task_id else "unknown",
                missing_fields_json=json.dumps(sorted(set(missing_fields))) if missing_fields is not None else None,
            ), context_json=context_json)

    def get_scorecard(self, agent_id: str) -> dict[str, Any]:
        if self._read_only_tables is not None and "telemetry" not in self._read_only_tables:
            return {}
        conn = self._connect()
        try:
            rows = conn.execute(
                """
                SELECT role,
                       COUNT(*) AS total,
                       SUM(succeeded) AS passed,
                       SUM(scope_violated) AS scope_violations,
                       SUM(tool_degraded) AS tool_degraded,
                       AVG(duration_s) AS avg_duration_s
                FROM telemetry
                WHERE agent_id = ?
                GROUP BY role
                """,
                (agent_id,),
            ).fetchall()
            out: dict[str, Any] = {}
            for r in rows:
                out[r["role"]] = {
                    "passed": int(r["passed"] or 0),
                    "total": int(r["total"] or 0),
                    "scope_violations": int(r["scope_violations"] or 0),
                    "tool_degraded": int(r["tool_degraded"] or 0),
                    "avg_duration_s": round(float(r["avg_duration_s"] or 0.0), 1),
                }
            return out
        finally:
            conn.close()

    # ── M2: Dependencies, Baselines, Integration Log, Cleanup Queue ─────────

    @staticmethod
    def _parse_dependency_ids(raw: object) -> list[str] | None:
        return parse_task_dependency_ids({"depends_on_json": raw})[0]

    @staticmethod
    def _row_is_write(row: sqlite3.Row) -> bool:
        access = str(row["access"] or "").strip().lower() if "access" in row.keys() else ""
        if access == AccessMode.WRITE.value:
            return True
        if access == AccessMode.READ_ONLY.value:
            return False
        brief = _brief_from_json(row["brief_json"])
        return brief is not None and brief.access == AccessMode.WRITE

    @staticmethod
    def _unmet_dependencies_in_tx(conn: sqlite3.Connection, task_id: str) -> list[str]:
        rows = conn.execute(
            """SELECT task_id, run_id, access, brief_json, integrated, state, depends_on_json FROM tasks
               WHERE run_id = (SELECT run_id FROM tasks WHERE task_id = ?)""", (task_id,),
        )
        by_id = {row["task_id"]: dict(row) for row in rows}
        if task_id in by_id:
            for job in conn.execute(_UNRESOLVED_JOB_TASKS, (by_id[task_id]["run_id"],)):
                by_id[job["tid"]]["integrated"] = 0
        unmet = unmet_transitive_dependencies(by_id, task_id)
        # For an unresolved parent distinguish a foreign task from a missing one
        # using the primary key, without loading other runs' task graphs.
        foreign_parents = {}
        for parent in unmet:
            if parent not in by_id and not parent.startswith("<"):
                foreign = conn.execute("SELECT run_id FROM tasks WHERE task_id = ?", (parent,)).fetchone()
                if foreign is not None:
                    foreign_parents[parent] = dict(foreign)
        return unmet_transitive_dependencies(by_id | foreign_parents, task_id) if foreign_parents else unmet

    def get_unmet_dependencies(self, task_id: str) -> list[str]:
        """Return prerequisite task_ids that are missing, not accepted, or (write tasks) not yet integrated.

        The walk is over ALL transitive ancestors (not just direct `depends_on`) within the same run:
        reopening `A` in `A -> B -> C` via `continue` keeps `C` blocked until `A` is accepted and
        integrated again, even though the intermediate `B` is still accepted.
        """
        with self._tx() as conn:
            return self._unmet_dependencies_in_tx(conn, task_id)

    @staticmethod
    def _expand_dependency_ids_in_tx(
        conn: sqlite3.Connection, run_id: str, dep_ids: list[str]
    ) -> list[str]:
        all_rows = conn.execute(
            "SELECT task_id, depends_on_json FROM tasks WHERE run_id = ?",
            (run_id,),
        ).fetchall()
        parents: dict[str, list[str]] = {
            str(r["task_id"]): Ledger._parse_dependency_ids(r["depends_on_json"]) or []
            for r in all_rows
        }
        pending: list[str] = [dep_id for dep_id in dep_ids if isinstance(dep_id, str) and dep_id]
        visited: set[str] = set()
        all_ids: list[str] = []
        for dep_id in pending:
            if dep_id in visited:
                continue
            visited.add(dep_id)
            all_ids.append(dep_id)
            for ancestor in parents.get(dep_id, ()):
                if ancestor not in visited:
                    pending.append(ancestor)
        return all_ids

    @staticmethod
    def _latest_integrated_commit_in_tx(
        conn: sqlite3.Connection, run_id: str, dep_ids: list[str]
    ) -> str | None:
        """Latest `integration_commit` among direct and transitive dependencies inside an open tx."""
        if dep_ids:
            all_ids = Ledger._expand_dependency_ids_in_tx(conn, run_id, dep_ids)
            if not all_ids:
                return None
            placeholders = ",".join("?" for _ in all_ids)
            row = conn.execute(
                f"""
                SELECT il.commit_sha FROM integration_log il
                WHERE il.run_id = ? AND il.status = 'merged' AND il.commit_sha IS NOT NULL
                  AND il.task_id IN ({placeholders})
                ORDER BY il.seq DESC LIMIT 1
                """,
                (run_id, *all_ids),
            ).fetchone()
            if row and row["commit_sha"]:
                return str(row["commit_sha"])
            row = conn.execute(
                f"""
                SELECT integration_commit FROM tasks
                WHERE run_id = ? AND integrated = 1 AND integration_commit IS NOT NULL
                  AND task_id IN ({placeholders})
                ORDER BY updated_at DESC LIMIT 1
                """,
                (run_id, *all_ids),
            ).fetchone()
            return str(row["integration_commit"]) if row and row["integration_commit"] else None
        row = conn.execute(
            """
            SELECT commit_sha FROM integration_log
            WHERE run_id = ? AND status = 'merged' AND commit_sha IS NOT NULL
            ORDER BY seq DESC LIMIT 1
            """,
            (run_id,),
        ).fetchone()
        return str(row["commit_sha"]) if row and row["commit_sha"] else None

    def get_latest_integrated_commit(self, run_id: str, dep_ids: list[str]) -> str | None:
        """Latest `integration_commit` among direct and transitive dependencies (fallback: newest merged commit)."""
        conn = self._connect()
        try:
            return self._latest_integrated_commit_in_tx(conn, run_id, dep_ids)
        finally:
            conn.close()

    def set_run_integration_info(
        self,
        run_id: str,
        *,
        branch: str | None = None,
        worktree: str | None = None,
    ) -> None:
        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            updated = conn.execute(
                """
                UPDATE runs
                SET integration_branch = COALESCE(?, integration_branch),
                    integration_worktree = COALESCE(?, integration_worktree),
                    updated_at = ?
                WHERE run_id = ?
                """,
                (branch, worktree, now, run_id),
            )
            if updated.rowcount:
                self._record_context_change(
                    conn, run_id=run_id, entity_kind="run", entity_id=run_id,
                    change_kind="run_integration_info", created_at=now,
                )

    def set_run_applied(self, run_id: str, *, applied_state: str, rollback_ref: str | None = None) -> None:
        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            updated = conn.execute(
                """
                UPDATE runs
                SET applied_state = ?,
                    rollback_ref = COALESCE(?, rollback_ref),
                    updated_at = ?
                WHERE run_id = ?
                """,
                (applied_state, rollback_ref, now, run_id),
            )
            if updated.rowcount:
                self._record_context_change(
                    conn, run_id=run_id, entity_kind="run", entity_id=run_id, change_kind="run_applied", created_at=now,
                )
            if applied_state == "applied":
                conn.execute("DELETE FROM scope_leases WHERE run_id = ?", (run_id,))

    def mark_task_integrated(
        self,
        *,
        run_id: str,
        task_id: str,
        status: str,
        commit_sha: str | None = None,
        conflict_pack_ref: str | None = None,
        detail: str = "",
    ) -> None:
        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            if job := self._integration_job:
                self._check_job(conn, job)
                if job["state"] != "merging" or json.loads(job["batch_json"])["task_id"] != task_id:
                    raise ConflictError("integration_batch_changed")
            seq = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM integration_log WHERE run_id = ?", (run_id,)
            ).fetchone()[0]
            conn.execute(
                """
                INSERT INTO integration_log(run_id, task_id, seq, status, commit_sha, conflict_pack_ref, detail, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (run_id, task_id, seq, status, commit_sha, conflict_pack_ref, detail, now),
            )
            if status == "merged":
                conn.execute("DELETE FROM pending_merge WHERE run_id=? AND task_id=?", (run_id, task_id))
                conn.execute(
                    """
                    UPDATE tasks
                    SET integrated = 1, integration_commit = ?, integrated_attempt = attempt, updated_at = ?
                    WHERE task_id = ? AND run_id = ?
                    """,
                    (commit_sha, now, task_id, run_id),
                )
                task = conn.execute("SELECT revision, attempt FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
                if task is not None:
                    self._record_context_change(
                        conn, run_id=run_id, entity_kind="task", entity_id=task_id, revision=task["revision"],
                        attempt=task["attempt"], change_kind="task_integrated", created_at=now,
                    )

    def integrated_read_generation(self, run_id: str, deps: list[str]) -> int | None:
        """Return the current merged generation only for readers of a transitive integrated write."""
        if not deps:
            return None
        with self._tx() as conn:
            ancestors = self._transitive_dependency_ancestors(conn, run_id, deps)
            for tid in ancestors:
                row = conn.execute("SELECT * FROM tasks WHERE task_id = ? AND run_id = ?", (tid, run_id)).fetchone()
                if row and row["integrated"] and self._row_is_write(row):
                    return self._merged_seq(conn, run_id)
            return None

    @staticmethod
    def _merged_seq(conn: sqlite3.Connection, run_id: str) -> int:
        return int(conn.execute(
            "SELECT COALESCE(MAX(seq), 0) FROM integration_log WHERE run_id = ? AND status = 'merged'", (run_id,),
        ).fetchone()[0])

    def list_integrations(self, run_id: str) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT * FROM integration_log WHERE run_id = ? ORDER BY seq ASC", (run_id,)
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def bump_integration_verify_gen(self, run_id: str) -> int:
        """Atomically increment and return the run's integration-verification generation."""
        with self._tx(immediate=True) as conn:
            if job := self._integration_job:
                self._check_job(conn, job)
                conn.execute("UPDATE integration_jobs SET verify_gen=verify_gen+1 WHERE job_id=?", (job["job_id"],))
            cur = conn.execute(
                """
                UPDATE runs
                SET integration_verify_gen = COALESCE(integration_verify_gen, 0) + 1, updated_at = ?
                WHERE run_id = ?
                """,
                (utc_now_iso(), run_id),
            )
            if cur.rowcount == 0:
                raise KeyError(f"Run '{run_id}' not found")
            row = conn.execute(
                "SELECT integration_verify_gen FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if row is None:
                raise KeyError(f"Run '{run_id}' not found")
            return int(row["integration_verify_gen"] or 0)

    def get_integration_verify_gen(self, run_id: str) -> int:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT integration_verify_gen FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            raise KeyError(f"Run '{run_id}' not found")
        return int(row["integration_verify_gen"] or 0)

    @staticmethod
    def _validate_verification_level(verification_level: str) -> str:
        if verification_level not in ("full", "incremental"):
            raise ValueError(
                f"Invalid verification_level {verification_level!r}; expected 'full' or 'incremental'."
            )
        return verification_level

    def record_integration_verification(
        self, run_id: str, *, integration_state_id: str, spec_digest: str, passed: bool,
        checks: list[dict[str, Any]], detail: str = "", verification_level: str = "full",
        expected_gen: int | None = None,
        observations: Sequence[dict[str, Any]] | None = None,
    ) -> bool:
        """Upsert one verification proof.

        With `expected_gen`, the write is a compare-and-swap against `runs.integration_verify_gen`:
        a stale generation returns `False` without touching the proof row.
        """
        level = self._validate_verification_level(verification_level)
        if observations and expected_gen is None:
            expected_gen = observations[0].get("verify_gen")
            if expected_gen is None:
                raise ValueError("Observations require a verification generation")
        with self._tx(immediate=True) as conn:
            if job := self._integration_job:
                self._check_job(conn, job)
                if job["state"] != "verifying" or integration_state_id != json.loads(job["batch_json"])["post_tip"]:
                    raise ConflictError("integration_state_changed")
            if expected_gen is not None:
                run_row = conn.execute(
                    "SELECT integration_verify_gen FROM runs WHERE run_id = ?", (run_id,)
                ).fetchone()
                if run_row is None or int(run_row["integration_verify_gen"] or 0) != int(expected_gen):
                    return False
            conn.execute(
                """INSERT INTO integration_verifications
                       (run_id, integration_state_id, spec_digest, passed, checks_json, detail, created_at,
                        verification_level)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(run_id, integration_state_id, spec_digest, verification_level)
                   DO UPDATE SET passed=excluded.passed, checks_json=excluded.checks_json,
                                 detail=excluded.detail, created_at=excluded.created_at""",
                (run_id, integration_state_id, spec_digest, passed, json.dumps(checks), detail,
                 utc_now_iso(), level),
            )
            identity = dict(run_id=run_id, state_id=integration_state_id, spec_digest=spec_digest, verify_gen=expected_gen)
            for observation in observations or ():
                record = IntegrationObservationRecord.model_validate({**identity, **observation})
                if any(getattr(record, key) != value for key, value in identity.items()):
                    raise ConflictError("Observation belongs to a different verification")
                conn.execute(
                    """INSERT INTO integration_observations
                       (run_id,state_id,spec_digest,verify_gen,logical_id,execution_id,binding_json,result_json,evidence_digest)
                       VALUES (:run_id,:state_id,:spec_digest,:verify_gen,:logical_id,:execution_id,:binding_json,:result_json,:evidence_digest)""",
                    record.model_dump(),
                )
            if job and passed:
                conn.execute("UPDATE integration_jobs SET batch_json=json_set(batch_json,'$.verified_fence',fence) WHERE job_id=?", (job["job_id"],))
            return True

    def list_integration_observations(
        self, run_id: str, *, state_id: str, spec_digest: str, verify_gen: int,
    ) -> list[dict[str, Any]]:
        with self._tx() as conn:
            rows = conn.execute(
                """SELECT * FROM integration_observations WHERE run_id=? AND state_id=? AND spec_digest=?
                   AND verify_gen=? ORDER BY logical_id""", (run_id, state_id, spec_digest, verify_gen),
            )
            return [dict(row) for row in rows]

    def get_integration_observation(
        self, run_id: str, *, state_id: str, spec_digest: str, verify_gen: int, logical_id: str,
    ) -> dict[str, Any] | None:
        with self._tx() as conn:
            row = conn.execute(
                """SELECT * FROM integration_observations WHERE run_id=? AND state_id=? AND spec_digest=?
                   AND verify_gen=? AND logical_id=?""", (run_id, state_id, spec_digest, verify_gen, logical_id),
            ).fetchone()
            return dict(row) if row else None

    def record_selfcheck_receipt(self, receipt: SelfCheckReceipt) -> None:
        """Append a host receipt. A sequence number cannot replace earlier evidence."""
        receipt = SelfCheckReceipt.model_validate(receipt)
        with self._tx(immediate=True) as conn:
            conn.execute(
                """INSERT INTO selfcheck_receipts
                   (task_id, attempt, seq, fence, input_digest, binding_sha256, candidate_fingerprint,
                    receipt_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (receipt.task_id, receipt.attempt, receipt.seq, receipt.fence, receipt.input_digest,
                 receipt.binding_sha256, receipt.candidate_fingerprint, receipt.model_dump_json(), utc_now_iso()),
            )

    def get_latest_selfcheck_receipt(self, task_id: str, attempt: int) -> SelfCheckReceipt | None:
        with self._tx() as conn:
            row = conn.execute(
                """SELECT receipt_json FROM selfcheck_receipts
                   WHERE task_id=? AND attempt=? ORDER BY seq DESC LIMIT 1""", (task_id, attempt),
            ).fetchone()
            return SelfCheckReceipt.model_validate_json(row["receipt_json"]) if row else None

    def list_selfcheck_receipts(self, task_id: str, attempt: int | None = None) -> list[SelfCheckReceipt]:
        query = "SELECT receipt_json FROM selfcheck_receipts WHERE task_id=?"
        params: list[str | int] = [task_id]
        if attempt is not None:
            query += " AND attempt=?"
            params.append(attempt)
        with self._tx() as conn:
            rows = conn.execute(query + " ORDER BY attempt, seq", params)
            return [SelfCheckReceipt.model_validate_json(row["receipt_json"]) for row in rows]

    def save_review_plan(self, run_id: str, state_id: str, spec_digest: str, manifest: dict[str, Any],
                         shards: list[list[str]], cross_domain_shard: dict[str, Any]) -> str:
        data = (run_id, state_id, spec_digest, *(json.dumps(v, sort_keys=True)
                                                for v in (manifest, shards, cross_domain_shard)))
        plan_id = hashlib.sha256(json.dumps(data).encode()).hexdigest()
        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            conn.execute("""INSERT INTO review_plans(plan_id,run_id,state_id,spec_digest,manifest_json,
                         shards_json,cross_domain_shard_json,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?)
                         ON CONFLICT(plan_id) DO NOTHING""", (plan_id, *data, now, now))
        return plan_id

    def get_review_plan(self, run_id: str, plan_id: str) -> dict[str, Any]:
        with self._tx() as conn:
            row = conn.execute("SELECT * FROM review_plans WHERE run_id=? AND plan_id=?", (run_id, plan_id)).fetchone()
            if row is None:
                raise KeyError(plan_id)
            return dict(row)

    def delete_review_plan(self, run_id: str, plan_id: str) -> bool:
        with self._tx(immediate=True) as conn:
            return bool(conn.execute("DELETE FROM review_plans WHERE run_id=? AND plan_id=?",
                                     (run_id, plan_id)).rowcount)

    def advance_review_plan(self, run_id: str, plan_id: str, start: int, end: int) -> None:
        # Replaying a delivered page is safe, skipping an undelivered range is not.
        with self._tx(immediate=True) as conn:
            if not conn.execute(
                """UPDATE review_plans SET cursor_idx=max(cursor_idx,?),updated_at=? WHERE run_id=? AND plan_id=?
                   AND cursor_idx>=? AND ? BETWEEN 0 AND ? AND ?<=json_array_length(shards_json)""",
                (end, utc_now_iso(), run_id, plan_id, start, start, end, end),
            ).rowcount:
                raise ValueError("Invalid review plan cursor")

    def list_review_findings(self, run_id: str) -> list[dict[str, Any]]:
        with self._tx() as conn:
            return [dict(row) for row in conn.execute(
                "SELECT * FROM review_findings WHERE run_id=? ORDER BY round_index,created_at,finding_id", (run_id,))]

    def delete_review_finding(self, run_id: str, finding_id: str) -> bool:
        with self._tx(immediate=True) as conn:
            return bool(conn.execute("""DELETE FROM review_findings WHERE run_id=? AND finding_id=?
                                     AND status IN ('resolved','adjudicated')""", (run_id, finding_id)).rowcount)

    def transition_review_finding(self, run_id: str, finding_id: str, status: str) -> None:
        previous = {"confirmed": "open", "fixing": "confirmed", "fixed_pending_verification": "fixing",
                    "resolved": "fixed_pending_verification"}
        # Adjudication is reserved for the existing authorized decision transaction.
        with self._tx(immediate=True) as conn:
            if not conn.execute(
                "UPDATE review_findings SET status=?,updated_at=? WHERE run_id=? AND finding_id=? AND status=?",
                (status, utc_now_iso(), run_id, finding_id, previous.get(status)),
            ).rowcount:
                raise ValueError("Invalid review finding transition")

    def save_review_replay_cursor(
        self, task_id: str, attempt: int, binding_sha256: str, pending: Sequence[str],
        completed: Sequence[str | Mapping[str, Any]],
    ) -> None:
        """Replace the entire checkpoint atomically, including all remaining batches."""
        with self._tx(immediate=True) as conn:
            conn.execute(
                """INSERT INTO review_replay_cursors
                   (task_id, attempt, binding_sha256, pending_json, completed_json, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?)
                   ON CONFLICT(task_id, attempt) DO UPDATE SET
                   binding_sha256=excluded.binding_sha256, pending_json=excluded.pending_json,
                   completed_json=excluded.completed_json, updated_at=excluded.updated_at""",
                (task_id, attempt, binding_sha256, json.dumps(list(pending)), json.dumps(list(completed)), utc_now_iso()),
            )

    def get_review_replay_cursor(self, task_id: str, attempt: int) -> dict[str, Any] | None:
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM review_replay_cursors WHERE task_id=? AND attempt=?", (task_id, attempt),
            ).fetchone()
            if row is None:
                return None
            return {**row, "pending": json.loads(row["pending_json"]), "completed": json.loads(row["completed_json"])}

    def get_integration_verification(
        self, run_id: str, *, integration_state_id: str, spec_digest: str,
        verification_level: str = "full",
    ) -> dict[str, Any] | None:
        level = self._validate_verification_level(verification_level)
        with self._tx() as conn:
            if conn.execute(_UNRESOLVED_JOB_TASKS, (run_id,)).fetchone():
                return None
            row = conn.execute(
                "SELECT * FROM integration_verifications WHERE run_id = ? AND integration_state_id = ? "
                "AND spec_digest = ? AND verification_level = ?",
                (run_id, integration_state_id, spec_digest, level),
            ).fetchone()
            return dict(row) if row else None

    def list_integration_verifications(self, run_id: str) -> list[dict[str, Any]]:
        with self._tx() as conn:
            rows = conn.execute("SELECT * FROM integration_verifications WHERE run_id = ? ORDER BY id", (run_id,))
            return [dict(row) for row in rows]

    def record_finding_pattern(
        self, project_root: str | Path, *, pattern_key: str, event_key: str, category: str = "",
        severity: str = "medium", summary: str = "", suggested_check: str = "", run_id: str = "",
    ) -> dict[str, Any]:
        root = normalize_project_root(project_root)
        with self._tx(immediate=True) as conn:
            now = utc_now_iso()
            _record_finding_pattern_in_tx(
                conn,
                norm_project_root=root,
                pattern_key=pattern_key,
                event_key=event_key,
                category=category,
                severity=severity,
                summary=summary,
                suggested_check=suggested_check,
                run_id=run_id,
                now=now,
            )
            row = conn.execute("SELECT * FROM finding_patterns WHERE norm_project_root = ? AND pattern_key = ?",
                               (root, pattern_key)).fetchone()
            return dict(row)

    def list_finding_patterns(self, project_root: str | Path, *, min_occurrences: int = 1) -> list[dict[str, Any]]:
        root = normalize_project_root(project_root)
        with self._tx() as conn:
            rows = conn.execute(
                """SELECT * FROM finding_patterns WHERE norm_project_root = ? AND occurrences >= ?
                   ORDER BY occurrences DESC, pattern_key""", (root, min_occurrences),
            )
            return [dict(row) for row in rows]

    def record_finding_adjudication(
        self,
        run_id: str,
        *,
        finding_key: str,
        disposition: str,
        rationale: str,
        severity: str = "medium",
        decided_by: str = "user",
    ) -> dict[str, Any]:
        key = finding_key.strip()
        if not key:
            raise ValueError("finding_key must not be empty")
        clean_rationale = rationale.strip()
        if not clean_rationale:
            raise ValueError("rationale must not be empty")
        clean_disposition = disposition.strip().casefold()
        if clean_disposition not in _ADJUDICATION_DISPOSITIONS:
            allowed = ", ".join(sorted(_ADJUDICATION_DISPOSITIONS))
            raise ValueError(f"disposition must be one of: {allowed}")
        clean_severity = severity.strip().casefold()
        if clean_severity not in _ADJUDICATION_SEVERITIES:
            allowed = ", ".join(_ADJUDICATION_SEVERITIES)
            raise ValueError(f"severity must be one of: {allowed}")

        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            if decided_by.strip().casefold() != "user" and conn.execute(
                "SELECT 1 FROM review_findings WHERE run_id=? AND finding_id=?", (run_id, key)
            ).fetchone():
                raise ValueError("Review finding adjudication requires user authorization")
            run = conn.execute("SELECT 1 FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if run is None:
                raise KeyError(f"Run '{run_id}' not found")
            conn.execute(
                """
                INSERT INTO finding_adjudications(
                    run_id, finding_key, severity, disposition, rationale, decided_by, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id, finding_key) DO UPDATE SET
                    severity = excluded.severity,
                    disposition = excluded.disposition,
                    rationale = excluded.rationale,
                    decided_by = excluded.decided_by,
                    created_at = excluded.created_at
                """,
                (run_id, key, clean_severity, clean_disposition, clean_rationale, decided_by, now),
            )
            if decided_by.strip().casefold() == "user":
                conn.execute("""UPDATE review_findings SET status='adjudicated',adjudication_reason=?,updated_at=?
                             WHERE run_id=? AND finding_id=? AND status!='resolved'""",
                             (clean_rationale, now, run_id, key))
            conn.execute("UPDATE runs SET updated_at = ? WHERE run_id = ?", (now, run_id))
            row = conn.execute(
                "SELECT * FROM finding_adjudications WHERE run_id = ? AND finding_key = ?",
                (run_id, key),
            ).fetchone()
            assert row is not None
            return dict(row)

    def list_finding_adjudications(self, run_id: str) -> list[dict[str, Any]]:
        with self._tx() as conn:
            rows = conn.execute(
                "SELECT * FROM finding_adjudications WHERE run_id = ? ORDER BY finding_key ASC",
                (run_id,),
            ).fetchall()
            return [dict(row) for row in rows]

    def delete_finding_adjudication(self, run_id: str, finding_key: str) -> bool:
        with self._tx(immediate=True) as conn:
            cur = conn.execute(
                "DELETE FROM finding_adjudications WHERE run_id = ? AND finding_key = ?",
                (run_id, finding_key.strip()),
            )
            conn.execute("""UPDATE review_findings SET status='open',adjudication_reason='',updated_at=?
                         WHERE run_id=? AND finding_id=? AND status='adjudicated'""",
                         (utc_now_iso(), run_id, finding_key.strip()))
            return cur.rowcount > 0

    def record_apply_override(self, run_id: str, *, reason: str, detail: str = "") -> None:
        with self._tx(immediate=True) as conn:
            now = utc_now_iso()
            updated = conn.execute("UPDATE runs SET apply_override_reason = ?, updated_at = ? WHERE run_id = ?",
                                   (reason, now, run_id))
            if not updated.rowcount:
                raise KeyError(f"Run '{run_id}' not found")
            conn.execute(
                """INSERT INTO integration_log(run_id, task_id, seq, status, detail, created_at)
                   SELECT ?, '', COALESCE(MAX(seq), 0)+1, 'apply_override', ?, ? FROM integration_log WHERE run_id = ?""",
                (run_id, "\n".join(filter(None, (reason, detail))), now, run_id),
            )

    def save_baseline(
        self,
        *,
        repo_hash: str,
        base_commit: str,
        check_id: str,
        exit_code: int,
        failed_cases: list[str],
        excerpt: str = "",
    ) -> None:
        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            conn.execute(
                """
                INSERT INTO baselines(repo_hash, base_commit, check_id, exit_code, failed_cases_json, excerpt, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(repo_hash, base_commit, check_id) DO UPDATE SET
                    exit_code = excluded.exit_code,
                    failed_cases_json = excluded.failed_cases_json,
                    excerpt = excluded.excerpt,
                    created_at = excluded.created_at
                """,
                (repo_hash, base_commit, check_id, exit_code, json.dumps(failed_cases), excerpt, now),
            )

    def get_baseline(self, *, repo_hash: str, base_commit: str, check_id: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT * FROM baselines WHERE repo_hash = ? AND base_commit = ? AND check_id = ?",
                (repo_hash, base_commit, check_id),
            ).fetchone()
            if not row:
                return None
            d = dict(row)
            d["failed_cases"] = json.loads(d.get("failed_cases_json") or "[]")
            return d
        finally:
            conn.close()

    def enqueue_cleanup(self, path: str, mode: str, reason: str = "") -> None:
        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            conn.execute(
                """
                INSERT INTO cleanup_queue(path, mode, reason, retries, next_retry_at)
                VALUES (?, ?, ?, 0, ?)
                ON CONFLICT(path) DO UPDATE SET reason = excluded.reason, next_retry_at = excluded.next_retry_at
                """,
                (path, mode, reason[:300], now),
            )

    def list_cleanup_queue(self) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute("SELECT * FROM cleanup_queue ORDER BY id ASC").fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def remove_cleanup_item(self, item_id: int) -> None:
        with self._tx(immediate=True) as conn:
            conn.execute("DELETE FROM cleanup_queue WHERE id = ?", (item_id,))

    def bump_cleanup_retry(self, item_id: int) -> None:
        next_at = (_now() + timedelta(minutes=5)).isoformat()
        with self._tx(immediate=True) as conn:
            conn.execute(
                "UPDATE cleanup_queue SET retries = retries + 1, next_retry_at = ? WHERE id = ?",
                (next_at, item_id),
            )

    @staticmethod
    def _issue_native_grant(
        conn: sqlite3.Connection, task: sqlite3.Row, purpose: str, ttl_s: int,
    ) -> dict[str, Any]:
        token = secrets.token_urlsafe(32)
        attempt = task["attempt"] + (purpose == "prepare")
        now = _now()
        conn.execute(
            """INSERT INTO native_dispatch_grants(token_sha256, run_id, task_id, agent_id, purpose,
                   target_attempt, expected_revision, issued_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (hashlib.sha256(token.encode()).hexdigest(), task["run_id"], task["task_id"], task["agent_id"],
             purpose, attempt, task["revision"], _iso(now), _iso(now + timedelta(seconds=ttl_s))),
        )
        return {"lease_token": token, "expected_attempt": attempt, "expected_revision": task["revision"]}

    @staticmethod
    def _native_grant(
        conn: sqlite3.Connection, task: sqlite3.Row, lease_token: str | None,
        expected_attempt: int | None, expected_revision: int | None, payload_sha256: str | None,
    ) -> sqlite3.Row:
        if not lease_token:
            if task["state"] not in (TaskState.PREPARED.value, TaskState.RUNNING.value):
                raise ConflictError(f"Cannot submit or ack native task in terminal state '{task['state']}'")
            raise ConflictError(
                "missing_native_dispatch_grant: pass the lease_token (and expected_attempt/expected_revision) "
                "from oh_bros_prepare / oh_bros_decide / oh_bros_native_ack, or re-dispatch the task."
            )
        grant = conn.execute(
            "SELECT * FROM native_dispatch_grants WHERE token_sha256 = ? AND run_id = ? AND task_id = ?",
            (hashlib.sha256(lease_token.encode("utf-8", "surrogatepass")).hexdigest(), task["run_id"], task["task_id"]),
        ).fetchone()
        if (grant is None or grant["invalidated_at"]
                or (expected_attempt is not None and expected_attempt != grant["target_attempt"])
                or (expected_revision is not None and expected_revision != grant["expected_revision"])):
            raise ConflictError("stale_native_dispatch_grant: dispatch identity does not match")
        if grant["consumed_at"]:
            if payload_sha256 is not None and grant["consumed_response_json"] is not None:
                if payload_sha256 != grant["consumed_payload_sha256"]:
                    raise ConflictError("native_grant_payload_mismatch: dispatch already completed with another payload")
                return grant
            raise ConflictError("stale_native_dispatch_grant: dispatch already consumed")
        prepared = task["state"] == TaskState.PREPARED.value
        expires = _parse_iso(grant["expires_at"])
        if (expires is None or expires <= _now() or grant["agent_id"] != task["agent_id"]
                or not (prepared or task["state"] == TaskState.RUNNING.value)
                or grant["purpose"] != ("prepare" if prepared else "running")
                or grant["target_attempt"] != task["attempt"] + prepared
                or grant["expected_revision"] != task["revision"]):
            raise ConflictError("stale_native_dispatch_grant: dispatch expired or task changed")
        return grant

    def check_native_dispatch(
        self, run_id: str, task_id: str, *, lease_token: str | None, expected_attempt: int | None,
        expected_revision: int | None, payload_sha256: str | None = None,
    ) -> dict[str, Any] | None:
        """Preflight before filesystem work. The mutating transaction repeats the same check."""
        with self._tx() as conn:
            task = conn.execute("SELECT * FROM tasks WHERE run_id = ? AND task_id = ?", (run_id, task_id)).fetchone()
            if task is None:
                raise KeyError(f"Task '{task_id}' not found in run '{run_id}'")
            grant = self._native_grant(conn, task, lease_token, expected_attempt, expected_revision, payload_sha256)
            if grant["consumed_at"]:
                return dict(json.loads(grant["consumed_response_json"]), idempotent_replay=True)
            return None

    def ack_native_task(
        self, run_id: str, task_id: str, *, pid: int | None = None, lease_ttl_s: int | None = None,
        grant_ttl_s: int | None = None,
        max_parallel_writers: int | None = None, expected_integration_seq: int | None = None,
        expected_attempt: int | None = None, expected_revision: int | None = None, lease_token: str | None = None,
    ) -> dict[str, Any]:
        # Reaping must survive a refused ack, including a heartbeat for a reaped attempt.
        self.recover_zombie_tasks()
        with self._tx(immediate=True) as conn:
            now = _now()
            task = conn.execute(
                """SELECT t.*, r.status AS run_status FROM tasks t JOIN runs r ON r.run_id = t.run_id
                   WHERE t.task_id = ? AND t.run_id = ?""", (task_id, run_id),
            ).fetchone()
            if task is None:
                raise KeyError(f"Task '{task_id}' not found in run '{run_id}'")
            if not task["agent_id"].startswith("native:") or task["run_status"] == "cancelled":
                raise ConflictError("ack requires a native task in an active run")
            grant = self._native_grant(conn, task, lease_token, expected_attempt, expected_revision, None)
            if expected_integration_seq is not None and expected_integration_seq != self._merged_seq(conn, run_id):
                raise ConflictError("stale_readonly_view: integration advanced during ack; re-prepare the task")
            brief = _brief_from_json(task["brief_json"])
            default_ttl = max((brief.timeout_s if brief else 900) * 2, 3600)
            effective_lease_ttl = lease_ttl_s if lease_ttl_s is not None else default_ttl
            # A short worker lease alone must not shorten the dispatch credential.
            effective_grant_ttl = grant_ttl_s if grant_ttl_s is not None else max(effective_lease_ttl, default_ttl)
            if task["state"] == TaskState.RUNNING.value:
                refreshed = conn.execute(
                    "UPDATE leases SET heartbeat_at = ?, expires_at = ? WHERE slot_id = ?",
                    (_iso(now), _iso(now + timedelta(seconds=effective_lease_ttl)), f"native-{task_id}-{task['attempt']}"),
                )
                if not refreshed.rowcount:
                    raise ConflictError("native lease is no longer active for this attempt")
                conn.execute("UPDATE native_dispatch_grants SET expires_at = ? WHERE token_sha256 = ?",
                             (_iso(now + timedelta(seconds=effective_grant_ttl)), grant["token_sha256"]))
                credentials = {"lease_token": lease_token, "expected_attempt": task["attempt"],
                               "expected_revision": task["revision"]}
            elif task["state"] == TaskState.PREPARED.value:
                unmet = self._unmet_dependencies_in_tx(conn, task_id)
                if unmet:
                    raise ConflictError(
                        f"Task '{task_id}' has unmet dependencies: {unmet}"
                    )
                if self._writer_cap_reached(conn, task, max_parallel_writers):
                    raise ConflictError("writer_cap_reached")
                self._insert_claim(
                    conn, task, account_key=task["agent_id"], pid=os.getpid() if pid is None else pid,
                    now_dt=now, lease_ttl_s=effective_lease_ttl, slot_prefix="native",
                )
                # An ack cannot certify delivery of changes made after preparation.
                conn.execute(
                    """UPDATE tasks SET intent_stale = 0, intent_stale_stopping = 0 WHERE task_id = ?
                       AND last_intent_revision >= (SELECT intent_revision FROM runs WHERE run_id = ?)""",
                    (task_id, run_id),
                )
                conn.execute("UPDATE native_dispatch_grants SET consumed_at = ? WHERE token_sha256 = ?",
                             (_iso(now), grant["token_sha256"]))
            else:
                raise ConflictError(f"Cannot ack native task in state '{task['state']}'")
            row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if task["state"] == TaskState.PREPARED.value:
                credentials = self._issue_native_grant(conn, row, "running", effective_grant_ttl)
            return {**dict(row), **credentials}

    def release_native_ack_claim(self, run_id: str, task_id: str, claimed: dict[str, Any]) -> dict[str, Any]:
        """Undo a failed post-ack refresh only while the exact claim still owns the task."""
        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            token_hash = hashlib.sha256(claimed["lease_token"].encode()).hexdigest()
            cur = conn.execute(
                """UPDATE tasks SET state = 'prepared', revision = revision + 1, updated_at = ?
                   WHERE run_id = ? AND task_id = ? AND state = 'running' AND revision = ? AND attempt = ?
                     AND EXISTS (SELECT 1 FROM native_dispatch_grants g WHERE g.token_sha256 = ?
                                 AND g.task_id = tasks.task_id AND g.expected_revision = tasks.revision
                                 AND g.purpose = 'running' AND g.consumed_at IS NULL AND g.invalidated_at IS NULL)""",
                (now, run_id, task_id, claimed["revision"], claimed["attempt"], token_hash),
            )
            if not cur.rowcount:
                return {}
            self._record_task_change(conn, task_id, "native_claim_released", now)
            conn.execute("DELETE FROM leases WHERE task_id = ? AND attempt = ?", (task_id, claimed["attempt"]))
            conn.execute(
                """UPDATE native_dispatch_grants SET invalidated_at = ?
                   WHERE task_id = ? AND consumed_at IS NULL AND invalidated_at IS NULL""", (now, task_id),
            )
            row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            brief = TaskBrief.model_validate_json(row["brief_json"])
            return self._issue_native_grant(conn, row, "prepare", max(brief.timeout_s * 2, 3600))

    def record_native_report_write_error(self, task_id: str, lease_token: str, error: str) -> None:
        """Keep the publication diagnostic in the original completion receipt for retries."""
        with self._tx(immediate=True) as conn:
            conn.execute(
                """UPDATE native_dispatch_grants SET consumed_response_json =
                       json_set(consumed_response_json, '$.report_receipt.report_write_error', ?)
                   WHERE task_id = ? AND token_sha256 = ? AND consumed_response_json IS NOT NULL""",
                (error, task_id, hashlib.sha256(lease_token.encode()).hexdigest()),
            )

    def submit_native_result(
        self,
        result: TaskExecutionResult,
        *,
        expected_upstream_commit: str | None = None,
        expected_integration_seq: int | None = None,
        phase_timings: dict[str, Any] | AttemptPhaseTimings | None = None,
        context_json: str | None = None,
        expected_attempt: int | None = None, expected_revision: int | None = None, lease_token: str | None = None,
        _request_sha256: str | None = None, _report_receipt: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Record a native subagent (`native:research|browser|self`) execution into the unified ledger.

        A direct submission starts an attempt. An acknowledged submission completes its existing attempt.
        """
        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            task = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (result.task_id,)).fetchone()
            if task is None:
                raise KeyError(f"Task '{result.task_id}' not found")
            if str(task["run_id"]) != result.run_id:
                raise KeyError(f"Task '{result.task_id}' not found in run '{result.run_id}'")
            if not lease_token and not str(task["agent_id"]).startswith("native:"):
                raise ConflictError("Only native subagent tasks can use report_submit")
            # Preserve legacy grant digests unless a separate telemetry payload is used.
            extra_context = [context_json] if result.observed.context is None and context_json is not None else []
            payload_sha256 = _request_sha256 or hashlib.sha256(json.dumps(
                [result.model_dump(mode="json", exclude={"completed_at": True, "observed": {
                    field for field in ("rounds_total", "rounds_missing_usage", "missing_fields")
                    if getattr(result.observed, field) is None}}),
                 phase_timings.model_dump(mode="json") if isinstance(phase_timings, AttemptPhaseTimings)
                 else phase_timings, *extra_context], sort_keys=True, separators=(",", ":"),
            ).encode()).hexdigest()
            grant = self._native_grant(conn, task, lease_token, expected_attempt, expected_revision, payload_sha256)
            next_attempt = grant["target_attempt"]
            if result.attempt != next_attempt:
                raise ConflictError("native attempt fencing mismatch")
            if result.observed.agent_id != grant["agent_id"]:
                raise ConflictError("stale_native_dispatch_grant: result agent does not match dispatch")
            if grant["consumed_at"]:
                return dict(json.loads(grant["consumed_response_json"]), idempotent_replay=True)
            if not str(task["agent_id"]).startswith("native:"):
                raise ConflictError("Only native subagent tasks can use report_submit")
            if task["state"] in TERMINAL_TASK_STATES:
                raise ConflictError(
                    f"Task '{result.task_id}' is in terminal state '{task['state']}'; "
                    "a late native result cannot overwrite it."
                )
            if task["state"] not in (TaskState.PREPARED.value, TaskState.RUNNING.value):
                raise ConflictError(
                    f"Task '{result.task_id}' is in state '{task['state']}'; "
                    "report_submit requires a prepared or running native task."
                )
            brief_obj = _brief_from_json(task["brief_json"])
            if (
                brief_obj is not None
                and getattr(brief_obj, "protocol_version", "") == "native_ack_v2"
                and task["state"] == TaskState.PREPARED.value
            ):
                raise ConflictError(
                    "native_ack_required: protocol_version=native_ack_v2 forbids direct submit from prepared; "
                    "call oh_bros_native_ack first."
                )
            run = conn.execute(
                "SELECT status, intent_revision, last_stopping_intent_revision FROM runs WHERE run_id = ?",
                (task["run_id"],),
            ).fetchone()
            if run is not None and run["status"] == "cancelled":
                raise ConflictError(f"Run '{task['run_id']}' was cancelled")
            self._check_pending_writes(conn, task)
            unmet = self._unmet_dependencies_in_tx(conn, result.task_id)
            if unmet:
                raise ConflictError(
                    f"Task '{result.task_id}' has unmet dependencies: {unmet}"
                )
            recorded_base = str(task["base_commit_used"] or "").strip()
            supplied_base = str(expected_upstream_commit or "").strip()
            latest_commit: str | None = None
            dep_ids: list[str] = []
            run_id_str = str(task["run_id"])
            if self._row_is_write(task):
                dep_ids = self._parse_dependency_ids(task["depends_on_json"]) or []
                if dep_ids:
                    latest_commit = self._latest_integrated_commit_in_tx(conn, run_id_str, dep_ids)
                    # Managed `native:self` writers (and any seq-fenced native write submission)
                    # must have a persisted `base_commit_used` once an upstream dependency has an
                    # integrated Git commit; caller-supplied `expected_upstream_commit` cannot
                    # substitute for missing persisted state. Legacy unmanaged `native:*` test
                    # fixtures without `expected_integration_seq` remain exempt.
                    if (
                        latest_commit
                        and not recorded_base
                        and (
                            str(task["agent_id"]) == "native:self"
                            or expected_integration_seq is not None
                        )
                    ):
                        raise ConflictError(
                            "stale_upstream_integration: missing persisted base_commit_used for write task "
                            f"with integrated Git upstream commit ({latest_commit[:12]})"
                        )
            if supplied_base and supplied_base != recorded_base:
                raise ConflictError(
                    f"stale_upstream_integration: expected_upstream_commit ({supplied_base[:12]}) "
                    f"does not match task base_commit_used ({recorded_base[:12] or 'none'})"
                )
            if dep_ids and recorded_base and latest_commit and latest_commit != recorded_base:
                all_dep_ids = self._expand_dependency_ids_in_tx(conn, run_id_str, dep_ids)
                dep_seq: int | None = None
                if all_dep_ids:
                    placeholders = ",".join("?" for _ in all_dep_ids)
                    dep_log_row = conn.execute(
                        f"""
                        SELECT seq, commit_sha FROM integration_log
                        WHERE run_id = ? AND status = 'merged' AND commit_sha IS NOT NULL
                          AND task_id IN ({placeholders})
                        ORDER BY seq DESC LIMIT 1
                        """,
                        (run_id_str, *all_dep_ids),
                    ).fetchone()
                    if dep_log_row and str(dep_log_row["commit_sha"] or "") == latest_commit:
                        dep_seq = int(dep_log_row["seq"])
                run_log_row = (
                    conn.execute(
                        """
                        SELECT seq, commit_sha FROM integration_log
                        WHERE run_id = ? AND status = 'merged' AND commit_sha IS NOT NULL
                        ORDER BY seq DESC LIMIT 1
                        """,
                        (run_id_str,),
                    ).fetchone()
                    if dep_seq is not None
                    else None
                )
                subsumed_by_run_tip = (
                    dep_seq is not None
                    and run_log_row is not None
                    and str(run_log_row["commit_sha"] or "") == recorded_base
                    and int(run_log_row["seq"]) >= dep_seq
                )
                if not subsumed_by_run_tip:
                    raise ConflictError(
                        f"stale_upstream_integration: upstream integrated commit advanced from "
                        f"'{recorded_base[:12]}' to '{latest_commit[:12]}' before result commit"
                    )
            if expected_integration_seq is not None:
                current_seq = self._merged_seq(conn, run_id_str)
                if current_seq != int(expected_integration_seq):
                    raise ConflictError(
                        f"stale_upstream_integration: run integration_log advanced from seq "
                        f"{expected_integration_seq} to {current_seq} before result commit"
                    )
            update: dict[str, Any] = {"attempt": next_attempt}
            if result.digest:
                update["digest"] = re.sub(r"attempt=\d+", f"attempt={next_attempt}", result.digest, count=1)
            # A stopping amendment can predate the ACK or a direct submission from PREPARED.
            stopping_intent_stale = bool(task["intent_stale_stopping"]) or (
                run is not None and int(run["last_stopping_intent_revision"] or 0) > int(task["last_intent_revision"] or 0)
            )
            if stopping_intent_stale and result.state == TaskState.SUCCEEDED:
                note = "Intent revision changed with tighten/supersede during native attempt; review before accepting."
                update["state"] = TaskState.NEEDS_DECISION
                digest = update.get("digest", "").replace("state=succeeded", "state=needs_decision", 1)
                room = TASK_DIGEST_MAX_BYTES - len(note.encode()) - 1
                prefix = digest.encode()[:room].decode(errors="ignore")
                update["digest"] = f"{prefix} {note}".strip()
                update["observed"] = result.observed.model_copy(update={
                    "failure_detail": f"{result.observed.failure_detail or ''} {note}".strip(),
                })
            result_fixed = result.model_copy(update=update)
            stored_brief = _brief_from_json(task["brief_json"])
            author_families = _merge_author_families(
                task["author_families_json"],
                stored_brief.carried_author_families if stored_brief is not None else [],
                result_fixed.observed.author_families,
                result_fixed.observed.family,
                task["family"],
            )
            cur = conn.execute(
                """
                UPDATE tasks
                SET state = ?,
                    attempt = ?,
                    revision = revision + 1,
                    result_json = ?,
                    digest = ?,
                    author_families_json = ?,
                    updated_at = ?
                WHERE task_id = ? AND state = ? AND attempt = ?
                """,
                (
                    result_fixed.state.value,
                    next_attempt,
                    result_fixed.model_dump_json(),
                    result_fixed.digest,
                    json.dumps(author_families),
                    now,
                    result.task_id,
                    task["state"],
                    int(task["attempt"]),
                ),
            )
            if cur.rowcount != 1:
                raise ConflictError(f"Task '{result.task_id}' changed concurrently; retry report_submit.")
            self._record_task_change(conn, result.task_id, f"native_{result_fixed.state.value}", now)
            conn.execute("DELETE FROM leases WHERE task_id = ?", (result.task_id,))
            conn.execute("INSERT OR IGNORE INTO issued_attempts VALUES(?,?)", (result.task_id, next_attempt))
            _upsert_telemetry(conn, _result_telemetry(result_fixed, task["role"], now),
                              authoritative=True, context_json=context_json)
            native_timings: dict[str, Any] | AttemptPhaseTimings
            if phase_timings is not None:
                native_timings = phase_timings
            elif result_fixed.observed.phase_timings:
                native_timings = result_fixed.observed.phase_timings
            else:
                duration = float(result_fixed.observed.duration_s or 0.0)
                native_timings = {"total_s": duration, "agent_exec_s": duration}
            self.record_attempt_phases(
                result_fixed.run_id,
                result_fixed.task_id,
                next_attempt,
                native_timings,
                agent_id=result_fixed.observed.agent_id,
                _conn=conn,
                _now=now,
            )
            if task["role"] == TaskRole.VERIFY_REVIEW.value and result_fixed.state == TaskState.SUCCEEDED:
                _record_review_finding_patterns_in_tx(conn, task_row=task, result=result_fixed, now=now)
            conn.execute("UPDATE runs SET updated_at = ? WHERE run_id = ?", (now, result.run_id))
            row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (result.task_id,)).fetchone()
            receipt = dict(row)
            if _report_receipt is not None:
                report_receipt = {**_report_receipt, "state": result_fixed.state.value}
                if "digest" in report_receipt:
                    report_receipt["digest"] = result_fixed.digest
                receipt["report_receipt"] = report_receipt
            conn.execute(
                """UPDATE native_dispatch_grants SET consumed_at = ?, consumed_payload_sha256 = ?,
                   consumed_response_json = ? WHERE token_sha256 = ?""",
                (now, payload_sha256, json.dumps(receipt), grant["token_sha256"]),
            )
            return receipt

    # ── Usage snapshots and cross-attempt watermarks ───────────────────────

    def record_evidence_delivery(
        self, *, run_id: str, task_id: str, attempt: int, role: str, session_key: str, counter_epoch: int = 0,
        strategy: str, source_digest: str, delivered_mode: str, rel_path: str | None = None,
        start_line: int | None = None, end_line: int | None = None, token_span_start: int | None = None,
        token_span_end: int | None = None, transport_confirmed: bool = False, usage_event_id: int | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> int:
        """Append a host receipt with half-open provider token bounds and sanitized metadata."""
        with self._tx(immediate=True) as conn:
            cursor = conn.execute(
                """INSERT INTO evidence_delivery
                   (run_id,task_id,attempt,role,session_key,counter_epoch,strategy,source_digest,rel_path,
                    start_line,end_line,token_span_start,token_span_end,delivered_mode,transport_confirmed,
                    usage_event_id,metadata_json,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (run_id, task_id, attempt, role, session_key, counter_epoch, strategy, source_digest, rel_path,
                 start_line, end_line, token_span_start, token_span_end, delivered_mode, transport_confirmed is True,
                 usage_event_id, json.dumps(dict(metadata or {}), sort_keys=True), utc_now_iso()),
            )
            assert cursor.lastrowid is not None
            return cursor.lastrowid

    def list_evidence_deliveries(self, run_id: str, *, task_id: str | None = None) -> list[dict[str, Any]]:
        with self._tx() as conn:
            rows = conn.execute("SELECT * FROM evidence_delivery WHERE run_id=? AND (? IS NULL OR task_id=?) ORDER BY id",
                                (run_id, task_id, task_id))
            return [dict(row) for row in rows]

    def record_usage_event_with_watermark(self, event: UsageEvent) -> bool:
        """Return False for a duplicate. Isolated events retain only raw evidence."""
        event = UsageEvent.model_validate(event)
        key = _watermark_key(event)
        with self._tx(immediate=True) as conn:
            mark = conn.execute("SELECT * FROM usage_watermarks WHERE " + _WATERMARK_WHERE, key).fetchone()
            values: dict[str, Any]
            reason: str | None
            try:
                previous = UsageEvent.model_validate_json(mark["raw_json"]) if mark else None
                if previous and (_watermark_key(previous) != key or previous.sequence != mark["sequence"]
                                 or previous.event_id != mark["event_id"]):
                    raise ValueError("watermark identity mismatch")
            except ValueError:
                values, reason = {}, "invalid_watermark"
            else:
                values, reason = _usage_delta(event, previous)
            row = event.model_dump(exclude={*_COUNTERS, "semantics", "new_session"})
            row.update(values, raw_json=event.model_dump_json(), isolation_reason=reason, created_at=utc_now_iso())
            inserted = conn.execute(
                f"INSERT INTO usage_events ({','.join(row)}) VALUES ({','.join('?' for _ in row)}) "
                "ON CONFLICT(source,adapter,session_key,counter_epoch,counter_stream,event_id) DO NOTHING",
                tuple(row.values()),
            )
            if not inserted.rowcount:
                return False
            if reason is None and event.sequence is not None:
                conn.execute(
                    """INSERT INTO usage_watermarks
                       (source,adapter,session_key,counter_epoch,counter_stream,sequence,event_id,raw_json)
                       VALUES (?,?,?,?,?,?,?,?)
                       ON CONFLICT(source,adapter,session_key,counter_epoch,counter_stream) DO UPDATE SET
                       sequence=excluded.sequence,event_id=excluded.event_id,raw_json=excluded.raw_json""",
                    (*key, event.sequence, event.event_id, row["raw_json"]),
                )
            return True

    def list_usage_events(self, run_id: str | None = None, *, lifecycle_id: str | None = None) -> list[dict[str, Any]]:
        filters = {k: v for k, v in (("run_id", run_id), ("lifecycle_id", lifecycle_id)) if v is not None}
        where = " WHERE " + " AND ".join(f"{k}=?" for k in filters) if filters else ""
        with self._tx() as conn:
            rows = conn.execute("SELECT * FROM usage_events" + where + " ORDER BY id", tuple(filters.values()))
            return [dict(row) for row in rows]

    def get_usage_watermark(
        self, source: str, adapter: str, session_key: str, counter_epoch: int = 0, counter_stream: str = "usage",
    ) -> dict[str, Any] | None:
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM usage_watermarks WHERE " + _WATERMARK_WHERE,
                (source, adapter, session_key, counter_epoch, counter_stream),
            ).fetchone()
            return dict(row) if row else None

    # ── v6: Phase timings, per-check runs & upward-only risk ratchet ────────

    def record_attempt_phases(
        self,
        run_id: str,
        task_id: str,
        attempt: int,
        timings: dict[str, Any] | AttemptPhaseTimings,
        *,
        agent_id: str | None = None,
        _conn: sqlite3.Connection | None = None,
        _now: str | None = None,
    ) -> None:
        raw = timings.model_dump() if isinstance(timings, AttemptPhaseTimings) else dict(timings or {})
        if agent_id is None:
            agent_id = str(raw.get("agent_id") or "")
        now = _now or utc_now_iso()
        sec_vals = [float(raw.get(k, 0.0) or 0.0) for k in _PHASE_SECOND_KEYS]
        hit_vals = [1 if raw.get(k) else 0 for k in _PHASE_HIT_KEYS]
        with nullcontext(_conn) if _conn is not None else self._tx(immediate=True) as conn:
            conn.execute(
                """
                INSERT INTO attempt_phases(
                    run_id, task_id, attempt, agent_id,
                    prepare_s, worktree_s, hydrate_s, ttft_s, agent_exec_s,
                    checks_s, replay_s, integration_s, total_s, dead_air_s,
                    process_warm_hit, session_resume_hit, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(task_id, attempt) DO UPDATE SET
                    run_id = excluded.run_id,
                    agent_id = excluded.agent_id,
                    prepare_s = excluded.prepare_s,
                    worktree_s = excluded.worktree_s,
                    hydrate_s = excluded.hydrate_s,
                    ttft_s = excluded.ttft_s,
                    agent_exec_s = excluded.agent_exec_s,
                    checks_s = excluded.checks_s,
                    replay_s = excluded.replay_s,
                    integration_s = excluded.integration_s,
                    total_s = excluded.total_s,
                    dead_air_s = excluded.dead_air_s,
                    process_warm_hit = excluded.process_warm_hit,
                    session_resume_hit = excluded.session_resume_hit,
                    created_at = excluded.created_at
                """,
                (run_id, task_id, int(attempt), agent_id, *sec_vals, *hit_vals, now),
            )

    def get_attempt_phases(self, task_id: str, attempt: int | None = None) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            if attempt is not None:
                rows = conn.execute(
                    "SELECT * FROM attempt_phases WHERE task_id = ? AND attempt = ? ORDER BY attempt ASC, id ASC",
                    (task_id, int(attempt)),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM attempt_phases WHERE task_id = ? ORDER BY attempt ASC, id ASC",
                    (task_id,),
                ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def record_check_runs(
        self,
        run_id: str,
        task_id: str,
        attempt: int,
        checks: list[VerificationCheckResult],
        *,
        cache_hits: dict[str, bool] | None = None,
        _conn: sqlite3.Connection | None = None,
        _now: str | None = None,
    ) -> None:
        if not checks:
            return
        now = _now or utc_now_iso()
        with nullcontext(_conn) if _conn is not None else self._tx(immediate=True) as conn:
            for chk in checks:
                is_cached = bool(cache_hits.get(chk.id)) if cache_hits is not None else False
                conn.execute(
                    """
                    INSERT INTO check_runs(
                        run_id, task_id, attempt, check_id, mode,
                        exit_code, passed, duration_s, cache_hit, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        run_id,
                        task_id,
                        int(attempt),
                        str(chk.id),
                        str(chk.mode or ""),
                        int(chk.exit_code),
                        1 if chk.passed else 0,
                        float(chk.duration_s),
                        1 if is_cached else 0,
                        now,
                    ),
                )

    def get_check_runs(self, task_id: str, attempt: int | None = None) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            if attempt is not None:
                rows = conn.execute(
                    "SELECT * FROM check_runs WHERE task_id = ? AND attempt = ? ORDER BY id ASC",
                    (task_id, int(attempt)),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM check_runs WHERE task_id = ? ORDER BY attempt ASC, id ASC",
                    (task_id,),
                ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def append_risk_ratchet(
        self,
        run_id: str,
        task_id: str,
        trigger_id: str,
        old_risk: str | RiskLevel,
        new_risk: str | RiskLevel,
        evidence_ref: str = "",
        detail: str = "",
        *,
        attempt: int | None = None,
    ) -> bool:
        """Append a strictly monotonic risk ratchet event (downgrades raise `ValueError`)."""
        old_norm = _normalize_risk(old_risk)
        new_norm = _normalize_risk(new_risk)
        old_rank = _RISK_RANK[old_norm]
        new_rank = _RISK_RANK[new_norm]
        if new_rank < old_rank:
            raise ValueError(
                f"Risk ratchet cannot downgrade task '{task_id}' from '{old_norm}' to '{new_norm}'."
            )
        now = utc_now_iso()
        with self._tx(immediate=True) as conn:
            if attempt is not None and not conn.execute(
                "SELECT 1 FROM tasks WHERE run_id = ? AND task_id = ? AND attempt = ? AND state = 'running'",
                (run_id, task_id, attempt),
            ).fetchone():
                return False
            existing = conn.execute(
                "SELECT new_risk FROM risk_ratchet WHERE task_id = ? ORDER BY id ASC",
                (task_id,),
            ).fetchall()
            if existing:
                current_rank = max(
                    _RISK_RANK.get(str(r["new_risk"]).strip().lower(), -1) for r in existing
                )
                if new_rank < current_rank:
                    raise ValueError(
                        f"Risk ratchet cannot downgrade task '{task_id}' below effective risk (new='{new_norm}')."
                    )
                raised = new_rank > current_rank
            else:
                task_row = conn.execute(
                    "SELECT brief_json FROM tasks WHERE task_id = ?",
                    (task_id,),
                ).fetchone()
                initial_risk = RiskLevel.MEDIUM.value
                if task_row is not None:
                    brief = _brief_from_json(task_row["brief_json"])
                    if brief is not None:
                        initial_risk = _normalize_risk(brief.risk)
                initial_rank = _RISK_RANK[initial_risk]
                if new_rank < initial_rank:
                    raise ValueError(
                        f"Risk ratchet cannot downgrade task '{task_id}' below initial risk '{initial_risk}' (new='{new_norm}')."
                    )
                raised = new_rank > max(old_rank, initial_rank)
            conn.execute(
                """
                INSERT INTO risk_ratchet(
                    run_id, task_id, trigger_id, old_risk, new_risk, evidence_ref, detail, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (run_id, task_id, str(trigger_id), old_norm, new_norm, str(evidence_ref), str(detail), now),
            )
            self._record_task_change(conn, task_id, "risk_ratchet", now)
            return raised

    def get_risk_ratchet(self, task_id: str) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT * FROM risk_ratchet WHERE task_id = ? ORDER BY id ASC",
                (task_id,),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def get_effective_risk(self, task_id: str, default_risk: str | RiskLevel = "medium") -> str:
        conn = self._connect()
        try:
            return self._effective_risk_in_tx(conn, task_id, default_risk)
        finally:
            conn.close()

    @staticmethod
    def _effective_risk_in_tx(conn: sqlite3.Connection, task_id: str, default_risk: str | RiskLevel) -> str:
        fallback = _normalize_risk(default_risk)
        rows = conn.execute(
            "SELECT new_risk FROM risk_ratchet WHERE task_id = ? ORDER BY id ASC",
            (task_id,),
        ).fetchall()
        if not rows:
            return fallback
        best_risk = fallback
        best_rank = -1
        for r in rows:
            val = str(r["new_risk"]).strip().lower()
            rank = _RISK_RANK.get(val, -1)
            if rank >= best_rank:
                best_rank = rank
                best_risk = val
        return best_risk


class _DecisionWrites(Ledger):
    """Borrow record_decision's transaction for existing writers without rebinding the shared ledger."""

    def __init__(self, db_path: Path, conn: sqlite3.Connection) -> None:
        self.db_path = db_path
        self._conn = conn

    @contextmanager
    def _tx(self, *, immediate: bool = False) -> Iterator[sqlite3.Connection]:
        yield self._conn


host_context._capsule_ledger = Ledger
