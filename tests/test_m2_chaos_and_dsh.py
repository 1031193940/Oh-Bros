"""M2 chaos, boundary & DeepSeek Harness (DSH) audit suite.

Read-only audit targets (no `src/` file is modified by this suite):
- `storage/sqlite_ledger.py`: genuine schema-v1 ledger -> v2 auto-migration (lossless + idempotent),
  scope-lease release/leak, fencing-token CAS, dependency gate, concurrent claims.
- `mcp_server.py`: <=4 KiB cap boundaries, `oh_bros_artifact` traversal guard, `OH_BROS_DEPTH`
  recursion guard, `oh_bros_report_submit` -> native scorecard, run_id path handling.
- `adapters/deepseek_harness.py`: recorded NDJSON stream parsing, read-only vs write Cordis `--patch`
  overlay, missing/corrupt desktop profile, end-to-end runner integration through a fake `dsh` launcher.
- `workspace/scope_lock.py` (+ runtime guard `isolation._matches_scope`): glob overlap boundaries.

Tests marked `xfail(strict=True, raises=...)` pin *confirmed source bugs* found by the audit. They are
expected to fail today; once a bug is fixed the test XPASSes and strict mode turns that into a failure, so
the marker is removed together with the fix. `raises=` is always narrowed so unrelated errors are not masked.
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable

import pytest
import yaml

from oh_bros import cli, mcp_server
from oh_bros.adapters.base import NormalizedEvent
from oh_bros.adapters.deepseek_harness import (
    DeepSeekHarnessAdapter,
    generate_dsh_overlay,
    write_dsh_overlay_file,
)
from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AuthState,
    BreakerState,
    ClaimedReport,
    DecisionKind,
    FailureKind,
    HealthLevel,
    ObservedReport,
    TaskBrief,
    TaskExecutionResult,
    TaskRole,
    TaskState,
)
from oh_bros.execution.watchdog import ActivityWatchdog
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths
from oh_bros.quality.report_parser import parse_claimed_report
from oh_bros.runner import execute_task
from oh_bros.storage.artifacts import ARTIFACT_MAX_BYTES, ARTIFACT_SAFE_MAX_BYTES, MCP_MAX_BYTES, cap_mcp_json
from oh_bros.storage.sqlite_ledger import (
    SCHEMA_VERSION,
    ConflictError,
    Ledger,
    ScopeConflictError,
)
from oh_bros.workspace.isolation import _matches_scope
from oh_bros.workspace.scope_lock import normalize_pattern, patterns_overlap, scopes_overlap

IS_WINDOWS = os.name == "nt"
SHELL_TOOL_IDS = {"tool-bash", "tool-pwsh", "tool-jobs", "tool-workflow"}


# ─────────────────────────────────────────────────────────────────────────────
# Shared helpers
# ─────────────────────────────────────────────────────────────────────────────


def _compact(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def _nbytes(text: str) -> int:
    return len(text.encode("utf-8"))


def _brief(
    *,
    access: AccessMode = AccessMode.READ_ONLY,
    write_scope: list[str] | None = None,
    depends_on: list[str] | None = None,
    role: TaskRole = TaskRole.IMPLEMENT,
    goal: str = "chaos goal",
) -> TaskBrief:
    return TaskBrief(
        role=role,
        goal=goal,
        access=access,
        write_scope=list(write_scope or []),
        depends_on=list(depends_on or []),
    )


def _prep_row(
    ledger: Ledger,
    run_id: str,
    request_id: str,
    *,
    agent_id: str = "codex",
    family: str = "openai",
    project_root: str = "D:/chaos/project",
    **brief_kw: Any,
) -> dict[str, Any]:
    row, created = ledger.prepare_task(
        run_id=run_id,
        request_id=request_id,
        project_root=project_root,
        brief=_brief(**brief_kw),
        agent_id=agent_id,
        family=family,
        model=None,
        effort=None,
    )
    assert created is True
    return row


def _prep(ledger: Ledger, run_id: str, request_id: str, **kwargs: Any) -> str:
    return str(_prep_row(ledger, run_id, request_id, **kwargs)["task_id"])


def _native_receipt(ledger: Ledger, run_id: str, request_id: str, role: TaskRole = TaskRole.EXPLORE) -> dict:
    return _prep_row(ledger, run_id, request_id, agent_id="native:research", family="google", role=role)


def _native(ledger: Ledger, run_id: str, request_id: str, role: TaskRole = TaskRole.EXPLORE) -> str:
    return _native_receipt(ledger, run_id, request_id, role)["task_id"]


def _result(
    run_id: str,
    task_id: str,
    attempt: int,
    state: TaskState = TaskState.SUCCEEDED,
    *,
    agent_id: str = "codex",
    family: str = "openai",
) -> TaskExecutionResult:
    return TaskExecutionResult(
        run_id=run_id,
        task_id=task_id,
        attempt=attempt,
        state=state,
        claimed=ClaimedReport(status="done", summary="chaos attempt"),
        observed=ObservedReport(
            agent_id=agent_id,
            family=family,
            cwd=".",
            exit_code=0 if state == TaskState.SUCCEEDED else 1,
            duration_s=1.0,
        ),
        digest=f"[oh-bros] task={task_id} attempt={attempt}",
    )


def _query(db: Path, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
    con = sqlite3.connect(str(db))
    try:
        return [tuple(r) for r in con.execute(sql, params).fetchall()]
    finally:
        con.close()


def _scope_rows(db: Path, task_id: str) -> list[tuple[str, str]]:
    rows = _query(db, "SELECT task_id, pattern FROM scope_leases WHERE task_id = ? ORDER BY id", (task_id,))
    return [(str(t), str(p)) for t, p in rows]


def _count(db: Path, table: str) -> int:
    return int(_query(db, f"SELECT COUNT(*) FROM {table}")[0][0])


def _table_dump(db: Path, table: str) -> list[dict[str, Any]]:
    con = sqlite3.connect(str(db))
    con.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in con.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()]
    finally:
        con.close()


def _columns(db: Path, table: str) -> list[str]:
    return [str(r[1]) for r in _query(db, f"PRAGMA table_info({table})")]


def _hammer(n: int, fn: Callable[[int], Any]) -> list[tuple[str, Any]]:
    """Release `n` threads through a barrier at once and collect `(outcome, value)` per thread."""
    barrier = threading.Barrier(n)
    outcomes: list[tuple[str, Any]] = [("not-run", None)] * n

    def _run(i: int) -> None:
        barrier.wait()
        try:
            outcomes[i] = ("ok", fn(i))
        except Exception as exc:  # every outcome is asserted by the caller
            outcomes[i] = (type(exc).__name__, str(exc))

    threads = [threading.Thread(target=_run, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    return outcomes


@pytest.fixture()
def oh_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> OhBrosPaths:
    """Hermetic Oh-Bros + DSH environment rooted in tmp_path (never touches ~/.oh-bros or ~/.dsh)."""
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(tmp_path / "wt"))
    monkeypatch.setenv("DSH_HOME", str(tmp_path / "dsh_home"))
    monkeypatch.delenv("OH_BROS_DEPTH", raising=False)
    monkeypatch.delenv("PLUGIN_DATA", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    return paths


# ─────────────────────────────────────────────────────────────────────────────
# A. Genuine schema-v1 ledger -> v2 auto-migration
# ─────────────────────────────────────────────────────────────────────────────

# Pre-M2 (schema_meta.version = '1') layout: M1 tables only, i.e. without the M2 columns
# (runs.integration_branch|integration_worktree|applied_state|rollback_ref,
#  tasks.depends_on_json|integrated|integration_commit) and without the M2 tables
# (scope_leases, baselines, integration_log, cleanup_queue).
V1_SCHEMA_SQL = """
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
    updated_at TEXT NOT NULL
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
    UNIQUE(run_id, request_id),
    FOREIGN KEY(run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);
CREATE INDEX idx_tasks_run_state ON tasks(run_id, state);
CREATE TABLE leases (
    slot_id TEXT PRIMARY KEY,
    account_key TEXT NOT NULL,
    task_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    pid INTEGER NOT NULL,
    heartbeat_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);
CREATE INDEX idx_leases_account ON leases(account_key);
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
    created_at TEXT NOT NULL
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
CREATE INDEX idx_telemetry_agent_role ON telemetry(agent_id, role);
"""

V1_TABLES = ("schema_meta", "runs", "tasks", "leases", "agents_cache", "circuit_breakers", "decisions", "telemetry")
M2_TABLES = {"scope_leases", "baselines", "integration_log", "cleanup_queue"}
M2_BRIEF_KEYS = ("review_target", "frozen_paths", "handoff_mode", "carry_patch_path")
LEGACY_RUN = "r-legacy-v1"
LEGACY_ROOT = "D:/legacy/project"


def _v1_brief_json(**kw: Any) -> str:
    """Serialize a brief the way the pre-M2 contract did (no M2 fields at all)."""
    data = TaskBrief(**kw).model_dump(mode="json")
    for key in M2_BRIEF_KEYS:
        data.pop(key, None)
    return _compact(data)


def _build_v1_db(db: Path) -> dict[str, str]:
    """Create a genuine schema-v1 ledger file with historical rows. Returns `task_id -> brief_json`."""
    db.parent.mkdir(parents=True, exist_ok=True)
    fake_root = db.parent  # every path stored below points into the test sandbox only
    ts = "2025-01-02T03:04:05.123456+00:00"
    expired = "2025-01-02T03:06:05.123456+00:00"
    briefs = {
        "t-legacy0001": _v1_brief_json(
            role=TaskRole.IMPLEMENT, goal="修复旧版登录竞态", access=AccessMode.WRITE, write_scope=["src/legacy.py"]
        ),
        "t-legacy0002": _v1_brief_json(role=TaskRole.EXPLORE, goal="调研旧模块", access=AccessMode.READ_ONLY),
        "t-legacy0003": _v1_brief_json(
            role=TaskRole.IMPLEMENT, goal="重构 src 目录", access=AccessMode.WRITE, write_scope=["src/"]
        ),
    }
    legacy_result = _compact({"observed": {"diff_files": ["src/legacy.py"]}, "claimed": {"open_questions": []}})
    tasks = [
        (
            "t-legacy0001", "req-legacy-1", "implement", "claude-code", "anthropic", "claude-opus-5-5", "high",
            "accepted", 4, 1, briefs["t-legacy0001"], str(fake_root / "p1.md"), str(fake_root / "wt-legacy-1"),
            "sess-legacy-1", legacy_result, "[oh-bros] task=t-legacy0001 attempt=1 state=succeeded | 旧版摘要",
        ),
        (
            "t-legacy0002", "req-legacy-2", "explore", "native:research", "google", None, None,
            "succeeded", 2, 1, briefs["t-legacy0002"], None, None, None, None, "",
        ),
        (
            "t-legacy0003", "req-legacy-3", "implement", "codex", "openai", "gpt-6.2-sol", "high",
            "running", 2, 1, briefs["t-legacy0003"], None, str(fake_root / "wt-legacy-3"), "sess-legacy-3", None, "",
        ),
    ]
    agent_json = AgentRecord(
        agent_id="codex",
        display_name="Codex",
        vendor="openai",
        family="openai",
        selected_binary=str(fake_root / "codex.exe"),
        version="0.100.0",
        health=HealthLevel.L3,
        auth_state=AuthState.VERIFIED,
    ).model_dump(mode="json")
    for key in ("scorecard", "notes", "mode_probes"):  # optional fields absent from older cached records
        agent_json.pop(key, None)
    breaker_json = _compact(
        {
            "key": "account:openai:default",
            "state": "open",
            "failure_kind": "quota_exhausted",
            "reason": "Usage limit reached",
            "cooldown_until": "2099-01-01T00:00:00+00:00",
            "retry_count": 1,
        }
    )

    con = sqlite3.connect(str(db))
    try:
        con.executescript(V1_SCHEMA_SQL)
        con.execute("INSERT INTO schema_meta(key, value) VALUES ('version', '1')")
        con.execute(
            "INSERT INTO runs(run_id, project_root, objective, base_commit, status, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, 'active', ?, ?)",
            (LEGACY_RUN, LEGACY_ROOT, "旧版目标：M1 运行", "abc1234", ts, ts),
        )
        for t in tasks:
            con.execute(
                "INSERT INTO tasks(task_id, run_id, request_id, role, agent_id, family, model, effort, state, "
                "revision, attempt, brief_json, prompt_path, worktree_path, session_id, result_json, digest, "
                "created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (t[0], LEGACY_RUN, *t[1:], ts, ts),
            )
        con.execute(
            "INSERT INTO leases(slot_id, account_key, task_id, attempt, pid, heartbeat_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            ("lease-t-legacy0003-1", "openai:default", "t-legacy0003", 1, 424242, ts, expired),
        )
        con.execute(
            "INSERT INTO agents_cache(agent_id, record_json, updated_at) VALUES (?, ?, ?)",
            ("codex", _compact(agent_json), ts),
        )
        con.execute(
            "INSERT INTO circuit_breakers(breaker_key, record_json, updated_at) VALUES (?, ?, ?)",
            ("account:openai:default", breaker_json, ts),
        )
        con.execute(
            "INSERT INTO decisions(run_id, task_id, revision, decision, feedback, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (LEGACY_RUN, "t-legacy0001", 4, "accept", "LGTM 旧版", ts),
        )
        con.executemany(
            "INSERT INTO telemetry(agent_id, family, role, model, effort, attempt, succeeded, scope_violated, "
            "tool_degraded, failure_kind, duration_s, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                ("native:research", "google", "explore", None, None, 1, 1, 0, 0, "none", 12.0, ts),
                ("native:research", "google", "explore", None, None, 1, 0, 0, 0, "crash", 8.0, ts),
                ("claude-code", "anthropic", "implement", "claude-opus-5-5", "high", 1, 1, 1, 0, "none", 30.0, ts),
            ],
        )
        con.commit()
    finally:
        con.close()
    return briefs


def test_v1_legacy_db_migrates_losslessly_and_idempotently(tmp_path: Path) -> None:
    db = tmp_path / "legacy" / "oh-bros.sqlite"
    briefs = _build_v1_db(db)
    before = {t: _table_dump(db, t) for t in V1_TABLES}
    v1_cols = {t: _columns(db, t) for t in V1_TABLES}
    assert "applied_state" not in v1_cols["runs"] and "depends_on_json" not in v1_cols["tasks"]

    ledger = Ledger(db)

    # 1. Schema upgraded in place: M2 columns + M2 tables + version bump (single meta row)
    runs_cols, tasks_cols = _columns(db, "runs"), _columns(db, "tasks")
    for col in ("integration_branch", "integration_worktree", "applied_state", "rollback_ref"):
        assert col in runs_cols
    for col in ("depends_on_json", "integrated", "integration_commit"):
        assert col in tasks_cols
    tables = {str(r[0]) for r in _query(db, "SELECT name FROM sqlite_master WHERE type = 'table'")}
    assert M2_TABLES <= tables
    assert _table_dump(db, "schema_meta") == [{"key": "version", "value": str(SCHEMA_VERSION)}]

    # 2. Every historical row survives byte-for-byte on its original v1 columns
    for table in V1_TABLES:
        if table == "schema_meta":
            continue
        after = [{k: row[k] for k in v1_cols[table]} for row in _table_dump(db, table)]
        assert after == before[table], f"migration altered historical rows of `{table}`"

    # 3. Defaults back-filled for legacy rows; v1 briefs still validate under the v2 contract
    run = ledger.get_run(LEGACY_RUN)
    assert run is not None
    assert run["applied_state"] == "unapplied"
    assert run["integration_branch"] is None and run["rollback_ref"] is None
    assert run["objective"] == "旧版目标：M1 运行"
    legacy_tasks = ledger.list_tasks(LEGACY_RUN)
    assert {t["task_id"] for t in legacy_tasks} == set(briefs)
    for t in legacy_tasks:
        assert t["depends_on_json"] == "[]"
        assert t["integrated"] == 0
        assert t["integration_commit"] is None
        assert t["brief_json"] == briefs[t["task_id"]]
        assert TaskBrief.model_validate_json(t["brief_json"]).handoff_mode == "clean_base"
        assert ledger.get_unmet_dependencies(t["task_id"]) == []

    # 4. Historical telemetry / caches / breakers stay readable through the public API
    assert ledger.get_scorecard("native:research") == {
        "explore": {"passed": 1, "total": 2, "scope_violations": 0, "tool_degraded": 0, "avg_duration_s": 10.0}
    }
    assert ledger.get_scorecard("claude-code") == {
        "implement": {"passed": 1, "total": 1, "scope_violations": 1, "tool_degraded": 0, "avg_duration_s": 30.0}
    }
    rec = ledger.get_agent_record("codex")
    assert rec is not None and rec.version == "0.100.0" and rec.scorecard == {}
    breaker = ledger.get_breaker("account:openai:default")
    assert breaker is not None and breaker.state.value == "open"
    pending = {t["task_id"]: t["state"] for t in ledger.list_pending_tasks(LEGACY_RUN)}
    assert pending == {"t-legacy0002": "succeeded", "t-legacy0003": "running"}

    # 5. Re-opening is a strict no-op (idempotent migration, no duplicated columns/rows)
    snapshot = {t: _table_dump(db, t) for t in V1_TABLES}
    cols_snapshot = {t: _columns(db, t) for t in ("runs", "tasks")}
    for _ in range(3):
        Ledger(db)
    assert {t: _columns(db, t) for t in ("runs", "tasks")} == cols_snapshot
    assert {t: _table_dump(db, t) for t in V1_TABLES} == snapshot


def test_v1_migrated_db_supports_m2_operations(tmp_path: Path) -> None:
    db = tmp_path / "legacy" / "oh-bros.sqlite"
    _build_v1_db(db)
    ledger = Ledger(db)

    new1 = _prep(
        ledger, LEGACY_RUN, "m2-new-1", project_root="D:/legacy/project", access=AccessMode.WRITE, write_scope=["docs/new.md"]
    )
    assert _scope_rows(db, new1) == [(new1, "docs/new.md")]
    new2 = _prep(
        ledger, LEGACY_RUN, "m2-new-2", project_root="D:/legacy/project", access=AccessMode.WRITE, write_scope=["docs/"], depends_on=[new1]
    )
    assert _scope_rows(db, new2) == [(new2, "docs")]
    assert ledger.get_unmet_dependencies(new2) == [new1]

    ledger.mark_task_integrated(run_id=LEGACY_RUN, task_id="t-legacy0001", status="merged", commit_sha="feedbeef")
    legacy1 = ledger.get_task("t-legacy0001")
    assert legacy1 is not None and legacy1["integrated"] == 1 and legacy1["integration_commit"] == "feedbeef"
    log = ledger.list_integrations(LEGACY_RUN)
    assert [(e["task_id"], e["seq"], e["status"]) for e in log] == [("t-legacy0001", 1, "merged")]

    ledger.set_run_applied(LEGACY_RUN, applied_state="applied", rollback_ref="refs/oh-bros/rollback/legacy")
    run = ledger.get_run(LEGACY_RUN)
    assert run is not None and run["applied_state"] == "applied"
    assert run["rollback_ref"] == "refs/oh-bros/rollback/legacy"

    ledger.save_baseline(
        repo_hash="h1", base_commit="abc1234", check_id="unit", exit_code=1, failed_cases=["tests/test_x.py::test_y"]
    )
    base = ledger.get_baseline(repo_hash="h1", base_commit="abc1234", check_id="unit")
    assert base is not None and base["failed_cases"] == ["tests/test_x.py::test_y"]

    phantom = str(tmp_path / "never-created-worktree")
    ledger.enqueue_cleanup(phantom, "git_worktree", "first")
    ledger.enqueue_cleanup(phantom, "git_worktree", "second")
    queue = ledger.list_cleanup_queue()
    assert len(queue) == 1 and queue[0]["reason"] == "second"

    # The v1 state machine is preserved: neither a v1 `succeeded` nor a v1 `running` task can be re-claimed
    with pytest.raises(ConflictError):
        ledger.claim_task_attempt(task_id="t-legacy0002", account_key="google:default", pid=os.getpid())
    with pytest.raises(ConflictError):
        ledger.claim_task_attempt(task_id="t-legacy0003", account_key="openai:default", pid=os.getpid())


def test_cli_status_transparently_migrates_v1_ledger(
    oh_env: OhBrosPaths, capsys: pytest.CaptureFixture[str]
) -> None:
    _build_v1_db(oh_env.db_path)
    assert cli.main(["status", "--run-id", LEGACY_RUN]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["run"]["applied_state"] == "unapplied"
    assert sorted(t["task_id"] for t in data["tasks"]) == ["t-legacy0001", "t-legacy0002", "t-legacy0003"]
    assert data["integrations"] == []
    assert cli.main(["status"]) == 0
    assert [r["run_id"] for r in json.loads(capsys.readouterr().out)["runs"]] == [LEGACY_RUN]


def test_v1_migration_survives_concurrent_open_race(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db = tmp_path / "legacy" / "oh-bros.sqlite"
    _build_v1_db(db)
    real_connect = Ledger._connect
    state = {"raced": False}

    class _Rows:
        def __init__(self, rows: list[Any]) -> None:
            self._rows = rows

        def fetchall(self) -> list[Any]:
            return self._rows

    def _peer_process_migrates_first() -> None:
        # A second `oh-bros` process (e.g. MCP server + background `oh-bros exec`) wins the same migration step.
        peer = sqlite3.connect(str(db), timeout=0.2, isolation_level=None)
        try:
            peer.execute("ALTER TABLE runs ADD COLUMN integration_branch TEXT")
        except sqlite3.OperationalError:
            pass  # migration serialized behind a write lock -> race window closed (i.e. fixed)
        finally:
            peer.close()

    class _RacingConn:
        def __init__(self, conn: sqlite3.Connection) -> None:
            self._conn = conn

        def __getattr__(self, name: str) -> Any:
            return getattr(self._conn, name)

        def execute(self, sql: str, *params: Any) -> Any:
            cur = self._conn.execute(sql, *params)
            low = " ".join(sql.lower().split())
            if not state["raced"] and "table_info" in low and "runs" in low:
                rows = cur.fetchall()
                state["raced"] = True
                _peer_process_migrates_first()
                return _Rows(rows)
            return cur

    def _racing_connect(self: Ledger) -> Any:
        return _RacingConn(real_connect(self))

    monkeypatch.setattr(Ledger, "_connect", _racing_connect)
    Ledger(db)  # today: sqlite3.OperationalError: duplicate column name: integration_branch
    monkeypatch.undo()
    assert state["raced"] is True
    assert "integration_branch" in _columns(db, "runs")
    assert "depends_on_json" in _columns(db, "tasks")


def test_v1_inflight_write_task_keeps_scope_lock_after_upgrade(tmp_path: Path) -> None:
    db = tmp_path / "legacy" / "oh-bros.sqlite"
    _build_v1_db(db)
    ledger = Ledger(db)
    try:
        ledger.prepare_task(
            run_id=LEGACY_RUN,
            request_id="m2-overlap",
            project_root=LEGACY_ROOT,
            brief=_brief(access=AccessMode.WRITE, write_scope=["src/core.py"]),
            agent_id="claude-code",
            family="anthropic",
            model=None,
            effort=None,
        )
    except ScopeConflictError as exc:
        assert any(c["task_id"] == "t-legacy0003" for c in exc.conflicts)
        return
    raise AssertionError(
        "write task on src/core.py admitted while v1 task t-legacy0003 (write_scope=['src/'], state=running) is in flight"
    )


def test_v1_request_replay_after_upgrade_is_idempotent(tmp_path: Path) -> None:
    db = tmp_path / "legacy" / "oh-bros.sqlite"
    briefs = _build_v1_db(db)
    ledger = Ledger(db)
    replay = TaskBrief.model_validate_json(briefs["t-legacy0001"])
    try:
        row, created = ledger.prepare_task(
            run_id=LEGACY_RUN,
            request_id="req-legacy-1",
            project_root=LEGACY_ROOT,
            brief=replay,
            agent_id="claude-code",
            family="anthropic",
            model="claude-opus-5-5",
            effort="high",
        )
    except ConflictError as exc:
        raise AssertionError(f"replay of the same logical brief rejected after upgrade: {exc}") from exc
    assert created is False and row["task_id"] == "t-legacy0001"


# ─────────────────────────────────────────────────────────────────────────────
# B. Ledger leases, fencing-token CAS and dependency gate under chaos
# ─────────────────────────────────────────────────────────────────────────────


def test_scope_lease_lifecycle_release_on_accept_and_cancel_without_leaks(tmp_path: Path) -> None:
    db = tmp_path / "lease.sqlite"
    ledger = Ledger(db)
    run = "r-lease"
    a = _prep(ledger, run, "a", access=AccessMode.WRITE, write_scope=["src/a.py"])
    assert _scope_rows(db, a) == [(a, "src/a.py")]

    with pytest.raises(ScopeConflictError) as conflict:
        _prep(ledger, run, "b", access=AccessMode.WRITE, write_scope=["src/"])
    assert [c["task_id"] for c in conflict.value.conflicts] == [a]
    # A rejected prepare leaves no partial task / lease rows behind (transaction rolled back)
    assert _count(db, "tasks") == 1 and _count(db, "scope_leases") == 1

    attempt, slot = ledger.claim_task_attempt(task_id=a, account_key="openai:default", pid=os.getpid())
    assert ledger.commit_attempt_result(result=_result(run, a, attempt), slot_id=slot) is True
    assert _count(db, "leases") == 0  # concurrency slot released by the commit
    with pytest.raises(ScopeConflictError):  # SUCCEEDED-but-undecided still owns its write scope
        _prep(ledger, run, "b2", access=AccessMode.WRITE, write_scope=["src/"])

    row_a = ledger.get_task(a)
    assert row_a is not None
    ledger.record_decision(run_id=run, task_id=a, expected_revision=row_a["revision"], decision=DecisionKind.ACCEPT)
    assert _scope_rows(db, a) == []

    b3 = _prep(ledger, run, "b3", access=AccessMode.WRITE, write_scope=["src/"])
    assert _scope_rows(db, b3) == [(b3, "src")]
    ledger.record_decision(run_id=run, task_id=b3, expected_revision=1, decision=DecisionKind.CANCEL)
    assert _scope_rows(db, b3) == []

    ro = _prep(ledger, run, "ro", access=AccessMode.READ_ONLY)
    assert _scope_rows(db, ro) == []
    assert _count(db, "scope_leases") == 0


def test_concurrent_claims_single_winner_and_global_cap(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "race.sqlite")
    solo = _prep(ledger, "r-race", "solo")
    outcomes = _hammer(
        8,
        lambda i: ledger.claim_task_attempt(
            task_id=solo, account_key=f"acct-{i}", pid=os.getpid(), max_per_account=8, max_global=8
        ),
    )
    wins = [value for kind, value in outcomes if kind == "ok"]
    assert len(wins) == 1, outcomes
    assert wins[0][0] == 1  # fencing token = attempt 1, exactly once
    assert all(kind in ("ok", "ConflictError") for kind, _ in outcomes), outcomes
    row = ledger.get_task(solo)
    assert row is not None and row["attempt"] == 1 and row["state"] == "running"
    ledger.release_lease(wins[0][1])

    tids = [_prep(ledger, "r-race", f"cap-{i}") for i in range(6)]
    outcomes = _hammer(
        6,
        lambda i: ledger.claim_task_attempt(
            task_id=tids[i], account_key=f"acct-cap-{i}", pid=os.getpid(), max_per_account=8, max_global=4
        ),
    )
    kinds = sorted(kind for kind, _ in outcomes)
    assert kinds == ["LeaseUnavailableError"] * 2 + ["ok"] * 4, outcomes
    assert _count(tmp_path / "race.sqlite", "leases") == 4


def test_cancel_fences_out_late_commit(tmp_path: Path) -> None:
    db = tmp_path / "fence.sqlite"
    ledger = Ledger(db)
    tid = _prep(ledger, "r-fence", "c1")
    attempt, slot = ledger.claim_task_attempt(task_id=tid, account_key="openai:default", pid=os.getpid())
    ledger.record_decision(run_id="r-fence", task_id=tid, expected_revision=2, decision=DecisionKind.CANCEL)
    late = _result("r-fence", tid, attempt)
    late.observed.input_tokens = 120
    for _ in range(2):
        assert ledger.commit_attempt_result(result=late, slot_id=slot) is False
    row = ledger.get_task(tid)
    assert row is not None and row["state"] == "cancelled" and row["result_json"] is None
    assert _count(db, "leases") == 0
    assert _query(db, "SELECT task_id, attempt, input_tokens FROM telemetry") == [(tid, attempt, 120)]
    assert ledger.list_telemetry_summary()["totals"]["succeeded"] == 0
    assert ledger.get_scorecard("codex")["implement"]["passed"] == 0


def test_late_usage_does_not_downgrade_an_authoritative_success(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "accepted.sqlite")
    tid = _prep(ledger, "r-late", "first")
    attempt, slot = ledger.claim_task_attempt(task_id=tid, account_key="openai:default", pid=os.getpid())
    result = _result("r-late", tid, attempt)
    assert ledger.commit_attempt_result(result=result, slot_id=slot)
    ledger.record_decision(run_id="r-late", task_id=tid, expected_revision=3, decision=DecisionKind.CONTINUE)
    before = ledger.get_task(tid)
    result.observed.output_tokens = 20
    assert not ledger.commit_attempt_result(result=result, slot_id=slot)
    assert _query(ledger.db_path, "SELECT succeeded, failure_kind, output_tokens FROM telemetry") == [(1, "none", 20)]
    assert ledger.get_task(tid) == before


def test_dependency_gate_opens_only_on_accept(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "deps.sqlite")
    run = "r-deps"
    a = _prep(ledger, run, "a", access=AccessMode.WRITE, write_scope=["src/a.py"])
    # Overlapping writer is admitted only because it is serialized behind `a`
    b = _prep(ledger, run, "b", access=AccessMode.WRITE, write_scope=["src/a.py"], depends_on=[a])
    assert ledger.get_unmet_dependencies(b) == [a]

    attempt, slot = ledger.claim_task_attempt(task_id=a, account_key="openai:default", pid=os.getpid())
    ledger.commit_attempt_result(result=_result(run, a, attempt), slot_id=slot)
    assert ledger.get_unmet_dependencies(b) == [a]  # succeeded != accepted
    row_a = ledger.get_task(a)
    assert row_a is not None
    ledger.record_decision(run_id=run, task_id=a, expected_revision=row_a["revision"], decision=DecisionKind.ACCEPT)
    assert ledger.get_unmet_dependencies(b) == [a]  # write ancestor must be integrated too
    ledger.mark_task_integrated(run_id=run, task_id=a, status="merged", commit_sha="a" * 40)
    assert ledger.get_unmet_dependencies(b) == []

    ghost = _prep(ledger, run, "ghost-dep", depends_on=["t-0000000000"])
    assert ledger.get_unmet_dependencies(ghost) == ["t-0000000000"]
    d = _prep(ledger, run, "d")
    e = _prep(ledger, run, "e", depends_on=[d])
    ledger.record_decision(run_id=run, task_id=d, expected_revision=1, decision=DecisionKind.CANCEL)
    assert ledger.get_unmet_dependencies(e) == [d]


def test_failed_write_task_retry_cannot_overlap_new_writer(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "failed.sqlite")
    run = "r-failed"
    a = _prep(ledger, run, "a", access=AccessMode.WRITE, write_scope=["src/"])
    attempt, slot = ledger.claim_task_attempt(task_id=a, account_key="openai:default", pid=os.getpid())
    ledger.commit_attempt_result(result=_result(run, a, attempt, TaskState.FAILED), slot_id=slot)
    try:
        _prep(ledger, run, "b", access=AccessMode.WRITE, write_scope=["src/core.py"])
    except ScopeConflictError:
        return  # fixed by treating FAILED (retryable) leases as active
    try:
        ledger.claim_task_attempt(task_id=a, account_key="openai:default", pid=os.getpid())
    except ConflictError:
        return  # fixed by refusing to retry A while an overlapping writer holds the scope
    raise AssertionError("FAILED writer on src/ re-claimed while overlapping writer on src/core.py is active")


@pytest.mark.parametrize(
    "decision, expected_state",
    [(DecisionKind.ACCEPT, "accepted"), (DecisionKind.CONTINUE, "prepared")],
)
def test_decision_on_running_task_is_not_overwritten_by_late_commit(
    tmp_path: Path, decision: DecisionKind, expected_state: str
) -> None:
    ledger = Ledger(tmp_path / "late.sqlite")
    run = "r-late"
    tid = _prep(ledger, run, "x")
    attempt, slot = ledger.claim_task_attempt(task_id=tid, account_key="openai:default", pid=os.getpid())
    try:
        ledger.record_decision(run_id=run, task_id=tid, expected_revision=2, decision=decision)
    except ConflictError:
        return  # fixed: decisions on RUNNING tasks are rejected
    committed = ledger.commit_attempt_result(result=_result(run, tid, attempt), slot_id=slot)
    row = ledger.get_task(tid)
    assert row is not None
    assert committed is False and row["state"] == expected_state, (
        f"late commit of attempt {attempt} returned {committed} and overwrote `{expected_state}` -> `{row['state']}`"
    )


# ─────────────────────────────────────────────────────────────────────────────
# C. scope_lock glob-overlap boundaries vs. the runtime scope guard
# ─────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "a, b, expected",
    [
        ("src/a", "src/ab", False),  # sibling prefix is NOT containment
        ("src/", "src/a/b.py", True),  # directory scope contains nested file
        ("src", "src/a/b.py", True),
        ("src/*.py", "tests/*.py", False),  # disjoint static prefixes
        ("docs/*.md", "src/*.py", False),
        ("*.py", "src/a.py", True),  # fnmatch `*` crosses `/`
        ("src/**", "src/a/b.py", True),
        ("src/*", "src/b", True),
        ("src/a*", "src/b", False),
        ("src/[ab].py", "src/a.py", True),
        ("src/[ab].py", "src/c.py", False),
        ("./src/a.py", "src\\a.py", True),  # `./` + backslash normalization
        ("src/a.py", "src/b.py", False),
        ("src/a.py", "src/a.pyc", False),
        ("tests/", "tests/unit/test_x.py", True),
        ("", "anything/at/all.txt", True),  # empty pattern == whole repo
        ("*", "README.md", True),
    ],
)
def test_scope_lock_overlap_boundaries(a: str, b: str, expected: bool) -> None:
    assert patterns_overlap(a, b) is expected
    assert patterns_overlap(b, a) is expected  # symmetric


def test_scope_lock_normalization_and_list_api() -> None:
    assert normalize_pattern("./src/") == "src"
    assert normalize_pattern("  .\\src\\a.py ") == "src/a.py"
    assert normalize_pattern("/") == "*"
    assert normalize_pattern("") == "*"
    assert scopes_overlap([], ["docs/x.md"]) == ["* <-> docs/x.md"]
    assert scopes_overlap(["src/a.py"], ["src/b.py", "docs"]) == []
    assert scopes_overlap(["src/a.py", "docs/"], ["docs/guide.md"]) == ["docs <-> docs/guide.md"]


def test_scope_lock_py_glob_does_not_overlap_readme() -> None:
    assert not patterns_overlap("*.py", "README.md")
    assert not patterns_overlap("README.md", "*.py")


@pytest.mark.parametrize(
    "glob_pat, concrete, witness",
    [
        ("*.py", "src/sub", "src/sub/x.py"),
        ("src/*.py", "src/sub", "src/sub/x.py"),
        ("src/*/x.py", "src/a", "src/a/x.py"),
    ],
)
def test_scope_lock_has_no_false_negative_vs_runtime_guard(glob_pat: str, concrete: str, witness: str) -> None:
    if not (_matches_scope(witness, [glob_pat]) and _matches_scope(witness, [concrete])):
        return  # guard semantics changed: the dual-write window no longer exists
    assert patterns_overlap(glob_pat, concrete) and patterns_overlap(concrete, glob_pat), (
        f"lock says {glob_pat!r} and {concrete!r} are disjoint, but the guard lets both write {witness!r}"
    )


def test_ledger_rejects_parallel_writers_sharing_a_guard_permitted_file(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "fn.sqlite")
    _prep(ledger, "r-fn", "dir-owner", access=AccessMode.WRITE, write_scope=["src/sub"])
    try:
        _prep(ledger, "r-fn", "py-owner", access=AccessMode.WRITE, write_scope=["*.py"])
    except ScopeConflictError:
        return
    raise AssertionError("parallel writers `src/sub` and `*.py` were both admitted")


@pytest.mark.parametrize(
    "path, pattern",
    [("src/a.py", "./src"), ("src/a.py", "src/**/*.py")],
)
def test_runtime_guard_accepts_paths_the_lock_reserved(path: str, pattern: str) -> None:
    assert patterns_overlap(pattern, path)  # the lock reserved this file for the task...
    assert _matches_scope(path, [pattern]), f"...but the guard reverts edits to {path!r} under {pattern!r}"


# ─────────────────────────────────────────────────────────────────────────────
# D. MCP server: artifact traversal, 4 KiB caps, recursion guard, report_submit
# ─────────────────────────────────────────────────────────────────────────────


def _make_dir_link(link: Path, target: Path) -> None:
    if IS_WINDOWS:
        import _winapi

        _winapi.CreateJunction(str(target), str(link))
    else:
        os.symlink(str(target), str(link), target_is_directory=True)


def _remove_dir_link(link: Path) -> None:
    try:
        if IS_WINDOWS:
            os.rmdir(link)  # removes the junction itself, never the target
        else:
            os.unlink(link)
    except OSError:
        pass


@pytest.mark.parametrize("vector", ["dotdot", "absolute", "sibling_prefix", "relative_cwd", "dir_link_escape"])
def test_artifact_rejects_paths_outside_data_dir(
    oh_env: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, vector: str
) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    secret = outside / "secret.txt"
    secret.write_text("TOP-SECRET-机密", encoding="utf-8")
    sibling = tmp_path / f"{oh_env.data_dir.name}-evil"  # string-prefix twin of data_dir
    sibling.mkdir()
    (sibling / "secret.txt").write_text("TOP-SECRET-sibling", encoding="utf-8")
    link = oh_env.runs_dir / "escape-link"
    created_link = False

    if vector == "dotdot":
        ref = str(oh_env.runs_dir / ".." / ".." / "outside" / "secret.txt")
    elif vector == "absolute":
        ref = str(secret)
    elif vector == "sibling_prefix":
        ref = str(sibling / "secret.txt")
    elif vector == "relative_cwd":
        monkeypatch.chdir(oh_env.data_dir)
        ref = os.path.join("..", "outside", "secret.txt")
    else:
        try:
            _make_dir_link(link, outside)
        except (OSError, NotImplementedError, AttributeError, ImportError) as exc:
            pytest.skip(f"cannot create a directory link here: {exc}")
        created_link = True
        ref = str(link / "secret.txt")

    try:
        raw = mcp_server.oh_bros_artifact(ref)
    finally:
        if created_link:
            _remove_dir_link(link)
    data = json.loads(raw)
    assert data["ok"] is False, data
    assert "Access denied" in data["error"]
    assert "TOP-SECRET" not in raw
    assert _nbytes(raw) <= MCP_MAX_BYTES


def test_artifact_inside_data_dir_paginates_utf8_safely(oh_env: OhBrosPaths) -> None:
    art = oh_env.runs_dir / "r-art" / "tasks" / "t-0000000001" / "a1" / "report.md"
    art.parent.mkdir(parents=True)
    text = "前言\n" + "中" * 6000
    art.write_bytes(text.encode("utf-8"))
    total = len(text.encode("utf-8"))

    first = json.loads(mcp_server.oh_bros_artifact(str(art), offset=0, limit=100))
    assert first["ok"] is True and first["exists"] is True
    assert first["bytes_read"] == 100 and first["has_more"] is True and first["next_offset"] == 100
    assert first["total_bytes"] == total

    clamped = json.loads(mcp_server.oh_bros_artifact(str(art), offset=-50, limit=1))
    assert clamped["offset"] == 0 and clamped["bytes_read"] == 64  # limit floor + offset clamp

    mid_char = json.loads(mcp_server.oh_bros_artifact(str(art), offset=1, limit=64))
    assert mid_char["content"].startswith("\ufffd")  # split UTF-8 sequence -> replacement, never a crash

    offset, seen, pages = 0, 0, 0
    while True:
        raw = mcp_server.oh_bros_artifact(str(art), offset=offset, limit=10**9)
        assert _nbytes(raw) <= ARTIFACT_MAX_BYTES
        page = json.loads(raw)
        assert page["bytes_read"] <= ARTIFACT_SAFE_MAX_BYTES
        seen += page["bytes_read"]
        pages += 1
        if not page["has_more"]:
            assert page["next_offset"] is None
            break
        offset = page["next_offset"]
    assert seen == total and pages == 2

    missing = json.loads(mcp_server.oh_bros_artifact(str(oh_env.runs_dir / "nope.md")))
    assert missing["ok"] is True and missing["exists"] is False


def test_artifact_page_of_json_heavy_file_keeps_content(oh_env: OhBrosPaths) -> None:
    art = oh_env.runs_dir / "r-quotes" / "events.ndjson"
    art.parent.mkdir(parents=True)
    art.write_bytes(b'"' * 5000)
    raw = mcp_server.oh_bros_artifact(str(art), offset=0, limit=3200)
    page = json.loads(raw)
    assert _nbytes(raw) <= ARTIFACT_MAX_BYTES
    assert page.get("content"), f"page content lost: {page}"
    assert page.get("next_offset") is not None, f"no pagination cursor: {page}"


def _sized_payload(n_bytes: int, unit: str = "x") -> dict[str, Any]:
    overhead = _nbytes(_compact({"ok": True, "message": ""}))
    unit_bytes = _nbytes(unit)
    assert (n_bytes - overhead) % unit_bytes == 0
    return {"ok": True, "message": unit * ((n_bytes - overhead) // unit_bytes)}


def test_cap_mcp_json_exact_byte_boundaries() -> None:
    exact = _sized_payload(MCP_MAX_BYTES)
    assert cap_mcp_json(exact) == _compact(exact)

    over = cap_mcp_json(_sized_payload(MCP_MAX_BYTES + 1))
    parsed = json.loads(over)
    assert parsed["_truncated"] is True and _nbytes(over) <= MCP_MAX_BYTES
    assert parsed["summary"] == "x" * 800

    # Bytes, not characters: 1400 CJK chars are < 4096 chars but > 4096 UTF-8 bytes
    cjk = cap_mcp_json({"ok": True, "message": "中" * 1400})
    assert json.loads(cjk)["_truncated"] is True and _nbytes(cjk) <= MCP_MAX_BYTES
    emoji_exact = _sized_payload(MCP_MAX_BYTES, unit="😀")
    assert cap_mcp_json(emoji_exact) == _compact(emoji_exact)
    emoji_over = cap_mcp_json({"ok": True, "message": "😀" * 1020})
    assert json.loads(emoji_over)["_truncated"] is True and _nbytes(emoji_over) <= MCP_MAX_BYTES

    # Progressive trimming keeps an ordered prefix of a trimmable list
    big = {"ok": True, "tasks": [{"id": i, "pad": "x" * 100} for i in range(60)]}
    trimmed_raw = cap_mcp_json(big)
    trimmed = json.loads(trimmed_raw)
    assert trimmed["_truncated"] is True and _nbytes(trimmed_raw) <= MCP_MAX_BYTES
    ids = [t["id"] for t in trimmed["tasks"]]
    assert ids == list(range(len(ids))) and 0 < len(ids) < 60


def test_cap_mcp_json_fallback_respects_cap_for_control_chars() -> None:
    out = cap_mcp_json({"ok": False, "message": "\x01" * 5000})
    assert _nbytes(out) <= MCP_MAX_BYTES, f"fallback envelope is {_nbytes(out)} bytes"


def test_cap_mcp_json_survives_lone_surrogate() -> None:
    out = cap_mcp_json({"ok": True, "message": "bad-name-\ud800.txt"})
    assert json.loads(out)["ok"] is True


def test_status_run_listing_survives_4kib_cap(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    for i in range(10):
        ledger.ensure_run(f"run-{i:02d}-" + "x" * 60, project_root="D:/proj", objective="长目标" * 50)
    raw = mcp_server.oh_bros_status()
    assert _nbytes(raw) <= MCP_MAX_BYTES
    data = json.loads(raw)
    assert data.get("runs"), f"run listing lost entirely: {data}"


def test_status_truncation_keeps_newest_task_visible(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    run = "r-many"
    for i in range(39):
        _native(ledger, run, f"bulk-{i:02d}")
    time.sleep(0.05)  # strictly newer created_at even with coarse Windows clocks
    newest = _native(ledger, run, "bulk-newest")
    data = json.loads(mcp_server.oh_bros_status(run))
    ids = [t["id"] for t in data.get("tasks", [])]
    assert newest in ids, f"newest task {newest} hidden by truncation ({len(ids)} of 40 visible)"


def test_mcp_payloads_stay_within_4kib_under_bulk_ledger(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    run = "r-bulk"
    receipts = [_native_receipt(ledger, run, f"q{i}") for i in range(30)]
    long_report = (
        "## Status\ndone\n\n## Summary\n"
        + "超长摘要" * 400
        + "\n\n## Findings\n"
        + "\n".join(f"- [low][note] src/m{i}.py:{i} — 发现{i}" for i in range(200))
        + "\n"
    )
    for receipt in receipts[:5]:
        tid = receipt["task_id"]
        raw = mcp_server.oh_bros_report_submit(run_id=run, task_id=tid, raw_report=long_report, duration_s=1.5, lease_token=receipt["lease_token"])
        assert _nbytes(raw) <= MCP_MAX_BYTES
        assert json.loads(raw)["findings_count"] == 200

    status_raw = mcp_server.oh_bros_status(run)
    assert _nbytes(status_raw) <= MCP_MAX_BYTES
    status = json.loads(status_raw)
    assert status["ok"] is True and status.get("_truncated") is True

    dec_raw = mcp_server.oh_bros_decide(run_id=run, task_id=receipts[-1]["task_id"], revision=1, decision="cancel")
    assert _nbytes(dec_raw) <= MCP_MAX_BYTES and json.loads(dec_raw)["state"] == "cancelled"


@pytest.mark.parametrize(
    "value, blocked",
    [("1", True), ("2", True), (" 1 ", True), ("true", True), ("00", True), ("-1", True), ("0", False), ("", False), ("  ", False)],
)
def test_recursion_guard_env_parsing_fails_closed(
    monkeypatch: pytest.MonkeyPatch, value: str, blocked: bool
) -> None:
    monkeypatch.setenv("OH_BROS_DEPTH", value)
    assert (mcp_server._check_recursion_guard() is not None) is blocked


def test_recursion_guard_blocks_prepare_before_any_side_effect(
    oh_env: OhBrosPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OH_BROS_DEPTH", "2")
    raw = mcp_server.oh_bros_prepare(
        run_id="r-rec", request_id="q", project_root=str(oh_env.data_dir), goal="nested dispatch"
    )
    data = json.loads(raw)
    assert data["ok"] is False and "Recursion blocked" in data["error"]
    assert Ledger(oh_env.db_path).get_run("r-rec") is None


@pytest.mark.parametrize("tool", ["report_submit", "decide_cancel"])
def test_recursion_guard_covers_mutating_tools(
    oh_env: OhBrosPaths, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    ledger = Ledger(oh_env.db_path)
    tid = _native(ledger, "r-guard", "g1")
    monkeypatch.setenv("OH_BROS_DEPTH", "1")
    if tool == "report_submit":
        raw = mcp_server.oh_bros_report_submit(run_id="r-guard", task_id=tid, raw_report="## Status\ndone")
    else:
        raw = mcp_server.oh_bros_decide(run_id="r-guard", task_id=tid, revision=1, decision="cancel")
    data = json.loads(raw)
    row = ledger.get_task(tid)
    assert data["ok"] is False and "Recursion" in str(data.get("error")), data
    assert row is not None and row["state"] == "prepared"


def test_decide_unknown_decision_returns_json_error(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    tid = _native(ledger, "r-dec", "d1")
    data = json.loads(mcp_server.oh_bros_decide(run_id="r-dec", task_id=tid, revision=1, decision="approve"))
    assert data["ok"] is False


NATIVE_REPORT = (
    "## Status\ndone\n\n## Summary\n原生调研完成：梳理了 3 个模块。\n\n"
    "## Findings\n- [low][note] docs/a.md:1 — 结构清晰\n- [medium][risk] src/b.py:2 — 缺少超时\n\n"
    "## Open Questions\n- none\n"
)


def test_report_submit_feeds_native_scorecard(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    run = "r-native"
    t1_receipt = _native_receipt(ledger, run, "n1")
    t1 = t1_receipt["task_id"]
    t2_receipt = _native_receipt(ledger, run, "n2")
    t2 = t2_receipt["task_id"]
    t3_receipt = _native_receipt(ledger, run, "n3", role=TaskRole.DESIGN)
    t3 = t3_receipt["task_id"]

    out1 = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id=run, task_id=t1, lease_token=t1_receipt["lease_token"], raw_report=NATIVE_REPORT, files_touched=["docs/a.md"], duration_s=10.0
        )
    )
    assert out1["ok"] is True and out1["state"] == "succeeded"
    assert out1["attempt"] == 1 and out1["revision"] == 2 and out1["findings_count"] == 2
    out2 = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id=run, task_id=t2, lease_token=t2_receipt["lease_token"], raw_report="## Status\nfailed\n## Summary\n超时", duration_s=5.0, succeeded=False
        )
    )
    assert out2["ok"] is True and out2["state"] == "failed"
    out3 = json.loads(
        mcp_server.oh_bros_report_submit(run_id=run, task_id=t3, lease_token=t3_receipt["lease_token"], raw_report=NATIVE_REPORT, duration_s=3.0)
    )
    assert out3["ok"] is True

    assert ledger.get_scorecard("native:research") == {
        "explore": {"passed": 1, "total": 2, "scope_violations": 0, "tool_degraded": 0, "avg_duration_s": 7.5},
        "design": {"passed": 1, "total": 1, "scope_violations": 0, "tool_degraded": 0, "avg_duration_s": 3.0},
    }
    assert ledger.get_scorecard("native:browser") == {}

    # The report is persisted inside data_dir and readable through the guarded artifact tool
    art = json.loads(mcp_server.oh_bros_artifact(out1["report_ref"]))
    assert art["ok"] is True and "原生调研完成" in art["content"]
    mission = (oh_env.runs_dir / run / "MISSION.md").read_text(encoding="utf-8")
    assert t1 in mission and t2 in mission and t3 in mission

    # Wrong run binding is rejected without touching the ledger
    wrong = json.loads(mcp_server.oh_bros_report_submit(run_id="r-other", task_id=t1, lease_token=t1_receipt["lease_token"], raw_report="x"))
    assert wrong["ok"] is False
    row = ledger.get_task(t1)
    assert row is not None and row["attempt"] == 1


def test_report_submit_rejects_cancelled_task(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    tid = _native(ledger, "r-cancel", "c1")
    ledger.record_decision(run_id="r-cancel", task_id=tid, expected_revision=1, decision=DecisionKind.CANCEL)
    data = json.loads(mcp_server.oh_bros_report_submit(run_id="r-cancel", task_id=tid, raw_report=NATIVE_REPORT))
    row = ledger.get_task(tid)
    assert row is not None
    assert data["ok"] is False and row["state"] == "cancelled", (data, row["state"])


def test_report_submit_rejects_running_cli_task(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    tid = _prep(ledger, "r-cli", "c1", agent_id="codex", family="openai")
    attempt, slot = ledger.claim_task_attempt(task_id=tid, account_key="openai:default", pid=os.getpid())
    data = json.loads(mcp_server.oh_bros_report_submit(run_id="r-cli", task_id=tid, raw_report=NATIVE_REPORT))
    assert data["ok"] is False, f"native report accepted for a running codex task: {data}"
    assert ledger.commit_attempt_result(result=_result("r-cli", tid, attempt), slot_id=slot) is True


def test_run_id_path_traversal_cannot_escape_data_dir(oh_env: OhBrosPaths, tmp_path: Path) -> None:
    evil_run = "../../escape-run"
    escaped = tmp_path / "escape-run"
    ledger = Ledger(oh_env.db_path)
    try:
        row, _ = ledger.prepare_task(
            run_id=evil_run,
            request_id="q",
            project_root="D:/chaos/project",
            brief=_brief(role=TaskRole.EXPLORE),
            agent_id="native:research",
            family="google",
            model=None,
            effort=None,
        )
    except (ValueError, ConflictError):
        return  # fixed: hostile run_id rejected at creation
    mcp_server.oh_bros_report_submit(run_id=evil_run, task_id=str(row["task_id"]), raw_report="pwned")
    mcp_server.oh_bros_status(evil_run)
    assert not escaped.exists(), f"files written outside data_dir: {sorted(p.name for p in escaped.rglob('*'))}"


def test_report_submit_rejects_nan_duration_gracefully(oh_env: OhBrosPaths) -> None:
    ledger = Ledger(oh_env.db_path)
    tid = _native(ledger, "r-nan", "n1")
    raw = mcp_server.oh_bros_report_submit(run_id="r-nan", task_id=tid, raw_report="## Status\ndone", duration_s=float("nan"))
    assert json.loads(raw)["ok"] in (True, False)


# ─────────────────────────────────────────────────────────────────────────────
# E. DeepSeek Harness adapter: recorded NDJSON, Cordis overlay, end-to-end runner
# ─────────────────────────────────────────────────────────────────────────────

DSH_SID = "ses_7f3c2a9e"
DSH_FINAL_TEXT = "## Status\nblocked\n\n## Summary\n上游限流，任务中断。"


def _dsh_line(obj: dict[str, Any]) -> str:
    return json.dumps(obj, ensure_ascii=False)


# Recorded `dsh --profile headless --patch <overlay> --json -` stdout with real-world noise (log lines,
# blank lines, CRLF, a line truncated by a kill, non-object JSON). `None` = must be ignored.
DSH_RECORDED_STREAM: list[tuple[str, str | None]] = [
    (_dsh_line({"type": "session", "sessionId": DSH_SID, "cwd": "D:\\wt\\r1-a1", "model": "deepseek-v4-pro"}), "session_started"),
    ("[dsh] warn: telemetry disabled for headless profile", None),
    ("", None),
    (_dsh_line({"type": "status", "sessionId": DSH_SID, "status": "turn_start"}), "other"),
    (_dsh_line({"type": "text", "sessionId": DSH_SID, "text": "先读取 `src/app.py`。"}), "message"),
    (
        _dsh_line({"type": "tool_start", "sessionId": DSH_SID, "name": "read", "input": {"file_path": "src/app.py"}}),
        "tool_start",
    ),
    (
        _dsh_line({"type": "tool_end", "sessionId": DSH_SID, "name": "read", "isError": False, "output": "def main(): ..."}),
        "tool_end",
    ),
    (_dsh_line({"type": "tool_start", "sessionId": DSH_SID, "tool": "pwsh", "input": {"command": "pytest -q"}}), "tool_start"),
    (
        _dsh_line(
            {
                "type": "tool_end",
                "sessionId": DSH_SID,
                "tool": "pwsh",
                "isError": True,
                "output": "[sandbox: file access denied under read-only mode]",
            }
        ),
        "tool_end",
    ),
    (
        _dsh_line(
            {
                "type": "status",
                "sessionId": DSH_SID,
                "status": "turn_end",
                "reason": {"kind": "error", "error": {"message": "429 Too Many Requests: rate limit exceeded, retry after 30s"}},
            }
        ),
        "error",
    ),
    (_dsh_line({"type": "final", "sessionId": DSH_SID, "text": DSH_FINAL_TEXT}) + "\r\n", "final"),
    ('{"type":', None),
    ("[1, 2, 3]", None),
    ("null", None),
]


def test_dsh_parses_recorded_ndjson_stream() -> None:
    adapter = DeepSeekHarnessAdapter()
    events: list[NormalizedEvent] = []
    for line, expected_kind in DSH_RECORDED_STREAM:
        ev = adapter.parse_event_line(line)
        if expected_kind is None:
            assert ev is None, line
            continue
        assert ev is not None and ev.kind == expected_kind, (line, ev)
        assert ev.session_id == DSH_SID
        events.append(ev)

    assert [e.tool_name for e in events if e.kind == "tool_start"] == ["read", "pwsh"]
    assert [e.text for e in events if e.kind == "error"] == ["429 Too Many Requests: rate limit exceeded, retry after 30s"]
    assert [e.text for e in events if e.kind == "message"] == ["先读取 `src/app.py`。"]
    stdout_text = "\n".join(line for line, _ in DSH_RECORDED_STREAM)
    assert adapter.extract_final_text(events=events, stdout_text=stdout_text, last_message_file=None) == DSH_FINAL_TEXT

    variants = {
        _dsh_line({"type": "status", "reason": {"kind": "error", "error": "socket hang up"}}): ("error", "socket hang up"),
        _dsh_line({"type": "error", "message": "fatal: model not found"}): ("error", "fatal: model not found"),
        _dsh_line({"type": "failed", "error": "process crashed"}): ("error", "process crashed"),
        _dsh_line({"event": "session", "session_id": "alt-1"}): ("session_started", None),
        _dsh_line({"type": "TOOL_START", "name": "grep"}): ("tool_start", None),
        _dsh_line({"type": "session"}): ("other", None),
        _dsh_line({"type": "final", "result": {"ok": True}}): ("final", None),
    }
    for line, (kind, text) in variants.items():
        ev = adapter.parse_event_line(line)
        assert ev is not None and ev.kind == kind, (line, ev)
        if text is not None:
            assert ev.text == text
    alt = adapter.parse_event_line(_dsh_line({"event": "session", "session_id": "alt-1"}))
    assert alt is not None and alt.session_id == "alt-1"


def test_dsh_extract_final_text_fallback_chain() -> None:
    adapter = DeepSeekHarnessAdapter()
    msgs = [NormalizedEvent(kind="message", text="第一段"), NormalizedEvent(kind="message", text="第二段")]
    assert adapter.extract_final_text(events=msgs, stdout_text="raw", last_message_file=None) == "第一段第二段"
    finals = [
        NormalizedEvent(kind="final", text="旧终态"),
        *msgs,
        NormalizedEvent(kind="final", text=None),
        NormalizedEvent(kind="final", text="新终态"),
    ]
    assert adapter.extract_final_text(events=finals, stdout_text="raw", last_message_file=None) == "新终态"
    assert adapter.extract_final_text(events=[], stdout_text="  plain stdout \n", last_message_file=None) == "plain stdout"


@pytest.mark.parametrize("hostile", ["huge-int", "deep-nesting"])
def test_dsh_parse_event_line_never_raises_on_hostile_json(hostile: str) -> None:
    if hostile == "huge-int":
        limit = sys.get_int_max_str_digits()
        if limit == 0:
            pytest.skip("int max str digits limit disabled in this interpreter")
        line = '{"type":"text","text":"x","n":' + "7" * (limit + 10) + "}"
    else:
        line = '{"type":"text","x":' + "[" * 100_000 + "]" * 100_000 + "}"
    ev = DeepSeekHarnessAdapter().parse_event_line(line)
    assert ev is None or ev.kind in ("message", "other")


def test_dsh_overlay_read_only_vs_write_without_desktop_profile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DSH_HOME", str(tmp_path / "no_dsh_home"))
    ro = generate_dsh_overlay(cwd=tmp_path, read_only=True)
    rw = generate_dsh_overlay(cwd=tmp_path, read_only=False)
    ro_ids = [e["id"] for e in ro]
    rw_ids = [e["id"] for e in rw]
    assert len(ro_ids) == len(set(ro_ids)) and len(rw_ids) == len(set(rw_ids))  # no conflicting duplicate patches
    by_ro = {e["id"]: e for e in ro}
    by_rw = {e["id"]: e for e in rw}

    assert by_ro["sandbox-policy"]["config"] == {"mode": "read-only", "workspaceRoot": str(tmp_path.resolve())}
    assert by_rw["sandbox-policy"]["config"] == {"mode": "workspace-write", "workspaceRoot": str(tmp_path.resolve())}
    assert by_ro["permission"]["config"]["defaultPreset"] == "read-only"
    assert by_rw["permission"]["config"]["defaultPreset"] == "workspace-write"
    for by in (by_ro, by_rw):
        assert by["approval"]["config"] == {"policy": "never"}
        for pid in ("user-questions", "session-title-llm", "mcp-resources"):
            assert by[pid]["disabled"] is True
        for pid in ("authorization", "credentials", "deepseek-account"):
            assert by[pid]["disabled"] is False
    for tid in SHELL_TOOL_IDS:
        assert by_ro[tid]["disabled"] is True
    assert set(ro_ids) - set(rw_ids) == SHELL_TOOL_IDS
    assert set(rw_ids) - set(ro_ids) == set()
    assert "agent-default-model" not in by_ro and "llm-pi-ai" not in by_ro
    expected_plat = sys.platform if sys.platform in ("win32", "darwin") else None
    if expected_plat is not None:
        assert by_ro["deepseek-account"]["config"] == {"desktopPlatform": expected_plat}
    else:
        assert "config" not in by_ro["deepseek-account"]

    monkeypatch.setattr(sys, "platform", "linux")
    linux_ro = {e["id"]: e for e in generate_dsh_overlay(cwd=tmp_path, read_only=True)}
    assert "config" not in linux_ro["deepseek-account"]

    bare = {e["id"]: e for e in generate_dsh_overlay(cwd=tmp_path, read_only=True, model="deepseek-v4-flash", reuse_desktop_credentials=False)}
    assert not {"authorization", "credentials", "deepseek-account"} & set(bare)
    assert bare["agent-default-model"]["config"] == {"model": "deepseek-v4-flash"}
    sentinel = {e["id"] for e in generate_dsh_overlay(cwd=tmp_path, read_only=True, model="default")}
    assert "agent-default-model" not in sentinel

    patch_file = write_dsh_overlay_file(tmp_path / "o" / "dsh_overlay.yml", rw)
    assert yaml.safe_load(patch_file.read_text(encoding="utf-8")) == rw


DESKTOP_PATCH_YAML = """\
- id: agent-default-model
  config:
    model: deepseek-v4-pro
    reasoningEffort: high
- id: llm-pi-ai
  config:
    provider: deepseek
    baseUrl: https://api.deepseek.com
- id: oh-bros-mcp
  name: "@deepseek-ai/dsh-mcp-client"
  config:
    command: oh-bros-mcp
- id: custom-hook
  config:
    handler: !!js/function "function () { return 1; }"
- just-a-string
"""


def test_dsh_overlay_inherits_desktop_model_and_strips_mcp_plugins(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "dsh_home"
    desktop = home / "profiles" / "desktop" / "cordis.patch.yml"
    desktop.parent.mkdir(parents=True)
    desktop.write_text(DESKTOP_PATCH_YAML, encoding="utf-8")
    headless = home / "profiles" / "headless" / "cordis.yml"
    headless.parent.mkdir(parents=True)
    headless.write_text('- id: headless-mcp\n  name: "@acme/dsh-mcp-server-tools"\n', encoding="utf-8")
    monkeypatch.setenv("DSH_HOME", str(home))

    overlay = generate_dsh_overlay(cwd=tmp_path, read_only=False, model="deepseek-v4-flash", effort="max")
    ids = [e["id"] for e in overlay]
    assert len(ids) == len(set(ids))
    by = {e["id"]: e for e in overlay}
    assert by["agent-default-model"]["config"] == {"model": "deepseek-v4-flash", "reasoningEffort": "max"}
    assert by["llm-pi-ai"]["config"] == {"provider": "deepseek", "baseUrl": "https://api.deepseek.com"}
    assert by["oh-bros-mcp"] == {"id": "oh-bros-mcp", "disabled": True}
    assert by["headless-mcp"] == {"id": "headless-mcp", "disabled": True}
    assert "custom-hook" not in by  # unrelated (and `!!js`-tagged) desktop entries are never copied

    keep = {e["id"]: e for e in generate_dsh_overlay(cwd=tmp_path, read_only=True, model="default", effort="default")}
    assert keep["agent-default-model"]["config"] == {"model": "deepseek-v4-pro", "reasoningEffort": "high"}
    assert desktop.read_text(encoding="utf-8") == DESKTOP_PATCH_YAML  # desktop profile never mutated


@pytest.mark.parametrize("payload", ["::: not yaml [", "key: value\n", b"\xff\xfe\x00\x01garbage", "<dir>"])
def test_dsh_overlay_tolerates_corrupt_desktop_profile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, payload: str | bytes
) -> None:
    home = tmp_path / "dsh_home"
    target = home / "profiles" / "desktop" / "cordis.patch.yml"
    target.parent.mkdir(parents=True)
    if payload == "<dir>":
        target.mkdir()
    elif isinstance(payload, bytes):
        target.write_bytes(payload)
    else:
        target.write_text(payload, encoding="utf-8")
    monkeypatch.setenv("DSH_HOME", str(home))
    overlay = generate_dsh_overlay(cwd=tmp_path, read_only=True, model="deepseek-v4-pro", effort="high")
    by = {e["id"]: e for e in overlay}
    assert by["sandbox-policy"]["config"]["mode"] == "read-only"
    assert "llm-pi-ai" not in by
    assert by["agent-default-model"]["config"]["model"] == "deepseek-v4-pro"


def test_dsh_overlay_keeps_effort_without_desktop_profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DSH_HOME", str(tmp_path / "no_dsh_home"))
    by = {e["id"]: e for e in generate_dsh_overlay(cwd=tmp_path, read_only=True, model="deepseek-v4-pro", effort="max")}
    cfg = by.get("agent-default-model", {}).get("config", {})
    assert cfg.get("reasoningEffort") == "max", f"effort dropped: {cfg}"


@pytest.mark.parametrize(
    "access, fallback_write, resume_sid, expected_mode",
    [
        (AccessMode.READ_ONLY, False, None, "read-only"),
        (AccessMode.READ_ONLY, True, None, "read-only"),  # Read-only stays sandboxed with shell tools disabled.
        (AccessMode.WRITE, False, "ses-resume-1", "workspace-write"),
    ],
)
def test_dsh_build_invocation_overlay_argv_and_env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    access: AccessMode,
    fallback_write: bool,
    resume_sid: str | None,
    expected_mode: str,
) -> None:
    monkeypatch.setenv("DSH_HOME", str(tmp_path / "dsh_home"))
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "must-not-leak"))
    monkeypatch.setenv("OH_BROS_SECRET_KNOB", "1")
    monkeypatch.setenv("OH_BROS_DEPTH", "0")
    fake_bin = tmp_path / "dsh.exe"
    fake_bin.write_bytes(b"")
    work = tmp_path / "work"
    work.mkdir()
    attempt_dir = tmp_path / "attempt"
    agent = AgentRecord(
        agent_id="deepseek-harness",
        display_name="DeepSeek Harness",
        vendor="deepseek",
        family="deepseek",
        selected_binary=str(fake_bin),
        selected_entry_type="exe",
        version="0.2.1",
    )
    prompt = "只读审计：请勿修改任何文件 ✅"
    spec = DeepSeekHarnessAdapter().build_invocation(
        agent=agent,
        brief=_brief(access=access, write_scope=["src/"] if access == AccessMode.WRITE else None),
        prompt_text=prompt,
        cwd=work,
        attempt_dir=attempt_dir,
        model=None,
        effort=None,
        resume_session_id=resume_sid,
        fallback_write_sandbox=fallback_write,
    )
    overlay_path = attempt_dir / "dsh_overlay.yml"
    assert spec.argv[:6] == [str(fake_bin), "--profile", "headless", "--patch", str(overlay_path), "--json"]
    assert spec.argv[-1] == "-"
    if resume_sid:
        assert spec.argv[spec.argv.index("--session-id") + 1] == resume_sid
    else:
        assert "--session-id" not in spec.argv
    assert spec.cwd == work
    assert spec.stdin_bytes == prompt.encode("utf-8")
    assert spec.env["OH_BROS_DEPTH"] == "1"
    assert spec.env["PYTHONUTF8"] == "1"
    assert [k for k in spec.env if k.startswith("OH_BROS_") and k != "OH_BROS_DEPTH"] == []

    by = {e["id"]: e for e in yaml.safe_load(overlay_path.read_text(encoding="utf-8"))}
    assert by["sandbox-policy"]["config"] == {"mode": expected_mode, "workspaceRoot": str(work.resolve())}
    assert by["permission"]["config"]["defaultPreset"] == expected_mode
    disabled_shell = {t for t in SHELL_TOOL_IDS if by.get(t, {}).get("disabled") is True}
    assert disabled_shell == (SHELL_TOOL_IDS if expected_mode == "read-only" else set())


def test_dsh_cmd_shim_direct_launch_and_cmd_fallback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DSH_HOME", str(tmp_path / "dsh_home"))
    adapter = DeepSeekHarnessAdapter()

    def _agent(binary: Path) -> AgentRecord:
        return AgentRecord(
            agent_id="deepseek-harness",
            display_name="DeepSeek Harness",
            vendor="deepseek",
            family="deepseek",
            selected_binary=str(binary),
            selected_entry_type="cmd",
        )

    def _spec(binary: Path, name: str) -> Any:
        return adapter.build_invocation(
            agent=_agent(binary),
            brief=_brief(),
            prompt_text="p",
            cwd=tmp_path,
            attempt_dir=tmp_path / name,
            model=None,
            effort=None,
            resume_session_id=None,
            fallback_write_sandbox=False,
        )

    odd = tmp_path / "odd" / "dsh.cmd"
    odd.parent.mkdir()
    odd.write_bytes(b"@echo off\r\nnode cli.js %*\r\n")
    fallback = _spec(odd, "a1")
    assert fallback.argv[:5] == ["cmd", "/d", "/s", "/c", str(odd)]
    assert any("Fallback" in note for note in fallback.notes)

    if not IS_WINDOWS:
        return
    root = tmp_path / "DeepSeek Harness"
    (root / "bin").mkdir(parents=True)
    (root / "resources").mkdir()
    exe = root / "DeepSeek Harness.exe"
    exe.write_bytes(b"")
    cli_js = root / "resources" / "cli.js"
    cli_js.write_text("// cli", encoding="utf-8")
    shim = root / "bin" / "dsh.cmd"
    shim.write_bytes(
        b'@echo off\r\nset "ELECTRON_RUN_AS_NODE=1"\r\n'
        b'"%~dp0..\\DeepSeek Harness.exe" --expose-internals "%~dp0..\\resources\\cli.js" %*\r\n'
    )
    direct = _spec(shim, "a2")
    assert direct.argv[:3] == [str(exe.resolve()), "--expose-internals", str(cli_js.resolve())]
    assert direct.argv[3:5] == ["--profile", "headless"]
    assert direct.env["ELECTRON_RUN_AS_NODE"] == "1"
    assert any("directly" in note for note in direct.notes)


DSH_E2E_FINAL_TEXT = "## Status\ndone\n\n## Summary\n混沌 DSH 端到端通过。\n\n## Findings\n- none\n\n## Open Questions\n- none"

# Fake `dsh` emitting the recorded NDJSON event shapes; records argv/env/overlay for assertions.
FAKE_DSH_SOURCE = r'''
import json
import os
import sys
from pathlib import Path


def main() -> int:
    argv = sys.argv[1:]
    prompt = sys.stdin.buffer.read().decode("utf-8", errors="replace")
    patch_text = ""
    if "--patch" in argv:
        patch_text = Path(argv[argv.index("--patch") + 1]).read_text(encoding="utf-8")
    scenario = os.environ.get("CHAOS_DSH_SCENARIO", "ok")
    trace = {
        "argv": argv,
        "cwd": os.getcwd(),
        "depth": os.environ.get("OH_BROS_DEPTH"),
        "leaked_data_dir": "OH_BROS_DATA_DIR" in os.environ,
        "pythonutf8": os.environ.get("PYTHONUTF8"),
        "prompt_has_goal": "混沌目标" in prompt,
        "patch_text": patch_text,
    }
    Path(os.environ["CHAOS_DSH_TRACE"]).write_text(json.dumps(trace, ensure_ascii=False), encoding="utf-8")
    sid = "ses-chaos-" + scenario
    events = [
        {"type": "session", "sessionId": sid, "cwd": os.getcwd()},
        {"type": "status", "sessionId": sid, "status": "turn_start"},
        {"type": "tool_start", "sessionId": sid, "name": "read", "input": {"file_path": "hello.txt"}},
        {"type": "tool_end", "sessionId": sid, "name": "read", "isError": False},
        {"type": "text", "sessionId": sid, "text": "部分输出"},
    ]
    if scenario == "ok":
        events.append({"type": "status", "sessionId": sid, "status": "turn_end", "reason": {"kind": "completed"}})
        events.append({"type": "final", "sessionId": sid, "text": "## Status\ndone\n\n## Summary\n混沌 DSH 端到端通过。\n\n## Findings\n- none\n\n## Open Questions\n- none"})
    elif scenario == "provider_error":
        error = json.loads(os.environ["CHAOS_DSH_ERROR"])
        events.append({"type": "status", "sessionId": sid, "phase": "turn_end", "reason": {"kind": "error", "error": error}})
    else:
        events.append({"type": "status", "sessionId": sid, "status": "turn_end", "reason": {"kind": "error", "error": {"message": "provider stream aborted mid-turn"}}})
    out = sys.stdout.buffer
    out.write(b"[dsh] headless profile ready\n")
    for ev in events:
        out.write(json.dumps(ev, ensure_ascii=False).encode("utf-8") + b"\n")
    out.flush()
    if scenario == "provider_error" and os.environ.get("CHAOS_DSH_STDERR"):
        print(os.environ["CHAOS_DSH_STDERR"], file=sys.stderr)
        return int(os.environ.get("CHAOS_DSH_EXIT", "1"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
'''


def _make_fake_dsh_launcher(base: Path) -> tuple[Path, str]:
    base.mkdir(parents=True, exist_ok=True)
    script = base / "fake_dsh.py"
    script.write_text(FAKE_DSH_SOURCE, encoding="utf-8")
    if IS_WINDOWS:
        # No `%~dp0` on the launch line -> exercises the adapter's controlled `cmd /d /s /c` fallback path.
        launcher = base / "fake-dsh.cmd"
        launcher.write_bytes(f'@echo off\r\n"{sys.executable}" "{script}" %*\r\n'.encode("utf-8"))
        return launcher, "cmd"
    launcher = base / "fake-dsh"
    launcher.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{script}" "$@"\n', encoding="utf-8")
    launcher.chmod(0o755)
    return launcher, "exe"


def _run_fake_dsh_task(
    paths: OhBrosPaths,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
    *,
    launcher_subdir: str = "",
) -> tuple[TaskExecutionResult, Ledger, str, Path]:
    if IS_WINDOWS and not launcher_subdir and " " in str(tmp_path):
        pytest.skip("basetemp contains a space: cmd /s fallback quoting bug, see test_dsh_cmd_fallback_survives_spaced_launcher_path")
    proj = tmp_path / "proj"
    proj.mkdir()
    (proj / "hello.txt").write_text("你好 DSH\n", encoding="utf-8")
    (proj / ".oh-bros.yaml").write_text("version: 1\nhydration:\n  mode: none\n", encoding="utf-8")
    launcher, entry_type = _make_fake_dsh_launcher(tmp_path / launcher_subdir if launcher_subdir else tmp_path)
    trace = tmp_path / "dsh_trace.json"
    monkeypatch.setenv("CHAOS_DSH_TRACE", str(trace))
    monkeypatch.setenv("CHAOS_DSH_SCENARIO", scenario)
    ledger = Ledger(paths.db_path)
    ledger.save_agent_record(
        AgentRecord(
            agent_id="deepseek-harness",
            display_name="DeepSeek Harness (fake)",
            vendor="deepseek",
            family="deepseek",
            selected_binary=str(launcher),
            selected_entry_type=entry_type,
            version="0.2.1-chaos",
            health=HealthLevel.L3,
            auth_state=AuthState.VERIFIED,
            default_model="deepseek-v4-pro",
        )
    )
    tid = _prep(
        ledger,
        f"r-dsh-{scenario}",
        "q1",
        agent_id="deepseek-harness",
        family="deepseek",
        project_root=str(proj),
        role=TaskRole.EXPLORE,
        goal="混沌目标：读取 hello.txt 并汇报",
    )
    res = execute_task(tid, paths=paths)
    return res, ledger, tid, trace


def test_dsh_runner_end_to_end_with_recorded_stream(
    oh_env: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    res, ledger, tid, trace_file = _run_fake_dsh_task(oh_env, tmp_path, monkeypatch, "ok")
    assert res.state == TaskState.SUCCEEDED, res.observed.failure_detail
    assert res.observed.exit_code == 0 and res.observed.failure_kind == FailureKind.NONE
    assert res.observed.session_id == "ses-chaos-ok"
    assert res.observed.tool_use_count == 1
    assert res.observed.scope_violations == []
    assert res.claimed.status == "done" and "端到端通过" in res.claimed.summary
    assert res.observed.report_artifact_ref is not None and res.observed.events_artifact_ref is not None
    assert Path(res.observed.report_artifact_ref).read_text(encoding="utf-8") == DSH_E2E_FINAL_TEXT
    events_text = Path(res.observed.events_artifact_ref).read_text(encoding="utf-8")
    assert "ses-chaos-ok" in events_text and "[dsh] headless profile ready" in events_text
    row = ledger.get_task(tid)
    assert row is not None and row["state"] == "succeeded" and row["session_id"] == "ses-chaos-ok"

    trace = json.loads(trace_file.read_text(encoding="utf-8"))
    argv = trace["argv"]
    assert argv[:3] == ["--profile", "headless", "--patch"]
    assert Path(argv[3]).name == "dsh_overlay.yml"
    assert argv[4:] == ["--json", "-"]
    assert trace["depth"] == "1" and trace["leaked_data_dir"] is False and trace["pythonutf8"] == "1"
    assert trace["prompt_has_goal"] is True
    overlay = {e["id"]: e for e in yaml.safe_load(trace["patch_text"])}
    sandbox = overlay["sandbox-policy"]["config"]
    assert sandbox["mode"] == "read-only"
    assert os.path.normcase(os.path.normpath(sandbox["workspaceRoot"])) == os.path.normcase(os.path.normpath(trace["cwd"]))
    assert all(overlay[t]["disabled"] is True for t in SHELL_TOOL_IDS)


def test_dsh_turn_end_error_is_not_recorded_as_success(
    oh_env: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    res, _, _, _ = _run_fake_dsh_task(oh_env, tmp_path, monkeypatch, "turn_error")
    assert res.state != TaskState.SUCCEEDED, (
        f"aborted DSH turn committed as {res.state.value} (failure_kind={res.observed.failure_kind.value})"
    )


@pytest.mark.parametrize(("code", "message"), [
    ("STREAM_CLOSED", "DeepSeek Messages stream ended before message_stop"),
    ("TRANSPORT", "DeepSeek Messages transport failed"),
])
def test_dsh_transport_errors_do_not_trip_breaker(
    oh_env: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: str, message: str,
) -> None:
    monkeypatch.setenv("CHAOS_DSH_ERROR", json.dumps({"code": code, "message": message}))
    first, ledger, _, _ = _run_fake_dsh_task(oh_env, tmp_path, monkeypatch, "provider_error")
    tid = _prep(ledger, first.run_id, "q2", agent_id="deepseek-harness", family="deepseek",
                project_root=str(tmp_path / "proj"), role=TaskRole.EXPLORE)
    second = execute_task(tid, paths=oh_env)
    for result in (first, second):
        assert result.state == TaskState.FAILED
        assert result.observed.failure_kind == FailureKind.TRANSIENT_ERROR, result.observed.failure_detail
    assert all(b.state == BreakerState.CLOSED and b.retry_count == 0 for b in ledger.list_breakers())


@pytest.mark.parametrize(("error", "stderr", "rc", "expected"), [
    ({"code": "TRANSPORT", "message": "HTTP 402"}, "", 0, FailureKind.QUOTA_EXHAUSTED),
    ({"code": "TRANSPORT", "message": "network error"}, "HTTP 402", 1, FailureKind.QUOTA_EXHAUSTED),
    ({"code": "STREAM_CLOSED", "message": "connection ended"}, "HTTP 429", 1, FailureKind.RATE_LIMITED),
    ({"code": "STREAM_CLOSED", "message": "connection ended"}, "HTTP 429", 0, FailureKind.RATE_LIMITED),
    ({"code": "TRANSPORT", "message": "HTTP 401"}, "", 0, FailureKind.AUTH_EXPIRED),
    ({"code": "TRANSPORT", "message": "CreateProcessAsUserW failed"}, "", 0, FailureKind.SANDBOX_BROKEN),
    ({"code": "TRANSPORT", "message": "connection ended"}, "CreateProcessAsUserW failed", 0, FailureKind.SANDBOX_BROKEN),
    ({"code": "TRANSPORT", "message": "interrupted req-1429"}, "", 0, FailureKind.TRANSIENT_ERROR),
    ({"code": "TRANSPORT", "message": "interrupted req-abc429"}, "", 0, FailureKind.TRANSIENT_ERROR),
    ({"detail": "HTTP 402"}, "", 0, FailureKind.QUOTA_EXHAUSTED),
    ({}, "", 0, FailureKind.CRASH),
    ({"message": "Unknown TRANSPORT configuration"}, "", 0, FailureKind.CRASH),
])
def test_dsh_transport_error_precedence(
    oh_env: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    error: dict[str, str], stderr: str, rc: int, expected: FailureKind,
) -> None:
    monkeypatch.setenv("CHAOS_DSH_ERROR", json.dumps(error))
    monkeypatch.setenv("CHAOS_DSH_STDERR", stderr)
    monkeypatch.setenv("CHAOS_DSH_EXIT", str(rc))
    result, _, _, _ = _run_fake_dsh_task(oh_env, tmp_path, monkeypatch, "provider_error")
    assert result.observed.failure_kind == expected, result.observed.failure_detail


@pytest.mark.skipif(not IS_WINDOWS, reason="cmd.exe `/s` quote stripping is Windows-only")
def test_dsh_cmd_fallback_survives_spaced_launcher_path(
    oh_env: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    res, _, _, _ = _run_fake_dsh_task(oh_env, tmp_path, monkeypatch, "ok", launcher_subdir="dsh shim dir")
    assert res.state == TaskState.SUCCEEDED, f"spaced launcher never ran: {res.observed.failure_detail}"


# ─────────────────────────────────────────────────────────────────────────────
# F. Runner / watchdog / report-parser robustness (`oh-bros exec` path)
# ─────────────────────────────────────────────────────────────────────────────


def test_runner_crash_after_claim_does_not_orphan_running_task(oh_env: OhBrosPaths, tmp_path: Path) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    (proj / "a.txt").write_text("x\n", encoding="utf-8")
    (proj / ".oh-bros.yaml").write_text("version: 1\nhydration:\n  mode: none\n", encoding="utf-8")
    ledger = Ledger(oh_env.db_path)
    ledger.save_agent_record(
        AgentRecord(
            agent_id="ghost-agent",  # cached record exists, but no adapter / custom_agents.yaml entry anymore
            display_name="ghost",
            vendor="ghost",
            family="ghost",
            selected_binary=sys.executable,
            selected_entry_type="exe",
            version="1.0",
            health=HealthLevel.L2,
        )
    )
    tid = _prep(ledger, "r-crash", "q1", agent_id="ghost-agent", family="ghost", project_root=str(proj), role=TaskRole.EXPLORE)
    try:
        execute_task(tid, paths=oh_env)
    except KeyError:
        pass  # surfacing the adapter error is fine; leaving the ledger inconsistent is not
    row = ledger.get_task(tid)
    assert row is not None
    assert row["state"] != TaskState.RUNNING.value, "crashed attempt left the task RUNNING with no live runner"


def test_watchdog_tool_idle_timer_tracks_activity_not_tool_start() -> None:
    wd = ActivityWatchdog(total_timeout_s=3600.0, tool_idle_timeout_s=90.0, reasoning_timeout_s=420.0)
    wd.mark_event(event_type="tool_start")
    now = time.monotonic()
    wd.started_at = now - 200.0
    wd.tool_started_at = now - 120.0  # long-running tool call (e.g. full pytest run)...
    wd.last_event_at = now - 1.0  # ...that streamed progress one second ago
    hit, reason = wd.check()
    assert not hit, f"active tool call killed by watchdog ({reason})"


@pytest.mark.parametrize("hostile", ["huge-int", "deep-nesting"])
def test_report_parser_never_raises_on_hostile_json(hostile: str) -> None:
    if hostile == "huge-int":
        limit = sys.get_int_max_str_digits()
        if limit == 0:
            pytest.skip("int max str digits limit disabled in this interpreter")
        text = '{"status":"done","summary":"x","n":' + "9" * (limit + 10) + "}"
    else:
        text = '{"status":"done","x":' + "[" * 100_000 + "]" * 100_000 + "}"
    rep = parse_claimed_report(text)
    assert rep.status in ("done", "unknown")
