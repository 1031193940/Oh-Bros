"""Mission Queue Wave 1 — schema, execution identity and shared lease scheduling."""

from __future__ import annotations

import os
import sqlite3
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace

import pytest

from oh_bros.contracts import TaskBrief
from oh_bros.storage import sqlite_ledger
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, normalize_project_root
from oh_bros.workspace import project_root
from oh_bros.workspace.project_root import resolve_logical_workspace_root, resolve_workspace_root_info

VERSION = "SELECT value FROM schema_meta WHERE key='version'"
ROOT = "project"
ISOLATION = "detached"


@pytest.fixture
def db(tmp_path):
    return Ledger(tmp_path / "queue.sqlite")


def card(db, item="a", **fields):
    return db.create_queue_item(
        item_id=item, norm_project_root=normalize_project_root(ROOT), prompt="Implement", sort_key=10, **fields,
    )


def running(db, *, creating=False, item="a", path=ISOLATION):
    return card(
        db, item, state="running", dispatch_token=f"dt-{item * 16}", dispatch_gen=2,
        dispatch_phase="creating" if creating else "active", isolation_path=path,
        dispatch_deadline="2026-12-23T00:00:45.000Z" if creating else None,
        conversation_id=None if creating else f"owner-{item}",
    )


def prepare(db, run, root, *, request="first", write=False, logical=None):
    brief = TaskBrief(goal="Inspect", access="write", write_scope=["a.py"]) if write else TaskBrief(goal="Inspect")
    row, _ = db.prepare_task(
        run_id=run, request_id=request, project_root=str(root), logical_workspace_root=logical,
        brief=brief, agent_id="worker", family="test", model=None, effort=None,
    )
    return row["task_id"]


def test_v7_tables_indexes_defaults_and_checks(db):
    assert sqlite_ledger.SCHEMA_VERSION == 7
    default = db.get_queue_global_config()
    assert (default["singleton_id"], default["max_concurrent"], default["paused"]) == (1, 1, 0)
    queued = card(db)
    assert (queued["state"], queued["defer_reason"], queued["dispatch_phase"]) == ("queued", "", "")
    assert (queued["ignored_blockers_json"], queued["revision"], queued["dispatch_gen"]) == ("[]", 0, 0)
    assert (queued["scope_released"], queued["last_verified_ok"], queued["requeue_requested"]) == (0, 0, 0)
    assert queued["created_at"] == queued["updated_at"]
    assert queued["created_at"].endswith("Z") and len(queued["created_at"]) == 24
    db.ensure_run("r", ROOT)
    with db._tx() as conn:
        assert conn.execute(VERSION).fetchone()[0] == "7"
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"queue_global_config", "queue_workspace_policies", "queue_items", "queue_item_scopes"} <= tables
        for index, columns in {
            "idx_queue_pick": "state sort_key item_id",
            "idx_queue_occupancy": "norm_project_root state scope_released",
            "idx_queue_deadline": "dispatch_phase dispatch_deadline",
            "idx_queue_scope_path": "relpath scope_kind",
            "idx_lease_queue_priority": "bucket_key -priority ticket",
        }.items():
            actual = [("-" if r["desc"] else "") + r["name"]
                      for r in conn.execute(f"PRAGMA index_xinfo({index})") if r["key"]]
            assert actual == columns.split()
        for table, invalid in {
            "queue_global_config": ["singleton_id=2", "max_concurrent=0", "max_concurrent=3", "paused=2"],
            "queue_workspace_policies": ["paused=-1"],
            "runs": ["origin_kind='background'"],
            "queue_items": [
                "state='unknown'", "state='deferred', defer_reason='unknown'", "state='deferred'",
                "defer_reason='manual_hold'", "scope_released=2", "dispatch_gen=-1", "last_verified_ok=2",
                "state='handed_off', outcome='other'", "state='handed_off'", "outcome='review'",
                "requeue_requested=1", "dispatch_phase='active'", "dispatch_deadline='later'", "state='running'",
            ],
        }.items():
            for assignment in invalid:
                with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
                    conn.execute(f"UPDATE {table} SET {assignment}")
        for reason in ("manual_hold", "waiting_conflict", "waiting_dirty_workspace", "missing_project_binding"):
            conn.execute("UPDATE queue_items SET state='deferred', defer_reason=?", (reason,))
        for outcome in ("review", "decision", "interrupted"):
            conn.execute("UPDATE queue_items SET state='handed_off', defer_reason='', outcome=?", (outcome,))
        conn.execute("UPDATE queue_items SET state='deleted', outcome=NULL")
        for field in ("run_id", "replaced_item_id", "norm_project_root"):
            with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
                conn.execute(f"UPDATE queue_items SET {field}='missing'")


@pytest.mark.parametrize("creating", [True, False])
def test_running_checks_and_unique_dispatch_identity(db, creating):
    running(db, creating=creating)
    invalid = [
        "dispatch_token=NULL", "dispatch_gen=0", "scope_released=1", "requeue_requested=2",
        "dispatch_phase=''", "dispatch_phase='other'", "state='queued'",
        "conversation_id='early'" if creating else "conversation_id=NULL",
        "dispatch_deadline=NULL" if creating else "dispatch_deadline='late'",
    ]
    with db._tx() as conn:
        for change in invalid:
            with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
                conn.execute(f"UPDATE queue_items SET {change}")
    with pytest.raises(sqlite3.IntegrityError, match="UNIQUE"):
        card(db, "b", dispatch_token="dt-" + "a" * 16)
    if not creating:
        with pytest.raises(sqlite3.IntegrityError, match="UNIQUE"):
            card(db, "b", conversation_id="owner-a")
    card(db, "copy", replaced_item_id="a")
    with pytest.raises(sqlite3.IntegrityError, match="UNIQUE"):
        card(db, "copy2", replaced_item_id="a")


def test_atomic_scope_replacement_closed_intervals_and_cascade(db):
    card(db)
    kinds = ("symbol_span", "module_header_span", "public_sig_write", "public_sig_read", "whole_file", "whole_repo")
    scopes = [dict(scope_kind=k, source="estimated") for k in kinds]
    valid = dict(scope_kind="symbol_span", relpath="a.py", symbol_key="x", start_line=1, end_line=1, source="measured")
    db.replace_queue_item_scopes("a", [*scopes, valid])
    before = db.list_queue_item_scopes("a")
    assert [s["ordinal"] for s in before] == list(range(7))
    assert before[-1] == dict(valid, item_id="a", ordinal=6)
    for changes in (dict(start_line=None), dict(end_line=None), dict(start_line=0), dict(start_line=2),
                    dict(source="unknown"), dict(scope_kind="unknown"), dict(ordinal=0)):
        with pytest.raises(sqlite3.IntegrityError):
            db.replace_queue_item_scopes("a", [valid, {**valid, **changes}])
        assert db.list_queue_item_scopes("a") == before
    with db._tx(immediate=True) as conn:
        conn.execute("DELETE FROM queue_items WHERE item_id='a'")
    assert db.list_queue_item_scopes("a") == []


def test_config_survives_reopen_upsert_and_enqueue(db):
    config = db.update_queue_global_config(max_concurrent=2, paused=True, cooldown_reason="busy")
    root = normalize_project_root(ROOT)
    db.upsert_queue_workspace_policy(root, ROOT, paused=True, p4_staging_client="staging")
    policy = db.upsert_queue_workspace_policy(root, ROOT, last_seen_head="new")
    assert policy["paused"] == 1 and policy["p4_staging_client"] == "staging"
    card(db, "b")
    card(db, "a")
    card(db, "c", state="deferred", defer_reason="manual_hold")
    for _ in range(2):
        db = Ledger(db.db_path)
        assert db.get_queue_global_config() == config
        assert db.get_queue_workspace_policy(root) == policy
        assert [q["item_id"] for q in db.list_queue_items(norm_project_root=root, state="queued")] == ["a", "b"]
    with pytest.raises(ValueError):
        card(db, "untrusted", last_verified_ok=1)


def test_real_v6_layout_rolls_back_and_upgrades_without_resetting_rows(db):
    tid = prepare(db, "old", ROOT)
    ticket = db.enqueue_task_wait(task_id=tid, bucket_key="shared", pid=os.getpid())
    original_task = db.get_task(tid)
    # Restore all affected tables to their v6 shape, including the original seven-column ticket.
    with closing(sqlite3.connect(db.db_path)) as conn, conn:
        conn.executescript("""
            DROP TABLE queue_item_scopes;
            DROP TABLE queue_items;
            DROP TABLE queue_workspace_policies;
            DROP TABLE queue_global_config;
            DROP INDEX idx_lease_queue_priority;
            ALTER TABLE lease_queue DROP COLUMN priority;
            ALTER TABLE runs DROP COLUMN owner_conversation_id;
            ALTER TABLE runs DROP COLUMN origin_kind;
            ALTER TABLE runs DROP COLUMN queue_item_id;
            ALTER TABLE runs DROP COLUMN queue_dispatch_gen;
            ALTER TABLE runs DROP COLUMN logical_workspace_root;
            UPDATE schema_meta SET value='6' WHERE key='version';
            CREATE TRIGGER reject_version BEFORE INSERT ON schema_meta
                BEGIN SELECT RAISE(ABORT, 'migration failure'); END;
        """)
        schema = "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
        before = conn.execute(schema).fetchall()
        run = conn.execute("SELECT * FROM runs").fetchone()
        old_ticket = conn.execute("SELECT * FROM lease_queue").fetchone()
        assert old_ticket[0] == ticket and len(old_ticket) == 7
        with pytest.raises(sqlite3.IntegrityError, match="migration failure"):
            Ledger(db.db_path)
        assert conn.execute(VERSION).fetchone() == ("6",)
        assert conn.execute(schema).fetchall() == before
        conn.execute("DROP TRIGGER reject_version")
    for _ in range(2):
        db = Ledger(db.db_path)
        assert db.get_task(tid) == original_task
        with db._tx() as conn:
            assert conn.execute(VERSION).fetchone()[0] == "7"
            assert tuple(conn.execute("SELECT * FROM runs").fetchone()) == (*run, "", "interactive", "", 0, "")
            assert tuple(conn.execute("SELECT * FROM lease_queue").fetchone()) == (*old_ticket, 0)
            assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
            assert conn.execute("SELECT COUNT(*) FROM queue_global_config").fetchone()[0] == 1
            assert conn.execute("PRAGMA index_info(idx_lease_queue_priority)").fetchall()


def test_git_root_hint_cache_and_logical_writer_limit(db, monkeypatch):
    repo = Path(ROOT).resolve()
    child = repo / "src" / "pkg"
    child.mkdir(parents=True)
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    calls = []
    git = project_root._run_git

    def probe(path, args, **kwargs):
        calls.append((path, args))
        return git(path, args, **kwargs)

    monkeypatch.setattr(project_root, "_run_git", probe)
    monkeypatch.setattr(project_root, "time", SimpleNamespace(monotonic=lambda: 0.0))
    info = resolve_workspace_root_info(child)
    norm = normalize_project_root(repo)
    assert info.project_root == repo and info.norm_project_root == norm and info.subdir_hint == "src/pkg"
    assert resolve_logical_workspace_root(child / ".." / "pkg") == norm
    assert calls == [(child, ["rev-parse", "--show-toplevel"])]
    assert resolve_workspace_root_info(repo).subdir_hint == ""
    running(db)
    assert resolve_logical_workspace_root(ISOLATION, db) == norm
    parent = prepare(db, "parent", repo, write=True)
    sub = prepare(db, "child", child, write=True, logical=info.norm_project_root)
    isolated = prepare(db, "isolated", ISOLATION, write=True)
    other = prepare(db, "other", "elsewhere", write=True)
    # Historical empty logical roots still participate on both sides of the comparison.
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE runs SET logical_workspace_root='' WHERE run_id='parent'")
    kw = dict(pid=os.getpid(), max_parallel_writers=1)
    _, slot = db.try_claim_attempt_fence(task_id=parent, **kw)
    assert db.try_claim_attempt_fence(task_id=sub, **kw) is None
    assert db.try_claim_attempt_fence(task_id=isolated, **kw) is None
    assert db.try_claim_attempt_fence(task_id=other, **kw)
    db.release_lease(slot)
    assert db.try_claim_attempt_fence(task_id=isolated, **kw)
    assert db.try_claim_attempt_fence(task_id=sub, **kw) is None


def test_perforce_mapping_cached_by_client_and_expires(tmp_path, monkeypatch):
    child = tmp_path / "src"
    child.mkdir()
    calls = []
    clock = [0.0]
    monkeypatch.setattr(project_root, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(project_root, "_run_git", lambda *a, **kw: subprocess.CompletedProcess([], 1))

    def p4(path):
        calls.append(path)
        return True, tmp_path, "client"

    monkeypatch.setattr(project_root, "detect_p4_repo", p4)
    info = resolve_workspace_root_info(child)
    assert info.norm_project_root == normalize_project_root(tmp_path) and info.subdir_hint == "src"
    assert resolve_workspace_root_info(child) == info and calls == [child]
    monkeypatch.setenv("P4CLIENT", "new-client")
    assert resolve_workspace_root_info(child) == info and len(calls) == 2
    clock[0] += project_root._ROOT_TTL_SECONDS
    assert resolve_workspace_root_info(child) == info and len(calls) == 3
    with pytest.raises(ValueError):
        resolve_workspace_root_info(child, detected_root=tmp_path / "unrelated")


@pytest.mark.parametrize("creating", [True, False])
def test_isolation_binding_pointer_replay_and_handoff(db, creating):
    item = running(db, creating=creating)
    real = item["norm_project_root"]
    execution = normalize_project_root(ISOLATION)
    wrong = normalize_project_root("wrong")
    first = db.ensure_run("one", ISOLATION, logical_workspace_root=wrong)
    assert db.get_queue_item("a")["run_id"] == "one"
    prepare(db, "two", ISOLATION, logical=wrong)
    for run in (first, db.get_run("two")):
        assert run["project_root"] == ISOLATION and run["norm_project_root"] == execution
        assert run["logical_workspace_root"] == real and run["origin_kind"] == "queue"
        assert (run["queue_item_id"], run["queue_dispatch_gen"]) == ("a", 2)
        assert run["owner_conversation_id"] == ("" if creating else "owner-a")
        assert not db.bind_interactive_run_owner(run["run_id"], "owner-a")
    assert db.ensure_run("one", ISOLATION) == first
    assert db.get_queue_item("a")["run_id"] == "two"
    with db._tx(immediate=True) as conn:
        conn.execute("""UPDATE queue_items SET state='handed_off', outcome='review', dispatch_phase='',
                        dispatch_deadline=NULL, conversation_id='owner-a'""")
    assert resolve_logical_workspace_root(ISOLATION, db) == real
    third = db.ensure_run("three", ISOLATION, logical_workspace_root=wrong)
    prepare(db, "four", ISOLATION, logical=wrong)
    for run in (third, db.get_run("four")):
        assert run["logical_workspace_root"] == real and run["norm_project_root"] == execution
        assert run["origin_kind"] == "interactive" and run["owner_conversation_id"] == ""
        assert run["queue_item_id"] == "" and run["queue_dispatch_gen"] == 0
    assert db.get_queue_item("a")["run_id"] == "two"
    assert db.get_run("one") == first
    assert {r["run_id"] for r in db.list_queue_runs("a", 2)} == {"one", "two"}
    assert db.list_queue_runs("a", 1) == []
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE queue_items SET scope_released=1")
    assert resolve_logical_workspace_root(ISOLATION, db) == execution
    assert db.ensure_run("five", ISOLATION, logical_workspace_root=wrong)["logical_workspace_root"] == wrong


def test_requeue_blocks_new_runs_and_tasks_but_preserves_replay(db):
    running(db)
    tid = prepare(db, "original", ISOLATION)
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE queue_items SET requeue_requested=1")
    with pytest.raises(ConflictError, match="requeue_requested"):
        db.ensure_run("early", ISOLATION)
    with pytest.raises(ConflictError, match="requeue_requested"):
        prepare(db, "new", ISOLATION)
    with pytest.raises(ConflictError, match="requeue_requested"):
        prepare(db, "original", ISOLATION, request="new")
    assert prepare(db, "original", ISOLATION) == tid
    assert not db.get_run("early") and not db.get_run("new")
    assert len(db.list_tasks("original")) == 1
    assert db.get_queue_item("a")["run_id"] == "original"


def test_interactive_owner_cas_across_connections(db):
    db.ensure_run("r", ROOT)
    barrier = Barrier(2)

    def bind(owner):
        barrier.wait(timeout=10)
        return db.bind_interactive_run_owner("r", owner)

    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(bind, ["alice", "bob"]))
    assert sorted(results) == [False, True]
    owner = db.get_run("r")["owner_conversation_id"]
    assert owner == ("alice" if results[0] else "bob")
    assert db.bind_interactive_run_owner("r", owner)
    assert not db.bind_interactive_run_owner("r", "other")
    assert not db.bind_interactive_run_owner("unknown", owner)
    assert db.get_run("r")["owner_conversation_id"] == owner


@pytest.mark.parametrize("channel", [True, False], ids=["fenced-channel", "queued-claim"])
def test_foreground_priority_then_aging_with_stable_heartbeat(db, monkeypatch, channel):
    now = datetime(2026, 12, 23, tzinfo=timezone.utc)
    monkeypatch.setattr(sqlite_ledger, "_now", lambda: now)
    running(db)
    back = prepare(db, "background", ISOLATION)
    front = prepare(db, "front", ROOT)
    next_front = prepare(db, "next", ROOT)
    pid = os.getpid()
    if channel:
        for tid in (back, front, next_front):
            assert db.try_claim_attempt_fence(task_id=tid, pid=pid, lease_ttl_s=600)[0] == 1

    def claim(tid, limit=1):
        kw = dict(task_id=tid, pid=pid, bucket_key="shared", max_global=limit, max_bucket=1,
                  queue_ttl_s=180, lease_ttl_s=600)
        if channel:
            return db.try_acquire_channel_lease(attempt=1, **kw)
        result = db.try_claim_queued_attempt(**kw)
        return result[1] if result else None

    if not channel:
        db.enqueue_task_wait(task_id=back, bucket_key="shared", pid=pid, ttl_s=180)
    assert claim(back, 0) is None
    original, = db.list_lease_queue()
    assert original["priority"] == 0
    now += timedelta(seconds=60)
    if not channel:
        assert db.enqueue_task_wait(task_id=back, bucket_key="shared", pid=pid, ttl_s=180) == original["ticket"]
    assert claim(back, 0) is None
    now += timedelta(seconds=59)
    slot = claim(front)
    assert slot and claim(back) is None
    assert claim(next_front) is None
    assert [(q["task_id"], q["priority"]) for q in db.list_lease_queue()] == [(next_front, 1), (back, 0)]
    assert db.get_queue_status(back)["queue_pos"] == 1
    now += timedelta(seconds=1)
    assert claim(next_front) is None  # aging never preempts the running slot
    aged = db.list_lease_queue()[0]
    assert aged["priority"] == 1 and aged["ticket"] == original["ticket"]
    assert aged["enqueued_at"] == original["enqueued_at"] and aged["heartbeat_at"] != original["heartbeat_at"]
    assert db.get_queue_status(back)["queue_pos"] == 0
    db.release_lease(slot)
    assert claim(next_front) is None
    assert claim(back)


def test_blocked_front_writer_cannot_deadlock_fenced_queue_writer(db):
    running(db)
    back = prepare(db, "back", ISOLATION, write=True)
    front = prepare(db, "front", ROOT, write=True)
    pid = os.getpid()
    attempt, _ = db.try_claim_attempt_fence(task_id=back, pid=pid, max_parallel_writers=1)
    db.enqueue_task_wait(task_id=front, bucket_key="shared", pid=pid)
    assert db.list_lease_queue()[0]["priority"] == 1
    assert db.try_acquire_channel_lease(
        task_id=back, attempt=attempt, bucket_key="shared", pid=pid, max_parallel_writers=1,
    )
