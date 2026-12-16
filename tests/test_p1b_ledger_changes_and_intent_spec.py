"""Storage contract for context deltas and explicit user intent."""

import hashlib
import json
import os
import sqlite3

import pytest

from oh_bros.contracts import (
    ClaimedReport,
    ContextObservation,
    DecisionKind,
    ObservedReport,
    TaskBrief,
    TaskExecutionResult,
    TaskState,
)
from oh_bros.paths import resolve_paths
from oh_bros.quality.blind_review import _contract_spec_digest
from oh_bros.storage.host_context import (
    append_intent_log_entry,
    compute_effective_objective_sha256,
    get_run_checkpoint_epoch,
    host_context_dir,
    intent_log_path,
    load_conversation_cursor,
    read_intent_log,
    resolve_active_intent_amendments,
    resolve_intent_state,
    save_conversation_cursor,
)
from oh_bros.storage.sqlite_ledger import (
    SCHEMA_VERSION,
    ConflictError,
    Ledger,
    _row_requires_context_decision,
)


@pytest.fixture
def ledger(tmp_path):
    return Ledger(tmp_path / "ledger.sqlite")


def _prepare(ledger, request="first", agent="worker"):
    return ledger.prepare_task(
        run_id="r1", request_id=request, project_root=".", brief=TaskBrief(goal="goal"),
        agent_id=agent, family="family", model=None, effort=None,
    )[0]


def _claim(ledger, task_id):
    return ledger.claim_task_attempt(task_id=task_id, account_key="account", pid=os.getpid())[0]


def _complete(ledger, task_id, state):
    result = TaskExecutionResult(
        run_id="r1", task_id=task_id, attempt=_claim(ledger, task_id), state=state, claimed=ClaimedReport(),
        observed=ObservedReport(
            agent_id="worker", family="family", cwd=".", exit_code=0, duration_s=1,
            context=ContextObservation(requires_context_decision=True),
        ),
    )
    assert ledger.commit_attempt_result(result=result)
    assert ledger.commit_attempt_result(result=result)  # Idempotent replay emits no second change.


def test_existing_v6_database_upgrades_in_place(ledger):
    assert SCHEMA_VERSION == 6
    task_id = _prepare(ledger)["task_id"]
    with ledger._tx(immediate=True) as conn:
        conn.execute("DROP TABLE context_changes")
        conn.execute("ALTER TABLE runs DROP COLUMN intent_revision")
        conn.execute("ALTER TABLE runs DROP COLUMN last_stopping_intent_revision")
        conn.execute("ALTER TABLE runs DROP COLUMN effective_objective_sha256")
        conn.execute("ALTER TABLE runs DROP COLUMN active_amendments_json")
        conn.execute("ALTER TABLE tasks DROP COLUMN intent_stale")
        conn.execute("ALTER TABLE tasks DROP COLUMN intent_stale_stopping")
        conn.execute("ALTER TABLE tasks DROP COLUMN last_intent_revision")
    upgraded = Ledger(ledger.db_path)
    run, task = upgraded.get_run("r1"), upgraded.get_task(task_id)
    assert run["intent_revision"] == 0 and run["effective_objective_sha256"] == ""
    assert run["last_stopping_intent_revision"] == 0
    assert run["active_amendments_json"] == "[]"
    assert task["intent_stale"] == task["intent_stale_stopping"] == task["last_intent_revision"] == 0
    assert upgraded.latest_context_change_seq("r1") == 0
    assert _claim(upgraded, task_id) == 1
    assert Ledger(ledger.db_path).list_context_changes("r1")[0]["change_kind"] == "task_claimed"


def test_context_changes_order_paging_and_rollback(ledger):
    ledger.ensure_run("r1", ".")
    ledger.ensure_run("r1", ".", "goal")
    ledger.set_run_objective("r1", "ignored")
    ledger.set_run_objective("r1", "updated", overwrite=True)
    task_id = _prepare(ledger)["task_id"]
    assert _prepare(ledger)["task_id"] == task_id
    _complete(ledger, task_id, TaskState.SUCCEEDED)
    ledger.record_decision(
        run_id="r1", task_id=task_id, expected_revision=3, decision=DecisionKind.CONTINUE, feedback="more",
    )
    ledger.append_intent_amendment("r1", source="user_explicit", action="add", text="first")
    ledger.mark_task_integrated(run_id="r1", task_id=task_id, status="merged", commit_sha="abc")
    ledger.set_run_integration_info("r1", branch="integration")
    ledger.set_run_applied("r1", applied_state="applied")
    ledger.ensure_run("r2", ".")
    changes = ledger.list_context_changes("r1")
    assert [row["change_kind"] for row in changes] == [
        "run_created", "run_objective_set", "run_objective_set", "task_prepared", "task_claimed",
        "attempt_succeeded", "decision_continue", "intent_add", "task_integrated", "run_integration_info", "run_applied",
    ]
    assert [(row["revision"], row["attempt"]) for row in changes[3:7]] == [(1, 0), (2, 1), (3, 1), (4, 1)]
    sequences = [row["seq"] for row in changes]
    assert sequences == sorted(set(sequences))
    assert ledger.latest_context_change_seq("r1") == sequences[-1]
    assert ledger.list_context_changes("r1", after_seq=sequences[1], limit=0) == changes[2:3]
    with ledger._tx(immediate=True) as conn:
        conn.execute("""CREATE TRIGGER reject_delta AFTER INSERT ON context_changes
                        BEGIN SELECT RAISE(ABORT, 'reject change'); END""")
    with pytest.raises(sqlite3.IntegrityError, match="reject change"):
        ledger.set_run_objective("r1", "rollback", overwrite=True)
    assert ledger.get_run("r1")["objective"] == "updated"
    assert ledger.list_context_changes("r1") == changes


def test_queue_timeout_and_unleased_changes(ledger):
    task_id = _prepare(ledger)["task_id"]
    for _ in range(2):
        ledger.enqueue_task_wait(task_id=task_id, bucket_key="shared", pid=os.getpid())
    timeout = TaskExecutionResult(
        run_id="r1", task_id=task_id, attempt=0, state=TaskState.INTERRUPTED, claimed=ClaimedReport(),
        observed=ObservedReport(agent_id="worker", family="family", cwd=".", exit_code=-1, duration_s=1),
    )
    assert ledger.commit_queue_timeout(timeout)
    assert not ledger.commit_queue_timeout(timeout)
    attempt, slot = ledger.claim_task_attempt(task_id=task_id, account_key="account", pid=os.getpid())
    assert ledger.append_risk_ratchet("r1", task_id, "scope", "medium", "high", attempt=attempt)
    ledger.release_lease(slot)
    ledger.recover_zombie_tasks()
    ledger.recover_zombie_tasks()
    assert [(row["change_kind"], row["revision"], row["attempt"]) for row in ledger.list_context_changes("r1")[2:]] == [
        ("task_queued", 1, 0), ("queue_timeout", 2, 0), ("task_claimed", 3, 1),
        ("risk_ratchet", 3, 1), ("task_interrupted_unleased", 4, 2),
    ]


def test_native_claim_and_heartbeat(ledger):
    task = _prepare(ledger, agent="native:worker")
    for _ in range(2):
        credentials = {name: task[name] for name in ("expected_attempt", "expected_revision", "lease_token")}
        task = ledger.ack_native_task("r1", task["task_id"], **credentials)
    assert [row["change_kind"] for row in ledger.list_context_changes("r1")] == [
        "run_created", "task_prepared", "task_claimed",
    ]
    assert ledger.release_native_ack_claim("r1", task["task_id"], task)
    assert not ledger.release_native_ack_claim("r1", task["task_id"], task)
    assert [row["change_kind"] for row in ledger.list_context_changes("r1")[3:]] == ["native_claim_released"]


def _native_credentials(task):
    return {key: task[key] for key in ("expected_attempt", "expected_revision", "lease_token")}


def _submit_success(ledger, task):
    result = TaskExecutionResult(
        run_id="r1", task_id=task["task_id"], attempt=task["expected_attempt"],
        state=TaskState.SUCCEEDED, claimed=ClaimedReport(),
        observed=ObservedReport(agent_id=task["agent_id"], family="family", cwd=".", exit_code=0, duration_s=1),
    )
    return ledger.submit_native_result(result, **_native_credentials(task))


@pytest.mark.parametrize(("actions", "ack", "expected"), [
    (["tighten"], False, "needs_decision"),
    (["tighten", "add"], True, "needs_decision"),
    (["add"], False, "succeeded"),
])
def test_native_prepared_before_amendment(ledger, actions, ack, expected):
    task = _prepare(ledger, agent="native:worker")
    for action in actions:
        amendment = ledger.append_intent_amendment("r1", source="user_explicit", action=action, text=action)
        assert amendment["stale_running_task_ids"] == []
    if ack:
        task = ledger.ack_native_task("r1", task["task_id"], **_native_credentials(task))
        assert task["last_intent_revision"] == 0
    assert _submit_success(ledger, task)["state"] == expected


@pytest.mark.parametrize(("decision", "amend_again"), [
    (DecisionKind.CONTINUE, False), (DecisionKind.REROUTE, False), (DecisionKind.CONTINUE, True),
])
def test_native_redispatch_syncs_only_known_intent(ledger, decision, amend_again):
    task = _prepare(ledger, agent="native:worker")
    task_id = task["task_id"]
    claimed = ledger.ack_native_task("r1", task_id, **_native_credentials(task))
    ledger.append_intent_amendment("r1", source="user_explicit", action="tighten", text="first")
    submitted = _submit_success(ledger, claimed)
    assert submitted["state"] == "needs_decision"
    prepared = ledger.record_decision(
        run_id="r1", task_id=task_id, expected_revision=submitted["revision"], decision=decision,
        new_agent_id="native:other" if decision == DecisionKind.REROUTE else None,
    )
    assert prepared["intent_stale"] == prepared["intent_stale_stopping"] == 0
    assert prepared["last_intent_revision"] == 1
    if amend_again:
        ledger.append_intent_amendment("r1", source="user_explicit", action="tighten", text="second")
    claimed = ledger.ack_native_task("r1", task_id, **_native_credentials(prepared))
    assert _submit_success(ledger, claimed)["state"] == ("needs_decision" if amend_again else "succeeded")


def test_cli_continue_preserves_unseen_intent(ledger):
    task_id = _prepare(ledger)["task_id"]
    _complete(ledger, task_id, TaskState.NEEDS_DECISION)
    ledger.append_intent_amendment("r1", source="user_explicit", action="tighten", text="limit changes")
    prepared = ledger.record_decision(
        run_id="r1", task_id=task_id, expected_revision=ledger.get_task(task_id)["revision"],
        decision=DecisionKind.CONTINUE,
    )
    assert prepared["last_intent_revision"] == 0 < ledger.get_run_intent_revision("r1")


@pytest.mark.parametrize("decision", [DecisionKind.CONTINUE, DecisionKind.REROUTE])
def test_interrupted_context_requires_decision_before_claim_or_queue(ledger, decision):
    task_id = _prepare(ledger)["task_id"]
    _complete(ledger, task_id, TaskState.INTERRUPTED)
    task = ledger.get_task(task_id)
    assert _row_requires_context_decision(task)
    with ledger._tx() as conn, pytest.raises(ConflictError, match="context"):
        row = conn.execute("SELECT *, 'active' AS run_status FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
        ledger._assert_claimable(conn, row, task_id)
    queue = dict(task_id=task_id, bucket_key="account", pid=os.getpid())
    for claim in (
        lambda: _claim(ledger, task_id),
        lambda: ledger.enqueue_task_wait(**queue),
        lambda: ledger.try_claim_queued_attempt(**queue),
    ):
        with ledger._tx(immediate=True) as conn:
            conn.execute(
                """INSERT INTO lease_queue(task_id, bucket_key, pid, enqueued_at, heartbeat_at, expires_at)
                   VALUES (?, 'account', 1, '', '', '')""", (task_id,),
            )
        with pytest.raises(ConflictError, match="context"):
            claim()
        assert not ledger.list_lease_queue()
    prepared = ledger.record_decision(
        run_id="r1", task_id=task_id, expected_revision=task["revision"], decision=decision,
        feedback="fresh context", new_agent_id="worker2" if decision == DecisionKind.REROUTE else None,
    )
    assert prepared["state"] == "prepared" and prepared["result_json"] == task["result_json"]
    assert not _row_requires_context_decision(prepared)
    ledger.enqueue_task_wait(**queue)
    assert ledger.try_claim_queued_attempt(**queue)[0] == 2


def test_unleased_attempt_does_not_inherit_previous_context_decision(ledger):
    task_id = _prepare(ledger)["task_id"]
    _complete(ledger, task_id, TaskState.INTERRUPTED)
    first = ledger.get_task(task_id)
    assert _row_requires_context_decision(first)
    ledger.record_decision(
        run_id="r1", task_id=task_id, expected_revision=first["revision"], decision=DecisionKind.CONTINUE,
    )
    attempt, slot = ledger.claim_task_attempt(task_id=task_id, account_key="account", pid=os.getpid())
    assert attempt == 2
    ledger.release_lease(slot)
    ledger.recover_zombie_tasks()
    interrupted = ledger.get_task(task_id)
    assert interrupted["state"] == "interrupted" and interrupted["result_json"] == first["result_json"]
    assert not _row_requires_context_decision(interrupted)
    assert _claim(ledger, task_id) == interrupted["attempt"] + 1


def test_context_guard_ignores_malformed_flags():
    for raw in (None, True, "{", "[]", "[" * 2000, '{"observed":[]}', '{"observed":{"context":"bad"}}'):
        assert not _row_requires_context_decision({"state": "interrupted", "result_json": raw})
    for flag in (1, "true", False, None):
        raw = json.dumps({"observed": {"context": {"requires_context_decision": flag}}})
        assert not _row_requires_context_decision({"state": "interrupted", "result_json": raw})


def test_intent_amendments_sync_and_digest(ledger, tmp_path):
    completed = _prepare(ledger)["task_id"]
    _complete(ledger, completed, TaskState.SUCCEEDED)
    prepared = _prepare(ledger, "waiting")["task_id"]
    running = sorted(_prepare(ledger, name)["task_id"] for name in ("a", "b"))
    for task_id in running:
        _claim(ledger, task_id)
    run_dir = tmp_path / "r1"
    defaults = dict(run_dir=run_dir, source="user_explicit", action="add", text=" first ")
    for invalid in (
        {"source": "inferred"}, {"action": "other"}, {"text": " "}, {"target": ""},
        {"action": "supersede"}, {"action": "supersede", "old_ref": "  "},
    ):
        with pytest.raises(ValueError):
            ledger.append_intent_amendment("r1", **(defaults | invalid))
    assert not intent_log_path(run_dir).exists()
    first = ledger.append_intent_amendment("r1", **defaults)
    assert first["previous_revision"] == 0 and not first["stopping_action"]
    assert first["entry"]["text"] == "first" and "old_ref" not in first["entry"]
    assert first["stale_running_task_ids"] == running
    assert all(ledger.is_task_intent_stale(task_id) for task_id in running)
    assert not ledger.is_task_intent_stale(prepared) and not ledger.is_task_intent_stale(completed)
    changes = ledger.list_context_changes("r1")
    assert [row["entity_id"] for row in changes if row["change_kind"] == "task_intent_stale"] == running
    ledger.mark_task_intent_synced(running[0], intent_revision=1)
    assert not ledger.is_task_intent_stale(running[0])
    assert ledger.get_task(running[0])["last_intent_revision"] == 1
    assert _prepare(ledger, "later")["last_intent_revision"] == 1
    second = ledger.append_intent_amendment(
        "r1", run_dir=run_dir, source="user_explicit", action="supersede", old_ref=" rev:1 ", text=" 更新 ",
    )
    assert second["stopping_action"] and second["previous_revision"] == 1
    assert ledger.get_run("r1")["last_stopping_intent_revision"] == 2
    assert second["active_amendments"] == [second["entry"]]
    assert second["superseded_amendments"] == [first["entry"]]
    expected = '{"amendments":[{"action":"supersede","rev":2,"target":"run","text":"更新"}],"objective":"goal"}'
    digest = hashlib.sha256(expected.encode()).hexdigest()
    assert digest != first["effective_objective_sha256"]
    assert digest == second["effective_objective_sha256"] == ledger.get_run("r1")["effective_objective_sha256"]
    assert ledger.get_run_intent_revision("r1") == 2
    assert ledger.list_runs_intent_revisions(["r1"]) == {"r1": 2}
    assert read_intent_log(run_dir, after_rev=1) == [second["entry"]]
    assert read_intent_log(run_dir, max_rev=1) == [first["entry"]]
    assert "更新".encode() in intent_log_path(run_dir).read_bytes()
    assert ledger.get_task(running[0])["intent_stale_stopping"] == 1
    ledger.mark_task_intent_synced(running[0], intent_revision=2)
    assert ledger.get_task(running[0])["intent_stale_stopping"] == 0
    assert ledger.list_context_changes("r1")[-1]["change_kind"] == "task_intent_synced"


@pytest.mark.parametrize("backfill", [True, False])
@pytest.mark.parametrize("legacy", [True, False])
def test_objective_refreshes_intent_digest(ledger, tmp_path, backfill, legacy):
    ledger.ensure_run("r1", ".")
    run_dir = tmp_path if legacy else None
    entries = [
        ledger.append_intent_amendment("r1", run_dir=run_dir, source="user_explicit", action="add", text=text)["entry"]
        for text in ("first", "second")
    ]
    before = ledger.get_run("r1")["effective_objective_sha256"]
    assert before == compute_effective_objective_sha256("", entries)
    if legacy:
        with ledger._tx(immediate=True) as conn:
            conn.execute("UPDATE runs SET active_amendments_json = '[]'")
    if backfill:
        ledger.ensure_run("r1", ".", "new", run_dir=run_dir)
    else:
        ledger.set_run_objective("r1", "new", overwrite=True, run_dir=run_dir)
    row = ledger.get_run("r1")
    after = row["effective_objective_sha256"]
    assert after == compute_effective_objective_sha256("new", entries)
    assert json.loads(row["active_amendments_json"]) == entries
    assert ledger.list_context_changes("r1")[-1]["revision"] == 2
    assert _contract_spec_digest("s", "c", "p", intent_revision=2, effective_objective_sha256=before) != (
        _contract_spec_digest("s", "c", "p", intent_revision=2, effective_objective_sha256=after)
    )


def test_intent_resolution_and_bounded_reads(tmp_path):
    path = intent_log_path(tmp_path)
    path.parent.mkdir()
    base = dict(source="user_explicit", action="add", target="run", text="valid")
    original = dict(base, rev=1)
    second = dict(base, rev=2, action="supersede", old_ref="rev:3")
    third = dict(base, rev=3, action="supersede", old_ref=" 1 ")
    first = (json.dumps(third) + "\n").encode()
    incomplete = dict(base, rev=4, action="supersede")
    path.write_bytes(
        first + b'\n\xff\nbad\n[]\n{"rev":true}\n{"rev":0}\n{"rev":1.5}\n{"rev":1}\n'
        + b"".join((json.dumps(row) + "\n").encode() for row in (second, incomplete, original, {"rev": 1}))
    )
    entries = read_intent_log(tmp_path)
    assert entries == [original, second, third]
    assert resolve_intent_state([{"rev": 1}, incomplete, dict(base, rev=True)]) == ([], [])
    assert read_intent_log(tmp_path, max_bytes=len(first)) == [json.loads(first)]
    assert read_intent_log(tmp_path, max_bytes=4) == []
    active, superseded = resolve_intent_state([
        *reversed(entries), {"rev": 3, "action": "supersede", "old_ref": "2"}, {"rev": True},
    ])
    assert active == entries[1:] == resolve_active_intent_amendments(entries)
    assert superseded == entries[:1] and superseded[0] is not entries[0]
    replacement = dict(base, rev=3)
    assert resolve_intent_state([*entries, replacement]) == ([original, second, replacement], [])
    assert compute_effective_objective_sha256("", active) == compute_effective_objective_sha256("", active[::-1])


def test_log_entry_validation_and_durability(tmp_path, monkeypatch):
    entry = dict(source="user_explicit", action="add", text="first", target="run", rev=1)
    for invalid in (
        {"source": "implicit"}, {"action": "update"}, {"action": "supersede"}, {"text": " "},
        {"target": 1}, {"rev": True}, {"rev": 0}, {"rev": 1.5}, {"reason": float("nan")},
    ):
        with pytest.raises(ValueError):
            append_intent_log_entry(tmp_path, entry | invalid)
    assert not intent_log_path(tmp_path).exists()
    synced_sizes = []
    monkeypatch.setattr(os, "fsync", lambda descriptor: synced_sizes.append(os.fstat(descriptor).st_size))
    path = append_intent_log_entry(tmp_path, entry)
    assert path == intent_log_path(tmp_path)
    assert path.read_bytes() == (json.dumps(entry, separators=(",", ":")) + "\n").encode()
    assert synced_sizes == [path.stat().st_size]


@pytest.mark.parametrize("level", ["run", "context", "log"])
def test_linked_intent_log_is_refused(ledger, tmp_path, level):
    ledger.ensure_run("r1", ".")
    run_dir = tmp_path / "r1"
    path = intent_log_path(run_dir)
    target = tmp_path / "target"
    entry = dict(rev=1, source="user_explicit", action="add", text="first", target="run")
    original = append_intent_log_entry(target, entry)
    destination, source = {
        "run": (run_dir, target), "context": (path.parent, original.parent), "log": (path, original),
    }[level]
    destination.parent.mkdir(parents=True, exist_ok=True)
    try:
        destination.symlink_to(source, target_is_directory=level != "log")
    except (OSError, NotImplementedError):
        pytest.skip("Symlinks unavailable")
    assert read_intent_log(run_dir) == []
    with pytest.raises(OSError):
        ledger.append_intent_amendment("r1", run_dir=run_dir, source="user_explicit", action="add", text="new")
    assert ledger.get_run_intent_revision("r1") == 0
    assert read_intent_log(target) == [entry]


def test_intent_log_rollback_fenced_by_committed_revision(ledger, tmp_path):
    ledger.ensure_run("r1", ".")
    with ledger._tx(immediate=True) as conn:
        conn.execute("""CREATE TRIGGER reject_intent BEFORE UPDATE OF intent_revision ON runs
                        BEGIN SELECT RAISE(ABORT, 'reject intent'); END""")
    with pytest.raises(sqlite3.IntegrityError, match="reject intent"):
        ledger.append_intent_amendment("r1", run_dir=tmp_path, source="user_explicit", action="add", text="rejected-text")
    assert read_intent_log(tmp_path, max_rev=ledger.get_run_intent_revision("r1")) == []
    assert len(ledger.list_context_changes("r1")) == 1
    with ledger._tx(immediate=True) as conn:
        conn.execute("DROP TRIGGER reject_intent")
    ledger.append_intent_amendment("r1", run_dir=tmp_path, source="user_explicit", action="add", text="accepted-text")
    entries = read_intent_log(tmp_path, max_rev=1)
    assert [entry["text"] for entry in entries] == ["accepted-text"]
    assert compute_effective_objective_sha256("", entries) == ledger.get_run("r1")["effective_objective_sha256"]


def test_intent_log_does_not_change_cursor_or_checkpoint(ledger):
    paths = resolve_paths()
    cursor = dict(
        path_sha256="a" * 64, file_ino=1, file_size=120, byte_offset=120, last_step_index=3,
        last_checkpoint_step=3, last_injected_checkpoint_step=3, last_input_total=100,
    )
    save_conversation_cursor(paths, "conversation", cursor)
    ledger.ensure_run("r1", ".")
    ledger.append_intent_amendment(
        "r1", run_dir=paths.runs_dir / "r1", source="user_explicit", action="tighten", text="test",
    )
    cursor_path, = host_context_dir(paths).glob("conv-*.json")
    assert json.loads(cursor_path.read_text(encoding="utf-8")) == load_conversation_cursor(paths, "conversation") == cursor
    assert get_run_checkpoint_epoch(paths, "r1") == 0
