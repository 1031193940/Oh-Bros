import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock

import pytest

from oh_bros import hooks_cmd as hooks
from oh_bros import mcp_server, task_ops
from oh_bros.contracts import (
    BreakerState,
    CircuitBreakerRecord,
    ClaimedReport,
    DecisionKind,
    ObservedReport,
    TaskBrief,
    TaskExecutionResult,
    TaskState,
)
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality.blind_review import build_blind_review_pack
from oh_bros.storage.host_context import (
    get_host_projection_bytes,
    load_conversation_cursor,
    save_conversation_cursor,
)
from oh_bros.storage.mission_view import recovery_view_path
from oh_bros.storage.sqlite_ledger import Ledger, compute_task_logged_state_digest
from oh_bros.workspace.project_contract import load_project_contract

RUN = "r-p1b"


@pytest.fixture
def ledger() -> Ledger:
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    ledger.ensure_run(RUN, str(Path.cwd()), objective="Original goal")
    return ledger


def _task(ledger, request, state="prepared", *, tier=None):
    task, _ = ledger.prepare_task(
        run_id=RUN, request_id=request, project_root=str(Path.cwd()), brief=TaskBrief(goal=request),
        agent_id="codex", family="openai", model=None, effort=None, provider_channel="openai:default", tier=tier,
    )
    if state != "prepared":
        with ledger._tx(immediate=True) as conn:
            conn.execute("UPDATE tasks SET state=? WHERE task_id=?", (state, task["task_id"]))
    return task["task_id"]


def _amend(ledger, text, action="add", old_ref=None):
    return task_ops.record_intent_amendment_operation(
        ledger, paths=resolve_paths(), run_id=RUN, source="user_explicit", action=action, text=text, old_ref=old_ref,
    )


def test_live_digest_matches_only_packs_at_current_intent(ledger):
    root = Path.cwd()
    contract = load_project_contract(root)
    original = build_blind_review_pack(RUN, ledger=ledger, include_context_pack=False)
    assert _amend(ledger, "Preserve the existing API", "tighten")["intent_revision"] == 1
    revised = build_blind_review_pack(RUN, ledger=ledger, include_context_pack=False)
    spec, live = mcp_server._live_contract_spec_digest(ledger, RUN, contract, root, ledger.list_tasks(RUN))
    assert spec == original.spec_digest == revised.spec_digest
    assert live != original.contract_spec_digest
    assert live == revised.contract_spec_digest


@pytest.mark.parametrize(("source", "action", "text"), [
    ("agent", "add", "new goal"), ("user_explicit", "replace", "bad action"),
    ("user_explicit", "add", " "), ("user_explicit", "supersede", "no old ref"),
])
def test_invalid_amendment_does_not_advance_revision(ledger, source, action, text):
    result = task_ops.record_intent_amendment_operation(
        ledger, paths=resolve_paths(), run_id=RUN, source=source, action=action, text=text,
    )
    assert not result["ok"] and result["error"] == "invalid_intent_amendment" and result["detail"]
    assert ledger.get_run_intent_revision(RUN) == 0


def test_amendment_errors(ledger, monkeypatch):
    missing = task_ops.record_intent_amendment_operation(
        ledger, paths=resolve_paths(), run_id="missing", source="user_explicit", action="add", text="new goal",
    )
    assert missing["error"] == "run_not_found"
    monkeypatch.setattr(ledger, "append_intent_amendment", Mock(side_effect=OSError("disk full")))
    assert _amend(ledger, "new goal") == {"ok": False, "error": "intent_log_error", "detail": "disk full"}


def test_stopping_amendments_refresh_both_views(ledger):
    task_id = _task(ledger, "active", "running")
    run_dir = resolve_paths().runs_dir / RUN
    for revision, action, old_ref in [(1, "tighten", None), (2, "supersede", "rev:1")]:
        text = f"bounded change {revision}"
        result = _amend(ledger, text, action, old_ref)
        assert result["ok"] and ledger.get_run_intent_revision(RUN) == result["intent_revision"] == revision
        assert result["stale_running_task_ids"] == [task_id]
        assert result["recommended_action"] == "stop_or_await_stale_running_tasks"
        assert result["recovery_ref"] == str(recovery_view_path(run_dir))
        for path in (run_dir / "MISSION.md", recovery_view_path(run_dir)):
            assert text in path.read_text(encoding="utf-8")
    raw = mcp_server.oh_bros_status(RUN, view="recovery")
    recovery = json.loads(raw)
    assert len(raw.encode()) <= 4096 and recovery["recovery_ref"] == str(recovery_view_path(run_dir))
    assert "bounded change 2" in recovery["recovery_markdown"] and "bounded change 1" not in recovery["recovery_markdown"]
    assert recovery["cursor"].startswith("v2:0:2:")


@pytest.mark.parametrize("view", ["legacy", "focus", "recovery"])
def test_status_never_creates_recovery(ledger, view):
    _task(ledger, "pending")
    path = recovery_view_path(resolve_paths().runs_dir / RUN)
    assert not path.exists()
    page = json.loads(mcp_server.oh_bros_status(RUN, view=view))
    assert page["ok"] and "recovery_ref" not in page and not path.exists()


@pytest.mark.parametrize(("decision", "state"), [("continue", "prepared"), ("cancel", "cancelled")])
def test_decision_refreshes_recovery(ledger, decision, state):
    task_id = _task(ledger, "retry", "failed")
    result = json.loads(task_ops.decide_task_operation(RUN, task_id, 1, decision, feedback="follow up"))
    assert result["ok"] and result["state"] == state
    markdown = recovery_view_path(resolve_paths().runs_dir / RUN).read_text(encoding="utf-8")
    assert f"{state}=1" in markdown
    if decision == "continue":
        assert json.loads(ledger.get_task(task_id)["brief_json"])["session_mode"] == "resume"


def _focus(**kwargs):
    raw = mcp_server.oh_bros_status(RUN, view="focus", **kwargs)
    assert len(raw.encode()) <= 4096
    return json.loads(raw)


@pytest.mark.parametrize(("count", "limit"), [(5, 2), (25, None)])
def test_focus_advances_only_through_delivered_changes(ledger, count, limit):
    cursor = _focus(limit=limit)["cursor"]
    # Exercise UTF-8 trimming with a logged payload. A direct digest edit must reset the cursor.
    tier = "进度" * 100 if limit is None else None
    task_ids = [_task(ledger, f"req-{number}", tier=tier) for number in range(count)]
    changes = ledger.list_context_changes(RUN, after_seq=int(cursor.split(":")[3]))
    assert [change["entity_id"] for change in changes] == task_ids
    delivered = 0
    while delivered < count:
        page = _focus(cursor=cursor, limit=limit)
        assert not page.get("reset")
        previous_seq = int(cursor.split(":")[3])
        cursor = page["cursor"]
        seq = int(cursor.split(":")[3])
        returned = [task["id"] for task in page["tasks"]]
        if limit:
            assert len(returned) <= limit
        elif delivered == 0:
            assert page["_truncated"] and len(returned) < count
        unseen = [task_id for task_id in returned if task_id in task_ids[delivered:]]
        assert unseen and unseen == task_ids[delivered:delivered + len(unseen)]
        delivered += len(unseen)
        assert previous_seq < seq == changes[delivered - 1]["seq"]
        assert page.get("has_more_changes", False) == (delivered < count)
    raw = mcp_server.oh_bros_status(RUN, view="focus", limit=limit, cursor=cursor)
    assert len(raw.encode()) < 200
    assert json.loads(raw) == {"ok": True, "run_id": RUN, "view": "focus", "cursor": cursor, "changed": False}


def test_single_slot_does_not_starve_behind_existing_blocker(ledger):
    _task(ledger, "decision", "needs_decision")
    cursor = _focus(limit=1)["cursor"]
    new_id = _task(ledger, "new")
    page = _focus(cursor=cursor, limit=1)
    assert page["pending_human_decisions"] and [row["id"] for row in page["tasks"]] == [new_id]
    assert _focus(cursor=page["cursor"], limit=1)["changed"] is False


def _ack_native(ledger):
    prepared, _ = ledger.prepare_task(
        run_id=RUN, request_id="native", project_root=str(Path.cwd()), brief=TaskBrief(goal="inspect"),
        agent_id="native:research", family="native", model=None, effort=None,
    )
    keys = ("expected_attempt", "expected_revision", "lease_token")
    task_id = prepared["task_id"]
    claimed = ledger.ack_native_task(RUN, task_id, **{key: prepared[key] for key in keys})
    return task_id, {key: claimed[key] for key in keys}


def test_focus_single_slot_delivers_native_completion(ledger):
    blocker = _task(ledger, "decision", "needs_decision")
    task_id, credentials = _ack_native(ledger)
    first = _focus(limit=1)
    assert first["tasks"][0]["id"] == blocker
    receipt = json.loads(mcp_server.oh_bros_report_submit(RUN, task_id, "done", **credentials))
    assert receipt["state"] == "succeeded"
    page = _focus(cursor=first["cursor"], limit=1)
    assert page["pending_human_decisions"]
    assert [(row["id"], row["state"]) for row in page["tasks"]] == [(task_id, "succeeded")]
    assert int(page["cursor"].split(":")[3]) > int(first["cursor"].split(":")[3])
    assert _focus(cursor=page["cursor"], limit=1)["changed"] is False


@pytest.mark.parametrize(("actions", "expected"), [
    (["tighten"], "needs_decision"), (["tighten", "add"], "needs_decision"), (["add"], "succeeded"),
])
def test_native_submission_respects_stopping_intent(ledger, actions, expected):
    task_id, credentials = _ack_native(ledger)
    for action in actions:
        assert _amend(ledger, f"amend {action}", action)["ok"]
    report = "## Status\ndone\n## Summary\nkeep evidence"
    for replay in (False, True):
        receipt = json.loads(mcp_server.oh_bros_report_submit(RUN, task_id, report, succeeded=True, **credentials))
        assert receipt["state"] == expected and receipt.get("idempotent_replay", False) == replay
    row = ledger.get_task(task_id)
    result = json.loads(row["result_json"])
    assert row["state"] == result["state"] == expected
    assert result["claimed"]["summary"] == "keep evidence" and result["observed"]["exit_code"] == 0
    if expected == "needs_decision":
        assert "review before accepting" in row["digest"] and "tighten/supersede" in result["observed"]["failure_detail"]
    changes = ledger.list_context_changes(RUN)
    assert [row["change_kind"] for row in changes if row["change_kind"].startswith("native_")] == [f"native_{expected}"]
    run_dir = resolve_paths().runs_dir / RUN
    for path in (run_dir / "MISSION.md", recovery_view_path(run_dir)):
        markdown = path.read_text(encoding="utf-8")
        assert expected in markdown and f"amend {actions[-1]}" in markdown


def test_focus_reset_on_unlogged_change_only(ledger):
    task_id = _task(ledger, "tracked")
    cursor = _focus()["cursor"]
    assert not _focus(cursor=cursor, limit=1).get("reset")
    assert not _focus(cursor=cursor, task_id=task_id).get("reset")
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET state='succeeded' WHERE task_id=?", (task_id,))
    assert _focus(cursor=cursor)["reset"]


@pytest.mark.parametrize("mutation", [
    "UPDATE tasks SET state='succeeded' WHERE task_id=?",
    "UPDATE tasks SET digest='edited' WHERE task_id=?",
    "DELETE FROM tasks WHERE task_id=?",
    "UPDATE runs SET status='cancelled' WHERE run_id=?",
    "UPDATE runs SET applied_state='applied' WHERE run_id=?",
])
def test_focus_unlogged_change_survives_logged_prepare(ledger, mutation):
    first = _task(ledger, "A")
    cursor = _focus(limit=1)["cursor"]
    with ledger._tx(immediate=True) as conn:
        conn.execute(mutation, (RUN if mutation.startswith("UPDATE runs") else first,))
    _task(ledger, "B")
    assert ledger.latest_context_change_seq(RUN) > int(cursor.split(":")[3])
    page = _focus(limit=1, cursor=cursor)
    assert page["reset"] is True
    assert _focus(limit=1, cursor=page["cursor"])["changed"] is False
    third = _task(ledger, "C")
    delta = _focus(limit=1, cursor=page["cursor"])
    assert not delta.get("reset")
    assert [task["id"] for task in delta["tasks"]] == [third]


def test_focus_logged_task_lifecycle_stays_incremental(ledger):
    def advance(cursor):
        row = ledger.get_task(task_id)
        assert row["logged_state_digest"] == compute_task_logged_state_digest(row)
        assert ledger.get_run(RUN)["logged_task_count"] == 1
        page = _focus(cursor=cursor)
        assert not page.get("reset") and page["tasks"][0]["id"] == task_id
        return page["cursor"]

    cursor = _focus()["cursor"]
    task_id = _task(ledger, "tracked")
    cursor = advance(cursor)
    attempt, slot_id = ledger.claim_task_attempt(task_id=task_id, account_key="openai:default", pid=os.getpid())
    cursor = advance(cursor)
    result = TaskExecutionResult(
        run_id=RUN, task_id=task_id, attempt=attempt, state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done"), digest="completed",
        observed=ObservedReport(agent_id="codex", family="openai", cwd=str(Path.cwd()), exit_code=0, duration_s=1),
    )
    assert ledger.commit_attempt_result(result=result, slot_id=slot_id)
    cursor = advance(cursor)
    ledger.record_decision(
        run_id=RUN, task_id=task_id, expected_revision=ledger.get_task(task_id)["revision"], decision=DecisionKind.ACCEPT,
    )
    advance(cursor)


def test_focus_reset_bindings(ledger):
    task_id = _task(ledger, "tracked")
    cursor = _focus()["cursor"]
    assert not _focus(cursor=cursor, task_id=task_id, limit=1).get("reset")
    assert not _focus(cursor="v1:0:abc").get("reset")
    future = cursor.split(":")
    future[3] = str(ledger.latest_context_change_seq(RUN) + 1)
    assert _focus(cursor=":".join(future))["reset"]
    _amend(ledger, "new contract")
    assert _focus(cursor="v1:0:abc")["reset"]
    updated = _focus(cursor=cursor)
    assert updated["reset"] and _focus(cursor=updated["cursor"])["changed"] is False
    runtime = resolve_paths().runs_dir / RUN / "runtime_state.json"
    runtime.write_text("{}", encoding="utf-8")
    checkpoint = _focus(cursor=updated["cursor"])
    assert checkpoint["reset"]
    ledger.save_breaker(CircuitBreakerRecord(key="channel:openai:default", state=BreakerState.OPEN))
    assert _focus(cursor=checkpoint["cursor"])["reset"]


@pytest.fixture
def host(ledger, monkeypatch):
    monkeypatch.delenv("OH_BROS_SUBAGENT", raising=False)
    monkeypatch.setattr(hooks, "_root_supports_dirty_scan", lambda *args, **kwargs: False)
    monkeypatch.setattr(hooks, "_is_git_workspace", lambda root: False)
    monkeypatch.setattr(hooks, "_read_cached_roster", lambda db: None)
    return {"conversationId": "p1b", "workspaceRoot": str(Path.cwd())}


def _wake(host):
    return hooks.handle_pre_invocation({**host, "lastUserInput": "/bros-review changes"})


def test_revision_check_leaves_missing_and_legacy_databases_untouched():
    paths = resolve_paths()
    ensure_dirs(paths)
    state = {}
    assert hooks._check_intent_revision_steps(paths, [RUN], state) == ([], False)
    assert not paths.db_path.exists()
    with closing(sqlite3.connect(paths.db_path)) as conn:
        conn.execute("CREATE TABLE runs (run_id TEXT)")
    assert hooks._check_intent_revision_steps(paths, [RUN], state) == ([], False)
    assert state == {}


@pytest.mark.parametrize("existing", [True, False])
def test_host_wakes_and_syncs_once_per_revision(host, ledger, existing):
    paths = resolve_paths()
    if existing:
        assert _wake(host) == {}
    _amend(ledger, "first\npassword=private-value")
    _amend(ledger, "second", "tighten")
    response = hooks.handle_pre_invocation(host) if existing else _wake(host)
    step, = response["injectSteps"]
    message = step["systemMessage"]["systemMessage"]
    assert "[Intent Updated v0 -> v2]" in message and "v2 [tighten]: second" in message
    assert "private-value" not in message and "\n" not in message and "view='recovery'" in message
    assert get_host_projection_bytes(paths, RUN)["hook_inject"] == len(message.encode())
    assert hooks.handle_pre_invocation(host) == {}
    _amend(ledger, "third")
    step, = hooks.handle_pre_invocation(host)["injectSteps"]
    message = step["systemMessage"]["systemMessage"]
    assert "[Intent Updated v2 -> v3]" in message and "third" in message and "second" not in message
    assert hooks.handle_pre_invocation(host) == {}


def _hint(response):
    step, = response["injectSteps"]
    content = step["systemMessage"]
    markdown = content["metadata"]["user_markdown"]
    assert content == {"systemMessage": "", "metadata": {"user_markdown": markdown}}
    assert "/compact" in markdown and f"oh_bros_status(run_id='{RUN}', view='recovery')" in markdown
    return markdown


def test_pressure_hints_are_user_only_and_leave_transcript_cursor_schema_intact(host):
    paths = resolve_paths()
    recovery = recovery_view_path(paths.runs_dir / RUN)
    transcript = paths.data_dir / "transcript.jsonl"
    host["transcriptPath"] = str(transcript)

    def append(step, inputs):
        with transcript.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"type": "PLANNER_RESPONSE", "step_index": step, "input_tokens": inputs}) + "\n")

    append(1, 299_999)
    assert _wake(host) == {}
    session = hooks._session_path(host, paths.data_dir)
    assert not {"seen_intent_revs", "pressure_hint_keys"}.intersection(hooks._read_session(session))
    append(2, 310_000)
    soft = _hint(hooks.handle_pre_invocation(host))
    assert "soft" in soft and "62%" in soft and "310000 / 500000" in soft and not recovery.exists()
    assert hooks.handle_pre_invocation(host) == {}
    next_turn = hooks._read_session(session)
    hint, changed = hooks._host_pressure_hint_step(
        paths, conversation_id="p1b", bound_run_ids=[RUN], turn_seq=next_turn["turn_seq"] + 1, state=next_turn,
    )
    assert changed and _hint({"injectSteps": [hint]}) == soft
    append(3, 380_000)
    high = _hint(hooks.handle_pre_invocation(host))
    assert "high" in high and "76%" in high and "/bros-orchestrate" in high and "recovery.v1.md" in high
    assert RUN in recovery.read_text(encoding="utf-8")
    assert hooks.handle_pre_invocation(host) == {}
    assert get_host_projection_bytes(paths, RUN).get("hook_inject", 0) == 0
    assert set(load_conversation_cursor(paths, "p1b")) == {
        "path_sha256", "file_ino", "file_size", "byte_offset", "last_step_index", "last_checkpoint_step",
        "last_injected_checkpoint_step", "last_input_total",
    }
    recovery.write_text("existing recovery", encoding="utf-8")
    other = {**host, "conversationId": "other"}
    assert "high" in _hint(_wake(other))
    assert recovery.read_text(encoding="utf-8") == "existing recovery"


@pytest.mark.parametrize("reason", ["token", "off"])
def test_pressure_hints_suppressed(host, reason):
    paths = resolve_paths()
    save_conversation_cursor(paths, "p1b", {"last_input_total": 380_000})
    if reason == "token":
        host["prompt"] = "[oh-bros task=t-0123456789]"
    else:
        (paths.config_dir / "preferences.yaml").write_text("context_budget:\n  mode: 'off'\n", encoding="utf-8")
    assert _wake(host) == {}
    assert not recovery_view_path(paths.runs_dir / RUN).exists()
