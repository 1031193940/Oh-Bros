import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from oh_bros import audit, hooks_cmd as hooks
from oh_bros.contracts import TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.storage import sqlite_ledger
from oh_bros.storage.host_context import get_run_checkpoint_epoch


@pytest.fixture
def paths():
    return resolve_paths()


@pytest.fixture
def ledger(paths):
    return sqlite_ledger.Ledger(paths.db_path)


def _prepare(ledger, run_id, state="prepared"):
    task, _ = ledger.prepare_task(
        run_id=run_id, request_id=f"request-{run_id}", project_root=str(ledger.db_path.parent),
        brief=TaskBrief(goal="review", access="read_only"), agent_id="native:research",
        family="native", model=None, effort=None,
    )
    if state != "prepared":
        with ledger._tx(immediate=True) as conn:
            conn.execute("UPDATE tasks SET state=? WHERE task_id=?", (state, task["task_id"]))
    return task["task_id"]


def _command(paths, command, owner="conversation"):
    return hooks.handle_pre_tool({
        "conversationId": owner, "workspaceRoot": str(paths.data_dir),
        "toolCall": {"name": "run_command", "args": {"CommandLine": command}},
    })["decision"]


def test_exec_acquires_and_renews_without_takeover(paths, ledger, monkeypatch):
    command = f"oh-bros exec {_prepare(ledger, 'live')}"
    now = datetime.now(timezone.utc)
    monkeypatch.setattr(sqlite_ledger, "_now", lambda: now)
    assert _command(paths, command) == "allow"
    first = ledger.get_run_lease("live")
    assert (first["owner_id"], first["holder_kind"]) == ("conversation", "host")
    now += timedelta(minutes=1)
    assert _command(paths, command) == "allow"
    renewed = ledger.get_run_lease("live")
    assert renewed["acquired_at"] == first["acquired_at"]
    assert renewed["expires_at"] > first["expires_at"]
    assert _command(paths, command, "other") == "allow"
    assert ledger.get_run_lease("live") == renewed
    now += timedelta(hours=1)
    assert _command(paths, command, "other") == "allow"
    assert ledger.get_run_lease("live")["owner_id"] == "other"


@pytest.mark.parametrize("verb", ["run", "resume"])
def test_explicit_run_only_leases_standalone_commands(paths, ledger, verb):
    ledger.ensure_run("live", str(paths.data_dir))
    command = f"oh-bros {verb} live"
    _command(paths, command, " ")
    _command(paths, command + " && echo more")
    assert ledger.get_run_lease("live") is None
    assert _command(paths, command) == "ask"
    assert ledger.get_run_lease("live")["owner_id"] == "conversation"


@pytest.mark.parametrize("command", [
    "oh-bros resume live --json --max-workers 4",
    'env MODE="a b" "C:\\Program Files\\oh-bros.exe" --format human resume --no-wait "live"',
    "MODE=test oh-bros --json run --max-workers=4 'live'",
    'oh-bros exec --feedback "review changes" {task_id} --format=human',
])
def test_auto_lease_with_options(paths, ledger, command):
    task_id = _prepare(ledger, "live")
    assert _command(paths, command.format(task_id=task_id)) == "ask"
    assert ledger.get_run_lease("live")["owner_id"] == "conversation"


def test_auto_lease_skips_plans_and_chained_commands(paths, ledger):
    _prepare(ledger, "live")
    for command in ("oh-bros run plans/dag.json --json", "oh-bros run dag.json",
                    "oh-bros resume --json live & echo more", "oh-bros resume --format live"):
        _command(paths, command)
    with ledger._tx() as connection:
        assert connection.execute("SELECT run_id FROM run_leases").fetchall() == []


def test_managed_subagent_only_binds_after_validation(paths, ledger):
    task_id = _prepare(ledger, "live")
    prompts = [{"TypeName": "research", "Prompt": f"[oh-bros task={task_id}]"}]
    payload = {
        "conversationId": "conversation", "workspaceRoot": str(paths.data_dir),
        "toolCall": {"name": "invoke_subagent", "args": {"Subagents": prompts}},
    }
    prompts.append({"TypeName": "research", "Prompt": "[oh-bros task=t-0000000000]"})
    assert hooks.handle_pre_tool(payload)["decision"] == "deny"
    assert ledger.get_run_lease("live") is None
    prompts.pop()
    assert hooks.handle_pre_tool(payload)["decision"] == "allow"
    assert ledger.get_run_lease("live")["owner_id"] == "conversation"


@pytest.mark.parametrize("error", [sqlite3.OperationalError, sqlite_ledger.ConflictError, OSError])
def test_lease_failure_does_not_block_exec(paths, ledger, monkeypatch, error):
    command = f"oh-bros exec {_prepare(ledger, 'live')}"

    def fail(*args, **kwargs):
        raise error("busy")

    monkeypatch.setattr(sqlite_ledger.Ledger, "acquire_run_lease", fail)
    assert _command(paths, command) == "allow"
    assert ledger.get_run_lease("live") is None


def _poll(paths, run_ids, name="first", created_at="", output_tokens=2):
    transcript = paths.data_dir / name
    transcript.write_text(json.dumps({
        "type": "CHECKPOINT", "step_index": 3, "created_at": created_at,
        "input_tokens": 8, "output_tokens": output_tokens,
    }) + "\n", encoding="utf-8")
    return hooks._poll_host_transcript(
        paths, conversation_id="conversation", transcript_path=transcript, bound_run_ids=run_ids, allow_inject=True,
    )


def test_lease_bills_once_and_checkpoint_reaches_finished_runs(paths, ledger):
    _prepare(ledger, "live")
    _prepare(ledger, "old1", "accepted")
    _prepare(ledger, "old2", "findings_logged")
    lease = ledger.acquire_run_lease("live", owner_id="conversation")
    bound = hooks._bound_run_ids(paths.db_path, hooks._normalize_root(str(paths.data_dir)))
    assert set(bound) == {"live", "old1", "old2"}
    anchor = _poll(paths, bound, created_at=lease["acquired_at"])
    assert all(run_id in anchor and get_run_checkpoint_epoch(paths, run_id) == 1 for run_id in bound)
    assert not ledger.list_host_usage("old1") and not ledger.list_host_usage("old2")
    row, = ledger.list_host_usage("live")
    assert row["attribution"] == "lease"


def test_single_active_run_and_foreign_lease_conflict(paths, ledger):
    _prepare(ledger, "live")
    _prepare(ledger, "done", "accepted")
    ledger.ensure_run("empty", str(paths.data_dir))

    def resolve(*runs):
        return hooks._resolve_host_billing_target(paths, conversation_id="conversation", bound_run_ids=runs)

    assert resolve() == (None, "")
    assert resolve("live") == ("live", "")
    assert resolve("done", "live") == ("live", "single_active_run")
    assert resolve("empty", "live") == ("empty", "unattributed")
    ledger.acquire_run_lease("live", owner_id="other")
    assert resolve("done", "live") == ("done", "unattributed")
    assert resolve("live") == ("live", "unattributed")


def test_lease_does_not_backdate_events(paths, ledger):
    _prepare(ledger, "a")
    _prepare(ledger, "b")
    ledger.acquire_run_lease("b", owner_id="conversation")
    _poll(paths, ["a", "b"], created_at="2000-01-01T00:00:00Z")
    row, = ledger.list_host_usage("a")
    assert row["attribution"] == "unattributed" and not ledger.list_host_usage("b")


def test_delayed_poll_matches_expired_lease_at_event_time(paths, ledger, monkeypatch):
    _prepare(ledger, "a", "accepted")
    _prepare(ledger, "b")
    start = datetime(2020, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(sqlite_ledger, "_now", lambda: start)
    lease = ledger.acquire_run_lease("a", owner_id="conversation")
    monkeypatch.setattr(sqlite_ledger, "_now", lambda: start + timedelta(days=1))
    assert not ledger.list_active_run_leases()

    def resolve(timestamp):
        return hooks._resolve_host_billing_target(
            paths, conversation_id="conversation", bound_run_ids=["b", "a"], event_created_at=timestamp,
        )

    assert resolve((start + timedelta(seconds=1)).isoformat()) == ("a", "lease")
    assert resolve(lease["expires_at"]) == ("a", "lease")
    assert resolve("invalid") == ("b", "single_active_run")
    monkeypatch.setattr(sqlite_ledger, "_now", lambda: start)
    ledger.acquire_run_lease("b", owner_id="conversation")
    assert resolve(lease["acquired_at"]) == ("b", "unattributed")


def test_parallel_runs_and_replay_preserve_original_charge(paths, ledger):
    _prepare(ledger, "a")
    _prepare(ledger, "b")
    _poll(paths, ["a", "b"], output_tokens=None)
    row, = ledger.list_host_usage("a")
    assert row["attribution"] == "unattributed"
    ledger.acquire_run_lease("b", owner_id="conversation")
    assert hooks._resolve_host_billing_target(
        paths, conversation_id="conversation", bound_run_ids=["b"], host_call_id=row["host_call_id"],
    )[0] == "a"
    _poll(paths, ["b"], name="rotated")
    assert ledger.list_host_usage("a") == [row]
    assert not ledger.list_host_usage("b")


def test_replay_fills_missing_usage_only_on_original_attributed_run(paths, ledger):
    _prepare(ledger, "a")
    _prepare(ledger, "b")
    _poll(paths, ["a"], output_tokens=None)
    _poll(paths, ["b"], name="rotated")
    row, = ledger.list_host_usage("a")
    assert row["output_tokens"] == 2 and row["attribution"] == ""
    assert not ledger.list_host_usage("b")


@pytest.mark.parametrize("issue", ["", "unattributed", "host_conflict", "usage_conflict", "worker_missing"])
def test_promotion_evidence_independent_of_legacy_completeness(ledger, issue):
    ledger.record_telemetry(
        run_id="live", agent_id="agent", family="family", role="implement",
        input_tokens=1, output_tokens=None if issue == "worker_missing" else 0,
    )
    ledger.record_host_usage(
        "live", "call", attribution="unattributed" if issue == "unattributed" else "", input_tokens=0, output_tokens=0,
    )
    with ledger._tx(immediate=True) as conn:
        if issue == "host_conflict":
            conn.execute("INSERT INTO host_usage(run_id,host_call_id,created_at) VALUES('other','call','legacy')")
        if issue == "usage_conflict":
            conn.execute("UPDATE telemetry SET usage_conflict_json=?", ('{"input_tokens":[1,2]}',))
    result = audit.compute_run_token_kpis(ledger, "live")
    assert result["strict_end_to_end_complete"] is (issue != "worker_missing")
    assert result["host_usage_status"] == "available"
    assert result["host_usage_attributed_count"] == int(issue != "unattributed")
    assert result["host_usage_unattributed_count"] == int(issue == "unattributed")
    assert result["host_usage_conflict_count"] == int(issue == "host_conflict")
    assert result["usage_conflict_count"] == int(issue == "usage_conflict")
    assert result["worker_missing_field_rows"] == int(issue == "worker_missing")
    assert result["host_attribution_complete"] is (issue not in {"unattributed", "host_conflict"})
    assert result["promotion_evidence_complete"] is (not issue)
    reasons = {
        "unattributed": "host_usage_unattributed", "host_conflict": "host_usage_conflict",
        "usage_conflict": "usage_conflict", "worker_missing": "worker_missing_fields",
    }
    assert result["promotion_blocking_reasons"] == ([reasons[issue]] if issue else [])


def test_promotion_reports_all_blockers_and_counts_only_complete_rows(ledger):
    ledger.record_host_usage("live", "partial", input_tokens=1)
    ledger.record_host_usage("live", "unowned", attribution="unattributed", output_tokens=0)
    ledger.record_host_usage("live", "owned", attribution="lease", input_tokens=1, output_tokens=1)
    result = audit.compute_run_token_kpis(ledger.db_path, "live")
    assert result["host_usage_attributed_count"] == result["host_usage_unattributed_count"] == 1
    assert not result["promotion_evidence_complete"]
    assert set(result["promotion_blocking_reasons"]) == {
        "host_usage_missing_fields", "host_usage_unattributed", "worker_usage_missing",
    }
