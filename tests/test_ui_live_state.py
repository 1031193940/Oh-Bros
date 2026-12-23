"""Live activity file contract, runner lifecycle and read-only ledger views."""

import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor

import pytest

from oh_bros import runner
from oh_bros.adapters.base import NormalizedEvent
from oh_bros.contracts import TaskState
from oh_bros.execution.process_tree import spawn_managed_process
from oh_bros.ui import live_state as live
from test_windows_sandbox_policy import _agent, _prepare_write, local_paths as local_paths


def make_tracker(directory, **kwargs):
    return live.LiveActivityTracker(directory, run_id="run", task_id="task", attempt=1,
                                    agent_id="codex", family="openai", **kwargs)


@pytest.mark.parametrize("credential", [
    "Bearer opaque.test", "sk-proj-private123", "AKIAIOSFODNN7EXAMPLE", "AIzaSyTEST123",
    "X-API-Key: hidden", "api_key=hidden", "token=hidden", "password='two words'", 'secret="two words"',
    '"access_token": "hidden"', "Authorization: Basic aGVsbG8=", "OPENAI_API_KEY=hidden", "Bearer 'hidden'",
    "X-API-Key: Bearer exampleValue",
    "ghp_exampleOnly123", "github_pat_11EXAMPLE_only-value", "gho_exampleOnly", "ghs_exampleOnly",
    "xoxb-0000-example-only", "xoxp-1-2-example", "xoxa-2-example", "xoxr-example", "xoxs-example",
])
def test_redaction(credential):
    assert live.redact_sensitive_text(f"before {credential}\nafter") == "before [REDACTED]\nafter"


@pytest.mark.parametrize(("text", "expected"), [
    ("git clone https://user:hunter2@github.com/o/r.git", "git clone https://[REDACTED]@github.com/o/r.git"),
    ("postgres://admin:pa:ss@db:5432/x", "postgres://[REDACTED]@db:5432/x"),
    ("url=https://u:p%40ss@host/a and more", "url=https://[REDACTED]@host/a and more"),
    ('{"remote": "https://u:p@h/x", "mail": "a@b"}', '{"remote": "https://[REDACTED]@h/x", "mail": "a@b"}'),
    ("ssh://git@github.com/o/r and https://host:8080/x", "ssh://git@github.com/o/r and https://host:8080/x"),
])
def test_url_credential_redaction(text, expected):
    assert live.redact_sensitive_text(text) == expected


def test_lifecycle_and_throttle(tmp_path, monkeypatch):
    now = [5.0]
    monkeypatch.setattr(live, "monotonic", lambda: now[0])
    tracker = make_tracker(tmp_path, throttle_s=1)
    tracker.set_phase("running", "Thinking", pid=121, sandbox_mode="native", worktree_path="workspace")
    tracker.record_event(NormalizedEvent("message", text="token=hidden"))
    assert live.read_live_state(tmp_path)["event_count"] == 1
    assert live.read_live_events(tmp_path)[-1]["summary"] == "[REDACTED]"
    now[0] += 1
    tracker.record_event(NormalizedEvent("message", text="reasoning"))
    assert live.read_live_state(tmp_path)["event_count"] == 3
    command = {"item": {"command": "cat src/test.py token=hidden"}}
    tracker.record_event(NormalizedEvent("tool_start", call_id="a", tool_name="bash", raw=command))
    block = {"message": {"content": [{"input": {"file_path": "src/a file.py", "new_string": "private body"}}]}}
    tracker.record_event(NormalizedEvent("tool_start", call_id="b", tool_name="edit", raw=block))
    state = live.read_live_state(tmp_path)
    assert [tool["call_id"] for tool in state["active_tools"]] == ["a", "b"]
    assert state["activity"] == "Using edit: src/a file.py"
    tracker.record_event(NormalizedEvent("tool_end", call_id="b", text="updated out/log.txt"), tool_name_fallback="edit")
    assert live.read_live_state(tmp_path)["activity"] == "Running shell: cat src/test.py [REDACTED]"
    tracker.record_event(NormalizedEvent("tool_end", call_id="a", exit_code=0))
    assert live.read_live_state(tmp_path)["activity"] == "Thinking"
    tracker.record_event(NormalizedEvent("error", text="secret=hidden\n" + "z" * 800))
    assert live.read_live_state(tmp_path)["error_count"] == 1
    tracker.record_event(NormalizedEvent("final", text="done"))
    tracker.finish(state="succeeded", summary="token=hidden", files=["out/log.txt", "README"])
    tracker.record_event(NormalizedEvent("message", text="late"))
    events = live.read_live_events(tmp_path)
    state = live.read_live_state(tmp_path)
    assert (state["phase"], state["pid"], state["sandbox_mode"], state["worktree_path"]) == ("finished", 121, "native", "workspace")
    assert state["active_tools"] == [] and state["tool_use_count"] == 2
    assert state["files_preview"] == ["src/test.py", "src/a file.py", "out/log.txt", "README"]
    assert state["last_event_seq"] == state["event_count"] == events[-1]["seq"] == len(events)
    assert [event["kind"] for event in events[-3:]] == ["error", "message", "phase"]
    assert events[-4]["exit_code"] == 0 and events[-4]["tool"] == "bash"
    assert all(len(event["summary"]) <= 160 and len(event["detail"]) <= 500 for event in events)
    for path in tmp_path.iterdir():
        text = path.read_text(encoding="utf-8")
        assert "hidden" not in text and "private body" not in text


def test_concurrent_stream_bounds_and_cursor(tmp_path):
    tracker = make_tracker(tmp_path, throttle_s=600)
    def write_stream(producer):
        tracker.set_phase("running", f"Stream {producer}")
        for number in range(10):
            tracker.record_event(NormalizedEvent("tool_start", call_id=f"{producer}.{number}", tool_name="edit"))
        for number in range(160):
            tracker.record_event(NormalizedEvent("message", text=str(number)))

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(write_stream, range(4)))
    tracker.set_phase("verifying", "Verifying")
    assert len(live.read_live_state(tmp_path)["active_tools"]) == 20
    tracker.finish(state="succeeded", files=[f"{number}.py" for number in range(70)])
    state = live.read_live_state(tmp_path)
    assert (state["event_count"], state["tool_use_count"], len(state["files_preview"])) == (686, 40, 50)
    events = live.read_live_events(tmp_path, limit=1000)
    assert len((tmp_path / live.LIVE_EVENTS_FILENAME).read_bytes().splitlines()) == len(events) == 500
    assert [e["seq"] for e in events] == list(range(1, 499)) + [685, 686]
    assert live.read_live_events(tmp_path, since_seq=498, limit=1) == events[-1:]
    assert live.read_live_events(tmp_path, since_seq=686) == live.read_live_events(tmp_path, limit=0) == []


def test_corrupt_files_and_failed_writes(tmp_path):
    assert live.read_live_state(tmp_path) is None and live.read_live_events(tmp_path) == []
    state_file = tmp_path / live.LIVE_STATE_FILENAME
    for data in [b"{", b"[]", b"\xff"]:
        state_file.write_bytes(data)
        assert live.read_live_state(tmp_path) is None
    (tmp_path / live.LIVE_EVENTS_FILENAME).write_bytes(b'[]\n\xff\n{"seq":"bad"}\n{"seq":3}\n{')
    assert live.read_live_events(tmp_path) == [{"seq": 3}]
    tracker = make_tracker(state_file)  # A regular file cannot be an attempt directory.
    tracker.set_phase("running", "Thinking")
    tracker.record_event(NormalizedEvent("error", text="test"))
    tracker.finish(state="failed")


@pytest.mark.parametrize("outcome", ["success", "spawn_failure", "uninstalled"])
def test_execute_task_writes_live_activity(local_paths, tmp_path, monkeypatch, outcome):
    agent = _agent("codex")
    if outcome == "uninstalled":
        agent.selected_binary = None
    ledger, task_id = _prepare_write(local_paths, tmp_path / "project", agent, monkeypatch)
    attempt_dir = local_paths.runs_dir / "sandbox-run" / "tasks" / task_id / "a1"
    item = {"id": "tool-1", "type": "command_execution", "command": "cat result.txt api_key=hidden"}
    stream = [dict(type="item.started", item=item), dict(type="item.completed", item=dict(item, exit_code=0)),
              {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n## Summary\nok"}}]
    def spawn(argv, **kwargs):
        assert live.read_live_state(attempt_dir)["phase"] == "hydrating"
        if outcome == "spawn_failure":
            raise OSError("test spawn failure")
        script = "from pathlib import Path\nPath('result.txt').write_text('done')\nprint(" + repr(
            "\n".join(json.dumps(line) for line in stream)) + ")\n"
        return spawn_managed_process([sys.executable, "-c", script], **kwargs)

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    if outcome == "spawn_failure":
        with pytest.raises(OSError, match="test spawn failure"):
            runner.execute_task(task_id, paths=local_paths)
    else:
        result = runner.execute_task(task_id, paths=local_paths)
        assert result.state == (TaskState.SUCCEEDED if outcome == "success" else TaskState.INTERRUPTED)
    state = live.read_live_state(attempt_dir)
    events = live.read_live_events(attempt_dir)
    phases = [event["phase"] for event in events if event["kind"] == "phase"]
    expected = {"success": ["worktree", "hydrating", "running", "verifying", "finished"],
                "spawn_failure": ["worktree", "hydrating", "finished"], "uninstalled": ["worktree", "finished"]}
    assert phases == expected[outcome] and state["phase"] == "finished" and state["active_tools"] == []
    assert state["activity"].startswith(ledger.get_task(task_id)["state"])
    if outcome == "success":
        assert state["pid"] > 0 and state["tool_use_count"] == 1 and state["files_preview"] == ["result.txt"]
        assert "hidden" not in json.dumps(events) and "hidden" not in json.dumps(state)


def test_ledger_inspection(local_paths, tmp_path, monkeypatch):
    ledger, task_id = _prepare_write(local_paths, tmp_path / "project", _agent("codex"), monkeypatch)
    assert ledger.list_telemetry_summary() == {"totals": {"count": 0, "succeeded": 0, "avg_duration_s": 0.0},
                                               "by_agent": [], "recent": []}
    ledger.claim_task_attempt(task_id=task_id, account_key="account", pid=os.getpid())
    with ledger._tx() as conn:
        for key, expiry in [("expired", "2000"), ("orphan", "2999")]:
            conn.execute("INSERT INTO leases VALUES (?,?,?,1,1,'',?)", (key, key, key, expiry))
        for key, expiry in [("a", "2999"), ("b", "2000"), ("c", "2999")]:
            conn.execute(
                "INSERT INTO lease_queue(task_id, bucket_key, pid, enqueued_at, heartbeat_at, expires_at) "
                "VALUES(?,'key',1,'','',?)",
                (key, expiry),
            )
        for run, task in [("r", "a"), ("r", "b"), ("r", "a"), ("s", "c")]:
            conn.execute("INSERT INTO decisions(run_id,task_id,revision,decision,created_at) VALUES(?,?,1,'accept','')", (run, task))
        for agent, success, duration in [("A", 1, 3), ("B", 1, 9), ("A", 0, 6)]:
            conn.execute("""INSERT INTO telemetry(agent_id,family,role,attempt,succeeded,duration_s,created_at)
                            VALUES(?,'family','implement',1,?,?,'')""", (agent, success, duration))
    leases = {row["task_id"]: row for row in ledger.list_active_leases()}
    assert set(leases) == {task_id, "orphan"} and leases["orphan"]["run_id"] is None
    assert leases[task_id]["agent_id"] == "codex" and leases[task_id]["attempt"] == 1
    assert [row["task_id"] for row in ledger.list_lease_queue()] == ["a", "c"]
    assert ledger.list_scope_leases() == ledger.list_scope_leases("sandbox-run")
    assert ledger.list_scope_leases()[0]["pattern"] == "result.txt" and not ledger.list_scope_leases("other")
    assert [row["id"] for row in ledger.list_decisions("r")] == [3, 2, 1]
    assert [row["id"] for row in ledger.list_decisions("r", "a", 1)] == [3]
    summary = ledger.list_telemetry_summary(1)
    assert summary["totals"] == {"count": 3, "succeeded": 2, "avg_duration_s": 6.0}
    assert summary["by_agent"][0] == {"agent_id": "A", "family": "family", "count": 2, "succeeded": 1, "avg_duration_s": 4.5}
    assert [row["id"] for row in summary["recent"]] == [3]
