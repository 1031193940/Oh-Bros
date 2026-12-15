"""P0-2/P0-3: Cursor/Grok envelopes, OMP deltas, watchdog thinking timeout, live-state heartbeat."""

from __future__ import annotations

import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from oh_bros import runtime_primitives
from oh_bros.adapters.cursor_agent import (
    CursorAgentAdapter,
    CursorSandboxPolicyError,
    _canonical_tool_name,
    _is_reparse_or_symlink,
    _managed_cursor_config_dir,
)
from oh_bros.adapters.omp import OmpAdapter
from oh_bros.contracts import AccessMode, AgentRecord, NormalizedEvent, TaskBrief
from oh_bros.execution.sandbox_policy import SANDBOX_WORKTREE_UNCONFINED
from oh_bros.quality.review_replay import extract_cli_read_files
from oh_bros.runtime_primitives import ActivityWatchdog
from oh_bros.storage import live_state as live


def _parse_cursor(**data) -> NormalizedEvent:
    event = CursorAgentAdapter().parse_event_line(json.dumps(data))
    assert isinstance(event, NormalizedEvent)
    return event


def _cursor_agent(binary: Path) -> AgentRecord:
    return AgentRecord(
        agent_id="cursor-agent", adapter="cursor-agent", display_name="Cursor Agent", vendor="cursor",
        family="cursor", selected_binary=str(binary), default_model="grok-4.7",
    )


@pytest.mark.parametrize(("raw", "canonical"), [
    ("read_file", "read"), ("view_file", "read"), ("grep_search", "grep"), ("rg", "grep"),
    ("list_dir", "glob"), ("ls", "glob"), ("bash", "shell"), ("run_command", "shell"),
    ("readToolCall", "read"), ("shell", "shell"),
])
def test_canonical_tool_name_aliases(raw, canonical):
    assert _canonical_tool_name(raw) == canonical


@pytest.mark.parametrize(("envelope", "tool"), [
    ({"function": {"name": "read_file", "arguments": {"path": "a.py"}}}, "read"),
    ({"function": {"function": {"name": "view_file", "arguments": {"path": "b.py"}}}}, "read"),
    ({"tool_name": "grep_search", "arguments": {"pattern": "x"}}, "grep"),
    ({"function": {"name": "list_dir"}}, "glob"),
    ({"function": {"name": "run_command"}}, "shell"),
])
def test_cursor_function_envelopes_normalize_aliases(envelope, tool):
    start = _parse_cursor(type="tool_call", subtype="started", call_id="c1", tool_call=envelope)
    assert (start.kind, start.tool_name, start.call_id) == ("tool_start", tool, "c1")


@pytest.mark.parametrize(("status", "output", "text"), [
    ("failure", {"error": "boom"}, "boom"),
    ("rejected", {"reason": "cancelled"}, "cancelled"),
    ("permissionDenied", {"error": {"message": "denied"}}, "denied"),
    ("timeout", {"error": "timed out"}, "timed out"),
])
def test_cursor_function_failure_results_set_exit_code(status, output, text):
    event = _parse_cursor(
        type="tool_call", subtype="completed", call_id="c2",
        tool_call={"function": {"name": "read_file", "result": {status: output}}},
    )
    assert (event.kind, event.tool_name, event.exit_code, event.text) == ("tool_end", "read", 1, text)


def test_cursor_thinking_delta_and_legacy_thinking_other():
    delta = _parse_cursor(type="thinking", subtype="delta", text="considering")
    assert (delta.kind, delta.text) == ("thinking_delta", "considering")
    assert _parse_cursor(type="thinking", text="draft").kind == "other"


def test_wrapup_reuses_shared_task_cursor_config(tmp_path):
    workspace = tmp_path / "project"
    workspace.mkdir()
    task_dir = tmp_path / "tasks" / "t-1"
    adapter = CursorAgentAdapter()
    spec = adapter.build_invocation(
        agent=_cursor_agent(tmp_path / "cursor-agent.exe"),
        brief=TaskBrief(goal="Inspect workspace", access=AccessMode.WRITE),
        prompt_text="wrap", cwd=workspace, attempt_dir=task_dir / "a1" / "wrapup",
        model=None, effort=None, resume_session_id="s1", fallback_write_sandbox=False,
        sandbox_mode=SANDBOX_WORKTREE_UNCONFINED, resume_access=AccessMode.WRITE,
    )
    expected = task_dir / "cursor_config"
    assert Path(spec.env["CURSOR_CONFIG_DIR"]) == expected
    assert (expected / "cli-config.json").is_file()
    assert _managed_cursor_config_dir(task_dir / "a1") == expected
    assert _managed_cursor_config_dir(task_dir / "a1" / "wrapup") == expected


def test_managed_config_rejects_reparse_paths(tmp_path, monkeypatch):
    workspace = tmp_path / "project"
    workspace.mkdir()
    attempt = tmp_path / "attempt"
    monkeypatch.setattr(
        "oh_bros.adapters.cursor_agent._is_reparse_or_symlink",
        lambda path: Path(path).name in {"cursor_config", "cli-config.json"},
    )
    with pytest.raises(CursorSandboxPolicyError, match="symlink or reparse"):
        CursorAgentAdapter().build_invocation(
            agent=_cursor_agent(tmp_path / "cursor-agent.exe"),
            brief=TaskBrief(goal="Inspect workspace"),
            prompt_text="x", cwd=workspace, attempt_dir=attempt,
            model=None, effort=None, resume_session_id=None, fallback_write_sandbox=False,
        )


def test_is_reparse_or_symlink_detects_symlink(tmp_path):
    target = tmp_path / "real"
    target.mkdir()
    link = tmp_path / "link"
    try:
        os.symlink(target, link, target_is_directory=True)
    except OSError:
        pytest.skip("symlink creation is unavailable")
    assert _is_reparse_or_symlink(link) is True
    assert _is_reparse_or_symlink(target) is False


def test_review_replay_credits_completed_function_reads_only(tmp_path):
    rows = [
        {"type": "tool_call", "subtype": "completed", "tool_call": {
            "function": {"name": "read_file", "arguments": {"path": "ok.py"}, "result": {"success": {"content": "x"}}},
        }},
        {"type": "tool_call", "subtype": "started", "tool_call": {
            "function": {"name": "read", "arguments": {"path": "pending.py"}, "result": {"success": True}},
        }},
        {"type": "tool_call", "subtype": "completed", "tool_call": {
            "function": {"name": "view_file", "args": {"path": "failed.py"}, "result": {"error": "denied"}},
        }},
        {"type": "tool_call", "subtype": "completed", "tool_call": {
            "function": {"function": {"name": "read", "arguments": {"path": "nested.py"}, "result": {"success": True}}},
        }},
        {"type": "tool_call", "subtype": "completed", "tool_call": {
            "tool_name": "read_file", "arguments": {"path": "named.py"}, "result": {"success": {"content": "y"}},
        }},
        {"type": "tool_call", "subtype": "completed", "tool_call": {
            "readToolCall": {"args": {"path": "legacy.py"}, "result": {"success": {"content": "z"}}},
        }},
    ]
    log = tmp_path / "events.ndjson"
    log.write_text("\n".join(json.dumps(row) for row in rows), encoding="utf-8")
    assert extract_cli_read_files(log) == ["ok.py", "nested.py", "named.py", "legacy.py"]


def test_review_replay_envelope_iserror_beats_inner_success(tmp_path):
    rows = [
        {"type": "tool_call", "subtype": "completed", "call_id": "fn-fail", "tool_call": {
            "isError": True,
            "function": {"name": "read_file", "args": {"path": "a.py"}, "result": {"success": True}},
        }},
        {"type": "tool_call", "subtype": "completed", "call_id": "legacy-fail", "tool_call": {
            "isError": True,
            "readToolCall": {"args": {"path": "b.py"}, "result": {"success": True}},
        }},
    ]
    log = tmp_path / "events.ndjson"
    log.write_text("\n".join(json.dumps(row) for row in rows), encoding="utf-8")
    assert extract_cli_read_files(log) == []


def test_omp_message_update_thinking_and_text_delta():
    adapter = OmpAdapter()
    thinking = adapter.parse_event_line(json.dumps({
        "type": "message_update",
        "assistantMessageEvent": {"type": "thinking_delta", "delta": "plan"},
    }))
    text = adapter.parse_event_line(json.dumps({
        "type": "message_update",
        "assistantMessageEvent": {"type": "text_delta", "delta": "hello"},
    }))
    other = adapter.parse_event_line(json.dumps({
        "type": "message_update",
        "assistantMessageEvent": {"type": "toolcall_start"},
    }))
    assert isinstance(thinking, NormalizedEvent) and (thinking.kind, thinking.text) == ("thinking_delta", "plan")
    assert isinstance(text, NormalizedEvent) and (text.kind, text.text) == ("text_delta", "hello")
    assert isinstance(other, NormalizedEvent) and other.kind == "other"


@pytest.fixture
def clock(monkeypatch):
    origin = 1_000.0
    state = SimpleNamespace(seconds=0.0)
    monkeypatch.setattr(
        runtime_primitives, "watchdog_time", SimpleNamespace(monotonic=lambda: origin + state.seconds),
    )
    return state


def test_watchdog_thinking_timeout_and_semantic_anchor(clock):
    wd = ActivityWatchdog(10_000.0, 300.0, 10.0, suspect_window_s=0.0)
    clock.seconds = 1.0
    wd.mark_event(event_type="thinking_delta")
    started = wd.thinking_started_at
    semantic = wd.last_semantic_at
    clock.seconds = 2.0
    wd.mark_event(event_type="thinking_delta")
    assert wd.thinking_started_at == started
    assert wd.last_semantic_at == semantic
    clock.seconds = 3.0
    wd.mark_event(event_type="other")
    assert wd.last_semantic_at == semantic
    diag = wd.diagnostics()
    assert diag["thinking_elapsed_s"] == pytest.approx(2.0)
    assert diag["semantic_silent_s"] == pytest.approx(3.0 - (semantic - 1_000.0))
    clock.seconds = 11.0
    assert wd.check() == (True, "idle_timeout")
    assert (wd.verdict, wd.attribution) == ("thinking_timeout", "agent_behavior")


def test_watchdog_semantic_events_clear_thinking(clock):
    wd = ActivityWatchdog(10_000.0, 300.0, 10.0)
    clock.seconds = 1.0
    wd.mark_event(event_type="thinking_delta")
    clock.seconds = 2.0
    wd.mark_event(event_type="text_delta")
    assert wd.thinking_started_at is None
    assert wd.last_semantic_at == wd.last_event_at
    clock.seconds = 3.0
    wd.mark_event(event_type="other")
    assert wd.last_semantic_at == wd.last_event_at
    clock.seconds = 20.0
    assert wd.check() == (False, "")


def test_live_state_thinking_heartbeat_and_call_id_dedupe(tmp_path, monkeypatch):
    now = [5.0]
    monkeypatch.setattr(live, "monotonic", lambda: now[0])
    tracker = live.LiveActivityTracker(
        tmp_path, run_id="run", task_id="task", attempt=1, agent_id="cursor-agent", family="cursor", throttle_s=1.0,
    )
    tracker.set_phase("running", "Working")
    before = live.read_live_state(tmp_path)
    assert before is not None
    tracker.record_event(NormalizedEvent("thinking_delta", text="abc"))
    tracker.record_event(NormalizedEvent("thinking_delta", text="de"))
    throttled = live.read_live_state(tmp_path)
    assert throttled is not None
    assert throttled["thinking_events"] == before["thinking_events"]
    assert live.read_live_events(tmp_path)[-1]["kind"] == "phase"
    now[0] += 1.0
    tracker.record_event(NormalizedEvent("thinking_delta", text="f"))
    state = live.read_live_state(tmp_path)
    assert state is not None
    assert (state["thinking_events"], state["thinking_chars"], state["activity"]) == (3, 6, "Thinking")
    assert all(event["kind"] != "thinking_delta" for event in live.read_live_events(tmp_path))
    tracker.record_event(NormalizedEvent("tool_start", call_id="same", tool_name="read"))
    tracker.record_event(NormalizedEvent("tool_start", call_id="same", tool_name="read"))
    tracker.record_event(NormalizedEvent("tool_start", call_id="other", tool_name="grep"))
    assert live.read_live_state(tmp_path)["tool_use_count"] == 2
    tracker.reset_tool_dedupe()
    tracker.record_event(NormalizedEvent("tool_start", call_id="same", tool_name="read"))
    assert live.read_live_state(tmp_path)["tool_use_count"] == 3
