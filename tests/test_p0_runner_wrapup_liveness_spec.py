"""P0-2 / P0-3 runner wrap-up, liveness sampling, and tool-budget telemetry."""

from __future__ import annotations

import inspect
import json
import os
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import runner
from oh_bros.adapters.base import NormalizedEvent
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.contracts import FailureKind, TaskState, ToolBudgetObservation
from oh_bros.execution.tool_budget import ToolBudgetPlan, ToolBudgetTracker
from oh_bros.execution.watchdog import ActivityWatchdog
from oh_bros.storage.live_state import LiveActivityTracker

lab = phase1.lab
worker = phase1.worker


def _report(status: str = "done", summary: str = "completed") -> str:
    return (
        f"## Status\n{status}\n\n## Summary\n{summary}\n\n"
        "## Findings\n- none\n\n## Open Questions\n- none\n"
    )


def _print_json(payload: dict[str, Any]) -> str:
    return f"print({json.dumps(payload)!r}, flush=True)\n"


def _plan() -> ToolBudgetPlan:
    return ToolBudgetPlan(
        mode="adaptive",
        source="test",
        enabled=True,
        base_limit=4,
        step_limit=4,
        work_limit_quarters=16,
        raw_limit=50,
        effective_raw_limit=50,
        strict_limit=0,
        replay_limit_quarter_bytes=10**9,
        drain_window_s=20.0,
        timeout_s=60.0,
        is_read_only=True,
    )


def _install_scripted_invocation(
    lab: Any, monkeypatch: pytest.MonkeyPatch, handler: Any
) -> list[dict[str, Any]]:
    adapter = runner.get_adapter("codex", paths=lab.paths)
    calls: list[dict[str, Any]] = []

    def invocation(
        *, brief: Any, cwd: Path, attempt_dir: Path, prompt_text: str,
        resume_session_id: str | None = None, **kwargs: Any,
    ) -> Any:
        calls.append({"prompt": prompt_text, "resume_session_id": resume_session_id})
        body = handler(prompt_text=prompt_text, attempt_dir=attempt_dir, calls=calls)
        script = (
            "from pathlib import Path\nimport json, sys, time\n"
            f"attempt = Path({str(attempt_dir)!r})\n" + body
        )
        return SimpleNamespace(
            argv=[sys.executable, "-I", "-c", script],
            env=os.environ.copy(),
            cwd=cwd,
            stdin_bytes=b"",
            last_message_file=attempt_dir / "fixture-report",
        )

    monkeypatch.setattr(type(adapter), "build_invocation", lambda self, **kw: invocation(**kw))
    return calls


def test_tracker_wrapup_failure_reason_roundtrip_and_begin_round_reset() -> None:
    tracker = ToolBudgetTracker(_plan())
    assert tracker.wrapup_failure_reason is None
    tracker.wrapup_failure_reason = "lease_unavailable"
    observation = tracker.to_observation()
    assert observation.wrapup_failure_reason == "lease_unavailable"
    tracker.begin_round()
    assert tracker.wrapup_failure_reason is None
    assert tracker.to_observation().wrapup_failure_reason is None


def test_failure_report_dedupes_tool_start_by_call_id_and_emits_wrapup_reason() -> None:
    budget = ToolBudgetObservation(
        mode="adaptive",
        live_aborted=True,
        abort_reason="adaptive_raw_limit",
        wrapup_attempted=True,
        wrapup_completed=False,
        wrapup_tool_calls=1,
        wrapup_failure_reason="invalid_report",
    )
    report = runner._format_bounded_failure_report(
        final_text="",
        events=[
            NormalizedEvent(kind="tool_start", tool_name="shell", call_id="dup"),
            NormalizedEvent(kind="tool_start", tool_name="shell", call_id="dup"),
            NormalizedEvent(kind="tool_start", tool_name="read", call_id="other"),
            NormalizedEvent(kind="tool_start", tool_name="grep", call_id=""),
            NormalizedEvent(kind="tool_start", tool_name="glob"),
        ],
        stdout_text="",
        stderr_text="",
        failure_kind=FailureKind.TIMEOUT,
        failure_detail="tool_call_budget_exceeded",
        timed_out_reason=None,
        exit_code=137,
        tool_budget=budget,
    )
    assert report.count("- tool_start: shell") == 1
    assert report.count("- tool_start: read") == 1
    assert report.count("- tool_start: grep") == 1
    assert report.count("- tool_start: glob") == 1
    assert "wrapup: attempted=True completed=False tool_calls=1 reason=invalid_report" in report


def test_wrapup_failure_reason_taxonomy() -> None:
    classify = runner._wrapup_failure_reason
    assert classify(
        completed=True, lease_lost=True, deadline_exhausted=True, lease_unavailable=True,
        build_error=True, run_error=True, wrapup_tool_violation=True, timed_out=True,
        exit_code=2, valid_report=False,
    ) is None
    cases = [
        ({"lease_lost": True}, "lease_lost"),
        ({"deadline_exhausted": True}, "deadline_exhausted"),
        ({"lease_unavailable": True}, "lease_unavailable"),
        ({"build_error": True}, "build_error"),
        ({"run_error": True}, "run_error"),
        ({"wrapup_tool_violation": True}, "wrapup_tool_violation"),
        ({"timed_out": True}, "timeout"),
        ({"exit_code": 7}, "exit_code:7"),
        ({"valid_report": False, "exit_code": 0}, "invalid_report"),
    ]
    base = dict(
        completed=False, lease_lost=False, deadline_exhausted=False, lease_unavailable=False,
        build_error=False, run_error=False, wrapup_tool_violation=False, timed_out=False,
        exit_code=0, valid_report=True,
    )
    for overrides, expected in cases:
        payload = dict(base)
        payload.update(overrides)
        assert classify(**payload) == expected


def test_cli_poll_loop_uses_real_time_sleep_identity() -> None:
    source = inspect.getsource(runner._run_claimed_attempt)
    assert runner._REAL_TIME_SLEEP is time.sleep
    assert "getattr(time, \"sleep\", None) is not _REAL_TIME_SLEEP" in source
    assert "time.sleep(poll_interval)" in source


def test_simulated_clock_poll_calls_injected_sleep(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_time = runner.time
    sleeps: list[float] = []

    class _FakeTime:
        def __getattr__(self, name: str) -> Any:
            return getattr(real_time, name)

        def sleep(self, seconds: float) -> None:
            sleeps.append(float(seconds))
            real_time.sleep(min(float(seconds), 0.01))

    monkeypatch.setattr(runner, "time", _FakeTime())

    def handler(*, prompt_text: str, **_: Any) -> str:
        return (
            _print_json({"type": "thread.started", "thread_id": "sid-clock"})
            + "time.sleep(0.35)\n"
            + _print_json(
                {"type": "item.completed", "item": {"type": "agent_message", "text": _report()}}
            )
        )

    _install_scripted_invocation(lab, monkeypatch, handler)
    tid = phase1.task(lab, "sim-clock-poll", role="explore", files=["core.py"], timeout_s=120)
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert any(abs(value - 0.2) < 1e-9 for value in sleeps)


def test_semantic_silence_triggers_liveness_sampling(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    samples: list[Any] = []
    real_sample = runner.sample_process_tree

    def spy_sample(*args: Any, **kwargs: Any) -> Any:
        sample = real_sample(*args, **kwargs)
        samples.append(sample)
        return sample

    monkeypatch.setattr(runner, "sample_process_tree", spy_sample)

    class _SemanticSilentWatchdog(ActivityWatchdog):
        def mark_event(self, *, event_type: str = "other", call_id: str | None = None) -> None:
            super().mark_event(event_type=event_type, call_id=call_id)
            if event_type == "thinking_delta":
                self.last_semantic_at = time.monotonic() - 20.0

    monkeypatch.setattr(runner, "ActivityWatchdog", _SemanticSilentWatchdog)

    real_parse = CodexAdapter.parse_event_line

    def parse_with_thinking(self: CodexAdapter, line: str) -> NormalizedEvent | None:
        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            payload = None
        if isinstance(payload, dict) and payload.get("type") == "thinking_delta":
            return NormalizedEvent(kind="thinking_delta", text=str(payload.get("text") or ""))
        return real_parse(self, line)

    monkeypatch.setattr(CodexAdapter, "parse_event_line", parse_with_thinking)

    def handler(*, prompt_text: str, **_: Any) -> str:
        return (
            _print_json({"type": "thread.started", "thread_id": "sid-think"})
            + _print_json({"type": "thinking_delta", "text": "still thinking"})
            + "time.sleep(0.25)\n"
            + _print_json({"type": "thinking_delta", "text": "more thinking"})
            + _print_json(
                {"type": "item.completed", "item": {"type": "agent_message", "text": _report()}}
            )
        )

    _install_scripted_invocation(lab, monkeypatch, handler)
    tid = phase1.task(lab, "semantic-silence", role="explore", files=["core.py"], timeout_s=120)
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert samples, "thinking_delta without semantic progress must still sample liveness after 15s"


def test_spawn_round_resets_live_tool_dedupe(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    resets: list[int] = []
    real_reset = LiveActivityTracker.reset_tool_dedupe

    def spy_reset(self: LiveActivityTracker) -> None:
        resets.append(1)
        real_reset(self)

    monkeypatch.setattr(LiveActivityTracker, "reset_tool_dedupe", spy_reset)
    tid = phase1.task(lab, "reset-dedupe", role="explore", files=["core.py"], timeout_s=120)
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert resets, "begin_round must reset live tool-start dedupe"


def test_split_wrapup_lease_and_exec_timeouts_and_success_reason(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    wait_calls: list[dict[str, Any]] = []
    real_wait = runner._wait_for_channel_lease
    watchdogs: list[Any] = []
    real_watchdog = runner.ActivityWatchdog

    def spy_wait(*args: Any, **kwargs: Any) -> tuple[str | None, float]:
        wait_calls.append(dict(kwargs))
        return real_wait(*args, **kwargs)

    class _SpyWatchdog(real_watchdog):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            watchdogs.append(self)

    monkeypatch.setattr(runner, "_wait_for_channel_lease", spy_wait)
    monkeypatch.setattr(runner, "ActivityWatchdog", _SpyWatchdog)

    def handler(*, prompt_text: str, **_: Any) -> str:
        if "TOOL BUDGET EXHAUSTED" in prompt_text:
            return (
                _print_json({"type": "thread.started", "thread_id": "sid-wrap-ok"})
                + _print_json(
                    {"type": "item.completed", "item": {"type": "agent_message", "text": _report()}}
                )
            )
        return (
            _print_json({"type": "thread.started", "thread_id": "sid-wrap-ok"})
            + _print_json(
                {"type": "item.completed", "item": {"type": "agent_message", "text": "raw notes"}}
            )
            + _print_json(
                {"type": "item.started", "item": {"type": "command_execution", "id": "call-0"}}
            )
            + "time.sleep(20)\n"
        )

    _install_scripted_invocation(lab, monkeypatch, handler)
    tid = phase1.task(
        lab, "wrapup-split-timeouts", role="explore", files=["core.py"],
        max_tool_calls=1, tool_budget_mode="strict", timeout_s=300,
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.NEEDS_DECISION, result.observed.failure_detail
    assert len(wait_calls) == 2
    assert wait_calls[1]["timeout_s"] <= 45.0
    wrapup_watchdog = watchdogs[-1]
    assert 45.0 < float(wrapup_watchdog.total_timeout_s) <= 120.0
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.wrapup_completed is True
    assert result.observed.tool_budget.wrapup_failure_reason is None


def test_wrapup_lease_unavailable_records_failure_reason(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_wait = runner._wait_for_channel_lease
    wait_calls: list[dict[str, Any]] = []

    def spy_wait(*args: Any, **kwargs: Any) -> tuple[str | None, float]:
        wait_calls.append(dict(kwargs))
        if len(wait_calls) == 1:
            return real_wait(*args, **kwargs)
        return None, 0.2

    monkeypatch.setattr(runner, "_wait_for_channel_lease", spy_wait)

    def handler(*, prompt_text: str, **_: Any) -> str:
        return (
            _print_json({"type": "thread.started", "thread_id": "sid-wrap-nolease"})
            + _print_json(
                {"type": "item.completed", "item": {"type": "agent_message", "text": "raw notes"}}
            )
            + _print_json(
                {"type": "item.started", "item": {"type": "command_execution", "id": "call-0"}}
            )
            + "time.sleep(20)\n"
        )

    _install_scripted_invocation(lab, monkeypatch, handler)
    tid = phase1.task(
        lab, "wrapup-lease-unavailable", role="explore", files=["core.py"],
        max_tool_calls=1, tool_budget_mode="strict", timeout_s=300,
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.wrapup_attempted is True
    assert result.observed.tool_budget.wrapup_completed is False
    assert result.observed.tool_budget.wrapup_failure_reason == "lease_unavailable"


def test_wrapup_invalid_report_and_tool_violation_reasons(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    def invalid_handler(*, prompt_text: str, **_: Any) -> str:
        if "TOOL BUDGET EXHAUSTED" in prompt_text:
            return (
                _print_json({"type": "thread.started", "thread_id": "sid-wrap-invalid"})
                + _print_json(
                    {"type": "item.completed", "item": {"type": "agent_message", "text": "not a report"}}
                )
            )
        return (
            _print_json({"type": "thread.started", "thread_id": "sid-wrap-invalid"})
            + _print_json(
                {"type": "item.completed", "item": {"type": "agent_message", "text": "raw notes"}}
            )
            + _print_json(
                {"type": "item.started", "item": {"type": "command_execution", "id": "call-0"}}
            )
            + "time.sleep(20)\n"
        )

    _install_scripted_invocation(lab, monkeypatch, invalid_handler)
    tid = phase1.task(
        lab, "wrapup-invalid-report", role="explore", files=["core.py"],
        max_tool_calls=1, tool_budget_mode="strict", timeout_s=300,
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.wrapup_failure_reason == "invalid_report"

    def violation_handler(*, prompt_text: str, **_: Any) -> str:
        if "TOOL BUDGET EXHAUSTED" in prompt_text:
            return (
                _print_json({"type": "thread.started", "thread_id": "sid-wrap-tool"})
                + _print_json(
                    {"type": "item.started", "item": {"type": "command_execution", "id": "wrap-tool"}}
                )
                + "time.sleep(2)\n"
            )
        return (
            _print_json({"type": "thread.started", "thread_id": "sid-wrap-tool"})
            + _print_json(
                {"type": "item.completed", "item": {"type": "agent_message", "text": "raw notes"}}
            )
            + _print_json(
                {"type": "item.started", "item": {"type": "command_execution", "id": "call-0"}}
            )
            + "time.sleep(20)\n"
        )

    _install_scripted_invocation(lab, monkeypatch, violation_handler)
    tid = phase1.task(
        lab, "wrapup-tool-violation", role="explore", files=["core.py"],
        max_tool_calls=1, tool_budget_mode="strict", timeout_s=300,
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.wrapup_failure_reason == "wrapup_tool_violation"


def test_load_disabled_agents_and_mission_refresh_wiring(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    prefs = lab.paths.config_dir / "preferences.yaml"
    prefs.parent.mkdir(parents=True, exist_ok=True)
    prefs.write_text(yaml.safe_dump({"disabled_agents": ["codex"]}), encoding="utf-8")
    assert runner._load_disabled_agents(lab.paths) == ["codex"]
    seen: list[list[str]] = []
    real_load = runner._load_disabled_agents

    def spy_load(paths: Any) -> list[str]:
        loaded = real_load(paths)
        seen.append(list(loaded))
        return loaded

    monkeypatch.setattr(runner, "_load_disabled_agents", spy_load)
    tid = phase1.task(lab, "mission-disabled", role="explore", files=["core.py"], timeout_s=120)
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert seen and seen[-1] == ["codex"]
    source = inspect.getsource(runner._refresh_run_mission)
    assert "_load_disabled_agents(paths)" in source
