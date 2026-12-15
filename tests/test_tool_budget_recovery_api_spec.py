"""P2/P4/P6 executable integration and recovery specs for tool-call budgets."""

from __future__ import annotations

import io
import json
import os
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import bench, runner
from oh_bros.adapters.base import NormalizedEvent
from oh_bros.contracts import (
    ClaimedReport,
    FailureKind,
    ObservedReport,
    TaskState,
    ToolBudgetObservation,
)
from oh_bros.execution.acp_bridge import ACPTurnResult
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE
from oh_bros.execution.tool_budget import ToolBudgetPlan, ToolBudgetTracker
from oh_bros.quality.report_parser import is_valid_structured_report
from oh_bros.quality.selfcheck_portal import SELFCHECK_REQUEST_NAME

lab = phase1.lab
worker = phase1.worker

WRAPUP_MARKER = "WRAPUP_SYNTHESIZED_REPORT"
WRAPUP_NOTE = "> [oh-bros] Tool budget exhausted; synthesized from 1-turn read-only wrap-up."


def _report(status: str = "done", summary: str = "completed") -> str:
    return (
        f"## Status\n{status}\n\n## Summary\n{summary}\n\n"
        "## Findings\n- none\n\n## Open Questions\n- none\n"
    )


def _print_json(payload: dict[str, Any]) -> str:
    return f"print({json.dumps(payload)!r}, flush=True)\n"


def _plan(**overrides: Any) -> ToolBudgetPlan:
    data: dict[str, Any] = {
        "mode": "adaptive",
        "source": "test",
        "enabled": True,
        "base_limit": 4,
        "step_limit": 4,
        "work_limit_quarters": 16,
        "raw_limit": 50,
        "effective_raw_limit": 50,
        "strict_limit": 0,
        "replay_limit_quarter_bytes": 10**9,
        "drain_window_s": 20.0,
        "timeout_s": 60.0,
        "is_read_only": False,
    }
    data.update(overrides)
    return ToolBudgetPlan(**data)


def _stub_budget(monkeypatch: pytest.MonkeyPatch, plan: ToolBudgetPlan) -> None:
    monkeypatch.setattr(runner, "probe_repo_scale_cached", lambda *_a, **_kw: ("small", 2))
    monkeypatch.setattr(runner, "resolve_tool_budget", lambda **_kw: plan)


def _install_scripted_invocation(
    lab: Any, monkeypatch: pytest.MonkeyPatch, handler: Any
) -> list[dict[str, Any]]:
    adapter = runner.get_adapter("codex", paths=lab.paths)
    calls: list[dict[str, Any]] = []

    def invocation(
        *, brief: Any, cwd: Path, attempt_dir: Path, prompt_text: str,
        resume_session_id: str | None = None, **kwargs: Any,
    ) -> Any:
        record = {
            "goal": brief.goal,
            "prompt": prompt_text,
            "attempt_dir": attempt_dir,
            "resume_session_id": resume_session_id,
        }
        calls.append(record)
        body = handler(
            brief=brief,
            attempt_dir=attempt_dir,
            prompt_text=prompt_text,
            resume_session_id=resume_session_id,
            calls=calls,
        )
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


def _seed_kimi(lab: Any) -> None:
    agent = bench._seed_agent(lab.db, "kimi-code")
    agent.capabilities.append("resume")
    lab.db.save_agent_record(agent)


def _install_fake_acp(monkeypatch: pytest.MonkeyPatch, responses: list[Any]) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []

    def fake_acp(**kwargs: Any) -> ACPTurnResult:
        calls.append(kwargs)
        index = len(calls) - 1
        assert index < len(responses), f"unexpected ACP turn #{len(calls)}"
        response = responses[index]
        return response(kwargs) if callable(response) else response

    monkeypatch.setattr(runner, "run_acp_turn", fake_acp)
    return calls


def _acp_budget_abort(
    tracker: ToolBudgetTracker, *, session_id: str, final_text: str, detail: str
) -> ACPTurnResult:
    tracker.mark_live_abort("adaptive_raw_limit")
    return ACPTurnResult(
        exit_code=137,
        session_id=session_id,
        final_text=final_text,
        tool_budget_aborted=True,
        tool_budget_reason="adaptive_raw_limit",
        tool_budget_detail=detail,
    )


# ── Structured report validation ────────────────────────────────────────────


def test_is_valid_structured_report_contract() -> None:
    assert is_valid_structured_report("## Status\ndone") is False
    assert is_valid_structured_report("raw unstructured fallback text") is False
    assert is_valid_structured_report("") is False
    assert is_valid_structured_report("## Status\nunknown\n\n## Summary\nfoo") is False
    assert is_valid_structured_report(_report()) is True
    assert is_valid_structured_report(_report("partial", "partial work")) is True
    assert is_valid_structured_report(
        json.dumps({"status": "done", "summary": "json report", "findings": []})
    ) is True
    assert is_valid_structured_report(json.dumps({"status": "done", "summary": ""})) is False


# ── Pre-prompt budget resolution edge cases ─────────────────────────────────


def test_resume_delta_and_skipped_context_pack_keep_ctx_pack_defined(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        runner, "build_context_pack", lambda **_kw: pytest.fail("context pack must be skipped")
    )
    delta_id = phase1.task(
        lab,
        "budget-resume-delta",
        role="explore",
        files=["core.py"],
        session_mode="resume",
        resume_session_id="sid-budget-delta",
    )
    delta = lab.runner.execute_task(delta_id, paths=lab.paths)
    assert delta.state == TaskState.SUCCEEDED, delta.observed.failure_detail
    delta_prompt = worker.turns[-1][1]
    assert "Resume Delta" in delta_prompt and len(delta_prompt) <= 4096
    assert "Budget:" in delta_prompt

    bare_id = phase1.task(lab, "budget-bare-readonly", role="explore")
    bare = lab.runner.execute_task(bare_id, paths=lab.paths)
    assert bare.state == TaskState.SUCCEEDED, bare.observed.failure_detail
    bare_prompt = worker.turns[-1][1]
    assert "## Execution Budget" in bare_prompt
    assert "Execution budget:" in bare_prompt
    assert bare.observed.tool_budget is not None
    assert bare.observed.tool_budget.mode == "adaptive"


def test_legacy_review_pack_without_target_diff_files_runs_cleanly(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    legacy_meta = {"review_target": "workspace_diff"}
    assert runner.parse_pack_file_list(legacy_meta, "target_diff_files") is None
    monkeypatch.setattr(
        runner,
        "_select_blind_review_pack",
        lambda *_a, **_kw: (Path("legacy-blind-pack.md"), legacy_meta),
    )
    monkeypatch.setattr(runner, "build_blind_review_pack", lambda *_a, **_kw: pytest.fail("no rebuild"))
    monkeypatch.setattr(
        runner,
        "evaluate_review_evidence",
        lambda *_a, **_kw: SimpleNamespace(
            effective_verdict="pass", coverage_ok=True, uncovered_diff_files=[]
        ),
    )
    monkeypatch.setattr(runner, "replay_cited_frozen_checks", lambda **_kw: [])
    tid = phase1.task(
        lab,
        "budget-legacy-review",
        role="verify_review",
        review_target="workspace_diff",
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.mode == "adaptive"


# ── CLI adaptive live guard + shadow + ACP wiring ───────────────────────────


class _WatchdogStub:
    def mark_event(self, **kwargs: Any) -> None:
        pass

    def mark_stdout_activity(self) -> None:
        pass


class _TrackerStub:
    def record_event(self, *args: Any, **kwargs: Any) -> None:
        pass


class _DeadHangWatchdog(runner.ActivityWatchdog):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.verdict = "dead_tool_hang"

    def check(self) -> tuple[bool, str]:
        return False, ""


class _BatchAdapter:
    def __init__(self, batches: list[list[NormalizedEvent]]) -> None:
        self._batches = iter(batches)

    def parse_event_line(self, line: str) -> list[NormalizedEvent]:
        return next(self._batches, [])


def test_cli_reader_five_parallel_reads_equal_two_work_units(tmp_path: Path) -> None:
    tracker = ToolBudgetTracker(
        _plan(step_limit=2, work_limit_quarters=8, raw_limit=20, effective_raw_limit=20),
        role="explore",
    )
    reads = [
        NormalizedEvent(kind="tool_start", tool_name="read", call_id=f"r{index}")
        for index in range(5)
    ]
    mp = SimpleNamespace(
        popen=SimpleNamespace(stdout=io.BytesIO(b"frame\n"), stderr=io.BytesIO(b"")),
    )
    state = runner._RoundIOState(
        mp=mp,
        adapter=_BatchAdapter([reads]),
        watchdog=_WatchdogStub(),
        tracker=_TrackerStub(),
        events_file=tmp_path / "events.ndjson",
        stderr_file=tmp_path / "stderr.log",
        append_logs=False,
        sandbox_mode=SANDBOX_NATIVE,
        budget_tracker=tracker,
        adapter_kind="codex",
        buffers_tool_start=False,
    )
    runner._run_stdout_reader(state)
    assert tracker.raw_calls == 5
    assert tracker.work_quarters == 8
    assert tracker.work_quarters / 4 == 2.0
    assert tracker.is_draining()
    assert state.tool_use_count == 5


def _emit_shell_starts(count: int, *, sleep_after: float = 20.0) -> str:
    lines = "".join(
        _print_json(
            {"type": "item.started", "item": {"type": "command_execution", "id": f"call-{idx}"}}
        )
        for idx in range(count)
    )
    return lines + f"time.sleep({sleep_after})\n"


def test_cli_adaptive_draining_natural_completion_succeeds(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _stub_budget(monkeypatch, _plan(work_limit_quarters=16, raw_limit=50))
    tid = phase1.task(lab, "adaptive-natural", access="write", write_scope=["core.py"], timeout_s=60)
    worker.scripts["adaptive-natural"] = _emit_shell_starts(4, sleep_after=0.1)
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    obs = result.observed
    assert obs.tool_budget is not None
    assert obs.tool_budget.work_quarters == 16
    assert obs.tool_budget.raw_calls == 4
    assert obs.tool_budget.live_aborted is False
    assert obs.tool_budget.soft_reached is True
    assert obs.tool_budget.requires_budget_decision is False


def test_cli_adaptive_tool_started_while_draining_aborts(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _stub_budget(monkeypatch, _plan(work_limit_quarters=16, raw_limit=50, drain_window_s=20.0))
    tid = phase1.task(lab, "adaptive-draining-tool", access="write", write_scope=["core.py"], timeout_s=60)
    worker.scripts["adaptive-draining-tool"] = _emit_shell_starts(5)
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.TIMEOUT
    assert result.observed.failure_detail.startswith("tool_call_budget_exceeded:")
    assert "tool_started_while_draining" in result.observed.failure_detail
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.live_aborted is True
    assert result.observed.tool_budget.abort_reason == "tool_started_while_draining"
    assert result.observed.tool_budget.requires_budget_decision is True


def test_cli_adaptive_drain_deadline_aborts(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _stub_budget(monkeypatch, _plan(work_limit_quarters=16, raw_limit=50, drain_window_s=0.15))
    tid = phase1.task(lab, "adaptive-drain-deadline", access="write", write_scope=["core.py"], timeout_s=60)
    worker.scripts["adaptive-drain-deadline"] = _emit_shell_starts(4)
    started = time.monotonic()
    result = lab.runner.execute_task(tid, paths=lab.paths)
    elapsed = time.monotonic() - started
    assert elapsed < 10.0
    assert result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.TIMEOUT
    assert result.observed.failure_detail.startswith("tool_call_budget_exceeded:")
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.abort_reason == "drain_deadline"
    assert result.observed.tool_budget.live_aborted is True


def test_shadow_mode_observes_adaptive_limit_without_killing(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _stub_budget(
        monkeypatch,
        _plan(
            mode="shadow",
            base_limit=4,
            step_limit=4,
            work_limit_quarters=4,
            raw_limit=2,
            effective_raw_limit=4,
            strict_limit=10,
            drain_window_s=0.0,
        ),
    )
    tid = phase1.task(lab, "shadow-observe", access="write", write_scope=["core.py"], timeout_s=60)
    worker.scripts["shadow-observe"] = _emit_shell_starts(3, sleep_after=0.1)
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    obs = result.observed
    assert obs.tool_budget is not None
    assert obs.tool_budget.mode == "shadow"
    assert obs.tool_budget.raw_calls == 3
    assert obs.tool_budget.live_aborted is False
    assert obs.tool_budget.shadow_would_abort_at is not None
    assert obs.tool_budget.requires_budget_decision is False


def test_runner_consumes_acp_budget_fields_without_overwriting_detail(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _seed_kimi(lab)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *_a, **_kw: pytest.fail("no CLI"))

    def first(kwargs: dict[str, Any]) -> ACPTurnResult:
        tracker = kwargs["budget_tracker"]
        assert isinstance(tracker, ToolBudgetTracker)
        return _acp_budget_abort(
            tracker,
            session_id="sid-acp-budget",
            final_text="",
            detail="LOCKED_ACP_DETAIL",
        )

    calls = _install_fake_acp(monkeypatch, [first])
    tid = phase1.task(
        lab, "acp-budget-wire", agent="kimi-code", access="write", write_scope=["core.py"], timeout_s=120
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert len(calls) == 1
    assert isinstance(calls[0]["budget_tracker"], ToolBudgetTracker)
    assert result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.TIMEOUT
    assert result.observed.failure_detail == "LOCKED_ACP_DETAIL"
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.live_aborted is True
    assert result.observed.tool_budget.abort_reason == "adaptive_raw_limit"
    assert result.observed.tool_budget.requires_budget_decision is True


# ── Read-only fenced wrap-up recovery ───────────────────────────────────────


@pytest.mark.parametrize("status", ["done", "partial"])
def test_readonly_cli_wrapup_success_lands_needs_decision(
    lab: Any, monkeypatch: pytest.MonkeyPatch, status: str
) -> None:
    def handler(
        *, prompt_text: str, attempt_dir: Path, **_: Any
    ) -> str:
        if "TOOL BUDGET EXHAUSTED" in prompt_text:
            wrapup_report = _report(status, f"{WRAPUP_MARKER} {status}")
            usage = {
                "type": "turn.completed",
                "usage": {
                    "input_tokens": 111,
                    "cached_input_tokens": 22,
                    "output_tokens": 33,
                    "reasoning_output_tokens": 4,
                    "cost_usd": 0.25,
                },
                "total_cost_usd": 0.25,
            }
            return (
                _print_json({"type": "thread.started", "thread_id": "sid-wrapup"})
                + _print_json(
                    {"type": "item.completed", "item": {"type": "agent_message", "text": wrapup_report}}
                )
                + _print_json(usage)
            )
        return (
            _print_json({"type": "thread.started", "thread_id": "sid-wrapup"})
            + _print_json(
                {
                    "type": "item.completed",
                    "item": {"type": "agent_message", "text": f"raw notes without sections ({status})"},
                }
            )
            + _print_json(
                {"type": "item.started", "item": {"type": "command_execution", "id": "call-0"}}
            )
            + "time.sleep(20)\n"
        )

    calls = _install_scripted_invocation(lab, monkeypatch, handler)
    tid = phase1.task(
        lab,
        "wrapup-cli-success",
        role="explore",
        files=["core.py"],
        tool_budget_mode="strict",
        max_tool_calls=1,
        timeout_s=300,
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert len(calls) == 2
    assert calls[0]["resume_session_id"] is None
    assert calls[1]["resume_session_id"] == "sid-wrapup"
    assert "TOOL BUDGET EXHAUSTED" in calls[1]["prompt"]
    assert "Do NOT call" in calls[1]["prompt"]
    assert "## Status" in calls[1]["prompt"] and "## Summary" in calls[1]["prompt"]
    assert result.state == TaskState.NEEDS_DECISION
    obs = result.observed
    assert obs.failure_kind == FailureKind.TIMEOUT
    assert obs.failure_detail.startswith("tool_call_budget_exceeded:")
    assert obs.salvaged_from_timeout is False
    assert obs.tool_use_count == 1
    assert (obs.input_tokens, obs.cached_input_tokens) == (111, 22)
    assert (obs.output_tokens, obs.reasoning_output_tokens) == (33, 4)
    assert obs.cost_usd == pytest.approx(0.25)
    assert obs.phase_timings["agent_exec_s"] > 0.0
    assert obs.tool_budget is not None
    assert obs.tool_budget.wrapup_attempted is True
    assert obs.tool_budget.wrapup_completed is True
    assert obs.tool_budget.wrapup_tool_calls == 0
    assert obs.tool_budget.requires_budget_decision is False
    assert result.claimed.status == status
    assert result.claimed.summary == f"{WRAPUP_MARKER} {status}"
    report_text = Path(str(obs.report_artifact_ref)).read_text(encoding="utf-8")
    assert WRAPUP_MARKER in report_text and WRAPUP_NOTE.strip() in report_text


def test_readonly_wrapup_acquires_and_releases_a_channel_lease(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.storage.sqlite_ledger import Ledger

    real_wait = runner._wait_for_channel_lease
    real_release = Ledger.release_lease
    wait_calls: list[dict[str, Any]] = []
    slots: list[str | None] = []
    released: list[str] = []

    def spy_wait(*args: Any, **kwargs: Any) -> tuple[str | None, float]:
        wait_calls.append(dict(kwargs))
        slot, waited = real_wait(*args, **kwargs)
        slots.append(slot)
        return slot, waited

    def spy_release(self: Any, slot: str) -> None:
        released.append(slot)
        real_release(self, slot)

    monkeypatch.setattr(runner, "_wait_for_channel_lease", spy_wait)
    monkeypatch.setattr(Ledger, "release_lease", spy_release)

    def handler(*, prompt_text: str, **_: Any) -> str:
        if "TOOL BUDGET EXHAUSTED" in prompt_text:
            return (
                _print_json({"type": "thread.started", "thread_id": "sid-wrapup-lease"})
                + _print_json(
                    {"type": "item.completed", "item": {"type": "agent_message", "text": _report()}}
                )
            )
        return (
            _print_json({"type": "thread.started", "thread_id": "sid-wrapup-lease"})
            + _print_json(
                {"type": "item.completed", "item": {"type": "agent_message", "text": "raw notes"}}
            )
            + _print_json(
                {"type": "item.started", "item": {"type": "command_execution", "id": "call-0"}}
            )
            + "time.sleep(20)\n"
        )

    calls = _install_scripted_invocation(lab, monkeypatch, handler)
    tid = phase1.task(
        lab,
        "wrapup-channel-lease",
        role="explore",
        files=["core.py"],
        tool_budget_mode="strict",
        max_tool_calls=1,
        timeout_s=300,
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert len(calls) == 2
    assert len(wait_calls) == 2
    assert wait_calls[1]["timeout_s"] <= 45.0
    assert slots[1] is not None and slots[1] in released
    assert result.state == TaskState.NEEDS_DECISION
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.wrapup_completed is True


def test_readonly_wrapup_skips_spawn_when_channel_lease_is_unavailable(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_wait = runner._wait_for_channel_lease
    wait_calls: list[dict[str, Any]] = []

    def spy_wait(*args: Any, **kwargs: Any) -> tuple[str | None, float]:
        wait_calls.append(dict(kwargs))
        if len(wait_calls) == 1:
            return real_wait(*args, **kwargs)
        return None, 0.4

    monkeypatch.setattr(runner, "_wait_for_channel_lease", spy_wait)

    def handler(*, prompt_text: str, **_: Any) -> str:
        if "TOOL BUDGET EXHAUSTED" in prompt_text:
            return _print_json(
                {"type": "item.completed", "item": {"type": "agent_message", "text": _report()}}
            )
        return (
            _print_json({"type": "thread.started", "thread_id": "sid-wrapup-no-lease"})
            + _print_json(
                {"type": "item.completed", "item": {"type": "agent_message", "text": "raw notes"}}
            )
            + _print_json(
                {"type": "item.started", "item": {"type": "command_execution", "id": "call-0"}}
            )
            + "time.sleep(20)\n"
        )

    calls = _install_scripted_invocation(lab, monkeypatch, handler)
    tid = phase1.task(
        lab,
        "wrapup-no-channel-lease",
        role="explore",
        files=["core.py"],
        tool_budget_mode="strict",
        max_tool_calls=1,
        timeout_s=300,
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert len(calls) == 1
    assert len(wait_calls) == 2
    assert wait_calls[1]["timeout_s"] <= 45.0
    assert result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.TIMEOUT
    assert result.observed.queue_waited_s >= 0.4
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.wrapup_attempted is True
    assert result.observed.tool_budget.wrapup_completed is False


def test_readonly_wrapup_skips_spawn_when_lease_lost_after_build_invocation(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_wait = runner._wait_for_channel_lease
    lease_events: list[threading.Event] = []

    def spy_wait(*args: Any, **kwargs: Any) -> tuple[str | None, float]:
        lease_events.append(kwargs["lease_lost"])
        return real_wait(*args, **kwargs)

    monkeypatch.setattr(runner, "_wait_for_channel_lease", spy_wait)
    real_spawn = runner.spawn_managed_process
    spawned: list[Any] = []

    def spy_spawn(*args: Any, **kwargs: Any) -> Any:
        spawned.append(args)
        return real_spawn(*args, **kwargs)

    monkeypatch.setattr(runner, "spawn_managed_process", spy_spawn)

    def handler(*, prompt_text: str, **_: Any) -> str:
        if "TOOL BUDGET EXHAUSTED" in prompt_text:
            assert len(lease_events) == 2
            lease_events[-1].set()
            return (
                _print_json({"type": "thread.started", "thread_id": "sid-wrapup-lost"})
                + _print_json(
                    {"type": "item.completed", "item": {"type": "agent_message", "text": _report()}}
                )
            )
        return (
            _print_json({"type": "thread.started", "thread_id": "sid-wrapup-lost"})
            + _print_json(
                {"type": "item.completed", "item": {"type": "agent_message", "text": "raw notes"}}
            )
            + _print_json(
                {"type": "item.started", "item": {"type": "command_execution", "id": "call-0"}}
            )
            + "time.sleep(20)\n"
        )

    calls = _install_scripted_invocation(lab, monkeypatch, handler)
    tid = phase1.task(
        lab,
        "wrapup-lease-lost-before-spawn",
        role="explore",
        files=["core.py"],
        tool_budget_mode="strict",
        max_tool_calls=1,
        timeout_s=300,
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert len(calls) == 2
    assert len(spawned) == 1
    assert result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.CANCELLED
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.wrapup_attempted is True
    assert result.observed.tool_budget.wrapup_completed is False


def test_readonly_wrapup_recomputes_budget_after_channel_lease_wait(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_time = runner.time
    clock_offset = [0.0]

    class _FakeTime:
        def __getattr__(self, name: str) -> Any:
            return getattr(real_time, name)

        def monotonic(self) -> float:
            return real_time.monotonic() + clock_offset[0]

    monkeypatch.setattr(runner, "time", _FakeTime())
    timeout_s = 300
    origin: list[float] = []
    watchdogs: list[Any] = []
    real_watchdog = runner.ActivityWatchdog

    class _SpyWatchdog(real_watchdog):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.created_at = runner.time.monotonic()
            watchdogs.append(self)

    monkeypatch.setattr(runner, "ActivityWatchdog", _SpyWatchdog)
    real_wait = runner._wait_for_channel_lease
    wait_count = 0

    def spy_wait(*args: Any, **kwargs: Any) -> tuple[str | None, float]:
        nonlocal wait_count
        wait_count += 1
        if wait_count == 2:
            now = runner.time.monotonic()
            remaining = float(timeout_s) - (now - origin[0])
            clock_offset[0] += max(0.0, remaining - 60.0) + 30.0
        return real_wait(*args, **kwargs)

    monkeypatch.setattr(runner, "_wait_for_channel_lease", spy_wait)

    def handler(*, prompt_text: str, **_: Any) -> str:
        if not origin:
            origin.append(runner.time.monotonic())
        if "TOOL BUDGET EXHAUSTED" in prompt_text:
            return (
                _print_json({"type": "thread.started", "thread_id": "sid-wrapup-budget"})
                + _print_json(
                    {"type": "item.completed", "item": {"type": "agent_message", "text": _report()}}
                )
            )
        return (
            _print_json({"type": "thread.started", "thread_id": "sid-wrapup-budget"})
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
        lab,
        "wrapup-lease-deadline-recompute",
        role="explore",
        files=["core.py"],
        tool_budget_mode="strict",
        max_tool_calls=1,
        timeout_s=timeout_s,
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.NEEDS_DECISION
    assert wait_count == 2
    assert len(watchdogs) >= 2
    wrapup_watchdog = watchdogs[-1]
    assert 0.0 < float(wrapup_watchdog.total_timeout_s) <= 30.0
    elapsed_at_wrapup = float(wrapup_watchdog.created_at) - origin[0]
    assert elapsed_at_wrapup + float(wrapup_watchdog.total_timeout_s) <= timeout_s + 1.0


def test_kimi_readonly_acp_wrapup_stays_acp_and_accumulates_usage(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _seed_kimi(lab)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *_a, **_kw: pytest.fail("no CLI -S"))

    def first(kwargs: dict[str, Any]) -> ACPTurnResult:
        tracker = kwargs["budget_tracker"]
        assert isinstance(tracker, ToolBudgetTracker)
        return _acp_budget_abort(
            tracker,
            session_id="sid-kimi-wrap",
            final_text="unstructured partial transcript",
            detail="tool_call_budget_exceeded: locked main ACP detail",
        )

    def second(kwargs: dict[str, Any]) -> ACPTurnResult:
        assert kwargs["use_pool"] is False
        assert kwargs["resume_session_id"] == "sid-kimi-wrap"
        assert "TOOL BUDGET EXHAUSTED" in kwargs["prompt_text"]
        fence = kwargs["budget_tracker"]
        assert isinstance(fence, ToolBudgetTracker)
        assert fence.plan.mode == "strict" and fence.plan.strict_limit == 1
        assert fence.deny_all_tools is True
        report = _report("done", f"{WRAPUP_MARKER} acp")
        result = ACPTurnResult(
            exit_code=0,
            session_id="sid-kimi-wrap",
            final_text=report,
            events=[NormalizedEvent(kind="message", text=report)],
            input_tokens=50,
            output_tokens=7,
            cost_usd=0.05,
        )
        setattr(result, "cached_input_tokens", 5)
        setattr(result, "reasoning_output_tokens", 2)
        return result

    calls = _install_fake_acp(monkeypatch, [first, second])
    tid = phase1.task(lab, "kimi-wrapup-ok", agent="kimi-code", role="explore", timeout_s=300)
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert len(calls) == 2
    assert result.state == TaskState.NEEDS_DECISION
    obs = result.observed
    assert obs.failure_kind == FailureKind.TIMEOUT
    assert obs.failure_detail.startswith("tool_call_budget_exceeded:")
    assert (obs.input_tokens, obs.cached_input_tokens) == (50, 5)
    assert (obs.output_tokens, obs.reasoning_output_tokens) == (7, 2)
    assert obs.cost_usd == pytest.approx(0.05)
    assert obs.tool_budget is not None
    assert obs.tool_budget.wrapup_attempted and obs.tool_budget.wrapup_completed
    assert obs.tool_budget.requires_budget_decision is False
    assert result.claimed.summary == f"{WRAPUP_MARKER} acp"


def test_kimi_acp_wrapup_preturn_failure_stays_interrupted_without_reject(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _seed_kimi(lab)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *_a, **_kw: pytest.fail("no CLI -S"))

    def first(kwargs: dict[str, Any]) -> ACPTurnResult:
        return _acp_budget_abort(
            kwargs["budget_tracker"],
            session_id="sid-kimi-pret",
            final_text="raw plain text",
            detail="tool_call_budget_exceeded: original diagnostics must survive",
        )

    def second(kwargs: dict[str, Any]) -> ACPTurnResult:
        assert kwargs["use_pool"] is False
        assert kwargs["resume_session_id"] == "sid-kimi-pret"
        return ACPTurnResult(fallback_to_cli=True, fallback_reason="pre-turn failure")

    calls = _install_fake_acp(monkeypatch, [first, second])
    tid = phase1.task(lab, "kimi-wrapup-pret", agent="kimi-code", role="explore", timeout_s=300)
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert len(calls) == 2
    assert result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.TIMEOUT
    assert result.observed.failure_detail == "tool_call_budget_exceeded: original diagnostics must survive"
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.wrapup_attempted is True
    assert result.observed.tool_budget.wrapup_completed is False
    assert result.observed.tool_budget.requires_budget_decision is True


def test_wrapup_parallel_tool_start_violations_count_actual_k(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _seed_kimi(lab)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *_a, **_kw: pytest.fail("no CLI -S"))

    def first(kwargs: dict[str, Any]) -> ACPTurnResult:
        return _acp_budget_abort(
            kwargs["budget_tracker"],
            session_id="sid-kimi-k",
            final_text="plain transcript before wrapup",
            detail="tool_call_budget_exceeded: locked original parallel detail",
        )

    def second(kwargs: dict[str, Any]) -> ACPTurnResult:
        assert kwargs["resume_session_id"] == "sid-kimi-k"
        return ACPTurnResult(
            exit_code=137,
            session_id="sid-kimi-k",
            final_text="",
            events=[
                NormalizedEvent(kind="tool_start", tool_name="read", call_id="wrap-tool-1"),
                NormalizedEvent(kind="tool_start", tool_name="shell", call_id="wrap-tool-2"),
            ],
            tool_use_count=99,
            tool_budget_aborted=True,
            tool_budget_reason="strict_raw_limit",
            tool_budget_detail="WRAPUP_FENCE_MUST_NOT_OVERWRITE",
            input_tokens=9,
            output_tokens=3,
            cost_usd=0.01,
        )

    calls = _install_fake_acp(monkeypatch, [first, second])
    tid = phase1.task(lab, "kimi-wrapup-k", agent="kimi-code", role="explore", timeout_s=300)
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert len(calls) == 2
    assert result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.TIMEOUT
    assert result.observed.failure_detail == "tool_call_budget_exceeded: locked original parallel detail"
    assert result.observed.failure_detail != "WRAPUP_FENCE_MUST_NOT_OVERWRITE"
    assert result.observed.tool_use_count == 2
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.wrapup_attempted is True
    assert result.observed.tool_budget.wrapup_completed is False
    assert result.observed.tool_budget.wrapup_tool_calls == 2
    assert result.observed.tool_budget.requires_budget_decision is True
    assert (result.observed.input_tokens, result.observed.output_tokens) == (9, 3)
    assert result.observed.cost_usd == pytest.approx(0.01)


# ── Write tasks never wrap up / never salvage ───────────────────────────────


def test_write_task_budget_abort_never_wraps_up_or_salvages(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    tid = phase1.task(
        lab,
        "write-budget-no-salvage",
        access="write",
        write_scope=["core.py"],
        tool_budget_mode="strict",
        max_tool_calls=1,
        timeout_s=120,
    )
    worker.scripts["write-budget-no-salvage"] = (
        "Path('core.py').write_text('answer = 42\\n', encoding='utf-8')\n"
        + _print_json(
            {"type": "item.started", "item": {"type": "command_execution", "id": "call-0"}}
        )
        + "time.sleep(20)\n"
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.TIMEOUT
    assert result.observed.failure_detail.startswith("tool_call_budget_exceeded:")
    assert result.observed.salvaged_from_timeout is False
    assert len(worker.turns) == 1
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.live_aborted is True
    assert result.observed.tool_budget.wrapup_attempted is False
    assert result.observed.tool_budget.wrapup_completed is False
    assert result.observed.tool_budget.requires_budget_decision is True


# ── SelfCheckPortal fast-join + auto-resume / inner-heal guards ─────────────


def test_selfcheck_still_running_on_budget_abort_fast_joins_and_stays_interrupted(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    started = threading.Event()
    release = threading.Event()

    def fake_poll(self: Any, **_kwargs: Any) -> dict[str, Any] | None:
        request = self.attempt_dir / SELFCHECK_REQUEST_NAME
        if not request.exists():
            return None
        request.unlink(missing_ok=True)
        (self.attempt_dir / "portal_started").touch()
        started.set()
        release.wait(timeout=20.0)
        return {"seq": 1, "all_passed": True, "test_tampering_detected": False, "tampered_files": []}

    monkeypatch.setattr(runner.SelfCheckPortal, "poll_and_run", fake_poll)
    tid = phase1.task(
        lab,
        "budget-selfcheck",
        access="write",
        write_scope=["core.py"],
        tool_budget_mode="strict",
        max_tool_calls=2,
        acceptance_criteria=[phase1.criterion("live")],
        timeout_s=30,
    )
    worker.scripts["budget-selfcheck"] = (
        f"(attempt / {SELFCHECK_REQUEST_NAME!r}).touch()\n"
        + _print_json(
            {"type": "item.started", "item": {"type": "command_execution", "id": "call-0"}}
        )
        + "deadline = time.monotonic() + 8\n"
        + "while not (attempt / 'portal_started').exists() and time.monotonic() < deadline:\n"
        + "    time.sleep(0.02)\n"
        + _print_json(
            {"type": "item.started", "item": {"type": "command_execution", "id": "call-1"}}
        )
        + "time.sleep(20)\n"
    )
    started_at = time.monotonic()
    try:
        result = lab.runner.execute_task(tid, paths=lab.paths)
        elapsed = time.monotonic() - started_at
    finally:
        release.set()
    assert started.is_set()
    assert 3.0 <= elapsed < 12.0
    assert result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.TIMEOUT
    assert result.observed.failure_detail.startswith("tool_call_budget_exceeded:")
    assert result.observed.salvaged_from_timeout is False
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.live_aborted is True
    assert result.observed.tool_budget.requires_budget_decision is True


def test_lease_lost_during_budget_abort_selfcheck_join_returns_cancelled(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _seed_kimi(lab)
    started = threading.Event()
    release = threading.Event()

    def fake_poll(self: Any, **_kwargs: Any) -> dict[str, Any] | None:
        started.set()
        release.wait(timeout=20.0)
        return None

    monkeypatch.setattr(runner.SelfCheckPortal, "poll_and_run", fake_poll)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *_a, **_kw: pytest.fail("no CLI"))
    timer: threading.Timer | None = None

    def first(kwargs: dict[str, Any]) -> ACPTurnResult:
        nonlocal timer
        attempt_dir = kwargs["attempt_dir"]
        (attempt_dir / SELFCHECK_REQUEST_NAME).touch()
        on_poll_tick = kwargs.get("on_poll_tick")
        assert on_poll_tick is not None
        on_poll_tick()
        assert started.wait(timeout=10.0)
        # Fire the lease loss AFTER returning into the runner's budget-abort selfcheck join,
        # not before the ordinary post-exec lease check.
        timer = threading.Timer(2.0, kwargs["lease_lost"].set)
        timer.start()
        return _acp_budget_abort(
            kwargs["budget_tracker"],
            session_id="sid-lease-selfcheck",
            final_text="",
            detail="tool_call_budget_exceeded: selfcheck lease race",
        )

    calls = _install_fake_acp(monkeypatch, [first])
    tid = phase1.task(
        lab,
        "budget-selfcheck-lease",
        agent="kimi-code",
        access="write",
        write_scope=["core.py"],
        acceptance_criteria=[phase1.criterion("live")],
        timeout_s=120,
    )
    try:
        result = lab.runner.execute_task(tid, paths=lab.paths)
    finally:
        release.set()
        if timer is not None:
            timer.cancel()
    assert len(calls) == 1
    assert result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.CANCELLED
    assert result.observed.failure_detail == (
        "Concurrency lease lost before post-exec verification; attempt aborted."
    )
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.live_aborted is True


def test_auto_resume_is_skipped_on_tool_budget_abort(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    class _DeadHangWatchdog(runner.ActivityWatchdog):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.verdict = "dead_tool_hang"

        def check(self) -> tuple[bool, str]:
            return False, ""

    monkeypatch.setattr(runner, "ActivityWatchdog", _DeadHangWatchdog)

    def handler(*, prompt_text: str, **_: Any) -> str:
        if "_AUTO_RESUME" in prompt_text:
            return ""
        return (
            _print_json({"type": "thread.started", "thread_id": "sid-autoresume"})
            + _print_json(
                {"type": "item.completed", "item": {"type": "agent_message", "text": _report()}}
            )
            + _print_json(
                {"type": "item.started", "item": {"type": "command_execution", "id": "call-0"}}
            )
            + "time.sleep(20)\n"
        )

    calls = _install_scripted_invocation(lab, monkeypatch, handler)
    tid = phase1.task(
        lab, "no-auto-resume", role="explore", files=["core.py"], max_tool_calls=1, tool_budget_mode="strict", timeout_s=300
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert len(calls) == 1
    assert all("Previous tool call stalled" not in call["prompt"] for call in calls)
    assert result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.TIMEOUT
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.live_aborted is True
    assert result.observed.tool_budget.requires_budget_decision is True


def test_auto_resume_is_skipped_when_remaining_work_units_below_eight(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(runner, "ActivityWatchdog", _DeadHangWatchdog)

    def handler(*, prompt_text: str, **_: Any) -> str:
        return (
            _print_json({"type": "thread.started", "thread_id": "sid-low-auto"})
            + _print_json(
                {"type": "item.completed", "item": {"type": "agent_message", "text": _report()}}
            )
            + _print_json(
                {"type": "item.started", "item": {"type": "command_execution", "id": "call-0"}}
            )
        )

    calls = _install_scripted_invocation(lab, monkeypatch, handler)
    tid = phase1.task(
        lab,
        "no-auto-resume-low-budget",
        role="explore",
        files=["core.py"],
        tool_budget_mode="strict",
        max_tool_calls=5,
        timeout_s=300,
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert len(calls) == 1
    assert all("Previous tool call stalled" not in call["prompt"] for call in calls)
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.mode == "strict"
    assert result.observed.tool_budget.raw_calls >= 1


def test_begin_round_recharges_duplicate_call_ids_across_spawn_rounds(
    lab: Any, worker: Any
) -> None:
    check = phase1.criterion("broken", f'"{sys.executable}" tests/check.py')
    tid = phase1.task(
        lab,
        "round-dedup-heal",
        access="write",
        write_scope=["core.py", "tests/check.py"],
        max_inner_heal=1,
        frozen_paths=["tests/check.py"],
        max_changed_lines=1,
        acceptance_criteria=[check],
        timeout_s=300,
    )
    worker.scripts["round-dedup-heal"] = _print_json(
        {"type": "item.started", "item": {"type": "command_execution", "id": "dup-call"}}
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.observed.inner_heal_rounds == 1
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.raw_calls == 2


def test_runner_seed_scope_omits_kimi_prompt_file_for_non_kimi(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[tuple[str, int, str | None]] = []
    real_seed = ToolBudgetTracker.seed_initial_prompt

    def spy_seed(
        self: ToolBudgetTracker,
        prompt_text: str,
        *,
        adapter_kind: str = "",
        kimi_prompt_file: str | None = None,
    ) -> None:
        seen.append((adapter_kind, len(prompt_text), kimi_prompt_file))
        real_seed(
            self,
            prompt_text,
            adapter_kind=adapter_kind,
            kimi_prompt_file=kimi_prompt_file,
        )

    monkeypatch.setattr(ToolBudgetTracker, "seed_initial_prompt", spy_seed)
    tid = phase1.task(lab, "seed-scope-codex", role="explore", files=["core.py"])
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert seen and seen[0][0] != "kimi-code" and seen[0][2] is None


def test_runner_seed_scope_arms_kimi_prompt_file_only_for_long_kimi_prompt(
    lab: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _seed_kimi(lab)
    seen: list[tuple[str, int, str | None]] = []
    real_seed = ToolBudgetTracker.seed_initial_prompt

    def spy_seed(
        self: ToolBudgetTracker,
        prompt_text: str,
        *,
        adapter_kind: str = "",
        kimi_prompt_file: str | None = None,
    ) -> None:
        seen.append((adapter_kind, len(prompt_text), kimi_prompt_file))
        real_seed(
            self,
            prompt_text,
            adapter_kind=adapter_kind,
            kimi_prompt_file=kimi_prompt_file,
        )

    monkeypatch.setattr(ToolBudgetTracker, "seed_initial_prompt", spy_seed)
    monkeypatch.setattr(runner, "render_worker_prompt", lambda *_a, **_kw: "x" * 13_000)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *_a, **_kw: pytest.fail("no CLI"))

    def fake_acp(_kwargs: dict[str, Any]) -> ACPTurnResult:
        return ACPTurnResult(
            exit_code=0,
            session_id="sid-long-prompt",
            final_text=_report(),
            events=[NormalizedEvent(kind="message", text=_report())],
        )

    _install_fake_acp(monkeypatch, [fake_acp])
    tid = phase1.task(
        lab, "seed-scope-kimi", agent="kimi-code", role="explore", timeout_s=120
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert seen and seen[0][0] == "kimi-code" and seen[0][1] > 12_000
    assert seen[0][2] is not None
    assert str(seen[0][2]).replace("\\", "/").endswith("prompt_in/task_prompt.md")


def test_inner_heal_is_skipped_when_remaining_work_units_below_eight(
    lab: Any, worker: Any
) -> None:
    check = phase1.criterion("broken", f'"{sys.executable}" tests/check.py')
    tid = phase1.task(
        lab,
        "heal-low-budget",
        access="write",
        write_scope=["core.py", "tests/check.py"],
        max_inner_heal=1,
        frozen_paths=["tests/check.py"],
        max_changed_lines=1,
        acceptance_criteria=[check],
        tool_budget_mode="strict",
        max_tool_calls=5,
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert len(worker.turns) == 1
    assert result.observed.inner_heal_rounds == 0
    assert result.observed.checks and any(not c.passed for c in result.observed.checks)
    assert result.observed.tool_budget is not None
    assert result.observed.tool_budget.mode == "strict"
    assert result.observed.tool_budget.raw_limit == 5


# ── Digest, failure report, and dual SKILL.md surfaces ──────────────────────


def test_digest_includes_compact_budget_tag_and_stays_within_512_bytes() -> None:
    def build(observation: ToolBudgetObservation | None) -> str:
        observed = ObservedReport(
            agent_id="codex",
            family="codex",
            cwd=".",
            exit_code=0,
            duration_s=1.2,
            tool_budget=observation,
        )
        result = SimpleNamespace(
            task_id="t-digest",
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="x" * 400),
            observed=observed,
        )
        return runner._build_digest(result)  # type: ignore[arg-type]

    adaptive = build(
        ToolBudgetObservation(
            mode="adaptive",
            raw_calls=5,
            raw_limit=50,
            work_quarters=8,
            step_limit=4,
            soft_reached=True,
        )
    )
    assert "budget=work:2.0/4 raw:5/50" in adaptive
    assert adaptive.index("budget=") < adaptive.index(" | ")
    assert len(adaptive.encode("utf-8")) <= 512

    strict = build(
        ToolBudgetObservation(mode="strict", raw_calls=3, raw_limit=5)
    )
    assert "budget=strict:3/5" in strict
    assert len(strict.encode("utf-8")) <= 512

    assert "budget=" not in build(ToolBudgetObservation(mode="disabled"))
    assert "budget=" not in build(None)


def test_failure_report_includes_tool_budget_section_within_16k() -> None:
    budget = ToolBudgetObservation(
        mode="adaptive",
        source="role_adaptive",
        enforcement="live",
        raw_calls=12,
        raw_limit=10,
        work_quarters=44,
        step_limit=8,
        soft_reached=True,
        live_aborted=True,
        abort_reason="adaptive_raw_limit",
        wrapup_attempted=True,
        wrapup_completed=False,
        wrapup_tool_calls=2,
    )
    report = runner._format_bounded_failure_report(
        final_text="",
        events=[
            NormalizedEvent(kind="message", text="M" * 50_000),
            NormalizedEvent(kind="tool_start", tool_name="shell", call_id="c1"),
        ],
        stdout_text="stdout noise\n" * 5_000,
        stderr_text="stderr tail\n" * 5_000,
        failure_kind=FailureKind.TIMEOUT,
        failure_detail="tool_call_budget_exceeded: " + "x" * 5_000,
        timed_out_reason=None,
        exit_code=137,
        tool_budget=budget,
    )
    assert report.startswith("## Status\nfailed")
    assert "### Tool budget" in report
    assert "adaptive_raw_limit" in report
    assert "live_aborted: True" in report
    assert "wrapup: attempted=True completed=False tool_calls=2" in report
    assert len(report.encode("utf-8")) <= 16_384


def test_dual_skill_files_are_byte_identical_and_bounded() -> None:
    root = Path(__file__).resolve().parents[1]
    source = root / "plugins" / "oh-bros" / "skills" / "bros-orchestrate" / "SKILL.md"
    packaged = (
        root / "src" / "oh_bros" / "assets" / "plugin" / "skills" / "bros-orchestrate" / "SKILL.md"
    )
    source_bytes = source.read_bytes()
    assert source_bytes == packaged.read_bytes()
    assert len(source_bytes) <= 7200
    text = source_bytes.decode("utf-8")
    assert "tool_budget" in text and "adaptive" in text and "shadow" in text and "legacy" in text
    assert "NEEDS_DECISION" in text and "wrap-up" in text
    assert "max_tool_calls=0" in text and "tool_budget_hint" in text
    assert "`integrate_batch` is NOT a standalone interactive MCP tool" in text
