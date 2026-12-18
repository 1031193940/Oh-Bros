"""Wave 1 S2 regression coverage for provider events, task budgets and L3 probe isolation."""

from __future__ import annotations

import io
import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pydantic import ValidationError

from oh_bros import runtime_primitives as runtime
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.adapters.cursor_agent import CursorAgentAdapter
from oh_bros.contracts import (
    AgentRecord, BreakerState, CircuitBreakerRecord, FailureKind, ModelOption, ModelTier, NormalizedEvent,
    ProjectContract, TaskBrief, ToolBudgetConfig, ToolBudgetObservation,
)
from oh_bros.discovery import engine
from oh_bros.execution.tool_budget import ToolBudgetContext, ToolBudgetTracker, resolve_tool_budget
from oh_bros.paths import ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.routing.router import Router
from oh_bros.storage.sqlite_ledger import Ledger


def test_backward_compatible_brief_and_observation():
    brief = TaskBrief.model_validate({"goal": "inspect"})
    assert brief.tool_budget_mode is None and brief.allow_frozen_path_updates == []
    brief.allow_frozen_path_updates.append("tests/frozen.py")
    assert TaskBrief(goal="other").allow_frozen_path_updates == []
    assert TaskBrief.model_validate_json(brief.model_dump_json()) == brief
    with pytest.raises(ValidationError):
        TaskBrief.model_validate({"goal": "bad", "tool_budget_mode": "legacy"})
    obs = ToolBudgetObservation.model_validate({})
    assert obs.replay_bytes_limit == obs.replay_bytes_used == 0
    assert obs.wrapup_exit_code is obs.wrapup_failure_detail is None
    obs = ToolBudgetObservation(wrapup_exit_code=2, wrapup_failure_detail="resume failed")
    assert ToolBudgetObservation.model_validate_json(obs.model_dump_json()) == obs


def test_codex_exec_envelope_is_not_a_second_call():
    adapter = CodexAdapter()
    tracker = ToolBudgetTracker(resolve_tool_budget(TaskBrief(goal="run"), environ={}))
    for tool, expected in ((" ExEc ", "other"), ("apply_patch", "tool_start"), ("mcp", "tool_start")):
        for stage in ("started", "completed"):
            item = {"type": "tool_call", "id": tool, "tool": tool}
            event = adapter.parse_event_line(json.dumps({"type": "item." + stage, "item": item}))
            assert event.kind == (expected if stage == "started" else expected.replace("start", "end"))
            assert event.raw["item"] == item
            tracker.observe_frame([event])
    for stage, kind in (("started", "tool_start"), ("completed", "tool_end")):
        item = {"type": "command_execution", "id": "inner", "command": "pwd"}
        event = adapter.parse_event_line(json.dumps({"type": "item." + stage, "item": item}))
        assert (event.kind, event.call_id) == (kind, "inner")
        tracker.observe_frame([event])
    assert tracker.raw_calls == 3


@pytest.mark.parametrize("mode", [None, "adaptive"])
@pytest.mark.parametrize("read_only,window", [(True, 20), (False, 10)])
def test_explicit_step_adaptive_limits_and_prompt(mode, read_only, window):
    brief = TaskBrief(goal="inspect", max_tool_calls=13, tool_budget_mode=mode)
    context = ToolBudgetContext(role="explore", prompt_char_len=75000, is_read_only=read_only)
    plan = resolve_tool_budget(brief, environ={"OH_BROS_MAX_TOOL_CALLS": "2"}, context=context)
    assert (plan.mode, plan.source, plan.step_limit) == ("adaptive", "brief_adaptive", 13)
    assert (plan.work_limit_quarters, plan.raw_limit, plan.effective_raw_limit, plan.drain_window_s) == (52, 26, 26, window)
    ceiling = 13 * 256 * 1024 + 150000
    assert plan.replay_limit_quarter_bytes == 4 * ceiling
    for compact in (True, False):
        prompt = plan.render_prompt_guidance(compact=compact)
        assert "replay" in prompt and f"{ceiling} bytes" in prompt
        assert not compact or len(prompt) <= 220


def test_budget_mode_precedence():
    env = {"OH_BROS_MAX_TOOL_CALLS": "7"}
    for mode, limit in (("disabled", 2), ("strict", 0), ("adaptive", 0)):
        assert not resolve_tool_budget(TaskBrief(goal="x", tool_budget_mode=mode, max_tool_calls=limit), environ=env).enabled
    strict = TaskBrief(goal="x", tool_budget_mode="strict")
    plan = resolve_tool_budget(strict, environ=env)
    assert plan.strict_limit == plan.base_limit
    tracker = ToolBudgetTracker(resolve_tool_budget(strict.model_copy(update={"max_tool_calls": 1}), environ=env))
    assert tracker.observe_frame([NormalizedEvent(kind="tool_start")]).reason == "strict_raw_limit"
    for mode in ("shadow", "legacy"):
        contract = ProjectContract(tool_budget=ToolBudgetConfig(mode=mode))
        plan = resolve_tool_budget(TaskBrief(goal="x", max_tool_calls=3), contract=contract, environ=env)
        assert (plan.mode, plan.strict_limit) == ("strict", 3)
    for config, source in (({}, "env"), ({"by_role": {"explore": 7}}, "contract_by_role"),
                           ({"max_tool_calls": 7}, "contract_global")):
        contract = ProjectContract(tool_budget=ToolBudgetConfig.model_validate(config))
        for requested, expected in ((None, "strict"), ("adaptive", "adaptive")):
            brief = TaskBrief(goal="x", role="explore", tool_budget_mode=requested)
            plan = resolve_tool_budget(brief, contract=contract, environ={} if config else env)
            assert (plan.mode, plan.step_limit, plan.source) == (expected, 7, source)


def test_replay_soft_threshold_then_drain_and_byte_observation():
    plan = resolve_tool_budget(TaskBrief(goal="inspect"), environ={})
    tracker = ToolBudgetTracker(replace(plan, base_limit=0, replay_limit_quarter_bytes=160))
    tracker.seed_initial_prompt("0123456789")
    for i in range(4):
        decision = tracker.observe_frame([NormalizedEvent(kind="tool_start", call_id=str(i))], now=i)
        assert decision.phase == ("running", "running", "soft", "draining")[i]
        assert decision.entered_soft == (i == 2)
    assert not tracker.has_remaining_capacity() and tracker.should_deny_new_permission()
    obs = tracker.to_observation()
    assert obs.soft_reached and obs.replay_bytes_used == obs.replay_bytes_limit == 40
    assert not tracker.evaluate(now=22).should_abort
    assert tracker.evaluate(now=23).reason == "adaptive_replay_limit"


@pytest.mark.parametrize("kind", ["tool_start", "tool_end"])
@pytest.mark.parametrize("call_id", ["id", None])
def test_zero_tool_fence_including_missing_start(kind, call_id):
    plan = resolve_tool_budget(TaskBrief(goal="wrap up", max_tool_calls=0), environ={})
    tracker = ToolBudgetTracker(plan, deny_all_tools=True)
    decision = tracker.observe_frame([NormalizedEvent(kind=kind, call_id=call_id)])
    assert decision.reason == "wrapup_tool_violation" and tracker.abort_event.is_set()
    if call_id:
        tracker.observe_frame([NormalizedEvent(kind="tool_end", call_id=call_id)])
    assert tracker.to_observation().wrapup_tool_calls == 1 and tracker.raw_calls == 0


@pytest.mark.parametrize("unit", ["ms", "msec", "msecs", "millisecond", "milliseconds"])
def test_retry_after_milliseconds_ceil_and_floor(unit):
    assert runtime.parse_cooldown_seconds(f"retry-after: 500 {unit}", 60)[0] == 10
    assert runtime.parse_cooldown_seconds(f"wait 10001{unit.upper()}", 60)[0] == 11


@pytest.mark.parametrize("unit,seconds", [
    ("s", 12), ("sec", 12), ("seconds", 12), ("m", 720), ("min", 720), ("minutes", 720),
    ("h", 43200), ("hr", 43200), ("hours", 43200), ("months", 12), ("hoursXYZ", 12), ("msecXYZ", 12),
])
def test_cooldown_unit_boundaries(unit, seconds):
    assert runtime.parse_cooldown_seconds(f"try again in 12 {unit}", 60)[0] == seconds


@pytest.mark.parametrize("event", ["", "other", "unparsed"])
def test_noise_cannot_postpone_idle_deadline(monkeypatch, event):
    now = 0.0
    monkeypatch.setattr(runtime, "watchdog_time", SimpleNamespace(monotonic=lambda: now))
    wd = runtime.ActivityWatchdog(900)
    wd.last_tcp_established = False
    for now in (30, 60, 90, 120, 130):
        wd.mark_stdout_activity()
        wd.mark_event(event_type=event)
        assert wd.last_progress_at == 0 and wd.last_event_at == now
        assert wd.check()[0] == (now == 130)
    assert wd.verdict == "dead_reasoning_hang"


@pytest.mark.parametrize("event", ["tool_start", "tool_end", "thinking", "thinking_delta", "message", "final"])
def test_structured_progress_refreshes_deadline(monkeypatch, event):
    now = 0.0
    monkeypatch.setattr(runtime, "watchdog_time", SimpleNamespace(monotonic=lambda: now))
    wd = runtime.ActivityWatchdog(900)
    wd.last_tcp_established = False
    now = 120
    assert not wd.check()[0] and wd.state == "suspect"
    wd.mark_event(event_type=event)
    now = 130
    assert wd.last_progress_at == 120 and not wd.check()[0] and wd.state == "active"


def test_unterminated_byte_chunks_get_bounded_grace(monkeypatch):
    now = 0.0
    monkeypatch.setattr(runtime, "watchdog_time", SimpleNamespace(monotonic=lambda: now))
    wd = runtime.ActivityWatchdog(900, suspect_window_s=0)
    wd.last_tcp_established = False
    for now in (120, 121, 122):
        wd.mark_stdout_activity()
        assert wd.check()[0] == (now == 122)


def test_nested_cursor_attempt_uses_task_config(tmp_path):
    task = tmp_path / "tasks" / "id"
    attempt = task / "a12" / "wrapup" / "retry" / "nested"
    agent = AgentRecord(agent_id="cursor-agent", display_name="Cursor", vendor="cursor", family="xai",
                        selected_binary=str(tmp_path / "cursor-agent.exe"))
    spec = CursorAgentAdapter().build_invocation(
        agent=agent, brief=TaskBrief(goal="inspect"), cwd=tmp_path, attempt_dir=attempt,
        prompt_text="inspect", model="grok-4.7", effort=None, resume_session_id=None, fallback_write_sandbox=False,
    )
    assert Path(spec.env["CURSOR_CONFIG_DIR"]) == task / "cursor_config"
    assert not (attempt / "cursor_config").exists()


@pytest.fixture
def discovery(tmp_path, monkeypatch):
    for name in ("locate_claude_code", "locate_codex", "_quick_windows_codex_candidates",
                 "locate_deepseek_harness", "locate_kimi_code", "locate_omp", "locate_cursor_agent", "locate_antigravity"):
        monkeypatch.setattr(engine, name, lambda *_: [])
    for key in ("HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "CODEX_HOME"):
        monkeypatch.setenv(key, str(tmp_path / "home"))
    paths = resolve_paths()
    ensure_dirs(paths)
    return engine.DiscoveryEngine(Ledger(paths.db_path), paths)


def _record():
    return AgentRecord(
        agent_id="codex", adapter="codex", vendor="openai", display_name="Codex", family="openai",
        provider_channel="openai:default", default_model="gpt-5",
        model_options=[ModelOption(slug=name, provider="openai", provider_channel="openai:default")
                       for name in ("gpt-5", "gpt-5.1")],
    )


def _probe(discovery, tmp_path, monkeypatch, error, *, started=False, failed=False):
    events = [{"type": "error", "message": error}]
    if started:
        events.insert(0, {"type": "item.started", "item": {"type": "command_execution"}})
    if failed:
        events.insert(-1, {"type": "item.completed", "item": {"type": "command_execution", "exit_code": 1}})
    worker = Mock()
    worker.popen.stdout = io.BytesIO(b"".join(json.dumps(event).encode() + b"\n" for event in events))
    worker.popen.stderr = io.BytesIO()
    worker.popen.returncode = worker.poll.return_value = 1
    monkeypatch.setattr(engine, "spawn_managed_process", lambda *a, **kw: worker)
    result = discovery._exec_probe(
        argv=["codex"], cwd=tmp_path, stdin_bytes=b"", timeout_s=10, env={}, adapter=CodexAdapter(),
        mode="write", sandbox_mode="native", nonce="abc", shell_probe=True, read_probe=False,
    )
    discovery._apply_probe_outcome(_record(), "1", "write", result)
    return result


@pytest.mark.parametrize("error", [
    "model is not supported", "gpt-5 is not supported when using ChatGPT",
    "403 not supported for your account", "not supported with a ChatGPT account", "model_not_found",
])
def test_catalog_rejection_is_model_only(discovery, tmp_path, monkeypatch, error):
    assert runtime.is_model_catalog_error(error)
    kind, _ = runtime.classify_failure(exit_code=1, stdout_text="", stderr_text=error)
    assert kind == FailureKind.CRASH
    result = _probe(discovery, tmp_path, monkeypatch, error)
    assert not result.passed and not result.llm_passed and result.shell_passed is None
    assert result.provider_failure == FailureKind.CRASH and not engine._has_mode_evidence(result, "codex")
    assert discovery.breakers.evaluate("model:openai:default#gpt-5").state == BreakerState.OPEN
    for key in ("model:openai:default#gpt-5.1", "account:openai:default", "channel:openai:default",
                runtime.mode_breaker_key("codex", "1", "write")):
        assert discovery.ledger.get_breaker(key) is None


@pytest.mark.parametrize("error,kind", [
    ("authentication failed", FailureKind.AUTH_EXPIRED), ("quota exceeded", FailureKind.QUOTA_EXHAUSTED),
    ("too many requests", FailureKind.RATE_LIMITED),
    ("401 model_not_found", FailureKind.AUTH_EXPIRED),
    ("403 authentication failed: model_not_found", FailureKind.AUTH_EXPIRED),
    ("403 model_not_found: quota exceeded", FailureKind.QUOTA_EXHAUSTED),
])
def test_provider_rejection_does_not_fail_shell(discovery, tmp_path, monkeypatch, error, kind):
    result = _probe(discovery, tmp_path, monkeypatch, error)
    assert not result.passed and result.shell_passed is None
    assert discovery.breakers.evaluate("channel:openai:default").failure_kind == kind
    assert discovery.ledger.get_breaker(runtime.mode_breaker_key("codex", "1", "write")) is None


def test_launch_failure_has_no_shell_evidence(discovery, tmp_path, monkeypatch):
    monkeypatch.setattr(engine, "spawn_managed_process", Mock(side_effect=OSError("missing executable")))
    result = discovery._exec_probe(
        argv=["codex"], cwd=tmp_path, stdin_bytes=b"", timeout_s=10, env={}, adapter=CodexAdapter(),
        mode="write", sandbox_mode="native", nonce="abc", shell_probe=True, read_probe=False,
    )
    assert not result.passed and result.shell_passed is None
    discovery._apply_probe_outcome(_record(), "1", "write", result)
    assert discovery.ledger.get_breaker(runtime.mode_breaker_key("codex", "1", "write")) is None


def test_only_explicit_sandbox_failure_opens_permanent_breaker(discovery, tmp_path, monkeypatch):
    key = runtime.mode_breaker_key("codex", "1", "write")
    _probe(discovery, tmp_path, monkeypatch, "unknown provider failure")
    assert discovery.ledger.get_breaker(key) is None
    result = _probe(discovery, tmp_path, monkeypatch, "rate limited", started=True)
    # A start frame alone does not establish that the shell failed.
    assert result.shell_passed is None and result.provider_failure == FailureKind.RATE_LIMITED
    assert not engine._has_mode_evidence(result, "codex")
    result = _probe(discovery, tmp_path, monkeypatch, "rate limited", started=True, failed=True)
    assert result.shell_passed is False
    assert engine._has_mode_evidence(result, "codex")
    assert discovery.ledger.get_breaker(key) is None
    result = _probe(discovery, tmp_path, monkeypatch, "SetNamedSecurityInfoW failed (Win32 5)")
    assert result.shell_passed is False
    assert discovery.breakers.evaluate(key).failure_kind == FailureKind.SANDBOX_BROKEN


def test_single_channel_refreshes_both_expired_breakers(discovery):
    keys = ("channel:openai:default", "account:openai:default")
    for key in keys:
        discovery.ledger.save_breaker(CircuitBreakerRecord(
            key=key, state=BreakerState.OPEN, failure_kind=FailureKind.RATE_LIMITED,
            cooldown_until="2020-01-01T00:00:00Z",
        ))
    rec = _record()
    discovery._refresh_channel_states(rec)
    assert rec.breaker.state == BreakerState.HALF_OPEN
    assert all(discovery.ledger.get_breaker(key).state == BreakerState.HALF_OPEN for key in keys)


@pytest.mark.parametrize("observed,expected", [
    (None, ["default"]), ({}, ["default"]), ({"modelName": "gpt-5"}, ["default"]),
    ({"modelName": "auto", "effort": "max"}, ["default"]),
    ({"modelName": "gpt-5", "effort": "max", "verified": False}, ["default"]),
    ({"modelName": "gpt-5-mini", "effort": "xhigh"}, ["default"]),
    ({"modelName": "gemini-4-neon-xhigh"}, ["default", "xhigh"]),
    ({"modelName": "gemini-4-neon-xhigh", "verified": False}, ["default"]),
    ({"modelName": "gemini-4-sol-xhigh"}, ["default"]),
    ({"modelName": "gemini-4-sol-max"}, ["default"]),
    ({"modelName": "gemini-4-neon-max"}, ["default", "max"]),
    ({"modelName": "gemini-4-neon-xhigh", "effort": None}, ["default"]),
    ({"modelName": "gemini-4-neon-xhigh", "reasoning_effort": "low"}, ["default", "low"]),
    ({"modelName": "gpt-5", "effort": "xhigh"}, ["default", "xhigh"]),
    ({"modelName": "claude-opus-4", "reasoningEffort": "max"}, ["default", "max"]),
])
def test_only_host_reported_flagship_effort_is_routable(discovery, observed, expected):
    if observed is not None:
        (discovery.paths.data_dir / "host_model.json").write_text(json.dumps(observed), encoding="utf-8")
    records = {r.agent_id: r for r in discovery.discover(mode="quick")}
    host = records["native:self"]
    assert host.efforts == host.model_options[0].efforts == expected
    if observed and observed.get("modelName") == "gemini-4-sol-max":
        assert host.default_model == "gemini-4-sol-max"
        assert host.model_options[0].tier == ModelTier.WORKHORSE
    if len(expected) > 1:
        assert host.model_options[0].tier == ModelTier.FLAGSHIP
        assert host.default_model == host.model_options[0].slug == observed["modelName"]
    assert records["native:browser"].efforts == records["native:research"].efforts == ["default"]


def test_native_critical_requires_verified_effort_or_explicit_opt_in(discovery):
    paths = discovery.paths
    router = Router(discovery.ledger, paths)
    brief = TaskBrief(goal="implement", role="implement", access="write", risk="critical")

    def route():
        host = next(r for r in discovery.discover(mode="quick") if r.agent_id == "native:self")
        return router.route(brief, [host])

    blocked = route()
    assert blocked.selected_agent is None
    assert any("host_model.json" in reason and "native_critical_eligible" in reason
               for reason in blocked.filtered_out.values())
    model = paths.data_dir / "host_model.json"
    model.write_text('{"modelName":"gemini-4-neon-xhigh"}', encoding="utf-8")
    assert route().selected_agent.agent_id == "native:self"
    model.write_text("{}", encoding="utf-8")
    save_yaml_file(paths.config_dir / "preferences.yaml", {"routing": {"native_critical_eligible": True}})
    assert route().selected_agent.agent_id == "native:self"
    model.write_text('{"modelName":"gemini-4-sol-max"}', encoding="utf-8")
    assert route().selected_agent is None


def test_cursor_custom_and_supplemental_efforts_require_encoded_slug(discovery):
    save_yaml_file(discovery.paths.config_dir / "custom_agents.yaml", {"agents": {"team": {
        "adapter": "cursor-agent", "models": ["grok-4.7", "grok-4.7-xhigh"], "efforts": ["xhigh"],
        "default_effort": "xhigh",
    }}})
    save_yaml_file(discovery.paths.config_dir / "preferences.yaml", {
        "model_catalog": {"team": {"cursor": ["grok-4.6", "grok-4.6-high"]}},
    })
    rec = next(r for r in discovery.discover(mode="quick") if r.agent_id == "team")
    assert rec.efforts == ["default"]
    assert {opt.slug: opt.efforts for opt in rec.model_options} == {
        "grok-4.7": ["default"], "grok-4.7-xhigh": ["xhigh"],
        "grok-4.6": ["default"], "grok-4.6-high": ["high"],
    }
