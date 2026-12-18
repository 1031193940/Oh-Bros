"""Per-step context evidence, independent of terminal billing and policy selection."""

import json

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import runner
from oh_bros.adapters.antigravity import AntigravityAdapter
from oh_bros.contracts import ContextBudgetConfig, NormalizedEvent, TaskBrief, resolve_effective_context_policy
from oh_bros.execution.context_budget import ContextBudgetMachine, can_inner_heal_same_session, decide_continuation
from oh_bros.execution.tool_budget import ToolBudgetTracker, resolve_tool_budget

isolated = phase1.isolated
lab = phase1.lab
worker = phase1.worker


def _parse(kind, **payload):
    frame = {"event": kind, "conversation_id": "session", kind: payload}
    event = AntigravityAdapter().parse_event_line(json.dumps(frame))
    assert event is not None and event.raw == frame
    return event


def _step(index, uncached, cached, step="agent_response", **fields):
    return _parse("step_update", step_type=step, state="DONE", step_index=index,
                  usage={"input_tokens": uncached, "cache_read_tokens": cached}, **fields)


def _peak(events):
    return runner._extract_context_peak_usage(events, adapter_kind="antigravity", agent_transport="cli")


def test_step_observation_and_session_billing():
    steps = [_step(0, 12, 2), _step(1, 6, 20, text_delta="done"), _step(2, 1, 21, "checkpoint")]
    assert [event.kind for event in steps] == ["other", "message", "other"]
    assert steps[1].text == "done"
    for event in steps:
        assert event.input_tokens is event.cached_input_tokens is None
        assert event.output_tokens is event.reasoning_output_tokens is None
    assert _peak([*steps, steps[0], steps[1]]) == (26, None, "antigravity_step", "per_step_total", 3)
    assert runner._extract_round_usage(steps, adapter_kind="antigravity") == (None,) * 5

    observed = {}
    for uncached, cached in [(19, 43), (300, 710)]:
        final = _parse("result", status="SUCCESS", usage=dict(
            input_tokens=uncached, cache_read_tokens=cached, output_tokens=9, thinking_tokens=3,
        ))
        events = [*steps, final, final, _parse("error", message="disconnected")]
        assert _peak(events) == _peak(steps)
        bill = runner._extract_round_usage(events, adapter_kind="antigravity")
        assert bill == (uncached, cached, 9, 3, None)
        runner._accumulate_round_usage(observed, bill, cumulative=True)
    assert observed["input_tokens"] == 300 and observed["cached_input_tokens"] == 710
    assert observed["rounds_total"] == 2


def test_conflicting_indices_invalid_components_and_flat_frames():
    flat = NormalizedEvent(kind="other", raw={
        "type": "step_update", "step_type": "checkpoint", "state": "DONE", "usage": {"input_tokens": 7},
    })
    steps = [_step(0, 90, 20), _step(0, 91, 20), _step(0, 90, 20), _step(1, True, 8),
             _step(2, 6, -1), _step(3, False, -2), flat]
    assert _peak(steps) == (8, None, "antigravity_step", "per_step_total", 3)
    raw_result = NormalizedEvent(kind="other", raw={"type": "result", "usage": {"input_tokens": 0}})
    assert runner._extract_round_usage([*steps, raw_result], adapter_kind="antigravity") == (0, None, None, None, None)
    assert _parse("init").kind == "session_started"
    assert _parse("step_update", step_type="tool", state="ACTIVE").kind == "tool_start"
    assert _parse("step_update", step_type="thinking", text_delta="...").kind == "thinking_delta"


def test_incomplete_steps_and_invalid_result_cannot_supply_usage():
    active = _parse("step_update", step_type="agent_response", state="ACTIVE",
                    text_delta="partial", usage={"input_tokens": 90})
    invalid = _parse("result", status="FAILED", usage={"input_tokens": 2**63, "output_tokens": True})
    assert _peak([active, invalid]) == (None, None, "none", "none", None)
    assert runner._extract_round_usage([active, invalid], adapter_kind="antigravity") == (None,) * 5
    failed = _parse("result", status="FAILED", usage={"input_tokens": 5})
    assert runner._extract_round_usage([active, failed], adapter_kind="antigravity")[0] == 5


def _observe(kind, events, *, policy=None, history=10, **options):
    brief = TaskBrief(goal="inspect")
    tracker = ToolBudgetTracker(resolve_tool_budget(brief, environ={}))
    tracker.seed_initial_prompt("x" * history)
    return runner._round_context(
        events, cfg=ContextBudgetConfig(), brief=brief, tracker=tracker, adapter_kind=kind,
        agent_transport="cli", prompt_bytes=history, use_resume_delta=False, workspace_reused=False,
        previous=None, policy=policy, **options,
    )


def _policy(kind, window=100):
    cfg = ContextBudgetConfig.model_validate({
        "adapters": {kind: {"models": {"model": {"by_channel": {"channel": window}}}}},
    })
    return resolve_effective_context_policy(
        cfg, agent_id=kind, adapter_kind=kind, resolved_model="model", provider_channel="channel",
    )


@pytest.mark.parametrize("kind,raw", [
    ("deepseek-harness", {"type": "step_end", "usage": {"inputTokens": 11, "cacheReadTokens": 3}}),
    ("claude-code", {"type": "assistant", "message": {"usage": {"input_tokens": 14}}}),
    ("omp", {"type": "message_end", "message": {"usage": {"input": 14}}}),
    ("antigravity", {"event": "step_update", "step_type": "agent_response", "state": "DONE",
                     "usage": {"input_tokens": 10, "cache_read_tokens": 4}}),
])
def test_policy_supplies_window_only_after_measurement(kind, raw):
    events = [NormalizedEvent(kind="other", raw=raw)]
    legacy = _observe(kind, events)
    assert legacy.measurement is None and "measurement" not in legacy.model_dump()
    assert legacy.context_size is None and legacy.pressure_state == "unknown"
    policy = _policy(kind)
    context = _observe(kind, events, policy=policy)
    assert (context.context_size, context.peak_ratio, context.pressure_state) == (100, 0.14, "normal")
    assert context.measurement.window_source == "configured"
    assert context.measurement.measurement_status == "valid"
    assert context.measurement.policy_sha256 == policy.policy_sha256
    missing = _observe(kind, events, policy=_policy(kind, None), history=600_000, supports_history_proxy=True)
    assert missing.pressure_state == "unknown" and missing.confidence == "per_step_total"
    assert missing.measurement.measurement_status == "missing_window"


@pytest.mark.parametrize("machine", [False, True])
def test_zero_peak_and_reported_window(machine):
    options = {"budget_machine": ContextBudgetMachine(ContextBudgetConfig())} if machine else {}
    context = _observe("antigravity", [_step(0, 0, 0)], policy=_policy("antigravity"), **options)
    assert context.peak_ratio == 0.0 and context.pressure_state == "normal"
    update = NormalizedEvent(kind="other", raw={"sessionUpdate": "usage_update", "used": 0, "size": 500})
    reported = _observe("kimi-code", [update], policy=_policy("kimi-code"), **options)
    assert reported.context_size == 500 and reported.peak_ratio == 0.0
    assert reported.measurement.window_source == "reported"


def test_history_capability_and_cumulative_filter():
    caps = AntigravityAdapter.capabilities
    assert caps.supports_history_proxy and caps.context_signal == "per_step_total"
    result = _parse("result", status="SUCCESS", usage={"input_tokens": 999})
    context = _observe("antigravity", [result], policy=_policy("antigravity"),
                       context_signal=caps.context_signal, supports_history_proxy=caps.supports_history_proxy)
    assert context.confidence == "proxy_bytes" and context.peak_input_tokens is None
    assert context.measurement.measurement_status == "missing_peak"
    update = NormalizedEvent(kind="other", raw={"sessionUpdate": "usage_update", "used": 99, "size": 100})
    proxy = _observe("custom", [update], supports_history_proxy=True, context_signal="cumulative_only")
    assert proxy.confidence == "proxy_bytes" and proxy.peak_input_tokens is None
    assert _observe("custom", []).confidence == "none"
    codex = _observe("codex", [update], policy=_policy("codex"), context_signal="cumulative_only")
    assert codex.confidence == "proxy_bytes" and codex.peak_input_tokens is None


def test_shared_adapter_uses_distinct_agent_thresholds():
    cfg = ContextBudgetConfig.model_validate({
        "mode": "enforce", "agents": {"grok-build": {"proxy_history_bytes": {"soft": 4, "high": 8}}},
    })
    for agent_id, state in [("grok-build", "high"), ("cursor-agent", "normal")]:
        policy = resolve_effective_context_policy(cfg, agent_id=agent_id, adapter_kind="cursor-agent")
        context = _observe("cursor-agent", [], policy=policy)
        assert context.pressure_state == state


def test_policy_applies_to_write_continuation_hysteresis_and_fuse():
    cfg = ContextBudgetConfig.model_validate({
        "mode": "enforce", "agents": {"antigravity": {
            "allow_write_fresh_reuse": True, "max_epochs_per_task": 1,
            "pressure_ratio": {"high": 0.65}, "models": {"model": {"context_window_tokens": 100}},
        }},
    })
    policy = resolve_effective_context_policy(
        cfg, agent_id="antigravity", adapter_kind="antigravity", resolved_model="model", access="write",
    )
    effective = policy.to_budget_config(cfg)
    machine = ContextBudgetMachine(effective)
    for used in (70, 55):
        context = _observe("antigravity", [_step(0, used, 0)], policy=policy, budget_machine=machine, is_read_only=False)
        assert context.pressure_state == "high" and context.epoch_action == "fresh_epoch"
        assert not can_inner_heal_same_session(effective, context.pressure_state, context.confidence)
    plan = decide_continuation(
        effective, session_mode="resume", is_read_only=False, is_blind_review=False,
        adapter_supports_resume=True, resume_sid="session", delta_fits=True, previous_epoch_id=1,
        previous_pressure_state="high", previous_confidence="per_step_total", worktree_exists=True,
    )
    assert plan.epoch_fuse_tripped and plan.session_action == "resume"


def test_invalid_preferences_are_logged(lab, caplog):
    phase1.put(lab.paths.config_dir, "preferences.yaml", "context_budget: {mode: invalid}")
    assert runner.load_context_budget_config(lab.paths) == ContextBudgetConfig()
    assert "preferences.yaml" in caplog.text


def test_runner_persists_resolved_policy(lab, worker):
    phase1.put(lab.paths.config_dir, "preferences.yaml", """
context_budget:
  mode: enforce
  agents:
    codex:
      models:
        flagship-model:
          proxy_history_bytes: {soft: 1, high: 2}
""")
    result = runner.execute_task(phase1.task(lab, "inspect", role="explore"), paths=lab.paths)
    context = result.observed.context
    assert context.pressure_state == "high" and context.epoch_action == "fresh_epoch"
    assert context.measurement.resolved_model == "flagship-model"
    assert context.measurement.provider_channel == "codex:default"
    row = lab.db.list_telemetry_summary()["recent"][0]
    assert json.loads(row["context_json"]) == context.model_dump(mode="json")
