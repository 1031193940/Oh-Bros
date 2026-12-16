"""Per-request context evidence is independent of billing and tool enforcement."""

import json
from dataclasses import replace
from functools import partial
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from oh_bros import runner
from oh_bros.adapters.registry import get_adapter
from oh_bros.contracts import ContextBudgetConfig, NormalizedEvent, TaskBrief, TaskRole
from oh_bros.execution.tool_budget import ToolBudgetTracker, evaluate_context_pressure, resolve_tool_budget


def test_window_pressure_boundaries_and_resume_priority():
    cfg = ContextBudgetConfig()
    for confidence in ("reported_window", "per_step_total"):
        pressure = partial(evaluate_context_pressure, cfg, confidence=confidence, context_size=100,
                           visible_history_bytes=10**9, is_resume_delta=True)
        assert pressure(peak_input_tokens=59) == ("normal", "resume_delta")
        assert pressure(peak_input_tokens=60) == ("soft", "resume_delta")
        assert pressure(peak_input_tokens=75) == ("high", "shadow_would_cut")
        assert pressure(peak_input_tokens=85) == ("critical", "shadow_would_cut")
        assert pressure(peak_input_tokens=85, context_size=0) == ("unknown", "resume_delta")
        assert pressure(peak_input_tokens=None) == ("unknown", "resume_delta")


def test_proxy_never_critical_and_off_never_acts():
    cfg = ContextBudgetConfig()
    pressure = partial(evaluate_context_pressure, confidence="proxy_bytes", peak_input_tokens=100,
                       context_size=100, is_resume_full=True)
    assert pressure(cfg, visible_history_bytes=0) == ("normal", "resume_full")
    assert pressure(cfg, visible_history_bytes=cfg.proxy_history_bytes.soft) == ("soft", "resume_full")
    assert pressure(cfg, visible_history_bytes=cfg.proxy_history_bytes.high) == ("high", "shadow_would_cut")
    assert pressure(cfg, visible_history_bytes=10**12) == ("high", "shadow_would_cut")
    assert pressure(ContextBudgetConfig(mode="off"), visible_history_bytes=10**12) == ("unknown", "none")
    assert pressure(ContextBudgetConfig(mode="enforce"), visible_history_bytes=10**12) == ("high", "resume_full")
    assert pressure(cfg, visible_history_bytes=10**12, confidence="none") == ("unknown", "resume_full")


def test_history_counts_utf8_without_changing_replay_or_calls():
    tracker = ToolBudgetTracker(replace(resolve_tool_budget(TaskBrief(goal="observe"), environ={}), base_limit=1))
    assert tracker.context_byte_counters() == (0, 0, 0)
    tracker.seed_initial_prompt("初")
    call = NormalizedEvent(kind="tool_start", tool_name="shell", call_id="1", text="执行")
    tracker.observe_frame([call, call, NormalizedEvent(kind="tool_end", text="输出")])
    tracker.observe_frame([NormalizedEvent(kind="message", text="ok")])
    tracker.begin_round()
    tracker.observe_frame([call, NormalizedEvent(kind="tool_end", text="a")])
    tracker.observe_frame([NormalizedEvent(kind="final", text="完")])
    assert tracker.context_byte_counters() == (len("初执行输出ok执行a完".encode()), 7, 6)
    budget = tracker.to_observation()
    assert (budget.raw_calls, budget.work_quarters, budget.replay_bytes_used) == (2, 8, len("初输出ok".encode()))
    tracker.reset_for_clean_fallback()
    assert tracker.context_byte_counters() == (0, 0, 0)
    assert tracker.discarded_round_calls == 2


def _events(adapter_kind, *frames):
    adapter = get_adapter(adapter_kind)
    return [event for frame in frames for event in runner._normalize_parsed_events(
        adapter.parse_event_line(json.dumps(frame))
    )]


def test_claude_counts_one_request_per_assistant_with_parallel_tools():
    calls = [{"type": "tool_use", "id": name, "name": "read"} for name in ("a", "b")]
    usage = {"input_tokens": 10, "cache_read_input_tokens": 60, "cache_creation_input_tokens": 5}
    events = _events(
        "claude-code",
        {"type": "assistant", "message": {"content": calls, "usage": usage}},
        {"type": "assistant", "message": {"usage": {"input_tokens": 65}}},
        {"type": "result", "usage": {"input_tokens": 999}},
    )
    assert runner._extract_context_peak_usage(events, adapter_kind="claude-code", agent_transport="cli") == (
        75, None, "claude_assistant", "per_step_total", 2,
    )
    assert runner._extract_round_usage(events, adapter_kind="claude-code")[:2] == (140, 60)


def test_deepseek_excludes_final_aggregate_and_keeps_billing():
    usage = {"inputTokens": 50, "cacheReadTokens": 30, "cacheWriteTokens": 5}
    events = _events(
        "deepseek-harness",
        {"type": "status", "phase": "step_end", "usage": {"inputTokens": 30}},
        {"type": "status", "phase": "step_end", "usage": usage},
        {"type": "final", "usage": {"inputTokens": 999}},
    )
    extract = partial(runner._extract_context_peak_usage, adapter_kind="deepseek-harness", agent_transport="cli")
    assert extract(events) == (85, None, "dsh_step", "per_step_total", 2)
    assert extract(events[-1:]) == (None, None, "none", "none", None)
    assert runner._extract_round_usage(events, adapter_kind="deepseek-harness")[0] == 999


def test_omp_uses_per_message_total():
    events = _events("omp", *[
        {"type": "message_end", "message": {"role": "assistant", "usage": {"input": value, "cacheRead": 5}}}
        for value in (60, 10)
    ])
    assert runner._extract_context_peak_usage(events, adapter_kind="omp", agent_transport="omp") == (
        65, None, "omp_message", "per_step_total", 2,
    )


def test_acp_peak_and_latest_valid_window_are_independent():
    events = [
        NormalizedEvent(kind="other", raw={"sessionUpdate": "usage_update", "used": used, "size": size})
        for used, size in [(80, 90), (70, 101), (False, -1)]
    ]
    events.append(NormalizedEvent(kind="tool_end", raw={"sessionUpdate": "tool_call_update", "size": 222}))
    for transport in ("acp", "kimi-acp", ""):
        assert runner._extract_context_peak_usage(events, adapter_kind="kimi-code", agent_transport=transport) == (
            80, 101, "acp_context_used", "reported_window", None,
        )


def test_cumulative_and_unknown_sources_never_establish_peak():
    for adapter_kind, frame, total in [
        ("codex", "turn.completed", 3_567_771), ("cursor-agent", "result", 1_190_000),
        ("generic_cli", "assistant", 900), ("kimi-code", "result", 200),
    ]:
        event = NormalizedEvent(kind="final", raw={"type": frame, "usage": {"input_tokens": total}}, input_tokens=total)
        assert runner._extract_context_peak_usage([event], adapter_kind=adapter_kind, agent_transport="cli") == (
            None, None, "none", "none", None,
        )


def test_report_context_preserves_peaks_across_rounds_and_respects_opt_out():
    brief = TaskBrief(goal="observe", session_mode="resume")
    tracker = ToolBudgetTracker(resolve_tool_budget(brief, environ={}))
    tracker.seed_initial_prompt("测试")
    observe = partial(runner._round_context, cfg=ContextBudgetConfig(), brief=brief, tracker=tracker,
                      adapter_kind="kimi-code", agent_transport="kimi-acp", prompt_bytes=6,
                      use_resume_delta=True, workspace_reused=True, previous=None)
    assert observe([], cfg=ContextBudgetConfig(mode="off")) is None
    proxy = observe([])
    assert (proxy.peak_source, proxy.confidence, proxy.visible_history_bytes) == ("history_bytes", "proxy_bytes", 6)
    assert (proxy.prompt_mode, proxy.workspace_reused, proxy.epoch_action) == ("resume_delta", True, "resume_delta")
    window = observe([NormalizedEvent(kind="other", raw={"used": 80, "size": 101})], previous=proxy)
    context = observe([NormalizedEvent(kind="other", raw={"used": 60})], previous=window)
    assert (context.peak_ratio, context.pressure_state, context.epoch_action) == (0.7921, "high", "shadow_would_cut")
    review = TaskBrief(goal="review", role=TaskRole.VERIFY_REVIEW, review_target="change")
    assert observe([], brief=review, use_resume_delta=False).prompt_mode == "blind_review"


def test_ndjson_raw_usage_and_partial_tail():
    frame = {"type": "status", "phase": "step_end", "usage": {"input_tokens": 11, "cache_read_tokens": 3}}
    with patch.object(Path, "open", return_value=StringIO(json.dumps(frame) + "\n{")):
        assert runner._extract_context_peak_usage(
            Path("events.ndjson"), adapter_kind="deepseek-harness", agent_transport="cli",
        ) == (14, None, "dsh_step", "per_step_total", 1)


def test_request_count_includes_output_only_frame_without_changing_billing():
    brief = TaskBrief(goal="observe")
    tracker = ToolBudgetTracker(resolve_tool_budget(brief, environ={}))
    tracker.seed_initial_prompt("hello")
    observe = partial(runner._round_context, cfg=ContextBudgetConfig(), brief=brief, tracker=tracker,
                      adapter_kind="claude-code", agent_transport="cli", prompt_bytes=5,
                      use_resume_delta=False, workspace_reused=False)
    fields = dict(agent_id="claude-code", family="claude", cwd=".", exit_code=0, duration_s=1.0)
    context = None
    for usage in ({"input_tokens": 33}, {"output_tokens": 9}, {"input_tokens": 22}):
        events = _events("claude-code", {"type": "assistant", "message": {"usage": usage}})
        runner._accumulate_round_usage(fields, runner._extract_round_usage(events, adapter_kind="claude-code"))
        context = observe(events, previous=context)
    report = runner._observed(**fields, context=context)
    assert (report.input_tokens, report.output_tokens, report.rounds_total) == (55, 9, 3)
    assert (report.context.peak_input_tokens, report.context.model_requests_observed) == (33, 3)
    assert report.context.pressure_state == "unknown" and report.context.prompt_mode == "fresh_full"
    assert report.model_copy(update={"context": None}) == runner._observed(**fields)
