"""P1 streaming/replay/draining tests for the tool-call budget tracker."""

from __future__ import annotations

import json

from oh_bros.adapters.base import NormalizedEvent
from oh_bros.contracts import TaskBrief
from oh_bros.execution.tool_budget import ToolBudgetPlan, ToolBudgetTracker, resolve_tool_budget


def _plan(mode="adaptive", *, base=4, step=4, work=16, raw=8, effective=None, strict=0, replay=10**9,
          drain=20.0, enabled=True, timeout=900.0):
    return ToolBudgetPlan(
        mode=mode, source="test", enabled=enabled, base_limit=base, step_limit=step,
        work_limit_quarters=work, raw_limit=raw, effective_raw_limit=raw if effective is None else effective,
        strict_limit=strict, replay_limit_quarter_bytes=replay, drain_window_s=drain, timeout_s=timeout,
    )


def _event(kind, *, text=None, call_id=None, tool_name=None, raw=None):
    return NormalizedEvent(kind=kind, text=text, call_id=call_id, tool_name=tool_name, raw=raw)


def _read(call_id=None, **kwargs):
    return [_event("tool_start", tool_name="read", call_id=call_id, **kwargs)]


def _shell(call_id=None):
    return [_event("tool_start", tool_name="shell", call_id=call_id)]


def test_strict_disabled_and_shadow_modes():
    for mode in ("strict", "legacy"):
        tracker = ToolBudgetTracker(
            _plan(mode, base=4, step=2, raw=2, effective=2, strict=2, work=0, drain=0)
        )
        assert not tracker.observe_frame(_shell("a")).should_abort
        decision = tracker.observe_frame(_shell("b"))
        assert (decision.phase, decision.reason) == ("abort", "strict_raw_limit")
        assert tracker.live_aborted and tracker.abort_event.is_set()
        assert tracker.format_digest_tag() == "budget=strict:2/2"
        assert tracker.format_abort_detail("implement").startswith("tool_call_budget_exceeded: ")
        assert not tracker.has_remaining_capacity()

    disabled = ToolBudgetTracker(
        _plan("disabled", base=4, step=0, raw=0, effective=0, strict=0, work=0, replay=0, drain=0, enabled=False)
    )
    assert all(disabled.observe_frame(_shell(str(index))).phase == "running" for index in range(3))
    assert not disabled.live_aborted and disabled.has_remaining_capacity()
    assert disabled.format_digest_tag() == "" and disabled.to_observation().mode == "disabled"
    shadow = ToolBudgetTracker(_plan("shadow", base=2, step=2, work=8, raw=3, effective=2, strict=10, drain=0))
    decision = shadow.observe_frame([_event("tool_start", tool_name="shell", call_id=f"s{i}") for i in range(3)])
    assert decision.phase == "running" and shadow.shadow_would_abort_at == "adaptive_raw_limit"
    live = ToolBudgetTracker(_plan("shadow", base=2, step=2, work=8, raw=5, effective=2, strict=2, drain=0))
    decision = live.observe_frame([_event("tool_start", tool_name="shell", call_id=f"x{i}") for i in range(2)])
    assert (decision.phase, decision.reason) == ("abort", "strict_raw_limit")
    assert live.shadow_would_abort_at == "adaptive_work_limit"
    shadow_work = ToolBudgetTracker(_plan("shadow", base=10, step=10, work=4, raw=100, effective=10, strict=20, drain=0))
    shadow_work.observe_frame(_shell("w"))
    assert shadow_work.shadow_would_abort_at == "adaptive_work_limit"


def test_same_frame_batching_streaming_overlap_and_buffer_semantics():
    tracker = ToolBudgetTracker(_plan())
    events = [_event("tool_start", tool_name="read", call_id=f"r{i}") for i in range(6)]
    decision = tracker.observe_frame(events, buffers_tool_start=True, now=10)
    assert (tracker.raw_calls, tracker.work_quarters) == (6, 12)
    assert decision.entered_soft and decision.phase == "soft" and tracker.soft_reached
    decision = tracker.observe_frame(_read("r6"), buffers_tool_start=True, now=11)
    assert (tracker.work_quarters, decision.entered_draining) == (16, True)
    assert tracker.is_draining() and tracker.should_deny_new_permission() and tracker.remaining_work_units() == 0.0

    stream = ToolBudgetTracker(_plan())
    stream.observe_frame(_read("a"), now=0)
    stream.observe_frame(_read("b"), now=1)
    stream.observe_frame([_event("tool_end", call_id="a", text="abc")], now=2)
    assert stream.work_quarters == 5 and stream.active_read_calls == {"b": 1.0}
    stream.observe_frame(_read("c"), now=3)
    stream.observe_frame([_event("message", text="12")], now=4)
    stream.observe_frame(_read("d"), now=5)
    assert stream.work_quarters == 10 and stream.active_read_calls == {"d": 5.0}
    assert stream.observe_frame(_read("d"), now=6).phase == "running"

    buffered = ToolBudgetTracker(_plan())
    for call_id in ("a", "b", "c"):
        buffered.observe_frame(_read(call_id), buffers_tool_start=True)
    assert (buffered.raw_calls, buffered.work_quarters) == (3, 12)


def test_non_read_breaks_read_batch():
    tracker = ToolBudgetTracker(_plan())
    tracker.observe_frame(_read("a"))
    tracker.observe_frame(_shell("s"))
    tracker.observe_frame(_read("b"))
    assert (tracker.raw_calls, tracker.work_quarters) == (3, 12)


def test_kimi_synthetic_prompt_read_is_exempted_once():
    tracker = ToolBudgetTracker(_plan())
    tracker.seed_initial_prompt("x" * 13_000, adapter_kind="kimi-code")
    assert tracker.visible_history_bytes == 13_000
    synthetic = _read("prompt", raw={"function": {"name": "read", "arguments": '{"path":"prompt_in/task_prompt.md"}'}})
    tracker.observe_frame(synthetic, adapter_kind="kimi-code")
    assert (tracker.raw_calls, tracker.work_quarters) == (0, 0) and tracker.kimi_prompt_read_exempted
    tracker.observe_frame(_read("real"), adapter_kind="kimi-code")
    assert (tracker.raw_calls, tracker.work_quarters) == (1, 4)


def test_kimi_prompt_read_exemption_is_scoped_to_the_exact_synthetic_path():
    tracker = ToolBudgetTracker(_plan())
    tracker.seed_initial_prompt(
        "x" * 13_000,
        adapter_kind="kimi-code",
        kimi_prompt_file="/tmp/attempt/prompt_in/task_prompt.md",
    )
    unrelated = _read(
        "docs",
        raw={"function": {"name": "read", "arguments": '{"path":"docs/task_prompt.md"}'}},
    )
    tracker.observe_frame(unrelated, adapter_kind="kimi-code")
    assert (tracker.raw_calls, tracker.kimi_prompt_read_exempted) == (1, False)
    tracker.begin_round()
    exact = _read(
        "exact",
        raw={
            "function": {
                "name": "read",
                "arguments": '{"path":"/tmp/attempt/prompt_in/task_prompt.md"}',
            }
        },
    )
    tracker.observe_frame(exact, adapter_kind="kimi-code")
    assert (tracker.raw_calls, tracker.kimi_prompt_read_exempted) == (1, True)


def test_kimi_prompt_read_exemption_requires_exact_normalized_path():
    tracker = ToolBudgetTracker(_plan())
    tracker.seed_initial_prompt(
        "x" * 13_000,
        adapter_kind="kimi-code",
        kimi_prompt_file="D:\\tmp\\attempt\\prompt_in\\task_prompt.md",
    )
    backup = _read(
        "backup",
        raw={
            "function": {
                "name": "read",
                "arguments": json.dumps(
                    {"path": "D:\\tmp\\attempt\\prompt_in\\task_prompt.md.bak"}
                ),
            }
        },
    )
    tracker.observe_frame(backup, adapter_kind="kimi-code")
    assert (tracker.raw_calls, tracker.kimi_prompt_read_exempted) == (1, False)
    tracker.begin_round()
    escaped = _read(
        "escaped",
        raw={
            "function": {
                "name": "read",
                "arguments": json.dumps(
                    {"path": "D:\\tmp\\attempt\\prompt_in\\task_prompt.md"}
                ),
            }
        },
    )
    tracker.observe_frame(escaped, adapter_kind="kimi-code")
    assert (tracker.raw_calls, tracker.kimi_prompt_read_exempted) == (1, True)


def test_kimi_prompt_file_alone_never_arms_the_exemption():
    tracker = ToolBudgetTracker(_plan())
    tracker.seed_initial_prompt(
        "short prompt",
        adapter_kind="codex",
        kimi_prompt_file="/tmp/attempt/prompt_in/task_prompt.md",
    )
    tracker.observe_frame(
        _read(
            "p",
            raw={"function": {"name": "read", "arguments": '{"path":"prompt_in/task_prompt.md"}'}},
        ),
        adapter_kind="codex",
    )
    assert tracker.raw_calls == 1 and not tracker.kimi_prompt_read_exempted


def test_wrapup_fence_denies_all_tools_and_aborts_on_any_tool_start():
    tracker = ToolBudgetTracker(_plan("strict", strict=1), deny_all_tools=True)
    assert tracker.raw_calls == 0 and tracker.phase == "running"
    assert tracker.should_deny_new_permission()
    decision = tracker.observe_frame(_read("synthetic"), now=0)
    assert (decision.phase, decision.reason) == ("abort", "wrapup_tool_violation")
    assert tracker.live_aborted and tracker.abort_event.is_set()
    assert tracker.raw_calls == 0


def test_begin_round_clears_dedup_state_without_losing_cumulative_counters():
    tracker = ToolBudgetTracker(_plan())
    tracker.seed_initial_prompt("prompt")
    tracker.observe_frame(_read("same"), now=0)
    tracker.observe_frame([_event("tool_end", call_id="same", text="done")], now=1)
    assert (tracker.raw_calls, tracker.work_quarters) == (1, 4)
    tracker.begin_round()
    assert not tracker.seen_call_ids and not tracker.active_read_calls
    assert tracker.active_batch_read_count == 0
    tracker.observe_frame(_read("same"), now=2)
    assert (tracker.raw_calls, tracker.work_quarters) == (2, 8)
    assert tracker.visible_history_bytes >= len("prompt")


def test_adaptive_raw_soft_drain_and_tool_start_rejection():
    raw = ToolBudgetTracker(_plan(base=4, step=4, work=16, raw=8))
    decision = raw.observe_frame([_event("tool_start", tool_name="shell", call_id=f"s{i}") for i in range(8)])
    assert (decision.phase, decision.reason) == ("abort", "adaptive_raw_limit") and raw.abort_event.is_set()

    tracker = ToolBudgetTracker(_plan(base=4, step=4, work=16, raw=8, drain=20.0))
    for index in range(3):
        decision = tracker.observe_frame(_shell(str(index)))
    assert decision.entered_soft and decision.phase == "soft" and tracker.remaining_work_units() == 1.0
    assert tracker.has_remaining_capacity() and not tracker.should_deny_new_permission()
    tracker.observe_frame(_shell("3"))
    assert tracker.phase == "draining" and tracker.remaining_work_units() == 0.0
    assert not tracker.has_remaining_capacity()

    draining = ToolBudgetTracker(_plan(base=4, step=4, work=16, raw=8, drain=20.0))
    decision = draining.observe_frame([_event("tool_start", tool_name="shell", call_id=f"d{i}") for i in range(4)], now=100)
    assert decision.entered_draining and draining.evaluate(now=119).phase == "draining"
    decision = draining.evaluate(now=120)
    assert (decision.phase, decision.reason) == ("abort", "drain_deadline")

    wall = ToolBudgetTracker(_plan(timeout=100.0))
    assert wall.evaluate(elapsed_s=75.0).entered_soft and wall.soft_reached
    capped = ToolBudgetTracker(_plan(base=4, step=4, work=4, raw=8, drain=20.0))
    capped.observe_frame(_shell("c"), now=100)
    assert (capped.evaluate(now=102, remaining_wall_s=1.0).phase, capped.abort_reason) == ("abort", "drain_deadline")

    rejected = ToolBudgetTracker(_plan(base=4, step=4, work=16, raw=8, drain=20.0))
    rejected.observe_frame([_event("tool_start", tool_name="shell", call_id=f"r{i}") for i in range(4)], now=100)
    decision = rejected.observe_frame(_shell("late"), now=101)
    assert (decision.phase, decision.reason) == ("abort", "tool_started_while_draining")


def test_brief_limit_keeps_parallel_reads_unless_strict():
    brief = TaskBrief(goal="read", max_tool_calls=2)
    reads = [*_read("a"), *_read("b")]
    adaptive = ToolBudgetTracker(resolve_tool_budget(brief, environ={}))
    assert not adaptive.observe_frame(reads).should_abort
    assert (adaptive.raw_calls, adaptive.work_quarters) == (2, 5)
    strict = ToolBudgetTracker(resolve_tool_budget(brief.model_copy(update={"tool_budget_mode": "strict"}), environ={}))
    assert strict.observe_frame(reads).reason == "strict_raw_limit"


def test_history_replay_bytes_trigger_replay_abort():
    tracker = ToolBudgetTracker(_plan(base=1, step=10, work=40, raw=20, replay=150, drain=10))
    tracker.seed_initial_prompt("1234567890")
    tracker.observe_frame(_shell("a"))
    tracker.observe_frame([_event("message", text="abcdefghij"), *_shell("b")])
    assert tracker.visible_history_bytes == 20 and tracker.extra_replay_quarter_bytes == 80
    decision = tracker.observe_frame(_shell("c"), now=100)
    assert decision.entered_draining and tracker.soft_reached and not decision.should_abort
    assert tracker.evaluate(now=109).phase == "draining"
    decision = tracker.evaluate(now=110)
    assert (decision.phase, decision.reason) == ("abort", "adaptive_replay_limit")
    assert tracker.extra_replay_quarter_bytes == 160


def test_observation_manual_abort_reset_and_thread_safety():
    tracker = ToolBudgetTracker(_plan())
    tracker.seed_initial_prompt("prompt")
    tracker.observe_frame(_shell("a"))
    tracker.observe_frame(_shell("b"))
    assert tracker.format_digest_tag() == "budget=work:2.0/4 raw:2/8"
    observation = tracker.to_observation(enforcement="replay", requires_budget_decision=True)
    assert (observation.mode, observation.raw_calls, observation.work_quarters, observation.enforcement) == ("adaptive", 2, 8, "replay")
    assert observation.requires_budget_decision
    tracker.discarded_round_calls, tracker.wrapup_attempted = 2, True
    tracker.wrapup_completed, tracker.wrapup_tool_calls = True, 3
    tracker.mark_live_abort("manual_stop")
    observation = tracker.to_observation()
    assert observation.live_aborted and observation.abort_reason == "manual_stop"
    assert (observation.discarded_round_calls, observation.wrapup_tool_calls) == (2, 3)
    prior_calls = tracker.raw_calls
    tracker.discarded_round_calls = 0
    tracker.reset_for_clean_fallback()
    assert tracker.discarded_round_calls == prior_calls == 2
    assert tracker.raw_calls == 0 and tracker.phase == "running" and not tracker.abort_event.is_set()
    assert tracker.visible_history_bytes == 0 and not tracker.kimi_prompt_read_exempted


def test_remaining_work_units_per_mode():
    disabled = ToolBudgetTracker(_plan("disabled", enabled=False))
    plans = {
        "strict": _plan("strict", strict=3, raw=3, effective=3, work=0, drain=0),
        "legacy": _plan("legacy", strict=3, raw=3, effective=3, work=0, drain=0),
        "shadow": _plan("shadow", strict=5, raw=10, effective=5, work=20, drain=0),
        "adaptive": _plan(work=16),
    }
    trackers = {name: ToolBudgetTracker(plan) for name, plan in plans.items()}
    for tracker in trackers.values():
        tracker.observe_frame(_shell("s"))
    assert disabled.remaining_work_units() == float("inf")
    assert trackers["strict"].remaining_work_units() == trackers["legacy"].remaining_work_units() == 2.0
    assert trackers["shadow"].remaining_work_units() == 4.0 and trackers["adaptive"].remaining_work_units() == 3.0
