"""P2-B execution deadlines and evidence-bound write continuations."""

import json
import sqlite3
import time
from contextlib import closing

import pytest

import test_p0_runner_wrapup_liveness_spec as wrap
import test_p2a_write_fresh_reuse_and_carry_spec as reuse
import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import runner
from oh_bros.adapters.base import NormalizedEvent
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.adapters.cursor_agent import CursorAgentAdapter
from oh_bros.contracts import TaskState
from oh_bros.execution.context_budget import audit_fresh_epoch_cold_start, build_fresh_epoch_card
from oh_bros.execution.tool_budget import ExecutionBudget, ToolBudgetDecision, ToolBudgetTracker
from oh_bros.quality.blind_review import compute_contract_sha256

lab = phase1.lab
worker = phase1.worker


def _enable(lab):
    (lab.paths.config_dir / "preferences.yaml").write_bytes(b"perf_rollout: {context_epoch_enforce: true}")


def test_execution_budget_boundaries():
    budget = ExecutionBudget(900, new_token_limit=100)
    assert budget.evaluate(elapsed_s=791.99) is None
    stop = ToolBudgetDecision("abort", True, "strict_raw_limit")
    assert budget.evaluate(elapsed_s=10, tool_budget=stop) == "strict_raw_limit"
    assert budget.evaluate(elapsed_s=792) == "soft_wall_timeout"
    budget.new_tokens = 100
    assert budget.evaluate(elapsed_s=1) == "new_token_limit"
    assert budget.evaluate(elapsed_s=900) == "hard_timeout"
    assert not budget.claim_wrapup(remaining_s=30, lease_valid=False)
    assert not budget.claim_wrapup(remaining_s=0.5, lease_valid=True)
    assert budget.claim_wrapup(remaining_s=30, lease_valid=True)
    assert not budget.claim_wrapup(remaining_s=28, lease_valid=True)


@pytest.mark.parametrize("fault", ["none", "tool", "lease", "hard", "late"])
def test_read_only_execution_fence(lab, monkeypatch, fault):
    _enable(lab)
    monkeypatch.delenv("OH_BROS_MAX_NEW_TOKENS", raising=False)
    offset = 0
    fenced = []

    class Clock:
        def __getattr__(self, name):
            return getattr(time, name)

        def monotonic(self):
            return time.monotonic() + offset

    original = ToolBudgetTracker.observe_frame

    def observe(self, events, **kwargs):
        nonlocal offset
        if self.deny_all_tools:
            fenced.append(self)
            if fault == "late":
                offset = 901
        else:
            offset = 900 if fault == "hard" else 792
        return original(self, events, **kwargs)

    monkeypatch.setattr(runner, "time", Clock())
    monkeypatch.setattr(ToolBudgetTracker, "observe_frame", observe)
    if fault == "lease":
        monkeypatch.setattr(type(lab.db), "refresh_lease", lambda *a, **kw: False)

    def script(*, calls, **_):
        if len(calls) == 1:
            return wrap._print_json({"type": "thread.started", "thread_id": "sid"}) + "time.sleep(3)\n"
        violation = wrap._print_json({"type": "item.started", "item": {"type": "command_execution", "id": "t"}})
        report = wrap._print_json({"type": "item.completed", "item": {"type": "agent_message", "text": wrap._report()}})
        return (violation if fault == "tool" else "") + report

    calls = wrap._install_scripted_invocation(lab, monkeypatch, script)
    tid = phase1.task(lab, "clock", role="explore", max_tool_calls=0, timeout_s=900)
    result = runner.execute_task(tid, paths=lab.paths)
    obs = result.observed.tool_budget
    if fault == "none":
        assert result.state == TaskState.NEEDS_DECISION, result.observed.failure_detail
        assert obs.soft_reached and obs.wrapup_completed and obs.abort_reason == "soft_wall_timeout"
    else:
        assert result.state in (TaskState.INTERRUPTED, TaskState.FAILED)
        assert not obs.wrapup_completed
    if fault in ("lease", "hard"):
        assert not fenced
        assert len(calls) == 1
        if fault == "lease":
            assert obs.wrapup_failure_reason == "lease_lost"
        else:
            assert not obs.wrapup_attempted
    else:
        assert len(calls) == 2 and calls[1]["resume_session_id"] == "sid"
        assert len(set(fenced)) == 1
        if fault == "tool":
            assert obs.wrapup_failure_reason == "wrapup_tool_violation" and obs.wrapup_tool_calls == 1
        if fault == "late":
            assert obs.wrapup_failure_reason == "timeout"


@pytest.mark.parametrize("enabled,limit,wraps", [(False, 35, False), (True, 36, False), (True, 35, True)])
def test_rollout_and_final_frame_token_cap(lab, worker, monkeypatch, enabled, limit, wraps):
    (lab.repo / ".oh-bros.yaml").write_bytes(b"{}")
    digest = compute_contract_sha256(lab.repo)
    assert digest and runner.load_perf_rollout_config(lab.paths).context_epoch_enforce is True
    if not enabled:
        (lab.paths.config_dir / "preferences.yaml").write_bytes(b"perf_rollout: {context_epoch_enforce: false}")
        assert runner.load_perf_rollout_config(lab.paths).context_epoch_enforce is False
    assert compute_contract_sha256(lab.repo) == digest
    monkeypatch.setenv("OH_BROS_MAX_NEW_TOKENS", str(limit))
    worker.scripts["count"] = wrap._print_json({"type": "turn.completed", "usage": {
        "input_tokens": 120, "cached_input_tokens": 90, "output_tokens": 5, "reasoning_output_tokens": 4,
    }})
    result = runner.execute_task(phase1.task(lab, "count", role="explore"), paths=lab.paths)
    assert result.state == (TaskState.NEEDS_DECISION if wraps else TaskState.SUCCEEDED), result.observed.failure_detail
    assert len(worker.turns) == 1 + wraps
    if wraps:
        assert result.observed.tool_budget.abort_reason == "new_token_limit"


def test_usage_inclusion_and_resume_deduplication():
    event = NormalizedEvent(kind="final", input_tokens=100, cached_input_tokens=80, cache_write_tokens=30,
                            output_tokens=15, reasoning_output_tokens=5)
    assert runner._execution_usage(
        [event], adapter_kind="cursor-agent", semantics=CursorAgentAdapter.usage_semantics,
        is_resume=False, previous=None,
    ) == (130, 145)
    assert runner._execution_usage(
        [event], adapter_kind="codex", semantics=CodexAdapter.usage_semantics, is_resume=True,
        previous={"input_tokens": 80, "cached_input_tokens": 70, "output_tokens": 12},
    ) == (10, 13)


def test_card_exact_byte_limit_binding_and_audit():
    fields = dict(objective="目标", remaining_goal="verify", original_evidence_refs=["diff:original"],
                  verified_evidence_refs=["diff:original"], recoverable_checkpoint=True)
    space = 4096 - len(build_fresh_epoch_card(**fields).encode())
    fields["remaining_goal"] += "x" * space
    assert len(build_fresh_epoch_card(**fields).encode()) == 4096
    for invalid in ({"objective": "目標!"}, {"objective": ""}, {"remaining_goal": " "},
                    {"original_evidence_refs": [], "verified_evidence_refs": []},
                    {"verified_evidence_refs": ["diff:other"]}, {"recoverable_checkpoint": False}):
        with pytest.raises(ValueError):
            build_fresh_epoch_card(**(fields | invalid))
    audit = audit_fresh_epoch_cold_start(100, 350)
    assert audit["delta_u"] == 250 and audit["preset_n_savings"] == 0


@pytest.mark.parametrize("fault", ["none", "missing", "drift", "queued", "oversized", "unknown_usage", "audit_io"])
def test_write_checkpoint(lab, worker, monkeypatch, tmp_path, fault):
    _enable(lab)
    tid, tree = reuse._resume_writer(lab, tmp_path, monkeypatch)
    digest = runner.compute_workspace_diff_sha256(tree, ["core.py"])
    previous = json.loads(lab.db.get_task(tid)["result_json"])
    if fault != "missing":
        previous["observed"]["diff_sha256"] = digest
    with closing(sqlite3.connect(lab.db.db_path)) as db, db:
        db.execute("UPDATE tasks SET result_json=? WHERE task_id=?", (json.dumps(previous), tid))
    if fault == "drift":
        (tree / "core.py").write_bytes(b"answer = 9\n")
    if fault == "queued":
        wait = runner._wait_for_channel_lease

        def mutate(*args, **kwargs):
            (tree / "core.py").write_bytes(b"answer = 8\n")
            return wait(*args, **kwargs)

        monkeypatch.setattr(runner, "_wait_for_channel_lease", mutate)
    if fault == "oversized":
        original = runner.build_fresh_epoch_card
        monkeypatch.setattr(runner, "build_fresh_epoch_card", lambda **kw: original(**(kw | {"objective": "界" * 1500})))
    if fault == "audit_io":
        write = runner._write_context_summary
        monkeypatch.setattr(runner, "_write_context_summary", lambda path, data: (
            None if "fresh_epoch_cold_start" in data else write(path, data)
        ))
    worker.scripts["writer"] = wrap._print_json({"type": "turn.completed", "usage": {
        "input_tokens": 710, "cached_input_tokens": 60, "output_tokens": 12,
    }})
    if fault == "unknown_usage":
        worker.scripts.clear()
    result = runner.execute_task(tid, paths=lab.paths)
    if fault == "audit_io":
        assert result.state == TaskState.FAILED and result.observed.input_tokens == 710
        return
    if fault in ("missing", "drift", "queued", "oversized"):
        assert result.state == TaskState.INTERRUPTED and not worker.turns
        assert result.observed.context.requires_context_decision
        return
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    _, prompt, directory = worker.turns[0]
    summary = json.loads((directory / "context_summary.json").read_bytes())
    card = summary["epoch_card"]
    assert summary["prompt_mode"] == "fresh_epoch" and summary["workspace_reused"]
    assert len(card.encode()) <= 4096 and card in prompt and digest in card
    assert json.loads(card)["remaining_goal"] == "writer"
    if fault == "unknown_usage":
        assert summary["fresh_epoch_cold_start"] == {"delta_u": None, "preset_n_savings": 0}
        return
    assert summary["fresh_epoch_cold_start"] == audit_fresh_epoch_cold_start(0, 650)
    assert result.observed.input_tokens == 710 and result.observed.cached_input_tokens == 60
