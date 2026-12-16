from unittest.mock import patch

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import runner
from oh_bros.contracts import TaskBrief
from oh_bros.execution.tool_budget import ToolBudgetContext, compute_context_gap, resolve_tool_budget

isolated = phase1.isolated
lab = phase1.lab
worker = phase1.worker


def _sized_feedback(brief, task_id, target_bytes):
    # One three-byte character and otherwise ASCII give an exact replay ceiling at the fixed point.
    context = ToolBudgetContext(role="explore", use_resume_delta=True, prompt_char_len=target_bytes - 2)
    plan = resolve_tool_budget(brief, context=context)
    sample = runner._render_resume_delta_prompt(
        brief, task_id=task_id, attempt=1, feedback="界",
        budget_guidance=plan.render_prompt_guidance(remaining_wall_s=brief.timeout_s, compact=True),
    )
    return "界" + "x" * (target_bytes - len(sample.encode("utf-8")))


@pytest.mark.parametrize(("lab", "case", "coverage"), [
    ({}, "short", "resume_delta"), ({}, 4096, "resume_delta"), ({}, 4097, "full"),
    ({"core.py": "answer = 17\n" * 150}, "long", "truncated"), ({}, "empty", "full"),
], indirect=["lab"])
def test_resume_delta_hydration(lab, worker, tmp_path, monkeypatch, case, coverage):
    upstream = phase1.put(tmp_path, "upstream.md", "prior </upstream> note")
    task_id = phase1.task(
        lab, "resume", role="explore", files=["core.py"], upstream_refs=[str(upstream)],
        session_mode="resume", resume_session_id="fixture-session", max_tool_calls=25,
    )
    feedback = " \n" + "界" * 1500 + "\n " if case == "long" else "continue"
    if isinstance(case, int):
        feedback = _sized_feedback(TaskBrief.model_validate_json(lab.db.get_task(task_id)["brief_json"]), task_id, case)
    if case == "empty":
        monkeypatch.setattr(runner, "_render_resume_delta_prompt", lambda *args, **kwargs: "")
    with (
        patch.object(runner, "build_context_pack", wraps=runner.build_context_pack) as build,
        patch.object(runner, "_escape_upstream_close", wraps=runner._escape_upstream_close) as escape,
        patch.object(runner, "compute_context_gap", wraps=compute_context_gap) as gap,
    ):
        result = runner.execute_task(task_id, paths=lab.paths, feedback=feedback)
    assert result.state.value == "succeeded", result.observed.failure_detail
    prompt = worker.turns[-1][1]
    budget = result.observed.tool_budget
    assert budget.context_coverage == coverage
    assert budget.replay_bytes_limit == budget.step_limit * 256 * 1024 + 2 * len(prompt)
    assert gap.call_args.kwargs["use_resume_delta"] is (coverage == "resume_delta")
    assert compute_context_gap(**gap.call_args.kwargs) == int(coverage == "truncated")
    assert (result.observed.context_pack_ref is None) is (coverage == "resume_delta")
    if coverage == "resume_delta":
        build.assert_not_called()
        escape.assert_not_called()
        assert prompt.startswith("## Resume Delta") and (case == "short" or len(prompt.encode()) == case)
    else:
        build.assert_called_once()
        escape.assert_called_once_with("prior </upstream> note")
        assert "prior &lt;/upstream&gt; note" in prompt and "Pre-Hydrated Workspace Context" in prompt
        assert f"<!-- oh-bros-feedback v1 bytes={len(feedback.encode())} -->\n{feedback}\n<!-- end feedback -->" in prompt
