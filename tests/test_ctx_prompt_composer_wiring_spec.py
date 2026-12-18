import json
from unittest.mock import patch

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import runner
from oh_bros.contracts import ContextBudgetConfig, FileDelivery, TaskBrief
from oh_bros.quality.context_projection import compose_worker_prompt
from oh_bros.workspace.context_pack import ContextPack

isolated = phase1.isolated
lab = phase1.lab
worker = phase1.worker


def _configure(monkeypatch, role, limit, mode="shadow"):
    config = ContextBudgetConfig(mode=mode)
    config.worker.prompt_bytes_by_role = {role: limit}
    monkeypatch.setattr(runner, "load_context_budget_config", lambda paths: config)
    monkeypatch.delenv("OH_BROS_CTX_ARM_DISABLE_COMPOSER", raising=False)


def _summary(worker):
    return json.loads((worker.turns[-1][2] / "context_summary.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize("drop_count", range(4))
def test_full_prompt_budget_and_delivery(lab, worker, monkeypatch, drop_count):
    # Each optional section costs 15,000 UTF-8 bytes, but only 5,000 characters.
    callers, background, body = (token * 5000 for token in "调用文")
    limit = 10_000 + (3 - drop_count) * 15_000
    _configure(monkeypatch, "explore", limit)
    pack = ContextPack(
        pack_id="fixture", base_commit=lab.head, included_files=["core.py"],
        deliveries=[FileDelivery(path="core.py", representation="full", rendered_bytes=len(body.encode()))],
        rendered_markdown=f"### 1-Hop Reverse Callers\n{callers}\n### Additional Files\n{body}",
    )
    monkeypatch.setattr(runner, "build_context_pack", lambda **kwargs: pack)
    task = phase1.task(lab, "inspect", role="explore", files=["core.py"], background=background)
    with patch.object(runner, "compute_context_gap", wraps=runner.compute_context_gap) as gap:
        result = runner.execute_task(task, paths=lab.paths)
    assert result.state.value == "succeeded", result.observed.failure_detail
    prompt = worker.turns[-1][1]
    summary = _summary(worker)
    assert summary["prompt_budget_bytes"] == limit
    assert summary["trimmed_sections"] == ["reverse_callers", "background", "file_bodies"][:drop_count]
    assert not summary["mandatory_overflow"]
    assert result.observed.context.prompt_bytes == len(prompt.encode()) <= limit
    for position, section in enumerate((callers, background, body)):
        assert (section in prompt) == (position >= drop_count)
    omitted = drop_count == 3
    assert ("omitted=[core.py]" in prompt) == omitted
    assert gap.call_args.kwargs["context_pack_included_count"] == int(not omitted)
    assert summary["context_gap"] == int(drop_count > 0)
    budget = result.observed.tool_budget
    assert budget.context_coverage == ("truncated" if drop_count else "full")
    assert budget.replay_bytes_limit == budget.step_limit * 256 * 1024 + 2 * len(prompt)
    (delivery,) = summary["context_pack_deliveries"]
    if omitted:
        assert delivery["representation"] == "omitted" and delivery["rendered_bytes"] == 0
        assert delivery["reason"] == "prompt_budget_trimmed"
    else:
        assert delivery == pack.deliveries[0].model_dump()
    assert pack.delivered_body_files() == ["core.py"]


def test_guidance_pushes_pack_over_budget_and_replans(lab, worker, monkeypatch):
    limit = 8192
    _configure(monkeypatch, "explore", limit)
    task = phase1.task(lab, "inspect", role="explore", files=["core.py"])

    def sized_pack(*, work_dir, brief, **kwargs):
        heading = "### Additional Files"
        base = runner.render_worker_prompt(
            brief, task_id=task, attempt=1, workspace_dir=str(work_dir), context_pack_markdown=heading,
        )
        body = "x" * (limit - len(base.encode()) - 1)
        return ContextPack(
            pack_id="sized", base_commit=lab.head, included_files=["core.py"],
            rendered_markdown=heading + "\n" + body,
            deliveries=[FileDelivery(path="core.py", representation="full", rendered_bytes=len(body))],
        )

    monkeypatch.setattr(runner, "build_context_pack", sized_pack)
    plans = []

    def record_plan(**kwargs):
        plan = resolve(**kwargs)
        plans.append(plan.context_coverage)
        return plan

    resolve = runner.resolve_tool_budget
    monkeypatch.setattr(runner, "resolve_tool_budget", record_plan)
    result = runner.execute_task(task, paths=lab.paths)
    assert result.state.value == "succeeded", result.observed.failure_detail
    assert plans[0] == "full" and plans[-1] == "truncated" and len(plans) <= 4
    assert _summary(worker)["trimmed_sections"] == ["file_bodies"]
    prompt = worker.turns[-1][1]
    budget = result.observed.tool_budget
    assert "omitted=[core.py]" in prompt and len(prompt.encode()) <= limit
    assert budget.replay_bytes_limit == budget.step_limit * 256 * 1024 + 2 * len(prompt)


def test_trimmed_notice_and_bytes_match_projected_deliveries():
    deliveries = [FileDelivery(path=kind, representation=kind, rendered_bytes=42)
                  for kind in ("ranges", "outline", "full")]
    deliveries.append(FileDelivery(path="missing", representation="unavailable", reason="unreadable"))
    result = compose_worker_prompt(
        TaskBrief(goal="inspect"), task_id="sample", attempt=1, workspace_dir=".", max_utf8_bytes=1,
        deliveries=deliveries, context_pack_markdown="### Additional Files\nbody",
    )
    assert "omitted=[ranges, outline, full]" in result.prompt_text
    assert result.deliveries[-1] == deliveries[-1]
    assert all(item.representation == "omitted" and not item.rendered_bytes for item in result.deliveries[:-1])
    assert result.overflow_bytes == len(result.prompt_text.encode()) - 1


def test_mandatory_overflow_keeps_scope_checks_and_intent(lab, worker, monkeypatch):
    _configure(monkeypatch, "implement", 100, mode="enforce")
    criterion = "保持完整" * 500
    task = phase1.task(
        lab, "edit", role="implement", access="write", write_scope=["core.py"],
        acceptance_criteria=[{"id": "AC1", "text": criterion}], background="optional notes",
    )
    lab.db.append_intent_amendment(
        "phase1", run_dir=lab.paths.runs_dir / "phase1", source="user_explicit",
        action="add", text="Keep the public interface stable",
    )
    result = runner.execute_task(task, paths=lab.paths)
    prompt = worker.turns[-1][1]
    assert f"**AC1**: {criterion}" in prompt and "`write_scope`: ['core.py']" in prompt
    assert "Keep the public interface stable" in prompt and "optional notes" not in prompt
    assert "Do NOT run" in prompt and "## Required Final Response Format" in prompt
    summary = _summary(worker)
    assert summary["mandatory_overflow"] and summary["overflow_bytes"] == len(prompt.encode()) - 100
    assert result.observed.context.prompt_bytes == len(prompt.encode())


def test_blind_pack_is_mandatory(lab, worker, monkeypatch):
    _configure(monkeypatch, "verify_review", 128)
    phase1.put(lab.repo, "core.py", "answer = 23\n")
    task = phase1.task(lab, "review", role="verify_review", review_target="workspace_diff")
    result = runner.execute_task(task, paths=lab.paths)
    assert result.state.value == "succeeded", result.observed.failure_detail
    prompt = worker.turns[-1][1]
    assert "# Blind Review Pack" in prompt and "+answer = 23" in prompt
    assert _summary(worker)["overflow_bytes"] == len(prompt.encode()) - 128


@pytest.mark.parametrize("mode,disabled,delta", [
    ("off", False, False), ("enforce", True, False), ("shadow", False, True),
])
def test_bypass_composer(lab, worker, monkeypatch, mode, disabled, delta):
    _configure(monkeypatch, "explore", 1, mode=mode)
    if disabled:
        monkeypatch.setenv("OH_BROS_CTX_ARM_DISABLE_COMPOSER", "1")
    resume = dict(session_mode="resume", resume_session_id="fixture-session") if delta else {}
    task = phase1.task(lab, "inspect", role="explore", files=["core.py"], background="optional notes", **resume)
    with patch.object(runner, "compose_worker_prompt", wraps=compose_worker_prompt) as composer:
        result = runner.execute_task(task, paths=lab.paths, feedback="continue")
    assert result.state.value == "succeeded", result.observed.failure_detail
    composer.assert_not_called()
    prompt = worker.turns[-1][1]
    if delta:
        assert prompt.startswith("## Resume Delta") and 1 < len(prompt.encode()) <= 4096
    else:
        assert "answer = 17" in prompt and "optional notes" in prompt
