"""P1 policy/resolver/contract/prompt tests for the tool-call budget."""

from __future__ import annotations

import json
import subprocess

import pytest
from pydantic import ValidationError

from oh_bros.contracts import ObservedReport, TaskBrief, TaskRole, ToolBudgetObservation
from oh_bros.execution import tool_budget
from oh_bros.execution.tool_budget import (
    ToolBudgetContext, build_budget_target_paths, compute_context_gap,
    probe_repo_scale_cached, resolve_tool_budget,
)
from oh_bros.quality.report_parser import is_valid_structured_report, render_worker_prompt
from oh_bros.workspace.project_contract import ProjectContract, ToolBudgetConfig


@pytest.fixture(autouse=True)
def _clear_probe_cache():
    tool_budget._REPO_SCALE_CACHE.clear()
    yield
    tool_budget._REPO_SCALE_CACHE.clear()


def _brief(**overrides) -> TaskBrief:
    return TaskBrief(**{"goal": "do the work", **overrides})


def _completed(stdout: bytes, returncode: int = 0) -> subprocess.CompletedProcess[bytes]:
    return subprocess.CompletedProcess(args=["git"], returncode=returncode, stdout=stdout)


def test_probe_bands_unknowns_truncation_and_cache(tmp_path, monkeypatch):
    for count, expected in [(0, "small"), (1001, "medium"), (10001, "large")]:
        monkeypatch.setattr(tool_budget.subprocess, "run", lambda *a, _n=count, **kw: _completed(b"f\0" * _n))
        repo = tmp_path / f"repo-{count}"
        repo.mkdir()
        assert probe_repo_scale_cached(repo) == (expected, count)
    repo = tmp_path / "errors"
    repo.mkdir()
    monkeypatch.setattr(tool_budget.subprocess, "run", lambda *a, **kw: _completed(b"f\0", returncode=128))
    assert probe_repo_scale_cached(repo) == ("unknown", None)
    truncated = tmp_path / "truncated"
    truncated.mkdir()
    monkeypatch.setattr(tool_budget.subprocess, "run", lambda *a, **kw: _completed(b"f\0" * 20))
    assert probe_repo_scale_cached(truncated, max_bytes=10) == ("unknown", None)
    calls = []
    monkeypatch.setattr(tool_budget.subprocess, "run", lambda *a, **kw: calls.append(a) or _completed(b"f\0" * 3))
    cached = tmp_path / "cached"
    cached.mkdir()
    assert probe_repo_scale_cached(cached, base_commit="abc") == ("small", 3)
    assert probe_repo_scale_cached(cached, base_commit="abc") == ("small", 3)
    assert len(calls) == 1


def test_target_paths_and_context_gap():
    assert build_budget_target_paths(
        files=["./src\\b.py", "src/a.py", "src/a.py"], write_scope=["src/c.py"],
        review_paths=("/abs/d.py",), review_diff_files=["src/e.py", "src/./e.py"],
    ) == ("abs/d.py", "src/a.py", "src/b.py", "src/c.py", "src/e.py")
    assert build_budget_target_paths(review_diff_files=None) == ()
    assert compute_context_gap(role="explore", use_resume_delta=False, has_context_pack=False, context_pack_included_count=0, context_pack_truncated=False, review_pack_truncated=False) == 1
    assert compute_context_gap(role="implement", use_resume_delta=False, has_context_pack=True, context_pack_included_count=1, context_pack_truncated=True, review_pack_truncated=False) == 1
    assert compute_context_gap(role="verify_review", use_resume_delta=False, has_context_pack=True, context_pack_included_count=1, context_pack_truncated=False, review_pack_truncated=True) == 1
    assert compute_context_gap(role="explore", use_resume_delta=True, has_context_pack=False, context_pack_included_count=0, context_pack_truncated=False, review_pack_truncated=False) == 0


def test_resolve_precedence_and_invalid_env(caplog):
    contract = ProjectContract(tool_budget=ToolBudgetConfig(by_role={TaskRole.IMPLEMENT: 11}, max_tool_calls=9))
    plan = resolve_tool_budget(_brief(max_tool_calls=0), contract=contract)
    assert (plan.mode, plan.source, plan.enabled) == ("disabled", "brief", False)
    plan = resolve_tool_budget(_brief(max_tool_calls=5), contract=contract)
    assert (plan.mode, plan.source, plan.step_limit, plan.raw_limit) == ("adaptive", "brief_adaptive", 5, 10)
    assert resolve_tool_budget(_brief(max_tool_calls=5, tool_budget_mode="strict"), contract=contract).strict_limit == 5
    plan = resolve_tool_budget(_brief(), environ={"OH_BROS_MAX_TOOL_CALLS": "7"}, contract=contract)
    assert (plan.mode, plan.source, plan.strict_limit) == ("strict", "env", 7)
    assert resolve_tool_budget(_brief(), environ={"OH_BROS_MAX_TOOL_CALLS": "0"}).mode == "disabled"
    plan = resolve_tool_budget(_brief(), environ={}, contract=contract)
    assert (plan.mode, plan.source, plan.strict_limit) == ("strict", "contract_by_role", 11)
    global_contract = ProjectContract(tool_budget=ToolBudgetConfig(max_tool_calls=9))
    plan = resolve_tool_budget(_brief(), environ={}, contract=global_contract)
    assert (plan.mode, plan.source, plan.strict_limit) == ("strict", "contract_global", 9)
    role_contract = ProjectContract(tool_budget=ToolBudgetConfig(by_role={TaskRole.IMPLEMENT: 11}))
    with caplog.at_level("WARNING"):
        plan = resolve_tool_budget(
            _brief(role=TaskRole.EXPLORE), environ={"OH_BROS_MAX_TOOL_CALLS": "not-a-number"}, contract=role_contract
        )
    assert (plan.mode, plan.source, plan.base_limit) == ("adaptive", "role_adaptive", 45)
    assert any("OH_BROS_MAX_TOOL_CALLS" in record.message for record in caplog.records)


def test_resolve_adaptive_complexity_probe_shadow_and_legacy(monkeypatch, tmp_path):
    plan = resolve_tool_budget(_brief(), environ={})
    assert (plan.mode, plan.source, plan.base_limit) == ("adaptive", "role_adaptive", 75)
    assert (plan.step_limit, plan.work_limit_quarters, plan.raw_limit) == (75, 300, 150)
    assert plan.replay_limit_quarter_bytes == 4 * 75 * 256 * 1024 and plan.drain_window_s == 20.0
    context = ToolBudgetContext(
        role="implement", access="write", risk_effective="high", target_paths=tuple(f"src/f{i}.py" for i in range(8)),
        is_read_only=False, prompt_char_len=10000,
    )
    plan = resolve_tool_budget(_brief(task_profile="refactor", risk="high"), environ={}, context=context)
    assert plan.complexity_score == 3 and plan.step_limit == (75 * 7 + 3) // 4
    assert plan.replay_limit_quarter_bytes == 4 * (plan.step_limit * 256 * 1024 + 20000)
    assert plan.drain_window_s == 10.0 and plan.context_coverage == "full"
    calls = []
    monkeypatch.setattr(
        tool_budget, "probe_repo_scale_cached",
        lambda root, *, base_commit=None, **kw: calls.append((root, base_commit)) or ("large", 20000),
    )
    plan = resolve_tool_budget(
        _brief(role=TaskRole.EXPLORE), environ={},
        context=ToolBudgetContext(role="explore", target_paths=("src/a.py",), project_root=tmp_path, base_commit="abc"),
    )
    assert calls == [(tmp_path, "abc")] and (plan.complexity_score, plan.repo_scale, plan.context_coverage) == (3, "large", "absent")
    large = ProjectContract(tool_budget=ToolBudgetConfig(repo_scale="large"))
    assert resolve_tool_budget(_brief(), environ={}, contract=large).complexity_score == 2
    rooted = resolve_tool_budget(
        _brief(), environ={}, context=ToolBudgetContext(role="implement", target_paths=("a.py", "b.py", "c.py", "d.py"))
    )
    assert rooted.complexity_score == 0
    explicit = resolve_tool_budget(
        _brief(role=TaskRole.EXPLORE), environ={},
        context=ToolBudgetContext(role="explore", has_context_pack=True, context_pack_included_count=0),
    )
    assert explicit.complexity_score == 1
    shadow = resolve_tool_budget(_brief(), environ={}, contract=ProjectContract(tool_budget=ToolBudgetConfig(mode="shadow")))
    assert (shadow.mode, shadow.effective_raw_limit, shadow.strict_limit, shadow.drain_window_s) == ("shadow", 75, 75, 0.0)
    legacy = resolve_tool_budget(_brief(), environ={}, contract=ProjectContract(tool_budget=ToolBudgetConfig(mode="legacy")))
    assert (legacy.mode, legacy.step_limit, legacy.work_limit_quarters, legacy.raw_limit) == ("legacy", 75, 0, 75)


def test_prompt_guidance_contract_round_trip_and_observation():
    assert "disabled" in resolve_tool_budget(_brief(max_tool_calls=0), environ={}).render_prompt_guidance(remaining_wall_s=12)
    strict = resolve_tool_budget(_brief(max_tool_calls=5, tool_budget_mode="strict"), environ={})
    text = strict.render_prompt_guidance(used_raw_calls=2, remaining_wall_s=30)
    assert "hard limit" in text and "5 calls" in text and "3 remaining" in text
    adaptive = resolve_tool_budget(_brief(), environ={})
    text = adaptive.render_prompt_guidance(used_work_quarters=80, used_raw_calls=20, remaining_wall_s=600)
    assert all(token in text for token in (
        "75% soft target", "`read`/`grep`/`glob`", "never skip required checks", "`status: needs_decision`",
        str(adaptive.step_limit), str(adaptive.raw_limit),
    ))
    assert len(adaptive.render_prompt_guidance(used_work_quarters=80, used_raw_calls=20, compact=True)) <= 220
    config = ToolBudgetConfig.model_validate(
        {"mode": "shadow", "repo_scale": "large", "max_tool_calls": 0, "by_role": {"implement": 7}}
    )
    assert config.by_role == {TaskRole.IMPLEMENT: 7}
    contract = ProjectContract(tool_budget=config)
    assert ProjectContract.model_validate(contract.model_dump()).tool_budget == config
    for payload in ({"max_tool_calls": True}, {"max_tool_calls": -1}, {"by_role": {"implement": True}}, {"by_role": {"not-a-role": 2}}):
        pytest.raises(ValidationError, ToolBudgetConfig.model_validate, payload)
    report = ObservedReport(agent_id="a", family="f", cwd=".", exit_code=0, duration_s=1.0)
    assert report.tool_budget is None and json.loads(report.model_dump_json())["tool_budget"] is None
    observation = ToolBudgetObservation(mode="adaptive", raw_calls=10, work_quarters=12, soft_reached=True)
    assert ToolBudgetObservation.model_validate_json(observation.model_dump_json()) == observation


@pytest.mark.parametrize("report, expected", [
    ("## Status\ndone\n## Summary\nAll good", True),
    ("## Status\nneeds_decision\n## Summary\nNeed a choice", True),
    ("## Status\nblocked\n## Findings\n- [high][bug] src/a.py:1 broken", True),
    ("## Status\ndone", False),
    (json.dumps({"status": "done", "summary": "ok"}), True),
    (json.dumps({"status": "done", "findings": [{"detail": "x"}]}), True),
    (json.dumps({"status": "made_up", "summary": "ok"}), False),
])
def test_is_valid_structured_report(report, expected):
    assert is_valid_structured_report(report) is expected


@pytest.mark.parametrize("report, expected", [
    (json.dumps({"summary": "x"}), False),
    (json.dumps({"status": "done", "summary": None}), False),
    (json.dumps({"status": "done", "findings": [{}]}), False),
    (json.dumps({"status": "done", "findings": [{"location": None}]}), False),
    (json.dumps({"status": "done", "findings": [{"detail": True}]}), False),
    (json.dumps({"status": "done", "summary": "real summary"}), True),
    (json.dumps({"status": "partial", "findings": [{"detail": "real finding"}]}), True),
    (json.dumps({"status": "done", "findings": [{"detail": "real bug"}]}), True),
    (json.dumps({"status": "done", "findings": ["real text"]}), True),
])
def test_is_valid_structured_report_requires_explicit_status_and_real_content(report, expected):
    assert is_valid_structured_report(report) is expected


def test_render_worker_prompt_injects_budget_after_assignment_before_goal():
    brief = _brief(background="prior", acceptance_criteria=[{"id": "A", "text": "check"}])
    prompt = render_worker_prompt(
        brief, task_id="task-1", attempt=1, workspace_dir=".", budget_guidance="Execution budget: 75 work units"
    )
    assert "## Execution Budget\nExecution budget: 75 work units" in prompt
    assert prompt.index("Assignment:") < prompt.index("## Execution Budget") < prompt.index("## Goal")
    plain = render_worker_prompt(brief, task_id="task-1", attempt=1, workspace_dir=".")
    assert "## Execution Budget" not in plain and prompt.partition("task_id=")[0] == plain.partition("task_id=")[0]
