from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from oh_bros.check_rules import resolve_check_mode
from oh_bros.contracts import AcceptanceCriterion, AgentRecord, CheckMode, ModelOption, ProjectContract, TaskBrief
from oh_bros.task_ops import PrepareServices, prepare_task_operation
from oh_bros.workspace import context_pack


MODES: tuple[CheckMode, ...] = ("red_to_green", "must_pass", "expect_red", "no_regression")


def _pack(root: Path, checks: list[AcceptanceCriterion]) -> context_pack.ContextPack:
    return context_pack.build_context_pack(
        work_dir=root, project_root=root, base_commit="head", assume_clean=True,
        brief=TaskBrief(goal="check modes"), contract=ProjectContract(), all_checks=checks, cache_dir=root / "packs",
    )


def test_pack_stores_and_renders_effective_modes(tmp_path: Path) -> None:
    checks = [
        AcceptanceCriterion(id="AC-REVIEW-01", text="review", check="review"),
        AcceptanceCriterion(id="spec-1", text="spec", check="test"),
        AcceptanceCriterion(id="spec-2", text="explicit", check="probe", mode="expect_red"),
    ]
    pack = _pack(tmp_path, checks)
    assert [c["mode"] for c in pack.grading_checks] == ["no_regression", "must_pass", "expect_red"]
    assert "`AC-REVIEW-01` (no_regression)" in pack.rendered_markdown
    assert "`spec-1` (must_pass)" in pack.rendered_markdown
    assert "`spec-2` (expect_red)" in pack.rendered_markdown
    assert checks[0].mode is checks[1].mode is None


@pytest.mark.parametrize("fields", [{}, {"mode": None}, {"mode": ""}])
def test_render_sections_resolves_legacy_modes(fields: dict[str, Any]) -> None:
    rendered, _, _ = context_pack._render_sections(
        grading_checks=[{"id": "AC-REVIEW-01", **fields}, {"id": "spec-1", **fields}],
        baseline_excerpts={}, write_scope_bodies=[], symbol_definitions=[], symbol_callers=[], extra_bodies=[],
        max_chars=2000, max_lines_per_file=10,
    )
    assert "`AC-REVIEW-01` (no_regression)" in rendered
    assert "`spec-1` (must_pass)" in rendered


def test_v4_skips_cached_v3_pack(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    checks = [AcceptanceCriterion(id="AC-REVIEW-01", text="review", check="review")]
    with monkeypatch.context() as patch:
        patch.setattr(context_pack, "_PACK_FORMAT_VERSION", "v3")
        old = _pack(tmp_path, checks)
        assert _pack(tmp_path, checks).cache_hit
    current = _pack(tmp_path, checks)
    assert not current.cache_hit and current.pack_id != old.pack_id
    assert _pack(tmp_path, checks).cache_hit


def test_legacy_bugfix_brief_preserves_optional_modes() -> None:
    brief = TaskBrief.model_validate_json(json.dumps({
        "goal": "legacy", "access": "write", "task_profile": "bugfix",
        "acceptance_criteria": [
            {"id": "AC-REVIEW-01", "text": "review", "check": "review"},
            {"id": "spec-1", "text": "spec", "check": "test", "mode": None},
        ],
    }))
    review, spec = brief.acceptance_criteria
    assert review.mode is spec.mode is None
    assert resolve_check_mode(review.id, review.mode) == "no_regression"
    assert resolve_check_mode(spec.id, spec.mode) == "must_pass"
    assert resolve_check_mode(spec.id, "no_regression") == "no_regression"


def _prepare(root: Path, checks: list[AcceptanceCriterion], **overrides: Any) -> dict[str, Any]:
    project = root / "project"
    project.mkdir(exist_ok=True)
    agent = AgentRecord(
        agent_id="worker", display_name="Worker", vendor="example", family="example", selected_binary="worker",
        health="L3", capabilities=["code_read", "code_write"],
        model_options=[ModelOption(slug="worker", family="example", tier="flagship",
                                   credential="verified", efforts=["high", "xhigh"])],
    )
    services = PrepareServices(
        detect_git=lambda _: (False, None, None), detect_p4=lambda _: (False, None, None),
        discover=lambda ledger, paths: [agent],
    )
    options = {"access": "write", "write_scope": ["app.py"], "task_profile": "bugfix", "risk": "low", **overrides}
    brief = TaskBrief(goal="check modes", acceptance_criteria=checks, **options)
    return json.loads(prepare_task_operation("run", "request", str(project), brief, services=services))


@pytest.mark.parametrize("profile", ["bugfix", "BUG_FIX", "refactor"])
@pytest.mark.parametrize(("check_id", "mode"), [("AC-REVIEW-01", "no_regression"), ("spec-ce", "must_pass")])
@pytest.mark.parametrize("matching_project_check", [False, True])
def test_write_requires_brief_mode(
    tmp_path: Path, profile: str, check_id: str, mode: str, matching_project_check: bool,
) -> None:
    if matching_project_check:
        project = tmp_path / "project"
        project.mkdir()
        (project / ".oh-bros.yaml").write_text(
            f"verification:\n  frozen_checks:\n    - id: {check_id}\n      cmd: test\n      mode: {mode}\n",
            encoding="utf-8",
        )
    check = AcceptanceCriterion(id=check_id, text="check", check="test")
    result = _prepare(tmp_path, [check], task_profile=profile)
    assert result["ok"] is False and result["error"] == "missing_check_mode"
    assert result["check_ids"] == [check_id]
    assert check_id in result["detail"]
    assert all(choice in result["detail"] for choice in MODES)


def test_overrides_do_not_waive_mode_and_only_missing_ids_are_reported(tmp_path: Path) -> None:
    checks = [
        AcceptanceCriterion(id="spec-ce", text="spec", check="test"),
        AcceptanceCriterion(id="note", text="note", check="  "),
        AcceptanceCriterion(id="explicit", text="explicit", check="probe", mode="must_pass"),
        AcceptanceCriterion(id="AC-REVIEW-01", text="review", check="review"),
    ]
    result = _prepare(tmp_path, checks, risk="medium", override_reason="routing", safety_override_reason="waiver")
    assert result["error"] == "missing_check_mode"
    assert result["check_ids"] == ["spec-ce", "AC-REVIEW-01"]


@pytest.mark.parametrize("profile", ["bugfix", "refactor"])
def test_write_accepts_explicit_modes(tmp_path: Path, profile: str) -> None:
    checks = [AcceptanceCriterion(id=f"spec-{mode}", text=mode, check=mode, mode=mode) for mode in MODES]
    result = _prepare(tmp_path, checks, task_profile=profile)
    assert result["ok"], result


@pytest.mark.parametrize("inherited", [False, True])
def test_text_only_brief_and_implicit_project_check_are_allowed(tmp_path: Path, inherited: bool) -> None:
    if inherited:
        project = tmp_path / "project"
        project.mkdir()
        (project / ".oh-bros.yaml").write_text(
            "verification:\n  frozen_checks:\n    - id: project-test\n      cmd: test\n", encoding="utf-8",
        )
    checks = [AcceptanceCriterion(id="note", text="note"), AcceptanceCriterion(id="blank", text="blank", check=" \t")]
    result = _prepare(tmp_path, checks, risk="medium" if inherited else "low")
    assert result["ok"], result


@pytest.mark.parametrize("options", [
    {"access": "read_only", "role": "explore", "write_scope": []},
    {"task_profile": "feature"},
    {"task_profile": None},
])
def test_other_tasks_allow_implicit_modes(tmp_path: Path, options: dict[str, Any]) -> None:
    result = _prepare(tmp_path, [AcceptanceCriterion(id="spec-ce", text="spec", check="test")], **options)
    assert result["ok"], result
