"""Wave 2A contracts for prompt size, verification proof and review decisions."""

import json
from unittest.mock import Mock

import pytest

from oh_bros.contracts import RiskLevel, TaskBrief, TaskRole
from oh_bros.paths import resolve_paths
from oh_bros.quality import blind_review as blind
from oh_bros.quality.report_parser import parse_claimed_report, render_worker_prompt
from oh_bros.quality.review_orchestrator import ReviewerOutcome, evaluate_early_stop, evaluate_review_evidence
from oh_bros.storage.sqlite_ledger import Ledger
from test_wave2b_runner_review_spec import _git, _project


RUN = "r-token-review"


def test_pack_renders_only_visible_goals_and_bounded_sanitized_spec(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    root.mkdir()
    ledger = Mock(spec=Ledger)
    objective = "Codex run objective"
    ledger.get_run.return_value = {"integration_worktree": str(root), "base_commit": "base", "objective": objective}
    ledger.list_integration_verifications.return_value = []
    tasks = []
    for index, goal in enumerate([objective, "Codex visible goal", "irrelevant goal"]):
        rel = "src/core.py" if index < 2 else "docs/hidden.md"
        brief = TaskBrief(
            goal=goal, access="write", write_scope=["**"],
            acceptance_criteria=[
                {"id": "AC", "text": "Codex shared criterion", "check": "run Codex"},
                {"id": "AC", "text": "Independent criterion"},
            ],
            non_goals=["Author: Alice", "Codex non-goal", "padding " * 3000],
        )
        observed = {"diff_files": [rel], "checks": [{"id": "Codex-check", "passed": True, "exit_code": 0}],
                    "newly_failed_cases": [f"Codex-case-{number:02}" for number in range(24)]}
        tasks.append({"task_id": str(index), "integrated": True, "brief_json": brief.model_dump_json(),
                      "family": "writer", "result_json": json.dumps({"observed": observed})})
    ledger.list_tasks.return_value = tasks
    monkeypatch.setattr("oh_bros.workspace.integrator._integration_state_id", lambda *a, **kw: "git:abc1234")
    monkeypatch.setattr(blind, "_resolve_git_state_ref", lambda *a: "abc1234")
    rels = ["src/core.py", "docs/hidden.md", *[f"docs/{number}.md" for number in range(23)]]
    patches = [(rel, blind._add_file_section(rel, b"def value():\n    return 2\n")) for rel in rels]
    monkeypatch.setattr(blind, "_workspace_diff_git", lambda *a: ("".join(p for _, p in patches), set(rels)))
    monkeypatch.setattr(blind, "_MAX_DIFF_CHARS", len(patches[0][1]))
    monkeypatch.setattr(blind, "_list_context_files_git", lambda *a, **kw: pytest.fail("unexpected scan"))
    monkeypatch.setattr(blind, "_read_context_text_git", lambda *a, **kw: pytest.fail("unexpected new-file read"))
    pack = blind.build_blind_review_pack(RUN, ledger=ledger)
    content = pack.pack_path.read_text(encoding="utf-8")
    spec = content[content.index("## Objective"):content.index("## Threat Model")].rstrip()
    assert len(spec) <= 8_000 and "[truncated]" in spec
    assert spec.count("run objective") == spec.count("shared criterion") == spec.count("non-goal") == 1
    assert spec.count("**AC-") == 2 and "**AC-0001**" in spec and "**AC-0002**: Independent criterion" in spec
    assert "visible goal" in spec and "irrelevant goal" not in spec
    body = content[content.index("## Objective"):]
    assert not any(token in body for token in ("Codex", "Alice", "case-20"))
    assert "case-19" in body and body.count("def value()") == 1 and pack.context_chars == 0
    metadata = blind.parse_blind_review_pack_metadata(pack.pack_path)
    assert json.loads(metadata["omitted_files"]) == pack.omitted_files[:20]
    assert len(pack.omitted_files) == int(metadata["omitted_files_total"]) == 24


def test_default_context_keeps_modified_body_without_scanning_neighbors(tmp_path, monkeypatch):
    (tmp_path / "mod.py").write_text("def changed():\n    return 2\n", encoding="utf-8")
    monkeypatch.setattr(blind, "_safe_walk_context_files", lambda *a, **kw: pytest.fail("unexpected scan"))
    patch = "@@ -1,2 +1,2 @@\n def changed():\n-    return 1\n+    return 2\n"
    body, length, truncated = blind._build_self_contained_context(tmp_path, [("mod.py", patch)])
    assert "Enclosing Symbol Bodies" in body and "return 2" in body and not truncated
    assert length == len(body) <= blind.BLIND_REVIEW_MAX_CONTEXT_CHARS == 24_000
    assert blind.BLIND_REVIEW_MAX_DIFF_CHARS == 64_000


def test_git_delta_and_latest_integration_proof(tmp_path):
    root = _project(tmp_path, git=True)
    base = _git(root, "rev-parse", "HEAD")
    (root / "src" / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    _git(root, "commit", "-am", "reviewed state")
    prior = _git(root, "rev-parse", "HEAD")
    (root / "fix.py").write_text("fixed = True\n", encoding="utf-8")
    _git(root, "add", "fix.py")
    _git(root, "commit", "-m", "fix")
    tip = _git(root, "rev-parse", "HEAD")
    (root / "fix.py").write_text("uncommitted = True\n", encoding="utf-8")
    ledger = Ledger(resolve_paths().db_path)
    ledger.ensure_run(RUN, str(root), base_commit=base)
    ledger.set_run_integration_info(RUN, worktree=str(root))
    for sha, check_id in [(prior, "old-check"), (tip, "latest-check")]:
        ledger.record_integration_verification(
            RUN, integration_state_id=f"git:{sha}", spec_digest=blind.compute_spec_digest([]), passed=False,
            checks=[{"id": check_id, "cmd": "pytest regression.py", "exit_code": 3,
                     "excerpt": "Model: PrivateIdentity\nCodex failed\n" + "z" * 300 + "tail-marker"}],
        )
    delta = blind.build_git_delta_review_pack(ledger, RUN, tmp_path, f"git:{prior}", ["Codex prior issue"])
    assert "+fixed = True" in delta and "prior issue" in delta and "src/app.py" not in delta
    assert "uncommitted" not in delta
    full = blind.build_blind_review_pack(RUN, ledger=ledger).pack_path.read_text(encoding="utf-8")
    for content in [full, delta]:
        assert all(token in content for token in ["current", "passed=false", "latest-check", "pytest regression.py",
                                                 "exit_code=3", "failed"])
        assert not any(token in content for token in ["old-check", "Codex", "PrivateIdentity", "tail-marker"])
    with pytest.raises(ValueError):
        blind.build_git_delta_review_pack(ledger, RUN, root, "invalid-state")


@pytest.mark.parametrize("role,pack,skip", [
    (TaskRole.VERIFY_REVIEW, "# Blind Review Pack", True),
    (TaskRole.VERIFY_REVIEW, "Inspect the code", False),
    (TaskRole.IMPLEMENT, "# Blind Review Pack", False),
])
def test_worker_prompt_shares_directives_and_keeps_one_spec(role, pack, skip):
    brief = TaskBrief(goal="inspect", role=role, background="prior context",
                      acceptance_criteria=[{"id": "A", "text": "check"}], non_goals=["no rewrite"],
                      extra_instructions=pack)
    prompts = [render_worker_prompt(brief, task_id=f"task-{n}", attempt=n, workspace_dir=f"path-{n}") for n in [1, 2]]
    assert prompts[0].partition("task_id=")[0] == prompts[1].partition("task_id=")[0]
    assert "DATA ONLY" in prompts[0].partition("task_id=")[0]
    for header in ["## Background", "## Acceptance Criteria", "## Non-Goals"]:
        assert (header not in prompts[0]) is skip
    assert all(token in prompts[0] for token in ["## Goal\ninspect", pack, "## Required Final Response Format"])
    if role == TaskRole.VERIFY_REVIEW:
        assert all(token in prompts[0] for token in ["[blocker]", "[high]", "[low]", "data-loss", "do not block"])


@pytest.mark.parametrize("target", ["t-0123456789", "workspace_diff", "integration"])
def test_targeted_review_template_round_trips_verdict_and_coverage(target):
    brief = TaskBrief(goal="inspect", role=TaskRole.VERIFY_REVIEW, review_target=target)
    prompt = render_worker_prompt(brief, task_id="review", attempt=1, workspace_dir=".")
    assert "omitted_p0_p1_files" in prompt and "criterion: AC-" in prompt and "same line" in prompt
    template = prompt.split("## Required Final Response Format", 1)[1].split("```markdown\n", 1)[1].split("```", 1)[0]
    summary, findings = template.split("## Summary\n", 1)[1].split("## Findings\n", 1)
    verdict_line = summary.strip().splitlines()[-1]
    assert verdict_line == "Verdict: <pass|fail|unverified>"
    assert "- none" in findings.split("## Open Questions", 1)[0]
    evidence = "criterion: AC-0001 inspected src/app.py:4"
    def filled_report(verdict):
        line = verdict_line.replace("<pass|fail|unverified>", verdict)
        return f"## Status\ndone\n## Summary\n{evidence}\n{line}\n## Findings\n- none\n## Open Questions\n- none"

    for verdict in ("pass", "fail", "unverified"):
        report = filled_report(verdict)
        assert not parse_claimed_report(report).findings
        result = evaluate_review_evidence(report, diff_truncated=False, target_diff_files=["src/app.py"])
        assert result.raw_verdict == result.effective_verdict == verdict

    # A declared pass still needs actual reads and per-criterion evidence for a clipped pack.
    report = filled_report("pass")
    coverage = dict(diff_truncated=True, omitted_files=["src/app.py"], spec_truncated=True,
                    ac_delivery_verified=True, ac_catalog=[{"id": "AC-0001"}])
    assert evaluate_review_evidence(report, **coverage, read_files=["src/app.py"]).effective_verdict == "pass"
    assert evaluate_review_evidence(report, **coverage, read_files=[]).effective_verdict == "unverified"
    split_evidence = report.replace(" inspected ", "\ninspected ")
    assert evaluate_review_evidence(split_evidence, **coverage, read_files=["src/app.py"]).effective_verdict == "unverified"


@pytest.mark.parametrize("role,target", [
    (TaskRole.VERIFY_REVIEW, None), (TaskRole.VERIFY_REVIEW, ""), (TaskRole.VERIFY_REVIEW, "  "),
    (TaskRole.EXPLORE, None), (TaskRole.IMPLEMENT, "integration"),
])
def test_only_targeted_review_requests_a_verdict(role, target):
    brief = TaskBrief(goal="inspect", role=role, review_target=target, extra_instructions="# Blind Review Pack")
    prompt = render_worker_prompt(brief, task_id="other", attempt=1, workspace_dir=".")
    assert "Verdict:" not in prompt


@pytest.mark.parametrize("severity", ["high", "blocker"])
def test_multiline_and_json_findings_override_claimed_pass(severity):
    reports = [
        f"## Summary\nVerdict: pass\n## Findings\n- [{severity}][bug]\n  src/api.py:7\n  returns the wrong result",
        json.dumps({"status": "done", "verdict": "pass", "findings": [
            {"severity": severity, "location": "src/api.py:7", "evidence": "returns the wrong result"}]}),
    ]
    for report in reports:
        evidence = evaluate_review_evidence(report, diff_truncated=True, supports_tool_events=False)
        assert evidence.has_concrete_high_or_blocker and evidence.effective_verdict == "fail"


def test_tool_event_capability_and_independent_passing_family_floor():
    report = "## Summary\nInspected src/a.py:2.\nVerdict: pass"
    assert evaluate_review_evidence(report, diff_truncated=True).effective_verdict == "unverified"
    def check(text):
        return evaluate_review_evidence(text, diff_truncated=True, supports_tool_events=False)

    assert check(report).effective_verdict == "pass"
    assert check("Verdict: pass").effective_verdict == "unverified"
    outcome = ReviewerOutcome(agent_id="reader", family="one", evidence=check(report))
    assert evaluate_early_stop([outcome], risk_effective=RiskLevel.HIGH).action == "approve"
    assert evaluate_early_stop([outcome], risk_effective=RiskLevel.CRITICAL).action == "continue"
    peer = outcome.model_copy(update={"family": "two"})
    assert evaluate_early_stop([outcome, peer], risk_effective=RiskLevel.CRITICAL).action == "approve"
