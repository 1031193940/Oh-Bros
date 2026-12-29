"""Static evidence gates shared by CLI and native arena reviews."""

import json
import sqlite3
from contextlib import closing
from unittest.mock import patch

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import mcp_server as mcp
from oh_bros import native_verify, runner
from oh_bros.contracts import ObservedReport, TaskBrief, validate_competing_group_name
from oh_bros.quality.blind_review import build_competing_group_blind_pack
from oh_bros.quality.review_orchestrator import (
    extract_coverage_criterion_ids,
    replay_arena_evidence,
    resolve_expected_read_roots,
)
from oh_bros.quality.review_pack_meta import pack_arena_truncated, pack_diff_truncated

isolated = phase1.isolated
lab = phase1.lab
TARGET = "competing_group:arch"
PASS = "## Status\ndone\n## Summary\nVerdict: pass\n"
COVERAGE = "## Coverage\n- [ac:R1] Candidate A is cheaper.\n- criterion_id=AC-0001 Candidate B is faster."


@pytest.mark.parametrize("name", [
    "ar ch", "arch.", "../arch", "_arch", "a" * 65,
    "NUL", "nul.meta", "CON", "prn", "Aux.txt", "COM1", "com9.meta.json", "LPT1", "lpt9.log",
])
def test_invalid_group_names(name):
    with pytest.raises(ValueError, match=r"^Invalid competing_group name\.$"):
        validate_competing_group_name(name)
    with pytest.raises(ValueError, match="Invalid competing_group name"):
        TaskBrief(goal="design", competing_group=name)


@pytest.mark.parametrize(("name", "expected"), [
    ("", None), (" arch", "arch"), ("arch ", "arch"), (" \t\n", None), ("\t arch \n", "arch"),
])
def test_legacy_brief_normalizes_group_only(name, expected):
    with pytest.raises(ValueError, match="Invalid competing_group name"):
        validate_competing_group_name(name)
    brief = TaskBrief(goal="design", competing_group=name)
    assert brief.competing_group == expected
    stored = json.dumps({"goal": "design", "competing_group": name})
    assert TaskBrief.model_validate_json(stored) == TaskBrief.model_validate_json(brief.model_dump_json()) == brief


def test_group_stems_and_legacy_observations():
    for name in ("arch.v2_1-a", "a" * 64, "com10", "console"):
        assert TaskBrief(goal="design", competing_group=name).competing_group == name
    with pytest.raises(ValueError, match="Invalid competing_group name"):
        build_competing_group_blind_pack("run", group_name="nul.meta", ledger=None)
    old = dict(agent_id="a", family="b", cwd=".", exit_code=0, duration_s=0)
    obs = ObservedReport.model_validate_json(json.dumps(old))
    assert obs.arena_coverage_version == obs.arena_candidates_total == obs.arena_candidates_covered == 0
    assert obs.arena_binding_sha256 == obs.arena_delivery_digest == obs.arena_delivery_mode == obs.arena_raw_verdict == ""
    assert obs.arena_coverage_reasons == obs.arena_missing_labels == obs.arena_rubric_missing == []
    assert not obs.arena_rubric_complete
    with pytest.raises(ValueError):
        ObservedReport(**old, arena_coverage_version=True)


def test_arena_read_roots_and_truncation_are_separate_from_code(tmp_path):
    args = dict(review_target=TARGET, project_root=tmp_path, run_row={"integration_worktree": "integration"},
                target_row={"worktree_path": "runs"})
    assert resolve_expected_read_roots(**args) == []
    reviewer = tmp_path / "reviewer"
    assert resolve_expected_read_roots(**args, reviewer_worktree=reviewer) == [str(reviewer)]
    for key in ("truncated", "arena_body_truncated"):
        meta = {"review_target": f" {TARGET} ", key: "TRUE", "diff_truncated": "true"}
        assert pack_arena_truncated(meta) and not pack_diff_truncated(meta)
    assert not pack_arena_truncated({"review_target": TARGET, "diff_truncated": "true"})
    assert not pack_diff_truncated({"review_target": TARGET, "truncated": "true"})
    for target in ("integration", "workspace_diff", "task", ""):
        meta = {"review_target": target, "truncated": "true"}
        assert pack_diff_truncated(meta) and not pack_arena_truncated(meta)


def test_static_replay_requires_markers_outside_findings_and_fences():
    report = PASS + COVERAGE
    ids = ["R1", "AC-0001"]
    assert extract_coverage_criterion_ids(report, require_path=False) == ids
    receipt = replay_arena_evidence(raw_report=report, rubric_ids=ids, rubric_lines=["ignored"],
                                    pack_truncated=True, delivery_verified=True)
    assert receipt.coverage_ok and receipt.rubric_complete and receipt.verdict == "pass"
    for text in ("[ac:R10]", "~~~\n[ac:R1]\n~~~", "## Findings\n- [ac:R1]"):
        receipt = replay_arena_evidence(raw_report=PASS + text, rubric_ids=["R1"])
        assert not receipt.coverage_ok and receipt.missing_ids == ["R1"] and receipt.verdict == "unverified"


@pytest.mark.parametrize("text, complete", [
    ("## Coverage\n- Low   latency\n- LOW cost", True),
    ("Rubric coverage: free-text acknowledged", True),
    ("Low latency", False),
])
def test_free_text_rubric(text, complete):
    receipt = replay_arena_evidence(raw_report=PASS + text, rubric_lines=[" Low latency ", "Low cost"])
    assert receipt.coverage_ok is complete and receipt.rubric_complete is complete
    assert receipt.verdict == ("pass" if complete else "unverified")


@pytest.mark.parametrize("signal", [
    "报告已截断", "未见全文", "无法完整比较", "Candidate B was truncated.", "I cannot fully compare the reports.",
])
def test_report_conflicts_override_pass(signal):
    receipt = replay_arena_evidence(raw_report=PASS + signal)
    assert not receipt.coverage_ok and receipt.verdict == "unverified" and receipt.raw_verdict == "pass"


def test_missing_verdict_and_blocking_failure():
    assert not replay_arena_evidence(raw_report=COVERAGE).coverage_ok
    assert replay_arena_evidence(raw_report=PASS + "Reports were not truncated.").coverage_ok
    failure = "## Summary\nVerdict: fail\n## Findings\n- [high][bug] app.py:3 — returns the wrong result."
    receipt = replay_arena_evidence(raw_report=failure, pack_present=False)
    assert not receipt.coverage_ok and receipt.verdict == "fail"


@pytest.mark.parametrize("case", ["full", "truncated", "missing", "mismatch", "no_coverage"])
def test_native_arena_submit_is_static_and_bound(lab, case):
    run_dir = lab.paths.runs_dir / "phase1"
    run_dir.mkdir(parents=True, exist_ok=True)
    for family in ("alpha", "bravo"):
        tid = phase1.task(lab, family, agent=family, role="design", competing_group="arch")
        report = run_dir / f"{family}.md"
        report.write_text("Proposal " * (300 if case == "truncated" else 1), encoding="utf-8")
        result = json.dumps({"observed": {"report_artifact_ref": str(report)}})
        with closing(sqlite3.connect(lab.db.db_path)) as conn, conn:
            conn.execute("UPDATE tasks SET state='succeeded', result_json=? WHERE task_id=?", (result, tid))
    pack, _ = build_competing_group_blind_pack(
        "phase1", group_name="arch", ledger=lab.db, paths=lab.paths, rubric="- R1: cost", max_total_chars=4000,
    )
    assert pack.truncated is (case == "truncated")
    brief = TaskBrief(
        goal="Compare designs", role="verify_review", review_target=TARGET if case != "mismatch" else "competing_group:other",
        upstream_refs=[] if case == "missing" else [str(pack.pack_path)], acceptance_criteria=[{"id": "R1", "text": "cost"}],
    )
    row, _ = lab.db.prepare_task(run_id="phase1", request_id="judge", project_root=str(lab.repo), brief=brief,
                                 agent_id="native:reviewer", family="judge", model=None, effort=None)
    if case not in ("missing", "mismatch"):
        native_verify.prepare_native_read_workspace(row, lab.db.get_run("phase1"), brief, ledger=lab.db, paths=lab.paths)
    raw = PASS if case == "no_coverage" else PASS + COVERAGE
    with (
        patch.object(mcp, "replay_cited_frozen_checks") as replay,
        patch.object(mcp, "evaluate_review_evidence") as evaluate,
        patch.object(runner, "_bounded_review_replay") as bounded,
        patch.object(runner, "_stamp_review_independence", wraps=runner._stamp_review_independence) as stamp,
    ):
        response = json.loads(mcp.oh_bros_report_submit("phase1", row["task_id"], raw, lease_token=row["lease_token"]))
        if case in ("missing", "mismatch"):
            assert not response["ok"] and "stale_readonly_view" in response["error"] and response["reprepare_required"]
            assert lab.db.get_task(row["task_id"])["state"] == "prepared"
            stamp.assert_not_called()
            return
        assert response["ok"], response
        replay.assert_not_called()
        evaluate.assert_not_called()
        bounded.assert_not_called()
        stamp.assert_called_once()
    obs = json.loads(lab.db.get_task(row["task_id"])["result_json"])["observed"]
    assert obs["review_target"] == brief.review_target
    for key in ("spec_digest", "diff_sha256", "contract_sha256", "review_policy_digest"):
        assert obs[key] == getattr(pack, key)
    assert obs["liveness_diagnostics"]["review_replay_status"] == "static_arena"
    assert obs["review_coverage_ok"] is (case == "full")
    assert obs["review_verdict"] == ("pass" if case == "full" else "unverified")
    assert obs["arena_coverage_version"] == 2 and obs["arena_raw_verdict"] == "pass"
    assert obs["arena_rubric_complete"] is (case != "no_coverage")
    assert obs["arena_rubric_missing"] == (["R1"] if case == "no_coverage" else [])
    assert bool(obs["arena_coverage_reasons"]) is (case != "full")
    assert obs["replay_receipts"] == []
