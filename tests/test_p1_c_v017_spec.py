"""P1-C review pagination, repair anchors, finding lifecycle and independent delivery."""
import json
import os
from pathlib import Path

import pytest
import test_m3_mcp_convergence_delta_spec as m3

from oh_bros import mcp_server as mcp
from oh_bros.contracts import RiskLevel, TaskBrief, TaskExecutionResult, load_perf_rollout_config
from oh_bros.quality import blind_review as blind
from oh_bros.quality.review_orchestrator import check_delta_rereview_eligibility
from oh_bros.routing.ratchet import check_delivery_gate
from oh_bros.storage.sqlite_ledger import SCHEMA_VERSION
from oh_bros.workspace import integrator

paths, project, _clean_caches = m3.paths, m3.project, m3._clean_caches


def enable(paths):
    (paths.config_dir / "preferences.yaml").write_text("perf_rollout:\n  review_plan_v2: true\n", encoding="utf8")
    assert load_perf_rollout_config(paths).review_plan_v2


def disable(paths):
    (paths.config_dir / "preferences.yaml").write_text("perf_rollout:\n  review_plan_v2: false\n", encoding="utf8")
    assert not load_perf_rollout_config(paths).review_plan_v2


@pytest.fixture
def release_review(project, paths):
    ledger = m3._db()
    m3._seed_integration(ledger, project, "release")
    run = ledger.get_run("release")
    run_dir = paths.runs_dir / "release"

    def gate():
        return integrator._evaluate_release_gate(run, run_dir, ledger)

    initial = gate()
    ledger.record_integration_verification("release", integration_state_id=initial["state_id"],
                                           spec_digest=initial["spec_digest"], passed=True, checks=[])
    assert gate()["proof_ok"]

    def review(key, *, coverage=True, family="google", refs=("blind-integration-full.md",), review_paths=()):
        brief = TaskBrief(goal="review", role="verify_review", review_target="integration",
                          upstream_refs=list(refs), review_paths=list(review_paths))
        row = m3._prepare_row(ledger, "release", project, key, brief, agent_id="reviewer-c", family="google")
        observed = dict(family=family, review_target="integration", integration_state_id=initial["state_id"],
                        review_verdict="pass", review_coverage_ok=coverage, spec_digest=initial["spec_digest"],
                        review_policy_digest=initial["review_policy_digest"])
        m3._sql(ledger.db_path, "UPDATE tasks SET state='succeeded', result_json=? WHERE task_id=?",
                (json.dumps({"observed": observed}), row["task_id"]))
        return row["task_id"]

    return ledger, gate, review


@pytest.mark.parametrize("coverage,family,v1_ok,v2_ok", [
    (None, "google", True, False), (False, "google", False, False), (True, "google", True, True),
    (True, None, True, False), (True, "openai", False, False), (True, "deepseek", False, False),
])
def test_release_review_coverage_and_family(release_review, paths, coverage, family, v1_ok, v2_ok):
    _, gate, review = release_review
    review("full", coverage=coverage, family=family)
    assert load_perf_rollout_config(paths).review_plan_v2
    disable(paths)
    assert gate()["review_ok"] is v1_ok
    enable(paths)
    assert gate()["review_ok"] is v2_ok


@pytest.mark.parametrize("raw_brief,v1_ok", [("", True), ("{", False)])
def test_release_review_brief(release_review, paths, raw_brief, v1_ok):
    ledger, gate, review = release_review
    tid = review("full")
    m3._sql(ledger.db_path, "UPDATE tasks SET brief_json=? WHERE task_id=?", (raw_brief, tid))
    disable(paths)
    assert gate()["review_ok"] is v1_ok
    enable(paths)
    assert not gate()["review_ok"]


@pytest.mark.parametrize("diagnostic", [
    {"review_paths": ["value.py"]}, {"refs": ["blind-delta-round.md"]},
    {"refs": ["blind-integration-focused-round.md"]},
])
def test_release_review_requires_full_signoff(release_review, paths, diagnostic):
    ledger, gate, review = release_review
    full = review("full")
    latest = review("diagnostic", **diagnostic)
    # Break ties when both tasks are created in the same clock tick.
    m3._sql(ledger.db_path, "UPDATE tasks SET attempt=2 WHERE task_id=?", (latest,))
    disable(paths)
    assert gate()["review_task_id"] == full
    enable(paths)
    assert not gate()["review_ok"]


def test_complete_review_plan(project, paths, monkeypatch):
    run = "plan"
    ledger = m3._db()
    assert SCHEMA_VERSION == 7
    with ledger._tx() as db:
        assert not db.execute("SELECT * FROM review_plans").fetchall()
        assert not db.execute("SELECT * FROM review_findings").fetchall()
    head, _ = m3._seed_integration(ledger, project, run)
    (project / ".oh-bros.yaml").write_text("version: 1\n", encoding="utf8")
    digest = blind.compute_contract_sha256(project)
    assert digest and load_perf_rollout_config(paths).review_plan_v2
    disable(paths)
    assert blind.compute_contract_sha256(project) == digest
    enable(paths)
    assert blind.compute_contract_sha256(project) == digest
    names = [f"domain{i}/value.py" for i in range(15)]
    pack = blind.BlindReviewPack(project / "blind-test.md", truncated=True, target_diff_files=names,
                                 renames={"old.py": names[-1]}, integration_state_id=f"git:{head}", spec_digest="abc")
    monkeypatch.setattr(mcp, "build_blind_review_pack", lambda *a, **kw: pack)
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *a, **kw: m3._gate(pack.integration_state_id))
    page = m3._prepare(project, run, "full", review_mode="full")
    assert page["cross_domain_shard"]["focus"] == ["transactions", "lock order", "recovery"]
    assert len(page["suggested_shards"]) == 6
    assert len(json.loads(Path(page["plan_ref"]).read_text(encoding="utf8"))["shards"]) == 15
    with pytest.raises(ValueError):
        ledger.advance_review_plan(run, page["plan_id"], 10, 15)
    shards = page["suggested_shards"]
    while cursor := page["next_cursor"]:
        page = json.loads(mcp.oh_bros_status(run, cursor=cursor))
        assert json.loads(mcp.oh_bros_status(run, cursor=cursor)) == page
        shards.extend(page["suggested_shards"])
    row = ledger.get_review_plan(run, page["plan_id"])
    assert row["cursor_idx"] == len(shards) == 15 and shards == json.loads(row["shards_json"])
    assert ["old.py", names[-1]] in shards
    assert set(json.loads(row["manifest_json"])["paths"]) == {*names, "old.py"}
    assert not json.loads(row["coverage_json"])


def test_shard_findings_and_authorization(project, paths):
    enable(paths)
    ledger = m3._db()
    head, _ = m3._seed_integration(ledger, project, "run")
    pid = ledger.save_review_plan("run", f"git:{head}", "abc", {"policy": "", "contract": ""}, [["value.py"]], {})
    brief = TaskBrief(goal="review", role="verify_review", review_target="integration", review_paths=["value.py"])
    tid = m3._prepare_row(ledger, "run", project, "shard", brief)["task_id"]
    attempt, _ = ledger.claim_task_attempt(task_id=tid, account_key="k", pid=os.getpid())
    result = TaskExecutionResult(run_id="run", task_id=tid, attempt=attempt, state="succeeded",
        claimed={"findings": [{"severity": "high", "detail": "one"}, {"severity": "low", "detail": "two"}]},
        observed=dict(agent_id="writer-a", family="openai", cwd=str(project), exit_code=0, duration_s=1,
                      review_target="integration", review_verdict="fail", review_coverage_ok=True,
                      integration_state_id=f"git:{head}", spec_digest="abc"))
    assert ledger.commit_attempt_result(result=result)
    assert ledger.commit_attempt_result(result=result)
    evidence = json.loads(ledger.get_review_plan("run", pid)["coverage_json"])
    assert evidence[f"{tid}:{attempt}"]["paths"] == ["value.py"]
    assert mcp._prior_full_integration_review("run", ledger, paths) is None
    first, other = [f["finding_id"] for f in ledger.list_review_findings("run")]
    assert not ledger.delete_review_finding("run", first)
    with pytest.raises(ValueError):
        ledger.record_finding_adjudication("run", finding_key=other, disposition="false_positive",
                                          rationale="unverified", decided_by="worker")
    for invalid in ("resolved", "adjudicated"):
        with pytest.raises(ValueError):
            ledger.transition_review_finding("run", first, invalid)
    for status in ("confirmed", "fixing", "fixed_pending_verification", "resolved"):
        ledger.transition_review_finding("run", first, status)
    with pytest.raises(ValueError):
        ledger.record_finding_adjudication("run", finding_key=other, disposition="false_positive", rationale=" ")
    ledger.record_finding_adjudication("run", finding_key=other, disposition="false_positive", rationale="verified")
    assert [f["status"] for f in ledger.list_review_findings("run")] == ["resolved", "adjudicated"]
    assert ledger.delete_finding_adjudication("run", other)
    assert ledger.list_review_findings("run")[1]["status"] == "open"


@pytest.mark.parametrize("verdict,omitted,eligible", [("fail", [], True), ("pass", [], False),
                                                     ("fail", ["value.py"], False)])
def test_v2_b0(project, paths, verdict, omitted, eligible):
    enable(paths)
    ledger, _ = m3._delta_run(project, paths, "anchor", review_verdict=verdict, truncated=bool(omitted),
                              review_coverage_ok=True, p0_p1_omitted_files=omitted)
    assert bool(mcp._prior_full_integration_review("anchor", ledger, paths)) is eligible


@pytest.mark.parametrize("loc,count,index,ok", [(60, 3, 1, True), (61, 3, 1, False),
                                                (60, 4, 1, False), (1, 1, 2, False)])
def test_delta_boundaries(loc, count, index, ok):
    diff = "@@ -1 +1 @@\n" + "+++i\n" * loc
    assert mcp._delta_loc(diff) == loc
    decision = check_delta_rereview_eligibility(round_index=index, prev_spec_digest="a", cur_spec_digest="a",
        prev_files=["a.py"], delta_files=["a.py"], delta_loc=loc, prev_findings_count=count,
        prev_was_full_unsharded=True, delta_diff_text=diff, prev_risk=RiskLevel.MEDIUM)
    assert decision.eligible is ok


@pytest.mark.parametrize("path,change", [("auth.py", "+x = 2"), ("m.py", "+db.commit()"),
                                         ("uv.lock", "+x"), ("frozen.py", "+x"), ("package.json", "+x")])
def test_delta_sensitive_changes(path, change):
    assert not check_delta_rereview_eligibility(round_index=1, prev_spec_digest="a", cur_spec_digest="a",
        prev_files=[path], delta_files=[path], delta_loc=1, prev_findings_count=1, protected_paths=["frozen.py"],
        prev_was_full_unsharded=True, delta_diff_text=change, prev_risk=RiskLevel.MEDIUM).eligible


@pytest.mark.parametrize("families,last,ok", [(["author", "unknown", "A", "a"], "pass", False),
                                             (["A", "B"], "fail", False), (["A", "B"], "pass", True)])
def test_critical_independent_families(families, last, ok):
    result = check_delivery_gate(risk_effective_final=RiskLevel.CRITICAL, delivered_review_families=families,
                                 primary_author_families=["AUTHOR"], review_verdicts=["pass"] * (len(families)-1) + [last])
    assert result.allowed is ok
