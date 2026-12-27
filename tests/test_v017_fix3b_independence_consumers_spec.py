"""Review outcomes must stay independent from preparation through delivery."""

import json

import pytest
import test_p1_c_v017_spec as release
import test_v05_phase2_review_regressions_b as phase2

from oh_bros import mcp_server as mcp, runner
from oh_bros.contracts import TaskBrief
from oh_bros.queue import dispatcher
from oh_bros.workspace import integrator

paths, project, release_review = release.paths, release.project, release.release_review
_clean_caches, env_repo = release._clean_caches, phase2.env_repo


@pytest.mark.parametrize("target", ["workspace_diff", "integration"])
@pytest.mark.parametrize("case", [
    "pass", "fail", "missing", "degraded", "partial", "shard", "delta", "focused", "same", "carried",
    "mismatch", "earlier", "running",
])
def test_pending_review(target, case):
    write = dict(agent_id="native:self", family="openai", state="accepted", author_families_json='["prior"]',
                 brief_json=TaskBrief(goal="write", access="write").model_dump_json(), updated_at="2")
    brief = TaskBrief(goal="review", role="verify_review", review_target=target,
                      review_paths=["a.py"] if case == "shard" else [],
                      upstream_refs={"delta": ["blind-delta-x.md"], "focused": [f"blind-{target}-focused-x.md"]}.get(case, []))
    family = {"same": " OpenAI ", "carried": "prior"}.get(case, "google")
    obs = dict(family="anthropic" if case == "mismatch" else family, review_target=target,
               review_verdict="fail" if case == "fail" else "pass", review_coverage_ok=False if case == "partial" else None,
               review_independence="degraded" if case == "degraded" else "independent")
    review = dict(role="verify_review", family=family, state="running" if case == "running" else "findings_logged",
                  brief_json=brief.model_dump_json(), result_json=json.dumps({
                      "completed_at": "1" if case == "earlier" else "3", "observed": {} if case == "missing" else obs,
                  }))
    expected = {"pass": None, "running": target}.get(case, "workspace_diff")
    tasks = [review, write]
    assert mcp._review_pending(tasks) == integrator._has_pending_native_review(tasks) == expected


@pytest.mark.parametrize("v2", [False, True])
def test_degraded_pass_never_counts_for_release(release_review, paths, v2):
    db, gate, review = release_review
    tid = review("full")
    if v2:
        release.enable(paths)
    assert gate()["review_task_id"] == tid
    phase2._query("UPDATE tasks SET result_json=json_set(result_json,'$.observed.review_independence','degraded') "
                  "WHERE task_id=?", (tid,))
    evidence = integrator.collect_release_gate_evidence(db.get_run("release"), paths.runs_dir / "release", db)
    assert evidence["review_task_id"] is None and not evidence["delivered_review_families"]


@pytest.mark.parametrize("native", [True, False])
@pytest.mark.parametrize("case", ["stale", "mismatch"])
def test_report_rechecks_live_authors_and_observed_family(env_repo, monkeypatch, native, case):
    run = phase2.RUN
    writer = phase2._land_write(env_repo, key="impl", risk="medium", write_scope=["pkg/amount.py"])
    agent = "native:research" if native else "reader-ds"
    prep = json.loads(mcp.oh_bros_prepare(run, "review", str(env_repo), "Review", role="verify_review",
                                          agent=agent, review_target="integration"))
    assert prep["ok"], prep
    tid = prep["task_id"]
    row = phase2._db().get_task(tid)
    assert "openai" in json.loads(row["brief_json"])["exclude_families"]
    if case == "stale":
        phase2._query("UPDATE tasks SET author_families_json=? WHERE task_id=?", (json.dumps([row["family"]]), writer))
    else:
        module, name = (mcp, "ObservedReport") if native else (runner, "_observed")
        build = getattr(module, name)
        monkeypatch.setattr(module, name, lambda **kw: build(**dict(kw, family="anthropic")))
    if native:
        reply = json.loads(mcp.oh_bros_report_submit(
            run, tid, "## Status\ndone\n## Summary\nInspected pkg/amount.py:1.\nVerdict: pass",
            lease_token=prep["lease_token"],
        ))
        assert reply["ok"], reply
    else:
        assert runner.execute_task(tid).state == "succeeded"
    observed = json.loads(phase2._db().get_task(tid)["result_json"])["observed"]
    assert observed["review_independence"] == "degraded"


@pytest.mark.parametrize("change", [{"review_independence": "degraded"}, {"family": "anthropic"}])
def test_dispatcher_rechecks_live_and_pinned_review(paths, tmp_path, monkeypatch, change):
    db = phase2._db()
    row = dict(item_id="item", dispatch_gen=1, isolation_path=str(tmp_path), base_fingerprint="base")
    task = dict(task_id="review", role="verify_review", attempt=1, state="succeeded", agent_id="cli",
                family="openai", brief_json='{"access":"read_only"}', created_at="1", integrated=False)
    runs = [dict(run_id="run", tasks=[task], applied_state="applied")]
    monkeypatch.setattr(dispatcher, "compute_live_workspace_diff_sha256", lambda *a, **kw: "diff")
    monkeypatch.setattr(dispatcher, "isolation_fingerprint", lambda row: "head")
    monkeypatch.setattr(dispatcher, "_git", lambda *a: b"a.py")
    for update in (change, {}, change):
        obs = dict(family="openai", review_target="workspace_diff", review_verdict="pass", diff_sha256="diff")
        task["result_json"] = json.dumps({"observed": obs | update})
        assert bool(dispatcher._workspace_review(db, row, runs, "head")) == (not update)
