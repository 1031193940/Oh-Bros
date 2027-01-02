"""Regression tests for family attribution across review and reroute boundaries."""

import json

import pytest

from oh_bros.contracts import TaskBrief
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.quality.independence import collect_target_author_families
from oh_bros.routing.router import RouteDecision, Router
from oh_bros.storage.sqlite_ledger import extract_task_author_families
from oh_bros.task_ops import decide_task_operation
from test_m3_mcp_convergence_delta_spec import _agent, _db, _prepare_row, paths as paths
from test_m4_state_machine_ledger_spec import RUN, _commit, _observed, _task
from test_v017_review_findings_autoclose_spec import _AutocloseHarness, _set_review_plan_v2


def test_gateway_exclusion_applies_to_filter_flagship_hint_waiver_and_stamp(paths):
    router = Router(_db(), paths=paths)
    gateway = _agent("gateway", "anthropic")
    gateway.family = "openai"
    review = TaskBrief(goal="review", role="verify_review", tier="flagship", risk="low",
                       exclude_families=["openai", "google"])
    denied = router.route(review, [gateway])
    assert denied.selected_agent is None
    assert any("excluded family 'openai'" in reason for reason in denied.filtered_out.values())
    assert "No flagship models in the catalog." in denied.degraded_reason

    waived = review.model_copy(update={"safety_override_reason": "last available reviewer"})
    fallback = router.route(waived, [gateway])
    assert fallback.selected_agent == gateway and fallback.selected_family == "anthropic"
    assert fallback.review_independence == "degraded"
    outside = _agent("outside", "moonshot")
    preferred = router.route(waived, [gateway, outside])
    assert preferred.selected_agent == outside and preferred.review_independence == "independent"
    assert gateway.agent_id not in preferred.alternatives


def test_proxy_with_unknown_agent_family_and_no_authors_still_routes(paths):
    proxy = _agent("custom-proxy", "openai")
    proxy.family = "unknown"
    review = TaskBrief(goal="review", role="verify_review", exclude_families=[])
    result = Router(_db(), paths=paths).route(review, [proxy])
    assert result.selected_agent == proxy and result.selected_family == "openai"
    assert result.review_independence == "independent"


def test_only_noncritical_safety_waiver_permits_author(paths):
    router = Router(_db(), paths=paths)
    agents = [_agent("reviewer", "openai")]
    brief = TaskBrief(goal="review", role="verify_review", risk="low", exclude_families=[" OpenAI "],
                      override_reason="retry")
    assert router.route(brief, agents).selected_agent is None
    brief = brief.model_copy(update={"override_reason": None, "safety_override_reason": "no alternatives"})
    result = router.route(brief, agents)
    assert result.selected_agent and result.review_independence == "degraded"
    assert router.route(brief.model_copy(update={"risk": "critical"}), agents).selected_agent is None


@pytest.mark.parametrize(("families", "selected", "independence"), [
    (["openai", "anthropic"], "anthropic", "independent"),
    (["openai"], "openai", "degraded"),
])
def test_safety_waiver_reports_selected_reviewer_independence(paths, families, selected, independence):
    brief = TaskBrief(goal="review", role="verify_review", risk="low", exclude_families=["openai"],
                      safety_override_reason="allow fallback")
    result = Router(_db(), paths=paths).route(brief, [_agent(family, family) for family in families])
    assert result.selected_family == selected
    assert result.review_independence == independence


def test_explicit_reroute_rechecks_live_author_even_if_router_ignores_exclusions(paths, tmp_path, monkeypatch):
    ledger = _db()
    writer = _prepare_row(ledger, RUN, tmp_path, "writer", TaskBrief(goal="edit", access="write"))
    brief = TaskBrief(goal="review", role="verify_review", review_target=writer["task_id"])
    review = _prepare_row(ledger, RUN, tmp_path, "review", brief, agent_id="old", family="google")
    aid = "pinned"
    agents = [_agent(aid, "openai")]
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *a, **kw: agents)

    def route(self, brief, agents):
        assert brief.agent == aid and brief.exclude_families == ["openai"]
        return RouteDecision(agents[0], "openai", "high")

    monkeypatch.setattr(Router, "route", route)
    reply = json.loads(decide_task_operation(RUN, review["task_id"], review["revision"], "reroute", reroute_agent=aid))
    assert not reply["ok"] and reply["exclude_families"] == ["openai"]
    assert _task(ledger, review["task_id"])["revision"] == review["revision"]


def test_clean_base_writer_round_trip_and_single_family_fallback(paths, tmp_path, monkeypatch):
    agents = [_agent("writer-a", "openai"), _agent("writer-b", "google")]
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *a, **kw: agents)
    ledger = _db()
    brief = TaskBrief(goal="edit", role="implement", access="write", write_scope=["x.py"], exclude_families=["third"])
    tid = _prepare_row(ledger, RUN, tmp_path, "edit", brief)["task_id"]
    for expected in ("google", "openai", "openai"):
        row = _task(ledger, tid)
        obs = _observed(row["agent_id"], author_families=["prior"]).model_copy(update={"family": row["family"]})
        _commit(ledger, tid, observed=obs)
        current = _task(ledger, tid)
        assert "prior" in extract_task_author_families(current)
        reply = json.loads(decide_task_operation(RUN, tid, current["revision"], "reroute"))
        assert reply["ok"], reply
        updated = _task(ledger, tid)
        assert TaskBrief.model_validate_json(updated["brief_json"]).exclude_families == ["third"]
        assert updated["family"] == expected and extract_task_author_families(updated) == [expected]
        if expected == "openai":
            agents[:] = agents[:1]
    assert reply["diversity_warning"]


@pytest.mark.parametrize(("family", "independence"), [("google", "degraded"), ("deepseek", "independent")])
def test_ineligible_pass_cannot_autoclose(tmp_path, paths, monkeypatch, family, independence):
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, "review-core")
    h.seed_round1_findings_and_advance_to_state2()
    commit = h.ledger.commit_attempt_result

    def submit(result, slot_id):
        result.observed.review_independence = independence
        return commit(result=result, slot_id=slot_id)

    monkeypatch.setattr(h.ledger, "commit_attempt_result", submit)
    h.commit_review(obs_family=family)
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "open"


def test_target_scope_and_stale_attempt():
    task = dict(task_id="x", access="write", family=" A ", attempt=2, competing_group="g",
                result_json=json.dumps({"attempt": 1, "observed": {"family": "old"}}))
    native = dict(task, task_id="y", agent_id="native:self", family="b", competing_group=None)
    assert collect_target_author_families([task, native], target="workspace_diff", host_native_family="C") == {"b", "c"}
    assert collect_target_author_families([task, native], target="competing_group:g") == {"a"}
    task["brief_json"] = '{"handoff_mode":"carry_diff"}'
    assert collect_target_author_families([task], target="integration", merged_log_ids=["x"]) == {"a", "old"}
