"""Wave 1A routing costs, risk ceilings and cross-family delivery requirements."""

import pytest

from oh_bros.contracts import CredentialStatus, RiskLevel
from oh_bros.discovery.engine import load_priors
from oh_bros.routing.ratchet import check_delivery_gate, evaluate_diff_ast_ratchet, evaluate_runtime_ratchet
from oh_bros.routing.triage import triage_task_brief
from test_routing_policy import configure, route
from test_tier_routing_and_concurrency import _tri_agent, oh_env as oh_env
from test_v05_phase2_risk_review_spec import brief, diff, observed


def test_builtin_effort_targets():
    priors = load_priors()
    assert priors["tier_effort_map"] == {"fast": "low", "workhorse": "medium", "flagship": "high"}
    ladder = priors["effort_ladder"]
    assert ladder["explore"] == dict(low="medium", medium="medium", high="high", critical="xhigh")
    for role in ("design", "implement", "verify_review"):
        assert ladder[role] == dict(low="high", medium="high", high="high", critical="xhigh")
    assert ladder["verify_ui"] == dict.fromkeys(RiskLevel, "default")


@pytest.mark.parametrize("preset,expected", [
    ("default", ("workhorse", "medium")), ("no_fast", ("workhorse", "medium")),
    ("flagship", ("flagship", "high")),
])
def test_agent_pin_uses_role_target_and_policy_floor(oh_env, preset, expected):
    configure(oh_env, preset=preset)
    agent = _tri_agent()
    decision = route(oh_env, [agent], agent=agent.agent_id, role="explore", risk="low", access="read_only")
    assert (decision.selected_tier, decision.selected_effort) == expected


@pytest.mark.parametrize("credential", [CredentialStatus.VERIFIED, CredentialStatus.PRESENT])
def test_agent_pin_prefers_known_credentials_and_honors_explicit_pins(oh_env, credential):
    configure(oh_env, preset="no_fast")
    agent = _tri_agent()
    flagship, workhorse, _ = agent.model_options
    flagship.credential = CredentialStatus.UNKNOWN
    workhorse.credential = credential
    request = dict(agent=agent.agent_id, role="explore", risk="high")
    assert route(oh_env, [agent], **request).selected_model == workhorse.slug
    assert route(oh_env, [agent], tier="flagship", **request).selected_model == flagship.slug
    assert route(oh_env, [agent], model=flagship.slug, **request).selected_model == flagship.slug
    # The credential preference cannot bypass the critical tier or effort floors.
    request.update(risk="critical", allow_tier_downgrade=True, override_reason="latency")
    assert route(oh_env, [agent], **request).selected_agent is None
    flagship.efforts.append("xhigh")
    critical = route(oh_env, [agent], **request)
    assert (critical.selected_model, critical.selected_effort) == (flagship.slug, "xhigh")


@pytest.mark.parametrize("risk", list(RiskLevel))
def test_read_only_triage_preserves_caller_risk(risk):
    request = brief(access="read_only", risk=risk, goal="Inspect schema and mutex",
                    files=["auth.py", "pkg/**"], allow_dependency_changes=True)
    result = triage_task_brief(request)
    assert result.risk_static == result.caller_risk == risk
    assert not result.signals
    destructive = triage_task_brief(request.model_copy(update={"goal": "Drop table"}))
    assert [s.signal_id for s in destructive.signals] == ["S7"]
    assert destructive.requires_needs_decision


@pytest.mark.parametrize("text,triggers", [
    ("document the contract", False), ("document contracts", False), ("public API", True),
    ("API schema", True), ("schema", True), ("migrations", True), ("protocol", True),
])
def test_write_contract_keywords(text, triggers):
    result = triage_task_brief(brief(goal=text))
    assert ("S2" in [s.signal_id for s in result.signals]) == triggers


@pytest.mark.parametrize("risk", list(RiskLevel))
def test_stacked_runtime_signals_stop_at_high(risk):
    report = observed(scope_violations=["extra"], diff_files=list("abcdefgh"),
                      added_lines=11, newly_failed_cases=["case"])
    result = evaluate_runtime_ratchet(current_risk=risk, brief=brief(max_changed_lines=10),
                                      observed=report, inner_heal_rounds=2)
    assert result.matched_triggers == ["T1", "T2", "T3", "T4", "T5"]
    assert result.risk_after == (RiskLevel.CRITICAL if risk == RiskLevel.CRITICAL else RiskLevel.HIGH)
    assert all(event.new_risk != "critical" for event in result.events)


@pytest.mark.parametrize("field,value", [("head_moved", True), ("reparse_violations", ["dir"]),
                                          ("test_tampering_detected", True)])
def test_security_signals_can_raise_high_to_critical(field, value):
    result = evaluate_runtime_ratchet(current_risk=RiskLevel.HIGH, brief=brief(), observed=observed(**{field: value}))
    assert result.risk_after == RiskLevel.CRITICAL


@pytest.mark.parametrize("before,after,breaking", [
    ("", "def price():\n    pass", False),
    ("class Item:\n    pass", "class Item:\n    def price(self):\n        pass", False),
    ("", "def price(\n    amount,\n):\n    pass", False),
    ("class Item:\n    pass", "class Item:\n    @property\n    def price(self): pass", False),
    ("class Item:\n    pass", "class Item:\n    @abstractmethod\n    def price(self): pass", True),
    ("class Item:\n    def price(self): pass", "class Item:\n    @property\n    def price(self): pass", True),
    ("def price():\n    pass", "", True),
    ("class Item:\n    def price(self): pass", "class Item:\n    pass", True),
    ("def price(amount): pass", "def price(amount, tax): pass", True),
    ("__all__ = []", "__all__ = ['price']", True),
])
def test_a1_detects_breaking_changes_and_exports(tmp_path, before, after, breaking):
    (tmp_path / "item.py").write_text(after, encoding="utf-8")
    for root in (None, tmp_path):
        result = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=diff(before, after, "item.py"),
                                           project_root=root)
        assert ("A1" in result.matched_triggers) == breaking


@pytest.mark.parametrize("risk", list(RiskLevel))
def test_delivery_requires_distinct_passing_review_families(risk):
    for families in (["author"], ["reviewer"], ["reviewer", "reviewer"], ["reviewer", "other"]):
        gate = check_delivery_gate(risk_effective_final=risk, delivered_review_families=families,
                                   primary_author_families=["author"], review_verdicts=["pass"] * len(families),
                                   safety_override_reason="deadline")
        required = 2 if risk == RiskLevel.CRITICAL else 1
        assert gate.required_review_families == required
        assert gate.allowed == (len(set(families) - {"author"}) >= required)
