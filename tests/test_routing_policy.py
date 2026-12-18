"""Routing preferences and their MCP/doctor surfaces, using only local test data."""

import json
from pathlib import Path

import pytest

from oh_bros import cli, mcp_server
from oh_bros.adapters.deepseek_harness import inspect_dsh_all_model_options
from oh_bros.contracts import AgentRecord, CredentialStatus, ExecutorKind, ModeProbeResult, TaskBrief
from oh_bros.discovery.engine import DiscoveryEngine, summarize_models_by_tier
from oh_bros.paths import save_yaml_file
from oh_bros.routing.policy import RoutingPolicyError, load_routing_policy, load_routing_policy_safe, resolve_effort_for_option
from oh_bros.routing.router import Router
from oh_bros.setup_cmd import run_doctor
from oh_bros.storage.artifacts import MCP_MAX_BYTES
from oh_bros.storage.sqlite_ledger import Ledger
from test_tier_routing_and_concurrency import _agent, _torture_roster, _tri_agent, oh_env as oh_env


def configure(paths, **routing):
    save_yaml_file(paths.config_dir / "preferences.yaml", {"routing": routing})


def route(paths, agents, **brief):
    return Router(Ledger(paths.db_path), paths=paths).route(TaskBrief(goal="evaluate routing", **brief), agents)


@pytest.mark.parametrize(("routing", "tier", "effort"), [
    ({"preset": "default"}, "fast", None), ({"preset": "no_fast"}, "workhorse", None),
    ({"preset": "flagship"}, "flagship", "high"),
    ({"preset": "flagship", "min_tier": "fast", "min_effort": "low"}, "fast", "low"),
])
def test_presets_and_explicit_precedence(oh_env, routing, tier, effort):
    configure(oh_env, **routing)
    policy, preferences = load_routing_policy(oh_env)
    assert preferences["routing"] == routing
    assert (policy.min_tier, policy.min_effort) == (tier, effort)


def test_empty_routing_section(oh_env):
    (oh_env.config_dir / "preferences.yaml").write_text("routing:\n", encoding="utf-8")
    assert load_routing_policy(oh_env)[0].is_default()


@pytest.mark.parametrize(("content", "hint"), [
    ("routing: [", "expected"), ("routing: {min_tier: fast, min_tier: flagship}", "duplicate YAML key"),
    ("routing: {minimum: high}", "routing.minimum"), ("routing: {min_tier: high}", "min_effort: high"),
])
def test_invalid_policy_inspectable_but_dispatch_fails_closed(oh_env, monkeypatch, content, hint):
    (oh_env.config_dir / "preferences.yaml").write_text(content, encoding="utf-8")
    with pytest.raises(RoutingPolicyError, match=hint):
        load_routing_policy(oh_env)
    _, _, error = load_routing_policy_safe(oh_env)
    assert hint in error and route(oh_env, [_tri_agent()]).selected_agent is None
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kwargs: _torture_roster())
    roster = json.loads(mcp_server.oh_bros_discover())
    assert roster["ok"] and roster["policy"] == {"err": error[:120]}
    assert json.loads(Path(roster["roster_ref"]).read_text(encoding="utf-8"))["routing_policy_error"] == error
    response = json.loads(mcp_server.oh_bros_prepare(
        run_id="invalid", request_id="review", project_root=str(oh_env.data_dir), goal="review",
        role="verify_review", review_target="workspace_diff",
    ))
    assert response == {"ok": False, "error": error}
    assert Ledger(oh_env.db_path).get_run("invalid") is None


def test_role_floors_and_matrix_overrides(oh_env):
    agent = _tri_agent()
    agent.model_options[0].efforts = ["medium"]
    configure(oh_env, preset="no_fast", on_effort_floor_unmet="strict",
              per_role={"design": {"min_tier": "flagship", "min_effort": "medium"}})
    design = route(oh_env, [agent], role="design")
    explore = route(oh_env, [agent], role="explore", risk="low")
    assert (design.selected_tier, design.selected_effort) == ("flagship", "medium")
    assert (explore.selected_tier, explore.selected_effort) == ("workhorse", "medium")
    configure(oh_env, role_risk_tier_matrix={"design": {"low": "fast"}}, tier_effort_map={"fast": "low"},
              effort_ladder={"design": {"low": "high"}})
    design = route(oh_env, [agent], role="design", risk="low")
    assert (design.selected_tier, design.selected_effort) == ("fast", "high")
    configure(oh_env, role_risk_tier_matrix={"implement": {"medium": "workhorse"}},
              tier_effort_map={"workhorse": "medium"}, effort_ladder={"implement": {"medium": "low"}})
    assert route(oh_env, [agent]).selected_effort == "medium"


@pytest.mark.parametrize("executor", [ExecutorKind.CLI, ExecutorKind.NATIVE])
@pytest.mark.parametrize("efforts,requested", [(["low", "high"], "default"), ([], "high")])
def test_extra_round_uses_declared_efforts_even_with_low_defaults(oh_env, executor, efforts, requested):
    configure(oh_env, tier_effort_map={"flagship": "low"}, effort_ladder={"verify_review": {"medium": "low"}})
    reviewer = _tri_agent()
    reviewer.executor = executor
    reviewer.efforts = []
    reviewer.model_options[0].efforts = efforts
    decision = route(oh_env, [reviewer], role="verify_review", risk="medium", access="read_only",
                     review_target="integration", override_reason="extra round", effort=requested)
    if efforts:
        assert (decision.selected_tier, decision.selected_effort) == ("flagship", "high")
    else:
        assert decision.selected_agent is None


@pytest.mark.parametrize("tier", [None, "workhorse"])
def test_extra_round_does_not_suggest_an_ineffective_downgrade(oh_env, tier):
    configure(oh_env, preset="flagship")
    reviewer = _tri_agent()
    reviewer.model_options = reviewer.model_options[1:]
    decision = route(oh_env, [reviewer], role="verify_review", access="read_only", tier=tier,
                     review_target="integration", override_reason="extra round")
    assert decision.selected_agent is None and "flagship" in decision.degraded_reason
    assert "override_reason" not in decision.degraded_reason
    assert "allow_tier_downgrade" not in decision.degraded_reason


@pytest.mark.parametrize("pattern", ["CLAUDE-OPUS-9-9", "*-OpUs-?-[0-9]"])
def test_denied_models_and_audited_pin(oh_env, pattern):
    agent = _tri_agent()
    configure(oh_env, denied_models=[pattern])
    model = agent.model_options[0].slug
    assert route(oh_env, [agent], model=model).selected_agent is None
    # R-IQ: the deliverable flagship floor now fails closed even when the only flagship is denied.
    # An explicit downgrade opt-in keeps the legacy workhorse fallback observable.
    assert route(oh_env, [agent], role="design", allow_tier_downgrade=True).selected_tier == "workhorse"
    decision = route(oh_env, [agent], model=model, override_reason="compare archived output")
    assert decision.selected_model == model and decision.policy_override
    assert "compare archived output" in decision.degraded_reason


@pytest.mark.parametrize(("action", "allow", "reason", "tier", "overridden"), [
    ("fail", True, "  ", None, False), ("fail", False, "incident", None, False),
    ("fail", True, "incident", "workhorse", True), ("fallback", True, None, "workhorse", False),
    ("fallback", False, None, None, False),
])
def test_tier_downgrade_policy(oh_env, action, allow, reason, tier, overridden):
    agent = _tri_agent()
    agent.model_options = agent.model_options[1:]
    configure(oh_env, preset="flagship", on_tier_floor_unmet=action)
    decision = route(oh_env, [agent], risk="high", allow_tier_downgrade=allow, override_reason=reason)
    assert (decision.selected_tier, decision.policy_override) == (tier, overridden)
    if action == "fallback":
        # Non-deliverable roles keep the legacy fallback; automatic deliverables fail closed unless
        # the caller explicitly opts into a tier downgrade.
        assert route(oh_env, [agent], role="explore", risk="medium").selected_tier == "workhorse"
        assert route(oh_env, [agent], role="implement", risk="medium").selected_agent is None
        downgraded = route(oh_env, [agent], role="implement", risk="medium", allow_tier_downgrade=True)
        assert downgraded.selected_tier == "workhorse"


@pytest.mark.parametrize(("preset", "requested", "available", "action", "reason", "selected", "overridden"), [
    ("flagship", "fast", ["flagship", "workhorse", "fast"], "fail", "replay", "fast", True),
    ("flagship", "fast", ["fast"], "fail", "replay", "fast", True),
    ("flagship", None, ["workhorse"], "fallback", None, "workhorse", False),
    ("no_fast", "workhorse", ["flagship", "workhorse"], "fail", None, "workhorse", False),
    ("flagship", "fast", ["flagship"], "fail", "replay", "flagship", False),
])
def test_agent_pin_respects_requested_tier_and_actual_override(
    oh_env, preset, requested, available, action, reason, selected, overridden,
):
    agent = _tri_agent("codex")
    agent.model_options = [option for option in agent.model_options if option.tier in available]
    for option in agent.model_options:
        option.efforts = ["high"]
    configure(oh_env, preset=preset, on_tier_floor_unmet=action)
    decision = route(oh_env, [agent], agent="codex", tier=requested, effort="low" if reason else None,
                     override_reason=reason)
    assert (decision.selected_tier, decision.selected_effort, decision.policy_override) == (selected, "high", overridden)
    notes = decision.degraded_reason or ""
    assert ("Policy override_reason:" in notes) == overridden
    assert (f"Selected {selected} below min_tier" in notes) == (preset == "flagship" and selected != "flagship")


def test_unspecified_and_unknown_effort(oh_env):
    for target in (None, "unknown"):
        assert resolve_effort_for_option(["low", "high", "none"], target, None) == ("high", True)
    configure(oh_env, min_effort="high")
    for reason in (None, "replay"):
        decision = route(oh_env, [_tri_agent()], effort="default", override_reason=reason)
        assert decision.selected_effort == "high" and not decision.policy_override
        unknown = route(oh_env, [_tri_agent()], effort="bogus", override_reason=reason)
        assert unknown.selected_agent is None and unknown.degraded_reason == "Unknown effort 'bogus'."
    replay = route(oh_env, [_tri_agent()], tier="flagship", effort="low", override_reason="replay")
    assert (replay.selected_tier, replay.selected_effort, replay.policy_override) == ("flagship", "low", True)


@pytest.mark.parametrize("providers", [
    {"copilot": {"modelOverrides": {"claude-opus": {}}}},
    [{"id": "copilot", "modelOverrides": {"claude-opus": {}}}],
])
def test_dsh_model_overrides_effort_ladder_and_floor(oh_env, tmp_path, providers):
    desktop = tmp_path / "dsh" / "profiles" / "desktop"
    desktop.mkdir(parents=True)
    (desktop / "cordis.patch.yml").write_text(
        json.dumps([{"id": "llm-pi-ai", "config": {"providers": providers}}]),
        encoding="utf-8",
    )
    catalog = inspect_dsh_all_model_options(env={"DSH_HOME": str(tmp_path / "dsh")})
    option = next(option for option in catalog if option.slug == "claude-opus")
    assert (option.provider_channel, option.family) == ("copilot:default", "anthropic")
    harness = _agent("deepseek-harness", "anthropic", [option])
    configure(oh_env, min_effort="xhigh")
    # Explore is non-deliverable, so this case isolates the explicit effort floor from R-IQ's
    # deliverable flagship tier floor.
    assert route(oh_env, [harness], role="explore", risk="low").selected_effort == "max"
    option = harness.model_options[0]
    option.efforts = ["low", "medium"]
    result = route(oh_env, [harness], role="explore", risk="low")
    assert result.selected_effort == "medium" and "Clamped effort" in result.degraded_reason
    configure(oh_env, min_effort="xhigh", on_effort_floor_unmet="strict")
    assert "cannot meet min_effort" in route(oh_env, [harness], role="explore", risk="low").degraded_reason


@pytest.mark.parametrize(("native_policy", "agent_id", "role", "tier"), [
    ("exempt_specialized", "native:browser", "verify_ui", "workhorse"),
    ("exempt_specialized", "native:self", "implement", "flagship"),
    ("exempt_all", "native:browser", "verify_ui", "workhorse"),
    ("enforce", "native:browser", "verify_ui", None), ("enforce", "native:self", "implement", None),
])
def test_native_floors_and_metadata(oh_env, native_policy, agent_id, role, tier):
    agent = AgentRecord(agent_id=agent_id, display_name=agent_id, vendor="google", family="google",
                        executor="native", selected_binary="native", health="L3", efforts=["default"],
                        capabilities=["ui_verify", "code_read", "code_write"])
    configure(oh_env, preset="flagship", native_policy=native_policy, on_effort_floor_unmet="strict")
    decision = route(oh_env, [agent], role=role, access="write" if role == "implement" else "read_only", risk="high")
    assert decision.selected_tier == tier
    if tier:
        assert decision.selected_effort == "default"


def test_native_self_tier_exemption_requires_exempt_all(oh_env):
    agent = _agent("native:self", "google", [_tri_agent().model_options[1]], executor=ExecutorKind.NATIVE)
    configure(oh_env, preset="flagship", native_policy="exempt_specialized")
    assert route(oh_env, [agent], role="implement", access="write").selected_agent is None
    configure(oh_env, preset="flagship", native_policy="exempt_all")
    assert route(oh_env, [agent], role="implement", access="write").selected_tier == "workhorse"


def test_rejection_priority_and_flagship_hints(oh_env):
    agent = _tri_agent()
    agent.model_options[0].credential = CredentialStatus.UNKNOWN
    configure(oh_env, preset="flagship")
    decision = route(oh_env, [agent])
    assert list(decision.filtered_out.values()) == [
        "credential=unknown (channel requires verification)", "2 models below min_tier 'flagship'",
    ]
    assert "only on credential=unknown channels" in decision.degraded_reason
    agent.model_options.pop(0)
    assert "No flagship models in the catalog" in route(oh_env, [agent]).degraded_reason


def test_review_flagship_hint_and_doctor_exclude_implementer_family(oh_env, monkeypatch):
    native = _tri_agent("native:self", "google", "google:default")
    native.executor = ExecutorKind.NATIVE
    external = _tri_agent()
    external.model_options[0].credential = CredentialStatus.UNKNOWN
    records = [native, external]
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kwargs: records)
    configure(oh_env, preset="flagship")
    warning = "only on credential=unknown channels"
    decision = route(oh_env, records, role="verify_review", exclude_families=["Google"])
    assert decision.selected_agent is None and warning in decision.degraded_reason
    warnings = run_doctor(paths=oh_env)["policy_warnings"]
    assert any(message.startswith("verify_review:") and warning in message for message in warnings)
    external.model_options[0].credential = CredentialStatus.PRESENT
    assert not any(message.startswith("verify_review:") for message in run_doctor(paths=oh_env)["policy_warnings"])


def test_flagship_credential_hint_respects_harness_family_and_provider_filters(oh_env):
    channel = "openai:team"
    unknown_credential = _tri_agent("codex", "openai", channel)
    unknown_credential.model_options[0].credential = CredentialStatus.UNKNOWN
    records = [
        unknown_credential, _tri_agent("disabled", "openai", channel), _tri_agent("unidentified", "unknown", channel),
        _tri_agent("other-provider", "anthropic", "anthropic:team"), _tri_agent("other-channel", "openai", "openai:other"),
    ]
    save_yaml_file(oh_env.config_dir / "preferences.yaml", {"disabled_agents": ["disabled"], "routing": {"preset": "flagship"}})
    decision = route(oh_env, records, role="verify_review", exclude_families=["google"], provider="openai", provider_channel="team")
    assert decision.selected_agent is None and "only on credential=unknown channels" in decision.degraded_reason


def test_discover_family_index_skips_disabled_agents_and_unknown_channels(oh_env, monkeypatch):
    disabled = _tri_agent("disabled", "google", "google:default")
    enabled = _tri_agent()
    enabled.model_options[0].provider_channel = "anthropic:unverified"
    enabled.model_options[0].credential = CredentialStatus.UNKNOWN
    single = _agent("single", "anthropic", [enabled.model_options[0]])
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kwargs: [disabled, enabled, single])
    save_yaml_file(oh_env.config_dir / "preferences.yaml", {"disabled_agents": ["disabled"]})
    roster = json.loads(mcp_server.oh_bros_discover())
    assert roster["fam"] == {"anthropic": ["tri@anthropic:default"]}
    assert {agent["id"] for agent in roster["agents"]} == {"disabled", "tri", "single"}


def test_discover_policy_budget_and_family_index(oh_env, monkeypatch):
    records = _torture_roster()
    records[1].model_options[0].efforts = ["low"]
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kwargs: records)
    default = mcp_server.oh_bros_discover()
    configure(oh_env, preset="default")
    assert mcp_server.oh_bros_discover() == default and "policy" not in json.loads(default)
    configure(oh_env, preset="flagship", on_effort_floor_unmet="strict", denied_models=["deepseek-reasoner*"],
              per_role={"verify_ui": {"min_effort": "max"}})
    raw = mcp_server.oh_bros_discover()
    roster = json.loads(raw)
    assert len(raw.encode()) <= MCP_MAX_BYTES and roster["truncated"]
    assert len(roster["agents"]) == roster["count"] == len(records)
    assert roster["policy"] == {"min_tier": "flagship", "min_effort": "high"}
    assert roster["fam"] == {"google": ["native:research@google:default"], "openai": ["codex@openai:default"]}
    assert set(roster["agents"][1]["tiers"]) == {"workhorse", "flagship", "fast"}
    full = json.loads(Path(roster["roster_ref"]).read_text(encoding="utf-8"))
    assert full["routing_policy"] == load_routing_policy(oh_env)[0].model_dump(mode="json")
    assert "routing_policy_error" not in full


@pytest.mark.parametrize("policy", [{"min_tier": "flagship", "min_effort": "xhigh"}, {"err": "配置错误" * 30}])
def test_oversized_family_index_preserves_policy_and_roster_ref(policy):
    names = [f"worker-{index}-多模型" for index in range(180)]
    tiers = {"flagship": {"rep": "flagship-slug", "n": 12}}
    agents = [{"id": name, "health": "L3", "channels": {"mock:default": "ok"}, "tiers": tiers} for name in names]
    envelope = {
        "ok": True, "count": len(agents), "agents": agents, "policy": policy.copy(), "roster_ref": "full.json",
        "fam": {"example": [f"{name}@mock:default" for name in names]},
    }
    result = mcp_server._degrade_discover(envelope)
    assert mcp_server._json_bytes(result) <= MCP_MAX_BYTES and result["policy"] == policy
    assert result["count"] == len(names) and result["roster_ref"] == "full.json"
    assert all(agent["tiers"] == {"flagship": 12} for agent in result["agents"])
    assert result["fam"]["example"] == [f"{agent['id']}@mock:default" for agent in result["agents"]]


def test_prepare_override_and_reroute_after_role_floor_change(oh_env, monkeypatch, tmp_path):
    first = _tri_agent()
    second = _tri_agent("alternate", "second", "second:default")
    second.model_options[0].efforts = ["low"]
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kwargs: [first, second])
    base = dict(run_id="policy", project_root=str(tmp_path), goal="read")
    prepared = json.loads(mcp_server.oh_bros_prepare(**base, request_id="initial", tier="fast"))
    assert prepared["ok"] and prepared["tier"] == "fast" and "policy_override" not in prepared
    audited = json.loads(mcp_server.oh_bros_prepare(**base, request_id="replay", tier="fast", override_reason="replay"))
    reroute = dict(run_id="policy", task_id=prepared["task_id"], revision=prepared["revision"], decision="reroute")
    (oh_env.config_dir / "preferences.yaml").write_text("routing: [", encoding="utf-8")
    assert "Invalid routing preferences" in json.loads(mcp_server.oh_bros_decide(**reroute))["error"]
    assert not (oh_env.runs_dir / "policy" / "handoffs").exists()
    configure(oh_env, per_role={"implement": {"min_tier": "flagship", "min_effort": "medium"}})
    pinned = json.loads(mcp_server.oh_bros_decide(**reroute, reroute_agent="alternate"))
    assert not pinned["ok"] and "below min_tier" in pinned["error"]
    kept = json.loads(mcp_server.oh_bros_decide(**{**reroute, "task_id": audited["task_id"]}))
    assert kept["ok"] and kept["tier"] == "fast" and "replay" in kept["degraded"]
    moved = json.loads(mcp_server.oh_bros_decide(**reroute))
    assert moved["ok"] and moved["agent"] == "alternate" and moved["tier"] == "flagship"
    assert (moved["model"], moved["effort"]) == (second.model_options[0].slug, "low")
    assert "Clamped effort" in moved["degraded"]
    ledger = Ledger(oh_env.db_path)
    assert json.loads(ledger.get_task(prepared["task_id"])["brief_json"])["tier"] == "flagship"
    overridden = json.loads(mcp_server.oh_bros_prepare(**base, request_id="pin", model=first.model_options[-1].slug,
                                                       override_reason="replay past result"))
    assert overridden["ok"] and overridden["policy_override"] and "replay past result" in overridden["degraded"]
    assert json.loads(ledger.get_task(overridden["task_id"])["brief_json"])["override_reason"] == "replay past result"


@pytest.mark.parametrize(("tier", "effort", "floor", "reason", "expected_tier", "expected_effort"), [
    (None, "low", "high", "", "flagship", "high"),
    ("fast", "low", "high", "  replay  ", "fast", "low"),
    (None, "default", "low", "", "flagship", "high"),
])
def test_reroute_updates_stored_effort_and_override(
    oh_env, tmp_path, monkeypatch, tier, effort, floor, reason, expected_tier, expected_effort,
):
    agents = [_tri_agent(), _tri_agent("alternate", "second", "second:default")]
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kwargs: agents)
    initial = json.loads(mcp_server.oh_bros_prepare(
        run_id="reroute", request_id="read", project_root=str(tmp_path), goal="read", effort=effort, tier=tier,
    ))
    assert initial["ok"]
    configure(oh_env, per_role={"implement": {"min_tier": "flagship", "min_effort": floor}})
    result = json.loads(mcp_server.oh_bros_decide(
        run_id="reroute", task_id=initial["task_id"], revision=initial["revision"], decision="reroute", override_reason=reason,
    ))
    assert result["ok"] and (result["tier"], result["effort"]) == (expected_tier, expected_effort)
    assert result.get("policy_override") is (True if reason else None)
    stored = json.loads(Ledger(oh_env.db_path).get_task(initial["task_id"])["brief_json"])
    assert stored["effort"] == ("default" if effort == "default" else expected_effort)
    if reason:
        assert stored["override_reason"] == reason.strip() and stored["tier"] == tier


def test_doctor_reports_tiers_and_blocked_models(oh_env, monkeypatch, capsys):
    agent = _tri_agent()
    agent.models_by_tier = summarize_models_by_tier(agent.model_options)
    agent.model_options[0].credential = CredentialStatus.UNKNOWN
    inferred = _agent("inferred", "anthropic", [agent.model_options[1].model_copy(update={"tier_src": "inferred"})])
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kwargs: [agent, inferred])
    configure(oh_env, preset="flagship")
    report = run_doctor(paths=oh_env)
    assert report["agents"][0]["models_by_tier"] == agent.models_by_tier
    assert report["agents"][0]["efforts"] == agent.efforts
    cli._print_doctor_table(report)
    output = capsys.readouterr().out
    assert "workhorse=claude-sonnet-9-9[blocked]" in output
    assert report["routing_policy_error"] is None and report["routing_policy"]["preset"] == "flagship"
    assert report["routing_policy_compact"] == {"min_tier": "flagship", "min_effort": "high"}
    assert 'Routing policy:' in output and 'flagship=claude-opus-9-9[blocked]' not in output
    warnings = "\n".join(report["policy_warnings"])
    for hint in ("verify_ui", "credential=unknown", "oh-bros doctor --probe", "model_tiers:"):
        assert hint in warnings and hint in output
    save_yaml_file(oh_env.config_dir / "preferences.yaml", {
        "routing": {"preset": "flagship"}, "disabled_agents": ["tri", "inferred"],
    })
    assert not any(warning.startswith(("tri:", "inferred:")) for warning in run_doctor(paths=oh_env)["policy_warnings"])
    configure(oh_env, min_tier="high")
    report = run_doctor(paths=oh_env)
    cli._print_doctor_table(report)
    assert f"Config Error: {report['routing_policy_error']}" in capsys.readouterr().out


def test_doctor_role_access_and_native_exemptions(oh_env, monkeypatch, capsys):
    browser = _agent("native:browser", "google", [_tri_agent().model_options[1]],
                     executor=ExecutorKind.NATIVE, caps=("ui_verify",))
    browser.models_by_tier = summarize_models_by_tier(browser.model_options)
    reader = _tri_agent()
    reader.capabilities = ["code_read"]
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kwargs: [reader, browser])
    configure(oh_env, preset="flagship")
    report = run_doctor(paths=oh_env)
    assert [warning.split(":")[0] for warning in report["policy_warnings"]] == ["implement"]
    cli._print_doctor_table(report)
    assert "tiers: workhorse=claude-sonnet-9-9\n" in capsys.readouterr().out


def test_sandbox_probe_remediation_uses_configured_directory(oh_env, tmp_path, monkeypatch):
    engine = DiscoveryEngine(Ledger(oh_env.db_path), paths=oh_env)
    monkeypatch.setattr(engine, "_exec_probe", lambda **kwargs: ModeProbeResult(
        mode=kwargs["mode"], passed=False, shell_passed=False, llm_passed=True,
    ))
    record = _tri_agent("codex")
    engine._run_l3_probes(record, cwd=tmp_path)
    assert str(oh_env.config_dir / "machine.yaml") in record.mode_probes["write"].remediation
