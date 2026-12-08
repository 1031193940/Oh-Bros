"""Independent executable specification for docs/dev/v0.5-speed-contracts.md §3."""

import json
import math
import os
import sys
from difflib import unified_diff
from pathlib import Path
from time import perf_counter

import pytest
from pydantic import ValidationError

from oh_bros.contracts import AgentRecord, ModelOption, ObservedReport, RiskLevel, TaskBrief

RISKS = list(RiskLevel)
AC = {"id": "check", "text": "Check the result", "check": "echo ok"}
RUN = "phase2"
SOURCE = "pkg/amount.py"


def brief(**fields):
    return TaskBrief(**({"goal": "Adjust a label", "risk": "low", "access": "write",
                         "write_scope": [SOURCE], "acceptance_criteria": [AC]} | fields))


def observed(**fields):
    return ObservedReport(agent_id="codex", family="openai", cwd=".", exit_code=0, duration_s=1, **fields)


def agent(agent_id, family, tiers=("flagship",), efforts=("low", "medium", "high", "xhigh"), health="L3"):
    options = [ModelOption(slug=f"{family}-{tier}", family=family, provider=family, tier=tier,
                           tier_src="explicit", credential="verified", efforts=list(efforts)) for tier in tiers]
    return AgentRecord(agent_id=agent_id, display_name=agent_id, family=family, vendor=family,
                       selected_binary=sys.executable, health=health, auth_state="verified",
                       capabilities=["code_read", "code_write", "ui_verify", "shell"],
                       model_options=options, default_model=options[0].slug, efforts=list(efforts))


@pytest.fixture
def db():
    from oh_bros.paths import ensure_dirs, resolve_paths
    from oh_bros.storage.sqlite_ledger import Ledger

    paths = resolve_paths()
    ensure_dirs(paths)
    return Ledger(paths.db_path)


@pytest.mark.parametrize("risk", RISKS)
@pytest.mark.parametrize("role", ["design", "implement", "verify_review", "explore", "verify_ui"])
def test_default_priors_and_live_route(db, role, risk):
    from oh_bros.discovery.engine import load_priors
    from oh_bros.routing.router import Router

    deliverable = role in {"design", "implement", "verify_review"}
    tier = "flagship" if deliverable or risk in {"high", "critical"} else "workhorse"
    ladder = (["high", "high", "xhigh", "xhigh"] if deliverable else
              ["default"] * 4 if role == "verify_ui" else ["medium", "medium", "high", "xhigh"])
    effort = ladder[RISKS.index(risk)]
    priors = load_priors()
    assert priors["role_risk_tier_matrix"][role][risk] == tier
    assert priors["effort_ladder"][role][risk] == effort
    route = Router(db).route(brief(role=role, risk=risk, access="read_only"),
                             [agent("codex", "openai", ("workhorse", "flagship"))])
    assert route.selected_tier == tier, route
    if deliverable or risk == "critical":
        assert route.selected_effort in ({"xhigh"} if risk == "critical" or effort == "xhigh" else {"high", "xhigh"})


@pytest.mark.parametrize("tiers,efforts,allowed", [
    (("workhorse", "flagship"), ("medium", "high", "xhigh"), True),
    (("workhorse",), ("xhigh",), False), (("flagship",), ("medium", "high"), False),
])
def test_critical_floor_survives_overrides(db, tiers, efforts, allowed):
    from oh_bros.paths import resolve_paths, save_yaml_file
    from oh_bros.routing.router import Router

    save_yaml_file(resolve_paths().config_dir / "preferences.yaml", {"routing": {
        "role_risk_tier_matrix": {"implement": {"critical": "workhorse"}},
        "effort_ladder": {"implement": {"critical": "medium"}},
        "on_tier_floor_unmet": "fallback", "on_effort_floor_unmet": "strict"}})
    request = brief(risk="critical", allow_tier_downgrade=True, override_reason="latency")
    route = Router(db).route(request, [agent("codex", "openai", tiers, efforts)])
    assert (route.selected_agent is not None) is allowed, route
    if allowed:
        assert (route.selected_tier, route.selected_effort) == ("flagship", "xhigh")


def test_policy_lane_values():
    from oh_bros.routing.policy import RoutingPolicy

    assert RoutingPolicy().min_lane is None
    for lane in ("fast", "standard", "deep"):
        assert RoutingPolicy(min_lane=lane).min_lane == lane
    with pytest.raises(ValidationError):
        RoutingPolicy(min_lane="express")


@pytest.mark.parametrize("risk,scope,checks,floor,lane", [
    ("low", ["a", "b", "c"], True, None, "fast"), ("low", ["a"], False, None, "standard"),
    ("low", list("abcd"), True, None, "standard"), ("low", ["pkg/**"], True, None, "standard"),
    ("medium", ["a"], True, "fast", "standard"), ("high", ["a"], True, "fast", "deep"),
    ("critical", ["a"], True, None, "deep"), ("low", ["a"], True, "standard", "standard"),
    ("medium", ["a"], True, "deep", "deep"),
])
def test_lane_resources_and_decoupled_iq(risk, scope, checks, floor, lane):
    from oh_bros.routing.lanes import LanePlan, ProcessLane, select_lane

    plan = select_lane(risk_effective=RiskLevel(risk), brief=brief(write_scope=scope), has_checks=checks, min_lane=floor)
    assert isinstance(plan, LanePlan) and plan.lane is ProcessLane(lane) and plan.risk_effective == risk
    expected = {"fast": (1, 1, False, 0), "standard": (1, 1, True, 2), "deep": (2, 2, False, 3)}
    assert (plan.min_review_families, plan.blocking_review_families,
            plan.hedged_second_family, plan.allow_explore_fanout) == expected[lane]
    assert plan.require_full_verify_before_apply and plan.require_cross_family_review
    assert plan.iq_floor["tier"] == "flagship"
    assert plan.iq_floor["effort"] in ({"xhigh"} if risk == "critical" else {"high", "xhigh"})
    if lane == "fast":
        assert plan.friction_removed
        assert all(f.activity.strip() and f.subsumed_by.strip() and f.proof.strip() for f in plan.friction_removed)


def triage_field(signal, risk, fields, **kwargs):
    from oh_bros.routing.triage import triage_task_brief

    result = triage_task_brief(brief(**fields), **kwargs)
    assert result.caller_risk == "low" and result.risk_static == risk
    assert any(s.signal_id == signal and s.risk == risk and s.reason.strip() for s in result.signals)
    return result


@pytest.mark.parametrize("field", ["write_scope", "files"])
@pytest.mark.parametrize("name", [
    "pkg/authn.py", "pkg/crypto.py", "pkg/token_secret.py", "pkg/permissions.py", "hooks.py", "sandbox.py",
    "policy.py", "router.py", "integrator.py", "verifier.py", "ledger.py", "migrations/001.sql", "pkg/contracts.py",
    ".oh-bros.yaml", "pyproject.toml", "uv.lock", "package-lock.json", "pnpm-lock.yaml", "yarn.lock", "Cargo.lock",
    "go.sum", "poetry.lock",
])
def test_sensitive_paths_override_low(field, name):
    triage_field("S1", "high", {field: [name]})


@pytest.mark.parametrize("signal,risk,fields", [
    ("S2", "high", {"allow_dependency_changes": True}), ("S2", "high", {"background": "Change the public API schema"}),
    ("S3", "medium", {"extra_instructions": "Use a mutex"}), ("S3", "medium", {"background": "避免死锁"}),
    ("S3", "high", {"goal": "Fix a race", "write_scope": ["auth.py"]}),
    ("S3", "high", {"goal": "Fix a race", "allow_dependency_changes": True}),
    ("S4", "medium", {"write_scope": [f"pkg/f{i}.py" for i in range(5)]}),
    ("S4", "high", {"write_scope": [f"pkg/f{i}.py" for i in range(8)]}),
    ("S4", "medium", {"write_scope": ["pkg/**"]}), ("S4", "medium", {"write_scope": ["one/a.py", "two/b.py"]}),
    ("S4", "high", {"write_scope": ["one/a.py", "two/b.py", "three/c.py"]}),
    ("S5", "medium", {"acceptance_criteria": []}), ("S7", "high", {"goal": "Drop tables and disable auth checks"}),
])
def test_static_signals(signal, risk, fields):
    result = triage_field(signal, risk, fields)
    if signal == "S7":
        assert result.requires_needs_decision and any(s.requires_needs_decision for s in result.signals if s.signal_id == signal)


@pytest.mark.parametrize("risk", RISKS)
def test_clean_input_preserves_caller_floor(tmp_path, risk):
    from oh_bros.routing.triage import triage_task_brief

    put(tmp_path, SOURCE, "amount = 0\n")
    result = triage_task_brief(brief(risk=risk), project_root=tmp_path)
    assert result.caller_risk == result.risk_static == risk and not result.uncertain


def test_new_module_and_uncomputable_path(tmp_path):
    from oh_bros.routing.triage import triage_task_brief

    triage_field("S6", "medium", {}, project_root=tmp_path)
    covered = triage_task_brief(brief(frozen_paths=["tests/test_amount.py"]), project_root=tmp_path)
    assert "S6" not in {s.signal_id for s in covered.signals}
    uncertain = triage_task_brief(brief(write_scope=["pkg/\x00.py"]), project_root=tmp_path)
    assert uncertain.uncertain and RISKS.index(uncertain.risk_static) >= RISKS.index(RiskLevel.MEDIUM)


@pytest.mark.parametrize("key,paths,missing", [
    ("frozen_checks", None, False), ("path_gates", ["pkg/**"], False), ("path_gates", ["other/**"], True),
])
def test_missing_checks_uses_effective_contract(key, paths, missing):
    from oh_bros.routing.triage import triage_task_brief
    from oh_bros.workspace.project_contract import ProjectContract

    check = {"id": "locked", "cmd": "echo ok"}
    if paths:
        check["paths"] = paths
    contract = ProjectContract(verification={key: [check]})
    result = triage_task_brief(brief(acceptance_criteria=[]), contract=contract)
    assert ("S5" in {s.signal_id for s in result.signals}) is missing


@pytest.mark.parametrize("trigger,fields,kwargs,risk", [
    ("T1", {"scope_violations": ["x"]}, {}, "medium"), ("T1", {"reverted_violations": ["x"]}, {}, "medium"),
    ("T2", {"diff_files": ["a"], "untracked_files": ["b", "c"]}, {}, "medium"),
    ("T2", {"diff_files": list("abcdefgh")}, {}, "medium"),
    ("T3", {"added_lines": 5, "removed_lines": 6}, {}, "medium"),
    ("T4", {}, {"inner_heal_rounds": 2}, "medium"), ("T4", {}, {"same_cause_triggered": True}, "medium"),
    ("T5", {"newly_failed_cases": ["case"]}, {}, "medium"), ("T6", {"head_moved": True}, {}, "high"),
    ("T6", {"reparse_violations": ["dir"]}, {}, "high"), ("T7", {"test_tampering_detected": True}, {}, "critical"),
])
def test_runtime_triggers(trigger, fields, kwargs, risk):
    from oh_bros.routing.ratchet import evaluate_runtime_ratchet

    cap = 2 if fields.get("untracked_files") else None
    result = evaluate_runtime_ratchet(current_risk=RiskLevel.LOW, observed=observed(**fields),
                                      brief=brief(max_changed_files=cap, max_changed_lines=10), **kwargs)
    assert result.escalated and (result.risk_before, result.risk_after) == ("low", risk)
    assert any(e.trigger_id == trigger and (e.old_risk, e.new_risk) == ("low", risk) for e in result.events)


def test_runtime_thresholds_and_ceiling():
    from oh_bros.routing.ratchet import evaluate_runtime_ratchet

    for risk in RISKS:
        result = evaluate_runtime_ratchet(current_risk=risk, observed=observed(diff_files=["a", "b"], added_lines=10),
                                          brief=brief(max_changed_files=2, max_changed_lines=10), inner_heal_rounds=1)
        assert not result.escalated and result.risk_after == risk
    result = evaluate_runtime_ratchet(current_risk=RiskLevel.HIGH, observed=observed(head_moved=True), brief=brief())
    assert result.risk_after == "critical"


def diff(old, new, file=SOURCE):
    lines = unified_diff(old.splitlines(), new.splitlines(), f"a/{file}", f"b/{file}", lineterm="")
    return f"diff --git a/{file} b/{file}\n" + "\n".join(lines) + "\n"


AST_CASES = [
    ("A1", "high", diff("def price(x):\n    return x", "def price(x, y):\n    return x")),
    ("A1", "high", diff('__all__ = ["price"]', '__all__ = ["price", "discount"]')),
    ("A2", "high", diff("guard = None", "guard = threading.Lock()")),
    ("A2", "high", diff('pattern = re.compile("aa")', 'pattern = re.compile("a+")')),
    ("A3", "high", diff("answer = text", "answer = eval(text)")),
    ("A4", "medium", diff("def _amount(n):\n    assert n >= 0\n    return n", "def _amount(n):\n    return n")),
    ("A5", "high", diff("def test_total():\n    assert total() == 2", "def test_total():\n    pass", "tests/test_sum.py")),
    ("A5", "high", diff("def test_sum():\n    pass", "@pytest.mark.skip\ndef test_sum():\n    pass", "tests/test_sum.py")),
    ("A6", "medium", diff("", "\n".join(f"value_{i} = {i}" for i in range(31)))),
]


@pytest.mark.parametrize("trigger,floor,patch", AST_CASES)
def test_diff_signals_upward_only_and_latency(trigger, floor, patch):
    from oh_bros.routing.ratchet import evaluate_diff_ast_ratchet

    for risk in RISKS:
        start = perf_counter()
        result = evaluate_diff_ast_ratchet(current_risk=risk, diff_text=patch)
        assert perf_counter() - start < 0.2
        assert result.risk_before == risk and result.risk_after == max(RiskLevel(floor), risk, key=RISKS.index)
        if risk == RiskLevel.LOW:
            assert result.escalated and trigger in {e.trigger_id for e in result.events}


@pytest.mark.parametrize("files,risk", [
    ([SOURCE], "low"), ([SOURCE, "pkg/b.py"], "medium"), ([f"pkg/f{i}.py" for i in range(8)], "high"),
    (["a/p.py", "b/p.py", "c/p.py"], "high"),
])
def test_ast_file_radius(files, risk):
    from oh_bros.routing.ratchet import evaluate_diff_ast_ratchet

    patch = "".join(diff("v = 1", "v = 2", f) for f in files)
    result = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=patch, changed_files=files)
    assert result.risk_after == risk
    assert ("A6" in {e.trigger_id for e in result.events}) is (risk != "low")


def put(root, name, body):
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    return path


@pytest.mark.parametrize("count,risk", [(4, "low"), (5, "medium"), (10, "high")])
def test_ast_reverse_import_fan_in(tmp_path, count, risk):
    from oh_bros.routing.ratchet import evaluate_diff_ast_ratchet

    put(tmp_path, "amount.py", "value = 2\n")
    for i in range(count):
        put(tmp_path, f"reader{i}.py", "import amount\n")
    result = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=diff("value = 1", "value = 2", "amount.py"),
                                       project_root=tmp_path, changed_files=["amount.py"])
    assert result.risk_after == risk
    assert ("A6" in {e.trigger_id for e in result.events}) is (count >= 5)


def prepare_row(db, root, request):
    row, _ = db.prepare_task(run_id=RUN, request_id="req", project_root=str(root), brief=request,
                             agent_id="codex", family="openai", model="openai-flagship", effort="xhigh")
    return row["task_id"]


def test_persist_appends_without_rewriting_history(db, tmp_path):
    from oh_bros.routing.ratchet import evaluate_runtime_ratchet, persist_ratchet_events

    request = brief()
    tid = prepare_row(db, tmp_path, request)
    old, history = RiskLevel.LOW, []
    for changes, new in [({"scope_violations": ["x"]}, "medium"), ({"test_tampering_detected": True}, "critical")]:
        outcome = evaluate_runtime_ratchet(current_risk=old, observed=observed(**changes), brief=request)
        old = persist_ratchet_events(db, run_id=RUN, task_id=tid, outcome=outcome)
        assert old == db.get_effective_risk(tid) == new
        rows = db.get_risk_ratchet(tid)
        assert rows[:len(history)] == history
        keys = ("trigger_id", "old_risk", "new_risk", "evidence_ref", "detail")
        assert [tuple(row[k] for k in keys) for row in rows[len(history):]] == [
            tuple(getattr(e, k) for k in keys) for e in outcome.events]
        history = rows


@pytest.mark.parametrize("risk,families,verdicts,verify,override,allowed", [
    ("low", ["red"], ["pass"], True, "", True), ("medium", ["author"], ["pass"], True, "", False),
    ("medium", ["unknown", ""], ["pass"] * 2, True, "urgent", False),
    ("high", ["red", "red"], ["pass"] * 2, True, "", False),
    ("low", ["red"], [], True, "", False),
    ("high", ["red", "author"], ["pass"] * 2, True, "", False),
    ("high", ["red"], ["pass"], True, "urgent", True), ("high", [], [], True, "urgent", False),
    ("high", ["author", "unknown"], ["pass"] * 2, True, "urgent", False),
    ("critical", ["red"], ["pass"], True, "urgent", False), ("critical", ["red", "blue"], ["pass"] * 2, True, "", True),
    ("high", ["red", "blue"], ["pass"] * 2, True, "", True),
    ("high", ["red", "blue"], ["pass", "fail"], True, "urgent", False),
    ("high", ["red", "blue"], ["pass", "unverified"], True, "urgent", False),
    ("high", ["red", "blue"], ["pass"] * 2, False, "urgent", False),
])
def test_delivery_gate(risk, families, verdicts, verify, override, allowed):
    from oh_bros.routing.ratchet import check_delivery_gate

    gate = check_delivery_gate(risk_effective_final=RiskLevel(risk), delivered_review_families=families,
                               primary_author_families=["author"], review_verdicts=verdicts,
                               full_verify_passed=verify, safety_override_reason=override)
    assert gate.risk_effective_final == risk and gate.allowed is allowed
    assert bool(gate.missing_requirements) is (not allowed)


@pytest.fixture
def repo(tmp_path, db, monkeypatch):
    from oh_bros import bench, mcp_server

    root = tmp_path / "repo"
    bench._init_git_repo(root, {SOURCE: "amount = 1\n", "auth.py": "label = 1\n",
                                ".oh-bros.yaml": '{"hydration":{"mode":"none"},"verification":{"baseline_required":false}}'})
    roster = [agent("codex", "openai")]
    db.save_agent_record(roster[0])
    monkeypatch.setattr(mcp_server.DiscoveryEngine, "discover", lambda *a, **kw: roster)
    return root


@pytest.mark.parametrize("file,min_lane,risk,lane", [
    (SOURCE, None, "low", "fast"), (SOURCE, "deep", "low", "deep"), ("auth.py", None, "high", "deep"),
])
def test_prepare_status_mission_echo(db, repo, file, min_lane, risk, lane):
    from oh_bros.mcp_server import oh_bros_prepare, oh_bros_status
    from oh_bros.paths import resolve_paths, save_yaml_file

    if min_lane:
        save_yaml_file(resolve_paths().config_dir / "preferences.yaml", {"routing": {"min_lane": min_lane}})
    receipt = json.loads(oh_bros_prepare(RUN, "req", str(repo), "Adjust label", risk="low", access="write",
                                         write_scope=[file], acceptance_criteria=[AC]))
    assert receipt["ok"], receipt
    status = json.loads(oh_bros_status(RUN))
    task = next(t for t in status["tasks"] if t["id"] == receipt["task_id"])
    for view in [receipt, task]:
        assert view["lane"] == lane and view["risk_static"] == view["risk_effective"] == risk
        assert isinstance(view["friction_removed"], list) and isinstance(view["ratchet_events"], list)
        if lane == "fast":
            assert view["friction_removed"]
        if file == "auth.py":
            assert any(e["trigger_id"] == "S1" for e in view["ratchet_events"])
    events = db.get_risk_ratchet(receipt["task_id"])
    mission = Path(status["mission_ref"]).read_text(encoding="utf-8").lower().replace(" ", "_")
    for word in ("lane", "risk_static", "risk_effective", "ratchet_events", "friction_removed", lane, risk):
        assert word in mission
    if file == "auth.py":
        assert "s1" in mission and any(e["trigger_id"] == "S1" and e["new_risk"] == "high" for e in events)


def test_prepare_rejects_strict_critical_downgrade(repo, monkeypatch):
    from oh_bros import mcp_server

    roster = [agent("codex", "openai", ("workhorse",))]
    monkeypatch.setattr(mcp_server.DiscoveryEngine, "discover", lambda *a, **kw: roster)
    reply = json.loads(mcp_server.oh_bros_prepare(RUN, "critical", str(repo), "Inspect label", risk="critical",
                       tier="workhorse", allow_tier_downgrade=True, override_reason="urgent", safety_override_reason="urgent"))
    assert not reply["ok"] and reply.get("error")


@pytest.mark.parametrize("replacement,cap,trigger,risk", [
    ("import threading\namount = threading.Lock()\n", 100, "A2", "high"),
    ("amount = 2\nother = 3\n", 1, "T3", "medium"),
])
def test_runner_observes_real_write_and_appends_events(db, repo, monkeypatch, replacement, cap, trigger, risk):
    from oh_bros import runner
    from oh_bros.quality import verifier
    from test_windows_sandbox_policy import _RecordedWorker

    def write_and_report(*args, cwd, **kwargs):
        put(Path(cwd), SOURCE, replacement)
        return _RecordedWorker([{"type": "item.completed", "item": {"type": "agent_message",
                                "text": "## Status\ndone\n\n## Summary\nChanged amount."}}])

    tid = prepare_row(db, repo, brief(max_changed_lines=cap, max_inner_heal=0))
    monkeypatch.setattr(runner, "spawn_managed_process", write_and_report)
    monkeypatch.setattr(verifier, "run_trusted_check_command", lambda *a, **kw: (0, "ok", []))
    obs = runner.execute_task(tid).observed
    assert SOURCE in obs.diff_files and obs.risk_effective == risk
    for events in [obs.ratchet_events, db.get_risk_ratchet(tid)]:
        assert any(e["trigger_id"] == trigger and e["new_risk"] == risk for e in events)
    assert db.get_effective_risk(tid) == risk


def test_observed_report_legacy_defaults():
    first = observed()
    assert first.risk_effective == "" and first.ratchet_events == []
    first.ratchet_events.append({"trigger_id": "T1"})
    assert observed().ratchet_events == []


def test_blind_context_contains_hunk_body_caller_and_related_test(db, tmp_path):
    from oh_bros.paths import resolve_paths
    from oh_bros.quality import blind_review as blind

    assert blind.BLIND_REVIEW_MAX_DIFF_CHARS == blind.BLIND_REVIEW_MAX_CONTEXT_CHARS == 64_000
    root = tmp_path / "repo"
    paths = resolve_paths()
    db.ensure_run(RUN, str(root))
    baseline = paths.runs_dir / RUN / "baseline_snapshot"
    body = 'def amount(n):\n    """Codex computed a subtotal."""\n    first = n + 345\n' + "    n += 1\n" * 12
    body += "    result = n + 1\n" + "    n += 2\n" * 12 + "    return first + result + n\n"
    files = {SOURCE: body, "order.py": "from pkg.amount import amount\ndef invoice():\n    return amount(721)\n",
             "tests/test_invoice_amounts.py": "def test_invoice(invoice_total):\n    assert invoice_total == 7193\n",
             ".env.private.py": "from pkg.amount import amount\nSECRET_FIXTURE = amount(199)\n"}
    for name, content in files.items():
        put(root, name, content)
        put(baseline, name, content)
    put(root, SOURCE, body.replace("result = n + 1", "result = n + 2"))
    external = put(tmp_path / "external", "test_link_amount.py", "from pkg.amount import amount\nESCAPE_FIXTURE = amount(22)\n")
    link = root / "tests" / "linked"
    if os.name == "nt":
        import _winapi

        _winapi.CreateJunction(str(external.parent), str(link))
    else:
        link.symlink_to(external.parent, target_is_directory=True)
    args = dict(target="workspace_diff", ledger=db, paths=paths)
    heading = "## Self-Contained Review Context"
    pack = blind.build_blind_review_pack(RUN, **args)
    content = pack.pack_path.read_text(encoding="utf-8")
    context = content.split(heading, 1)[1]
    assert 0 < pack.context_chars <= 64_000 and not pack.context_truncated
    for token in ("def amount(n)", "first = n + 345", "return first + result + n", "amount(721)", "assert invoice_total == 7193"):
        assert token in context
    assert all(token not in context.lower() for token in ("codex", "secret_fixture", "escape_fixture"))
    disabled = blind.build_blind_review_pack(RUN, **args, include_context_pack=False)
    assert disabled.context_chars == 0 and heading not in disabled.pack_path.read_text(encoding="utf-8")
    huge_body = "def amount(n):\n    padding = '" + "x" * 75_000 + "'\n    return n + 1\n"
    put(baseline, SOURCE, huge_body)
    put(root, SOURCE, huge_body.replace("return n + 1", "return n + 2"))
    bounded = blind.build_blind_review_pack(RUN, **args)
    tail = bounded.pack_path.read_text(encoding="utf-8").split(heading, 1)[1].strip()
    assert bounded.context_truncated and 0 < bounded.context_chars <= 64_000 and len(tail) <= 64_000


@pytest.mark.parametrize("fields,ok", [
    ({}, True), ({"scope_violations": ["a"]}, False), ({"reverted_violations": ["a"]}, False),
    ({"reparse_violations": ["a"]}, False), ({"head_moved": True}, False), ({"test_tampering_detected": True}, False),
    ({"checks": [{"id": "ac", "cmd": "echo", "passed": False, "exit_code": 1}]}, False),
])
def test_dispatch_pre_gate(fields, ok):
    from oh_bros.quality.review_orchestrator import should_dispatch_blind_review

    passed = [{"id": "ac", "cmd": "echo", "passed": True, "exit_code": 0}]
    allowed, reason = should_dispatch_blind_review(observed(**({"checks": passed} | fields)))
    assert allowed is ok
    if not ok:
        assert reason.strip()


@pytest.mark.parametrize("risk", RISKS)
def test_dispatch_slots_latency_and_independence(risk):
    from oh_bros.quality.review_orchestrator import ReviewDispatchPlan, ReviewSlot, plan_review_dispatch
    from oh_bros.routing.lanes import select_lane

    roster = [agent("codex", "openai"), agent("unknown-cli", "unknown"), agent("offline", "google", health="absent"),
              agent("deepseek-api", "deepseek"), agent("claude-code", "anthropic"), agent("other-claude", "anthropic")]
    delays = dict(zip([a.agent_id for a in roster], [1, 2, 3, 180, 11, 12], strict=True))
    lane = select_lane(risk_effective=risk, brief=brief(risk=risk))
    plan = plan_review_dispatch(lane_plan=lane, risk_effective=risk, author_families=["openai"], available_agents=roster,
                                hedge_delay_s=7.5, observed_latencies_s=delays)
    assert isinstance(plan, ReviewDispatchPlan) and (plan.lane, plan.risk_effective) == (lane.lane, risk)
    primary = plan.primary
    assert isinstance(primary, ReviewSlot) and primary.agent_id in {"claude-code", "other-claude"}
    assert primary.family == "anthropic" and primary.tier == "flagship" and primary.blocking and primary.delay_s == 0
    if risk == "low":
        assert plan.slots == [primary] and plan.secondary is None
    else:
        secondary = plan.secondary
        assert plan.slots == [primary, secondary] and (secondary.agent_id, secondary.family) == ("deepseek-api", "deepseek")
        assert (secondary.blocking, secondary.delay_s) == ((False, 7.5) if risk == "medium" else (True, 0.0))


PASS = "Inspected pkg/amount.py:14 and tests/test_amount.py:7. Invariant: amount(0) == 0 remains true.\nVerdict: pass"
FAIL = "- [high][bug] pkg/amount.py:14 - Counterexample: amount(0) returns 7, expected 0.\nVerdict: fail"


@pytest.mark.parametrize("text,truncated,tools,verdict,concrete", [
    (PASS, False, 0, "pass", False), (PASS, True, 1, "pass", False), (PASS, True, 0, "unverified", False),
    ("Looks good.\nVerdict: pass", False, 2, "unverified", False), ("Verdict: approve", False, 0, "unverified", False),
    (FAIL, False, 0, "fail", True), (FAIL.replace("[high]", "[blocker]"), False, 0, "fail", True),
])
def test_evidence_floor(text, truncated, tools, verdict, concrete):
    from oh_bros.quality.review_orchestrator import ReviewEvidenceCheck, evaluate_review_evidence

    result = evaluate_review_evidence(text, diff_truncated=truncated, tool_use_count=tools)
    assert isinstance(result, ReviewEvidenceCheck) and result.effective_verdict == verdict
    assert result.has_concrete_high_or_blocker is concrete
    if verdict == "unverified":
        assert not result.evidence_ok
    else:
        assert result.evidence_ok and any("pkg/amount.py" in path for path in result.cited_paths)


@pytest.mark.parametrize("risk", RISKS)
def test_early_stop_counts_completed_distinct_verified_families(risk):
    from oh_bros.quality.review_orchestrator import EarlyStopDecision, ReviewerOutcome, evaluate_early_stop

    def decide(*outcomes):
        result = evaluate_early_stop(list(outcomes), risk_effective=risk)
        assert isinstance(result, EarlyStopDecision)
        return result

    a = ReviewerOutcome(agent_id="cli-a", family="red", review_text=PASS)
    b = ReviewerOutcome(agent_id="cli-b", family="blue", review_text=PASS)
    running = b.model_copy(update={"completed": False, "review_text": FAIL})
    for change in [{"review_text": "Verdict: pass"}, {"diff_truncated": True}]:
        shallow = decide(a.model_copy(update=change), running)
        assert shallow.action == "continue" and "red" in shallow.unverified_families
    failed = decide(a.model_copy(update={"review_text": FAIL}), running)
    assert (failed.action, failed.trigger_family) == ("cancel_peers_and_fix", "red")
    vague = a.model_copy(update={"review_text": "- [high][bug] Something looks odd.\nVerdict: fail"})
    assert decide(vague, running).action != "cancel_peers_and_fix"
    required_two = risk in {"high", "critical"}
    assert decide(a).action == ("continue" if required_two else "approve")
    if required_two:
        assert decide(a, b.model_copy(update={"family": "red"})).action == "continue"
        assert decide(a, b, running.model_copy(update={"family": "green", "agent_id": "cli-c"})).action == "continue"
    success = decide(a, b)
    assert success.action == "approve"
    if required_two:
        assert set(success.verified_pass_families) == {"red", "blue"}


@pytest.mark.parametrize("changes", [
    {}, {"round_index": 0}, {"round_index": 2}, {"round_index": 3}, {"cur_spec_digest": "different"},
    {"delta_files": ["new.py"]}, {"delta_loc": 61}, {"prev_was_full_unsharded": False}, {"prev_findings_count": 4},
    {"prev_risk": RiskLevel.CRITICAL}, {"new_high_or_blocker_in_delta": True},
    *[{"delta_diff_text": patch} for _, floor, patch in AST_CASES if floor == "high"],
])
def test_delta_eligibility_one_changed_condition(changes):
    from oh_bros.quality.review_orchestrator import DeltaRereviewDecision, check_delta_rereview_eligibility

    args = dict(round_index=1, prev_spec_digest="unchanged", cur_spec_digest="unchanged", prev_files=[SOURCE, "b.py"],
                delta_files=[SOURCE], delta_loc=60, prev_findings_count=3, prev_was_full_unsharded=True,
                delta_diff_text=diff("amount = 1", "amount = 2"), prev_risk=RiskLevel.HIGH, new_high_or_blocker_in_delta=False)
    args.update(changes)
    result = check_delta_rereview_eligibility(**args)
    assert isinstance(result, DeltaRereviewDecision) and result.eligible is (not changes)
    assert result.session_mode == ("full_cumulative_review" if changes else "fresh_stateless")
    assert result.require_different_family is (args["round_index"] >= 2 or args["new_high_or_blocker_in_delta"])
    if changes:
        assert result.escalation_reason.strip()
    if "delta_diff_text" in changes:
        assert any(t in result.triggered_ast_signals for t, _, patch in AST_CASES if patch == changes["delta_diff_text"])


def test_delta_pack_binds_findings_changes_and_regression():
    from oh_bros.quality.review_orchestrator import build_delta_rereview_pack

    args = dict(prior_findings=["pkg/amount.py:14 - wrong empty total (Codex)"], delta_diff=diff("old = 98", "new = 92"),
                cumulative_hunks=diff("base = 54", "head = 76"), regression_proof="red_to_green: test_empty_total")
    pack = build_delta_rereview_pack(**args)
    for marker in ("wrong empty total", "+new = 92", "-base = 54", "+head = 76", "test_empty_total"):
        assert marker in pack
    assert "codex" not in pack.lower()
    assert len(build_delta_rereview_pack(**args, max_chars=80)) <= 80


def test_public_review_model_defaults_and_literal_validation():
    from oh_bros.quality import review_orchestrator as review

    slot = review.ReviewSlot(agent_id="reader", family="red", model="model")
    assert (slot.tier, slot.effort, slot.blocking, slot.delay_s, slot.estimated_latency_s) == (
        "flagship", "high", True, 0.0, None)
    plan = review.ReviewDispatchPlan(lane="deep", risk_effective="critical")
    assert (plan.primary, plan.secondary, plan.slots, plan.excluded_families, plan.degraded_reason) == (
        None, None, [], [], None)
    evidence = dict(raw_verdict="pass", effective_verdict="pass", evidence_ok=True, has_concrete_high_or_blocker=False)
    check = review.ReviewEvidenceCheck(**evidence)
    assert check.cited_paths == check.reasons == []
    outcome = review.ReviewerOutcome(agent_id="reader", family="red")
    assert (outcome.blocking, outcome.completed, outcome.review_text, outcome.diff_truncated,
            outcome.tool_use_count, outcome.evidence) == (True, True, "", False, 0, None)
    stop = review.EarlyStopDecision(action="continue", reason="waiting")
    assert stop.trigger_family is None and stop.verified_pass_families == stop.unverified_families == []
    delta = review.DeltaRereviewDecision(eligible=True, session_mode="fresh_stateless")
    assert (delta.escalation_reason, delta.require_different_family, delta.triggered_ast_signals) == ("", False, [])
    for model, invalid in [(check, {"effective_verdict": "unknown"}), (stop, {"action": "maybe"}),
                           (delta, {"session_mode": "resume"})]:
        with pytest.raises(ValidationError):
            type(model).model_validate(model.model_dump() | invalid)


def test_seeded_corpus_exercises_phase2_decisions():
    from oh_bros.bench import run_quality_suite
    from oh_bros.quality.review_orchestrator import check_delta_rereview_eligibility, evaluate_review_evidence
    from oh_bros.routing.ratchet import check_delivery_gate, evaluate_diff_ast_ratchet
    from oh_bros.routing.triage import triage_task_brief

    # Observe actual results regardless of how the bench imports or names its fixtures.
    functions = (triage_task_brief, evaluate_diff_ast_ratchet, check_delivery_gate,
                 evaluate_review_evidence, check_delta_rereview_eligibility)
    calls = {fn.__code__: [] for fn in functions}

    def record(frame, event, result):
        if event == "return" and frame.f_code in calls and result is not None:
            keys = frame.f_code.co_varnames[:frame.f_code.co_argcount + frame.f_code.co_kwonlyargcount]
            calls[frame.f_code].append(({key: frame.f_locals[key] for key in keys}, result))

    previous = sys.getprofile()
    try:
        sys.setprofile(record)
        report = run_quality_suite()
    finally:
        sys.setprofile(previous)
    rows = report["fixtures"]
    assert len({row["id"] for row in rows}) == len(rows) == report["total_fixtures"] >= 30
    assert report["ok"] and report["catch_rate"] == 1 and report["caught"] == len(rows) and all(r["caught"] for r in rows)
    triages, scans, gates, evidence, deltas = (calls[f.__code__] for f in functions)
    assert {f"S{i}" for i in range(1, 8)} <= {s.signal_id for _, r in triages for s in r.signals}
    assert {f"A{i}" for i in range(1, 7)} <= {e.trigger_id for _, r in scans for e in r.events}
    samples = sorted(r.elapsed_ms for _, r in scans)
    assert samples[math.ceil(len(samples) * 0.95) - 1] < 20
    challenged = set()
    for args, result in gates:
        risk = args["risk_effective_final"]
        if risk not in {"high", "critical"}:
            continue
        independent = set(args["delivered_review_families"]) - set(args["primary_author_families"]) - {"", "unknown"}
        waived = risk == "high" and bool(args.get("safety_override_reason", "").strip())
        if (len(independent) < (1 if waived else 2) or not args["full_verify_passed"]
                or any(v != "pass" for v in args["review_verdicts"])):
            assert not result.allowed, (risk, independent, args["review_verdicts"])
            challenged.add(risk)
    assert challenged == {"high", "critical"}
    assert any(r.raw_verdict.lower() in {"pass", "approve"} and r.effective_verdict == "unverified" for _, r in evidence)
    assert any(args["round_index"] >= 2 and not r.eligible for args, r in deltas)
