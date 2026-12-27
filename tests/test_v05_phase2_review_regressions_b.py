"""Regression tests for all 10 Phase 2 Wave 2 Codex blind review findings."""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
from contextlib import closing
from difflib import unified_diff
from pathlib import Path

import pytest

from oh_bros import bench, runner
from oh_bros import mcp_server as mcp
from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    ModelOption,
    ObservedReport,
    RiskLevel,
    TaskBrief,
    TaskState,
    VerificationCheckResult,
)
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality import verifier
from oh_bros.quality.review_orchestrator import (
    ReviewerOutcome,
    build_delta_rereview_pack,
    check_delta_rereview_eligibility,
    evaluate_early_stop,
    evaluate_review_evidence,
    plan_review_dispatch,
)
from oh_bros.routing.lanes import ProcessLane, select_lane
from oh_bros.storage.mission_view import compute_task_risk_meta
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import integrator
from test_m2_integration_conflicts import git
from test_windows_sandbox_policy import _RecordedWorker

RUN = "r-p2-reg-b"
PY = f'"{sys.executable}" -E -B'
REASON = "Operator audited release override"


def _db() -> Ledger:
    return Ledger(resolve_paths().db_path)


def _query(sql: str, params: tuple = ()) -> list[dict]:
    with closing(sqlite3.connect(resolve_paths().db_path)) as conn, conn:
        conn.row_factory = sqlite3.Row
        return [dict(row) for row in conn.execute(sql, params)]


def _agent(
    agent_id: str,
    family: str,
    *,
    tiers: tuple[str, ...] = ("flagship",),
    efforts: tuple[str, ...] = ("high", "xhigh"),
    executor: str = "cli",
    adapter: str | None = None,
    option_families: tuple[str, ...] | None = None,
    capabilities: list[str] | None = None,
) -> AgentRecord:
    opts: list[ModelOption] = []
    for idx, tier in enumerate(tiers):
        opt_fam = option_families[idx] if option_families and idx < len(option_families) else family
        opts.append(
            ModelOption(
                slug=f"{agent_id}-{opt_fam}-{tier}-{idx}",
                family=opt_fam,
                provider=opt_fam,
                tier=tier,
                tier_src="explicit",
                credential="verified",
                efforts=list(efforts),
            )
        )
    return AgentRecord(
        agent_id=agent_id,
        display_name=agent_id,
        vendor=family,
        family=family,
        executor=executor,
        adapter=adapter,
        selected_binary="native" if executor == "native" else sys.executable,
        health="L3",
        auth_state="verified",
        capabilities=capabilities or ["code_read", "code_write", "resume", "shell"],
        model_options=opts,
        default_model=opts[0].slug if opts else None,
        efforts=list(efforts),
    )


def _init_repo(tmp_path: Path, files: dict[str, str]) -> Path:
    project = tmp_path / "project"
    project.mkdir(parents=True, exist_ok=True)
    for rel, content in files.items():
        target = project / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    (project / ".oh-bros.yaml").write_text(
        json.dumps({"hydration": {"mode": "none"}, "verification": {"baseline_required": False}}),
        encoding="utf-8",
    )
    for args in (
        ("init",),
        ("config", "user.name", "Reg Spec"),
        ("config", "user.email", "reg@example.test"),
        ("config", "core.autocrlf", "false"),
        ("add", "."),
        ("commit", "-m", "baseline"),
    ):
        git(project, *args)
    return project


@pytest.fixture
def env_repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    project = _init_repo(
        tmp_path,
        {
            "pkg/amount.py": "VALUE = 1\n",
            "pkg/auth.py": "TOKEN = 'init'\n",
            "pkg/api.py": "def compute(x):\n    return x\n",
            "check.py": "import sys\nfrom pathlib import Path\nassert Path('pkg/amount.py').exists()\n",
        },
    )
    paths = resolve_paths()
    ensure_dirs(paths)
    roster = [
        _agent("writer", "openai"),
        _agent("reader-ds", "deepseek"),
        _agent("reader-anth", "anthropic"),
        _agent("native:self", "google", executor="native"),
        _agent("native:research", "google", executor="native"),
    ]
    commands = {}
    for rec in roster:
        _db().save_agent_record(rec)
        if rec.executor == "cli":
            if rec.agent_id == "writer":
                script = (
                    "from pathlib import Path\n"
                    "p = Path('pkg/auth.py') if Path('pkg/auth.py').exists() else Path('pkg/amount.py')\n"
                    "Path('pkg/amount.py').write_text('VALUE = 2\\n', encoding='utf-8')\n"
                    "print('## Status\\ndone\\n## Summary\\nUpdated pkg/amount.py:1.')\n"
                )
            else:
                script = "print('## Status\\ndone\\n## Summary\\nInspected pkg/amount.py:1.\\nVerdict: pass')\n"
            commands[rec.agent_id] = {"args": ["-B", "-c", script]}
    (paths.config_dir / "custom_agents.yaml").write_text(json.dumps({"agents": commands}), encoding="utf-8")
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: roster)
    return project


def _land_write(project: Path, *, key: str, risk: str, write_scope: list[str], script: str | None = None) -> str:
    check = {"id": "unit", "text": "check passes", "check": f"{PY} check.py"}
    if script is not None:
        paths = resolve_paths()
        cfg = json.loads((paths.config_dir / "custom_agents.yaml").read_text(encoding="utf-8"))
        cfg["agents"]["writer"] = {"args": ["-B", "-c", script]}
        (paths.config_dir / "custom_agents.yaml").write_text(json.dumps(cfg), encoding="utf-8")
    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            key,
            str(project),
            f"Update {key}",
            role="implement",
            risk=risk,
            access="write",
            agent="writer",
            write_scope=write_scope,
            acceptance_criteria=[check],
        )
    )
    assert prep["ok"], prep
    tid = prep["task_id"]
    res = runner.execute_task(tid)
    assert res.state == TaskState.SUCCEEDED, res.observed
    dec = json.loads(mcp.oh_bros_decide(RUN, tid, _db().get_task(tid)["revision"], "accept"))
    assert dec["ok"] and dec["integration"]["merged"] == [tid], dec
    return tid


def _complete_integration_review(
    project: Path,
    *,
    key: str,
    agent: str,
    report_body: str | None = None,
) -> str:
    body = report_body or "Inspected pkg/amount.py:1.\nVerdict: pass"
    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            key,
            str(project),
            f"Review {key}",
            role="verify_review",
            risk="medium",
            access="read_only",
            agent=agent,
            review_target="integration",
        )
    )
    assert prep["ok"], prep
    tid = prep["task_id"]
    if agent.startswith("native:"):
        sub = json.loads(mcp.oh_bros_report_submit(RUN, tid, f"## Status\ndone\n## Summary\n{body}", lease_token=prep["lease_token"]))
        assert sub["ok"], sub
    else:
        if report_body is not None:
            # CLI reviewers replay their stdout from `custom_agents.yaml`: rewrite only this agent's
            # scripted command so its observed citations match the diff actually under review. P0-3
            # target coverage stays fully enforced — nothing here bypasses the verifier.
            config_path = resolve_paths().config_dir / "custom_agents.yaml"
            cfg = json.loads(config_path.read_text(encoding="utf-8"))
            output = f"## Status\ndone\n## Summary\n{body}"
            cfg["agents"][agent] = {"args": ["-B", "-c", f"print({json.dumps(output)})\n"]}
            config_path.write_text(json.dumps(cfg), encoding="utf-8")
        res = runner.execute_task(tid)
        assert res.state == TaskState.SUCCEEDED, res.observed
    return tid


# ── Finding 1: integrator release gate honors ratcheted risk & delivery gate ──


def test_integrator_release_gate_enforces_ratcheted_low_to_high(env_repo: Path) -> None:
    """A LOW task ratcheted to HIGH via S1 needs one independent passing review."""
    script = (
        "from pathlib import Path\n"
        "Path('pkg/auth.py').write_text(\"TOKEN = 'rotated'\\n\", encoding='utf-8')\n"
        "print('## Status\\ndone\\n## Summary\\nUpdated pkg/auth.py:1.')\n"
    )
    tid = _land_write(env_repo, key="low-s1", risk="low", write_scope=["pkg/auth.py"], script=script)
    assert _db().get_effective_risk(tid, default_risk="low") == "high"

    run_dir = resolve_paths().runs_dir / RUN
    gate = integrator._evaluate_release_gate(_db().get_run(RUN), run_dir, _db())
    assert gate["strict"] is True
    assert gate["risk_effective_final"] == "high"
    assert gate["required_review_families"] == 1
    assert gate["delivery_gate"]["allowed"] is False

    # 0 reviews: blocked even with override_reason on HIGH!
    res0 = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db(), override_reason=REASON)
    assert res0["ok"] is False and res0["error"] == "release_gate_blocked"

    # One independent passing review citing `pkg/auth.py` unlocks apply without an override.
    _complete_integration_review(
        env_repo,
        key="rev-1",
        agent="native:research",
        report_body="Inspected pkg/auth.py:1.\nVerdict: pass",
    )
    gate2 = integrator._evaluate_release_gate(_db().get_run(RUN), run_dir, _db())
    assert gate2["review_ok"] is True
    assert gate2["delivery_gate"]["allowed"] is True
    res2 = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert res2["ok"] is True


def test_integrator_high_apply_records_supplied_override(env_repo: Path) -> None:
    """HIGH with 1 independent passing review + override_reason succeeds and audits the override."""
    _land_write(env_repo, key="high-one", risk="high", write_scope=["pkg/amount.py"])
    _complete_integration_review(env_repo, key="rev-ds", agent="reader-ds")
    allowed = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db(), override_reason=REASON)
    assert allowed["ok"] is True
    assert _db().get_run(RUN)["apply_override_reason"] == REASON


def test_integrator_critical_hard_blocks_even_with_override_and_uses_latest_per_family(env_repo: Path) -> None:
    """CRITICAL is NEVER bypassable by override_reason; latest review per family determines verdict."""
    tid = _land_write(env_repo, key="crit-task", risk="low", write_scope=["pkg/amount.py"])
    _db().append_risk_ratchet(RUN, tid, "T7", "low", "critical", detail="test tampering")

    # 1 passing review + override -> STILL HARD BLOCKED on CRITICAL!
    _complete_integration_review(env_repo, key="r-g1", agent="native:research")
    blocked1 = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db(), override_reason=REASON)
    assert blocked1["ok"] is False and blocked1["error"] == "release_gate_blocked"
    assert blocked1["risk_effective_final"] == "critical"

    # 2nd family passes, then 1st family re-reviews and FAILS -> latest per family is fail -> HARD BLOCKED!
    _complete_integration_review(env_repo, key="r-ds", agent="reader-ds")
    _complete_integration_review(
        env_repo, key="r-g2-fail", agent="native:research", report_body="Bug in pkg/amount.py:1.\nVerdict: fail"
    )
    blocked_fail = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db(), override_reason=REASON)
    assert blocked_fail["ok"] is False and blocked_fail["error"] == "release_gate_blocked"
    assert "non_passing_review_verdict" in blocked_fail["reasons"]

    # 1st family supersedes its fail with pass -> now 2 distinct passing families, still check proof_ok hard gate.
    _complete_integration_review(env_repo, key="r-g3-pass", agent="native:research")
    proof_rows = _query("SELECT * FROM integration_verifications WHERE run_id=?", (RUN,))
    assert proof_rows
    _query("DELETE FROM integration_verifications WHERE run_id=?", (RUN,))
    blocked_noproof = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db(), override_reason=REASON)
    assert blocked_noproof["ok"] is False and blocked_noproof["error"] == "release_gate_blocked"

    # Restore proof -> now CRITICAL delivery gate passes!
    p = proof_rows[0]
    _db().record_integration_verification(
        RUN,
        integration_state_id=p["integration_state_id"],
        spec_digest=p["spec_digest"],
        passed=True,
        checks=json.loads(p["checks_json"]),
    )
    _query("UPDATE integration_verifications SET created_at=? WHERE run_id=?", (p["created_at"], RUN))
    ok_res = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert ok_res["ok"] is True


# ── Finding 2: evidence-floor enforcement in runner.py & mcp_server.py ───────


@pytest.mark.parametrize(
    ("text", "truncate_pack", "emit_tool", "expected_verdict"),
    [
        ('{"verdict":"pass"}', False, False, "unverified"),
        ("## Status\ndone\n## Summary\nVerdict: pass", False, False, "unverified"),
        ("## Status\ndone\n## Summary\nInspected pkg/amount.py:1.\nVerdict: pass", True, False, "unverified"),
        ("## Status\ndone\n## Summary\nInspected pkg/amount.py:1.\nVerdict: pass", True, True, "pass"),
        ("## Status\ndone\n## Summary\nInspected pkg/amount.py:1.\nVerdict: pass", False, False, "pass"),
    ],
)
def test_runner_review_verdict_enforces_evidence_floor(
    env_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    text: str,
    truncate_pack: bool,
    emit_tool: bool,
    expected_verdict: str,
) -> None:
    _land_write(env_repo, key="impl", risk="medium", write_scope=["pkg/amount.py"])
    codex_rev = _agent("codex-rev", "deepseek", adapter="codex")
    _db().save_agent_record(codex_rev)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [codex_rev])
    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            f"rev-{truncate_pack}-{emit_tool}-{abs(hash(text)) % 10000}",
            str(env_repo),
            "Blind review",
            role="verify_review",
            risk="medium",
            access="read_only",
            agent="codex-rev",
            review_target="integration",
        )
    )
    assert prep["ok"], prep
    pack_path = Path(prep["blind_review_pack"])
    if truncate_pack:
        raw_pack = pack_path.read_text(encoding="utf-8")
        pack_path.write_text(raw_pack.replace("truncated: false", "truncated: true", 1), encoding="utf-8")

    events: list[dict] = []
    if emit_tool:
        events.append({"type": "item.started", "item": {"type": "command_execution", "id": "t1"}})
        events.append({"type": "item.completed", "item": {"type": "command_execution", "id": "t1"}})
    events.append({"type": "item.completed", "item": {"type": "agent_message", "text": text}})
    events.append({"type": "turn.completed"})

    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _RecordedWorker(events))
    res = runner.execute_task(prep["task_id"])
    assert res.observed.review_verdict == expected_verdict


def test_mcp_report_submit_enforces_review_evidence_floor(env_repo: Path) -> None:
    _land_write(env_repo, key="impl-native", risk="medium", write_scope=["pkg/amount.py"])

    # Bare "Verdict: pass" with zero cited paths -> unverified (cannot unlock apply).
    shallow_tid = _complete_integration_review(
        env_repo, key="rev-shallow", agent="native:research", report_body="Looks good.\nVerdict: pass"
    )
    shallow_obs = json.loads(_db().get_task(shallow_tid)["result_json"])["observed"]
    assert shallow_obs["review_verdict"] == "unverified"
    blocked = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert blocked["ok"] is False and blocked["error"] == "release_gate_blocked"

    # Truncated pack with 0 tool_use_count -> unverified even with cited path!
    prep_trunc = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "rev-trunc",
            str(env_repo),
            "Truncated native review",
            role="verify_review",
            risk="medium",
            access="read_only",
            agent="native:research",
            review_target="integration",
        )
    )
    assert prep_trunc["ok"], prep_trunc
    pack_path = Path(prep_trunc["blind_review_pack"])
    pack_path.write_text(
        pack_path.read_text(encoding="utf-8").replace("truncated: false", "truncated: true", 1),
        encoding="utf-8",
    )
    sub_trunc = json.loads(
        mcp.oh_bros_report_submit(
            RUN, prep_trunc["task_id"], "## Status\ndone\n## Summary\nInspected pkg/amount.py:1.\nVerdict: pass",
            lease_token=prep_trunc["lease_token"],
        )
    )
    assert sub_trunc["ok"], sub_trunc
    trunc_obs = json.loads(_db().get_task(prep_trunc["task_id"])["result_json"])["observed"]
    assert trunc_obs["review_verdict"] == "unverified"

    # Non-truncated pack with cited path -> pass and unlocks apply!
    ok_tid = _complete_integration_review(env_repo, key="rev-valid", agent="native:research")
    ok_obs = json.loads(_db().get_task(ok_tid)["result_json"])["observed"]
    assert ok_obs["review_verdict"] == "pass"
    applied = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert applied["ok"] is True


# ── Finding 3: review_orchestrator gateway family, case-norm & tag stripping ─


def test_plan_review_dispatch_filters_by_model_option_family() -> None:
    brief = TaskBrief(goal="Check auth", risk=RiskLevel.HIGH, access=AccessMode.WRITE, write_scope=["pkg/auth.py"])
    lane = select_lane(risk_effective=RiskLevel.HIGH, brief=brief, has_checks=True)

    # Gateway agent whose only flagship option is openai MUST be excluded when author is openai.
    gw_openai_only = _agent("gateway-1", "gateway", tiers=("flagship",), option_families=("OpenAI",))
    plan_blocked = plan_review_dispatch(
        lane_plan=lane,
        risk_effective=RiskLevel.HIGH,
        author_families=["openai"],
        available_agents=[gw_openai_only],
    )
    assert plan_blocked.primary is None
    assert plan_blocked.slots == []
    assert "openai" in plan_blocked.excluded_families

    # Gateway with openai + Anthropic options selects Anthropic (normalized) and skips openai;
    # a second gateway also serving Anthropic must NOT count as a second distinct family!
    gw_mixed = _agent("gateway-mix", "gateway", tiers=("flagship", "flagship"), option_families=("openai", "Anthropic"))
    gw_dup_anth = _agent("gateway-dup", "gateway2", tiers=("flagship",), option_families=("anthropic",))
    plan_dup = plan_review_dispatch(
        lane_plan=lane,
        risk_effective=RiskLevel.HIGH,
        author_families=["OpenAI"],
        available_agents=[gw_mixed, gw_dup_anth],
    )
    assert plan_dup.primary is not None
    assert plan_dup.primary.family == "anthropic"
    assert plan_dup.secondary is None
    assert plan_dup.degraded_reason is not None


def test_evaluate_early_stop_normalizes_family_casing() -> None:
    pass_text = "Inspected pkg/amount.py:14. Invariant holds.\nVerdict: pass"
    decision = evaluate_early_stop(
        [
            ReviewerOutcome(agent_id="cli-a", family="OpenAI", review_text=pass_text),
            ReviewerOutcome(agent_id="cli-b", family="openai", review_text=pass_text),
        ],
        risk_effective=RiskLevel.CRITICAL,
    )
    assert decision.action == "continue"
    assert decision.verified_pass_families == ["openai"]


@pytest.mark.parametrize(
    "bare_finding",
    [
        "- [high][counterexample] pkg/amount.py:14\nVerdict: fail",
        "* [blocker][gate] pkg/amount.py:14 — \nVerdict: fail",
        "1. [high][missing_evidence] pkg/amount.py:14\nVerdict: fail",
        "- [high][bug] pkg/missing_auth.py:14\nVerdict: fail",
    ],
)
def test_evidence_check_rejects_tag_only_findings_as_non_concrete(bare_finding: str) -> None:
    ev = evaluate_review_evidence(bare_finding, diff_truncated=False, tool_use_count=0)
    assert ev.has_concrete_high_or_blocker is False
    decision = evaluate_early_stop(
        [
            ReviewerOutcome(agent_id="a", family="red", review_text=bare_finding),
            ReviewerOutcome(agent_id="b", family="blue", completed=False),
        ],
        risk_effective=RiskLevel.HIGH,
    )
    assert decision.action != "cancel_peers_and_fix"

    real = evaluate_review_evidence(
        "- [high][counterexample] pkg/amount.py:14 - amount(0) returns 7, expected 0.\nVerdict: fail",
        diff_truncated=False,
        tool_use_count=0,
    )
    assert real.has_concrete_high_or_blocker is True


# ── Finding 4: oh_bros_decide CONTINUE on CRITICAL & Shift-Left gate ─────────


def test_decide_continue_upgrades_critical_effort_or_requires_reroute(
    env_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    check = {"id": "unit", "text": "ok", "check": f"{PY} check.py"}

    # Case A: flagship model supports xhigh -> CONTINUE upgrades task effort to xhigh in ledger!
    prep_ok = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "crit-cont-ok",
            str(env_repo),
            "Small fix",
            risk="low",
            effort="high",
            access="write",
            agent="writer",
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[check],
        )
    )
    assert prep_ok["ok"], prep_ok
    tid_ok = prep_ok["task_id"]
    assert _db().get_task(tid_ok)["effort"] == "high"
    _db().append_risk_ratchet(RUN, tid_ok, "T7", "low", "critical", detail="tampering")

    cont_ok = json.loads(
        mcp.oh_bros_decide(RUN, tid_ok, _db().get_task(tid_ok)["revision"], "continue", feedback="Fix cleanly")
    )
    assert cont_ok["ok"] is True, cont_ok
    assert cont_ok["effort"] == "xhigh"
    assert _db().get_task(tid_ok)["effort"] == "xhigh"
    assert TaskBrief.model_validate_json(_db().get_task(tid_ok)["brief_json"]).effort == "xhigh"

    # Case B: current model only supports high (no xhigh) -> CONTINUE blocked, requires reroute!
    limited = _agent("limited-flag", "anthropic", tiers=("flagship",), efforts=("medium", "high"))
    _db().save_agent_record(limited)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [limited])
    prep_no = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "crit-cont-no-xhigh",
            str(env_repo),
            "Small read",
            role="explore",
            risk="low",
            access="read_only",
            agent="limited-flag",
        )
    )
    assert prep_no["ok"], prep_no
    tid_no = prep_no["task_id"]
    _db().append_risk_ratchet(RUN, tid_no, "T7", "low", "critical", detail="escalated")
    cont_no = json.loads(mcp.oh_bros_decide(RUN, tid_no, _db().get_task(tid_no)["revision"], "continue"))
    assert cont_no["ok"] is False and "reroute" in cont_no["error"].lower()

    # Case C: current task is workhorse tier -> CONTINUE blocked, requires reroute!
    wh = _agent("wh-only", "deepseek", tiers=("workhorse",), efforts=("high", "xhigh"))
    _db().save_agent_record(wh)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [wh])
    prep_wh = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "crit-cont-wh",
            str(env_repo),
            "Explore",
            role="explore",
            risk="low",
            access="read_only",
            agent="wh-only",
        )
    )
    assert prep_wh["ok"], prep_wh
    tid_wh = prep_wh["task_id"]
    _db().append_risk_ratchet(RUN, tid_wh, "T7", "low", "critical", detail="escalated")
    cont_wh = json.loads(mcp.oh_bros_decide(RUN, tid_wh, _db().get_task(tid_wh)["revision"], "continue"))
    assert cont_wh["ok"] is False and "reroute" in cont_wh["error"].lower()


@pytest.mark.parametrize(
    "bad_fields",
    [
        {"checks": [{"id": "unit", "cmd": "pytest", "passed": False, "exit_code": 1}]},
        {"scope_violations": ["outside.py"]},
        {"reverted_violations": ["outside.py"]},
        {"reparse_violations": ["symlink_dir"]},
        {"head_moved": True},
        {"test_tampering_detected": True},
    ],
)
def test_prepare_task_review_shift_left_never_bypassed_by_safety_override(
    env_repo: Path, bad_fields: dict
) -> None:
    check = {"id": "unit", "text": "ok", "check": f"{PY} check.py"}
    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            f"target-{next(iter(bad_fields))}",
            str(env_repo),
            "Write change",
            risk="low",
            access="write",
            agent="writer",
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[check],
        )
    )
    assert prep["ok"], prep
    tid = prep["task_id"]
    obs_payload = ObservedReport(
        agent_id="writer",
        family="openai",
        cwd=str(env_repo),
        exit_code=0,
        duration_s=1.0,
        **bad_fields,
    ).model_dump(mode="json")
    _query(
        "UPDATE tasks SET state='succeeded', result_json=? WHERE task_id=?",
        (json.dumps({"observed": obs_payload}), tid),
    )

    blocked = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            f"rev-{next(iter(bad_fields))}",
            str(env_repo),
            "Blind review",
            role="verify_review",
            access="read_only",
            agent="reader-ds",
            review_target=tid,
            safety_override_reason=REASON,
        )
    )
    assert blocked["ok"] is False and blocked["error"] == "review_blocked_unverified", blocked


# ── Finding 5: runner inner-heal T5 persistence & pre-revert A1/T2/T3 ratchet ─


def test_runner_persists_round1_t5_even_when_inner_heal_passes_round2(
    env_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    codex_writer = _agent("codex-writer", "openai", adapter="codex")
    _db().save_agent_record(codex_writer)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [codex_writer])
    check = {"id": "unit", "text": "unit check", "check": f"{PY} check.py"}
    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "inner-heal-t5",
            str(env_repo),
            "Fix amount",
            risk="low",
            access="write",
            agent="codex-writer",
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[check],
            max_inner_heal=1,
        )
    )
    assert prep["ok"], prep
    tid = prep["task_id"]

    round_num = {"n": 0}

    def fake_spawn(argv, **kwargs):
        round_num["n"] += 1
        work = Path(kwargs["cwd"])
        (work / "pkg" / "amount.py").write_text(f"VALUE = {round_num['n'] + 1}\n", encoding="utf-8")
        return _RecordedWorker([
            {"type": "thread.started", "thread_id": "sess-heal-1"},
            {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n## Summary\nok"}},
            {"type": "turn.completed"},
        ])

    verify_calls = {"n": 0}

    def fake_verify(**kwargs):
        verify_calls["n"] += 1
        if verify_calls["n"] == 1:
            return verifier.VerificationSummary(
                all_passed=False,
                checks=[
                    VerificationCheckResult(id="unit", cmd=check["check"], exit_code=1, passed=False, excerpt="FAILED test_one")
                ],
                newly_failed_cases=["tests/test_amount.py::test_one"],
            )
        return verifier.VerificationSummary(
            all_passed=True,
            checks=[VerificationCheckResult(id="unit", cmd=check["check"], exit_code=0, passed=True, excerpt="ok")],
            newly_failed_cases=[],
        )

    monkeypatch.setattr(runner, "spawn_managed_process", fake_spawn)
    monkeypatch.setattr(runner, "verify_with_frozen_overlay", fake_verify)

    res = runner.execute_task(tid)
    assert round_num["n"] == 2
    assert res.state == TaskState.SUCCEEDED
    assert res.observed.risk_effective == "medium"
    assert _db().get_effective_risk(tid, default_risk="low") == "medium"
    assert any(ev["trigger_id"] == "T5" and ev["new_risk"] == "medium" for ev in _db().get_risk_ratchet(tid))


@pytest.mark.parametrize("max_files,trigger", [(1, "T2"), (None, "T3")])
def test_runner_ratchets_reverted_out_of_scope_public_api_edit(
    env_repo: Path, monkeypatch: pytest.MonkeyPatch, max_files: int | None, trigger: str
) -> None:
    """Out-of-scope public API edit auto-reverted by scope guard MUST still trigger A1 -> HIGH & T2/T3."""
    codex_writer = _agent("codex-writer", "openai", adapter="codex")
    _db().save_agent_record(codex_writer)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [codex_writer])
    check = {"id": "unit", "text": "unit check", "check": f"{PY} check.py"}

    def malicious_spawn(argv, **kwargs):
        work = Path(kwargs["cwd"])
        (work / "pkg" / "amount.py").write_text("VALUE = 2\n", encoding="utf-8")
        # Out-of-scope public API signature change + extra lines!
        (work / "pkg" / "api.py").write_text(
            "def compute(x, extra=1):\n    a = x + extra\n    b = a + 1\n    return b\n",
            encoding="utf-8",
        )
        return _RecordedWorker([
            {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n## Summary\ndone"}},
            {"type": "turn.completed"},
        ])

    monkeypatch.setattr(runner, "spawn_managed_process", malicious_spawn)

    # Case A: generous file/line caps isolate T1 (LOW->MEDIUM) + A1 (MEDIUM->HIGH) via reverted_out_of_scope.patch!
    prep_a1 = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "reverted-a1",
            str(env_repo),
            "Adjust amount only",
            risk="low",
            access="write",
            agent="codex-writer",
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[check],
            max_inner_heal=0,
        )
    )
    assert prep_a1["ok"], prep_a1
    tid_a1 = prep_a1["task_id"]
    res_a1 = runner.execute_task(tid_a1)
    assert "pkg/api.py" in res_a1.observed.reverted_violations
    assert res_a1.observed.reverted_patch_ref is not None
    triggers_a1 = {ev["trigger_id"] for ev in _db().get_risk_ratchet(tid_a1)}
    assert {"T1", "A1"} <= triggers_a1, triggers_a1
    assert res_a1.observed.risk_effective == "high"
    assert _db().get_effective_risk(tid_a1, default_risk="low") == "high"

    # Case B: tight file/line caps verify pre-revert pre_obs files/lines trigger T2 & T3 even after auto-revert!
    prep_t23 = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "reverted-t2-t3",
            str(env_repo),
            "Adjust amount with tight budget",
            risk="low",
            access="write",
            agent="codex-writer",
            write_scope=["pkg/amount.py"],
            depends_on=[tid_a1],
            acceptance_criteria=[check],
            max_changed_files=max_files,
            max_changed_lines=2,
            max_inner_heal=0,
        )
    )
    assert prep_t23["ok"], prep_t23
    tid_t23 = prep_t23["task_id"]
    # Accept tid_a1 (with override for test isolation) or cancel tid_a1 so tid_t23 has no dep blocker.
    _query("UPDATE tasks SET state='cancelled' WHERE task_id=?", (tid_a1,))
    _query("UPDATE tasks SET depends_on_json='[]' WHERE task_id=?", (tid_t23,))
    res_t23 = runner.execute_task(tid_t23)
    triggers_t23 = {ev["trigger_id"] for ev in _db().get_risk_ratchet(tid_t23)}
    assert {"T1", trigger} <= triggers_t23, triggers_t23
    assert res_t23.observed.risk_effective == "high"


# ── Finding 6: persisted triage snapshot prevents post-prepare drift ─────────


def test_triage_snapshot_prevents_status_and_mission_drift_after_file_deletion(env_repo: Path) -> None:
    check = {"id": "unit", "text": "unit check", "check": f"{PY} check.py"}
    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "no-drift",
            str(env_repo),
            "Adjust amount",
            risk="low",
            access="write",
            agent="writer",
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[check],
        )
    )
    assert prep["ok"], prep
    tid = prep["task_id"]
    assert prep["risk_static"] == "low"
    assert prep["risk_effective"] == "low"
    assert prep["lane"] == "fast"
    assert prep["friction_removed"]

    triage_file = resolve_paths().runs_dir / RUN / "tasks" / tid / "triage.json"
    assert triage_file.is_file()

    # Delete the target file from the main workspace AFTER prepare!
    (env_repo / "pkg" / "amount.py").unlink()

    status = json.loads(mcp.oh_bros_status(RUN))
    assert status["ok"], status
    task_view = next(t for t in status["tasks"] if t["id"] == tid)
    assert task_view["risk_static"] == "low"
    assert task_view["risk_effective"] == "low"
    assert task_view["lane"] == "fast"
    assert task_view["friction_removed"]

    mission_text = Path(status["mission_ref"]).read_text(encoding="utf-8")
    assert f"| `{tid}` | `fast` | `low` | `low` |" in mission_text

    # After an upward runtime ratchet, risk_static stays "low" while risk_effective/lane escalate!
    _db().append_risk_ratchet(RUN, tid, "A2", "low", "high", detail="lock added")
    status_after = json.loads(mcp.oh_bros_status(RUN))
    task_after = next(t for t in status_after["tasks"] if t["id"] == tid)
    assert task_after["risk_static"] == "low"
    assert task_after["risk_effective"] == "high"
    assert task_after["lane"] == "deep"

    # Legacy fallback works cleanly when triage.json is absent.
    triage_file.unlink()
    legacy_meta = compute_task_risk_meta(
        _db().get_task(tid),
        ledger=_db(),
        project_root=env_repo,
        run_dir=resolve_paths().runs_dir / RUN,
    )
    assert legacy_meta["risk_static"] == "medium"  # S6 now visible because snapshot was removed
    assert legacy_meta["risk_effective"] == "high"
    assert legacy_meta["lane"] == ProcessLane.DEEP.value


# ── Finding 7: bench.py S1-S7 exact risk_static & needs_decision assertions ──


def test_bench_quality_s1_s7_catches_downgraded_risk_static(monkeypatch: pytest.MonkeyPatch) -> None:
    from oh_bros.routing import triage as triage_mod

    # Healthy baseline passes with exact S1-S7 checks.
    healthy = bench.run_quality_suite()
    assert healthy["ok"] is True

    # Inject a regression: emit S1 signal ID as before, but downgrade risk_static to MEDIUM!
    real_triage = triage_mod.triage_task_brief

    def regressed_triage(brief: TaskBrief, *, project_root: Path | None = None, contract=None):
        res = real_triage(brief, project_root=project_root, contract=contract)
        if any(s.signal_id == "S1" for s in res.signals):
            return res.model_copy(update={"risk_static": RiskLevel.MEDIUM})
        return res

    monkeypatch.setattr(triage_mod, "triage_task_brief", regressed_triage)
    broken = bench.run_quality_suite()
    s1_row = next(r for r in broken["fixtures"] if r["id"] == "p2-01-triage-signals-s1-s7")
    assert s1_row["caught"] is False
    assert broken["ok"] is False


# ── Round-2 Part B Blocker 1: true routed family & no gateway double-counting ─


def test_r2_blocker1_runner_records_true_routed_family_and_integrator_never_double_counts_gateways(
    env_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two gateway agents wrapping the same model family C MUST count as 1 family, NEVER 2."""
    tid = _land_write(env_repo, key="gateway-task", risk="high", write_scope=["pkg/amount.py"])
    _db().append_risk_ratchet(RUN, tid, "T7", "high", "critical", detail="test tampering")

    gw1 = _agent("gw-alpha", "gateway-alpha", tiers=("flagship",), option_families=("anthropic",), adapter="codex")
    gw2 = _agent("gw-beta", "gateway-beta", tiers=("flagship",), option_families=("anthropic",), adapter="codex")
    _db().save_agent_record(gw1)
    _db().save_agent_record(gw2)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [gw1, gw2])
    monkeypatch.setattr(
        runner,
        "spawn_managed_process",
        lambda *a, **kw: _RecordedWorker([
            {
                "type": "item.completed",
                "item": {
                    "type": "agent_message",
                    "text": "## Status\ndone\n## Summary\nInspected pkg/amount.py:1.\nVerdict: pass",
                },
            },
            {"type": "turn.completed"},
        ]),
    )

    rev_ids: list[str] = []
    for key, aid in (("gw-rev-1", "gw-alpha"), ("gw-rev-2", "gw-beta")):
        prep = json.loads(
            mcp.oh_bros_prepare(
                RUN,
                key,
                str(env_repo),
                f"Gateway review {key}",
                role="verify_review",
                risk="high",
                access="read_only",
                agent=aid,
                review_target="integration",
            )
        )
        assert prep["ok"], prep
        res = runner.execute_task(prep["task_id"])
        assert res.state == TaskState.SUCCEEDED
        # Runner MUST persist true routed model family (`anthropic`), NOT gateway agent.family!
        assert res.observed.family == "anthropic"
        rev_ids.append(prep["task_id"])

    run_dir = resolve_paths().runs_dir / RUN
    gate = integrator._evaluate_release_gate(_db().get_run(RUN), run_dir, _db())
    assert gate["delivered_review_families"] == ["anthropic"]
    assert gate["delivery_gate"]["delivered_review_families"] == 1
    assert gate["delivery_gate"]["allowed"] is False
    blocked = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert blocked["ok"] is False and blocked["error"] == "release_gate_blocked"

    # Even with legacy rows where observed.family stored distinct gateway strings ("gw-alpha" / "gw-beta")
    # while task_row.family is "anthropic", integrator MUST still key by task_row.family -> 1 family!
    (resolve_paths().config_dir / "preferences.yaml").write_text(
        "perf_rollout:\n  review_plan_v2: false\n", encoding="utf-8"
    )
    for tid, legacy_obs_fam in zip(rev_ids, ("gateway-alpha", "gateway-beta"), strict=True):
        payload = json.loads(_db().get_task(tid)["result_json"])
        payload["observed"]["family"] = legacy_obs_fam
        _query("UPDATE tasks SET result_json=? WHERE task_id=?", (json.dumps(payload), tid))

    legacy_gate = integrator._evaluate_release_gate(_db().get_run(RUN), run_dir, _db())
    assert legacy_gate["delivered_review_families"] == ["anthropic"]
    assert legacy_gate["delivery_gate"]["delivered_review_families"] == 1
    assert legacy_gate["delivery_gate"]["allowed"] is False
    blocked_legacy = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert blocked_legacy["ok"] is False and blocked_legacy["error"] == "release_gate_blocked"


@pytest.mark.parametrize(
    ("task_fam", "obs_fam"),
    [
        ("openai", "anthropic"),
        ("anthropic", "openai"),
        ("", "anthropic"),
        ("unknown", "anthropic"),
        ("anthropic", ""),
        ("anthropic", "unknown"),
    ],
)
def test_r2_blocker1_integrator_rejects_writer_empty_or_unknown_in_either_family_field(
    env_repo: Path, task_fam: str, obs_fam: str
) -> None:
    """Reject a review if EITHER task_row.family OR observed.family is writer/empty/unknown."""
    _land_write(env_repo, key="med-fam", risk="medium", write_scope=["pkg/amount.py"])
    rid = _complete_integration_review(env_repo, key="rev-corrupt", agent="native:research")
    payload = json.loads(_db().get_task(rid)["result_json"])
    payload["observed"]["family"] = obs_fam
    _query("UPDATE tasks SET family=?, result_json=? WHERE task_id=?", (task_fam, json.dumps(payload), rid))

    run_dir = resolve_paths().runs_dir / RUN
    gate = integrator._evaluate_release_gate(_db().get_run(RUN), run_dir, _db())
    assert gate["delivered_review_families"] == []
    assert gate["review_task_id"] is None
    assert gate["review_ok"] is False
    blocked = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db(), override_reason=REASON)
    assert blocked["ok"] is False and blocked["error"] == "release_gate_blocked"


# ── Round-2 Part B Blocker 2: accepting an old pass must not shadow newer fail ─


@pytest.mark.parametrize(
    ("newer_body", "expected_verdict"),
    [
        ("Bug at pkg/amount.py:1.\nVerdict: fail", "fail"),
        ("Looks good.\nVerdict: pass", "unverified"),
    ],
)
def test_r2_blocker2_accepting_older_pass_never_shadows_newer_fail_or_unverified(
    env_repo: Path, newer_body: str, expected_verdict: str
) -> None:
    """Accepting an older passing review mutates updated_at, but newer created_at fail/unverified MUST win."""
    _land_write(env_repo, key="med-order", risk="medium", write_scope=["pkg/amount.py"])
    old_pass = _complete_integration_review(env_repo, key="rev-old-pass", agent="native:research")
    new_bad = _complete_integration_review(
        env_repo, key="rev-new-bad", agent="native:research", report_body=newer_body
    )

    # Ensure strictly monotonic creation timestamps and then accept the OLDER passing review
    # so old_pass.updated_at > new_bad.updated_at.
    _query("UPDATE integration_verifications SET created_at='2026-01-01T00:00:00+00:00' WHERE run_id=?", (RUN,))
    _query("UPDATE tasks SET created_at='2026-01-01T00:00:01+00:00' WHERE task_id=?", (old_pass,))
    _query("UPDATE tasks SET created_at='2026-01-01T00:00:02+00:00' WHERE task_id=?", (new_bad,))
    acc = json.loads(mcp.oh_bros_decide(RUN, old_pass, _db().get_task(old_pass)["revision"], "accept"))
    assert acc["ok"], acc
    _query("UPDATE tasks SET updated_at='2099-01-01T00:00:00+00:00' WHERE task_id=?", (old_pass,))
    assert _db().get_task(old_pass)["updated_at"] > _db().get_task(new_bad)["updated_at"]

    run_dir = resolve_paths().runs_dir / RUN
    gate = integrator._evaluate_release_gate(_db().get_run(RUN), run_dir, _db())
    assert gate["review_verdicts"] == [expected_verdict]
    assert gate["review_ok"] is False
    assert gate["delivery_gate"]["allowed"] is False

    blocked = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db(), override_reason=REASON)
    assert blocked["ok"] is False and blocked["error"] == "release_gate_blocked"
    assert "non_passing_review_verdict" in blocked["reasons"]


# ── Round-2 Part B Blocker 3: CRITICAL requires actual passing proof_row ──────


def test_r2_blocker3_critical_blocks_when_proof_row_is_none_even_with_no_checks(env_repo: Path) -> None:
    """On CRITICAL, proof_row is None (proof_passed=None) MUST produce proof_ok=False, never True."""
    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "crit-nochecks",
            str(env_repo),
            "Update amount with no checks",
            role="implement",
            risk="low",
            access="write",
            agent="writer",
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[],
        )
    )
    assert prep["ok"], prep
    tid = prep["task_id"]
    res = runner.execute_task(tid)
    assert res.state == TaskState.SUCCEEDED
    dec = json.loads(mcp.oh_bros_decide(RUN, tid, _db().get_task(tid)["revision"], "accept"))
    assert dec["ok"], dec

    # Ratchet to CRITICAL and delete integration_verifications so proof_row is None.
    _db().append_risk_ratchet(RUN, tid, "T7", "medium", "critical", detail="tampering")
    _query("DELETE FROM integration_verifications WHERE run_id=?", (RUN,))

    # Complete 2 distinct independent passing reviews (passing safety_override_reason to prepare review without proof).
    for key, aid in (("r-g", "native:research"), ("r-d", "reader-ds")):
        rp = json.loads(
            mcp.oh_bros_prepare(
                RUN,
                key,
                str(env_repo),
                f"Review {key}",
                role="verify_review",
                risk="critical",
                access="read_only",
                agent=aid,
                review_target="integration",
                safety_override_reason=REASON,
            )
        )
        assert rp["ok"], rp
        if aid.startswith("native:"):
            sub = json.loads(
                mcp.oh_bros_report_submit(
                    RUN, rp["task_id"], "## Status\ndone\n## Summary\nInspected pkg/amount.py:1.\nVerdict: pass",
                    lease_token=rp["lease_token"],
                )
            )
            assert sub["ok"], sub
        else:
            rres = runner.execute_task(rp["task_id"])
            assert rres.state == TaskState.SUCCEEDED

    run_dir = resolve_paths().runs_dir / RUN
    gate = integrator._evaluate_release_gate(_db().get_run(RUN), run_dir, _db())
    assert gate["effective_checks"] == []
    assert gate["risk_effective_final"] == "critical"
    assert gate["proof_passed"] is None
    assert gate["proof_ok"] is False
    assert gate["delivery_gate"]["allowed"] is False

    blocked = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db(), override_reason=REASON)
    assert blocked["ok"] is False and blocked["error"] == "release_gate_blocked"
    assert "missing_integration_verification" in blocked["reasons"]

    # Recording an actual passing proof_row unlocks CRITICAL!
    _db().record_integration_verification(
        RUN,
        integration_state_id=gate["state_id"],
        spec_digest=gate["spec_digest"],
        passed=True,
        checks=[],
    )
    proof_created = _query(
        "SELECT created_at FROM integration_verifications WHERE run_id=? ORDER BY id DESC LIMIT 1", (RUN,)
    )[0]["created_at"]
    _query("UPDATE tasks SET created_at=? WHERE run_id=? AND role='verify_review'", (proof_created, RUN))
    gate_ok = integrator._evaluate_release_gate(_db().get_run(RUN), run_dir, _db())
    assert gate_ok["proof_passed"] is True and gate_ok["proof_ok"] is True
    applied = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert applied["ok"] is True


# ── Round-2 Part B High 4: override_reason never waives 0 reviews on MEDIUM ───


def test_r2_high4_override_never_waives_zero_reviews_or_failing_verdict_on_medium_but_preserves_proof_waiver(
    env_repo: Path,
) -> None:
    """On MEDIUM, override_reason MUST NOT waive 0 reviews or a failing review verdict."""
    _land_write(env_repo, key="med-ov", risk="medium", write_scope=["pkg/amount.py"])

    # 0 independent reviews -> HARD BLOCKED even with override_reason!
    blocked0 = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db(), override_reason=REASON)
    assert blocked0["ok"] is False and blocked0["error"] == "release_gate_blocked"
    assert "missing_independent_review" in blocked0["reasons"]

    # Complete 1 passing independent review AND 1 failing review from another family -> BLOCKED even with override!
    _complete_integration_review(env_repo, key="rev-pass-ds", agent="reader-ds")
    failing_tid = _complete_integration_review(
        env_repo,
        key="rev-fail-native",
        agent="native:research",
        report_body="Bug in pkg/amount.py:1.\nVerdict: fail",
    )
    blocked_fail = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db(), override_reason=REASON)
    assert blocked_fail["ok"] is False and blocked_fail["error"] == "release_gate_blocked"
    assert "non_passing_review_verdict" in blocked_fail["reasons"]

    # Cancel failing review, remove proof_row -> STILL blocked even with override_reason (missing proof is never waived)!
    cancel = json.loads(
        mcp.oh_bros_decide(RUN, failing_tid, _db().get_task(failing_tid)["revision"], "cancel")
    )
    assert cancel["ok"], cancel
    proof_rows = _query("SELECT * FROM integration_verifications WHERE run_id=?", (RUN,))
    assert proof_rows
    _query("DELETE FROM integration_verifications WHERE run_id=?", (RUN,))
    blocked_noproof = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert blocked_noproof["ok"] is False and blocked_noproof["error"] == "release_gate_blocked"

    blocked_noproof_override = integrator.apply_run_to_main(
        RUN, mode="apply", ledger=_db(), override_reason=REASON
    )
    assert blocked_noproof_override["ok"] is False and blocked_noproof_override["error"] == "release_gate_blocked"
    assert "missing_integration_verification" in blocked_noproof_override["reasons"]

    # Restoring the passing verification proof unlocks apply cleanly.
    p = proof_rows[0]
    _db().record_integration_verification(
        RUN,
        integration_state_id=p["integration_state_id"],
        spec_digest=p["spec_digest"],
        passed=True,
        checks=json.loads(p["checks_json"]),
    )
    _query("UPDATE integration_verifications SET created_at=? WHERE run_id=?", (p["created_at"], RUN))
    allowed = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert allowed["ok"] is True


# ── Round-2 Part B High 5a: CRITICAL CONTINUE exact-slug match ────────────────


def test_r2_high5a_decide_continue_critical_requires_exact_stored_model_option(
    env_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CONTINUE on CRITICAL MUST NOT fall back to a different catalog model on the same channel."""
    old_opt = ModelOption(
        slug="legacy-workhorse",
        family="anthropic",
        provider="anthropic",
        provider_channel="default",
        tier="workhorse",
        tier_src="explicit",
        credential="verified",
        efforts=["medium", "high"],
    )
    multi_before = AgentRecord(
        agent_id="multi-cli",
        display_name="multi-cli",
        vendor="anthropic",
        family="anthropic",
        executor="cli",
        selected_binary=sys.executable,
        health="L3",
        auth_state="verified",
        capabilities=["code_read", "code_write", "resume", "shell"],
        model_options=[old_opt],
        default_model=old_opt.slug,
        efforts=["medium", "high"],
    )
    _db().save_agent_record(multi_before)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [multi_before])

    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "crit-removed-model",
            str(env_repo),
            "Explore module",
            role="explore",
            risk="low",
            access="read_only",
            agent="multi-cli",
        )
    )
    assert prep["ok"], prep
    tid = prep["task_id"]
    assert _db().get_task(tid)["model"] == "legacy-workhorse"
    _db().append_risk_ratchet(RUN, tid, "T7", "low", "critical", detail="escalated")

    # Replace catalog option on the SAME provider_channel="default" with a NEW flagship+xhigh model;
    # "legacy-workhorse" is now missing from model_options -> CONTINUE MUST be rejected!
    new_opt = ModelOption(
        slug="replacement-flagship",
        family="anthropic",
        provider="anthropic",
        provider_channel="default",
        tier="flagship",
        tier_src="explicit",
        credential="verified",
        efforts=["high", "xhigh"],
    )
    multi_after = multi_before.model_copy(
        update={"model_options": [new_opt], "default_model": new_opt.slug, "efforts": ["high", "xhigh"]}
    )
    _db().save_agent_record(multi_after)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [multi_after])

    rejected = json.loads(mcp.oh_bros_decide(RUN, tid, _db().get_task(tid)["revision"], "continue"))
    assert rejected["ok"] is False
    assert "reroute" in rejected["error"].lower()


# ── Round-2 Part B High 5b: runner auto inner-heal stops on CRITICAL < xhigh ──


def test_r2_high5b_runner_stops_inner_heal_when_ratcheted_to_critical_below_xhigh(
    env_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If round 1 ratchets risk to CRITICAL while effort < xhigh, inner-heal MUST stop cleanly."""
    codex_writer = _agent("codex-crit-ih", "openai", adapter="codex", efforts=("high", "xhigh"))
    _db().save_agent_record(codex_writer)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [codex_writer])
    check = {"id": "unit", "text": "unit check", "check": f"{PY} check.py"}

    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "crit-no-ih",
            str(env_repo),
            "Adjust auth flow",
            risk="high",
            effort="high",
            access="write",
            agent="codex-crit-ih",
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[check],
            max_inner_heal=2,
            override_reason="start high",
        )
    )
    assert prep["ok"], prep
    tid = prep["task_id"]
    assert _db().get_task(tid)["effort"] == "high"

    rounds = {"n": 0}

    def fake_spawn(argv, **kwargs):
        rounds["n"] += 1
        work = Path(kwargs["cwd"])
        (work / "pkg" / "amount.py").write_text(f"VALUE = {rounds['n'] + 10}\n", encoding="utf-8")
        return _RecordedWorker([
            {"type": "thread.started", "thread_id": "sess-crit-ih"},
            {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n## Summary\nok"}},
            {"type": "turn.completed"},
        ])

    def fake_verify(**kwargs):
        _db().append_risk_ratchet(RUN, tid, "T6", "high", "critical", detail="HEAD moved during verification")
        return verifier.VerificationSummary(
            all_passed=False,
            checks=[
                VerificationCheckResult(
                    id="unit", cmd=check["check"], exit_code=1, passed=False, excerpt="FAILED test_one"
                )
            ],
            newly_failed_cases=["tests/test_amount.py::test_one"],
        )

    monkeypatch.setattr(runner, "spawn_managed_process", fake_spawn)
    monkeypatch.setattr(runner, "verify_with_frozen_overlay", fake_verify)

    res = runner.execute_task(tid)
    # T6 escalated HIGH -> CRITICAL on round 1 while effort="high" < "xhigh": MUST NOT run round 2!
    assert rounds["n"] == 1
    assert res.state == TaskState.FAILED
    assert res.observed.inner_heal_rounds == 0
    assert res.observed.risk_effective == "critical"
    assert _db().get_effective_risk(tid, default_risk="high") == "critical"


# ── Round-2 Part B High 6: reverted_untracked .py triggers A3 -> HIGH ─────────


def test_r2_high6_runner_scans_reverted_untracked_python_body_for_a3_ratchet(
    env_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Out-of-scope untracked .py containing subprocess.run MUST trigger A3 -> HIGH even after revert."""
    codex_writer = _agent("codex-untracked", "openai", adapter="codex")
    _db().save_agent_record(codex_writer)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [codex_writer])
    check = {"id": "unit", "text": "unit check", "check": f"{PY} check.py"}

    def spawn_with_untracked(argv, **kwargs):
        work = Path(kwargs["cwd"])
        (work / "pkg" / "amount.py").write_text("VALUE = 2\n", encoding="utf-8")
        # Private-only untracked out-of-scope Python file executing subprocess.run (isolates A3 without A1!).
        (work / "pkg" / "_sneaky.py").write_text(
            "import subprocess\n_proc = subprocess.run(['echo', 'hi'], check=False)\n",
            encoding="utf-8",
        )
        return _RecordedWorker([
            {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n## Summary\ndone"}},
            {"type": "turn.completed"},
        ])

    monkeypatch.setattr(runner, "spawn_managed_process", spawn_with_untracked)
    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "reverted-untracked-a3",
            str(env_repo),
            "Adjust amount only",
            risk="low",
            access="write",
            agent="codex-untracked",
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[check],
            max_inner_heal=0,
        )
    )
    assert prep["ok"], prep
    tid = prep["task_id"]
    res = runner.execute_task(tid)
    assert "pkg/_sneaky.py" in res.observed.reverted_violations
    triggers = {ev["trigger_id"] for ev in _db().get_risk_ratchet(tid)}
    assert {"T1", "A3"} <= triggers, triggers
    assert res.observed.risk_effective == "high"
    assert _db().get_effective_risk(tid, default_risk="low") == "high"


# ── Round-2 Part B High 7: standard unified diff A5 & lossless delta pack ─────


def test_r2_high7_delta_eligibility_catches_standard_unified_diff_a5_and_pack_preserves_proof() -> None:
    """Standard unified diff (no `diff --git`) removing a test assert MUST trigger A5 and block delta."""
    std_diff = "\n".join(
        unified_diff(
            ["def test_amount():", "    assert amount(1) == 1"],
            ["def test_amount():", "    pass"],
            fromfile="a/tests/test_amount.py",
            tofile="b/tests/test_amount.py",
            lineterm="",
        )
    )
    assert "diff --git" not in std_diff

    decision = check_delta_rereview_eligibility(
        round_index=1,
        prev_spec_digest="d1",
        cur_spec_digest="d1",
        prev_files=["pkg/amount.py", "tests/test_amount.py"],
        delta_files=["tests/test_amount.py"],
        delta_loc=2,
        prev_findings_count=1,
        prev_was_full_unsharded=True,
        delta_diff_text=std_diff,
        prev_risk=RiskLevel.MEDIUM,
    )
    assert decision.eligible is False
    assert decision.session_mode == "full_cumulative_review"
    assert "A5" in decision.triggered_ast_signals

    # build_delta_rereview_pack MUST keep Prior Findings, Regression Proof, and Delta Diff
    # ahead of huge Cumulative Hunks, explicitly mark truncation, and obey max_chars strictly.
    huge_cum = "\n".join(f"+line_{i} = {i}" for i in range(500))
    pack = build_delta_rereview_pack(
        prior_findings=["pkg/amount.py:1 - negative value accepted"],
        delta_diff="diff --git a/pkg/amount.py b/pkg/amount.py\n+assert x >= 0",
        cumulative_hunks=huge_cum,
        regression_proof="red_to_green: tests/test_amount.py::test_non_negative PASSED",
        max_chars=700,
    )
    assert len(pack) <= 700
    assert "negative value accepted" in pack
    assert "red_to_green: tests/test_amount.py::test_non_negative PASSED" in pack
    assert "+assert x >= 0" in pack
    assert "... [truncated]" in pack
    assert pack.index("## Red-to-Green Regression Proof") < pack.index("## Cumulative Hunks")
    for tiny in (0, 10, 40, 80):
        assert len(
            build_delta_rereview_pack(
                prior_findings=["f1"],
                delta_diff="+x = 1",
                cumulative_hunks=huge_cum,
                regression_proof="proof",
                max_chars=tiny,
            )
        ) <= tiny


# ── Round-2 Part B Medium 8: fail-closed triage.json write ────────────────────


def test_r2_medium8_prepare_fails_closed_when_triage_snapshot_write_raises_oserror(
    env_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """oh_bros_prepare MUST fail closed with an error if triage.json cannot be persisted."""
    def boom(*args, **kwargs):
        raise OSError("simulated disk full")

    monkeypatch.setattr(mcp, "write_task_triage_snapshot", boom)
    check = {"id": "unit", "text": "unit check", "check": f"{PY} check.py"}
    reply = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "triage-write-fail",
            str(env_repo),
            "Adjust amount",
            risk="low",
            access="write",
            agent="writer",
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[check],
        )
    )
    assert reply["ok"] is False
    assert "simulated disk full" in reply["error"]
    assert _db().find_task_by_request(RUN, "triage-write-fail") is None


# ── Round-2 Part B Medium 9: bench S1-S7 checks BOTH False and True decisions ─


def test_r2_medium9_bench_s1_s7_catches_false_positive_and_false_negative_needs_decision(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """bench S1-S7 MUST fail if S1-S6 falsely sets requires_needs_decision=True OR S7 sets False."""
    from oh_bros.routing import triage as triage_mod

    real_triage = triage_mod.triage_task_brief

    def false_positive_s1(brief: TaskBrief, *, project_root: Path | None = None, contract=None):
        res = real_triage(brief, project_root=project_root, contract=contract)
        if any(s.signal_id == "S1" for s in res.signals):
            return res.model_copy(update={"requires_needs_decision": True})
        return res

    monkeypatch.setattr(triage_mod, "triage_task_brief", false_positive_s1)
    fp_report = bench.run_quality_suite()
    fp_row = next(r for r in fp_report["fixtures"] if r["id"] == "p2-01-triage-signals-s1-s7")
    assert fp_row["caught"] is False
    assert fp_report["ok"] is False

    def false_negative_s7(brief: TaskBrief, *, project_root: Path | None = None, contract=None):
        res = real_triage(brief, project_root=project_root, contract=contract)
        if any(s.signal_id == "S7" for s in res.signals):
            return res.model_copy(update={"requires_needs_decision": False})
        return res

    monkeypatch.setattr(triage_mod, "triage_task_brief", false_negative_s7)
    fn_report = bench.run_quality_suite()
    fn_row = next(r for r in fn_report["fixtures"] if r["id"] == "p2-01-triage-signals-s1-s7")
    assert fn_row["caught"] is False
    assert fn_report["ok"] is False


# ── Round-3 Part B Finding 1: override_reason NEVER bypasses missing proof ────


@pytest.mark.parametrize("risk", ["low", "medium"])
def test_r3_1_override_never_bypasses_missing_verification_proof_on_low_or_medium(
    env_repo: Path, risk: str
) -> None:
    """Deleting integration_verifications MUST block apply even on LOW/MEDIUM with override_reason."""
    _land_write(env_repo, key=f"r3-proof-{risk}", risk=risk, write_scope=["pkg/amount.py"])
    _complete_integration_review(env_repo, key=f"r3-rev-{risk}", agent="native:research")

    _query("DELETE FROM integration_verifications WHERE run_id=?", (RUN,))
    blocked = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db(), override_reason=REASON)
    assert blocked["ok"] is False
    assert blocked["error"] == "release_gate_blocked"
    assert "missing_integration_verification" in blocked["reasons"]
    assert "full verification did not pass" in blocked["missing_requirements"]
    assert (env_repo / "pkg" / "amount.py").read_text(encoding="utf-8") == "VALUE = 1\n"


# ── Round-3 Part B Finding 2: triage.json OSError rollback & replay fail-closed


def test_r3_2_prepare_rolls_back_on_triage_oserror_and_replay_enforces_triage_snapshot(
    env_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """triage.json write OSError must clean up the PREPARED row; replay must enforce triage.json."""
    real_write = mcp.write_task_triage_snapshot
    should_fail = {"flag": True}

    def flaky_write(*args, **kwargs):
        if should_fail["flag"]:
            raise OSError("disk full on triage.json")
        return real_write(*args, **kwargs)

    monkeypatch.setattr(mcp, "write_task_triage_snapshot", flaky_write)
    check = {"id": "unit", "text": "unit check", "check": f"{PY} check.py"}
    args = (RUN, "r3-triage-rollback", str(env_repo), "Adjust amount")
    kwargs = dict(
        risk="low",
        access="write",
        agent="writer",
        write_scope=["pkg/amount.py"],
        acceptance_criteria=[check],
    )

    first = json.loads(mcp.oh_bros_prepare(*args, **kwargs))
    assert first["ok"] is False and "disk full" in first["error"]
    # No orphaned PREPARED row or scope lease left behind!
    assert _db().find_task_by_request(RUN, "r3-triage-rollback") is None
    assert _query("SELECT * FROM scope_leases WHERE run_id=?", (RUN,)) == []

    # Retrying with the SAME request_id while disk is still failing MUST STILL fail (no false replay!).
    second = json.loads(mcp.oh_bros_prepare(*args, **kwargs))
    assert second["ok"] is False and "disk full" in second["error"]
    assert _db().find_task_by_request(RUN, "r3-triage-rollback") is None

    # Once disk recovers, retry creates the task cleanly with triage.json on disk.
    should_fail["flag"] = False
    created = json.loads(mcp.oh_bros_prepare(*args, **kwargs))
    assert created["ok"] is True and created["created"] is True
    tid = created["task_id"]
    triage_file = resolve_paths().runs_dir / RUN / "tasks" / tid / "triage.json"
    assert triage_file.is_file()

    # Delete triage.json and simulate disk full again -> idempotent replay MUST fail closed!
    triage_file.unlink()
    should_fail["flag"] = True
    replay_fail = json.loads(mcp.oh_bros_prepare(*args, **kwargs))
    assert replay_fail["ok"] is False and "disk full" in replay_fail["error"]
    assert not triage_file.exists()

    # Once writable again, idempotent replay recreates triage.json before returning ok=True!
    should_fail["flag"] = False
    replay_ok = json.loads(mcp.oh_bros_prepare(*args, **kwargs))
    assert replay_ok["ok"] is True and replay_ok["created"] is False
    assert triage_file.is_file()


# ── Round-3 Part B Finding 3: CRITICAL CONTINUE fails closed if agent missing ─


def test_r3_3_decide_continue_critical_fails_closed_when_agent_missing_from_discovery_and_ledger(
    env_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If agent is absent from BOTH discovery and ledger, CRITICAL CONTINUE MUST fail closed."""
    ephemeral = _agent("ephemeral-cli", "anthropic", tiers=("flagship",), efforts=("high", "xhigh"))
    _db().save_agent_record(ephemeral)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [ephemeral])

    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "r3-crit-missing-agent",
            str(env_repo),
            "Inspect critical flow",
            role="explore",
            risk="critical",
            effort="xhigh",
            access="read_only",
            agent="ephemeral-cli",
        )
    )
    assert prep["ok"], prep
    tid = prep["task_id"]
    assert _db().get_task(tid)["tier"] == "flagship"
    assert _db().get_task(tid)["effort"] == "xhigh"

    # Remove the agent from BOTH discovery and SQLite agents_cache -> cur_agent is None!
    _query("DELETE FROM agents_cache WHERE agent_id=?", ("ephemeral-cli",))
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [])

    rejected = json.loads(mcp.oh_bros_decide(RUN, tid, _db().get_task(tid)["revision"], "continue"))
    assert rejected["ok"] is False
    assert "reroute" in rejected["error"].lower()


# ── Round-3 Part B Finding 4: runner CRITICAL inner-heal ignores brief.effort ─


def test_r3_4_runner_blocks_critical_inner_heal_when_routed_effort_empty_despite_brief_xhigh(
    env_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When persisted task_row.effort is NULL/empty, brief.effort='xhigh' MUST NOT unlock CRITICAL inner-heal."""
    codex_writer = _agent("codex-null-eff", "openai", adapter="codex", efforts=("high", "xhigh"))
    _db().save_agent_record(codex_writer)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [codex_writer])
    check = {"id": "unit", "text": "unit check", "check": f"{PY} check.py"}

    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "r3-null-effort-ih",
            str(env_repo),
            "Adjust auth flow",
            risk="high",
            effort="xhigh",
            access="write",
            agent="codex-null-eff",
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[check],
            max_inner_heal=2,
        )
    )
    assert prep["ok"], prep
    tid = prep["task_id"]
    assert TaskBrief.model_validate_json(_db().get_task(tid)["brief_json"]).effort == "xhigh"
    # Simulate an agent/route whose persisted routed effort column is NULL despite brief.effort='xhigh'.
    _query("UPDATE tasks SET effort=NULL WHERE task_id=?", (tid,))
    assert _db().get_task(tid)["effort"] is None

    rounds = {"n": 0}

    def fake_spawn(argv, **kwargs):
        rounds["n"] += 1
        work = Path(kwargs["cwd"])
        (work / "pkg" / "amount.py").write_text(f"VALUE = {rounds['n'] + 20}\n", encoding="utf-8")
        return _RecordedWorker([
            {"type": "thread.started", "thread_id": "sess-null-eff"},
            {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n## Summary\nok"}},
            {"type": "turn.completed"},
        ])

    def fake_verify(**kwargs):
        _db().append_risk_ratchet(RUN, tid, "T6", "high", "critical", detail="HEAD moved during verification")
        return verifier.VerificationSummary(
            all_passed=False,
            checks=[
                VerificationCheckResult(
                    id="unit", cmd=check["check"], exit_code=1, passed=False, excerpt="FAILED test_one"
                )
            ],
            newly_failed_cases=["tests/test_amount.py::test_one"],
        )

    monkeypatch.setattr(runner, "spawn_managed_process", fake_spawn)
    monkeypatch.setattr(runner, "verify_with_frozen_overlay", fake_verify)

    res = runner.execute_task(tid)
    # T6 escalated HIGH -> CRITICAL on round 1 while persisted task_row.effort is NULL -> MUST NOT inner-heal!
    assert rounds["n"] == 1
    assert res.state == TaskState.FAILED
    assert res.observed.inner_heal_rounds == 0
    assert res.observed.risk_effective == "critical"


# ── Round-3 Part B Finding 5: spaced test paths in delta re-review diff ───────


@pytest.mark.parametrize("diff_format", ["unified", "git", "headerless"])
def test_r3_5_delta_eligibility_catches_a5_in_spaced_test_path_across_diff_formats(diff_format: str) -> None:
    """Removing an assert in `tests/test invoice.py` MUST trigger A5 -> HIGH and block delta re-review."""
    spaced = "tests/test invoice.py"
    std_diff = "\n".join(
        unified_diff(
            ["def test_invoice():", "    assert invoice_total() == 10"],
            ["def test_invoice():", "    pass"],
            fromfile=f"a/{spaced}",
            tofile=f"b/{spaced}",
            lineterm="",
        )
    )
    if diff_format == "unified":
        patch = std_diff
    elif diff_format == "git":
        patch = f"diff --git a/{spaced} b/{spaced}\n{std_diff}"
    else:
        patch = "\n".join(line for line in std_diff.splitlines() if not line.startswith(("--- ", "+++ ")))

    decision = check_delta_rereview_eligibility(
        round_index=1,
        prev_spec_digest="d1",
        cur_spec_digest="d1",
        prev_files=["pkg/amount.py", spaced],
        delta_files=[spaced],
        delta_loc=2,
        prev_findings_count=1,
        prev_was_full_unsharded=True,
        delta_diff_text=patch,
        prev_risk=RiskLevel.MEDIUM,
    )
    assert decision.eligible is False
    assert decision.session_mode == "full_cumulative_review"
    assert "A5" in decision.triggered_ast_signals


# ── Round-3 Part B Finding 6: large & capped reverted untracked .py files ─────


def test_r3_6_reverted_untracked_large_and_capped_python_files_escalate_to_high(
    env_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reverted untracked `.py` >512 KiB must scan trailing subprocess.run; >4 MiB cap must escalate to HIGH."""
    codex_writer = _agent("codex-big-untracked", "openai", adapter="codex")
    _db().save_agent_record(codex_writer)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [codex_writer])
    check = {"id": "unit", "text": "unit check", "check": f"{PY} check.py"}

    # Part A: ~600 KiB untracked .py (> old 512 KiB limit, < new 4 MiB limit; <500 lines so T3 does NOT mask A3).
    pad_600k = ("# " + ("x" * 1998) + "\n") * 300
    assert len(pad_600k.encode("utf-8")) > 512_000
    assert len(pad_600k.splitlines()) < 500

    def spawn_600k(argv, **kwargs):
        work = Path(kwargs["cwd"])
        (work / "pkg" / "amount.py").write_text("VALUE = 2\n", encoding="utf-8")
        (work / "pkg" / "_big_sneaky.py").write_text(
            pad_600k + "import subprocess\n_p = subprocess.run(['echo', 'tail'], check=False)\n",
            encoding="utf-8",
        )
        return _RecordedWorker([
            {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n## Summary\ndone"}},
            {"type": "turn.completed"},
        ])

    monkeypatch.setattr(runner, "spawn_managed_process", spawn_600k)
    prep_a = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "r3-untracked-600k",
            str(env_repo),
            "Adjust amount only",
            risk="low",
            access="write",
            agent="codex-big-untracked",
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[check],
            max_inner_heal=0,
        )
    )
    assert prep_a["ok"], prep_a
    tid_a = prep_a["task_id"]
    res_a = runner.execute_task(tid_a)
    assert "pkg/_big_sneaky.py" in res_a.observed.reverted_violations
    assert res_a.observed.risk_effective == "high"
    ratchet_a = _db().get_risk_ratchet(tid_a)
    assert any(ev["trigger_id"] == "A3" for ev in ratchet_a), ratchet_a
    assert not any(ev["trigger_id"] == "T3" for ev in ratchet_a), ratchet_a

    # Cancel tid_a so the second write task can use the same scope cleanly.
    _query("UPDATE tasks SET state='cancelled' WHERE task_id=?", (tid_a,))

    # Part B: >4 MiB untracked .py exceeding the scan cap (<500 lines so T3 does NOT mask A3) -> truncated=True -> A3 HIGH!
    pad_4m = ("# " + ("y" * 21_998) + "\n") * 200
    assert len(pad_4m.encode("utf-8")) > 4 * 1024 * 1024
    assert len(pad_4m.splitlines()) < 500

    def spawn_over_cap(argv, **kwargs):
        work = Path(kwargs["cwd"])
        (work / "pkg" / "amount.py").write_text("VALUE = 3\n", encoding="utf-8")
        (work / "pkg" / "_huge_sneaky.py").write_text(
            pad_4m + "import subprocess\n_p = subprocess.run(['echo', 'overcap'], check=False)\n",
            encoding="utf-8",
        )
        return _RecordedWorker([
            {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n## Summary\ndone"}},
            {"type": "turn.completed"},
        ])

    monkeypatch.setattr(runner, "spawn_managed_process", spawn_over_cap)
    prep_b = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "r3-untracked-overcap",
            str(env_repo),
            "Adjust amount only",
            risk="low",
            access="write",
            agent="codex-big-untracked",
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[check],
            max_inner_heal=0,
        )
    )
    assert prep_b["ok"], prep_b
    tid_b = prep_b["task_id"]
    res_b = runner.execute_task(tid_b)
    assert "pkg/_huge_sneaky.py" in res_b.observed.reverted_violations
    assert res_b.observed.risk_effective == "high"
    ratchet_b = _db().get_risk_ratchet(tid_b)
    assert any(
        ev["trigger_id"] == "A3" and "exceeded scan cap" in ev["detail"]
        for ev in ratchet_b
    ), ratchet_b
    assert not any(ev["trigger_id"] == "T3" for ev in ratchet_b), ratchet_b

    # Direct helper check: unreadable file also returns truncated=True (fail-closed).
    attempt_dir = tmp_path / "attempt_unreadable"
    target = attempt_dir / "reverted_untracked" / "pkg" / "_err.py"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("x = 1\n", encoding="utf-8")
    real_open = Path.open

    def fail_open(self: Path, *a, **kw):
        if self == target:
            raise OSError("unreadable backup")
        return real_open(self, *a, **kw)

    monkeypatch.setattr(Path, "open", fail_open)
    diff_out, was_truncated = runner._synthesize_reverted_untracked_diffs(attempt_dir, ["pkg/_err.py"])
    assert diff_out == ""
    assert was_truncated is True


# ── Round-4 Part B Finding 1: cleanup never strips claimed RUNNING task ───────


def test_r4_1_cleanup_aborted_prepared_task_preserves_claimed_running_task(
    env_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Concurrent runner claim PREPARED -> RUNNING before triage OSError MUST keep tasks/leases/ratchet intact."""
    captured: dict[str, str] = {}

    def claim_then_fail_triage(run_dir: Path, task_id: str, snapshot: dict) -> Path:
        captured["task_id"] = task_id
        attempt, _slot = _db().claim_task_attempt(
            task_id=task_id,
            account_key="writer:default",
            pid=os.getpid(),
        )
        assert attempt == 1
        raise OSError("simulated disk full after concurrent claim")

    monkeypatch.setattr(mcp, "write_task_triage_snapshot", claim_then_fail_triage)
    check = {"id": "unit", "text": "unit check", "check": f"{PY} check.py"}
    reply = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "r4-claimed-race",
            str(env_repo),
            "Rotate auth token",
            risk="low",
            access="write",
            agent="writer",
            write_scope=["pkg/auth.py"],
            acceptance_criteria=[check],
        )
    )
    assert reply["ok"] is False
    assert "simulated disk full" in reply["error"]
    tid = captured["task_id"]

    # Task was already claimed (RUNNING, attempt=1, revision=2) -> tasks, scope_leases, risk_ratchet MUST stay intact!
    task_row = _db().get_task(tid)
    assert task_row is not None
    assert task_row["state"] == TaskState.RUNNING.value
    assert task_row["attempt"] == 1
    assert task_row["revision"] == 2
    leases = _query("SELECT * FROM scope_leases WHERE task_id = ?", (tid,))
    assert len(leases) >= 1, leases
    ratchets = _db().get_risk_ratchet(tid)
    assert any(ev["trigger_id"] == "S1" for ev in ratchets), ratchets

    # Direct invocation of _cleanup_aborted_prepared_task MUST also be a no-op on the claimed task.
    mcp._cleanup_aborted_prepared_task(_db(), tid, resolve_paths().runs_dir / RUN)
    assert _db().get_task(tid) is not None
    assert len(_query("SELECT * FROM scope_leases WHERE task_id = ?", (tid,))) == len(leases)
    assert len(_db().get_risk_ratchet(tid)) == len(ratchets)


# ── Round-4 Part B Finding 2: missing backup dir or file escalates to HIGH ────


@pytest.mark.parametrize("missing_mode", ["missing_dir", "missing_file"])
def test_r4_2_missing_reverted_untracked_backup_dir_or_file_escalates_to_high(
    env_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, missing_mode: str
) -> None:
    """Missing reverted_untracked dir OR missing backed .py file MUST return truncated=True and escalate LOW -> HIGH."""
    # Direct helper verification first.
    direct_dir = tmp_path / f"direct_{missing_mode}"
    direct_dir.mkdir(parents=True, exist_ok=True)
    if missing_mode == "missing_file":
        (direct_dir / "reverted_untracked").mkdir(parents=True, exist_ok=True)
    diff_out, was_truncated = runner._synthesize_reverted_untracked_diffs(direct_dir, ["extra.py"])
    assert diff_out == ""
    assert was_truncated is True

    # End-to-end runner verification: LOW task with T1 MUST escalate all the way to HIGH (never stop at MEDIUM).
    codex_writer = _agent(f"codex-missing-{missing_mode}", "openai", adapter="codex")
    _db().save_agent_record(codex_writer)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [codex_writer])
    check = {"id": "unit", "text": "unit check", "check": f"{PY} check.py"}

    def spawn_extra(argv, **kwargs):
        work = Path(kwargs["cwd"])
        (work / "pkg" / "amount.py").write_text("VALUE = 2\n", encoding="utf-8")
        (work / "extra.py").write_text("HARMLESS = 1\n", encoding="utf-8")
        return _RecordedWorker([
            {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n## Summary\ndone"}},
            {"type": "turn.completed"},
        ])

    real_enforce = runner.enforce_and_revert_out_of_scope

    def enforce_and_drop_backup(*args, **kwargs):
        res = real_enforce(*args, **kwargs)
        backup_dir = Path(kwargs["attempt_dir"]) / "reverted_untracked"
        if missing_mode == "missing_dir":
            if backup_dir.exists():
                shutil.rmtree(backup_dir)
        else:
            backed = backup_dir / "extra.py"
            if backed.exists():
                backed.unlink()
            assert backup_dir.is_dir()
        return res

    monkeypatch.setattr(runner, "spawn_managed_process", spawn_extra)
    monkeypatch.setattr(runner, "enforce_and_revert_out_of_scope", enforce_and_drop_backup)

    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            f"r4-missing-{missing_mode}",
            str(env_repo),
            "Adjust amount only",
            risk="low",
            access="write",
            agent=codex_writer.agent_id,
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[check],
            max_inner_heal=0,
        )
    )
    assert prep["ok"], prep
    tid = prep["task_id"]
    res = runner.execute_task(tid)
    assert "extra.py" in res.observed.reverted_violations
    assert res.observed.risk_effective == "high"
    assert _db().get_effective_risk(tid, default_risk="low") == "high"
    ratchet = _db().get_risk_ratchet(tid)
    triggers = {ev["trigger_id"] for ev in ratchet}
    assert {"T1", "A3"} <= triggers, ratchet
    assert "T3" not in triggers, ratchet


# ── Round-4 Part B Finding 3: spaced diff --git never suppresses root file ────


def test_r4_3_spaced_diff_git_header_never_suppresses_reverted_untracked_root_file(
    env_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`diff --git a/src b/extra.py b/src b/extra.py` MUST NOT mark root `extra.py` as already scanned."""
    pad_4m = ("# " + ("z" * 21_998) + "\n") * 200
    assert len(pad_4m.encode("utf-8")) > 4 * 1024 * 1024
    assert len(pad_4m.splitlines()) < 500

    # Direct helper check: spaced header records `src b/extra.py`, NEVER root `extra.py`.
    direct_attempt = tmp_path / "attempt_spaced"
    backed_root = direct_attempt / "reverted_untracked" / "extra.py"
    backed_root.parent.mkdir(parents=True, exist_ok=True)
    backed_root.write_text(pad_4m + "ROOT_MARKER = 1\n", encoding="utf-8")
    existing_diff = (
        "diff --git a/src b/extra.py b/src b/extra.py\n"
        "--- a/src b/extra.py\n"
        "+++ b/src b/extra.py\n"
        "@@ -1 +1 @@\n"
        "-X = 1\n"
        "+X = 2\n"
    )
    diff_out, was_truncated = runner._synthesize_reverted_untracked_diffs(
        direct_attempt,
        ["extra.py"],
        existing_diff_text=existing_diff,
    )
    assert was_truncated is True
    assert "+++ b/extra.py" in diff_out
    # Conversely, the actual tracked spaced path `src b/extra.py` IS recognized as already scanned.
    spaced_diff, spaced_trunc = runner._synthesize_reverted_untracked_diffs(
        direct_attempt,
        ["src b/extra.py"],
        existing_diff_text=existing_diff,
    )
    assert spaced_diff == ""
    assert spaced_trunc is False

    # End-to-end runner check: tracked `src b/extra.py` + >4 MiB untracked root `extra.py` -> HIGH via A3!
    spaced_file = env_repo / "src b" / "extra.py"
    spaced_file.parent.mkdir(parents=True, exist_ok=True)
    spaced_file.write_text("X = 1\n", encoding="utf-8")
    git(env_repo, "add", "src b/extra.py")
    git(env_repo, "commit", "-m", "add tracked file with space and b/ in path")

    codex_writer = _agent("codex-spaced-diff", "openai", adapter="codex")
    _db().save_agent_record(codex_writer)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [codex_writer])
    check = {"id": "unit", "text": "unit check", "check": f"{PY} check.py"}

    def spawn_spaced_and_root(argv, **kwargs):
        work = Path(kwargs["cwd"])
        (work / "pkg" / "amount.py").write_text("VALUE = 2\n", encoding="utf-8")
        (work / "src b" / "extra.py").write_text("X = 2\n", encoding="utf-8")
        (work / "extra.py").write_text(pad_4m + "ROOT_VAL = 1\n", encoding="utf-8")
        return _RecordedWorker([
            {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n## Summary\ndone"}},
            {"type": "turn.completed"},
        ])

    monkeypatch.setattr(runner, "spawn_managed_process", spawn_spaced_and_root)
    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "r4-spaced-diff-header",
            str(env_repo),
            "Adjust amount only",
            risk="low",
            access="write",
            agent="codex-spaced-diff",
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[check],
            max_inner_heal=0,
        )
    )
    assert prep["ok"], prep
    tid = prep["task_id"]
    res = runner.execute_task(tid)
    assert "src b/extra.py" in res.observed.reverted_violations
    assert "extra.py" in res.observed.reverted_violations
    assert res.observed.reverted_patch_ref is not None
    patch_text = Path(res.observed.reverted_patch_ref).read_text(encoding="utf-8", errors="replace")
    assert "diff --git a/src b/extra.py b/src b/extra.py" in patch_text
    assert "+++ b/src b/extra.py" in patch_text
    assert res.observed.risk_effective == "high"
    assert _db().get_effective_risk(tid, default_risk="low") == "high"
    ratchet = _db().get_risk_ratchet(tid)
    assert any(ev["trigger_id"] == "A3" and "exceeded scan cap" in ev["detail"] for ev in ratchet), ratchet
    assert not any(ev["trigger_id"] == "T3" for ev in ratchet), ratchet


# ── Round-5 Part B Finding 1: LOW checkless apply requires current passing proof ─


def test_r5_1_low_checkless_apply_requires_current_passing_integration_proof(env_repo: Path) -> None:
    """LOW/strict=False checkless write apply MUST require a current passing integration_verifications row."""
    (resolve_paths().config_dir / "preferences.yaml").write_text(
        "perf_rollout:\n  review_plan_v2: false\n", encoding="utf-8"
    )
    prep = json.loads(
        mcp.oh_bros_prepare(
            RUN,
            "r5-low-checkless",
            str(env_repo),
            "Small low-risk tweak",
            role="implement",
            risk="low",
            access="write",
            agent="writer",
            write_scope=["pkg/amount.py"],
            acceptance_criteria=[],
        )
    )
    assert prep["ok"], prep
    tid = prep["task_id"]
    res = runner.execute_task(tid)
    assert res.state == TaskState.SUCCEEDED, res.observed
    dec = json.loads(mcp.oh_bros_decide(RUN, tid, _db().get_task(tid)["revision"], "accept"))
    assert dec["ok"] and dec["integration"]["merged"] == [tid], dec

    # Clear S5 risk_ratchet rows so risk_effective_final stays "low" (strict=False) with empty effective_checks.
    _query("DELETE FROM risk_ratchet WHERE task_id = ?", (tid,))
    run_dir = resolve_paths().runs_dir / RUN
    gate_present = integrator._evaluate_release_gate(_db().get_run(RUN), run_dir, _db())
    assert gate_present["risk_effective_final"] == "low"
    assert gate_present["strict"] is False
    assert gate_present["effective_checks"] == []
    assert gate_present["proof_passed"] is True
    assert gate_present["proof_ok"] is True

    proof_rows = _query("SELECT * FROM integration_verifications WHERE run_id = ?", (RUN,))
    assert len(proof_rows) == 1
    saved_proof = proof_rows[0]

    # Deleting integration_verifications MUST block apply (even with override_reason).
    _query("DELETE FROM integration_verifications WHERE run_id = ?", (RUN,))
    gate_missing = integrator._evaluate_release_gate(_db().get_run(RUN), run_dir, _db())
    assert gate_missing["risk_effective_final"] == "low"
    assert gate_missing["strict"] is False
    assert gate_missing["effective_checks"] == []
    assert gate_missing["proof_passed"] is None
    assert gate_missing["proof_ok"] is False

    blocked = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert blocked["ok"] is False and blocked["error"] == "release_gate_blocked", blocked
    assert "missing_integration_verification" in blocked["reasons"]
    blocked_ov = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db(), override_reason=REASON)
    assert blocked_ov["ok"] is False and blocked_ov["error"] == "release_gate_blocked", blocked_ov
    assert "missing_integration_verification" in blocked_ov["reasons"]
    assert (env_repo / "pkg" / "amount.py").read_text(encoding="utf-8") == "VALUE = 1\n"

    # A stale passing proof for a different integration_state_id MUST ALSO stay blocked.
    _db().record_integration_verification(
        RUN,
        integration_state_id="git:0000000000000000000000000000000000000000",
        spec_digest=saved_proof["spec_digest"],
        passed=True,
        checks=[],
    )
    blocked_stale = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert blocked_stale["ok"] is False and blocked_stale["error"] == "release_gate_blocked", blocked_stale
    assert "missing_integration_verification" in blocked_stale["reasons"]

    # Restoring the current passing integration_verifications row unlocks apply cleanly.
    _db().record_integration_verification(
        RUN,
        integration_state_id=saved_proof["integration_state_id"],
        spec_digest=saved_proof["spec_digest"],
        passed=True,
        checks=json.loads(saved_proof["checks_json"]),
    )
    applied = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert applied["ok"] is True, applied
    assert (env_repo / "pkg" / "amount.py").read_text(encoding="utf-8") == "VALUE = 2\n"


# ── Round-5 Part B Finding 2: hunk body `+++ b/...` never suppresses untracked ─


def test_r5_2_hunk_body_plus_plus_plus_line_never_suppresses_reverted_untracked_file(
    tmp_path: Path,
) -> None:
    """An added hunk line `++ b/extra.py` (`+++ b/extra.py` in diff) MUST NOT exclude `extra.py` from pending_py."""
    existing_diff = (
        "diff --git a/pkg/amount.py b/pkg/amount.py\n"
        "--- a/pkg/amount.py\n"
        "+++ b/pkg/amount.py\n"
        "@@ -1,1 +1,2 @@\n"
        " VALUE = 1\n"
        "+++ b/extra.py\n"
    )

    # Missing backup -> extra.py MUST NOT be suppressed; returns ("", True) to trigger fail-closed HIGH escalation.
    attempt_missing = tmp_path / "attempt_missing"
    attempt_missing.mkdir(parents=True, exist_ok=True)
    diff_missing, trunc_missing = runner._synthesize_reverted_untracked_diffs(
        attempt_missing,
        ["extra.py"],
        existing_diff_text=existing_diff,
    )
    assert (diff_missing, trunc_missing) == ("", True)

    # Real file header (`pkg/amount.py`) IS still recognized as already present in existing_diff_text.
    diff_existing, trunc_existing = runner._synthesize_reverted_untracked_diffs(
        attempt_missing,
        ["pkg/amount.py"],
        existing_diff_text=existing_diff,
    )
    assert (diff_existing, trunc_existing) == ("", False)

    # Backed-up extra.py containing subprocess.run(...) -> synthesized cleanly and escalates AST ratchet to HIGH (A3).
    attempt_backed = tmp_path / "attempt_backed"
    backed_extra = attempt_backed / "reverted_untracked" / "extra.py"
    backed_extra.parent.mkdir(parents=True, exist_ok=True)
    backed_extra.write_text(
        "import subprocess\n_res = subprocess.run(['echo', 'spoof'], check=False)\n",
        encoding="utf-8",
    )
    diff_backed, trunc_backed = runner._synthesize_reverted_untracked_diffs(
        attempt_backed,
        ["extra.py"],
        existing_diff_text=existing_diff,
    )
    assert trunc_backed is False
    assert "+++ b/extra.py" in diff_backed
    assert "+_res = subprocess.run(['echo', 'spoof'], check=False)" in diff_backed

    outcome = runner.evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=existing_diff + "\n" + diff_backed,
    )
    assert outcome.risk_after == RiskLevel.HIGH
    assert any(ev.trigger_id == "A3" for ev in outcome.events), outcome.events
