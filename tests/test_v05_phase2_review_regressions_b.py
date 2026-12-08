"""Regression tests for all 10 Phase 2 Wave 2 Codex blind review findings."""

from __future__ import annotations

import json
import os
import sqlite3
import sys
from contextlib import closing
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
    report_body: str = "Inspected pkg/amount.py:1.\nVerdict: pass",
) -> str:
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
        sub = json.loads(mcp.oh_bros_report_submit(RUN, tid, f"## Status\ndone\n## Summary\n{report_body}"))
        assert sub["ok"], sub
    else:
        res = runner.execute_task(tid)
        assert res.state == TaskState.SUCCEEDED, res.observed
    return tid


# ── Finding 1: integrator release gate honors ratcheted risk & delivery gate ──


def test_integrator_release_gate_enforces_ratcheted_low_to_high_and_override(env_repo: Path) -> None:
    """A LOW task ratcheted to HIGH via S1 MUST be strict=True and require 2 independent families."""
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
    assert gate["required_review_families"] == 2
    assert gate["delivery_gate"]["allowed"] is False

    # 0 reviews: blocked even with override_reason on HIGH!
    res0 = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db(), override_reason=REASON)
    assert res0["ok"] is False and res0["error"] == "release_gate_blocked"

    # 1 independent passing review: blocked without override, allowed with override (waiving 2nd family only).
    _complete_integration_review(env_repo, key="rev-1", agent="native:research")
    res1_no_ov = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert res1_no_ov["ok"] is False and res1_no_ov["error"] == "release_gate_blocked"
    assert "insufficient_independent_reviews" in res1_no_ov["reasons"]

    # 2nd independent passing review unlocks apply without override.
    _complete_integration_review(env_repo, key="rev-2", agent="reader-ds")
    gate2 = integrator._evaluate_release_gate(_db().get_run(RUN), run_dir, _db())
    assert gate2["review_ok"] is True
    assert gate2["delivery_gate"]["allowed"] is True
    res2 = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert res2["ok"] is True


def test_integrator_high_override_waives_only_second_family(env_repo: Path) -> None:
    """HIGH with 1 independent passing review + override_reason succeeds and audits the override."""
    _land_write(env_repo, key="high-one", risk="high", write_scope=["pkg/amount.py"])
    _complete_integration_review(env_repo, key="rev-ds", agent="reader-ds")
    blocked = integrator.apply_run_to_main(RUN, mode="apply", ledger=_db())
    assert blocked["ok"] is False and blocked["error"] == "release_gate_blocked"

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
            RUN, prep_trunc["task_id"], "## Status\ndone\n## Summary\nInspected pkg/amount.py:1.\nVerdict: pass"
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
        risk_effective=RiskLevel.HIGH,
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


def test_runner_ratchets_reverted_out_of_scope_public_api_edit(
    env_repo: Path, monkeypatch: pytest.MonkeyPatch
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
            max_changed_files=1,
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
    assert {"T1", "T2", "T3"} <= triggers_t23, triggers_t23
    assert res_t23.observed.risk_effective == "critical"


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
