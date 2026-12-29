"""Arena preflight, candidate publication, trust, and compact status regressions."""

import json
from dataclasses import replace
from pathlib import Path

import pytest

import test_arena_pr2_dag_and_seal_spec as pr2
import test_v05_phase1_fpy_pool_spec as phase1
from test_v08_f01_native_dispatch_fencing_spec import credentials
from oh_bros import mcp_server as mcp, runner
from oh_bros.contracts import (
    ContextBudgetConfig, NormalizedEvent, TaskBrief, WorkerContextBudgetConfig, resolve_effective_context_policy,
)
from oh_bros.execution.tool_budget import (
    ToolBudgetContext, ToolBudgetSimStep, ToolBudgetTracker, resolve_tool_budget, simulate_tool_budget_sequence,
)
from oh_bros.quality import arena_delivery as delivery
from oh_bros.quality.review_orchestrator import review_evidence_trusted
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger

isolated = phase1.isolated
lab = phase1.lab
group = pr2.group
worker = phase1.worker


def budget(prompt=""):
    brief = TaskBrief(goal="compare", role="verify_review", tool_budget_mode="adaptive")
    return resolve_tool_budget(
        brief, context=ToolBudgetContext(role="verify_review", prompt_char_len=len(prompt)),
        environ={"OH_BROS_MAX_TOOL_CALLS": "50"},
    )


def test_stream_and_simulator_agree_at_base_and_replay_boundary():
    prompt = "文" * 8000
    plan = budget(prompt)
    assert (plan.base_limit, plan.step_limit) == (35, 50)
    assert plan.replay_limit_quarter_bytes == 4 * (50 * 262144 + 2 * len(prompt))
    stream = ToolBudgetTracker(plan)
    stream.seed_initial_prompt(prompt)
    steps = []
    for i in range(1, 47):
        steps.append(ToolBudgetSimStep(31000))
        decision = stream.observe_frame([NormalizedEvent("tool_start", tool_name="Read", call_id=str(i))])
        if i < 46:
            stream.observe_frame([NormalizedEvent("tool_end", call_id=str(i), text="a" * 31000)])
        if i in (35, 36, 45, 46):
            sim = simulate_tool_budget_sequence(plan, prompt_text=prompt, steps=steps)
            assert sim.state.raw_calls == stream.raw_calls == i
            assert sim.state.work_quarters == stream.work_quarters == i * 4
            assert sim.state.history_bytes == stream.visible_history_bytes
            expected = sum(4 * (24000 + n * 31000) for n in range(35, i))
            assert sim.state.extra_replay_quarter_bytes == stream.extra_replay_quarter_bytes == expected
            assert sim.feasible == (decision.phase not in ("draining", "abort")) == (i < 46)
    assert sim.reason == "adaptive_replay_limit" and sim.blocked_step == 46


def test_kimi_bootstrap_read_counts_history_once_per_result():
    text = "读" * 12001
    plan = replace(budget(text), base_limit=0)
    stream = ToolBudgetTracker(plan)
    stream.seed_initial_prompt(text, adapter_kind="kimi-code")
    step = ToolBudgetSimStep(len(text.encode()), kimi_prompt_read=True)
    for i in (1, 2):
        stream.observe_frame([
            NormalizedEvent("tool_start", tool_name="Read", call_id=str(i),
                            raw={"input": {"file_path": "prompt_in/task_prompt.md"}}),
            NormalizedEvent("tool_end", call_id=str(i), text=text),
        ])
        sim = simulate_tool_budget_sequence(plan, prompt_text=text, steps=[step] * i, adapter_kind="kimi-code")
        assert sim.state.raw_calls == stream.raw_calls == i - 1
        assert sim.state.work_quarters == stream.work_quarters == 4 * (i - 1)
        assert sim.state.history_bytes == (i + 1) * step.result_bytes
        assert sim.state.extra_replay_quarter_bytes == stream.extra_replay_quarter_bytes == 8 * (i - 1) * step.result_bytes


@pytest.mark.parametrize("mode,blocked", [
    ("strict", 3), ("legacy", 3), ("disabled", None), ("shadow", 3), ("adaptive", 2),
])
def test_budget_modes(mode, blocked):
    plan = replace(budget(), mode=mode, enabled=mode != "disabled", strict_limit=3, work_limit_quarters=5)
    steps = [ToolBudgetSimStep(), ToolBudgetSimStep(quarters=1), ToolBudgetSimStep()]
    sim = simulate_tool_budget_sequence(plan, prompt_text="", steps=steps)
    assert sim.blocked_step == blocked and sim.feasible == (blocked is None)
    assert sim.shadow_would_abort_at == ("adaptive_work_limit" if mode == "shadow" else None)
    if mode == "adaptive":
        raw = simulate_tool_budget_sequence(replace(plan, raw_limit=1), prompt_text="", steps=steps)
        assert raw.reason == "adaptive_raw_limit" and raw.blocked_step == 1


def admit(text, *, n=0, window=None, fresh=True, overflow=False, plan=None, history=0):
    cfg = ContextBudgetConfig()
    policy = resolve_effective_context_policy(cfg, reported_window=window)
    chunks = [delivery.ArenaChunk(i, "A", str(i), 0, 31000, 31000, 1, "sha") for i in range(1, n + 1)]
    mode = "chunks" if n else "full_inline"
    arena = delivery.ArenaDeliveryPlan("run", "tid", 1, "d", "r", "pack", "prompt", mode, "codex", "v",
                                      chunks, list(range(1, n + 1)))
    return delivery.admit_arena_context_and_budget(
        arena, prompt_text=text, policy=policy, worker=cfg.worker, tool_budget=plan or budget(text),
        fresh_session=fresh, mandatory_overflow=overflow, history_bytes=history,
    )


def test_admission_uses_utf8_and_reserves_verification():
    with pytest.raises(ValueError, match="arena_inline_prompt_bytes"):
        WorkerContextBudgetConfig(pack_stream_hard_bytes=100)
    text = "😀" * 4096
    small = admit(text)
    assert small.allowed and small.window_source == "byte_fallback"
    assert not admit(text + "a").allowed
    assert not admit("a", fresh=False).allowed and not admit("a", overflow=True).allowed
    assert not admit("a", n=1).allowed
    assert admit(text, window=32768).allowed
    assert not admit(text, window=32767).allowed
    assert not admit(text, window=32768, history=1).allowed
    assert not admit(text, window=100000, overflow=True).allowed
    assert admit("a", n=1, window=100000).allowed
    strict = replace(budget(), mode="strict", strict_limit=3)
    assert admit("a", n=1, window=100000, plan=strict).reason == "arena_tool_budget_insufficient"
    assert admit(text, n=46, window=4000000).reason == "arena_replay_budget_exceeded"


@pytest.mark.parametrize("reason", ["arena_unknown_window", "arena_tool_budget_insufficient"])
def test_runner_does_not_send_inadmissible_chunks(group, lab, worker, monkeypatch, reason):
    pack, _ = pr2._build(lab, max_total_chars=300)
    if reason == "arena_tool_budget_insufficient":
        config = ContextBudgetConfig.model_validate({
            "agents": {"codex": {"models": {"flagship-model": {"context_window_tokens": 262144}}}},
        })
        monkeypatch.setattr(runner, "load_context_budget_config", lambda *a, **kw: config)
    tid = phase1.task(lab, "judge", role="verify_review", review_target=pr2.TARGET, background="Cost",
                      upstream_refs=[str(pack.pack_path)], tool_budget_mode="strict", max_tool_calls=4)
    worker.scripts["judge"] = "assert not list(Path.cwd().iterdir())"
    result = runner.execute_task(tid, paths=lab.paths)
    assert result.observed.arena_delivery_mode == "unavailable"
    assert reason in result.observed.arena_coverage_reasons
    assert "parts/" not in worker.turns[-1][1] and "文" * 10 not in worker.turns[-1][1]
    assert "arena=0/2 cov=false verdict=unverified" in result.digest[:150] and "gap=" in result.digest[:150]


def native_task(lab, **kw):
    return lab.db.prepare_task(
        run_id="phase1", request_id="native", project_root=str(lab.repo), brief=TaskBrief(goal="native", **kw),
        agent_id="native:research", family="google", model=None, effort=None,
    )[0]


def test_native_report_is_readable_before_cas_and_legacy_pending(lab, monkeypatch):
    row = native_task(lab, role="design", competing_group="arch")
    root = lab.paths.runs_dir / "phase1"
    original = Ledger.submit_native_result
    text = "## Status\ndone\n## Summary\n" + "测" * 300
    refs = []

    def check(self, result, **kwargs):
        ref = Path(result.observed.report_artifact_ref)
        assert ref.name == "report-" + kwargs["_request_sha256"][:16] + ".md"
        assert pr2.blind._read_arena_report(root, str(ref)) == text.encode()
        with pytest.raises(ValueError, match="^candidate_report_pending$"):
            pr2.blind._read_arena_report(root, str(ref.with_name("report.md")))
        refs.append(ref)
        return original(self, result, **kwargs)

    monkeypatch.setattr(Ledger, "submit_native_result", check)
    receipt = json.loads(mcp.oh_bros_report_submit("phase1", row["task_id"], text, **credentials(row)))
    assert receipt["ok"] and 0 < len(receipt["digest"].encode()) <= 512
    assert refs[0].read_bytes() == Path(receipt["report_ref"]).read_bytes() == text.encode()
    saved = json.loads(lab.db.get_task(row["task_id"])["result_json"])
    assert saved["observed"]["report_artifact_ref"] == str(refs[0])
    replay = json.loads(mcp.oh_bros_report_submit("phase1", row["task_id"], text, **credentials(row)))
    assert replay["idempotent_replay"] and replay["digest"] == receipt["digest"] and len(refs) == 1


def test_native_commit_tightening_keeps_digest_bounded(lab):
    row = native_task(lab, role="design", competing_group="arch")
    with lab.db._tx(immediate=True) as conn:
        conn.execute("UPDATE runs SET intent_revision=2, last_stopping_intent_revision=2 WHERE run_id='phase1'")
    text = "## Status\ndone\n## Summary\n" + "文" * 300
    receipt = json.loads(mcp.oh_bros_report_submit("phase1", row["task_id"], text, **credentials(row)))
    assert receipt["state"] == "needs_decision", receipt
    assert len(receipt["digest"].encode()) <= 512 and "review before accepting" in receipt["digest"]


def test_native_judge_digest_focus_and_attempt_fence(group, lab):
    pack, _ = pr2._build(lab)
    row = native_task(lab, role="verify_review", review_target=pr2.TARGET, background="Cost",
                      upstream_refs=[str(pack.pack_path)])
    tid = row["task_id"]
    text = ("## Status\ndone\n## Summary\nCandidate A ranks above Candidate B on Cost.\n"
            "Rubric coverage: free-text acknowledged\nVerdict: pass\n## Findings\n- none\n## Open Questions\n- none")
    receipt = json.loads(mcp.oh_bros_report_submit("phase1", tid, text, **credentials(row)))
    assert receipt["ok"], receipt
    assert "arena=2/2 cov=true verdict=pass" in receipt["digest"][:150]
    focus = json.loads(mcp.oh_bros_status("phase1", view="focus", task_id=tid))
    entry = next(item for item in focus["tasks"] if item["id"] == tid)
    assert entry["arena_cov"] == "2/2" and entry["arena_verdict"] == "pass"
    assert entry["digest"].startswith("[oh-bros] arena=2/2") and len(entry["digest"].encode()) <= 160
    index = mcp._focus_task_index(dict(entry, digest="文" * 160))
    assert index["arena_cov"] == "2/2" and index["arena_verdict"] == "pass" and index["digest"] == "文" * 53
    with lab.db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET attempt=attempt+1 WHERE task_id=?", (tid,))
        task = conn.execute("SELECT * FROM tasks WHERE task_id=?", (tid,)).fetchone()
        with pytest.raises(ConflictError, match="fencing mismatch"):
            Ledger._assert_accept_evidence(conn, task, task_id=tid, feedback="", regression_test_paths=None,
                                           expected_check_ids=None)


def test_trust_live_binding_and_continue(group, lab):
    pack, meta = pr2._build(lab)
    judge = TaskBrief(goal="compare", role="verify_review", review_target=pr2.TARGET)
    obs = dict(arena_coverage_version=2, arena_binding_sha256=pack.arena_binding_sha256,
               review_coverage_ok=True, review_verdict="pass", review_independence="independent")
    args = dict(brief=judge, task_row=dict(state="succeeded", last_intent_revision=1),
                observed=obs, run_row=dict(intent_revision=1), ledger=lab.db, run_dir=group)

    def trust(**changes):
        return review_evidence_trusted(**{**args, **changes})

    assert trust()[0]
    assert trust(brief=TaskBrief(goal="legacy"), observed=dict(review_coverage_ok=True)) == (True, "coverage")
    assert trust(observed=dict(obs, arena_coverage_version=1)) == (False, "arena_legacy_v1")
    assert not trust(task_row=dict(state="needs_decision"))[0]
    assert trust(run_row=dict(intent_revision=2)) == (False, "arena_intent_stale")
    assert trust(run_row=dict(last_stopping_intent_revision=2)) == (False, "arena_intent_stale")
    assert not trust(observed=dict(obs, review_verdict="fail"))[0]
    assert not trust(observed=dict(obs, review_independence="unknown"))[0]
    assert not trust(observed=dict(obs, review_coverage_ok=False))[0]
    other, other_meta = pr2._build(lab, rubric="New")
    assert other.arena_binding_sha256 != pack.arena_binding_sha256
    assert trust() == (False, "arena_binding_stale") and trust(allow_historical_binding=True)[0]
    report = group / "alpha.md"
    saved = report.read_bytes()
    report.write_bytes(b"changed")
    assert trust(allow_historical_binding=True) == (False, "arena_candidate_set_changed")
    report.write_bytes(saved)
    tid = json.loads(meta.read_bytes())["candidates"][0]["task_id"]
    revision = lab.db.get_task(tid)["revision"]
    stale = json.loads(mcp.oh_bros_decide("phase1", tid, revision + 1, "continue"))
    assert not stale["ok"] and trust(allow_historical_binding=True)[0]
    receipt = json.loads(mcp.oh_bros_decide("phase1", tid, revision, "continue"))
    assert receipt["ok"], receipt
    for path in (meta, other_meta):
        marker = json.loads((path.parent / "superseded.json").read_bytes())
        assert marker["superseded_by_task_id"] == tid and marker["at"]
    assert trust(allow_historical_binding=True) == (False, "arena_snapshot_superseded")
