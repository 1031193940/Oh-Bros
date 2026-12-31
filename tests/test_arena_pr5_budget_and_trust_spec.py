"""Arena preflight, candidate publication, trust, and compact status regressions."""

import json
import os
import sys
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

import test_arena_pr2_dag_and_seal_spec as pr2
import test_v05_phase1_fpy_pool_spec as phase1
from test_v08_f01_native_dispatch_fencing_spec import credentials
from oh_bros import mcp_server as mcp, native_verify, runner
from oh_bros.contracts import (
    ContextBudgetConfig, DecisionKind, NormalizedEvent, TaskBrief, TaskExecutionResult, WorkerContextBudgetConfig,
    resolve_effective_context_policy,
)
from oh_bros.execution.arena_admission import admit_arena_context_and_budget
from oh_bros.execution.tool_budget import (
    ToolBudgetContext, ToolBudgetSimStep, ToolBudgetTracker, resolve_tool_budget, simulate_tool_budget_sequence,
)
from oh_bros.quality import arena_delivery as delivery
from oh_bros.quality.review_orchestrator import review_evidence_trusted
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, proven_successful_closure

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
    return admit_arena_context_and_budget(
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


@pytest.mark.parametrize("kind", ["kimi-code", "generic_cli"])
def test_unsupported_transport_never_stages_chunks(group, lab, monkeypatch, kind):
    config = ContextBudgetConfig.model_validate({
        "agents": {"codex": {"models": {"flagship-model": {"context_window_tokens": 262144}}}},
    })
    monkeypatch.setattr(runner, "load_context_budget_config", lambda *a, **kw: config)
    pack, _ = pr2._build(lab, max_total_chars=300)
    tid = phase1.task(lab, "judge", role="verify_review", review_target=pr2.TARGET, background="Cost",
                      upstream_refs=[str(pack.pack_path)])
    if kind == "generic_cli":
        adapter = runner.GenericCLIAdapter("codex", {"read_only_args": ["--readonly"]})
    else:
        adapter = runner.get_adapter(kind, paths=lab.paths)

        def lose_binary(agent, *args):
            # Simulate loss after the runner's initial installed-agent check.
            agent.selected_binary = None
            return False

        monkeypatch.setattr(runner, "_native_dsh_file_only", lose_binary)
    monkeypatch.setattr(runner, "get_adapter", lambda *a, **k: adapter)
    monkeypatch.setattr(runner, "prepare_arena_chunks", lambda *a, **k: pytest.fail("staged chunks"))
    monkeypatch.setattr(runner, "run_acp_turn", lambda **k: pytest.fail("ACP without binary"))

    def invocation(*, cwd, prompt_text, **kw):
        assert not list(cwd.iterdir()) and "parts/" not in prompt_text
        return SimpleNamespace(argv=[sys.executable, "-I", "-c", "print('no coverage')"], env=os.environ.copy(),
                               cwd=cwd, stdin_bytes=b"", last_message_file=None)

    monkeypatch.setattr(adapter, "build_invocation", invocation)
    obs = runner.execute_task(tid, paths=lab.paths).observed
    assert obs.arena_delivery_mode == "unavailable", obs.failure_detail
    assert "arena_chunk_transport_unavailable" in obs.arena_coverage_reasons
    doc = pr2._json(group / "tasks" / tid / "a1" / "arena_delivery.json")
    assert not doc["chunks"] and not doc["receipts"]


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
    tid = row["task_id"]
    assert any(e["change_kind"] == "native_needs_decision" for e in lab.db.list_context_changes("phase1"))
    _decide(lab, tid, "acknowledge_findings")
    closure = lab.db.arena_closure_snapshot("phase1", competing_group="arch")
    assert closure["proven_closures"][tid] == (False, "arena_task_not_succeeded")


@pytest.mark.parametrize("tighten", [False, True, "before_submit"])
def test_native_judge_digest_focus_and_attempt_fence(group, lab, tighten, monkeypatch):
    pack, _ = pr2._build(lab)
    row = native_task(lab, role="verify_review", review_target=pr2.TARGET, background="Cost",
                      upstream_refs=[str(pack.pack_path)])
    tid = row["task_id"]
    text = ("## Status\ndone\n## Summary\nCandidate A ranks above Candidate B on Cost.\n"
            "Rubric coverage: free-text acknowledged\nVerdict: pass\n## Findings\n- none\n## Open Questions\n- none")
    brief = TaskBrief.model_validate_json(row["brief_json"])
    native_verify.prepare_native_read_workspace(row, lab.db.get_run("phase1"), brief, ledger=lab.db, paths=lab.paths)
    ack = json.loads(mcp.oh_bros_native_ack("phase1", tid, **credentials(row)))
    assert ack["ok"], ack
    original = Ledger.submit_native_result

    def stop_intent():
        with lab.db._tx(immediate=True) as conn:
            conn.execute("UPDATE runs SET intent_revision=2, last_stopping_intent_revision=2 WHERE run_id='phase1'")

    def tighten_at_commit(self, result, **kwargs):
        stop_intent()
        return original(self, result, **kwargs)

    if tighten == "before_submit":
        stop_intent()
    elif tighten:
        monkeypatch.setattr(Ledger, "submit_native_result", tighten_at_commit)
    receipt = json.loads(mcp.oh_bros_report_submit("phase1", tid, text, **credentials(ack)))
    if tighten == "before_submit":
        assert not receipt["ok"] and "stale_readonly_view" in receipt["error"] and receipt["reprepare_required"]
        assert lab.db.get_task(tid)["state"] == "running"
        return
    assert receipt["ok"], receipt
    if tighten:
        assert receipt["state"] == "needs_decision"
        _decide(lab, tid, "accept", override_reason="manual")
        assert _trust(lab, tid) == (False, "arena_task_not_succeeded")
        assert _focus(tid)["tasks"][0]["arena_verdict"] == "unverified"
        return
    assert "arena=2/2 cov=true verdict=pass" in receipt["digest"][:150]
    focus = json.loads(mcp.oh_bros_status("phase1", view="focus", task_id=tid))
    entry = next(item for item in focus["tasks"] if item["id"] == tid)
    assert entry["arena_cov"] == "2/2" and entry["arena_verdict"] == "pass"
    assert entry["digest"].startswith("[oh-bros] arena=2/2") and len(entry["digest"].encode()) <= 160
    index = mcp._focus_task_index(dict(entry, digest="文" * 160))
    assert index["arena_cov"] == "2/2" and index["arena_verdict"] == "pass" and index["digest"] == "文" * 53
    _decide(lab, tid, "acknowledge_findings")
    assert _trust(lab, tid)[0] and _focus(tid)["tasks"][0]["arena_verdict"] == "pass"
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


def _commit(lab, name, *, pack=None, state="succeeded"):
    if pack:
        tid = phase1.task(lab, name, role="verify_review", review_target=pr2.TARGET, background="Cost",
                          upstream_refs=[str(pack.pack_path)])
        obs = dict(arena_coverage_version=2, arena_binding_sha256=pack.arena_binding_sha256,
                   review_coverage_ok=True, review_verdict="pass", review_independence="independent",
                   arena_candidates_covered=2, arena_candidates_total=2)
    else:
        tid = phase1.task(lab, name, agent=name, role="design", competing_group="arch")
        ref = phase1.put(lab.paths.runs_dir / "phase1", name + ".md", "A design proposal")
        obs = dict(report_artifact_ref=str(ref))
    attempt, slot = lab.db.claim_task_attempt(task_id=tid, account_key=name, pid=os.getpid())
    result = TaskExecutionResult(
        run_id="phase1", task_id=tid, attempt=attempt, state=state, claimed={"status": "done"},
        observed=dict(agent_id=name, family=name, cwd=str(lab.repo), exit_code=0, duration_s=1, **obs),
        digest="[oh-bros] arena=2/2 cov=true verdict=pass " + "文" * 100 if pack else "design",
    )
    assert lab.db.commit_attempt_result(result=result, slot_id=slot)
    return tid


def _decide(lab, tid, action, **kw):
    return lab.db.record_decision(run_id="phase1", task_id=tid, decision=DecisionKind(action),
                                  expected_revision=lab.db.get_task(tid)["revision"], **kw)


def _trust(lab, tid, **kw):
    task = lab.db.get_task(tid)
    args = dict(brief=TaskBrief.model_validate_json(task["brief_json"]), task_row=task,
                observed=json.loads(task["result_json"])["observed"], run_row=lab.db.get_run("phase1"),
                ledger=lab.db, run_dir=lab.paths.runs_dir / "phase1")
    return review_evidence_trusted(**{**args, **kw})


def _focus(tid, cursor=None):
    return json.loads(mcp.oh_bros_status("phase1", view="focus", task_id=tid, cursor=cursor))


@pytest.mark.parametrize("accept", [False, True])
def test_judge_closure_chain(group, lab, accept):
    tid = _commit(lab, "judge", pack=pr2._build(lab)[0])
    if accept:
        _decide(lab, tid, "accept")
        lab.db.mark_task_integrated(run_id="phase1", task_id=tid, status="merged")
        assert lab.db.append_risk_ratchet("phase1", tid, "A1", "medium", "high")
        other = phase1.task(lab, "other", role="verify_review", review_target=pr2.TARGET)
        _decide(lab, other, "supersede", superseded_by=tid)
        assert _trust(lab, tid)[0] and _focus(tid)["tasks"][0]["arena_verdict"] == "pass"
    _decide(lab, tid, "acknowledge_findings")
    assert _trust(lab, tid)[0] and _focus(tid)["tasks"][0]["arena_verdict"] == "pass"
    assert _trust(lab, tid, ledger=None, run_dir=None) == (False, "arena_closure_unverified")
    assert _trust(lab, tid, ledger=None) == _trust(lab, tid, run_dir=None) == (False, "arena_snapshot_invalid")


def test_closure_reads_unbounded_history_once(group, lab, monkeypatch):
    tid = _commit(lab, "judge", pack=pr2._build(lab)[0])
    with lab.db._tx(immediate=True) as conn:
        conn.executemany(
            """INSERT INTO context_changes(run_id, entity_kind, entity_id, revision, attempt, change_kind, created_at)
               SELECT run_id, 'task', task_id, revision, attempt, 'task_intent_synced', updated_at FROM tasks
               WHERE task_id=?""", [(tid,)] * 2001,
        )
    _decide(lab, tid, "acknowledge_findings")
    calls = []
    snapshot = lab.db.arena_closure_snapshot

    def capture(*args, **kwargs):
        calls.append(kwargs)
        return snapshot(*args, **kwargs)

    monkeypatch.setattr(lab.db, "arena_closure_snapshot", capture)
    assert _trust(lab, tid)[0]
    assert calls == [dict(task_ids=[tid], competing_group="arch")]


def test_archived_membership(lab):
    a, b = _commit(lab, "alpha"), _commit(lab, "bravo")
    pack, meta = pr2._build(lab)
    tid = _commit(lab, "judge", pack=pack)
    _decide(lab, a, "accept")
    _decide(lab, b, "acknowledge_findings")
    assert _trust(lab, tid)[0]
    snap = json.loads(meta.read_bytes())
    assert pr2.blind.live_candidate_set_sha256(lab.db, meta.parents[3], snap) == snap["candidate_set_sha256"]
    with pytest.raises(ValueError, match="at least 2 succeeded"):
        pr2._build(lab)
    _decide(lab, _commit(lab, "charlie"), "acknowledge_findings")
    assert _trust(lab, tid) == (False, "arena_candidate_set_changed")


def test_failed_judge_continue_preserves_latest(group, lab):
    pack, _ = pr2._build(lab, rubric="Original")
    tid = _commit(lab, "judge", pack=pack)
    closed = _decide(lab, tid, "acknowledge_findings")
    pointer = group / "arena/arch.meta.json"
    saved = pointer.read_bytes()
    receipt = json.loads(mcp.oh_bros_decide("phase1", tid, closed["revision"], "continue"))
    assert not receipt["ok"] and "terminal state" in receipt["error"]
    assert pointer.read_bytes() == saved and _trust(lab, tid)[0]


@pytest.mark.parametrize("state,decision", [
    ("failed", "acknowledge_findings"), ("needs_decision", "acknowledge_findings"), ("needs_decision", "accept"),
])
def test_non_success_cannot_be_archived_as_pass(group, lab, state, decision):
    tid = _commit(lab, "judge", pack=pr2._build(lab)[0], state=state)
    _decide(lab, tid, decision, override_reason="manual")
    assert _trust(lab, tid) == (False, "arena_task_not_succeeded")
    assert _focus(tid)["tasks"][0]["arena_verdict"] == "unverified"


@pytest.mark.parametrize("archive", [False, True])
def test_frozen_evidence_and_stale_rows(group, lab, archive):
    tid = _commit(lab, "judge", pack=pr2._build(lab)[0])
    if archive:
        _decide(lab, tid, "accept")
    old = lab.db.get_task(tid)
    frozen = json.loads(old["result_json"])
    assert _trust(lab, tid, task_row=dict(old, result_json=frozen))[0]
    assert not _trust(lab, tid, observed=dict(frozen["observed"], review_coverage_ok=1))[0]
    failed = dict(frozen, observed=dict(frozen["observed"], failure_kind="cancelled"))
    assert not _trust(lab, tid, task_row=dict(old, result_json=failed))[0]
    frozen["observed"]["review_independence"] = "degraded"
    assert not _trust(lab, tid, task_row=dict(old, result_json=frozen))[0]
    for change in (dict(state="failed"), dict(task_id="other"), dict(run_id="other"), dict(attempt=2),
                   dict(claimed={"status": "partial"})):
        forged = dict(json.loads(old["result_json"]), **change)
        assert not _trust(lab, tid, task_row=dict(old, result_json=json.dumps(forged)))[0]
    assert not _trust(lab, tid, task_row=dict(old, result_json="{"))[0]
    _decide(lab, tid, "continue")
    assert _trust(lab, tid, task_row=old) == (False, "arena_attempt_reopened")
    _decide(lab, tid, "acknowledge_findings")
    assert _trust(lab, tid) == (False, "arena_attempt_reopened")


def test_revision_gap_and_reopening():
    task = dict(state="accepted", revision=5, attempt=1)
    success = dict(change_kind="attempt_succeeded", revision=3, attempt=1)
    accept = dict(change_kind="decision_accept", revision=5, attempt=1)
    for kind in ("", "claimed", "task_queued", "queue_timeout", "decision_reroute", "native_needs_decision", "unknown"):
        middle = [dict(change_kind=kind, revision=4, attempt=1)] if kind else []
        assert proven_successful_closure(task, [success, *middle, accept]) == (False, "arena_attempt_reopened")


def test_candidate_reroute_supersedes_snapshot(group, lab):
    _, meta = pr2._build(lab)
    tid = json.loads(meta.read_bytes())["candidates"][0]["task_id"]
    receipt = json.loads(mcp.oh_bros_decide("phase1", tid, lab.db.get_task(tid)["revision"], "reroute",
                                            reroute_agent="codex"))
    assert receipt["ok"], receipt
    assert json.loads((meta.parent / "superseded.json").read_bytes())["superseded_by_task_id"] == tid


@pytest.mark.parametrize("edit", ["report", "marker", "pointer"])
def test_focus_external_invalidation(group, lab, edit):
    pack, meta = pr2._build(lab)
    tid = _commit(lab, "judge", pack=pack)
    _decide(lab, tid, "acknowledge_findings")
    cursor = _focus(tid)["cursor"]
    assert _focus(tid, cursor)["changed"] is False
    if edit == "report":
        (group / "alpha.md").write_bytes(b"changed")
    elif edit == "marker":
        (meta.parent / "superseded.json").write_bytes(b"{}")
    else:
        pr2._build(lab, rubric="New")
    updated = _focus(tid, cursor)
    assert updated["reset"] and updated["cursor"] != cursor
    entry = updated["tasks"][0]
    assert entry["arena_verdict"] == "unverified" and "verdict=unverified" in entry["digest"]
    assert "verdict=pass" not in entry["digest"] and len(entry["digest"].encode()) <= 160
    assert "verdict=pass" in lab.db.get_task(tid)["digest"]
