"""S4 regressions for frozen checks, host routing and manual delivery."""

from __future__ import annotations

import json
import sys
import time

import pytest

from oh_bros.contracts import AcceptanceCriterion, ExecutorKind, ProjectContract, TaskBrief
from oh_bros.quality import verifier
from oh_bros.routing.policy import RoutingPolicy, load_routing_policy
from oh_bros.routing.router import Router
from oh_bros.workspace import integrator
from test_m4_apply_mark_applied_spec import (
    BRANCH, RUN, _audits, _git, _init_env, _make_integration, _mark, _merge_no_ff, _verified_integration,
)
from test_routing_policy import configure, route
from test_tier_routing_and_concurrency import _agent, _tri_agent, oh_env as oh_env
from test_v08_f02_backend_binding_spec import snapshot_run as snapshot_run
from test_v08_f03_f04_f13_release_and_review_spec import _verify_and_review
from test_v091_p0_p1_adapters_budget_spec import discovery as discovery


GLOB = "frontend/src/__tests__/**"
MONITOR = "frontend/src/__tests__/monitor.spec.tsx"
SIBLING = "frontend/src/__tests__/nested/other.spec.tsx"


def _contract():
    return ProjectContract.model_validate({"verification": {"path_gates": [
        {"id": "frontend", "cmd": "run frontend", "paths": ["frontend/**"],
         "frozen_paths": [MONITOR, GLOB], "mode": "must_pass"},
    ]}})


def test_merge_preserves_command_and_partial_glob_and_reports_write_conflicts():
    contract = _contract()
    checks, frozen = verifier.merge_effective_checks([], contract, scope_paths=[MONITOR])
    assert frozen == [MONITOR, GLOB]
    assert verifier.merge_effective_checks([], contract, scope_paths=[MONITOR],
                                          allow_frozen_path_updates=[]) == (checks, frozen)
    allowed = [MONITOR.replace("/", "\\")]
    merged, narrowed = verifier.merge_effective_checks([], contract, scope_paths=[MONITOR],
                                                       allow_frozen_path_updates=allowed)
    assert merged == checks and merged[0].check == "run frontend"
    assert narrowed == [GLOB]
    conflicts = verifier.find_frozen_scope_conflicts
    assert conflicts([MONITOR, SIBLING, "docs/x.md"], frozen) == [MONITOR, SIBLING]
    assert conflicts([MONITOR, SIBLING], frozen, allowed) == [SIBLING]
    assert conflicts([GLOB], frozen, allowed) == [GLOB]
    assert conflicts([GLOB], [MONITOR], allowed) == []
    assert conflicts([MONITOR], [], allowed) == []
    assert conflicts([MONITOR], frozen, [" "]) == [MONITOR]


@pytest.mark.parametrize("scoped_snapshot", [True, False])
def test_only_authorized_file_remains_visible_during_frozen_check(tmp_path, monkeypatch, scoped_snapshot):
    tree, run = tmp_path / "tree", tmp_path / "run"
    for rel in (MONITOR, SIBLING):
        (tree / rel).parent.mkdir(parents=True, exist_ok=True)
        (tree / rel).write_bytes(b"old")
    args = dict(source_root=tree, run_dir=run, frozen_paths=[GLOB])
    full = verifier.freeze_test_paths(**args)
    scoped = verifier.freeze_test_paths(**args, allow_frozen_path_updates=[MONITOR])
    assert full != scoped and full == verifier.freeze_test_paths(**args, allow_frozen_path_updates=[])
    assert list(json.loads((scoped / "manifest.json").read_text())["files"]) == [SIBLING]
    for rel in (MONITOR, SIBLING):
        (tree / rel).write_bytes(b"new")
    assert verifier.detect_test_tampering(work_dir=tree, freeze_dir=full) == sorted([MONITOR, SIBLING])
    options = ({"freeze_dir": scoped} if scoped_snapshot
               else {"freeze_dir": full, "allow_frozen_path_updates": [MONITOR]})
    assert verifier.detect_test_tampering(work_dir=tree, **options) == [SIBLING]
    observed = []

    def run_check(cmd, *, cwd, **kwargs):
        observed.append((cmd, (cwd / MONITOR).read_bytes(), (cwd / SIBLING).read_bytes()))
        return 0, "ok", []

    monkeypatch.setattr(verifier, "run_trusted_check_command", run_check)
    checks, _ = verifier.merge_effective_checks([], _contract(), scope_paths=[MONITOR],
                                                allow_frozen_path_updates=[MONITOR])
    summary = verifier.verify_with_frozen_overlay(work_dir=tree, project_root=tree, checks=checks,
                                                  contract=_contract(), **options)
    assert observed == [("run frontend", b"new", b"old")]
    assert summary.tampered_files == [SIBLING] and not summary.all_passed
    assert not summary.hidden_added_files and (tree / SIBLING).read_bytes() == b"new"
    (tree / SIBLING).unlink()
    (tree / MONITOR).unlink()
    assert verifier.detect_test_tampering(work_dir=tree, **options) == [f"{SIBLING} (deleted)"]


def test_allowed_addition_does_not_unfreeze_new_sibling(tmp_path):
    tree = tmp_path / "tree"
    (tree / MONITOR).parent.mkdir(parents=True)
    (tree / MONITOR).write_bytes(b"old")
    snap = verifier.freeze_test_paths(source_root=tree, run_dir=tmp_path / "run", frozen_paths=[GLOB],
                                      allow_frozen_path_updates=[MONITOR])
    (tree / SIBLING).parent.mkdir()
    (tree / SIBLING).write_bytes(b"new")
    result = verifier.verify_with_frozen_overlay(work_dir=tree, project_root=tree, checks=[],
                                                contract=_contract(), freeze_dir=snap)
    assert result.hidden_added_files == [SIBLING] and (tree / SIBLING).exists()


def test_integration_limits_exemption_to_writer_scope_and_binds_proof():
    writer = TaskBrief(goal="update test", access="write", write_scope=[MONITOR],
                       allow_frozen_path_updates=[MONITOR, SIBLING])
    allowed = integrator._integration_frozen_updates([({}, writer)], [MONITOR, SIBLING])
    assert allowed == [MONITOR]
    digest = integrator.compute_effective_spec_digest
    assert digest([], [GLOB], allowed_updates=allowed) != digest([], [GLOB])


def test_integration_checks_authorized_candidate_and_revocation_invalidates_proof(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    _make_integration(env)
    run = env.ledger.get_run(RUN)
    run_dir = env.paths.runs_dir / RUN
    check = AcceptanceCriterion(id="value", text="candidate is visible", mode="must_pass",
                                check=f'"{sys.executable}" -c "from src.app import VALUE; assert VALUE == 2"')
    brief = TaskBrief(goal="update frozen file", access="write", write_scope=["src/app.py"],
                      frozen_paths=["src/**"], allow_frozen_path_updates=["src/app.py"], acceptance_criteria=[check])
    row, _ = env.ledger.prepare_task(run_id=RUN, request_id="writer", project_root=str(env.repo),
                                    brief=brief, agent_id="writer", family="one", model=None, effort=None)
    with env.ledger._tx() as conn:
        conn.execute("UPDATE tasks SET integrated=1,state='accepted' WHERE task_id=?", (row["task_id"],))
    outcome = integrator.IntegrationOutcome(integration_worktree=run["integration_worktree"])
    integrator._verify_integration(run, env.ledger, outcome, run_dir)
    assert outcome.verification_passed, outcome.verification_detail
    [stored] = json.loads((run_dir / "integration/proof.json").read_text(encoding="utf-8"))["checks"]
    assert stored["verification_version"] == integrator.VERIFICATION_VERSION
    assert stored["cmd"] == check.check and stored["exit_code"] == 0
    assert integrator.collect_release_gate_evidence(run, run_dir, env.ledger)["proof_ok"]
    brief.allow_frozen_path_updates.clear()
    with env.ledger._tx() as conn:
        conn.execute("UPDATE tasks SET brief_json=? WHERE task_id=?", (brief.model_dump_json(), row["task_id"]))
    assert not integrator.collect_release_gate_evidence(run, run_dir, env.ledger)["proof_ok"]
    preview = integrator.preview_apply_run(RUN, ledger=env.ledger, paths=env.paths)
    assert not preview["allowed"] and "missing_integration_verification" in preview["blocking_reasons"]


@pytest.mark.parametrize("effort", ["xhigh", "max"])
def test_discovered_flagship_host_meets_critical_effort(discovery, effort):
    (discovery.paths.data_dir / "host_model.json").write_text(json.dumps(
        {"modelName": "gpt-5", "verified": True, "effort": effort}
    ))
    host = next(a for a in discovery.discover(mode="quick") if a.agent_id == "native:self")
    decision = Router(discovery.ledger, discovery.paths).route(
        TaskBrief(goal="critical", agent=host.agent_id, role="implement", access="write", risk="critical"), [host],
    )
    assert decision.selected_agent == host, decision.filtered_out
    assert decision.selected_effort == effort and not decision.degraded_reason


def test_native_critical_opt_in_only_waives_self_effort(oh_env):
    assert "native_critical_eligible" not in RoutingPolicy().model_dump(mode="json")
    assert RoutingPolicy().compact_dict() == {}
    option = _tri_agent().model_options[0]
    option.efforts = ["default"]
    host = _agent("native:self", "google", [option], executor=ExecutorKind.NATIVE)
    denied = route(oh_env, [host], agent=host.agent_id, role="implement", access="write", risk="critical")
    reason = denied.filtered_out[host.agent_id]
    assert reason.startswith("cannot meet min_effort 'xhigh'")
    assert "host_model.json" in reason and "routing.native_critical_eligible: true" in reason
    configure(oh_env, native_critical_eligible=True)
    assert load_routing_policy(oh_env)[0].compact_dict() == {"native_critical_eligible": True}
    assert route(oh_env, [host], agent=host.agent_id, role="implement", access="write", risk="critical").selected_agent == host
    other = _agent("native:research", "google", [option], executor=ExecutorKind.NATIVE)
    assert route(oh_env, [other], agent=other.agent_id, risk="critical").selected_agent is None
    host.model_options = [_tri_agent().model_options[1]]
    assert route(oh_env, [host], agent=host.agent_id, role="implement", access="write", risk="critical").selected_agent is None


@pytest.mark.parametrize("agent_id", ["cursor-agent", "custom-cursor"])
def test_cursor_read_only_shell_denial_does_not_affect_other_modes(oh_env, agent_id):
    option = _tri_agent().model_options[0].model_copy(update={"slug": "grok-4.7"})
    agent = _agent(agent_id, "xai", [option])
    if agent_id != "cursor-agent":
        agent.adapter = "cursor-agent"
    denied = route(oh_env, [agent], agent=agent_id, access="read_only", requires_shell=True)
    assert denied.selected_agent is None
    assert denied.filtered_out[agent_id] == "cursor-agent read-only mode denies Shell(*)"
    assert route(oh_env, [agent], agent=agent_id, access="read_only", requires_shell=False).selected_agent == agent
    assert route(oh_env, [agent], agent=agent_id, access="write", requires_shell=True).selected_agent == agent


def test_manual_ancestry_never_substitutes_for_proof(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    _make_integration(env)
    _merge_no_ff(env)
    for reason in ("", "manual merge"):
        result = _mark(env, override_reason=reason)
        assert not result["ok"] and result["error"] == "release_gate_blocked"
        assert result["reasons"] == ["missing_integration_verification"]
    assert not _audits(env, RUN)
    assert env.ledger.get_run(RUN)["applied_state"] == "unapplied"
    assert [span["outcome"] for span in env.ledger.list_spans(RUN)] == ["error", "error"]


def test_mark_applied_requires_current_independent_review(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    tip = _make_integration(env)
    _verify_and_review(env, RUN, tip)
    head = _merge_no_ff(env)
    with env.ledger._tx() as conn:
        conn.execute("UPDATE tasks SET state='failed' WHERE role='verify_review'")
    blocked = _mark(env, override_reason="cannot waive hard gate")
    assert blocked["error"] == "release_gate_blocked" and "missing_independent_review" in blocked["reasons"]
    with env.ledger._tx() as conn:
        conn.execute("UPDATE tasks SET state='succeeded' WHERE role='verify_review'")
    marked = _mark(env)
    assert marked["ok"] and marked["ancestor_verified"] and marked["release_gate"]["allowed"]
    assert env.ledger.get_run(RUN)["rollback_ref"] == f"manual-verified:{head}"
    assert [s["outcome"] for s in env.ledger.list_spans(RUN) if s["phase"] == "apply"] == ["error", "ok"]


def test_manual_override_is_audited_only_for_explicitly_waivable_gate(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    _verified_integration(env)
    head = _merge_no_ff(env)
    evaluate = integrator._evaluate_release_gate

    def waivable(*args, **kwargs):
        gate = evaluate(*args, **kwargs)
        gate["release_gate"].update(allowed=False, overridable=True, blocking_reasons=["optional"],
                                    overridable_reasons=["optional"])
        return gate

    monkeypatch.setattr(integrator, "_evaluate_release_gate", waivable)
    assert _mark(env)["error"] == "release_gate_blocked"
    assert _mark(env, override_reason="exception")["ok"]
    assert env.ledger.get_run(RUN)["rollback_ref"] == f"manual-override:{head}"
    assert "optional" in _audits(env, RUN)[0]["detail"]


def test_manual_mark_rejects_evidence_for_another_tip(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    _verified_integration(env)
    _merge_no_ff(env)
    evaluate = integrator._evaluate_release_gate

    def stale(*args, **kwargs):
        return {**evaluate(*args, **kwargs), "state_id": f"git:{env.base}"}

    monkeypatch.setattr(integrator, "_evaluate_release_gate", stale)
    assert _mark(env, override_reason="stale")["error"] == "candidate_moved"
    assert env.ledger.get_run(RUN)["applied_state"] == "unapplied"
    assert not _audits(env, RUN)


def test_integration_waits_on_latest_task_phases_even_with_tied_timestamps(tmp_path, monkeypatch):
    ledger = _init_env(tmp_path, monkeypatch).ledger
    expected = set()
    for phase, earlier in (("decide", "verify"), ("agent_wrapup", "agent_exec"),
                           ("native_exec", "hydrate"), ("worktree", "queue_wait")):
        ledger.record_span(RUN, earlier, 1, task_id=phase, end_s=2)
        expected.add(ledger.record_span(RUN, phase, 1, task_id=phase, end_s=2))
    assert set(integrator._integration_predecessors(ledger, RUN, 3)) == expected


def test_integrate_spans_chain_closed_waves_and_apply_records_failures(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    ledger = env.ledger
    monkeypatch.setattr(integrator, "_drain", lambda *a, **kw: integrator.IntegrationOutcome())
    start = time.monotonic() - 20
    prev = ledger.record_span(RUN, "integrate", start, end_s=start + 1)
    ledger.record_span(RUN, "integrate", start + 2)
    ledger.record_span(RUN, "integrate", start + 3, end_s=start + 3600)
    task = ledger.record_span(RUN, "verify", start + 3, task_id="writer", end_s=start + 4)
    for integrate in (integrator.integrate_accepted_tasks, integrator.integrate_batch):
        integrate(RUN, ledger=ledger, paths=env.paths)
        wave = ledger.list_spans(RUN)[-1]
        assert wave["phase"] == "integrate" and set(wave["waits_on"]) == {task, prev}
        prev = wave["span_id"]
    blocked = integrator.apply_run_to_main(RUN, ledger=ledger, paths=env.paths, mode="apply")
    assert not blocked["ok"]
    apply = ledger.list_spans(RUN)[-1]
    assert (apply["phase"], apply["outcome"], apply["waits_on"]) == ("apply", "error", [prev])


def _require_read_only(ledger, monkeypatch):
    connect = ledger._connect

    def read_only():
        conn = connect()
        conn.execute("PRAGMA query_only=ON")
        return conn

    monkeypatch.setattr(ledger, "_connect", read_only)


def test_preview_git_read_only_with_dirty_files_and_binding(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    tip = _verified_integration(env)
    before = env.ledger.get_run(RUN)
    (env.repo / "extra file").write_text("local")
    _require_read_only(env.ledger, monkeypatch)
    preview = integrator.preview_apply_run(RUN, ledger=env.ledger, paths=env.paths)
    assert preview["ok"] and preview["mode"] == "preview" and preview["run_id"] == RUN
    assert preview["state_id"] == preview["expected_state_id"] == f"git:{tip}"
    assert preview["spec_digest"] == preview["expected_spec_digest"] == integrator.compute_spec_digest([])
    assert preview["base_commit"] == env.base and preview["integration_branch"] == BRANCH
    assert preview["allowed"] and preview["applied_state"] == "unapplied"
    for key in ("allowed", "blocking_reasons", "overridable_reasons", "allowed_modes", "spec_digest", "state_id"):
        assert preview[key] == preview["release_gate"][key]
    assert not preview["workspace_clean"] and preview["dirty_files"] == ["extra file"]
    assert "src/app.py" in preview["diff_stat"]
    assert preview["changed_files"] == [
        {"path": "src/app.py", "status": "M", "file_uri": (env.repo / "src/app.py").resolve().as_uri()}
    ]
    assert env.ledger.get_run(RUN) == before and not env.ledger.list_spans(RUN)
    assert not (env.paths.runs_dir / RUN / "integration/final.patch").exists()
    assert not (env.paths.data_dir / "workspace_locks").exists()
    with pytest.raises(KeyError, match="Run 'missing' not found"):
        integrator.preview_apply_run("missing", ledger=env.ledger)


def test_preview_interrupted_apply_checks_receipt_and_tree_without_resuming(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    tip = _verified_integration(env)
    receipt = env.paths.runs_dir / RUN / "integration/applied-git.json"
    receipt.parent.mkdir(parents=True, exist_ok=True)
    receipt.write_text(json.dumps({"branch_ref": integrator._branch_ref(env.repo), "tip": tip,
                                   "applied_commit": tip, "pre_apply_head": env.base}))
    env.ledger.set_run_applied(RUN, applied_state="applying", rollback_ref=env.base)
    # Simulate read-tree finishing just before the ref transaction was interrupted.
    app = env.repo / "src/app.py"
    app.write_text("VALUE = 2\n")
    _git(env.repo, "add", "src/app.py")
    before = env.ledger.get_run(RUN)
    index = env.repo / ".git/index"
    original = index.read_bytes(), index.stat().st_mtime_ns, receipt.read_bytes()
    _require_read_only(env.ledger, monkeypatch)

    preview = integrator.preview_apply_run(RUN, ledger=env.ledger, paths=env.paths)
    assert preview["allowed"] and preview["applied_state"] == "applying"
    app.write_text("operator edit\n")
    blocked = integrator.preview_apply_run(RUN, ledger=env.ledger, paths=env.paths)
    assert blocked["ok"] and not blocked["allowed"]
    assert "src/app.py" in blocked["blocking_reasons"][0]
    assert app.read_text() == "operator edit\n" and _git(env.repo, "rev-parse", "HEAD") == env.base
    assert original == (index.read_bytes(), index.stat().st_mtime_ns, receipt.read_bytes())
    assert env.ledger.get_run(RUN) == before and not env.ledger.list_spans(RUN)


def test_preview_non_git_blocked_gate_and_concurrent_change(snapshot_run, monkeypatch):
    paths, ledger, project, snapshot = snapshot_run
    entry = {"op": "D", "baseline_sha256": "a" * 64, "new_sha256": None}
    manifest = snapshot.parent / "manifest.json"
    manifest.write_text(json.dumps({"files": {"old.txt": entry}}))
    _require_read_only(ledger, monkeypatch)
    preview = integrator.preview_apply_run(RUN, ledger=ledger, run_dir=paths.runs_dir / RUN)
    assert preview["ok"] and not preview["allowed"] and preview["workspace_clean"] is None
    assert preview["blocking_reasons"] == ["missing_integration_verification"]
    assert preview["changed_files"] == [
        {"path": "old.txt", "status": "D", "file_uri": (project / "old.txt").resolve().as_uri()}
    ]
    assert "1 file(s)" in preview["diff_stat"]
    states = iter(["old", "new", "new", "latest"])
    monkeypatch.setattr(integrator, "_integration_state_id", lambda *a, **kw: next(states))
    conflict = integrator.preview_apply_run(RUN, ledger=ledger, paths=paths)
    assert not conflict["ok"] and conflict["error"] == "preview_conflict" and conflict["retryable"]
    assert not (snapshot.parent / "final.patch").exists()
