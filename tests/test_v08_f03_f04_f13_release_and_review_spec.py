"""P4 release decisions, Git state fencing and full blind-spec delivery."""
from __future__ import annotations

import hashlib
import json
import stat
import sys
from pathlib import Path

import pytest

from oh_bros import mcp_server
from oh_bros.contracts import AcceptanceCriterion, TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.quality import blind_review
from oh_bros.quality.review_orchestrator import evaluate_review_evidence, resolve_expected_read_roots
from oh_bros.quality.review_pack_meta import ac_read_confirmed, ac_sidecar_path, verified_ac_body
from oh_bros.quality.review_replay import extract_cli_read_files
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.ui import service
from oh_bros.workspace import integrator
from test_m3_mcp_convergence_delta_spec import _seed_review
from test_m4_apply_mark_applied_spec import RUN, _git, _init_env, _main_state, _make_integration


@pytest.mark.parametrize("families,verdicts,proof,pending,failures,allowed", [
    (["one"], ["pass"], True, None, [], False),
    (["one", "two"], ["pass", "fail"], True, None, [], False),
    (["one", "two"], ["unverified", "pass"], True, None, [], False),
    (["writer", "two"], ["pass", "pass"], True, None, [], False),
    (["one", "two"], ["pass", "pass"], False, None, [], False),
    (["one", "two"], ["pass", "pass"], True, "integration", [], False),
    (["one", "two"], ["pass", "pass"], True, None, ["verification_failed"], False),
    (["one", "two"], ["pass", "pass"], True, None, [], True),
])
def test_one_release_decision(tmp_path, monkeypatch, families, verdicts, proof, pending, failures, allowed):
    env = _init_env(tmp_path, monkeypatch)
    tip = _make_integration(env)
    evidence = dict(strict=True, state_id=f"git:{tip}", spec_digest="spec", proof_ok=proof,
                    active_failures=failures, risk_effective_final="critical", author_families=["writer"],
                    delivered_review_families=families, review_verdicts=verdicts,
                    review_task_id="review", review_pending=pending)
    monkeypatch.setattr(integrator, "collect_release_gate_evidence", lambda *_: evidence)
    dashboard = service.build_release_gate_view(RUN, env.ledger, env.paths)
    preview = service.apply_preview(RUN, paths=env.paths)["release_gate"]
    applied = integrator.apply_run_to_main(RUN, mode="apply", ledger=env.ledger, paths=env.paths,
                                           override_reason="audited")
    assert applied["ok"] is allowed, applied
    for key in ("allowed", "blocking_reasons", "overridable", "allowed_modes", "input_digest"):
        assert dashboard[key] == preview[key] == applied["release_gate"][key]
    assert dashboard["allowed"] is allowed and bool(dashboard["blocking_reasons"]) != allowed
    assert dashboard["overridable"] is False and {"branch", "patch"} <= set(dashboard["allowed_modes"])


def _verify_and_review(env, rid, tip):
    ledger = env.ledger
    check = AcceptanceCriterion(id="value", text="integrated value is two", mode="must_pass",
                                check=f'"{sys.executable}" -c "from src.app import VALUE; assert VALUE == 2"')
    brief = TaskBrief(goal="update application", risk="medium", access="write", write_scope=["src/app.py"],
                      acceptance_criteria=[check])
    row, _ = ledger.prepare_task(run_id=rid, request_id="writer", project_root=str(env.repo), brief=brief,
                                 agent_id="writer", family="one", model=None, effort=None)
    with ledger._tx() as conn:
        conn.execute("UPDATE tasks SET integrated=1,state='accepted' WHERE task_id=?", (row["task_id"],))
    run = ledger.get_run(rid)
    run_dir = env.paths.runs_dir / rid
    outcome = integrator.IntegrationOutcome(integration_worktree=run["integration_worktree"])
    integrator._verify_integration(run, ledger, outcome, run_dir)
    assert outcome.verification_passed, outcome.verification_detail
    gate = integrator.collect_release_gate_evidence(run, run_dir, ledger)
    assert gate["proof_ok"] and gate["state_id"] == f"git:{tip}"
    review = TaskBrief(goal="inspect app", role="verify_review", review_target="integration",
                       upstream_refs=["blind-integration-full.md"])
    row, _ = ledger.prepare_task(run_id=rid, request_id="review", project_root=str(env.repo),
                                 brief=review, agent_id="reader", family="two", model=None, effort=None)
    observed = dict(family="two", review_target="integration", integration_state_id=gate["state_id"],
                    review_verdict="pass", review_coverage_ok=True, spec_digest=gate["spec_digest"],
                    review_policy_digest=gate["review_policy_digest"], contract_sha256=gate["contract_sha256"])
    with ledger._tx() as conn:
        conn.execute("UPDATE tasks SET result_json=?,state='succeeded' WHERE task_id=?",
                     (json.dumps({"observed": observed}), row["task_id"]))


def test_apply_fences_base_then_requires_new_evidence(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    tip = _make_integration(env)
    _verify_and_review(env, RUN, tip)
    (env.repo / "unrelated").write_text("other change")
    _git(env.repo, "add", "unrelated")
    _git(env.repo, "commit", "-m", "independent change")
    current = _git(env.repo, "rev-parse", "HEAD")
    (env.repo / "local").write_text("staged")
    _git(env.repo, "add", "local")
    (env.repo / "local").write_text("unstaged")

    def snapshot():
        return (_main_state(env), _git(env.repo, "ls-files", "--stage"), (env.repo / "local").read_bytes(),
                env.ledger.get_run(RUN)["applied_state"])

    before = snapshot()
    for reason in ("", "approved override"):
        result = integrator.apply_run_to_main(RUN, mode="apply", ledger=env.ledger, override_reason=reason)
        assert (result["error"], result["base"], result["current"], result["approved_tip"],
                result["retryable"]) == ("base_moved", env.base, current, tip, True)
        assert snapshot() == before
    fresh = tmp_path / "fresh"
    _git(env.repo, "worktree", "add", "-b", "p4-fresh", str(fresh), current)
    _git(fresh, "cherry-pick", tip)
    new_tip = _git(fresh, "rev-parse", "HEAD")
    env.ledger.ensure_run("fresh", str(env.repo), base_commit=current)
    env.ledger.set_run_integration_info("fresh", branch="p4-fresh", worktree=str(fresh))
    assert not integrator.apply_run_to_main("fresh", mode="apply", ledger=env.ledger)["ok"]
    _verify_and_review(env, "fresh", new_tip)
    delivery = integrator.apply_run_to_main("fresh", mode="apply", ledger=env.ledger)
    assert delivery["ok"], delivery
    assert _git(env.repo, "rev-parse", "HEAD") == new_tip
    assert _git(env.repo, "show", ":local") == "staged" and (env.repo / "local").read_text() == "unstaged"


def test_candidate_moved_between_gate_and_apply(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    tip = _make_integration(env)
    _verify_and_review(env, RUN, tip)
    real = integrator._evaluate_release_gate

    def advance(run, run_dir, ledger):
        gate = real(run, run_dir, ledger)
        _git(Path(run["integration_worktree"]), "commit", "--allow-empty", "-m", "new candidate")
        return gate

    monkeypatch.setattr(integrator, "_evaluate_release_gate", advance)
    before = _main_state(env)
    result = integrator.apply_run_to_main(RUN, mode="apply", ledger=env.ledger, override_reason="audit")
    assert result["error"] == "candidate_moved" and result["approved_tip"] == tip
    assert result["current"] != tip and result["retryable"]
    assert _main_state(env) == before and env.ledger.get_run(RUN)["applied_state"] == "unapplied"


def test_full_ac_inline_sidecar_and_delta_binding(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    env.paths.config_dir.mkdir(parents=True, exist_ok=True)
    (env.paths.config_dir / "preferences.yaml").write_text(
        "perf_rollout:\n  review_plan_v2: false\n", encoding="utf-8",
    )
    tip = _make_integration(env)
    ledger = Ledger(resolve_paths().db_path)
    brief = TaskBrief(goal="code", access="write", acceptance_criteria=[
        AcceptanceCriterion(id="t-123456789a", text="?" * 8500),
        AcceptanceCriterion(id="round-2", text="SENTINEL end round 2 t-123456789a")])
    row, _ = ledger.prepare_task(run_id=RUN, request_id="spec", project_root=str(env.repo), brief=brief,
                                 agent_id="writer", family="one", model=None, effort=None)
    with ledger._tx() as conn:
        conn.execute("UPDATE tasks SET integrated=1,state='accepted' WHERE task_id=?", (row["task_id"],))
    pack = blind_review.build_blind_review_pack(RUN, ledger=ledger, paths=env.paths)
    meta = blind_review.parse_blind_review_pack_metadata(pack.pack_path)
    content = pack.pack_path.read_text(encoding="utf-8")
    assert "SENTINEL" not in content and meta["spec_truncated"] == meta["truncated"] == "true"
    catalog = json.loads(meta["ac_catalog"])
    assert [entry["id"] for entry in catalog] == ["AC-0001", "AC-0002"]
    body = verified_ac_body(pack.pack_path, meta, run_id=RUN)
    assert body and "SENTINEL" in body and "round 2" not in body and "t-123456789a" not in body
    assert hashlib.sha256(body.encode()).hexdigest() == meta["ac_delivery_digest"]
    assert verified_ac_body(pack.pack_path, {**meta, "integration_state_id": "other"}, run_id=RUN) is None
    sidecar = ac_sidecar_path(pack.pack_path)
    assert not sidecar.stat().st_mode & stat.S_IWUSR
    assert body in blind_review.render_blind_pack_for_prompt(pack.pack_path)
    assert "exceed inline transport budget" in blind_review.render_blind_pack_for_prompt(pack.pack_path, inline_budget=20)
    assert sidecar.name in blind_review.render_blind_pack_for_prompt(pack.pack_path, ac_read_path=sidecar)
    assert ac_read_confirmed(sidecar, [str(sidecar)], body)
    assert not ac_read_confirmed(sidecar, [str(tmp_path / sidecar.name)], body)
    text = "criterion: AC-0001 inspected src/app.py:1\ncriterion: AC-0002 inspected src/app.py:2\nVerdict: pass"
    kwargs = dict(diff_truncated=False, spec_truncated=True, ac_catalog=catalog)
    assert evaluate_review_evidence(text, **kwargs, ac_delivery_verified=True).effective_verdict == "pass"
    for report, received in ((text, False), (text.splitlines()[0] + "\nVerdict: pass", True)):
        result = evaluate_review_evidence(report, **kwargs, ac_delivery_verified=received)
        assert not result.coverage_ok and result.effective_verdict == "unverified"
    negative = evaluate_review_evidence("Bug in src/app.py:1.\nVerdict: fail", **kwargs)
    assert negative.effective_verdict == "fail" and not negative.coverage_ok
    tid = _seed_review(ledger, env.repo, RUN, "review", state_id=f"git:{tip}", pack=pack.pack_path)
    assert mcp_server._prior_full_integration_review(RUN, ledger, env.paths) is None
    result = json.loads(ledger.get_task(tid)["result_json"])
    result["observed"]["ac_delivery_digest"] = meta["ac_delivery_digest"]
    with ledger._tx() as conn:
        conn.execute("UPDATE tasks SET result_json=? WHERE task_id=?", (json.dumps(result), tid))
    assert mcp_server._prior_full_integration_review(RUN, ledger, env.paths) is not None
    sidecar.chmod(stat.S_IWRITE | stat.S_IREAD)
    sidecar.write_bytes(sidecar.read_bytes()[:-1])
    assert verified_ac_body(pack.pack_path, meta, run_id=RUN) is None
    assert mcp_server._prior_full_integration_review(RUN, ledger, env.paths) is None
    sidecar.unlink()
    assert "unavailable" in blind_review.render_blind_pack_for_prompt(pack.pack_path)


def test_pooled_checkout_and_cursor_receipts(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    tip = _make_integration(env)
    checkout = tmp_path / "pooled"
    _git(env.repo, "worktree", "add", "--detach", str(checkout), tip)
    kwargs = dict(review_target="integration", run_row=env.ledger.get_run(RUN), project_root=env.repo,
                  integration_state_id=f"git:{tip}", reviewer_base_commit=tip)
    assert str(checkout) in resolve_expected_read_roots(**kwargs, reviewer_worktree=checkout)
    assert str(env.repo) not in resolve_expected_read_roots(**kwargs, reviewer_worktree=env.repo)
    _git(checkout, "switch", "--detach", env.base)
    assert str(checkout) not in resolve_expected_read_roots(**kwargs, reviewer_worktree=checkout)
    events = tmp_path / "events.ndjson"
    rows = [
        {"type": "tool_call", "subtype": phase, "tool_call": {
            "readToolCall": {"args": {"path": path}, "result": result}}}
        for phase, path, result in [
            ("completed", "right.py", {"success": {"content": "ok"}}),
            ("started", "pending.py", {"success": True}),
            ("completed", "failed.py", {"error": "denied"}),
            ("completed", "false.py", {"success": False}),
        ]
    ]
    events.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")
    assert extract_cli_read_files(events) == ["right.py"]
