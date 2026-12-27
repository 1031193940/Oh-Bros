"""Exercise real review delivery, FULL proof production and replay checkpoints."""
import json
import os
import sys
from pathlib import Path

import pytest
import test_p0_review_replay_spec as spec
from test_p0_review_replay_spec import db as db
from test_windows_sandbox_policy import _RecordedWorker

from oh_bros import runner
from oh_bros.contracts import TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.quality import blind_review, review_replay as replay, verifier
from oh_bros.quality.replay_import_guard import ReplayImportGuard
from oh_bros.quality.report_parser import parse_claimed_report
from oh_bros.quality.review_orchestrator import extract_coverage_criterion_ids, extract_failing_finding_criterion_ids
from oh_bros.workspace import integrator as hub


def submit(db, root, pack, report, native, monkeypatch):
    if native:
        tid, token = spec._native_review_task(db, root, pack.pack_path, review_target="integration")
        spec._submit(tid, token, report)
    else:
        spec._save_agent(db)
        brief = TaskBrief(goal="review", role="verify_review", access="read_only",
                          review_target="integration", upstream_refs=[str(pack.pack_path)])
        row, _ = db.prepare_task(run_id=spec.RUN, request_id="cli", project_root=str(root), brief=brief,
                                 agent_id="codex", family="openai", model="openai-flagship", effort="xhigh")
        tid = row["task_id"]
        events = [{"type": "item.completed", "item": {"type": "agent_message", "text": report}}]
        monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _RecordedWorker(events))
        runner.execute_task(tid)
    obs = spec._stored_observed(db, tid)
    assert obs["review_verdict"] == "fail" and obs["review_coverage_ok"]
    return tid, obs


@pytest.mark.parametrize("native", [False, True])
@pytest.mark.parametrize("as_json", [False, True])
@pytest.mark.parametrize("scenario", ["hit", "generation", "legacy", "mixed", "race", "off", "unlocated", "overflow", "drift"])
def test_submit(db, tmp_path, monkeypatch, native, as_json, scenario):
    paths = resolve_paths()
    directory = paths.runs_dir / spec.RUN
    tree = directory / "integration" / "snapshot"
    tree.mkdir(parents=True)
    (directory / "baseline_snapshot").mkdir()
    (tree.parent / "manifest.json").write_text('{"files":{}}')
    keys = ["gate", "other"] + ([f"more{i}" for i in range(6)] if scenario == "overflow" else [])
    checks = [dict(id=k, cmd=f"python -m ruff check {k}.py", mode="must_pass") for k in keys]
    root = spec._plain_project(tmp_path, spec._frozen_contract(checks))
    db.ensure_run(spec.RUN, str(root))
    db.set_run_integration_info(spec.RUN, worktree=str(tree))
    prefs = paths.config_dir / "preferences.yaml"
    prefs.write_text("perf_rollout:\n  exact_check_sharing: true\n")
    digest = hub.compute_contract_sha256(root)
    monkeypatch.setattr(verifier, "run_trusted_check_command", lambda *a, **kw: (0, "passed", []))
    outcome = hub.IntegrationOutcome(integration_worktree=str(tree))
    hub._verify_integration(db.get_run(spec.RUN), db, outcome, directory, batch_mode=True, paths=paths)
    assert outcome.verification_passed, outcome.verification_detail
    pack = blind_review.build_blind_review_pack(spec.RUN, target="integration", ledger=db, paths=paths, include_context_pack=False)
    if scenario == "off":
        prefs.write_text(prefs.read_text() + "  review_observation_reuse: false\n")
    else:
        prefs.write_text(prefs.read_text() + "  review_observation_reuse: true\n")
    assert digest == hub.compute_contract_sha256(root)
    if scenario == "generation":
        db.bump_integration_verify_gen(spec.RUN)
    if scenario == "drift":
        monkeypatch.setenv("REPLAY_TEST_CHANGE", "1")
    summary = "inspected app.py:2" if scenario == "unlocated" else "criterion: other inspected app.py:2"
    detail = "race observed" if scenario == "race" else "broken result"
    finding = dict(severity="high", kind="bug", location="app.py:1", detail=detail, criterion_id="gate")
    marker = "criterion_id=gate"
    if scenario in ("legacy", "unlocated"):
        finding.pop("criterion_id")
        marker = "src/criterion_id=bogus/file.py"
        finding["detail"] = marker + " " + detail
    items = [finding]
    md = f"## Status\ndone\n## Summary\nVerdict: fail\n{summary}\n## Findings\n- [high][bug] app.py:1 — {marker} {detail}"
    if scenario == "mixed":
        items.append(dict(detail="legacy"))
        md += "\n- legacy"
    if scenario == "overflow":
        for key in keys[2:] + [f"unknown{i}" for i in range(12)]:
            items.append(dict(finding, criterion_id=key))
            md += f"\n- [low][bug] app.py:1 — criterion_id={key} broken"
    report = json.dumps(dict(verdict="fail", summary=summary, findings=items)) if as_json else md
    calls = []
    monkeypatch.setattr(replay, "_run_replay_check", lambda **kw: (0, "passed", calls.append(kw) or []))
    tid, obs = submit(db, root, pack, report, native, monkeypatch)
    receipts = obs["replay_receipts"]
    if scenario == "unlocated":
        assert not calls and obs["liveness_diagnostics"]["review_replay_status"] == "unlocated"
        assert db.get_task(tid)["state"] == "needs_decision"
        return
    if scenario == "mixed":
        assert [r["criterion_id"] for r in receipts] == ["gate", "other"]
        return
    if scenario == "overflow":
        assert len(receipts) == 19 and all(r["verdict"] == "inconclusive" for r in receipts[7:])
        assert [r["criterion_id"] for r in receipts[:7]] == ["gate", *keys[2:]]
        assert db.get_review_replay_cursor(tid, 1)["pending"] == []
        return
    receipt, = receipts
    assert receipt["criterion_id"] == ("other" if scenario == "legacy" else "gate")
    assert receipt["verdict"] == "contradicted"
    if scenario in ("hit", "legacy"):
        assert not calls and receipt["source"] == "integration_observation" and receipt["binding_sha256"]
    else:
        assert len(calls) == 1 and calls[0]["exec_cwd"] != tree and receipt["source"] == "replay"


@pytest.mark.parametrize("guard_error", [None, "did not load", "violation"])
def test_frozen_task_replay_uses_source_venv_and_guard(db, tmp_path, monkeypatch, guard_error):
    paths = resolve_paths()
    root = spec._plain_project(tmp_path)
    tree = tmp_path / "candidate"
    (tree / "tests").mkdir(parents=True)
    (tree / "tests" / "test_gate.py").write_text("print('passed')\n")
    (tree / ".venv").mkdir()
    (root / ".venv").mkdir()
    base = "c" * 40
    frozen = verifier.freeze_test_paths(source_root=tree, run_dir=paths.runs_dir / spec.RUN,
                                        frozen_paths=["tests/**"], base_commit=base)
    assert frozen is not None
    tid, brief = spec._target_task(db, root, request_id="frozen-env", check=f'"{sys.executable}" tests/test_gate.py',
                                   frozen_paths=["tests/**"])
    db.set_task_base_commit_used(tid, base)
    db.set_task_paths(tid, worktree_path=str(tree))
    guards = []

    def verify(**kwargs):
        copy, env = kwargs["work_dir"], kwargs["extra_env"]
        assert copy != tree and not (copy / ".venv").exists() and kwargs["freeze_dir"] == frozen
        assert env["UV_NO_SYNC"] == "1"
        assert env["VIRTUAL_ENV"] == env["UV_PROJECT_ENVIRONMENT"] == str(tree / ".venv")
        guard, imports = map(Path, env["PYTHONPATH"].split(os.pathsep))
        assert imports == copy and (guard / "sitecustomize.py").is_file()
        guards.append(guard)
        return verifier.verify_with_frozen_overlay(**kwargs)

    monkeypatch.setattr(replay, "verify_with_frozen_overlay", verify)
    if guard_error == "did not load":
        monkeypatch.setattr(ReplayImportGuard, "was_loaded", lambda self: False)
    elif guard_error == "violation":
        monkeypatch.setattr(ReplayImportGuard, "read_violation", lambda self: "blocked import")
    receipt, = replay.replay_cited_frozen_checks(
        run_id=spec.RUN, task_id="review", review_target=tid, review_text="Verdict: fail\nAC-1 regressed.",
        review_verdict="fail", findings=[spec.ParsedFinding(severity="high", criterion_id="AC-1")],
        review_meta={"spec_digest": blind_review.compute_spec_digest([brief]), "diff_sha256": spec.DIFF_SHA},
        ledger=db, paths=paths, project_root=root,
    )
    if guard_error:
        assert receipt.verdict == "inconclusive" and guard_error in receipt.excerpt, receipt.excerpt
    else:
        assert receipt.verdict == "contradicted", receipt.excerpt
    assert len(guards) == 1 and not guards[0].exists()


def test_checkpoint(db, tmp_path, monkeypatch):
    ids = [f"gate{i}" for i in range(7)] + [f"unknown{i}" for i in range(12)]
    root = spec._plain_project(tmp_path, spec._frozen_contract([dict(id=k, cmd=f"ruff check {k}") for k in ids[:7]]))
    db.ensure_run(spec.RUN, str(root))
    meta = dict(diff_sha256=spec._live_workspace_sha(root), ac_catalog="[]")
    text = "## Summary\ncriterion: extra app.py:1\n## Findings\n" + "\n".join(
        f"- [low][bug] app.py:1 — criterion_id={k} broken" for k in [*ids, "doc"])
    text += "\n- [blocker][bug] app.py:1 — criterion_id=gate1 broken"
    findings = parse_claimed_report(text).findings
    ids[:2] = reversed(ids[:2])
    assert extract_coverage_criterion_ids(text) == ["extra"]
    assert extract_failing_finding_criterion_ids(findings) == (ids + ["doc"], True)
    calls, diag = [], {}
    monkeypatch.setattr(replay, "_run_replay_check", lambda **kw: (1, "failed", calls.append(kw["criterion_id"]) or []))
    kwargs = dict(run_id=spec.RUN, task_id="review", review_target="workspace_diff", review_text=text, findings=findings,
                  review_verdict="fail", ledger=db, paths=resolve_paths(), project_root=root, review_meta=meta,
                  review_declarative_ids=["doc"], diagnostics=diag)
    replay.replay_cited_frozen_checks(**kwargs)
    assert calls == ids[:5] and db.get_review_replay_cursor("review", 1)["pending"] == ids[5:7] + ids[17:]
    assert "declarative" in diag["review_replay_exempt"]["doc"]
    receipts = replay.replay_cited_frozen_checks(**kwargs)
    assert [r.criterion_id for r in receipts] == ids and calls == ids[:7]
    assert all(r.verdict == "inconclusive" and not r.cmd for r in receipts[7:])
    assert db.get_review_replay_cursor("review", 1)["pending"] == []
