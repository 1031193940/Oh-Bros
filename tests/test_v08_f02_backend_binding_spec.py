"""F2 binds each confirmed delivery to the integration state and spec shown by its preview."""
import hashlib
import json
import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import Mock

import pytest

from oh_bros import cli
from oh_bros.check_rules import compute_spec_digest
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.ui import app_tools, service
from oh_bros.workspace import integrator
from test_m4_apply_mark_applied_spec import RUN, _audits, _git, _init_env, _main_state, _make_integration
from test_v08_f03_f04_f13_release_and_review_spec import _verify_and_review


@pytest.fixture
def git_run(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    tip = _make_integration(env)
    env.ledger.record_integration_verification(
        RUN, integration_state_id=f"git:{tip}", spec_digest=compute_spec_digest([]), passed=True, checks=[],
    )
    return env


def preview_keys(env):
    preview = service.apply_preview(RUN, paths=env.paths)
    assert preview["ok"], preview
    return {"expected_state_id": preview["state_id"], "expected_spec_digest": preview["spec_digest"]}


def advance(worktree, filename):
    (worktree / filename).write_text(filename, encoding="utf-8")
    _git(worktree, "add", filename)
    _git(worktree, "commit", "-m", filename)
    return _git(worktree, "rev-parse", "HEAD")


def delivery_state(env):
    run = env.ledger.get_run(RUN)
    artifact_dir = env.paths.runs_dir / RUN / "integration"
    return (_main_state(env), _git(env.repo, "ls-files", "--stage"),
            run["applied_state"], run["rollback_ref"], run["apply_override_reason"], _audits(env, RUN),
            [(p.name, p.read_bytes()) for p in (artifact_dir / "final.patch", artifact_dir / "applied-git.json")
             if p.exists()])


@pytest.mark.parametrize("moves", [0, 1, 2], ids=["stable", "retry", "conflict"])
def test_preview_one_locked_window_with_pinned_diffs(git_run, monkeypatch, moves):
    env = git_run
    wt = Path(env.ledger.get_run(RUN)["integration_worktree"])
    lock, collect, git_out = integrator._locked_run, integrator.collect_release_gate_evidence, service._git_out
    windows, snapshots, advances = [], [], []

    @contextmanager
    def locked(*args):
        with lock(*args) as run:
            windows.append("enter")
            yield run
            windows.append("exit")

    def observed(*args):
        assert windows == ["enter"]
        evidence = collect(*args)
        snapshots.append(evidence)
        return evidence

    def move_between_diff_reads(project, args):
        assert windows == ["enter"]
        result = git_out(project, args)
        if args[0] == "diff":
            assert snapshots[-1]["state_id"].removeprefix("git:") in args
            if "--stat" in args and len(advances) < moves:
                advances.append(advance(wt, f"change-{len(advances)}"))
        return result

    monkeypatch.setattr(integrator, "_locked_run", locked)
    monkeypatch.setattr(integrator, "collect_release_gate_evidence", observed)
    monkeypatch.setattr(service, "_git_out", move_between_diff_reads)
    assert env.ledger.acquire_apply_lock(env.repo, RUN, os.getpid())
    try:
        preview = service.apply_preview(RUN, paths=env.paths)
    finally:
        env.ledger.release_apply_lock(env.repo, RUN)
    assert windows == ["enter", "exit"] and len(snapshots) == min(1 + moves, 2)
    evidence = snapshots[-1]
    if moves == 2:
        assert preview == {
            "ok": False, "error": "preview_conflict", "retryable": True, "run_id": RUN,
            "state_id": f"git:{advances[-1]}", "spec_digest": evidence["spec_digest"], "release_gate": None,
            "detail": "Integration state changed while building the preview; refresh preview.",
        }
        return
    assert preview["ok"] and preview["workspace_clean"] and preview["apply_lock_holder"]["run_id"] == RUN
    assert preview["state_id"] == "git:" + _git(wt, "rev-parse", "HEAD")
    for key in ("state_id", "spec_digest"):
        assert preview[key].encode() == preview["release_gate"][key].encode() == evidence[key].encode()
    decision = integrator.evaluate_release_gate_policy(evidence)
    assert preview["release_gate"] == {
        **decision, **{k: evidence[k] for k in ("strict", "proof_ok", "active_failures", "state_id", "spec_digest",
                                               "effective_spec_digest")}, "apply_override_reason": "",
    }
    paths = {item["path"] for item in preview["changed_files"]}
    assert paths == ({"src/app.py", "change-0"} if moves else {"src/app.py"})
    assert all(p in preview["diff_stat"] for p in paths)


@pytest.mark.parametrize("mode", ["apply", "branch", "patch"])
@pytest.mark.parametrize("state,spec", [(None, None), (None, "spec"), ("state", None), ("  ", "spec"), ("state", 17)])
def test_ui_requires_both_keys_before_delivery(monkeypatch, mode, state, spec):
    paths = resolve_paths()
    apply = Mock(side_effect=AssertionError("missing binding reached delivery"))
    monkeypatch.setattr(service, "apply_run_to_main", apply)
    args = dict(action="apply", run_id=RUN, confirm=True, mode=mode, expected_state_id=state, expected_spec_digest=spec)
    for result in (service.run_action(**args), app_tools.oh_bros_ui_run_action(**args).structured_content):
        assert result == {
            "ok": False, "error": "preview_binding_required", "retryable": True, "action": "apply",
            "run_id": RUN, "mode": mode, "required": ["expected_state_id", "expected_spec_digest"],
            "message": "Refresh the apply preview and confirm with expected_state_id and expected_spec_digest.",
        }
    apply.assert_not_called()
    assert not paths.data_dir.exists() and not paths.config_dir.exists() and not paths.cache_dir.exists()


@pytest.mark.parametrize("required,state,spec", [
    (True, None, None), (True, 1, "spec"), (True, "state", " "), (False, "state", None),
    (False, None, "spec"), (False, "", ""), (False, "state", 1),
])
def test_integrator_rejects_incomplete_keys_before_lock_or_ledger(monkeypatch, required, state, spec):
    monkeypatch.setattr(integrator, "_apply_lock", Mock(side_effect=AssertionError("acquired apply lock")))
    ledger = Mock(spec_set=Ledger)
    result = integrator.apply_run_to_main(RUN, ledger=ledger, expected_state_id=state, expected_spec_digest=spec,
                                          require_preview_binding=required)
    assert result["error"] == "preview_binding_required" and result["mode"] == "branch" and result["retryable"]
    assert not ledger.mock_calls


@pytest.mark.parametrize("mode", ["apply", "branch", "patch"])
def test_integration_advance_rejects_old_preview_in_every_mode(git_run, mode):
    env = git_run
    keys = preview_keys(env)
    tip = advance(Path(env.ledger.get_run(RUN)["integration_worktree"]), "new-file")
    before = delivery_state(env)
    # Supplying both keys activates binding even for direct callers using the default flag.
    result = integrator.apply_run_to_main(RUN, ledger=env.ledger, paths=env.paths, mode=mode,
                                          override_reason="attempted override", **keys)
    assert result["error"] == "preview_stale" and result["retryable"] and result["mode"] == mode
    assert result["stale_fields"] == ["state_id"] and result["reasons"] == ["preview_stale"]
    assert result["current_state_id"] == f"git:{tip}" and result["current_spec_digest"] == keys["expected_spec_digest"]
    assert {k: result[k] for k in keys} == keys
    assert delivery_state(env) == before


def test_ac_edit_precedes_blocked_gate_and_override_audit(git_run):
    env = git_run
    tip = _git(Path(env.ledger.get_run(RUN)["integration_worktree"]), "rev-parse", "HEAD")
    _verify_and_review(env, RUN, tip)
    keys = preview_keys(env)
    assert service.build_release_gate_view(RUN, env.ledger, env.paths)["allowed"]
    writer = next(row for row in env.ledger.list_tasks(RUN) if row["agent_id"] == "writer")
    brief = json.loads(writer["brief_json"])
    brief["acceptance_criteria"][0]["text"] += " under the revised spec"
    with env.ledger._tx() as db:
        db.execute("UPDATE tasks SET brief_json=? WHERE task_id=?", (json.dumps(brief), writer["task_id"]))
    before = delivery_state(env)
    result = service.run_action("apply", RUN, confirm=True, override_reason="attempted override", paths=env.paths, **keys)
    assert result["error"] == "preview_stale" and result["stale_fields"] == ["spec_digest"]
    assert result["current_state_id"] == keys["expected_state_id"]
    assert result["current_spec_digest"] == preview_keys(env)["expected_spec_digest"] != keys["expected_spec_digest"]
    assert not result["release_gate"]["allowed"] and result["release_gate"]["blocking_reasons"]
    assert delivery_state(env) == before and not _audits(env, RUN)


def test_allowed_gate_cannot_audit_or_apply_a_stale_spec(git_run):
    env = git_run
    keys = preview_keys(env)
    keys["expected_spec_digest"] += "-stale"
    before = delivery_state(env)
    result = service.run_action("apply", RUN, confirm=True, override_reason="audit me", paths=env.paths, **keys)
    assert result["release_gate"]["allowed"] and result["error"] == "preview_stale"
    assert result["stale_fields"] == ["spec_digest"] and delivery_state(env) == before and not _audits(env, RUN)


def test_missing_gate_is_retryable_stale_even_for_patch(git_run, monkeypatch):
    env = git_run
    keys = preview_keys(env)
    before = delivery_state(env)
    monkeypatch.setattr(integrator, "_evaluate_release_gate", Mock(side_effect=RuntimeError("unavailable")))
    result = service.run_action("apply", RUN, mode="patch", confirm=True, paths=env.paths, **keys)
    assert result["error"] == "preview_stale" and result["detail"] == "unavailable" and result["retryable"]
    assert result["current_state_id"] is None and result["current_spec_digest"] is None
    assert result["stale_fields"] == ["state_id", "spec_digest"] and result["mode"] == "patch"
    assert delivery_state(env) == before


@pytest.mark.parametrize("mode", ["branch", "patch"])
def test_bound_export_uses_the_gate_approved_commit(git_run, monkeypatch, mode):
    env = git_run
    keys = preview_keys(env)
    before = delivery_state(env)
    wt = Path(env.ledger.get_run(RUN)["integration_worktree"])
    evaluate = integrator._evaluate_release_gate

    def move_after_gate(*args, **kwargs):
        gate = evaluate(*args, **kwargs)
        advance(wt, "after-check")
        return gate

    monkeypatch.setattr(integrator, "_evaluate_release_gate", move_after_gate)
    moved = service.run_action("apply", RUN, mode=mode, confirm=True, paths=env.paths, **keys)
    assert moved["error"] == "candidate_moved" and moved["mode"] == mode
    assert delivery_state(env) == before
    monkeypatch.setattr(integrator, "_evaluate_release_gate", evaluate)
    fresh = service.run_action("apply", RUN, mode=mode, confirm=True, paths=env.paths, **preview_keys(env))
    assert fresh["ok"] and fresh["mode"] == mode and "after-check" in Path(fresh["patch"]).read_text()
    assert _git(env.repo, "rev-parse", "HEAD") == env.base


def test_main_advance_preserves_head_worktree_index_and_audit(git_run):
    env = git_run
    keys = preview_keys(env)
    current = advance(env.repo, "main-change")
    local = env.repo / "local"
    local.write_bytes(b"staged")
    _git(env.repo, "add", "local")
    local.write_bytes(b"unstaged")
    before = delivery_state(env)
    result = service.run_action("apply", RUN, confirm=True, paths=env.paths, override_reason="attempt", **keys)
    assert result["error"] == "base_moved" and result["mode"] == "apply" and result["current"] == current
    assert delivery_state(env) == before and local.read_bytes() == b"unstaged"


@pytest.mark.parametrize("moved,error", [("main", "base_moved"), ("integration", "candidate_moved")])
def test_ref_move_after_gate_leaves_no_override_audit(git_run, monkeypatch, moved, error):
    env = git_run
    keys = preview_keys(env)
    target = env.repo if moved == "main" else Path(env.ledger.get_run(RUN)["integration_worktree"])
    evaluate = integrator._evaluate_release_gate
    after_move = None

    def move_after_gate(*args, **kwargs):
        nonlocal after_move
        gate = evaluate(*args, **kwargs)
        assert gate["release_gate"]["allowed"]
        advance(target, "after-gate")
        after_move = delivery_state(env)
        return gate

    monkeypatch.setattr(integrator, "_evaluate_release_gate", move_after_gate)
    result = service.run_action("apply", RUN, confirm=True, override_reason="audit me", paths=env.paths, **keys)
    assert result["ok"] is False and result["error"] == error and result["retryable"]
    assert _audits(env, RUN) == [] and env.ledger.get_run(RUN)["apply_override_reason"] == ""
    assert delivery_state(env) == after_move


@pytest.mark.parametrize("audit_fails", [False, True])
def test_git_apply_requires_override_audit_before_main_write(git_run, monkeypatch, audit_fails):
    env = git_run
    keys = preview_keys(env)
    before = _main_state(env)
    if audit_fails:
        monkeypatch.setattr(Ledger, "record_apply_override", Mock(side_effect=sqlite3.OperationalError("audit busy")))
    result = service.run_action("apply", RUN, confirm=True, override_reason="audited note", paths=env.paths, **keys)
    run = env.ledger.get_run(RUN)
    if audit_fails:
        assert result["ok"] is False and result["error"] == "Failed to audit apply override: audit busy"
        assert run["applied_state"] == "unapplied" and run["apply_override_reason"] == ""
        assert not _audits(env, RUN) and _main_state(env) == before
    else:
        assert result["ok"] and run["applied_state"] == "applied"
        assert [row["detail"] for row in _audits(env, RUN)] == [run["apply_override_reason"]] == ["audited note"]
        assert _git(env.repo, "rev-parse", "HEAD") == keys["expected_state_id"].removeprefix("git:")


@pytest.mark.parametrize("entry", ["tool", "direct", "cli"])
def test_bound_ui_and_unbound_legacy_apply_then_confirm_only_rollback(git_run, entry, capsys):
    env = git_run
    if entry == "tool":
        keys = preview_keys(env)
        result = app_tools.oh_bros_ui_run_action("apply", RUN, confirm=True, **{k: f" {v} " for k, v in keys.items()})
        reply = result.structured_content
    elif entry == "direct":
        reply = integrator.apply_run_to_main(RUN, ledger=env.ledger, paths=env.paths, mode="apply")
    else:
        assert cli.main(["apply", RUN, "--mode", "apply"]) == 0
        reply = json.loads(capsys.readouterr().out)
    assert reply["ok"] and reply["mode"] == "apply" and env.ledger.get_run(RUN)["applied_state"] == "applied"
    assert (env.repo / "src/app.py").read_text().strip() == "VALUE = 2"
    assert app_tools.oh_bros_ui_run_action("rollback", RUN).structured_content["error"] == "confirm=True required"
    assert app_tools.oh_bros_ui_run_action("rollback", RUN, confirm=True).structured_content["ok"]
    assert _git(env.repo, "rev-parse", "HEAD") == env.base and env.ledger.get_run(RUN)["applied_state"] == "rolled_back"


@pytest.fixture
def snapshot_run(tmp_path, monkeypatch):
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    project = tmp_path / "project"
    project.mkdir()
    directory = paths.runs_dir / RUN / "integration"
    snapshot = directory / "snapshot"
    snapshot.mkdir(parents=True)
    ledger.ensure_run(RUN, str(project))
    ledger.set_run_integration_info(RUN, worktree=str(snapshot))
    return paths, ledger, project, snapshot


def test_snapshot_preview_uses_pinned_files_and_retries_a_manifest_swap(snapshot_run, monkeypatch):
    paths, ledger, project, snapshot = snapshot_run
    directory = snapshot.parent
    manifest = directory / "manifest.json"
    entry = {"op": "D", "baseline_sha256": "a" * 64, "new_sha256": None}

    def publish(name):
        manifest.write_text(json.dumps({"files": {name: entry}}), encoding="utf-8")

    publish("old")
    pin = integrator._read_non_git_manifest_pinned
    reads = []

    def swap_after_pin(run_dir):
        result = pin(run_dir)
        reads.append(result[1])
        if len(reads) == 1:
            publish("new")
        return result

    monkeypatch.setattr(integrator, "_read_non_git_manifest_pinned", swap_after_pin)
    preview = service.apply_preview(RUN, paths=paths)
    assert reads == [{"old": entry}, {"new": entry}]
    assert preview["ok"] and preview["state_id"] == preview["release_gate"]["state_id"]
    assert preview["changed_files"] == [{"path": "new", "status": "D", "file_uri": (project / "new").as_uri()}]
    publish("newer")
    result = service.run_action("apply", RUN, mode="patch", confirm=True, paths=paths,
                                expected_state_id=preview["state_id"], expected_spec_digest=preview["spec_digest"])
    assert result["error"] == "preview_stale" and result["stale_fields"] == ["state_id"]
    assert ledger.get_run(RUN)["applied_state"] == "unapplied" and not list(project.iterdir())


@pytest.fixture
def published_snapshot(snapshot_run):
    paths, ledger, project, snapshot = snapshot_run
    manifest = snapshot.parent / "manifest.json"
    candidate = snapshot / "value.txt"
    candidate.write_bytes(b"approved")
    entry = {"op": "A", "baseline_sha256": None, "new_sha256": hashlib.sha256(b"approved").hexdigest()}
    manifest.write_text(json.dumps({"files": {candidate.name: entry}}), encoding="utf-8")
    preview = service.apply_preview(RUN, paths=paths)
    assert preview["ok"]
    keys = {"expected_state_id": preview["state_id"], "expected_spec_digest": preview["spec_digest"]}
    return manifest, candidate, keys


@pytest.mark.parametrize("change", ["manifest", "missing_manifest", "file", "stable"])
def test_snapshot_patch_checks_gate_pin_at_export(snapshot_run, published_snapshot, monkeypatch, change):
    paths, ledger, project, snapshot = snapshot_run
    manifest, candidate, keys = published_snapshot
    evaluate = integrator._evaluate_release_gate

    def publish_after_gate(*args, **kwargs):
        gate = evaluate(*args, **kwargs)
        if change == "manifest":
            # Same files, different bytes: patch must bind to the digest itself.
            manifest.write_bytes(manifest.read_bytes() + b"\n")
        elif change == "missing_manifest":
            manifest.unlink()
        elif change == "file":
            candidate.write_bytes(b"replaced")
        return gate

    monkeypatch.setattr(integrator, "_evaluate_release_gate", publish_after_gate)
    result = service.run_action("apply", RUN, mode="patch", confirm=True, paths=paths, **keys)
    assert result["mode"] == "patch"
    if change == "stable":
        assert result["ok"] and Path(result["manifest"]) == manifest and Path(result["snapshot"]) == snapshot
    else:
        assert result["ok"] is False and result["retryable"] and result["error"] == "candidate_moved"
    assert ledger.get_run(RUN)["applied_state"] == "unapplied" and not list(project.iterdir())


@pytest.mark.parametrize("case", [
    "success", "destination_conflict", "audit_failure", "interrupted_success", "interrupted_audit_failure",
])
def test_snapshot_apply_audits_only_after_preflight(snapshot_run, published_snapshot, monkeypatch, case):
    paths, ledger, project, _ = snapshot_run
    manifest, candidate, keys = published_snapshot
    run_dir = manifest.parent.parent
    (run_dir / "baseline_snapshot").mkdir()
    ledger.record_integration_verification(
        RUN, integration_state_id=keys["expected_state_id"], spec_digest=keys["expected_spec_digest"],
        passed=True, checks=[],
    )
    dest = project / candidate.name
    receipt = run_dir / "rollback_manifest.json"
    if case.startswith("interrupted"):
        # Simulate a previous apply which installed the addition but did not mark it applied.
        dest.write_bytes(candidate.read_bytes())
        info = json.loads(manifest.read_bytes())["files"][candidate.name]
        receipt.write_text(json.dumps({"ops": [{"rel": candidate.name, **info}]}), encoding="utf-8")
        ledger.set_run_applied(RUN, applied_state="applying", rollback_ref=str(receipt))
    elif case == "destination_conflict":
        dest.write_bytes(b"local edit")
    if case.endswith("audit_failure"):
        monkeypatch.setattr(Ledger, "record_apply_override", Mock(side_effect=OSError("audit busy")))

    state = ledger.get_run(RUN)["applied_state"]
    before = dest.read_bytes() if dest.exists() else None
    result = service.run_action("apply", RUN, confirm=True, paths=paths, override_reason="audited note", **keys)
    audits = [row["detail"] for row in ledger.list_integrations(RUN) if row["status"] == "apply_override"]
    run = ledger.get_run(RUN)
    if case.endswith("success"):
        assert result["ok"] and run["applied_state"] == "applied" and dest.read_bytes() == candidate.read_bytes()
        assert audits == [run["apply_override_reason"]] == ["audited note"]
    else:
        assert result["ok"] is False
        if case.endswith("audit_failure"):
            assert result["error"] == "Failed to audit apply override: audit busy"
        else:
            assert "destination differs" in result["error"]
        assert (dest.read_bytes() if dest.exists() else None) == before
        assert audits == [] and run["apply_override_reason"] == "" and run["applied_state"] == state
