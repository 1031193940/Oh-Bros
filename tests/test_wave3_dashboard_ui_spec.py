"""Wave 3B dashboard contracts (AC3-3.1 through AC3-3.3)."""
import json
import os
import subprocess
from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml

from oh_bros import audit as audit_module
from oh_bros import paths as path_utils
from oh_bros import setup_cmd
from oh_bros.contracts import TaskBrief
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.storage.sqlite_ledger import Ledger, normalize_project_root
from oh_bros.ui import app_tools, service
from oh_bros.workspace import integrator


@pytest.fixture
def paths(monkeypatch):
    paths = path_utils.resolve_paths()
    path_utils.ensure_dirs(paths)
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *args, **kwargs: [])
    return paths


def task(ledger, project, name, *, agent="codex", **brief):
    row, _ = ledger.prepare_task(run_id="run-a", request_id=name, project_root=str(project),
                                 brief=TaskBrief(goal=name, **brief), agent_id=agent,
                                 family="google" if agent.startswith("native:") else "openai", model=None, effort=None)
    return row["task_id"]


@pytest.mark.parametrize("family", [None, "google", "deepseek_v4", "a" * 32])
def test_valid_host_family(family):
    assert service.validate_machine({"host_model_family": family}) == []


@pytest.mark.parametrize("family", ["", "auto", " google/bad ", "a/b", r"a\b", "foo*bar", "a" * 33, "two words", "_family", "UPPER", 4])
def test_invalid_host_family(family):
    with pytest.raises(ValueError):
        service.validate_machine({"host_model_family": family})


@pytest.mark.parametrize("preview", [False, True], ids=["snapshot", "config-preview"])
def test_route_simulation_receives_host_paths(paths, monkeypatch, preview):
    (paths.config_dir / "preferences.yaml").write_text("routing:\n  min_tier: workhorse\n", encoding="utf-8")
    simulate = Mock(wraps=service.simulate_routes)
    monkeypatch.setattr(service, "simulate_routes", simulate)
    result = service.config_preview(paths=paths) if preview else service.build_snapshot(paths=paths)
    assert result["ok"]
    simulate.assert_called_once()
    args, kwargs = simulate.call_args
    forwarded = args[2] if len(args) > 2 else kwargs.get("paths")
    assert forwarded == paths


def test_clean_delegates_and_preserves_protected_worktrees(paths, monkeypatch):
    ledger, root = Ledger(paths.db_path), paths.default_worktree_root
    project = root / "oh-bros--t-project" / "repo"
    project.mkdir(parents=True)
    protected = [project, root / "foreign", root / "oh-bros--t-integration"]
    for state, access in [("leased", "read_only"), ("succeeded", "write"), ("accepted", "write")]:
        tid = task(ledger, project, state, access=access, write_scope=[state] if access == "write" else [])
        if state == "leased":
            ledger.claim_task_attempt(task_id=tid, account_key="test", pid=os.getpid())
            state = "succeeded"  # The lease alone protects this read-only task's detached worktree.
        worktree = root / f"oh-bros--{tid}"
        with ledger._tx() as db:
            db.execute("UPDATE tasks SET state=?, integrated=0, worktree_path=? WHERE task_id=?", (state, str(worktree), tid))
        protected.append(worktree)
    ledger.set_run_integration_info("run-a", worktree=str(protected[2]))
    for directory in protected:
        directory.mkdir(exist_ok=True)
        (directory / "keep").touch()
    stale = root / "oh-bros--t-stale"
    stale.mkdir()
    (stale / "artifact").write_bytes(bytes(64 * 1024))
    clean = Mock(wraps=setup_cmd.clean_safe_worktrees)
    monkeypatch.setattr(setup_cmd, "clean_safe_worktrees", clean)
    if hasattr(service, "clean_safe_worktrees"):
        monkeypatch.setattr(service, "clean_safe_worktrees", clean)
    git = Mock(return_value=subprocess.CompletedProcess([], 0))
    monkeypatch.setattr(subprocess, "run", git)
    result = service.clean_worktrees(ledger, paths, str(project))
    clean.assert_called_once()
    assert clean.call_args.kwargs["remove_empty_default_root"] is False
    assert Path(clean.call_args.kwargs["project_dir"]) == project
    assert result["ok"] and str(stale) in result["removed"] and result["approx_mb_freed"] > 0
    assert isinstance(result["skipped"], list) and not stale.exists()
    assert all((directory / "keep").is_file() for directory in protected)
    assert any(args[0] == ["git", "worktree", "prune"] and Path(kw["cwd"]) == project for args, kw in git.call_args_list)


@pytest.mark.parametrize("action", ["clean_worktrees", "apply", "rollback"])
def test_worktree_poll_cache_and_invalidation(paths, tmp_path, monkeypatch, action):
    assert service.WORKTREE_SUMMARY_CACHE_TTL_S == 30.0
    service.clear_worktree_summary_cache()
    Ledger(paths.db_path).ensure_run("cache-run", str(tmp_path))
    root = paths.default_worktree_root
    (root / "oh-bros--t-before").mkdir(parents=True)
    probe = Mock(wraps=path_utils._is_creatable_dir)
    monkeypatch.setattr(path_utils, "_is_creatable_dir", probe)

    def resolve(project, paths):
        path_utils._is_creatable_dir(root)  # Exercise the Windows write-probe cost on every platform, inside tmp_path.
        return root

    monkeypatch.setattr(path_utils, "resolve_worktree_root", resolve)
    if hasattr(service, "resolve_worktree_root"):
        monkeypatch.setattr(service, "resolve_worktree_root", resolve)
    walks = [Mock(wraps=os.scandir), Mock(wraps=os.listdir)]
    monkeypatch.setattr(os, "scandir", walks[0])
    monkeypatch.setattr(os, "listdir", walks[1])
    monkeypatch.setattr(service, "apply_run_to_main", Mock(return_value={"ok": True}))
    monkeypatch.setattr(service, "rollback_run", Mock(return_value={"ok": True}))
    monkeypatch.setattr(setup_cmd, "_prune_git_worktrees", lambda repo: None)

    def count():
        return service.build_snapshot(paths=paths)["telemetry"]["worktrees"]["count"]

    assert count() == 1 and probe.called
    for walk in walks:
        walk.reset_mock()
    probe.reset_mock()
    (root / "oh-bros--t-after").mkdir()
    assert count() == 1
    walked = [c.args[0] for walk in walks for c in walk.call_args_list if c.args]
    assert not any(Path(p).is_relative_to(root) for p in walked if isinstance(p, (str, Path)))
    probe.assert_not_called()
    binding = dict(expected_state_id="test-state", expected_spec_digest="test-spec") if action == "apply" else {}
    assert service.run_action(action, run_id="cache-run", confirm=True, paths=paths, **binding)["ok"]
    probe.reset_mock()
    assert root.is_dir() and count() == (0 if action == "clean_worktrees" else 2)
    assert probe.called


def test_utf8_snapshot_budget_drops_audit_first_then_bounds_remaining_strings(paths):
    large = "材" * 90000
    snapshot = service.build_snapshot(paths=paths)
    snapshot["audit"] = {"promotion_alerts": []}
    assert service._fit_snapshot(snapshot)["audit"] == {"promotion_alerts": []}
    snapshot.update(active_workers=[{"live_state": {"activity": "keep"}}], audit={"promotion_alerts": [{"summary": large}]})
    fitted = service._fit_snapshot(snapshot)
    assert fitted["audit"] is None and fitted["active_workers"][0]["live_state"]["activity"] == "keep"
    fitted.update(runs=[{"run_id": "r", "objective": large}], selected_run={
        "run": {"run_id": "r", "objective": large}, "tasks": [{"goal": large, "diff_files": []}]})
    bounded = service._fit_snapshot(fitted)
    assert bounded["ok"] and isinstance(bounded["runs"], list) and isinstance(bounded["active_workers"], list)
    assert len(json.dumps(bounded, ensure_ascii=False).encode("utf-8")) <= 256 * 1024


def test_snapshot_tool_keeps_full_structured_content_and_short_text(paths, tmp_path):
    Ledger(paths.db_path).ensure_run("run-a", str(tmp_path), objective="材质" * 1200)
    reply = app_tools.oh_bros_ui_snapshot(run_id="run-a")
    full, body = reply.structured_content, reply.content[0].text
    assert full["selected_run"]["run"]["objective"] == "材质" * 1200
    assert len(body.encode("utf-8")) <= 2048
    assert json.loads(body) == {"ok": True, "compact": True, "run_id": "run-a",
                                "counts": full["summary_counts"], "runs_count": len(full["runs"])}


def test_audit_observes_missing_database_and_selected_project(paths, tmp_path, monkeypatch):
    events = []
    report, initialize = audit_module.compute_audit_report, Ledger.__init__

    def audit_report(db_path, *, repo=None, **kwargs):
        events.append(("audit", normalize_project_root(repo) if repo is not None else None))
        return report(db_path, repo=repo, **kwargs)

    def init_ledger(self, *args, **kwargs):
        events.append(("ledger", None))
        initialize(self, *args, **kwargs)

    monkeypatch.setattr(audit_module, "compute_audit_report", audit_report)
    if hasattr(service, "compute_audit_report"):
        monkeypatch.setattr(service, "compute_audit_report", audit_report)
    monkeypatch.setattr(Ledger, "__init__", init_ledger)
    assert not paths.db_path.exists()
    audit = service.build_snapshot(paths=paths)["audit"]
    assert events[0] == ("audit", None)
    assert audit["ok"] and audit["db_exists"] is False and audit["repo"] is None
    ledger = Ledger(paths.db_path)
    for rid in ("first", "second"):
        ledger.ensure_run(rid, str(tmp_path / rid))
    events.clear()
    scoped = service.build_snapshot("first", paths=paths)["audit"]
    repo = normalize_project_root(tmp_path / "first")
    assert ("audit", repo) in events[:events.index(("ledger", None))]
    assert scoped["repo"] == repo and scoped["metrics"]["total_runs"] == 1
    global_view = service.build_snapshot(project_root=str(tmp_path / "elsewhere"), paths=paths)
    assert global_view["selected_run"] is None and global_view["audit"]["metrics"]["total_runs"] == 2


def test_worker_buckets_and_attempt_fenced_leases(paths, tmp_path):
    ledger, expected = Ledger(paths.db_path), {}
    for agent, state, bucket, lease in [
        ("codex", "running", "cli_running", "current"), ("codex", "queued", "cli_running", None),
        ("native:self", "running", "native_dispatched", "stale"),
        ("native:self", "prepared", "prepared_pending", None), ("native:self", "queued", "prepared_pending", None),
    ]:
        tid = task(ledger, tmp_path, agent + state, agent=agent)
        if lease:
            ledger.claim_task_attempt(task_id=tid, account_key=agent, pid=os.getpid())
        with ledger._tx() as db:
            db.execute("UPDATE tasks SET state=?, attempt=attempt+? WHERE task_id=?", (state, int(lease == "stale"), tid))
        expected[tid] = (bucket, lease == "current")
    snap = service.build_snapshot(paths=paths)
    assert {w["task_id"]: (w["worker_bucket"], w["lease_active"]) for w in snap["active_workers"]} == expected
    assert all((w["lease"] is not None) is w["lease_active"] for w in snap["active_workers"])
    counts = snap["summary_counts"]
    assert (counts["cli_running"], counts["native_dispatched"], counts["prepared_pending"]) == (2, 1, 2)
    assert counts["native_active"] == counts["native_dispatched"] + counts["prepared_pending"]


def test_task_detail_governance_and_legacy_check_projection(paths, tmp_path):
    ledger = Ledger(paths.db_path)
    brief = {"task_profile": "bugfix", "competing_group": "fixes"}
    tid = task(ledger, tmp_path, "review", role="verify_review", review_target="integration", **brief)
    obs = dict(review_verdict="fail", review_target="integration", review_independence="degraded",
               budget_violations=["changed_lines"], added_lines=43, removed_lines=7, diff_sha256="ab" * 32,
               inner_heal_rounds=1, input_tokens=121, output_tokens=37, cost_usd=0.25)
    legacy = dict(id="A", cmd="verify", exit_code=0, passed=True, excerpt="ok")
    observed = {**obs, "checks": [legacy, {**legacy, "id": "B", "mode": "red_to_green", "baseline_exit_code": 1}]}
    with ledger._tx() as db:
        db.execute("UPDATE tasks SET result_json=? WHERE task_id=?", (json.dumps({"observed": observed}), tid))
    detail = service.task_detail("run-a", tid, paths=paths)
    assert {key: detail[key] for key in obs | brief} == obs | brief
    old, new = detail["checks"]
    assert old == {"id": "A", "command": "verify", "exit_code": 0, "passed": True, "excerpt": "ok"}
    assert (new["mode"], new["baseline_exit_code"]) == ("red_to_green", 1)
    assert detail["task"]["checks_total"] == detail["task"]["checks_passed"] == 2


def test_release_gate_modes_follow_live_proof_and_review(paths, tmp_path, monkeypatch):
    proj = tmp_path / "proj"
    proj.mkdir()
    ledger = Ledger(paths.db_path)
    ledger.ensure_run("run-a", str(proj))
    ledger.set_run_integration_info("run-a", worktree=str(proj))
    ledger.record_apply_override("run-a", reason="previous waiver")
    gate = service.build_release_gate_view("run-a", ledger, paths)
    assert not gate["strict"] and not gate["overridable"]
    assert gate["blocking_reasons"] == ["missing_integration_verification"]
    assert ledger.record_integration_verification("run-a", integration_state_id=gate["state_id"],
                                                  spec_digest=gate["spec_digest"], passed=True, checks=[])
    gate = service.build_release_gate_view("run-a", ledger, paths)
    assert gate["proof_ok"] and not gate["blocking_reasons"]
    assert gate["modes"]["apply"]["allowed"] and not gate["modes"]["apply"]["needs_override"]
    tid = task(ledger, proj, "writer", access="write", write_scope=["a.py"],
               acceptance_criteria=[{"id": "A", "text": "verify", "check": "verify"}])
    with ledger._tx() as db:
        db.execute("UPDATE tasks SET state='accepted', integrated=1 WHERE task_id=?", (tid,))
    gate = service.apply_preview("run-a", paths=paths)["release_gate"]
    blocked = integrator.apply_run_to_main("run-a", mode="apply", ledger=ledger, paths=paths)
    assert gate["strict"] and not gate["proof_ok"] and not gate["review_ok"]
    assert (gate["state_id"], gate["spec_digest"]) == (blocked["integration_state_id"], blocked["spec_digest"])
    assert set(gate["blocking_reasons"]) == set(blocked["reasons"])
    assert gate["apply_override_reason"] == "previous waiver" and not gate["active_failures"] and not gate["overridable"]
    assert not gate["modes"]["apply"]["allowed"] and not gate["modes"]["apply"]["needs_override"]

    read_diff = Mock(wraps=integrator._integrated_changed_files)
    monkeypatch.setattr(integrator, "_integrated_changed_files", read_diff)

    def selected():
        return service.build_snapshot("run-a", paths=paths)["selected_run"]["release_gate"]

    assert selected() == gate
    read_diff.reset_mock()
    assert selected() == gate
    read_diff.assert_called_once()  # Re-evaluate live evidence on every snapshot.
    with ledger._tx() as db:
        db.execute("UPDATE tasks SET result_json=?, updated_at='2099-01-01' WHERE task_id=?",
                   (json.dumps({"observed": {"scope_violations": ["off-limits"]}}), tid))
    hard = selected()
    refused = integrator.apply_run_to_main("run-a", mode="apply", override_reason="attempted", ledger=ledger, paths=paths)
    assert hard["active_failures"] == refused["active_failures"] and hard["blocking_reasons"]
    assert hard["overridable"] is False and not hard["modes"]["apply"]["allowed"]
    manifest = paths.runs_dir / "run-a" / "integration" / "manifest.json"
    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text('{"files": {}}', encoding="utf-8")
    assert selected()["state_id"] != hard["state_id"]
    for view in (gate, hard):
        assert all(view["modes"][mode]["allowed"] for mode in ("branch", "patch"))


@pytest.mark.parametrize("reason", [None, "", "   ", "manual review"])
def test_override_crosses_both_tool_boundaries_only_when_nonblank(paths, tmp_path, monkeypatch, reason):
    Ledger(paths.db_path).ensure_run("run-a", str(tmp_path))
    apply = Mock(return_value={"ok": True})
    monkeypatch.setattr(service, "apply_run_to_main", apply)
    extra = {} if reason is None else {"override_reason": reason}
    keys = {"expected_state_id": "test-state", "expected_spec_digest": "test-spec"}
    reply = app_tools.oh_bros_ui_run_action("apply", run_id="run-a", confirm=True, **keys, **extra)
    assert reply.structured_content["ok"]
    apply.assert_called_once()
    kwargs = apply.call_args.kwargs
    assert {key: kwargs[key] for key in keys} == keys and kwargs["require_preview_binding"] is True
    if reason and reason.strip():
        assert kwargs["override_reason"] == reason
    else:
        assert "override_reason" not in kwargs


def test_frontend_path_gate_protects_its_checks():
    config = Path(__file__).resolve().parents[1] / ".oh-bros.yaml"
    gates = yaml.safe_load(config.read_text(encoding="utf-8"))["verification"]["path_gates"]
    [gate] = [item for item in gates if item["id"] == "frontend-check"]
    assert gate["mode"] == "must_pass" and gate["cmd"].strip()
    assert {"frontend/src/**", "frontend/package.json", "src/oh_bros/assets/ui/dashboard.html"} <= set(gate["paths"])
    assert {"frontend/src/__tests__/**", "frontend/package.json", "frontend/package-lock.json"} <= set(gate["frozen_paths"])
