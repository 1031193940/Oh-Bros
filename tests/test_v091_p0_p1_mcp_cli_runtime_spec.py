"""Wave 3 S6b: MCP preparation, native execution, audit and CLI delivery."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

import test_v08_f02_backend_binding_spec as binding
import test_wave1a_native_isolation_spec as native
from oh_bros import cli, mcp_server as mcp, task_ops
from oh_bros.contracts import TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import integrator
from test_routing_policy import configure
from test_v08_f01_native_dispatch_fencing_spec import credentials
from test_v08_f02_backend_binding_spec import git_run as git_run
from test_v091_p0_p1_adapters_budget_spec import discovery as discovery


def _read(request="inspect", **kwargs):
    return json.loads(mcp.oh_bros_prepare(
        "run", request, str(Path.cwd()), "inspect", role="explore", agent="native:research", **kwargs,
    ))


def _critical_write(tmp_path, **kwargs):
    repo = tmp_path / "repo"
    (repo / "src").mkdir(parents=True, exist_ok=True)
    (repo / "src/a.py").write_text("VALUE = 1\n", encoding="utf-8")
    return json.loads(mcp.oh_bros_prepare(
        "run", "implement", str(repo), "update a", role="implement", access="write",
        write_scope=["src/a.py"], agent="native:self", risk="critical",
        acceptance_criteria=[{"id": "compile", "text": "compile", "check": native._check("-m py_compile src/a.py")}],
        **kwargs,
    ))


def _ok(raw):
    result = json.loads(raw)
    assert result["ok"], result
    return result


@pytest.mark.parametrize("timeout,ttl", [(900, 3600), (2200, 4400)])
def test_native_span(discovery, monkeypatch, timeout, ttl):
    db = discovery.ledger
    ack_task = Ledger.ack_native_task
    ttls = []

    def observe(self, *args, **kwargs):
        ttls.append(kwargs["lease_ttl_s"])
        return ack_task(self, *args, **kwargs)

    monkeypatch.setattr(Ledger, "ack_native_task", observe)
    prep = _read(timeout_s=timeout)
    assert prep["ok"], prep
    tid = prep["task_id"]
    ack = _ok(mcp.oh_bros_native_ack("run", tid, **credentials(prep)))
    _ok(mcp.oh_bros_native_ack("run", tid, **credentials(ack)))
    assert ttls == [ttl, ttl]
    prepare, running = db.list_spans("run")
    assert running["phase"] == "native_exec" and running["end_s"] is None
    assert running["task_id"] == tid and running["attempt"] == ack["attempt"]
    assert running["waits_on"] == [prepare["span_id"]]
    assert not json.loads(mcp.oh_bros_report_submit("run", tid, "late", **credentials(prep)))["ok"]
    assert db.list_spans("run")[-1]["end_s"] is None
    submit = _ok(mcp.oh_bros_report_submit("run", tid, "done", **credentials(ack)))
    replay = _ok(mcp.oh_bros_report_submit("run", tid, "done", **credentials(ack)))
    assert replay["idempotent_replay"]
    _ok(mcp.oh_bros_decide("run", tid, submit["revision"], "accept"))
    _, closed, decide = [s for s in db.list_spans("run") if s["task_id"] == tid]
    assert closed["outcome"] == "ok" and closed["end_s"] >= closed["start_s"]
    assert decide["phase"] == "decide" and decide["outcome"] == "ok"
    assert decide["task_id"] == tid and decide["waits_on"] == [closed["span_id"]]


def test_direct_and_dependencies(discovery):
    db = discovery.ledger
    ids, parents = [], []
    for name in ("one", "two"):
        prep = _read(name)
        assert prep["ok"], prep
        tid = prep["task_id"]
        ids.append(tid)
        _ok(mcp.oh_bros_report_submit("run", tid, "failed", succeeded=False, duration_s=4.5, **credentials(prep)))
        span, = [s for s in db.list_spans("run") if s["task_id"] == tid and s["phase"] == "native_exec"]
        assert span["outcome"] == "error" and span["attempt"] == 1
        assert span["end_s"] - span["start_s"] == pytest.approx(4.5)
        parents.append(span["span_id"])
        db.record_span("run", "verify", span["end_s"], task_id=tid)
    dependent = _read("three", depends_on=ids)
    assert dependent["ok"], dependent
    assert db.list_spans("run")[-1]["waits_on"] == parents


@pytest.mark.parametrize("effort,override", [("xhigh", False), ("max", False), ("default", True)])
def test_native_critical(tmp_path, discovery, effort, override):
    paths = discovery.paths
    (paths.data_dir / "host_model.json").write_text(json.dumps(
        {"modelName": "gpt-5", "effort": effort, "verified": True}
    ))
    configure(paths, native_critical_eligible=override)
    prep = _critical_write(tmp_path, tool_budget_mode="strict", max_tool_calls=17)
    assert prep["ok"], prep
    tid = prep["task_id"]

    def stored():
        return TaskBrief.model_validate_json(discovery.ledger.get_task(tid)["brief_json"])

    assert stored().tool_budget_mode == "strict" and stored().max_tool_calls == 17
    assert prep["effort"] == effort
    again = _ok(mcp.oh_bros_decide("run", tid, prep["revision"], "continue", feedback="retry",
                                    tool_budget_mode="adaptive"))
    assert stored().tool_budget_mode == "adaptive"
    _ok(mcp.oh_bros_decide("run", tid, again["revision"], "reroute", reroute_agent="native:self",
                           feedback="retry", tool_budget_mode="disabled"))
    assert stored().tool_budget_mode == "disabled" and stored().max_tool_calls == 17


def test_critical_denied(tmp_path, discovery):
    paths = discovery.paths
    (paths.data_dir / "host_model.json").write_text(json.dumps(
        {"modelName": "gpt-5", "effort": "high", "verified": True}
    ))
    rejected = _critical_write(tmp_path)
    assert not rejected["ok"] and rejected["error"].startswith("cannot meet min_effort 'xhigh'")
    configure(paths, native_critical_eligible=True)
    prep = _critical_write(tmp_path)
    assert prep["ok"], prep
    configure(paths, native_critical_eligible=False)
    for action in ("continue", "reroute"):
        denied = json.loads(mcp.oh_bros_decide(
            "run", prep["task_id"], prep["revision"], action, reroute_agent="native:self", feedback="retry",
        ))
        assert not denied["ok"] and denied["error"].startswith("cannot meet min_effort 'xhigh'"), denied
        assert "host_model.json" in denied["error"]
    assert discovery.ledger.list_spans("run")[-1]["outcome"] == "error"


def test_invalid_budget(discovery):
    rejected = _read(tool_budget_mode="legacy")
    assert not rejected["ok"] and "tool_budget_mode" in rejected["error"]
    assert not discovery.ledger.list_tasks("run")
    prep = _read()
    assert prep["ok"], prep
    for action, mode in (("accept", "strict"), ("continue", "bad"), ("reroute", "")):
        bad = json.loads(mcp.oh_bros_decide("run", prep["task_id"], prep["revision"], action, tool_budget_mode=mode))
        assert not bad["ok"] and "tool_budget_mode" in bad["error"]
    assert discovery.ledger.get_task(prep["task_id"])["revision"] == prep["revision"]


@pytest.mark.parametrize("mode,expected", [("legacy", "strict"), ("strict", "strict"), ("adaptive", "adaptive")])
def test_recovery_hint(mode, expected):
    budget = {"mode": mode, "live_aborted": True, "abort_reason": "limit", "raw_limit": 100}
    hint = task_ops._decision_tool_budget_hint({"result_json": json.dumps({"observed": {"tool_budget": budget}})})
    assert hint["suggested_mode"] == expected
    assert hint["abort_reason"] == "limit" and hint["suggested_max_tool_calls"] == 150


@pytest.mark.parametrize("tamper", [False, True])
def test_frozen_updates(tmp_path, discovery, tamper):
    repo = tmp_path / "repo"
    native._init_git_repo(repo)
    # Ordinary additions are hidden by the overlay, whereas editing a tracked test is tampering.
    target = "tests/test_new.py" if tamper else "tests/test_math.py"
    sibling = "tests/test_math.py"
    contract = repo / ".oh-bros.yaml"
    contract.write_text(json.dumps({
        "version": 1, "hydration": {"mode": "none"},
        "verification": {"baseline_required": False, "frozen_checks": [{
            "id": "spec", "cmd": native._check("check_ok.py"), "frozen_paths": ["tests/**"],
        }]},
    }), encoding="utf-8")
    prepare = native._prepare_native_self
    rejected = prepare(repo, "update", write_scope=[target], safety_override_reason="other waiver")
    assert rejected["error"] == "frozen_path_scope_conflict" and rejected["conflicting_paths"] == [target]
    assert "allow_frozen_path_updates" in rejected["detail"] and "override_reason" in rejected["detail"]
    updates = {"allow_frozen_path_updates": [target]}
    denied = prepare(repo, "update", write_scope=[target], override_reason="  ", **updates)
    assert not denied["ok"] and "override_reason" in denied["error"]
    broad = prepare(repo, "update", write_scope=["tests/**"], override_reason="spec update", **updates)
    assert broad["error"] == "frozen_path_scope_conflict"
    assert not discovery.ledger.list_tasks(native.RUN)
    prep = prepare(repo, "update", write_scope=[target], override_reason="spec update", **updates)
    assert prep["ok"], prep
    tid = prep["task_id"]
    brief = TaskBrief.model_validate_json(discovery.ledger.get_task(tid)["brief_json"])
    assert brief.allow_frozen_path_updates == [target] and brief.override_reason == "spec update"
    work = Path(prep["worktree_path"])
    (work / target).write_text("def test_new(): pass\n")
    if tamper:
        (work / sibling).write_text("def test_hidden(): pass\n")
    result = native._submit(tid, prep["lease_token"], files=[target])
    assert result["ok"], result
    persisted = json.loads(discovery.ledger.get_task(tid)["result_json"])
    assert persisted["observed"]["test_tampering_detected"] is tamper
    if tamper:
        assert result["state"] == "failed"
        assert "TEST_TAMPERING!" in result["digest"] and sibling in result["digest"]
        assert result["digest"] == persisted["digest"] and result["tampered_files"] == [sibling]
        assert native._submit(tid, prep["lease_token"], files=[target])["digest"] == result["digest"]
    else:
        assert result["state"] == "succeeded" and "TEST_TAMPERING!" not in persisted["digest"]


def test_git_base_warning(tmp_path, discovery):
    repo = tmp_path / "repo"
    base = native._init_git_repo(repo)
    checks = [{"id": "ok", "text": "verify", "check": native._check("check_ok.py")}]
    first = native._prepare_native_self(repo, "first", acceptance_criteria=checks)
    assert first["ok"] and "stale_base_warning" not in first, first
    tid = first["task_id"]
    (Path(first["worktree_path"]) / "src/math_mod.py").write_text("VALUE = 20\n")
    assert native._submit(tid, first["lease_token"], files=["src/math_mod.py"])["state"] == "succeeded"
    accepted = native._accept(tid)
    assert accepted["integration"]["merged"] == [tid], accepted
    db = discovery.ledger
    branch = db.get_run(native.RUN)["integration_branch"]
    independent = native._prepare_native_self(repo, "independent", write_scope=["src/other.py"], acceptance_criteria=checks)
    assert independent["ok"], independent
    warning = independent["stale_base_warning"]
    assert all(s in warning for s in (branch, base[:12], f"depends_on=['{tid}']"))
    assert native._git(Path(independent["worktree_path"]), "rev-parse", "HEAD") == base
    for role in ("explore", "design"):
        read = _ok(mcp.oh_bros_prepare(native.RUN, role, str(repo), "inspect", role=role, agent="native:research"))
        assert read["stale_base_warning"] == warning
    child = native._prepare_native_self(repo, "child", depends_on=[tid], acceptance_criteria=checks)
    assert child["ok"] and "stale_base_warning" not in child, child
    tip = native._git(repo, "rev-parse", branch)
    assert tip != base and native._git(Path(child["worktree_path"]), "rev-parse", "HEAD") == tip


def test_audit_text(discovery, capsys):
    prep = _read()
    assert prep["ok"], prep
    _ok(mcp.oh_bros_report_submit("run", prep["task_id"], "done", **credentials(prep)))
    discovery.ledger.set_run_applied("run", applied_state="branch_ready")
    assert cli.main(["audit", "--run", "run"]) == 0
    output = " ".join(capsys.readouterr().out.split())
    assert "Branch-ready runs 1" in output
    assert "Accepted reports 0" in output and "Completed reports 1" in output
    assert "End-to-end per delivery unknown (host usage unavailable)" in output


def test_preview_read_only(git_run, capsys):
    env = git_run
    argv = ["apply", binding.RUN, "--mode", "preview"]
    before = binding.delivery_state(env)
    with closing(sqlite3.connect(env.paths.db_path)) as conn:
        version = conn.execute("PRAGMA data_version").fetchone()
        assert cli.main([*argv, "--json"]) == 0
        data = _ok(capsys.readouterr().out)
        assert data["mode"] == "preview" and data["state_id"] and data["spec_digest"]
        assert cli.main(argv) == 0
        text = capsys.readouterr().out
        for field in ("state_id", "spec_digest", "workspace_clean", "allowed", "blocking_reasons", "diff_stat"):
            assert f"{field}: {data[field]}" in text
        assert f"changed_files: {len(data['changed_files'])}" in text
        assert conn.execute("PRAGMA data_version").fetchone() == version
    assert binding.delivery_state(env) == before
    assert not (env.paths.runs_dir / binding.RUN / "integration" / "final.patch").exists()


@pytest.mark.parametrize("flags", [[], ["--expected-state-id", "id"], ["--expected-spec-digest", "spec"],
                                   ["--expected-state-id", "id", "--expected-spec-digest", "spec"]])
def test_binding_flags(monkeypatch, flags):
    calls = []

    def apply(run_id, **kwargs):
        calls.append(kwargs)
        return {"ok": True}

    monkeypatch.setattr(integrator, "apply_run_to_main", apply)
    assert cli.main(["apply", "run", *flags]) == 0
    call, = calls
    assert call["mode"] == "branch" and call["require_preview_binding"] is bool(flags)
    assert call["expected_state_id"] == ("id" if "--expected-state-id" in flags else None)
    assert call["expected_spec_digest"] == ("spec" if "--expected-spec-digest" in flags else None)


@pytest.mark.parametrize("argv", [["apply", "missing", "--mode", "preview"], ["apply", "missing"], ["rollback", "missing"]])
def test_missing_run(capsys, argv):
    assert cli.main([*argv, "--json"]) == 1
    error = json.loads(capsys.readouterr().err)
    assert not error["ok"] and error["error"] == "not_found" and "missing" in error["message"]
    if "preview" in argv:
        assert not resolve_paths().db_path.exists()
