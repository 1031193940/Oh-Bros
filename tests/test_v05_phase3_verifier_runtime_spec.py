"""Offline executable contracts for docs/dev/v0.5-speed-contracts.md §4."""
from __future__ import annotations

import inspect
import json
import os
import shutil
import stat
import sys
import time
from pathlib import Path
from threading import Barrier, Event
from unittest.mock import Mock, call

import pytest

import test_wave2b_integrator_mcp_spec as harness
from test_m2_integration_conflicts import ready_task
from test_m2_pipeline import _init_git_repo
from test_v04_phase3_acp_ui_spec import _task as acp_task
from test_v05_phase2_risk_review_spec import diff, observed
from oh_bros import mcp_server
from oh_bros.contracts import AcceptanceCriterion, DecisionKind, TaskBrief, TaskExecutionResult
from oh_bros.paths import resolve_paths
from oh_bros.quality import verifier
from oh_bros.workspace import integrator
from oh_bros.workspace.project_contract import load_project_contract

repo = harness.repo
RUN = harness.RUN
AC = {"id": "probe", "text": "Run local probe", "check": f"{harness.PY} probe.py probe"}
PATH_CASES = ("conftest.py tests/conftest_extra.py pyproject.toml setup.cfg pytest.ini .pytest.ini .oh-bros.yaml "
              "src/app/contracts.py assets/priors.yaml migrations/001.json sql/query.sql migrations/001.sql uv.lock "
              "package-lock.json pnpm-lock.yaml yarn.lock Cargo.lock go.sum poetry.lock").split()


def test_parallel_frozen_checks(repo, monkeypatch):
    assert "max_parallel_checks" in inspect.signature(verifier.verify_with_frozen_overlay).parameters
    work, frozen, added = repo, repo / "test_original.py", repo / "test_extra.py"
    frozen.write_bytes(b"original")
    snapshot = verifier.freeze_test_paths(source_root=work, run_dir=repo.parent / "run", frozen_paths=["test*.py"])
    frozen.write_bytes(b"candidate")
    added.write_bytes(b"extra")
    peers, slots = Barrier(4, timeout=4), {}

    def check(cmd, *, extra_env, **kwargs):
        assert frozen.read_bytes() == b"original" and not added.exists()
        directory = Path(extra_env["TMPDIR"])
        assert directory.is_dir() and directory == Path(extra_env["TMP"]) == Path(extra_env["TEMP"])
        assert Path(extra_env["COVERAGE_FILE"]) == directory / ".coverage" and extra_env["KEEP"] == "yes"
        slots[cmd] = (directory, extra_env["OH_BROS_CHECK_SLOT"])
        peers.wait()
        time.sleep(0.04)
        (work / f"artifact-{cmd}").touch()
        return 0, cmd, []

    monkeypatch.setattr(verifier, "run_trusted_check_command", check)
    checks = [AcceptanceCriterion(id=str(i), text="probe", check=str(i)) for i in range(4)]
    result = verifier.verify_with_frozen_overlay(work_dir=work, project_root=work, checks=checks, freeze_dir=snapshot,
        contract=load_project_contract(work), extra_env={"KEEP": "yes"}, max_parallel_checks=4)
    assert len({directory for directory, _ in slots.values()}) == 4
    assert [int(slots[c.id][1]) for c in checks] == list(range(4))
    assert [(c.id, c.excerpt, c.passed) for c in result.checks] == [(c.id, c.id, True) for c in checks]
    assert result.parallel_workers == 4 and 0 < result.wall_clock_s < result.sum_check_s
    assert result.sum_check_s == pytest.approx(sum(c.duration_s for c in result.checks), abs=0.0005)
    assert result.test_tampering_detected and not result.all_passed and frozen.name in result.tampered_files
    assert frozen.read_bytes() == b"candidate" and added.read_bytes() == b"extra" and not list(work.glob("artifact-*"))


@pytest.mark.parametrize("changes,patch,quarantine,reason", [([p], "", [], f"force_full_path:{p}") for p in PATH_CASES] + [
    ([], "", [], "empty_changed_files"), (["lib.py"], "", ["lib.py"], "quarantined_path:lib.py"),
    (["lib.py"], diff("def f(x): pass", "def f(x, y): pass", "lib.py"), [], "ast_trigger:A1"),
    (["tests/test_x.py"], diff("def test_x():\n    assert x", "def test_x():\n    pass", "tests/test_x.py"), [], "ast_trigger:A5"),
])
def test_force_full_precedes_selection(tmp_path, changes, patch, quarantine, reason):
    from oh_bros.quality.verifier import FORCE_FULL_PATH_PATTERNS, detect_force_full_triggers, select_affected_tests

    assert isinstance(FORCE_FULL_PATH_PATTERNS, tuple) and FORCE_FULL_PATH_PATTERNS
    args = dict(changed_files=changes, quarantined_paths=quarantine, diff_text=patch)
    assert reason in detect_force_full_triggers(**args)
    plan = select_affected_tests(project_root=tmp_path, coverage_context_map={p: ["tests/test_x.py"] for p in changes}, **args)
    assert plan.mode == "full" and reason in plan.force_full_reasons


def test_hybrid_affected_union_and_depth_limit(tmp_path):
    from oh_bros.quality.verifier import AffectedTestsPlan, select_affected_tests

    files = {"pkg/__init__.py": "", "pkg/base.py": "value = 1", "pkg/mid.py": "from .base import value",
             "pkg/end.py": "from .mid import value", "pkg/far.py": "from .end import value",
             "tests/test_end.py": "from pkg.end import value", "tests/test_far.py": "import pkg.far",
             "tests/test_direct.py": "import pkg.base", "tests/test_edit.py": "", "tests/test_dynamic.py": "",
             ".venv/tests/test_noise.py": "import pkg.base"}
    for name, body in files.items():
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(body, encoding="utf-8")
    plan = select_affected_tests(project_root=tmp_path, changed_files=["pkg/base.py", "tests/test_edit.py"],
                                 coverage_context_map={"pkg/base.py": ["tests/test_dynamic.py", "tests/test_direct.py"]})
    assert isinstance(plan, AffectedTestsPlan) and plan.mode == "affected"
    assert plan.static_hits == ["tests/test_direct.py", "tests/test_edit.py", "tests/test_end.py"]
    assert plan.coverage_hits == ["tests/test_direct.py", "tests/test_dynamic.py"]
    assert plan.selected_tests == sorted(set(plan.static_hits + plan.coverage_hits))
    empty = select_affected_tests(project_root=tmp_path, changed_files=["unmapped.txt"])
    assert empty.mode == "full" and empty.force_full_reasons == ["no_affected_tests_mapped"]


def test_shadow_quarantine_is_atomic_and_durable(tmp_path):
    from oh_bros.quality.verifier import ShadowComparisonResult, load_quarantined_paths, record_shadow_comparison
    from oh_bros.quality.verifier import select_affected_tests

    store, backup, db = tmp_path / "quarantine.json", tmp_path / "previous", harness.db()
    args = dict(ledger=db, run_id=RUN, task_id="worker", quarantine_store=store, affected_failed=["known", "only-local"])
    clean = record_shadow_comparison(changed_files=["ok.py"], full_failed=["known"], **args)
    assert not clean.miss_detected and load_quarantined_paths(store) == [] and not any(r["check_id"] == "shadow_miss" for r in db.get_check_runs("worker"))
    for path in ["first.py", "second.py"]:
        miss = record_shadow_comparison(changed_files=[path], full_failed=["z", "known", "a", "z"], **args)
        assert isinstance(miss, ShadowComparisonResult) and miss.missed_cases == ["a", "z"] and miss.miss_detected
        assert path in miss.quarantined_paths
        if path == "first.py":
            os.link(store, backup)  # An in-place rewrite would mutate the previous inode too.
    assert load_quarantined_paths(backup) == ["first.py"]
    saved = load_quarantined_paths(store)
    assert set(saved) == {"first.py", "second.py"}
    for path in saved:
        plan = select_affected_tests(project_root=tmp_path, changed_files=[path], quarantined_paths=saved)
        assert plan.mode == "full" and f"quarantined_path:{path}" in plan.force_full_reasons
    assert any((r["check_id"], r["mode"], r["exit_code"], r["passed"]) == ("shadow_miss", "shadow_guard", 1, 0)
               for r in db.get_check_runs("worker"))


@pytest.mark.parametrize("reply,warm", [((0, "ok"), True), ((1, "type error"), True), ((2, "failed"), False),
                                        ((1, "Daemon crashed!"), False), (FileNotFoundError(), False)])
@pytest.mark.parametrize("platform", [None, "win32"])
def test_dmypy_commands(tmp_path, reply, warm, platform):
    from oh_bros.quality.verifier import build_dmypy_command, run_typecheck_with_dmypy_fallback

    cache, status, targets = tmp_path / "my cache", tmp_path / "daemon.json", ["pkg/a.py", "pkg/b.py"]
    options = ["--cache-dir", str(cache)] + (["--platform", platform] if platform else []) + targets
    expected = ["dmypy", "--status-file", str(status), "run", "--", *options]
    args = dict(cache_dir=cache, status_file=status, platform=platform, targets=targets)
    assert build_dmypy_command(**args) == expected
    daemon = Mock(side_effect=reply if isinstance(reply, Exception) else None, return_value=reply)
    fallback = Mock(return_value=(1, "fallback type error"))
    actual = run_typecheck_with_dmypy_fallback(**args, cwd=tmp_path, dmypy_runner=daemon, mypy_runner=fallback)
    daemon.assert_called_once_with(expected)
    assert actual == ((*reply, True) if warm else (1, "fallback type error", False))
    assert fallback.call_args_list == ([] if warm else [call(["mypy", *options])])


@pytest.mark.parametrize("backend", ["git", "snapshot"])
@pytest.mark.parametrize("mode", ["batch", "defer", "default"])
def test_topological_merge_and_authoritative_proof(repo, tmp_path, monkeypatch, backend, mode):
    from oh_bros.workspace.integrator import integrate_batch

    harness.contract(repo, baseline_required=False, require_checks="all",
                     frozen_checks=[{"id": "probe", "cmd": AC["check"], "mode": "must_pass"}])
    base = _init_git_repo(repo) if backend == "git" else None
    db, ids = harness.db(), []
    for name in ["upstream", "downstream"]:
        work = tmp_path / name
        tid = ready_task(repo, db, work, name, [name], deps=ids, run=RUN, base=base)
        (work / name).write_text(name, encoding="ascii")
        ids.append(tid)
    for tid in reversed(ids):
        db.record_decision(run_id=RUN, task_id=tid, expected_revision=db.get_task(tid)["revision"], decision=DecisionKind.ACCEPT)
    rendezvous, real_verify = Barrier(1 if mode == "default" else 2, timeout=5), integrator.verify_with_frozen_overlay
    calls, bindings = [], []

    def verify(**kwargs):
        calls.append(kwargs["max_parallel_checks"])
        rendezvous.wait()
        return real_verify(**kwargs)

    def hook(tree, state_id, digest):
        bindings.append((Path(tree), state_id, digest))
        rendezvous.wait()

    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", verify)
    if mode == "defer":
        pending = integrator.integrate_accepted_tasks(RUN, ledger=db, defer_verification=True)
        assert pending.merged_tasks == ids and pending.verification_deferred and not pending.verification_passed
        assert pending.verification_runs_count == 0 and calls == []
        assert pending.verification_detail == "Verification deferred for batch finalization."
        assert not any(row["passed"] for row in db.list_integration_verifications(RUN))
        denied = integrator.apply_run_to_main(RUN, ledger=db, mode="apply")
        assert not denied["ok"] and denied["error"] == "release_gate_blocked"
    if mode == "default":
        result = integrator.integrate_accepted_tasks(RUN, ledger=db)
    else:
        result = integrate_batch(RUN, ledger=db, parallel_hook=hook, max_parallel_checks=4)
        assert result.batch_mode
    assert result.verification_passed and not result.verification_deferred and not result.conflicts
    assert calls == [4] and result.verification_runs_count == 1
    assert [r["task_id"] for r in db.list_integrations(RUN)] == ids
    tree = Path(db.get_run(RUN)["integration_worktree"])
    assert all((tree / n).read_bytes() == n.encode() and not (repo / n).exists() for n in ["upstream", "downstream"])
    row = harness.proof()
    assert row["passed"] and [c.get("original_id") or c["id"] for c in json.loads(row["checks_json"]) if c["passed"]] == ["probe"]
    proof = harness.area() / "proof.json"
    export = json.loads(proof.read_bytes())
    assert all(row[k] == export[k] for k in ("integration_state_id", "spec_digest", "passed"))
    assert not proof.stat().st_mode & stat.S_IWUSR
    assert bindings == ([] if mode == "default" else [(tree, row["integration_state_id"], row["spec_digest"])])


def test_mcp_accept_forwards_defer(repo, monkeypatch):
    assert "defer_integration_verify" in inspect.signature(mcp_server.oh_bros_decide).parameters
    tid = harness.ok(harness.prepare(repo, "writer", agent="native:self", acceptance_criteria=[AC]))["task_id"]
    assert harness.submit(tid)["state"] == "succeeded"
    spy = Mock(wraps=mcp_server.integrate_accepted_tasks)
    monkeypatch.setattr(mcp_server, "integrate_accepted_tasks", spy)
    result = mcp_server.oh_bros_decide(harness.RUN, tid, harness.db().get_task(tid)["revision"], "accept", defer_integration_verify=True)
    assert json.loads(result)["ok"] and spy.call_args.kwargs["defer_verification"] is True


PEER = """
import json, sys
counter = 0
for line in sys.stdin:
    req = json.loads(line)
    method, p = req['method'], req.get('params', {})
    with open('wire', 'a', encoding='utf-8') as log:
        print(json.dumps([method, p.get('sessionId')]), file=log)
    result = {}
    if method == 'initialize':
        result = dict(protocolVersion=1, agentCapabilities={'sessionCapabilities': {'resume': {}, 'close': {}}})
    elif method in ('session/new', 'session/resume'):
        counter += 1
        sid = p.get('sessionId', str(counter))
        option = dict(id='mode', type='select', name='mode', currentValue='plan', options=[dict(value='default', name='default')])
        result = dict(sessionId=sid, configOptions=[option])
    elif method == 'session/set_config_option':
        assert p['sessionId'] == sid and p['value'] == 'default'
        option['currentValue'] = 'default'
        result = dict(configOptions=[option])
    elif method == 'session/prompt':
        assert p['sessionId'] == sid and option['currentValue'] == 'default'
        update = dict(sessionUpdate='agent_message_chunk', content=dict(type='text', text=p['prompt'][0]['text']))
        print(json.dumps(dict(jsonrpc='2.0', method='session/update', params=dict(sessionId=sid, update=update))), flush=True)
        result = dict(stopReason='end_turn')
    if 'id' in req:
        print(json.dumps(dict(jsonrpc='2.0', id=req['id'], result=result)), flush=True)
"""


def test_acp_transport_lifecycle(tmp_path):
    from oh_bros.execution import acp_bridge as bridge
    from oh_bros.execution.watchdog import ActivityWatchdog

    assert hasattr(bridge.ACPClientSession, "open_transport")
    (tmp_path / "acp").write_text(PEER, encoding="utf-8")  # [sys.executable, "acp"] starts the local peer.
    session = bridge.ACPClientSession(binary=sys.executable, work_dir=tmp_path, attempt_dir=tmp_path, env=dict(os.environ),
        access=TaskBrief(goal="inspect").access, sandbox_mode="native", disable_shell_tools=True, watchdog=ActivityWatchdog(10),
        tracker=Mock(), events_file=tmp_path / "events", stderr_file=tmp_path / "errors", append_logs=False, lease_lost=Event())
    try:
        assert session.open_transport()[0]
        for index, resume in enumerate([None, None, "1"]):
            assert session.attach_session(model=None, effort=None, resume_session_id=resume)[0]
            result = session.prompt_turn(str(index), process_warm_hit=index > 0)
            assert (result.exit_code, result.final_text, result.process_warm_hit, result.session_resume_hit) == (
                0, str(index), index > 0, resume is not None)
            session.detach_session()
            assert session.is_transport_alive()
    finally:
        session.close()
    session.close()
    assert not session.is_transport_alive()
    wire = [json.loads(line) for line in (tmp_path / "wire").read_text("utf-8").splitlines()]
    assert [m for m, _ in wire if m in {"initialize", "session/new", "session/resume"}] == [
        "initialize", "session/new", "session/new", "session/resume"]
    assert [sid for method, sid in wire if method == "session/close"] == ["1", "2", "1"]


@pytest.mark.parametrize("field,value", enumerate(["other-bin", "other-dir", "other-env", "write", "unconfined", True]))
def test_pool_isolation_capacity_ttl_and_health(field, value):
    from oh_bros.execution.acp_bridge import ACPTransportKey, ACPTransportPool

    pool = ACPTransportPool(max_idle=1, idle_ttl_s=120)
    key = ACPTransportKey("binary", "dir", "env", "read_only", "native", False)
    def factory():
        return Mock(is_transport_alive=Mock(return_value=True), open_transport=Mock(return_value=(True, "")))

    a, hit = pool.acquire(key, factory)
    assert not hit and pool.release(key, a, healthy=True)
    assert pool.acquire(key, factory) == (a, True) and pool.release(key, a, healthy=True)
    other = key._replace(**{key._fields[field]: value})
    b, hit = pool.acquire(other, factory)
    assert not hit and b is not a
    pool.release(other, b, healthy=True)
    assert pool.size() == 1 and a.close.called != b.close.called
    pool.close_all()
    assert pool.size() == 0 and a.close.called and b.close.called
    pool = ACPTransportPool(max_idle=1, idle_ttl_s=0.01)
    c, _ = pool.acquire(key, factory)
    assert not pool.release(key, c, healthy=False) and c.close.called and pool.size() == 0
    d, hit = pool.acquire(key, factory)
    assert not hit and d is not c
    pool.release(key, d, healthy=True)
    time.sleep(0.03)
    assert pool.evict_idle() == 1 and d.close.called and pool.size() == 0


def slice_spec(name, *deps, path=None):
    return dict(slice_id=name, goal=name, risk="low", write_scope=[path or name + ".txt"], depends_on=list(deps),
                acceptance_criteria=[AC])


@pytest.mark.parametrize("specs,case", [
    ([slice_spec("one"), slice_spec("two")], "valid"), ([slice_spec("one"), slice_spec("one")], "duplicate"),
    ([slice_spec("")], "empty"), ([slice_spec("one", "missing")], "unknown"),
    ([slice_spec("one", "two"), slice_spec("two", "one")], "cycle"),
    ([slice_spec("one", path="pkg/**"), slice_spec("two", path="pkg/one.py")], "overlap"),
    ([slice_spec("one"), slice_spec("two", "one"), slice_spec("three", "two", path="one.txt")], "transitive"),
])
def test_partition_and_prepare_dag(repo, specs, case):
    from oh_bros.mcp_server import oh_bros_prepare_dag
    from oh_bros.workspace.feature_partitioner import ContractStageSpec, ModuleSlice, PartitionPlan, validate_and_partition_feature

    stage = ContractStageSpec(goal="specify", contract_paths=["spec.md"], acceptance_criteria=[AC])
    args = dict(run_id=RUN, project_root=str(repo), objective="partition")
    if case not in {"valid", "transitive"}:
        with pytest.raises(ValueError, match={"cycle": "dag_cycle_detected", "overlap": "overlapping_write_scope"}.get(case)):
            validate_and_partition_feature(**args, slices=[ModuleSlice(**s) for s in specs], contract_stage=stage)
        result = json.loads(oh_bros_prepare_dag(**args, slices=specs, contract_stage=stage.model_dump(mode="json")))
        assert not result["ok"] and not harness.db().list_tasks(RUN)
        return
    plan = validate_and_partition_feature(**args, slices=[ModuleSlice(**s) for s in specs], contract_stage=stage)
    assert isinstance(plan, PartitionPlan) and plan.stage0_contract == stage
    assert (plan.wave_count, plan.max_parallelism) == ((2, 2) if case == "valid" else (4, 1))
    assert {s.slice_id: s.depends_on for s in plan.stage1_slices} == {s["slice_id"]: [stage.slice_id, *s["depends_on"]] for s in specs}
    if case == "valid":
        result = json.loads(oh_bros_prepare_dag(**args, slices=specs, contract_stage=stage.model_dump(mode="json")))
        assert result["ok"], result
        rows = {json.loads(r["brief_json"])["goal"]: r for r in harness.db().list_tasks(RUN)}
        assert set(rows) == {"specify", "one", "two"}
        assert all(json.loads(rows[n]["depends_on_json"]) == [rows["specify"]["task_id"]] for n in ("one", "two"))


@pytest.mark.parametrize("signal", ["needs_decision", "test_tampering_detected", "head_moved", "reparse_violations",
                                     "revert_failures", "same_cause_halt", "S7", "A1", "A3"])
def test_one_way_door_detection(signal):
    from oh_bros.runtime import ONE_WAY_DOOR_TRIGGERS, OneWayDoorInterrupt, detect_one_way_door

    outside, reason = "pkg/public.py", signal
    row = {"task_id": "t", "state": "needs_decision" if signal == "needs_decision" else "succeeded"}
    fields = {}
    if signal in {"S7", "A1", "A3"}:
        reason, fields = "uncontracted_api_or_security", dict(diff_files=[outside], ratchet_events=[{"trigger_id": signal, "evidence_ref": outside}])
    elif signal not in {"needs_decision", "same_cause_halt"}:
        reason, fields = "scope_or_tampering_violation", {signal: [outside] if signal in {"reparse_violations", "revert_failures"} else True}
    goal = "Drop tables and disable auth checks" if signal == "S7" else "edit"
    args = dict(task_row=row, observed=observed(**fields), brief=TaskBrief(goal=goal, risk="low", write_scope=[outside]), same_cause_halt=signal == "same_cause_halt")
    interrupt = detect_one_way_door(**args, contract_paths=["pkg/other.py"])
    assert isinstance(ONE_WAY_DOOR_TRIGGERS, frozenset) and isinstance(interrupt, OneWayDoorInterrupt) and interrupt.reason == reason
    if reason == "uncontracted_api_or_security":
        assert detect_one_way_door(**args, contract_paths=[outside]) is None


@pytest.mark.parametrize("scenario", ["finish", "restart", "needs_decision", "scope_or_tampering_violation", "merge_conflict", "apply"])
def test_runtime_waves_and_checkpoint(repo, tmp_path, scenario):
    from oh_bros.runtime import AutonomousDagRuntime, DagRunState
    from oh_bros.workspace.feature_partitioner import ModuleSlice, validate_and_partition_feature

    db, paths = harness.db(), resolve_paths()
    specs = [slice_spec("first"), slice_spec("left", "first"), slice_spec("right", "first")]
    if scenario == "merge_conflict":
        specs[1]["write_scope"] = ["first.txt"]
    plan = validate_and_partition_feature(run_id=RUN, project_root=str(repo), objective="exercise DAG", slices=[ModuleSlice(**s) for s in specs])
    directory = paths.runs_dir / RUN
    assert json.loads(mcp_server.oh_bros_prepare_dag(RUN, str(repo), plan.objective, specs))["ok"]
    shutil.copytree(repo, directory / "baseline_snapshot", dirs_exist_ok=True)
    crash, peers, calls, hook = scenario == "restart", Barrier(2, timeout=5), [], Mock(return_value=None)

    def execute(tid):
        brief = TaskBrief.model_validate_json(db.get_task(tid)["brief_json"])
        name = brief.goal
        if name != "first" and crash:
            raise SystemExit("simulated restart")
        calls.append(name)
        if name != "first":
            peers.wait()
        worker = tmp_path / tid
        shutil.copytree(repo, worker)
        (worker / brief.write_scope[0]).write_text(name, encoding="ascii")
        db.set_task_paths(tid, worktree_path=str(worker))
        attempt, slot = db.claim_task_attempt(task_id=tid, account_key=tid, pid=os.getpid())
        state = "needs_decision" if name == "first" and scenario == "needs_decision" else "succeeded"
        # Include the declared worker check in the measured wave, including after a checkpoint restart.
        check = brief.acceptance_criteria[0]
        rc, output, _ = verifier.run_trusted_check_command(check.check, cwd=worker, project_root=repo, env_allowlist=[])
        assert rc == 0, output
        obs = observed(diff_files=brief.write_scope, test_tampering_detected=name == "first" and scenario == "scope_or_tampering_violation",
                       checks=[dict(id=check.id, cmd=check.check, passed=rc == 0, exit_code=rc)])
        result = TaskExecutionResult(run_id=RUN, task_id=tid, attempt=attempt, state=state, observed=obs,
                                     claimed={"status": "needs_decision" if state == "needs_decision" else "done"})
        assert db.commit_attempt_result(result=result, slot_id=slot)
        return result

    args = dict(paths=paths, executor_fn=execute, max_workers=2, parallel_review_hook=hook)
    runtime = AutonomousDagRuntime()
    if scenario == "apply":
        with pytest.raises(ValueError, match="one_way_door_forbidden"):
            runtime.run_plan(plan, ledger=db, auto_apply=True, **args)
        assert not calls and not (repo / "first.txt").exists()
        return
    checkpoint = directory / "runtime_state.json"
    if crash:
        with pytest.raises(SystemExit, match="simulated restart"):
            runtime.run_plan(plan, ledger=db, **args)
        assert json.loads(checkpoint.read_bytes()) and any(r["state"] == "accepted" and r["integrated"] for r in db.list_tasks(RUN))
        crash = False
        state = AutonomousDagRuntime().resume_run(RUN, ledger=harness.db(), **args)
    else:
        state = runtime.run_plan(plan, ledger=db, **args)
    assert isinstance(state, DagRunState) and not state.applied_to_main and not (repo / "first.txt").exists()
    assert state.status in json.dumps(json.loads(checkpoint.read_bytes()))
    if scenario in {"finish", "restart"}:
        assert state.status == "completed_needs_review" and state.batch_verified and state.wall_clock_s > 0
        assert 0 <= state.dead_air_ratio < 0.05 and calls[0] == "first" and sorted(calls) == ["first", "left", "right"]
        hook.assert_called_once()
        assert all(r["integrated"] for r in db.list_tasks(RUN) if r["role"] == "implement")
    else:
        assert state.status == "interrupted_one_way_door" and state.interrupt.reason == scenario
        assert scenario == "merge_conflict" or calls == ["first"]


@pytest.mark.parametrize("command", ["run", "resume"])
def test_cli_runtime_options(command):
    from oh_bros.cli import build_parser

    parser = build_parser()
    parser.exit = Mock(side_effect=AssertionError(f"parser rejected {command}"))
    args = parser.parse_args([command, "sample", "--wait", "--max-workers", "3", "--json"])
    assert args.wait and args.max_workers == 3 and args.as_json


def test_dashboard_task_projections(tmp_path):
    from oh_bros.ui import service

    paths, db, tid = acp_task(tmp_path, TaskBrief(goal="details", risk="low", depends_on=["parent"]))
    timings = dict(worktree_s=1, hydrate_s=2, ttft_s=3, agent_exec_s=4, checks_s=5, integration_s=6,
                   dead_air_s=0.1, process_warm_hit=True, session_resume_hit=False)
    db.record_attempt_phases("p3", tid, 1, timings)
    db.append_risk_ratchet("p3", tid, "A3", "low", "high")
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET attempt=1, result_json=? WHERE task_id=?", (json.dumps({"observed": {
            "phase_timings": timings, "risk_effective": "high", "ratchet_events": [{"trigger_id": "A3"}]}}), tid))
    view = service.task_view(service._View(paths, db), db.get_task(tid), {})
    for item in (view, service.task_detail("p3", tid)["task"]):
        assert item.get("depends_on") == ["parent"] and item.get("risk_effective") == "high"
        assert item.get("lane") in {"standard", "deep"} and any(e["trigger_id"] == "A3" for e in item["ratchet_events"])
        assert item["phase_timings"].items() >= timings.items()


def test_runner_persists_acp_hits(tmp_path, monkeypatch):
    from oh_bros import runner
    from oh_bros.execution.acp_bridge import ACPTurnResult

    assert "process_warm_hit" in ACPTurnResult.__dataclass_fields__
    paths, db, tid = acp_task(tmp_path, TaskBrief(goal="inspect"))
    reply = ACPTurnResult(exit_code=0, final_text="## Status\ndone", process_warm_hit=True, session_resume_hit=False)
    monkeypatch.setattr(runner, "run_acp_turn", Mock(return_value=reply))
    obs = runner.execute_task(tid, paths=paths).observed
    for timing in (obs.phase_timings, db.get_attempt_phases(tid)[0]):
        assert timing["process_warm_hit"] and not timing["session_resume_hit"]


def test_phase3_benchmark():
    from oh_bros.bench import VALID_SUITES, run_phase3_suite

    assert "phase3" in VALID_SUITES
    assert (report := run_phase3_suite())["ok"] is True, report

    def leaves(node, path=""):
        if isinstance(node, dict):
            for key, value in node.items():
                yield from leaves(value, f"{path}/{key}".lower())
        else:
            yield path, node

    metrics = list(leaves(report))
    for terms, predicate in [
        (("parallel", "speedup"), lambda v: v >= 2), (("dead_air_ratio",), lambda v: 0 <= v < 0.05),
        (("batch", "runs"), lambda v: v == 1), (("per_accept", "runs"), lambda v: v == 4),
        (("process_warm_hit",), lambda v: v is True), (("session_resume_hit",), lambda v: v is False),
        (("unquarantined",), lambda v: v == 0), (("miss_detected",), lambda v: v is True), (("catch_rate",), lambda v: v in (1, 100)),
        *[((size, "speedup"), lambda v, floor=n: v >= floor) for size, n in (("small", 10), ("medium", 10), ("large", 5))],
    ]:
        assert any(all(t in k for t in terms) and isinstance(v, (float, int)) and predicate(v) for k, v in metrics), terms
    assert all(reason in json.dumps(report) for reason in ("needs_decision", "merge_conflict", "scope_or_tampering_violation"))


def test_shipped_dashboard_and_plugin():
    from oh_bros.setup_cmd import PLUGIN_SKILL_NAMES

    root = Path(__file__).resolve().parents[1]
    assets = root / "src/oh_bros/assets"
    html = (assets / "ui/dashboard.html").read_bytes()
    assert len(html) < 2**20 and b"'unsafe-eval'" not in html and all(word in html for word in (b"default-src 'none'", b"phase_timings", b"risk_effective", b"depends_on"))
    guides = ("rules/AGENTS.md", *(f"skills/{name}/SKILL.md" for name in PLUGIN_SKILL_NAMES))
    for rel in guides:
        mirror = root / "plugins/oh-bros" / rel
        assert mirror.is_file() and mirror.read_bytes() == (assets / "plugin" / rel).read_bytes()
    guide = " ".join((assets / "plugin" / rel).read_text("utf-8").lower() for rel in guides)
    assert all(term in guide for term in ("flagship", "fast", "standard", "deep", "critical", "contextpack", "oh_bros_prepare_dag", "oh-bros run", "resume", "batch"))
