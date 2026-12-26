import hashlib
import json
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

from oh_bros.contracts import PathGateSpec, ProjectContract, TaskBrief, VerificationBinding
from oh_bros.quality import baseline, verifier
from oh_bros.quality.check_plan import build_logical_checks
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import integrator as hub
from test_m2_integrator_speedup_spec import HEAD, RUN, _check, _gate_task, _install_verify_env, _outcome

CMD = "uv run --frozen --extra dev python -m pytest -q tests/test_a.py tests/test_b.py -k cart"


@pytest.fixture(autouse=True)
def slots(monkeypatch, tmp_path):
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setattr(verifier, "_make_check_slot_root", lambda cwd: tmp_path / "space path")
    monkeypatch.delenv("PYTEST_PLUGINS", raising=False)
    monkeypatch.delenv("PYTEST_ADDOPTS", raising=False)


def verify(root, logical, **kwargs):
    root.mkdir(exist_ok=True)
    return verifier.verify_with_frozen_overlay(work_dir=root, project_root=root, contract=ProjectContract(),
        checks=[], logical_checks=logical, binding_sha256="a"*64, sharing_enabled=True, **kwargs)


def test_modes_observer_union_and_restore(tmp_path, monkeypatch):
    modes = ["must_pass", "red_to_green", "red_to_green", "no_regression", "no_regression"]
    logical = build_logical_checks([(str(i), _check("same", CMD, m)) for i, m in enumerate(modes)],
                                   baseline_refs={(str(i), 0): "base" for i in range(5)},
                                   required_case_ids={("1", 0): ["a"]})
    left, right = [c.logical_id for c in logical[-2:]]
    seen = []

    def run(cmd, pytest_passed_cases, pytest_differential, **kwargs):
        seen.append((pytest_passed_cases is not None, pytest_differential))
        if pytest_passed_cases is not None:
            pytest_passed_cases.add("a")
        return (1, "failed", ["old"]) if pytest_differential else (0, "passed", [])

    monkeypatch.setattr(verifier, "run_trusted_check_command", run)
    options = dict(required_passed_cases={right: ["a"]}, baseline_map={
        left: dict(exit_code=1, failed_cases=["other"]), right: dict(exit_code=1, failed_cases=["old"])})
    results = verify(tmp_path / "tree", logical, **options).checks
    assert seen == [(False, False), (True, False), (True, False), (True, True)]
    assert [r.passed for r in results] == [True, True, False, False, True]
    assert results[-1].execution_id == results[-2].execution_id
    monkeypatch.setattr(verifier, "restore_tree_state", lambda state: ([], ["dirty"]))
    assert not any(r.passed for r in verify(tmp_path / "tree", logical, **options).checks)


@pytest.mark.parametrize(("frozen_rc", "witness", "expected"), [(0, True, True), (1, True, False), (0, False, False)])
def test_shared_promoted_red_with_hidden_regression(tmp_path, monkeypatch, frozen_rc, witness, expected):
    tree = tmp_path / "tree"
    (tree / "tests").mkdir(parents=True)
    (tree / "tests/test_old.py").write_text("def test_old(): pass")
    freeze = verifier.freeze_test_paths(source_root=tree, run_dir=tmp_path / "run", frozen_paths=["tests/**"])
    added = tree / "tests/test_bugfix.py"
    added.write_text("def test_fix(): pass")
    case = "tests/test_bugfix.py::test_fix"
    check = _check("fix", "python -m pytest -q tests", "red_to_green")
    logical = build_logical_checks([("a", check), ("b", check)],
        required_case_ids={(author, 0): [case] for author in "ab"},
        baseline_refs={(author, 0): "base" for author in "ab"})
    assert all(c.original_mode == "red_to_green" and c.resolved_mode == "must_pass"
               and c.required_case_ids == (case,) for c in logical)
    visible = []

    def run(cmd, pytest_passed_cases, **kwargs):
        visible.append(added.exists())
        old = "tests/test_old.py::test_old"
        if not added.exists() and frozen_rc:
            return frozen_rc, f"FAILED {old}", [old]
        pytest_passed_cases.add(old)
        if added.exists() and witness:
            pytest_passed_cases.add(case)
        return 0, "passed", []

    monkeypatch.setattr(verifier, "run_trusted_check_command", run)
    summary = verify(tree, logical, freeze_dir=freeze)
    assert summary.hidden_added_files == ["tests/test_bugfix.py"] and visible == [False, True]
    assert summary.all_passed is expected and [r.passed for r in summary.checks] == [expected, expected]
    assert all(r.red_case_ids == ([case] if witness else []) for r in summary.checks)


def test_concurrent_windows_slots(tmp_path, monkeypatch):
    barrier = threading.Barrier(2, timeout=5)
    seen = set()
    active = set()

    def shell(cmd, env, **kwargs):
        slot = Path(env["TEMP"])
        assert env["TMP"] == env["TMPDIR"] == str(slot) and Path(env["COVERAGE_FILE"]).parent == slot
        assert env["PYTEST_ADDOPTS"] == f'-x -o "cache_dir={slot.as_posix()}"'
        seen.add(slot)
        active.add(slot)
        assert len(active) <= 2
        barrier.wait()
        active.remove(slot)
        return 0, "passed", False

    monkeypatch.setattr(baseline, "_run_shell_with_tree_timeout", shell)
    items = build_logical_checks([("t", _check("same", CMD + str(i))) for i in range(4)])
    assert verify(tmp_path / "tree", items, resource_scheduler_enabled=True, max_parallel_checks=4,
                  extra_env={"PYTEST_ADDOPTS": "-x"}).all_passed
    assert len(seen) == 4


def test_cache_sensitive_runs_serially(tmp_path, monkeypatch):
    seen = []
    monkeypatch.setattr(verifier, "run_trusted_check_command", lambda cmd, **kw: (seen.append(kw) or 0, "passed", []))
    items = build_logical_checks([("t", _check("same", CMD))]*2)
    env = {"PYTEST_ADDOPTS": "--lf"}
    result = verify(tmp_path / "tree", items, max_parallel_checks=4, extra_env=env)
    assert result.parallel_workers == 1 and len(seen) == 2
    assert all(kw["extra_env"] == env and not kw.get("slot_cache_dir") for kw in seen)


def test_author_evidence_and_project_sources():
    contract = ProjectContract.model_validate({"verification": {"path_gates": [
        dict(id="gate", cmd=CMD, paths=["x.py"], mode="must_pass")]}})
    brief = TaskBrief(goal="g", write_scope=["x.py"], acceptance_criteria=[
        _check("notes", ""), _check("skip", CMD, "expect_red"), _check("red", CMD, "red_to_green")])
    result = dict(id="red", cmd=CMD, mode="red_to_green", passed=True, red_case_ids=["case"])
    first = dict(task_id="a", result_json=json.dumps({"observed": {"checks": [result]}}))
    logical = []
    hub._collect_integration_checks([(first, brief), (dict(task_id="b"), brief)], contract,
                                    changed_files=["x.py"], logical_out=logical)
    assert [(c.task_id, c.ordinal, c.required_case_ids) for c in logical] == [
        ("a", 2, ("case",)), ("b", 2, ()), ("project", 0, ())]
    assert logical[0].original_mode == "red_to_green" and logical[0].resolved_mode == "must_pass"
    brief.acceptance_criteria.append(_check("gate", "pytest other"))
    with pytest.raises(ValueError, match="project_check_id_conflict"):
        hub._collect_integration_checks([(first, brief)], contract, changed_files=["x.py"], logical_out=[])


def test_full_observations(tmp_path, monkeypatch):
    collect = hub._collect_integration_checks
    run, directory, tree, _ = _install_verify_env(monkeypatch, tmp_path, git=True, checks=[])
    monkeypatch.setattr(hub, "_collect_integration_checks", collect)
    ledger = Ledger(tmp_path / "ledger.db")
    run = ledger.ensure_run(**run)
    writers = []
    commands = [CMD]*6 + [CMD + str(i) for i in range(8)]
    for i, cmd in enumerate(commands):
        task = dict(_gate_task(), task_id=f"t{i}")
        brief = TaskBrief.model_validate_json(task["brief_json"])
        brief.acceptance_criteria = [_check("same", cmd)]
        task["brief_json"] = brief.model_dump_json()
        writers.append((task, brief))
    monkeypatch.setattr(ledger, "list_tasks", lambda run_id: [t for t, _ in writers])
    calls = []
    monkeypatch.setattr(verifier, "run_trusted_check_command", lambda cmd, **kw: (calls.append(cmd) or 0, "passed", []))
    root = Path(run["project_root"])
    (root / ".oh-bros.yaml").write_text("version: 1\n")
    digest = hub.compute_contract_sha256(root)
    paths = SimpleNamespace(config_dir=tmp_path)
    for gen, (sharing, scheduler) in enumerate([(False, True), (True, False), (True, True)], 1):
        (tmp_path / "preferences.yaml").write_text(f"perf_rollout:\n  exact_check_sharing: {sharing}\n  resource_scheduler: {scheduler}\n")
        calls.clear()
        outcome = _outcome(tree)
        hub._verify_integration(run, ledger, outcome, directory, batch_mode=True, paths=paths, max_parallel_checks=1)
        assert outcome.verification_passed and calls == (commands[5:] if sharing else commands)
        spec = hub.compute_spec_digest([b for _, b in writers])
        row = ledger.get_integration_verification(RUN, integration_state_id="git:"+HEAD, spec_digest=spec)
        checks, _ = collect(writers, ProjectContract(), changed_files=[])
        assert not hub.integration_checks_error(row, checks, writers, ProjectContract())
        results = json.loads(row["checks_json"])
        obs = ledger.list_integration_observations(RUN, state_id="git:"+HEAD, spec_digest=spec, verify_gen=gen)
        assert len(obs) == len(results) == 14 and [r["cmd"] for r in results] == commands
        assert len({r["execution_id"] for r in results}) == len(calls)
        for record in obs:
            binding = VerificationBinding.model_validate_json(record["binding_json"])
            assert binding.contract_sha256 == digest == hub.compute_contract_sha256(root)
            result = next(r for r in results if r["logical_id"] == record["logical_id"])
            assert result["evidence_ref"][-2:] == [gen, record["logical_id"]]
            assert result["evidence_digest"] == hashlib.sha256(record["result_json"].encode()).hexdigest()


@pytest.mark.parametrize("writer_cmd", ["python -m ruff check src/x.py", "python -m ruff check docs/guide.md"])
def test_inactive_path_gate_id_collision_passes_proof_and_release_gate(tmp_path, monkeypatch, writer_cmd):
    gate_cmd = "python -m ruff check docs/guide.md"
    collect = hub._collect_integration_checks
    run, directory, tree, _ = _install_verify_env(monkeypatch, tmp_path, git=True, checks=[])
    contract = ProjectContract.model_validate({"verification": {
        "baseline_required": False,
        "path_gates": [PathGateSpec(id="lint", paths=["docs/guide.md"], cmd=gate_cmd)],
    }})
    monkeypatch.setattr(hub, "_collect_integration_checks", collect)
    monkeypatch.setattr(hub, "load_project_contract", lambda root: contract)
    monkeypatch.setattr(hub, "_integrated_changed_files", lambda *a, **k: ["src/x.py"])
    monkeypatch.setattr(verifier, "run_trusted_check_command", lambda cmd, **kw: (0, "passed", []))
    ledger = Ledger(tmp_path / "ledger.db")
    run = {**ledger.ensure_run(**run), "integration_worktree": str(tree)}
    task = _gate_task()
    brief = TaskBrief.model_validate_json(task["brief_json"]).model_copy(
        update={"write_scope": ["src/x.py"], "acceptance_criteria": [_check("lint", writer_cmd)]}
    )
    task["brief_json"] = brief.model_dump_json()
    writers = [(task, brief)]
    monkeypatch.setattr(ledger, "list_tasks", lambda run_id: [task])
    paths = SimpleNamespace(config_dir=tmp_path)
    assert hub.load_perf_rollout_config(paths).exact_check_sharing is True
    outcome = _outcome(tree)
    hub._verify_integration(run, ledger, outcome, directory, batch_mode=True, paths=paths, max_parallel_checks=1)
    assert outcome.verification_passed is True
    spec = hub.compute_spec_digest([brief])
    row = ledger.get_integration_verification(RUN, integration_state_id="git:" + HEAD, spec_digest=spec)
    assert row is not None
    checks, _ = collect(writers, contract, changed_files=["src/x.py"])
    assert hub.integration_checks_error(row, checks, writers, contract, changed_files=["src/x.py"]) == ""
    if writer_cmd != gate_cmd:
        assert hub.integration_checks_error(row, checks, writers, contract) == ""
    assert hub.integration_checks_error(row, checks, writers, contract, changed_files=["docs/guide.md"]) != ""
    assert hub.collect_release_gate_evidence(run, directory, ledger)["proof_ok"] is True
