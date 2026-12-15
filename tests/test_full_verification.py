"""Full proofs must preserve the exact execution and survive a real gate + DAG readback."""
import json
import os
import sys
from pathlib import Path

import pytest

from oh_bros.contracts import TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.runtime import AutonomousDagRuntime
from oh_bros.workspace import integrator
from test_m2_integrator_speedup_spec import _check, _gate_task, _install_runner, _install_verify_env, _outcome, _write_test_file
from test_wave2b_integrator_mcp_spec import RUN, area, db, land, proof, query, repo  # noqa: F401


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_full_preserves_session_across_files(tmp_path, monkeypatch, workers):
    monkeypatch.setenv("PATH", str(Path(sys.executable).parent) + os.pathsep + os.environ["PATH"])
    monkeypatch.setenv("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "1")
    cmd = "python -m pytest -q tests/test_a.py tests/test_b.py"
    run, directory, tree, ledger = _install_verify_env(monkeypatch, tmp_path, git=True, checks=[_check("cart", cmd)])
    (tree / "pytest.ini").write_text("[pytest]\naddopts = -p no:cacheprovider\n")
    (tree / "cart.py").write_text("def pack(item, items=[]):\n    items.append(item)\n    return items\n")
    for key in ("a", "b"):
        _write_test_file(tree, f"tests/test_{key}.py", f"from cart import pack\ndef test_{key}():\n    assert pack('{key}') == ['{key}']\n")
    outcome = _outcome(tree)
    integrator._verify_integration(run, ledger, outcome, directory, batch_mode=True, max_parallel_checks=workers)
    assert outcome.verification_passed is False
    check, = ledger.rows[-1]["checks"]
    assert check["cmd"] == cmd and check["exit_code"] == 1 and "test_b" in check["excerpt"]
    assert not (directory / "integration/proof.json").exists()


@pytest.mark.parametrize("scope", ["auto", "full"])
def test_full_never_rewrites_or_combines_commands(tmp_path, monkeypatch, scope):
    commands = ["uv run --frozen --extra dev pytest tests/test_a.py", "uv run pytest tests/test_a.py",
                "uv run pytest tests/test_b.py"]
    checks = [_check(str(i), cmd) for i, cmd in enumerate(commands)]
    run, directory, tree, ledger = _install_verify_env(monkeypatch, tmp_path, git=False, checks=checks)
    for name in ("test_a", "test_b"):
        _write_test_file(tree, f"tests/{name}.py")
    monkeypatch.setattr(integrator, "_select_incremental_plan", lambda **kwargs: None)
    calls = []
    _install_runner(monkeypatch, calls)
    outcome = _outcome(tree)
    integrator._verify_integration(run, ledger, outcome, directory, verify_scope=scope, max_parallel_checks=1)
    assert outcome.verification_level == "full" and calls == [commands]


def test_release_and_resume_reject_legacy_proofs(repo):  # noqa: F811
    land(repo)
    ledger = db()
    run = ledger.get_run(RUN)

    def verdicts():
        gate = integrator.collect_release_gate_evidence(run, area().parent, ledger)
        ok, _, _ = AutonomousDagRuntime._verify_integration_proof(RUN, ledger=ledger, paths=resolve_paths())
        return gate["proof_ok"], ok

    assert verdicts() == (True, True)
    old = json.loads(proof()["checks_json"])
    for check in old:
        check.pop("verification_version", None)
    query("UPDATE integration_verifications SET checks_json=? WHERE run_id=?", (json.dumps(old), RUN))
    assert verdicts() == (False, False)
    assert integrator.integrate_batch(RUN, ledger=ledger).verification_passed
    assert verdicts() == (True, True)


def test_full_rechecks_original_red_cases_after_merging(tmp_path, monkeypatch):
    monkeypatch.setenv("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "1")
    cmd = f'"{sys.executable}" -m pytest -q -p no:cacheprovider tests/test_a.py'
    check = _check("cart", cmd, mode="red_to_green")
    collect = integrator._collect_integration_checks
    run, directory, tree, ledger = _install_verify_env(monkeypatch, tmp_path, git=True, checks=[])
    monkeypatch.setattr(integrator, "_collect_integration_checks", collect)
    _write_test_file(tree, "tests/test_a.py", "import pytest\ndef test_case(): pytest.skip()\ndef test_other(): pass\n")
    task = _gate_task()
    brief = TaskBrief.model_validate_json(task["brief_json"])
    brief.acceptance_criteria = [check]
    task["brief_json"] = brief.model_dump_json()
    observed = dict(id="cart", cmd=cmd, passed=True, exit_code=0, mode="red_to_green",
                    red_case_ids=["tests/test_a.py::test_case"])
    task["result_json"] = json.dumps({"observed": {"checks": [observed]}})
    ledger.tasks = [task]
    outcome = _outcome(tree)
    integrator._verify_integration(run, ledger, outcome, directory)
    assert outcome.verification_passed is False
    _write_test_file(tree, "tests/test_a.py", "def test_case(): pass\ndef test_other(): pass\n")
    integrator._verify_integration(run, ledger, outcome, directory)
    assert outcome.verification_passed is True
