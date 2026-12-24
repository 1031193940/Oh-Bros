import json

import pytest

from oh_bros.quality import baseline, verifier
from oh_bros.quality.blind_review import compute_contract_sha256
from oh_bros.quality.check_plan import (
    build_logical_checks, compare_subset_shadow, evaluate_subset_from_parent, parse_exact_pytest_nodeids,
    plan_exact_pytest_subsets,
)
from oh_bros.workspace import integrator as hub
from oh_bros.workspace.project_contract import ProjectContract, load_project_contract
from test_m2_integrator_speedup_spec import _check, _install_verify_env, _outcome, _write_test_file

FILE = "tests/test_a.py"
NODE = FILE + "::test_x"
OTHER = FILE + "::TestA::test_y"
PARENT = "python -m pytest -q " + FILE
CHILD = PARENT + "::test_x"
BINDING = "b" * 64


def enabled():
    return ProjectContract.model_validate({"verification": {"shareable_pytest_subsets": True}})


def record(*nodes):
    return dict(collected=list(nodes), session_complete=True, phase_outcomes={
        n: dict(setup="passed", call="passed", teardown="passed") for n in nodes})


def test_contract(tmp_path):
    assert not load_project_contract(tmp_path).verification.shareable_pytest_subsets
    hashes = set()
    for flag in (False, True):
        (tmp_path / ".oh-bros.yaml").write_text(f"verification:\n  shareable_pytest_subsets: {str(flag).lower()}\n")
        assert load_project_contract(tmp_path).verification.shareable_pytest_subsets is flag
        hashes.add(compute_contract_sha256(tmp_path))
    assert len(hashes) == 2


def test_exact_only():
    checks = [_check("p", PARENT), _check("c", CHILD), _check("r", CHILD, "red_to_green"),
              _check("d", CHILD, "no_regression"), _check("other", "pytest " + OTHER)]
    logical = build_logical_checks([("task", ac) for ac in checks])
    assert not plan_exact_pytest_subsets(logical)
    assert not plan_exact_pytest_subsets(logical, shareable_pytest_subsets=True, release_full=True)
    assert plan_exact_pytest_subsets(logical, shareable_pytest_subsets=True) == {
        logical[1].logical_id: (logical[0].logical_id, (NODE,))}
    assert parse_exact_pytest_nodeids("uv run --frozen --extra dev pytest " + OTHER) == (OTHER,)
    assert parse_exact_pytest_nodeids(f'pytest "{NODE}[one]"') == (NODE + "[one]",)
    for cmd in (CHILD + " -k missing", CHILD + " -m a", "pytest tests/*.py::test_x", CHILD + " b.py::test_y",
                CHILD + " " + NODE, CHILD + "[*]", CHILD + " && echo ok", "pytest -x " + NODE, PARENT + "::TestA"):
        assert parse_exact_pytest_nodeids(cmd) is None


def test_legacy_and_mixed_sessions(tmp_path):
    path = tmp_path / "_pytest_cases.jsonl"
    enriched = dict(record(NODE), cases=[[NODE, "passed"]])
    session = {}
    path.write_text(json.dumps(enriched))
    assert baseline._read_pytest_cases(path, session) == {NODE: {"passed"}}
    assert session == enriched
    path.write_text(json.dumps(record(NODE)))
    assert baseline._read_pytest_cases(path, session) == {NODE: {"passed"}}
    path.write_text(json.dumps([[NODE, "failed"]]) + "\n" + json.dumps(enriched))
    assert baseline._read_pytest_cases(path, session) == {NODE: {"failed"}, "[pytest 2] " + NODE: {"passed"}}
    assert not session


def test_incomplete_or_ambiguous_observation():
    good = record(NODE)
    assert evaluate_subset_from_parent([NODE], good, parent_rc=0)
    assert not evaluate_subset_from_parent([], good, parent_rc=0)
    assert not evaluate_subset_from_parent([NODE], good, parent_rc=1)
    for field in good:
        assert not evaluate_subset_from_parent([NODE], {k: v for k, v in good.items() if k != field}, parent_rc=0)
    for bad in (record(NODE, NODE), record(NODE + "[1]", NODE + "[2]"), dict(good, session_complete=1),
                dict(good, filtered=True), dict(good, dependent=[NODE]), dict(good, phase_outcomes={NODE: {"call": "passed"}})):
        assert not evaluate_subset_from_parent([NODE], bad, parent_rc=0)


@pytest.mark.parametrize("fault", ["setup", "call", "teardown", "collection", "rc"])
def test_divergence_is_sticky_per_binding_and_selector(fault):
    shadow = {}

    def compare(child, rc=0, binding=BINDING, node=NODE):
        return compare_subset_shadow([node], record(NODE, OTHER), child, parent_rc=0, child_rc=rc,
            binding_sha256=binding, selector="python -m pytest -q " + node, shadow=shadow)

    bad = record(NODE, OTHER) if fault == "collection" else record(NODE)
    if fault in ("setup", "call", "teardown"):
        bad["phase_outcomes"][NODE][fault] = {"setup": "skipped", "call": "xfail", "teardown": "error"}[fault]
    assert not compare(bad, int(fault == "rc"))
    assert not compare(record(NODE))
    assert compare(record(OTHER), node=OTHER)
    assert compare(record(NODE), binding="c" * 64)
    assert not compare(record(NODE), binding="")


def test_live_observer_and_empty_selection(tmp_path):
    _write_test_file(tmp_path, FILE, "def test_x(): pass\ndef test_z(): pass\n")
    checks = [_check("parent", PARENT), _check("child", CHILD), _check("empty", PARENT + " -k missing")]
    summary = verifier.verify_with_frozen_overlay(work_dir=tmp_path, project_root=tmp_path, checks=checks,
        binding_sha256=BINDING, contract=enabled(), extra_env={"PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1", "PYTEST_ADDOPTS": ""})
    assert [r.exit_code for r in summary.checks] == [0, 0, 5], summary.checks
    assert not summary.all_passed
    assert summary.subset_shadow == {(BINDING, CHILD): True}


def test_enriched_and_legacy_observers_agree_after_deselection(tmp_path):
    _write_test_file(tmp_path, FILE, "def test_x(): pass\ndef test_z(): assert False\n")
    for session in (None, {}):
        passed = set()
        rc, _, failures = baseline.run_trusted_check_command(
            PARENT + " -k test_x", cwd=tmp_path, project_root=tmp_path, env_allowlist=[],
            pytest_session=session, pytest_passed_cases=passed, extra_env={"PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"})
        assert (rc, failures, passed) == (0, [], {NODE})
        if session is not None:
            assert session["collected"] == [NODE] and session["session_complete"] is True
            assert session["phase_outcomes"] == record(NODE)["phase_outcomes"]
            assert not evaluate_subset_from_parent([NODE], session, parent_rc=0)


@pytest.mark.parametrize("phase", ["setup", "teardown"])
def test_fixture_divergence_in_real_sessions(tmp_path, phase):
    _write_test_file(tmp_path, FILE, "def test_x(): pass\ndef test_z(): pass\n")
    (tmp_path / "conftest.py").write_text(
        f"def pytest_runtest_{phase}(item):\n    if len(item.session.items) == 1: raise ValueError('fixture')\n")
    summary = verifier.verify_with_frozen_overlay(work_dir=tmp_path, project_root=tmp_path, contract=enabled(),
        checks=[_check("p", PARENT), _check("c", CHILD)], binding_sha256=BINDING)
    assert [r.exit_code for r in summary.checks] == [0, 1], summary.checks
    assert not summary.all_passed and summary.subset_shadow == {(BINDING, CHILD): False}


def test_release_full_forces_independent_commands(tmp_path, monkeypatch):
    checks = [_check("parent", PARENT), _check("child", CHILD)]
    run, directory, tree, ledger = _install_verify_env(monkeypatch, tmp_path, git=False, checks=checks)
    monkeypatch.setattr(hub, "load_project_contract", lambda root: enabled())
    calls = []

    def command(cmd, **kwargs):
        calls.append((cmd, "pytest_session" in kwargs))
        return int(cmd == CHILD), "", []

    monkeypatch.setattr(verifier, "run_trusted_check_command", command)
    outcome = _outcome(tree)
    hub._verify_integration(run, ledger, outcome, directory, verify_scope="full", max_parallel_checks=1)
    assert calls == [(PARENT, False), (CHILD, False)]
    assert outcome.verification_level == "full" and not outcome.verification_passed


def test_incremental_shadow_keeps_promoted_red_independent(tmp_path, monkeypatch):
    multi = PARENT + " tests/test_b.py"
    checks = [_check("parent", PARENT), _check("child", CHILD), _check("red", CHILD, "red_to_green"),
              _check("multi", multi), _check("diff", CHILD, "no_regression")]
    plan = verifier.AffectedTestsPlan(mode="affected", selected_tests=[FILE])
    run, directory, tree, ledger = _install_verify_env(monkeypatch, tmp_path, git=True, checks=checks, plan=plan)
    run["intent_revision"] = 0
    monkeypatch.setattr(ledger, "list_finding_adjudications", lambda run_id: [], raising=False)
    contract = enabled()
    contract.verification.baseline_required = False
    monkeypatch.setattr(hub, "load_project_contract", lambda root: contract)
    calls = []

    def command(cmd, pytest_session=None, **kwargs):
        calls.append((cmd, pytest_session is not None))
        if pytest_session is not None:
            pytest_session.update(record(NODE))
            if cmd == CHILD:
                pytest_session["phase_outcomes"][NODE]["setup"] = "skipped"
        return 0, "1 passed", []

    monkeypatch.setattr(verifier, "run_trusted_check_command", command)
    outcome = _outcome(tree)
    hub._verify_integration(run, ledger, outcome, directory, verify_scope="incremental", max_parallel_checks=1)
    assert calls == [(PARENT, True), (CHILD, True), (CHILD, False), (multi, False), (CHILD, False)]
    assert outcome.verification_passed and "1 of 1" in outcome.verification_detail
