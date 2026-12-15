"""The verification proof must describe the restored candidate and the actual regression cases."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from oh_bros.contracts import AcceptanceCriterion, ProjectContract
from oh_bros.quality.baseline import ensure_baseline
from oh_bros.quality.verifier import freeze_test_paths, verify_with_frozen_overlay
from oh_bros.storage.sqlite_ledger import Ledger
from test_p0_behavioral_verification_spec import _commit_all, _init_git_repo, _pytest_check, _write


@pytest.fixture
def project(tmp_path, monkeypatch):
    monkeypatch.setenv("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "1")
    work = tmp_path / "project"
    work.mkdir()
    return work


@pytest.mark.parametrize("mode", ["must_pass", "no_regression"])
@pytest.mark.parametrize("added_passes", [True, False])
def test_frozen_checks_also_verify_the_restored_tree(project, mode, added_passes):
    old = "def test_old():\n    assert " + str(mode == "must_pass") + "\n"
    _write(project, "tests/test_existing.py", old)
    frozen = freeze_test_paths(source_root=project, run_dir=project.parent / "run", frozen_paths=["tests/**"])
    added = (
        "from pathlib import Path\n"
        "def test_added():\n"
        "    Path('rerun.log').touch()\n"
        f"    assert {added_passes}\n"
    )
    _write(project, "tests/test_added.py", added)
    criterion = AcceptanceCriterion(id="suite", text="suite", check=_pytest_check("tests"), mode=mode)
    baseline = {"exit_code": 1, "failed_cases": ["tests/test_existing.py::test_old"]}
    # Integration has no worker changed_files list. The overlay inspection is authoritative.
    verified = verify_with_frozen_overlay(
        work_dir=project, project_root=project, checks=[criterion], contract=ProjectContract(),
        freeze_dir=frozen, baseline_map={"suite": baseline} if mode == "no_regression" else {},
    )
    assert verified.hidden_added_files == ["tests/test_added.py"]
    assert verified.all_passed is added_passes
    (result,) = verified.checks
    assert result.passed is added_passes
    assert result.exit_code == int(mode == "no_regression" or not added_passes)
    assert verified.newly_failed_cases == ([] if added_passes else ["tests/test_added.py::test_added"])
    assert "rerun.log" in verified.cleaned_artifacts
    assert not (project / "rerun.log").exists()
    assert (project / "tests/test_added.py").read_text(encoding="utf-8") == added


def test_restored_success_cannot_rescue_a_frozen_failure(project):
    _write(project, "tests/test_existing.py", "from pathlib import Path\ndef test_existing():\n    assert Path('tests/new.txt').exists()\n")
    frozen = freeze_test_paths(source_root=project, run_dir=project.parent / "run", frozen_paths=["tests/**"])
    _write(project, "tests/new.txt", "added")
    criterion = AcceptanceCriterion(id="suite", text="suite", check=_pytest_check("tests"), mode="must_pass")
    verified = verify_with_frozen_overlay(
        work_dir=project, project_root=project, checks=[criterion], contract=ProjectContract(), freeze_dir=frozen,
    )
    assert not verified.all_passed and not verified.checks[0].passed
    assert verified.newly_failed_cases == ["tests/test_existing.py::test_existing"]


_CASE_ID = "tests/test_feature.py::test_feature[case - 1]"
_FEATURE = """\
from pathlib import Path
import pytest

state = Path('feature.txt').read_text().strip()
if state != "missing":
    @pytest.mark.parametrize("n", [1], ids=["case - 1"])
    @pytest.mark.skipif(state == "skip", reason="disabled")
    @pytest.mark.xfail(state == "xfail", reason="not yet fixed")
    def test_feature(n):
        assert state == "fixed"
"""


@pytest.mark.parametrize(("state", "extra"), [
    ("skip", ""),
    ("xfail", ""),
    ("skip", "def test_other(): pass"),
    ("missing", "def test_other(): pass"),
    ("fixed", "def test_other(): pytest.skip('unrelated')"),
])
def test_pytest_fix_must_pass_the_original_case(project, state, extra):
    _write(project, "tests/test_feature.py", _FEATURE + "\n" + extra)
    _write(project, "feature.txt", state)
    criterion = AcceptanceCriterion(id="fix", text="feature", check=_pytest_check("tests"), mode="red_to_green")
    verified = verify_with_frozen_overlay(
        work_dir=project, project_root=project, checks=[criterion], contract=ProjectContract(),
        baseline_map={"fix": {"exit_code": 1, "failed_cases": [_CASE_ID], "excerpt": "1 failed"}},
    )
    (result,) = verified.checks
    assert result.exit_code == 0
    assert verified.all_passed is result.passed is (state == "fixed")
    if state == "fixed":
        assert result.red_case_ids == [_CASE_ID]


def test_pytest_cached_red_cases_survive_terse_output(project):
    _write(project, "tests/test_feature.py", _FEATURE)
    _write(project, "feature.txt", "broken")
    criterion = AcceptanceCriterion(id="fix", text="feature", check=_pytest_check("tests", "-rN"), mode="red_to_green")
    ledger = Ledger(project.parent / "ledger.sqlite")
    args = dict(ledger=ledger, project_root=project, baseline_cwd=project, base_commit=None,
                checks=[criterion], contract=ProjectContract())
    ensure_baseline(**args)
    cached = ensure_baseline(**args)
    assert cached["fix"]["cache_hit"] is True
    assert cached["fix"]["failed_cases"] == [_CASE_ID]
    _write(project, "feature.txt", "fixed")
    verified = verify_with_frozen_overlay(
        work_dir=project, project_root=project, checks=[criterion], contract=ProjectContract(), baseline_map=cached,
    )
    assert verified.all_passed
    assert verified.checks[0].red_case_ids == [_CASE_ID]


@pytest.mark.parametrize("state", ["fixed", "skip"])
def test_replayed_regression_case_must_pass_on_the_candidate(project, state):
    _init_git_repo(project)
    _write(project, "feature.txt", "broken")
    _write(project, "tests/test_other.py", "def test_other(): pass\n")
    base = _commit_all(project, "existing behavior")
    freeze = freeze_test_paths(source_root=project, run_dir=project.parent / "run", frozen_paths=["tests/**"], base_commit=base)
    _write(project, "feature.txt", state)
    _write(project, "tests/test_feature.py", _FEATURE)
    criterion = AcceptanceCriterion(id="fix", text="feature", check=_pytest_check("tests"), mode="red_to_green")
    verified = verify_with_frozen_overlay(
        work_dir=project, project_root=project, checks=[criterion], contract=ProjectContract(),
        freeze_dir=freeze, base_commit=base, changed_files=["feature.txt", "tests/test_feature.py"],
    )
    assert verified.all_passed is (state == "fixed")
    if state == "fixed":
        assert verified.checks[0].base_patch_replayed
        assert verified.checks[0].red_case_ids == [_CASE_ID]


@pytest.mark.parametrize(("state", "targets"), [("skip", [_CASE_ID]), ("fixed", [_CASE_ID]), ("fixed", [])])
def test_integration_checks_retain_worker_targets(project, state, targets):
    _write(project, "tests/test_other.py", "def test_other(): pass\n")
    frozen = freeze_test_paths(source_root=project, run_dir=project.parent / "run", frozen_paths=["tests/**"])
    _write(project, "tests/test_feature.py", _FEATURE)
    _write(project, "feature.txt", state)
    criterion = AcceptanceCriterion(id="fix", text="feature", check=_pytest_check("tests"), mode="must_pass")
    verified = verify_with_frozen_overlay(
        work_dir=project, project_root=project, checks=[criterion], contract=ProjectContract(), freeze_dir=frozen,
        required_passed_cases={"fix": targets},
    )
    assert verified.all_passed is (state == "fixed" and bool(targets))


def test_non_pytest_red_to_green_remains_compatible(project: Path):
    _write(project, "check.py", "assert 1 + 1 == 2\n")
    criterion = AcceptanceCriterion(id="fix", text="feature", check=f'"{sys.executable}" check.py', mode="red_to_green")
    verified = verify_with_frozen_overlay(
        work_dir=project, project_root=project, checks=[criterion], contract=ProjectContract(),
        baseline_map={"fix": {"exit_code": 1, "failed_cases": [], "excerpt": "AssertionError"}},
    )
    assert verified.all_passed
