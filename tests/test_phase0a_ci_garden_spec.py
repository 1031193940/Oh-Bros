"""RED-baseline specs for Phase 0A: self-repo ruff, mypy, and frontend CI.

These fail on the pre-Phase-0A baseline and pass once:

* ``pyproject.toml`` adds ruff/mypy/types-PyYAML dev deps and tool config (AC0A-1);
* ``.github/workflows/ci.yml`` adds frozen syncs, ruff/mypy/pytest gates,
  dev-branch triggers, and a frontend npm job (AC0A-2);
* ``ruff check src tests`` and ``mypy src/oh_bros`` pass locally (AC0A-3).

ruff/mypy are run via subprocess, never imported, because the baseline venv
does not install them and collection must stay clean.
"""

from __future__ import annotations

import re
import subprocess
import sys
import tomllib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
PYPROJECT_PATH = REPO_ROOT / "pyproject.toml"
CI_WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "ci.yml"

_REQUIRED_DEV_PACKAGES = ("ruff", "mypy", "types-pyyaml")
_REQUIRED_RUFF_SELECT = {"E", "F", "W", "RUF100", "PGH003", "PGH004"}
_DEV_BRANCH_GLOBS = {"dev/**", "dev/*"}


def _requirement_name(requirement: str) -> str:
    """Return the lower-case package name of a PEP 508 dependency string."""
    return re.split(r"[\s\[<>=!~;(]", requirement.strip(), maxsplit=1)[0].lower()


def _load_pyproject() -> dict[str, Any]:
    with PYPROJECT_PATH.open("rb") as handle:
        return tomllib.load(handle)


def _load_workflow() -> dict[str, Any]:
    with CI_WORKFLOW_PATH.open(encoding="utf-8") as handle:
        workflow = yaml.safe_load(handle)
    assert isinstance(workflow, dict), f"{CI_WORKFLOW_PATH} must be a YAML mapping"
    return workflow


@pytest.fixture(scope="module")
def pyproject() -> dict[str, Any]:
    return _load_pyproject()


@pytest.fixture(scope="module")
def workflow() -> dict[str, Any]:
    return _load_workflow()


def _workflow_triggers(workflow: dict[str, Any]) -> Any:
    """Return the ``on:`` block, tolerating PyYAML parsing the key as ``True``."""
    return workflow["on"] if "on" in workflow else workflow.get(True)


def _branch_patterns(trigger: Any) -> set[str]:
    if not isinstance(trigger, dict):
        return set()
    branches = trigger.get("branches")
    if isinstance(branches, str):
        return {branches}
    if isinstance(branches, list):
        return {str(branch) for branch in branches}
    return set()


def _run_steps(workflow: dict[str, Any]) -> Iterator[tuple[str, str]]:
    jobs = workflow.get("jobs") or {}
    assert isinstance(jobs, dict), "ci.yml jobs must be a mapping"
    for job_id, job in jobs.items():
        if not isinstance(job, dict):
            continue
        for step in job.get("steps") or []:
            if isinstance(step, dict) and isinstance(step.get("run"), str):
                yield job_id, step["run"]


def test_dev_extras_declare_ruff_mypy_and_types_pyyaml(pyproject: dict[str, Any]) -> None:
    dev = pyproject.get("project", {}).get("optional-dependencies", {}).get("dev", [])
    assert isinstance(dev, list), "[project.optional-dependencies].dev must be a list"
    names = {_requirement_name(entry) for entry in dev if isinstance(entry, str)}
    missing = sorted(set(_REQUIRED_DEV_PACKAGES) - names)
    assert not missing, (
        f"[project.optional-dependencies].dev missing {missing}; found {sorted(names)}"
    )


def test_ruff_config_targets_py312_with_required_lint_rules(pyproject: dict[str, Any]) -> None:
    ruff = pyproject.get("tool", {}).get("ruff", {})
    assert isinstance(ruff, dict), "[tool.ruff] must be a table"
    assert ruff.get("target-version") == "py312", (
        f"[tool.ruff].target-version must be 'py312'; found {ruff.get('target-version')!r}"
    )
    select = ruff.get("lint", {}).get("select", [])
    assert isinstance(select, list), "[tool.ruff.lint].select must be a list"
    missing = sorted(_REQUIRED_RUFF_SELECT - {str(rule) for rule in select})
    assert not missing, f"[tool.ruff.lint].select missing {missing}"


def test_mypy_config_targets_py312(pyproject: dict[str, Any]) -> None:
    mypy = pyproject.get("tool", {}).get("mypy", {})
    assert isinstance(mypy, dict), "[tool.mypy] must be a table"
    assert mypy.get("python_version") == "3.12", (
        f"[tool.mypy].python_version must be '3.12'; found {mypy.get('python_version')!r}"
    )


@pytest.mark.parametrize("event", ["push", "pull_request"])
def test_ci_triggers_main_and_dev_branches(workflow: dict[str, Any], event: str) -> None:
    triggers = _workflow_triggers(workflow)
    assert isinstance(triggers, dict), "ci.yml must declare an 'on:' trigger mapping"
    branches = _branch_patterns(triggers.get(event))
    assert "main" in branches, f"ci.yml {event} trigger missing 'main'; found {sorted(branches)}"
    assert branches & _DEV_BRANCH_GLOBS, (
        f"ci.yml {event} trigger missing a dev glob {sorted(_DEV_BRANCH_GLOBS)}; "
        f"found {sorted(branches)}"
    )


def test_every_uv_sync_is_frozen(workflow: dict[str, Any]) -> None:
    syncs = [
        (job_id, line.strip())
        for job_id, run in _run_steps(workflow)
        for line in run.splitlines()
        if re.search(r"\buv\s+sync\b", line)
    ]
    assert syncs, "ci.yml must install dependencies with 'uv sync --frozen'"
    unfrozen = [f"{job_id}: {command}" for job_id, command in syncs if "--frozen" not in command]
    assert not unfrozen, "every 'uv sync' must include '--frozen'; unfrozen: " + "; ".join(unfrozen)


def test_ci_runs_ruff_mypy_and_pytest(workflow: dict[str, Any]) -> None:
    commands = "\n".join(run for _job, run in _run_steps(workflow))
    checks = (
        ("ruff check", r"\bruff\s+check\b"),
        ("mypy", r"\bmypy\b"),
        ("pytest", r"\bpytest\b"),
    )
    missing = [name for name, pattern in checks if not re.search(pattern, commands)]
    assert not missing, f"ci.yml job commands missing {missing}; commands:\n{commands}"


def _is_frontend_workdir(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    normalized = value.strip().replace("\\", "/").rstrip("/")
    return normalized.rsplit("/", 1)[-1] == "frontend"


def _frontend_commands(workflow: dict[str, Any]) -> Iterator[str]:
    for job in (workflow.get("jobs") or {}).values():
        if not isinstance(job, dict):
            continue
        steps = [step for step in (job.get("steps") or []) if isinstance(step, dict)]
        defaults = (job.get("defaults") or {}).get("run") or {}
        in_frontend = _is_frontend_workdir(defaults.get("working-directory")) or any(
            _is_frontend_workdir(step.get("working-directory"))
            or (
                isinstance(step.get("run"), str)
                and re.search(r"\bcd\s+(?:\./)?frontend(?:/|\b)", step["run"])
            )
            for step in steps
        )
        if in_frontend:
            yield from (step["run"] for step in steps if isinstance(step.get("run"), str))


def test_ci_has_frontend_npm_job(workflow: dict[str, Any]) -> None:
    commands = "\n".join(_frontend_commands(workflow))
    assert commands, (
        "ci.yml needs a frontend job (job/step working-directory or 'cd frontend')"
    )
    checks = (
        ("npm ci", r"\bnpm\s+ci\b"),
        ("npm test", r"\bnpm\s+(?:run\s+)?test\b"),
        ("npm run build", r"\bnpm\s+run\s+build\b"),
    )
    missing = [name for name, pattern in checks if not re.search(pattern, commands)]
    assert not missing, f"frontend CI job missing {missing}; commands:\n{commands}"


def _run_module(module: str, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", module, *args],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


def _command_failure(module: str, args: tuple[str, ...], result: subprocess.CompletedProcess[str]) -> str:
    command = " ".join([sys.executable, "-m", module, *args])
    return (
        f"command failed: {command}\nreturncode: {result.returncode}\n"
        f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    )


def test_ruff_check_passes_on_src_and_tests() -> None:
    result = _run_module("ruff", "check", "src", "tests")
    assert result.returncode == 0, _command_failure("ruff", ("check", "src", "tests"), result)


def test_mypy_passes_on_src_oh_bros() -> None:
    result = _run_module("mypy", "src/oh_bros")
    assert result.returncode == 0, _command_failure("mypy", ("src/oh_bros",), result)
