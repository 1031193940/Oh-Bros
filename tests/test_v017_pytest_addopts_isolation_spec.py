"""Regression tests for ambient PYTEST_ADDOPTS and PYTEST_PLUGINS isolation."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

import pytest
import test_m2_salvage_timeout_spec as salvage
import test_p1_d_v017_spec as p1d
from test_m2_salvage_timeout_spec import _isolated as _isolated, lab as lab, stub_worker as stub_worker

from oh_bros.contracts import AcceptanceCriterion, ProjectContract, VerificationCheckResult, VerificationConfig
from oh_bros.quality.baseline import effective_allowlist_env, run_trusted_check_command
from oh_bros.quality.selfcheck_portal import ReceiptSession, Step9Inputs, _manifest
from oh_bros.quality.verifier import VerificationSummary, verify_with_frozen_overlay
from oh_bros.workspace.hydrate import ENV_SELECTION_KEYS, build_isolated_env


def _ensure_python_on_path(monkeypatch: pytest.MonkeyPatch) -> None:
    py_dir = str(Path(sys.executable).resolve().parent)
    current = os.environ.get("PATH", "")
    parts = [p for p in current.split(os.pathsep) if p]
    if py_dir not in parts:
        monkeypatch.setenv("PATH", os.pathsep.join([py_dir, *parts]))


def test_env_selection_keys_include_pytest_runner_vars() -> None:
    assert "PYTEST_ADDOPTS" in ENV_SELECTION_KEYS
    assert "PYTEST_PLUGINS" in ENV_SELECTION_KEYS


@pytest.mark.parametrize(
    ("addopts_key", "plugins_key"),
    [
        ("PYTEST_ADDOPTS", "PYTEST_PLUGINS"),
        ("pytest_addopts", "pytest_plugins"),
        ("Pytest_Addopts", "Pytest_Plugins"),
    ],
)
def test_build_isolated_env_strips_pytest_vars_case_insensitively(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    addopts_key: str,
    plugins_key: str,
) -> None:
    work_dir = tmp_path / "work"
    work_dir.mkdir()

    # Case 1: explicit base_env with varied casing.
    base = {
        "PATH": os.environ.get("PATH", ""),
        "KEEP_ME": "1",
        addopts_key: "-o cache_dir=/outer_slot/.pytest_cache",
        plugins_key: "_oh_bros_cases_outer",
    }
    isolated_from_base = build_isolated_env(work_dir=work_dir, project_root=work_dir, base_env=base)
    assert isolated_from_base["KEEP_ME"] == "1"
    assert all(k.upper() not in {"PYTEST_ADDOPTS", "PYTEST_PLUGINS"} for k in isolated_from_base)

    # Case 2: ambient os.environ (base_env=None).
    monkeypatch.setenv("PYTEST_ADDOPTS", "-o cache_dir=/outer_slot/.pytest_cache")
    monkeypatch.setenv("PYTEST_PLUGINS", "_oh_bros_cases_outer")
    isolated_from_ambient = build_isolated_env(work_dir=work_dir, project_root=work_dir)
    assert all(k.upper() not in {"PYTEST_ADDOPTS", "PYTEST_PLUGINS"} for k in isolated_from_ambient)


def test_effective_allowlist_env_ignores_ambient_but_honors_dotenv_and_extra_env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path / "repo"
    project_root.mkdir()
    monkeypatch.setenv("PYTEST_ADDOPTS", "-o cache_dir=/outer_slot")
    monkeypatch.setenv("PYTEST_PLUGINS", "_oh_bros_cases_outer")

    allowlist = ["PYTEST_ADDOPTS", "PYTEST_PLUGINS"]
    # Without .env or extra_env, ambient values must NOT leak even when allowlisted.
    assert effective_allowlist_env(project_root, allowlist) == {}

    # Allowlisted .env values still apply.
    (project_root / ".env").write_text(
        "PYTEST_ADDOPTS=-v\nPYTEST_PLUGINS=dotenv_plugin\n",
        encoding="utf-8",
    )
    from_dotenv = effective_allowlist_env(project_root, allowlist)
    assert from_dotenv == {"PYTEST_ADDOPTS": "-v", "PYTEST_PLUGINS": "dotenv_plugin"}

    # Explicit extra_env overrides .env.
    overridden = effective_allowlist_env(
        project_root,
        allowlist,
        extra_env={"PYTEST_ADDOPTS": "-k smoke", "PYTEST_PLUGINS": "explicit_plugin"},
    )
    assert overridden == {"PYTEST_ADDOPTS": "-k smoke", "PYTEST_PLUGINS": "explicit_plugin"}


def test_receipt_session_reusable_ignores_ambient_pytest_env(
    lab: Any,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _ensure_python_on_path(monkeypatch)
    tree = tmp_path / "candidate"
    (tree / "tests").mkdir(parents=True)
    (tree / "tests" / "test_ok.py").write_text("def test_ok():\n    assert True\n", encoding="utf-8")

    cmd = "python -m pytest -q tests"
    ac = salvage._criterion(cid="unit", cmd=cmd, mode="must_pass")
    tid = salvage._salvage_write_task(lab, "receipt-ambient", acceptance_criteria=[ac])
    attempt, fence = lab.db.try_claim_attempt_fence(task_id=tid, pid=os.getpid())
    session = ReceiptSession(lab.db, salvage.RUN_ID, tid, attempt, fence, "spec-ambient")

    inputs = Step9Inputs(
        work_dir=tree,
        project_root=tree,
        checks=[ac],
        contract=ProjectContract(),
        freeze_dir=None,
        baseline_map={},
        extra_env={},
    )

    monkeypatch.setenv("PYTEST_ADDOPTS", "-o cache_dir=/outer_slot_a/.pytest_cache")
    monkeypatch.setenv("PYTEST_PLUGINS", "_oh_bros_cases_outer_a")

    env = inputs.environment()
    assert all(k.upper() not in {"PYTEST_ADDOPTS", "PYTEST_PLUGINS"} for k in env)

    tree_fp = _manifest(tree)[1]
    identity = session.identity(inputs, tree_fp)
    summary = VerificationSummary(
        all_passed=True,
        checks=[
            VerificationCheckResult(
                id="unit",
                cmd=cmd,
                exit_code=0,
                passed=True,
                mode="must_pass",
                kind="behavioral",
            )
        ],
    )
    session.record(1, identity, summary, lab.paths.runs_dir / "selfcheck-1.json")

    reused_same = session.reusable(inputs)
    assert reused_same is not None and reused_same.all_passed

    # Mutating or clearing ambient PYTEST_* between record and reuse must not invalidate the receipt.
    monkeypatch.setenv("PYTEST_ADDOPTS", "-o cache_dir=/outer_slot_b/.pytest_cache -p no:warnings")
    monkeypatch.setenv("PYTEST_PLUGINS", "_oh_bros_cases_outer_b")
    reused_changed = session.reusable(inputs)
    assert reused_changed is not None and reused_changed.all_passed

    monkeypatch.delenv("PYTEST_ADDOPTS", raising=False)
    monkeypatch.delenv("PYTEST_PLUGINS", raising=False)
    reused_cleared = session.reusable(inputs)
    assert reused_cleared is not None and reused_cleared.all_passed

    # Explicit extra_env still applies and invalidates reuse when it injects cache-dependent flags.
    explicit_inputs = inputs.model_copy(update={"extra_env": {"PYTEST_ADDOPTS": "-o cache_dir=/explicit"}})
    assert session.reusable(explicit_inputs) is None


@pytest.mark.parametrize("case", ["pure", "hydrated"])
def test_p1d_step8_then_step9_succeeds_under_ambient_pytest_env(
    lab: Any,
    stub_worker: Any,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    case: str,
) -> None:
    _ensure_python_on_path(monkeypatch)
    outer_cache = tmp_path / "outer_slot" / ".pytest_cache"
    monkeypatch.setenv("PYTEST_ADDOPTS", f"-o cache_dir={outer_cache.as_posix()}")
    monkeypatch.setenv("PYTEST_PLUGINS", "_oh_bros_cases_outer")
    p1d.test_step8_then_step9(lab, stub_worker, monkeypatch, case)


def test_run_trusted_check_command_isolates_ambient_and_applies_dotenv_and_extra_env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("PYTEST_ADDOPTS", "-o cache_dir=/outer_slot")
    monkeypatch.setenv("PYTEST_PLUGINS", "_oh_bros_cases_outer")

    probe_file = tmp_path / "trusted_probe.json"
    probe_cmd = (
        f'"{sys.executable}" -c "import json, os; from pathlib import Path; '
        "Path(os.environ['PROBE_FILE']).write_text(json.dumps("
        "{'addopts': os.environ.get('PYTEST_ADDOPTS'), 'plugins': os.environ.get('PYTEST_PLUGINS')}), "
        "encoding='utf-8')\""
    )

    # 1. Ambient only -> both stripped.
    probe_file.unlink(missing_ok=True)
    rc, out, failed = run_trusted_check_command(
        probe_cmd,
        cwd=repo,
        project_root=repo,
        env_allowlist=["PYTEST_ADDOPTS", "PYTEST_PLUGINS"],
        extra_env={"PROBE_FILE": str(probe_file)},
    )
    assert rc == 0 and not failed, out
    assert json.loads(probe_file.read_text(encoding="utf-8")) == {"addopts": None, "plugins": None}

    # 2. Allowlisted .env applies without leaking ambient outer_slot.
    (repo / ".env").write_text(
        "PYTEST_ADDOPTS=-v\nPYTEST_PLUGINS=dotenv_plugin\n",
        encoding="utf-8",
    )
    probe_file.unlink(missing_ok=True)
    rc, out, failed = run_trusted_check_command(
        probe_cmd,
        cwd=repo,
        project_root=repo,
        env_allowlist=["PYTEST_ADDOPTS", "PYTEST_PLUGINS"],
        extra_env={"PROBE_FILE": str(probe_file)},
    )
    assert rc == 0 and not failed, out
    assert json.loads(probe_file.read_text(encoding="utf-8")) == {
        "addopts": "-v",
        "plugins": "dotenv_plugin",
    }

    # 3. Explicit extra_env overrides .env and never leaks ambient outer_slot.
    probe_file.unlink(missing_ok=True)
    rc, out, failed = run_trusted_check_command(
        probe_cmd,
        cwd=repo,
        project_root=repo,
        env_allowlist=["PYTEST_ADDOPTS", "PYTEST_PLUGINS"],
        extra_env={
            "PROBE_FILE": str(probe_file),
            "PYTEST_ADDOPTS": "-s",
            "PYTEST_PLUGINS": "explicit_plugin",
        },
    )
    assert rc == 0 and not failed, out
    assert json.loads(probe_file.read_text(encoding="utf-8")) == {
        "addopts": "-s",
        "plugins": "explicit_plugin",
    }


@pytest.mark.parametrize("parallel_mode", [False, True], ids=["single_check", "parallel_scheduler_sharing"])
def test_verify_with_frozen_overlay_isolates_ambient_and_applies_dotenv_and_extra_env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    parallel_mode: bool,
) -> None:
    _ensure_python_on_path(monkeypatch)
    repo = tmp_path / "repo"
    (repo / "tests").mkdir(parents=True)
    probe_dir = tmp_path / "probes"
    probe_dir.mkdir()

    (repo / "dotenv_probe_plugin.py").write_text(
        "import os\nos.environ['DOTENV_PLUGIN_LOADED'] = '1'\n",
        encoding="utf-8",
    )
    (repo / "extra_probe_plugin.py").write_text(
        "import os\nos.environ['EXTRA_PLUGIN_LOADED'] = '1'\n",
        encoding="utf-8",
    )
    test_body = (
        "import json, os\n"
        "from pathlib import Path\n"
        "def test_probe():\n"
        "    out = Path(os.environ['PROBE_DIR']) / (Path(__file__).stem + '.json')\n"
        "    payload = {\n"
        "        'addopts': os.environ.get('PYTEST_ADDOPTS', ''),\n"
        "        'plugins': os.environ.get('PYTEST_PLUGINS', ''),\n"
        "        'dotenv_loaded': os.environ.get('DOTENV_PLUGIN_LOADED', ''),\n"
        "        'extra_loaded': os.environ.get('EXTRA_PLUGIN_LOADED', ''),\n"
        "    }\n"
        "    out.write_text(json.dumps(payload), encoding='utf-8')\n"
        "    assert 'outer_slot' not in payload['addopts']\n"
        "    assert '_oh_bros_cases_outer' not in payload['plugins']\n"
    )
    (repo / "tests" / "test_a.py").write_text(test_body, encoding="utf-8")
    (repo / "tests" / "test_b.py").write_text(test_body, encoding="utf-8")

    monkeypatch.setenv("PYTEST_ADDOPTS", "-o cache_dir=/outer_slot/.pytest_cache")
    monkeypatch.setenv("PYTEST_PLUGINS", "_oh_bros_cases_outer")

    checks = [
        AcceptanceCriterion(id="a", text="a", check="python -m pytest -q tests/test_a.py", mode="must_pass"),
    ]
    if parallel_mode:
        checks.append(
            AcceptanceCriterion(id="b", text="b", check="python -m pytest -q tests/test_b.py", mode="must_pass")
        )

    contract = ProjectContract(
        verification=VerificationConfig(env_allowlist=["PYTEST_ADDOPTS", "PYTEST_PLUGINS"]),
    )
    overlay_kwargs: dict[str, Any] = (
        {"sharing_enabled": True, "resource_scheduler_enabled": True, "max_parallel_checks": 2}
        if parallel_mode
        else {"sharing_enabled": False, "resource_scheduler_enabled": False, "max_parallel_checks": 1}
    )

    probe_names = ("test_a", "test_b") if parallel_mode else ("test_a",)

    def _clear_probes() -> None:
        for name in probe_names:
            (probe_dir / f"{name}.json").unlink(missing_ok=True)

    # Phase 1: allowlisted .env PYTEST_ADDOPTS applies (and parallel mode keeps 2 workers + inner slot cache_dir).
    _clear_probes()
    (repo / ".env").write_text("PYTEST_ADDOPTS=-v\n", encoding="utf-8")
    summary = verify_with_frozen_overlay(
        work_dir=repo,
        project_root=repo,
        checks=checks,
        contract=contract,
        extra_env={"PROBE_DIR": str(probe_dir)},
        **overlay_kwargs,
    )
    assert summary.all_passed, [c.excerpt for c in summary.checks]
    if parallel_mode:
        assert summary.parallel_workers == 2
    for name in probe_names:
        data = json.loads((probe_dir / f"{name}.json").read_text(encoding="utf-8"))
        assert "-v" in data["addopts"].split()
        assert "outer_slot" not in data["addopts"]
        assert "_oh_bros_cases_outer" not in data["plugins"]
        if parallel_mode:
            assert "-o" in data["addopts"].split() and "cache_dir=" in data["addopts"]

    # Phase 2: allowlisted .env PYTEST_PLUGINS applies without leaking ambient _oh_bros_cases_outer.
    _clear_probes()
    (repo / ".env").write_text(
        "PYTEST_ADDOPTS=-v\nPYTEST_PLUGINS=dotenv_probe_plugin\n",
        encoding="utf-8",
    )
    summary = verify_with_frozen_overlay(
        work_dir=repo,
        project_root=repo,
        checks=checks,
        contract=contract,
        extra_env={"PROBE_DIR": str(probe_dir)},
        **overlay_kwargs,
    )
    assert summary.all_passed, [c.excerpt for c in summary.checks]
    for name in probe_names:
        data = json.loads((probe_dir / f"{name}.json").read_text(encoding="utf-8"))
        assert "-v" in data["addopts"].split()
        assert "dotenv_probe_plugin" in data["plugins"]
        assert data["dotenv_loaded"] == "1"
        assert data["extra_loaded"] == ""
        assert "outer_slot" not in data["addopts"]
        assert "_oh_bros_cases_outer" not in data["plugins"]

    # Phase 3: explicit extra_env overrides .env for both PYTEST_ADDOPTS and PYTEST_PLUGINS.
    _clear_probes()
    summary = verify_with_frozen_overlay(
        work_dir=repo,
        project_root=repo,
        checks=checks,
        contract=contract,
        extra_env={
            "PROBE_DIR": str(probe_dir),
            "PYTEST_ADDOPTS": "-s",
            "PYTEST_PLUGINS": "extra_probe_plugin",
        },
        **overlay_kwargs,
    )
    assert summary.all_passed, [c.excerpt for c in summary.checks]
    for name in probe_names:
        data = json.loads((probe_dir / f"{name}.json").read_text(encoding="utf-8"))
        assert "-s" in data["addopts"].split()
        assert "-v" not in data["addopts"].split()
        assert "extra_probe_plugin" in data["plugins"]
        assert data["extra_loaded"] == "1"
        assert data["dotenv_loaded"] == ""
        assert "outer_slot" not in data["addopts"]
        assert "_oh_bros_cases_outer" not in data["plugins"]
