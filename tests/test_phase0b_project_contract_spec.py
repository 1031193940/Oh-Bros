"""RED-baseline specs for Phase 0B: self-repo ``.oh-bros.yaml`` activation.

These specs fail against the pre-Phase-0B contract (no ``require_checks: all`` and no
Python ``path_gates``) and pass once the repository contract:

* sets ``verification.require_checks: all``;
* routes ``src/**/*.py`` through ``ruff check`` + ``mypy`` gates;
* routes ``tests/**/*.py`` through the ``ruff check`` gate only;
* skips every project gate for a ``READ_ONLY`` ``verify_review`` task while auto-attaching
  matching gates to a scoped ``WRITE`` task and integrating it cleanly.

The runner/verifier imports are real; only the worker process is mocked with
``_RecordedWorker`` so the spec stays hermetic and fast.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import yaml

from oh_bros import runner
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    AgentRecord,
    DecisionKind,
    RiskLevel,
    TaskBrief,
    TaskRole,
    TaskState,
)
from oh_bros.paths import resolve_paths
from oh_bros.quality.verifier import merge_effective_checks
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import integrator
from oh_bros.workspace.project_contract import PathGateSpec, load_project_contract
from oh_bros.workspace.scope_lock import normalize_pattern, scopes_overlap
from test_windows_sandbox_policy import _RecordedWorker, _agent

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACT_PATH = REPO_ROOT / ".oh-bros.yaml"
RUN = "r-phase0b-spec"
REPORT = "## Status\ndone\n## Summary\nphase-0b worker"
SRC_SCOPE = "src/oh_bros/sample.py"
TESTS_SCOPE = "tests/test_sample.py"
DOCS_SCOPE = "docs/readme.md"


def _gate_covers(gate: PathGateSpec, rel_path: str) -> bool:
    """True when the gate's path patterns authorize ``rel_path``."""
    return bool(gate.paths) and bool(scopes_overlap(gate.paths, [rel_path]))


def _check_commands(checks: list[AcceptanceCriterion]) -> list[str]:
    return [(check.check or "") for check in checks]


def _prepare_task(
    ledger: Ledger, project_root: Path, brief: TaskBrief, request_id: str, agent: AgentRecord,
) -> str:
    row, _created = ledger.prepare_task(
        run_id=RUN,
        request_id=request_id,
        project_root=str(project_root),
        brief=brief,
        agent_id=agent.agent_id,
        family=agent.family,
        model=None,
        effort=None,
    )
    return str(row["task_id"])


# ── 1. Repository contract is actually activated ────────────────────────────


def test_repo_contract_enables_require_all_and_python_path_gates() -> None:
    contract = load_project_contract(REPO_ROOT)
    verification = contract.verification

    assert verification.require_checks == "all", (
        f"{CONTRACT_PATH} must set verification.require_checks: all; "
        f"found {verification.require_checks!r}"
    )

    patterns = {normalize_pattern(pattern) for gate in verification.path_gates for pattern in gate.paths}
    missing = sorted({"src/**/*.py", "tests/**/*.py"} - patterns)
    assert not missing, (
        f"{CONTRACT_PATH} verification.path_gates missing Python patterns {missing}; found {sorted(patterns)}"
    )

    src_gates = [gate for gate in verification.path_gates if _gate_covers(gate, SRC_SCOPE)]
    tests_gates = [gate for gate in verification.path_gates if _gate_covers(gate, TESTS_SCOPE)]

    src_cmds = [gate.cmd for gate in src_gates]
    tests_cmds = [gate.cmd for gate in tests_gates]

    assert any("ruff check" in cmd for cmd in src_cmds), (
        f"src/**/*.py gates must run ruff check; found {src_cmds}"
    )
    assert any("mypy" in cmd and "src/oh_bros" in cmd for cmd in src_cmds), (
        f"src/**/*.py gates must run mypy src/oh_bros; found {src_cmds}"
    )
    assert any("ruff check" in cmd for cmd in tests_cmds), (
        f"tests/**/*.py gates must run ruff check; found {tests_cmds}"
    )
    assert not any("mypy" in cmd for cmd in tests_cmds), (
        f"tests/**/*.py gates must not run mypy; found {tests_cmds}"
    )


# ── 2. Effective-check merging honours the scope and the access mode ────────


def test_merge_effective_checks_attaches_only_matching_python_gates() -> None:
    contract = load_project_contract(REPO_ROOT)

    src_checks, _ = merge_effective_checks([], contract, scope_paths=[SRC_SCOPE])
    src_cmds = _check_commands(src_checks)
    assert any("ruff check" in cmd for cmd in src_cmds), (
        f"src scope must auto-attach the ruff gate; attached {src_cmds}"
    )
    assert any("mypy" in cmd for cmd in src_cmds), (
        f"src scope must auto-attach the mypy gate; attached {src_cmds}"
    )

    tests_checks, _ = merge_effective_checks([], contract, scope_paths=[TESTS_SCOPE])
    tests_cmds = _check_commands(tests_checks)
    assert any("ruff check" in cmd for cmd in tests_cmds), (
        f"tests scope must auto-attach the ruff gate; attached {tests_cmds}"
    )
    assert not any("mypy" in cmd for cmd in tests_cmds), (
        f"tests scope must not attach the mypy gate; attached {tests_cmds}"
    )

    docs_checks, _ = merge_effective_checks([], contract, scope_paths=[DOCS_SCOPE])
    docs_cmds = _check_commands(docs_checks)
    assert not any("ruff check" in cmd or "mypy" in cmd for cmd in docs_cmds), (
        f"a docs-only scope must not attach Python gates; attached {docs_cmds}"
    )

    brief = [AcceptanceCriterion(id="brief-only", text="task-owned check", check="brief-only")]
    readonly_checks, readonly_frozen = merge_effective_checks(
        brief,
        contract,
        scope_paths=[SRC_SCOPE],
        include_project_checks=False,
    )
    assert readonly_checks == brief, (
        f"READ_ONLY review must keep only task-owned checks; merged {_check_commands(readonly_checks)}"
    )
    assert readonly_frozen == [], f"READ_ONLY review must not freeze project paths; found {readonly_frozen}"


# ── 3. Live runner + integrator behaviour on a temp copy of the repo contract ─


def _temp_project_with_repo_contract(tmp_path: Path) -> Path:
    """Copy the repo contract, swap in a fast local check, and disable hydration."""
    raw = yaml.safe_load(CONTRACT_PATH.read_text(encoding="utf-8"))
    assert isinstance(raw, dict), f"{CONTRACT_PATH} must parse as a YAML mapping"

    project_root = tmp_path / "project"
    (project_root / "src").mkdir(parents=True)
    (project_root / "tests").mkdir()
    (project_root / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    (project_root / "tests" / "test_sample.py").write_text("def test_ok():\n    assert True\n", encoding="utf-8")
    (project_root / "pass_check.py").write_text("import sys\nsys.exit(0)\n", encoding="utf-8")

    hydration = raw.setdefault("hydration", {})
    assert isinstance(hydration, dict), "hydration must be a mapping"
    hydration["mode"] = "none"  # hermetic: no dependency install in the temp project

    pass_cmd = f'"{sys.executable}" -E -B pass_check.py'
    verification = raw.setdefault("verification", {})
    assert isinstance(verification, dict), "verification must be a mapping"
    for gate in verification.get("path_gates") or []:
        gate["cmd"] = pass_cmd
    for frozen in verification.get("frozen_checks") or []:
        frozen["cmd"] = pass_cmd

    (project_root / ".oh-bros.yaml").write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
    return project_root


def _worker() -> _RecordedWorker:
    return _RecordedWorker([
        {"type": "item.completed", "item": {"type": "agent_message", "text": REPORT}},
        {"type": "turn.completed"},
    ])


def test_read_only_review_skips_gates_while_write_attaches_and_integrates(
    tmp_path: Path, monkeypatch,
) -> None:
    project_root = _temp_project_with_repo_contract(tmp_path)
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    agent = _agent("codex")
    ledger.save_agent_record(agent)

    review_brief = TaskBrief(
        goal="Review the pending diff",
        role=TaskRole.VERIFY_REVIEW,
        access=AccessMode.READ_ONLY,
        risk=RiskLevel.LOW,
        write_scope=[],
    )
    review_id = _prepare_task(ledger, project_root, review_brief, "read-only-review", agent)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *args, **kwargs: _worker())
    review_result = runner.execute_task(review_id, paths=paths)

    assert review_result.state == TaskState.SUCCEEDED, review_result.observed.failure_detail
    assert review_result.observed.checks == [], (
        "READ_ONLY verify_review must skip every project path gate; "
        f"ran {[check.id for check in review_result.observed.checks]}"
    )

    write_brief = TaskBrief(
        goal="Update the sample app",
        role=TaskRole.IMPLEMENT,
        access=AccessMode.WRITE,
        risk=RiskLevel.LOW,
        write_scope=["src/app.py"],
    )
    write_id = _prepare_task(ledger, project_root, write_brief, "write-implement", agent)

    write_contract = load_project_contract(project_root)
    expected_checks, _ = merge_effective_checks([], write_contract, scope_paths=["src/app.py"])
    expected_ids = {check.id for check in expected_checks}
    assert expected_ids, (
        "Phase 0B contract must auto-attach at least one path gate for src/app.py; "
        f"found {[gate.id for gate in write_contract.verification.path_gates]}"
    )

    def spawn(argv, **kwargs):
        work = Path(kwargs["cwd"])
        (work / "src" / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
        return _worker()

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    write_result = runner.execute_task(write_id, paths=paths)

    assert write_result.state == TaskState.SUCCEEDED, write_result.observed.failure_detail
    observed_ids = {check.id for check in write_result.observed.checks}
    assert observed_ids == expected_ids, (
        f"WRITE task must auto-attach exactly the matching path gates; expected {sorted(expected_ids)}, "
        f"observed {sorted(observed_ids)}"
    )
    assert all(check.passed for check in write_result.observed.checks), [
        (check.id, check.exit_code, check.excerpt) for check in write_result.observed.checks
    ]

    write_row = ledger.get_task(write_id)
    assert write_row is not None
    ledger.record_decision(
        run_id=RUN,
        task_id=write_id,
        expected_revision=int(write_row["revision"]),
        decision=DecisionKind.ACCEPT,
    )

    outcome = integrator.integrate_accepted_tasks(RUN, ledger=ledger, paths=paths)
    assert outcome.merged_tasks == [write_id], outcome
    assert not outcome.conflicts, outcome.conflicts
    assert outcome.verification_passed, outcome.verification_detail

    proof_path = paths.runs_dir / RUN / "integration" / "proof.json"
    proof = json.loads(proof_path.read_text(encoding="utf-8"))
    assert proof["passed"] is True, proof
    assert {check.get("original_id") or check["id"] for check in proof["checks"]} == expected_ids, (
        f"integration must re-run the attached gates; proof checks {proof['checks']}"
    )
