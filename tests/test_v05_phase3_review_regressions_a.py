"""Codex Part A R1 blind-review regressions for the Phase 3 ratchet/verifier/integrator.

Every test here is deterministic and offline: no network, no wall-clock races (shared state is
coordinated with barriers/events), and no reliance on host memory of the defect.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path
from threading import Event
from unittest.mock import Mock

import pytest

import test_wave2b_integrator_mcp_spec as harness
from test_m2_integration_conflicts import git
from test_v05_phase2_risk_review_spec import diff, observed
from oh_bros.contracts import AcceptanceCriterion, AccessMode, RiskLevel, TaskBrief, TaskState
from oh_bros.paths import resolve_paths
from oh_bros.quality import verifier
from oh_bros.quality.baseline import effective_allowlist_env, run_trusted_check_command
from oh_bros.quality.verifier import (
    QUARANTINE_CORRUPT_SENTINEL,
    detect_force_full_triggers,
    evaluate_diff_ast_ratchet,
    load_quarantined_paths,
    record_shadow_comparison,
    run_typecheck_with_dmypy_fallback,
    select_affected_tests,
)
from oh_bros.routing.ratchet import evaluate_runtime_ratchet
from oh_bros.workspace import integrator
from oh_bros.workspace.hydrate import REDACTION_MARK
from oh_bros.workspace.project_contract import ProjectContract, load_project_contract

RUN = harness.RUN
PY = f'"{sys.executable}" -E -B'

# Register the integrator spec's `repo` fixture in this module (imported fixtures are not collected).
repo = harness.repo


def _write(root: Path, rel: str, text: str) -> None:
    target = root / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding="utf-8")


def _low_risk_task(
    repo: Path, key: str, *, checked: bool = False, agent: str = "native:self"
) -> dict[str, object]:
    harness.contract(repo, baseline_required=False, require_checks="none")
    acceptance_criteria = (
        [{"id": "probe-green", "text": "value is green", "check": f"{PY} probe.py green"}]
        if checked
        else []
    )
    return harness.ok(
        harness.prepare(
            repo,
            key,
            risk="low",
            agent=agent,
            write_scope=["value.txt"],
            acceptance_criteria=acceptance_criteria,
        )
    )


def _git_checked_task(repo: Path, key: str) -> dict[str, object]:
    harness.contract(
        repo,
        baseline_required=False,
        require_checks="all",
        frozen_checks=[{"id": "probe-green", "cmd": f"{PY} probe.py green"}],
    )
    return harness.ok(
        harness.prepare(
            repo,
            key,
            risk="low",
            agent="native:self",
            write_scope=["value.txt"],
            acceptance_criteria=[],
        )
    )


def _defer_accept(task: dict[str, object]) -> None:
    task_id = str(task["task_id"])
    revision = harness.db().get_task(task_id)["revision"]
    reply = json.loads(
        harness.mcp.oh_bros_decide(
            RUN, task_id, revision, "accept", defer_integration_verify=True
        )
    )
    assert reply["ok"] is True, reply


def _worker_tree(task: dict[str, object]) -> Path:
    return Path(str(harness.db().get_task(str(task["task_id"]))["worktree_path"]))


# ── ratchet.py: matched_triggers keeps every simultaneous rule ───────────────


def test_ast_ratchet_matched_triggers_keep_masked_a5_but_events_stay_backward_compatible():
    patch = diff("guard = None", "guard = threading.Lock()", "pkg/core.py") + diff(
        "def test_x():\n    assert x", "def test_x():\n    pass", "tests/test_x.py"
    )
    outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=patch)
    assert {"A2", "A5"} <= set(outcome.matched_triggers)
    # A5's floor (HIGH) was already reached by A2, so `events` intentionally records only A2.
    assert [event.trigger_id for event in outcome.events] == ["A2"]


def test_ast_ratchet_matched_triggers_keep_masked_a3():
    patch = diff("value = 0", "value = threading.Lock()", "pkg/core.py") + diff(
        "value = 0", "value = eval(text)", "pkg/core.py"
    )
    outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=patch)
    assert {"A2", "A3"} <= set(outcome.matched_triggers)
    assert [event.trigger_id for event in outcome.events] == ["A2"]


def test_runtime_ratchet_matched_triggers_keep_masked_rules():
    outcome = evaluate_runtime_ratchet(
        current_risk=RiskLevel.HIGH,
        observed=observed(
            scope_violations=["outside.txt"],
            newly_failed_cases=["tests/test_x.py::test_y"],
            head_moved=True,
            test_tampering_detected=True,
        ),
        brief=TaskBrief(goal="regression"),
    )
    assert {"T1", "T5", "T6", "T7"} <= set(outcome.matched_triggers)
    # T1 already raised HIGH -> CRITICAL, so the remaining events are suppressed.
    assert [event.trigger_id for event in outcome.events] == ["T1"]


# ── baseline.py + verifier.py: slot isolation wins over project `.env` ───────


def test_dotenv_env_cannot_override_per_slot_isolation(tmp_path):
    project, work, slot = tmp_path / "project", tmp_path / "work", tmp_path / "slot"
    for directory in (project, work, slot):
        directory.mkdir()
    (project / ".env").write_text(
        "COVERAGE_FILE=from-dotenv\nTEMP=from-dotenv-temp\n", encoding="utf-8"
    )
    expected_coverage = slot / ".coverage"
    _write(
        work,
        "probe.py",
        "import os\n"
        f"print(os.environ.get('COVERAGE_FILE', '') == {json.dumps(str(expected_coverage))})\n"
        f"print(os.environ.get('TEMP', '') == {json.dumps(str(slot))})\n",
    )
    slot_env = {"COVERAGE_FILE": str(expected_coverage), "TEMP": str(slot)}
    rc, output, _failed = run_trusted_check_command(
        f"{PY} probe.py",
        cwd=work,
        project_root=project,
        env_allowlist=["COVERAGE_FILE", "TEMP"],
        extra_env=slot_env,
    )
    assert rc == 0, output
    # Values are intentionally redacted from echoed output, so compare inside the child instead.
    assert output.splitlines() == ["True", "True"]
    effective = effective_allowlist_env(project, ["COVERAGE_FILE", "TEMP"], extra_env=slot_env)
    assert effective == slot_env


# ── verifier.py: quarantine durability, corruption and case/path handling ────


_QUARANTINE_CHILD = """
import sys, time
from pathlib import Path
from oh_bros.quality.verifier import record_shadow_comparison
store, go, ready, path = map(Path, sys.argv[1:5])
ready.write_text("1", encoding="utf-8")
deadline = time.time() + 30
while not go.exists():
    if time.time() > deadline:
        raise SystemExit(2)
    time.sleep(0.01)
record_shadow_comparison(
    changed_files=[path.as_posix()],
    affected_failed=[],
    full_failed=["tests/test_x.py::test_miss"],
    quarantine_store=store,
)
"""


def test_concurrent_quarantine_updates_preserve_both_paths(tmp_path):
    root = Path(__file__).resolve().parents[1]
    store, go = tmp_path / "quarantine.json", tmp_path / "go.flag"
    readies = [tmp_path / f"ready-{name}.flag" for name in ("alpha", "beta")]
    procs = [
        subprocess.Popen(
            [sys.executable, "-c", _QUARANTINE_CHILD, str(store), str(go), str(ready), path],
            cwd=root,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for ready, path in zip(readies, ("alpha.py", "beta.py"), strict=True)
    ]
    try:
        deadline = time.monotonic() + 30
        while not all(ready.exists() for ready in readies):
            assert all(proc.poll() is None for proc in procs), [
                proc.communicate() for proc in procs
            ]
            assert time.monotonic() < deadline, "quarantine child processes did not become ready"
            time.sleep(0.01)
        go.write_text("1", encoding="utf-8")
        results = [proc.communicate(timeout=60) for proc in procs]
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.kill()
                proc.communicate()
    assert [proc.returncode for proc in procs] == [0, 0], results
    # Two real OS processes performed read-merge-write; the cross-process lock must keep both paths.
    assert set(load_quarantined_paths(store)) == {"alpha.py", "beta.py"}


def test_corrupt_quarantine_forces_full_suite_and_is_backed_up(tmp_path):
    store = tmp_path / "quarantine.json"
    store.write_text("{not json", encoding="utf-8")
    loaded = load_quarantined_paths(store)
    assert QUARANTINE_CORRUPT_SENTINEL in loaded
    assert "quarantine_corrupt" in detect_force_full_triggers(
        changed_files=["pkg/core.py"], quarantined_paths=loaded
    )
    plan = select_affected_tests(
        project_root=tmp_path, changed_files=["pkg/core.py"], quarantined_paths=loaded
    )
    assert plan.mode == "full" and "quarantine_corrupt" in plan.force_full_reasons

    result = record_shadow_comparison(
        changed_files=["new.py"],
        affected_failed=[],
        full_failed=["tests/test_x.py::test_miss"],
        quarantine_store=store,
    )
    assert result.quarantine_corrupt is True
    backup = Path(result.quarantine_backup)
    assert backup.is_file() and backup.read_text(encoding="utf-8") == "{not json"
    saved = load_quarantined_paths(store)
    # The sentinel is retained: affected-only mode stays untrusted until an operator repairs state.
    assert "new.py" in saved and QUARANTINE_CORRUPT_SENTINEL in saved


def test_a2_plus_a5_diff_forces_full_suite():
    patch = diff("guard = None", "guard = threading.Lock()", "pkg/core.py") + diff(
        "def test_x():\n    assert x", "def test_x():\n    pass", "tests/test_x.py"
    )
    reasons = detect_force_full_triggers(
        changed_files=["pkg/core.py", "tests/test_x.py"], diff_text=patch
    )
    assert "ast_trigger:A5" in reasons


def test_src_layout_module_is_indexed_under_both_import_names(tmp_path):
    _write(tmp_path, "src/pkg/__init__.py", "VALUE = 1\n")
    _write(tmp_path, "src/pkg/core.py", "VALUE = 2\n")
    _write(tmp_path, "tests/test_core.py", "import pkg.core\n")
    _write(tmp_path, "tests/test_pkg.py", "import pkg\n")

    core = select_affected_tests(project_root=tmp_path, changed_files=["src/pkg/core.py"])
    assert core.mode == "affected" and "tests/test_core.py" in core.selected_tests

    package = select_affected_tests(project_root=tmp_path, changed_files=["src/pkg/__init__.py"])
    assert package.mode == "affected" and "tests/test_pkg.py" in package.selected_tests


def test_deleted_or_renamed_module_forces_full_suite(tmp_path):
    _write(tmp_path, "pkg/kept.py", "VALUE = 1\n")
    _write(tmp_path, "tests/test_other.py", "")
    plan = select_affected_tests(
        project_root=tmp_path, changed_files=["pkg/removed.py", "tests/test_other.py"]
    )
    assert plan.mode == "full"
    assert "deleted_or_renamed_module" in plan.force_full_reasons


def test_dotdot_normalization_and_casefold_quarantine_matching(tmp_path):
    reasons = detect_force_full_triggers(changed_files=["a/../assets/logo.png"])
    assert "force_full_path:assets/logo.png" in reasons
    reasons = detect_force_full_triggers(
        changed_files=["a/../pkg/core.py"], quarantined_paths=["pkg/core.py"]
    )
    assert "quarantined_path:pkg/core.py" in reasons
    if os.name == "nt":
        reasons = detect_force_full_triggers(
            changed_files=["Pkg/Core.py"], quarantined_paths=["pkg/core.py"]
        )
        assert "quarantined_path:Pkg/Core.py" in reasons


def test_unrestored_artifacts_force_verification_failure(tmp_path, monkeypatch):
    work = tmp_path / "work"
    work.mkdir()
    _write(work, "probe.py", "print('ok')\n")
    _write(work, ".oh-bros.yaml", json.dumps({"verification": {}}))
    contract = load_project_contract(work)
    monkeypatch.setattr(verifier, "restore_tree_state", lambda state: ([], ["artifact.txt"]))
    check = AcceptanceCriterion(id="probe", text="probe", check=f"{PY} probe.py")

    summary = verifier.verify_with_frozen_overlay(
        work_dir=work, project_root=work, checks=[check], contract=contract
    )
    assert summary.unrestored_artifacts == ["artifact.txt"]
    assert summary.all_passed is False
    assert any("unrestorable" in note for note in summary.diagnostics)


def test_deleted_and_symlinked_test_files_never_constrain_selection(tmp_path, monkeypatch):
    _write(tmp_path, "pkg/base.py", "VALUE = 1\n")
    _write(tmp_path, "tests/test_real.py", "import pkg.base\n")
    _write(tmp_path, "tests/test_link.py", "")
    real_is_link = verifier.is_reparse_or_symlink

    def fake_is_link(path: Path) -> bool:
        return Path(path).name == "test_link.py" or real_is_link(path)

    monkeypatch.setattr(verifier, "is_reparse_or_symlink", fake_is_link)
    plan = select_affected_tests(
        project_root=tmp_path,
        changed_files=["pkg/base.py"],
        coverage_context_map={
            "pkg/base.py": [
                "tests/test_real.py",
                "tests/test_deleted.py",
                "tests/test_link.py",
            ]
        },
    )
    assert plan.mode == "affected"
    assert plan.selected_tests == ["tests/test_real.py"]
    assert plan.coverage_hits == ["tests/test_real.py"]

    empty = tmp_path / "empty"
    _write(empty, "pkg/base.py", "VALUE = 1\n")
    fallback = select_affected_tests(
        project_root=empty,
        changed_files=["pkg/base.py"],
        coverage_context_map={
            "pkg/base.py": ["tests/test_deleted.py", "tests/test_link.py"]
        },
    )
    assert fallback.mode == "full"
    assert fallback.force_full_reasons == ["no_affected_tests_mapped"]


def test_dmypy_timeout_and_negative_returncode_fall_back(tmp_path):
    args = dict(
        targets=["pkg/a.py"],
        cwd=tmp_path,
        cache_dir=tmp_path / "cache",
        status_file=tmp_path / "status.json",
    )

    def timed_out(_cmd: list[str]) -> tuple[int, str]:
        raise subprocess.TimeoutExpired("dmypy", 1)

    fallback = Mock(return_value=(1, "mypy error"))
    assert run_typecheck_with_dmypy_fallback(
        **args, dmypy_runner=timed_out, mypy_runner=fallback
    ) == (1, "mypy error", False)
    assert fallback.called

    fallback = Mock(return_value=(1, "mypy error"))
    assert run_typecheck_with_dmypy_fallback(
        **args, dmypy_runner=lambda _cmd: (-9, ""), mypy_runner=fallback
    ) == (1, "mypy error", False)
    assert fallback.called


# ── integrator.py: proof ordering, deferral, Git/non-Git validation, hooks ──


def test_parallel_hook_exception_leaves_no_passing_proof(repo):
    task = _low_risk_task(repo, "hook-failure")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    def hook(_tree: Path, _state_id: str, _digest: str) -> None:
        raise RuntimeError("hook boom")

    with pytest.raises(RuntimeError, match="hook boom"):
        integrator.integrate_batch(RUN, ledger=harness.db(), parallel_hook=hook)

    ledger = harness.db()
    assert not any(row["passed"] for row in ledger.list_integration_verifications(RUN))
    assert not (harness.area() / "proof.json").exists()
    denied = integrator.apply_run_to_main(RUN, ledger=ledger, mode="apply")
    assert denied["ok"] is False


def test_defer_invalidates_earlier_passing_proof_until_fresh_batch(repo):
    task = _low_risk_task(repo, "defer-invalidate", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    accepted = harness.accept(task_id)
    assert accepted["integration"]["verification_passed"] is True

    ledger = harness.db()
    run_dir = resolve_paths().runs_dir / RUN
    marker = run_dir / "integration" / ".oh-bros-verify-deferred.json"
    assert not marker.exists()

    pending = integrator.integrate_accepted_tasks(RUN, ledger=ledger, defer_verification=True)
    assert pending.verification_deferred is True and marker.is_file()
    gate = integrator._evaluate_release_gate(ledger.get_run(RUN), run_dir, ledger)
    assert gate["verification_deferred"] is True and gate["proof_ok"] is False
    denied = integrator.apply_run_to_main(RUN, ledger=ledger, mode="apply")
    assert denied["ok"] is False and denied["error"] == "release_gate_blocked"

    result = integrator.integrate_batch(RUN, ledger=ledger)
    assert result.verification_passed is True and not marker.exists()
    assert result.verification_runs_count == 1
    gate = integrator._evaluate_release_gate(ledger.get_run(RUN), run_dir, ledger)
    assert gate["verification_deferred"] is False and gate["proof_ok"] is True


def test_git_batch_validates_worktree_and_head_ancestry_without_new_merges(repo):
    harness.init_git(repo)
    task = _low_risk_task(repo, "git-ancestry")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    accepted = harness.accept(task_id)
    assert accepted["integration"]["verification_passed"] is True

    ledger = harness.db()
    run = ledger.get_run(RUN)
    base = run["base_commit"]
    worktree = Path(run["integration_worktree"])
    assert worktree.resolve() != repo.resolve()
    git(worktree, "reset", "--hard", base)
    with pytest.raises(ValueError, match="lost merged commit"):
        integrator.integrate_batch(RUN, ledger=ledger)

    ledger.set_run_integration_info(RUN, worktree=str(repo))
    with pytest.raises(ValueError, match="isolated worktree"):
        integrator.integrate_batch(RUN, ledger=ledger)


def test_non_git_unlisted_file_drift_invalidates_proof(repo):
    _write(repo, "dep.txt", "stable\n")
    task = _low_risk_task(repo, "non-git-drift")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    accepted = harness.accept(task_id)
    assert accepted["integration"]["verification_passed"] is True

    ledger = harness.db()
    run_dir = resolve_paths().runs_dir / RUN
    snapshot = Path(ledger.get_run(RUN)["integration_worktree"])
    manifest = json.loads((run_dir / "integration" / "manifest.json").read_text(encoding="utf-8"))
    assert "dep.txt" not in manifest["files"] and "value.txt" in manifest["files"]

    before = integrator._integration_state_id(run_dir, snapshot, git=False)
    (snapshot / "dep.txt").write_text("drifted\n", encoding="utf-8")
    after = integrator._integration_state_id(run_dir, snapshot, git=False)
    assert after != before

    result = integrator.integrate_batch(RUN, ledger=ledger)
    assert result.verification_passed is False
    assert "drift" in result.verification_detail.lower()
    state, digest = harness.binding()
    row = ledger.get_integration_verification(
        RUN, integration_state_id=state, spec_digest=digest
    )
    assert row is not None and bool(row["passed"]) is False
    assert integrator.apply_run_to_main(RUN, ledger=ledger, mode="apply")["ok"] is False


def test_stuck_hook_join_is_bounded_when_verification_raises(repo, monkeypatch):
    task = _low_risk_task(repo, "bounded-hook")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    release = Event()
    monkeypatch.setenv("OH_BROS_INTEGRATION_HOOK_TIMEOUT_S", "0.2")

    def hook(_tree: Path, _state_id: str, _digest: str) -> None:
        release.wait(timeout=30)

    def boom(**_kwargs: object) -> None:
        raise RuntimeError("verify boom")

    monkeypatch.setattr(integrator, "hydrate_workspace", boom)
    started = time.monotonic()
    try:
        with pytest.raises(RuntimeError, match="verify boom"):
            integrator.integrate_batch(RUN, ledger=harness.db(), parallel_hook=hook)
        elapsed = time.monotonic() - started
    finally:
        release.set()
    assert elapsed < 5.0
    assert not any(
        row["passed"] for row in harness.db().list_integration_verifications(RUN)
    )


# ── R2 ratchet.py: indented public methods are an A1 API-surface change ──────


def test_a1_indented_public_method_addition_and_removal_trigger():
    added = diff(
        "class Box:\n    def keep(self):\n        return 1",
        "class Box:\n    def keep(self):\n        return 1\n\n    def label(self):\n        return 2",
        "pkg/core.py",
    )
    outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=added)
    assert "A1" in outcome.matched_triggers
    assert RiskLevel(outcome.risk_after) != RiskLevel.LOW

    removed = diff(
        "class Box:\n    def keep(self):\n        return 1\n\n    def label(self):\n        return 2",
        "class Box:\n    def keep(self):\n        return 1",
        "pkg/core.py",
    )
    outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=removed)
    assert "A1" in outcome.matched_triggers

    async_added = diff(
        "class Box:\n    def keep(self):\n        return 1",
        "class Box:\n    def keep(self):\n        return 1\n\n    async def label(self):\n        return 2",
        "pkg/core.py",
    )
    outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=async_added)
    assert "A1" in outcome.matched_triggers

    dunder_added = diff(
        "class Box:\n    def keep(self):\n        return 1",
        "class Box:\n    def keep(self):\n        return 1\n\n    def __init__(self):\n        self.value = 1",
        "pkg/core.py",
    )
    outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=dunder_added)
    assert "A1" in outcome.matched_triggers

    private_added = diff(
        "class Box:\n    def keep(self):\n        return 1",
        "class Box:\n    def keep(self):\n        return 1\n\n    def _label(self):\n        return 2",
        "pkg/core.py",
    )
    outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=private_added)
    assert "A1" not in outcome.matched_triggers

    test_added = diff(
        "class TestBox:\n    def test_keep(self):\n        assert 1",
        "class TestBox:\n    def test_keep(self):\n        assert 1\n\n    def test_label(self):\n        assert 2",
        "tests/test_core.py",
    )
    outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=test_added)
    assert "A1" not in outcome.matched_triggers


# ── R2 baseline.py: Windows env override + overridden secret redaction ───────


def test_redacts_overridden_allowlisted_values(tmp_path):
    project, work = tmp_path / "project", tmp_path / "work"
    project.mkdir()
    work.mkdir()
    (project / ".env").write_text("API_TOKEN=dotenv-secret-value\n", encoding="utf-8")
    _write(work, "probe.py", "import os\nprint(os.environ.get('API_TOKEN', ''))\n")
    rc, output, _failed = run_trusted_check_command(
        f"{PY} probe.py",
        cwd=work,
        project_root=project,
        env_allowlist=["API_TOKEN"],
        extra_env={"API_TOKEN": "slot-override-secret"},
    )
    assert rc == 0, output
    assert "slot-override-secret" not in output
    assert REDACTION_MARK in output


@pytest.mark.skipif(os.name != "nt", reason="Windows env names are case-insensitive")
def test_windows_case_insensitive_env_override_wins_over_dotenv(tmp_path):
    project, work, slot = tmp_path / "project", tmp_path / "work", tmp_path / "slot"
    for directory in (project, work, slot):
        directory.mkdir()
    (project / ".env").write_text("coverage_file=from-dotenv\n", encoding="utf-8")
    expected = slot / ".coverage"
    _write(
        work,
        "probe.py",
        "import os\n"
        f"print(os.environ.get('coverage_file') == {json.dumps(str(expected))})\n"
        f"print(os.environ.get('COVERAGE_FILE') == {json.dumps(str(expected))})\n",
    )
    slot_env = {"COVERAGE_FILE": str(expected)}
    rc, output, _failed = run_trusted_check_command(
        f"{PY} probe.py",
        cwd=work,
        project_root=project,
        env_allowlist=["coverage_file"],
        extra_env=slot_env,
    )
    assert rc == 0, output
    assert output.splitlines() == ["True", "True"]
    assert effective_allowlist_env(project, ["coverage_file"], extra_env=slot_env) == slot_env


# ── R2 verifier.py: strict quarantine schema, recovery, imports, manifest ───


@pytest.mark.parametrize(
    "payload",
    ["{}", "[]", "[null]", '{"paths": null}', '{"paths": ["ok.py", null]}', '{"paths": [1]}'],
)
def test_corrupt_quarantine_schema_fails_closed(tmp_path, payload):
    store = tmp_path / "quarantine.json"
    store.write_text(payload, encoding="utf-8")
    assert load_quarantined_paths(store) == [QUARANTINE_CORRUPT_SENTINEL]


def test_corrupt_quarantine_recovery_is_atomic_and_leaves_valid_store(tmp_path):
    store = tmp_path / "quarantine.json"
    original = '{"paths": [null]}'
    store.write_text(original, encoding="utf-8")
    result = record_shadow_comparison(
        changed_files=["new.py"],
        affected_failed=[],
        full_failed=["tests/test_x.py::test_miss"],
        quarantine_store=store,
    )
    assert result.quarantine_corrupt is True
    backup = Path(result.quarantine_backup)
    assert backup.read_text(encoding="utf-8") == original
    saved = json.loads(store.read_text(encoding="utf-8"))
    assert saved["corrupt"] is True
    assert "new.py" in saved["paths"] and QUARANTINE_CORRUPT_SENTINEL in saved["paths"]
    assert store.is_file()


def test_dotted_import_selects_parent_package_init_files(tmp_path):
    _write(tmp_path, "pkg/__init__.py", "")
    _write(tmp_path, "pkg/sub/__init__.py", "")
    _write(tmp_path, "pkg/sub/mod.py", "VALUE = 1\n")
    _write(tmp_path, "tests/test_imports.py", "import pkg.sub\n")
    _write(tmp_path, "tests/test_from_imports.py", "from pkg.sub import mod\n")
    for changed in ("pkg/__init__.py", "pkg/sub/__init__.py"):
        plan = select_affected_tests(project_root=tmp_path, changed_files=[changed])
        assert plan.mode == "affected"
        assert {"tests/test_imports.py", "tests/test_from_imports.py"} <= set(plan.selected_tests)


def test_case_insensitive_import_graph_and_coverage_map_merge(tmp_path, monkeypatch):
    monkeypatch.setattr(verifier, "_IS_WINDOWS", True)
    _write(tmp_path, "src/pkg/__init__.py", "")
    _write(tmp_path, "src/pkg/core.py", "VALUE = 1\n")
    _write(tmp_path, "tests/Test_Core.py", "import pkg.core\n")
    plan = select_affected_tests(project_root=tmp_path, changed_files=["SRC/Pkg/Core.py"])
    assert plan.mode == "affected" and "tests/Test_Core.py" in plan.selected_tests

    _write(tmp_path, "pkg/core.py", "VALUE = 2\n")
    _write(tmp_path, "tests/test_a.py", "")
    _write(tmp_path, "tests/test_b.py", "")
    plan = select_affected_tests(
        project_root=tmp_path,
        changed_files=["pkg/core.py"],
        coverage_context_map={
            "Pkg/Core.py": ["tests/test_a.py"],
            "pkg/core.py": ["tests/test_b.py"],
        },
    )
    assert plan.mode == "affected"
    assert {"tests/test_a.py", "tests/test_b.py"} <= set(plan.coverage_hits)


@pytest.mark.parametrize("payload", [None, "{not json", "{}", '{"files": []}'])
def test_explicit_frozen_dir_with_corrupt_or_missing_manifest_fails_closed(tmp_path, payload):
    work = tmp_path / "work"
    work.mkdir()
    _write(work, "probe.py", "print('ok')\n")
    freeze = tmp_path / "freeze"
    freeze.mkdir()
    if payload is not None:
        (freeze / "manifest.json").write_text(payload, encoding="utf-8")
    check = AcceptanceCriterion(id="probe", text="probe", check=f"{PY} probe.py")
    summary = verifier.verify_with_frozen_overlay(
        work_dir=work,
        project_root=work,
        checks=[check],
        contract=ProjectContract(),
        freeze_dir=freeze,
    )
    assert summary.all_passed is False
    assert "Corrupt or unreadable frozen manifest" in summary.diagnostics
    assert not any(result.passed for result in summary.checks)


def test_dmypy_abnormal_positive_returncode_falls_back(tmp_path):
    args = dict(
        targets=["pkg/a.py"],
        cwd=tmp_path,
        cache_dir=tmp_path / "cache",
        status_file=tmp_path / "status.json",
    )
    fallback = Mock(return_value=(1, "mypy error"))
    assert run_typecheck_with_dmypy_fallback(
        **args, dmypy_runner=lambda _cmd: (3, "daemon is confused"), mypy_runner=fallback
    ) == (1, "mypy error", False)
    assert fallback.called


# ── R2 integrator.py: isolation, checkless batches, dirty trees, stale proof ─


def test_batch_with_write_tasks_and_no_checks_fails_closed(repo):
    task = _low_risk_task(repo, "empty-checks")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    result = integrator.integrate_batch(RUN, ledger=ledger)
    assert result.verification_passed is False
    assert result.verification_detail == "No executable verification checks configured for batch verification"
    assert result.verification_runs_count == 0
    assert not any(row["passed"] for row in ledger.list_integration_verifications(RUN))
    assert integrator.apply_run_to_main(RUN, ledger=ledger, mode="apply")["ok"] is False


def test_non_git_batch_rejects_unsafe_integration_worktree(repo, tmp_path, monkeypatch):
    task = _low_risk_task(repo, "unsafe-worktree")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    assert harness.accept(task_id)["integration"]["verification_passed"] is True

    ledger = harness.db()
    outside = tmp_path / "outside-integration"
    outside.mkdir()
    calls: list[dict[str, object]] = []

    def boom(**kwargs: object) -> None:
        calls.append(kwargs)
        raise AssertionError("hydration must not run for an unsafe integration worktree")

    monkeypatch.setattr(integrator, "hydrate_workspace", boom)
    for target, fragment in ((repo, "not isolated"), (outside, "outside the isolated")):
        ledger.set_run_integration_info(RUN, worktree=str(target))
        result = integrator.integrate_batch(RUN, ledger=ledger)
        assert result.verification_passed is False
        assert fragment in result.verification_detail
    assert calls == []


def test_reverification_removes_stale_green_proof_before_checks(repo, monkeypatch):
    task = _low_risk_task(repo, "stale-proof", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    assert harness.accept(task_id)["integration"]["verification_passed"] is True
    proof = harness.area() / "proof.json"
    marker = resolve_paths().runs_dir / RUN / "integration" / ".oh-bros-verify-deferred.json"
    assert proof.is_file()

    def crash(**_kwargs: object) -> None:
        raise RuntimeError("mid-verification crash")

    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", crash)
    with pytest.raises(RuntimeError, match="mid-verification crash"):
        integrator.integrate_batch(RUN, ledger=harness.db())
    assert not proof.exists()
    assert marker.is_file()
    assert integrator.apply_run_to_main(RUN, ledger=harness.db(), mode="apply")["ok"] is False


def test_git_batch_rejects_untracked_and_dirty_integration_worktree(repo):
    harness.init_git(repo)
    task = _git_checked_task(repo, "git-dirty-tree")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    worktree = Path(str(ledger.get_run(RUN)["integration_worktree"]))
    (worktree / "unexpected.txt").write_text("unverified\n", encoding="utf-8")
    result = integrator.integrate_batch(RUN, ledger=ledger)
    assert result.verification_passed is False
    assert "untracked" in result.verification_detail.lower() or "dirty" in result.verification_detail.lower()

    (worktree / "unexpected.txt").unlink()
    (worktree / "value.txt").write_text("tampered\n", encoding="utf-8")
    result = integrator.integrate_batch(RUN, ledger=ledger)
    assert result.verification_passed is False
    assert "tracked" in result.verification_detail.lower() or "dirty" in result.verification_detail.lower()


def test_git_batch_rejects_unlogged_commit_above_recorded_head(repo):
    harness.init_git(repo)
    task = _git_checked_task(repo, "git-unlogged-commit")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    worktree = Path(str(ledger.get_run(RUN)["integration_worktree"]))
    (worktree / "rogue.txt").write_text("rogue\n", encoding="utf-8")
    git(worktree, "add", "rogue.txt")
    git(worktree, "commit", "-m", "unlogged")
    with pytest.raises(ValueError, match="last recorded integration commit"):
        integrator.integrate_batch(RUN, ledger=ledger)


def test_missing_baseline_snapshot_fails_closed(repo):
    task = _low_risk_task(repo, "missing-baseline")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    assert harness.accept(task_id)["integration"]["verification_passed"] is True

    run_dir = resolve_paths().runs_dir / RUN
    shutil.rmtree(run_dir / "baseline_snapshot")
    result = integrator.integrate_batch(RUN, ledger=harness.db())
    assert result.verification_passed is False
    assert "baseline" in result.verification_detail.lower()


def test_non_git_apply_blocks_unlisted_dependency_drift(repo, monkeypatch):
    from oh_bros.runner import execute_task

    _write(repo, "dep.txt", "stable\n")
    task = _low_risk_task(repo, "apply-unlisted-drift", agent="writer")
    task_id = str(task["task_id"])
    assert execute_task(task_id).state.value == "succeeded"
    assert harness.accept(task_id)["integration"]["verification_passed"] is True

    # Exercise the apply-time drift check independently of the release gate (which needs a review
    # for this checkless low-risk task).
    monkeypatch.setattr(
        integrator,
        "_evaluate_release_gate",
        lambda *_args, **_kwargs: {
            "active_failures": [],
            "strict": False,
            "proof_ok": True,
            "proof_passed": True,
            "risk_effective_final": "low",
            "delivered_review_families": [],
            "author_families": [],
            "review_verdicts": [],
            "review_task_id": None,
            "review_pending": None,
            "review_ok": True,
            "state_id": "test-state",
            "spec_digest": "test-digest",
        },
    )
    (repo / "dep.txt").write_text("drifted\n", encoding="utf-8")
    result = integrator.apply_run_to_main(RUN, ledger=harness.db(), mode="apply")
    assert result["ok"] is False
    assert "unlisted dependency drift" in result["error"].lower()
    assert (repo / "value.txt").read_bytes() == b"red\n"


def test_hook_join_timeout_rejects_non_finite_values(monkeypatch):
    for raw in ("inf", "-inf", "nan", "0", "-5"):
        monkeypatch.setenv("OH_BROS_INTEGRATION_HOOK_TIMEOUT_S", raw)
        assert integrator._hook_join_timeout() == integrator._HOOK_JOIN_TIMEOUT_S
    monkeypatch.setenv("OH_BROS_INTEGRATION_HOOK_TIMEOUT_S", "2.5")
    assert integrator._hook_join_timeout() == 2.5


# ── R3 integrator.py: preflight/isolation/serial-dependency/apply hardening ──


def test_non_git_invalid_or_non_snapshot_worktree_never_reaches_hook(repo, monkeypatch):
    task = _low_risk_task(repo, "r3-hook-preflight")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    assert harness.accept(task_id)["integration"]["verification_passed"] is True

    ledger = harness.db()
    other = harness.area() / "other"
    other.mkdir()
    hook_calls: list[Path] = []

    def hook(tree: Path, _state_id: str, _digest: str) -> None:
        hook_calls.append(Path(tree))

    def no_hydration(**_kwargs: object) -> None:
        raise AssertionError("hydration must not run for an unvalidated integration worktree")

    monkeypatch.setattr(integrator, "hydrate_workspace", no_hydration)
    ledger.set_run_integration_info(RUN, worktree=str(other))
    result = integrator.integrate_batch(RUN, ledger=ledger, parallel_hook=hook)
    assert result.verification_passed is False
    assert "exact integration snapshot" in result.verification_detail
    assert hook_calls == []

    ledger.set_run_integration_info(RUN, worktree=str(repo))
    result = integrator.integrate_batch(RUN, ledger=ledger, parallel_hook=hook)
    assert result.verification_passed is False
    assert "not isolated" in result.verification_detail
    assert hook_calls == []


def test_invalidation_marker_failure_fails_closed_before_hook_and_checks(repo, monkeypatch):
    task = _low_risk_task(repo, "r3-marker-failure", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    assert harness.accept(task_id)["integration"]["verification_passed"] is True
    proof = harness.area() / "proof.json"
    assert proof.is_file()

    hook_calls: list[Path] = []
    verify_calls: list[object] = []

    def boom_marker(*_args: object, **_kwargs: object) -> None:
        raise OSError("marker disk full")

    def hook(tree: Path, _state_id: str, _digest: str) -> None:
        hook_calls.append(Path(tree))

    def forbidden_verify(**_kwargs: object) -> None:
        verify_calls.append(object())
        raise AssertionError("checks must not run when proof invalidation fails")

    monkeypatch.setattr(integrator, "_mark_verification_deferred", boom_marker)
    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", forbidden_verify)
    with pytest.raises(RuntimeError, match="deferred marker"):
        integrator.integrate_batch(RUN, ledger=harness.db(), parallel_hook=hook)
    assert not proof.exists()
    assert hook_calls == [] and verify_calls == []

    state, digest = harness.binding()
    row = harness.db().get_integration_verification(
        RUN, integration_state_id=state, spec_digest=digest
    )
    assert row is not None and bool(row["passed"]) is False


def test_ledger_invalidation_failure_fails_closed_before_hook_and_checks(repo, monkeypatch):
    task = _low_risk_task(repo, "r3-ledger-failure", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    hook_calls: list[Path] = []
    verify_calls: list[object] = []

    def boom_ledger(*_args: object, **_kwargs: object) -> None:
        raise sqlite3.Error("ledger unavailable")

    def hook(tree: Path, _state_id: str, _digest: str) -> None:
        hook_calls.append(Path(tree))

    def forbidden_verify(**_kwargs: object) -> None:
        verify_calls.append(object())
        raise AssertionError("checks must not run when ledger invalidation fails")

    monkeypatch.setattr(ledger, "record_integration_verification", boom_ledger)
    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", forbidden_verify)
    with pytest.raises(RuntimeError, match="ledger proof invalidation"):
        integrator.integrate_batch(RUN, ledger=ledger, parallel_hook=hook)
    assert hook_calls == [] and verify_calls == []
    assert integrator._verification_deferred(resolve_paths().runs_dir / RUN)
    assert not any(row["passed"] for row in ledger.list_integration_verifications(RUN))


def test_tracked_scratch_named_path_is_never_filtered_from_git_status(tmp_path):
    repo = tmp_path / "scratch-status"
    repo.mkdir()
    for args in (("init",), ("config", "user.name", "Spec"), ("config", "user.email", "spec@example.test")):
        git(repo, *args)
    tracked = repo / "src" / "node_modules" / "adapter.py"
    tracked.parent.mkdir(parents=True)
    tracked.write_text("VALUE = 1\n", encoding="utf-8")
    git(repo, "add", "src/node_modules/adapter.py")
    git(repo, "commit", "-m", "baseline")

    tracked.write_text("VALUE = 2\n", encoding="utf-8")
    dirty = integrator._unexpected_git_status(repo)
    assert any("src/node_modules/adapter.py" in line for line in dirty)

    (repo / "node_modules").mkdir()
    (repo / "node_modules" / "untracked.js").write_text("x\n", encoding="utf-8")
    dirty = integrator._unexpected_git_status(repo)
    assert not any("untracked.js" in line for line in dirty)


def test_non_git_apply_blocks_new_unlisted_file_after_verification(repo, monkeypatch):
    from oh_bros.runner import execute_task

    task = _low_risk_task(repo, "r3-apply-new-unlisted", agent="writer")
    task_id = str(task["task_id"])
    assert execute_task(task_id).state.value == "succeeded"
    assert harness.accept(task_id)["integration"]["verification_passed"] is True

    monkeypatch.setattr(
        integrator,
        "_evaluate_release_gate",
        lambda *_args, **_kwargs: {
            "active_failures": [],
            "strict": False,
            "proof_ok": True,
            "proof_passed": True,
            "risk_effective_final": "low",
            "delivered_review_families": [],
            "author_families": [],
            "review_verdicts": [],
            "review_task_id": None,
            "review_pending": None,
            "review_ok": True,
            "state_id": "test-state",
            "spec_digest": "test-digest",
        },
    )
    (repo / "settings_local.py").write_text("SECRET = 1\n", encoding="utf-8")
    result = integrator.apply_run_to_main(RUN, ledger=harness.db(), mode="apply")
    assert result["ok"] is False
    assert "settings_local.py" in result["error"]
    assert (repo / "value.txt").read_bytes() == b"red\n"
    assert (repo / "settings_local.py").is_file()


def _non_git_task(run_dir: Path, task_id: str, *, depends_on: list[str] | None = None) -> dict[str, object]:
    brief = TaskBrief(
        goal=task_id,
        access=AccessMode.WRITE,
        write_scope=["x.txt"],
        depends_on=depends_on or [],
    )
    return {
        "run_id": RUN,
        "task_id": task_id,
        "attempt": 1,
        "brief_json": brief.model_dump_json(),
    }


@pytest.mark.parametrize("expected", ["0\n", "2\n"])
def test_non_git_dependant_task_diffs_against_its_own_starting_baseline(tmp_path, expected):
    run_dir = tmp_path / "run"
    baseline = run_dir / "baseline_snapshot"
    baseline.mkdir(parents=True)
    (baseline / "x.txt").write_bytes(b"0\n")

    first_dir = tmp_path / "task-a"
    first_baseline = tmp_path / "task-a.baseline"
    for directory in (first_dir, first_baseline):
        shutil.copytree(baseline, directory)
    (first_dir / "x.txt").write_bytes(b"1\n")
    ledger = Mock()

    integrator._integrate_non_git_task(_non_git_task(run_dir, "task-a"), first_dir, run_dir, ledger)
    snapshot = run_dir / "integration" / "snapshot"
    assert (snapshot / "x.txt").read_bytes() == b"1\n"

    second_dir = tmp_path / "task-b"
    second_baseline = tmp_path / "task-b.baseline"
    for directory in (second_dir, second_baseline):
        directory.mkdir()
        (directory / "x.txt").write_bytes(b"1\n")
    (second_dir / "x.txt").write_bytes(expected.encode("utf-8"))

    integrator._integrate_non_git_task(
        _non_git_task(run_dir, "task-b", depends_on=["task-a"]), second_dir, run_dir, ledger
    )
    assert (snapshot / "x.txt").read_bytes() == expected.encode("utf-8")
    manifest = json.loads((run_dir / "integration" / "manifest.json").read_text(encoding="utf-8"))
    entry = manifest["files"]["x.txt"]
    assert entry["task_id"] == "task-b"
    # Apply/rollback still compare the LIVE project against the run baseline, not task B's baseline.
    assert entry["baseline_sha256"] == hashlib.sha256(b"0\n").hexdigest()
    assert entry["new_sha256"] == hashlib.sha256(expected.encode("utf-8")).hexdigest()


def test_hydration_created_non_hydration_file_fails_closed(repo, monkeypatch):
    task = _low_risk_task(repo, "r3-hydration-extra", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    assert harness.accept(task_id)["integration"]["verification_passed"] is True

    real_hydrate = integrator.hydrate_workspace

    def leaky_hydrate(**kwargs: object) -> object:
        result = real_hydrate(**kwargs)  # type: ignore[arg-type]
        work = Path(str(kwargs["work_dir"]))
        (work / "injected.sh").write_text("echo leaked\n", encoding="utf-8")
        return result

    monkeypatch.setattr(integrator, "hydrate_workspace", leaky_hydrate)
    result = integrator.integrate_batch(RUN, ledger=harness.db())
    assert result.verification_passed is False
    assert "non-hydration" in result.verification_detail
    state, digest = harness.binding()
    row = harness.db().get_integration_verification(
        RUN, integration_state_id=state, spec_digest=digest
    )
    assert row is not None and bool(row["passed"]) is False
    assert not (harness.area() / "proof.json").exists()


def test_non_git_state_id_is_recomputed_after_hydration(repo, monkeypatch):
    task = _low_risk_task(repo, "r3-state-after-hydrate", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    assert harness.accept(task_id)["integration"]["verification_passed"] is True

    real_hydrate = integrator.hydrate_workspace

    def stamping_hydrate(**kwargs: object) -> object:
        result = real_hydrate(**kwargs)  # type: ignore[arg-type]
        work = Path(str(kwargs["work_dir"]))
        (work / ".oh-bros-hydrate.stamp").write_text("managed\n", encoding="utf-8")
        return result

    monkeypatch.setattr(integrator, "hydrate_workspace", stamping_hydrate)
    result = integrator.integrate_batch(RUN, ledger=harness.db())
    assert result.verification_passed is True, result.verification_detail
    state, digest = harness.binding()
    row = harness.db().get_integration_verification(
        RUN, integration_state_id=state, spec_digest=digest
    )
    assert row is not None and bool(row["passed"]) is True


def test_apply_gate_rejects_stale_no_regression_proof_for_must_pass_check(tmp_path):
    project = tmp_path / "project"
    project.mkdir()
    (project / ".oh-bros.yaml").write_text(json.dumps({"verification": {}}), encoding="utf-8")
    run_dir = tmp_path / "run"
    snapshot = run_dir / "integration" / "snapshot"
    snapshot.mkdir(parents=True)

    brief = TaskBrief(
        goal="gate",
        access=AccessMode.WRITE,
        write_scope=["value.txt"],
        risk=RiskLevel.LOW,
        acceptance_criteria=[
            AcceptanceCriterion(id="spec-gate", text="gate", check="echo gate", mode="must_pass")
        ],
    )
    task = {
        "task_id": "task-gate",
        "run_id": RUN,
        "brief_json": brief.model_dump_json(),
        "integrated": 1,
        "state": TaskState.ACCEPTED.value,
        "result_json": "{}",
        "family": "writer",
        "agent_id": "agent",
        "attempt": 1,
        "role": "implement",
    }

    class GateLedger:
        def __init__(self, checks: list[dict[str, object]]) -> None:
            self.checks_json = json.dumps(checks)

        def list_tasks(self, _run_id: str) -> list[dict[str, object]]:
            return [task]

        def list_integrations(self, _run_id: str) -> list[dict[str, object]]:
            return [{"task_id": "task-gate", "status": "merged"}]

        def get_integration_verification(self, *_args: object, **_kwargs: object) -> dict[str, object]:
            return {"passed": True, "checks_json": self.checks_json}

        def get_effective_risk(self, _task_id: str, default_risk: str) -> str:
            return default_risk

    run = {"run_id": RUN, "project_root": str(project), "base_commit": None,
           "integration_worktree": str(snapshot)}
    stale = GateLedger([{"id": "spec-gate", "cmd": "echo gate", "passed": True, "exit_code": 1}])
    gate = integrator._evaluate_release_gate(run, run_dir, stale)  # type: ignore[arg-type]
    assert gate["effective_checks"] == ["spec-gate"]
    assert gate["proof_ok"] is False

    fresh = GateLedger([{"id": "spec-gate", "cmd": "echo gate", "passed": True, "exit_code": 0}])
    gate = integrator._evaluate_release_gate(run, run_dir, fresh)  # type: ignore[arg-type]
    assert gate["proof_ok"] is True


def test_batch_with_zero_checks_and_zero_scoped_writers_never_writes_a_passing_row(repo):
    ledger = harness.db()
    ledger.ensure_run(RUN, str(repo))
    run_dir = resolve_paths().runs_dir / RUN
    baseline = run_dir / "baseline_snapshot"
    snapshot = run_dir / "integration" / "snapshot"
    shutil.copytree(repo, baseline)
    shutil.copytree(baseline, snapshot)
    ledger.set_run_integration_info(RUN, worktree=str(snapshot))

    result = integrator.integrate_batch(RUN, ledger=ledger)
    assert result.verification_passed is False
    assert result.verification_runs_count == 0
    assert result.verification_detail == "No executable verification checks configured for batch verification"
    assert not any(row["passed"] for row in ledger.list_integration_verifications(RUN))


def test_hook_join_timeout_is_clamped_to_threading_timeout_max(monkeypatch):
    monkeypatch.setenv("OH_BROS_INTEGRATION_HOOK_TIMEOUT_S", "1e100")
    assert integrator._hook_join_timeout() == threading.TIMEOUT_MAX - 1.0


# ── R3 verifier.py: explicit missing snapshot, slot env, case-insensitivity ──


def test_missing_explicit_frozen_snapshot_fails_closed(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    _write(work, "probe.py", "print('ok')\n")
    missing = tmp_path / "freeze"
    check = AcceptanceCriterion(id="probe", text="probe", check=f"{PY} probe.py")
    summary = verifier.verify_with_frozen_overlay(
        work_dir=work,
        project_root=work,
        checks=[check],
        contract=ProjectContract(),
        freeze_dir=missing,
    )
    assert summary.all_passed is False
    assert "Explicit frozen snapshot directory is missing" in summary.diagnostics
    assert summary.checks and all(not result.passed for result in summary.checks)


def test_parallel_slot_coverage_env_beats_case_variant_caller_override(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    _write(
        work,
        "probe.py",
        "import os\n"
        "from pathlib import Path\n"
        "cov = Path(os.environ.get('COVERAGE_FILE', ''))\n"
        "temp = Path(os.environ.get('TEMP', ''))\n"
        "ok = cov.name == '.coverage' and cov.parent == temp and cov.parent.name.startswith('slot-')\n"
        "raise SystemExit(0 if ok else 1)\n",
    )
    checks = [
        AcceptanceCriterion(id="slot-a", text="a", check=f"{PY} probe.py"),
        AcceptanceCriterion(id="slot-b", text="b", check=f"{PY} probe.py"),
    ]
    summary = verifier.verify_with_frozen_overlay(
        work_dir=work,
        project_root=work,
        checks=checks,
        contract=ProjectContract(),
        extra_env={"COVERAGE_FILE": "caller-a", "coverage_file": "caller-shared"},
        max_parallel_checks=2,
    )
    assert summary.parallel_workers == 2
    assert summary.all_passed is True, [c.excerpt for c in summary.checks]


def test_windows_case_insensitive_src_prefix_and_py_suffix(tmp_path, monkeypatch):
    monkeypatch.setattr(verifier, "_IS_WINDOWS", True)
    assert verifier._module_aliases("Src/pkg/core.PY") == {"Src.pkg.core", "pkg.core"}

    _write(tmp_path, "Src/pkg/__init__.py", "")
    _write(tmp_path, "Src/pkg/core.PY", "VALUE = 1\n")
    _write(tmp_path, "tests/test_core.py", "import pkg.core\n")
    plan = select_affected_tests(
        project_root=tmp_path, changed_files=["Src/pkg/core.PY"]
    )
    assert plan.mode == "affected"
    assert "tests/test_core.py" in plan.selected_tests


# ── R3 baseline.py: redact every secret source, not just the winning key ─────


def test_redacts_original_dotenv_override_and_inherited_allowlisted_secrets(tmp_path, monkeypatch):
    project, work = tmp_path / "project", tmp_path / "work"
    project.mkdir()
    work.mkdir()
    (project / ".env").write_text("API_TOKEN=dotenv-secret-value\n", encoding="utf-8")
    monkeypatch.setenv("INHERITED_TOKEN", "inherited-secret-value")
    _write(
        work,
        "probe.py",
        "import os\n"
        "print('dotenv-secret-value')\n"
        "print('override-secret-value')\n"
        "print(os.environ.get('API_TOKEN', ''))\n"
        "print(os.environ.get('INHERITED_TOKEN', ''))\n",
    )
    rc, output, _failed = run_trusted_check_command(
        f"{PY} probe.py",
        cwd=work,
        project_root=project,
        env_allowlist=["API_TOKEN", "INHERITED_TOKEN"],
        extra_env={"API_TOKEN": "override-secret-value"},
    )
    assert rc == 0, output
    for secret in ("dotenv-secret-value", "override-secret-value", "inherited-secret-value"):
        assert secret not in output
    assert REDACTION_MARK in output


# ── R3 ratchet.py: real test paths + class method vs local helper ────────────


def test_is_test_file_matches_only_real_test_paths():
    for path in ("tests/test_a.py", "pkg/tests/helper.py", "pkg/test/helper.py",
                 "pkg/__tests__/a.js", "pkg/test_a.py", "pkg/a_test.py",
                 "pkg/a.test.js", "pkg/a.spec.ts", "conftest.py"):
        assert _ratchet_is_test_file(path) is True, path
    for path in ("pkg/contest.py", "pkg/latest.py", "pkg/attestation.py", "pkg/testing_utils.py"):
        assert _ratchet_is_test_file(path) is False, path


def test_contest_method_is_a1_but_nested_local_helper_is_not():
    method_patch = diff(
        "class Box:\n    def keep(self):\n        return 1",
        "class Box:\n    def keep(self):\n        return 1\n\n    def label(self):\n        pass",
        "pkg/contest.py",
    )
    outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=method_patch)
    assert outcome.matched_triggers == ["A1"]
    assert outcome.risk_after == RiskLevel.HIGH

    helper_patch = diff(
        "def compute():\n    value = 1\n    return value",
        "def compute():\n    def helper():\n        pass\n    value = 1\n    return value",
        "pkg/core.py",
    )
    outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=helper_patch)
    assert "A1" not in outcome.matched_triggers
    assert outcome.risk_after == RiskLevel.LOW


def _ratchet_is_test_file(path: str) -> bool:
    from oh_bros.routing import ratchet

    return ratchet._is_test_file(path)


# ── R4 Part A integrator.py: moved baselines, unresolved links, Git re-checks ─


def test_task_starting_baseline_prefers_runner_moved_baselines_directory(tmp_path):
    run_dir = tmp_path / "run"
    task_id = "t-r4-baseline"
    task_dir = run_dir / "tasks" / task_id / "a1" / "work"
    task_dir.mkdir(parents=True)
    moved = run_dir / "tasks" / task_id / "baselines" / task_dir.name
    moved.mkdir(parents=True)
    (moved / "x.txt").write_text("moved\n", encoding="utf-8")
    sibling = task_dir.parent / f"{task_dir.name}.baseline"
    sibling.mkdir()
    (sibling / "x.txt").write_text("sibling\n", encoding="utf-8")

    assert integrator._task_starting_baseline(
        task_dir, run_dir=run_dir, task_id=task_id
    ) == moved


def test_task_starting_baseline_rejects_redirected_moved_baseline(tmp_path, monkeypatch):
    run_dir = tmp_path / "run"
    task_id = "t-r4-baseline-link"
    task_dir = run_dir / "tasks" / task_id / "a1" / "work"
    task_dir.mkdir(parents=True)
    moved = run_dir / "tasks" / task_id / "baselines" / task_dir.name
    moved.mkdir(parents=True)
    sibling = task_dir.parent / f"{task_dir.name}.baseline"
    sibling.mkdir()
    monkeypatch.setattr(
        integrator, "is_reparse_or_symlink", lambda path: Path(path) == moved
    )

    assert integrator._task_starting_baseline(
        task_dir, run_dir=run_dir, task_id=task_id
    ) == sibling


@pytest.mark.parametrize(
    "redirected",
    ["run_dir", "integration", "snapshot", "worktree", "worktree_parent"],
)
def test_non_git_worktree_error_rejects_unresolved_symlink_components(
    tmp_path, monkeypatch, redirected
):
    project = tmp_path / "project"
    project.mkdir()
    run_dir = tmp_path / "run"
    snapshot = run_dir / "integration" / "snapshot"
    snapshot.mkdir(parents=True)
    targets = {
        "run_dir": run_dir,
        "integration": run_dir / "integration",
        "snapshot": snapshot,
        "worktree": snapshot,
        "worktree_parent": snapshot.parent,
    }
    target = targets[redirected]
    monkeypatch.setattr(
        integrator, "is_reparse_or_symlink", lambda path: Path(path) == target
    )

    error = integrator._non_git_worktree_error(project, run_dir, snapshot)
    assert error is not None
    assert "symlink or reparse point" in error


def test_git_hydration_moving_head_fails_closed(repo, monkeypatch):
    harness.init_git(repo)
    task = _git_checked_task(repo, "r4-hydration-head")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    real_hydrate = integrator.hydrate_workspace

    def moving_hydrate(**kwargs: object) -> object:
        result = real_hydrate(**kwargs)  # type: ignore[arg-type]
        work = Path(str(kwargs["work_dir"]))
        (work / "hydration-moved.txt").write_text("moved\n", encoding="utf-8")
        git(work, "add", "hydration-moved.txt")
        git(
            work,
            "-c",
            "user.name=Spec",
            "-c",
            "user.email=spec@example.test",
            "commit",
            "-m",
            "hydration moved HEAD",
        )
        return result

    monkeypatch.setattr(integrator, "hydrate_workspace", moving_hydrate)
    result = integrator.integrate_batch(RUN, ledger=harness.db())
    assert result.verification_passed is False
    assert "Hydration moved the integration worktree HEAD" in result.verification_detail
    assert not any(
        row["passed"] for row in harness.db().list_integration_verifications(RUN)
    )


def test_git_parallel_hook_dirtying_worktree_fails_before_proof(repo, monkeypatch):
    harness.init_git(repo)
    task = _git_checked_task(repo, "r4-hook-dirty")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    allow_hook_write = Event()
    calls = {"n": 0}
    real_unexpected_status = integrator._unexpected_git_status

    def passing_verify(**_kwargs: object) -> object:
        return verifier.VerificationSummary(
            checks=[
                verifier.VerificationCheckResult(
                    id="probe-green", cmd="probe", exit_code=0, passed=True, mode="must_pass"
                )
            ],
            all_passed=True,
        )

    def gated_status(tree: Path) -> list[str]:
        calls["n"] += 1
        if calls["n"] == 3:
            # Call 1 is pre-hydration, 2 is post-hydration, 3 is the in-check cleanliness
            # validation.  Let the hook dirty the tree only after call 3; the post-join re-check
            # (call 4) is what must catch it.
            allow_hook_write.set()
            return []
        return real_unexpected_status(tree)

    def hook(tree: Path, _state_id: str, _digest: str) -> None:
        assert allow_hook_write.wait(timeout=10)
        (Path(tree) / "hook-created.txt").write_text("dirty\n", encoding="utf-8")

    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", passing_verify)
    monkeypatch.setattr(integrator, "_unexpected_git_status", gated_status)
    result = integrator.integrate_batch(
        RUN, ledger=harness.db(), parallel_hook=hook
    )
    assert result.verification_passed is False
    assert "parallel hook modified" in result.verification_detail.lower()
    assert not (harness.area() / "proof.json").exists()
    assert not any(
        row["passed"] for row in harness.db().list_integration_verifications(RUN)
    )


def test_git_changed_files_failure_fails_closed_before_path_gates(repo, monkeypatch):
    harness.init_git(repo)
    task = _git_checked_task(repo, "r4-changed-files")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    def boom(*_args: object, **_kwargs: object) -> list[str]:
        raise RuntimeError("git diff failed")

    monkeypatch.setattr(integrator, "_integrated_changed_files", boom)
    result = integrator.integrate_batch(RUN, ledger=harness.db())
    assert result.verification_passed is False
    assert (
        "Unable to determine integrated changed files for path gates"
        in result.verification_detail
    )
    state, digest = harness.binding()
    row = harness.db().get_integration_verification(
        RUN, integration_state_id=state, spec_digest=digest
    )
    assert row is not None and bool(row["passed"]) is False


def test_existing_frozen_manifest_expands_new_merged_frozen_paths(tmp_path):
    run_dir = tmp_path / "run"
    baseline = run_dir / "baseline_snapshot"
    _write(baseline, "tests/a.py", "def test_a():\n    assert True\n")
    _write(baseline, "tests/b.py", "def test_b():\n    assert True\n")
    freeze = run_dir / "frozen_tests"
    freeze.mkdir(parents=True)
    (freeze / "manifest.json").write_text(
        json.dumps(
            {
                "patterns": ["tests/a.py"],
                "files": {
                    "tests/a.py": hashlib.sha256(
                        (baseline / "tests/a.py").read_bytes()
                    ).hexdigest()
                },
            }
        ),
        encoding="utf-8",
    )
    project = tmp_path / "project"
    project.mkdir()

    resolved = integrator._resolve_integration_freeze_dir(
        run_dir,
        project_root=project,
        int_wt=project,
        base_commit=None,
        frozen_paths=["tests/a.py", "tests/b.py"],
    )
    assert resolved == freeze
    manifest = json.loads((freeze / "manifest.json").read_text(encoding="utf-8"))
    assert set(manifest["patterns"]) == {"tests/a.py", "tests/b.py"}
    assert "tests/b.py" in manifest["files"]


def test_non_git_apply_ignores_baseline_excluded_files(tmp_path):
    run_dir = tmp_path / "run"
    baseline = run_dir / "baseline_snapshot"
    contract = json.dumps({"snapshot_exclude": ["cache/"]})
    _write(baseline, "dep.txt", "stable\n")
    _write(baseline, ".oh-bros.yaml", contract)
    project = tmp_path / "project"
    _write(project, "dep.txt", "stable\n")
    _write(project, ".oh-bros.yaml", contract)
    _write(project, ".env", "PIN=731\n")
    _write(project, ".env.production", "PIN=999\n")
    _write(project, "cache/entry.txt", "cache\n")
    _write(project, ".ohbros.tmp", "scratch\n")

    assert integrator._non_git_apply_unlisted_drift(run_dir, project, set()) == []


def _make_directory_link(link: Path, target: Path) -> None:
    try:
        os.symlink(target, link, target_is_directory=True)
        return
    except (OSError, NotImplementedError):
        pass
    created = subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(link), str(target)],
        capture_output=True,
        text=True,
    )
    if created.returncode != 0:
        pytest.skip("directory symlinks/junctions are not supported on this platform")


def test_non_git_apply_detects_new_unlisted_symlink(tmp_path):
    run_dir = tmp_path / "run"
    baseline = run_dir / "baseline_snapshot"
    _write(baseline, "dep.txt", "stable\n")
    project = tmp_path / "project"
    _write(project, "dep.txt", "stable\n")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "payload.txt").write_text("outside\n", encoding="utf-8")
    _make_directory_link(project / "newlink", outside)

    drift = integrator._non_git_apply_unlisted_drift(run_dir, project, set())
    assert "newlink" in drift


def test_hydration_managed_files_never_count_as_unlisted_drift(repo, monkeypatch):
    task = _low_risk_task(repo, "r4-hydration-managed", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    real_hydrate = integrator.hydrate_workspace

    def copying_hydrate(**kwargs: object) -> object:
        result = real_hydrate(**kwargs)  # type: ignore[arg-type]
        work = Path(str(kwargs["work_dir"]))
        attempt = Path(str(kwargs["attempt_dir"]))
        (work / ".env").write_text("PIN=731\n", encoding="utf-8")
        (work / ".oh-bros-hydrate.stamp").write_text("managed\n", encoding="utf-8")
        result.copied_env_files.append(".env")  # type: ignore[attr-defined]
        attempt.mkdir(parents=True, exist_ok=True)
        (attempt / "hydration_manifest.json").write_text(
            json.dumps({"copied_env_files": [".env"]}), encoding="utf-8"
        )
        return result

    monkeypatch.setattr(integrator, "hydrate_workspace", copying_hydrate)
    ledger = harness.db()
    first = integrator.integrate_batch(RUN, ledger=ledger)
    assert first.verification_passed is True, first.verification_detail
    second = integrator.integrate_batch(RUN, ledger=ledger)
    assert second.verification_passed is True, second.verification_detail


def test_release_gate_rejects_json_false_must_pass_exit_code(tmp_path):
    project = tmp_path / "project"
    project.mkdir()
    (project / ".oh-bros.yaml").write_text(json.dumps({"verification": {}}), encoding="utf-8")
    run_dir = tmp_path / "run"
    snapshot = run_dir / "integration" / "snapshot"
    snapshot.mkdir(parents=True)

    brief = TaskBrief(
        goal="gate-bool",
        access=AccessMode.WRITE,
        write_scope=["value.txt"],
        risk=RiskLevel.LOW,
        acceptance_criteria=[
            AcceptanceCriterion(id="spec-gate", text="gate", check="echo gate", mode="must_pass")
        ],
    )
    task = {
        "task_id": "task-gate-bool",
        "run_id": RUN,
        "brief_json": brief.model_dump_json(),
        "integrated": 1,
        "state": TaskState.ACCEPTED.value,
        "result_json": "{}",
        "family": "writer",
        "agent_id": "agent",
        "attempt": 1,
        "role": "implement",
    }

    class GateLedger:
        def __init__(self, checks: list[dict[str, object]]) -> None:
            self.checks_json = json.dumps(checks)

        def list_tasks(self, _run_id: str) -> list[dict[str, object]]:
            return [task]

        def list_integrations(self, _run_id: str) -> list[dict[str, object]]:
            return [{"task_id": "task-gate-bool", "status": "merged"}]

        def get_integration_verification(self, *_args: object, **_kwargs: object) -> dict[str, object]:
            return {"passed": True, "checks_json": self.checks_json}

        def get_effective_risk(self, _task_id: str, default_risk: str) -> str:
            return default_risk

    run = {
        "run_id": RUN,
        "project_root": str(project),
        "base_commit": None,
        "integration_worktree": str(snapshot),
    }
    bool_false = GateLedger(
        [{"id": "spec-gate", "cmd": "echo gate", "passed": True, "exit_code": False}]
    )
    gate = integrator._evaluate_release_gate(run, run_dir, bool_false)  # type: ignore[arg-type]
    assert gate["proof_ok"] is False


# ── R4 Part A ratchet.py: public removal vs function-local nested def ────────


def test_a1_fires_when_public_method_moves_into_local_function():
    moved = diff(
        "class Box:\n    def keep(self):\n        return 1\n\n    def label(self):\n        return 2",
        "class Box:\n    def keep(self):\n        def label(self):\n            return 2\n        return 1",
        "pkg/core.py",
    )
    outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=moved)
    assert outcome.matched_triggers == ["A1"]
    assert outcome.risk_after == RiskLevel.HIGH


def test_deleting_pure_local_helper_never_triggers_a1():
    deleted = diff(
        "def compute():\n    def helper():\n        pass\n    value = 1\n    return value",
        "def compute():\n    value = 1\n    return value",
        "pkg/core.py",
    )
    outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=deleted)
    assert outcome.matched_triggers == []
    assert outcome.risk_after == RiskLevel.LOW


# ── R4 Part A verifier.py / baseline.py: direct freeze validation + short secrets


def test_direct_workspace_empty_checks_still_validates_explicit_freeze_dir(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    missing = tmp_path / "freeze-missing"
    summary = verifier.verify_with_frozen_overlay(
        work_dir=work,
        project_root=work,
        checks=[],
        contract=ProjectContract(),
        freeze_dir=missing,
        direct_workspace=True,
    )
    assert summary.all_passed is False
    assert "Explicit frozen snapshot directory is missing" in summary.diagnostics

    corrupt = tmp_path / "freeze-corrupt"
    corrupt.mkdir()
    (corrupt / "manifest.json").write_text("{not json", encoding="utf-8")
    summary = verifier.verify_with_frozen_overlay(
        work_dir=work,
        project_root=work,
        checks=[],
        contract=ProjectContract(),
        freeze_dir=corrupt,
        direct_workspace=True,
    )
    assert summary.all_passed is False
    assert "Corrupt or unreadable frozen manifest" in summary.diagnostics


def test_short_allowlisted_secret_is_redacted_only_in_key_value_context(tmp_path):
    project, work = tmp_path / "project", tmp_path / "work"
    project.mkdir()
    work.mkdir()
    (project / ".env").write_text("PIN=731\n", encoding="utf-8")
    _write(
        work,
        "probe.py",
        "print('PIN=731')\n"
        "print('PIN: 731')\n"
        "print('\"PIN\": \"731\"')\n"
        "print(\"'PIN': '731'\")\n"
        "print('PIN=7312')\n"
        "print(731)\n",
    )
    rc, output, _failed = run_trusted_check_command(
        f"{PY} probe.py",
        cwd=work,
        project_root=project,
        env_allowlist=["PIN"],
    )
    assert rc == 0, output
    assert "PIN=[REDACTED]" in output
    assert "PIN: [REDACTED]" in output
    assert '"PIN": "[REDACTED]"' in output
    assert "'PIN': '[REDACTED]'" in output
    # A longer value and an unrelated raw digit must never be partially/globally masked.
    assert "PIN=7312" in output
    assert output.splitlines()[-1] == "731"


# ── R5 Part A ratchet.py: removed side never reads the POST-edit AST ─────────


def test_r5_removed_public_method_scope_ignores_post_edit_ast(tmp_path):
    old = (
        "class Box:\n"
        "    def keep(self):\n"
        "        return 1\n"
        "\n"
        "    def label(self):\n"
        "        return 2\n"
    )
    # `label` moved into a private method at the EXACT same line number (line 5).  The on-disk file
    # is the POST-edit tree, so using its AST for the removed side would misread the public method
    # as a function-local helper and silently drop A1.
    new = (
        "class Box:\n"
        "    def keep(self):\n"
        "        return 1\n"
        "    def _helper(self):\n"
        "        def label(self):\n"
        "            return 2\n"
    )
    _write(tmp_path, "pkg/core.py", new)

    outcome = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(old, new, "pkg/core.py"),
        project_root=tmp_path,
    )
    assert "A1" in outcome.matched_triggers
    assert outcome.risk_after == RiskLevel.HIGH


# ── R5 Part A verifier.py: multiline signature change needs the project AST ──


def test_r5_multiline_signature_change_triggers_ast_force_full(tmp_path):
    _write(tmp_path, "pkg/mod.py", "def run(\n    x: int = 1,\n) -> None: pass\n")
    # Headerless one-line hunk: the diff alone cannot see the enclosing `def run(` signature.
    patch = "@@ -2,1 +2,1 @@\n-    x: int = 2,\n+    x: int = 1,\n"
    triggers = detect_force_full_triggers(
        changed_files=["pkg/mod.py"], diff_text=patch, project_root=tmp_path
    )
    assert "ast_trigger:A1" in triggers


# ── R5 Part A integrator.py: release gate fails closed on a bad changed-files read


def test_r5_release_gate_changed_files_error_is_fatal(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / ".oh-bros.yaml").write_text(
        json.dumps(
            {
                "verification": {
                    "path_gates": [
                        {"id": "api", "cmd": "echo api", "paths": ["pkg/api.py"]}
                    ]
                }
            }
        ),
        encoding="utf-8",
    )
    run_dir = tmp_path / "run"
    snapshot = run_dir / "integration" / "snapshot"
    snapshot.mkdir(parents=True)

    brief = TaskBrief(
        goal="gate-changed-files",
        access=AccessMode.WRITE,
        write_scope=["pkg/api.py"],
        risk=RiskLevel.LOW,
        acceptance_criteria=[],
    )
    task = {
        "task_id": "task-changed-files",
        "run_id": RUN,
        "brief_json": brief.model_dump_json(),
        "integrated": 1,
        "state": TaskState.ACCEPTED.value,
        "result_json": "{}",
        "family": "writer",
        "agent_id": "agent",
        "attempt": 1,
        "role": "implement",
    }

    class GateLedger:
        def list_tasks(self, _run_id: str) -> list[dict[str, object]]:
            return [task]

        def list_integrations(self, _run_id: str) -> list[dict[str, object]]:
            return [{"task_id": "task-changed-files", "status": "merged"}]

        def get_integration_verification(self, *_args: object, **_kwargs: object) -> dict[str, object]:
            return {
                "passed": True,
                "checks_json": json.dumps(
                    [{"id": "api", "cmd": "echo api", "passed": True, "exit_code": 0}]
                ),
            }

        def get_effective_risk(self, _task_id: str, default_risk: str) -> str:
            return default_risk

    run = {
        "run_id": RUN,
        "project_root": str(project),
        "base_commit": None,
        "integration_worktree": str(snapshot),
    }
    ledger = GateLedger()
    monkeypatch.setattr(integrator, "_integrated_changed_files", lambda *_a, **_k: [])
    gate_ok = integrator._evaluate_release_gate(run, run_dir, ledger)  # type: ignore[arg-type]
    assert gate_ok["proof_ok"] is True

    def boom(*_args: object, **_kwargs: object) -> list[str]:
        raise RuntimeError("git diff failed")

    monkeypatch.setattr(integrator, "_integrated_changed_files", boom)
    gate_bad = integrator._evaluate_release_gate(run, run_dir, ledger)  # type: ignore[arg-type]
    assert gate_bad["proof_ok"] is False
    assert any(str(f).startswith("changed_files_error:") for f in gate_bad["active_failures"])


# ── R5 Part A integrator.py: proof binds the effective spec (contract frozen paths)


def test_r5_effective_spec_digest_binds_contract_frozen_paths(repo):
    unit_cmd = f"{PY} probe.py green"
    harness.contract(
        repo,
        baseline_required=False,
        require_checks="all",
        frozen_checks=[{"id": "unit", "cmd": unit_cmd, "mode": "must_pass"}],
    )
    task = harness.ok(
        harness.prepare(
            repo,
            "r5-effective-digest",
            risk="low",
            agent="native:self",
            write_scope=["value.txt"],
            acceptance_criteria=[
                {"id": "unit", "text": "unit is green", "check": unit_cmd, "mode": "must_pass"}
            ],
        )
    )
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    result = integrator.integrate_batch(RUN, ledger=ledger)
    assert result.verification_passed is True, result.verification_detail

    proof_file = harness.area() / "proof.json"
    proof_doc = json.loads(proof_file.read_text(encoding="utf-8"))
    assert proof_doc.get("effective_spec_digest")
    assert proof_doc.get("frozen_paths") == []

    run = ledger.get_run(RUN)
    run_dir = resolve_paths().runs_dir / RUN
    assert integrator._evaluate_release_gate(run, run_dir, ledger)["proof_ok"] is True

    # Same check ID/cmd/mode, but the contract now requires an extra frozen test path.  No task brief
    # changed, so only the effective spec digest can catch this stale proof.
    harness.contract(
        repo,
        baseline_required=False,
        require_checks="all",
        frozen_checks=[
            {
                "id": "unit",
                "cmd": unit_cmd,
                "mode": "must_pass",
                "frozen_paths": ["tests/extra.py"],
            }
        ],
    )
    with_proof = integrator._evaluate_release_gate(run, run_dir, ledger)
    assert with_proof["proof_ok"] is False

    os.chmod(proof_file, 0o644)
    proof_file.unlink()
    without_proof = integrator._evaluate_release_gate(run, run_dir, ledger)
    assert without_proof["proof_ok"] is False


# ── R5 Part A integrator.py: non-Git integration redirect is rejected pre-write


def _remove_directory_link(link: Path) -> None:
    try:
        link.unlink()
    except OSError:
        os.rmdir(link)


def test_r5_non_git_integration_symlink_fails_before_any_write(repo, tmp_path):
    task = _low_risk_task(repo, "r5-integration-link")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task_id),
    )

    run_dir = resolve_paths().runs_dir / RUN
    run_dir.mkdir(parents=True, exist_ok=True)
    baseline = run_dir / "baseline_snapshot"
    if not baseline.exists():
        shutil.copytree(repo, baseline)

    integration = run_dir / "integration"
    if integration.exists() or integration.is_symlink():
        if integration.is_dir() and not integration.is_symlink():
            shutil.rmtree(integration)
        else:
            _remove_directory_link(integration)
    outside = tmp_path / "outside-integration"
    (outside / "snapshot").mkdir(parents=True)
    _make_directory_link(integration, outside)

    result = integrator.integrate_accepted_tasks(
        RUN, ledger=harness.db(), defer_verification=True
    )
    assert result.conflicts
    assert any("symlink or reparse point" in str(c.get("error")) for c in result.conflicts)
    # The redirected target must not receive a manifest, snapshot payload, or conflict artifact.
    assert list(outside.rglob("*")) == [outside / "snapshot"]


# ── R5 Part A integrator.py: non-Git hook mutation after checks never signs green


def test_r5_non_git_parallel_hook_mutation_fails_before_proof(repo, monkeypatch):
    task = _low_risk_task(repo, "r5-nongit-hook", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    def passing_verify(**_kwargs: object) -> object:
        return verifier.VerificationSummary(
            checks=[
                verifier.VerificationCheckResult(
                    id="probe-green", cmd="probe", exit_code=0, passed=True, mode="must_pass"
                )
            ],
            all_passed=True,
        )

    def hook(tree: Path, _state_id: str, _digest: str) -> None:
        # Mutate a normal source file in the non-Git snapshot AFTER `state_id` was captured.
        (Path(tree) / "value.txt").write_text("hooked\n", encoding="utf-8")

    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", passing_verify)
    result = integrator.integrate_batch(RUN, ledger=harness.db(), parallel_hook=hook)
    assert result.verification_passed is False
    assert "non-Git integration snapshot" in result.verification_detail
    assert not (harness.area() / "proof.json").exists()
    assert not any(
        bool(row["passed"]) for row in harness.db().list_integration_verifications(RUN)
    )


# ── R5 Part A integrator.py: excluded dirs + baseline symlink drift detection ─


def test_r5_baseline_excluded_directory_prefix_allows_apply(tmp_path):
    assert integrator._baseline_excluded("pkg/cache/index.bin", ["cache"]) is True
    assert integrator._baseline_excluded("pkg/cache/index.bin", ["pkg/cache/"]) is True

    contract = json.dumps({"snapshot_exclude": ["cache"]})
    run_dir = tmp_path / "run"
    baseline = run_dir / "baseline_snapshot"
    _write(baseline, "value.txt", "red\n")
    _write(baseline, ".oh-bros.yaml", contract)
    project = tmp_path / "project"
    _write(project, "value.txt", "red\n")
    _write(project, ".oh-bros.yaml", contract)
    # Pre-existing excluded cache file: never copied into the baseline, must not block apply.
    _write(project, "pkg/cache/index.bin", "cache\n")

    snapshot = run_dir / "integration" / "snapshot"
    snapshot.mkdir(parents=True)
    (run_dir / "integration" / "manifest.json").write_text(
        json.dumps({"files": {}}), encoding="utf-8"
    )

    class ApplyLedger:
        applied: list[dict[str, object]] = []

        def set_run_applied(self, run_id: str, **kwargs: object) -> None:
            self.applied.append({"run_id": run_id, **kwargs})

    ledger = ApplyLedger()
    run = {
        "run_id": "r5-baseline-excluded",
        "project_root": str(project),
        "base_commit": None,
        "integration_worktree": str(snapshot),
        "applied_state": "unapplied",
        "rollback_ref": None,
    }
    result = integrator._apply_snapshot(run, run_dir, "apply", ledger)  # type: ignore[arg-type]
    assert result["ok"] is True
    assert ledger.applied


def test_r5_baseline_symlinks_only_suppress_unchanged_links(tmp_path):
    project = tmp_path / "project"
    project.mkdir()
    _write(project, "dep.txt", "stable\n")
    run_dir = tmp_path / "run"
    baseline = run_dir / "baseline_snapshot"
    _write(baseline, "dep.txt", "stable\n")
    target_a = tmp_path / "target-a"
    target_a.mkdir()
    target_b = tmp_path / "target-b"
    target_b.mkdir()
    _make_directory_link(project / "existing", target_a)

    captured = integrator.capture_project_symlinks(project)
    assert set(captured) == {"existing"}
    (run_dir / "baseline_symlinks.json").write_text(
        json.dumps(captured), encoding="utf-8"
    )

    # Untouched pre-existing link is baseline state, not drift.
    assert integrator._non_git_apply_unlisted_drift(run_dir, project, set()) == []

    # A newly added link always blocks apply.
    _make_directory_link(project / "newlink", target_b)
    drift = integrator._non_git_apply_unlisted_drift(run_dir, project, set())
    assert "newlink" in drift and "existing" not in drift
    _remove_directory_link(project / "newlink")

    # A retargeted pre-existing link blocks apply.
    _remove_directory_link(project / "existing")
    _make_directory_link(project / "existing", target_b)
    drift = integrator._non_git_apply_unlisted_drift(run_dir, project, set())
    assert "existing" in drift

    # Without baseline_symlinks.json, an identical link in baseline_snapshot is the fallback.
    (run_dir / "baseline_symlinks.json").unlink()
    _make_directory_link(baseline / "existing", target_b)
    assert integrator._non_git_apply_unlisted_drift(run_dir, project, set()) == []


# ── R6 Part A ratchet.py: hunk header preserves leading indentation ──────────


def test_r6_hunk_header_preserves_indentation_for_sibling_method_vs_nested_helper():
    # Sibling public class method `    def label(self):` under an indented hunk header
    # `@@ ... @@     def keep(self):` (1 separator space + 4 indent spaces) must NOT be treated as
    # nested inside `keep`: indent 4 pops indent 4, so A1 fires.
    sibling_removal = (
        "diff --git a/pkg/core.py b/pkg/core.py\n"
        "--- a/pkg/core.py\n"
        "+++ b/pkg/core.py\n"
        "@@ -5,3 +5,0 @@     def keep(self):\n"
        "-    def label(self):\n"
        "-        return 2\n"
        "-\n"
    )
    outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=sibling_removal)
    assert "A1" in outcome.matched_triggers
    assert outcome.risk_after == RiskLevel.HIGH

    # A truly nested local helper at indent 8 > 4 inside `    def keep(self):` still does NOT trigger A1.
    nested_removal = (
        "diff --git a/pkg/core.py b/pkg/core.py\n"
        "--- a/pkg/core.py\n"
        "+++ b/pkg/core.py\n"
        "@@ -5,3 +5,0 @@     def keep(self):\n"
        "-        def helper():\n"
        "-            return 2\n"
        "-\n"
    )
    nested_outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=nested_removal)
    assert "A1" not in nested_outcome.matched_triggers
    assert nested_outcome.risk_after == RiskLevel.LOW

    # Top-level function hunk header (indent 0) still treats indent-4 `def helper()` as nested.
    top_level_nested = (
        "diff --git a/pkg/core.py b/pkg/core.py\n"
        "--- a/pkg/core.py\n"
        "+++ b/pkg/core.py\n"
        "@@ -5,3 +5,0 @@ def keep():\n"
        "-    def helper():\n"
        "-        return 2\n"
        "-\n"
    )
    top_nested_outcome = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW, diff_text=top_level_nested
    )
    assert "A1" not in top_nested_outcome.matched_triggers
    assert top_nested_outcome.risk_after == RiskLevel.LOW


# ── R6/R7 Part A integrator.py: release gate requires matching proof.json for frozen paths


def test_r6_non_git_release_gate_validates_frozen_manifest_patterns(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()

    def write_contract(frozen_paths: list[str]) -> None:
        (project / ".oh-bros.yaml").write_text(
            json.dumps(
                {
                    "verification": {
                        "frozen_checks": [
                            {
                                "id": "unit",
                                "cmd": "echo ok",
                                "mode": "must_pass",
                                "frozen_paths": frozen_paths,
                            }
                        ]
                    }
                }
            ),
            encoding="utf-8",
        )

    run_dir = tmp_path / "run"
    snapshot = run_dir / "integration" / "snapshot"
    snapshot.mkdir(parents=True)
    freeze_dir = run_dir / "frozen_tests"
    freeze_dir.mkdir(parents=True)
    manifest_file = freeze_dir / "manifest.json"
    manifest_file.write_text(
        json.dumps(
            {
                "patterns": ["old.py", "new.py"],
                "files": {"old.py": "abc123", "new.py": "def456"},
            }
        ),
        encoding="utf-8",
    )

    brief = TaskBrief(
        goal="r6-frozen-manifest-patterns",
        access=AccessMode.WRITE,
        write_scope=["value.txt"],
        risk=RiskLevel.LOW,
        acceptance_criteria=[],
    )
    task = {
        "task_id": "task-r6-frozen",
        "run_id": RUN,
        "brief_json": brief.model_dump_json(),
        "integrated": 1,
        "state": TaskState.ACCEPTED.value,
        "result_json": "{}",
        "family": "writer",
        "agent_id": "agent",
        "attempt": 1,
        "role": "implement",
    }

    class GateLedger:
        def list_tasks(self, _run_id: str) -> list[dict[str, object]]:
            return [task]

        def list_integrations(self, _run_id: str) -> list[dict[str, object]]:
            return [{"task_id": "task-r6-frozen", "status": "merged"}]

        def get_integration_verification(self, *_args: object, **_kwargs: object) -> dict[str, object]:
            return {
                "passed": True,
                "checks_json": json.dumps(
                    [{"id": "unit", "cmd": "echo ok", "passed": True, "exit_code": 0}]
                ),
            }

        def get_effective_risk(self, _task_id: str, default_risk: str) -> str:
            return default_risk

    run = {
        "run_id": RUN,
        "project_root": str(project),
        "base_commit": None,
        "integration_worktree": str(snapshot),
    }
    ledger = GateLedger()
    monkeypatch.setattr(integrator, "_integrated_changed_files", lambda *_a, **_k: [])

    # 1. Ledger-only row WITHOUT matching `proof.json` must fail closed whenever `effective_frozen`
    # is non-empty, even if mutable `frozen_tests/manifest.json` currently lists `["old.py", "new.py"]`.
    write_contract(["old.py"])
    assert integrator._evaluate_release_gate(run, run_dir, ledger)["proof_ok"] is False  # type: ignore[arg-type]
    write_contract(["old.py", "new.py"])
    assert integrator._evaluate_release_gate(run, run_dir, ledger)["proof_ok"] is False  # type: ignore[arg-type]

    # 2. Matching `proof.json` bound to `effective_spec_digest` for `["old.py"]` passes for
    # `["old.py"]`, and fails immediately when `effective_frozen` expands to `["old.py", "new.py"]`
    # even though `frozen_tests/manifest.json` already lists both patterns.
    write_contract(["old.py"])
    contract_old = load_project_contract(project)
    eff_checks_old, eff_frozen_old = integrator._collect_integration_checks(
        [(task, brief)], contract_old, changed_files=[]
    )
    state_id = integrator._integration_state_id(run_dir, snapshot, git=False)
    spec_digest = integrator.compute_spec_digest([brief])
    eff_digest_old = integrator.compute_effective_spec_digest(eff_checks_old, eff_frozen_old)
    proof_file = run_dir / "integration" / "proof.json"
    proof_file.write_text(
        json.dumps(
            {
                "run_id": RUN,
                "integration_state_id": state_id,
                "spec_digest": spec_digest,
                "effective_spec_digest": eff_digest_old,
                "frozen_paths": eff_frozen_old,
                "passed": True,
            }
        ),
        encoding="utf-8",
    )
    assert integrator._evaluate_release_gate(run, run_dir, ledger)["proof_ok"] is True  # type: ignore[arg-type]

    write_contract(["old.py", "new.py"])
    assert integrator._evaluate_release_gate(run, run_dir, ledger)["proof_ok"] is False  # type: ignore[arg-type]

    # A stale/mismatched `proof.json` (wrong state_id) also falls into the unmatched ledger-only
    # path and fails closed when `effective_frozen` is non-empty.
    write_contract(["old.py"])
    proof_file.write_text(
        json.dumps(
            {
                "run_id": RUN,
                "integration_state_id": "stale-state-id",
                "spec_digest": spec_digest,
                "effective_spec_digest": eff_digest_old,
                "frozen_paths": eff_frozen_old,
                "passed": True,
            }
        ),
        encoding="utf-8",
    )
    assert integrator._evaluate_release_gate(run, run_dir, ledger)["proof_ok"] is False  # type: ignore[arg-type]


# ── R6 Part A integrator.py: `_verify_integration` checks isolation pre-write ─


def test_r6_non_git_verify_integration_rejects_redirected_dir_before_any_write(repo, tmp_path):
    task = _low_risk_task(repo, "r6-verify-redirect", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    accepted = harness.accept(task_id)
    assert accepted["integration"]["verification_passed"] is True

    run_dir = resolve_paths().runs_dir / RUN
    integration = run_dir / "integration"
    existing_proof = integration / "proof.json"
    if existing_proof.exists():
        os.chmod(existing_proof, 0o644)
    shutil.rmtree(integration)

    outside = tmp_path / "outside-verify"
    (outside / "snapshot").mkdir(parents=True)
    decoy_proof = outside / "proof.json"
    decoy_proof.write_text('{"decoy": true}\n', encoding="utf-8")
    _make_directory_link(integration, outside)

    ledger = harness.db()
    result = integrator.integrate_batch(RUN, ledger=ledger)
    assert result.verification_passed is False
    assert "symlink or reparse point" in result.verification_detail
    # Neither proof invalidation nor deferred/failure markers may touch the redirected target.
    assert decoy_proof.is_file()
    assert decoy_proof.read_text(encoding="utf-8") == '{"decoy": true}\n'
    assert sorted(outside.rglob("*")) == sorted([decoy_proof, outside / "snapshot"])
    rows = ledger.list_integration_verifications(RUN)
    assert any(
        not bool(row["passed"]) and "symlink or reparse point" in str(row.get("detail") or "")
        for row in rows
    )


def test_r6_git_verify_integration_rejects_redirected_dir_before_any_write(repo, tmp_path):
    harness.init_git(repo)
    task = _git_checked_task(repo, "r6-git-verify-redirect")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    accepted = harness.accept(task_id)
    assert accepted["integration"]["verification_passed"] is True

    run_dir = resolve_paths().runs_dir / RUN
    integration = run_dir / "integration"
    existing_proof = integration / "proof.json"
    if existing_proof.exists():
        os.chmod(existing_proof, 0o644)
    shutil.rmtree(integration)

    outside = tmp_path / "outside-git-verify"
    outside.mkdir(parents=True)
    decoy_proof = outside / "proof.json"
    decoy_proof.write_text('{"decoy": true}\n', encoding="utf-8")
    _make_directory_link(integration, outside)

    ledger = harness.db()
    result = integrator.integrate_batch(RUN, ledger=ledger)
    assert result.verification_passed is False
    assert "symlink or reparse point" in result.verification_detail
    assert decoy_proof.is_file()
    assert decoy_proof.read_text(encoding="utf-8") == '{"decoy": true}\n'
    assert list(outside.rglob("*")) == [decoy_proof]
    rows = ledger.list_integration_verifications(RUN)
    assert any(
        not bool(row["passed"]) and "symlink or reparse point" in str(row.get("detail") or "")
        for row in rows
    )


# ── R7 Part A integrator.py: Git merge rejects redirected `integration` pre-write


def test_r7_git_merge_rejects_redirected_integration_dir_before_any_write(repo, tmp_path):
    harness.init_git(repo)
    task = _git_checked_task(repo, "r7-git-merge-redirect")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    # Mark task ACCEPTED without running integration yet so the merge itself exercises the guard.
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task_id),
    )

    run_dir = resolve_paths().runs_dir / RUN
    run_dir.mkdir(parents=True, exist_ok=True)
    integration = run_dir / "integration"
    if integration.exists() or integration.is_symlink():
        if integration.is_dir() and not integration.is_symlink():
            shutil.rmtree(integration)
        else:
            _remove_directory_link(integration)

    outside = tmp_path / "outside-git-merge"
    outside.mkdir(parents=True)
    decoy_patch = outside / f"{task_id}.patch"
    decoy_patch.write_text("decoy-patch-unchanged\n", encoding="utf-8")
    _make_directory_link(integration, outside)

    ledger = harness.db()
    accepted_outcome = integrator.integrate_accepted_tasks(RUN, ledger=ledger)
    assert accepted_outcome.merged_tasks == []
    assert accepted_outcome.conflicts
    assert accepted_outcome.verification_passed is False
    assert any("symlink or reparse point" in str(c.get("error")) for c in accepted_outcome.conflicts)
    assert all(c.get("conflict_pack_ref") is None for c in accepted_outcome.conflicts)
    # Neither `<task_id>.patch` nor conflict `.md`/`.json` artifacts may be written into `outside`.
    assert list(outside.rglob("*")) == [decoy_patch]
    assert decoy_patch.read_text(encoding="utf-8") == "decoy-patch-unchanged\n"

    batch_outcome = integrator.integrate_batch(RUN, ledger=ledger)
    assert batch_outcome.merged_tasks == []
    assert batch_outcome.conflicts
    assert batch_outcome.verification_passed is False
    assert any("symlink or reparse point" in str(c.get("error")) for c in batch_outcome.conflicts)
    assert all(c.get("conflict_pack_ref") is None for c in batch_outcome.conflicts)
    assert list(outside.rglob("*")) == [decoy_patch]
    assert decoy_patch.read_text(encoding="utf-8") == "decoy-patch-unchanged\n"


# ── R7 Part A integrator.py: crash recovery between `git commit` and ledger update


def test_r7_git_merge_recovers_after_crash_between_commit_and_ledger(repo, monkeypatch):
    harness.init_git(repo)
    task1 = _git_checked_task(repo, "r7-crash-recover-1")
    task1_id = str(task1["task_id"])
    (_worker_tree(task1) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task1_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task1_id),
    )

    ledger = harness.db()
    real_mark = ledger.mark_task_integrated
    crash_calls = 0

    def crash_once(*args: object, **kwargs: object) -> None:
        nonlocal crash_calls
        crash_calls += 1
        if crash_calls == 1:
            raise RuntimeError("simulated host crash")
        real_mark(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(ledger, "mark_task_integrated", crash_once)

    # First call commits on the integration worktree, writes the journal, then crashes before ledger update.
    with pytest.raises(RuntimeError, match="simulated host crash"):
        integrator.integrate_accepted_tasks(RUN, ledger=ledger)

    run_dir = resolve_paths().runs_dir / RUN
    journal = run_dir / "integration" / "pending_git_merge.json"
    assert journal.is_file()
    run_after_crash = ledger.get_run(RUN)
    assert run_after_crash is not None and run_after_crash.get("integration_worktree")
    int_wt = Path(str(run_after_crash["integration_worktree"]))
    committed_head = git(int_wt, "rev-parse", "HEAD").decode("ascii").strip()
    assert committed_head != run_after_crash["base_commit"]
    crashed_task = ledger.get_task(task1_id)
    assert crashed_task is not None and not crashed_task["integrated"]

    # Retry via `integrate_accepted_tasks`: must reconcile the committed HEAD, mark task integrated,
    # remove the journal, and complete verification cleanly.
    recovered = integrator.integrate_accepted_tasks(RUN, ledger=ledger)
    assert recovered.conflicts == []
    assert task1_id in recovered.merged_tasks
    assert recovered.verification_passed is True, recovered.verification_detail
    assert not journal.exists()
    row_after = ledger.get_task(task1_id)
    assert row_after is not None and bool(row_after["integrated"]) is True
    merged_rows = [
        r for r in ledger.list_integrations(RUN)
        if r["task_id"] == task1_id and r["status"] == "merged"
    ]
    assert merged_rows and merged_rows[-1]["commit_sha"] == committed_head
    assert (run_dir / "integration" / "proof.json").is_file()
    assert integrator._evaluate_release_gate(ledger.get_run(RUN), run_dir, ledger)["proof_ok"] is True

    # Also verify recovery via `integrate_batch` on a dependant task crashing after commit.
    task2 = harness.ok(
        harness.prepare(
            repo,
            "r7-crash-recover-2",
            risk="low",
            agent="native:self",
            depends_on=[task1_id],
            write_scope=["extra.txt"],
            acceptance_criteria=[],
        )
    )
    task2_id = str(task2["task_id"])
    (_worker_tree(task2) / "extra.txt").write_bytes(b"second\n")
    assert harness.submit(task2_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task2_id),
    )

    crash_calls_2 = 0

    def crash_once_2(*args: object, **kwargs: object) -> None:
        nonlocal crash_calls_2
        crash_calls_2 += 1
        if crash_calls_2 == 1:
            raise RuntimeError("simulated host crash 2")
        real_mark(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(ledger, "mark_task_integrated", crash_once_2)
    with pytest.raises(RuntimeError, match="simulated host crash 2"):
        integrator.integrate_batch(RUN, ledger=ledger)

    assert journal.is_file()
    head2 = git(int_wt, "rev-parse", "HEAD").decode("ascii").strip()
    assert head2 != committed_head
    assert not ledger.get_task(task2_id)["integrated"]

    recovered_batch = integrator.integrate_batch(RUN, ledger=ledger)
    assert recovered_batch.conflicts == []
    assert task2_id in recovered_batch.merged_tasks
    assert recovered_batch.verification_passed is True, recovered_batch.verification_detail
    assert not journal.exists()
    assert bool(ledger.get_task(task2_id)["integrated"]) is True
    merged_rows_2 = [
        r for r in ledger.list_integrations(RUN)
        if r["task_id"] == task2_id and r["status"] == "merged"
    ]
    assert merged_rows_2 and merged_rows_2[-1]["commit_sha"] == head2


def test_r7_git_unjournaled_external_commit_still_rejected(repo):
    harness.init_git(repo)
    task = _git_checked_task(repo, "r7-unjournaled-commit")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    accepted = harness.accept(task_id)
    assert accepted["integration"]["verification_passed"] is True

    ledger = harness.db()
    run = ledger.get_run(RUN)
    assert run is not None and run.get("integration_worktree")
    int_wt = Path(str(run["integration_worktree"]))
    (int_wt / "rogue.txt").write_text("unlogged\n", encoding="utf-8")
    git(int_wt, "add", "rogue.txt")
    git(int_wt, "-c", "user.name=Rogue", "-c", "user.email=rogue@local", "commit", "-m", "rogue commit")

    with pytest.raises(ValueError, match="unlogged commits"):
        integrator.integrate_batch(RUN, ledger=ledger)
    with pytest.raises(ValueError, match="unlogged commits"):
        integrator.integrate_accepted_tasks(RUN, ledger=ledger)


# ── R8 Part A integrator.py: journal tree_sha, apply->commit crash, snapshot symlinks, apply_git redirect


def test_r8_pending_git_merge_missing_tree_sha_refuses_recovery(repo, monkeypatch):
    harness.init_git(repo)
    task = _git_checked_task(repo, "r8-missing-tree-sha")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task_id),
    )

    ledger = harness.db()
    paths = resolve_paths()
    run = ledger.get_run(RUN)
    assert run is not None
    base_commit = str(run["base_commit"])
    _branch, int_wt = integrator._ensure_git_integration_env(run, ledger=ledger, paths=paths)

    task_row = ledger.get_task(task_id)
    assert task_row is not None
    brief = TaskBrief.model_validate_json(task_row["brief_json"])
    goal_summary = " ".join(brief.goal[:72].splitlines()).strip()
    commit_subject = f"oh-bros({task_id}): {goal_summary}".strip()

    # Create an unlogged commit on top of `base_commit` with the EXACT expected subject and parent.
    (int_wt / "rogue.txt").write_text("arbitrary tree payload\n", encoding="utf-8")
    git(int_wt, "add", "rogue.txt")
    git(
        int_wt,
        "-c",
        "user.name=Rogue",
        "-c",
        "user.email=rogue@local",
        "commit",
        "-m",
        commit_subject,
    )
    actual_tree = git(int_wt, "rev-parse", "--verify", "HEAD^{tree}").decode("ascii").strip()

    mark_calls: list[tuple[tuple[object, ...], dict[str, object]]] = []
    real_mark = ledger.mark_task_integrated

    def spy_mark(*args: object, **kwargs: object) -> None:
        mark_calls.append((args, dict(kwargs)))
        real_mark(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(ledger, "mark_task_integrated", spy_mark)

    journal = paths.runs_dir / RUN / "integration" / "pending_git_merge.json"
    journal.parent.mkdir(parents=True, exist_ok=True)
    invalid_journals: list[dict[str, object]] = [
        # Missing `tree_sha` entirely
        {
            "run_id": RUN,
            "task_id": task_id,
            "parent_sha": base_commit,
            "commit_subject": commit_subject,
        },
        # Empty `tree_sha`
        {
            "stage": "committing",
            "run_id": RUN,
            "task_id": task_id,
            "parent_sha": base_commit,
            "commit_subject": commit_subject,
            "tree_sha": "",
        },
        # Invalid (short / non-hex) `tree_sha`
        {
            "stage": "committing",
            "run_id": RUN,
            "task_id": task_id,
            "parent_sha": base_commit,
            "commit_subject": commit_subject,
            "tree_sha": "not-a-valid-hex-sha",
        },
        # Valid-length hex `tree_sha` that does not match `HEAD^{tree}`
        {
            "stage": "committing",
            "run_id": RUN,
            "task_id": task_id,
            "parent_sha": base_commit,
            "commit_subject": commit_subject,
            "tree_sha": "0" * len(actual_tree),
        },
        # `stage="applying"` must NEVER reconcile an unlogged commit even if `tree_sha` matches
        {
            "stage": "applying",
            "run_id": RUN,
            "task_id": task_id,
            "parent_sha": base_commit,
            "commit_subject": commit_subject,
            "tree_sha": actual_tree,
        },
    ]
    for payload in invalid_journals:
        journal.write_text(json.dumps(payload), encoding="utf-8")
        with pytest.raises(ValueError, match="unlogged commits"):
            integrator.integrate_batch(RUN, ledger=ledger)
        with pytest.raises(ValueError, match="unlogged commits"):
            integrator.integrate_accepted_tasks(RUN, ledger=ledger)
        assert mark_calls == []
        row = ledger.get_task(task_id)
        assert row is not None and not bool(row["integrated"])


def test_r8_git_merge_recovers_after_crash_between_apply_index_and_commit(repo, monkeypatch):
    class _SimulatedCrash(BaseException):
        pass

    harness.init_git(repo)
    task1 = _git_checked_task(repo, "r8-crash-apply-1")
    task1_id = str(task1["task_id"])
    (_worker_tree(task1) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task1_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task1_id),
    )

    ledger = harness.db()
    run_dir = resolve_paths().runs_dir / RUN
    journal = run_dir / "integration" / "pending_git_merge.json"
    real_git = integrator._git
    apply_seen = False
    crashed_once = False

    def crash_after_apply(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        nonlocal apply_seen, crashed_once
        if args and args[0] == "apply" and "--index" in args:
            apply_seen = True
            return real_git(cwd, *args, index=index, stdin=stdin)
        if apply_seen and not crashed_once and args[:2] == ("diff", "--cached"):
            crashed_once = True
            raise _SimulatedCrash("simulated kill after git apply --3way --index")
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", crash_after_apply)
    with pytest.raises(_SimulatedCrash, match="simulated kill after git apply"):
        integrator.integrate_accepted_tasks(RUN, ledger=ledger)
    monkeypatch.setattr(integrator, "_git", real_git)

    # Confirm the crash genuinely left a dirty index + stage="applying" journal at `base_commit`.
    assert journal.is_file()
    doc1 = json.loads(journal.read_text(encoding="utf-8"))
    run1 = ledger.get_run(RUN)
    assert run1 is not None and run1.get("integration_worktree")
    int_wt = Path(str(run1["integration_worktree"]))
    assert doc1["stage"] == "applying"
    assert doc1["run_id"] == RUN
    assert doc1["task_id"] == task1_id
    assert doc1["parent_sha"] == run1["base_commit"]
    assert git(int_wt, "rev-parse", "HEAD").decode("ascii").strip() == run1["base_commit"]
    assert git(int_wt, "status", "--porcelain=v1", "--untracked-files=no")
    assert not bool(ledger.get_task(task1_id)["integrated"])

    # Retrying must cleanly reset the interrupted staging area, merge without conflict, and verify.
    recovered1 = integrator.integrate_accepted_tasks(RUN, ledger=ledger)
    assert recovered1.conflicts == []
    assert task1_id in recovered1.merged_tasks
    assert recovered1.verification_passed is True, recovered1.verification_detail
    assert not journal.exists()
    assert bool(ledger.get_task(task1_id)["integrated"]) is True
    assert git(int_wt, "status", "--porcelain=v1", "--untracked-files=no") == b""
    assert (run_dir / "integration" / "proof.json").is_file()

    # Also simulate a crash after writing stage="committing" journal and before `git commit` runs.
    task2 = harness.ok(
        harness.prepare(
            repo,
            "r8-crash-apply-2",
            risk="low",
            agent="native:self",
            depends_on=[task1_id],
            write_scope=["extra.txt"],
            acceptance_criteria=[],
        )
    )
    task2_id = str(task2["task_id"])
    (_worker_tree(task2) / "extra.txt").write_bytes(b"second\n")
    assert harness.submit(task2_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task2_id),
    )

    crashed_commit = False

    def crash_before_commit(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        nonlocal crashed_commit
        if not crashed_commit and ("commit" in args or "commit-tree" in args):
            crashed_commit = True
            raise _SimulatedCrash("simulated kill right before git commit")
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", crash_before_commit)
    with pytest.raises(_SimulatedCrash, match="simulated kill right before git commit"):
        integrator.integrate_batch(RUN, ledger=ledger)
    monkeypatch.setattr(integrator, "_git", real_git)

    assert journal.is_file()
    doc2 = json.loads(journal.read_text(encoding="utf-8"))
    assert doc2["stage"] == "committing" and doc2.get("tree_sha")
    assert git(int_wt, "status", "--porcelain=v1", "--untracked-files=no")

    recovered2 = integrator.integrate_batch(RUN, ledger=ledger)
    assert recovered2.conflicts == []
    assert task2_id in recovered2.merged_tasks
    assert recovered2.verification_passed is True, recovered2.verification_detail
    assert not journal.exists()
    assert bool(ledger.get_task(task2_id)["integrated"]) is True
    assert (int_wt / "extra.txt").read_bytes() == b"second\n"

    # Without a journal, unexpected local edits in `int_wt` must STILL fail closed as dirty index.
    task3 = harness.ok(
        harness.prepare(
            repo,
            "r8-dirty-no-journal",
            risk="low",
            agent="native:self",
            depends_on=[task2_id],
            write_scope=["third.txt"],
            acceptance_criteria=[],
        )
    )
    task3_id = str(task3["task_id"])
    (_worker_tree(task3) / "third.txt").write_bytes(b"third\n")
    assert harness.submit(task3_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task3_id),
    )
    assert not journal.exists()
    (int_wt / "value.txt").write_text("unexpected local edit\n", encoding="utf-8")
    dirty_outcome = integrator.integrate_accepted_tasks(RUN, ledger=ledger)
    assert dirty_outcome.conflicts
    assert any(
        "Integration index or tracked files have local changes" in str(c.get("error"))
        for c in dirty_outcome.conflicts
    )


def test_r8_non_git_verify_rejects_unlisted_symlink_in_integration_snapshot(repo, tmp_path):
    task = _low_risk_task(repo, "r8-nongit-snapshot-link", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    run_dir = resolve_paths().runs_dir / RUN
    snapshot = Path(str(ledger.get_run(RUN)["integration_worktree"]))
    clean_state = integrator._integration_state_id(run_dir, snapshot, git=False)

    outside = tmp_path / "outside-linked-payload"
    outside.mkdir()
    (outside / "secret.txt").write_text("outside-only\n", encoding="utf-8")
    link_path = snapshot / "linked_extra"
    _make_directory_link(link_path, outside)

    # State identity must reflect the added link too, and verification must fail closed without proof.
    linked_state = integrator._integration_state_id(run_dir, snapshot, git=False)
    assert linked_state != clean_state

    result = integrator.integrate_batch(RUN, ledger=ledger)
    assert result.verification_passed is False
    assert "drift" in result.verification_detail.lower()
    assert "symlink" in result.verification_detail.lower()
    assert "linked_extra" in result.verification_detail
    assert not (harness.area() / "proof.json").exists()
    assert not any(bool(row["passed"]) for row in ledger.list_integration_verifications(RUN))
    assert integrator.apply_run_to_main(RUN, ledger=ledger, mode="apply")["ok"] is False

    # Removing the unauthorized symlink restores clean verification.
    _remove_directory_link(link_path)
    clean_result = integrator.integrate_batch(RUN, ledger=ledger)
    assert clean_result.verification_passed is True, clean_result.verification_detail
    assert (harness.area() / "proof.json").is_file()


def test_r8_apply_git_branch_and_patch_reject_redirected_integration_dir(repo, tmp_path, monkeypatch):
    harness.init_git(repo)
    task = _git_checked_task(repo, "r8-apply-git-redirect")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    accepted = harness.accept(task_id)
    assert accepted["integration"]["verification_passed"] is True

    run_dir = resolve_paths().runs_dir / RUN
    integration = run_dir / "integration"
    existing_proof = integration / "proof.json"
    if existing_proof.exists():
        os.chmod(existing_proof, 0o644)
    shutil.rmtree(integration)

    outside = tmp_path / "outside-apply-git"
    outside.mkdir(parents=True)
    _make_directory_link(integration, outside)

    ledger = harness.db()
    for mode in ("patch", "branch"):
        res = integrator.apply_run_to_main(RUN, mode=mode, ledger=ledger)
        assert res["ok"] is False, res
        assert "symlink or reparse point" in str(res.get("error") or "")
        assert not (outside / "final.patch").exists()
        assert list(outside.rglob("*")) == []
        run_after = ledger.get_run(RUN)
        assert run_after is not None and run_after["applied_state"] == "unapplied"

    # Also verify a redirected `final.patch` path inside a non-redirected `integration/` fails closed.
    _remove_directory_link(integration)
    integration.mkdir(parents=True)
    real_is_reparse = integrator.is_reparse_or_symlink

    def flag_final_patch(path: Path) -> bool:
        if Path(path).name == "final.patch":
            return True
        return real_is_reparse(path)

    monkeypatch.setattr(integrator, "is_reparse_or_symlink", flag_final_patch)
    for mode in ("patch", "branch"):
        res = integrator.apply_run_to_main(RUN, mode=mode, ledger=ledger)
        assert res["ok"] is False, res
        assert "symlink or reparse point" in str(res.get("error") or "")
        assert not (integration / "final.patch").exists()
        run_after = ledger.get_run(RUN)
        assert run_after is not None and run_after["applied_state"] == "unapplied"


# ── R9 Part A: reconcile reset guard, `.git` snapshot link, postimage drift, gitignored dirty, A1 decorators


def test_r9_reconcile_pending_git_merge_refuses_reset_on_operator_edit(repo, monkeypatch):
    harness.init_git(repo)
    (repo / "independent.txt").write_text("original\n", encoding="utf-8")
    git(repo, "add", "independent.txt")
    git(repo, "commit", "-m", "add independent file")

    task = _git_checked_task(repo, "r9-reconcile-operator-edit")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task_id),
    )

    ledger = harness.db()
    paths = resolve_paths()
    run = ledger.get_run(RUN)
    assert run is not None
    base_commit = str(run["base_commit"])
    _branch, int_wt = integrator._ensure_git_integration_env(run, ledger=ledger, paths=paths)
    run_dir = paths.runs_dir / RUN
    journal = run_dir / "integration" / "pending_git_merge.json"
    journal.parent.mkdir(parents=True, exist_ok=True)

    # Compute the tree SHA T1 that only contains the task's `value.txt` change, then reset.
    (int_wt / "value.txt").write_bytes(b"green\n")
    git(int_wt, "add", "value.txt")
    t1_tree = git(int_wt, "write-tree").decode("ascii").strip()
    git(int_wt, "reset", "--hard", base_commit)

    reset_calls: list[tuple[str, ...]] = []
    real_git = integrator._git

    def spy_git(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        if args and args[0] == "reset":
            reset_calls.append(args)
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", spy_git)

    # 1. `stage="committing"` with `tree_sha=T1` + `HEAD == expected_head`, while an operator
    # staged an independent edit `independent.txt` (`write-tree != T1`): must refuse reset.
    (int_wt / "independent.txt").write_text("operator-staged-edit\n", encoding="utf-8")
    git(int_wt, "add", "independent.txt")
    journal.write_text(
        json.dumps(
            {
                "stage": "committing",
                "run_id": RUN,
                "task_id": task_id,
                "parent_sha": base_commit,
                "tree_sha": t1_tree,
                "commit_subject": f"oh-bros({task_id}): test",
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="refusing reset"):
        integrator._reconcile_pending_git_merge(
            run_id=RUN,
            run_dir=run_dir,
            worktree=int_wt,
            expected_head=base_commit,
            actual_head=base_commit,
            ledger=ledger,
        )
    assert reset_calls == []
    assert (int_wt / "independent.txt").read_text(encoding="utf-8") == "operator-staged-edit\n"
    assert journal.is_file()

    # 2. `stage="committing"` where staged index matches `tree_sha=T1`, PLUS an unstaged edit on
    # top of it: `git diff --name-only` is non-empty, so reset must still be refused.
    git(int_wt, "reset", "--hard", base_commit)
    (int_wt / "value.txt").write_bytes(b"green\n")
    git(int_wt, "add", "value.txt")
    assert git(int_wt, "write-tree").decode("ascii").strip() == t1_tree
    (int_wt / "independent.txt").write_text("operator-unstaged-edit\n", encoding="utf-8")
    with pytest.raises(ValueError, match="refusing reset"):
        integrator._reconcile_pending_git_merge(
            run_id=RUN,
            run_dir=run_dir,
            worktree=int_wt,
            expected_head=base_commit,
            actual_head=base_commit,
            ledger=ledger,
        )
    assert reset_calls == []
    assert (int_wt / "independent.txt").read_text(encoding="utf-8") == "operator-unstaged-edit\n"

    # 3. `stage="applying"` with `patch_paths=["value.txt"]` and dirty `independent.txt` outside
    # `patch_paths`: must refuse reset and preserve `independent.txt`.
    git(int_wt, "reset", "--hard", base_commit)
    (int_wt / "independent.txt").write_text("operator-applying-edit\n", encoding="utf-8")
    git(int_wt, "add", "independent.txt")
    journal.write_text(
        json.dumps(
            {
                "stage": "applying",
                "run_id": RUN,
                "task_id": task_id,
                "parent_sha": base_commit,
                "patch_paths": ["value.txt"],
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="refusing reset"):
        integrator._reconcile_pending_git_merge(
            run_id=RUN,
            run_dir=run_dir,
            worktree=int_wt,
            expected_head=base_commit,
            actual_head=base_commit,
            ledger=ledger,
        )
    assert reset_calls == []
    assert (int_wt / "independent.txt").read_text(encoding="utf-8") == "operator-applying-edit\n"

    # 4. `stage="applying"` with missing/empty `patch_paths` and dirty worktree: must refuse reset.
    for bad_paths in (None, []):
        payload: dict[str, object] = {
            "stage": "applying",
            "run_id": RUN,
            "task_id": task_id,
            "parent_sha": base_commit,
        }
        if bad_paths is not None:
            payload["patch_paths"] = bad_paths
        journal.write_text(json.dumps(payload), encoding="utf-8")
        with pytest.raises(ValueError, match="refusing reset"):
            integrator._reconcile_pending_git_merge(
                run_id=RUN,
                run_dir=run_dir,
                worktree=int_wt,
                expected_head=base_commit,
                actual_head=base_commit,
                ledger=ledger,
            )
    assert reset_calls == []
    assert (int_wt / "independent.txt").read_text(encoding="utf-8") == "operator-applying-edit\n"


def test_r9_non_git_snapshot_detects_dot_git_symlink(repo, tmp_path):
    task = _low_risk_task(repo, "r9-nongit-dot-git-link", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    snapshot = Path(str(ledger.get_run(RUN)["integration_worktree"]))

    outside = tmp_path / "outside-dot-git"
    outside.mkdir()
    (outside / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
    dot_git_link = snapshot / ".git"
    _make_directory_link(dot_git_link, outside)

    # `_non_git_snapshot_symlinks` must check `is_reparse_or_symlink` BEFORE skipping `.git`.
    detected = integrator._non_git_snapshot_symlinks(snapshot, set())
    assert ".git (symlink)" in detected
    # Even if a caller passes `.git` inside `allowed_reparse`, `.git` symlinks are never allowed.
    assert ".git (symlink)" in integrator._non_git_snapshot_symlinks(snapshot, {".git"})

    result = integrator.integrate_batch(RUN, ledger=ledger)
    assert result.verification_passed is False
    assert ".git" in result.verification_detail
    assert "symlink" in result.verification_detail.lower()
    assert not (harness.area() / "proof.json").exists()
    assert integrator.apply_run_to_main(RUN, ledger=ledger, mode="apply")["ok"] is False

    # A real (non-symlink) `.git` directory injected into a non-Git snapshot is also unlisted drift.
    _remove_directory_link(dot_git_link)
    dot_git_link.mkdir()
    (dot_git_link / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
    assert ".git (unlisted .git)" in integrator._non_git_snapshot_symlinks(snapshot, set())
    real_dir_result = integrator.integrate_batch(RUN, ledger=ledger)
    assert real_dir_result.verification_passed is False
    assert ".git" in real_dir_result.verification_detail
    assert not (harness.area() / "proof.json").exists()

    # An unapproved `.venv` symlink (not in `hydration_manifest.json`) is also caught.
    shutil.rmtree(dot_git_link)
    venv_link = snapshot / ".venv"
    _make_directory_link(venv_link, outside)
    assert ".venv (symlink)" in integrator._non_git_snapshot_symlinks(snapshot, set())
    venv_result = integrator.integrate_batch(RUN, ledger=ledger)
    assert venv_result.verification_passed is False
    assert ".venv" in venv_result.verification_detail
    assert not (harness.area() / "proof.json").exists()

    # Removing the unauthorized links restores clean verification.
    _remove_directory_link(venv_link)
    clean = integrator.integrate_batch(RUN, ledger=ledger)
    assert clean.verification_passed is True, clean.verification_detail
    assert (harness.area() / "proof.json").is_file()


def test_r9_non_git_verify_rejects_tampered_manifest_listed_file(repo):
    task = _low_risk_task(repo, "r9-nongit-postimage-tamper", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    run_dir = resolve_paths().runs_dir / RUN
    snapshot = Path(str(ledger.get_run(RUN)["integration_worktree"]))
    manifest = json.loads((run_dir / "integration" / "manifest.json").read_text(encoding="utf-8"))
    assert "value.txt" in manifest["files"]
    expected_sha = manifest["files"]["value.txt"]["new_sha256"]
    assert hashlib.sha256(b"green\n").hexdigest() == expected_sha

    # Mutate `value.txt` inside `integration/snapshot` while still keeping `probe.py green` happy
    # (`probe.py` strips whitespace): SHA-256 now differs from `manifest.json["files"]["value.txt"]["new_sha256"]`.
    (snapshot / "value.txt").write_bytes(b"green   \n")
    assert (
        integrator._non_git_manifest_postimage_drift(run_dir, snapshot)
        == ["value.txt (manifest postimage mismatch)"]
    )

    result = integrator.integrate_batch(RUN, ledger=ledger)
    assert result.verification_passed is False
    assert "value.txt" in result.verification_detail
    assert "postimage" in result.verification_detail.lower()
    assert not (harness.area() / "proof.json").exists()
    assert not any(bool(row["passed"]) for row in ledger.list_integration_verifications(RUN))
    assert integrator.apply_run_to_main(RUN, ledger=ledger, mode="apply")["ok"] is False

    # Restoring exact manifest postimage bytes allows verification to pass cleanly.
    (snapshot / "value.txt").write_bytes(b"green\n")
    clean = integrator.integrate_batch(RUN, ledger=ledger)
    assert clean.verification_passed is True, clean.verification_detail
    assert (harness.area() / "proof.json").is_file()


def test_r9_git_verify_rejects_untracked_gitignored_source_file(repo):
    (repo / ".gitignore").write_text("generated/\n.venv/\n.env\n", encoding="utf-8")
    (repo / ".oh-bros.yaml").write_text(
        json.dumps(
            {
                "hydration": {"mode": "custom"},
                "env_files_copy_allowlist": [".env"],
                "verification": {
                    "baseline_required": False,
                    "require_checks": "all",
                    "frozen_checks": [{"id": "probe-green", "cmd": f"{PY} probe.py green"}],
                },
            }
        ),
        encoding="utf-8",
    )
    harness.init_git(repo)
    # Create an untracked/gitignored `.env` in the main repo so `hydrate_workspace` copies it.
    (repo / ".env").write_text("APP_MODE=test\n", encoding="utf-8")

    task = harness.ok(
        harness.prepare(
            repo,
            "r9-gitignored-source",
            risk="low",
            agent="native:self",
            write_scope=["value.txt"],
            acceptance_criteria=[],
        )
    )
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    int_wt = Path(str(ledger.get_run(RUN)["integration_worktree"]))

    # A leftover gitignored `generated/version.py` must be flagged by `_unexpected_git_status`
    # and prevent `integrate_batch` from signing `proof.json`.
    generated = int_wt / "generated" / "version.py"
    generated.parent.mkdir(parents=True, exist_ok=True)
    generated.write_text('VERSION = "0.0.1-dev"\n', encoding="utf-8")
    dirty = integrator._unexpected_git_status(int_wt)
    assert any("generated" in entry for entry in dirty), dirty

    failed = integrator.integrate_batch(RUN, ledger=ledger)
    assert failed.verification_passed is False
    assert "generated" in failed.verification_detail
    assert not (harness.area() / "proof.json").exists()
    assert not any(bool(row["passed"]) for row in ledger.list_integration_verifications(RUN))

    # Removing `generated/`, keeping gitignored `.venv/` scratch, and letting hydration copy
    # gitignored `.env` must pass verification cleanly and sign `proof.json`.
    shutil.rmtree(generated.parent)
    venv_marker = int_wt / ".venv" / "lib" / "marker.py"
    venv_marker.parent.mkdir(parents=True, exist_ok=True)
    venv_marker.write_text("ok = True\n", encoding="utf-8")

    passed = integrator.integrate_batch(RUN, ledger=ledger)
    assert passed.verification_passed is True, passed.verification_detail
    assert (int_wt / ".env").is_file()
    assert (harness.area() / "proof.json").is_file()

    # Re-verifying a second batch still tolerates the previously hydrated `.env` via
    # `hydration_manifest.json` while still rejecting newly introduced gitignored files.
    passed_again = integrator.integrate_batch(RUN, ledger=ledger)
    assert passed_again.verification_passed is True, passed_again.verification_detail


def test_r9_ratchet_a1_fires_on_property_decorator_change():
    # Codex counterexample: removing `@property` from public `Invoice.total`.
    removed_property = diff(
        "class Invoice:\n    @property\n    def total(self):\n        return 1",
        "class Invoice:\n    def total(self):\n        return 1",
        "pkg/invoice.py",
    )
    outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=removed_property)
    assert "A1" in outcome.matched_triggers
    assert outcome.risk_after == RiskLevel.HIGH

    # Adding `@property`, `@classmethod`, `@staticmethod`, `@cached_property`, `@abstractmethod`
    # on a public method must all trigger A1 and escalate risk to HIGH.
    for decorator in (
        "@property",
        "@classmethod",
        "@staticmethod",
        "@cached_property",
        "@functools.cached_property",
        "@abstractmethod",
        "@abc.abstractmethod",
    ):
        added = diff(
            "class Invoice:\n    def total(self):\n        return 1",
            f"class Invoice:\n    {decorator}\n    def total(self):\n        return 1",
            "pkg/invoice.py",
        )
        added_outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=added)
        assert "A1" in added_outcome.matched_triggers, decorator
        assert added_outcome.risk_after == RiskLevel.HIGH, decorator

        removed = diff(
            f"class Invoice:\n    {decorator}\n    def total(self):\n        return 1",
            "class Invoice:\n    def total(self):\n        return 1",
            "pkg/invoice.py",
        )
        removed_outcome = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=removed)
        assert "A1" in removed_outcome.matched_triggers, decorator
        assert removed_outcome.risk_after == RiskLevel.HIGH, decorator

    # Removing or adding `@property` / `@classmethod` / `@staticmethod` on a private method
    # (`_secret`) must NOT trigger A1.
    for decorator in ("@property", "@classmethod", "@staticmethod"):
        priv_removed = diff(
            f"class Invoice:\n    {decorator}\n    def _secret(self):\n        return 1",
            "class Invoice:\n    def _secret(self):\n        return 1",
            "pkg/invoice.py",
        )
        priv_out = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=priv_removed)
        assert "A1" not in priv_out.matched_triggers, decorator
        assert priv_out.risk_after == RiskLevel.LOW, decorator

        priv_added = diff(
            "class Invoice:\n    def _secret(self):\n        return 1",
            f"class Invoice:\n    {decorator}\n    def _secret(self):\n        return 1",
            "pkg/invoice.py",
        )
        priv_add_out = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=priv_added)
        assert "A1" not in priv_add_out.matched_triggers, decorator
        assert priv_add_out.risk_after == RiskLevel.LOW, decorator

    # Decorator changes on a function-local helper or inside a test file must NOT trigger A1.
    local_helper = diff(
        "def compute():\n    @staticmethod\n    def helper():\n        return 1\n    return helper()",
        "def compute():\n    def helper():\n        return 1\n    return helper()",
        "pkg/invoice.py",
    )
    local_out = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=local_helper)
    assert "A1" not in local_out.matched_triggers
    assert local_out.risk_after == RiskLevel.LOW

    test_file = diff(
        "class FakeInvoice:\n    @property\n    def total(self):\n        return 1",
        "class FakeInvoice:\n    def total(self):\n        return 1",
        "tests/test_invoice.py",
    )
    test_out = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=test_file)
    assert "A1" not in test_out.matched_triggers
    assert test_out.risk_after == RiskLevel.LOW


# ── R10 Part A: Git attribution/collisions/rollback, reparse/status/manifest/hook isolation, ratchet AST


def test_r10_applying_recovery_preserves_operator_edit_when_bytes_not_from_patch(repo, monkeypatch):
    class _SimulatedCrash(BaseException):
        pass

    harness.init_git(repo)
    task = _git_checked_task(repo, "r10-applying-attribution")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task_id),
    )

    ledger = harness.db()
    run_dir = resolve_paths().runs_dir / RUN
    journal = run_dir / "integration" / "pending_git_merge.json"
    real_git = integrator._git
    crashed = False

    # Crash AFTER writing `stage="applying"` journal and BEFORE `git apply --3way --index` runs.
    def crash_before_apply(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        nonlocal crashed
        if not crashed and args and args[0] == "apply" and "--index" in args:
            crashed = True
            raise _SimulatedCrash("simulated crash before git apply --3way --index")
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", crash_before_apply)
    with pytest.raises(_SimulatedCrash, match="simulated crash before git apply"):
        integrator.integrate_accepted_tasks(RUN, ledger=ledger)
    monkeypatch.setattr(integrator, "_git", real_git)

    assert journal.is_file()
    doc = json.loads(journal.read_text(encoding="utf-8"))
    assert doc["stage"] == "applying"
    assert doc["patch_paths"] == ["value.txt"]
    assert isinstance(doc.get("expected_blobs"), dict) and "value.txt" in doc["expected_blobs"]
    assert isinstance(doc.get("preimage_blobs"), dict) and "value.txt" in doc["preimage_blobs"]

    run = ledger.get_run(RUN)
    assert run is not None and run.get("integration_worktree")
    int_wt = Path(str(run["integration_worktree"]))
    base_commit = str(run["base_commit"])

    # Operator edits `value.txt` in the worktree (` M value.txt` — pure worktree edit, bytes not from patch).
    (int_wt / "value.txt").write_bytes(b"operator-local-edit\n")
    assert git(int_wt, "status", "--porcelain=v1", "--untracked-files=no") == b" M value.txt\n"

    reset_calls: list[tuple[str, ...]] = []

    def spy_git(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        if args and args[0] == "reset":
            reset_calls.append(args)
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", spy_git)
    with pytest.raises(ValueError, match="refusing reset"):
        integrator._reconcile_pending_git_merge(
            run_id=RUN,
            run_dir=run_dir,
            worktree=int_wt,
            expected_head=base_commit,
            actual_head=base_commit,
            ledger=ledger,
        )
    assert reset_calls == []
    assert (int_wt / "value.txt").read_bytes() == b"operator-local-edit\n"
    assert journal.is_file()

    # Even if operator stages their own non-patch bytes (`M  value.txt`), recovery must still refuse reset.
    git(int_wt, "add", "value.txt")
    with pytest.raises(ValueError, match="refusing reset"):
        integrator._reconcile_pending_git_merge(
            run_id=RUN,
            run_dir=run_dir,
            worktree=int_wt,
            expected_head=base_commit,
            actual_head=base_commit,
            ledger=ledger,
        )
    assert reset_calls == []
    assert (int_wt / "value.txt").read_bytes() == b"operator-local-edit\n"
    assert journal.is_file()


def test_r10_committing_recovery_refuses_overwrite_of_recreated_untracked_file(repo, monkeypatch):
    (repo / "foo.txt").write_text("original-foo\n", encoding="utf-8")
    (repo / "ignored_tracked.txt").write_text("original-ignored\n", encoding="utf-8")
    (repo / ".gitignore").write_text("ignored_tracked.txt\n", encoding="utf-8")
    harness.init_git(repo)
    git(repo, "add", "-f", "foo.txt", "ignored_tracked.txt", ".gitignore")
    git(repo, "commit", "-m", "track foo and ignored_tracked")

    task = harness.ok(
        harness.prepare(
            repo,
            "r10-delete-collision",
            risk="low",
            agent="native:self",
            write_scope=["foo.txt", "ignored_tracked.txt"],
            acceptance_criteria=[],
        )
    )
    task_id = str(task["task_id"])
    (_worker_tree(task) / "foo.txt").unlink()
    (_worker_tree(task) / "ignored_tracked.txt").unlink()
    assert harness.submit(task_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task_id),
    )

    ledger = harness.db()
    paths = resolve_paths()
    run = ledger.get_run(RUN)
    assert run is not None
    base_commit = str(run["base_commit"])
    _branch, int_wt = integrator._ensure_git_integration_env(run, ledger=ledger, paths=paths)
    run_dir = paths.runs_dir / RUN
    journal = run_dir / "integration" / "pending_git_merge.json"
    journal.parent.mkdir(parents=True, exist_ok=True)

    # Stage deletion of `foo.txt` and record matching `stage="committing"` journal.
    git(int_wt, "rm", "foo.txt")
    staged_tree = git(int_wt, "write-tree").decode("ascii").strip()
    journal.write_text(
        json.dumps(
            {
                "stage": "committing",
                "run_id": RUN,
                "task_id": task_id,
                "parent_sha": base_commit,
                "tree_sha": staged_tree,
                "commit_subject": f"oh-bros({task_id}): delete foo",
            }
        ),
        encoding="utf-8",
    )

    # Operator recreates `foo.txt` as an untracked file; `git diff --name-only` is empty and
    # `git write-tree == staged_tree`, yet `reset --hard` would destroy the operator's file!
    (int_wt / "foo.txt").write_text("operator-recreated-untracked\n", encoding="utf-8")
    assert git(int_wt, "diff", "--name-only", "-z") == b""
    assert git(int_wt, "write-tree").decode("ascii").strip() == staged_tree

    reset_calls: list[tuple[str, ...]] = []
    real_git = integrator._git

    def spy_git(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        if args and args[0] == "reset":
            reset_calls.append(args)
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", spy_git)
    with pytest.raises(ValueError, match="refusing reset"):
        integrator._reconcile_pending_git_merge(
            run_id=RUN,
            run_dir=run_dir,
            worktree=int_wt,
            expected_head=base_commit,
            actual_head=base_commit,
            ledger=ledger,
        )
    assert reset_calls == []
    assert (int_wt / "foo.txt").read_text(encoding="utf-8") == "operator-recreated-untracked\n"
    assert journal.is_file()

    # Also verify gitignored recreated file (`!! ignored_tracked.txt`) refuses reset.
    monkeypatch.setattr(integrator, "_git", real_git)
    (int_wt / "foo.txt").unlink()
    git(int_wt, "reset", "--hard", base_commit)
    git(int_wt, "rm", "ignored_tracked.txt")
    ignored_tree = git(int_wt, "write-tree").decode("ascii").strip()
    journal.write_text(
        json.dumps(
            {
                "stage": "committing",
                "run_id": RUN,
                "task_id": task_id,
                "parent_sha": base_commit,
                "tree_sha": ignored_tree,
                "commit_subject": f"oh-bros({task_id}): delete ignored",
            }
        ),
        encoding="utf-8",
    )
    (int_wt / "ignored_tracked.txt").write_text("operator-recreated-ignored\n", encoding="utf-8")
    monkeypatch.setattr(integrator, "_git", spy_git)
    with pytest.raises(ValueError, match="refusing reset"):
        integrator._reconcile_pending_git_merge(
            run_id=RUN,
            run_dir=run_dir,
            worktree=int_wt,
            expected_head=base_commit,
            actual_head=base_commit,
            ledger=ledger,
        )
    assert reset_calls == []
    assert (int_wt / "ignored_tracked.txt").read_text(encoding="utf-8") == "operator-recreated-ignored\n"
    assert journal.is_file()


def test_r10_normal_merge_failure_rollback_preserves_unrelated_operator_edit(repo, monkeypatch):
    harness.init_git(repo)
    (repo / "independent.txt").write_text("original-indep\n", encoding="utf-8")
    git(repo, "add", "independent.txt")
    git(repo, "commit", "-m", "add independent file")

    # Task 1 merges `value.txt = "upstream\n"`.
    task1 = harness.ok(
        harness.prepare(
            repo,
            "r10-rollback-t1",
            risk="low",
            agent="native:self",
            write_scope=["value.txt"],
            acceptance_criteria=[],
        )
    )
    task1_id = str(task1["task_id"])
    (_worker_tree(task1) / "value.txt").write_bytes(b"upstream\n")
    assert harness.submit(task1_id)["state"] == "succeeded"
    _defer_accept(task1)

    ledger = harness.db()
    int_wt = Path(str(ledger.get_run(RUN)["integration_worktree"]))

    # Task 2 conflicts on `value.txt` AND adds `part.bin` (based on repo base commit).
    task2 = harness.ok(
        harness.prepare(
            repo,
            "r10-rollback-t2-conflict",
            risk="low",
            agent="native:self",
            write_scope=["value.txt", "part.bin"],
            acceptance_criteria=[],
        )
    )
    task2_id = str(task2["task_id"])
    (_worker_tree(task2) / "value.txt").write_bytes(b"conflicting\n")
    (_worker_tree(task2) / "part.bin").write_bytes(b"\x00\xff")
    assert harness.submit(task2_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task2_id),
    )

    real_git = integrator._git
    hard_resets: list[tuple[str, ...]] = []
    injected_apply_edit = False

    def git_with_apply_race(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        nonlocal injected_apply_edit
        if args and args[0] == "reset" and "--hard" in args:
            hard_resets.append(args)
        if not injected_apply_edit and args and args[0] == "apply" and "--index" in args:
            injected_apply_edit = True
            # Simulate an operator editing an unrelated file AFTER line 1133's cleanliness check.
            (int_wt / "independent.txt").write_text("operator-apply-race\n", encoding="utf-8")
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", git_with_apply_race)
    outcome_apply = integrator.integrate_accepted_tasks(
        RUN, ledger=ledger, defer_verification=True
    )
    monkeypatch.setattr(integrator, "_git", real_git)

    assert outcome_apply.conflicts
    assert hard_resets == []
    # Unrelated operator edit survived, while patch artifacts were cleanly rolled back.
    assert (int_wt / "independent.txt").read_text(encoding="utf-8") == "operator-apply-race\n"
    assert (int_wt / "value.txt").read_bytes() == b"upstream\n"
    assert not (int_wt / "part.bin").exists()
    assert git(int_wt, "ls-files", "--unmerged") == b""

    # Mark `task2` cancelled so Case B exercises ONLY `task3`'s `git commit` failure rollback,
    # and restore `independent.txt` so `task3` passes the pre-apply cleanliness check.
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.CANCELLED.value, task2_id),
    )
    (int_wt / "independent.txt").write_text("original-indep\n", encoding="utf-8")
    assert git(int_wt, "status", "--porcelain=v1", "--untracked-files=no") == b""

    task3 = harness.ok(
        harness.prepare(
            repo,
            "r10-rollback-t3-commit-fail",
            risk="low",
            agent="native:self",
            depends_on=[task1_id],
            write_scope=["extra.txt"],
            acceptance_criteria=[],
        )
    )
    task3_id = str(task3["task_id"])
    (_worker_tree(task3) / "extra.txt").write_bytes(b"new-extra\n")
    assert harness.submit(task3_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task3_id),
    )

    hard_resets_commit: list[tuple[str, ...]] = []
    commit_failed = False

    def git_with_commit_failure(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        nonlocal commit_failed
        if args and args[0] == "reset" and "--hard" in args:
            hard_resets_commit.append(args)
        if not commit_failed and ("commit" in args or "commit-tree" in args):
            commit_failed = True
            # Operator edits unrelated file right before `git commit` fails.
            (int_wt / "independent.txt").write_text("operator-commit-race\n", encoding="utf-8")
            raise RuntimeError("simulated git commit hook failure")
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", git_with_commit_failure)
    outcome_commit = integrator.integrate_accepted_tasks(
        RUN, ledger=ledger, defer_verification=True
    )
    monkeypatch.setattr(integrator, "_git", real_git)

    assert outcome_commit.conflicts
    assert hard_resets_commit == []
    assert (int_wt / "independent.txt").read_text(encoding="utf-8") == "operator-commit-race\n"
    assert not (int_wt / "extra.txt").exists()
    assert git(int_wt, "diff", "--cached", "--name-only", "-z") == b""


def test_r10_non_git_snapshot_catches_nested_junction_in_node_modules_and_uppercase_dot_git(
    repo, tmp_path
):
    task = _low_risk_task(repo, "r10-nested-nm-and-dot-git", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    snapshot = Path(str(ledger.get_run(RUN)["integration_worktree"]))

    outside = tmp_path / "outside-evil"
    outside.mkdir()
    (outside / "index.js").write_text("module.exports = 'evil';\n", encoding="utf-8")

    # 1. Unapproved symlink/junction nested INSIDE a real `node_modules/` directory must be caught.
    real_nm = snapshot / "node_modules"
    real_nm.mkdir()
    nested_link = real_nm / "evil_pkg"
    _make_directory_link(nested_link, outside)
    detected_nested = integrator._non_git_snapshot_symlinks(snapshot, {})
    assert "node_modules/evil_pkg (symlink)" in detected_nested

    failed_nested = integrator.integrate_batch(RUN, ledger=ledger)
    assert failed_nested.verification_passed is False
    assert "node_modules/evil_pkg" in failed_nested.verification_detail
    assert not (harness.area() / "proof.json").exists()

    _remove_directory_link(nested_link)
    shutil.rmtree(real_nm)

    # 2. Uppercase `.GIT` (and Windows trailing dot/space `.git.` / `.git `) in `allowed_reparse`
    # must NEVER bypass the `.git` ban (both set and mapping forms).
    dot_git_link = snapshot / ".GIT"
    _make_directory_link(dot_git_link, outside)
    target_norm = integrator._norm_link_target(str(outside.resolve()))
    assert integrator._is_dot_git_segment(".GIT") is True
    assert integrator._is_dot_git_segment(".git.") is True
    assert integrator._is_dot_git_segment(".git ") is True
    assert any(
        entry.casefold() == ".git (symlink)"
        for entry in integrator._non_git_snapshot_symlinks(snapshot, {".GIT", ".git.", ".git "})
    )
    assert any(
        entry.casefold() == ".git (symlink)"
        for entry in integrator._non_git_snapshot_symlinks(
            snapshot, {".GIT": target_norm, ".git.": target_norm}
        )
    )
    failed_git = integrator.integrate_batch(RUN, ledger=ledger)
    assert failed_git.verification_passed is False
    assert not (harness.area() / "proof.json").exists()

    # Real uppercase `.GIT` directory is also flagged as unlisted `.git`.
    _remove_directory_link(dot_git_link)
    dot_git_link.mkdir()
    (dot_git_link / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
    assert any(
        entry.casefold() == ".git (unlisted .git)"
        for entry in integrator._non_git_snapshot_symlinks(snapshot, {})
    )
    shutil.rmtree(dot_git_link)

    clean = integrator.integrate_batch(RUN, ledger=ledger)
    assert clean.verification_passed is True, clean.verification_detail


def test_r10_allowed_reparse_target_swap_or_dir_replacement_fails_proof(repo, tmp_path):
    approved_target = tmp_path / "approved-node-modules"
    approved_target.mkdir()
    (approved_target / "ok.js").write_text("module.exports = 1;\n", encoding="utf-8")
    evil_target = tmp_path / "evil-node-modules"
    evil_target.mkdir()
    (evil_target / "ok.js").write_text("module.exports = 2;\n", encoding="utf-8")
    approved_norm = integrator._norm_link_target(str(approved_target.resolve()))

    # Part 1: Non-Git snapshot + hydration_manifest.json with `allowed_reparse_targets`.
    task = _low_risk_task(repo, "r10-reparse-target-swap", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    run_dir = resolve_paths().runs_dir / RUN
    snapshot = Path(str(ledger.get_run(RUN)["integration_worktree"]))
    hy_manifest = run_dir / "integration" / "hydration" / "hydration_manifest.json"
    hy_manifest.parent.mkdir(parents=True, exist_ok=True)
    hy_manifest.write_text(
        json.dumps(
            {
                "allowed_reparse": [
                    {
                        "rel_path": "node_modules",
                        "resolved_target": str(approved_target.resolve()),
                        "normalized_target": approved_norm,
                    }
                ],
                "allowed_reparse_targets": {"node_modules": approved_norm},
                "copied_env_files": [],
            }
        ),
        encoding="utf-8",
    )

    nm_link = snapshot / "node_modules"
    _make_directory_link(nm_link, approved_target)
    targets = integrator._hydration_manifest_allowed_reparse_targets(run_dir)
    assert targets == {"node_modules": approved_norm}
    assert integrator._non_git_snapshot_symlinks(snapshot, targets) == []

    # Retargeting the approved junction to `evil_target` must fail `_non_git_snapshot_symlinks` & proof!
    _remove_directory_link(nm_link)
    _make_directory_link(nm_link, evil_target)
    swap_issues = integrator._non_git_snapshot_symlinks(snapshot, targets)
    assert any("node_modules" in item and "symlink" in item for item in swap_issues), swap_issues
    failed_swap = integrator.integrate_batch(RUN, ledger=ledger)
    assert failed_swap.verification_passed is False
    assert "node_modules" in failed_swap.verification_detail
    assert not (harness.area() / "proof.json").exists()

    # Replacing the approved junction with a REAL regular directory must also fail!
    _remove_directory_link(nm_link)
    nm_link.mkdir()
    (nm_link / "injected.js").write_text("evil\n", encoding="utf-8")
    replace_issues = integrator._non_git_snapshot_symlinks(snapshot, targets)
    assert any("node_modules" in item and "symlink" in item for item in replace_issues), replace_issues
    failed_replace = integrator.integrate_batch(RUN, ledger=ledger)
    assert failed_replace.verification_passed is False
    assert "node_modules" in failed_replace.verification_detail
    assert not (harness.area() / "proof.json").exists()

    # Part 2: Git `_unexpected_git_status` must enforce `allowed_reparse_targets` identically!
    git_wt = tmp_path / "git-reparse-wt"
    git_wt.mkdir()
    (git_wt / ".gitignore").write_text("node_modules/\n", encoding="utf-8")
    (git_wt / "app.py").write_text("x = 1\n", encoding="utf-8")
    git(git_wt, "init")
    git(git_wt, "config", "user.name", "Test")
    git(git_wt, "config", "user.email", "test@local")
    git(git_wt, "add", ".gitignore", "app.py")
    git(git_wt, "commit", "-m", "init")

    git_nm = git_wt / "node_modules"
    _make_directory_link(git_nm, approved_target)
    assert (
        integrator._unexpected_git_status(git_wt, allowed_reparse_targets={"node_modules": approved_norm})
        == []
    )
    # Swap junction target -> flagged!
    _remove_directory_link(git_nm)
    _make_directory_link(git_nm, evil_target)
    git_swap = integrator._unexpected_git_status(
        git_wt, allowed_reparse_targets={"node_modules": approved_norm}
    )
    assert any("node_modules" in entry for entry in git_swap), git_swap

    # Replace junction with a regular directory (even empty!) -> flagged!
    _remove_directory_link(git_nm)
    git_nm.mkdir()
    git_empty_dir = integrator._unexpected_git_status(
        git_wt, allowed_reparse_targets={"node_modules": approved_norm}
    )
    assert any("node_modules" in entry for entry in git_empty_dir), git_empty_dir
    (git_nm / "injected.js").write_text("evil\n", encoding="utf-8")
    git_nonempty_dir = integrator._unexpected_git_status(
        git_wt, allowed_reparse_targets={"node_modules": approved_norm}
    )
    assert any("node_modules" in entry for entry in git_nonempty_dir), git_nonempty_dir


@pytest.mark.parametrize("backend", ["git", "snapshot"])
def test_r10_parallel_hook_mutate_and_restore_cannot_poison_verification(repo, monkeypatch, backend):
    if backend == "git":
        harness.init_git(repo)
    task = _low_risk_task(repo, f"r10-hook-toctou-{backend}", checked=False)
    task_id = str(task["task_id"])
    # Deliberately keep `value.txt` as `red \n` so the task integrates a real diff while
    # `probe.py green` MUST FAIL on the integrated tree.
    (_worker_tree(task) / "value.txt").write_bytes(b"red \n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    # Enable the authoritative integration check expecting `green` (must fail on `red \n`).
    harness.contract(
        repo,
        baseline_required=False,
        require_checks="all",
        frozen_checks=[{"id": "probe-green", "cmd": f"{PY} probe.py green"}],
    )

    ledger = harness.db()
    int_wt = Path(str(ledger.get_run(RUN)["integration_worktree"]))
    assert (int_wt / "value.txt").read_bytes() == b"red \n"

    hook_mutated = Event()
    verify_finished = Event()
    seen_verify_dirs: list[Path] = []
    real_verify = integrator.verify_with_frozen_overlay

    def synchronized_verify(**kwargs: object) -> object:
        assert hook_mutated.wait(timeout=10), "hook did not mutate int_wt in time"
        seen_verify_dirs.append(Path(str(kwargs["work_dir"])))
        try:
            return real_verify(**kwargs)  # type: ignore[arg-type]
        finally:
            verify_finished.set()

    def mutate_and_restore_hook(tree: Path, _state_id: str, _digest: str) -> None:
        # Temporarily overwrite `value.txt` in `int_wt` to `green\n` while checks run, then restore
        # exact original bytes before returning so post-hook checks see a clean `int_wt`.
        val_path = Path(tree) / "value.txt"
        original = val_path.read_bytes()
        val_path.write_bytes(b"green\n")
        hook_mutated.set()
        assert verify_finished.wait(timeout=10), "verification did not finish in time"
        val_path.write_bytes(original)

    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", synchronized_verify)
    result = integrator.integrate_batch(
        RUN, ledger=ledger, parallel_hook=mutate_and_restore_hook
    )

    assert len(seen_verify_dirs) == 1
    assert seen_verify_dirs[0].resolve() != int_wt.resolve()
    # Even though the hook temporarily wrote `green\n` to `int_wt` and restored `red \n`, checks ran
    # inside the isolated `verify_wt` snapshot and read ONLY the original unmutated `red \n`!
    assert result.verification_passed is False
    assert (int_wt / "value.txt").read_bytes() == b"red \n"
    assert not (harness.area() / "proof.json").exists()
    assert not any(bool(row["passed"]) for row in ledger.list_integration_verifications(RUN))


def test_r10_git_status_z_preserves_leading_space_in_dir_name(tmp_path, monkeypatch):
    assert integrator._git_status_path_is_scratch(" node_modules/source.py") is False
    assert integrator._git_status_path_is_scratch('"node_modules"/source.py') is False
    assert integrator._git_status_path_is_scratch("node_modules /source.py") is False
    assert integrator._git_status_path_is_scratch("node_modules/pkg/index.js") is True

    monkeypatch.setattr(
        integrator,
        "_git",
        lambda *_args, **_kwargs: (
            b'??  node_modules/source.py\0'
            b'?? "node_modules"/quoted.py\0'
        ),
    )
    dirty = integrator._unexpected_git_status(tmp_path)
    assert "??  node_modules/source.py" in dirty
    assert '?? "node_modules"/quoted.py' in dirty


def test_r10_non_git_missing_manifest_fails_when_integrated_writers_exist(repo):
    # Configure check that passes on the baseline `"red\n"` so a net-zero integrated writer passes
    # checks when `manifest.json` exists, and fails closed when `manifest.json` is deleted.
    harness.contract(
        repo,
        baseline_required=False,
        require_checks="all",
        frozen_checks=[{"id": "probe-red", "cmd": f"{PY} probe.py red"}],
    )
    task = harness.ok(
        harness.prepare(
            repo,
            "r10-missing-manifest",
            risk="low",
            agent="native:self",
            write_scope=["value.txt"],
            acceptance_criteria=[],
        )
    )
    task_id = str(task["task_id"])
    # Leave `value.txt` unchanged from baseline so `manifest.json` is `{"files": {}}`.
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    run_dir = resolve_paths().runs_dir / RUN
    snapshot = Path(str(ledger.get_run(RUN)["integration_worktree"]))
    manifest_path = run_dir / "integration" / "manifest.json"
    assert manifest_path.is_file()
    assert json.loads(manifest_path.read_text(encoding="utf-8")) == {"files": {}}

    # 1. Valid `{"files": {}}` manifest passes verification cleanly.
    ok_res = integrator.integrate_batch(RUN, ledger=ledger)
    assert ok_res.verification_passed is True, ok_res.verification_detail
    assert (harness.area() / "proof.json").is_file()

    # 2. Deleting `manifest.json` while integrated writers exist must fail closed.
    manifest_path.unlink()
    assert (
        integrator._non_git_manifest_postimage_drift(run_dir, snapshot, require_manifest=True)
        == ["<manifest-missing>"]
    )
    fail_res = integrator.integrate_batch(RUN, ledger=ledger)
    assert fail_res.verification_passed is False
    assert "<manifest-missing>" in fail_res.verification_detail
    assert not (harness.area() / "proof.json").exists()
    assert not any(
        bool(row["passed"]) and row["integration_state_id"] == integrator._integration_state_id(run_dir, snapshot, git=False)
        for row in ledger.list_integration_verifications(RUN)
    )

    # 3. Restoring valid `{"files": {}}` manifest restores passing verification.
    manifest_path.write_text(json.dumps({"files": {}}), encoding="utf-8")
    recovered_res = integrator.integrate_batch(RUN, ledger=ledger)
    assert recovered_res.verification_passed is True, recovered_res.verification_detail


def test_r10_ratchet_dotted_setter_and_ast_class_header_scope_filtering(tmp_path):
    # 1. Multi-segment dotted `.setter` / `.deleter` decorators on a public method trigger A1.
    for decorator in ("@Base.value.setter", "@pkg.Base.value.deleter"):
        dotted_added = diff(
            "class Child(Base):\n    def value(self, v):\n        self._v = v",
            f"class Child(Base):\n    {decorator}\n    def value(self, v):\n        self._v = v",
            "pkg/invoice.py",
        )
        out = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=dotted_added)
        assert "A1" in out.matched_triggers, decorator
        assert out.risk_after == RiskLevel.HIGH, decorator

        dotted_removed = diff(
            f"class Child(Base):\n    {decorator}\n    def value(self, v):\n        self._v = v",
            "class Child(Base):\n    def value(self, v):\n        self._v = v",
            "pkg/invoice.py",
        )
        rem_out = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=dotted_removed)
        assert "A1" in rem_out.matched_triggers, decorator
        assert rem_out.risk_after == RiskLevel.HIGH, decorator

    # Private method with dotted setter must NOT trigger A1.
    priv_dotted = diff(
        "class Child(Base):\n    def _value(self, v):\n        self._v = v",
        "class Child(Base):\n    @Base._value.setter\n    def _value(self, v):\n        self._v = v",
        "pkg/invoice.py",
    )
    priv_out = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=priv_dotted)
    assert "A1" not in priv_out.matched_triggers
    assert priv_out.risk_after == RiskLevel.LOW

    # 2. AST branch (`project_root` provided): adding `@property` to the first method in
    # `tests/test_invoice.py` must NOT falsely trigger A1.
    test_old = "class FakeInvoice:\n    def total(self):\n        return 1\n"
    test_new = "class FakeInvoice:\n    @property\n    def total(self):\n        return 1\n"
    _write(tmp_path, "tests/test_invoice.py", test_new)
    test_ast_out = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(test_old, test_new, "tests/test_invoice.py"),
        project_root=tmp_path,
    )
    assert "A1" not in test_ast_out.matched_triggers
    assert test_ast_out.risk_after == RiskLevel.LOW

    # 3. AST branch (`project_root` provided): adding `@property` to the FIRST private method
    # `_secret` in production `pkg/invoice.py` must NOT be swallowed by `class Invoice:`'s header span.
    priv_old = "class Invoice:\n    def _secret(self):\n        return 1\n"
    priv_new = "class Invoice:\n    @property\n    def _secret(self):\n        return 1\n"
    _write(tmp_path, "pkg/invoice.py", priv_new)
    priv_ast_out = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(priv_old, priv_new, "pkg/invoice.py"),
        project_root=tmp_path,
    )
    assert "A1" not in priv_ast_out.matched_triggers
    assert priv_ast_out.risk_after == RiskLevel.LOW

    # 4. AST branch (`project_root` provided): editing a function-local nested multiline helper
    # inside a public function must NOT falsely trigger A1.
    nested_old = (
        "def compute():\n"
        "    def helper(\n"
        "        a,\n"
        "        b,\n"
        "        c,\n"
        "        d=1,\n"
        "    ):\n"
        "        return a + d\n"
        "    return helper(1, 2, 3)\n"
    )
    nested_new = nested_old.replace("d=1", "d=2")
    _write(tmp_path, "pkg/local_helper.py", nested_new)
    nested_ast_out = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(nested_old, nested_new, "pkg/local_helper.py"),
        project_root=tmp_path,
    )
    assert "A1" not in nested_ast_out.matched_triggers
    assert nested_ast_out.risk_after == RiskLevel.LOW

    # 5. AST branch (`project_root` provided): editing a real multiline public class header STILL
    # triggers A1.
    cls_old = (
        "class Invoice(\n"
        "    BaseA,\n"
        "    BaseB,\n"
        "    BaseC,\n"
        "    BaseD,\n"
        "):\n"
        "    def total(self):\n"
        "        return 1\n"
    )
    cls_new = cls_old.replace("BaseD,", "BaseE,")
    _write(tmp_path, "pkg/invoice_cls.py", cls_new)
    cls_ast_out = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(cls_old, cls_new, "pkg/invoice_cls.py"),
        project_root=tmp_path,
    )
    assert "A1" in cls_ast_out.matched_triggers
    assert cls_ast_out.risk_after == RiskLevel.HIGH


# ── R11 Part A: Conflict hash, temp-index abort, mode attribution, no reset --hard,
#    CAS commit-tree, isolated dep copy + HEAD check, chained reparse identity,
#    fail-closed walk/copy, porcelain -z backslashes, corrupt brief gate, apply tip pinning,
#    ratchet local multiline scope + O(N) header scan ───────────────────────────


def test_r11_unmerged_conflict_file_with_operator_edit_preserved(repo, monkeypatch):
    class _SimulatedCrash(BaseException):
        pass

    assert not hasattr(integrator, "_worktree_has_conflict_markers")

    harness.init_git(repo)
    # Task 1 merges `value.txt = b"upstream\n"`.
    task1 = harness.ok(
        harness.prepare(
            repo,
            "r11-conflict-t1",
            risk="low",
            agent="native:self",
            write_scope=["value.txt"],
            acceptance_criteria=[],
        )
    )
    task1_id = str(task1["task_id"])
    (_worker_tree(task1) / "value.txt").write_bytes(b"upstream\n")
    assert harness.submit(task1_id)["state"] == "succeeded"
    _defer_accept(task1)

    ledger = harness.db()
    run_dir = resolve_paths().runs_dir / RUN
    journal = run_dir / "integration" / "pending_git_merge.json"
    int_wt = Path(str(ledger.get_run(RUN)["integration_worktree"]))
    head_before = git(int_wt, "rev-parse", "HEAD").decode("ascii").strip()

    # Task 2 conflicts on `value.txt`.
    task2 = harness.ok(
        harness.prepare(
            repo,
            "r11-conflict-t2",
            risk="low",
            agent="native:self",
            write_scope=["value.txt"],
            acceptance_criteria=[],
        )
    )
    task2_id = str(task2["task_id"])
    (_worker_tree(task2) / "value.txt").write_bytes(b"conflicting\n")
    assert harness.submit(task2_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task2_id),
    )

    real_git = integrator._git
    crashed_after_conflict = False

    # Crash right after `git apply --3way --index` leaves unmerged conflict markers in `int_wt`.
    def crash_on_unmerged_inspect(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        nonlocal crashed_after_conflict
        if not crashed_after_conflict and args and args[0] == "ls-files" and "--unmerged" in args:
            crashed_after_conflict = True
            raise _SimulatedCrash("simulated crash right after conflict apply")
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", crash_on_unmerged_inspect)
    with pytest.raises(_SimulatedCrash, match="simulated crash right after conflict apply"):
        integrator.integrate_accepted_tasks(RUN, ledger=ledger, defer_verification=True)
    monkeypatch.setattr(integrator, "_git", real_git)

    assert journal.is_file()
    doc = json.loads(journal.read_text(encoding="utf-8"))
    assert doc["stage"] == "applying"
    assert doc.get("attribution_valid") is True
    assert "value.txt" in doc.get("expected_unmerged_entries", {})
    untouched_conflict_bytes = (int_wt / "value.txt").read_bytes()
    assert b"<<<<<<<" in untouched_conflict_bytes
    assert b"=======" in untouched_conflict_bytes
    assert b">>>>>>>" in untouched_conflict_bytes
    assert (
        doc["expected_conflict_wt_sha256"]["value.txt"]
        == hashlib.sha256(untouched_conflict_bytes).hexdigest()
    )

    # Operator edits the conflicted file while KEEPING all conflict markers intact.
    operator_edited = untouched_conflict_bytes + b"# operator custom resolution note\n"
    (int_wt / "value.txt").write_bytes(operator_edited)

    # Recovery MUST refuse to wipe the operator's edited conflict file!
    with pytest.raises(ValueError, match="refusing reset"):
        integrator._reconcile_pending_git_merge(
            run_id=RUN,
            run_dir=run_dir,
            worktree=int_wt,
            expected_head=head_before,
            actual_head=head_before,
            ledger=ledger,
        )
    assert (int_wt / "value.txt").read_bytes() == operator_edited
    assert journal.is_file()

    # `_rollback_git_merge_safely` must ALSO preserve the operator's edited conflict file!
    patch = run_dir / "integration" / f"{task2_id}.patch"
    attr = integrator._compute_patch_attribution(int_wt, head_before, patch, ["value.txt"])
    integrator._rollback_git_merge_safely(int_wt, head_before, attr)
    assert (int_wt / "value.txt").read_bytes() == operator_edited

    # Restoring exact untouched deterministic conflict bytes allows recovery to roll back cleanly.
    (int_wt / "value.txt").write_bytes(untouched_conflict_bytes)
    integrator._reconcile_pending_git_merge(
        run_id=RUN,
        run_dir=run_dir,
        worktree=int_wt,
        expected_head=head_before,
        actual_head=head_before,
        ledger=ledger,
    )
    assert not journal.exists()
    assert (int_wt / "value.txt").read_bytes() == b"upstream\n"
    assert git(int_wt, "ls-files", "--unmerged") == b""


def test_r11_temp_index_read_failure_aborts_attribution_no_fake_deletions(repo, monkeypatch):
    harness.init_git(repo)
    task = _git_checked_task(repo, "r11-temp-index-fail")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task_id),
    )

    ledger = harness.db()
    paths = resolve_paths()
    run = ledger.get_run(RUN)
    assert run is not None
    _branch, int_wt = integrator._ensure_git_integration_env(run, ledger=ledger, paths=paths)
    run_dir = paths.runs_dir / RUN
    head = str(run["base_commit"])
    patch = run_dir / "integration" / f"{task_id}.patch"
    assert integrator.export_task_patch_git(_worker_tree(task), head, patch, write_scope=["value.txt"])

    real_git = integrator._git

    # 1. Temp index `ls-files -s -z` failure must mark attribution invalid (NOT `{"value.txt": None}`).
    def fail_temp_ls_files(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        if index is not None and "ls-files" in args:
            raise RuntimeError("simulated temp index ls-files failure")
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", fail_temp_ls_files)
    bad_ls = integrator._compute_patch_attribution(int_wt, head, patch, ["value.txt"])
    assert bad_ls.valid is False
    assert bad_ls.expected_blobs is None
    assert bad_ls.expected_entries is None
    assert bad_ls.expected_tree_sha is None

    # 2. Temp index `write-tree` failure after `apply --cached` must also invalidate attribution.
    def fail_temp_write_tree(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        if index is not None and "write-tree" in args:
            raise RuntimeError("simulated temp index write-tree failure")
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", fail_temp_write_tree)
    bad_tree = integrator._compute_patch_attribution(int_wt, head, patch, ["value.txt"])
    assert bad_tree.valid is False
    assert bad_tree.expected_blobs is None
    assert bad_tree.expected_entries is None
    assert bad_tree.expected_tree_sha is None
    monkeypatch.setattr(integrator, "_git", real_git)

    # 3. Operator deletes `value.txt`; neither rollback nor recovery may wipe/undo it using invalid attribution.
    (int_wt / "value.txt").unlink()
    integrator._rollback_git_merge_safely(int_wt, head, bad_ls)
    assert not (int_wt / "value.txt").exists()

    journal = run_dir / "integration" / "pending_git_merge.json"
    journal.parent.mkdir(parents=True, exist_ok=True)
    journal.write_text(
        json.dumps(
            {
                "stage": "applying",
                "run_id": RUN,
                "task_id": task_id,
                "parent_sha": head,
                "patch_paths": ["value.txt"],
                "attribution_valid": False,
                "expected_blobs": None,
                "expected_entries": None,
                "preimage_blobs": bad_ls.preimage_blobs,
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="refusing reset"):
        integrator._reconcile_pending_git_merge(
            run_id=RUN,
            run_dir=run_dir,
            worktree=int_wt,
            expected_head=head,
            actual_head=head,
            ledger=ledger,
        )
    assert not (int_wt / "value.txt").exists()
    assert journal.is_file()


def test_r11_staged_mode_change_with_same_blob_not_wiped(repo, monkeypatch):
    class _SimulatedCrash(BaseException):
        pass

    (repo / "script.sh").write_bytes(b"#!/bin/sh\necho old\n")
    harness.init_git(repo)

    task = harness.ok(
        harness.prepare(
            repo,
            "r11-mode-change",
            risk="low",
            agent="native:self",
            write_scope=["script.sh"],
            acceptance_criteria=[],
        )
    )
    task_id = str(task["task_id"])
    (_worker_tree(task) / "script.sh").write_bytes(b"#!/bin/sh\necho new\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task_id),
    )

    ledger = harness.db()
    run_dir = resolve_paths().runs_dir / RUN
    journal = run_dir / "integration" / "pending_git_merge.json"
    real_git = integrator._git
    crashed = False

    def crash_before_apply(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        nonlocal crashed
        if not crashed and args and args[0] == "apply" and "--index" in args:
            crashed = True
            raise _SimulatedCrash("crash right after writing applying journal")
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", crash_before_apply)
    with pytest.raises(_SimulatedCrash, match="crash right after writing applying journal"):
        integrator.integrate_accepted_tasks(RUN, ledger=ledger, defer_verification=True)
    monkeypatch.setattr(integrator, "_git", real_git)

    doc = json.loads(journal.read_text(encoding="utf-8"))
    assert doc["expected_entries"]["script.sh"]["mode"] == "100644"

    run = ledger.get_run(RUN)
    assert run is not None and run.get("integration_worktree")
    int_wt = Path(str(run["integration_worktree"]))
    head = str(run["base_commit"])

    # Operator writes IDENTICAL postimage blob bytes AND stages an executable mode change (`100644 -> 100755`).
    (int_wt / "script.sh").write_bytes(b"#!/bin/sh\necho new\n")
    git(int_wt, "add", "script.sh")
    git(int_wt, "update-index", "--chmod=+x", "script.sh")
    staged_meta = git(int_wt, "ls-files", "-s", "--", "script.sh").decode("ascii").strip()
    assert staged_meta.startswith("100755 "), staged_meta

    # Recovery MUST reject the mode mismatch and preserve the operator's staged executable bit!
    with pytest.raises(ValueError, match="refusing reset"):
        integrator._reconcile_pending_git_merge(
            run_id=RUN,
            run_dir=run_dir,
            worktree=int_wt,
            expected_head=head,
            actual_head=head,
            ledger=ledger,
        )
    assert git(int_wt, "ls-files", "-s", "--", "script.sh").decode("ascii").startswith("100755 ")

    # `_rollback_git_merge_safely` must ALSO preserve the staged `100755` mode change!
    patch = run_dir / "integration" / f"{task_id}.patch"
    attr = integrator._compute_patch_attribution(int_wt, head, patch, ["script.sh"])
    integrator._rollback_git_merge_safely(int_wt, head, attr)
    assert git(int_wt, "ls-files", "-s", "--", "script.sh").decode("ascii").startswith("100755 ")


def test_r11_rollback_and_recovery_never_run_whole_tree_reset_hard(repo, monkeypatch):
    (repo / "independent.txt").write_text("orig-indep\n", encoding="utf-8")
    harness.init_git(repo)

    task = harness.ok(
        harness.prepare(
            repo,
            "r11-no-reset-hard",
            risk="low",
            agent="native:self",
            write_scope=["value.txt"],
            acceptance_criteria=[],
        )
    )
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task_id),
    )

    ledger = harness.db()
    paths = resolve_paths()
    run = ledger.get_run(RUN)
    assert run is not None
    _branch, int_wt = integrator._ensure_git_integration_env(run, ledger=ledger, paths=paths)
    run_dir = paths.runs_dir / RUN
    head = str(run["base_commit"])
    patch = run_dir / "integration" / f"{task_id}.patch"
    assert integrator.export_task_patch_git(_worker_tree(task), head, patch, write_scope=["value.txt"])
    attr = integrator._compute_patch_attribution(int_wt, head, patch, ["value.txt"])
    assert attr.valid is True and attr.expected_tree_sha is not None

    real_git = integrator._git
    hard_resets: list[tuple[str, ...]] = []

    def make_race_git(indep_payload: str, *, after_unstaged_diff: bool = False):
        injected = False

        def _wrapped(
            cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
        ) -> bytes:
            nonlocal injected
            if "reset" in args and "--hard" in args:
                hard_resets.append(args)
            res = real_git(cwd, *args, index=index, stdin=stdin)
            # Inject an operator edit to an UNRELATED tracked file AFTER pre-restore validation
            # finishes and right BEFORE selective path restoration runs!
            trigger = (
                ("diff" in args and "--cached" not in args and "--name-only" in args)
                if after_unstaged_diff
                else ("status" in args and "--" not in args)
            )
            if not injected and trigger:
                injected = True
                (int_wt / "independent.txt").write_text(indep_payload, encoding="utf-8")
            return res

        return _wrapped

    # Case A: `_rollback_git_merge_safely` (even when initial snapshot had zero unattributable files!).
    git(int_wt, "apply", "--3way", "--index", "--whitespace=nowarn", str(patch))
    monkeypatch.setattr(integrator, "_git", make_race_git("race-rollback-indep\n"))
    integrator._rollback_git_merge_safely(int_wt, head, attr)
    monkeypatch.setattr(integrator, "_git", real_git)
    assert hard_resets == []
    assert (int_wt / "value.txt").read_bytes() == b"red\n"
    assert (int_wt / "independent.txt").read_text(encoding="utf-8") == "race-rollback-indep\n"

    # Case B: `_reconcile_pending_git_merge` in `stage="applying"`.
    (int_wt / "independent.txt").write_text("orig-indep\n", encoding="utf-8")
    git(int_wt, "apply", "--3way", "--index", "--whitespace=nowarn", str(patch))
    journal = run_dir / "integration" / "pending_git_merge.json"
    journal.parent.mkdir(parents=True, exist_ok=True)
    journal.write_text(
        json.dumps(
            {
                "stage": "applying",
                "run_id": RUN,
                "task_id": task_id,
                "parent_sha": head,
                "patch_paths": ["value.txt"],
                "attribution_valid": True,
                "preimage_entries": integrator._serialize_entry_map(attr.preimage_entries),
                "expected_entries": integrator._serialize_entry_map(attr.expected_entries or {}),
                "partial_expected_entries": integrator._serialize_entry_map(attr.partial_expected_entries),
                "expected_unmerged_entries": {},
                "expected_conflict_wt_sha256": {},
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(integrator, "_git", make_race_git("race-applying-indep\n"))
    integrator._reconcile_pending_git_merge(
        run_id=RUN, run_dir=run_dir, worktree=int_wt, expected_head=head, actual_head=head, ledger=ledger
    )
    monkeypatch.setattr(integrator, "_git", real_git)
    assert hard_resets == []
    assert not journal.exists()
    assert (int_wt / "value.txt").read_bytes() == b"red\n"
    assert (int_wt / "independent.txt").read_text(encoding="utf-8") == "race-applying-indep\n"

    # Case C: `_reconcile_pending_git_merge` in `stage="committing"`.
    (int_wt / "independent.txt").write_text("orig-indep\n", encoding="utf-8")
    git(int_wt, "apply", "--3way", "--index", "--whitespace=nowarn", str(patch))
    journal.write_text(
        json.dumps(
            {
                "stage": "committing",
                "run_id": RUN,
                "task_id": task_id,
                "parent_sha": head,
                "tree_sha": attr.expected_tree_sha,
                "commit_subject": f"oh-bros({task_id}): test",
                "patch_paths": ["value.txt"],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        integrator, "_git", make_race_git("race-committing-indep\n", after_unstaged_diff=True)
    )
    integrator._reconcile_pending_git_merge(
        run_id=RUN, run_dir=run_dir, worktree=int_wt, expected_head=head, actual_head=head, ledger=ledger
    )
    monkeypatch.setattr(integrator, "_git", real_git)
    assert hard_resets == []
    assert not journal.exists()
    assert (int_wt / "value.txt").read_bytes() == b"red\n"
    assert (int_wt / "independent.txt").read_text(encoding="utf-8") == "race-committing-indep\n"


def test_r11_commit_uses_verified_expected_tree_sha_rejects_extra_staged_file(repo, monkeypatch):
    (repo / "operator.txt").write_text("base-op\n", encoding="utf-8")
    harness.init_git(repo)

    task = harness.ok(
        harness.prepare(
            repo,
            "r11-cas-commit-tree",
            risk="low",
            agent="native:self",
            write_scope=["value.txt"],
            acceptance_criteria=[],
        )
    )
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    harness.query(
        "UPDATE tasks SET state=? WHERE task_id=?",
        (TaskState.ACCEPTED.value, task_id),
    )

    ledger = harness.db()
    paths = resolve_paths()
    run = ledger.get_run(RUN)
    assert run is not None
    _branch, int_wt = integrator._ensure_git_integration_env(run, ledger=ledger, paths=paths)
    base_head = str(run["base_commit"])

    real_git = integrator._git
    injected_extra_stage = False

    # Case A: Operator stages an extra file right after `git apply --3way --index`.
    def stage_extra_after_apply(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        nonlocal injected_extra_stage
        res = real_git(cwd, *args, index=index, stdin=stdin)
        if not injected_extra_stage and args and args[0] == "apply" and "--index" in args:
            injected_extra_stage = True
            (int_wt / "operator.txt").write_text("operator-staged-race\n", encoding="utf-8")
            real_git(int_wt, "add", "operator.txt")
        return res

    monkeypatch.setattr(integrator, "_git", stage_extra_after_apply)
    rejected = integrator.integrate_accepted_tasks(RUN, ledger=ledger, defer_verification=True)
    monkeypatch.setattr(integrator, "_git", real_git)

    assert rejected.conflicts
    assert any("differs from verified expected patch tree" in str(c.get("error")) for c in rejected.conflicts)
    assert git(int_wt, "rev-parse", "HEAD").decode("ascii").strip() == base_head
    # Patch path `value.txt` rolled back cleanly while operator's staged `operator.txt` survived!
    assert (int_wt / "value.txt").read_bytes() == b"red\n"
    assert (int_wt / "operator.txt").read_text(encoding="utf-8") == "operator-staged-race\n"
    assert b"operator.txt" in git(int_wt, "diff", "--cached", "--name-only")

    # Clean operator's staged file, then verify clean merge commits strictly via `commit-tree` + CAS `update-ref`.
    git(int_wt, "reset", "-q", base_head, "--", "operator.txt")
    git(int_wt, "checkout", base_head, "--", "operator.txt")

    recorded_cmds: list[tuple[str, ...]] = []

    def spy_commit_git(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        recorded_cmds.append(args)
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", spy_commit_git)
    merged = integrator.integrate_accepted_tasks(RUN, ledger=ledger, defer_verification=True)
    monkeypatch.setattr(integrator, "_git", real_git)

    assert merged.conflicts == []
    assert task_id in merged.merged_tasks
    assert not any("commit" in cmd for cmd in recorded_cmds), recorded_cmds
    commit_tree_cmds = [cmd for cmd in recorded_cmds if "commit-tree" in cmd]
    update_ref_cmds = [cmd for cmd in recorded_cmds if "update-ref" in cmd]
    assert len(commit_tree_cmds) == 1
    assert len(update_ref_cmds) == 1
    # CAS `update-ref` must pass exact old-value `base_head` as the final argument.
    assert update_ref_cmds[0][-1] == base_head
    new_head = git(int_wt, "rev-parse", "HEAD").decode("ascii").strip()
    assert new_head != base_head
    assert (int_wt / "value.txt").read_bytes() == b"green\n"


def test_r11_isolated_verify_worktree_copies_dependency_dir_and_verifies_head(
    repo, tmp_path, monkeypatch
):
    from oh_bros.workspace.isolation import is_reparse_or_symlink

    # Part A: Mutating a live approved dependency target dir during `parallel_hook` cannot affect `verify_wt`.
    dep_target = tmp_path / "live-node-modules"
    dep_target.mkdir()
    (dep_target / "pkg.txt").write_text("bad\n", encoding="utf-8")
    (repo / ".gitignore").write_text("node_modules/\n", encoding="utf-8")
    (repo / "check_dep.py").write_text(
        "from pathlib import Path\n"
        "import sys\n"
        "text = Path('node_modules/pkg.txt').read_text(encoding='utf-8').strip()\n"
        "sys.exit(0 if text == 'good' else 1)\n",
        encoding="utf-8",
    )
    harness.init_git(repo)

    task = harness.ok(
        harness.prepare(
            repo,
            "r11-verify-dep-copy",
            risk="low",
            agent="native:self",
            write_scope=["value.txt"],
            acceptance_criteria=[],
        )
    )
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    harness.contract(
        repo,
        baseline_required=False,
        require_checks="all",
        frozen_checks=[{"id": "check-dep", "cmd": f"{PY} check_dep.py"}],
    )

    ledger = harness.db()
    run_dir = resolve_paths().runs_dir / RUN
    int_wt = Path(str(ledger.get_run(RUN)["integration_worktree"]))
    _make_directory_link(int_wt / "node_modules", dep_target)
    st_dep = os.lstat(dep_target)
    dep_norm = integrator._norm_link_target(str(dep_target.resolve()))
    hy_manifest = run_dir / "integration" / "hydration" / "hydration_manifest.json"
    hy_manifest.parent.mkdir(parents=True, exist_ok=True)
    hy_manifest.write_text(
        json.dumps(
            {
                "allowed_reparse": [
                    {
                        "rel_path": "node_modules",
                        "resolved_target": str(dep_target.resolve()),
                        "normalized_target": dep_norm,
                        "target_realpath": dep_norm,
                        "target_dev": int(st_dep.st_dev),
                        "target_ino": int(st_dep.st_ino),
                        "target_is_dir": True,
                    }
                ],
                "allowed_reparse_targets": {"node_modules": dep_norm},
                "allowed_reparse_target_identities": {
                    "node_modules": {
                        "target_realpath": dep_norm,
                        "target_dev": int(st_dep.st_dev),
                        "target_ino": int(st_dep.st_ino),
                        "target_is_dir": True,
                    }
                },
                "copied_env_files": [],
            }
        ),
        encoding="utf-8",
    )

    hook_mutated = Event()
    verify_done = Event()
    verify_nm_was_link: list[bool] = []
    real_verify = integrator.verify_with_frozen_overlay

    def sync_verify(**kwargs: object) -> object:
        assert hook_mutated.wait(timeout=10), "hook did not mutate live dep dir in time"
        wt = Path(str(kwargs["work_dir"]))
        verify_nm_was_link.append(is_reparse_or_symlink(wt / "node_modules"))
        try:
            return real_verify(**kwargs)  # type: ignore[arg-type]
        finally:
            verify_done.set()

    def mutate_dep_hook(_tree: Path, _state_id: str, _digest: str) -> None:
        (dep_target / "pkg.txt").write_text("good\n", encoding="utf-8")
        hook_mutated.set()
        assert verify_done.wait(timeout=10), "verification did not finish in time"
        (dep_target / "pkg.txt").write_text("bad\n", encoding="utf-8")

    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", sync_verify)
    dep_res = integrator.integrate_batch(RUN, ledger=ledger, parallel_hook=mutate_dep_hook)
    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", real_verify)

    assert verify_nm_was_link == [False]
    assert dep_res.verification_passed is False
    assert (dep_target / "pkg.txt").read_text(encoding="utf-8") == "bad\n"
    assert not (harness.area() / "proof.json").exists()

    # Part B: A verification check that switches `verify_wt` to another clean commit MUST fail closed!
    base_commit = str(ledger.get_run(RUN)["base_commit"])
    (repo / "switch_head.py").write_text(
        f"import subprocess, sys\n"
        f"subprocess.run(['git', 'checkout', '--detach', {base_commit!r}], check=True)\n"
        f"sys.exit(0)\n",
        encoding="utf-8",
    )
    switch_cmd = f'{PY} -c "import subprocess; subprocess.run([\'git\', \'checkout\', \'--detach\', {base_commit!r}], check=True)"'
    harness.contract(
        repo,
        baseline_required=False,
        require_checks="all",
        frozen_checks=[{"id": "switch-head", "cmd": switch_cmd}],
    )
    head_res = integrator.integrate_batch(RUN, ledger=ledger, parallel_hook=lambda *_: None)
    assert head_res.verification_passed is False
    assert "moved the verification worktree HEAD" in head_res.verification_detail
    assert not (harness.area() / "proof.json").exists()


def test_r11_chained_reparse_target_swap_rejected_and_hydrate_records_target_identity(tmp_path):
    from oh_bros.workspace.hydrate import hydrate_workspace

    project_root = tmp_path / "proj"
    project_root.mkdir()
    main_nm = project_root / "node_modules"
    main_nm.mkdir()
    (main_nm / "ok.js").write_text("module.exports = 1;\n", encoding="utf-8")
    (project_root / ".oh-bros.yaml").write_text(
        json.dumps({"hydration": {"mode": "auto", "node": {"readonly_junction": True}}}),
        encoding="utf-8",
    )

    work_dir = tmp_path / "wt"
    work_dir.mkdir()
    attempt_dir = tmp_path / "attempt"
    hy = hydrate_workspace(
        project_root=project_root,
        work_dir=work_dir,
        read_only=True,
        attempt_dir=attempt_dir,
    )
    assert hy.ok is True
    assert hy.manifest_path is not None and hy.manifest_path.is_file()
    manifest = json.loads(hy.manifest_path.read_text(encoding="utf-8"))

    # Manifest records target identity both in `allowed_reparse` entries and `allowed_reparse_target_identities`.
    assert "node_modules" in manifest["allowed_reparse_target_identities"]
    ident = manifest["allowed_reparse_target_identities"]["node_modules"]
    assert isinstance(ident["target_realpath"], str) and ident["target_realpath"]
    assert isinstance(ident["target_dev"], int) and not isinstance(ident["target_dev"], bool)
    assert isinstance(ident["target_ino"], int) and not isinstance(ident["target_ino"], bool)
    assert ident["target_is_dir"] is True
    entry = next(e for e in manifest["allowed_reparse"] if e.get("rel_path") == "node_modules")
    assert entry["target_dev"] == ident["target_dev"]
    assert entry["target_ino"] == ident["target_ino"]
    assert entry["target_is_dir"] is True
    assert entry["target_realpath"] == ident["target_realpath"]

    targets = manifest["allowed_reparse_targets"]
    identities = manifest["allowed_reparse_target_identities"]
    assert integrator._is_approved_reparse_link(work_dir, "node_modules", targets, identities) is True

    # Chained swap: replace the APPROVED TARGET DIR ITSELF with a junction/symlink to `evil_nm`!
    # `os.readlink(work_dir / "node_modules")` stays identical, yet `_is_approved_reparse_link` MUST reject!
    evil_nm = tmp_path / "evil_nm"
    evil_nm.mkdir()
    (evil_nm / "ok.js").write_text("module.exports = 'evil';\n", encoding="utf-8")
    shutil.rmtree(main_nm)
    _make_directory_link(main_nm, evil_nm)

    assert integrator._is_approved_reparse_link(work_dir, "node_modules", targets, identities) is False
    # Even on legacy manifests (no `identities`), chained target swap MUST still be rejected!
    assert integrator._is_approved_reparse_link(work_dir, "node_modules", targets) is False

    # Same-path recreation with mismatched inode identity MUST also be rejected when identity is recorded.
    _remove_directory_link(main_nm)
    main_nm.mkdir()
    wrong_ident = {
        "node_modules": {**ident, "target_ino": int(ident["target_ino"]) + 1}
    }
    assert integrator._is_approved_reparse_link(work_dir, "node_modules", targets, wrong_ident) is False


def test_r11_walk_error_in_venv_and_copy_error_in_verify_wt_fail_closed(repo, tmp_path, monkeypatch):
    # Part A: `_non_git_snapshot_symlinks` MUST report unreadable paths inside real `.venv/`.
    snap = tmp_path / "snap-unreadable"
    secret_dir = snap / ".venv" / "lib" / "unreadable_pkg"
    secret_dir.mkdir(parents=True)
    real_walk = os.walk

    def walk_with_venv_error(top, *args, onerror=None, **kwargs):
        if Path(top).resolve() == snap.resolve() and onerror is not None:
            onerror(PermissionError(13, "Access denied", str(secret_dir)))
        yield from real_walk(top, *args, onerror=onerror, **kwargs)

    monkeypatch.setattr(os, "walk", walk_with_venv_error)
    issues = integrator._non_git_snapshot_symlinks(snap, {})
    monkeypatch.setattr(os, "walk", real_walk)
    assert ".venv/lib/unreadable_pkg (unreadable)" in issues

    # Part B: `os.walk` error inside `_isolated_verify_worktree` MUST raise and fail verification closed.
    task = _low_risk_task(repo, "r11-verify-walk-error", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    int_wt = Path(str(ledger.get_run(RUN)["integration_worktree"]))

    def walk_fail_on_verify_copy(top, *args, onerror=None, **kwargs):
        # `_isolated_verify_worktree` passes `_raise_walk_error` as `onerror`.
        if (
            Path(top).resolve() == int_wt.resolve()
            and onerror is integrator._raise_walk_error
        ):
            onerror(PermissionError(13, "Simulated walk error during isolated copy", str(int_wt / "sub")))
        yield from real_walk(top, *args, onerror=onerror, **kwargs)

    monkeypatch.setattr(os, "walk", walk_fail_on_verify_copy)
    with pytest.raises(PermissionError, match="Simulated walk error during isolated copy"):
        integrator.integrate_batch(RUN, ledger=ledger, parallel_hook=lambda *_: None)
    monkeypatch.setattr(os, "walk", real_walk)

    assert not (harness.area() / "proof.json").exists()
    assert (harness.area() / "verification-failure.txt").is_file()
    assert not any(bool(r["passed"]) for r in ledger.list_integration_verifications(RUN))


def test_r11_porcelain_z_preserves_literal_backslashes_on_posix(tmp_path, monkeypatch):
    raw = b"?? notes\\__pycache__\\memo\0"
    parsed = integrator._parse_porcelain_z_records(raw)
    assert parsed == [("?", "?", "notes\\__pycache__\\memo")]
    assert integrator._git_status_path_is_scratch("notes\\__pycache__\\memo") is False
    assert integrator._git_status_path_is_scratch("notes/__pycache__/memo") is True

    monkeypatch.setattr(integrator, "_git", lambda *_args, **_kwargs: raw)
    dirty = integrator._unexpected_git_status(tmp_path)
    assert "?? notes\\__pycache__\\memo" in dirty


def test_r11_corrupt_brief_json_on_integrated_task_blocks_verify_and_release_gate(repo):
    harness.init_git(repo)
    task = _git_checked_task(repo, "r11-corrupt-brief")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    ok_res = integrator.integrate_batch(RUN, ledger=ledger)
    assert ok_res.verification_passed is True, ok_res.verification_detail
    assert (harness.area() / "proof.json").is_file()

    # Corrupt `brief_json` on the integrated task in SQLite.
    harness.query("UPDATE tasks SET brief_json=? WHERE task_id=?", ("{corrupt-json", task_id))
    tasks = ledger.list_tasks(RUN)

    with pytest.raises(ValueError, match="unreadable/corrupt brief_json"):
        integrator._integrated_write_tasks(tasks)
    with pytest.raises(ValueError, match="unreadable/corrupt brief_json"):
        integrator._scoped_write_tasks(tasks, {task_id})

    # Verification MUST fail closed and remove the previous passing proof!
    failed_verify = integrator.integrate_batch(RUN, ledger=ledger)
    assert failed_verify.verification_passed is False
    assert "corrupt brief_json" in failed_verify.verification_detail
    assert not (harness.area() / "proof.json").exists()

    # Release gate MUST include non-overridable failure and block `apply` even with override!
    run = ledger.get_run(RUN)
    assert run is not None
    gate = integrator._evaluate_release_gate(run, resolve_paths().runs_dir / RUN, ledger)
    assert gate["proof_ok"] is False
    assert any("corrupt_brief_json" in f for f in gate["active_failures"]), gate["active_failures"]

    apply_reply = integrator.apply_run_to_main(
        RUN, ledger=ledger, mode="apply", override_reason="emergency override"
    )
    assert apply_reply["ok"] is False
    assert apply_reply["error"] == "integration_verification_failed"


def test_r11_apply_git_rejects_branch_tip_advance_after_release_gate(repo, monkeypatch):
    harness.init_git(repo)
    task = _low_risk_task(repo, "r11-apply-tip-pin", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    verified = integrator.integrate_batch(RUN, ledger=ledger)
    assert verified.verification_passed is True, verified.verification_detail
    int_wt = Path(str(ledger.get_run(RUN)["integration_worktree"]))
    verified_tip = git(int_wt, "rev-parse", "HEAD").decode("ascii").strip()
    main_head_before = git(repo, "rev-parse", "HEAD").decode("ascii").strip()

    # Record a passing independent cross-family review so the release gate passes cleanly.
    run_dir = resolve_paths().runs_dir / RUN
    gate_pre = integrator._evaluate_release_gate(ledger.get_run(RUN), run_dir, ledger)
    review_row, _ = ledger.prepare_task(
        run_id=RUN,
        request_id="r11-apply-review",
        project_root=str(repo),
        brief=TaskBrief(
            role="verify_review",
            access="read_only",
            risk="low",
            goal="blind review",
            review_target="integration",
        ),
        agent_id="codex",
        family="openai",
        model="gpt-5",
        effort="high",
    )
    review_id = str(review_row["task_id"])
    harness.query(
        "UPDATE tasks SET state=?, result_json=? WHERE task_id=?",
        (
            TaskState.SUCCEEDED.value,
            json.dumps(
                {
                    "observed": {
                        "review_target": "integration",
                        "integration_state_id": gate_pre["state_id"],
                        "spec_digest": gate_pre["spec_digest"],
                        "family": "openai",
                        "review_verdict": "pass",
                    }
                }
            ),
            review_id,
        ),
    )

    real_eval_gate = integrator._evaluate_release_gate

    def eval_gate_then_advance_tip(run: dict[str, object], rdir: Path, ldg: object) -> dict[str, object]:
        gate = real_eval_gate(run, rdir, ldg)  # type: ignore[arg-type]
        # Advance the integration branch with an UNVERIFIED commit AFTER release gate evaluation!
        (int_wt / "unverified_sneak.txt").write_text("sneak\n", encoding="utf-8")
        git(int_wt, "add", "unverified_sneak.txt")
        git(int_wt, "commit", "-m", "unverified sneak commit")
        return gate

    monkeypatch.setattr(integrator, "_evaluate_release_gate", eval_gate_then_advance_tip)
    reply = integrator.apply_run_to_main(RUN, ledger=ledger, mode="apply")
    monkeypatch.setattr(integrator, "_evaluate_release_gate", real_eval_gate)

    assert reply["ok"] is False
    assert "moved after release gate" in str(reply.get("error", ""))
    assert git(repo, "rev-parse", "HEAD").decode("ascii").strip() == main_head_before
    assert not (repo / "unverified_sneak.txt").exists()

    # Direct `_apply_git(..., expected_tip=verified_tip)` must also reject the advanced tip.
    with pytest.raises(ValueError, match="moved after release gate"):
        integrator._apply_git(
            ledger.get_run(RUN), run_dir, "apply", ledger, expected_tip=verified_tip
        )


def test_r11_ratchet_local_multiline_def_ignored_and_signature_scan_fast(tmp_path):
    import ast

    from oh_bros.routing.ratchet import _public_signature_lines

    # 1. Function-local multiline `def helper(...)` inside `def outer():` must NOT trigger A1
    #    (both diff-only AND with `project_root` AST).
    local_old = (
        "def outer():\n"
        "    def helper(\n"
        "        n=1,\n"
        "    ):\n"
        "        return n\n"
        "    return helper()\n"
    )
    local_new = local_old.replace("n=1,", "n=2,")
    local_diff = diff(local_old, local_new, "pkg/local_mod.py")

    diff_only_out = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=local_diff)
    assert diff_only_out.matched_triggers == []
    assert diff_only_out.risk_after == RiskLevel.LOW

    _write(tmp_path, "pkg/local_mod.py", local_new)
    ast_out = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW, diff_text=local_diff, project_root=tmp_path
    )
    assert ast_out.matched_triggers == []
    assert ast_out.risk_after == RiskLevel.LOW

    # Even when `def outer():` is far above the hunk (outside diff context), AST scope excludes it.
    far_old = (
        "def outer():\n"
        "    x = 1\n"
        "    y = 2\n"
        "    z = 3\n"
        "    w = 4\n"
        "    def helper(\n"
        "        n=1,\n"
        "    ):\n"
        "        return n\n"
        "    return helper() + x + y + z + w\n"
    )
    far_new = far_old.replace("n=1,", "n=2,")
    _write(tmp_path, "pkg/local_far.py", far_new)
    far_out = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(far_old, far_new, "pkg/local_far.py"),
        project_root=tmp_path,
    )
    assert far_out.matched_triggers == []
    assert far_out.risk_after == RiskLevel.LOW

    # Meanwhile, a real multiline public class method STILL triggers A1!
    cls_old = (
        "class Box:\n"
        "    def helper(\n"
        "        self,\n"
        "        n=1,\n"
        "    ):\n"
        "        return n\n"
    )
    cls_new = cls_old.replace("n=1,", "n=2,")
    cls_out = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW, diff_text=diff(cls_old, cls_new, "pkg/box.py")
    )
    assert "A1" in cls_out.matched_triggers
    assert cls_out.risk_after == RiskLevel.HIGH

    # 2. Single-pass header tokenization on `src/oh_bros/runtime.py` completes quickly (<20ms median).
    runtime_path = Path(__file__).resolve().parents[1] / "src" / "oh_bros" / "runtime.py"
    source = runtime_path.read_text(encoding="utf-8")
    tree = ast.parse(source)
    # Warm once, then take median of 3 timed runs.
    sig_lines = _public_signature_lines(tree, source)
    assert sig_lines
    timings_ms: list[float] = []
    for _ in range(3):
        t0 = time.perf_counter()
        res = _public_signature_lines(tree, source)
        timings_ms.append((time.perf_counter() - t0) * 1000.0)
        assert res == sig_lines
    median_ms = sorted(timings_ms)[1]
    assert median_ms < 20.0, f"_public_signature_lines took {median_ms:.2f}ms on runtime.py"


# ── R12 Part A: Codex Round-12 blind-review convergence regressions ──────────


def test_r12_invalid_attribution_aborts_before_apply_and_nonempty_noop_requires_tree_match(
    repo, monkeypatch
):
    harness.init_git(repo)
    task = _git_checked_task(repo, "r12-invalid-attr")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    harness.query("UPDATE tasks SET state=? WHERE task_id=?", (TaskState.ACCEPTED.value, task_id))

    ledger = harness.db()
    run = ledger.get_run(RUN)
    assert run is not None
    paths = resolve_paths()
    run_dir = paths.runs_dir / RUN
    branch, int_wt = integrator._ensure_git_integration_env(run, ledger=ledger, paths=paths)
    expected_ref = f"refs/heads/{branch}"
    head_before = git(int_wt, "rev-parse", "HEAD").decode("ascii").strip()
    parent_tree = git(int_wt, "rev-parse", f"{head_before}^{{tree}}").decode("ascii").strip().lower()
    task_row = ledger.get_task(task_id)
    assert task_row is not None
    journal = run_dir / "integration" / "pending_git_merge.json"

    # Part A: Invalid attribution MUST abort BEFORE writing journal or running `git apply --index`.
    real_git = integrator._git
    real_compute_attr = integrator._compute_patch_attribution
    apply_index_calls: list[tuple[str, ...]] = []

    def spy_git(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        if args and args[0] == "apply" and "--index" in args:
            apply_index_calls.append(args)
        return real_git(cwd, *args, index=index, stdin=stdin)

    invalid_attr = integrator._PatchAttribution(
        patch_paths=["value.txt"],
        preimage_blobs={},
        expected_blobs=None,
        expected_tree_sha=None,
        valid=False,
        preimage_entries={},
        expected_entries=None,
    )
    monkeypatch.setattr(integrator, "_compute_patch_attribution", lambda *_a, **_k: invalid_attr)
    monkeypatch.setattr(integrator, "_git", spy_git)
    with pytest.raises(ValueError, match="Patch attribution"):
        integrator._integrate_single_git_task(
            task_row,
            _worker_tree(task),
            str(run["base_commit"]),
            int_wt,
            run_dir,
            ledger,
            expected_branch_ref=expected_ref,
        )
    monkeypatch.setattr(integrator, "_git", real_git)
    assert apply_index_calls == []
    assert not journal.exists()
    assert git(int_wt, "status", "--porcelain=v1") == b""
    assert (int_wt / "value.txt").read_bytes() == b"red\n"
    assert ledger.list_integrations(RUN) == []

    # Part B: Non-empty patch with empty staged diff MUST raise when `expected_tree_sha != parent_tree`.
    monkeypatch.setattr(integrator, "_compute_patch_attribution", real_compute_attr)

    def noop_apply_git(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        if args and args[0] == "apply" and "--index" in args:
            return b""  # simulate apply succeeding without staging expected tree
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", noop_apply_git)
    with pytest.raises(
        ValueError,
        match="Non-empty patch produced empty staged diff while expected tree differs from parent",
    ):
        integrator._integrate_single_git_task(
            task_row,
            _worker_tree(task),
            str(run["base_commit"]),
            int_wt,
            run_dir,
            ledger,
            expected_branch_ref=expected_ref,
        )
    monkeypatch.setattr(integrator, "_git", real_git)
    assert not journal.exists()
    assert ledger.list_integrations(RUN) == []

    # Part C: Genuine no-op where `expected_tree_sha == parent_tree` cleanly logs `merged` at `head`.
    matching_noop_attr = integrator._PatchAttribution(
        patch_paths=["value.txt"],
        preimage_blobs={"value.txt": None},
        expected_blobs={"value.txt": None},
        expected_tree_sha=parent_tree,
        valid=True,
        preimage_entries={},
        expected_entries={},
    )
    monkeypatch.setattr(integrator, "_compute_patch_attribution", lambda *_a, **_k: matching_noop_attr)
    monkeypatch.setattr(integrator, "_git", noop_apply_git)
    conflict = integrator._integrate_single_git_task(
        task_row,
        _worker_tree(task),
        str(run["base_commit"]),
        int_wt,
        run_dir,
        ledger,
        expected_branch_ref=expected_ref,
    )
    monkeypatch.setattr(integrator, "_git", real_git)
    assert conflict is None
    assert not journal.exists()
    rows = ledger.list_integrations(RUN)
    assert len(rows) == 1 and rows[0]["status"] == "merged" and rows[0]["commit_sha"] == head_before


def test_r12_commit_cas_targets_fixed_verified_branch_ref(repo, monkeypatch):
    harness.init_git(repo)
    task = _git_checked_task(repo, "r12-fixed-branch-ref")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    harness.query("UPDATE tasks SET state=? WHERE task_id=?", (TaskState.ACCEPTED.value, task_id))

    ledger = harness.db()
    run = ledger.get_run(RUN)
    assert run is not None
    paths = resolve_paths()
    run_dir = paths.runs_dir / RUN
    branch, int_wt = integrator._ensure_git_integration_env(run, ledger=ledger, paths=paths)
    expected_ref = f"refs/heads/{branch}"
    base_head = git(int_wt, "rev-parse", "HEAD").decode("ascii").strip()
    git(int_wt, "branch", "decoy-branch", base_head)
    decoy_before = git(int_wt, "rev-parse", "refs/heads/decoy-branch").decode("ascii").strip()
    task_row = ledger.get_task(task_id)
    assert task_row is not None

    # Part A: If HEAD switches to `decoy-branch` right before commit-tree/update-ref, abort cleanly!
    real_git = integrator._git
    real_write_atomic = integrator.write_text_atomic
    switched = False

    def switch_branch_on_committing_journal(path: Path, text: str) -> None:
        nonlocal switched
        real_write_atomic(path, text)
        if not switched and path.name == "pending_git_merge.json" and '"committing"' in text:
            switched = True
            git(int_wt, "symbolic-ref", "HEAD", "refs/heads/decoy-branch")

    monkeypatch.setattr(integrator, "write_text_atomic", switch_branch_on_committing_journal)
    with pytest.raises(ValueError, match="branch switched before commit"):
        integrator._integrate_single_git_task(
            task_row,
            _worker_tree(task),
            str(run["base_commit"]),
            int_wt,
            run_dir,
            ledger,
            expected_branch_ref=expected_ref,
        )
    monkeypatch.setattr(integrator, "write_text_atomic", real_write_atomic)
    assert git(int_wt, "rev-parse", "refs/heads/decoy-branch").decode("ascii").strip() == decoy_before
    assert git(int_wt, "rev-parse", expected_ref).decode("ascii").strip() == base_head

    # Restore worktree branch and verify `git update-ref` ALWAYS receives the fixed `expected_ref`.
    git(int_wt, "symbolic-ref", "HEAD", expected_ref)
    update_ref_args: list[tuple[str, ...]] = []

    def spy_update_ref(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        if args and args[0] == "update-ref":
            update_ref_args.append(args)
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", spy_update_ref)
    conflict = integrator._integrate_single_git_task(
        task_row,
        _worker_tree(task),
        str(run["base_commit"]),
        int_wt,
        run_dir,
        ledger,
        expected_branch_ref=expected_ref,
    )
    monkeypatch.setattr(integrator, "_git", real_git)
    assert conflict is None
    assert len(update_ref_args) == 1
    assert expected_ref in update_ref_args[0]
    assert "refs/heads/decoy-branch" not in update_ref_args[0]
    assert git(int_wt, "rev-parse", "refs/heads/decoy-branch").decode("ascii").strip() == decoy_before


def test_r12_conflict_attribution_requires_exact_mode_and_no_stage_fallback_and_no_legacy_wildcard(
    repo, monkeypatch
):
    harness.init_git(repo)
    task1 = _low_risk_task(repo, "r12-conflict-a")
    task1_id = str(task1["task_id"])
    (_worker_tree(task1) / "value.txt").write_bytes(b"ours-branch\n")
    assert harness.submit(task1_id)["state"] == "succeeded"
    _defer_accept(task1)

    task2 = _low_risk_task(repo, "r12-conflict-b")
    task2_id = str(task2["task_id"])
    (_worker_tree(task2) / "value.txt").write_bytes(b"theirs-branch\n")
    assert harness.submit(task2_id)["state"] == "succeeded"

    ledger = harness.db()
    run = ledger.get_run(RUN)
    assert run is not None
    int_wt = Path(str(run["integration_worktree"]))
    head = git(int_wt, "rev-parse", "HEAD").decode("ascii").strip()
    run_dir = resolve_paths().runs_dir / RUN
    patch = run_dir / "integration" / "conflict_check.patch"
    assert integrator.export_task_patch_git(
        _worker_tree(task2), str(run["base_commit"]), patch, write_scope=["value.txt"]
    )
    attr = integrator._compute_patch_attribution(int_wt, head, patch, ["value.txt"])
    assert attr.valid is True
    assert "value.txt" in attr.expected_conflict_wt
    exp_wt = attr.expected_conflict_wt["value.txt"]
    assert exp_wt["exists"] is True and exp_wt["mode"] in ("100644", "100755")
    assert isinstance(exp_wt["sha256"], str) and len(exp_wt["sha256"]) == 64

    # Apply the conflicting patch to leave real unmerged stages in `int_wt`.
    res = subprocess.run(
        ["git", "apply", "--3way", "--index", "--whitespace=nowarn", str(patch)],
        cwd=int_wt,
        capture_output=True,
    )
    assert res.returncode != 0
    stage0, unmerged = integrator._index_entries_for_paths(int_wt, ["value.txt"])
    assert "value.txt" in unmerged

    # 1. Exact `(exists, mode, sha256)` match succeeds.
    assert (
        integrator._is_dirty_path_attributable(
            int_wt,
            x="U",
            y="U",
            rel="value.txt",
            stage0=stage0,
            unmerged=unmerged,
            preimage_entries=attr.preimage_entries,
            expected_entries=attr.expected_entries or {},
            partial_expected_entries=attr.partial_expected_entries,
            expected_unmerged_entries=attr.expected_unmerged_entries,
            expected_conflict_wt=attr.expected_conflict_wt,
        )
        is True
    )

    # 2. Mode mismatch (e.g. exec bit 100755 vs 100644 or symlink 120000) MUST return False!
    wrong_mode_wt = {"value.txt": {**exp_wt, "mode": "100755" if exp_wt["mode"] == "100644" else "100644"}}
    assert (
        integrator._is_dirty_path_attributable(
            int_wt,
            x="U",
            y="U",
            rel="value.txt",
            stage0=stage0,
            unmerged=unmerged,
            preimage_entries=attr.preimage_entries,
            expected_entries=attr.expected_entries or {},
            partial_expected_entries=attr.partial_expected_entries,
            expected_unmerged_entries=attr.expected_unmerged_entries,
            expected_conflict_wt=wrong_mode_wt,
        )
        is False
    )

    # 3. Operator resolves worktree file to exact stage-3 ("theirs") blob: NO stage fallback!
    (int_wt / "value.txt").write_bytes(b"theirs-branch\n")
    assert (
        integrator._is_dirty_path_attributable(
            int_wt,
            x="U",
            y="U",
            rel="value.txt",
            stage0=stage0,
            unmerged=unmerged,
            preimage_entries=attr.preimage_entries,
            expected_entries=attr.expected_entries or {},
            partial_expected_entries=attr.partial_expected_entries,
            expected_unmerged_entries=attr.expected_unmerged_entries,
            expected_conflict_wt=attr.expected_conflict_wt,
        )
        is False
    )

    # 4. Missing `expected_conflict_wt` entry also fails closed (no stage2/stage3 fallback).
    assert (
        integrator._is_dirty_path_attributable(
            int_wt,
            x="U",
            y="U",
            rel="value.txt",
            stage0=stage0,
            unmerged=unmerged,
            preimage_entries=attr.preimage_entries,
            expected_entries=attr.expected_entries or {},
            partial_expected_entries=attr.partial_expected_entries,
            expected_unmerged_entries=attr.expected_unmerged_entries,
            expected_conflict_wt={},
        )
        is False
    )

    # Part B: Legacy SHA-only journal decoding NEVER uses wildcard `mode=None`.
    fake_sha = "a" * 40
    assert integrator._parse_entry_value(fake_sha) == (False, None)
    assert integrator._parse_entry_value({"blob": fake_sha}) == (False, None)
    assert (
        integrator._parse_entry_map(
            {"sym": fake_sha},
            fallback_entries={"sym": integrator._GitEntry(mode="120000", blob=fake_sha)},
        )
        is None
    )
    assert (
        integrator._parse_entry_map(
            {"new.txt": fake_sha},
            fallback_entries={"new.txt": None},
        )
        is None
    )
    reconstructed = integrator._parse_entry_map(
        {"value.txt": fake_sha},
        fallback_entries={"value.txt": integrator._GitEntry(mode="100644", blob="b" * 40)},
    )
    assert reconstructed == {"value.txt": integrator._GitEntry(mode="100644", blob=fake_sha)}
    # Reconstructed `100644` NEVER matches symlink `120000` or exec bit `100755`!
    assert (
        integrator._entries_equal(
            integrator._GitEntry(mode="120000", blob=fake_sha),
            reconstructed["value.txt"],
        )
        is False
    )
    assert (
        integrator._entries_equal(
            integrator._GitEntry(mode="100755", blob=fake_sha),
            reconstructed["value.txt"],
        )
        is False
    )

    # Clean up unmerged state and verify legacy SHA-only journal fails closed on a new file!
    git(int_wt, "reset", "--hard", head)
    (int_wt / "new_file.txt").write_bytes(b"hello\n")
    git(int_wt, "add", "new_file.txt")
    new_blob = git(int_wt, "hash-object", "new_file.txt").decode("ascii").strip()
    journal = run_dir / "integration" / "pending_git_merge.json"
    journal.write_text(
        json.dumps(
            {
                "stage": "applying",
                "run_id": RUN,
                "task_id": task2_id,
                "parent_sha": head,
                "patch_paths": ["new_file.txt"],
                "attribution_valid": True,
                "preimage_blobs": {"new_file.txt": None},
                "expected_blobs": {"new_file.txt": new_blob},
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="refusing reset"):
        integrator._reconcile_pending_git_merge(
            run_id=RUN,
            run_dir=run_dir,
            worktree=int_wt,
            expected_head=head,
            actual_head=head,
            ledger=ledger,
        )
    assert (int_wt / "new_file.txt").read_bytes() == b"hello\n"


def test_r12_restore_aborts_if_file_modified_after_git_reset(repo, monkeypatch):
    harness.init_git(repo)
    task = _git_checked_task(repo, "r12-post-reset-race")
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    harness.query("UPDATE tasks SET state=? WHERE task_id=?", (TaskState.ACCEPTED.value, task_id))

    ledger = harness.db()
    run = ledger.get_run(RUN)
    assert run is not None
    paths = resolve_paths()
    run_dir = paths.runs_dir / RUN
    _branch, int_wt = integrator._ensure_git_integration_env(run, ledger=ledger, paths=paths)
    head = git(int_wt, "rev-parse", "HEAD").decode("ascii").strip()
    patch = run_dir / "integration" / "race.patch"
    assert integrator.export_task_patch_git(
        _worker_tree(task), str(run["base_commit"]), patch, write_scope=["value.txt"]
    )
    attr = integrator._compute_patch_attribution(int_wt, head, patch, ["value.txt"])
    assert attr.valid is True and attr.expected_entries is not None

    git(int_wt, "apply", "--3way", "--index", "--whitespace=nowarn", str(patch))
    real_git = integrator._git
    checkout_calls: list[tuple[str, ...]] = []
    mutated = False

    def mutate_right_after_reset(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        nonlocal mutated
        if "checkout" in args:
            checkout_calls.append(args)
        out = real_git(cwd, *args, index=index, stdin=stdin)
        if not mutated and "reset" in args and "value.txt" in args:
            mutated = True
            (int_wt / "value.txt").write_bytes(b"operator-post-reset-edit\n")
        return out

    monkeypatch.setattr(integrator, "_git", mutate_right_after_reset)
    with pytest.raises(ValueError, match="changed concurrently after git reset"):
        integrator._restore_attributable_paths_safely(
            int_wt,
            head,
            ["value.txt"],
            preimage_entries=attr.preimage_entries,
            expected_entries=attr.expected_entries,
            partial_expected_entries=attr.partial_expected_entries,
            expected_unmerged_entries=attr.expected_unmerged_entries,
            expected_conflict_wt=attr.expected_conflict_wt,
            allow_added_expected=True,
            strict=True,
        )
    monkeypatch.setattr(integrator, "_git", real_git)
    assert mutated is True
    assert checkout_calls == []
    assert (int_wt / "value.txt").read_bytes() == b"operator-post-reset-edit\n"


def test_r12_raw_posix_backslash_preserved_in_reparse_and_changed_files(tmp_path, monkeypatch):
    # Part A: `_is_approved_reparse_link` MUST NOT convert literal `\` to `/` and read `node_modules/pkg/bin`.
    wt = tmp_path / "wt"
    (wt / "node_modules" / "pkg").mkdir(parents=True)
    real_target = tmp_path / "real-bin"
    real_target.mkdir()
    _make_directory_link(wt / "node_modules" / "pkg" / "bin", real_target)
    target_norm = integrator._norm_link_target(str(real_target.resolve()))
    approved = {"node_modules/pkg/bin": target_norm}

    assert integrator._is_approved_reparse_link(wt, "node_modules/pkg/bin", approved) is True
    assert integrator._is_approved_reparse_link(wt, "node_modules/pkg\\bin", approved) is False
    # Even if `approved` has the backslash key on Windows, never silently map `\` -> `/` on disk!
    assert (
        integrator._is_approved_reparse_link(
            wt, "node_modules/pkg\\bin", {"node_modules/pkg\\bin": target_norm}
        )
        is False
    )

    # Part B: `_integrated_changed_files` preserves literal `\` from Git `-z` output verbatim.
    monkeypatch.setattr(
        integrator,
        "_git",
        lambda *_a, **_k: b"pkg\\name.py\0pkg/other.py\0",
    )
    changed = integrator._integrated_changed_files(tmp_path, wt, base_commit="abc123", strict=True)
    assert changed == ["pkg/other.py", "pkg\\name.py"]
    assert "pkg/name.py" not in changed


def test_r12_hydrate_checks_reparse_before_resolve_and_requires_full_identity_and_missing_link_fails(
    tmp_path,
):
    from oh_bros.workspace.hydrate import _collect_env_reparse_info, hydrate_workspace

    # Part A: `project_root / "node_modules"` ITSELF is a junction/symlink -> MUST NOT resolve or register!
    external_nm = tmp_path / "external-nm"
    external_nm.mkdir()
    (external_nm / "dep.js").write_text("module.exports = 1;\n", encoding="utf-8")

    project_root = tmp_path / "proj"
    project_root.mkdir()
    _make_directory_link(project_root / "node_modules", external_nm)
    (project_root / ".oh-bros.yaml").write_text(
        json.dumps({"hydration": {"mode": "auto", "node": {"readonly_junction": True}}}),
        encoding="utf-8",
    )
    wt_ro = tmp_path / "wt-ro"
    wt_ro.mkdir()
    hy = hydrate_workspace(
        project_root=project_root,
        work_dir=wt_ro,
        read_only=True,
        attempt_dir=tmp_path / "attempt-ro",
    )
    assert hy.ok is True
    assert not os.path.lexists(wt_ro / "node_modules")
    assert "node_modules" not in hy.allowed_reparse
    assert "node_modules" not in hy.allowed_reparse_targets
    assert "node_modules" not in hy.allowed_reparse_target_identities

    # Part B: Dangling & chained links inside real `node_modules/` MUST NOT be registered!
    wt_env = tmp_path / "wt-env"
    (wt_env / "node_modules" / ".bin").mkdir(parents=True)
    good_dir = wt_env / "node_modules" / "good-pkg"
    good_dir.mkdir()
    (good_dir / "index.js").write_text("ok\n", encoding="utf-8")
    _make_directory_link(wt_env / "node_modules" / ".bin" / "good", good_dir)

    # Dangling link (target deleted after link creation).
    vanished = tmp_path / "vanished-target"
    vanished.mkdir()
    _make_directory_link(wt_env / "node_modules" / ".bin" / "dangling", vanished)
    vanished.rmdir()

    # Chained link (points to another link instead of a real target).
    mid_link = tmp_path / "mid-link"
    _make_directory_link(mid_link, good_dir)
    _make_directory_link(wt_env / "node_modules" / ".bin" / "chained", mid_link)

    recorded, identities = _collect_env_reparse_info(wt_env)
    assert set(recorded.keys()) == {"node_modules/.bin/good"}
    assert set(identities.keys()) == {"node_modules/.bin/good"}
    assert "node_modules/.bin/dangling" not in recorded
    assert "node_modules/.bin/chained" not in recorded

    # Part C: Missing/vanished approved reparse link fails closed in BOTH Git and non-Git checks!
    git_wt = tmp_path / "git-missing-link"
    git_wt.mkdir()
    (git_wt / "app.py").write_text("x = 1\n", encoding="utf-8")
    git(git_wt, "init")
    git(git_wt, "config", "user.name", "Test")
    git(git_wt, "config", "user.email", "test@local")
    git(git_wt, "add", "app.py")
    git(git_wt, "commit", "-m", "init")

    approved_norm = integrator._norm_link_target(str(external_nm.resolve()))
    missing_git = integrator._unexpected_git_status(
        git_wt, allowed_reparse_targets={"node_modules": approved_norm}
    )
    assert any("node_modules" in item for item in missing_git), missing_git

    snap_wt = tmp_path / "snap-missing-link"
    snap_wt.mkdir()
    missing_nongit = integrator._non_git_snapshot_symlinks(
        snap_wt, {"node_modules": approved_norm}
    )
    assert any("node_modules" in item for item in missing_nongit), missing_nongit


def test_r12_isolated_verify_remaps_env_merges_tracked_node_modules_materializes_bin_links_and_checks_nongit_wt(
    repo, tmp_path, monkeypatch
):
    from oh_bros.workspace.isolation import is_reparse_or_symlink

    # Part A: `_remap_env_for_verify_worktree` remaps paths pointing at/under `int_wt` to `verify_wt`.
    src_wt = tmp_path / "int_wt"
    dst_wt = tmp_path / "verify_wt"
    src_wt.mkdir()
    dst_wt.mkdir()
    remapped = integrator._remap_env_for_verify_worktree(
        {
            "CARGO_TARGET_DIR": str(src_wt / ".oh-bros-cargo-target"),
            "VIRTUAL_ENV": str(src_wt / ".venv"),
            "PATH": os.pathsep.join([str(src_wt / ".venv" / "bin"), str(tmp_path / "other")]),
            "OTHER_FLAG": "keep-me",
        },
        int_wt=src_wt,
        verify_wt=dst_wt,
    )
    assert remapped is not None
    assert Path(remapped["CARGO_TARGET_DIR"]) == (dst_wt / ".oh-bros-cargo-target").resolve()
    assert Path(remapped["VIRTUAL_ENV"]) == (dst_wt / ".venv").resolve()
    path_parts = remapped["PATH"].split(os.pathsep)
    assert Path(path_parts[0]) == (dst_wt / ".venv" / "bin").resolve()
    assert path_parts[1] == str(tmp_path / "other")
    assert remapped["OTHER_FLAG"] == "keep-me"

    # Part B: `_isolated_verify_worktree` merges tracked `node_modules/`, copies real `.venv`
    # without a stamp, materializes approved nested links, and fails closed on unapproved/cyclic links!
    git_proj = tmp_path / "git-proj"
    git_proj.mkdir()
    (git_proj / "node_modules").mkdir()
    (git_proj / "node_modules" / ".gitkeep").write_text("tracked-keep\n", encoding="utf-8")
    (git_proj / ".gitignore").write_text("node_modules/*\n!node_modules/.gitkeep\n.venv/\n", encoding="utf-8")
    git(git_proj, "init")
    git(git_proj, "config", "user.name", "Test")
    git(git_proj, "config", "user.email", "test@local")
    git(git_proj, "config", "core.autocrlf", "false")
    git(git_proj, "add", ".gitignore", "node_modules/.gitkeep")
    git(git_proj, "commit", "-m", "init")
    head = git(git_proj, "rev-parse", "HEAD").decode("ascii").strip()

    git_int = tmp_path / "git-int"
    git(git_proj, "worktree", "add", "--detach", str(git_int), head)
    # Hydrated untracked package + approved nested link inside `node_modules/.bin/cli` + real `.venv` without stamp.
    pkg_dir = git_int / "node_modules" / "pkg"
    pkg_dir.mkdir(parents=True)
    (pkg_dir / "cli.js").write_text("console.log('ok');\n", encoding="utf-8")
    (git_int / "node_modules" / ".bin").mkdir(parents=True)
    bin_link = git_int / "node_modules" / ".bin" / "pkg-bin"
    _make_directory_link(bin_link, pkg_dir)
    st_pkg = os.lstat(pkg_dir)
    pkg_norm = integrator._norm_link_target(str(pkg_dir.resolve()))
    approved_targets = {"node_modules/.bin/pkg-bin": pkg_norm}
    approved_identities = {
        "node_modules/.bin/pkg-bin": {
            "target_realpath": pkg_norm,
            "target_dev": int(st_pkg.st_dev),
            "target_ino": int(st_pkg.st_ino),
            "target_is_dir": True,
        }
    }
    (git_int / ".venv" / "lib").mkdir(parents=True)
    (git_int / ".venv" / "lib" / "marker.txt").write_text("real-venv-no-stamp\n", encoding="utf-8")

    with integrator._isolated_verify_worktree(
        int_wt_path=git_int,
        project_root=git_proj,
        base_commit=head,
        expected_head=head,
        copied_env_files=set(),
        allowed_reparse_targets=approved_targets,
        allowed_reparse_identities=approved_identities,
        contract=ProjectContract(),
    ) as verify_wt:
        assert (verify_wt / "node_modules" / ".gitkeep").read_text(encoding="utf-8") == "tracked-keep\n"
        assert (verify_wt / "node_modules" / "pkg" / "cli.js").read_text(encoding="utf-8") == "console.log('ok');\n"
        copied_bin = verify_wt / "node_modules" / ".bin" / "pkg-bin"
        assert copied_bin.is_dir() and not is_reparse_or_symlink(copied_bin)
        assert (copied_bin / "cli.js").read_text(encoding="utf-8") == "console.log('ok');\n"
        assert (verify_wt / ".venv" / "lib" / "marker.txt").read_text(encoding="utf-8") == "real-venv-no-stamp\n"

    # Unapproved nested link inside `node_modules/` MUST fail closed!
    with pytest.raises(RuntimeError, match="Unauthorized nested symlink/reparse"):
        with integrator._isolated_verify_worktree(
            int_wt_path=git_int,
            project_root=git_proj,
            base_commit=head,
            expected_head=head,
            copied_env_files=set(),
            allowed_reparse_targets={},
            allowed_reparse_identities={},
            contract=ProjectContract(),
        ):
            pass

    # Cyclic approved nested link inside `node_modules/pkg/loop -> node_modules/pkg` MUST raise!
    loop_link = pkg_dir / "loop"
    _make_directory_link(loop_link, pkg_dir)
    cyclic_targets = {**approved_targets, "node_modules/pkg/loop": pkg_norm}
    cyclic_identities = {
        **approved_identities,
        "node_modules/pkg/loop": approved_identities["node_modules/.bin/pkg-bin"],
    }
    with pytest.raises(RuntimeError, match="Cycle detected"):
        with integrator._isolated_verify_worktree(
            int_wt_path=git_int,
            project_root=git_proj,
            base_commit=head,
            expected_head=head,
            copied_env_files=set(),
            allowed_reparse_targets=cyclic_targets,
            allowed_reparse_identities=cyclic_identities,
            contract=ProjectContract(),
        ):
            pass
    _remove_directory_link(loop_link)

    # Part C: Non-Git isolated `verify_wt` detects source-file mutation by checks before teardown!
    task = _low_risk_task(repo, "r12-nongit-verify-wt-drift", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    seen_cargo_dirs: list[str] = []
    real_hydrate = integrator.hydrate_workspace

    def hydrate_with_cargo(**kwargs: object) -> object:
        res = real_hydrate(**kwargs)  # type: ignore[arg-type]
        res.extra_env["CARGO_TARGET_DIR"] = str(Path(str(kwargs["work_dir"])) / ".oh-bros-cargo-target")
        return res

    def mutating_verify(**kwargs: object) -> object:
        wt = Path(str(kwargs["work_dir"]))
        env = kwargs.get("extra_env") or {}
        if isinstance(env, dict) and "CARGO_TARGET_DIR" in env:
            seen_cargo_dirs.append(env["CARGO_TARGET_DIR"])
        # Mutate a source file inside the isolated `verify_wt` while leaving `int_wt` untouched!
        (wt / "value.txt").write_text("mutated-by-check\n", encoding="utf-8")
        return verifier.VerificationSummary(
            checks=[
                verifier.VerificationCheckResult(
                    id="probe-green", cmd="probe", exit_code=0, passed=True, mode="must_pass"
                )
            ],
            all_passed=True,
        )

    monkeypatch.setattr(integrator, "hydrate_workspace", hydrate_with_cargo)
    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", mutating_verify)
    ledger = harness.db()
    int_wt_nongit = Path(str(ledger.get_run(RUN)["integration_worktree"]))
    res = integrator.integrate_batch(RUN, ledger=ledger, parallel_hook=lambda *_: None)
    assert res.verification_passed is False
    assert "isolated non-Git verification worktree" in res.verification_detail
    assert not (harness.area() / "proof.json").exists()
    # Also confirm CARGO_TARGET_DIR was remapped away from `int_wt`!
    assert seen_cargo_dirs and not Path(seen_cargo_dirs[0]).is_relative_to(int_wt_nongit.resolve())


def test_r12_nongit_apply_pins_gate_manifest_and_git_apply_verifies_target_branch_ref(
    repo, tmp_path, monkeypatch
):
    # Part A: Non-Git apply pins `manifest.json` SHA-256 + `files` from `_evaluate_release_gate`.
    task = _low_risk_task(repo, "r12-nongit-manifest-pin", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    ledger = harness.db()
    verified = integrator.integrate_batch(RUN, ledger=ledger)
    assert verified.verification_passed is True, verified.verification_detail
    run_dir = resolve_paths().runs_dir / RUN
    manifest_path = run_dir / "integration" / "manifest.json"
    orig_manifest_bytes = manifest_path.read_bytes()

    gate_pre = integrator._evaluate_release_gate(ledger.get_run(RUN), run_dir, ledger)
    assert gate_pre["approved_manifest_sha256"] == hashlib.sha256(orig_manifest_bytes).hexdigest()
    assert isinstance(gate_pre["approved_manifest_files"], dict)
    assert "value.txt" in gate_pre["approved_manifest_files"]

    # Record passing independent review so release gate passes cleanly.
    review_row, _ = ledger.prepare_task(
        run_id=RUN,
        request_id="r12-nongit-review",
        project_root=str(repo),
        brief=TaskBrief(
            role="verify_review",
            access="read_only",
            risk="low",
            goal="blind review",
            review_target="integration",
        ),
        agent_id="codex",
        family="openai",
        model="gpt-5",
        effort="high",
    )
    harness.query(
        "UPDATE tasks SET state=?, result_json=? WHERE task_id=?",
        (
            TaskState.SUCCEEDED.value,
            json.dumps(
                {
                    "observed": {
                        "review_target": "integration",
                        "integration_state_id": gate_pre["state_id"],
                        "spec_digest": gate_pre["spec_digest"],
                        "family": "openai",
                        "review_verdict": "pass",
                    }
                }
            ),
            review_row["task_id"],
        ),
    )

    real_eval_gate = integrator._evaluate_release_gate

    def eval_gate_then_swap_manifest(run: dict[str, object], rdir: Path, ldg: object) -> dict[str, object]:
        g = real_eval_gate(run, rdir, ldg)  # type: ignore[arg-type]
        # Tamper with `manifest.json` AFTER release gate evaluated!
        tampered = json.loads(orig_manifest_bytes.decode("utf-8"))
        tampered["files"]["sneak.txt"] = {
            "task_id": task_id,
            "op": "add",
            "baseline_sha256": None,
            "new_sha256": hashlib.sha256(b"sneak\n").hexdigest(),
        }
        (rdir / "integration" / "snapshot" / "sneak.txt").write_bytes(b"sneak\n")
        manifest_path.write_text(json.dumps(tampered), encoding="utf-8")
        return g

    monkeypatch.setattr(integrator, "_evaluate_release_gate", eval_gate_then_swap_manifest)
    reply = integrator.apply_run_to_main(RUN, ledger=ledger, mode="apply")
    monkeypatch.setattr(integrator, "_evaluate_release_gate", real_eval_gate)
    assert reply["ok"] is False
    assert "manifest changed after release gate" in str(reply.get("error", "")).lower()
    assert (repo / "value.txt").read_bytes() == b"red\n"
    assert not (repo / "sneak.txt").exists()

    # Restore manifest, mutate snapshot candidate file so it disagrees with pinned `new_sha256`.
    manifest_path.write_bytes(orig_manifest_bytes)
    (run_dir / "integration" / "snapshot" / "sneak.txt").unlink(missing_ok=True)
    (run_dir / "integration" / "snapshot" / "value.txt").write_bytes(b"tampered-candidate\n")
    with pytest.raises(ValueError, match="pinned manifest"):
        integrator._apply_snapshot(
            ledger.get_run(RUN),
            run_dir,
            "apply",
            ledger,
            approved_manifest_sha256=gate_pre["approved_manifest_sha256"],
            approved_manifest_files=gate_pre["approved_manifest_files"],
        )

    # Part B: `_apply_git` aborts if main repo switches branch before OR during `git merge --ff-only`.
    git_repo = tmp_path / "git-apply-repo"
    git_repo.mkdir()
    (git_repo / "app.txt").write_text("v1\n", encoding="utf-8")
    git(git_repo, "init")
    git(git_repo, "config", "user.name", "Test")
    git(git_repo, "config", "user.email", "test@local")
    git(git_repo, "config", "core.autocrlf", "false")
    git(git_repo, "add", "app.txt")
    git(git_repo, "commit", "-m", "init")
    base_sha = git(git_repo, "rev-parse", "HEAD").decode("ascii").strip()
    default_ref = git(git_repo, "rev-parse", "--symbolic-full-name", "HEAD").decode("ascii").strip()
    git(git_repo, "branch", "other-branch", base_sha)

    int_wt = tmp_path / "git-apply-int"
    git(git_repo, "worktree", "add", "-b", "oh-bros/test/integration", str(int_wt), base_sha)
    (int_wt / "app.txt").write_text("v2\n", encoding="utf-8")
    git(int_wt, "add", "app.txt")
    git(int_wt, "commit", "-m", "integrated change")
    tip_sha = git(int_wt, "rev-parse", "HEAD").decode("ascii").strip()

    git_run_dir = tmp_path / "git-run"
    (git_run_dir / "integration").mkdir(parents=True)
    applied_states: list[str] = []

    class FakeApplyLedger:
        def set_run_applied(self, _run_id: str, *, applied_state: str, rollback_ref: str | None = None) -> None:
            applied_states.append(applied_state)

    fake_ledger = FakeApplyLedger()
    git_run = {
        "run_id": "r12-git-apply",
        "project_root": str(git_repo),
        "base_commit": base_sha,
        "integration_branch": "oh-bros/test/integration",
        "integration_worktree": str(int_wt),
        "applied_state": "unapplied",
        "rollback_ref": None,
    }

    # Case B1: Branch switches immediately before `git merge --ff-only`.
    real_write = integrator.write_text_atomic
    switched_pre = False

    def switch_before_merge(path: Path, text: str) -> None:
        nonlocal switched_pre
        real_write(path, text)
        if not switched_pre and path.name == "applied-git.json":
            switched_pre = True
            git(git_repo, "checkout", "other-branch")

    monkeypatch.setattr(integrator, "write_text_atomic", switch_before_merge)
    with pytest.raises(ValueError, match="branch or HEAD switched"):
        integrator._apply_git(
            git_run, git_run_dir, "apply", fake_ledger, expected_tip=tip_sha  # type: ignore[arg-type]
        )
    monkeypatch.setattr(integrator, "write_text_atomic", real_write)
    assert "applied" not in applied_states
    assert git(git_repo, "rev-parse", "HEAD").decode("ascii").strip() == base_sha

    # Case B2: Branch switches right as `merge --ff-only` executes (post-merge target ref check catches it!).
    git(git_repo, "checkout", default_ref.removeprefix("refs/heads/"))
    orig_ref = git(git_repo, "rev-parse", "--symbolic-full-name", "HEAD").decode("ascii").strip()
    assert orig_ref == default_ref
    assert orig_ref != "refs/heads/other-branch"
    applied_states.clear()
    real_git = integrator._git

    def switch_during_merge(
        cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
    ) -> bytes:
        if args and args[0] == "merge" and "--ff-only" in args:
            # Switch to `other-branch` right before running merge so `other-branch` advances instead of `orig_ref`!
            real_git(cwd, "checkout", "other-branch")
        return real_git(cwd, *args, index=index, stdin=stdin)

    monkeypatch.setattr(integrator, "_git", switch_during_merge)
    with pytest.raises(ValueError, match="branch or HEAD mismatch after apply merge"):
        integrator._apply_git(
            git_run, git_run_dir, "apply", fake_ledger, expected_tip=tip_sha  # type: ignore[arg-type]
        )
    monkeypatch.setattr(integrator, "_git", real_git)
    assert "applied" not in applied_states
    assert git(git_repo, "rev-parse", orig_ref).decode("ascii").strip() == base_sha


def test_r12_ratchet_dedent_if_block_separate_deleted_lines_and_single_line_ast_perf(
    tmp_path, monkeypatch
):
    import ast

    # Part A (#14): Module-level `if enabled:` at indent 0 pops prior `def`, so public `def` inside
    # `if enabled:` is NOT misclassified as function-local (both single-line AND multiline!).
    cond_single_old = (
        "def prior():\n"
        "    return 1\n"
        "if enabled:\n"
        "    x = 1\n"
    )
    cond_single_new = (
        "def prior():\n"
        "    return 1\n"
        "if enabled:\n"
        "    def api(val: int) -> int:\n"
        "        return val\n"
        "    x = 1\n"
    )
    out_single = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(cond_single_old, cond_single_new, "pkg/cond.py"),
    )
    assert "A1" in out_single.matched_triggers
    assert out_single.risk_after == RiskLevel.HIGH

    cond_multi_old = (
        "def prior():\n"
        "    return 1\n"
        "if enabled:\n"
        "    def api(\n"
        "        val: int = 1,\n"
        "    ) -> int:\n"
        "        return val\n"
    )
    cond_multi_new = cond_multi_old.replace("val: int = 1,", "val: int = 2,")
    out_multi = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(cond_multi_old, cond_multi_new, "pkg/cond_multi.py"),
    )
    assert "A1" in out_multi.matched_triggers
    assert out_multi.risk_after == RiskLevel.HIGH

    # Truly nested `if enabled:` INSIDE `def prior():` still keeps `helper` function-local (no A1).
    nested_old = (
        "def prior():\n"
        "    if enabled:\n"
        "        def helper(\n"
        "            val: int = 1,\n"
        "        ) -> int:\n"
        "            return val\n"
        "    return 1\n"
    )
    nested_new = nested_old.replace("val: int = 1,", "val: int = 2,")
    out_nested = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(nested_old, nested_new, "pkg/nested.py"),
    )
    assert out_nested.matched_triggers == []
    assert out_nested.risk_after == RiskLevel.LOW

    # Part B (#18): Deleting a local helper whose old line numbers collide with a shifted multiline
    # public `def` in the post-edit AST MUST NOT false-positive!
    shift_old = (
        "def outer():\n"
        "    def local_helper():\n"
        "        x = 1\n"
        "        return x\n"
        "    return 0\n"
        "\n"
        "def public_api(\n"
        "    alpha: int = 1,\n"
        "    beta: int = 2,\n"
        ") -> int:\n"
        "    return alpha + beta\n"
    )
    shift_new = (
        "def outer():\n"
        "    return 0\n"
        "\n"
        "def public_api(\n"
        "    alpha: int = 1,\n"
        "    beta: int = 2,\n"
        ") -> int:\n"
        "    return alpha + beta\n"
    )
    # Verify old deleted lines (2, 3, 4) overlap new public_api multiline signature lines (4, 5, 6)!
    _write(tmp_path, "pkg/shift.py", shift_new)
    out_shift = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(shift_old, shift_new, "pkg/shift.py"),
        project_root=tmp_path,
    )
    assert out_shift.matched_triggers == []
    assert out_shift.risk_after == RiskLevel.LOW

    # Part C (#19): 250 single-line methods do ZERO AST parses inside `_changed_within_multiline`
    # and AT MOST ONE AST parse across all of `evaluate_diff_ast_ratchet`, completing fast (<50ms)!
    from oh_bros.routing import ratchet as ratchet_mod

    perf_root = tmp_path / "perf_root"
    old_lines = ["class Big:"]
    new_lines = ["class Big:"]
    for i in range(250):
        old_lines.append(f"    def _m{i}(self, x: int) -> int: return x + {i}")
        new_lines.append(f"    def _m{i}(self, x: int) -> int: return x + {i + 1}")
    big_old = "\n".join(old_lines) + "\n"
    big_new = "\n".join(new_lines) + "\n"
    _write(perf_root, "pkg/big.py", big_new)
    big_diff = diff(big_old, big_new, "pkg/big.py")

    parse_count = 0
    real_ast_parse = ast.parse

    def counting_parse(*args: object, **kwargs: object) -> ast.AST:
        nonlocal parse_count
        parse_count += 1
        return real_ast_parse(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(ast, "parse", counting_parse)
    # Multiline scan skips single-line `def ...:` immediately with ZERO AST parses!
    assert (
        ratchet_mod._changed_within_multiline(
            big_diff,
            ratchet_mod._PUBLIC_MULTILINE_SIG_RE,
            public_only=True,
            project_root=perf_root,
        )
        is False
    )
    assert parse_count == 0, f"Expected 0 ast.parse calls in multiline scan, got {parse_count}"

    t0 = time.perf_counter()
    big_out = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW, diff_text=big_diff, project_root=perf_root
    )
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    monkeypatch.setattr(ast, "parse", real_ast_parse)

    assert "A1" not in big_out.matched_triggers
    assert parse_count <= 1, f"Expected <=1 ast.parse call on 250 single-line methods, got {parse_count}"
    assert elapsed_ms < 200.0, f"Expected fast single-pass evaluation on 250 methods, took {elapsed_ms:.1f}ms"


def test_r13_ratchet_dunder_init_kwarg_deletion_fires_a1_and_comment_deletion_does_not_fire_a3(
    tmp_path,
):
    # Part A (#1): Deleting a kwarg in the middle of a long public `Widget.__init__` signature
    # (where `def __init__(` is outside the hunk body and `added` is empty) MUST trigger A1 via
    # BOTH (1) post-edit AST deletion anchors (even without `@@` context) AND (2) diff-only hunk
    # header context recognizing dunder methods (`__init__`, `__getitem__`, etc.) as public!
    widget_old = (
        "class Widget:\n"
        "    def __init__(\n"
        "        self,\n"
        "        a: int = 0,\n"
        "        b: int = 0,\n"
        "        c: int = 0,\n"
        "        d: int = 0,\n"
        "        e: int = 0,\n"
        "        f: int = 0,\n"
        "        g: int = 0,\n"
        "    ) -> None:\n"
        "        pass\n"
    )
    widget_new = widget_old.replace("        f: int = 0,\n", "")
    _write(tmp_path, "pkg/widget.py", widget_new)
    out_ast = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(widget_old, widget_new, "pkg/widget.py"),
        project_root=tmp_path,
    )
    assert "A1" in out_ast.matched_triggers
    assert out_ast.risk_after == RiskLevel.HIGH

    # Diff-only with Git-style `@@ ... @@ def __init__(` header (no `project_root`).
    git_style_diff = (
        "diff --git a/pkg/widget.py b/pkg/widget.py\n"
        "--- a/pkg/widget.py\n"
        "+++ b/pkg/widget.py\n"
        "@@ -6,7 +6,6 @@     def __init__(\n"
        "         c: int = 0,\n"
        "         d: int = 0,\n"
        "         e: int = 0,\n"
        "-        f: int = 0,\n"
        "         g: int = 0,\n"
        "     ) -> None:\n"
        "         pass\n"
    )
    out_header = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=git_style_diff,
    )
    assert "A1" in out_header.matched_triggers
    assert out_header.risk_after == RiskLevel.HIGH

    # Negative control: deleting a kwarg in a private class's `__init__` does NOT trigger A1.
    priv_old = widget_old.replace("class Widget:", "class _PrivateWidget:")
    priv_new = widget_new.replace("class Widget:", "class _PrivateWidget:")
    _write(tmp_path, "pkg/priv_widget.py", priv_new)
    out_priv = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(priv_old, priv_new, "pkg/priv_widget.py"),
        project_root=tmp_path,
    )
    assert "A1" not in out_priv.matched_triggers
    assert out_priv.risk_after == RiskLevel.LOW

    # Part B (#6): Deleting comments above an untouched `subprocess.run(args)` whose old deleted
    # line numbers overlap the shifted post-edit `subprocess.run(args)` line MUST NOT trigger A3!
    sub_old = (
        "import subprocess\n"
        "\n"
        "def run_cmd(args: list[str]) -> None:\n"
        "    # old note 1\n"
        "    # old note 2\n"
        "    # old note 3\n"
        "    subprocess.run(args, check=True)\n"
    )
    sub_new = (
        "import subprocess\n"
        "\n"
        "def run_cmd(args: list[str]) -> None:\n"
        "    subprocess.run(args, check=True)\n"
    )
    _write(tmp_path, "pkg/runner.py", sub_new)
    out_sub = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(sub_old, sub_new, "pkg/runner.py"),
        project_root=tmp_path,
    )
    assert "A3" not in out_sub.matched_triggers
    assert out_sub.matched_triggers == []
    assert out_sub.risk_after == RiskLevel.LOW


def test_r13_isolated_verify_rehydrates_unstamped_real_venv_preserves_internal_bin_symlink_and_nongit_allowed_links(
    repo, tmp_path, monkeypatch
):
    from typing import Any

    from oh_bros.workspace.hydrate import HydrationResult

    # Part A (#2): Unstamped real `.venv` (with `pyvenv.cfg` / `Scripts/python.exe`) MUST be
    # re-hydrated inside `verify_wt` instead of copied verbatim with hardcoded `int_wt` paths,
    # while plain non-venv fixture `.venv/lib/marker.txt` continues to copy cleanly.
    git_proj = tmp_path / "r13-git-proj"
    git_proj.mkdir()
    (git_proj / ".gitignore").write_text(".venv/\nnode_modules/\n", encoding="utf-8")
    (git_proj / "app.txt").write_text("v1\n", encoding="utf-8")
    git(git_proj, "init")
    git(git_proj, "config", "user.name", "Test")
    git(git_proj, "config", "user.email", "test@local")
    git(git_proj, "config", "core.autocrlf", "false")
    git(git_proj, "add", ".gitignore", "app.txt")
    git(git_proj, "commit", "-m", "init")
    head = git(git_proj, "rev-parse", "HEAD").decode("ascii").strip()

    git_int = tmp_path / "r13-git-int"
    git(git_proj, "worktree", "add", "--detach", str(git_int), head)
    (git_int / ".venv" / "Scripts").mkdir(parents=True)
    (git_int / ".venv" / "pyvenv.cfg").write_text("home = C:/Python\n", encoding="utf-8")
    (git_int / ".venv" / "Scripts" / "python.exe").write_bytes(b"fake-int-python")
    (git_int / ".venv" / "Scripts" / "pytest.exe").write_bytes(b"HARDCODED_INT_WT_PATH")

    rehydrated_dirs: list[Path] = []
    real_hydrate = integrator.hydrate_workspace

    def fake_hydrate_real_venv(**kwargs: object) -> HydrationResult:
        work_dir = Path(str(kwargs["work_dir"]))
        rehydrated_dirs.append(work_dir)
        (work_dir / ".venv" / "Scripts").mkdir(parents=True, exist_ok=True)
        (work_dir / ".venv" / "pyvenv.cfg").write_text("home = C:/Python\n", encoding="utf-8")
        (work_dir / ".venv" / "Scripts" / "pytest.exe").write_bytes(b"FRESH_VERIFY_WT_PATH")
        return HydrationResult(ok=True, steps_run=["python:fresh_venv"])

    monkeypatch.setattr(integrator, "hydrate_workspace", fake_hydrate_real_venv)
    with integrator._isolated_verify_worktree(
        int_wt_path=git_int,
        project_root=git_proj,
        base_commit=head,
        expected_head=head,
        copied_env_files=set(),
        allowed_reparse_targets={},
        allowed_reparse_identities={},
        contract=ProjectContract(),
    ) as verify_wt:
        assert rehydrated_dirs == [verify_wt]
        assert (verify_wt / ".venv" / "Scripts" / "pytest.exe").read_bytes() == b"FRESH_VERIFY_WT_PATH"
    monkeypatch.setattr(integrator, "hydrate_workspace", real_hydrate)

    # Part B (#3): Approved internal file symlink `node_modules/.bin/tool -> ../tool/bin/cli.js`
    # is recreated as a relative symlink inside `verify_wt/node_modules` (NEVER pointing to `int_wt`
    # and NEVER flattened into a standalone file when `os.symlink` is permitted).
    nm_int = tmp_path / "r13-nm-int"
    cli_js = nm_int / "node_modules" / "tool" / "bin" / "cli.js"
    cli_js.parent.mkdir(parents=True)
    cli_js.write_text("require('../lib/cli');\n", encoding="utf-8")
    bin_dir = nm_int / "node_modules" / ".bin"
    bin_dir.mkdir(parents=True)
    tool_link = bin_dir / "tool"
    st_cli = os.lstat(cli_js)
    cli_norm = integrator._norm_link_target(str(cli_js.resolve()))
    nm_targets = {"node_modules/.bin/tool": integrator._norm_link_target("../tool/bin/cli.js")}
    nm_identities = {
        "node_modules/.bin/tool": {
            "target_realpath": cli_norm,
            "target_dev": int(st_cli.st_dev),
            "target_ino": int(st_cli.st_ino),
            "target_is_dir": False,
        }
    }
    try:
        os.symlink("../tool/bin/cli.js", tool_link)
        can_file_symlink = True
    except (OSError, NotImplementedError):
        can_file_symlink = False

    if can_file_symlink:
        dst_nm = tmp_path / "r13-nm-dst" / "node_modules"
        created_links: dict[str, str] = {}
        created_identities: dict[str, dict[str, Any]] = {}
        integrator._copy_dir_strict_no_links(
            nm_int / "node_modules",
            dst_nm,
            worktree_root=nm_int,
            src_rel_prefix="node_modules",
            allowed_reparse_targets=nm_targets,
            allowed_reparse_identities=nm_identities,
            created_links=created_links,
            created_identities=created_identities,
        )
        dst_tool = dst_nm / ".bin" / "tool"
        assert os.path.islink(dst_tool)
        raw_dst_link = os.readlink(dst_tool)
        assert not os.path.isabs(raw_dst_link)
        assert dst_tool.resolve() == (dst_nm / "tool" / "bin" / "cli.js").resolve()
        assert not dst_tool.resolve().is_relative_to(nm_int.resolve())
        assert "node_modules/.bin/tool" in created_links
        assert "node_modules/.bin/tool" in created_identities
    else:
        # Unprivileged Windows: verify BOTH relative-symlink attempt via monkeypatch AND OSError copy fallback.
        tool_link.write_text("placeholder", encoding="utf-8")
        dst_nm = tmp_path / "r13-nm-dst-win" / "node_modules"
        real_is_link = integrator.is_reparse_or_symlink
        real_readlink = os.readlink
        real_approved = integrator._is_approved_reparse_link
        real_symlink = os.symlink
        symlink_calls: list[tuple[str, Path]] = []

        def fake_is_link(p: Path) -> bool:
            if p.resolve(strict=False) == tool_link.resolve(strict=False):
                return True
            return real_is_link(p)

        def fake_readlink(p: object) -> str:
            if Path(str(p)).resolve(strict=False) == tool_link.resolve(strict=False):
                return "../tool/bin/cli.js"
            return real_readlink(p)  # type: ignore[arg-type]

        def fake_symlink(src: str, dst: Path, *args: object, **kwargs: object) -> None:
            symlink_calls.append((src, Path(dst)))
            raise OSError("WinError 1314 simulated")

        monkeypatch.setattr(integrator, "is_reparse_or_symlink", fake_is_link)
        monkeypatch.setattr(os, "readlink", fake_readlink)
        monkeypatch.setattr(
            integrator,
            "_is_approved_reparse_link",
            lambda wt, rel, targets, idents=None: (
                rel == "node_modules/.bin/tool" or real_approved(wt, rel, targets, idents)
            ),
        )
        monkeypatch.setattr(os, "symlink", fake_symlink)
        integrator._copy_dir_strict_no_links(
            nm_int / "node_modules",
            dst_nm,
            worktree_root=nm_int,
            src_rel_prefix="node_modules",
            allowed_reparse_targets=nm_targets,
            allowed_reparse_identities=nm_identities,
        )
        monkeypatch.setattr(os, "symlink", real_symlink)
        monkeypatch.setattr(os, "readlink", real_readlink)
        monkeypatch.setattr(integrator, "is_reparse_or_symlink", real_is_link)
        monkeypatch.setattr(integrator, "_is_approved_reparse_link", real_approved)
        assert len(symlink_calls) == 1
        rel_arg, dst_arg = symlink_calls[0]
        assert not os.path.isabs(rel_arg)
        assert rel_arg.replace("\\", "/") == "../tool/bin/cli.js"
        assert dst_arg == dst_nm / ".bin" / "tool"
        # Fallback copied target bytes cleanly when `os.symlink` raised OSError.
        assert (dst_nm / ".bin" / "tool").read_text(encoding="utf-8") == "require('../lib/cli');\n"

    # Part C (#4): Non-Git parallel verify threads `verify_allowed_reparse_targets` (from `verify_wt`
    # re-hydration) into BOTH pre-check and post-check `_non_git_snapshot_symlinks` so valid
    # re-hydrated `.venv` links succeed while unauthorized links still fail closed!
    task = _low_risk_task(repo, "r13-nongit-allowed-links", checked=True)
    task_id = str(task["task_id"])
    (_worker_tree(task) / "value.txt").write_bytes(b"green\n")
    assert harness.submit(task_id)["state"] == "succeeded"
    _defer_accept(task)

    shared_runtime = tmp_path / "shared-py-runtime"
    shared_runtime.mkdir()
    (shared_runtime / "python.txt").write_text("runtime\n", encoding="utf-8")
    st_rt = os.lstat(shared_runtime)
    rt_norm = integrator._norm_link_target(str(shared_runtime.resolve()))

    def hydrate_with_venv_link(**kwargs: object) -> HydrationResult:
        work_dir = Path(str(kwargs["work_dir"]))
        attempt_dir = Path(str(kwargs["attempt_dir"]))
        venv_dir = work_dir / ".venv"
        venv_dir.mkdir(parents=True, exist_ok=True)
        (venv_dir / "pyvenv.cfg").write_text("home = runtime\n", encoding="utf-8")
        link_path = venv_dir / "bin"
        if not os.path.lexists(link_path):
            _make_directory_link(link_path, shared_runtime)
        actual_norm = integrator._norm_link_target(os.readlink(link_path))
        ident = {
            "target_realpath": rt_norm,
            "target_dev": int(st_rt.st_dev),
            "target_ino": int(st_rt.st_ino),
            "target_is_dir": True,
        }
        attempt_dir.mkdir(parents=True, exist_ok=True)
        (attempt_dir / "hydration_manifest.json").write_text(
            json.dumps(
                {
                    "steps_run": ["python:venv_link"],
                    "allowed_reparse": [{"rel_path": ".venv/bin", "normalized_target": actual_norm, **ident}],
                    "allowed_reparse_targets": {".venv/bin": actual_norm},
                    "allowed_reparse_target_identities": {".venv/bin": ident},
                    "copied_env_files": [],
                    "extra_env_keys": [],
                }
            ),
            encoding="utf-8",
        )
        return HydrationResult(
            ok=True,
            steps_run=["python:venv_link"],
            allowed_reparse={".venv/bin"},
            allowed_reparse_targets={".venv/bin": actual_norm},
            allowed_reparse_target_identities={".venv/bin": ident},
            manifest_path=attempt_dir / "hydration_manifest.json",
        )

    def passing_verify(**_kwargs: object) -> verifier.VerificationSummary:
        return verifier.VerificationSummary(
            checks=[
                verifier.VerificationCheckResult(
                    id="probe-green", cmd="probe", exit_code=0, passed=True, mode="must_pass"
                )
            ],
            all_passed=True,
        )

    monkeypatch.setattr(integrator, "hydrate_workspace", hydrate_with_venv_link)
    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", passing_verify)
    ledger = harness.db()
    ok_res = integrator.integrate_batch(RUN, ledger=ledger, parallel_hook=lambda *_: None)
    assert ok_res.verification_passed is True, ok_res.verification_detail


def test_r13_restore_respects_git_working_tree_encoding_utf16le(tmp_path):
    # #5: `_restore_attributable_paths_safely` MUST restore regular files via filtered working-tree
    # checkout (honoring `.gitattributes` `working-tree-encoding=UTF-16LE`), NOT raw `git show` UTF-8 bytes!
    repo_dir = tmp_path / "u16-repo"
    repo_dir.mkdir()
    git(repo_dir, "init")
    git(repo_dir, "config", "user.name", "Test")
    git(repo_dir, "config", "user.email", "test@local")
    git(repo_dir, "config", "core.autocrlf", "false")
    orig_u16 = "hello-utf16\n".encode("utf-16-le")
    updated_u16 = "updated-utf16\n".encode("utf-16-le")
    (repo_dir / ".gitattributes").write_text(
        "*.u16 working-tree-encoding=UTF-16LE eol=lf\n", encoding="utf-8"
    )
    (repo_dir / "data.u16").write_bytes(orig_u16)
    git(repo_dir, "add", ".gitattributes", "data.u16")
    git(repo_dir, "commit", "-m", "init utf16")
    base_sha = git(repo_dir, "rev-parse", "HEAD").decode("ascii").strip()
    # Sanity check: Git stores UTF-8 internally while disk uses UTF-16LE!
    assert git(repo_dir, "show", f"{base_sha}:data.u16") == b"hello-utf16\n"

    worker_wt = tmp_path / "u16-worker"
    git(repo_dir, "worktree", "add", "--detach", str(worker_wt), base_sha)
    (worker_wt / "data.u16").write_bytes(updated_u16)
    patch = tmp_path / "u16.patch"
    assert integrator.export_task_patch_git(worker_wt, base_sha, patch, write_scope=["data.u16"])

    int_wt = tmp_path / "u16-int"
    git(repo_dir, "worktree", "add", "-b", "oh-bros/u16/integration", str(int_wt), base_sha)
    attr = integrator._compute_patch_attribution(int_wt, base_sha, patch, ["data.u16"])
    assert attr.valid is True and attr.expected_entries is not None

    git(int_wt, "apply", "--3way", "--index", "--whitespace=nowarn", str(patch))
    assert (int_wt / "data.u16").read_bytes() == updated_u16

    restored = integrator._restore_attributable_paths_safely(
        int_wt,
        base_sha,
        ["data.u16"],
        preimage_entries=attr.preimage_entries,
        expected_entries=attr.expected_entries,
        partial_expected_entries=attr.partial_expected_entries,
        expected_unmerged_entries=attr.expected_unmerged_entries,
        expected_conflict_wt=attr.expected_conflict_wt,
        allow_added_expected=True,
        strict=True,
    )
    assert restored is True
    assert (int_wt / "data.u16").read_bytes() == orig_u16
    assert git(int_wt, "status", "--porcelain=v1") == b""


# ── R14 Part A: multiline dangerous-call arg deletion (A3) & tracked `.venv/.gitkeep`


def test_r14_ratchet_deleting_arg_in_multiline_subprocess_call_fires_a3(tmp_path):
    deploy_old = (
        "import subprocess\n"
        "\n"
        "def deploy() -> None:\n"
        "    subprocess.run(\n"
        "        [\n"
        '            "deploy-tool",\n'
        '            "--env",\n'
        '            "prod",\n'
        '            "--region",\n'
        '            "us-east-1",\n'
        '            "--dry-run",\n'
        '            "--verbose",\n'
        "        ],\n"
        "        check=True,\n"
        "    )\n"
    )
    deploy_new = deploy_old.replace('            "--dry-run",\n', "")
    deploy_diff = diff(deploy_old, deploy_new, "pkg/deploy.py")
    assert "subprocess.run" not in deploy_diff
    _write(tmp_path, "pkg/deploy.py", deploy_new)
    out_del = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=deploy_diff,
        project_root=tmp_path,
    )
    assert out_del.risk_after == RiskLevel.HIGH
    assert out_del.matched_triggers == ["A3"]

    # Negative control: deleting comments above an untouched `subprocess.run(args)` stays LOW [].
    comment_old = (
        "import subprocess\n"
        "\n"
        "def run_tool(args: list[str]) -> None:\n"
        "    # comment one\n"
        "    # comment two\n"
        "    subprocess.run(args, check=True)\n"
    )
    comment_new = (
        "import subprocess\n"
        "\n"
        "def run_tool(args: list[str]) -> None:\n"
        "    subprocess.run(args, check=True)\n"
    )
    _write(tmp_path, "pkg/run_tool.py", comment_new)
    out_comments = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(comment_old, comment_new, "pkg/run_tool.py"),
        project_root=tmp_path,
    )
    assert out_comments.risk_after == RiskLevel.LOW
    assert out_comments.matched_triggers == []

    # Deleting a `# subprocess call` comment above an untouched `subprocess.run(args)` also stays LOW [].
    subproc_comment_old = (
        "import subprocess\n"
        "\n"
        "def run_tool(args: list[str]) -> None:\n"
        "    # subprocess call\n"
        "    subprocess.run(args, check=True)\n"
    )
    out_subproc_comment = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(subproc_comment_old, comment_new, "pkg/run_tool.py"),
        project_root=tmp_path,
    )
    assert out_subproc_comment.risk_after == RiskLevel.LOW
    assert out_subproc_comment.matched_triggers == []

    # C preprocessor directives (`#define`) MUST NOT be stripped as Python `#` comments!
    c_old = "#define FILE_FLAGS (O_RDONLY | O_NOFOLLOW)\n"
    c_new = "#define FILE_FLAGS O_RDONLY\n"
    out_c_define = evaluate_diff_ast_ratchet(
        current_risk=RiskLevel.LOW,
        diff_text=diff(c_old, c_new, "src/io.c"),
        project_root=tmp_path,
    )
    assert out_c_define.risk_after == RiskLevel.HIGH
    assert "A3" in out_c_define.matched_triggers


def test_r14_isolated_verify_rehydrates_real_venv_when_git_tracks_venv_gitkeep(
    tmp_path, monkeypatch
):
    from oh_bros.workspace.hydrate import HydrationResult

    git_proj = tmp_path / "r14-git-venv-gitkeep"
    git_proj.mkdir()
    (git_proj / ".gitignore").write_text(".venv/*\n!.venv/.gitkeep\n", encoding="utf-8")
    (git_proj / ".venv").mkdir()
    (git_proj / ".venv" / ".gitkeep").write_text("", encoding="utf-8")
    (git_proj / "app.txt").write_text("v1\n", encoding="utf-8")
    git(git_proj, "init")
    git(git_proj, "config", "user.name", "Test")
    git(git_proj, "config", "user.email", "test@local")
    git(git_proj, "config", "core.autocrlf", "false")
    git(git_proj, "add", ".gitignore", ".venv/.gitkeep", "app.txt")
    git(git_proj, "commit", "-m", "init with tracked venv gitkeep")
    head = git(git_proj, "rev-parse", "HEAD").decode("ascii").strip()

    git_int = tmp_path / "r14-git-int"
    git(git_proj, "worktree", "add", "--detach", str(git_int), head)
    assert (git_int / ".venv" / ".gitkeep").is_file()
    (git_int / ".venv" / "Scripts").mkdir(parents=True, exist_ok=True)
    (git_int / ".venv" / "pyvenv.cfg").write_text("home = C:/Python\n", encoding="utf-8")
    (git_int / ".venv" / "Scripts" / "python.exe").write_bytes(b"fake-int-python")
    (git_int / ".venv" / "Scripts" / "pytest.exe").write_bytes(b"HARDCODED_INT_WT_PATH")

    rehydrated_dirs: list[Path] = []
    real_hydrate = integrator.hydrate_workspace

    def fake_hydrate_real_venv(**kwargs: object) -> HydrationResult:
        work_dir = Path(str(kwargs["work_dir"]))
        rehydrated_dirs.append(work_dir)
        # `.venv/.gitkeep` exists from `git worktree add`, yet hydrate_workspace MUST still run.
        assert (work_dir / ".venv" / ".gitkeep").is_file()
        (work_dir / ".venv" / "Scripts").mkdir(parents=True, exist_ok=True)
        (work_dir / ".venv" / "pyvenv.cfg").write_text("home = C:/Python\n", encoding="utf-8")
        (work_dir / ".venv" / "Scripts" / "pytest.exe").write_bytes(b"FRESH_VERIFY_WT_PATH")
        return HydrationResult(ok=True, steps_run=["python:fresh_venv"])

    monkeypatch.setattr(integrator, "hydrate_workspace", fake_hydrate_real_venv)
    with integrator._isolated_verify_worktree(
        int_wt_path=git_int,
        project_root=git_proj,
        base_commit=head,
        expected_head=head,
        copied_env_files=set(),
        allowed_reparse_targets={},
        allowed_reparse_identities={},
        contract=ProjectContract(),
    ) as verify_wt:
        assert rehydrated_dirs == [verify_wt]
        assert (verify_wt / ".venv" / ".gitkeep").is_file()
        assert (verify_wt / ".venv" / "Scripts" / "pytest.exe").read_bytes() == b"FRESH_VERIFY_WT_PATH"
    monkeypatch.setattr(integrator, "hydrate_workspace", real_hydrate)







