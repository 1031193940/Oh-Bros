"""Codex Part A R1 blind-review regressions for the Phase 3 ratchet/verifier/integrator.

Every test here is deterministic and offline: no network, no wall-clock races (shared state is
coordinated with barriers/events), and no reliance on host memory of the defect.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from threading import Event
from unittest.mock import Mock

import pytest

import test_wave2b_integrator_mcp_spec as harness
from test_m2_integration_conflicts import git
from test_v05_phase2_risk_review_spec import diff, observed
from oh_bros.contracts import AcceptanceCriterion, RiskLevel, TaskBrief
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
