"""Codex Part A R1 blind-review regressions for the Phase 3 ratchet/verifier/integrator.

Every test here is deterministic and offline: no network, no wall-clock races (shared state is
coordinated with barriers/events), and no reliance on host memory of the defect.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from threading import Barrier, Event, Thread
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
from oh_bros.workspace.project_contract import load_project_contract

RUN = harness.RUN
PY = f'"{sys.executable}" -E -B'

# Register the integrator spec's `repo` fixture in this module (imported fixtures are not collected).
repo = harness.repo


def _write(root: Path, rel: str, text: str) -> None:
    target = root / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding="utf-8")


def _low_risk_task(repo: Path, key: str) -> dict[str, object]:
    harness.contract(repo, baseline_required=False, require_checks="none")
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
    _write(
        work,
        "probe.py",
        "import os\nprint(os.environ.get('COVERAGE_FILE', ''))\nprint(os.environ.get('TEMP', ''))\n",
    )
    slot_env = {"COVERAGE_FILE": str(slot / ".coverage"), "TEMP": str(slot)}
    rc, output, _failed = run_trusted_check_command(
        f"{PY} probe.py",
        cwd=work,
        project_root=project,
        env_allowlist=["COVERAGE_FILE", "TEMP"],
        extra_env=slot_env,
    )
    assert rc == 0, output
    assert output.splitlines() == [str(slot / ".coverage"), str(slot)]
    effective = effective_allowlist_env(project, ["COVERAGE_FILE", "TEMP"], extra_env=slot_env)
    assert effective == slot_env


# ── verifier.py: quarantine durability, corruption and case/path handling ────


def test_concurrent_quarantine_updates_preserve_both_paths(tmp_path, monkeypatch):
    store = tmp_path / "quarantine.json"
    real_read = verifier._read_quarantine_store

    def slow_read(path: Path) -> tuple[list[str], bool]:
        paths, corrupt = real_read(path)
        time.sleep(0.05)  # widen the read->write window that the lock must serialize
        return paths, corrupt

    monkeypatch.setattr(verifier, "_read_quarantine_store", slow_read)
    start = Barrier(2)
    failures: list[BaseException] = []

    def worker(path: str) -> None:
        try:
            start.wait(timeout=5)
            record_shadow_comparison(
                changed_files=[path],
                affected_failed=[],
                full_failed=["tests/test_x.py::test_miss"],
                quarantine_store=store,
            )
        except BaseException as exc:  # pragma: no cover - surfaced through the assertion below
            failures.append(exc)

    threads = [Thread(target=worker, args=(path,)) for path in ("alpha.py", "beta.py")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)
    assert not failures and not any(thread.is_alive() for thread in threads)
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
    task = _low_risk_task(repo, "defer-invalidate")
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
