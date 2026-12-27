"""M2 Slice 3: integration verification speedup, incremental Option A, and lock/CAS safety.

Covers quote-aware command dedup, `must_pass` pytest file-union bucketing, affected-test pruning
with `full`/`incremental` dual-key separation, release-gate refusal of incremental-only proofs,
carry_diff author-family unions, and the isolated-snapshot + `integration_verify_gen` CAS path.
"""

from __future__ import annotations

import json
import sys
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from oh_bros.contracts import (
    AccessMode,
    AcceptanceCriterion,
    PerfRolloutConfig,
    TaskBrief,
    TaskState,
    VerificationCheckResult,
)
from oh_bros.quality.blind_review import compute_spec_digest
from oh_bros.quality.verifier import AffectedTestsPlan, VerificationSummary
from oh_bros.workspace import integrator
from oh_bros.workspace.project_contract import ProjectContract

RUN = "r-speedup"
HEAD = "a" * 40


def _check(check_id: str, check: str, mode: str = "must_pass") -> AcceptanceCriterion:
    return AcceptanceCriterion(id=check_id, text="", check=check, mode=mode)


def _write_test_file(
    root: Path, rel: str, body: str = "def test_ok():\n    assert True\n"
) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    return path


def _ok_summary(checks: list[AcceptanceCriterion]) -> VerificationSummary:
    return VerificationSummary(
        checks=[
            VerificationCheckResult(
                id=ac.id, cmd=ac.check or "", exit_code=0, passed=True, mode=ac.mode or ""
            )
            for ac in checks
        ]
    )


def _install_runner(monkeypatch, calls: list[list[str]], *, on_call=None):
    def fake_verify(**kwargs):
        requested = kwargs["checks"]
        calls.append([ac.check or "" for ac in requested])
        if on_call is not None:
            on_call()
        return _ok_summary(requested)

    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", fake_verify)


# ── Layer 1: quote-aware dedup ───────────────────────────────────────────────


def test_canonical_command_preserves_quoted_whitespace() -> None:
    first = integrator._canonicalize_check_command('python -c "assert a b"')
    second = integrator._canonicalize_check_command('python   -c   "assert a  b"')
    assert first != second
    if sys.platform == "win32":
        # Windows `cmd.exe` keeps double quotes literal in non-POSIX `shlex` tokens.
        assert first == ("python", "-c", '"assert a b"')
        assert second == ("python", "-c", '"assert a  b"')
    else:
        assert first == ("python", "-c", "assert a b")
        assert second == ("python", "-c", "assert a  b")


def test_canonical_command_normalizes_only_uv_filler_before_pytest() -> None:
    plain = integrator._canonicalize_check_command("uv run pytest -q tests/test_a.py")
    frozen = integrator._canonicalize_check_command(
        "uv run --frozen --extra dev pytest -q tests/test_a.py"
    )
    reordered = integrator._canonicalize_check_command(
        "uv run --extra dev --frozen pytest -q tests/test_a.py"
    )
    assert plain == frozen == reordered == ("uv", "run", "pytest", "-q", "tests/test_a.py")
    # Non-pytest uv invocations keep every token: they must never be conflated.
    assert integrator._canonicalize_check_command("uv run --frozen tool") != (
        integrator._canonicalize_check_command("uv run tool")
    )


def test_canonical_command_falls_back_on_unbalanced_quotes() -> None:
    assert integrator._canonicalize_check_command('pytest "unterminated') == ('pytest "unterminated',)


def test_windows_canonical_command_keeps_single_quotes_and_backslashes(monkeypatch) -> None:
    monkeypatch.setattr(sys, "platform", "win32")
    plain = integrator._canonicalize_check_command("pytest src/oh_bros/runner.py")
    quoted = integrator._canonicalize_check_command("pytest 'src/oh_bros/runner.py'")
    assert plain == ("pytest", "src/oh_bros/runner.py")
    assert quoted == ("pytest", "'src/oh_bros/runner.py'")
    assert plain != quoted
    assert integrator._canonicalize_check_command(
        "uv run --frozen --extra dev pytest tests\\test_api.py"
    ) == ("uv", "run", "pytest", "tests\\test_api.py")


def test_multiline_commands_are_never_collapsed_or_unioned() -> None:
    multiline = 'python -c "assert 1"\npython -c "assert 0"'
    collapsed = 'python -c "assert 1" python -c "assert 0"'
    assert integrator._canonicalize_check_command(multiline) == (multiline,)
    assert integrator._canonicalize_check_command(multiline) != integrator._canonicalize_check_command(
        collapsed
    )
    assert integrator._parse_pytest_file_union("pytest -q tests/test_a.py\npytest -q tests/test_b.py") is None
    assert integrator._parse_pytest_file_union("pytest -q tests/test_a.py\rpytest -q tests/test_b.py") is None


def test_dedup_expands_every_alias_even_for_uv_prefix_variants(monkeypatch, tmp_path) -> None:
    calls: list[list[str]] = []
    _install_runner(monkeypatch, calls)
    _write_test_file(tmp_path, "tests/test_a.py")
    checks = [
        _check("spec-a", "uv run --frozen pytest -q tests/test_a.py"),
        _check("spec-b", "uv run --extra dev pytest -q tests/test_a.py"),
    ]
    summary = integrator._run_checks_with_speedup(
        checks,
        work_dir=tmp_path,
        project_root=tmp_path,
        contract=ProjectContract(),
        freeze_dir=None,
        baseline_map={},
        extra_env=None,
        max_parallel_checks=4,
    )
    assert len(calls) == 1 and len(calls[0]) == 1  # one deduped execution, plus alias expansion
    assert {(c.id, c.cmd) for c in summary.checks} == {
        ("spec-a", "uv run --frozen pytest -q tests/test_a.py"),
        ("spec-b", "uv run --extra dev pytest -q tests/test_a.py"),
    }
    assert summary.all_passed


# ── Layer 2: pytest file-union bucketing ────────────────────────────────────


def test_pytest_union_parser_rejects_filters_and_node_ids() -> None:
    assert integrator._parse_pytest_file_union("pytest -q tests/test_a.py") is not None
    assert integrator._parse_pytest_file_union("pytest -q tests/test_a.py -k smoke") is None
    assert integrator._parse_pytest_file_union("pytest -q tests/test_a.py -m slow") is None
    assert integrator._parse_pytest_file_union("pytest -q tests/test_a.py::test_x") is None
    assert integrator._parse_pytest_file_union("pytest -q tests/test_a.py -x") is None
    assert integrator._parse_pytest_file_union("pytest -q tests/test_a.py --maxfail=1") is None
    assert integrator._parse_pytest_file_union("pytest -q") is None


def test_windows_pytest_union_accepts_backslash_paths_and_prunes(monkeypatch) -> None:
    monkeypatch.setattr(sys, "platform", "win32")
    union = integrator._parse_pytest_file_union(r"pytest tests\test_api.py")
    assert union is not None
    assert union.files == ("tests/test_api.py",)
    checks = [_check("spec-a", r"pytest tests\test_api.py")]
    plan = AffectedTestsPlan(mode="affected", selected_tests=["tests/test_api.py"])
    assert integrator._incremental_prune(checks, plan) == (checks, False)


def test_must_pass_pytest_files_are_bucketed_once(monkeypatch, tmp_path) -> None:
    calls: list[list[AcceptanceCriterion]] = []
    for rel in ("tests/test_a.py", "tests/test_b.py", "tests/test_c.py", "tests/test_d.py"):
        _write_test_file(tmp_path, rel)

    def fake_verify(**kwargs):
        requested = kwargs["checks"]
        calls.append(list(requested))
        return _ok_summary(requested)

    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", fake_verify)
    checks = [
        _check("spec-a", "pytest -q tests/test_a.py"),
        _check("spec-b", "pytest -q tests/test_b.py tests/test_c.py"),
        _check("gate", "pytest -q tests/test_a.py -k smoke"),  # filtered: never absorbed
        _check("regression", "pytest -q tests/test_d.py", mode="no_regression"),
    ]
    summary = integrator._run_checks_with_speedup(
        checks,
        work_dir=tmp_path,
        project_root=tmp_path,
        contract=ProjectContract(),
        freeze_dir=None,
        baseline_map={},
        extra_env=None,
        max_parallel_checks=2,
    )
    assert len(calls) == 1
    executed = {ac.id: ac.check or "" for ac in calls[0]}
    bucket_commands = [
        cmd for check_id, cmd in executed.items()
        if check_id.startswith(integrator._BUCKET_CHECK_PREFIX)
    ]
    assert len(bucket_commands) == 2  # 3 union files split into <= max_parallel_checks buckets
    union_text = " ".join(bucket_commands)
    for rel in ("tests/test_a.py", "tests/test_b.py", "tests/test_c.py"):
        assert union_text.count(rel) == 1  # every file executes at most once when green
    # Filtered and no_regression checks run verbatim, never absorbed into a union.
    assert executed["gate"] == "pytest -q tests/test_a.py -k smoke"
    assert executed["regression"] == "pytest -q tests/test_d.py"
    assert summary.all_passed
    assert {c.id for c in summary.checks} == {"spec-a", "spec-b", "gate", "regression"}


def test_failed_bucket_reruns_only_its_individual_checks(monkeypatch, tmp_path) -> None:
    calls: list[list[str]] = []
    _write_test_file(tmp_path, "tests/test_a.py")
    _write_test_file(tmp_path, "tests/test_b.py")

    def fake_verify(**kwargs):
        requested = kwargs["checks"]
        calls.append([ac.id for ac in requested])
        results = []
        for ac in requested:
            if ac.id.startswith(integrator._BUCKET_CHECK_PREFIX):
                results.append(
                    VerificationCheckResult(
                        id=ac.id, cmd=ac.check or "", exit_code=1, passed=False, mode="must_pass"
                    )
                )
            elif ac.id == "spec-b":
                results.append(
                    VerificationCheckResult(
                        id="spec-b", cmd=ac.check or "", exit_code=7, passed=False, mode="must_pass"
                    )
                )
            else:
                results.append(
                    VerificationCheckResult(
                        id=ac.id, cmd=ac.check or "", exit_code=0, passed=True, mode="must_pass"
                    )
                )
        return VerificationSummary(checks=results)

    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", fake_verify)
    checks = [
        _check("spec-a", "pytest -q tests/test_a.py"),
        _check("spec-b", "pytest -q tests/test_b.py"),
    ]
    summary = integrator._run_checks_with_speedup(
        checks,
        work_dir=tmp_path,
        project_root=tmp_path,
        contract=ProjectContract(),
        freeze_dir=None,
        baseline_map={},
        extra_env=None,
        max_parallel_checks=1,
    )
    assert len(calls) == 2  # one green attempt (bucket failed) + individual rerun
    assert calls[0][0].startswith(integrator._BUCKET_CHECK_PREFIX)
    assert calls[1] == ["spec-a", "spec-b"]
    by_id = {c.id: c for c in summary.checks}
    assert by_id["spec-a"].passed is True
    assert (by_id["spec-b"].passed, by_id["spec-b"].exit_code) == (False, 7)
    assert not summary.all_passed


def test_empty_test_file_is_never_merged_into_a_passing_bucket(monkeypatch, tmp_path) -> None:
    _write_test_file(tmp_path, "tests/test_empty.py", "# helper module: no pytest items\n")
    _write_test_file(tmp_path, "tests/test_real.py")
    calls: list[list[AcceptanceCriterion]] = []

    def fake_verify(**kwargs):
        requested = kwargs["checks"]
        calls.append(list(requested))
        results = []
        for ac in requested:
            empty = "tests/test_empty.py" in (ac.check or "")
            results.append(
                VerificationCheckResult(
                    id=ac.id,
                    cmd=ac.check or "",
                    exit_code=5 if empty else 0,
                    passed=not empty,
                    mode="must_pass",
                    excerpt="no tests ran" if empty else "",
                )
            )
        return VerificationSummary(checks=results)

    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", fake_verify)
    checks = [
        _check("spec-empty", "pytest -q tests/test_empty.py"),
        _check("spec-real", "pytest -q tests/test_real.py"),
    ]
    summary = integrator._run_checks_with_speedup(
        checks,
        work_dir=tmp_path,
        project_root=tmp_path,
        contract=ProjectContract(),
        freeze_dir=None,
        baseline_map={},
        extra_env=None,
        max_parallel_checks=1,
    )
    assert len(calls) == 1
    executed = {ac.id: ac.check or "" for ac in calls[0]}
    assert executed["spec-empty"] == "pytest -q tests/test_empty.py"
    bucket_text = " ".join(
        cmd for check_id, cmd in executed.items()
        if check_id.startswith(integrator._BUCKET_CHECK_PREFIX)
    )
    assert "tests/test_empty.py" not in bucket_text
    by_id = {c.id: c for c in summary.checks}
    assert (by_id["spec-empty"].passed, by_id["spec-empty"].exit_code) == (False, 5)
    assert by_id["spec-real"].passed is True
    assert not summary.all_passed


def test_dunder_test_false_is_never_a_static_pytest_item(tmp_path) -> None:
    for index, body in enumerate([
        "__test__ = False\ndef test_ok():\n    assert True\n",
        "class TestThing:\n    __test__ = False\n    def test_ok(self):\n        assert True\n",
        "__test__ = bool(1)\ndef test_ok():\n    assert True\n",
        "def test_ok():\n    assert True\ntest_ok.__test__ = False\n",
        "class TestA:\n    def test_a(self):\n        pass\n    test_a.__test__ = False\n",
    ]):
        assert integrator._file_has_static_pytest_item(
            _write_test_file(tmp_path, f"tests/test_off_{index}.py", body)
        ) is False


def test_dunder_disabled_files_are_never_bucketed(monkeypatch, tmp_path) -> None:
    _write_test_file(tmp_path, "tests/test_module.py", "__test__ = False\ndef test_ok():\n    assert True\n")
    _write_test_file(
        tmp_path, "tests/test_class.py",
        "class TestThing:\n    __test__ = False\n    def test_ok(self):\n        assert True\n",
    )
    _write_test_file(tmp_path, "tests/test_real.py")
    calls: list[list[str]] = []
    _install_runner(monkeypatch, calls)
    checks = [
        _check("real", "pytest -q tests/test_real.py"),
        _check("module", "pytest -q tests/test_module.py"),
        _check("class", "pytest -q tests/test_class.py"),
    ]
    integrator._run_checks_with_speedup(
        checks, work_dir=tmp_path, project_root=tmp_path, contract=ProjectContract(),
        freeze_dir=None, baseline_map={}, extra_env=None, max_parallel_checks=2,
    )
    # Only the real file forms a union bucket; each disabled file runs standalone verbatim.
    assert calls == [[
        "pytest -q tests/test_real.py",
        "pytest -q tests/test_module.py",
        "pytest -q tests/test_class.py",
    ]]


# ── Layer 3: incremental pruning keeps gates / filters / no_regression ──────


def test_incremental_prune_keeps_non_candidates_and_reports_omission() -> None:
    plan = AffectedTestsPlan(mode="affected", selected_tests=["tests/test_a.py"])
    checks = [
        _check("spec-a", "pytest -q tests/test_a.py tests/test_b.py"),
        _check("spec-c", "pytest -q tests/test_c.py"),
        _check("filtered", "pytest -q tests/test_a.py -k smoke"),
        _check("regression", "pytest -q tests/test_a.py tests/test_b.py", mode="no_regression"),
    ]
    pruned, omitted = integrator._incremental_prune(checks, plan)
    assert omitted is True
    by_id = {ac.id: ac for ac in pruned}
    assert by_id["spec-a"].check == "pytest -q tests/test_a.py"
    assert "spec-c" not in by_id
    assert by_id["filtered"].check == "pytest -q tests/test_a.py -k smoke"
    assert by_id["regression"].check == "pytest -q tests/test_a.py tests/test_b.py"
    # A full-suite plan is never pruned.
    assert integrator._incremental_prune(checks, AffectedTestsPlan(mode="full")) == (checks, False)


def test_incremental_prune_never_drops_a_path_gate_outside_selected_tests() -> None:
    plan = AffectedTestsPlan(mode="affected", selected_tests=["tests/test_a.py"])
    checks = [
        _check("spec-a", "pytest -q tests/test_a.py tests/test_b.py"),
        _check("gate-b", "pytest -q tests/test_b.py"),
        _check("spec-c", "pytest -q tests/test_c.py"),
    ]
    pruned, omitted = integrator._incremental_prune(
        checks, plan, protected_ids=frozenset({"gate-b"})
    )
    by_id = {ac.id: ac for ac in pruned}
    # The path gate still runs its (unaffected) file verbatim.
    assert by_id["gate-b"].check == "pytest -q tests/test_b.py"
    assert by_id["spec-a"].check == "pytest -q tests/test_a.py"
    assert "spec-c" not in by_id
    assert omitted is True


# ── Shared fake ledger/lock harness for `_verify_integration` ───────────────


class FakeLedger:
    def __init__(self) -> None:
        self.gen = 0
        self.rows: list[dict[str, Any]] = []
        self.tasks: list[dict[str, Any]] = []
        self.integrations: list[dict[str, Any]] = []

    def bump_integration_verify_gen(self, run_id: str) -> int:
        self.gen += 1
        return self.gen

    def get_integration_verify_gen(self, run_id: str) -> int:
        return self.gen

    def record_integration_verification(self, run_id: str, *, integration_state_id: str,
                                        spec_digest: str, passed: bool, checks: list[dict[str, Any]],
                                        detail: str = "", verification_level: str = "full",
                                        expected_gen: int | None = None) -> bool:
        if expected_gen is not None and int(expected_gen) != self.gen:
            return False
        self.rows = [
            row for row in self.rows
            if not (row["integration_state_id"] == integration_state_id
                    and row["spec_digest"] == spec_digest
                    and row["verification_level"] == verification_level)
        ]
        self.rows.append({
            "run_id": run_id, "integration_state_id": integration_state_id,
            "spec_digest": spec_digest, "verification_level": verification_level,
            "passed": passed, "checks": checks, "detail": detail,
        })
        return True

    def get_integration_verification(self, run_id: str, *, integration_state_id: str,
                                     spec_digest: str, verification_level: str = "full",
                                     ) -> dict[str, Any] | None:
        for row in reversed(self.rows):
            if (row["integration_state_id"] == integration_state_id
                    and row["spec_digest"] == spec_digest
                    and row["verification_level"] == verification_level):
                return {"created_at": "", **row, "checks_json": json.dumps(row["checks"]),
                        "passed": 1 if row["passed"] else 0}
        return None

    def list_tasks(self, run_id: str) -> list[dict[str, Any]]:
        return list(self.tasks)

    def list_integrations(self, run_id: str) -> list[dict[str, Any]]:
        return list(self.integrations)


class FakeLock:
    def __init__(self) -> None:
        self.released = False
        self.events: list[str] = []

    def release(self) -> None:
        assert not self.released
        self.released = True
        self.events.append("release")

    def reacquire(self) -> None:
        assert self.released
        self.released = False
        self.events.append("reacquire")


def _install_verify_env(
    monkeypatch,
    tmp_path: Path,
    *,
    git: bool,
    checks: list[AcceptanceCriterion],
    plan: AffectedTestsPlan | None = None,
) -> tuple[dict[str, Any], Path, Path, FakeLedger]:
    project = tmp_path / "project"
    project.mkdir()
    run_dir = tmp_path / "runs" / RUN
    int_wt = run_dir / "integration" / "snapshot"
    (int_wt / "tests").mkdir(parents=True)
    (int_wt / "tests" / "test_a.py").write_text("", encoding="utf-8")
    (int_wt / "tests" / "test_b.py").write_text("", encoding="utf-8")
    (run_dir / "integration").mkdir(exist_ok=True)
    state_id = f"git:{HEAD}" if git else "state-1"
    ledger = FakeLedger()
    real_load_rollout = integrator.load_perf_rollout_config

    for name, value in {
        "load_perf_rollout_config": lambda paths=None: (
            real_load_rollout(paths)
            if paths is not None
            else PerfRolloutConfig(exact_check_sharing=False, resource_scheduler=False)
        ),
        "load_project_contract": lambda root: ProjectContract.model_validate(
            {"verification": {"baseline_required": False}}),
        "_integration_dir_reparse_error": lambda *a, **k: None,
        "_non_git_worktree_error": lambda *a, **k: None,
        "_integration_state_id": lambda *a, **k: state_id,
        "_integrated_changed_files": lambda *a, **k: ["tests/test_b.py"],
        "_collect_integration_checks": lambda writers, contract, *, changed_files: (list(checks), []),
        "_resolve_integration_freeze_dir": lambda *a, **k: None,
        "_non_git_unlisted_drift": lambda *a, **k: [],
        "_non_git_manifest_postimage_drift": lambda *a, **k: [],
        "_non_git_snapshot_symlinks": lambda *a, **k: [],
        "tree_fingerprint": lambda *a, **k: "fp",
        "_git_revision": lambda *a, **k: HEAD,
        "_unexpected_git_status": lambda *a, **k: [],
        "_git": lambda *a, **k: b"",
        "hydrate_workspace": lambda **kwargs: SimpleNamespace(
            ok=True, error="", copied_env_files=[], extra_env={},
            allowed_reparse_targets={}, allowed_reparse_target_identities={}),
    }.items():
        monkeypatch.setattr(integrator, name, value)
    if plan is not None:
        monkeypatch.setattr(integrator, "select_affected_tests", lambda **kwargs: plan)
    run = {
        "run_id": RUN,
        "project_root": str(project),
        "base_commit": HEAD if git else None,
    }
    return run, run_dir, int_wt, ledger


def _outcome(int_wt: Path) -> integrator.IntegrationOutcome:
    return integrator.IntegrationOutcome(integration_worktree=str(int_wt))


def test_locked_verify_never_forces_isolated_worktree(monkeypatch, tmp_path) -> None:
    run, run_dir, int_wt, ledger = _install_verify_env(
        monkeypatch, tmp_path, git=False, checks=[_check("spec-a", "pytest -q tests/test_a.py")]
    )
    observed: list[Path] = []

    def fake_verify(**kwargs):
        observed.append(kwargs["work_dir"])
        return _ok_summary(kwargs["checks"])

    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", fake_verify)
    monkeypatch.setattr(
        integrator,
        "_isolated_verify_worktree",
        lambda **kwargs: pytest.fail("locked verify must run in place"),
    )
    outcome = _outcome(int_wt)
    integrator._verify_integration(run, ledger, outcome, run_dir)
    assert outcome.verification_passed is True
    assert observed == [int_wt]
    assert (run_dir / "integration" / "proof.json").is_file()


@pytest.mark.parametrize("git", [False, True], ids=["snapshot", "git"])
def test_release_lock_verify_uses_isolated_snapshot_and_reacquires(monkeypatch, tmp_path, git) -> None:
    run, run_dir, int_wt, ledger = _install_verify_env(
        monkeypatch, tmp_path, git=git, checks=[_check("spec-a", "pytest -q tests/test_a.py")]
    )
    scratch = tmp_path / "verify"
    scratch.mkdir()
    isolated_calls: list[dict[str, Any]] = []
    lock = FakeLock()
    observed: list[tuple[Path, bool]] = []

    @contextmanager
    def fake_isolated(**kwargs):
        isolated_calls.append(kwargs)
        yield scratch

    def fake_verify(**kwargs):
        observed.append((kwargs["work_dir"], lock.released))
        return _ok_summary(kwargs["checks"])

    monkeypatch.setattr(integrator, "_isolated_verify_worktree", fake_isolated)
    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", fake_verify)
    outcome = _outcome(int_wt)
    integrator._verify_integration(
        run,
        ledger,
        outcome,
        run_dir,
        release_lock_during_verify=True,
        lock_handle=lock,
    )
    assert isolated_calls and isolated_calls[0]["base_commit"] == run["base_commit"]
    assert observed == [(scratch, True)]  # lock dropped only while the isolated copy ran checks
    assert lock.events == ["release", "reacquire"]
    assert lock.released is False
    assert outcome.verification_passed is True
    assert outcome.verification_level == "full"
    proof = json.loads((run_dir / "integration" / "proof.json").read_text(encoding="utf-8"))
    assert proof["verification_level"] == "full"
    assert [row["verification_level"] for row in ledger.rows if row["passed"]] == ["full"]


def test_incremental_scope_prunes_checks_and_keeps_full_dual_key(monkeypatch, tmp_path) -> None:
    plan = AffectedTestsPlan(mode="affected", selected_tests=["tests/test_a.py"])
    checks = [
        _check("spec-a", "pytest -q tests/test_a.py"),
        _check("spec-b", "pytest -q tests/test_b.py"),
    ]
    run, run_dir, int_wt, ledger = _install_verify_env(
        monkeypatch, tmp_path, git=False, checks=checks, plan=plan
    )
    proof_path = run_dir / "integration" / "proof.json"
    proof_path.write_text('{"sentinel": "full"}', encoding="utf-8")
    ledger.rows.append(
        {
            "run_id": RUN,
            "integration_state_id": "state-1",
            "spec_digest": compute_spec_digest([]),
            "verification_level": "full",
            "passed": True,
            "checks": [],
            "detail": "",
        }
    )
    calls: list[list[str]] = []
    _install_runner(monkeypatch, calls)
    outcome = _outcome(int_wt)
    integrator._verify_integration(run, ledger, outcome, run_dir, verify_scope="auto")

    assert outcome.verification_passed is True
    assert outcome.verification_level == "incremental"
    assert calls == [["pytest -q tests/test_a.py"]]  # affected-only; unrelated file omitted
    levels = [row["verification_level"] for row in ledger.rows if row["passed"]]
    assert "incremental" in levels and "full" in levels
    # The pre-existing full proof document/row is untouched by an incremental run.
    assert json.loads(proof_path.read_text(encoding="utf-8")) == {"sentinel": "full"}
    assert not (run_dir / "integration" / ".oh-bros-verify-deferred.json").exists()


def test_full_scope_writes_full_proof_and_skips_incremental_plan(monkeypatch, tmp_path) -> None:
    run, run_dir, int_wt, ledger = _install_verify_env(
        monkeypatch,
        tmp_path,
        git=False,
        checks=[_check("spec-a", "pytest -q tests/test_a.py tests/test_b.py")],
        plan=AffectedTestsPlan(mode="affected", selected_tests=["tests/test_a.py"]),
    )
    planned: list[dict[str, Any]] = []
    monkeypatch.setattr(
        integrator, "select_affected_tests", lambda **kwargs: planned.append(kwargs) or None
    )
    calls: list[list[str]] = []
    _install_runner(monkeypatch, calls)
    outcome = _outcome(int_wt)
    integrator._verify_integration(run, ledger, outcome, run_dir, verify_scope="full")
    assert planned == []  # full scope never consults the affected-test selector
    assert outcome.verification_level == "full"
    proof = json.loads((run_dir / "integration" / "proof.json").read_text(encoding="utf-8"))
    assert proof["verification_level"] == "full"
    executed = " ".join(command for call in calls for command in call)
    assert "tests/test_a.py" in executed and "tests/test_b.py" in executed


def test_stale_verify_generation_supersedes_and_rolls_back_proof(monkeypatch, tmp_path) -> None:
    run, run_dir, int_wt, ledger = _install_verify_env(
        monkeypatch, tmp_path, git=False, checks=[_check("spec-a", "pytest -q tests/test_a.py")]
    )
    scratch = tmp_path / "verify"
    scratch.mkdir()
    lock = FakeLock()

    @contextmanager
    def fake_isolated(**kwargs):
        yield scratch

    def fake_verify(**kwargs):
        assert lock.released is True
        ledger.gen += 1  # a newer verifier won the race while checks were running
        return _ok_summary(kwargs["checks"])

    monkeypatch.setattr(integrator, "_isolated_verify_worktree", fake_isolated)
    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", fake_verify)
    outcome = _outcome(int_wt)
    integrator._verify_integration(
        run,
        ledger,
        outcome,
        run_dir,
        release_lock_during_verify=True,
        lock_handle=lock,
    )
    assert lock.events == ["release", "reacquire"]
    assert outcome.verification_passed is False
    assert outcome.verification_detail == "stale_verification_gen_superseded"
    assert not (run_dir / "integration" / "proof.json").exists()
    assert not any(row["passed"] for row in ledger.rows)


# ── Stale-verifier CAS: never clobber a newer generation's proof/markers ──


@pytest.mark.parametrize("late_failure", [False, True], ids=["pass", "exception"])
def test_stale_verifier_never_clobbers_newer_generation(
    monkeypatch, tmp_path, late_failure
) -> None:
    run, run_dir, int_wt, ledger = _install_verify_env(
        monkeypatch, tmp_path, git=False, checks=[_check("spec-a", "pytest -q tests/test_a.py")]
    )
    scratch = tmp_path / "verify"
    scratch.mkdir()
    lock = FakeLock()
    integration = run_dir / "integration"
    proof_path = integration / "proof.json"
    failure_path = integration / "verification-failure.txt"
    deferred_path = integration / ".oh-bros-verify-deferred.json"
    spec_digest = compute_spec_digest([])
    newer_gen = 0

    @contextmanager
    def fake_isolated(**kwargs):
        yield scratch

    def fake_verify(**kwargs):
        nonlocal newer_gen
        assert lock.released is True
        # Verifier B wins the race and publishes a complete newer-generation proof.
        newer_gen = ledger.bump_integration_verify_gen(RUN)
        assert ledger.record_integration_verification(
            RUN, integration_state_id="state-1", spec_digest=spec_digest,
            passed=True, checks=[], detail="newer verifier B", verification_level="full",
            expected_gen=newer_gen,
        )
        proof_path.write_text(
            json.dumps({"verify_gen": newer_gen, "passed": True, "sentinel": "newer"}),
            encoding="utf-8",
        )
        failure_path.unlink(missing_ok=True)
        deferred_path.unlink(missing_ok=True)
        if late_failure:
            raise RuntimeError("verifier A failed late")
        return _ok_summary(kwargs["checks"])

    monkeypatch.setattr(integrator, "_isolated_verify_worktree", fake_isolated)
    monkeypatch.setattr(integrator, "verify_with_frozen_overlay", fake_verify)
    outcome = _outcome(int_wt)
    if late_failure:
        with pytest.raises(RuntimeError, match="verifier A failed late"):
            integrator._verify_integration(
                run, ledger, outcome, run_dir,
                release_lock_during_verify=True, lock_handle=lock,
            )
    else:
        integrator._verify_integration(
            run, ledger, outcome, run_dir,
            release_lock_during_verify=True, lock_handle=lock,
        )
    assert (lock.events, lock.released) == (["release", "reacquire"], False)
    assert outcome.verification_passed is False
    if not late_failure:
        assert outcome.verification_detail == "stale_verification_gen_superseded"
    assert json.loads(proof_path.read_text(encoding="utf-8")) == {
        "verify_gen": newer_gen, "passed": True, "sentinel": "newer"
    }
    row = ledger.get_integration_verification(
        RUN, integration_state_id="state-1", spec_digest=spec_digest,
        verification_level="full",
    )
    assert row is not None and row["passed"] == 1 and row["detail"] == "newer verifier B"
    assert not failure_path.exists() and not deferred_path.exists()


class _ExplodingJoinThread:
    def __init__(self, *_: Any, **__: Any) -> None: ...

    def start(self) -> None: ...

    def join(self, timeout: float | None = None) -> None:
        raise RuntimeError("join boom")

    def is_alive(self) -> bool:
        return False


def test_reacquire_precedes_fail_closed_writes_when_join_raises(monkeypatch, tmp_path) -> None:
    run, run_dir, int_wt, ledger = _install_verify_env(
        monkeypatch, tmp_path, git=False, checks=[_check("spec-a", "pytest -q tests/test_a.py")]
    )
    scratch = tmp_path / "verify"
    scratch.mkdir()
    lock = FakeLock()
    recorded_lock_states: list[bool] = []
    original_record = ledger.record_integration_verification

    def record_spy(*args, **kwargs):
        recorded_lock_states.append(lock.released)
        return original_record(*args, **kwargs)

    monkeypatch.setattr(ledger, "record_integration_verification", record_spy)

    @contextmanager
    def fake_isolated(**kwargs):
        yield scratch

    monkeypatch.setattr(integrator, "_isolated_verify_worktree", fake_isolated)
    monkeypatch.setattr(
        integrator, "verify_with_frozen_overlay", lambda **kwargs: _ok_summary(kwargs["checks"])
    )
    monkeypatch.setattr(integrator, "Thread", _ExplodingJoinThread)
    outcome = _outcome(int_wt)
    with pytest.raises(RuntimeError, match="join boom"):
        integrator._verify_integration(
            run, ledger, outcome, run_dir,
            parallel_hook=lambda *args: None,
            release_lock_during_verify=True, lock_handle=lock,
        )
    assert lock.events == ["release", "reacquire"]
    assert lock.released is False
    assert recorded_lock_states and not any(recorded_lock_states)
    failure = run_dir / "integration" / "verification-failure.txt"
    assert "join boom" in failure.read_text(encoding="utf-8")


def test_drain_retry_queries_full_verification_level(monkeypatch, tmp_path) -> None:
    run_dir = tmp_path / "runs" / RUN
    int_wt = run_dir / "integration" / "snapshot"
    int_wt.mkdir(parents=True)
    run = {
        "run_id": RUN,
        "project_root": str(tmp_path / "project"),
        "base_commit": None,
        "integration_worktree": str(int_wt),
    }
    ledger = FakeLedger()
    requested_levels: list[str] = []
    original_get = ledger.get_integration_verification

    def get_spy(run_id, *, integration_state_id, spec_digest, verification_level="full"):
        requested_levels.append(verification_level)
        return original_get(
            run_id,
            integration_state_id=integration_state_id,
            spec_digest=spec_digest,
            verification_level=verification_level,
        )

    monkeypatch.setattr(ledger, "get_integration_verification", get_spy)
    monkeypatch.setattr(integrator, "_integration_state_id", lambda *a, **k: "state-1")
    monkeypatch.setattr(integrator, "_integrated_write_tasks", lambda *a, **k: [])
    monkeypatch.setattr(integrator, "_scoped_write_tasks", lambda *a, **k: [])
    paths = SimpleNamespace(runs_dir=tmp_path / "runs")
    integrator._drain(run, ledger, paths)
    assert requested_levels == ["full"]


# ── Release gate: dual-key full proof + carry_diff author families ──────────


def _gate_task() -> dict[str, Any]:
    brief = TaskBrief(goal="g", access=AccessMode.WRITE, write_scope=["x.py"])
    return {
        "task_id": "t1",
        "state": TaskState.ACCEPTED.value,
        "integrated": 1,
        "brief_json": brief.model_dump_json(),
        "result_json": "{}",
        "family": "openai",
        "author_families_json": "[]",
        "role": "implement",
        "agent_id": "worker",
    }


def _install_gate_env(monkeypatch, tmp_path: Path, checks: list[AcceptanceCriterion]):
    project = tmp_path / "gate-project"
    project.mkdir()
    run_dir = tmp_path / "gate-run"
    int_wt = run_dir / "integration" / "snapshot"
    int_wt.mkdir(parents=True)
    ledger = FakeLedger()
    ledger.tasks = [_gate_task()]
    ledger.integrations = [{"task_id": "t1", "status": "merged"}]
    monkeypatch.setattr(integrator, "load_project_contract", lambda root: ProjectContract())
    monkeypatch.setattr(integrator, "_integration_state_id", lambda *a, **k: f"git:{HEAD}")
    monkeypatch.setattr(integrator, "_integrated_changed_files", lambda *a, **k: [])
    monkeypatch.setattr(
        integrator,
        "_collect_integration_checks",
        lambda writers, contract, *, changed_files: (list(checks), []),
    )
    run = {"run_id": RUN, "project_root": str(project), "base_commit": HEAD,
           "integration_worktree": str(int_wt)}
    return run, run_dir, ledger


def _write_gate_proof(run_dir: Path, checks: list[AcceptanceCriterion], proof_checks: list[dict], *, level: str,
                      spec_digest: str) -> None:
    effective = integrator.compute_effective_spec_digest(checks, [])
    (run_dir / "integration" / "proof.json").write_text(
        json.dumps(
            {
                "run_id": RUN,
                "integration_state_id": f"git:{HEAD}",
                "spec_digest": spec_digest,
                "effective_spec_digest": effective,
                "verification_level": level,
                "passed": True,
                "checks": proof_checks,
            }
        ),
        encoding="utf-8",
    )


def test_release_gate_refuses_incremental_only_proof(monkeypatch, tmp_path) -> None:
    checks = [_check("spec-a", "pytest -q tests/test_a.py")]
    run, run_dir, ledger = _install_gate_env(monkeypatch, tmp_path, checks)
    spec_digest = compute_spec_digest([TaskBrief.model_validate_json(_gate_task()["brief_json"])])
    proof_checks = [{"id": "spec-a", "cmd": "pytest -q tests/test_a.py", "passed": True, "exit_code": 0,
                     "verification_version": integrator.VERIFICATION_VERSION}]
    ledger.rows.append(
        {
            "run_id": RUN,
            "integration_state_id": f"git:{HEAD}",
            "spec_digest": spec_digest,
            "verification_level": "incremental",
            "passed": True,
            "checks": proof_checks,
            "detail": "",
        }
    )
    _write_gate_proof(run_dir, checks, proof_checks, level="incremental", spec_digest=spec_digest)
    gate = integrator._evaluate_release_gate(run, run_dir, ledger)
    assert gate["proof_ok"] is False

    # The same bytes at the `full` dual key satisfy the gate.
    ledger.rows.append(
        {
            "run_id": RUN,
            "integration_state_id": f"git:{HEAD}",
            "spec_digest": spec_digest,
            "verification_level": "full",
            "passed": True,
            "checks": proof_checks,
            "detail": "",
        }
    )
    _write_gate_proof(run_dir, checks, proof_checks, level="full", spec_digest=spec_digest)
    gate = integrator._evaluate_release_gate(run, run_dir, ledger)
    assert gate["proof_ok"] is True


def test_release_gate_unions_carry_diff_author_families(monkeypatch, tmp_path) -> None:
    checks = [_check("spec-a", "pytest -q tests/test_a.py")]
    run, run_dir, ledger = _install_gate_env(monkeypatch, tmp_path, checks)
    task = _gate_task()
    task["author_families_json"] = json.dumps(["Anthropic", "  MISTRAL "])
    ledger.tasks = [task]
    gate = integrator._evaluate_release_gate(run, run_dir, ledger)
    assert {"openai", "anthropic", "mistral"} <= set(gate["author_families"])
