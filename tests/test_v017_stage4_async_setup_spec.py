"""Setup registers async integration support independently of the rollout preference."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from oh_bros import cli
from oh_bros.contracts import (
    AcceptanceCriterion, ClaimedReport, ObservedReport, TaskBrief, TaskExecutionResult,
    VerificationCheckResult,
)
from oh_bros.execution import integration_jobs
from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.setup_cmd import run_doctor, run_setup
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.task_ops import decide_task_operation


@pytest.fixture
def paths(monkeypatch: pytest.MonkeyPatch) -> OhBrosPaths:
    monkeypatch.setattr("oh_bros.setup_cmd.DiscoveryEngine.discover", lambda *args, **kwargs: [])
    return resolve_paths()


def set_async_rollout(paths: OhBrosPaths, enabled: bool) -> None:
    paths.config_dir.mkdir(parents=True, exist_ok=True)
    (paths.config_dir / "preferences.yaml").write_text(
        f"perf_rollout:\n  async_integration: {str(enabled).lower()}\n", encoding="utf-8",
    )


def test_setup_registers_async_idempotently(paths):
    first = run_setup(host="generic-mcp", paths=paths)
    ledger = Ledger(paths.db_path)
    row = ledger.get_feature_capability("async_integration")
    assert row is not None and ledger.is_feature_capability_compatible("async_integration")
    assert first["feature_capabilities"]["async_integration"] == {
        "registered": True, "compatible": True, "version": row["version"],
    }
    assert first["doctor"]["feature_capabilities"]["async_integration"] == {
        "registered": True, "compatible": True,
    }
    second = run_setup(host="generic-mcp", paths=paths)
    assert second["feature_capabilities"] == first["feature_capabilities"]
    assert ledger.get_feature_capability("async_integration") == row


def test_doctor_only_inspects_capabilities(paths, monkeypatch):
    ledger = Ledger(paths.db_path)

    def inspect():
        with monkeypatch.context() as patch:
            patch.setattr(
                Ledger, "register_feature_capability", lambda *a, **kw: pytest.fail("doctor registered a feature"),
            )
            doctor = run_doctor(paths=paths)
            assert doctor["rollout_diagnostic"] is None
            assert not any("async_integration" in w for w in doctor["policy_warnings"])
            return doctor

    set_async_rollout(paths, False)
    fresh = inspect()
    assert fresh["feature_capabilities"]["async_integration"] == {"registered": False, "compatible": False}
    assert fresh["feature_warnings"] == []
    (paths.config_dir / "preferences.yaml").unlink()
    expected = [
        "perf_rollout.async_integration is enabled, but the ledger capability is missing or "
        "incompatible; run 'oh-bros setup'."
    ]
    assert inspect()["feature_warnings"] == expected
    set_async_rollout(paths, True)
    assert inspect()["feature_warnings"] == expected
    with ledger._tx() as conn:
        assert conn.execute("SELECT COUNT(*) FROM feature_capabilities").fetchone()[0] == 0

    run_setup(host="generic-mcp", paths=paths)
    row = ledger.get_feature_capability("async_integration")
    ready = inspect()
    assert ready["feature_capabilities"]["async_integration"] == {"registered": True, "compatible": True}
    assert ready["feature_warnings"] == []
    assert ledger.get_feature_capability("async_integration") == row


@pytest.mark.parametrize(
    ("preferences", "registered"),
    [
        ('perf_rollout: {async_integration: "false"}', False),
        ("perf_rollout: {typo: true}", True),
        ("perf_rollout: [", False),
    ],
)
def test_doctor_reports_invalid_rollout_without_claiming_async_enabled(paths, preferences, registered):
    if registered:
        run_setup(host="generic-mcp", paths=paths)
    paths.config_dir.mkdir(parents=True, exist_ok=True)
    (paths.config_dir / "preferences.yaml").write_text(preferences, encoding="utf-8")

    doctor = run_doctor(paths=paths)
    assert doctor["feature_capabilities"]["async_integration"]["registered"] is registered
    diagnostic = doctor["rollout_diagnostic"]
    assert diagnostic and "perf_rollout" in diagnostic
    assert any(diagnostic in w and "async_integration fails closed" in w for w in doctor["feature_warnings"])
    assert not any("async_integration is enabled" in w for w in doctor["feature_warnings"])
    assert doctor["policy_warnings"] == []


@pytest.mark.parametrize("incompatible", [{"version": 2}, {"capabilities": {}}], ids=["version", "payload"])
def test_setup_preserves_incompatible_capability(paths, incompatible):
    ledger = Ledger(paths.db_path)
    original = ledger.register_feature_capability("async_integration", **incompatible)
    set_async_rollout(paths, True)
    result = run_setup(host="generic-mcp", paths=paths)
    status = result["feature_capabilities"]["async_integration"]
    assert status["registered"] is False and status["compatible"] is False
    assert status["error"] == "feature_capability_version_conflict"
    assert any("async_integration" in w for w in result["warnings"])
    doctor = result["doctor"]
    assert doctor["feature_capabilities"]["async_integration"] == {"registered": True, "compatible": False}
    assert any("async_integration is enabled" in w for w in doctor["feature_warnings"])
    assert not any("async_integration" in w for w in doctor["policy_warnings"])
    assert ledger.get_feature_capability("async_integration") == original


def prepare_git_writer(tmp_path: Path, ledger: Ledger, run_id: str):
    repo, worker = tmp_path / "repo", tmp_path / "worker"
    repo.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", *args], cwd=repo, check=True, capture_output=True, text=True,
        ).stdout.strip()

    git("init")
    git("config", "user.name", "Test Writer")
    git("config", "user.email", "writer@example.test")
    (repo / "value.txt").write_text("before\n", encoding="utf-8")
    (repo / "check.py").write_text(
        "from pathlib import Path\nassert Path('value.txt').read_text().strip() == 'after'\n", encoding="utf-8",
    )
    git("add", "value.txt", "check.py")
    base = git("commit-tree", git("write-tree"), "-m", "initial")
    git("update-ref", "HEAD", base)
    git("worktree", "add", "--detach", str(worker), base)
    check = AcceptanceCriterion(
        id="edit", text="Value was updated", check=f'"{sys.executable}" -E -B check.py', mode="must_pass",
    )
    task, _ = ledger.prepare_task(
        run_id=run_id, request_id="writer", project_root=str(repo), base_commit=base,
        agent_id="native:worker", family="native", model=None, effort=None,
        brief=TaskBrief(goal="Update value", access="write", write_scope=["value.txt"], acceptance_criteria=[check]),
    )
    tid = task["task_id"]
    ledger.set_task_paths(tid, worktree_path=str(worker))
    (worker / "value.txt").write_text("after\n", encoding="utf-8")
    result = subprocess.run([sys.executable, "-E", "-B", "check.py"], cwd=worker, check=True)
    return ledger.submit_native_result(
        TaskExecutionResult(
            run_id=run_id, task_id=tid, attempt=1, state="succeeded", claimed=ClaimedReport(status="done"),
            observed=ObservedReport(
                agent_id=task["agent_id"], family=task["family"], cwd=str(worker), diff_files=["value.txt"],
                exit_code=result.returncode, duration_s=0.0,
                checks=[VerificationCheckResult(
                    id=check.id, cmd=check.check, exit_code=result.returncode, passed=True, mode=check.mode,
                )],
            ),
        ),
        lease_token=task["lease_token"],
    )


def test_async_git_setup_accept_drain_and_wait(paths, tmp_path, monkeypatch, capsys):
    run_setup(host="generic-mcp", paths=paths)
    set_async_rollout(paths, True)
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    # Keep the queued job for the foreground drain so there is no child process race.
    monkeypatch.setattr(integration_jobs, "spawn_integration_drain", lambda *a, **kw: None)
    ledger = Ledger(paths.db_path)
    run_id = "s4-git-async"
    task = prepare_git_writer(tmp_path, ledger, run_id)
    receipt = json.loads(decide_task_operation(
        run_id, task["task_id"], task["revision"], decision="accept", integration_mode="async",
        idempotency_key="s4-git-async-1", verify_scope="full", paths=paths,
    ))
    assert receipt["ok"], receipt
    assert receipt["state"] == "accepted" and receipt["verification_passed"] is None
    job_id = receipt["job_id"]
    assert ledger.get_integration_job(job_id)["state"] == "queued"
    assert ledger.list_pending_merges(run_id)
    drain_status = integration_jobs.drain_integration_jobs(run_id, ledger=ledger, paths=paths)
    assert drain_status == 0, ledger.get_integration_job(job_id)
    assert ledger.get_integration_job(job_id)["state"] == "passed", ledger.list_integration_verifications(run_id)
    assert cli.main([
        "wait", run_id, "--after-seq", str(receipt["after_seq"]), "--job-id", job_id, "--json",
    ]) == 0
    page = json.loads(capsys.readouterr().out)
    assert page["reason"] == "verification_done" and page["verification_passed"] is True
    assert ledger.get_task(task["task_id"])["integrated"] == 1
    with ledger._tx() as conn:
        assert conn.execute("SELECT COUNT(*) FROM pending_merge").fetchone()[0] == 0
    integrated = Path(ledger.get_run(run_id)["integration_worktree"])
    assert (integrated / "value.txt").read_text(encoding="utf-8").strip() == "after"
    proof, = ledger.list_integration_verifications(run_id)
    assert proof["verification_level"] == "full"
    executed, = json.loads(proof["checks_json"])
    assert executed["passed"] is True and executed["exit_code"] == 0
