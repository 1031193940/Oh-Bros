"""Fault injection for bounded review replay and the post-timeout salvage window."""

import sys
import threading
import time
from pathlib import Path
from unittest.mock import Mock

import pytest
import test_m2_salvage_timeout_spec as salvage
import test_p0_review_replay_spec as spec
from test_m2_salvage_timeout_spec import lab as lab, stub_worker as stub_worker
from test_p0_review_replay_spec import db as db
from test_windows_sandbox_policy import _RecordedWorker

from oh_bros import mcp_server, runner
from oh_bros.contracts import ParsedFinding, ProjectContract, TaskBrief, TaskState
from oh_bros.paths import resolve_paths
from oh_bros.quality import baseline, review_replay, verifier


@pytest.mark.parametrize("budget", [10, 500])
def test_frozen_deadline(db, tmp_path, monkeypatch, budget):
    root, marker = spec._integration_freeze_repo(tmp_path, db, snapshot=True)
    run = Mock(return_value=(124, "timeout", ["<timeout>"]))
    monkeypatch.setattr(verifier, "run_trusted_check_command", run)
    cancel = threading.Event()
    deadline = time.monotonic() + budget
    receipts = review_replay.replay_cited_frozen_checks(
        run_id=spec.RUN, review_target="integration", review_text="Verdict: fail", review_verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="PG-SRC")], project_root=root,
        ledger=db, paths=resolve_paths(), review_meta=spec._integration_freeze_meta(root),
        deadline=deadline, cancel=cancel,
    )
    args = run.call_args.kwargs
    assert args["deadline"] <= deadline and args["cancel"] is cancel
    assert 0 < args["timeout_s"] <= min(budget, 120)
    assert receipts[0].verdict == "inconclusive" and not marker.exists()


def test_expired_never_spawns(tmp_path, monkeypatch):
    monkeypatch.setattr(baseline, "spawn_managed_process", lambda *a, **kw: pytest.fail("late spawn"))
    rc, _, cases = baseline.run_trusted_check_command(
        "exit 0", cwd=tmp_path, project_root=tmp_path, env_allowlist=[], deadline=time.monotonic(),
    )
    assert rc == 124 and cases == ["<timeout>"]


def test_deadline_kills_running_check(tmp_path):
    start = time.monotonic()
    rc, _, cases = baseline.run_trusted_check_command(
        f'"{sys.executable}" -c "import time; time.sleep(15)"', cwd=tmp_path,
        project_root=tmp_path, env_allowlist=[], deadline=start + 0.4,
    )
    assert rc == 124 and cases == ["<timeout>"]
    assert time.monotonic() - start < 5


def test_cancel_running_tree_restores_overlay(tmp_path):
    root = tmp_path / "tree"
    root.mkdir()
    gate = root / "gate.py"
    started, leaked = tmp_path / "started", tmp_path / "leaked"
    gate.write_text(f"from pathlib import Path\nimport time\nPath({str(started)!r}).touch()\n"
                    f"time.sleep(1)\nPath({str(leaked)!r}).touch()\n")
    frozen = verifier.freeze_test_paths(source_root=root, run_dir=tmp_path / "run", frozen_paths=["gate.py"])
    gate.write_bytes(b"candidate")
    cancel = threading.Event()

    def interrupt():
        end = time.monotonic() + 8
        while not started.exists() and time.monotonic() < end:
            time.sleep(0.01)
        cancel.set()

    watcher = threading.Thread(target=interrupt, daemon=True)
    watcher.start()
    rc, _, _ = review_replay._run_replay_check(
        criterion_id="gate", cmd=f'"{sys.executable}" gate.py', exec_cwd=root, project_root=root,
        contract=ProjectContract(), freeze_dir=frozen, cancel=cancel,
    )
    watcher.join(1)
    assert started.exists() and rc == 124 and gate.read_bytes() == b"candidate"
    time.sleep(1.1)
    assert not leaked.exists()


@pytest.mark.parametrize("native", [False, True])
def test_review_pending_and_timing(db, tmp_path, monkeypatch, native):
    root, pack = spec._workspace_diff_pack(db, tmp_path)
    report = "## Status\ndone\n## Summary\nReviewed.\nVerdict: pass\nInspected pkg/amount.py:1."
    if native:
        tid, token = spec._native_review_task(db, root, pack.pack_path)
    else:
        spec._save_agent(db)
        brief = TaskBrief(goal="review", role="verify_review", access="read_only",
                          review_target="workspace_diff", upstream_refs=[str(pack.pack_path)])
        row, _ = db.prepare_task(run_id=spec.RUN, request_id="cli", project_root=str(root), brief=brief,
                                 agent_id="codex", family="openai", model="openai-flagship", effort="xhigh")
        tid = row["task_id"]
        events = [{"type": "item.completed", "item": {"type": "agent_message", "text": report}}]
        monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _RecordedWorker(events))
    attempt = resolve_paths().runs_dir / spec.RUN / "tasks" / tid / "a1"

    def timeout(*, deadline, cancel, **kwargs):
        assert 0 < deadline - time.monotonic() <= (45 if native else 120)
        assert isinstance(cancel, threading.Event)
        assert any(report in p.read_text(encoding="utf-8") for p in attempt.glob("*.md"))
        time.sleep(0.02)
        if native:
            raise TimeoutError
        cancel.set()
        return []

    monkeypatch.setattr(mcp_server if native else runner, "replay_cited_frozen_checks", timeout)
    if native:
        spec._submit(tid, token, report)
    else:
        runner.execute_task(tid)
        spans = [s for s in db.list_spans(spec.RUN) if s["phase"] == "review_replay"]
        assert len(spans) == 1 and spans[0]["end_s"] is not None
    obs = spec._stored_observed(db, tid)
    assert db.get_task(tid)["state"] == TaskState.NEEDS_DECISION.value
    assert obs["liveness_diagnostics"]["verification_pending"]["reason"] == ("timeout" if native else "cancelled")
    assert obs["review_verdict"] != "pass" and report in Path(obs["report_artifact_ref"]).read_text(encoding="utf-8")
    phases = db.get_attempt_phases(tid)[0]
    assert phases["total_s"] >= phases["replay_s"] >= 0.019
    assert obs["phase_timings"]["replay_s"] == phases["replay_s"]


@pytest.mark.parametrize("elapsed", [0.15, 900.0])
def test_salvage_measures_from_watchdog(lab, stub_worker, monkeypatch, elapsed):
    tid = salvage._salvage_write_task(lab, "portal", timeout_s=900)
    marker = salvage._attempt_dir(lab, tid) / "timeout"
    stub_worker.scripts["portal"] = (
        f"(attempt / {salvage.SELFCHECK_REQUEST_NAME!r}).touch()\ntime.sleep(0.15)\n"
        + salvage._write_core_script(42, marker)
    )
    entered, release = threading.Event(), threading.Event()
    clock = Mock(wraps=time)
    monkeypatch.setattr(runner, "time", clock)

    def poll(self, **kwargs):
        if (self.attempt_dir / salvage.SELFCHECK_REQUEST_NAME).exists():
            entered.set()
            release.wait(6)

    def trigger(self):
        if marker.exists() and entered.is_set():
            clock.monotonic.side_effect = lambda: time.monotonic() + (elapsed - 0.15)
            threading.Timer(0.6, release.set).start()
            return True, "timeout"
        return False, ""

    monkeypatch.setattr(runner.ActivityWatchdog, "check", trigger)
    monkeypatch.setattr(runner.SelfCheckPortal, "poll_and_run", poll)
    result = runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.NEEDS_DECISION and result.observed.salvaged_from_timeout
    assert result.observed.checks and all(check.passed for check in result.observed.checks)
