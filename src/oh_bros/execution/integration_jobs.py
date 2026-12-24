"""One-shot integration worker. Foreground takeover uses the same workspace lock and fence."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import uuid
from contextlib import suppress
from copy import copy
from pathlib import Path
from typing import Any

from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.recursion_guard import check_recursion_guard
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, compute_task_logged_state_digest, validate_run_id
from oh_bros.workspace import integrator as integration
from oh_bros.workspace.snapshot_evidence import _checked_worktree, _integration_state_id, tree_fingerprint


def _wake(paths: OhBrosPaths) -> None:
    with suppress(OSError):
        marker = paths.data_dir / "runtime/integration.wake"
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.touch()


def spawn_integration_drain(run_id: str, job_id: str, *, paths: OhBrosPaths) -> None:
    _wake(paths)
    with suppress(OSError, ValueError, subprocess.SubprocessError):
        log = paths.runs_dir / validate_run_id(run_id) / "logs" / f"integrate-{uuid.UUID(job_id).hex}.log"
        if any(integration.is_reparse_or_symlink(p) for p in (log.parent.parent, log.parent, log)):
            return
        log.parent.mkdir(parents=True, exist_ok=True)
        options: dict[str, Any] = {"start_new_session": True}
        if sys.platform == "win32":
            options = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.DETACHED_PROCESS}
        with log.open("ab") as stream:
            subprocess.Popen([sys.executable, "-m", __name__, run_id, "--drain"], stdin=subprocess.DEVNULL,
                             stdout=stream, stderr=stream, env=dict(os.environ, OH_BROS_DATA_DIR=str(paths.data_dir)),
                             **options)


def _renew(ledger: Ledger, job: dict[str, Any], stop: threading.Event) -> None:
    while not stop.wait(10):
        if not ledger.renew_integration_job(job):
            return


def _execute(ledger: Ledger, run: dict[str, Any], paths: OhBrosPaths, job: dict[str, Any]) -> None:
    rid, batch = run["run_id"], json.loads(job["batch_json"])
    tid, directory = batch["task_id"], paths.runs_dir / rid
    task = ledger.get_task(tid)
    if (not task or task["state"] != "accepted" or task["run_id"] != rid or ledger.get_unmet_dependencies(tid)
            or compute_task_logged_state_digest(dict(task, integrated=0)) != batch["candidate_digest"]):
        raise ConflictError("integration_batch_changed")
    git = bool(run["base_commit"])
    target = directory / "integration/snapshot"
    if integration._integration_dir_reparse_error(directory) or (not git and integration.is_reparse_or_symlink(target)):
        raise ConflictError("unsafe_integration_target")
    pre = job["requested_state_id"] if git else _integration_state_id(directory, target, git=False)
    if not task["integrated"]:
        worker = Path(task["worktree_path"] or "")
        if not task["worktree_path"] or not worker.is_dir() or (
            task["attempt"] and json.loads(task["result_json"] or "{}").get("attempt") != task["attempt"]
        ):
            raise ConflictError("missing_candidate")
        if git:
            _checked_worktree(worker, Path(run["project_root"]))
        candidate = tree_fingerprint(worker)
        if pre == "unknown" or batch.setdefault("pre_tip", pre) != pre or batch.setdefault("worker_tree", candidate) != candidate:
            raise ConflictError("integration_pre_tip_changed")
    job.update(ledger.transition_integration_job(job, "merging", batch=batch))
    _wake(paths)
    # The Git integrator journals parent, subject and expected tree before mutation.
    # Only a uniquely attributable commit may repair a missing integration_log row.
    if git:
        branch, target = integration._ensure_git_integration_env(run, ledger=ledger, paths=paths)
    merged = ledger.get_task(tid) or {}
    if not merged.get("integrated"):
        with ledger._tx(immediate=True) as conn:
            ledger._check_job(conn, job)
            ledger._check_pending_writes(conn, task)
        if git:
            if _integration_state_id(directory, target, git=True) != f"git:{pre}":
                raise ConflictError("integration_pre_tip_changed")
            if integration._integrate_single_git_task(task, worker, task["base_commit_used"] or run["base_commit"],
                                                      target, directory, ledger, expected_branch_ref=f"refs/heads/{branch}"):
                raise ConflictError("merge_conflict")
        else:
            integration._integrate_non_git_task(task, worker, directory, ledger)
    elif not git and "post_tip" not in batch:
        raise ConflictError("unattributed_snapshot")
    post = _integration_state_id(directory, target, git=git)
    logs = [r for r in ledger.list_integrations(rid) if r["status"] == "merged"]
    if (not logs or logs[-1]["task_id"] != tid or post == "unknown" or batch.setdefault("post_tip", post) != post
            or (git and post != "git:" + str(logs[-1]["commit_sha"]))):
        raise ConflictError("integration_post_tip_changed")
    job.update(ledger.transition_integration_job(job, "verifying", batch=batch))
    _wake(paths)
    outcome = integration.IntegrationOutcome(integration_worktree=str(target), merged_tasks=[tid])
    integration._verify_integration(run, ledger, outcome, directory, verify_scope=batch["verify_scope"])
    if outcome.verification_passed:
        ledger.transition_integration_job(job, "passed")
    else:
        ledger.transition_integration_job(job, "failed", failure_kind="verification_failed")


def drain_integration_jobs(run_id: str, *, ledger: Ledger, paths: OhBrosPaths | None = None) -> int:
    paths = paths or resolve_paths()
    ledger = copy(ledger)
    while ledger.get_run(run_id):
        with integration._locked_run_handle(run_id, ledger, paths) as (run, _):
            job = ledger.claim_integration_job(run_id, uuid.uuid4().hex)
            if not job:
                break
            ledger._integration_job = job
            _wake(paths)
            stop = threading.Event()
            heartbeat = threading.Thread(target=_renew, args=(ledger, job, stop), daemon=True)
            heartbeat.start()
            try:
                _execute(ledger, run, paths, job)
            except integration._PostCommitLedgerError:
                return 1  # Leave the journal and expiring lease for reconciliation.
            except Exception as exc:
                with suppress(ConflictError):
                    ledger.transition_integration_job(job, "stale", failure_kind=str(exc)[:200] or type(exc).__name__)
                return 1
            finally:
                stop.set()
                heartbeat.join()
                _wake(paths)
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[2] != "--drain" or check_recursion_guard():
        sys.exit(2)
    sys.exit(drain_integration_jobs(validate_run_id(sys.argv[1]), ledger=Ledger(resolve_paths().db_path)))
