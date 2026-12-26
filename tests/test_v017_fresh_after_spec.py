"""Regression spec for OB-F-9296B44F: `fresh_after` must only consider unresolved high/blocker findings."""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest

from oh_bros.contracts import (
    AccessMode,
    ClaimedReport,
    ObservedReport,
    ParsedFinding,
    RiskLevel,
    TaskBrief,
    TaskExecutionResult,
    TaskRole,
    TaskState,
    load_perf_rollout_config,
)
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import integrator


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-c", "user.name=FreshAfter Spec", "-c", "user.email=spec@example.test", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    return result.stdout.strip()


def _init_repo(repo: Path) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init")
    _git(repo, "config", "core.autocrlf", "false")
    (repo / "value.py").write_text("x = 1\n", encoding="utf-8")
    (repo / ".oh-bros.yaml").write_text(
        json.dumps(
            {
                "hydration": {"mode": "none"},
                "verification": {"baseline_required": False, "require_checks": "none"},
            }
        ),
        encoding="utf-8",
    )
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base")
    return _git(repo, "rev-parse", "HEAD")


def _commit_file(repo: Path, rel: str, content: str, msg: str = "change") -> str:
    target = repo / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")
    _git(repo, "add", rel)
    _git(repo, "commit", "-m", msg)
    return _git(repo, "rev-parse", "HEAD")


def _sql(db_path: Path, statement: str, params: tuple[Any, ...] = ()) -> None:
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute(statement, params)


def _set_review_plan_v2(paths: OhBrosPaths, enabled: bool) -> None:
    pref = paths.config_dir / "preferences.yaml"
    pref.write_text(
        f"perf_rollout:\n  review_plan_v2: {'true' if enabled else 'false'}\n",
        encoding="utf-8",
    )
    assert load_perf_rollout_config(paths).review_plan_v2 is enabled


class _FreshAfterHarness:
    """Self-contained git + separate integration worktree harness so `base_moved` stays False."""

    def __init__(self, tmp_path: Path, paths: OhBrosPaths, run_id: str) -> None:
        self.paths = paths
        self.run_id = run_id
        self.ledger = Ledger(paths.db_path)
        self.project = tmp_path / f"project_{run_id}"
        self.base_head = _init_repo(self.project)
        self.int_wt = tmp_path / f"int_wt_{run_id}"
        shutil.copytree(self.project, self.int_wt)
        self.head = _commit_file(self.int_wt, "value.py", "x = 2\n", "round 1")
        self.ledger.ensure_run(run_id, str(self.project), base_commit=self.base_head)
        self.ledger.set_run_integration_info(run_id, worktree=str(self.int_wt))
        self.run_dir = paths.runs_dir / run_id
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self._seq = 0
        self.writer_id = self._add_integrated_writer("writer-1", risk=RiskLevel.MEDIUM)

    def _add_integrated_writer(self, request_id: str, *, risk: RiskLevel = RiskLevel.MEDIUM) -> str:
        brief = TaskBrief(
            goal="implement change",
            access=AccessMode.WRITE,
            write_scope=["value.py"],
            risk=risk,
        )
        row, _ = self.ledger.prepare_task(
            run_id=self.run_id,
            request_id=request_id,
            project_root=str(self.project),
            brief=brief,
            agent_id="writer-a",
            family="openai",
            model=None,
            effort=None,
            base_commit=self.base_head,
        )
        result = {
            "claimed": {"status": "done", "findings": []},
            "observed": {"diff_files": ["value.py"], "added_lines": 2},
        }
        _sql(
            self.ledger.db_path,
            "UPDATE tasks SET integrated = 1, state = 'accepted', result_json = ? WHERE task_id = ?",
            (json.dumps(result), str(row["task_id"])),
        )
        return str(row["task_id"])

    def advance_tree(self, content: str, msg: str = "fix") -> str:
        self.head = _commit_file(self.int_wt, "value.py", content, msg)
        return self.head

    def gate(self) -> dict[str, Any]:
        run = self.ledger.get_run(self.run_id)
        assert run is not None
        return integrator._evaluate_release_gate(run, self.run_dir, self.ledger)

    def evidence(self) -> dict[str, Any]:
        run = self.ledger.get_run(self.run_id)
        assert run is not None
        return integrator.collect_release_gate_evidence(run, self.run_dir, self.ledger)

    def record_full_proof(self, *, created_at: str) -> dict[str, Any]:
        ev = self.evidence()
        self.ledger.record_integration_verification(
            self.run_id,
            integration_state_id=str(ev["state_id"]),
            spec_digest=str(ev["spec_digest"]),
            passed=True,
            checks=[],
        )
        _sql(
            self.ledger.db_path,
            "UPDATE integration_verifications SET created_at = ? "
            "WHERE run_id = ? AND integration_state_id = ? AND spec_digest = ?",
            (created_at, self.run_id, str(ev["state_id"]), str(ev["spec_digest"])),
        )
        return self.evidence()

    def seed_full_review(
        self,
        *,
        created_at: str,
        family: str = "google",
        agent_id: str = "reviewer-c",
        verdict: str = "pass",
        coverage: bool | None = True,
        state_id: str | None = None,
        policy_digest: str | None = None,
        refs: tuple[str, ...] = ("blind-integration-full.md",),
    ) -> str:
        self._seq += 1
        ev = self.evidence()
        brief = TaskBrief(
            goal="review integration",
            role=TaskRole.VERIFY_REVIEW,
            access=AccessMode.READ_ONLY,
            review_target="integration",
            upstream_refs=list(refs),
        )
        row, _ = self.ledger.prepare_task(
            run_id=self.run_id,
            request_id=f"rev-{self._seq}",
            project_root=str(self.project),
            brief=brief,
            agent_id=agent_id,
            family=family,
            model=None,
            effort=None,
            base_commit=self.base_head,
        )
        observed: dict[str, Any] = {
            "agent_id": agent_id,
            "family": family,
            "cwd": str(self.project),
            "exit_code": 0,
            "duration_s": 0.1,
            "review_target": "integration",
            "integration_state_id": state_id if state_id is not None else ev["state_id"],
            "spec_digest": ev["spec_digest"],
            "review_policy_digest": policy_digest if policy_digest is not None else ev["review_policy_digest"],
            "contract_sha256": ev["contract_sha256"],
            "review_verdict": verdict,
            "review_coverage_ok": coverage,
        }
        payload = {"claimed": {"status": "done", "findings": []}, "observed": observed}
        _sql(
            self.ledger.db_path,
            "UPDATE tasks SET state = 'succeeded', attempt = 1, created_at = ?, updated_at = ?, result_json = ? "
            "WHERE task_id = ?",
            (created_at, created_at, json.dumps(payload), str(row["task_id"])),
        )
        return str(row["task_id"])

    def log_review_findings(
        self,
        findings: list[ParsedFinding],
        *,
        state_id: str | None = None,
        verdict: str = "fail",
        family: str = "google",
        agent_id: str = "reviewer-c",
        updated_at: str | None = None,
    ) -> list[dict[str, Any]]:
        self._seq += 1
        ev = self.evidence()
        target_state = state_id if state_id is not None else str(ev["state_id"])
        brief = TaskBrief(
            goal="review integration",
            role=TaskRole.VERIFY_REVIEW,
            access=AccessMode.READ_ONLY,
            review_target="integration",
            upstream_refs=["blind-integration-full.md"],
        )
        row, _ = self.ledger.prepare_task(
            run_id=self.run_id,
            request_id=f"rev-find-{self._seq}",
            project_root=str(self.project),
            brief=brief,
            agent_id=agent_id,
            family=family,
            model=None,
            effort=None,
            base_commit=self.base_head,
        )
        tid = str(row["task_id"])
        attempt, slot = self.ledger.claim_task_attempt(
            task_id=tid,
            account_key=f"acct-{tid}",
            pid=os.getpid(),
        )
        result = TaskExecutionResult(
            run_id=self.run_id,
            task_id=tid,
            attempt=attempt,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="findings", findings=findings),
            observed=ObservedReport(
                agent_id=agent_id,
                family=family,
                cwd=str(self.project),
                exit_code=0,
                duration_s=0.1,
                review_target="integration",
                integration_state_id=target_state,
                spec_digest=str(ev["spec_digest"]),
                review_policy_digest=str(ev["review_policy_digest"]),
                contract_sha256=str(ev["contract_sha256"]),
                review_verdict=verdict,
                review_coverage_ok=True,
            ),
        )
        assert self.ledger.commit_attempt_result(result=result, slot_id=slot) is True
        if updated_at is not None:
            _sql(
                self.ledger.db_path,
                "UPDATE review_findings SET created_at = ?, updated_at = ? WHERE run_id = ? AND source_task_id = ?",
                (updated_at, updated_at, self.run_id, tid),
            )
            _sql(
                self.ledger.db_path,
                "UPDATE tasks SET created_at = ?, updated_at = ? WHERE task_id = ?",
                (updated_at, updated_at, tid),
            )
        return [f for f in self.ledger.list_review_findings(self.run_id) if f["source_task_id"] == tid]


@pytest.fixture
def paths() -> OhBrosPaths:
    resolved = resolve_paths()
    ensure_dirs(resolved)
    return resolved


@pytest.mark.parametrize("severity", ["high", "blocker"])
@pytest.mark.parametrize("status", ["open", "confirmed", "fixing", "fixed_pending_verification"])
def test_unresolved_blocking_finding_with_newer_updated_at_invalidates_older_review(
    tmp_path: Path, paths: OhBrosPaths, severity: str, status: str
) -> None:
    _set_review_plan_v2(paths, True)
    h = _FreshAfterHarness(tmp_path, paths, f"unres-{severity}-{status}")
    h.record_full_proof(created_at="2025-01-01T00:00:05+00:00")
    logged = h.log_review_findings(
        [ParsedFinding(severity=severity, kind="bug", location="value.py:1", detail="defect")],
        updated_at="2025-01-01T00:00:01+00:00",
    )
    fid = logged[0]["finding_id"]
    for step in ("confirmed", "fixing", "fixed_pending_verification"):
        if step == status:
            h.ledger.transition_review_finding(h.run_id, fid, step)
            break
        if status != "open":
            h.ledger.transition_review_finding(h.run_id, fid, step)
    _sql(
        h.ledger.db_path,
        "UPDATE review_findings SET updated_at = ? WHERE finding_id = ?",
        ("2025-01-01T00:00:20+00:00", fid),
    )
    h.seed_full_review(created_at="2025-01-01T00:00:10+00:00")

    gate = h.gate()
    assert gate["review_task_id"] is None
    assert gate["delivered_review_families"] == []
    assert gate["review_pending"] == "integration"
    assert gate["review_ok"] is False
    assert gate["release_gate"]["allowed"] is False


@pytest.mark.parametrize("severity", ["high", "blocker"])
def test_transitioning_blocking_finding_to_resolved_after_passing_review_keeps_gate_green(
    tmp_path: Path, paths: OhBrosPaths, severity: str
) -> None:
    _set_review_plan_v2(paths, True)
    h = _FreshAfterHarness(tmp_path, paths, f"res-same-{severity}")
    h.record_full_proof(created_at="2025-01-01T00:00:05+00:00")
    logged = h.log_review_findings(
        [ParsedFinding(severity=severity, kind="bug", location="value.py:1", detail="defect")],
        updated_at="2025-01-01T00:00:06+00:00",
    )
    fid = logged[0]["finding_id"]
    review_ts = "2025-01-01T00:00:10+00:00"
    review_id = h.seed_full_review(created_at=review_ts)

    blocked = h.gate()
    assert blocked["review_pending"] == "integration"
    assert blocked["review_ok"] is False
    assert blocked["release_gate"]["allowed"] is False

    for step in ("confirmed", "fixing", "fixed_pending_verification", "resolved"):
        h.ledger.transition_review_finding(h.run_id, fid, step)
    resolved_row = h.ledger.list_review_findings(h.run_id)[0]
    assert resolved_row["status"] == "resolved"
    assert str(resolved_row["updated_at"]) > review_ts

    gate = h.gate()
    assert gate["review_task_id"] == review_id
    assert gate["review_pending"] is None
    assert gate["review_ok"] is True
    assert gate["release_gate"]["allowed"] is True


def test_cross_commit_fix_proof_pass_then_manual_resolve_keeps_gate_green(
    tmp_path: Path, paths: OhBrosPaths
) -> None:
    _set_review_plan_v2(paths, True)
    h = _FreshAfterHarness(tmp_path, paths, "cross-commit-resolve")
    state_1 = str(h.evidence()["state_id"])
    h.record_full_proof(created_at="2025-01-01T00:00:02+00:00")
    logged = h.log_review_findings(
        [ParsedFinding(severity="blocker", kind="gate", location="value.py:1", detail="broken")],
        state_id=state_1,
        updated_at="2025-01-01T00:00:03+00:00",
    )
    fid = logged[0]["finding_id"]

    # Fix lands on integration worktree -> new state_2 + full proof + passing review.
    h.advance_tree("x = 3\n", "fix blocker")
    state_2 = str(h.evidence()["state_id"])
    assert state_2 != state_1
    h.record_full_proof(created_at="2025-01-01T00:00:05+00:00")
    review_ts = "2025-01-01T00:00:10+00:00"
    review_id = h.seed_full_review(created_at=review_ts, state_id=state_2)

    assert h.gate()["review_pending"] == "integration"
    assert h.gate()["release_gate"]["allowed"] is False

    for step in ("confirmed", "fixing", "fixed_pending_verification", "resolved"):
        h.ledger.transition_review_finding(h.run_id, fid, step)
    resolved_row = h.ledger.list_review_findings(h.run_id)[0]
    assert str(resolved_row["updated_at"]) > review_ts

    gate = h.gate()
    assert gate["base_moved"] is False
    assert gate["proof_ok"] is True
    assert gate["review_task_id"] == review_id
    assert gate["review_pending"] is None
    assert gate["review_ok"] is True
    assert gate["release_gate"]["allowed"] is True


def test_adjudicated_finding_with_newer_updated_at_does_not_invalidate_passing_review(
    tmp_path: Path, paths: OhBrosPaths
) -> None:
    _set_review_plan_v2(paths, True)
    h = _FreshAfterHarness(tmp_path, paths, "adjudicated-fresh")
    h.record_full_proof(created_at="2025-01-01T00:00:05+00:00")
    logged = h.log_review_findings(
        [ParsedFinding(severity="high", kind="bug", location="value.py:1", detail="accepted risk")],
        updated_at="2025-01-01T00:00:06+00:00",
    )
    fid = logged[0]["finding_id"]
    h.ledger.record_finding_adjudication(
        h.run_id,
        finding_key=fid,
        disposition="accepted_risk",
        rationale="user verified exception",
        severity="high",
        decided_by="user",
    )
    adjudicated_row = h.ledger.list_review_findings(h.run_id)[0]
    assert adjudicated_row["status"] == "adjudicated"

    review_ts = "2025-01-01T00:00:10+00:00"
    assert str(adjudicated_row["updated_at"]) > review_ts
    # Policy digest already reflects the adjudication; the newer updated_at must not discard the review.
    review_id = h.seed_full_review(created_at=review_ts)

    gate = h.gate()
    assert gate["review_task_id"] == review_id
    assert gate["review_pending"] is None
    assert gate["review_ok"] is True
    assert gate["release_gate"]["allowed"] is True


def test_reopening_adjudicated_finding_invalidates_older_review_until_fresh_review_and_resolve(
    tmp_path: Path, paths: OhBrosPaths
) -> None:
    _set_review_plan_v2(paths, True)
    h = _FreshAfterHarness(tmp_path, paths, "reopen-adjudicated")
    h.record_full_proof(created_at="2025-01-01T00:00:05+00:00")
    pre_adj_policy = str(h.evidence()["review_policy_digest"])
    logged = h.log_review_findings(
        [ParsedFinding(severity="high", kind="bug", location="value.py:1", detail="reopen me")],
        updated_at="2025-01-01T00:00:06+00:00",
    )
    fid = logged[0]["finding_id"]
    h.ledger.record_finding_adjudication(
        h.run_id,
        finding_key=fid,
        disposition="false_positive",
        rationale="initial dismissal",
        severity="high",
        decided_by="user",
    )
    # Seed an older passing review matching the post-reopen (no-adjudication) policy digest.
    old_review_ts = "2025-01-01T00:00:10+00:00"
    h.seed_full_review(created_at=old_review_ts, policy_digest=pre_adj_policy)

    # Re-opening sets status='open' and updated_at=now (> old_review_ts).
    assert h.ledger.delete_finding_adjudication(h.run_id, fid) is True
    reopened = h.ledger.list_review_findings(h.run_id)[0]
    assert reopened["status"] == "open"
    reopen_ts = str(reopened["updated_at"])
    assert reopen_ts > old_review_ts

    # Old review is invalidated by fresh_after >= reopen_ts.
    after_reopen = h.gate()
    assert after_reopen["review_task_id"] is None
    assert after_reopen["review_pending"] == "integration"
    assert after_reopen["review_ok"] is False
    assert after_reopen["release_gate"]["allowed"] is False

    # A fresh review created after reopen_ts is accepted once the finding is resolved.
    fresh_ts = "2099-01-01T00:00:00+00:00"
    fresh_id = h.seed_full_review(created_at=fresh_ts, family="deepseek", agent_id="reviewer-b")
    assert h.gate()["review_pending"] == "integration"
    assert h.gate()["release_gate"]["allowed"] is False

    for step in ("confirmed", "fixing", "fixed_pending_verification", "resolved"):
        h.ledger.transition_review_finding(h.run_id, fid, step)
    final_gate = h.gate()
    assert final_gate["review_task_id"] == fresh_id
    assert final_gate["review_pending"] is None
    assert final_gate["review_ok"] is True
    assert final_gate["release_gate"]["allowed"] is True


def test_plan_v2_and_proof_freshness_stay_intact_when_all_findings_resolved_and_flag_off(
    tmp_path: Path, paths: OhBrosPaths
) -> None:
    _set_review_plan_v2(paths, True)
    h = _FreshAfterHarness(tmp_path, paths, "sticky-plan-v2")
    h.record_full_proof(created_at="2025-01-01T00:00:10+00:00")
    logged = h.log_review_findings(
        [ParsedFinding(severity="high", kind="bug", location="value.py:1", detail="fixed")],
        updated_at="2025-01-01T00:00:01+00:00",
    )
    fid = logged[0]["finding_id"]
    for step in ("confirmed", "fixing", "fixed_pending_verification", "resolved"):
        h.ledger.transition_review_finding(h.run_id, fid, step)

    # Toggle review_plan_v2 OFF while resolved findings remain in the ledger.
    _set_review_plan_v2(paths, False)

    # Pre-proof review must still be rejected because `plan_v2 = bool(findings) or ...` keeps proof freshness.
    h.seed_full_review(created_at="2025-01-01T00:00:05+00:00", coverage=True)
    assert h.gate()["review_task_id"] is None
    assert h.gate()["review_ok"] is False
    assert h.gate()["release_gate"]["allowed"] is False

    # Post-proof review with coverage=None (allowed only in v1) must still fail under sticky plan_v2.
    h.seed_full_review(created_at="2025-01-01T00:00:12+00:00", coverage=None)
    assert h.gate()["review_ok"] is False
    assert h.gate()["release_gate"]["allowed"] is False

    # Post-proof review with coverage=True passes cleanly.
    passing_id = h.seed_full_review(created_at="2025-01-01T00:00:15+00:00", coverage=True)
    gate = h.gate()
    assert gate["review_task_id"] == passing_id
    assert gate["review_pending"] is None
    assert gate["review_ok"] is True
    assert gate["release_gate"]["allowed"] is True


def test_mixed_resolved_unresolved_blocking_and_non_blocking_medium_findings(
    tmp_path: Path, paths: OhBrosPaths
) -> None:
    _set_review_plan_v2(paths, True)
    h = _FreshAfterHarness(tmp_path, paths, "mixed-findings")
    h.record_full_proof(created_at="2025-01-01T00:00:05+00:00")
    logged = h.log_review_findings(
        [
            ParsedFinding(severity="high", kind="bug", location="value.py:1", detail="high one"),
            ParsedFinding(severity="blocker", kind="gate", location="value.py:2", detail="blocker two"),
            ParsedFinding(severity="medium", kind="perf", location="value.py:3", detail="medium advisory"),
        ],
        updated_at="2025-01-01T00:00:06+00:00",
    )
    high_id = next(f["finding_id"] for f in logged if f["severity"] == "high")
    blocker_id = next(f["finding_id"] for f in logged if f["severity"] == "blocker")
    medium_id = next(f["finding_id"] for f in logged if f["severity"] == "medium")

    review_ts = "2025-01-01T00:00:10+00:00"
    review_id = h.seed_full_review(created_at=review_ts)

    # Resolve the high finding at a newer timestamp (> review_ts) and bump medium finding too.
    for step in ("confirmed", "fixing", "fixed_pending_verification", "resolved"):
        h.ledger.transition_review_finding(h.run_id, high_id, step)
    _sql(
        h.ledger.db_path,
        "UPDATE review_findings SET updated_at = ? WHERE finding_id = ?",
        ("2099-01-01T00:00:00+00:00", medium_id),
    )

    # Open blocker (updated_at=00:00:06 <= review_ts) does not discard the review via resolved/medium timestamps,
    # yet still blocks the release gate via `if blocking: review_pending = "integration"`.
    mid_gate = h.gate()
    assert mid_gate["review_task_id"] == review_id
    assert mid_gate["review_pending"] == "integration"
    assert mid_gate["review_ok"] is False
    assert mid_gate["release_gate"]["allowed"] is False

    # Resolving the remaining blocker unblocks the gate even though medium remains open with a newer updated_at.
    for step in ("confirmed", "fixing", "fixed_pending_verification", "resolved"):
        h.ledger.transition_review_finding(h.run_id, blocker_id, step)
    final_gate = h.gate()
    assert final_gate["review_task_id"] == review_id
    assert final_gate["review_pending"] is None
    assert final_gate["review_ok"] is True
    assert final_gate["release_gate"]["allowed"] is True
