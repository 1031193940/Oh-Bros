"""Spec tests for fail-closed auto-resolution of prior-state `review_findings` under `review_plan_v2`."""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
from collections.abc import Sequence
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest

from oh_bros.contracts import (
    AccessMode,
    ClaimedReport,
    DecisionKind,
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
from oh_bros.storage.sqlite_ledger import (
    SCHEMA_VERSION,
    Ledger,
    _autoresolve_prior_review_findings_in_tx,
)
from oh_bros.workspace import integrator


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-c", "user.name=Autoclose Spec", "-c", "user.email=spec@example.test", *args],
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


class _AutocloseHarness:
    """Multi-round integration harness with isolated project_root and integration_worktree."""

    def __init__(
        self,
        tmp_path: Path,
        paths: OhBrosPaths,
        run_id: str,
        *,
        risk: RiskLevel = RiskLevel.MEDIUM,
        writer_family: str = "openai",
        carried_author_families: list[str] | None = None,
    ) -> None:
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
        self.writer_id = self.add_integrated_writer(
            "writer-1",
            risk=risk,
            family=writer_family,
            carried_author_families=carried_author_families,
        )

    def add_integrated_writer(
        self,
        request_id: str,
        *,
        risk: RiskLevel = RiskLevel.MEDIUM,
        family: str = "openai",
        carried_author_families: list[str] | None = None,
    ) -> str:
        brief = TaskBrief(
            goal="implement change",
            access=AccessMode.WRITE,
            write_scope=["value.py"],
            risk=risk,
            carried_author_families=list(carried_author_families or []),
        )
        row, _ = self.ledger.prepare_task(
            run_id=self.run_id,
            request_id=request_id,
            project_root=str(self.project),
            brief=brief,
            agent_id=f"writer-{request_id}",
            family=family,
            model=None,
            effort=None,
            base_commit=self.base_head,
        )
        result = {
            "claimed": {"status": "done", "findings": []},
            "observed": {
                "agent_id": f"writer-{request_id}",
                "family": family,
                "diff_files": ["value.py"],
                "added_lines": 2,
                "author_families": list(carried_author_families or []),
            },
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

    def evidence(self) -> dict[str, Any]:
        run = self.ledger.get_run(self.run_id)
        assert run is not None
        return integrator.collect_release_gate_evidence(run, self.run_dir, self.ledger)

    def gate(self) -> dict[str, Any]:
        run = self.ledger.get_run(self.run_id)
        assert run is not None
        return integrator._evaluate_release_gate(run, self.run_dir, self.ledger)

    def record_proof(
        self,
        *,
        passed: bool = True,
        verification_level: str = "full",
        state_id: str | None = None,
        spec_digest: str | None = None,
        created_at: str | None = None,
    ) -> dict[str, Any]:
        ev = self.evidence()
        sid = state_id if state_id is not None else str(ev["state_id"])
        sd = spec_digest if spec_digest is not None else str(ev["spec_digest"])
        self.ledger.record_integration_verification(
            self.run_id,
            integration_state_id=sid,
            spec_digest=sd,
            passed=passed,
            checks=[],
            verification_level=verification_level,
        )
        if created_at is not None:
            _sql(
                self.ledger.db_path,
                "UPDATE integration_verifications SET created_at = ? "
                "WHERE run_id = ? AND integration_state_id = ? AND spec_digest = ? AND verification_level = ?",
                (created_at, self.run_id, sid, sd, verification_level),
            )
        return self.evidence()

    def prepare_review(
        self,
        *,
        family: str = "google",
        agent_id: str = "reviewer-c",
        review_target: str | None = "integration",
        refs: Sequence[str] = ("blind-integration-full.md",),
        review_paths: Sequence[str] = (),
        created_at: str | None = None,
    ) -> dict[str, Any]:
        self._seq += 1
        brief = TaskBrief(
            goal="review integration",
            role=TaskRole.VERIFY_REVIEW,
            access=AccessMode.READ_ONLY,
            review_target=review_target,
            upstream_refs=list(refs),
            review_paths=list(review_paths),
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
        if created_at is not None:
            _sql(
                self.ledger.db_path,
                "UPDATE tasks SET created_at = ?, updated_at = ? WHERE task_id = ?",
                (created_at, created_at, str(row["task_id"])),
            )
            refreshed = self.ledger.get_task(str(row["task_id"]))
            assert refreshed is not None
            if "lease_token" in row:
                refreshed["lease_token"] = row["lease_token"]
            return refreshed
        return row

    def commit_review(
        self,
        *,
        family: str = "google",
        obs_family: str | None = None,
        agent_id: str = "reviewer-c",
        state: TaskState = TaskState.SUCCEEDED,
        verdict: str = "pass",
        coverage: bool | None = True,
        findings: list[ParsedFinding] | None = None,
        review_target: str | None = "integration",
        obs_review_target: str | None = "integration",
        refs: Sequence[str] = ("blind-integration-full.md",),
        review_paths: Sequence[str] = (),
        state_id: str | None = None,
        spec_digest: str | None = None,
        policy_digest: str | None = None,
        contract_sha256: str | None = None,
        created_at: str | None = None,
        native: bool = False,
    ) -> dict[str, Any]:
        ev = self.evidence()
        effective_agent = "native:research" if native else agent_id
        row = self.prepare_review(
            family=family,
            agent_id=effective_agent,
            review_target=review_target,
            refs=refs,
            review_paths=review_paths,
            created_at=created_at,
        )
        tid = str(row["task_id"])
        obs_fam_value = family if obs_family is None else obs_family
        observed = ObservedReport(
            agent_id=effective_agent,
            family=obs_fam_value,
            cwd=str(self.project),
            exit_code=0,
            duration_s=0.1,
            review_target=obs_review_target,
            integration_state_id=state_id if state_id is not None else ev["state_id"],
            spec_digest=spec_digest if spec_digest is not None else str(ev["spec_digest"]),
            review_policy_digest=policy_digest if policy_digest is not None else str(ev["review_policy_digest"]),
            contract_sha256=contract_sha256 if contract_sha256 is not None else str(ev["contract_sha256"]),
            review_verdict=verdict,
            review_coverage_ok=coverage,
        )
        claimed = ClaimedReport(
            status="done" if state == TaskState.SUCCEEDED else "needs_decision",
            summary="review done",
            findings=list(findings or []),
        )
        if native:
            result = TaskExecutionResult(
                run_id=self.run_id,
                task_id=tid,
                attempt=1,
                state=state,
                claimed=claimed,
                observed=observed,
            )
            self.ledger.submit_native_result(result, lease_token=str(row["lease_token"]))
        else:
            attempt, slot = self.ledger.claim_task_attempt(
                task_id=tid,
                account_key=f"acct-{tid}",
                pid=os.getpid(),
            )
            result = TaskExecutionResult(
                run_id=self.run_id,
                task_id=tid,
                attempt=attempt,
                state=state,
                claimed=claimed,
                observed=observed,
            )
            assert self.ledger.commit_attempt_result(result=result, slot_id=slot) is True
        updated = self.ledger.get_task(tid)
        assert updated is not None
        return updated

    def seed_round1_findings_and_advance_to_state2(
        self,
        *,
        findings: list[ParsedFinding] | None = None,
        record_state2_proof: bool = True,
        state1_ts: str = "2025-01-01T00:00:02+00:00",
        state2_proof_ts: str = "2025-01-01T00:00:10+00:00",
    ) -> tuple[str, str, list[dict[str, Any]]]:
        state_1 = str(self.evidence()["state_id"])
        self.record_proof(created_at="2025-01-01T00:00:01+00:00")
        round1_findings = findings or [
            ParsedFinding(severity="high", kind="bug", location="value.py:1", detail="round1 defect"),
        ]
        r1 = self.commit_review(
            verdict="fail",
            findings=round1_findings,
            created_at=state1_ts,
        )
        _sql(
            self.ledger.db_path,
            "UPDATE review_findings SET created_at = ?, updated_at = ? WHERE run_id = ? AND source_task_id = ?",
            (state1_ts, state1_ts, self.run_id, str(r1["task_id"])),
        )
        logged = self.ledger.list_review_findings(self.run_id)
        assert logged and all(f["status"] == "open" for f in logged)

        self.advance_tree("x = 3\n", "round 2 fix")
        state_2 = str(self.evidence()["state_id"])
        assert state_2 != state_1
        if record_state2_proof:
            self.record_proof(created_at=state2_proof_ts)
        return state_1, state_2, logged


@pytest.fixture
def paths() -> OhBrosPaths:
    resolved = resolve_paths()
    ensure_dirs(resolved)
    return resolved


# ── Happy Paths ────────────────────────────────────────────────────────────


def test_schema_version_unchanged() -> None:
    assert SCHEMA_VERSION == 7


def test_happy_path_multi_round_commit_attempt_result_resolves_all_prior_unresolved_states(
    tmp_path: Path, paths: OhBrosPaths
) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, "happy-cli")
    _, state_2, logged = h.seed_round1_findings_and_advance_to_state2(
        findings=[
            ParsedFinding(severity="high", kind="bug", location="value.py:1", detail="open one"),
            ParsedFinding(severity="blocker", kind="gate", location="value.py:2", detail="confirmed two"),
            ParsedFinding(severity="high", kind="bug", location="value.py:3", detail="fixing three"),
            ParsedFinding(severity="medium", kind="perf", location="value.py:4", detail="fixed_pending four"),
        ]
    )
    # Move prior-state findings across all 4 unresolved lifecycle states.
    h.ledger.transition_review_finding(h.run_id, logged[1]["finding_id"], "confirmed")
    for step in ("confirmed", "fixing"):
        h.ledger.transition_review_finding(h.run_id, logged[2]["finding_id"], step)
    for step in ("confirmed", "fixing", "fixed_pending_verification"):
        h.ledger.transition_review_finding(h.run_id, logged[3]["finding_id"], step)
    _sql(
        h.ledger.db_path,
        "UPDATE review_findings SET updated_at = ? WHERE run_id = ?",
        ("2025-01-01T00:00:05+00:00", h.run_id),
    )

    ev2 = h.evidence()
    plan_id = h.ledger.save_review_plan(
        h.run_id,
        state_2,
        str(ev2["spec_digest"]),
        {"policy": str(ev2["review_policy_digest"]), "contract": str(ev2["contract_sha256"])},
        [["value.py"]],
        {},
    )

    # Gate is blocked before the passing FULL review on state_2.
    assert h.gate()["release_gate"]["allowed"] is False

    # Passing FULL review with a non-blocking medium finding on state_2 closes all prior-state findings
    # while preserving the new state_2 medium finding.
    r2 = h.commit_review(
        verdict="pass",
        findings=[ParsedFinding(severity="medium", kind="note", location="value.py:1", detail="advisory")],
        created_at="2025-01-01T00:00:15+00:00",
    )
    all_findings = h.ledger.list_review_findings(h.run_id)
    prior_ids = {f["finding_id"] for f in logged}
    prior_after = [f for f in all_findings if f["finding_id"] in prior_ids]
    new_after = [f for f in all_findings if f["finding_id"] not in prior_ids]
    assert len(prior_after) == 4
    assert all(f["status"] == "resolved" for f in prior_after)
    assert len(new_after) == 1
    assert new_after[0]["status"] == "open"
    assert json.loads(new_after[0]["evidence_json"])["state_id"] == state_2

    coverage = json.loads(h.ledger.get_review_plan(h.run_id, plan_id)["coverage_json"])
    assert f"{r2['task_id']}:1" in coverage

    gate = h.gate()
    assert gate["base_moved"] is False
    assert gate["proof_ok"] is True
    assert gate["review_pending"] is None
    assert gate["review_ok"] is True
    assert gate["release_gate"]["allowed"] is True


def test_happy_path_submit_native_result_autoclose(tmp_path: Path, paths: OhBrosPaths) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, "happy-native")
    h.seed_round1_findings_and_advance_to_state2()

    h.commit_review(
        verdict="pass",
        family="google",
        created_at="2025-01-01T00:00:15+00:00",
        native=True,
    )
    findings = h.ledger.list_review_findings(h.run_id)
    assert len(findings) == 1
    assert findings[0]["status"] == "resolved"

    gate = h.gate()
    assert gate["review_pending"] is None
    assert gate["review_ok"] is True
    assert gate["release_gate"]["allowed"] is True


def test_happy_path_wrapped_up_needs_decision_acknowledge_findings_and_idempotency(
    tmp_path: Path, paths: OhBrosPaths
) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, "happy-wrapup-ack")
    _, state_2, _ = h.seed_round1_findings_and_advance_to_state2()
    ev2 = h.evidence()
    plan_id = h.ledger.save_review_plan(
        h.run_id,
        state_2,
        str(ev2["spec_digest"]),
        {"policy": str(ev2["review_policy_digest"]), "contract": str(ev2["contract_sha256"])},
        [["value.py"]],
        {},
    )

    wrapped = h.commit_review(
        state=TaskState.NEEDS_DECISION,
        verdict="pass",
        coverage=True,
        created_at="2025-01-01T00:00:15+00:00",
    )
    # While still in needs_decision, prior finding remains open and gate stays blocked.
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "open"
    assert h.gate()["release_gate"]["allowed"] is False

    # Acknowledging the wrapped-up passing FULL review transitions to findings_logged and resolves prior findings.
    decided = h.ledger.record_decision(
        run_id=h.run_id,
        task_id=str(wrapped["task_id"]),
        expected_revision=int(wrapped["revision"]),
        decision=DecisionKind.ACKNOWLEDGE_FINDINGS,
    )
    assert decided["state"] == TaskState.FINDINGS_LOGGED.value
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "resolved"
    coverage = json.loads(h.ledger.get_review_plan(h.run_id, plan_id)["coverage_json"])
    assert f"{wrapped['task_id']}:1" in coverage

    gate = h.gate()
    assert gate["review_pending"] is None
    assert gate["review_ok"] is True
    assert gate["release_gate"]["allowed"] is True

    # Calling ACKNOWLEDGE_FINDINGS on an already-succeeded passing review is idempotent too.
    r3 = h.commit_review(verdict="pass", family="deepseek", agent_id="reviewer-b", created_at="2025-01-01T00:00:16+00:00")
    decided3 = h.ledger.record_decision(
        run_id=h.run_id,
        task_id=str(r3["task_id"]),
        expected_revision=int(r3["revision"]),
        decision=DecisionKind.ACKNOWLEDGE_FINDINGS,
    )
    assert decided3["state"] == TaskState.FINDINGS_LOGGED.value
    assert h.gate()["release_gate"]["allowed"] is True


@pytest.mark.parametrize("via_ack", [False, True])
def test_sticky_review_findings_autoclose_after_toggling_review_plan_v2_off(
    tmp_path: Path, paths: OhBrosPaths, via_ack: bool
) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, f"sticky-off-{via_ack}")
    h.seed_round1_findings_and_advance_to_state2()

    # Toggle review_plan_v2 OFF while open findings already exist in `review_findings`.
    _set_review_plan_v2(paths, False)

    if via_ack:
        wrapped = h.commit_review(
            state=TaskState.NEEDS_DECISION,
            verdict="pass",
            created_at="2025-01-01T00:00:15+00:00",
        )
        assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "open"
        h.ledger.record_decision(
            run_id=h.run_id,
            task_id=str(wrapped["task_id"]),
            expected_revision=int(wrapped["revision"]),
            decision=DecisionKind.ACKNOWLEDGE_FINDINGS,
        )
    else:
        h.commit_review(verdict="pass", created_at="2025-01-01T00:00:15+00:00")

    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "resolved"
    gate = h.gate()
    assert gate["review_pending"] is None
    assert gate["review_ok"] is True
    assert gate["release_gate"]["allowed"] is True


# ── Fail-Closed Negative Cases ─────────────────────────────────────────────


@pytest.mark.parametrize(
    ("label", "kwargs"),
    [
        ("sharded", {"review_paths": ["value.py"]}),
        ("delta_only", {"refs": ["blind-delta-round1.md"]}),
        ("delta_mixed", {"refs": ["blind-integration-full.md", "blind-delta-round1.md"]}),
        ("focused", {"refs": ["blind-integration-focused-round1.md"]}),
        ("missing_pack_ref", {"refs": []}),
        ("non_integration_pack_ref", {"refs": ["other-pack.md"]}),
        ("coverage_false", {"coverage": False}),
        ("coverage_none", {"coverage": None}),
        ("verdict_fail", {"verdict": "fail"}),
        ("verdict_unverified", {"verdict": "unverified"}),
        ("verdict_empty", {"verdict": ""}),
        ("obs_target_mismatch", {"obs_review_target": "workspace_diff"}),
        (
            "pass_with_high_finding",
            {"findings": [ParsedFinding(severity="high", kind="bug", location="value.py:1", detail="still bad")]},
        ),
        (
            "pass_with_blocker_finding",
            {"findings": [ParsedFinding(severity="blocker", kind="gate", location="value.py:1", detail="blocker")]},
        ),
        ("same_author_family", {"family": "openai", "obs_family": "openai", "agent_id": "writer-a"}),
        ("obs_family_mismatch", {"family": "google", "obs_family": "deepseek"}),
        ("obs_family_empty", {"family": "google", "obs_family": ""}),
        ("obs_family_unknown", {"family": "unknown", "obs_family": "unknown"}),
    ],
)
def test_fail_closed_review_result_variants_never_autoclose(
    tmp_path: Path, paths: OhBrosPaths, label: str, kwargs: dict[str, Any]
) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, f"neg-{label}")
    _, _, logged = h.seed_round1_findings_and_advance_to_state2()
    prior_id = logged[0]["finding_id"]

    h.commit_review(created_at="2025-01-01T00:00:15+00:00", **kwargs)
    by_id = {f["finding_id"]: f for f in h.ledger.list_review_findings(h.run_id)}
    assert by_id[prior_id]["status"] == "open"
    assert h.gate()["release_gate"]["allowed"] is False


def test_fail_closed_missing_obs_family_none_direct_and_ack(tmp_path: Path, paths: OhBrosPaths) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, "neg-obs-family-none")
    _, state_2, _ = h.seed_round1_findings_and_advance_to_state2()
    ev2 = h.evidence()
    row = h.prepare_review(family="google", created_at="2025-01-01T00:00:15+00:00")
    tid = str(row["task_id"])
    brief = TaskBrief.model_validate_json(str(row["brief_json"]))

    # Direct helper call with observed.family=None fails closed.
    obs_none = ObservedReport.model_construct(
        agent_id="reviewer-c",
        family=None,
        cwd=str(h.project),
        exit_code=0,
        duration_s=0.1,
        review_target="integration",
        integration_state_id=state_2,
        spec_digest=str(ev2["spec_digest"]),
        review_policy_digest=str(ev2["review_policy_digest"]),
        contract_sha256=str(ev2["contract_sha256"]),
        review_verdict="pass",
        review_coverage_ok=True,
    )
    res_none = TaskExecutionResult.model_construct(
        run_id=h.run_id,
        task_id=tid,
        attempt=1,
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", findings=[]),
        observed=obs_none,
    )
    _sql(
        h.ledger.db_path,
        "UPDATE tasks SET state = 'succeeded', attempt = 1, result_json = ? WHERE task_id = ?",
        (res_none.model_dump_json(), tid),
    )
    refreshed = h.ledger.get_task(tid)
    assert refreshed is not None
    with h.ledger._tx(immediate=True) as conn:
        assert (
            _autoresolve_prior_review_findings_in_tx(
                conn,
                task_row=refreshed,
                brief=brief,
                result=res_none,
                now="2025-01-01T00:00:16+00:00",
            )
            == 0
        )
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "open"

    # Acknowledging a needs_decision review whose JSON has observed.family=null also fails closed cleanly.
    row2 = h.prepare_review(family="deepseek", agent_id="reviewer-b", created_at="2025-01-01T00:00:17+00:00")
    tid2 = str(row2["task_id"])
    raw_null_family = json.dumps(
        {
            "run_id": h.run_id,
            "task_id": tid2,
            "attempt": 1,
            "state": "needs_decision",
            "claimed": {"status": "needs_decision", "findings": []},
            "observed": {
                "agent_id": "reviewer-b",
                "family": None,
                "cwd": str(h.project),
                "exit_code": 0,
                "duration_s": 0.1,
                "review_target": "integration",
                "integration_state_id": state_2,
                "spec_digest": str(ev2["spec_digest"]),
                "review_policy_digest": str(ev2["review_policy_digest"]),
                "contract_sha256": str(ev2["contract_sha256"]),
                "review_verdict": "pass",
                "review_coverage_ok": True,
            },
        }
    )
    _sql(
        h.ledger.db_path,
        "UPDATE tasks SET state = 'needs_decision', attempt = 1, result_json = ? WHERE task_id = ?",
        (raw_null_family, tid2),
    )
    refreshed2 = h.ledger.get_task(tid2)
    assert refreshed2 is not None
    h.ledger.record_decision(
        run_id=h.run_id,
        task_id=tid2,
        expected_revision=int(refreshed2["revision"]),
        decision=DecisionKind.ACKNOWLEDGE_FINDINGS,
    )
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "open"


def test_fail_closed_inherited_carried_author_family_cannot_autoclose(
    tmp_path: Path, paths: OhBrosPaths
) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(
        tmp_path,
        paths,
        "neg-inherited-author",
        writer_family="openai",
        carried_author_families=["google"],
    )
    h.seed_round1_findings_and_advance_to_state2()

    # Reviewer from inherited author family `google` is NOT independent.
    h.commit_review(family="google", obs_family="google", created_at="2025-01-01T00:00:15+00:00")
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "open"
    assert h.gate()["release_gate"]["allowed"] is False

    # Independent third family `deepseek` succeeds and closes prior findings.
    h.commit_review(
        family="deepseek",
        obs_family="deepseek",
        agent_id="reviewer-b",
        created_at="2025-01-01T00:00:16+00:00",
    )
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "resolved"
    assert h.gate()["release_gate"]["allowed"] is True


@pytest.mark.parametrize("scenario", ["missing", "failed", "incremental", "stale_state", "stale_spec", "pre_proof"])
def test_fail_closed_proof_invariants(tmp_path: Path, paths: OhBrosPaths, scenario: str) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, f"neg-proof-{scenario}")
    state_1, state_2, _ = h.seed_round1_findings_and_advance_to_state2(record_state2_proof=False)

    review_ts = "2025-01-01T00:00:15+00:00"
    if scenario == "missing":
        _sql(h.ledger.db_path, "DELETE FROM integration_verifications WHERE run_id = ?", (h.run_id,))
    elif scenario == "failed":
        h.record_proof(passed=False, verification_level="full", created_at="2025-01-01T00:00:10+00:00")
    elif scenario == "incremental":
        h.record_proof(passed=True, verification_level="incremental", created_at="2025-01-01T00:00:10+00:00")
    elif scenario == "stale_state":
        # Latest verification row is still for state_1 while review targets state_2.
        assert state_1 != state_2
    elif scenario == "stale_spec":
        h.record_proof(
            passed=True,
            verification_level="full",
            spec_digest="0" * 64,
            created_at="2025-01-01T00:00:10+00:00",
        )
    elif scenario == "pre_proof":
        h.record_proof(passed=True, verification_level="full", created_at="2025-01-01T00:00:20+00:00")

    h.commit_review(created_at=review_ts)
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "open"


def test_fail_closed_unresolved_integration_job(tmp_path: Path, paths: OhBrosPaths) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, "neg-unresolved-job")
    _, state_2, _ = h.seed_round1_findings_and_advance_to_state2()
    writer_row = h.ledger.get_task(h.writer_id)
    assert writer_row is not None
    ev2 = h.evidence()
    batch = json.dumps({"task_id": h.writer_id, "revision": int(writer_row["revision"])})
    _sql(
        h.ledger.db_path,
        """
        INSERT INTO integration_jobs(
            job_id, run_id, idempotency_key, payload_digest, receipt_json, mode, batch_json,
            intent_revision, requested_state_id, spec_digest, verify_gen, state, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, 'merge_verify', ?, 0, ?, ?, 0, 'verifying', ?, ?)
        """,
        (
            "job-open-1",
            h.run_id,
            "idem-1",
            "d" * 64,
            "{}",
            batch,
            state_2,
            str(ev2["spec_digest"]),
            "2025-01-01T00:00:12+00:00",
            "2025-01-01T00:00:12+00:00",
        ),
    )

    h.commit_review(created_at="2025-01-01T00:00:15+00:00")
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "open"


def test_fail_closed_newer_adjudication_and_mismatched_review_plan_manifest(
    tmp_path: Path, paths: OhBrosPaths
) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, "neg-plan-and-adj")
    _, state_2, _ = h.seed_round1_findings_and_advance_to_state2()
    ev2 = h.evidence()

    # Mismatched review_plans manifest (wrong policy/contract) fails closed.
    pid = h.ledger.save_review_plan(
        h.run_id,
        state_2,
        str(ev2["spec_digest"]),
        {"policy": "wrong-policy", "contract": str(ev2["contract_sha256"])},
        [["value.py"]],
        {},
    )
    h.commit_review(created_at="2025-01-01T00:00:15+00:00")
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "open"

    # Replace plan with matching manifest, then test adjudication newer than review created_at.
    assert h.ledger.delete_review_plan(h.run_id, pid) is True
    h.ledger.record_finding_adjudication(
        h.run_id,
        finding_key="external-note",
        disposition="out_of_scope",
        rationale="user policy update",
        severity="low",
        decided_by="user",
    )
    _sql(
        h.ledger.db_path,
        "UPDATE finding_adjudications SET created_at = ? WHERE run_id = ?",
        ("2025-01-01T00:00:25+00:00", h.run_id),
    )
    h.commit_review(created_at="2025-01-01T00:00:20+00:00")
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "open"

    # Once a review is created at/after the adjudication timestamp with a matching plan, auto-close succeeds.
    ev2_after = h.evidence()
    h.ledger.save_review_plan(
        h.run_id,
        state_2,
        str(ev2_after["spec_digest"]),
        {"policy": str(ev2_after["review_policy_digest"]), "contract": str(ev2_after["contract_sha256"])},
        [["value.py"]],
        {},
    )
    h.commit_review(created_at="2025-01-01T00:00:30+00:00")
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "resolved"
    assert h.gate()["release_gate"]["allowed"] is True


@pytest.mark.parametrize(
    ("label", "diag_kwargs"),
    [
        ("sharded", {"review_paths": ["value.py"]}),
        ("delta", {"refs": ["blind-delta-round2.md"]}),
        ("focused", {"refs": ["blind-integration-focused-round2.md"]}),
    ],
)
def test_fail_closed_newer_diagnostic_review_on_state2_blocks_older_full_pass(
    tmp_path: Path, paths: OhBrosPaths, label: str, diag_kwargs: dict[str, Any]
) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, f"neg-diag-{label}")
    h.seed_round1_findings_and_advance_to_state2()

    # Prepare an older full review (created at T=15) wrapped up as needs_decision,
    # then commit a NEWER diagnostic review (created at T=20) on state_2.
    older_full = h.commit_review(
        state=TaskState.NEEDS_DECISION,
        verdict="pass",
        created_at="2025-01-01T00:00:15+00:00",
    )
    h.commit_review(
        family="deepseek",
        agent_id="reviewer-b",
        verdict="pass",
        created_at="2025-01-01T00:00:20+00:00",
        **diag_kwargs,
    )

    # Acknowledging the older full pass cannot auto-close because a newer diagnostic review exists on state_2.
    h.ledger.record_decision(
        run_id=h.run_id,
        task_id=str(older_full["task_id"]),
        expected_revision=int(older_full["revision"]),
        decision=DecisionKind.ACKNOWLEDGE_FINDINGS,
    )
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "open"
    assert h.gate()["release_gate"]["allowed"] is False


def test_fail_closed_parallel_failing_reviewer_on_state2(tmp_path: Path, paths: OhBrosPaths) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, "neg-parallel-fail")
    h.seed_round1_findings_and_advance_to_state2()

    # Parallel independent family `deepseek` fails on state_2 (even without logging findings).
    h.commit_review(
        family="deepseek",
        agent_id="reviewer-b",
        verdict="fail",
        created_at="2025-01-01T00:00:14+00:00",
    )
    # Family `google` passes on state_2, but `deepseek`'s latest verdict on state_2 is still 'fail'.
    h.commit_review(
        family="google",
        agent_id="reviewer-c",
        verdict="pass",
        created_at="2025-01-01T00:00:16+00:00",
    )
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "open"
    assert h.gate()["release_gate"]["allowed"] is False

    # Once `deepseek` re-reviews and passes on state_2, all independent families are passing -> auto-close succeeds.
    h.commit_review(
        family="deepseek",
        agent_id="reviewer-b",
        verdict="pass",
        created_at="2025-01-01T00:00:18+00:00",
    )
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "resolved"
    assert h.gate()["release_gate"]["allowed"] is True


def test_same_state_finding_never_closed_and_blocks_autoclose(tmp_path: Path, paths: OhBrosPaths) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, "neg-same-state")
    _, _, logged = h.seed_round1_findings_and_advance_to_state2()
    prior_id = logged[0]["finding_id"]

    # A shard review on state_2 logs an open high finding on state_2 itself.
    h.commit_review(
        family="deepseek",
        agent_id="reviewer-b",
        verdict="fail",
        review_paths=["value.py"],
        findings=[ParsedFinding(severity="high", kind="bug", location="value.py:1", detail="state2 bug")],
        created_at="2025-01-01T00:00:12+00:00",
    )
    state2_ids = {f["finding_id"] for f in h.ledger.list_review_findings(h.run_id)} - {prior_id}
    assert len(state2_ids) == 1
    state2_fid = next(iter(state2_ids))

    # A full passing review on state_2 must NOT close the same-state finding OR prior findings while state_2 has open blocking findings.
    h.commit_review(
        family="google",
        agent_id="reviewer-c",
        verdict="pass",
        created_at="2025-01-01T00:00:16+00:00",
    )
    by_id = {f["finding_id"]: f for f in h.ledger.list_review_findings(h.run_id)}
    assert by_id[state2_fid]["status"] == "open"
    assert by_id[prior_id]["status"] == "open"
    assert h.gate()["release_gate"]["allowed"] is False


def test_adjudicated_finding_untouched_and_post_review_reopen_blocks_until_new_passing_review(
    tmp_path: Path, paths: OhBrosPaths
) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, "neg-adj-and-reopen")
    _, _, logged = h.seed_round1_findings_and_advance_to_state2(
        findings=[
            ParsedFinding(severity="high", kind="bug", location="value.py:1", detail="auto resolve me"),
            ParsedFinding(severity="blocker", kind="gate", location="value.py:2", detail="adjudicate me"),
        ]
    )
    open_id, adj_id = logged[0]["finding_id"], logged[1]["finding_id"]
    h.ledger.record_finding_adjudication(
        h.run_id,
        finding_key=adj_id,
        disposition="accepted_risk",
        rationale="user signed off",
        severity="blocker",
        decided_by="user",
    )
    _sql(
        h.ledger.db_path,
        "UPDATE finding_adjudications SET created_at = ? WHERE run_id = ?",
        ("2025-01-01T00:00:08+00:00", h.run_id),
    )

    # First passing FULL review on state_2 closes `open_id` but leaves `adj_id` untouched as `adjudicated`.
    h.commit_review(family="google", created_at="2025-01-01T00:00:15+00:00")
    by_id = {f["finding_id"]: f for f in h.ledger.list_review_findings(h.run_id)}
    assert by_id[open_id]["status"] == "resolved"
    assert by_id[adj_id]["status"] == "adjudicated"
    assert by_id[adj_id]["adjudication_reason"] == "user signed off"
    assert h.gate()["release_gate"]["allowed"] is True

    # Reopen `adj_id` AFTER the passing review (updated_at = now > 2025-01-01T00:00:15+00:00).
    assert h.ledger.delete_finding_adjudication(h.run_id, adj_id) is True
    reopened = {f["finding_id"]: f for f in h.ledger.list_review_findings(h.run_id)}[adj_id]
    assert reopened["status"] == "open"
    reopen_ts = str(reopened["updated_at"])
    assert reopen_ts > "2025-01-01T00:00:15+00:00"
    assert h.gate()["review_pending"] == "integration"
    assert h.gate()["release_gate"]["allowed"] is False

    # A stale-timestamped review created BEFORE the reopen cannot close the reopened finding (`updated_at > cutoff_ts`).
    h.commit_review(
        family="deepseek",
        agent_id="reviewer-b",
        verdict="pass",
        created_at="2025-01-01T00:00:16+00:00",
    )
    assert {f["finding_id"]: f for f in h.ledger.list_review_findings(h.run_id)}[adj_id]["status"] == "open"
    assert h.gate()["release_gate"]["allowed"] is False

    # A brand-new passing FULL review created AFTER the reopen closes it and unblocks the gate.
    h.commit_review(
        family="deepseek",
        agent_id="reviewer-b",
        verdict="pass",
        created_at="2099-01-01T00:00:00+00:00",
    )
    assert {f["finding_id"]: f for f in h.ledger.list_review_findings(h.run_id)}[adj_id]["status"] == "resolved"
    gate = h.gate()
    assert gate["review_pending"] is None
    assert gate["review_ok"] is True
    assert gate["release_gate"]["allowed"] is True


def test_malformed_empty_or_missing_state_id_findings_stay_open(tmp_path: Path, paths: OhBrosPaths) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, "neg-malformed-state")
    _, _, logged = h.seed_round1_findings_and_advance_to_state2()
    valid_prior_id = logged[0]["finding_id"]

    # Insert three malformed rows: empty string state_id, missing state_id key, and invalid JSON.
    ts = "2025-01-01T00:00:03+00:00"
    for fid, ev_json in (
        ("malformed-empty", json.dumps({"state_id": ""})),
        ("malformed-missing", json.dumps({"verdict": "fail"})),
        ("malformed-json", "{not-json"),
    ):
        _sql(
            h.ledger.db_path,
            """
            INSERT INTO review_findings(
                finding_id, run_id, round_index, source_task_id, severity, kind,
                location, evidence_json, status, adjudication_reason, created_at, updated_at
            ) VALUES (?, ?, 0, 't-legacy', 'high', 'bug', 'value.py:1', ?, 'open', '', ?, ?)
            """,
            (fid, h.run_id, ev_json, ts, ts),
        )

    h.commit_review(verdict="pass", created_at="2025-01-01T00:00:15+00:00")
    by_id = {f["finding_id"]: f for f in h.ledger.list_review_findings(h.run_id)}
    assert by_id[valid_prior_id]["status"] == "resolved"
    assert by_id["malformed-empty"]["status"] == "open"
    assert by_id["malformed-missing"]["status"] == "open"
    assert by_id["malformed-json"]["status"] == "open"
    assert h.gate()["review_pending"] == "integration"
    assert h.gate()["release_gate"]["allowed"] is False


# ── CRITICAL 2-Family Quorum ───────────────────────────────────────────────


@pytest.mark.parametrize("via_ratchet", [False, True])
def test_critical_requires_two_distinct_independent_passing_families(
    tmp_path: Path, paths: OhBrosPaths, via_ratchet: bool
) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(
        tmp_path,
        paths,
        f"crit-quorum-{via_ratchet}",
        risk=RiskLevel.MEDIUM if via_ratchet else RiskLevel.CRITICAL,
    )
    if via_ratchet:
        h.ledger.append_risk_ratchet(
            h.run_id,
            h.writer_id,
            trigger_id="T7",
            old_risk="medium",
            new_risk="critical",
            detail="escalated to critical",
        )
    h.seed_round1_findings_and_advance_to_state2()

    # 1st independent family passes -> NOT enough for CRITICAL (still open).
    h.commit_review(family="google", agent_id="reviewer-c", created_at="2025-01-01T00:00:15+00:00")
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "open"
    g1 = h.gate()
    assert g1["required_review_families"] == 2
    assert g1["release_gate"]["allowed"] is False

    # A 2nd passing review from the SAME family (`google`) still only gives 1 distinct family -> stays open.
    h.commit_review(family="google", agent_id="reviewer-c2", created_at="2025-01-01T00:00:16+00:00")
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "open"

    # A 2nd DISTINCT independent family (`deepseek`) completes the CRITICAL quorum -> auto-closes & unblocks gate.
    h.commit_review(family="deepseek", agent_id="reviewer-b", created_at="2025-01-01T00:00:18+00:00")
    assert h.ledger.list_review_findings(h.run_id)[0]["status"] == "resolved"
    g2 = h.gate()
    assert g2["required_review_families"] == 2
    assert g2["review_pending"] is None
    assert g2["review_ok"] is True
    assert g2["release_gate"]["allowed"] is True


def test_critical_cutoff_ts_protects_finding_reopened_between_first_and_second_family(
    tmp_path: Path, paths: OhBrosPaths
) -> None:
    _set_review_plan_v2(paths, True)
    h = _AutocloseHarness(tmp_path, paths, "crit-cutoff", risk=RiskLevel.CRITICAL)
    _, _, logged = h.seed_round1_findings_and_advance_to_state2(
        findings=[
            ParsedFinding(severity="high", kind="bug", location="value.py:1", detail="old open"),
            ParsedFinding(severity="blocker", kind="gate", location="value.py:2", detail="reopened mid-quorum"),
        ]
    )
    old_id, mid_id = logged[0]["finding_id"], logged[1]["finding_id"]

    # Family 1 (`google`) passes at T=15 (does not close yet: only 1 of 2 families).
    h.commit_review(family="google", agent_id="reviewer-c", created_at="2025-01-01T00:00:15+00:00")
    assert all(f["status"] == "open" for f in h.ledger.list_review_findings(h.run_id))

    # `mid_id` is updated/reopened at T=20 (BETWEEN google's T=15 and deepseek's T=25).
    _sql(
        h.ledger.db_path,
        "UPDATE review_findings SET updated_at = ? WHERE finding_id = ?",
        ("2025-01-01T00:00:20+00:00", mid_id),
    )

    # Family 2 (`deepseek`) passes at T=25 -> cutoff_ts = min(T=15, T=25) = T=15:
    # `old_id` (updated T=02 <= T=15) closes, while `mid_id` (updated T=20 > T=15) stays open!
    h.commit_review(family="deepseek", agent_id="reviewer-b", created_at="2025-01-01T00:00:25+00:00")
    by_id = {f["finding_id"]: f for f in h.ledger.list_review_findings(h.run_id)}
    assert by_id[old_id]["status"] == "resolved"
    assert by_id[mid_id]["status"] == "open"
    assert h.gate()["release_gate"]["allowed"] is False

    # Once `google` also re-reviews at T=30 (> T=20), both families postdate T=20 -> cutoff_ts = T=25 >= T=20 -> closes!
    h.commit_review(family="google", agent_id="reviewer-c", created_at="2025-01-01T00:00:30+00:00")
    by_id_final = {f["finding_id"]: f for f in h.ledger.list_review_findings(h.run_id)}
    assert by_id_final[mid_id]["status"] == "resolved"
    assert h.gate()["release_gate"]["allowed"] is True
