"""M4 Wave 2C spec: `continue` write-scope expansion, terminal decisions, run objective, phases.

Covers the full `oh_bros_decide(decision="continue", expand_write_scope=...)` prepare safety
gates (path/glob validation, sibling lease conflicts, S1-S7 upward risk ratchet, CRITICAL
flagship+xhigh enforcement without mutation), `acknowledge_findings`/`supersede` terminal
wiring, independent `runs.objective` binding, and native `attempt_phases` persistence.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest

from oh_bros import mcp_server as mcp
from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    ModelOption,
    RiskLevel,
    TaskBrief,
    TaskRole,
    TaskState,
)
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.routing.triage import TriageResult, TriageSignal
from oh_bros.storage import mission_view
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.project_contract import ProjectContract


def _ledger() -> Ledger:
    return Ledger(resolve_paths().db_path)


def _agent(tier: str = "flagship", *, agent_id: str = "writer-a") -> AgentRecord:
    return AgentRecord(
        agent_id=agent_id,
        display_name=agent_id,
        vendor="openai",
        family="openai",
        executor="cli",
        selected_binary=sys.executable,
        health="L3",
        capabilities=["code_read", "code_write"],
        model_options=[
            ModelOption(
                slug="model-a",
                family="openai",
                tier=tier,
                credential="verified",
                efforts=["high", "xhigh"],
            )
        ],
    )


def _write_brief(scope: list[str], *, risk: RiskLevel = RiskLevel.LOW) -> TaskBrief:
    return TaskBrief(
        role=TaskRole.IMPLEMENT,
        goal="edit scoped files",
        risk=risk,
        access=AccessMode.WRITE,
        write_scope=scope,
    )


def _prepare(
    ledger: Ledger,
    repo: Path,
    run_id: str,
    request_id: str,
    brief: TaskBrief,
    *,
    agent_id: str = "writer-a",
) -> dict[str, Any]:
    row, created = ledger.prepare_task(
        run_id=run_id,
        request_id=request_id,
        project_root=str(repo),
        brief=brief,
        agent_id=agent_id,
        family="openai",
        model="model-a",
        effort="high",
    )
    assert created is True
    return row


def _decide(run_id: str, task_id: str, revision: int, decision: str, **kwargs: Any) -> dict[str, Any]:
    return json.loads(
        mcp.oh_bros_decide(run_id, task_id, revision, decision, **kwargs)
    )


def _task_brief(ledger: Ledger, task_id: str) -> TaskBrief:
    row = ledger.get_task(task_id)
    assert row is not None
    return TaskBrief.model_validate_json(row["brief_json"])


def _lease_patterns(ledger: Ledger, task_id: str) -> list[str]:
    return sorted(
        str(row["pattern"])
        for row in ledger.list_scope_leases(str(ledger.get_task(task_id)["run_id"]))
        if str(row["task_id"]) == task_id
    )


@pytest.fixture(autouse=True)
def _clean_caches() -> Any:
    mcp._clear_prepare_caches()
    mcp._invalidate_quick_discovery_cache()
    yield
    mcp._clear_prepare_caches()
    mcp._invalidate_quick_discovery_cache()


@pytest.fixture
def paths() -> Any:
    resolved = resolve_paths()
    ensure_dirs(resolved)
    return resolved


@pytest.fixture
def repo(tmp_path: Path, paths: Any) -> Path:
    del paths
    root = tmp_path / "repo"
    root.mkdir()
    return root


# ── continue + expand_write_scope: validation and parallel lease safety ───────


@pytest.mark.parametrize(
    "unsafe_scope",
    [
        ["**"],
        ["../escape.py"],
        ["/etc/passwd"],
        ["uv.lock"],
        ["src/.env"],
    ],
)
def test_expand_write_scope_rejects_unsafe_patterns(repo: Path, unsafe_scope: list[str]) -> None:
    ledger = _ledger()
    run_id = "m4s2c-expand-unsafe"
    task = _prepare(ledger, repo, run_id, "impl", _write_brief(["src/a.py"]))
    task_id = str(task["task_id"])

    reply = _decide(run_id, task_id, int(task["revision"]), "continue", expand_write_scope=unsafe_scope)

    assert reply["ok"] is False, reply
    assert reply["error"] == "invalid_write_scope"
    stored = ledger.get_task(task_id)
    assert stored is not None
    assert int(stored["revision"]) == int(task["revision"])
    assert _task_brief(ledger, task_id).write_scope == ["src/a.py"]
    assert _lease_patterns(ledger, task_id) == ["src/a.py"]


def test_expand_write_scope_rejects_read_only_task(repo: Path) -> None:
    ledger = _ledger()
    run_id = "m4s2c-expand-readonly"
    brief = TaskBrief(role=TaskRole.IMPLEMENT, goal="inspect", access=AccessMode.READ_ONLY)
    task = _prepare(ledger, repo, run_id, "read", brief)

    reply = _decide(
        run_id,
        str(task["task_id"]),
        int(task["revision"]),
        "continue",
        expand_write_scope=["src/a.py"],
    )

    assert reply["ok"] is False, reply
    assert "read-only" in reply["error"]


def test_expand_write_scope_rejects_non_continue_decision(repo: Path) -> None:
    ledger = _ledger()
    run_id = "m4s2c-expand-wrong-decision"
    task = _prepare(ledger, repo, run_id, "impl", _write_brief(["src/a.py"]))

    reply = _decide(
        run_id,
        str(task["task_id"]),
        int(task["revision"]),
        "cancel",
        expand_write_scope=["src/b.py"],
    )

    assert reply["ok"] is False, reply
    assert reply["error"] == "expand_write_scope is only allowed with decision='continue'."


def test_expand_write_scope_rejects_sibling_lease_conflict(repo: Path) -> None:
    ledger = _ledger()
    run_id = "m4s2c-expand-conflict"
    first = _prepare(ledger, repo, run_id, "first", _write_brief(["src/a.py"]))
    second = _prepare(ledger, repo, run_id, "second", _write_brief(["src/b.py"]))

    reply = _decide(
        run_id,
        str(first["task_id"]),
        int(first["revision"]),
        "continue",
        expand_write_scope=["src/b.py"],
    )

    assert reply["ok"] is False, reply
    assert reply["error"] == "write_scope_conflict"
    assert reply["conflicts"][0]["task_id"] == second["task_id"]
    stored = ledger.get_task(str(first["task_id"]))
    assert stored is not None
    assert int(stored["revision"]) == int(first["revision"])
    assert _task_brief(ledger, str(first["task_id"])).write_scope == ["src/a.py"]
    assert _lease_patterns(ledger, str(first["task_id"])) == ["src/a.py"]


def test_expand_write_scope_accepts_disjoint_scope_and_ratchets_s1_risk(repo: Path) -> None:
    ledger = _ledger()
    run_id = "m4s2c-expand-ok"
    task = _prepare(ledger, repo, run_id, "impl", _write_brief(["src/a.py"]))
    task_id = str(task["task_id"])

    reply = _decide(
        run_id,
        task_id,
        int(task["revision"]),
        "continue",
        expand_write_scope=["src/auth.py", "src/other.py", "src/a.py"],
    )

    assert reply["ok"] is True, reply
    assert reply["expanded_write_scope"] == ["src/a.py", "src/auth.py", "src/other.py"]
    assert reply["added_write_scope"] == ["src/auth.py", "src/other.py"]
    assert reply["risk_effective"] == RiskLevel.HIGH.value
    assert _task_brief(ledger, task_id).write_scope == reply["expanded_write_scope"]
    assert _lease_patterns(ledger, task_id) == ["src/a.py", "src/auth.py", "src/other.py"]
    assert ledger.get_effective_risk(task_id, default_risk="low") == RiskLevel.HIGH.value

    ratchet = ledger.get_risk_ratchet(task_id)
    assert [(event["trigger_id"], event["old_risk"], event["new_risk"]) for event in ratchet] == [
        ("S1", RiskLevel.LOW.value, RiskLevel.HIGH.value)
    ]


@pytest.mark.parametrize("entry", ["tests/", "src/", "docs/"])
def test_expand_write_scope_accepts_directory_under_default_protected_paths(
    repo: Path, entry: str
) -> None:
    ledger = _ledger()
    run_id = f"m4r2-expand-directory-{entry.strip('/')}"
    task = _prepare(ledger, repo, run_id, "impl", _write_brief(["src/a.py"]))
    task_id = str(task["task_id"])

    reply = _decide(
        run_id,
        task_id,
        int(task["revision"]),
        "continue",
        expand_write_scope=[entry],
    )

    assert reply["ok"] is True, reply
    assert reply["added_write_scope"] == [entry.rstrip("/")]
    assert entry.rstrip("/") in _task_brief(ledger, task_id).write_scope


def test_expand_write_scope_critical_requires_flagship_and_does_not_mutate(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = _ledger()
    run_id = "m4s2c-expand-critical"
    task = _prepare(ledger, repo, run_id, "impl", _write_brief(["src/a.py"]))
    task_id = str(task["task_id"])

    critical = TriageResult(
        risk_static=RiskLevel.CRITICAL,
        caller_risk=RiskLevel.LOW,
        signals=[
            TriageSignal(
                signal_id="S1",
                risk=RiskLevel.CRITICAL,
                reason="stubbed critical escalation",
                evidence="src/auth.py",
            )
        ],
    )
    monkeypatch.setattr(mcp, "triage_task_brief", lambda *args, **kwargs: critical)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: [_agent("workhorse")])

    reply = _decide(
        run_id,
        task_id,
        int(task["revision"]),
        "continue",
        expand_write_scope=["src/auth.py"],
    )

    assert reply["ok"] is False, reply
    assert "RiskLevel.CRITICAL" in reply["error"]
    assert "reroute" in reply["error"]
    stored = ledger.get_task(task_id)
    assert stored is not None
    assert int(stored["revision"]) == int(task["revision"])
    assert stored["state"] == TaskState.PREPARED.value
    brief = _task_brief(ledger, task_id)
    assert brief.write_scope == ["src/a.py"]
    assert brief.risk == RiskLevel.LOW
    assert ledger.get_risk_ratchet(task_id) == []
    assert _lease_patterns(ledger, task_id) == ["src/a.py"]


# ── acknowledge_findings / supersede terminal wiring ─────────────────────────


@pytest.mark.parametrize(
    ("decision", "expected_state"),
    [
        ("acknowledge_findings", TaskState.FINDINGS_LOGGED.value),
        ("supersede", TaskState.SUPERSEDED.value),
    ],
)
def test_terminal_decisions_release_leases_without_integration_drain(
    repo: Path,
    paths: Any,
    monkeypatch: pytest.MonkeyPatch,
    decision: str,
    expected_state: str,
) -> None:
    ledger = _ledger()
    run_id = f"m4s2c-terminal-{decision}"
    task = _prepare(ledger, repo, run_id, "impl", _write_brief(["src/a.py"]))
    task_id = str(task["task_id"])
    drain_calls: list[str] = []
    monkeypatch.setattr(
        mcp,
        "integrate_accepted_tasks",
        lambda run_id, **kwargs: drain_calls.append(run_id),
    )

    reply = _decide(run_id, task_id, int(task["revision"]), decision)

    assert reply["ok"] is True, reply
    assert reply["state"] == expected_state
    assert reply["decision"] == decision
    assert reply["exec_command"] is None
    assert reply["integration"] is None
    assert drain_calls == []
    assert _lease_patterns(ledger, task_id) == []
    stored = ledger.get_task(task_id)
    assert stored is not None
    assert stored["state"] == expected_state
    assert (paths.runs_dir / run_id / "MISSION.md").is_file()

    again = _decide(run_id, task_id, int(stored["revision"]), decision)
    assert again["ok"] is False
    assert "terminal state" in again["error"]


# ── oh_bros_prepare(run_objective=...) ──────────────────────────────────────


def test_prepare_binds_independent_run_objective(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = _ledger()
    run_id = "m4s2c-run-objective"
    agents = [_agent()]
    ledger.save_agent_record(agents[0])
    monkeypatch.setattr(mcp, "_quick_discovery_cached", lambda ledger, paths: agents)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: agents)

    reply = json.loads(
        mcp.oh_bros_prepare(
            run_id,
            "task-1",
            str(repo),
            "Task 1 specific step",
            access="read_only",
            agent="writer-a",
            model="model-a",
            run_objective="Overall Epic Goal",
        )
    )

    assert reply["ok"] is True, reply
    run = ledger.get_run(run_id)
    assert run is not None
    assert run["objective"] == "Overall Epic Goal"
    task = ledger.get_task(str(reply["task_id"]))
    assert task is not None
    assert TaskBrief.model_validate_json(task["brief_json"]).goal == "Task 1 specific step"

    # A later prepare with no run_objective never overwrites the existing run-level goal.
    second = json.loads(
        mcp.oh_bros_prepare(
            run_id,
            "task-2",
            str(repo),
            "Task 2 specific step",
            access="read_only",
            agent="writer-a",
            model="model-a",
        )
    )
    assert second["ok"] is True, second
    run_after = ledger.get_run(run_id)
    assert run_after is not None
    assert run_after["objective"] == "Overall Epic Goal"


def test_prepare_backfills_empty_run_objective(repo: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ledger = _ledger()
    run_id = "m4s2c-run-objective-backfill"
    ledger.ensure_run(run_id, str(repo))
    agents = [_agent()]
    monkeypatch.setattr(mcp, "_quick_discovery_cached", lambda ledger, paths: agents)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: agents)

    reply = json.loads(
        mcp.oh_bros_prepare(
            run_id,
            "task-1",
            str(repo),
            "Task 1 specific step",
            access="read_only",
            agent="writer-a",
            model="model-a",
            run_objective="Backfilled Epic Goal",
        )
    )

    assert reply["ok"] is True, reply
    run = ledger.get_run(run_id)
    assert run is not None
    assert run["objective"] == "Backfilled Epic Goal"


def _raw_task(
    task_id: str,
    brief: TaskBrief,
    *,
    state: str,
    family: str,
    agent_id: str,
    updated_at: str,
    completed_at: str | None = None,
    observed: dict[str, Any] | None = None,
) -> dict[str, Any]:
    result: dict[str, Any] = {"completed_at": completed_at} if completed_at is not None else {}
    if observed is not None:
        result["observed"] = observed
    return {
        "task_id": task_id,
        "state": state,
        "role": brief.role.value,
        "brief_json": brief.model_dump_json(),
        "result_json": json.dumps(result),
        "family": family,
        "agent_id": agent_id,
        "updated_at": updated_at,
    }


def test_findings_logged_integration_review_counts_as_completed() -> None:
    brief = TaskBrief(
        role=TaskRole.VERIFY_REVIEW,
        goal="review integration",
        access=AccessMode.READ_ONLY,
        review_target="integration",
    )
    row = _raw_task(
        "t-review", brief, state=TaskState.FINDINGS_LOGGED.value,
        family="reviewer", agent_id="reviewer-a", updated_at="2024-01-02T00:00:00Z",
    )
    assert [task["task_id"] for task, *_ in mcp._completed_integration_reviews([row])] == ["t-review"]


def test_findings_logged_review_clears_pending_review() -> None:
    write_brief = _write_brief(["src/a.py"])
    review_brief = TaskBrief(
        role=TaskRole.VERIFY_REVIEW,
        goal="review workspace diff",
        access=AccessMode.READ_ONLY,
        review_target="workspace_diff",
    )
    write_row = _raw_task(
        "t-write", write_brief, state=TaskState.ACCEPTED.value,
        family="openai", agent_id="native:self", updated_at="2024-01-01T00:00:00Z",
    )
    review_row = _raw_task(
        "t-review", review_brief, state=TaskState.FINDINGS_LOGGED.value,
        family="reviewer", agent_id="reviewer-a", updated_at="2024-01-02T00:00:00Z",
        completed_at="2024-01-02T00:00:00Z",
        observed={
            "family": "reviewer", "review_verdict": "pass",
            "review_coverage_ok": True, "review_independence": "independent",
        },
    )
    assert mcp._review_pending([write_row, review_row]) is None


@pytest.mark.parametrize(
    "state", [TaskState.SUPERSEDED.value, TaskState.FINDINGS_LOGGED.value]
)
def test_merge_conflict_resolved_for_finalized_review_states(state: str) -> None:
    interrupt = {"task_id": "t-conflict"}
    tasks = {"t-conflict": {"task_id": "t-conflict", "state": state}}

    assert mission_view._merge_conflict_resolved(interrupt, tasks) is True


@pytest.mark.parametrize(
    ("protected", "entry"),
    [
        ("uv.lock", "packages/api/uv.lock"),
        ("package-lock.json", "sub/package-lock.json"),
        (".github/", ".github/workflows/ci.yml"),
        (".github/workflows", ".github/workflows/ci.yml"),
        (".github/**", ".github/workflows/ci.yml"),
        ("*.lock", "nested/dir/foo.lock"),
    ],
)
def test_expand_write_scope_rejects_protected_path_variants(protected: str, entry: str) -> None:
    contract = ProjectContract(protected_paths=[protected])
    assert mcp._unsafe_write_scope_entry(entry, contract) is not None
    assert mcp._unsafe_write_scope_entry("src/app.py", contract) is None


@pytest.mark.parametrize("entry", ["tests/", "src/", "docs/", "src/sub/", "src/app.py", "src/auth"])
def test_expand_write_scope_allows_directory_scopes_under_default_protected_paths(
    entry: str,
) -> None:
    assert mcp._unsafe_write_scope_entry(entry, ProjectContract()) is None


@pytest.mark.parametrize(
    "entry",
    [
        "uv.lock",
        "packages/api/uv.lock",
        "sub/package-lock.json",
        "packages/*.lock",
        "*.lock",
        ".github/",
        ".github/workflows",
        ".github/workflows/ci.yml",
    ],
)
def test_expand_write_scope_rejects_default_protected_paths(entry: str) -> None:
    assert mcp._unsafe_write_scope_entry(entry, ProjectContract()) is not None


def test_prepare_dag_forwards_run_objective_to_every_slice(
    repo: Path, paths: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    del paths
    seen: list[dict[str, Any]] = []

    def fake_prepare(*, created_out: list[str], **kwargs: Any) -> str:
        del created_out
        seen.append(kwargs)
        return json.dumps({"ok": True, "task_id": f"t-{kwargs['request_id']}"})

    monkeypatch.setattr(mcp, "_oh_bros_prepare_impl", fake_prepare)
    monkeypatch.setattr(mcp, "write_text_atomic", lambda path, text: path)

    reply = json.loads(
        mcp.oh_bros_prepare_dag(
            "m4s2c-dag-objective",
            str(repo),
            "DAG-wide objective",
            [{"slice_id": "api", "goal": "slice-specific goal", "write_scope": ["src/api.py"]}],
        )
    )

    assert reply["ok"] is True, reply
    assert seen
    assert all(call["run_objective"] == "DAG-wide objective" for call in seen)


def test_prepare_rejection_does_not_mutate_run_objective(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = _ledger()
    run_id = "m4s2c-run-objective-no-mutate"
    ledger.ensure_run(run_id, str(repo))
    agents = [_agent()]
    monkeypatch.setattr(mcp, "_quick_discovery_cached", lambda ledger, paths: agents)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: agents)

    reply = json.loads(
        mcp.oh_bros_prepare(
            run_id,
            "task-1",
            str(repo),
            "Write without checks",
            access="write",
            write_scope=["src/app.py"],
            agent="writer-a",
            model="model-a",
            run_objective="Must Not Bind",
        )
    )

    assert reply["ok"] is False, reply
    assert reply["error"] == "missing_verification_checks"
    run = ledger.get_run(run_id)
    assert run is not None
    assert run["objective"] == ""


def _review_agent() -> AgentRecord:
    """A workspace_diff reviewer whose family differs from the host default and the implementer."""
    agent = _agent()
    agent.family = "reviewtest"
    agent.model_options[0].family = "reviewtest"
    return agent


def test_workspace_diff_prepare_binds_objective_after_success(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = _ledger()
    run_id = "m4r2-workspace-diff-objective"
    agents = [_review_agent()]
    monkeypatch.setattr(mcp, "_quick_discovery_cached", lambda ledger, paths: agents)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: agents)
    assert ledger.get_run(run_id) is None

    reply = json.loads(
        mcp.oh_bros_prepare(
            run_id,
            "review-1",
            str(repo),
            "Review workspace diff",
            role="verify_review",
            review_target="workspace_diff",
            agent="writer-a",
            model="model-a",
            run_objective="Workspace Diff Goal",
        )
    )

    assert reply["ok"] is True, reply
    run = ledger.get_run(run_id)
    assert run is not None
    assert run["objective"] == "Workspace Diff Goal"


def test_rejected_workspace_diff_prepare_does_not_mutate_blank_run_objective(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = _ledger()
    run_id = "m4r2-workspace-diff-no-mutate"
    ledger.ensure_run(run_id, str(repo))
    agents = [_review_agent()]
    monkeypatch.setattr(mcp, "_quick_discovery_cached", lambda ledger, paths: agents)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: agents)

    reply = json.loads(
        mcp.oh_bros_prepare(
            run_id,
            "review-1",
            str(repo),
            "Review workspace diff",
            role="verify_review",
            risk="critical",
            tier="fast",
            review_target="workspace_diff",
            agent="writer-a",
            model="model-a",
            run_objective="Must Not Bind",
        )
    )

    assert reply["ok"] is False, reply
    run = ledger.get_run(run_id)
    assert run is not None
    assert run["objective"] == ""


# ── oh_bros_report_submit attempt_phases telemetry ───────────────────────────


def test_report_submit_persists_attempt_phases_with_agent(repo: Path) -> None:
    ledger = _ledger()
    run_id = "m4s2c-attempt-phases"
    brief = TaskBrief(role=TaskRole.EXPLORE, goal="research", access=AccessMode.READ_ONLY)
    task = _prepare(ledger, repo, run_id, "native", brief, agent_id="native:self")
    task_id = str(task["task_id"])

    reply = json.loads(
        mcp.oh_bros_report_submit(
            run_id,
            task_id,
            "done: researched the topic",
            duration_s=12.5,
            succeeded=True,
            lease_token=task["lease_token"],
        )
    )

    assert reply["ok"] is True, reply
    rows = ledger.get_attempt_phases(task_id)
    assert len(rows) == 1
    row = rows[0]
    assert row["agent_id"] == "native:self"
    assert row["attempt"] == int(reply["attempt"])
    assert float(row["total_s"]) == pytest.approx(12.5)
    assert float(row["agent_exec_s"]) == pytest.approx(12.5)
