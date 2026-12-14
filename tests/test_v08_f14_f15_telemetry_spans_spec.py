"""Phase P5 Slice B: F14 execution spans, F15 per-round usage, dual token KPIs."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from oh_bros import audit, runner, task_ops
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    AgentRecord,
    AuthState,
    ClaimedReport,
    DecisionKind,
    HealthLevel,
    ModelOption,
    ModelTier,
    ObservedReport,
    TaskBrief,
    TaskExecutionResult,
    TaskRole,
    TaskState,
    VerificationCheckResult,
)
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import integrator
from test_windows_sandbox_policy import _RecordedWorker

RUN = "r-p5b-spans"


def _agent(agent_id: str = "codex", *, resume: bool = False) -> AgentRecord:
    caps = ["code_read", "code_write"]
    if resume:
        caps.append("resume")
    return AgentRecord(
        agent_id=agent_id, adapter=agent_id, display_name=agent_id, vendor=agent_id, family=agent_id,
        selected_binary=sys.executable, version="1.2.3", capabilities=caps,
        auth_state=AuthState.VERIFIED, health=HealthLevel.L2, default_model="default",
        model_options=[
            ModelOption(
                slug="default", family=agent_id, tier=ModelTier.FLAGSHIP,
                efforts=["high"], credential="verified",
            )
        ],
    )


def _project(tmp_path: Path) -> Path:
    root = tmp_path / "project"
    (root / "src").mkdir(parents=True)
    (root / "tests").mkdir()
    (root / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    (root / "tests" / "test_app.py").write_text("def test_ok():\n    assert True\n", encoding="utf-8")
    (root / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )
    return root


def _prepare_ledger(project_root: Path, brief: TaskBrief, request_id: str, *, resume: bool = False):
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    agent = _agent("codex", resume=resume)
    ledger.save_agent_record(agent)
    row, _ = ledger.prepare_task(
        run_id=RUN, request_id=request_id, project_root=str(project_root), brief=brief,
        agent_id=agent.agent_id, family=agent.family, model=None, effort=None,
    )
    return paths, ledger, str(row["task_id"]), agent


def _ok_verify(**kwargs: object) -> SimpleNamespace:
    checks = [
        VerificationCheckResult(id=str(ac.id), cmd=str(ac.check), exit_code=0, passed=True)
        for ac in kwargs["checks"]  # type: ignore[union-attr]
    ]
    return SimpleNamespace(
        checks=checks, all_passed=True, test_tampering_detected=False, tampered_files=[],
        preexisting_failures=[], newly_failed_cases=[], overlay_errors=[], hidden_added_files=[],
        unrestored_artifacts=[], cache_hits={},
    )


def _commit_usage(
    ledger: Ledger, *, run_id: str, request_id: str, project_root: Path, state: TaskState,
    role: TaskRole = TaskRole.IMPLEMENT, input_tokens: int, output_tokens: int,
    rounds_total: int = 1, rounds_missing_usage: int = 0,
) -> str:
    brief = TaskBrief(role=role, goal=request_id, access=AccessMode.READ_ONLY)
    row, _ = ledger.prepare_task(
        run_id=run_id, request_id=request_id, project_root=str(project_root), brief=brief,
        agent_id="codex", family="codex", model=None, effort=None,
    )
    attempt, slot = ledger.claim_task_attempt(task_id=row["task_id"], account_key="account", pid=os.getpid())
    result = TaskExecutionResult(
        run_id=run_id, task_id=row["task_id"], attempt=attempt, state=state,
        claimed=ClaimedReport(status="done" if state == TaskState.SUCCEEDED else "failed", summary=request_id),
        observed=ObservedReport(
            agent_id="codex", family="codex", cwd=str(project_root), exit_code=0 if state == TaskState.SUCCEEDED else 1,
            duration_s=1.0, input_tokens=input_tokens, output_tokens=output_tokens,
            rounds_total=rounds_total, rounds_missing_usage=rounds_missing_usage,
        ),
    )
    assert ledger.commit_attempt_result(result=result, slot_id=slot)
    return str(row["task_id"])


def test_accumulate_round_usage_keeps_lower_bound_when_one_round_is_silent() -> None:
    common: dict[str, object] = {}
    runner._accumulate_round_usage(common, (40, 8, 10, None, 0.2))
    runner._accumulate_round_usage(common, (None, None, None, None, None))
    assert common["rounds_total"] == 2
    assert common["rounds_missing_usage"] == 1
    assert common["input_tokens"] == 40
    assert common["output_tokens"] == 10
    assert "output_tokens" in common["missing_fields"]  # type: ignore[operator]


def test_runner_multi_round_missing_usage_persists_lower_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = _project(tmp_path)
    brief = TaskBrief(
        goal="two rounds", access=AccessMode.WRITE, write_scope=["src/app.py"],
        max_inner_heal=1,
        acceptance_criteria=[AcceptanceCriterion(id="AC1", text="unit", check="check-AC1")],
    )
    paths, ledger, task_id, _agent_row = _prepare_ledger(project_root, brief, "multi-round", resume=True)
    rounds: list[int] = []

    def spawn(argv: list[str], **kwargs: object) -> _RecordedWorker:
        del argv
        Path(kwargs["cwd"]).joinpath("src", "app.py").write_text(f"VALUE = {len(rounds) + 2}\n", encoding="utf-8")  # type: ignore[arg-type]
        rounds.append(1)
        events: list[dict[str, object]] = [
            {"type": "thread.started", "thread_id": "sess-p5b"},
            {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n\n## Summary\nround"}},
        ]
        if len(rounds) == 1:
            events.append({"type": "turn.completed", "usage": {"input_tokens": 40, "output_tokens": 10}})
        else:
            events.append({"type": "turn.completed"})
        return _RecordedWorker(events)

    verify_calls = {"n": 0}

    def fake_verify(**kwargs: object) -> SimpleNamespace:
        verify_calls["n"] += 1
        if verify_calls["n"] == 1:
            return SimpleNamespace(
                checks=[VerificationCheckResult(
                    id="AC1", cmd="check-AC1", exit_code=1, passed=False,
                    excerpt="FAILED tests/test_app.py::test_ok - AssertionError",
                )],
                all_passed=False, test_tampering_detected=False, tampered_files=[],
                preexisting_failures=[], newly_failed_cases=["tests/test_app.py::test_ok"],
                overlay_errors=[], hidden_added_files=[], unrestored_artifacts=[], cache_hits={"AC1": False},
            )
        return _ok_verify(**kwargs)

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    monkeypatch.setattr(runner, "verify_with_frozen_overlay", fake_verify)
    result = runner.execute_task(task_id, paths=paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert len(rounds) == 2
    assert result.observed.rounds_total == 2
    assert result.observed.rounds_missing_usage == 1
    assert result.observed.input_tokens == 40
    assert result.observed.output_tokens == 10
    with ledger._tx() as conn:
        row = dict(conn.execute("SELECT * FROM telemetry WHERE task_id = ?", (task_id,)).fetchone())
    assert (row["rounds_total"], row["rounds_missing_usage"], row["input_tokens"], row["output_tokens"]) == (2, 1, 40, 10)


def test_prepare_runner_integrator_spans_and_critical_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = _project(tmp_path)
    paths = resolve_paths()
    ensure_dirs(paths)
    agent = _agent("codex")
    ledger = Ledger(paths.db_path)
    ledger.save_agent_record(agent)
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kwargs: [agent])

    receipt = json.loads(task_ops.prepare_task_operation(
        RUN, "span-e2e", str(project_root),
        TaskBrief(
            goal="span e2e", access=AccessMode.WRITE, write_scope=["src/app.py"],
            acceptance_criteria=[AcceptanceCriterion(id="AC1", text="unit", check="check-AC1")],
        ),
        paths=paths,
    ))
    assert receipt["ok"] is True, receipt
    task_id = str(receipt["task_id"])

    def spawn(argv: list[str], **kwargs: object) -> _RecordedWorker:
        del argv
        Path(kwargs["cwd"]).joinpath("src", "app.py").write_text("VALUE = 2\n", encoding="utf-8")  # type: ignore[arg-type]
        return _RecordedWorker([
            {"type": "thread.started", "thread_id": "sess-span"},
            {"type": "item.started", "item": {"type": "command_execution", "id": "call-1", "command": "echo hi"}},
            {"type": "item.completed", "item": {
                "type": "command_execution", "id": "call-1", "aggregated_output": "hi", "exit_code": 0,
            }},
            {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n\n## Summary\nspan"}},
            {"type": "turn.completed", "usage": {"input_tokens": 12, "output_tokens": 3}},
        ])

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    monkeypatch.setattr(runner, "verify_with_frozen_overlay", _ok_verify)
    result = runner.execute_task(task_id, paths=paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    ledger.record_decision(
        run_id=RUN, task_id=task_id, expected_revision=ledger.get_task(task_id)["revision"],
        decision=DecisionKind.ACCEPT,
    )

    integrator.integrate_accepted_tasks(RUN, ledger=ledger, paths=paths)
    integrator.apply_run_to_main(RUN, mode="branch", ledger=ledger, paths=paths)

    spans = ledger.list_spans(RUN)
    phases = {row["phase"] for row in spans}
    assert {"mcp_prepare", "queue_wait", "hydrate", "agent_exec", "tool", "verify", "integrate", "apply"} <= phases
    agent_ids = {row["span_id"] for row in spans if row["phase"] == "agent_exec"}
    tools = [row for row in spans if row["phase"] == "tool"]
    assert tools and all(row["parent_id"] in agent_ids for row in tools)
    assert all(row["end_s"] is not None for row in spans)
    breakdown = audit.compute_run_critical_path(ledger, RUN)
    assert breakdown["wall_clock_s"] is not None
    assert "orchestration_s" in breakdown and "queue_wait_s" in breakdown and "tool_s" in breakdown


def test_token_kpis_share_denominator_and_host_completeness(tmp_path: Path) -> None:
    project_root = _project(tmp_path)
    ledger = Ledger(tmp_path / "kpi.db")
    run_id = "r-kpi"
    _commit_usage(
        ledger, run_id=run_id, request_id="ok", project_root=project_root,
        state=TaskState.SUCCEEDED, input_tokens=100, output_tokens=20,
    )
    _commit_usage(
        ledger, run_id=run_id, request_id="fail", project_root=project_root,
        state=TaskState.FAILED, input_tokens=30, output_tokens=5, rounds_total=2, rounds_missing_usage=1,
    )
    _commit_usage(
        ledger, run_id=run_id, request_id="review", project_root=project_root,
        state=TaskState.SUCCEEDED, role=TaskRole.VERIFY_REVIEW, input_tokens=8, output_tokens=2,
    )

    missing_host = audit.compute_run_token_kpis(ledger, run_id, unique_successful_deliveries=1)
    assert missing_host["agent_only_total_tokens"] == 165
    assert missing_host["agent_only_kpi"] == 165
    assert missing_host["known_lower_bound_tokens"] == 165
    assert missing_host["end_to_end_determinable"] is False
    assert missing_host["end_to_end_kpi"] is None
    assert missing_host["rounds_total"] == 4
    assert missing_host["rounds_missing_usage"] == 1

    zero = audit.compute_run_token_kpis(ledger, run_id, unique_successful_deliveries=0)
    assert zero["agent_only_kpi"] is None
    assert zero["end_to_end_kpi"] is None
    assert zero["agent_only_total_tokens"] == 165

    ledger.record_host_usage(run_id, "host-1", input_tokens=11, output_tokens=4, source="host")
    complete = audit.compute_run_token_kpis(ledger, run_id, unique_successful_deliveries=1)
    assert complete["host_total_tokens"] == 15
    assert complete["host_usage_count"] == 1
    assert complete["end_to_end_total_tokens"] == 180
    assert complete["end_to_end_determinable"] is True
    assert complete["end_to_end_kpi"] == 180
    assert complete["agent_only_kpi"] == 165

    inferred = audit.compute_run_token_kpis(ledger, run_id)
    assert inferred["unique_successful_deliveries"] >= 1
    assert inferred["agent_only_kpi"] == inferred["agent_only_total_tokens"] / inferred["unique_successful_deliveries"]


def test_compute_audit_report_keys_are_preserved(tmp_path: Path) -> None:
    report = audit.compute_audit_report(tmp_path / "missing.db")
    assert set(report) >= {"ok", "db_exists", "repo", "metrics", "promotion_alerts", "error"}
    assert report["ok"] is True and report["db_exists"] is False
