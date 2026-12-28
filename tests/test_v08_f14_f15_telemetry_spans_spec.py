"""Phase P5 Slice B: F14 execution spans, F15 per-round usage, dual token KPIs."""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from oh_bros import audit, cli, runner, task_ops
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
    RiskLevel,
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
from test_wave3_audit_cli_spec import _create_v4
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
    verifies = [r for r in ledger.list_spans(RUN) if r["phase"] == "verify"]
    assert [r["outcome"] for r in verifies] == ["error", "ok"]


def test_prepare_runner_integrator_spans_and_critical_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = _project(tmp_path)
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "d"))
    # The in-memory worker emits adjacent events faster than Windows GetTickCount64's resolution.
    monkeypatch.setattr(time, "monotonic", time.perf_counter)
    paths = resolve_paths()
    ensure_dirs(paths)
    agent = _agent("codex")
    ledger = Ledger(paths.db_path)
    ledger.save_agent_record(agent)
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kwargs: [agent])

    receipt = json.loads(task_ops.prepare_task_operation(
        RUN, "span-e2e", str(project_root),
        TaskBrief(
            goal="span e2e", risk=RiskLevel.LOW, access=AccessMode.WRITE, write_scope=["src/app.py"],
            acceptance_criteria=[AcceptanceCriterion(id="AC1", text="updated value",
                check=f'"{sys.executable}" -c "from src.app import VALUE; assert VALUE == 2"')],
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
    result = runner.execute_task(task_id, paths=paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    ledger.record_decision(
        run_id=RUN, task_id=task_id, expected_revision=ledger.get_task(task_id)["revision"],
        decision=DecisionKind.ACCEPT,
    )

    merged = integrator.integrate_accepted_tasks(RUN, ledger=ledger, paths=paths)
    assert merged.merged_tasks == [task_id] and merged.verification_passed, merged
    gate = integrator.collect_release_gate_evidence(ledger.get_run(RUN), paths.runs_dir / RUN, ledger)
    rev, _ = ledger.prepare_task(
        run_id=RUN, request_id="span-review", project_root=str(project_root),
        brief=TaskBrief(
            goal="blind review", role=TaskRole.VERIFY_REVIEW, review_target="integration",
            upstream_refs=["blind-integration-full.md"],
        ),
        agent_id="reviewer", family="reviewer", model=None, effort=None,
    )
    rev_obs = {
        "family": "reviewer", "review_target": "integration", "integration_state_id": gate["state_id"],
        "spec_digest": gate["spec_digest"], "review_policy_digest": gate["review_policy_digest"],
        "contract_sha256": gate["contract_sha256"], "review_verdict": "pass", "review_coverage_ok": True,
    }
    with ledger._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET state = ?, result_json = ? WHERE task_id = ?",
            (TaskState.SUCCEEDED.value, json.dumps({"observed": rev_obs}), rev["task_id"]),
        )
    applied = integrator.apply_run_to_main(RUN, mode="apply", ledger=ledger, paths=paths)
    assert applied["ok"], applied
    assert (project_root / "src/app.py").read_text().strip() == "VALUE = 2"

    spans = ledger.list_spans(RUN)
    chain = [r for r in spans if r["phase"] != "tool"]
    assert [r["phase"] for r in chain] == [
        "mcp_prepare", "queue_wait", "worktree", "hydrate", "queue_wait", "agent_exec", "verify", "integrate", "apply",
    ]
    assert all(r["outcome"] == "ok" for r in chain)
    assert chain[0]["task_id"] == task_id
    for prev, cur in zip(chain, chain[1:]):
        assert cur["waits_on"] == [prev["span_id"]]
        assert prev["end_s"] <= cur["start_s"]
    agent_ids = {row["span_id"] for row in spans if row["phase"] == "agent_exec"}
    tools = [row for row in spans if row["phase"] == "tool"]
    assert tools and all(row["parent_id"] in agent_ids for row in tools)
    assert all(row["end_s"] is not None for row in spans)
    breakdown = audit.compute_run_critical_path(ledger, RUN)
    wall = chain[-1]["end_s"] - chain[0]["start_s"]
    assert breakdown["wall_clock_s"] == pytest.approx(wall)
    assert breakdown["end_to_end_determinable"] and breakdown["breakdown_determinable"]
    assert breakdown["tool_s"] == pytest.approx(sum(r["end_s"] - r["start_s"] for r in tools))
    assert breakdown["queue_ratio"] == pytest.approx(breakdown["queue_wait_s"] / wall)
    assert breakdown["orchestration_ratio"] == pytest.approx(breakdown["orchestration_s"] / wall)
    assert breakdown["orchestration_plus_queue_ratio"] == pytest.approx(
        (breakdown["orchestration_s"] + breakdown["queue_wait_s"]) / wall)
    assert audit.compute_run_token_kpis(ledger, RUN)["unique_successful_deliveries"] == 1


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
    assert complete["end_to_end_total_tokens"] is None
    assert complete["known_lower_bound_tokens"] == 180
    assert complete["end_to_end_determinable"] is False
    assert complete["end_to_end_kpi"] is None
    assert complete["agent_only_kpi"] == 165

    ledger.record_host_usage(run_id, "partial", output_tokens=3)
    partial = audit.compute_run_token_kpis(ledger, run_id)
    assert partial["unique_successful_deliveries"] == 0
    assert partial["read_only_accepted_reports"] == 0
    assert partial["agent_only_kpi"] is None
    assert partial["known_lower_bound_tokens"] == 183
    assert partial["end_to_end_total_tokens"] is None
    assert partial["end_to_end_kpi"] is None
    assert partial["end_to_end_determinable"] is False


def test_compute_audit_report_keys_are_preserved(tmp_path: Path) -> None:
    report = audit.compute_audit_report(tmp_path / "missing.db")
    assert set(report) == {"ok", "db_exists", "repo", "metrics", "promotion_alerts", "error"}
    assert report["ok"] is True and report["db_exists"] is False
    path = tmp_path / "missing.db"
    scoped = audit.compute_audit_report(path, run_id=RUN)
    assert scoped == {**report, "run_id": RUN, "critical_path": audit.compute_run_critical_path(path, RUN),
                      "token_kpis": audit.compute_run_token_kpis(str(path), RUN),
                      "lifecycle_token_kpis": audit.compute_lifecycle_token_kpis(path, run_id=RUN)}
    assert not scoped["critical_path"]["end_to_end_determinable"]
    assert not scoped["token_kpis"]["end_to_end_determinable"]
    assert audit._telemetry_rows(path, RUN) == []
    assert not path.exists()


def test_verify_waits_on_its_own_agent_when_attempts_interleave(tmp_path, monkeypatch):
    root = _project(tmp_path)
    brief = TaskBrief(goal="inspect", access=AccessMode.READ_ONLY, acceptance_criteria=[
        AcceptanceCriterion(id="AC1", text="inspect", check="check-AC1"),
    ])
    paths, ledger, a, _ = _prepare_ledger(root, brief, "a")
    _, _, b, _ = _prepare_ledger(root, brief, "b")
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *args, **kwargs: _RecordedWorker([
        {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n\n## Summary\nok"}},
        {"type": "turn.completed"},
    ]))
    monkeypatch.setattr(runner, "verify_with_frozen_overlay", _ok_verify)
    record_tools = runner._record_tool_spans

    def interleave(db, **kwargs):
        record_tools(db, **kwargs)
        if kwargs["task_id"] == b:
            # Finish A between B's agent exit and B's verification. Both attempts hold their fences.
            other = runner.execute_task(a, paths=paths)
            assert other.state == TaskState.SUCCEEDED, other.observed.failure_detail

    monkeypatch.setattr(runner, "_record_tool_spans", interleave)
    result = runner.execute_task(b, paths=paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    spans = ledger.list_spans(RUN)
    for task_id in (a, b):
        agent, = [r for r in spans if r["task_id"] == task_id and r["phase"] == "agent_exec"]
        verify, = [r for r in spans if r["task_id"] == task_id and r["phase"] == "verify"]
        assert verify["waits_on"] == [agent["span_id"]]
        ledger.record_span(RUN, "agent_exec", 0, end_s=verify["end_s"] + 10, task_id=task_id, attempt=1)
        ledger.record_span(RUN, "agent_exec", 0, end_s=verify["start_s"], task_id=task_id, attempt=2)
        assert runner._latest_closed_span(ledger, RUN, ("agent_exec",), task_id=task_id, attempt=1,
                                          before_s=verify["start_s"]) == agent["span_id"]


def test_retry_links_preparation_and_previous_verify_and_records_crash(tmp_path, monkeypatch):
    brief = TaskBrief(goal="inspect", access=AccessMode.READ_ONLY, acceptance_criteria=[
        AcceptanceCriterion(id="AC1", text="inspect", check="check-AC1"),
    ])
    paths, db, task, _ = _prepare_ledger(_project(tmp_path), brief, "retry")
    prep = db.record_span(RUN, "mcp_prepare", 0, end_s=1, task_id=task)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *args, **kwargs: _RecordedWorker([
        {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n\n## Summary\nok"}},
        {"type": "turn.completed"},
    ]))
    monkeypatch.setattr(runner, "verify_with_frozen_overlay", _ok_verify)
    assert runner.execute_task(task, paths=paths).state == TaskState.SUCCEEDED
    previous, = [s for s in db.list_spans(RUN) if s["phase"] == "verify"]
    db.record_decision(run_id=RUN, task_id=task, expected_revision=db.get_task(task)["revision"],
                       decision=DecisionKind.CONTINUE)

    def crash(**kwargs):
        raise RuntimeError("verifier crashed")

    monkeypatch.setattr(runner, "verify_with_frozen_overlay", crash)
    with pytest.raises(RuntimeError, match="verifier crashed"):
        runner.execute_task(task, paths=paths)
    spans = db.list_spans(RUN)
    assert any(s["phase"] == "queue_wait" and set(s["waits_on"]) == {prep, previous["span_id"]} for s in spans)
    assert any(s["phase"] == "verify" and s["attempt"] == 2 and s["outcome"] == "crash" for s in spans)


def test_wrapup_tools_use_stdout_measurements(tmp_path, monkeypatch):
    brief = TaskBrief(goal="report", role=TaskRole.EXPLORE, access=AccessMode.READ_ONLY, max_tool_calls=1, tool_budget_mode="strict", timeout_s=300)
    paths, db, task, _ = _prepare_ledger(_project(tmp_path), brief, "wrap", resume=True)
    monkeypatch.setattr(time, "monotonic", time.perf_counter)
    start = {"type": "item.started", "item": {"type": "command_execution", "id": "cmd"}}
    end = {"type": "item.completed", "item": {"type": "command_execution", "id": "cmd", "exit_code": 0}}
    rounds = iter([
        _RecordedWorker([{"type": "thread.started", "thread_id": "session"}, start], waiting=True),
        _RecordedWorker([start, end, {"type": "turn.completed"}]),
    ])
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *args, **kwargs: next(rounds))
    observed = []
    read = runner._run_stdout_reader

    def capture(io):
        read(io)
        observed.append(list(io.tool_intervals))

    monkeypatch.setattr(runner, "_run_stdout_reader", capture)
    result = runner.execute_task(task, paths=paths)
    assert result.observed.tool_budget.wrapup_attempted
    assert len(observed) == 2 and not observed[0] and len(observed[1]) == 1
    spans = db.list_spans(RUN)
    main, wrap = [s for s in spans if s["phase"] == "agent_exec"]
    interrupted, = [s for s in spans if s["parent_id"] == main["span_id"] and s["phase"] == "tool"]
    assert interrupted["outcome"] == "interrupted"
    assert main["outcome"] == wrap["outcome"] == "error"
    tool, = [s for s in spans if s["parent_id"] == wrap["span_id"] and s["phase"] == "tool"]
    assert (tool["start_s"], tool["end_s"]) == observed[1][0]
    queue, = [s for s in spans if s["span_id"] in wrap["waits_on"]]
    assert queue["waits_on"] == [main["span_id"]]


def test_prepare_error_and_idempotent_span_close(tmp_path):
    paths = resolve_paths()

    @task_ops._mcp_prepare_span
    def rejected(run_id, *, paths):
        return task_ops._err("invalid task")

    assert not json.loads(rejected(RUN, paths=paths))["ok"]
    ledger = Ledger(paths.db_path)
    span, = ledger.list_spans(RUN)
    assert span["outcome"] == "error" and span["task_id"] is None
    assert not ledger.finish_span(span["span_id"], span["end_s"], task_id="late")
    first = ledger.record_span(RUN, "mcp_prepare", 0, task_id="original")
    assert ledger.finish_span(first, 1, task_id="other")
    assert next(s for s in ledger.list_spans(RUN) if s["span_id"] == first)["task_id"] == "original"


def test_batch_join_and_denied_apply(tmp_path, monkeypatch):
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "d"))
    paths, db, task, _ = _prepare_ledger(_project(tmp_path), TaskBrief(goal="inspect"), "one")
    b = db.record_span(RUN, "verify", 1, end_s=2, task_id=task)
    db.record_span(RUN, "agent_exec", 0, end_s=1, task_id="a")
    a = db.record_span(RUN, "verify", 1, end_s=3, task_id="a")
    db.record_span(RUN, "verify", 0, task_id=task)
    db.record_span(RUN, "verify", 0, end_s=time.monotonic() + 100, task_id="future")
    with monkeypatch.context() as patch:
        patch.setattr(Ledger, "acquire_apply_lock", lambda *args: False)
        assert integrator.apply_run_to_main(RUN, ledger=db, paths=paths)["error"] == "apply_lock_busy"
    assert not any(s["phase"] == "apply" for s in db.list_spans(RUN))
    assert not integrator.apply_run_to_main(RUN, mode="apply", ledger=db, paths=paths)["ok"]
    early, = [s for s in db.list_spans(RUN) if s["phase"] == "apply"]
    assert early["outcome"] == "error" and set(early["waits_on"]) == {a, b}
    monkeypatch.setattr(integrator, "_drain", lambda *a, **kw: integrator.IntegrationOutcome(verification_passed=False))
    integrator.integrate_batch(RUN, ledger=db, paths=paths)
    batch, = [s for s in db.list_spans(RUN) if s["phase"] == "integrate"]
    assert set(batch["waits_on"]) == {a, b} and batch["outcome"] == "error"
    assert not integrator.apply_run_to_main(RUN, mode="apply", ledger=db, paths=paths)["ok"]
    assert any(s["phase"] == "apply" and s["outcome"] == "error" and s["waits_on"] == [batch["span_id"]]
               for s in db.list_spans(RUN))


def test_only_measured_tool_intervals_are_attributed(tmp_path):
    db = Ledger(tmp_path / "intervals.db")
    agent = db.record_span(RUN, "agent_exec", 10, end_s=20)
    args = dict(run_id=RUN, task_id="task", attempt=1, parent_id=agent, agent_start=10, agent_end=20)
    runner._record_tool_spans(db, **args, intervals=(), events=[
        runner.NormalizedEvent(kind="tool_start", call_id="call"), runner.NormalizedEvent(kind="tool_end", call_id="call"),
    ])
    assert len(db.list_spans(RUN)) == 1
    coarse = audit.compute_run_critical_path(db, RUN)
    assert coarse["unknown_s"] == 10 and not coarse["breakdown_determinable"]
    runner._record_tool_spans(db, **args, intervals=[(9, 12), (17, 21), (1, 2), (15, 14)])
    assert [(s["start_s"], s["end_s"]) for s in db.list_spans(RUN) if s["phase"] == "tool"] == [(10, 12), (17, 20)]
    db.record_span(RUN, "apply", 20, end_s=21, waits_on=[agent])
    split = audit.compute_run_critical_path(db, RUN)
    assert (split["tool_s"], split["model_wait_s"]) == (5, 5)


def test_delivery_denominator_requires_applied_full_proof(tmp_path):
    db = Ledger(tmp_path / "denominator.db")
    cases = [
        ("write", "implement", "accepted", 1), ("write", "implement", "accepted", 0),
        ("write", "implement", "succeeded", 1), ("write", "verify_review", "accepted", 1),
        ("read_only", "explore", "accepted", 0), ("read_only", "explore", "findings_logged", 0),
        ("read_only", "explore", "succeeded", 0), ("read_only", "verify_review", "accepted", 0),
    ]
    for i, (access, role, state, integrated) in enumerate(cases):
        row, _ = db.prepare_task(run_id=RUN, request_id=str(i), project_root=str(tmp_path),
                                 brief=TaskBrief(goal="measure"), agent_id="codex", family="codex", model=None, effort=None)
        with db._tx() as conn:
            conn.execute("UPDATE tasks SET access=?, role=?, state=?, integrated=? WHERE task_id=?",
                         (access, role, state, integrated, row["task_id"]))

    def counts():
        kpis = audit.compute_run_token_kpis(db.db_path, RUN)
        return kpis["unique_successful_deliveries"], kpis["read_only_accepted_reports"]

    proof = dict(integration_state_id="tree", spec_digest="spec", checks=[])
    db.set_run_applied(RUN, applied_state="applied", rollback_ref="base")
    assert counts() == (0, 2)
    db.record_integration_verification(RUN, **proof, passed=True, verification_level="incremental")
    assert counts() == (0, 2)
    db.record_integration_verification(RUN, **proof, passed=False)
    assert counts() == (0, 2)
    db.record_integration_verification(RUN, **proof, passed=True)
    assert counts() == (1, 2)
    db.record_apply_override(RUN, reason="annotation on a verified apply")
    assert counts() == (1, 2)
    for state, ref in [("patch_exported", "base"), ("applied", "manual:head"), ("applied", "manual-override:head")]:
        db.set_run_applied(RUN, applied_state=state, rollback_ref=ref)
        assert counts() == (0, 2)
    db.set_run_applied(RUN, applied_state="applied", rollback_ref="base")
    db.record_integration_verification(RUN, integration_state_id="next-tree", spec_digest="spec", checks=[], passed=False)
    assert counts() == (0, 2)
    assert audit.compute_run_token_kpis(db, RUN, unique_successful_deliveries=7)["unique_successful_deliveries"] == 7


@pytest.mark.parametrize("version", [4, 5])
def test_legacy_run_audit_is_readonly(tmp_path, version):
    path = tmp_path / "legacy.db"
    _create_v4(path)
    if version == 5:
        with closing(sqlite3.connect(path)) as conn:
            conn.execute("ALTER TABLE tasks ADD COLUMN access TEXT")
            conn.execute("UPDATE schema_meta SET value='5' WHERE key='version'")
            conn.commit()
    before = path.read_bytes()
    report = audit.compute_audit_report(path, run_id=RUN)
    assert report["ok"] and report["db_exists"] and report["run_id"] == RUN
    with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)) as ro:
        assert audit.compute_run_token_kpis(ro, RUN) == report["token_kpis"]
        assert audit.compute_run_critical_path(ro, RUN) == report["critical_path"]
        assert ro.row_factory is None
    assert report["token_kpis"]["end_to_end_total_tokens"] is None
    assert not report["critical_path"]["end_to_end_determinable"]
    assert path.read_bytes() == before


def test_cli_run_audit_uses_one_readonly_snapshot(monkeypatch, capsys):
    paths = resolve_paths()
    db = Ledger(paths.db_path)
    db.record_span(RUN, "mcp_prepare", 0, span_id="start", end_s=1)
    db.record_span(RUN, "apply", 2, end_s=4, waits_on=["start"])
    db.record_host_usage(RUN, "host", input_tokens=3)
    real_connect = sqlite3.connect
    opened = []

    def connect(database, **kwargs):
        assert database.endswith("?mode=ro") and kwargs["uri"]
        opened.append(database)
        return real_connect(database, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", connect)
    assert cli.main(["audit", "--run", RUN, "--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert len(opened) == 1
    assert report["critical_path"]["wall_clock_s"] == 4
    assert report["token_kpis"]["known_lower_bound_tokens"] == 3
    assert report == audit.compute_audit_report(paths.db_path, run_id=RUN)
    assert cli.main(["audit", "--run", RUN]) == 0
    out = capsys.readouterr().out
    assert f"Critical path for {RUN}" in out and "Token KPIs" in out and "unknown" in out
