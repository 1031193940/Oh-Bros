"""Continuation policy at the worker and DAG recovery boundaries."""

import json
import os
import sqlite3
import sys
import threading
from contextlib import closing
from functools import partial
from unittest.mock import Mock, patch

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import runner
from oh_bros.contracts import (
    ClaimedReport,
    ContextBudgetConfig,
    ContextObservation,
    DecisionKind,
    FailureKind,
    NormalizedEvent,
    ObservedReport,
    TaskBrief,
    TaskExecutionResult,
    TaskState,
)
from oh_bros.execution.context_budget import ContextBudgetMachine
from oh_bros.quality.report_parser import render_worker_prompt
from oh_bros.runtime import AutonomousDagRuntime
from oh_bros.storage.host_context import append_intent_log_entry

isolated = phase1.isolated
lab = phase1.lab
worker = phase1.worker


def test_interrupt_wave_logs_only_updated_attempts(lab):
    running = [phase1.task(lab, name) for name in ("first", "second", "newer")]
    prepared = phase1.task(lab, "prepared")
    for task_id in running:
        lab.db.claim_task_attempt(task_id=task_id, account_key=task_id, pid=os.getpid())
    before = {task_id: lab.db.get_task(task_id) for task_id in [*running, prepared]}
    attempts = {task_id: ("phase1", row["attempt"]) for task_id, row in before.items()}
    attempts[running[2]] = ("phase1", 0)
    cursor = lab.db.latest_context_change_seq("phase1")
    AutonomousDagRuntime._interrupt_wave_attempts(lab.db, attempts)
    AutonomousDagRuntime._interrupt_wave_attempts(lab.db, attempts)
    changes = lab.db.list_context_changes("phase1", after_seq=cursor)
    assert [change["entity_id"] for change in changes] == running[:2]
    for change in changes:
        task_id = change["entity_id"]
        row = lab.db.get_task(task_id)
        assert row["state"] == "interrupted"
        assert change["entity_kind"] == "task" and change["change_kind"] == "wave_interrupted"
        assert change["revision"] == row["revision"] == before[task_id]["revision"] + 1
        assert change["attempt"] == row["attempt"] and change["created_at"] == row["updated_at"]
    for task_id in (running[2], prepared):
        assert lab.db.get_task(task_id) == before[task_id]


def test_context_interrupt_released_by_prepared_state():
    row = {
        "state": "interrupted",
        "attempt": 1,
        "brief_json": TaskBrief(goal="inspect").model_dump_json(),
        "result_json": json.dumps({"attempt": 1, "observed": {"context": {"requires_context_decision": True}}}),
    }
    inspect = partial(
        AutonomousDagRuntime._inspect_row_for_interrupt, task_id="task", row=row, observed=None, contract_paths=[],
    )
    interrupt = inspect()
    assert interrupt.reason == "execution_failed"
    assert interrupt.escalation_payload["requires_context_decision"] is True
    row["state"] = "prepared"
    assert inspect() is None


def test_previous_context_defaults_and_claimed_allowlist():
    for raw in (None, "{", "[]", '{"observed": [], "claimed": 10}'):
        assert runner._previous_attempt_context({"result_json": raw}) == ({}, {}, "unknown", "none", 0)
    data = {"observed": {"context": {"pressure_state": [], "confidence": {}, "epoch_id": -2}}}
    assert runner._previous_attempt_context({"result_json": json.dumps(data)})[2:] == ("unknown", "none", 0)
    safe = {"parse_mode": "structured", "open_questions": ["Which branch?"], "findings": []}
    claimed = dict(safe, summary="untrusted", family="vendor", model="engine", agent_id="writer")
    assert runner._sanitize_prev_claimed_for_epoch_card(claimed) == safe


def test_round_machine_hysteresis_and_fresh_epoch_reporting():
    cfg = ContextBudgetConfig(mode="enforce")
    machine = ContextBudgetMachine(cfg, epoch_id=1)
    tracker = Mock()
    tracker.context_byte_counters.return_value = (42, 0, 0)
    observe = partial(
        runner._round_context, cfg=cfg, brief=TaskBrief(goal="review", session_mode="resume"),
        tracker=tracker, adapter_kind="kimi-code", agent_transport="kimi-acp",
        prompt_bytes=42, use_resume_delta=False, workspace_reused=False, previous=None,
    )

    def window(used):
        return [NormalizedEvent(kind="other", raw={"sessionUpdate": "usage_update", "used": used, "size": 100})]

    legacy = observe(window(65))
    assert (legacy.pressure_state, legacy.prompt_mode, legacy.epoch_action) == ("soft", "resume_full_brief", "resume_full")
    assert legacy.epoch_id == 0 and not legacy.requires_context_decision
    fresh = partial(
        observe, budget_machine=machine, epoch_id=1, epoch_reason="context_pressure_high",
        prompt_mode_override="fresh_epoch",
    )
    high = fresh(window(80))
    assert high.pressure_state == "high"
    latched = fresh(window(65), previous=high)
    assert latched.pressure_state == "high" and latched.peak_input_tokens == 80
    recovered = fresh(window(40), previous=latched)
    assert recovered.pressure_state == "normal"
    assert recovered.epoch_action == recovered.prompt_mode == "fresh_epoch"
    assert (recovered.epoch_id, recovered.epoch_reason) == (1, "context_pressure_high")
    assert fresh(window(90), is_read_only=False).requires_context_decision

    tracker.context_byte_counters.return_value = (cfg.proxy_history_bytes.high, 0, 0)
    exhausted = ContextBudgetMachine(cfg, epoch_id=cfg.worker.max_epochs_per_task)
    for read_only in (True, False):
        proxy = observe([], budget_machine=exhausted, is_read_only=read_only)
        assert (proxy.pressure_state, proxy.confidence) == ("high", "proxy_bytes")
        assert not proxy.requires_context_decision


def test_intent_context_replays_only_committed_revisions(tmp_path):
    load = partial(runner._load_run_intent_context, run_dir=tmp_path)
    stopping = partial(runner._has_stopping_intent_since, tmp_path)
    assert load({}, {}) == (0, 0, False, False, [], [])
    assert load({"intent_revision": 1}, {}) == (1, 0, True, True, [], [])
    assert stopping(after_rev=0, current_rev=1)
    for revision, action in enumerate(("add", "relax", "supersede", "tighten"), start=1):
        entry = {"rev": revision, "action": action, "source": "user_explicit", "target": "run", "text": action}
        if action == "supersede":
            entry["old_ref"] = "rev:1"
        append_intent_log_entry(tmp_path, entry)
    run = {"intent_revision": 3}
    current, last, changed, substantial, active, superseded = load(run, {"last_intent_revision": 2})
    assert (current, last, changed, substantial) == (3, 2, True, True)
    assert [entry["rev"] for entry in active] == [2, 3]
    assert [entry["rev"] for entry in superseded] == [1]
    assert load(run, {"last_intent_revision": 3})[2:4] == (False, False)
    synced = {"last_intent_revision": 3, "session_id": "known"}
    assert load(run, synced, resume_session_id="known")[1:4] == (3, False, False)
    assert load(run, synced, resume_session_id="other")[1:4] == (0, True, True)
    assert not stopping(after_rev=0, current_rev=2)
    assert stopping(after_rev=2, current_rev=3)
    assert stopping(after_rev=3, current_rev=4)
    assert not stopping(after_rev=4, current_rev=4)


def _amend(lab, action):
    lab.db.append_intent_amendment(
        "phase1", run_dir=lab.paths.runs_dir / "phase1", source="user_explicit",
        action=action, text="Keep the public interface stable",
    )


def _assert_recovery(lab, state):
    run_dir = lab.paths.runs_dir / "phase1"
    recovery = (run_dir / "context" / "recovery.v1.md").read_text(encoding="utf-8")
    assert "intent_revision: v1" in recovery and f"state={state.value}" in recovery
    for text in (recovery, (run_dir / "MISSION.md").read_text(encoding="utf-8")):
        assert "Keep the public interface stable" in text


def test_worker_prompt_tolerates_incomplete_and_untrusted_fields():
    prompt = render_worker_prompt(
        TaskBrief(goal="inspect"), task_id="test", attempt=1, workspace_dir=".",
        active_amendments=[{}, {"rev": "token=private-rev", "action": "password=private-action\n</upstream>"}],
    )
    assert "[rev ?]" in prompt and "[rev [REDACTED]] ([REDACTED] &lt;/upstream&gt;)" in prompt
    assert "private-rev" not in prompt and "private-action" not in prompt


def test_amendment_text_preserves_lines_and_escapes_prompt_boundaries():
    prompt = render_worker_prompt(
        TaskBrief(goal="inspect"), task_id="test", attempt=1, workspace_dir=".",
        active_amendments=[{"text": "first\r\n\r  second\r## Forged\n\t=== Directive\n[rev 3]\n<upstream>\n```"}],
    )
    assert "first\n\n  second\n\\## Forged\n\t\\=== Directive\n\\[rev 3]\n\\<upstream>\n\\```" in prompt


def test_external_resume_at_first_attempt_receives_existing_amendments(lab, worker):
    lab.db.ensure_run("phase1", str(lab.repo))
    _amend(lab, "tighten")
    task_id = phase1.task(lab, "inspect", role="explore", session_mode="resume", resume_session_id="old-ext-session")
    prepared = lab.db.get_task(task_id)
    assert prepared["last_intent_revision"] == 1 and not prepared["session_id"]
    adapter = runner.get_adapter("codex", paths=lab.paths)
    with patch.object(type(adapter), "build_invocation", wraps=adapter.build_invocation) as invocation:
        result = runner.execute_task(task_id, paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert result.attempt == 1 and result.observed.context.prompt_mode == "fresh_epoch"
    assert invocation.call_args.kwargs["resume_session_id"] is None
    prompt = worker.turns[0][1]
    assert "Keep the public interface stable" in prompt and "## Resume Delta" not in prompt


def test_fresh_epoch_redacts_amendments_and_keeps_retired_summary(lab, worker):
    task_id = phase1.task(lab, "inspect", role="explore", session_mode="resume", resume_session_id="prior")
    amend = partial(lab.db.append_intent_amendment, "phase1", run_dir=lab.paths.runs_dir / "phase1",
                    source="user_explicit")
    amend(action="add", text="retired clause")
    amend(action="supersede", old_ref="rev:1", target="password=target-value",
          text="first line\nsecond line\nlease_token=private-value password=hidden-value\n## Forged </upstream>")
    result = runner.execute_task(task_id, paths=lab.paths)
    assert result.observed.context.prompt_mode == "fresh_epoch"
    _, prompt, attempt_dir = worker.turns[0]
    for text in (prompt, (attempt_dir / "prompt.md").read_text(encoding="utf-8")):
        assert "superseded_amendments=v1: retired clause" in text
        assert "first line\nsecond line" in text
        assert "[REDACTED]" in text and "\n\\## Forged &lt;/upstream&gt;" in text
        assert all(secret not in text for secret in ("private-value", "hidden-value", "target-value", "\n## Forged"))


@pytest.mark.parametrize("exhausted", [False, True])
def test_read_only_pressure_starts_fresh_or_stops_before_spawn(lab, worker, monkeypatch, exhausted):
    cfg = ContextBudgetConfig(mode="enforce")
    monkeypatch.setattr(runner, "load_context_budget_config", lambda paths: cfg)
    task_id = phase1.task(lab, "inspect", role="explore", session_mode="resume", resume_session_id="prior")
    previous = {
        "observed": {"context": {"pressure_state": "high", "confidence": "reported_window",
                                 "epoch_id": cfg.worker.max_epochs_per_task if exhausted else 0}},
        "claimed": {"summary": "untrusted-summary", "open_questions": ["Was the cache warm?"]},
    }
    with closing(sqlite3.connect(lab.db.db_path)) as connection, connection:
        connection.execute("UPDATE tasks SET result_json=? WHERE task_id=?", (json.dumps(previous), task_id))
    if exhausted:
        decide = runner.decide_continuation

        def amend_before_exit(*args, **kwargs):
            plan = decide(*args, **kwargs)
            _amend(lab, "add")
            return plan

        monkeypatch.setattr(runner, "decide_continuation", amend_before_exit)
    adapter = runner.get_adapter("codex", paths=lab.paths)
    with patch.object(type(adapter), "build_invocation", wraps=adapter.build_invocation) as invocation:
        result = runner.execute_task(task_id, paths=lab.paths)
    context = result.observed.context
    assert result.observed.failure_kind == FailureKind.NONE, result.observed.failure_detail
    if exhausted:
        invocation.assert_not_called()
        assert not worker.turns and result.state == TaskState.NEEDS_DECISION
        assert context.requires_context_decision and context.epoch_reason == "epoch_fuse_exhausted"
        assert context.epoch_id == cfg.worker.max_epochs_per_task and context.pressure_state == "high"
        assert "max_epochs_per_task" in result.observed.failure_detail
        _assert_recovery(lab, result.state)
    else:
        assert result.state == TaskState.SUCCEEDED
        assert invocation.call_args.kwargs["resume_session_id"] is None
        assert context.epoch_id == 1 and context.prompt_mode == context.epoch_action == "fresh_epoch"
        assert context.epoch_reason == "context_pressure_high"
        prompt = worker.turns[0][1]
        assert "Epoch Card" in prompt and "Was the cache warm?" in prompt
        assert "untrusted-summary" not in prompt and "## Resume Delta" not in prompt


@pytest.mark.parametrize("retained", [True, False])
def test_revised_write_resume_preserves_worktree_or_starts_clean(lab, worker, tmp_path, retained):
    lab.paths.config_dir.mkdir(parents=True, exist_ok=True)
    (lab.paths.config_dir / "preferences.yaml").write_text(
        "perf_rollout:\n  context_epoch_enforce: false\n", encoding="utf-8",
    )
    task_id = phase1.task(
        lab, "writer", access="write", write_scope=["core.py"], session_mode="resume", resume_session_id="prior",
    )
    if retained:
        marker = phase1.put(tmp_path, "retained/core.py", "uncommitted")
        lab.db.set_task_paths(task_id, worktree_path=str(marker.parent))
    _amend(lab, "add")
    result = runner.execute_task(task_id, paths=lab.paths)
    context = result.observed.context
    row = lab.db.get_task(task_id)
    if retained:
        assert not worker.turns and result.state == TaskState.INTERRUPTED
        assert result.observed.failure_kind == FailureKind.CANCELLED
        assert context.epoch_reason == "intent_revision_changed_write_worktree" and context.requires_context_decision
        assert row["worktree_path"] == str(marker.parent) and marker.read_text() == "uncommitted"
        assert row["last_intent_revision"] == 0
        _assert_recovery(lab, result.state)
    else:
        assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
        assert row["last_intent_revision"] == 1
        assert context.epoch_reason == "intent_revision_changed" and not context.workspace_reused
        assert "workspace_action=new_clean" in worker.turns[0][1]
        assert "Keep the public interface stable" in worker.turns[0][1]


@pytest.mark.parametrize(("mode", "pressure", "confidence", "heals"), [
    ("enforce", "high", "reported_window", 0),
    ("enforce", "critical", "per_step_total", 0),
    ("enforce", "high", "proxy_bytes", 1),
    ("shadow", "high", "reported_window", 1),
])
def test_inner_heal_context_gate(lab, worker, monkeypatch, mode, pressure, confidence, heals):
    monkeypatch.setattr(runner, "load_context_budget_config", lambda paths: ContextBudgetConfig(mode=mode))
    critical = pressure == "critical"
    context = ContextObservation(pressure_state=pressure, confidence=confidence, requires_context_decision=critical)
    monkeypatch.setattr(runner, "_round_context", lambda *args, **kwargs: context)
    check = phase1.criterion("broken", f'"{sys.executable}" tests/check.py')
    task_id = phase1.task(
        lab, "heal", access="write", write_scope=["core.py", "tests/check.py"], max_inner_heal=1,
        frozen_paths=["tests/check.py"], max_changed_lines=1, acceptance_criteria=[check],
    )
    result = runner.execute_task(task_id, paths=lab.paths)
    assert result.state == (TaskState.INTERRUPTED if critical else TaskState.FAILED)
    assert result.observed.inner_heal_rounds == heals and len(worker.turns) == 1 + heals


@pytest.mark.parametrize("action", ["tighten", "relax"])
def test_mid_attempt_stopping_intent_requires_decision(lab, worker, monkeypatch, action):
    task_id = phase1.task(lab, "inspect", role="explore")
    observe = runner._round_context

    def amend_during_attempt(*args, **kwargs):
        _amend(lab, action)
        return observe(*args, **kwargs)

    monkeypatch.setattr(runner, "_round_context", amend_during_attempt)
    with patch.object(runner.CircuitBreakerManager, "record_failure") as failure:
        result = runner.execute_task(task_id, paths=lab.paths)
    failure.assert_not_called()
    _assert_recovery(lab, result.state)
    assert result.observed.failure_kind == FailureKind.NONE
    if action == "tighten":
        assert result.state == TaskState.NEEDS_DECISION
        assert "intent_revision changed (0 -> 1)" in result.observed.failure_detail
    else:
        assert result.state == TaskState.SUCCEEDED


@pytest.mark.parametrize("initial_revision", [0, 1])
def test_intent_arriving_during_prompt_sync_is_not_lost(lab, worker, monkeypatch, initial_revision):
    task_id = phase1.task(lab, "inspect", role="explore")
    if initial_revision == 1:
        _amend(lab, "add")
    commit = runner.Ledger.commit_attempt_result

    def amend_then_commit(ledger, **kwargs):
        assert kwargs["result"].state == TaskState.SUCCEEDED
        _amend(lab, "tighten")
        return commit(ledger, **kwargs)

    monkeypatch.setattr(runner.Ledger, "commit_attempt_result", amend_then_commit)
    result = runner.execute_task(task_id, paths=lab.paths)
    task = lab.db.get_task(task_id)
    assert task["last_intent_revision"] == initial_revision
    assert task["intent_stale"] == task["intent_stale_stopping"] == 1
    assert result.state == TaskState.NEEDS_DECISION
    assert f"intent_revision changed ({initial_revision} -> {initial_revision + 1})" in result.observed.failure_detail
    assert task["state"] == json.loads(task["result_json"])["state"] == TaskState.NEEDS_DECISION.value
    assert task["digest"] == result.digest and "state=needs_decision" in result.digest
    with closing(sqlite3.connect(lab.db.db_path)) as connection:
        assert connection.execute("SELECT succeeded FROM telemetry WHERE task_id=?", (task_id,)).fetchone() == (0,)


def _interrupted_session(lab):
    task_id = phase1.task(lab, "inspect", role="explore", session_mode="resume")
    attempt, _ = lab.db.claim_task_attempt(task_id=task_id, account_key="account", pid=os.getpid())
    assert lab.db.commit_attempt_result(result=TaskExecutionResult(
        run_id="phase1", task_id=task_id, attempt=attempt, state=TaskState.INTERRUPTED, claimed=ClaimedReport(),
        observed=ObservedReport(agent_id="codex", family="codex", cwd=".", exit_code=-1, duration_s=1, session_id="S"),
    ))
    return task_id


@pytest.mark.parametrize("session_id", [None, "S"])
def test_ledger_rejects_fresh_sync_for_retained_session(lab, session_id):
    task_id = _interrupted_session(lab)
    lab.db.record_decision(
        run_id="phase1", task_id=task_id, expected_revision=lab.db.get_task(task_id)["revision"],
        decision=DecisionKind.REROUTE, new_brief=TaskBrief(goal="inspect", role="explore", session_mode="fresh"),
    )
    _amend(lab, "tighten")
    attempt, _ = lab.db.claim_task_attempt(task_id=task_id, account_key="account", pid=os.getpid())
    result = TaskExecutionResult(
        run_id="phase1", task_id=task_id, attempt=attempt, state=TaskState.SUCCEEDED, claimed=ClaimedReport(),
        observed=ObservedReport(agent_id="codex", family="codex", cwd=".", exit_code=0, duration_s=1, session_id=session_id),
    )
    assert lab.db.commit_attempt_result(result=result, synced_intent_revision=1, expected_intent_revision=1)
    task = lab.db.get_task(task_id)
    assert task["session_id"] == "S" and task["last_intent_revision"] == 0


def test_continue_fences_intent_sync_at_commit(lab, worker, monkeypatch):
    task_id = _interrupted_session(lab)
    _amend(lab, "tighten")
    continue_task = partial(lab.db.record_decision, run_id="phase1", task_id=task_id, decision=DecisionKind.CONTINUE)
    continue_task(expected_revision=lab.db.get_task(task_id)["revision"])
    commit = runner.Ledger.commit_attempt_result

    def fence_then_commit(ledger, **kwargs):
        assert kwargs["synced_intent_revision"] == 1
        continue_task(expected_revision=lab.db.get_task(task_id)["revision"])
        return commit(ledger, **kwargs)

    monkeypatch.setattr(runner.Ledger, "commit_attempt_result", fence_then_commit)
    with pytest.raises(runner.ConflictError, match="no longer current"):
        runner.execute_task(task_id, paths=lab.paths)
    task = lab.db.get_task(task_id)
    assert task["session_id"] == "S" and task["last_intent_revision"] == 0


@pytest.mark.parametrize(("failure", "reroute"), [
    ("lease_loss", False), ("crash", False), ("crash", True), ("unchanged_session", True),
])
def test_fresh_epoch_without_replacement_session_replays_intent(lab, worker, failure, reroute):
    task_id = _interrupted_session(lab)
    brief = TaskBrief.model_validate_json(lab.db.get_task(task_id)["brief_json"])
    if not reroute:
        _amend(lab, "tighten")
    lab.db.record_decision(
        run_id="phase1", task_id=task_id, expected_revision=lab.db.get_task(task_id)["revision"],
        decision=DecisionKind.REROUTE if reroute else DecisionKind.CONTINUE,
        new_brief=brief.model_copy(update={"session_mode": "fresh"}) if reroute else None,
        clear_session=False,
    )
    if reroute:
        _amend(lab, "tighten")
    if failure == "lease_loss":
        lost = threading.Event()
        lost.set()
        with patch.object(runner, "_start_heartbeat", return_value=(Mock(), Mock(), lost)):
            result = runner.execute_task(task_id, paths=lab.paths)
        assert result.state == TaskState.INTERRUPTED and not worker.turns
        assert "before the worker was spawned" in result.observed.failure_detail
    else:
        spawn = runner.spawn_managed_process

        def crash_without_replacement(argv, **kwargs):
            script = "raise SystemExit(1)"
            if failure == "unchanged_session":
                script = """print('{"type":"thread.started","thread_id":"S"}', flush=True)\n""" + script
            return spawn([sys.executable, "-I", "-c", script], **kwargs)

        with (
            patch.object(runner, "spawn_managed_process", crash_without_replacement),
            patch.object(runner.CircuitBreakerManager, "record_failure"),
        ):
            result = runner.execute_task(task_id, paths=lab.paths)
        assert result.observed.exit_code == 1
        assert result.observed.context.prompt_mode == ("fresh_full" if reroute else "fresh_epoch")
    assert result.attempt == 2
    assert result.observed.session_id == ("S" if failure == "unchanged_session" else None)
    task = lab.db.get_task(task_id)
    assert task["session_id"] == "S" and task["last_intent_revision"] == 0
    lab.db.record_decision(
        run_id="phase1", task_id=task_id, expected_revision=task["revision"], decision=DecisionKind.CONTINUE,
        new_brief=brief.model_copy(update={"resume_session_id": "S"}) if reroute else None,
    )
    adapter = runner.get_adapter("codex", paths=lab.paths)
    with patch.object(type(adapter), "build_invocation", wraps=adapter.build_invocation) as invocation:
        retry = runner.execute_task(task_id, paths=lab.paths)
    assert retry.attempt == 3 and retry.state == TaskState.SUCCEEDED, retry.observed.failure_detail
    assert retry.observed.context.prompt_mode == "fresh_epoch"
    assert retry.observed.context.epoch_reason == "intent_revision_changed"
    assert invocation.call_args.kwargs["resume_session_id"] is None
    assert "Keep the public interface stable" in worker.turns[-1][1] and "## Resume Delta" not in worker.turns[-1][1]
    task = lab.db.get_task(task_id)
    assert task["session_id"] == "fixture-session" and task["last_intent_revision"] == 1


@pytest.mark.parametrize("arena", [False, True])
def test_review_pack_must_match_live_intent(lab, arena):
    run_dir = lab.paths.runs_dir / "phase1"
    if arena:
        target = "competing_group:arch"
        for name in ("alpha", "bravo"):
            task_id = phase1.task(lab, name, agent=name, role="design", competing_group="arch")
            report = phase1.put(run_dir, f"{name}.md", f"Proposal from {name}")
            result = json.dumps({"observed": {"report_artifact_ref": str(report)}})
            with lab.db._tx(immediate=True) as connection:
                connection.execute("UPDATE tasks SET state='succeeded', result_json=? WHERE task_id=?", (result, task_id))
    else:
        target = phase1.task(lab, "inspect", role="explore")
    brief = TaskBrief(goal="review", role="verify_review", review_target=target)
    build = partial(runner.build_blind_review_pack, "phase1", target=target, ledger=lab.db, paths=lab.paths)
    select = partial(
        runner._select_blind_review_pack, run_id="phase1", run_dir=run_dir, brief=brief, ledger=lab.db, paths=lab.paths,
    )
    original = build().pack_path
    assert select([original])[0] == original
    _amend(lab, "tighten")
    assert select([original]) == (None, {})
    rebuilt = build().pack_path
    assert select([rebuilt])[0] == rebuilt


def test_early_exit_falls_back_only_with_real_database(lab):
    run = lab.db.ensure_run("phase1", str(lab.repo))
    with patch.object(runner.ports, "refresh_mission_view", None), patch.object(runner.subprocess, "run") as spawn:
        runner._refresh_early_exit(object(), lab.paths, run, lab.repo)
        spawn.assert_not_called()
        runner._refresh_early_exit(lab.db, lab.paths, run, lab.repo)
    assert spawn.call_args.args[0] == [sys.executable, "-m", "oh_bros.storage.mission_view"]
