"""S5 runner integration tests. Use local workers and a real lease/breaker ledger."""

import io
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

import test_tool_budget_recovery_api_spec as recovery
import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import runner
from oh_bros.contracts import BreakerState, CircuitBreakerRecord, FailureKind, NormalizedEvent, TaskState
from oh_bros.execution.acp_bridge import ACPTurnResult
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from test_v08_f14_f15_telemetry_spans_spec import _project

CHANNEL = "channel:codex:default"
ACCOUNT = "account:kimi-code:default"
MODEL = "model:codex:default#flagship-model"
LIVE = runner.liveness_breaker_key("kimi-code", "1.2.3", "flagship-model", "high")
OLD = "2026-01-01T00:00:00+00:00"
NEW = "2026-01-02T00:00:00+00:00"


@pytest.fixture
def lab(tmp_path):
    paths = resolve_paths()
    ensure_dirs(paths)
    fixture = SimpleNamespace(repo=_project(tmp_path), paths=paths, db=Ledger(paths.db_path))
    recovery._seed_kimi(fixture)
    return fixture


def _read(lab, **fields):
    return phase1.task(lab, "inspect", agent="kimi-code", role="explore", **fields)


def _abort(kwargs, text="partial transcript"):
    return recovery._acp_budget_abort(
        kwargs["budget_tracker"], session_id="session", final_text=text, detail="original budget detail",
    )


def _span(lab, phase):
    span, = [s for s in lab.db.list_spans("phase1") if s["phase"] == phase]
    return span


@pytest.mark.parametrize("remaining, expected", [(0, 0), (30, 30), (60, 45), (180, 90), (600, 120)])
def test_wrapup_timeout(remaining, expected):
    assert runner._wrapup_timeout(remaining) == expected


def test_effort_requires_declared_support(lab):
    agent = lab.db.get_agent_record("kimi-code")
    assert runner._wrapup_effort(agent, None, "high") == "high"
    agent.model_options[0].efforts.append("medium")
    for effort in ("high", "xhigh", "max"):
        assert runner._wrapup_effort(agent, "flagship-model", effort) == "medium"
    assert runner._wrapup_effort(agent, None, "low") == "low"
    agent.model_options.clear()
    agent.efforts.append("medium")
    assert runner._wrapup_effort(agent, None, "max") == "medium"


@pytest.mark.parametrize("exit_code, reason, outcome", [(0, "", "ok"), (137, "timeout", "timeout"), (1, "", "error")])
def test_wrapup_budget_effort_and_telemetry(lab, monkeypatch, exit_code, reason, outcome):
    agent = lab.db.get_agent_record("kimi-code")
    agent.model_options[0].efforts.append("medium")
    lab.db.save_agent_record(agent)
    calls = recovery._install_fake_acp(monkeypatch, [
        _abort, ACPTurnResult(exit_code=exit_code, timed_out_reason=reason, final_text=recovery._report()),
    ])
    result = runner.execute_task(_read(lab, timeout_s=180), paths=lab.paths)
    assert [c["effort"] for c in calls] == ["high", "medium"]
    assert 80 < calls[1]["watchdog"].total_timeout_s <= 90
    budget = result.observed.tool_budget
    assert budget.wrapup_exit_code == exit_code
    assert bool(budget.wrapup_failure_detail) == (outcome != "ok")
    assert budget.wrapup_completed == (outcome == "ok")
    assert result.observed.failure_detail == "original budget detail"
    assert _span(lab, "agent_exec")["outcome"] == "error"
    assert _span(lab, "agent_wrapup")["outcome"] == outcome
    assert _span(lab, "worktree")["waits_on"]
    assert _span(lab, "hydrate")["waits_on"] == [_span(lab, "worktree")["span_id"]]
    assert all(s["attempt"] == 1 for s in lab.db.list_spans("phase1") if s["phase"] == "queue_wait")


def test_orphan_end_is_a_wrapup_violation_even_on_zero_exit(lab, monkeypatch):
    def wrap(kwargs):
        events = [NormalizedEvent(kind="tool_end", call_id="lost-start")]
        kwargs["budget_tracker"].observe_frame(events, adapter_kind="kimi-code", buffers_tool_start=False)
        return ACPTurnResult(exit_code=0, final_text=recovery._report())

    recovery._install_fake_acp(monkeypatch, [_abort, wrap])
    result = runner.execute_task(_read(lab), paths=lab.paths)
    obs = result.observed
    assert obs.tool_budget.wrapup_tool_calls == obs.tool_use_count == 1
    assert not obs.tool_budget.wrapup_completed and obs.tool_budget.wrapup_failure_detail
    assert result.state == TaskState.INTERRUPTED
    assert [s["outcome"] for s in lab.db.list_spans("phase1") if s["phase"] == "agent_exec"] == ["error", "error"]


def test_preserve_complete_report_and_size_adaptive_budget_by_final_prompt(lab, monkeypatch):
    report = recovery._report(summary="details " * 500).replace("- none", "- finding at the end", 1)
    calls = recovery._install_fake_acp(monkeypatch, [lambda kw: _abort(kw, report)])
    result = runner.execute_task(_read(lab, max_tool_calls=5), paths=lab.paths)
    budget = result.observed.tool_budget
    assert len(calls) == 1 and not budget.wrapup_attempted
    assert budget.mode == "adaptive" and budget.raw_limit == 10
    assert budget.replay_bytes_limit == 5 * 256 * 1024 + 2 * len(calls[0]["prompt_text"])
    assert Path(result.observed.report_artifact_ref).read_text(encoding="utf-8") == report
    assert result.observed.failure_kind == FailureKind.TIMEOUT


def test_acp_parallel_tool_timing_and_interrupted_call(lab, monkeypatch):
    def turn(kwargs):
        events = [
            NormalizedEvent(kind="tool_start", call_id="a", tool_name="read"),
            NormalizedEvent(kind="tool_start", call_id="b", tool_name="read"),
            NormalizedEvent(kind="tool_end", call_id="a"),
        ]
        for event in events:
            kwargs["tracker"].record_event(event)
            time.sleep(0.02)
        return ACPTurnResult(events=events, exit_code=137, timed_out_reason="timeout")

    recovery._install_fake_acp(monkeypatch, [turn])
    runner.execute_task(_read(lab), paths=lab.paths)
    main = _span(lab, "agent_exec")
    assert main["outcome"] == "timeout"
    first, second = [s for s in lab.db.list_spans("phase1") if s["phase"] == "tool"]
    assert first["parent_id"] == second["parent_id"] == main["span_id"]
    assert first["outcome"] == "ok" and second["outcome"] == "interrupted"
    assert first["start_s"] < second["start_s"] < first["end_s"] <= second["end_s"] <= main["end_s"]


def test_acp_replayed_timestamps(lab):
    db = lab.db
    tid = _read(lab)
    parent = db.record_span("phase1", "agent_exec", 1, end_s=5)
    runner._record_tool_spans(db, run_id="phase1", parent_id=parent, task_id=tid, attempt=1,
                              intervals=(), agent_start=1, agent_end=5, events=[
                                  NormalizedEvent(kind="tool_start", raw={"ts": 2}, call_id="a"),
                                  NormalizedEvent(kind="tool_end", raw={"ts": 4}, call_id="a"),
                              ])
    tool = _span(lab, "tool")
    assert (tool["start_s"], tool["end_s"]) == (2, 4)


def test_stdout_noise_does_not_renew_progress(tmp_path):
    watchdog = runner.ActivityWatchdog(total_timeout_s=60)
    watchdog.last_progress_at -= 5.0
    progress = watchdog.last_progress_at
    state = runner._RoundIOState(
        mp=SimpleNamespace(popen=SimpleNamespace(stdout=io.BytesIO(b"bad\nother\npartial"))),
        adapter=recovery._BatchAdapter([[], [NormalizedEvent(kind="other")]]),
        watchdog=watchdog, tracker=recovery._TrackerStub(), events_file=tmp_path / "events",
        stderr_file=tmp_path / "stderr", append_logs=False, sandbox_mode=runner.SANDBOX_NATIVE,
    )
    runner._run_stdout_reader(state)
    assert watchdog.last_event_at >= progress
    assert watchdog.last_progress_at == progress


def _breaker(key, state=BreakerState.OPEN, opened=OLD):
    return CircuitBreakerRecord(key=key, state=state, opened_at=opened, failure_kind=FailureKind.QUOTA_EXHAUSTED)


@pytest.mark.parametrize("key", [CHANNEL, ACCOUNT, MODEL, LIVE])
def test_opened_while_queued_never_dispatches_or_adds_strike(lab, monkeypatch, key):
    wait = runner._wait_for_channel_lease

    def race(*args, **kwargs):
        lease = wait(*args, **kwargs)
        lab.db.save_breaker(_breaker(key))
        return lease

    monkeypatch.setattr(runner, "_wait_for_channel_lease", race)
    calls = recovery._install_fake_acp(monkeypatch, [])
    result = runner.execute_task(_read(lab), paths=lab.paths)
    assert result.state == TaskState.INTERRUPTED and not calls
    assert result.observed.failure_kind == FailureKind.QUOTA_EXHAUSTED
    assert "breaker opened while queued" in result.observed.failure_detail and key in result.observed.failure_detail
    assert lab.db.list_breakers() == [_breaker(key)]
    assert not lab.db.list_active_leases()


def test_busy_half_open_releases_partial_probes_and_channel(lab, monkeypatch):
    manager = runner.CircuitBreakerManager(lab.db)
    for key in (CHANNEL, MODEL):
        lab.db.save_breaker(_breaker(key, BreakerState.HALF_OPEN))
    assert manager.try_acquire_half_open_probe(MODEL, owner="sibling")
    calls = recovery._install_fake_acp(monkeypatch, [])
    result = runner.execute_task(_read(lab), paths=lab.paths)
    assert result.state == TaskState.INTERRUPTED and not calls
    assert result.observed.failure_kind == FailureKind.TRANSIENT_ERROR
    assert manager.try_acquire_half_open_probe(CHANNEL, owner="next")
    assert not manager.try_acquire_half_open_probe(MODEL, owner="next")
    assert not lab.db.list_active_leases()


@pytest.mark.parametrize("previous", [BreakerState.CLOSED, BreakerState.HALF_OPEN])
def test_late_success_cannot_erase_newer_open(lab, monkeypatch, previous):
    manager = runner.CircuitBreakerManager(lab.db)
    if previous == BreakerState.HALF_OPEN:
        lab.db.save_breaker(_breaker(CHANNEL, previous))

    def turn(kwargs):
        if previous == BreakerState.HALF_OPEN:
            assert not manager.try_acquire_half_open_probe(CHANNEL, owner="sibling")
        lab.db.save_breaker(_breaker(CHANNEL, opened=NEW))
        return ACPTurnResult(exit_code=0, final_text=recovery._report())

    recovery._install_fake_acp(monkeypatch, [turn])
    result = runner.execute_task(_read(lab), paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED
    assert lab.db.get_breaker(CHANNEL) == _breaker(CHANNEL, opened=NEW)
    lab.db.save_breaker(_breaker(CHANNEL, BreakerState.HALF_OPEN))
    assert manager.try_acquire_half_open_probe(CHANNEL, owner="next")


@pytest.mark.parametrize("verdict, prefix", [
    ("total_deadline", None), ("dead_tool_hang", "mode:"), ("tool_spin", "mode:"),
    ("dead_reasoning_hang", "liveness:"), ("model_wait_no_progress", "liveness:"),
])
def test_deadline_exemption_preserves_real_hangs(lab, monkeypatch, verdict, prefix):
    def turn(kwargs):
        kwargs["watchdog"].attribution = "task_budget"
        kwargs["watchdog"].verdict = verdict
        return ACPTurnResult(exit_code=137, timed_out_reason="timeout")

    recovery._install_fake_acp(monkeypatch, [turn])
    result = runner.execute_task(_read(lab), paths=lab.paths)
    assert result.observed.failure_kind == FailureKind.TIMEOUT
    assert [b.key.split(":")[0] + ":" for b in lab.db.list_breakers()] == ([prefix] if prefix else [])


def test_resume_queue_spending_last_wall_budget_never_strikes(lab, monkeypatch):
    def turn(kwargs):
        kwargs["watchdog"].verdict = "dead_tool_hang"
        return ACPTurnResult(exit_code=137, timed_out_reason="idle_timeout", session_id="resume", tool_use_count=1)

    wait = runner._wait_for_channel_lease
    waits = []

    def miss(*args, **kwargs):
        waits.append(kwargs["timeout_s"])
        return wait(*args, **kwargs) if len(waits) == 1 else (None, kwargs["timeout_s"])

    monkeypatch.setattr(runner, "_wait_for_channel_lease", miss)
    calls = recovery._install_fake_acp(monkeypatch, [turn])
    result = runner.execute_task(_read(lab, timeout_s=150), paths=lab.paths)
    assert len(calls) == 1 and len(waits) == 2
    assert result.observed.failure_kind == FailureKind.TIMEOUT
    assert not lab.db.list_breakers()


@pytest.mark.parametrize("edit_sibling", [False, True])
def test_frozen_allowlist_is_exact_across_runner_and_overlay(lab, monkeypatch, edit_sibling):
    allowed = "tests/test_app.py"
    sibling = "tests/test_other.py"
    (lab.repo / sibling).write_text("original", encoding="utf-8")

    def turn(kwargs):
        (kwargs["work_dir"] / allowed).write_text("updated", encoding="utf-8")
        if edit_sibling:
            (kwargs["work_dir"] / sibling).write_text("tampered", encoding="utf-8")
        return ACPTurnResult(exit_code=0, final_text=recovery._report())

    recovery._install_fake_acp(monkeypatch, [turn])
    cmd = f'''"{sys.executable}" -c "from pathlib import Path; assert Path('{allowed}').read_text() == 'updated'"'''
    tid = phase1.task(lab, "freeze", agent="kimi-code", access="write", write_scope=[allowed, sibling],
                      frozen_paths=["tests/"], allow_frozen_path_updates=[allowed],
                      acceptance_criteria=[phase1.criterion("allowed", cmd)])
    obs = runner.execute_task(tid, paths=lab.paths).observed
    assert obs.checks and obs.checks[0].passed
    assert obs.test_tampering_detected == edit_sibling
    assert obs.tampered_files == ([sibling] if edit_sibling else [])


def test_half_open_success_closes_only_after_own_probe(lab, monkeypatch):
    tid = _read(lab)
    lab.db.save_breaker(_breaker(MODEL, BreakerState.HALF_OPEN))
    releases = []
    release = runner.CircuitBreakerManager.release_half_open_probe

    def observed_release(manager, key, owner):
        releases.append((key, owner))
        release(manager, key, owner)

    monkeypatch.setattr(runner.CircuitBreakerManager, "release_half_open_probe", observed_release)
    recovery._install_fake_acp(monkeypatch, [ACPTurnResult(exit_code=0, final_text=recovery._report())])
    result = runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED
    assert releases == [(MODEL, f"{tid}:a1")]
    assert lab.db.get_breaker(MODEL).state == BreakerState.CLOSED


def test_wrapup_rechecks_breakers_and_releases_lease(lab, monkeypatch):
    def first(kwargs):
        lab.db.save_breaker(_breaker(ACCOUNT))
        return _abort(kwargs)

    calls = recovery._install_fake_acp(monkeypatch, [first])
    result = runner.execute_task(_read(lab), paths=lab.paths)
    assert result.state == TaskState.INTERRUPTED and len(calls) == 1
    assert result.observed.failure_kind == FailureKind.QUOTA_EXHAUSTED
    assert ACCOUNT in result.observed.tool_budget.wrapup_failure_detail
    assert not lab.db.list_active_leases()


def test_zero_exit_with_provider_error_is_an_error_span(lab, monkeypatch):
    recovery._install_fake_acp(monkeypatch, [
        ACPTurnResult(exit_code=0, event_errors=["429 Too Many Requests"]),
    ])
    result = runner.execute_task(_read(lab), paths=lab.paths)
    assert result.observed.failure_kind != FailureKind.NONE
    assert _span(lab, "agent_exec")["outcome"] == "error"
