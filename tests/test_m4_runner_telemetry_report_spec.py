"""M4 Wave 2B: telemetry cache/agent pass-through, non-test T3 budget, bounded reports."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from oh_bros import runner
from oh_bros.adapters.base import NormalizedEvent
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    FailureKind,
    ObservedReport,
    TaskBrief,
    TaskState,
    VerificationCheckResult,
)
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from test_windows_sandbox_policy import _agent, _RecordedWorker

RUN = "r-m4-wave2b-report"


def _project(tmp_path: Path) -> Path:
    root = tmp_path / "project"
    (root / "src").mkdir(parents=True)
    (root / "tests").mkdir()
    (root / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    (root / "tests" / "test_app.py").write_text("def test_ok():\n    assert True\n", encoding="utf-8")
    (root / ".oh-bros.yaml").write_text(
        'version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n',
        encoding="utf-8",
    )
    return root


def _prepare(project_root: Path, brief: TaskBrief, request_id: str) -> tuple[object, Ledger, str]:
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    agent = _agent("codex")
    ledger.save_agent_record(agent)
    row, _ = ledger.prepare_task(
        run_id=RUN, request_id=request_id, project_root=str(project_root), brief=brief,
        agent_id=agent.agent_id, family=agent.family, model=None, effort=None,
    )
    return paths, ledger, str(row["task_id"])


def _obs() -> ObservedReport:
    return ObservedReport(
        agent_id="codex", family="codex", cwd="C:/work", exit_code=0, duration_s=1.5,
        phase_timings={"total_s": 1.5},
        checks=[VerificationCheckResult(id="AC1", cmd="check", exit_code=0, passed=True)],
    )


class _CommitLedger:
    commit_kwargs: dict[str, object] = {}

    def commit_attempt_result(
        self, *, result: object, slot_id: str, phase_timings: object = None,
        checks: object = None, cache_hits: object = None,
    ) -> bool:
        self.commit_kwargs = {
            "result": result, "slot_id": slot_id, "phase_timings": phase_timings,
            "checks": checks, "cache_hits": cache_hits,
        }
        return True


class _FallbackLedger:
    def __init__(self, inner: Ledger) -> None:
        self.inner = inner
        self.phase_kwargs: dict[str, object] = {}
        self.check_kwargs: dict[str, object] = {}

    def commit_attempt_result(self, *, result: object, slot_id: str) -> bool:
        return True

    def record_attempt_phases(self, **kwargs: object) -> None:
        self.phase_kwargs = kwargs
        self.inner.record_attempt_phases(**kwargs)  # type: ignore[arg-type]

    def record_check_runs(self, **kwargs: object) -> None:
        self.check_kwargs = kwargs
        self.inner.record_check_runs(**kwargs)  # type: ignore[arg-type]


def test_finish_forwards_cache_hits_and_agent_id(tmp_path: Path) -> None:
    commit_ledger = _CommitLedger()
    runner._finish(
        commit_ledger, task_row={"run_id": RUN, "task_id": "t-commit"}, attempt=1,  # type: ignore[arg-type]
        state=TaskState.SUCCEEDED, obs=_obs(), slot_id="slot-1", cache_hits={"AC1": True},
    )
    assert commit_ledger.commit_kwargs["cache_hits"] == {"AC1": True}
    assert commit_ledger.commit_kwargs["checks"] == list(_obs().checks)

    inner = Ledger(tmp_path / "ledger.db")
    fallback_ledger = _FallbackLedger(inner)
    runner._finish(
        fallback_ledger, task_row={"run_id": RUN, "task_id": "t-fallback"}, attempt=2,  # type: ignore[arg-type]
        state=TaskState.SUCCEEDED, obs=_obs(), slot_id="slot-2", cache_hits={"AC1": True},
    )
    assert fallback_ledger.check_kwargs["cache_hits"] == {"AC1": True}
    assert fallback_ledger.phase_kwargs["agent_id"] == "codex"
    assert inner.get_check_runs("t-fallback")[0]["cache_hit"] == 1
    assert inner.get_attempt_phases("t-fallback")[0]["agent_id"] == "codex"


def test_runner_wires_verification_cache_hits_end_to_end(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project_root = _project(tmp_path)
    brief = TaskBrief(
        goal="Cache hit", access=AccessMode.WRITE, write_scope=["src/app.py"],
        acceptance_criteria=[AcceptanceCriterion(id="AC1", text="unit", check="check-AC1")],
    )
    paths, ledger, task_id = _prepare(project_root, brief, "cache-e2e")

    def spawn(argv: list[str], **kwargs: object) -> _RecordedWorker:
        Path(kwargs["cwd"]).joinpath("src", "app.py").write_text("VALUE = 2\n", encoding="utf-8")  # type: ignore[arg-type]
        return _RecordedWorker([{"type": "item.completed", "item": {
            "type": "agent_message", "text": "## Status\ndone\n\n## Summary\ncached check",
        }}])

    def fake_verify(**kwargs: object) -> SimpleNamespace:
        checks = [VerificationCheckResult(id=str(ac.id), cmd=str(ac.check), exit_code=0, passed=True)
                  for ac in kwargs["checks"]]  # type: ignore[union-attr]
        return SimpleNamespace(
            checks=checks, all_passed=True, test_tampering_detected=False, tampered_files=[],
            preexisting_failures=[], newly_failed_cases=[], overlay_errors=[], hidden_added_files=[],
            unrestored_artifacts=[], cache_hits={"AC1": True},
        )

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    monkeypatch.setattr(runner, "verify_with_frozen_overlay", fake_verify)
    result = runner.execute_task(task_id, paths=paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    rows = ledger.get_check_runs(task_id)
    assert len(rows) == 1 and rows[0]["cache_hit"] == 1
    assert ledger.get_attempt_phases(task_id)[0]["agent_id"] == "codex"


def test_large_test_diff_sets_non_test_lines_without_false_t3(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = _project(tmp_path)
    brief = TaskBrief(
        goal="Source-only budget", access=AccessMode.WRITE,
        write_scope=["src/app.py", "tests/test_app.py"], max_changed_lines=60,
    )
    paths, ledger, task_id = _prepare(project_root, brief, "non-test-lines")
    report = "## Status\ndone\n\n## Summary\ntiny source change"

    def spawn(argv: list[str], **kwargs: object) -> _RecordedWorker:
        work = Path(kwargs["cwd"])  # type: ignore[arg-type]
        (work / "src" / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
        (work / "tests" / "test_app.py").write_text(
            "".join(f"# regression line {i}\n" for i in range(100)), encoding="utf-8",
        )
        return _RecordedWorker([{"type": "item.completed", "item": {"type": "agent_message", "text": report}}])

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    result = runner.execute_task(task_id, paths=paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert result.observed.budget_violations == []
    assert result.observed.non_test_changed_lines == 2
    assert result.observed.added_lines + result.observed.removed_lines > 60
    assert not any(ev["trigger_id"] == "T3" for ev in ledger.get_risk_ratchet(task_id))
    assert Path(result.observed.report_artifact_ref or "").read_text(encoding="utf-8") == report


def test_t3_does_not_double_escalate_across_resume_rounds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = _project(tmp_path)
    brief = TaskBrief(
        goal="T3 resume ratchet", access=AccessMode.WRITE, write_scope=["src/app.py"],
        max_changed_lines=10, max_inner_heal=2,
        acceptance_criteria=[AcceptanceCriterion(id="AC1", text="unit", check="check-AC1")],
    )
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    agent = _agent("codex").model_copy(
        update={"capabilities": ["code_read", "code_write", "resume"]}
    )
    ledger.save_agent_record(agent)
    row, _ = ledger.prepare_task(
        run_id="r-m4-t3-resume", request_id="t3-resume", project_root=str(project_root),
        brief=brief, agent_id=agent.agent_id, family=agent.family, model=None, effort=None,
    )
    task_id = str(row["task_id"])
    rounds: list[int] = []

    def spawn(argv: list[str], **kwargs: object) -> _RecordedWorker:
        del argv, kwargs
        rounds.append(1)
        return _RecordedWorker([
            {"type": "thread.started", "thread_id": "sess-t3"},
            {"type": "item.completed", "item": {
                "type": "agent_message", "text": "## Status\ndone\n\n## Summary\nretry",
            }},
        ])

    def fake_verify(**kwargs: object) -> SimpleNamespace:
        del kwargs
        return SimpleNamespace(
            checks=[VerificationCheckResult(
                id="AC1", cmd="check-AC1", exit_code=1, passed=False,
                excerpt="FAILED tests/test_app.py::test_ok - AssertionError",
            )],
            all_passed=False, test_tampering_detected=False, tampered_files=[],
            preexisting_failures=[], newly_failed_cases=[], overlay_errors=[], hidden_added_files=[],
            unrestored_artifacts=[], cache_hits={"AC1": False},
        )

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    monkeypatch.setattr(runner, "verify_with_frozen_overlay", fake_verify)
    monkeypatch.setattr(runner, "compute_diff_budget_stats", lambda *a, **kw: (100, 100, 1))
    monkeypatch.setattr(runner, "_budget_violations", lambda brief, stats: [])

    result = runner.execute_task(task_id, paths=paths)

    assert result.state == TaskState.FAILED, result.observed.failure_detail
    assert len(rounds) == 2
    triggers = [str(ev["trigger_id"]) for ev in ledger.get_risk_ratchet(task_id)]
    assert triggers.count("T3") == 1, triggers


def test_bounded_failure_report_keeps_parsed_events_and_drops_raw_ndjson() -> None:
    raw = "\n".join(json.dumps({"type": "stream", "text": "x" * 120}) for _ in range(2500))
    events = [
        NormalizedEvent(kind="message", text="ASSISTANT_MARKER: parsed progress"),
        NormalizedEvent(kind="tool_end", tool_name="shell", exit_code=1, text="TOOL_MARKER"),
        NormalizedEvent(kind="error", text="ERROR_MARKER: stream failed"),
    ]
    report = runner._format_bounded_failure_report(
        final_text="", events=events, stdout_text=raw, stderr_text=raw,
        failure_kind=FailureKind.CRASH, failure_detail="worker crashed", timed_out_reason=None, exit_code=1,
    )
    assert len(report.encode("utf-8")) <= 16_384
    assert "ASSISTANT_MARKER" in report and "TOOL_MARKER" in report and "ERROR_MARKER" in report
    assert "failure_kind: crash" in report and "exit_code: 1" in report
    assert '{"type"' not in report

    empty_events = runner._format_bounded_failure_report(
        final_text="", events=[], stdout_text=raw + "\nPLAIN_STDOUT_TAIL\n", stderr_text="PLAIN_STDERR_TAIL\n",
        failure_kind=FailureKind.NONE, failure_detail="", timed_out_reason="timeout", exit_code=-1,
    )
    assert len(empty_events.encode("utf-8")) <= 16_384
    assert "PLAIN_STDOUT_TAIL" in empty_events and "PLAIN_STDERR_TAIL" in empty_events
    assert '{"type"' not in empty_events and "timeout: timeout" in empty_events

    final_text = "## Status\ndone\n\n## Summary\n" + ("KEEP_FULL_REPORT " * 2000)
    assert len(final_text.encode("utf-8")) > 16_384
    assert runner._format_bounded_failure_report(
        final_text=final_text, events=[], stdout_text="", stderr_text="",
        failure_kind=FailureKind.NONE, failure_detail="", timed_out_reason=None, exit_code=0,
    ) == final_text


def test_idle_timeout_with_huge_raw_ndjson_stdout_writes_bounded_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _IdleWatchdog:
        in_tool_call = False
        attribution = ""

        def __init__(self, **kwargs: object) -> None:
            pass

        def check(self) -> tuple[bool, str]:
            return True, "idle_timeout"

        def mark_event(self, **kwargs: object) -> None:
            pass

    project_root = _project(tmp_path)
    brief = TaskBrief(goal="Hang", access=AccessMode.WRITE, write_scope=["src/app.py"])
    paths, ledger, task_id = _prepare(project_root, brief, "raw-timeout")
    giant = [{"type": "other", "text": "z" * 90} for _ in range(3000)]
    monkeypatch.setattr(runner, "ActivityWatchdog", _IdleWatchdog)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _RecordedWorker(giant, waiting=True))

    result = runner.execute_task(task_id, paths=paths)
    assert result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.IDLE_TIMEOUT
    report_path = Path(result.observed.report_artifact_ref or "")
    report = report_path.read_text(encoding="utf-8")
    assert len(report.encode("utf-8")) <= 16_384
    assert "failure_kind: idle_timeout" in report
    assert '{"type"' not in report
    assert '{"type"' not in result.claimed.summary
    assert '{"type"' not in result.claimed.raw_excerpt
    assert '{"type"' not in result.digest
    assert ledger.get_task(task_id) is not None
