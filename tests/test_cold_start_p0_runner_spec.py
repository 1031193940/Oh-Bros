"""P0 runner wiring: baseline mode gating, watchdog decoupling, fast paths, honest telemetry."""

from __future__ import annotations

import io
import json
import math
import os
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from oh_bros import runner
from oh_bros.adapters.base import NormalizedEvent
from oh_bros.contracts import AcceptanceCriterion, AgentRecord, FailureKind, TaskBrief, VerificationCheckResult
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import context_pack, isolation
from oh_bros.workspace.isolation import PreparedWorkspace

RUN = "r-p0-runner"
REPORT = "## Status\ndone\n\n## Summary\nChecked the module."


def _ac(cid: str, mode: str = "must_pass") -> AcceptanceCriterion:
    return AcceptanceCriterion(id=cid, text=cid, mode=mode, check=f"check-{cid}")  # type: ignore[arg-type]


def _agent(agent_id: str = "codex", capabilities: list[str] | None = None) -> AgentRecord:
    return AgentRecord(
        agent_id=agent_id, adapter=agent_id, display_name=agent_id, vendor=agent_id, family=agent_id,
        selected_binary=sys.executable, version="1.2.3", health="L2", auth_state="verified",
        default_model="default", capabilities=capabilities or ["code_read", "code_write"],
    )


def _task(
    repo: Path, brief: TaskBrief, agent_id: str = "codex", capabilities: list[str] | None = None,
) -> tuple[Ledger, str]:
    db = Ledger(resolve_paths().db_path)
    db.save_agent_record(_agent(agent_id, capabilities))
    row, _ = db.prepare_task(
        run_id=RUN, request_id=f"req-{uuid.uuid4().hex[:10]}", project_root=str(repo), brief=brief,
        agent_id=agent_id, family=agent_id, model=None, effort=None,
    )
    return db, row["task_id"]


def _repo(tmp_path: Path, *, baseline_required: bool = False) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    (repo / ".oh-bros.yaml").write_text(
        json.dumps({"hydration": {"mode": "none"}, "verification": {"baseline_required": baseline_required}}),
        encoding="utf-8",
    )
    return repo


def _git_repo(tmp_path: Path, *, baseline_required: bool = False) -> Path:
    repo = _repo(tmp_path, baseline_required=baseline_required)
    git = ["git", "-c", "user.name=Spec", "-c", "user.email=test@example.invalid"]
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run([*git, "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run([*git, "commit", "-m", "seed"], cwd=repo, check=True, capture_output=True)
    return repo


class _Worker:
    def __init__(self, lines: list[str] | None = None) -> None:
        payload = "".join(line + "\n" for line in (lines or []))
        self.popen = SimpleNamespace(
            stdout=io.BytesIO(payload.encode("utf-8")), stderr=io.BytesIO(b""), returncode=0,
        )

    def poll(self) -> int | None:
        return self.popen.returncode

    def terminate_tree(self) -> None:
        self.popen.returncode = 137

    def close(self) -> None:
        pass


def _codex_lines() -> list[str]:
    return [
        json.dumps({"type": "thread.started", "thread_id": "thread-1"}),
        json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": REPORT}}),
    ]


def _stub_pack(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []

    def fake_pack(**kwargs: Any) -> SimpleNamespace:
        calls.append(kwargs)
        return SimpleNamespace(pack_id="pack-1", rendered_markdown="", included_files=[], cache_hit=False)

    monkeypatch.setattr(runner, "build_context_pack", fake_pack)
    return calls


def _stub_verify(
    monkeypatch: pytest.MonkeyPatch, *, delay_s: float = 1.0, reported_s: float = 9.0,
) -> dict[str, Any]:
    captured: dict[str, Any] = {}
    offset = [0.0]

    def fake_verify(**kwargs: Any) -> SimpleNamespace:
        captured.update(kwargs)
        offset[0] += delay_s
        checks = [
            VerificationCheckResult(
                id=str(ac.id), cmd=str(ac.check or ""), exit_code=0, passed=True,
                mode=ac.mode or "", duration_s=reported_s,
            )
            for ac in kwargs["checks"]
        ]
        return SimpleNamespace(
            checks=checks, all_passed=True, test_tampering_detected=False, tampered_files=[],
            preexisting_failures=[], newly_failed_cases=[], overlay_errors=[], hidden_added_files=[],
            unrestored_artifacts=[], parallel_workers=4,
        )

    monkeypatch.setattr(runner, "verify_with_frozen_overlay", fake_verify)
    # Keep the delay visible to `_build_phase_timings`'s monotonic clock.
    real_monotonic = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + offset[0])
    return captured


@pytest.fixture(autouse=True)
def _git_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")


# ── Phase timing projection ─────────────────────────────────────────────────


def test_build_phase_timings_accounts_baseline_as_active_work(monkeypatch: pytest.MonkeyPatch) -> None:
    real_monotonic = time.monotonic
    origin = real_monotonic()
    monkeypatch.setattr(time, "monotonic", lambda: origin + 10.0)
    phase = runner._build_phase_timings(
        start_ts=origin,
        prepare_s=1.0,
        worktree_s=2.0,
        hydrate_s=0.5,
        baseline_s=3.0,
        spawn_s=0.25,
        ttft_s=2.5,
        agent_exec_s=1.5,
        checks_s=1.0,
        integration_s=0.5,
        output_buffered=True,
        agent_transport="  kimi-cli  ",
        pool_miss_reason="  single_invocation  ",
    )
    active = 1.0 + 2.0 + 0.5 + 3.0 + 1.5 + 1.0 + 0.5
    assert phase["baseline_s"] == 3.0
    assert phase["spawn_s"] == 0.25
    assert phase["output_buffered"] is True
    assert phase["agent_transport"] == "kimi-cli"
    assert phase["pool_miss_reason"] == "single_invocation"
    assert phase["dead_air_s"] == pytest.approx(max(0.0, phase["total_s"] - active), abs=1e-9)
    assert phase["dead_air_s"] < phase["baseline_s"]


# ── CLI stream phase separation ─────────────────────────────────────────────


class _LineAdapter:
    def parse_event_line(self, line: str) -> NormalizedEvent:
        payload = json.loads(line)
        return NormalizedEvent(kind=payload["kind"], text=payload.get("text", ""))


class _Tracker:
    def record_event(self, *args: Any, **kwargs: Any) -> None:
        pass


class _Watchdog:
    def mark_event(self, **kwargs: Any) -> None:
        pass

    def mark_stdout_activity(self) -> None:
        pass


def _reader_state(tmp_path: Path, lines: list[str]) -> runner._RoundIOState:
    mp = SimpleNamespace(
        popen=SimpleNamespace(
            stdout=io.BytesIO(("".join(line + "\n" for line in lines)).encode("utf-8")),
            stderr=io.BytesIO(b""),
        ),
    )
    return runner._RoundIOState(
        mp=mp, adapter=_LineAdapter(), watchdog=_Watchdog(), tracker=_Tracker(),  # type: ignore[arg-type]
        events_file=tmp_path / "events.ndjson", stderr_file=tmp_path / "stderr.log",
        append_logs=False, sandbox_mode=SANDBOX_NATIVE,
    )


def test_cli_reader_separates_protocol_startup_from_content(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stamps = iter([10.0, 11.0])
    monkeypatch.setattr(time, "monotonic", lambda: next(stamps))
    state = _reader_state(tmp_path, [json.dumps({"kind": "session_started"}), json.dumps({"kind": "message"})])

    runner._run_stdout_reader(state)

    assert state.first_event_ts == 10.0
    assert state.first_protocol_ts == 10.0
    assert state.first_content_ts == 11.0


def test_cli_reader_leaves_content_unset_when_only_protocol_frames_arrive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(time, "monotonic", lambda: 20.0)
    state = _reader_state(tmp_path, [json.dumps({"kind": "other"}), json.dumps({"kind": "other"})])

    runner._run_stdout_reader(state)

    assert state.first_event_ts == 20.0
    assert state.first_protocol_ts == 20.0
    assert state.first_content_ts is None


# ── Full runner wiring ──────────────────────────────────────────────────────


def test_cli_runner_reports_honest_spawn_ttft_and_buffered_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    _db, tid = _task(repo, TaskBrief(goal="Inspect module"))
    offset = [0.0]
    real_monotonic = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + offset[0])
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker())

    def fake_reader(io_state: runner._RoundIOState) -> None:
        # Simulate a 5.5s turn that only surfaces content at process exit.
        offset[0] += 5.5
        now = time.monotonic()
        io_state.first_event_ts = now - 0.2
        io_state.first_protocol_ts = now - 0.2
        io_state.first_content_ts = now
        io_state.events.append(NormalizedEvent(kind="final", text=REPORT))

    monkeypatch.setattr(runner, "_run_stdout_reader", fake_reader)

    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    phase = result.observed.phase_timings
    # A buffered protocol frame flushed at exit is turn time, never spawn latency.
    assert phase["spawn_s"] == 0.0
    assert phase["ttft_s"] == pytest.approx(5.5, abs=0.1)
    assert phase["output_buffered"] is True
    assert phase["agent_transport"] == "codex"
    assert phase["pool_miss_reason"] == "not_acp"


def test_same_round_acp_to_cli_fallback_spends_down_cli_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    _db, tid = _task(repo, TaskBrief(goal="Inspect module", timeout_s=240), agent_id="kimi-code")
    offset = [0.0]
    real_monotonic = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + offset[0])
    seen: list[float] = []
    class _SpyWatchdog(runner.ActivityWatchdog):
        def __init__(self, **kwargs: Any) -> None:
            seen.append(float(kwargs["total_timeout_s"]))
            super().__init__(**kwargs)

    def slow_acp(**kwargs: Any) -> runner.ACPTurnResult:
        offset[0] += 90.0
        return runner.ACPTurnResult(fallback_to_cli=True, fallback_reason="pre-turn failure")
    def fake_reader(io_state: runner._RoundIOState) -> None:
        now = time.monotonic()
        io_state.first_event_ts = io_state.first_protocol_ts = io_state.first_content_ts = now
        io_state.events.append(NormalizedEvent(kind="final", text=REPORT))
    monkeypatch.setattr(runner, "ActivityWatchdog", _SpyWatchdog)
    monkeypatch.setattr(runner, "run_acp_turn", slow_acp)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker())
    monkeypatch.setattr(runner, "_run_stdout_reader", fake_reader)
    result = runner.execute_task(tid, paths=resolve_paths())
    assert result.state.value == "succeeded", result.observed.failure_detail
    assert seen[0] == 240.0
    assert seen[1] == pytest.approx(150.0, abs=3.0)


def test_buffered_cli_without_protocol_frames_keeps_spawn_s_zero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    _db, tid = _task(repo, TaskBrief(goal="Inspect module"))
    offset = [0.0]
    real_monotonic = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + offset[0])
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker())
    def fake_reader(io_state: runner._RoundIOState) -> None:
        # Buffered CLI: one event at process exit and no protocol/startup frame ever arrives.
        offset[0] += 5.5
        now = time.monotonic()
        io_state.first_event_ts = io_state.first_content_ts = now
        io_state.events.append(NormalizedEvent(kind="final", text=REPORT))

    monkeypatch.setattr(runner, "_run_stdout_reader", fake_reader)
    result = runner.execute_task(tid, paths=resolve_paths())
    assert result.state.value == "succeeded", result.observed.failure_detail
    phase = result.observed.phase_timings
    assert phase["spawn_s"] == 0.0
    assert phase["output_buffered"] is True
    assert phase["ttft_s"] == pytest.approx(5.5, abs=0.2)


def test_recovery_round_never_overwrites_buffered_round_zero_spawn_s(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    _db, tid = _task(
        repo, TaskBrief(goal="Resume inspection", timeout_s=240), capabilities=["code_read", "code_write", "resume"],
    )
    offset = [0.0]
    real_monotonic = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + offset[0])
    round_index = [0]

    class _SpyWatchdog(runner.ActivityWatchdog):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.verdict = "dead_tool_hang"

        def check(self) -> tuple[bool, str]:
            return False, ""

    def fake_reader(io_state: runner._RoundIOState) -> None:
        index = round_index[0]
        round_index[0] += 1
        offset[0] += 5.5 if index == 0 else 0.5
        now = time.monotonic()
        io_state.first_event_ts = io_state.first_content_ts = now
        if index == 1:
            io_state.first_protocol_ts = now  # streaming recovery round would record a nonzero spawn_s
        io_state.session_id = "sid-resume"
        io_state.tool_use_count = 1
        io_state.events.append(NormalizedEvent(kind="final", text=REPORT))

    monkeypatch.setattr(runner, "ActivityWatchdog", _SpyWatchdog)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker())
    monkeypatch.setattr(runner, "_run_stdout_reader", fake_reader)
    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    phase = result.observed.phase_timings
    assert round_index[0] == 2
    assert phase["output_buffered"] is True
    assert phase["spawn_s"] == 0.0
    assert phase["ttft_s"] == pytest.approx(5.5, abs=0.2)


def test_watchdog_budget_is_not_shrunk_by_pre_spawn_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    db, tid = _task(
        repo, TaskBrief(goal="Inspect module", access="write", write_scope=["app.py"], timeout_s=240),
    )
    _stub_pack(monkeypatch)
    offset = [0.0]
    real_monotonic = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + offset[0])
    seen: list[float] = []

    class _SpyWatchdog(runner.ActivityWatchdog):
        def __init__(self, **kwargs: Any) -> None:
            seen.append(float(kwargs["total_timeout_s"]))
            super().__init__(**kwargs)

    real_prepare = runner.prepare_isolated_workspace

    def delayed_prepare(*args: Any, **kwargs: Any) -> Any:
        offset[0] += 120.0
        return real_prepare(*args, **kwargs)

    monkeypatch.setattr(runner, "prepare_isolated_workspace", delayed_prepare)
    monkeypatch.setattr(runner, "ActivityWatchdog", _SpyWatchdog)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker(_codex_lines()))

    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    assert seen == [240.0], "watchdog must receive the full brief budget, not budget minus pre-spawn time"


def test_multi_round_watchdog_budget_is_anchored_at_first_execution_round(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    brief = TaskBrief(goal="Resume inspection", timeout_s=240)
    _db, tid = _task(repo, brief, capabilities=["code_read", "code_write", "resume"])
    offset = [0.0]
    real_monotonic = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + offset[0])
    seen: list[float] = []

    class _SpyWatchdog(runner.ActivityWatchdog):
        def __init__(self, **kwargs: Any) -> None:
            seen.append(float(kwargs["total_timeout_s"]))
            super().__init__(**kwargs)
            self.verdict = "dead_tool_hang"

        def check(self) -> tuple[bool, str]:
            return False, ""

    def fake_reader(io_state: runner._RoundIOState) -> None:
        # Simulate one long turn per round; the second round is an auto-resume.
        offset[0] += 50.0
        now = time.monotonic()
        io_state.first_event_ts = io_state.first_protocol_ts = io_state.first_content_ts = now
        io_state.session_id = "sid-resume"
        io_state.tool_use_count = 1
        io_state.events.append(NormalizedEvent(kind="final", text=REPORT))

    monkeypatch.setattr(runner, "ActivityWatchdog", _SpyWatchdog)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker())
    monkeypatch.setattr(runner, "_run_stdout_reader", fake_reader)
    result = runner.execute_task(tid, paths=resolve_paths())
    assert result.state.value == "succeeded", result.observed.failure_detail
    assert len(seen) == 2, "the dead-tool hang must trigger exactly one auto-resume round"
    assert seen[0] == 240.0, "round 0 must start with the full brief budget"
    assert 180.0 < seen[1] < 240.0, "round 1 must spend from the shared execution budget"


def test_baseline_filters_modes_and_reports_baseline_seconds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path, baseline_required=True)
    must = _ac("must", "must_pass")
    red_to_green = _ac("r2g", "red_to_green")
    brief = TaskBrief(
        goal="Change app", access="write", write_scope=["app.py"],
        acceptance_criteria=[must, red_to_green], timeout_s=300,
    )
    captured: dict[str, Any] = {}
    offset = [0.0]
    real_monotonic = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + offset[0])

    def fake_baseline(**kwargs: Any) -> dict[str, Any]:
        captured.update(kwargs)
        offset[0] += 2.0
        return {}

    monkeypatch.setattr(runner, "ensure_baseline", fake_baseline)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker(_codex_lines()))
    _stub_pack(monkeypatch)
    _stub_verify(monkeypatch)
    db, tid = _task(repo, brief)

    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    assert [c.id for c in captured["checks"]] == ["r2g"]
    assert [c.id for c in captured["cache_only_checks"]] == ["must"]
    phase = result.observed.phase_timings
    assert phase["baseline_s"] == pytest.approx(2.0, abs=0.1)
    active = sum(
        phase[key]
        for key in ("prepare_s", "worktree_s", "hydrate_s", "baseline_s", "agent_exec_s", "checks_s", "integration_s")
    )
    assert math.isclose(phase["dead_air_s"], max(0.0, phase["total_s"] - active), abs_tol=1e-6)


def test_bare_read_only_inspection_skips_context_pack(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    db, tid = _task(repo, TaskBrief(goal="Inspect module"))
    calls = _stub_pack(monkeypatch)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker(_codex_lines()))

    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    assert calls == [], "a bare read-only inspection has nothing to pack"


def test_verify_review_review_paths_never_skip_the_context_pack(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    brief = TaskBrief(
        goal="Review app", access="read_only", role="verify_review", review_paths=["app.py"],
    )
    _db, tid = _task(repo, brief)
    calls = _stub_pack(monkeypatch)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker(_codex_lines()))

    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    assert calls and calls[0]["brief"].files == ["app.py"]  # review_paths populate `pack_brief.files`


def test_clean_git_worktree_context_pack_assumes_clean(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _git_repo(tmp_path)
    _db, tid = _task(
        repo, TaskBrief(goal="Change app", access="write", write_scope=["app.py"], timeout_s=300),
    )
    calls: list[dict[str, Any]] = []
    real_pack = context_pack.build_context_pack

    def spy_pack(**kwargs: Any) -> Any:
        calls.append(kwargs)
        return real_pack(**kwargs)

    def boom(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("assume_clean must skip the git status probe")

    monkeypatch.setattr(runner, "build_context_pack", spy_pack)
    monkeypatch.setattr(context_pack, "_git_dirty_paths", boom)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker(_codex_lines()))

    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    assert calls and calls[0]["assume_clean"] is True


def test_prespawn_baseline_disables_assume_clean(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _git_repo(tmp_path, baseline_required=True)
    brief = TaskBrief(
        goal="Guard regression", access="write", write_scope=["app.py"], timeout_s=300,
        acceptance_criteria=[_ac("reg", "no_regression")],
    )
    _db, tid = _task(repo, brief)
    calls = _stub_pack(monkeypatch)
    monkeypatch.setattr(runner, "ensure_baseline", lambda **kw: {})
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker(_codex_lines()))
    _stub_verify(monkeypatch)

    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    assert calls and calls[0]["assume_clean"] is False  # a pre-spawn run may have touched the tree


def test_carry_diff_disables_assume_clean(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _git_repo(tmp_path)
    brief = TaskBrief(
        goal="Carry edits", access="write", write_scope=["app.py"], timeout_s=300,
        handoff_mode="carry_diff", carry_patch_path=str(tmp_path / "missing.patch"),
    )
    _db, tid = _task(repo, brief)
    calls = _stub_pack(monkeypatch)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker(_codex_lines()))

    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    assert calls and calls[0]["assume_clean"] is False


def test_custom_hydration_commands_disable_assume_clean(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _git_repo(tmp_path)
    (repo / ".oh-bros.yaml").write_text(
        json.dumps({"hydration": {"mode": "custom", "custom_commands": ["echo hydrated"]}}),
        encoding="utf-8",
    )
    _db, tid = _task(
        repo, TaskBrief(goal="Change app", access="write", write_scope=["app.py"], timeout_s=300),
    )
    calls = _stub_pack(monkeypatch)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker(_codex_lines()))

    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    assert calls and calls[0]["assume_clean"] is False

    calls.clear()
    monkeypatch.setattr(
        runner, "hydrate_workspace",
        lambda **kw: runner.HydrationResult(ok=True, steps_run=["uv_sync:warm_hit", "node:npm_ci"]),
    )
    _db2, tid2 = _task(
        repo, TaskBrief(goal="npm mutate", access="write", write_scope=["package.json"], timeout_s=300),
    )
    result = runner.execute_task(tid2, paths=resolve_paths())
    assert result.state.value == "succeeded", result.observed.failure_detail
    assert calls and calls[0]["assume_clean"] is False  # `npm ci` mutated the pristine checkout


def test_spawned_editable_probe_disables_assume_clean(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _git_repo(tmp_path)
    _db, tid = _task(
        repo, TaskBrief(goal="Change app", access="write", write_scope=["app.py"], timeout_s=300),
    )
    calls = _stub_pack(monkeypatch)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker(_codex_lines()))
    probes = iter((True, False))  # cold-ish probe first, warm trust-cache hit second

    def hydrate(**kw: Any) -> Any:
        return runner.HydrationResult(
            ok=True, steps_run=["uv_sync:warm_hit", "python:editable_root_verified"],
            editable_probe_ran=next(probes),
        )

    monkeypatch.setattr(runner, "hydrate_workspace", hydrate)
    result = runner.execute_task(tid, paths=resolve_paths())
    assert result.state.value == "succeeded", result.observed.failure_detail
    assert calls and calls[0]["assume_clean"] is False  # a spawned probe may have touched the tree

    calls.clear()
    _db2, tid2 = _task(
        repo, TaskBrief(goal="Change app again", access="write", write_scope=["other.py"], timeout_s=300),
    )
    result = runner.execute_task(tid2, paths=resolve_paths())
    assert result.state.value == "succeeded", result.observed.failure_detail
    assert calls and calls[0]["assume_clean"] is True  # warm trust-cache hit spawned nothing


def test_spawn_s_is_clamped_to_earlier_content_event(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    _db, tid = _task(repo, TaskBrief(goal="Inspect module"))
    offset = [0.0]
    real_monotonic = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + offset[0])
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker())

    def fake_reader(io_state: runner._RoundIOState) -> None:
        offset[0] += 8.0
        now = time.monotonic()
        io_state.first_event_ts = io_state.first_content_ts = now - 7.0  # content at ~1s
        io_state.first_protocol_ts = now  # late `other` protocol frame at ~8s
        io_state.events.append(NormalizedEvent(kind="final", text=REPORT))

    monkeypatch.setattr(runner, "_run_stdout_reader", fake_reader)
    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    phase = result.observed.phase_timings
    assert phase["ttft_s"] == pytest.approx(1.0, abs=0.1)
    assert phase["spawn_s"] == pytest.approx(1.0, abs=0.1)
    assert phase["spawn_s"] <= phase["ttft_s"]


def test_cli_exit_ts_captured_before_slow_reader_join_detects_buffered_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    _db, tid = _task(repo, TaskBrief(goal="Inspect module"))
    offset = [0.0]
    real_monotonic = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + offset[0])
    exit_event = threading.Event()

    class _BufferedWorker(_Worker):
        def poll(self) -> int | None:
            return 0 if exit_event.is_set() else None

    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _BufferedWorker())

    def fake_reader(io_state: runner._RoundIOState) -> None:
        exit_event.wait(10.0)
        offset[0] += 5.5  # the whole turn elapsed before the buffered pipe delivered content
        now = time.monotonic()
        io_state.first_event_ts = io_state.first_content_ts = now
        io_state.events.append(NormalizedEvent(kind="final", text=REPORT))
        time.sleep(1.3)  # teardown latency AFTER content arrived (must not skew cli_exit_ts)

    monkeypatch.setattr(runner, "_run_stdout_reader", fake_reader)

    def end_turn() -> None:
        time.sleep(0.3)
        exit_event.set()

    threading.Thread(target=end_turn, daemon=True).start()
    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    phase = result.observed.phase_timings
    assert phase["output_buffered"] is True
    assert phase["spawn_s"] == 0.0


def test_buffered_session_started_flushed_at_exit_keeps_spawn_s_zero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    _db, tid = _task(repo, TaskBrief(goal="Inspect module"))
    offset = [0.0]
    real_monotonic = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + offset[0])
    exit_event = threading.Event()

    class _BufferedWorker(_Worker):
        def poll(self) -> int | None:
            return 0 if exit_event.is_set() else None

    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _BufferedWorker())

    def fake_reader(io_state: runner._RoundIOState) -> None:
        exit_event.wait(10.0)
        offset[0] += 6.0  # the whole buffered turn elapsed before any frame arrived
        now = time.monotonic()
        io_state.first_protocol_ts = io_state.first_event_ts = io_state.first_content_ts = now
        io_state.events.append(NormalizedEvent(kind="session_started", text=""))
        io_state.events.append(NormalizedEvent(kind="final", text=REPORT))

    monkeypatch.setattr(runner, "_run_stdout_reader", fake_reader)

    threading.Thread(target=lambda: (time.sleep(0.3), exit_event.set()), daemon=True).start()
    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    phase = result.observed.phase_timings
    assert phase["output_buffered"] is True
    assert phase["spawn_s"] == 0.0  # a session_started flushed at exit is turn time, not spawn latency


def test_kimi_acp_round_never_reports_llm_ttft_as_process_spawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    _db, tid = _task(repo, TaskBrief(goal="Inspect module"), agent_id="kimi-code")
    offset = [0.0]
    real_monotonic = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + offset[0])

    def fake_acp(**kwargs: Any) -> runner.ACPTurnResult:
        offset[0] += 7.0
        return runner.ACPTurnResult(
            final_text=REPORT, first_event_ts=time.monotonic(), exit_code=0, stop_reason="end_turn",
        )

    monkeypatch.setattr(runner, "run_acp_turn", fake_acp)
    monkeypatch.setattr(
        runner, "spawn_managed_process",
        lambda *a, **kw: pytest.fail("a successful ACP round must not spawn a CLI child"),
    )

    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    phase = result.observed.phase_timings
    assert phase["spawn_s"] == 0.0  # ACP `first_event_ts` is LLM TTFT, never process startup
    assert phase["ttft_s"] == pytest.approx(7.0, abs=0.3)
    assert phase["agent_transport"] == "kimi-acp"


def test_verify_runs_serially_and_checks_s_uses_wall_clock_span(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    brief = TaskBrief(
        goal="Change app", access="write", write_scope=["app.py"],
        acceptance_criteria=[_ac("unit")], timeout_s=300,
    )
    db, tid = _task(repo, brief)
    _stub_pack(monkeypatch)
    captured = _stub_verify(monkeypatch, delay_s=2.0, reported_s=9.0)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker(_codex_lines()))

    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    assert "max_parallel_checks" not in captured  # verifier's safe serial default (1)
    phase = result.observed.phase_timings
    assert phase["checks_s"] == pytest.approx(2.0, abs=0.2)
    assert phase["checks_s"] < sum(c.duration_s for c in result.observed.checks)


def test_runner_passes_reused_worktree_flag_to_hydrate_workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import sqlite3

    repo = _git_repo(tmp_path)
    brief = TaskBrief(goal="Edit app", access="write", write_scope=["app.py"], timeout_s=300)
    db, tid = _task(repo, brief)
    _stub_pack(monkeypatch)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker(_codex_lines()))
    seen: list[bool] = []
    monkeypatch.setattr(runner, "hydrate_workspace", lambda *, reused_worktree=False, **kw: (seen.append(reused_worktree), runner.HydrationResult(ok=True))[1])
    assert runner.execute_task(tid, paths=resolve_paths()).state.value == "succeeded" and seen == [False]
    with sqlite3.connect(str(db.db_path)) as conn:
        conn.execute("UPDATE tasks SET state = 'prepared', brief_json = ? WHERE task_id = ?", (brief.model_copy(update={"session_mode": "resume"}).model_dump_json(), tid))
    assert runner.execute_task(tid, paths=resolve_paths()).state.value == "succeeded" and seen == [False, True]


def test_kimi_acp_dispatch_exception_records_acp_transport(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo = _repo(tmp_path)
    db, tid = _task(repo, TaskBrief(goal="Inspect module"), agent_id="kimi-code")

    def exploding_acp(*, dispatched_state: dict[str, bool], **kwargs: Any) -> runner.ACPTurnResult:
        dispatched_state["dispatched"] = True
        raise RuntimeError("acp stream broke mid-turn")

    monkeypatch.setattr(runner, "run_acp_turn", exploding_acp)
    monkeypatch.setattr(
        runner, "spawn_managed_process",
        lambda *a, **kw: pytest.fail("post-dispatch ACP crash must not fall back to CLI"),
    )
    with pytest.raises(RuntimeError, match="acp stream broke mid-turn"):
        runner.execute_task(tid, paths=resolve_paths())
    row = db.get_task(tid)
    assert row is not None and row["result_json"]
    assert json.loads(row["result_json"])["observed"]["phase_timings"]["agent_transport"] == "kimi-acp"


def test_post_prep_budget_checks_anchor_on_exec_budget_start(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo, offset, sc_elapsed, hang, ro_rounds, v_calls = _repo(tmp_path), [0.0], [], [True], [0], [0]
    real_mono, real_prep, real_sc = time.monotonic, runner.prepare_isolated_workspace, runner._selfcheck_join_timeout_s
    monkeypatch.setattr(time, "monotonic", lambda: real_mono() + offset[0])
    monkeypatch.setattr(runner, "prepare_isolated_workspace", lambda *a, **kw: (offset.__setitem__(0, offset[0] + 260.0), real_prep(*a, **kw))[1])
    monkeypatch.setattr(runner, "_selfcheck_join_timeout_s", lambda lim, el: (sc_elapsed.append(el), real_sc(lim, el))[1])
    class _SpyWD(runner.ActivityWatchdog):
        def __init__(self, **kw: Any) -> None:
            super().__init__(**kw)
            self.verdict = "dead_tool_hang" if hang[0] else None
        def check(self) -> tuple[bool, str]:
            return False, ""
    def fake_reader(io_state: runner._RoundIOState) -> None:
        ro_rounds[0] += 1
        io_state.session_id, io_state.tool_use_count = "sid-1", 1
        io_state.events.append(NormalizedEvent(kind="final", text=REPORT))
    monkeypatch.setattr(runner, "ActivityWatchdog", _SpyWD)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker())
    monkeypatch.setattr(runner, "_run_stdout_reader", fake_reader)
    _, ro_tid = _task(repo, TaskBrief(goal="Inspect", timeout_s=240), capabilities=["code_read", "code_write", "resume"])
    assert runner.execute_task(ro_tid, paths=resolve_paths()).state.value == "succeeded" and ro_rounds[0] == 2
    hang[0] = False
    _stub_pack(monkeypatch)
    def fake_verify(**kw: Any) -> SimpleNamespace:
        v_calls[0] += 1
        ok = v_calls[0] >= 2
        checks = [VerificationCheckResult(id=str(c.id), cmd=str(c.check or ""), exit_code=0 if ok else 1, passed=ok, mode=c.mode or "", excerpt="" if ok else "1 failed") for c in kw["checks"]]
        return SimpleNamespace(checks=checks, all_passed=ok, test_tampering_detected=False, tampered_files=[], preexisting_failures=[], newly_failed_cases=[], overlay_errors=[], hidden_added_files=[], unrestored_artifacts=[], parallel_workers=1)
    monkeypatch.setattr(runner, "verify_with_frozen_overlay", fake_verify)
    _, w_tid = _task(repo, TaskBrief(goal="Fix", access="write", write_scope=["app.py"], acceptance_criteria=[_ac("unit")], timeout_s=240, max_inner_heal=1), capabilities=["code_read", "code_write", "resume"])
    w_res = runner.execute_task(w_tid, paths=resolve_paths())
    assert w_res.state.value == "succeeded" and w_res.observed.inner_heal_rounds == 1 and sc_elapsed and all(el < 30.0 for el in sc_elapsed)


def test_kimi_pre_dispatch_acp_exception_with_lease_lost_records_empty_transport(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db, tid = _task(_repo(tmp_path), TaskBrief(goal="Inspect module"), agent_id="kimi-code")
    def pre_dispatch_fail(*, lease_lost: threading.Event, **kwargs: Any) -> runner.ACPTurnResult:
        lease_lost.set()
        raise RuntimeError("pre-dispatch acp fail")
    monkeypatch.setattr(runner, "run_acp_turn", pre_dispatch_fail)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: pytest.fail("must not fall back to CLI"))
    with pytest.raises(RuntimeError, match="pre-dispatch acp fail"):
        runner.execute_task(tid, paths=resolve_paths())
    row = db.get_task(tid)
    assert row is not None and row["result_json"] and json.loads(row["result_json"])["observed"]["phase_timings"]["agent_transport"] == ""


def test_inner_heal_channel_wait_caps_to_remaining_budget_and_skips_spawn_on_expiry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo, offset, spawns, wait_timeouts, slots, released = _repo(tmp_path), [0.0], [0], [], [], []
    real_mono, real_wait, real_release = time.monotonic, runner._wait_for_channel_lease, Ledger.release_lease
    monkeypatch.setattr(time, "monotonic", lambda: real_mono() + offset[0])
    _stub_pack(monkeypatch)
    def spy_wait(*args: Any, **kwargs: Any) -> tuple[str | None, float]:
        wait_timeouts.append(float(kwargs["timeout_s"]))
        slot, waited = real_wait(*args, **kwargs)
        if len(wait_timeouts) == 2:
            offset[0] += 10.0  # exhaust the remaining ~5s budget during round-2 channel wait
        slots.append(slot)
        return slot, waited
    def fake_reader(io_state: runner._RoundIOState) -> None:
        offset[0] += 95.0
        io_state.session_id = "sid-1"
        io_state.events.append(NormalizedEvent(kind="final", text=REPORT))
    def fail_verify(**kw: Any) -> SimpleNamespace:
        checks = [VerificationCheckResult(id=str(c.id), cmd=str(c.check or ""), exit_code=1, passed=False, mode=c.mode or "", excerpt="1 failed") for c in kw["checks"]]
        return SimpleNamespace(checks=checks, all_passed=False, test_tampering_detected=False, tampered_files=[], preexisting_failures=[], newly_failed_cases=[], overlay_errors=[], hidden_added_files=[], unrestored_artifacts=[], parallel_workers=1)
    monkeypatch.setattr(runner, "_wait_for_channel_lease", spy_wait)
    monkeypatch.setattr(Ledger, "release_lease", lambda self, sid: (released.append(sid), real_release(self, sid))[1])
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: (spawns.__setitem__(0, spawns[0] + 1), _Worker())[1])
    monkeypatch.setattr(runner, "_run_stdout_reader", fake_reader)
    monkeypatch.setattr(runner, "verify_with_frozen_overlay", fail_verify)
    brief = TaskBrief(goal="Fix", access="write", write_scope=["app.py"], acceptance_criteria=[_ac("unit")], timeout_s=100, max_inner_heal=1)
    _db, tid = _task(repo, brief, capabilities=["code_read", "code_write", "resume"])
    result = runner.execute_task(tid, paths=resolve_paths())
    assert len(wait_timeouts) == 2 and 0.0 < wait_timeouts[1] <= 6.0 and spawns[0] == 1
    assert slots[1] is not None and slots[1] in released and result.observed.failure_kind.value == "timeout"


def test_kimi_acp_fallback_with_lease_lost_skips_cli_and_records_empty_transport(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _db, tid = _task(_repo(tmp_path), TaskBrief(goal="Inspect module"), agent_id="kimi-code")
    def fallback_acp(*, lease_lost: threading.Event, **kwargs: Any) -> runner.ACPTurnResult:
        lease_lost.set()
        return runner.ACPTurnResult(fallback_to_cli=True, fallback_reason="pre-turn failure")
    monkeypatch.setattr(runner, "run_acp_turn", fallback_acp)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: pytest.fail("must not start CLI"))
    result = runner.execute_task(tid, paths=resolve_paths())
    assert result.observed.failure_kind.value == "cancelled" and result.observed.phase_timings["agent_transport"] == ""


@pytest.mark.parametrize(("dispatched", "expected"), [(False, ""), (True, "kimi-acp")])
def test_acp_dispatch_telemetry_requires_crossing_prompt_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, dispatched: bool, expected: str,
) -> None:
    repo = _repo(tmp_path)
    _db, tid = _task(repo, TaskBrief(goal="Inspect module"), agent_id="kimi-code")

    def pre_prompt_acp(*, dispatched_state: dict[str, bool], **kwargs: Any) -> runner.ACPTurnResult:
        dispatched_state["dispatched"] = dispatched
        return runner.ACPTurnResult(final_text=REPORT, timed_out_reason="timeout", exit_code=137)

    monkeypatch.setattr(runner, "run_acp_turn", pre_prompt_acp)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: pytest.fail("must not start CLI"))

    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.observed.phase_timings["agent_transport"] == expected


def test_runner_forwards_hydration_reparse_target_identities_to_workspace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    _db, tid = _task(repo, TaskBrief(goal="Edit app", access="write", write_scope=["app.py"]))
    identity = {"node_modules": {"volume": 1, "file_id": 2}}
    monkeypatch.setattr(
        runner, "hydrate_workspace",
        lambda **kw: runner.HydrationResult(allowed_reparse_target_identities=identity),
    )
    prepared: list[Any] = []
    real_prepare = runner.prepare_isolated_workspace

    def prepare_with_identity_field(*args: Any, **kwargs: Any) -> Any:
        ws = real_prepare(*args, **kwargs)
        ws.allowed_reparse_target_identities = {}  # peer Slice A adds this field to PreparedWorkspace
        prepared.append(ws)
        return ws

    monkeypatch.setattr(runner, "prepare_isolated_workspace", prepare_with_identity_field)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker(_codex_lines()))

    result = runner.execute_task(tid, paths=resolve_paths())

    assert result.state.value == "succeeded", result.observed.failure_detail
    assert prepared and prepared[0].allowed_reparse_target_identities == identity


def test_bounded_non_git_observation_enforces_reparse_target_identities(tmp_path: Path) -> None:
    work, outside = tmp_path / "work", tmp_path / "outside"
    (work / "src").mkdir(parents=True)
    (work / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    outside.mkdir()
    link = work / "node_modules"
    if os.name == "nt":
        import _winapi

        _winapi.CreateJunction(str(outside), str(link))
    else:
        link.symlink_to(outside, target_is_directory=True)
    target = os.readlink(link)
    identity = isolation._capture_link_target_identity(link)
    assert identity is not None and identity["target_realpath"] == isolation._norm_link_target(target)
    ws = PreparedWorkspace(
        mode="dir_snapshot", work_dir=work, project_root=work,
        allowed_reparse={"node_modules"},
        allowed_reparse_targets={"node_modules": target},
        # Same recorded target path string, but a stale inode: observation must flag it.
        allowed_reparse_target_identities={
            "node_modules": {**identity, "target_ino": identity["target_ino"] + 1},
        },
    )

    obs = runner._observe_bounded_non_git_workspace(
        ws, read_only=True, write_scope=[], exclude_patterns=(), max_files=None, max_bytes=None,
        preflight_dest_parent=tmp_path / "staging",
    )

    assert obs.reparse_violations == ["node_modules"]


@pytest.mark.parametrize(("build_delay_s", "expect_spawn"), [(4.0, True), (6.0, False)])
def test_cli_watchdog_recomputes_budget_after_slow_build_invocation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, build_delay_s: float, expect_spawn: bool) -> None:
    from oh_bros.adapters.codex import CodexAdapter
    _stub_pack(monkeypatch)
    offset, rounds, build_calls, spawns = [0.0], [0], [0], [0]
    seen: list[float] = []
    real_monotonic = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + offset[0])
    class _SpyWatchdog(runner.ActivityWatchdog):
        def __init__(self, **kwargs: Any) -> None:
            seen.append(float(kwargs["total_timeout_s"]))
            super().__init__(**kwargs)

        def check(self) -> tuple[bool, str]:
            return False, ""

    real_build = CodexAdapter.build_invocation

    def slow_build(self: CodexAdapter, **kwargs: Any) -> Any:
        build_calls[0] += 1
        if build_calls[0] == 2:
            offset[0] += build_delay_s
        kwargs.pop("resume_access", None)
        return real_build(self, **kwargs)

    def fake_reader(io_state: runner._RoundIOState) -> None:
        if rounds[0] == 0:
            offset[0] += 235.0  # leave ~5s of the shared 240s execution budget for the retry
        rounds[0] += 1
        io_state.session_id, io_state.tool_use_count = "sid-1", 1
        io_state.events.append(NormalizedEvent(kind="final", text=REPORT))

    def fail_verify(**kw: Any) -> SimpleNamespace:
        checks = [VerificationCheckResult(id=str(c.id), cmd=str(c.check or ""), exit_code=1, passed=False, mode=c.mode or "", excerpt="1 failed") for c in kw["checks"]]
        return SimpleNamespace(checks=checks, all_passed=False, test_tampering_detected=False, tampered_files=[], preexisting_failures=[], newly_failed_cases=[], overlay_errors=[], hidden_added_files=[], unrestored_artifacts=[], parallel_workers=1)

    monkeypatch.setattr(CodexAdapter, "build_invocation", slow_build)
    monkeypatch.setattr(runner, "ActivityWatchdog", _SpyWatchdog)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: (spawns.__setitem__(0, spawns[0] + 1), _Worker())[1])
    monkeypatch.setattr(runner, "_run_stdout_reader", fake_reader)
    monkeypatch.setattr(runner, "verify_with_frozen_overlay", fail_verify)
    brief = TaskBrief(
        goal="Fix", access="write", write_scope=["app.py"], acceptance_criteria=[_ac("unit")],
        timeout_s=240, max_inner_heal=1,
    )
    _db, tid = _task(_repo(tmp_path), brief, capabilities=["code_read", "code_write", "resume"])

    result = runner.execute_task(tid, paths=resolve_paths())

    if expect_spawn:
        assert len(seen) == 2 and seen[1] <= 1.5, "retry watchdog must use the post-build remainder, not stale budget"
        assert spawns[0] == 2
    else:
        assert len(seen) == 1 and spawns[0] == 1, "expired post-build budget must skip spawn_managed_process"
        assert result.observed.failure_kind is FailureKind.TIMEOUT


def test_kimi_fallback_child_spawn_counts_as_cli_transport_after_lease_lost(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo(tmp_path)
    _stub_pack(monkeypatch)
    brief = TaskBrief(
        goal="Inspect module", access="write", write_scope=["app.py"], timeout_s=240,
        session_mode="resume", resume_session_id="sid-1",
    )
    _db, tid = _task(repo, brief, agent_id="kimi-code", capabilities=["code_read", "code_write", "resume"])
    lease_events: list[threading.Event] = []

    def fallback_acp(*, lease_lost: threading.Event, **kwargs: Any) -> runner.ACPTurnResult:
        lease_events.append(lease_lost)
        return runner.ACPTurnResult(fallback_to_cli=True, fallback_reason="pre-turn failure")

    class _LiveWorker(_Worker):
        def __init__(self) -> None:
            super().__init__()
            self.popen.returncode = None

        def poll(self) -> int | None:
            return self.popen.returncode

        def terminate_tree(self) -> None:
            self.popen.returncode = 137

    worker = _LiveWorker()

    def fake_spawn(*args: Any, **kwargs: Any) -> _LiveWorker:
        lease_events[0].set()  # lease is lost inside the spawn call, after the child exists
        return worker

    monkeypatch.setattr(runner, "run_acp_turn", fallback_acp)
    monkeypatch.setattr(runner, "spawn_managed_process", fake_spawn)

    result = runner.execute_task(tid, paths=resolve_paths())

    assert worker.popen.returncode == 137
    assert result.observed.failure_kind is FailureKind.CANCELLED
    assert result.observed.phase_timings["session_resume_hit"] is False
    assert result.observed.phase_timings["agent_transport"] == "kimi-cli"

