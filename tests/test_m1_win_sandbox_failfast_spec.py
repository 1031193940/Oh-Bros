"""M1 Slice C: Windows sandbox streaming fail-fast, self-heal guard, fallback, hang cutoff, doctor label."""

from __future__ import annotations

import io
import json
import sys
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from oh_bros import cli, mcp_server, runner
from oh_bros.adapters.base import NormalizedEvent
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.contracts import (
    AccessMode,
    AcceptanceCriterion,
    AgentRecord,
    BreakerState,
    FailureKind,
    TaskBrief,
    TaskState,
)
from oh_bros.execution import watchdog as watchdog_module
from oh_bros.execution.liveness import ProcessLivenessSample
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED
from oh_bros.execution.watchdog import ActivityWatchdog
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.quality.verifier import detect_test_tampering
from oh_bros.routing.circuit_breaker import (
    CircuitBreakerManager,
    liveness_breaker_key,
    mode_breaker_key,
)
from oh_bros.storage.sqlite_ledger import Ledger

_SPAWN_FAILURE = "CreateProcessAsUserW failed: 5 (Access is denied.)"


def _codex_events(shells: list[tuple[str, int]]) -> bytes:
    lines: list[str] = []
    for index, (output, exit_code) in enumerate(shells):
        call_id = f"call-{index}"
        lines.append(json.dumps({"type": "item.started", "item": {"type": "command_execution", "id": call_id}}))
        lines.append(json.dumps({"type": "item.completed", "item": {
            "type": "command_execution", "id": call_id, "aggregated_output": output, "exit_code": exit_code}}))
    return ("\n".join(lines) + "\n").encode("utf-8")


class _ExitedWorker:
    def __init__(self, stdout: bytes, stderr: bytes = b"") -> None:
        self.popen = SimpleNamespace(stdout=io.BytesIO(stdout), stderr=io.BytesIO(stderr), returncode=0)

    def poll(self) -> int | None:
        return self.popen.returncode

    def terminate_tree(self) -> None:
        self.popen.returncode = 137

    def close(self) -> None:
        pass


class _BlockingWorker(_ExitedWorker):
    """Root stays alive until `terminate_tree()` (lets the streaming monitor observe counters)."""

    def __init__(self, stdout: bytes, stderr: bytes = b"") -> None:
        super().__init__(stdout, stderr)
        self.popen.returncode = None
        self._killed = threading.Event()

    def poll(self) -> int | None:
        self._killed.wait(0.05)
        return self.popen.returncode

    def terminate_tree(self) -> None:
        self.popen.returncode = 137
        self._killed.set()


class _GatedStdout:
    """Serve `early` bytes at once, then block until `release()` before serving `late` bytes.

    Mimics a stdout pipe whose tail is still buffered in the OS when the runner kills the tree: the
    reader thread only delivers those `late` frames during the post-exit join.
    """

    def __init__(self, early: bytes, late: bytes) -> None:
        self._early = early
        self._late = late
        self._released = threading.Event()

    def release(self) -> None:
        self._released.set()

    def read1(self, size: int) -> bytes:
        if self._early:
            out, self._early = self._early[:size], self._early[size:]
            return out
        if self._late:
            self._released.wait()
            out, self._late = self._late[:size], self._late[size:]
            return out
        return b""


class _GatedWorker(_BlockingWorker):
    """`_BlockingWorker` whose buffered stdout tail is released only by `terminate_tree()`."""

    def __init__(self, early: bytes, late: bytes) -> None:
        super().__init__(early)
        self._gated = _GatedStdout(early, late)
        self.popen = SimpleNamespace(stdout=self._gated, stderr=io.BytesIO(), returncode=None)

    def terminate_tree(self) -> None:
        super().terminate_tree()
        self._gated.release()


class _WatchdogDouble:
    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []
        self.stderr: list[str] = []
        self.stdout_chunks = 0
        self.sandbox_errors = 0

    def mark_event(self, **kwargs: Any) -> None:
        self.events.append(kwargs)

    def mark_stdout_activity(self) -> None:
        self.stdout_chunks += 1

    def mark_stderr(self, text: str) -> None:
        self.stderr.append(text)

    def record_sandbox_error(self) -> None:
        self.sandbox_errors += 1


def _io_state(
    tmp_path: Path, *, stdout: bytes = b"", stderr: bytes = b"", watchdog: _WatchdogDouble | None = None,
) -> tuple[runner._RoundIOState, _WatchdogDouble]:
    wd = watchdog or _WatchdogDouble()
    state = runner._RoundIOState(
        mp=SimpleNamespace(popen=SimpleNamespace(stdout=io.BytesIO(stdout), stderr=io.BytesIO(stderr))),
        adapter=CodexAdapter(),
        watchdog=wd,
        tracker=SimpleNamespace(record_event=lambda *args, **kwargs: None),
        events_file=tmp_path / "events.jsonl",
        stderr_file=tmp_path / "stderr.log",
        append_logs=False,
        sandbox_mode=SANDBOX_NATIVE,
    )
    return state, wd


def _agent(agent_id: str = "codex") -> AgentRecord:
    return AgentRecord(
        agent_id=agent_id, adapter=agent_id, display_name=agent_id, vendor="openai",
        family="openai", selected_binary=sys.executable, version="1.2.3",
        capabilities=["code_read", "code_write"], default_model="default",
    )


def _paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> OhBrosPaths:
    for variable, directory in {
        "OH_BROS_DATA_DIR": "data", "OH_BROS_CACHE_DIR": "cache",
        "OH_BROS_WORKTREE_ROOT": "worktrees", "OH_BROS_CONFIG_DIR": "config",
    }.items():
        monkeypatch.setenv(variable, str(tmp_path / directory))
    monkeypatch.delenv("OH_BROS_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    return paths


def _prepare_runner_task(
    paths: OhBrosPaths, project: Path, monkeypatch: pytest.MonkeyPatch, *,
    brief: TaskBrief | None = None, agent: AgentRecord | None = None,
    config_extra: dict[str, Any] | None = None, run_id: str = "m1-fastfail",
) -> tuple[AgentRecord, Ledger, str]:
    project.mkdir(parents=True, exist_ok=True)
    config = {"version": 1, "hydration": {"mode": "none"}}
    config.update(config_extra or {})
    save_yaml_file(project / ".oh-bros.yaml", config)
    monkeypatch.setattr(runner, "detect_git_repo", lambda *args: (False, None, None))
    agent = agent or _agent()
    ledger = Ledger(paths.db_path)
    ledger.save_agent_record(agent)
    row, created = ledger.prepare_task(
        run_id=run_id, request_id=str(project.name), project_root=str(project),
        brief=brief or TaskBrief(goal="Edit", access=AccessMode.WRITE, write_scope=["result.txt"]),
        agent_id=agent.agent_id, family=agent.family, model=None, effort=None,
    )
    assert created
    return agent, ledger, row["task_id"]


# ── 1. Streaming sandbox detection & fast-fail ────────────────────────────────


def test_streaming_fast_fail_on_three_unrecovered_sandbox_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(runner, "IS_WINDOWS", False)  # isolate fast-fail from the Codex fallback
    paths = _paths(tmp_path, monkeypatch)
    agent, ledger, task_id = _prepare_runner_task(paths, tmp_path / "project", monkeypatch)
    worker = _BlockingWorker(_codex_events([(_SPAWN_FAILURE, 1)] * 3))
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *args, **kwargs: worker)

    result = runner.execute_task(task_id, paths=paths)

    assert worker.popen.returncode == 137, "managed process tree must be terminated immediately"
    assert result.observed.failure_kind == FailureKind.SANDBOX_BROKEN
    assert result.state == TaskState.FAILED
    assert "sandbox_fast_fail" in result.observed.failure_detail
    assert "streaming fail-fast" in result.observed.failure_detail
    key = mode_breaker_key(agent.agent_id, agent.version or "", "write", SANDBOX_NATIVE)
    assert CircuitBreakerManager(ledger).evaluate(key).state == BreakerState.OPEN


def test_stderr_sandbox_errors_never_refresh_watchdog_liveness(
    tmp_path: Path,
) -> None:
    stderr = (
        f"ERROR codex_core::tools::router: {_SPAWN_FAILURE}\n"
        f"ERROR codex_core::tools::router: {_SPAWN_FAILURE}\n"
        f"ERROR codex_core::tools::router: {_SPAWN_FAILURE}\n"
        "benign startup note\n"
    ).encode("utf-8")
    state, wd = _io_state(tmp_path, stderr=stderr)

    runner._run_stderr_reader(state)

    assert state.stderr_sandbox_hits == 3
    assert state.sandbox_error_tag == "windows_sandbox_spawn_error"
    assert wd.sandbox_errors == 3
    # Only the benign line reaches T2; sandbox errors must not look like local work.
    assert wd.stderr == ["benign startup note\n"]


def test_stdout_only_sandbox_error_arms_watchdog_after_event_progress(tmp_path: Path) -> None:
    class _OrderWatchdog(_WatchdogDouble):
        def __init__(self) -> None:
            super().__init__()
            self.calls: list[str] = []

        def mark_event(self, **kwargs: Any) -> None:
            self.calls.append("mark_event")
            super().mark_event(**kwargs)

        def record_sandbox_error(self) -> None:
            self.calls.append("record_sandbox_error")
            super().record_sandbox_error()

    events = _codex_events([(_SPAWN_FAILURE, 1)])
    state, wd = _io_state(tmp_path, stdout=events, watchdog=_OrderWatchdog())

    runner._run_stdout_reader(state)

    assert state.sandbox_error_tag == "windows_sandbox_spawn_error"
    assert wd.sandbox_errors == 1
    assert wd.calls[-2:] == ["mark_event", "record_sandbox_error"]


def test_exit_zero_sandbox_signature_is_not_a_strike_and_never_leaks_call_ids(
    tmp_path: Path,
) -> None:
    """`rg`/`git diff`/`pytest` matching the diagnostic text with exit 0 is a healthy tool call."""
    wd = _watchdog()
    events = _codex_events([("SetNamedSecurityInfoW failed: 5", 0)] * 3)
    state, _ = _io_state(tmp_path, stdout=events, watchdog=wd)

    runner._run_stdout_reader(state)

    assert state.sandbox_abort is False
    assert state.consecutive_sandbox_failures == 0
    assert state.successful_tool_calls == 3
    assert wd.active_call_ids == set(), "a healthy tool_end must still close its call id"
    assert wd.in_tool_call is False
    assert wd._sandbox_error_at is None
    assert wd._sandbox_errors_observed is False


def test_clean_file_read_signature_is_not_a_strike(tmp_path: Path) -> None:
    state, _wd = _io_state(tmp_path)
    state.tool_calls["read-1"] = "read"

    for _ in range(3):
        event = NormalizedEvent(
            kind="tool_end", call_id="read-1", text="CreateProcessAsUserW failed: 5",
        )
        assert runner._observe_tool_health(state, event) is False

    assert state.sandbox_abort is False
    assert state.successful_tool_calls == 3


def test_non_native_sandbox_signature_failure_is_not_a_strike(tmp_path: Path) -> None:
    wd = _watchdog()
    state, _ = _io_state(tmp_path, stdout=_codex_events([(_SPAWN_FAILURE, 1)] * 3), watchdog=wd)
    state.sandbox_mode = SANDBOX_WORKTREE_UNCONFINED

    runner._run_stdout_reader(state)

    assert state.sandbox_abort is False
    assert state.consecutive_sandbox_failures == 0
    assert wd._sandbox_error_at is None
    assert wd._sandbox_errors_observed is False


def test_recovered_empty_success_shell_keeps_self_heal_rc0_green(tmp_path: Path) -> None:
    events = _codex_events([(_SPAWN_FAILURE, 1), ("", 0)])
    state, wd = _io_state(tmp_path, stdout=events, stderr=f"{_SPAWN_FAILURE}\n".encode())

    runner._run_stdout_reader(state)
    runner._run_stderr_reader(state)

    assert state.tool_use_count == 2
    assert state.successful_shell_count == 1
    assert state.unrecovered_sandbox_streak == 0
    assert wd.stderr == []  # mirrored stderr line is suppressed, not treated as progress
    assert runner._unrecovered_native_tool_outputs(
        state.events,
        state.tool_outputs,
        sandbox_mode=SANDBOX_NATIVE,
        exit_code=0,
        event_errors=state.event_errors,
    ) == []


def test_degraded_rc0_without_successful_shell_does_not_clear_mode_breaker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _SpyBreakers(CircuitBreakerManager):
        success_keys: list[str] = []

        def record_success(self, key: str) -> Any:
            type(self).success_keys.append(key)
            return super().record_success(key)

    monkeypatch.setattr(runner, "IS_WINDOWS", False)
    monkeypatch.setattr(runner, "CircuitBreakerManager", _SpyBreakers)
    _SpyBreakers.success_keys = []
    paths = _paths(tmp_path, monkeypatch)
    agent, _ledger, task_id = _prepare_runner_task(paths, tmp_path / "project", monkeypatch)
    message = json.dumps({"type": "item.completed", "item": {
        "type": "agent_message", "text": "done",
    }}).encode("utf-8") + b"\n"
    worker = _ExitedWorker(message, stderr=f"{_SPAWN_FAILURE}\n".encode())
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *args, **kwargs: worker)

    result = runner.execute_task(task_id, paths=paths)

    assert result.observed.failure_kind == FailureKind.NONE
    assert result.state == TaskState.SUCCEEDED
    assert result.observed.tool_degraded is True
    key = mode_breaker_key(agent.agent_id, agent.version or "", "write", SANDBOX_NATIVE)
    assert key not in _SpyBreakers.success_keys


# ── 2. Reachable Codex `unelevated` fallback before the breaker opens ─────────


def test_codex_unelevated_fallback_runs_before_mode_breaker_opens(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(runner, "IS_WINDOWS", True)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.delenv("OH_BROS_CODEX_FORCE_UNELEVATED", raising=False)
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex-home"))
    paths = _paths(tmp_path, monkeypatch)
    agent, ledger, task_id = _prepare_runner_task(paths, tmp_path / "project", monkeypatch)
    workers = [
        _ExitedWorker(_codex_events([(_SPAWN_FAILURE, 1)] * 3)),
        _ExitedWorker(_codex_events([("ok", 0)])),
    ]
    argv_calls: list[list[str]] = []

    def _spawn(argv: Any, **kwargs: Any) -> Any:
        argv_calls.append(list(argv))
        return workers.pop(0)

    monkeypatch.setattr(runner, "spawn_managed_process", _spawn)

    result = runner.execute_task(task_id, paths=paths)

    assert len(argv_calls) == 2, "exactly one bounded in-attempt fallback round"
    assert not any('windows.sandbox="unelevated"' in token for token in argv_calls[0])
    assert 'windows.sandbox="unelevated"' in argv_calls[1]
    assert result.observed.failure_kind == FailureKind.NONE
    assert result.state == TaskState.SUCCEEDED
    key = mode_breaker_key(agent.agent_id, agent.version or "", "write", SANDBOX_NATIVE)
    assert CircuitBreakerManager(ledger).evaluate(key).state == BreakerState.CLOSED


@pytest.mark.parametrize(
    ("config_body", "expect_fallback"),
    [('[windows]\nsandbox = "unelevated"\n', False), ('model = "gpt-5.4"\n', True)],
    ids=["explicit-unelevated", "no-windows-table"],
)
def test_codex_config_controls_unelevated_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, config_body: str, expect_fallback: bool,
) -> None:
    monkeypatch.setattr(runner, "IS_WINDOWS", True)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.delenv("OH_BROS_CODEX_FORCE_UNELEVATED", raising=False)
    codex_home = tmp_path / "codex-home"
    codex_home.mkdir()
    (codex_home / "config.toml").write_text(config_body, encoding="utf-8")
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    paths = _paths(tmp_path, monkeypatch)
    _agent_record, _ledger, task_id = _prepare_runner_task(paths, tmp_path / "project", monkeypatch)
    workers = [_ExitedWorker(_codex_events([(_SPAWN_FAILURE, 1)] * 3))]
    if expect_fallback:
        workers.append(_ExitedWorker(_codex_events([("ok", 0)])))
    argv_calls: list[list[str]] = []

    def _spawn(argv: Any, **kwargs: Any) -> Any:
        argv_calls.append(list(argv))
        return workers.pop(0)

    monkeypatch.setattr(runner, "spawn_managed_process", _spawn)

    result = runner.execute_task(task_id, paths=paths)

    assert len(argv_calls) == (2 if expect_fallback else 1)
    if expect_fallback:
        assert 'windows.sandbox="unelevated"' in argv_calls[1]
        assert result.state == TaskState.SUCCEEDED
    else:
        assert result.observed.failure_kind == FailureKind.SANDBOX_BROKEN


def test_codex_fallback_discards_stale_last_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(runner, "IS_WINDOWS", True)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.delenv("OH_BROS_CODEX_FORCE_UNELEVATED", raising=False)
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex-home"))
    paths = _paths(tmp_path, monkeypatch)
    _agent_record, _ledger, task_id = _prepare_runner_task(paths, tmp_path / "project", monkeypatch)
    workers = [
        _ExitedWorker(_codex_events([(_SPAWN_FAILURE, 1)] * 3)),
        _ExitedWorker(_codex_events([("ok", 0)])),
    ]
    last_message_paths: list[Path] = []

    def _spawn(argv: Any, **kwargs: Any) -> Any:
        output_path = Path(argv[argv.index("-o") + 1])
        if not last_message_paths:
            output_path.parent.mkdir(parents=True, exist_ok=True)
            output_path.write_text("stale message from the broken sandbox attempt", encoding="utf-8")
        last_message_paths.append(output_path)
        return workers.pop(0)

    monkeypatch.setattr(runner, "spawn_managed_process", _spawn)

    result = runner.execute_task(task_id, paths=paths)

    assert len(last_message_paths) == 2
    assert last_message_paths[0] == last_message_paths[1]
    assert not last_message_paths[0].exists()
    assert result.state == TaskState.SUCCEEDED


def test_codex_fallback_revokes_fresh_workspace_eligibility() -> None:
    assert runner._round_is_fresh_unmodified(
        lease_lost=False, inner_heal_rounds=0, auto_resume_count=0,
        codex_unelevated_fallback_used=False,
    ) is True
    assert runner._round_is_fresh_unmodified(
        lease_lost=False, inner_heal_rounds=0, auto_resume_count=0,
        codex_unelevated_fallback_used=True,
    ) is False


# ── 3. Safe `sandbox_hang` cutoff ─────────────────────────────────────────────


def _incomplete_sample(tcp_established: bool | None) -> ProcessLivenessSample:
    return ProcessLivenessSample(
        source="win32_snapshot", reliable=True, counters_complete=False,
        pids_complete=False, tcp_established=tcp_established,
    )


def test_watchdog_does_not_cut_healthy_tcp_reasoning_with_incomplete_counters() -> None:
    wd = ActivityWatchdog(
        total_timeout_s=10_000.0, reasoning_timeout_s=10_000.0,
        dead_reasoning_idle_s=10_000.0, sandbox_hang_s=180.0, suspect_window_s=0.0,
    )
    now = wd.started_at
    wd.last_event_at = wd.last_t2_at = now - 240.0
    wd.record_sample(_incomplete_sample(True))

    assert wd.check() == (False, "")


@pytest.mark.parametrize("tcp_established", [False, None])
def test_watchdog_cuts_silent_sandbox_hang_when_counters_incomplete(
    tcp_established: bool | None,
) -> None:
    wd = ActivityWatchdog(
        total_timeout_s=10_000.0, reasoning_timeout_s=10_000.0,
        dead_reasoning_idle_s=10_000.0, sandbox_hang_s=180.0, suspect_window_s=0.0,
    )
    now = wd.started_at
    wd.last_event_at = wd.last_t2_at = wd._last_progress_at = now - 200.0
    wd.record_sandbox_error()
    wd.last_event_at = wd.last_t2_at = wd._last_progress_at = now - 200.0
    wd.record_sample(_incomplete_sample(tcp_established))

    assert wd.check() == (True, "idle_timeout")
    assert wd.verdict == "sandbox_hang"
    assert wd.attribution == "agent_environment"


def test_benign_stderr_after_sandbox_error_does_not_disarm_cutoff() -> None:
    wd = ActivityWatchdog(
        total_timeout_s=10_000.0, reasoning_timeout_s=10_000.0,
        dead_reasoning_idle_s=10_000.0, sandbox_hang_s=180.0, suspect_window_s=0.0,
    )
    now = wd.started_at
    wd.last_event_at = wd.last_t2_at = wd._last_progress_at = now - 200.0
    wd.record_sandbox_error()
    wd.last_event_at = wd.last_t2_at = wd._last_progress_at = now - 200.0
    wd.record_sample(_incomplete_sample(False))
    progress_before_stderr = wd._last_progress_at
    wd.mark_stderr("benign startup note")

    assert wd._last_progress_at == progress_before_stderr
    assert wd._sandbox_hang_active() is True
    assert wd.check() == (True, "idle_timeout")
    assert wd.verdict == "sandbox_hang"


def test_benign_stderr_and_ambiguous_io_do_not_reset_sandbox_suspect_window() -> None:
    wd = ActivityWatchdog(
        total_timeout_s=10_000.0, reasoning_timeout_s=10_000.0,
        dead_reasoning_idle_s=10_000.0, sandbox_hang_s=180.0, suspect_window_s=30.0,
    )
    now = wd.started_at
    wd.last_event_at = wd.last_t2_at = wd._last_progress_at = now - 200.0
    wd.record_sandbox_error()
    wd.last_event_at = wd.last_t2_at = wd._last_progress_at = now - 200.0
    wd.record_sample(_incomplete_sample(False))

    assert wd.check() == (False, "")
    assert wd.state == "suspect"
    suspect_since = wd.suspect_since
    assert suspect_since is not None

    wd.mark_stderr("benign noise during suspect")
    assert wd.suspect_since == suspect_since
    assert wd.state == "suspect"

    wd.record_sample(ProcessLivenessSample(
        source="win32_snapshot", reliable=True, counters_complete=False,
        pids_complete=False, tcp_established=False, tree_io_bytes=131_072,
    ))
    assert wd.suspect_since == suspect_since
    assert wd.state == "suspect"

    wd.suspect_since = suspect_since - 31.0
    assert wd.check() == (True, "idle_timeout")
    assert wd.verdict == "sandbox_hang"


def test_real_cpu_progress_after_sandbox_error_rearms_liveness() -> None:
    wd = ActivityWatchdog(
        total_timeout_s=10_000.0, reasoning_timeout_s=10_000.0,
        dead_reasoning_idle_s=10_000.0, sandbox_hang_s=180.0, suspect_window_s=0.0,
    )
    now = wd.started_at
    wd.last_event_at = wd.last_t2_at = wd._last_progress_at = now - 200.0
    wd.record_sandbox_error()
    wd._sandbox_error_at = now - 10.0
    wd.record_sample(ProcessLivenessSample(
        source="win32_snapshot", reliable=True, counters_complete=False,
        pids_complete=False, tcp_established=True,
    ))
    wd.record_sample(ProcessLivenessSample(
        source="win32_snapshot", reliable=True, counters_complete=False,
        pids_complete=False, tcp_established=True, tree_cpu_s=1.0,
    ))

    assert wd._last_progress_at > wd._sandbox_error_at
    assert wd._sandbox_hang_active() is False


@pytest.mark.parametrize(("successful_shell_count", "armed"), [(0, True), (1, False)])
def test_suppressed_sandbox_stderr_bytes_are_deduplicated_from_tree_io(
    tmp_path: Path, successful_shell_count: int, armed: bool,
) -> None:
    wd = _watchdog(suspect_window_s=0.0)
    line = f"{_SPAWN_FAILURE}\n"
    state, _ = _io_state(tmp_path, stderr=line.encode(), watchdog=wd)
    state.successful_shell_count = successful_shell_count
    wd.record_sample(ProcessLivenessSample(source="win32_snapshot", reliable=True, tcp_established=False))

    runner._run_stderr_reader(state)

    assert (wd._sandbox_error_at is not None) is armed
    suppressed = len(line.encode("utf-8"))
    t2_before = wd.last_t2_at
    wd.record_sample(ProcessLivenessSample(
        source="win32_snapshot", reliable=True, tcp_established=False, tree_io_bytes=65_546,
    ))
    # Without the dedup the delta would reach the 64 KiB T2 threshold and fake local work.
    assert wd._last_io_delta_bytes == 65_546 - suppressed
    assert wd.last_t2_at == t2_before
    assert wd._dup_stderr_bytes == 0


# ── 4. Explicit `cancel(failure_attribution="hang")` liveness strike ──────────


def test_decide_cancel_hang_records_liveness_strike(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _paths(tmp_path, monkeypatch)
    agent = _agent()
    ledger = Ledger(paths.db_path)
    ledger.save_agent_record(agent)
    calls: list[tuple[str, str, dict[str, Any]]] = []
    original = CircuitBreakerManager.record_liveness_strike

    def _spy(self: CircuitBreakerManager, key: str, task_id: str, **kwargs: Any) -> Any:
        calls.append((key, task_id, kwargs))
        return original(self, key, task_id, **kwargs)

    monkeypatch.setattr(CircuitBreakerManager, "record_liveness_strike", _spy)
    row, _created = ledger.prepare_task(
        run_id="m1-decide", request_id="hang", project_root=str(tmp_path / "project"),
        brief=TaskBrief(goal="Hang", access=AccessMode.READ_ONLY),
        agent_id=agent.agent_id, family=agent.family, model=None, effort=None,
    )
    plain, _created = ledger.prepare_task(
        run_id="m1-decide", request_id="plain", project_root=str(tmp_path / "project"),
        brief=TaskBrief(goal="Plain", access=AccessMode.READ_ONLY),
        agent_id=agent.agent_id, family=agent.family, model=None, effort=None,
    )

    raw = mcp_server.oh_bros_decide(
        run_id="m1-decide", task_id=row["task_id"], revision=1, decision="cancel",
        failure_attribution="hang",
    )
    assert json.loads(raw)["ok"] is True
    assert len(calls) == 1
    key, struck_task, kwargs = calls[0]
    assert struck_task == row["task_id"]
    assert key == liveness_breaker_key(agent.agent_id, agent.version, "default", None)
    assert kwargs["failure_kind"] == FailureKind.IDLE_TIMEOUT

    plain_raw = mcp_server.oh_bros_decide(
        run_id="m1-decide", task_id=plain["task_id"], revision=1, decision="cancel",
    )
    assert json.loads(plain_raw)["ok"] is True
    assert len(calls) == 1, "failure_attribution=None preserves the existing cancel behavior"


# ── 4b. Honest Windows `no_os_sandbox` doctor indicator ───────────────────────


def test_doctor_labels_no_os_sandbox_without_touching_unconfined(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(cli.sys, "platform", "win32")
    report = {
        "git": "ok", "uv": "ok", "data_dir": "-", "config_dir": "-",
        "agents": [
            {
                "agent_id": "grok-build", "family": "xai", "health": "L3", "auth": "ok",
                "version": "1",
                "probes": {"write": {
                    "passed": True,
                    "reason": "This build has no sandbox enforcement for this platform.",
                }},
            },
            {
                "agent_id": "cursor-agent", "family": "cursor", "health": "L3", "auth": "ok",
                "version": "1", "probes": {"read": {"passed": True}},
            },
            {
                "agent_id": "codex", "family": "openai", "health": "L3", "auth": "ok",
                "version": "1",
                "probes": {"write": {
                    "passed": True, "sandbox_mode": SANDBOX_WORKTREE_UNCONFINED,
                }},
            },
            {
                "agent_id": "claude-code", "family": "anthropic", "health": "L3", "auth": "ok",
                "version": "1", "probes": {"read": {"passed": True}},
            },
        ],
    }

    cli._print_doctor_table(report)

    table = capsys.readouterr().out

    def agent_line(agent_id: str) -> str:
        return next(line for line in table.splitlines() if line.startswith(f"{agent_id:<18} "))

    grok_line = agent_line("grok-build")
    cursor_line = agent_line("cursor-agent")
    codex_line = agent_line("codex")
    claude_line = agent_line("claude-code")
    assert "write:OK(no_os_sandbox)" in grok_line
    assert "read:OK(no_os_sandbox)" not in grok_line
    assert "read:OK(no_os_sandbox)" in cursor_line
    assert "write:OK(unconfined)" in codex_line
    assert "read:OK" in claude_line and "no_os_sandbox" not in claude_line


# ── 5. R2 fallback isolation / watchdog / tag-preservation regressions ────────


def _watchdog(**kwargs: Any) -> ActivityWatchdog:
    return ActivityWatchdog(
        total_timeout_s=10_000.0, reasoning_timeout_s=10_000.0, dead_tool_idle_s=10_000.0, **kwargs,
    )


def _incomplete(**kwargs: Any) -> ProcessLivenessSample:
    return ProcessLivenessSample(
        source="win32_snapshot", reliable=True, counters_complete=False, pids_complete=False, **kwargs,
    )


def test_round_logs_and_spawn_breaker_skip_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(runner, "IS_WINDOWS", True)
    assert runner._round_append_logs(inner_heal_rounds=0, auto_resume_count=0, fresh_fallback_round=False) is False
    assert runner._round_append_logs(inner_heal_rounds=0, auto_resume_count=1, fresh_fallback_round=False) is True
    assert runner._round_append_logs(inner_heal_rounds=1, auto_resume_count=0, fresh_fallback_round=True) is False
    kwargs = dict(
        agent_id="codex", sandbox_mode=SANDBOX_NATIVE,
        failure_kind=FailureKind.SANDBOX_BROKEN, failure_detail="windows_sandbox:windows_sandbox_spawn_error: x",
        spawn_error_seen=False, fallback_used=False, fallback_active=False, workspace_refused=False,
    )
    assert runner._codex_spawn_fallback_breaker_skipped(**kwargs) is True
    assert runner._codex_spawn_fallback_breaker_skipped(
        **{**kwargs, "failure_detail": "windows_sandbox:win32_acl_write_dac: x", "spawn_error_seen": True}
    ) is True
    assert runner._codex_spawn_fallback_breaker_skipped(**{**kwargs, "fallback_used": True}) is False
    assert runner._codex_spawn_fallback_breaker_skipped(**{**kwargs, "workspace_refused": True}) is False


def test_spawn_breaker_skip_is_false_for_resume_delta(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(runner, "IS_WINDOWS", True)
    kwargs = dict(
        agent_id="codex", sandbox_mode=SANDBOX_NATIVE,
        failure_kind=FailureKind.SANDBOX_BROKEN,
        failure_detail="windows_sandbox:windows_sandbox_spawn_error: x",
        spawn_error_seen=True, fallback_used=False, fallback_active=False, workspace_refused=False,
    )
    assert runner._codex_spawn_fallback_breaker_skipped(**kwargs) is True
    assert runner._codex_spawn_fallback_breaker_skipped(**kwargs, use_resume_delta=True) is False


@pytest.mark.parametrize(("channel", "tags"), [
    ("stdout", ["windows_sandbox_spawn_error", "win32_acl_write_dac"]),
    ("stdout", ["win32_acl_write_dac", "windows_sandbox_spawn_error"]),
    ("stderr", ["windows_sandbox_spawn_error", "win32_acl_write_dac"]),
])
def test_spawn_error_tag_survives_mixed_tags(tmp_path: Path, channel: str, tags: list[str]) -> None:
    text = {"windows_sandbox_spawn_error": _SPAWN_FAILURE, "win32_acl_write_dac": "SetNamedSecurityInfoW failed: 5"}
    if channel == "stdout":
        events = b"".join(json.dumps({"type": "item.completed", "item": {
            "type": "command_execution", "id": f"call-{i}", "aggregated_output": text[tag], "exit_code": 1,
        }}).encode() + b"\n" for i, tag in enumerate(tags))
        state, _wd = _io_state(tmp_path, stdout=events)
        runner._run_stdout_reader(state)
    else:
        state, _wd = _io_state(tmp_path, stderr=("\n".join(text[tag] for tag in tags) + "\n").encode())
        runner._run_stderr_reader(state)
    assert state.sandbox_spawn_error_seen is True
    assert state.sandbox_error_tag == "windows_sandbox_spawn_error"


@pytest.mark.parametrize("channel", ["stdout", "stderr"])
def test_combined_acl_and_spawn_signature_in_one_string_sets_spawn_tag(
    tmp_path: Path, channel: str,
) -> None:
    combined = f"SetNamedSecurityInfoW failed: 5\n{_SPAWN_FAILURE}"
    if channel == "stdout":
        events = json.dumps({"type": "item.completed", "item": {
            "type": "command_execution", "id": "call-0", "aggregated_output": combined, "exit_code": 1,
        }}).encode() + b"\n"
        state, wd = _io_state(tmp_path, stdout=events)
        runner._run_stdout_reader(state)
    else:
        state, wd = _io_state(tmp_path, stderr=(combined + "\n").encode())
        runner._run_stderr_reader(state)

    assert state.sandbox_spawn_error_seen is True
    assert state.sandbox_error_tag == "windows_sandbox_spawn_error"
    assert wd.sandbox_errors >= 1


def test_combined_acl_and_spawn_turn_failed_sets_spawn_tag(tmp_path: Path) -> None:
    combined = f"SetNamedSecurityInfoW failed: 5\n{_SPAWN_FAILURE}"
    events = json.dumps({"type": "turn.failed", "message": combined}).encode() + b"\n"
    state, _wd = _io_state(tmp_path, stdout=events)

    runner._run_stdout_reader(state)

    assert state.event_errors == [combined]
    assert state.sandbox_spawn_error_seen is True
    assert state.sandbox_error_tag == "windows_sandbox_spawn_error"


def test_delayed_mirrored_stderr_after_success_does_not_rearm_sandbox_hang(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = [1000.0]
    monkeypatch.setattr(watchdog_module.time, "monotonic", lambda: now[0])
    wd = _watchdog(suspect_window_s=0.0)
    state, _ = _io_state(
        tmp_path, stdout=_codex_events([("", 0)]), stderr=f"{_SPAWN_FAILURE}\n".encode(), watchdog=wd,
    )

    runner._run_stdout_reader(state)
    assert state.successful_shell_count == 1
    wd.record_sample(_incomplete(tcp_established=False))
    wd.last_event_at = wd.last_t2_at = wd._last_progress_at = now[0] - 200.0

    runner._run_stderr_reader(state)

    assert state.sandbox_spawn_error_seen is True
    assert wd._sandbox_error_at is None
    assert wd._sandbox_hang_active() is False
    assert wd.check() == (False, "")


@pytest.mark.parametrize(("hang_verdict", "attribution"), [
    ("sandbox_hang", "agent_environment"),
    ("dead_tool_hang", "agent_tool"),
])
def test_codex_fallback_runs_on_hang_after_spawn_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, hang_verdict: str, attribution: str,
) -> None:
    monkeypatch.setattr(runner, "IS_WINDOWS", True)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.delenv("OH_BROS_CODEX_FORCE_UNELEVATED", raising=False)
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex-home"))
    paths = _paths(tmp_path, monkeypatch)
    _agent_record, _ledger, task_id = _prepare_runner_task(paths, tmp_path / "project", monkeypatch)
    workers = [
        _BlockingWorker(_codex_events([(_SPAWN_FAILURE, 1)])),
        _ExitedWorker(_codex_events([("ok", 0)])),
    ]
    argv_calls: list[list[str]] = []

    def _spawn(argv: Any, **kwargs: Any) -> Any:
        argv_calls.append(list(argv))
        return workers.pop(0)

    class _FirstRoundSandboxHang(ActivityWatchdog):
        instances = 0

        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            type(self).instances += 1
            self._force_hang = type(self).instances == 1
            self.tool_seen = threading.Event()

        def mark_event(self, *, event_type: str = "other", call_id: str | None = None) -> None:
            super().mark_event(event_type=event_type, call_id=call_id)
            if event_type in ("tool_start", "tool_end"):
                self.tool_seen.set()

        def check(self) -> tuple[bool, str]:
            if self._force_hang:
                assert self.tool_seen.wait(2)
                self.verdict, self.attribution = hang_verdict, attribution
                return True, "idle_timeout"
            return super().check()

    monkeypatch.setattr(runner, "ActivityWatchdog", _FirstRoundSandboxHang)
    monkeypatch.setattr(runner, "spawn_managed_process", _spawn)

    result = runner.execute_task(task_id, paths=paths)

    assert len(argv_calls) == 2, "sandbox_hang after a spawn error must reach the fallback"
    assert 'windows.sandbox="unelevated"' in argv_calls[1]
    assert result.state == TaskState.SUCCEEDED


@pytest.mark.parametrize(("dirty_field", "dirty_value"), [
    ("reparse_violations", ["unsafe-link"]),
    ("head_moved", True),
])
def test_codex_fallback_refuses_on_reparse_or_head_move(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, dirty_field: str, dirty_value: Any,
) -> None:
    monkeypatch.setattr(runner, "IS_WINDOWS", True)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.delenv("OH_BROS_CODEX_FORCE_UNELEVATED", raising=False)
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex-home"))
    paths = _paths(tmp_path, monkeypatch)
    _agent_record, _ledger, task_id = _prepare_runner_task(paths, tmp_path / "project", monkeypatch)
    spawns: list[Any] = []
    monkeypatch.setattr(
        runner, "observe_workspace_changes",
        lambda *args, **kwargs: runner.WorkspaceObservation(**{dirty_field: dirty_value}),
    )

    def _spawn(argv: Any, **kwargs: Any) -> Any:
        spawns.append(argv)
        return _ExitedWorker(_codex_events([(_SPAWN_FAILURE, 1)] * 3))

    monkeypatch.setattr(runner, "spawn_managed_process", _spawn)
    result = runner.execute_task(task_id, paths=paths)

    assert len(spawns) == 1, f"{dirty_field} must refuse the fallback"
    assert getattr(result.observed, dirty_field) == dirty_value


@pytest.mark.parametrize("access", [AccessMode.WRITE, AccessMode.READ_ONLY])
def test_codex_fallback_refuses_on_frozen_tamper_for_both_access_modes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, access: AccessMode,
) -> None:
    monkeypatch.setattr(runner, "IS_WINDOWS", True)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.delenv("OH_BROS_CODEX_FORCE_UNELEVATED", raising=False)
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex-home"))
    paths = _paths(tmp_path, monkeypatch)
    if access == AccessMode.READ_ONLY:
        # Force the isolated read-only workspace so the gate can observe the worker's write.
        monkeypatch.setattr(runner, "_adapter_supports_direct_read_only", lambda *_args: (False, "test"))
    _agent_record, _ledger, task_id = _prepare_runner_task(
        paths, tmp_path / "project", monkeypatch,
        brief=TaskBrief(
            goal="Edit", access=access,
            write_scope=["result.txt"] if access == AccessMode.WRITE else [],
            frozen_paths=["result.txt"], max_inner_heal=0,
        ),
    )
    (tmp_path / "project" / "result.txt").write_text("baseline\n", encoding="utf-8")
    spawns: list[Any] = []

    def _spawn(argv: Any, *, cwd: Path, **kwargs: Any) -> Any:
        spawns.append(argv)
        (cwd / "result.txt").write_text("tampered\n", encoding="utf-8")
        return _ExitedWorker(_codex_events([(_SPAWN_FAILURE, 1)] * 3))

    monkeypatch.setattr(runner, "spawn_managed_process", _spawn)
    result = runner.execute_task(task_id, paths=paths)

    assert len(spawns) == 1, f"{access} fallback must refuse a dirty worktree"
    assert result.observed.failure_kind == FailureKind.SANDBOX_BROKEN
    freeze_dir = paths.runs_dir / "m1-fastfail" / "frozen_tests"
    tampered = detect_test_tampering(work_dir=Path(result.observed.cwd), freeze_dir=freeze_dir)
    assert tampered, "the refused fallback must leave Step 8/9 tamper evidence intact"
    if access == AccessMode.WRITE:
        assert tampered == ["result.txt"]


def test_frozen_write_scope_tamper_still_sets_test_tampering_detected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _paths(tmp_path, monkeypatch)
    check = AcceptanceCriterion(
        id="ok", text="ok", check=f'"{sys.executable}" -c "print(1)"', mode="must_pass",
    )
    _agent_record, _ledger, task_id = _prepare_runner_task(
        paths, tmp_path / "project", monkeypatch,
        brief=TaskBrief(
            goal="Edit", access=AccessMode.WRITE, write_scope=["result.txt"],
            frozen_paths=["result.txt"], acceptance_criteria=[check], max_inner_heal=0,
        ),
    )
    (tmp_path / "project" / "result.txt").write_text("baseline\n", encoding="utf-8")

    def _spawn(argv: Any, *, cwd: Path, **kwargs: Any) -> Any:
        (cwd / "result.txt").write_text("tampered\n", encoding="utf-8")
        return _ExitedWorker(_codex_events([("ok", 0)]))

    monkeypatch.setattr(runner, "spawn_managed_process", _spawn)
    result = runner.execute_task(task_id, paths=paths)

    assert result.observed.test_tampering_detected is True
    assert "result.txt" in result.observed.tampered_files
    assert result.state == TaskState.FAILED


def test_incomplete_sample_after_spin_clears_stale_spin_tracker() -> None:
    wd = _watchdog()
    wd.in_tool_call = True
    base = dict(source="win32_snapshot", reliable=True, tcp_established=False, tree_io_bytes=0, total_processes=1)
    wd.record_sample(ProcessLivenessSample(**base, tree_cpu_s=1.0, root_cpu_s=1.0))
    wd.record_sample(ProcessLivenessSample(**base, tree_cpu_s=1.5, root_cpu_s=1.5))
    assert wd.spin_started_at is not None
    wd.record_sandbox_error()
    wd.record_sample(_incomplete(tcp_established=False, tree_cpu_s=1.5, root_cpu_s=1.5))
    assert wd._sandbox_hang_active() is True
    assert wd.spin_started_at is None, "an incomplete sample must not inherit stale spin evidence"


def test_tool_wait_honours_sandbox_hang_cutoff(monkeypatch: pytest.MonkeyPatch) -> None:
    now = [1000.0]
    monkeypatch.setattr(watchdog_module.time, "monotonic", lambda: now[0])
    wd = _watchdog(sandbox_hang_s=180.0, suspect_window_s=0.0)
    wd.mark_event(event_type="tool_start", call_id="call-1")
    now[0] += 200.0
    wd.record_sandbox_error()
    wd.record_sample(_incomplete(tcp_established=False))
    assert wd.check() == (True, "idle_timeout")
    assert (wd.verdict, wd.attribution) == ("sandbox_hang", "agent_tool")


def test_healthy_event_in_same_windows_tick_disarms_sandbox_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(watchdog_module.time, "monotonic", lambda: 500.0)
    wd = _watchdog()
    wd.record_sample(_incomplete(tcp_established=True))
    wd.record_sandbox_error()
    assert wd._sandbox_hang_active() is True
    wd.mark_event(event_type="message")
    assert wd.last_event_at > wd._sandbox_error_at  # type: ignore[operator]
    assert wd._sandbox_hang_active() is False


@pytest.mark.parametrize("progress", ["stdout", "cpu"])
def test_same_tick_progress_disarms_sandbox_hang(monkeypatch: pytest.MonkeyPatch, progress: str) -> None:
    monkeypatch.setattr(watchdog_module.time, "monotonic", lambda: 500.0)
    wd = _watchdog()
    wd.record_sample(_incomplete(tcp_established=True))
    wd.record_sandbox_error()

    if progress == "stdout":
        wd.mark_stdout_activity()
    else:
        wd.record_sample(_incomplete(tcp_established=True, tree_cpu_s=1.0))

    assert wd._last_progress_at > wd._sandbox_error_at  # type: ignore[operator]
    assert wd._sandbox_hang_active() is False


def test_codex_fallback_after_auto_resume_restores_prompt_and_events(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(runner, "IS_WINDOWS", True)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.delenv("OH_BROS_CODEX_FORCE_UNELEVATED", raising=False)
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex-home"))
    paths = _paths(tmp_path, monkeypatch)
    agent = _agent().model_copy(update={"capabilities": ["code_read", "code_write", "resume"]})
    _agent_record, ledger, task_id = _prepare_runner_task(
        paths, tmp_path / "project", monkeypatch, agent=agent,
        brief=TaskBrief(goal="Inspect the original task", access=AccessMode.READ_ONLY, timeout_s=900.0),
    )
    first_events = (
        json.dumps({"type": "thread.started", "thread_id": "sess-1"}) + "\n"
        + json.dumps({"type": "item.started", "item": {"type": "command_execution", "id": "call-1"}}) + "\n"
    ).encode()
    workers = [
        _BlockingWorker(first_events),
        _ExitedWorker(_codex_events([(_SPAWN_FAILURE, 1)] * 3)),
        _ExitedWorker(_codex_events([("ok", 0)])),
    ]
    prompts: list[str] = []
    class _FirstRoundHang(ActivityWatchdog):
        instances = 0

        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            type(self).instances += 1
            self._force_hang = type(self).instances == 1
            self.tool_seen = threading.Event()

        def mark_event(self, *, event_type: str = "other", call_id: str | None = None) -> None:
            super().mark_event(event_type=event_type, call_id=call_id)
            if event_type == "tool_start":
                self.tool_seen.set()

        def check(self) -> tuple[bool, str]:
            if self._force_hang:
                assert self.tool_seen.wait(2)
                self.verdict, self.attribution = "dead_tool_hang", "agent_tool"
                return True, "idle_timeout"
            return super().check()

    def _spawn(argv: Any, **kwargs: Any) -> Any:
        prompts.append(bytes(kwargs["stdin_bytes"]).decode("utf-8"))
        return workers.pop(0)

    monkeypatch.setattr(runner, "ActivityWatchdog", _FirstRoundHang)
    monkeypatch.setattr(runner, "spawn_managed_process", _spawn)
    result = runner.execute_task(task_id, paths=paths)
    assert len(prompts) == 3
    assert "Previous tool call stalled" in prompts[1]
    assert "Inspect the original task" in prompts[2] and "Previous tool call stalled" not in prompts[2]
    assert result.observed.tool_use_count == 1, "fallback must not inherit the broken rounds' tool count"
    events_log = (
        paths.runs_dir / "m1-fastfail" / "tasks" / task_id / f"a{result.attempt}" / "events.ndjson"
    ).read_text(encoding="utf-8")
    assert _SPAWN_FAILURE not in events_log, "fallback events must not append onto the broken round"
    assert '"aggregated_output": "ok"' in events_log
    assert result.state == TaskState.SUCCEEDED


def test_resume_delta_round_refuses_session_less_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`use_resume_delta` skips ContextPack/brief rendering: clearing `resume_sid` would be corrupt."""
    monkeypatch.setattr(runner, "IS_WINDOWS", True)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.delenv("OH_BROS_CODEX_FORCE_UNELEVATED", raising=False)
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex-home"))
    paths = _paths(tmp_path, monkeypatch)
    agent = _agent().model_copy(update={"capabilities": ["code_read", "code_write", "resume"]})
    _agent_record, _ledger, task_id = _prepare_runner_task(
        paths, tmp_path / "project", monkeypatch, agent=agent,
        brief=TaskBrief(
            goal="Inspect the original task", access=AccessMode.READ_ONLY, timeout_s=900.0,
            session_mode="resume", resume_session_id="sess-resume",
        ),
    )
    spawns: list[list[str]] = []

    def _spawn(argv: Any, **kwargs: Any) -> Any:
        spawns.append(list(argv))
        return _ExitedWorker(_codex_events([(_SPAWN_FAILURE, 1)] * 3))

    monkeypatch.setattr(runner, "spawn_managed_process", _spawn)

    result = runner.execute_task(task_id, paths=paths)

    assert len(spawns) == 1, "a Resume Delta round must never fall back to a brand-new session"
    assert spawns[0][:2] == [sys.executable, "exec"] and "resume" in spawns[0]
    assert result.observed.failure_kind == FailureKind.SANDBOX_BROKEN
    key = mode_breaker_key(agent.agent_id, agent.version or "", AccessMode.READ_ONLY.value, SANDBOX_NATIVE)
    assert CircuitBreakerManager(_ledger).evaluate(key).state == BreakerState.OPEN, (
        "a Resume Delta refusal is not a budget/lease skip: the mode breaker must still open"
    )


def test_tool_budget_abort_is_not_hijacked_by_post_exit_sandbox_frames(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A live budget kill stays TIMEOUT even when drained `tool_end` frames look like a sandbox abort."""
    monkeypatch.setattr(runner, "IS_WINDOWS", True)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.delenv("OH_BROS_CODEX_FORCE_UNELEVATED", raising=False)
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex-home"))
    paths = _paths(tmp_path, monkeypatch)
    agent, ledger, task_id = _prepare_runner_task(
        paths, tmp_path / "project", monkeypatch,
        brief=TaskBrief(goal="Edit", access=AccessMode.WRITE, write_scope=["result.txt"], max_tool_calls=1),
    )
    early = (
        json.dumps({"type": "item.started", "item": {"type": "command_execution", "id": "call-0"}}).encode() + b"\n"
    )
    late = b"".join(
        json.dumps({"type": "item.completed", "item": {
            "type": "command_execution", "id": f"call-{index}",
            "aggregated_output": _SPAWN_FAILURE, "exit_code": 1,
        }}).encode() + b"\n"
        for index in range(3)
    )
    worker = _GatedWorker(early, late)
    spawns: list[list[str]] = []

    def _spawn(argv: Any, **kwargs: Any) -> Any:
        spawns.append(list(argv))
        return worker

    monkeypatch.setattr(runner, "spawn_managed_process", _spawn)

    result = runner.execute_task(task_id, paths=paths)

    assert len(spawns) == 1, "a tool-budget abort must never be bypassed by the unelevated fallback"
    assert result.observed.failure_kind == FailureKind.TIMEOUT
    assert result.observed.failure_detail.startswith("tool_call_budget_exceeded:")
    assert result.state == TaskState.INTERRUPTED
    key = mode_breaker_key(agent.agent_id, agent.version or "", "write", SANDBOX_NATIVE)
    assert CircuitBreakerManager(ledger).evaluate(key).state == BreakerState.CLOSED, (
        "Step 10 must agree with the TIMEOUT classification and not open the mode breaker"
    )


def test_codex_fallback_refuses_when_frozen_path_is_touched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(runner, "IS_WINDOWS", True)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.delenv("OH_BROS_CODEX_FORCE_UNELEVATED", raising=False)
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex-home"))
    paths = _paths(tmp_path, monkeypatch)
    agent, ledger, task_id = _prepare_runner_task(
        paths, tmp_path / "project", monkeypatch,
        brief=TaskBrief(goal="Edit", access=AccessMode.WRITE, write_scope=["result.txt"], max_inner_heal=0),
        config_extra={"protected_paths": ["frozen.txt"]},
    )
    (tmp_path / "project" / "frozen.txt").write_text("baseline\n", encoding="utf-8")
    spawns: list[Any] = []
    def _spawn(argv: Any, *, cwd: Path, **kwargs: Any) -> Any:
        spawns.append(argv)
        (cwd / "frozen.txt").write_text("tampered\n", encoding="utf-8")
        return _ExitedWorker(_codex_events([(_SPAWN_FAILURE, 1)] * 3))

    monkeypatch.setattr(runner, "spawn_managed_process", _spawn)
    result = runner.execute_task(task_id, paths=paths)
    assert len(spawns) == 1, "a frozen-path violation must refuse the unelevated fallback"
    assert result.observed.failure_kind == FailureKind.SANDBOX_BROKEN
    assert "frozen.txt" in result.observed.scope_violations
    assert "frozen.txt" in result.observed.reverted_violations
    key = mode_breaker_key(agent.agent_id, agent.version or "", "write", SANDBOX_NATIVE)
    assert CircuitBreakerManager(ledger).evaluate(key).state == BreakerState.OPEN


def test_decide_cancel_hang_precomputes_lkey_before_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _paths(tmp_path, monkeypatch)
    _agent_record, ledger, task_id = _prepare_runner_task(
        paths, tmp_path / "project", monkeypatch, run_id="m1-decide",
        brief=TaskBrief(goal="Hang", access=AccessMode.READ_ONLY),
    )
    revision = ledger.get_task(task_id)["revision"]  # type: ignore[index]
    class _ExplodingAgent:
        @property
        def version(self) -> str:
            raise RuntimeError("agent record unreadable")
    monkeypatch.setattr(Ledger, "get_agent_record", lambda self, _agent_id: _ExplodingAgent())
    with pytest.raises(RuntimeError, match="agent record unreadable"):
        mcp_server.oh_bros_decide(
            run_id="m1-decide", task_id=task_id, revision=revision, decision="cancel",
            failure_attribution="hang",
        )
    stored = ledger.get_task(task_id)
    assert stored is not None and stored["revision"] == revision
