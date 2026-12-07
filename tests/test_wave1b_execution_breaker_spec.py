"""RED-baseline cross-family spec for T1B-2 (process tree, watchdog, sandbox policy, breaker).

Hermetic tmp_path roots, mocked Win32 entry points, real short-lived Python children. Wave-1B
symbols are touched inside test bodies so collection stays clean on the Wave-1A baseline while the
suite fails RED until the contract lands.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

import oh_bros.execution.process_tree as process_tree
from oh_bros.contracts import BreakerState, CircuitBreakerRecord, FailureKind
from oh_bros.execution.process_tree import ManagedProcess, Win32JobHandle, spawn_managed_process
from oh_bros.execution.sandbox_policy import diff_critical_host_metadata, snapshot_critical_host_metadata
from oh_bros.execution.watchdog import ActivityWatchdog
from oh_bros.routing.circuit_breaker import CircuitBreakerManager, classify_failure
from oh_bros.storage.sqlite_ledger import Ledger

_IS_WINDOWS = sys.platform == "win32"
# `.venv/Scripts/python.exe` re-execs itself, so Popen.pid would not be the script PID. The base
# interpreter keeps Popen.pid == os.getpid(), which the parent-PID descendant sweep relies on.
_BASE_PYTHON = getattr(sys, "_base_executable", sys.executable)
if _IS_WINDOWS:
    import ctypes
    from ctypes import wintypes
    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    _kernel32.OpenProcess.restype = wintypes.HANDLE
    _kernel32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    _kernel32.GetExitCodeProcess.restype = wintypes.BOOL
    _kernel32.TerminateProcess.argtypes = [wintypes.HANDLE, wintypes.UINT]
    _kernel32.TerminateProcess.restype = wintypes.BOOL
    _kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    _kernel32.CloseHandle.restype = wintypes.BOOL

def _pid_alive(pid: int) -> bool:
    if not _IS_WINDOWS:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        return True
    handle = _kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
    if not handle:
        return False
    try:
        code = wintypes.DWORD(0)
        ok = _kernel32.GetExitCodeProcess(handle, ctypes.byref(code))
        return bool(ok) and code.value == 259  # STILL_ACTIVE
    finally:
        _kernel32.CloseHandle(handle)

def _wait_dead(pid: int, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            return True
        time.sleep(0.05)
    return not _pid_alive(pid)

def _kill_pid(pid: int) -> None:
    if _IS_WINDOWS:
        handle = _kernel32.OpenProcess(0x0001, False, pid)  # PROCESS_TERMINATE
        if handle:
            try:
                _kernel32.TerminateProcess(handle, 137)
            finally:
                _kernel32.CloseHandle(handle)
        return
    try:
        os.kill(pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass

def _reap(procs: list[subprocess.Popen]) -> None:
    for proc in procs:
        try:
            if proc.poll() is None:
                proc.kill()
        except OSError:
            pass
        try:
            proc.wait(timeout=5)
        except (subprocess.TimeoutExpired, OSError):
            pass

def _record_popen(monkeypatch: pytest.MonkeyPatch) -> list[subprocess.Popen]:
    created: list[subprocess.Popen] = []
    real_popen = subprocess.Popen

    def _recording_popen(*args, **kwargs):
        proc = real_popen(*args, **kwargs)
        created.append(proc)
        return proc

    monkeypatch.setattr(subprocess, "Popen", _recording_popen)
    return created

def _spawn_guarded(monkeypatch, argv: list[str], *, cwd: Path, stdin_bytes: bytes, **kwargs):
    """Run spawn in a thread so the Wave-1A synchronous stdin write cannot hang the suite."""
    created = _record_popen(monkeypatch)
    outcome: dict = {}

    def _run() -> None:
        started = time.monotonic()
        try:
            outcome["mp"] = spawn_managed_process(argv, cwd=cwd, stdin_bytes=stdin_bytes, **kwargs)
        except BaseException as exc:  # surfaced explicitly by the caller
            outcome["error"] = exc
        finally:
            outcome["elapsed"] = time.monotonic() - started

    worker = threading.Thread(target=_run, daemon=True)
    worker.start()
    worker.join(5.2)
    if worker.is_alive():
        _reap(created)
        worker.join(5.0)
    return outcome, created, worker

def _close_quietly(mp) -> None:
    if mp is not None:
        try:
            mp.close()
        except OSError:
            pass

STDIN_PAYLOAD = b"S" * (128 * 1024)
STDOUT_PREFIX = b"O" * (32 * 1024)
EXPECTED_OUTPUT_LEN = len(STDOUT_PREFIX) + len(b"\nSTDIN_BYTES=") + len(str(len(STDIN_PAYLOAD)).encode()) + 1
_WRITER_CHILD = """\
import sys
out = sys.stdout.buffer
out.write(b"O" * 32768); out.flush()
payload = sys.stdin.buffer.read()
out.write(b"\\nSTDIN_BYTES=" + str(len(payload)).encode() + b"\\n"); out.flush()
"""
# -- AC1B-2.1: single-owner async stdin writer ------------------------------

@pytest.mark.parametrize("mode", ["communicate", "direct_read"])
def test_stdin_writer_detaches_pipe_and_preserves_full_payload(tmp_path, monkeypatch, mode) -> None:
    script = tmp_path / "writer_child.py"
    script.write_text(_WRITER_CHILD, encoding="utf-8")
    outcome, created, worker = _spawn_guarded(
        monkeypatch, [_BASE_PYTHON, str(script)], cwd=tmp_path, stdin_bytes=STDIN_PAYLOAD,
    )
    guard = threading.Timer(10.0, lambda: _reap(created)) if mode == "direct_read" else None
    try:
        assert not worker.is_alive(), "spawn_managed_process did not return within 5.2s (stdin deadlock)"
        assert "error" not in outcome, repr(outcome.get("error"))
        assert outcome["elapsed"] < 5.0
        mp = outcome["mp"]
        assert mp.popen.stdin is None, "proc.stdin must be detached before the writer thread starts"
        stdin_thread = getattr(mp, "stdin_thread", None)
        assert isinstance(stdin_thread, threading.Thread) and stdin_thread.daemon is True
        if mode == "communicate":
            stdout_bytes, stderr_bytes = mp.popen.communicate(timeout=10)
        else:
            guard.start()
            stdout_bytes, stderr_bytes = mp.popen.stdout.read(), b""
            assert mp.popen.wait(timeout=10) == 0
        assert len(stdout_bytes) == EXPECTED_OUTPUT_LEN, "stdout truncated / stdin not fully delivered"
        assert stdout_bytes.startswith(STDOUT_PREFIX)
        assert f"STDIN_BYTES={len(STDIN_PAYLOAD)}".encode() in stdout_bytes
        assert stderr_bytes == b""
        started = time.monotonic()
        mp.close()
        assert time.monotonic() - started < 2.0, "ManagedProcess.close() hung joining stdin_thread"
        assert not stdin_thread.is_alive()
    finally:
        if guard is not None:
            guard.cancel()
        _reap(created)
        _close_quietly(outcome.get("mp"))

def test_close_joins_writer_after_child_exits_early(tmp_path, monkeypatch) -> None:
    outcome, created, worker = _spawn_guarded(
        monkeypatch, [_BASE_PYTHON, "-c", "import sys; sys.exit(0)"], cwd=tmp_path,
        stdin_bytes=STDIN_PAYLOAD, stdout_target=subprocess.DEVNULL, stderr_target=subprocess.DEVNULL,
    )
    try:
        assert not worker.is_alive()
        assert "error" not in outcome, repr(outcome.get("error"))
        mp = outcome["mp"]
        stdin_thread = getattr(mp, "stdin_thread", None)
        assert isinstance(stdin_thread, threading.Thread)
        started = time.monotonic()
        mp.close()
        assert time.monotonic() - started < 2.0, "close() hung after BrokenPipeError"
        assert not stdin_thread.is_alive()
        assert mp.popen.wait(timeout=10) is not None
    finally:
        _reap(created)
# -- AC1B-2.2: least-privilege Win32 handles + descendant teardown ----------

class _Kernel32Proxy:
    def __init__(self, real, open_process) -> None:
        self._real = real
        self.OpenProcess = open_process

    def __getattr__(self, name):
        return getattr(self._real, name)

def _install_recording_job(monkeypatch) -> list[Win32JobHandle]:
    class _RecordingJob(Win32JobHandle):
        instances: list["_RecordingJob"] = []

        def __init__(self) -> None:
            super().__init__()
            self.instances.append(self)

    monkeypatch.setattr(process_tree, "Win32JobHandle", _RecordingJob)
    return _RecordingJob.instances

@pytest.mark.skipif(not _IS_WINDOWS, reason="Win32 job/resume semantics")
@pytest.mark.parametrize("failure", ["nt_resume", "open_process"])
def test_suspended_spawn_failure_kills_child_closes_job_and_raises(tmp_path, monkeypatch, failure) -> None:
    jobs = _install_recording_job(monkeypatch)
    calls: list[int] = []
    if failure == "nt_resume":
        monkeypatch.setattr(process_tree, "ntdll", SimpleNamespace(NtResumeProcess=lambda _h: 0xC0000022))
    else:
        real = process_tree.kernel32

        def _fake_open(access, inherit, pid):
            calls.append(int(access))
            return real.OpenProcess(access, inherit, pid) if int(access) == 0x0101 else 0

        monkeypatch.setattr(process_tree, "kernel32", _Kernel32Proxy(real, _fake_open))
    created = _record_popen(monkeypatch)
    try:
        with pytest.raises(OSError):
            spawn_managed_process([_BASE_PYTHON, "-c", "import time; time.sleep(30)"], cwd=tmp_path)
        if failure == "open_process":
            assert 0x0101 in calls, f"assign_pid did not request least privilege: {[hex(c) for c in calls]}"
        assert created and created[0].wait(timeout=5) is not None, "child survived a failed resume"
        assert jobs and all(job.handle is None for job in jobs), "job handles were not closed"
    finally:
        _reap(created)
        for job in jobs:
            if job.handle is not None:
                job.close()

@pytest.mark.skipif(not _IS_WINDOWS, reason="Win32 job/resume semantics")
def test_assign_pid_least_privilege_and_all_access_fallback(monkeypatch) -> None:
    real = process_tree.kernel32

    def _phase(fake_open):
        monkeypatch.setattr(process_tree, "kernel32", _Kernel32Proxy(real, fake_open))
        child = subprocess.Popen([_BASE_PYTHON, "-c", "import time; time.sleep(30)"])
        job = Win32JobHandle()
        try:
            job.assign_pid(child.pid)
        finally:
            job.terminate(1)
            job.close()
            _kill_pid(child.pid)
            _reap([child])

    first: list[int] = []

    def _record(access, inherit, pid):
        first.append(int(access))
        return real.OpenProcess(access, inherit, pid)

    _phase(_record)
    assert first and first[0] == (0x0100 | 0x0001), f"first mask was {hex(first[0])}, not SET_QUOTA|TERMINATE"
    fallback: list[int] = []

    def _zero_first(access, inherit, pid):
        fallback.append(int(access))
        return 0 if int(access) == 0x0101 else real.OpenProcess(access, inherit, pid)

    _phase(_zero_first)
    assert fallback[:2] == [0x0101, 0x1F0FFF], f"unexpected mask sequence: {[hex(c) for c in fallback]}"

_ROOT_SPAWNS_LIVE_CHILD = """\
import subprocess, sys
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"],
    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
open(sys.argv[1], "w").write(str(child.pid))
"""

def _start_exiting_root_with_live_child(directory: Path) -> tuple[subprocess.Popen, int]:
    directory.mkdir(parents=True, exist_ok=True)
    root_script = directory / "root_exits_immediately.py"
    root_script.write_text(_ROOT_SPAWNS_LIVE_CHILD, encoding="utf-8")
    pid_file = directory / "grandchild.pid"
    proc = subprocess.Popen(
        [_BASE_PYTHON, str(root_script), str(pid_file)],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)
        raise
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if pid_file.exists() and pid_file.read_text(encoding="utf-8").strip():
            break
        time.sleep(0.05)
    child_pid = int(pid_file.read_text(encoding="utf-8").strip())
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline and not _pid_alive(child_pid):
        time.sleep(0.05)
    return proc, child_pid

class _JobRecorder:
    def __init__(self) -> None:
        self.terminated_with: int | None = None
        self.closed = False

    def terminate(self, exit_code: int = 1) -> None:
        self.terminated_with = exit_code

    def close(self) -> None:
        self.closed = True

def _run_terminate_scenario(directory: Path, *, job=None) -> None:
    root_proc, child_pid = _start_exiting_root_with_live_child(directory)
    try:
        assert root_proc.poll() is not None, "root must already have exited for this contract"
        assert _pid_alive(child_pid), "grandchild did not start"
        managed = ManagedProcess(popen=root_proc, job=job, assigned_to_job=job is not None)
        managed.terminate_tree(grace_s=2.0)
        if job is not None:
            assert job.terminated_with == 137 and job.closed is True
        assert _wait_dead(child_pid), f"descendant {child_pid} survived terminate_tree()"
    finally:
        _kill_pid(child_pid)
        _reap([root_proc])

@pytest.mark.skipif(not _IS_WINDOWS, reason="Win32 job teardown semantics")
def test_terminate_tree_kills_surviving_child_after_root_exited(tmp_path) -> None:
    _run_terminate_scenario(tmp_path / "unassigned")
    _run_terminate_scenario(tmp_path / "assigned", job=_JobRecorder())
# -- AC1B-2.3: ActivityWatchdog concurrent call IDs -------------------------

def _watchdog() -> ActivityWatchdog:
    return ActivityWatchdog(total_timeout_s=3600.0, tool_idle_timeout_s=90.0, reasoning_timeout_s=420.0)

def test_nested_tool_calls_track_active_call_ids_and_final() -> None:
    watchdog = _watchdog()
    assert watchdog.active_call_ids == set()
    watchdog.mark_event(event_type="tool_start", call_id="c1")
    assert watchdog.in_tool_call is True and watchdog.tool_started_at is not None
    assert watchdog.active_call_ids == {"c1"}
    watchdog.mark_event(event_type="tool_start", call_id="c2")
    assert watchdog.in_tool_call is True and watchdog.active_call_ids == {"c1", "c2"}
    started_at = watchdog.tool_started_at
    watchdog.mark_event(event_type="tool_end", call_id="c1")
    assert watchdog.in_tool_call is True and watchdog.active_call_ids == {"c2"}
    assert watchdog.tool_started_at == started_at
    watchdog.mark_event(event_type="message")
    assert watchdog.in_tool_call is True, "a message must not end an active tool call"
    assert watchdog.active_call_ids == {"c2"}
    watchdog.mark_event(event_type="tool_end", call_id="c2")
    assert watchdog.in_tool_call is False and watchdog.active_call_ids == set()
    assert watchdog.tool_started_at is None
    watchdog.mark_event(event_type="tool_start", call_id="c3")
    watchdog.mark_event(event_type="final", call_id="c3")
    assert watchdog.in_tool_call is False and watchdog.active_call_ids == set()
    assert watchdog.tool_started_at is None

def test_legacy_call_id_none_preserves_previous_behavior() -> None:
    watchdog = _watchdog()
    assert watchdog.active_call_ids == set()
    watchdog.mark_event(event_type="tool_start")
    assert watchdog.in_tool_call is True and watchdog.tool_started_at is not None
    assert watchdog.active_call_ids == set()
    watchdog.mark_event(event_type="message")
    assert watchdog.in_tool_call is False and watchdog.tool_started_at is None
    watchdog.mark_event(event_type="tool_start")
    watchdog.mark_event(event_type="tool_end")
    assert watchdog.in_tool_call is False and watchdog.tool_started_at is None
    assert watchdog.active_call_ids == set()
# -- AC1B-2.4: critical host metadata snapshot labels -----------------------

def _seed_host_metadata(tmp_path: Path) -> tuple[SimpleNamespace, Path]:
    paths = SimpleNamespace(config_dir=tmp_path / "config", global_plugin_dir=tmp_path / "plugin")
    repo = tmp_path / "repo"
    for rel in (
        "config/preferences.yaml", "config/custom_agents.yaml", "config/machine.yaml",
        "plugin/hooks.json", "repo/.git/config", "repo/.git/config.worktree",
        "repo/.git/hooks/pre-commit", "repo/.git/hooks/nested/post-checkout",
    ):
        target = tmp_path / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(f"# {rel}\n", encoding="utf-8")
    return paths, repo

_ALL_METADATA_LABELS = {
    "oh_bros:preferences.yaml", "oh_bros:custom_agents.yaml", "oh_bros:hooks.json",
    "oh_bros:machine.yaml", "git:config", "git:config.worktree",
    "git:hooks/pre-commit", "git:hooks/nested/post-checkout",
}
_METADATA_MUTATIONS = (
    ("oh_bros:preferences.yaml", Path("config/preferences.yaml")),
    ("oh_bros:custom_agents.yaml", Path("config/custom_agents.yaml")),
    ("oh_bros:hooks.json", Path("plugin/hooks.json")),
    ("oh_bros:machine.yaml", Path("config/machine.yaml")),
    ("git:config", Path("repo/.git/config")),
    ("git:hooks/pre-commit", Path("repo/.git/hooks/pre-commit")),
    ("git:hooks/nested/post-checkout", Path("repo/.git/hooks/nested/post-checkout")),
)

@pytest.mark.parametrize(("label", "relative_path"), _METADATA_MUTATIONS)
def test_snapshot_detects_mutation_of_critical_host_metadata(tmp_path, label, relative_path) -> None:
    paths, repo = _seed_host_metadata(tmp_path)
    before = snapshot_critical_host_metadata(project_root=repo, paths=paths)
    assert set(before) == _ALL_METADATA_LABELS
    target = tmp_path / relative_path
    target.write_text(target.read_text(encoding="utf-8") + "# tampered by worker\n", encoding="utf-8")
    after = snapshot_critical_host_metadata(project_root=repo, paths=paths)
    assert before[label] != after[label], f"digest did not change for {label}"
    assert diff_critical_host_metadata(before, after) == [label]
# -- AC1B-2.5: circuit breaker HALF_OPEN, classifier hygiene and reset ------

def _breakers(tmp_path: Path) -> tuple[CircuitBreakerManager, Ledger]:
    ledger = Ledger(tmp_path / "breakers.sqlite")
    return CircuitBreakerManager(ledger), ledger

def _save_open(ledger: Ledger, keys: list[str]) -> None:
    for key in keys:
        ledger.save_breaker(CircuitBreakerRecord(key=key, state=BreakerState.OPEN, failure_kind=FailureKind.CRASH))

def test_half_open_different_failure_kind_reopens_never_closes(tmp_path) -> None:
    breakers, ledger = _breakers(tmp_path)
    key = "mode:codex:1.0:write"
    opened = breakers.record_failure(key=key, failure_kind=FailureKind.RATE_LIMITED, reason="429 too many requests")
    assert opened.state == BreakerState.OPEN and opened.cooldown_until is not None
    opened.cooldown_until = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
    ledger.save_breaker(opened)
    assert breakers.evaluate(key).state == BreakerState.HALF_OPEN
    reopened = breakers.record_failure(key=key, failure_kind=FailureKind.CRASH, reason="worker crashed")
    assert reopened.state == BreakerState.OPEN, "HALF_OPEN + different FailureKind must never CLOSE the breaker"
    assert reopened.failure_kind == FailureKind.CRASH and reopened.cooldown_until is not None

def test_classifier_json_and_exit_zero_hygiene() -> None:
    json_kind, _ = classify_failure(
        exit_code=1, stdout_text='{"type":"tool_result","content":"HTTP 401 429"}\n', stderr_text="",
    )
    assert json_kind == FailureKind.CRASH
    bare, _ = classify_failure(exit_code=0, stdout_text="", stderr_text="warn: issue 401 skipped")
    assert bare == FailureKind.NONE
    explicit, _ = classify_failure(
        exit_code=0, stdout_text="", stderr_text="authentication failed; please run claude login",
    )
    assert explicit == FailureKind.AUTH_EXPIRED

def test_idle_timeout_classifies_and_opens_with_120s_cooldown(tmp_path) -> None:
    kind, _ = classify_failure(exit_code=1, stdout_text="", stderr_text="", timed_out_reason="idle_timeout")
    assert kind == FailureKind.IDLE_TIMEOUT
    breakers, _ = _breakers(tmp_path)
    key = "mode:codex:1.0:write"
    first = breakers.record_failure(key=key, failure_kind=FailureKind.IDLE_TIMEOUT, reason="tool idle timeout")
    assert first.state == BreakerState.CLOSED and first.cooldown_until is None
    second = breakers.record_failure(key=key, failure_kind=FailureKind.IDLE_TIMEOUT, reason="tool idle timeout")
    assert second.state == BreakerState.OPEN and second.failure_kind == FailureKind.IDLE_TIMEOUT
    assert second.cooldown_until is not None, "IDLE_TIMEOUT must never open with cooldown_until=None"
    until = datetime.fromisoformat(second.cooldown_until.replace("Z", "+00:00"))
    assert 100 <= (until - datetime.now(timezone.utc)).total_seconds() <= 130

def test_reset_matches_precise_structured_prefixes(tmp_path) -> None:
    breakers, ledger = _breakers(tmp_path)
    _save_open(ledger, [
        "mode:codex:1.0:write", "mode:codex-corp:1.0:write", "mode:other:1.0:write",
        "channel:openai:default", "account:openai:default", "model:openai:default#x",
        "channel:openai-alt:default", "channel:openai2:default",
    ])
    assert set(breakers.reset("codex")) == {"mode:codex:1.0:write"}
    assert {record.key for record in ledger.list_breakers()} == {
        "mode:codex-corp:1.0:write", "mode:other:1.0:write", "channel:openai:default",
        "account:openai:default", "model:openai:default#x", "channel:openai-alt:default",
        "channel:openai2:default",
    }
    assert set(breakers.reset("openai")) == {
        "channel:openai:default", "account:openai:default", "model:openai:default#x",
    }
    remaining = {record.key for record in ledger.list_breakers()}
    assert remaining == {
        "mode:codex-corp:1.0:write", "mode:other:1.0:write",
        "channel:openai-alt:default", "channel:openai2:default",
    }
    assert set(breakers.reset("all")) == remaining
    assert ledger.list_breakers() == []
