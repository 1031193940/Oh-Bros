"""Executable Phase 1 contracts. Resolve new exports at test time so the baseline collects."""

import importlib
import json
import os
import socket
import subprocess
import sys
import threading
import time
from dataclasses import is_dataclass
from datetime import datetime
from types import SimpleNamespace

import pytest

from oh_bros import mcp_server, runner
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.contracts import AccessMode, BreakerState, FailureKind, TaskBrief, TaskState
from oh_bros.discovery import engine as discovery
from oh_bros.execution import process_tree, watchdog
from oh_bros.paths import resolve_paths
from oh_bros.routing.circuit_breaker import mode_breaker_key
from oh_bros.storage.sqlite_ledger import Ledger
from test_tier_routing_and_concurrency import _tri_agent
from test_wave2b_runner_review_spec import RUN, _prepare, _project, _set_result
from test_windows_sandbox_policy import _RecordedWorker, _agent


def _export(name):
    module = importlib.import_module("oh_bros.execution.liveness")
    return getattr(module, name) if hasattr(module, name) else getattr(process_tree, name)


def _sample(*, root=0.0, child=0.0, io=0, size=0, tcp=False):
    return _export("ProcessLivenessSample")(
        source="fixture", reliable=True, tree_cpu_s=root + child, root_cpu_s=root,
        tree_io_bytes=io, root_io_bytes=0, total_processes=2, active_processes=2,
        tcp_established=tcp, worktree_sig=(1, 100, size),
    )


@pytest.fixture
def clock(monkeypatch):
    origin = time.monotonic() + 1
    clock = SimpleNamespace(seconds=0)
    monkeypatch.setattr(watchdog, "time", SimpleNamespace(monotonic=lambda: origin + clock.seconds))
    return clock


def _watch(*, tool=False, **kwargs):
    wd = watchdog.ActivityWatchdog(1000, 300, 420, **kwargs)
    wd.mark_event(event_type="tool_start" if tool else "other")
    return wd


def _hit(wd, verdict, attribution, reason="idle_timeout"):
    assert wd.check() == (True, reason)
    assert (wd.verdict, wd.attribution) == (verdict, attribution)
    diag = wd.diagnostics()
    assert (diag["verdict"], diag["attribution"]) == (verdict, attribution)


def test_dead_tool_ignores_established_tcp(clock):
    wd = _watch(tool=True)
    for clock.seconds in (0, 89, 90, 99):
        wd.record_sample(_sample(tcp=True))
        assert not wd.check()[0]
        if clock.seconds >= 90:
            assert wd.state == "suspect"
        else:
            assert wd.state != "suspect"
    clock.seconds = 100
    _hit(wd, "dead_tool_hang", "agent_tool")


def test_consecutive_root_only_cpu_hits_spin_budget(clock):
    clock.seconds = -1
    wd = _watch(spin_budget_s=30)
    wd.record_sample(_sample())
    clock.seconds = 0
    wd.mark_event(event_type="tool_start")
    for tick in range(31):
        clock.seconds = tick
        wd.record_sample(_sample(root=0.25 * (tick + 1)))
        if tick < 30:
            assert not wd.check()[0]
    _hit(wd, "tool_spin", "agent_behavior")


@pytest.mark.parametrize("signal", ["child", "io", "size"])
def test_tool_work_survives_only_to_active_ceiling(clock, signal):
    wd = _watch(tool=True)
    for tick in range(0, 481, 10):
        clock.seconds = tick
        step = {"child": 0.25, "io": 65536, "size": 1}[signal]
        wd.record_sample(_sample(**{signal: (tick // 10) * step}))
        if tick < 480:
            assert not wd.check()[0]
    _hit(wd, "active_work_ceiling", "agent_tool")


@pytest.mark.parametrize(("effort", "ceiling"), [("xhigh", 660), ("high", 540), ("low", 420)])
@pytest.mark.parametrize("tcp", [True, None])
def test_remote_wait_uses_effort_ceiling_and_suspect_window(clock, effort, ceiling, tcp):
    wd = _watch(effort=effort)
    for clock.seconds in (0, 120, 130, ceiling - 1, ceiling, ceiling + 9):
        wd.record_sample(_sample(tcp=tcp))
        assert not wd.check()[0]
        if clock.seconds >= ceiling:
            assert wd.state == "suspect"
    clock.seconds = ceiling + 10
    _hit(wd, "model_wait_no_progress", "environment")


@pytest.mark.parametrize("jitter", [0, 0.019])
def test_dead_reasoning_with_no_tcp_or_meaningful_local_work(clock, jitter):
    wd = _watch()
    for tick in range(0, 131, 5):
        clock.seconds = tick
        wd.record_sample(_sample(root=jitter * (tick // 5)))
        if tick < 130:
            assert not wd.check()[0]
            if tick >= 120:
                assert wd.state == "suspect"
    _hit(wd, "dead_reasoning_hang", "agent_environment")


@pytest.mark.parametrize("tool", [False, True])
def test_buffered_worker_novel_stderr_buys_time_only_to_ceiling(clock, tool):
    wd = _watch(tool=tool, buffers_tool_start=tool)
    wd.record_sample(_sample())
    for clock.seconds, line in zip((100, 200, 300, 400, 431, 500, 539, 540),
                                  ("planning", "reading", "resolving", "compiling", "testing",
                                   "inspecting", "checking", "writing"), strict=True):
        wd.mark_stderr(line)
        if clock.seconds < 540:
            assert not wd.check()[0]
    assert wd.check() == (True, "idle_timeout")
    assert wd.verdict == "active_work_ceiling"


@pytest.mark.parametrize("vary_digits", [False, True])
def test_spinner_cannot_keep_model_wait_alive(clock, vary_digits):
    wd = _watch()
    wd.record_sample(_sample())
    for tick in range(0, 131, 10):
        clock.seconds = tick
        wd.mark_stderr(f"waiting for batch {tick if vary_digits else 0}")
        if tick < 130:
            assert not wd.check()[0]
    _hit(wd, "dead_reasoning_hang", "agent_environment")


def test_total_deadline_wins_over_active_work(clock):
    wd = watchdog.ActivityWatchdog(50, 300, 420)
    wd.mark_event(event_type="tool_start")
    clock.seconds = 50
    wd.mark_stderr("still working")
    _hit(wd, "total_deadline", "task_budget", "timeout")


def test_anonymous_tool_end_clears_all_outstanding_ids():
    wd = watchdog.ActivityWatchdog(900, 300, 420)
    for call_id in ("outer", "inner"):
        wd.mark_event(event_type="tool_start", call_id=call_id)
    assert wd.active_call_ids == {"outer", "inner"}
    wd.mark_event(event_type="tool_end", call_id=None)
    assert not wd.active_call_ids and wd.in_tool_call is False


def _mcp_task(tmp_path, monkeypatch, **params):
    monkeypatch.setattr(discovery.DiscoveryEngine, "discover", lambda *a, **kw: [_tri_agent()])
    root = _project(tmp_path)
    result = json.loads(mcp_server.oh_bros_prepare(
        run_id=RUN, request_id="request", project_root=str(root), goal="Inspect", tier="fast", **params,
    ))
    assert result["ok"], result
    return Ledger(resolve_paths().db_path), result


@pytest.mark.parametrize("overrides", [{}, {"tool_idle_timeout_s": 37, "reasoning_timeout_s": 79}])
def test_prepare_persists_optional_timeouts(tmp_path, monkeypatch, overrides):
    ledger, result = _mcp_task(tmp_path, monkeypatch, **overrides)
    stored = TaskBrief.model_validate_json(ledger.get_task(result["task_id"])["brief_json"])
    expected = TaskBrief(goal="defaults", **overrides)
    assert (stored.tool_idle_timeout_s, stored.reasoning_timeout_s) == (
        expected.tool_idle_timeout_s, expected.reasoning_timeout_s,
    )


@pytest.mark.parametrize("kind", [FailureKind.IDLE_TIMEOUT, FailureKind.TIMEOUT])
def test_timeout_reroute_preserves_tier_and_last_healthy_family(tmp_path, monkeypatch, kind):
    ledger, prepared = _mcp_task(tmp_path, monkeypatch, exclude_families=["unrelated"])
    tid = prepared["task_id"]
    _set_result(ledger, tid, {"failure_kind": kind.value})
    result = json.loads(mcp_server.oh_bros_decide(
        RUN, tid, prepared["revision"], "reroute", rework_reason="retry interrupted work",
    ))
    assert result["ok"], result
    stored = TaskBrief.model_validate_json(ledger.get_task(tid)["brief_json"])
    assert result["tier"] == stored.tier == "fast"
    assert stored.exclude_families == ["unrelated"]
    assert isinstance(result.get("diversity_warning"), str) and result["diversity_warning"].strip()


@pytest.mark.parametrize("kind", [FailureKind.IDLE_TIMEOUT, FailureKind.TIMEOUT])
def test_timeout_failure_signature_is_empty(kind):
    assert runner.compute_failure_signature(
        failure_kind=kind, checks=[], newly_failed_cases=[], test_tampering=False, scope_violations=[],
        revert_failures=[], reparse_violations=[], head_moved=False,
    ) == ""


class _ForcedWatchdog(watchdog.ActivityWatchdog):
    """Inject a terminal diagnosis at the runner boundary after any required tool event."""
    forced = "dead_tool_hang"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.tool_seen = threading.Event()
        self.verdict = self.attribution = None

    def mark_event(self, *, event_type="other", call_id=None):
        super().mark_event(event_type=event_type, call_id=call_id)
        if event_type == "tool_start":
            self.tool_seen.set()

    def check(self):
        if self.forced == "dead_tool_hang":
            assert self.tool_seen.wait(2), "runner did not consume the tool-start event"
        self.verdict = self.forced
        self.attribution = {"dead_tool_hang": "agent_tool", "total_deadline": "task_budget",
                            "model_wait_no_progress": "environment"}[self.forced]
        return True, "timeout" if self.forced == "total_deadline" else "idle_timeout"

    def diagnostics(self):
        return {"verdict": self.verdict, "attribution": self.attribution,
                "phase": "tool_wait" if self.in_tool_call else "model_wait", "silent_s": 100.0,
                "tcp_established": False, "cpu_delta_s": 0.0, "io_delta_bytes": 0}


class _Worker(_RecordedWorker):
    def terminate_tree(self, grace_s=3):
        super().terminate_tree()


@pytest.mark.parametrize(("agent_id", "family"), [("codex", "openai"), ("kimi-code", "moonshot")])
@pytest.mark.parametrize(("verdict", "kind"), [
    ("model_wait_no_progress", FailureKind.IDLE_TIMEOUT),
    ("total_deadline", FailureKind.TIMEOUT),
])
def test_runner_counts_distinct_tasks_without_poisoning_channel(tmp_path, monkeypatch, verdict, kind, agent_id, family):
    project = _project(tmp_path)
    agent = _agent(agent_id).model_copy(update={"adapter": "codex", "family": family})
    monkeypatch.setattr(_ForcedWatchdog, "forced", verdict)
    monkeypatch.setattr(runner, "ActivityWatchdog", _ForcedWatchdog)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _Worker([], waiting=True))
    brief = TaskBrief(goal="Wait", access=AccessMode.READ_ONLY)
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    ledger.save_agent_record(agent)
    tids = []
    for i in range(3):
        row, _ = ledger.prepare_task(run_id=RUN, request_id=f"wait-{i}", project_root=str(project), brief=brief,
                                     agent_id=agent_id, family=family, model="test-model", effort="high")
        tids.append(row["task_id"])
    for index, tid in enumerate([tids[0], tids[0], tids[0], tids[1], tids[2]]):
        result = runner.execute_task(tid, paths=paths)
        assert result.observed.failure_kind == kind
        assert ledger.get_task(tid)["failure_streak"] == 0
        records = ledger.list_breakers()
        assert all(r.state == BreakerState.CLOSED and r.retry_count == 0 for r in records
                   if r.key.startswith(("channel:", "mode:", "account:")))
        opened = [r for r in records if r.key == f"liveness:{agent_id}:1.2.3:test-model:high" and r.state == BreakerState.OPEN]
        assert len(opened) == int(verdict != "total_deadline" and index == 4)
    if verdict != "total_deadline":
        assert _cooldown(opened[0]) == pytest.approx(300, abs=2)


def _cooldown(record):
    assert record.opened_at and record.cooldown_until
    return (datetime.fromisoformat(record.cooldown_until) - datetime.fromisoformat(record.opened_at)).total_seconds()


@pytest.mark.parametrize(("timeout", "idle_floor"), [(25, 20), (50, 30)])
def test_l3_probe_timeout_has_bounded_mode_cooldown(tmp_path, monkeypatch, timeout, idle_floor):
    settings = {}

    class ProbeTimeout(watchdog.ActivityWatchdog):
        def __init__(self, **kwargs):
            settings.update(kwargs)
            super().__init__(**kwargs)

        def check(self):
            self.verdict, self.attribution = "dead_tool_hang", "agent_tool"
            return True, "idle_timeout"

    monkeypatch.setattr(discovery, "ActivityWatchdog", ProbeTimeout)
    monkeypatch.setattr(discovery, "spawn_managed_process", lambda *a, **kw: _Worker([], waiting=True))
    engine = discovery.DiscoveryEngine(Ledger(resolve_paths().db_path))
    agent = _agent("codex")
    for _ in range(2):
        res = engine._exec_probe(argv=["unused"], cwd=tmp_path, stdin_bytes=b"", timeout_s=timeout, env={},
                                 adapter=CodexAdapter(), mode="write", sandbox_mode="native", nonce="abc",
                                 shell_probe=True, read_probe=False)
        assert not res.passed
        engine._apply_probe_outcome(agent, agent.version, "write", res)
        rec = engine.breakers.evaluate(mode_breaker_key("codex", agent.version, "write"))
        if rec.state == BreakerState.OPEN:
            break
    assert (rec.state, rec.failure_kind) == (BreakerState.OPEN, FailureKind.IDLE_TIMEOUT)
    assert _cooldown(rec) == pytest.approx(120, abs=2)
    assert settings["tool_idle_timeout_s"] == idle_floor


@pytest.mark.parametrize(("access", "hang_again", "spawns", "state"), [
    (AccessMode.READ_ONLY, False, 2, TaskState.SUCCEEDED),
    (AccessMode.READ_ONLY, True, 2, TaskState.INTERRUPTED),
    (AccessMode.WRITE, False, 1, TaskState.INTERRUPTED),
])
def test_auto_resume_and_persisted_liveness(tmp_path, monkeypatch, access, hang_again, spawns, state):
    brief = TaskBrief(goal="Inspect", access=access, write_scope=["src/app.py"], timeout_s=900)
    agent = _agent("codex")
    agent.capabilities.append("resume")
    paths, _, tid = _prepare(_project(tmp_path), brief, "resume", agent=agent)
    calls = []
    sid = "session-abc"

    def spawn(argv, *, cwd, **kw):
        calls.append((argv, cwd))
        assert len(calls) <= 2, "unbounded auto-resume"
        if len(calls) == 1 or hang_again:
            return _Worker([{"type": "thread.started", "thread_id": sid},
                            {"type": "item.started", "item": {"type": "command_execution", "id": "call"}}],
                           waiting=True)
        return _Worker([{"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone"}},
                        {"type": "turn.completed"}])

    monkeypatch.setattr(runner, "ActivityWatchdog", _ForcedWatchdog)
    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    result = runner.execute_task(tid, paths=paths)
    assert len(calls) == spawns and result.state == state, result.observed.failure_detail
    assert "resume" not in calls[0][0]
    if spawns == 2:
        argv, cwd = calls[1]
        assert "resume" in argv and sid in argv and cwd == calls[0][1]
    diag = result.observed.liveness_diagnostics
    assert diag["auto_resumed"] is (spawns == 2)
    assert {"verdict", "attribution", "phase", "silent_s", "tcp_established", "cpu_delta_s", "io_delta_bytes"} <= diag.keys()
    attempt = paths.runs_dir / RUN / "tasks" / tid / f"a{result.attempt}"
    live = json.loads((attempt / "live_state.json").read_text(encoding="utf-8"))["liveness"]
    assert live["phase"]
    if state == TaskState.INTERRUPTED:
        assert result.observed.failure_kind == FailureKind.IDLE_TIMEOUT
        assert diag["verdict"] == live["verdict"] == "dead_tool_hang"
        assert diag["attribution"] == "agent_tool"


def test_readers_observe_partial_stdout_then_decode_multi_event_line(tmp_path, monkeypatch):
    brief = TaskBrief(goal="Read", access=AccessMode.READ_ONLY)
    paths, _, tid = _prepare(_project(tmp_path), brief, "chunks")
    observed = {}
    stderr_lines = []

    class Tap(watchdog.ActivityWatchdog):
        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            observed.update(wd=self, before=self.last_event_at)

        def mark_stderr(self, text):
            stderr_lines.append(text.strip())
            super().mark_stderr(text)

    # Withhold the newline until the watchdog sees bytes, even if readline() would block.
    read_fd, write_fd = os.pipe()
    err_read, err_write = os.pipe()
    with (os.fdopen(read_fd, "rb") as out, os.fdopen(write_fd, "wb", 0) as writer,
          os.fdopen(err_read, "rb") as err, os.fdopen(err_write, "wb", 0) as err_writer):
        class Partial(_Worker):
            def poll(self):
                if self.popen.returncode is None:
                    active = observed["wd"].last_event_at > observed["before"]
                    if active or time.monotonic() >= observed["deadline"]:
                        observed["partial_active"] = active
                        err_writer.write(b"Loading configuration\nResolving imports\n")
                        err_writer.close()
                        writer.write(b'tch"}\n')
                        writer.close()
                        self.popen.returncode = 0
                return self.popen.returncode

        def spawn(*a, **kw):
            worker = Partial([], waiting=True)
            worker.popen.stdout, worker.popen.stderr = out, err
            observed["deadline"] = time.monotonic() + 2
            writer.write(b'{"type":"ba')
            return worker

        original = CodexAdapter.parse_event_line

        def parse(adapter, line):
            if json.loads(line)["type"] == "batch":
                return [original(adapter, json.dumps({"type": "item.started",
                        "item": {"type": "command_execution", "id": cid}})) for cid in ("a", "b")]
            return original(adapter, line)

        monkeypatch.setattr(CodexAdapter, "parse_event_line", parse)
        monkeypatch.setattr(runner, "ActivityWatchdog", Tap)
        monkeypatch.setattr(runner, "spawn_managed_process", spawn)
        result = runner.execute_task(tid, paths=paths)
    assert observed["partial_active"], "stdout activity must arrive before the JSONL delimiter"
    assert result.observed.tool_use_count == 2
    assert stderr_lines == ["Loading configuration", "Resolving imports"]


def test_runner_samples_only_after_stdout_silence(tmp_path, monkeypatch):
    paths, _, tid = _prepare(_project(tmp_path), TaskBrief(goal="Wait quietly"), "sampling")
    now = time.monotonic()
    calls = []

    def sleep(seconds):
        nonlocal now
        now += seconds

    def sample(mp, **kwargs):
        calls.append(now - started)
        return _sample(tcp=True)

    class QuietWorker(_Worker):
        def poll(self):
            assert time.monotonic() - started < 3, "runner did not advance the simulated clock"
            return 0 if now - started >= 38 else super().poll()

    fake_time = SimpleNamespace(monotonic=lambda: now, sleep=sleep)
    for owner in (runner, watchdog):
        monkeypatch.setattr(owner, "time", fake_time)
    for owner in (importlib.import_module("oh_bros.execution.liveness"), process_tree, runner):
        if hasattr(owner, "sample_process_tree"):
            monkeypatch.setattr(owner, "sample_process_tree", sample)
    worker = QuietWorker([], waiting=True)
    worker.pid = worker.popen.pid = 12345
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: worker)
    started = now
    runner.execute_task(tid, paths=paths)
    assert calls == pytest.approx([15, 25, 35], abs=1)


def test_sampler_degrades_on_os_error(tmp_path):
    class Denied(process_tree.ManagedProcess):
        @property
        def pid(self):
            raise PermissionError("process accounting denied")

    mp = Denied(SimpleNamespace(pid=2**31 - 1))
    sample = _export("sample_process_tree")(mp, work_dir=tmp_path, check_tcp=True)
    assert isinstance(sample, _export("ProcessLivenessSample")) and is_dataclass(sample)
    assert sample.reliable is False and sample.tcp_established is None


def test_real_descendant_cpu_socket_and_worktree_delta(tmp_path):
    sample = _export("sample_process_tree")
    python = getattr(sys, "_base_executable", sys.executable)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.settimeout(8)
        # The managed root waits. Only its child owns the socket, spends CPU and writes the file.
        child = (
            "import socket,time,pathlib\n"
            f"s=socket.create_connection({listener.getsockname()!r}, timeout=8)\n"
            "s.recv(1)\n"
            f"end=time.process_time()+{1.1 if sys.platform == 'darwin' else 0.35}\n"
            "while time.process_time()<end: pass\n"
            "pathlib.Path('result').write_bytes(b'abc')\n"
            "s.sendall(b'!')\ns.recv(1)\n"
        )
        parent = f"import subprocess,sys; subprocess.run([sys.executable,'-c',{child!r}],check=True)"
        mp = process_tree.spawn_managed_process([python, "-c", parent], cwd=tmp_path,
                                                stdout_target=subprocess.DEVNULL, stderr_target=subprocess.DEVNULL)
        try:
            conn, _ = listener.accept()
            with conn:
                conn.settimeout(8)
                before = sample(mp, work_dir=tmp_path, check_tcp=True)
                conn.sendall(b"+")
                assert conn.recv(1) == b"!"
                after = sample(mp, work_dir=tmp_path)
                assert isinstance(after, _export("ProcessLivenessSample")) and after.reliable
                if sys.platform != "darwin" or before.tcp_established is not None:
                    assert before.tcp_established is True
                child_cpu = (after.tree_cpu_s - after.root_cpu_s) - (before.tree_cpu_s - before.root_cpu_s)
                assert child_cpu >= 0.25
                assert after.active_processes >= 2
                assert before.worktree_sig is not None and after.worktree_sig is not None
                count, _, size = before.worktree_sig
                assert (after.worktree_sig[0], after.worktree_sig[2]) == (count + 1, size + 3)
        finally:
            mp.terminate_tree()
            mp.close()
