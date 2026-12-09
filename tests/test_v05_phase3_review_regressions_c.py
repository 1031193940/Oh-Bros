"""Targeted regressions for Codex Part B Round-1 blind review findings (v0.5 Phase 3)."""

from __future__ import annotations

import functools
import json
import os
import sys
import threading
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

from oh_bros import runner
from oh_bros.contracts import AccessMode, AgentRecord, FailureKind, TaskBrief, TaskState
from oh_bros.execution import acp_bridge as acp
from oh_bros.execution.acp_bridge import (
    ACPClientSession,
    ACPTransportKey,
    ACPTransportPool,
    ACPTurnResult,
    close_default_acp_transport_pool,
    get_default_acp_transport_pool,
    run_acp_turn,
)
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE
from oh_bros.execution.watchdog import ActivityWatchdog
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.ui import service
from oh_bros.ui.live_state import LiveActivityTracker

_PERSISTENT_PEER = """
import json, os, sys
counter = 0
sid = ""
option = {}
mode_script = os.environ.get("ACP_TEST_MODE", "normal")
for line in sys.stdin:
    req = json.loads(line)
    method = req.get("method")
    params = req.get("params") or {}
    with open("wire.jsonl", "a", encoding="utf-8") as log:
        log.write(json.dumps({"method": method, "sid": params.get("sessionId")}) + "\\n")
    if method == "initialize":
        result = {
            "protocolVersion": 1,
            "agentCapabilities": {"sessionCapabilities": {"resume": {}, "close": {}}},
        }
        print(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": result}), flush=True)
    elif method in ("session/new", "session/resume"):
        counter += 1
        sid = params.get("sessionId") or f"sid-{counter}"
        option = {
            "id": "mode",
            "type": "select",
            "name": "mode",
            "currentValue": "plan",
            "options": [{"value": "default", "name": "default"}],
        }
        result = {"sessionId": sid, "configOptions": [option]}
        print(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": result}), flush=True)
    elif method == "session/set_config_option":
        assert params["sessionId"] == sid
        option["currentValue"] = params["value"]
        result = {"configOptions": [option]}
        print(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": result}), flush=True)
    elif method == "session/prompt":
        assert params["sessionId"] == sid
        text = params["prompt"][0]["text"]
        if mode_script == "stderr_and_perm":
            payload = json.loads(text)
            sys.stderr.write(payload["stderr"] + "\\n")
            sys.stderr.flush()
            outcomes = {}
            for idx, target in enumerate(payload.get("read_paths", [])):
                perm_id = f"perm-{counter}-{idx}"
                print(
                    json.dumps({
                        "jsonrpc": "2.0",
                        "id": perm_id,
                        "method": "session/request_permission",
                        "params": {
                            "sessionId": sid,
                            "toolCall": {
                                "toolCallId": f"tc-{counter}-{idx}",
                                "title": "Read",
                                "kind": "read",
                                "rawInput": {"file_path": target},
                            },
                            "options": [
                                {"kind": "reject_once", "name": "reject_once", "optionId": "deny"},
                                {"kind": "allow_once", "name": "allow_once", "optionId": "allow"},
                            ],
                        },
                    }),
                    flush=True,
                )
                reply = json.loads(sys.stdin.readline())
                outcomes[target] = reply["result"]["outcome"]
            reply_text = json.dumps(outcomes)
        else:
            reply_text = f"echo:{text}"
        print(
            json.dumps({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": reply_text},
                    },
                },
            }),
            flush=True,
        )
        print(
            json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": {"stopReason": "end_turn"}}),
            flush=True,
        )
    elif method == "session/close":
        if mode_script == "close_error":
            print(
                json.dumps({
                    "jsonrpc": "2.0",
                    "id": req["id"],
                    "error": {"code": -32000, "message": "close failed"},
                }),
                flush=True,
            )
        else:
            print(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": {}}), flush=True)
"""


def _wire_methods(work_dir: Path) -> list[str]:
    wire_file = work_dir / "wire.jsonl"
    if not wire_file.exists():
        return []
    return [json.loads(line)["method"] for line in wire_file.read_text(encoding="utf-8").splitlines() if line.strip()]


def _tracker(attempt_dir: Path, attempt: int) -> LiveActivityTracker:
    return LiveActivityTracker(
        attempt_dir,
        run_id="r-fix",
        task_id="t-fix",
        attempt=attempt,
        agent_id="kimi-code",
        family="moonshot",
    )


def _turn_kwargs(
    work_dir: Path,
    attempt_dir: Path,
    *,
    env: dict[str, str],
    prompt_text: str,
    attempt: int = 1,
    resume_session_id: str | None = None,
    lease_lost: threading.Event | None = None,
    watchdog: Any | None = None,
    on_poll_tick: Any | None = None,
    disable_shell_tools: bool = True,
) -> dict[str, Any]:
    attempt_dir.mkdir(parents=True, exist_ok=True)
    return {
        "binary": sys.executable,
        "work_dir": work_dir,
        "attempt_dir": attempt_dir,
        "env": env,
        "prompt_text": prompt_text,
        "access": AccessMode.READ_ONLY,
        "sandbox_mode": SANDBOX_NATIVE,
        "disable_shell_tools": disable_shell_tools,
        "model": None,
        "effort": None,
        "resume_session_id": resume_session_id,
        "watchdog": watchdog if watchdog is not None else ActivityWatchdog(15.0),
        "tracker": _tracker(attempt_dir, attempt),
        "events_file": attempt_dir / "events.ndjson",
        "stderr_file": attempt_dir / "stderr.log",
        "append_logs": False,
        "lease_lost": lease_lost if lease_lost is not None else threading.Event(),
        "on_poll_tick": on_poll_tick,
    }


def test_run_acp_turn_reuses_default_pool_and_discards_dirty(tmp_path: Path) -> None:
    close_default_acp_transport_pool()
    work_dir = tmp_path / "work"
    work_dir.mkdir()
    (work_dir / "acp").write_text(_PERSISTENT_PEER, encoding="utf-8")
    base_env = dict(os.environ)
    base_env["ACP_TEST_MODE"] = "normal"

    try:
        r1 = run_acp_turn(**_turn_kwargs(work_dir, tmp_path / "a1", env=base_env, prompt_text="first", attempt=1))
        assert r1.exit_code == 0
        assert r1.final_text == "echo:first"
        assert r1.process_warm_hit is False
        assert r1.session_resume_hit is False
        assert get_default_acp_transport_pool().size() == 1

        # Second turn with identical 6-field ACPTransportKey gets a warm hit and fresh session/new.
        r2 = run_acp_turn(**_turn_kwargs(work_dir, tmp_path / "a2", env=base_env, prompt_text="second", attempt=2))
        assert r2.exit_code == 0
        assert r2.final_text == "echo:second"
        assert r2.process_warm_hit is True
        assert r2.session_resume_hit is False
        assert get_default_acp_transport_pool().size() == 1

        # Third turn with explicit resume_session_id reuses the warm transport AND sends session/resume.
        r3 = run_acp_turn(
            **_turn_kwargs(
                work_dir,
                tmp_path / "a3",
                env=base_env,
                prompt_text="third",
                attempt=3,
                resume_session_id=r1.session_id,
            )
        )
        assert r3.exit_code == 0
        assert r3.process_warm_hit is True
        assert r3.session_resume_hit is True

        methods = _wire_methods(work_dir)
        assert methods.count("initialize") == 1
        assert methods.count("session/new") == 2
        assert methods.count("session/resume") == 1
        assert methods.count("session/close") == 3

        # Different 6-field key (disable_shell_tools flipped) must cold-start instead of reusing.
        r4 = run_acp_turn(
            **_turn_kwargs(
                work_dir,
                tmp_path / "a4",
                env=base_env,
                prompt_text="fourth",
                attempt=4,
                disable_shell_tools=False,
            )
        )
        assert r4.exit_code == 0
        assert r4.process_warm_hit is False
        assert _wire_methods(work_dir).count("initialize") == 2

        # A peer that returns a JSON-RPC error on session/close must be discarded and NOT pooled.
        close_default_acp_transport_pool()
        err_env = dict(os.environ)
        err_env["ACP_TEST_MODE"] = "close_error"
        r_err = run_acp_turn(
            **_turn_kwargs(work_dir, tmp_path / "a5", env=err_env, prompt_text="fifth", attempt=5)
        )
        assert r_err.exit_code == 0
        assert get_default_acp_transport_pool().size() == 0
    finally:
        close_default_acp_transport_pool()
        assert get_default_acp_transport_pool().size() == 0


def test_run_acp_turn_monkeypatched_session_does_not_leak_into_default_pool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    close_default_acp_transport_pool()

    class _FakeSession:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

        def run_turn(self, **kwargs: Any) -> ACPTurnResult:
            return ACPTurnResult(exit_code=0, final_text="fake-ok")

    monkeypatch.setattr(acp, "ACPClientSession", _FakeSession)
    try:
        res = run_acp_turn(**_turn_kwargs(tmp_path, tmp_path / "a1", env={}, prompt_text="hi"))
        assert res.exit_code == 0
        assert res.final_text == "fake-ok"
        assert get_default_acp_transport_pool().size() == 0
    finally:
        close_default_acp_transport_pool()


def test_rebind_attempt_isolates_logs_lease_lost_watchdog_and_attempt_dir(tmp_path: Path) -> None:
    work_dir = tmp_path / "work"
    work_dir.mkdir()
    (work_dir / "acp").write_text(_PERSISTENT_PEER, encoding="utf-8")

    attempt_a = tmp_path / "attempt_a"
    attempt_b = tmp_path / "attempt_b"
    for adir, tag in ((attempt_a, "A"), (attempt_b, "B")):
        pin = adir / "prompt_in"
        pin.mkdir(parents=True, exist_ok=True)
        (pin / "prompt.md").write_text(f"prompt-{tag}", encoding="utf-8")

    prompt_a = str((attempt_a / "prompt_in" / "prompt.md").resolve())
    prompt_b = str((attempt_b / "prompt_in" / "prompt.md").resolve())

    env = dict(os.environ)
    env["ACP_TEST_MODE"] = "stderr_and_perm"
    pool = ACPTransportPool(max_idle=2, idle_ttl_s=60.0)

    lease_a = threading.Event()
    lease_b = threading.Event()
    wd_a = ActivityWatchdog(15.0)
    wd_b = ActivityWatchdog(15.0)
    stderr_a_seen: list[str] = []
    stderr_b_seen: list[str] = []
    orig_mark_a = wd_a.mark_stderr
    orig_mark_b = wd_b.mark_stderr

    def _track_a(line: str) -> None:
        stderr_a_seen.append(line)
        orig_mark_a(line)

    def _track_b(line: str) -> None:
        stderr_b_seen.append(line)
        orig_mark_b(line)

    wd_a.mark_stderr = _track_a  # type: ignore[method-assign]
    wd_b.mark_stderr = _track_b  # type: ignore[method-assign]

    poll_a_calls = 0
    poll_b_calls = 0

    def _poll_a() -> None:
        nonlocal poll_a_calls
        poll_a_calls += 1

    def _poll_b() -> None:
        nonlocal poll_b_calls
        poll_b_calls += 1

    try:
        r1 = run_acp_turn(
            **_turn_kwargs(
                work_dir,
                attempt_a,
                env=env,
                prompt_text=json.dumps({"stderr": "stderr-turn-A", "read_paths": [prompt_a, prompt_b]}),
                attempt=1,
                lease_lost=lease_a,
                watchdog=wd_a,
                on_poll_tick=_poll_a,
            ),
            transport_pool=pool,
        )
        assert r1.exit_code == 0 and r1.process_warm_hit is False
        outcomes_a = json.loads(r1.final_text)
        assert outcomes_a[prompt_a]["optionId"] == "allow"
        assert outcomes_a[prompt_b]["optionId"] == "deny"

        # Simulate Attempt A's lease expiring AFTER Attempt A finished and returned the transport.
        lease_a.set()
        events_a_snapshot = (attempt_a / "events.ndjson").read_text(encoding="utf-8")
        stderr_a_snapshot = (attempt_a / "stderr.log").read_text(encoding="utf-8")
        poll_a_before_b = poll_a_calls
        stderr_a_count_before_b = len(stderr_a_seen)

        r2 = run_acp_turn(
            **_turn_kwargs(
                work_dir,
                attempt_b,
                env=env,
                prompt_text=json.dumps({"stderr": "stderr-turn-B", "read_paths": [prompt_a, prompt_b]}),
                attempt=2,
                lease_lost=lease_b,
                watchdog=wd_b,
                on_poll_tick=_poll_b,
            ),
            transport_pool=pool,
        )
        assert r2.exit_code == 0
        assert r2.process_warm_hit is True
        outcomes_b = json.loads(r2.final_text)
        # Attempt B MUST allow its own attempt_b/prompt_in and REJECT Attempt A's attempt_a/prompt_in.
        assert outcomes_b[prompt_a]["optionId"] == "deny"
        assert outcomes_b[prompt_b]["optionId"] == "allow"

        # Attempt A's logs, poll callback, and watchdog must be completely untouched by Attempt B.
        assert (attempt_a / "events.ndjson").read_text(encoding="utf-8") == events_a_snapshot
        assert (attempt_a / "stderr.log").read_text(encoding="utf-8") == stderr_a_snapshot
        assert poll_a_calls == poll_a_before_b
        assert len(stderr_a_seen) == stderr_a_count_before_b
        assert poll_b_calls >= 1

        # Attempt B's own logs and watchdog must capture Attempt B's output cleanly.
        assert "stderr-turn-B" in (attempt_b / "stderr.log").read_text(encoding="utf-8")
        assert "stderr-turn-A" not in (attempt_b / "stderr.log").read_text(encoding="utf-8")
        assert any("stderr-turn-B" in line for line in stderr_b_seen)
        assert (attempt_b / "events.ndjson").read_text(encoding="utf-8").strip() != ""
    finally:
        pool.close_all()


def test_detach_session_jsonrpc_error_marks_dirty(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    session = ACPClientSession(
        binary="fixture",
        work_dir=tmp_path,
        attempt_dir=tmp_path,
        env={},
        access=AccessMode.READ_ONLY,
        sandbox_mode=SANDBOX_NATIVE,
        disable_shell_tools=True,
        watchdog=Mock(),
        tracker=Mock(),
        events_file=tmp_path / "events.ndjson",
        stderr_file=tmp_path / "stderr.log",
        append_logs=False,
        lease_lost=threading.Event(),
    )
    session._transport_opened = True
    session._mp = Mock(poll=Mock(return_value=None))
    session._session_id = "sid-1"
    monkeypatch.setattr(
        session,
        "_call_rpc",
        lambda method, params, **kw: (
            {"jsonrpc": "2.0", "id": 7, "error": {"code": -32000, "message": "close rejected"}},
            "ok",
        ),
    )

    assert session.detach_session() is False
    assert session._transport_dirty is True
    assert session.is_transport_alive() is False


def test_is_transport_alive_false_on_stdout_eof_with_non_empty_queue(tmp_path: Path) -> None:
    session = ACPClientSession(
        binary="fixture",
        work_dir=tmp_path,
        attempt_dir=tmp_path,
        env={},
        access=AccessMode.READ_ONLY,
        sandbox_mode=SANDBOX_NATIVE,
        disable_shell_tools=True,
        watchdog=Mock(),
        tracker=Mock(),
        events_file=tmp_path / "events.ndjson",
        stderr_file=tmp_path / "stderr.log",
        append_logs=False,
        lease_lost=threading.Event(),
    )
    session._transport_opened = True
    session._mp = Mock(poll=Mock(return_value=None))
    assert session.is_transport_alive() is True

    # Simulate _stdout_reader finally: setting _stdout_eof AND enqueueing None sentinel.
    session._stdout_eof.set()
    session._msg_queue.put(None)
    assert not session._msg_queue.empty()
    assert session.is_transport_alive() is False


def test_open_transport_closes_live_dirty_mp_before_respawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = ACPClientSession(
        binary="fixture",
        work_dir=tmp_path,
        attempt_dir=tmp_path,
        env={},
        access=AccessMode.READ_ONLY,
        sandbox_mode=SANDBOX_NATIVE,
        disable_shell_tools=True,
        watchdog=Mock(),
        tracker=Mock(),
        events_file=tmp_path / "events.ndjson",
        stderr_file=tmp_path / "stderr.log",
        append_logs=False,
        lease_lost=threading.Event(),
    )
    old_mp = Mock()
    old_mp.poll.return_value = None
    old_mp.popen = Mock(pid=111, stdin=None)
    new_mp = Mock()
    new_mp.poll.return_value = None
    new_mp.popen = Mock(pid=222, stdin=None)

    session._mp = old_mp
    session._transport_opened = True
    session._transport_dirty = True

    monkeypatch.setattr(acp, "spawn_managed_process", lambda *a, **kw: new_mp)
    for name in ("_stdin_writer", "_stdout_reader", "_stderr_reader"):
        monkeypatch.setattr(session, name, lambda: None)
    monkeypatch.setattr(session, "_call_rpc", lambda method, params, **kw: ({"result": {"protocolVersion": 1}}, "ok"))

    ok, reason = session.open_transport()
    try:
        assert ok is True, reason
        old_mp.terminate_tree.assert_called_once()
        old_mp.close.assert_called_once()
        assert session._mp is new_mp
    finally:
        session.close(force_kill=True)


def test_pool_release_deduplicates_and_rejects_wrong_key() -> None:
    pool = ACPTransportPool(max_idle=4, idle_ttl_s=120.0)
    key_a = ACPTransportKey("bin", "/dir/a", "env-a", "read_only", "native", True)
    key_b = ACPTransportKey("bin", "/dir/b", "env-b", "read_only", "native", True)

    def _make_mock() -> Mock:
        return Mock(is_transport_alive=Mock(return_value=True), close=Mock())

    # 1. Double release of an already-pooled session is rejected without duplication.
    s1, hit = pool.acquire(key_a, _make_mock)
    assert hit is False
    assert pool.release(key_a, s1, healthy=True) is True
    assert pool.size() == 1
    assert pool.release(key_a, s1, healthy=True) is False
    assert pool.size() == 1
    assert s1.close.called is False

    # 2. Releasing a checked-out session under a DIFFERENT key closes/discards it and refuses cross-bucket insert.
    s1_again, hit2 = pool.acquire(key_a, _make_mock)
    assert hit2 is True and s1_again == s1 and s1_again is not s1
    assert pool.release(key_b, s1_again, healthy=True) is False
    assert pool.size() == 0
    assert s1.close.called is True

    # 3. External session (not acquired from pool) can still be released once, and duplicate release is rejected.
    ext = _make_mock()
    assert pool.release(key_a, ext, healthy=True) is True
    assert pool.size() == 1
    assert pool.release(key_a, ext, healthy=True) is False
    assert pool.release(key_b, ext, healthy=True) is False
    assert pool.size() == 1

    pool.close_all()
    assert pool.size() == 0
    assert ext.close.called is True


def _prepare_cli_resume_task(tmp_path: Path, *, request_id: str) -> tuple[Any, Ledger, str]:
    project = tmp_path / "proj"
    project.mkdir(parents=True, exist_ok=True)
    (project / "app.txt").write_text("hello", encoding="utf-8")
    (project / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    agent = AgentRecord(
        agent_id="codex",
        adapter="codex",
        display_name="Codex",
        family="openai",
        vendor="openai",
        selected_binary=sys.executable,
        capabilities=["code_read", "code_write", "resume"],
    )
    ledger.save_agent_record(agent)
    brief = TaskBrief(
        goal="Inspect app.txt",
        access=AccessMode.READ_ONLY,
        session_mode="resume",
        resume_session_id="sid-resume-1",
    )
    row, _ = ledger.prepare_task(
        run_id="r-cli-resume",
        request_id=request_id,
        project_root=str(project),
        brief=brief,
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    return paths, ledger, str(row["task_id"])


def test_runner_cli_session_resume_hit_false_on_spawn_error_and_prestart_lease_loss(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Case 1: spawn_managed_process raises -> crash-repaired attempt MUST record session_resume_hit=False.
    paths, ledger, tid1 = _prepare_cli_resume_task(tmp_path, request_id="spawn-err")
    monkeypatch.setattr(
        runner,
        "spawn_managed_process",
        Mock(side_effect=OSError("binary failed to spawn")),
    )
    with pytest.raises(OSError, match="binary failed to spawn"):
        runner.execute_task(tid1, paths=paths)
    row1 = ledger.get_task(tid1)
    assert row1 is not None
    assert row1["state"] == TaskState.INTERRUPTED.value
    obs1 = json.loads(row1["result_json"])["observed"]
    assert obs1["phase_timings"].get("session_resume_hit") is False
    (phase1,) = ledger.get_attempt_phases(tid1, 1)
    assert phase1["session_resume_hit"] == 0

    # Case 2: lease_lost fires before process starts -> spawn skipped and session_resume_hit MUST remain False.
    paths2, ledger2, tid2 = _prepare_cli_resume_task(tmp_path, request_id="lease-lost")
    captured_lease_lost: list[threading.Event] = []
    real_start_hb = runner._start_heartbeat

    def _capture_hb(*args: Any, **kwargs: Any):
        stop_ev, hb_thread, lease_ev = real_start_hb(*args, **kwargs)
        captured_lease_lost.append(lease_ev)
        return stop_ev, hb_thread, lease_ev

    monkeypatch.setattr(runner, "_start_heartbeat", _capture_hb)
    spawn_spy = Mock(side_effect=AssertionError("spawn_managed_process must not run after lease_lost"))
    monkeypatch.setattr(runner, "spawn_managed_process", spawn_spy)

    adapter_cls = type(runner.get_adapter("codex"))
    real_build = adapter_cls.build_invocation

    @functools.wraps(real_build)
    def _build_and_lose_lease(self: Any, *args: Any, **kwargs: Any):
        spec = real_build(self, *args, **kwargs)
        assert captured_lease_lost
        captured_lease_lost[-1].set()
        return spec

    monkeypatch.setattr(adapter_cls, "build_invocation", _build_and_lose_lease)

    res2 = runner.execute_task(tid2, paths=paths2)
    assert res2.state == TaskState.INTERRUPTED
    assert res2.observed.failure_kind == FailureKind.CANCELLED
    assert spawn_spy.called is False
    assert res2.observed.phase_timings.get("session_resume_hit") is False
    (phase2,) = ledger2.get_attempt_phases(tid2, res2.attempt)
    assert phase2["session_resume_hit"] == 0


def test_ui_service_phase_timings_isolation_overflow_and_bool_parsing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(service.DiscoveryEngine, "discover", lambda *args, **kwargs: [])
    paths, ledger, tid = _prepare_cli_resume_task(tmp_path, request_id="ui-service")
    ledger.record_attempt_phases(
        "r-cli-resume",
        tid,
        1,
        {
            "worktree_s": 1.25,
            "agent_exec_s": 4.5,
            "process_warm_hit": True,
            "session_resume_hit": True,
        },
    )

    # 1. Task on Attempt 2 with empty result_json MUST NOT inherit Attempt 1's DB phase_timings or warm badge.
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET attempt=2, result_json=? WHERE task_id=?", ("{}", tid))
    view = service._View(paths, ledger)
    task_row = ledger.get_task(tid)
    assert task_row is not None
    assert service.task_view(view, task_row, {})["phase_timings"] == {}
    assert service.task_detail("r-cli-resume", tid, paths=paths)["task"]["phase_timings"] == {}

    # 2. Task on Attempt 0 (unstarted) MUST NOT inherit Attempt 1's DB phase_timings either.
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET attempt=0, result_json=? WHERE task_id=?", ("{}", tid))
    task_row0 = ledger.get_task(tid)
    assert task_row0 is not None
    assert service.task_view(view, task_row0, {})["phase_timings"] == {}

    # 3. OverflowError (400-digit integer), non-finite floats, and bool-as-float are rejected safely.
    normalized_floats = service._normalize_phase_timings({
        "worktree_s": 10**400,
        "hydrate_s": float("inf"),
        "ttft_s": float("nan"),
        "agent_exec_s": "-inf",
        "checks_s": True,
        "integration_s": "3.25",
    })
    assert normalized_floats == {"integration_s": 3.25}

    # 4. String booleans parse explicitly: "false"/"0"/"no"/"" -> False, NEVER bool("false") -> True.
    for falsy in (False, 0, "false", "FALSE", "False", "0", "no", "NO", "", "  "):
        parsed = service._normalize_phase_timings({
            "process_warm_hit": falsy,
            "session_resume_hit": falsy,
        })
        assert parsed == {"process_warm_hit": False, "session_resume_hit": False}, falsy

    for truthy in (True, 1, "true", "TRUE", "True", "1", "yes", "YES"):
        parsed = service._normalize_phase_timings({
            "process_warm_hit": truthy,
            "session_resume_hit": truthy,
        })
        assert parsed == {"process_warm_hit": True, "session_resume_hit": True}, truthy

    # Unrecognized boolean values are omitted rather than coerced truthily.
    assert service._normalize_phase_timings({
        "process_warm_hit": "maybe",
        "session_resume_hit": 2,
    }) == {}


# ── Codex Part C Round-2 Blind Review Regressions ────────────────────────────


def test_pool_lease_token_and_owner_thread_prevent_stale_release_steal() -> None:
    pool = ACPTransportPool(max_idle=4, idle_ttl_s=120.0)
    key = ACPTransportKey("bin", "/dir/work", "env-1", "read_only", "native", True)
    other_key = ACPTransportKey("bin", "/dir/other", "env-2", "read_only", "native", True)

    def _make_mock() -> Mock:
        return Mock(is_transport_alive=Mock(return_value=True), close=Mock())

    # 1. Lease-token guard: stale duplicate release (both healthy=False and healthy=True)
    #    after Borrower B re-acquires the same session MUST NOT touch, close, or re-pool B's session.
    s1, hit1, tok_a = pool.acquire_with_lease(key, _make_mock)
    assert hit1 is False and tok_a >= 1
    assert pool.release(key, s1, healthy=True, lease_token=tok_a) is True
    assert pool.size() == 1

    s2, hit2, tok_b = pool.acquire_with_lease(key, _make_mock)
    assert hit2 is True and s2 == s1 and s2 is not s1 and tok_b > tok_a
    assert pool.size() == 0

    # Stale caller A retries release with tok_a (unhealthy AND healthy AND wrong key).
    assert pool.release(key, s1, healthy=False, lease_token=tok_a) is False
    assert pool.release(key, s1, healthy=True, lease_token=tok_a) is False
    assert pool.release(other_key, s1, healthy=False, lease_token=tok_a) is False
    assert s2.close.called is False
    assert pool.size() == 0

    # Wrong key with valid token tok_b also refuses without closing or corrupting checkout.
    assert pool.release(other_key, s2, healthy=True, lease_token=tok_b) is False
    assert s2.close.called is False
    assert pool.size() == 0

    # Borrower B releases cleanly with tok_b.
    assert pool.release(key, s2, healthy=True, lease_token=tok_b) is True
    assert pool.size() == 1
    assert s2.close.called is False

    # 2. Legacy release (lease_token=None) from a non-owner thread MUST NOT steal or close
    #    another thread's live checked-out session.
    acquired_by_b = threading.Event()
    proceed_b = threading.Event()
    b_holder: dict[str, Any] = {}

    def _borrower_b() -> None:
        sess, hit = pool.acquire(key, _make_mock)
        b_holder["session"] = sess
        b_holder["hit"] = hit
        acquired_by_b.set()
        assert proceed_b.wait(timeout=5.0)
        b_holder["release_ok"] = pool.release(key, sess, healthy=True)

    t_b = threading.Thread(target=_borrower_b)
    t_b.start()
    try:
        assert acquired_by_b.wait(timeout=5.0)
        assert b_holder["hit"] is True and b_holder["session"] == s1 and b_holder["session"] is not s1
        # Main thread (NOT owner thread) attempts stale duplicate release without lease_token.
        assert pool.release(key, s1, healthy=False) is False
        assert pool.release(key, s1, healthy=True) is False
        assert s1.close.called is False
        assert pool.size() == 0
    finally:
        proceed_b.set()
        t_b.join(timeout=5.0)
    assert b_holder.get("release_ok") is True
    assert pool.size() == 1

    # 3. Context-manager checkout releases healthy on clean exit and unhealthy on exception.
    with pool.checkout(key, _make_mock) as (s_ctx, hit_ctx, tok_ctx):
        assert hit_ctx is True and s_ctx == s1 and s_ctx is not s1 and tok_ctx > tok_b
        assert pool.size() == 0
    assert pool.size() == 1 and s1.close.called is False

    with pytest.raises(RuntimeError, match="boom"):
        with pool.checkout(key, _make_mock) as (s_fail, hit_fail, _tok_fail):
            assert hit_fail is True and s_fail == s1 and s_fail is not s1
            raise RuntimeError("boom")
    assert pool.size() == 0 and s1.close.called is True


def test_stderr_partial_line_does_not_leak_across_attempt_rebind(tmp_path: Path) -> None:
    peer_script = """
import json, sys
counter = 0
sid = ""
option = {}
for line in sys.stdin:
    req = json.loads(line)
    method = req.get("method")
    params = req.get("params") or {}
    if method == "initialize":
        result = {"protocolVersion": 1, "agentCapabilities": {"sessionCapabilities": {"resume": {}, "close": {}}}}
        print(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": result}), flush=True)
    elif method in ("session/new", "session/resume"):
        counter += 1
        sid = params.get("sessionId") or f"sid-{counter}"
        option = {
            "id": "mode", "type": "select", "name": "mode",
            "currentValue": "plan", "options": [{"value": "default", "name": "default"}],
        }
        print(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": {"sessionId": sid, "configOptions": [option]}}), flush=True)
    elif method == "session/set_config_option":
        option["currentValue"] = params["value"]
        print(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": {"configOptions": [option]}}), flush=True)
    elif method == "session/prompt":
        payload = json.loads(params["prompt"][0]["text"])
        sys.stderr.buffer.write(payload["stderr_raw"].encode("utf-8"))
        sys.stderr.buffer.flush()
        print(
            json.dumps({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": payload["tag"]}},
                },
            }),
            flush=True,
        )
        print(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": {"stopReason": "end_turn"}}), flush=True)
    elif method == "session/close":
        print(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": {}}), flush=True)
"""
    work_dir = tmp_path / "work"
    work_dir.mkdir()
    (work_dir / "acp").write_text(peer_script, encoding="utf-8")

    attempt_a = tmp_path / "attempt_a"
    attempt_b = tmp_path / "attempt_b"
    pool = ACPTransportPool(max_idle=2, idle_ttl_s=60.0)
    env = dict(os.environ)
    wd_b = ActivityWatchdog(15.0)
    wd_b_lines: list[str] = []
    orig_mark_b = wd_b.mark_stderr

    def _rec_b(line: str) -> None:
        wd_b_lines.append(line)
        orig_mark_b(line)

    wd_b.mark_stderr = _rec_b  # type: ignore[method-assign]

    try:
        r1 = run_acp_turn(
            **_turn_kwargs(
                work_dir,
                attempt_a,
                env=env,
                prompt_text=json.dumps({"tag": "A", "stderr_raw": "A-part"}),
                attempt=1,
            ),
            transport_pool=pool,
        )
        assert r1.exit_code == 0 and r1.final_text == "A"
        assert pool.size() == 1

        r2 = run_acp_turn(
            **_turn_kwargs(
                work_dir,
                attempt_b,
                env=env,
                prompt_text=json.dumps({"tag": "B", "stderr_raw": "B-line\n"}),
                attempt=2,
                watchdog=wd_b,
            ),
            transport_pool=pool,
        )
        assert r2.exit_code == 0 and r2.process_warm_hit is True and r2.final_text == "B"

        stderr_b = (attempt_b / "stderr.log").read_bytes()
        assert stderr_b == b"B-line\n"
        assert b"A-part" not in stderr_b
        assert wd_b_lines == ["B-line\n"]
        # Attempt A's partial stderr was flushed to Attempt A's handle before detach (or dropped if late).
        stderr_a = (attempt_a / "stderr.log").read_bytes()
        assert b"B-line" not in stderr_a
    finally:
        pool.close_all()

    # Deterministic unit check on direct rebind_attempt() (even without prior detach_session()):
    # buffered partial bytes in `_stderr_partial` MUST flush to prior `_stderr_fh`, clear buffer,
    # and bump `_stderr_epoch` before opening Attempt B's file handle.
    log_a = tmp_path / "direct_a.stderr.log"
    log_b = tmp_path / "direct_b.stderr.log"
    sess = ACPClientSession(
        binary="fixture",
        work_dir=work_dir,
        attempt_dir=attempt_a,
        env={},
        access=AccessMode.READ_ONLY,
        sandbox_mode=SANDBOX_NATIVE,
        disable_shell_tools=True,
        watchdog=ActivityWatchdog(15.0),
        tracker=_tracker(attempt_a, 1),
        events_file=tmp_path / "direct_a.events.ndjson",
        stderr_file=log_a,
        append_logs=False,
        lease_lost=threading.Event(),
    )
    sess._transport_opened = True
    sess._mp = Mock(poll=Mock(return_value=None), popen=Mock(pid=999))
    sess._open_attempt_io(append=False)
    epoch_before = sess._stderr_epoch
    with sess._io_lock:
        sess._stderr_partial.extend(b"A-part")
    sess.rebind_attempt(
        attempt_dir=attempt_b,
        watchdog=ActivityWatchdog(15.0),
        tracker=_tracker(attempt_b, 2),
        events_file=tmp_path / "direct_b.events.ndjson",
        stderr_file=log_b,
        append_logs=False,
        lease_lost=threading.Event(),
    )
    assert sess._stderr_epoch > epoch_before
    assert len(sess._stderr_partial) == 0
    assert log_a.read_bytes() == b"A-part"
    with sess._io_lock:
        sess._write_stderr_bytes_locked(b"B-line\n", notify_watchdog=False)
    sess._detach_attempt_io()
    assert log_b.read_bytes() == b"B-line\n"


def test_non_git_stage1_workspace_copies_from_integration_worktree_skipping_markers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace
    from oh_bros.contracts import DecisionKind
    from oh_bros.workspace.integrator import integrate_accepted_tasks

    project = tmp_path / "non_git_proj"
    project.mkdir()
    (project / "app.py").write_text("BASE = 1\n", encoding="utf-8")
    (project / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    agent = AgentRecord(
        agent_id="codex",
        adapter="codex",
        display_name="Codex",
        family="openai",
        vendor="openai",
        selected_binary=sys.executable,
        capabilities=["code_read", "code_write", "resume"],
    )
    ledger.save_agent_record(agent)

    run_id = "r-nongit-stage1"
    brief0 = TaskBrief(goal="Stage 0 contracts", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row0, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="req-s0",
        project_root=str(project),
        brief=brief0,
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    tid0 = str(row0["task_id"])

    brief1 = TaskBrief(
        goal="Stage 1 impl",
        access=AccessMode.WRITE,
        write_scope=["impl.py"],
        depends_on=[tid0],
    )
    row1, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="req-s1",
        project_root=str(project),
        brief=brief1,
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    tid1 = str(row1["task_id"])

    seen_in_stage1: dict[str, Any] = {}
    adapter_cls = type(runner.get_adapter("codex", paths=paths))

    def _fake_build(self: Any, *, brief: TaskBrief, cwd: Path, attempt_dir: Path, **kw: Any) -> Any:
        report = "## Status\ndone\n## Summary\nok\n## Findings\n- none\n## Open Questions\n- none"
        if brief.goal == "Stage 0 contracts":
            script = (
                "from pathlib import Path\n"
                "Path('contracts.py').write_text('CONTRACT = \"v1\"\\n', encoding='utf-8')\n"
                f"Path({str(attempt_dir / 'last.md')!r}).write_text({report!r}, encoding='utf-8')\n"
            )
        else:
            seen_in_stage1["has_contract"] = (cwd / "contracts.py").is_file()
            seen_in_stage1["contract_text"] = (
                (cwd / "contracts.py").read_text(encoding="utf-8") if (cwd / "contracts.py").is_file() else ""
            )
            seen_in_stage1["markers_present"] = [
                m
                for m in (
                    ".oh-bros-verify-deferred.json",
                    ".oh-bros-proof.json",
                    ".oh-bros-failed.json",
                    ".oh-bros-hydrate.stamp",
                )
                if (cwd / m).exists()
            ]
            seen_in_stage1["root_manifest"] = (cwd / "manifest.json").is_file()
            seen_in_stage1["plugin_manifest"] = (cwd / "plugin" / "manifest.json").is_file()
            script = (
                "from pathlib import Path\n"
                "assert Path('contracts.py').read_text(encoding='utf-8').strip() == 'CONTRACT = \"v1\"'\n"
                "Path('impl.py').write_text('from contracts import CONTRACT\\n', encoding='utf-8')\n"
                f"Path({str(attempt_dir / 'last.md')!r}).write_text({report!r}, encoding='utf-8')\n"
            )
        return SimpleNamespace(
            argv=[sys.executable, "-I", "-c", script],
            cwd=cwd,
            env=os.environ.copy(),
            stdin_bytes=b"",
            last_message_file=attempt_dir / "last.md",
        )

    monkeypatch.setattr(adapter_cls, "build_invocation", _fake_build)

    # Stage 0: no integration_worktree yet -> copies from baseline_snapshot.
    res0 = runner.execute_task(tid0, paths=paths)
    assert res0.state == TaskState.SUCCEEDED, res0.observed.failure_detail
    assert res0.observed.diff_files == ["contracts.py"] or "contracts.py" in res0.observed.untracked_files

    t0_fresh = ledger.get_task(tid0)
    assert t0_fresh is not None
    ledger.record_decision(
        run_id=run_id,
        task_id=tid0,
        expected_revision=int(t0_fresh["revision"]),
        decision=DecisionKind.ACCEPT,
        feedback="accept stage 0",
    )
    outcome0 = integrate_accepted_tasks(run_id, ledger=ledger, paths=paths, defer_verification=True)
    assert tid0 in outcome0.merged_tasks
    assert outcome0.integration_worktree
    int_wt = Path(outcome0.integration_worktree)
    assert (int_wt / "contracts.py").is_file()

    # Drop real project manifest files AND synthetic internal markers inside integration_worktree.
    (int_wt / "manifest.json").write_text('{"name":"root"}\n', encoding="utf-8")
    (int_wt / "plugin").mkdir(parents=True, exist_ok=True)
    (int_wt / "plugin" / "manifest.json").write_text('{"name":"plugin"}\n', encoding="utf-8")
    for marker in (
        ".oh-bros-verify-deferred.json",
        ".oh-bros-proof.json",
        ".oh-bros-failed.json",
        ".oh-bros-hydrate.stamp",
    ):
        (int_wt / marker).write_text("{}", encoding="utf-8")

    # Stage 1: MUST copy from integration_worktree (seeing contracts.py + project manifest.json) and skip markers.
    res1 = runner.execute_task(tid1, paths=paths)
    assert res1.state == TaskState.SUCCEEDED, res1.observed.failure_detail
    assert seen_in_stage1["has_contract"] is True
    assert seen_in_stage1["contract_text"].strip() == 'CONTRACT = "v1"'
    assert seen_in_stage1["markers_present"] == []
    assert seen_in_stage1["root_manifest"] is True
    assert seen_in_stage1["plugin_manifest"] is True
    assert res1.observed.scope_violations == []
    assert res1.observed.reverted_violations == []
    touched1 = set(res1.observed.diff_files) | set(res1.observed.untracked_files)
    assert touched1 == {"impl.py"}


def test_runner_cli_session_resume_hit_accuracy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Case 1: generic_cli ignores resume_session_id -> exit 0 MUST STILL record session_resume_hit=False.
    project = tmp_path / "proj_generic"
    project.mkdir()
    (project / "app.txt").write_text("hello", encoding="utf-8")
    (project / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )
    paths = resolve_paths()
    ensure_dirs(paths)
    (paths.config_dir / "custom_agents.yaml").write_text(
        "agents:\n"
        "  custom-cli:\n"
        "    adapter: generic_cli\n"
        f"    binary: {json.dumps(sys.executable)}\n"
        "    read_only_args: ['-I', '-c', 'print(\"## Status\\ndone\\n## Summary\\nok\")']\n",
        encoding="utf-8",
    )
    ledger = Ledger(paths.db_path)
    generic_agent = AgentRecord(
        agent_id="custom-cli",
        adapter="generic_cli",
        display_name="Custom CLI",
        family="custom",
        vendor="custom",
        selected_binary=sys.executable,
        capabilities=["code_read"],
    )
    ledger.save_agent_record(generic_agent)
    brief_gen = TaskBrief(
        goal="Inspect with generic CLI",
        access=AccessMode.READ_ONLY,
        session_mode="resume",
        resume_session_id="sid-ignored",
    )
    row_gen, _ = ledger.prepare_task(
        run_id="r-cli-resume-acc",
        request_id="req-generic",
        project_root=str(project),
        brief=brief_gen,
        agent_id=generic_agent.agent_id,
        family=generic_agent.family,
        model=None,
        effort=None,
    )
    res_gen = runner.execute_task(str(row_gen["task_id"]), paths=paths)
    assert res_gen.state == TaskState.SUCCEEDED, res_gen.observed.failure_detail
    assert res_gen.observed.phase_timings.get("session_resume_hit") is False
    (phase_gen,) = ledger.get_attempt_phases(str(row_gen["task_id"]), res_gen.attempt)
    assert phase_gen["session_resume_hit"] == 0

    # Helper to launch a controlled Python subprocess while preserving CodexAdapter's real resume argv check.
    codex_cls = type(runner.get_adapter("codex", paths=paths))
    real_codex_build = codex_cls.build_invocation
    real_spawn = runner.spawn_managed_process

    def _run_codex_resume_case(request_id: str, py_body: str) -> tuple[Any, dict[str, Any]]:
        p_case, l_case, tid_case = _prepare_cli_resume_task(tmp_path, request_id=request_id)
        script_file = tmp_path / f"stub_{request_id}.py"
        script_file.write_text(py_body, encoding="utf-8")

        def _wrapped_spawn(argv: Any, *, cwd: Any, env: Any, stdin_bytes: bytes = b"", **kw: Any) -> Any:
            # Verify CodexAdapter genuinely emitted `resume` + `sid-resume-1` in argv.
            assert isinstance(argv, list) and "resume" in argv and "sid-resume-1" in argv
            return real_spawn(
                [sys.executable, "-I", str(script_file)],
                cwd=cwd,
                env=env,
                stdin_bytes=stdin_bytes,
                **kw,
            )

        monkeypatch.setattr(codex_cls, "build_invocation", real_codex_build)
        monkeypatch.setattr(runner, "spawn_managed_process", _wrapped_spawn)
        res = runner.execute_task(tid_case, paths=p_case)
        (phase_row,) = l_case.get_attempt_phases(tid_case, res.attempt)
        return res, phase_row

    # Case 2: Codex CLI fails non-zero due to unknown session ID -> session_resume_hit MUST be False.
    res_unk, phase_unk = _run_codex_resume_case(
        "unknown-sid",
        'import sys; sys.stderr.write("Error: session sid-resume-1 not found\\n"); sys.exit(1)\n',
    )
    assert res_unk.observed.exit_code == 1
    assert res_unk.observed.phase_timings.get("session_resume_hit") is False
    assert phase_unk["session_resume_hit"] == 0

    # Case 3: Codex CLI succeeds with exit_code=0 -> session_resume_hit MUST be True.
    res_ok, phase_ok = _run_codex_resume_case(
        "ok-sid",
        (
            'import json\n'
            'print(json.dumps({"type": "thread.started", "thread_id": "sid-resume-1"}), flush=True)\n'
            'print(json.dumps({"type": "item.completed", "item": {"type": "agent_message", '
            '"text": "## Status\\ndone\\n## Summary\\nresumed ok"}}), flush=True)\n'
        ),
    )
    assert res_ok.state == TaskState.SUCCEEDED, res_ok.observed.failure_detail
    assert res_ok.observed.phase_timings.get("session_resume_hit") is True
    assert phase_ok["session_resume_hit"] == 1

    # Case 4: Codex CLI confirms resumed session via thread.started, then exits non-zero later -> True.
    res_ev, phase_ev = _run_codex_resume_case(
        "event-then-fail",
        (
            'import json, sys\n'
            'print(json.dumps({"type": "thread.started", "thread_id": "sid-resume-1"}), flush=True)\n'
            'sys.exit(1)\n'
        ),
    )
    assert res_ev.observed.exit_code == 1
    assert res_ev.observed.phase_timings.get("session_resume_hit") is True
    assert phase_ev["session_resume_hit"] == 1

    # Case 5: Codex CLI silently starts a DIFFERENT session ID (ignored resume) and exits 0 -> False.
    res_diff, phase_diff = _run_codex_resume_case(
        "different-sid",
        (
            'import json\n'
            'print(json.dumps({"type": "thread.started", "thread_id": "brand-new-sid"}), flush=True)\n'
            'print(json.dumps({"type": "item.completed", "item": {"type": "agent_message", '
            '"text": "## Status\\ndone\\n## Summary\\nfresh"}}), flush=True)\n'
        ),
    )
    assert res_diff.state == TaskState.SUCCEEDED
    assert res_diff.observed.phase_timings.get("session_resume_hit") is False
    assert phase_diff["session_resume_hit"] == 0


def test_ui_service_ignores_stale_attempt1_result_json_phase_timings_on_attempt2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(service.DiscoveryEngine, "discover", lambda *args, **kwargs: [])
    paths, ledger, tid = _prepare_cli_resume_task(tmp_path, request_id="ui-stale-attempt")
    attempt1_result = {
        "run_id": "r-cli-resume",
        "task_id": tid,
        "attempt": 1,
        "state": "failed",
        "observed": {
            "phase_timings": {
                "worktree_s": 1.25,
                "agent_exec_s": 4.5,
                "process_warm_hit": True,
                "session_resume_hit": True,
            }
        },
    }
    ledger.record_attempt_phases("r-cli-resume", tid, 1, attempt1_result["observed"]["phase_timings"])

    # Attempt 2 is running; result_json still contains Attempt 1's serialized TaskExecutionResult.
    with ledger._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET attempt=2, state='running', result_json=? WHERE task_id=?",
            (json.dumps(attempt1_result), tid),
        )
    view = service._View(paths, ledger)
    row2 = ledger.get_task(tid)
    assert row2 is not None
    assert service.task_view(view, row2, {})["phase_timings"] == {}
    assert service.task_detail("r-cli-resume", tid, paths=paths)["task"]["phase_timings"] == {}

    # When Attempt 2 records its own DB phase timings, Attempt 1's stale result_json MUST NOT overwrite them.
    ledger.record_attempt_phases(
        "r-cli-resume",
        tid,
        2,
        {"worktree_s": 0.4, "process_warm_hit": False, "session_resume_hit": False},
    )
    row2_b = ledger.get_task(tid)
    assert row2_b is not None
    timings2 = service.task_view(view, row2_b, {})["phase_timings"]
    assert timings2["worktree_s"] == 0.4
    assert timings2["process_warm_hit"] is False
    assert timings2["session_resume_hit"] is False
    assert timings2.get("agent_exec_s", 0.0) == 0.0

    # Synthetic fixture WITHOUT "attempt" key in result_json continues working for test_dashboard_task_projections.
    with ledger._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET attempt=1, result_json=? WHERE task_id=?",
            (json.dumps({"observed": {"phase_timings": {"worktree_s": 2.0, "process_warm_hit": True}}}), tid),
        )
    row1 = ledger.get_task(tid)
    assert row1 is not None
    timings1 = service.task_view(view, row1, {})["phase_timings"]
    assert timings1["worktree_s"] == 2.0
    assert timings1["process_warm_hit"] is True


# ── Codex Part B Round-3 Blind Review Regressions ────────────────────────────


def test_r3_same_thread_legacy_stale_release_proxy_does_not_steal_live_borrower() -> None:
    pool = ACPTransportPool(max_idle=4, idle_ttl_s=120.0)
    key = ACPTransportKey("bin", "/dir/same-thread", "env-1", "read_only", "native", True)
    raw_created: list[Mock] = []

    def _make_mock() -> Mock:
        m = Mock(is_transport_alive=Mock(return_value=True), close=Mock())
        raw_created.append(m)
        return m

    # Borrower A acquires lease1 and releases it back to idle.
    lease1, hit1 = pool.acquire(key, _make_mock)
    assert hit1 is False
    assert len(raw_created) == 1
    assert lease1 == raw_created[0]
    assert pool.release(key, lease1, healthy=True) is True
    assert pool.size() == 1

    # Borrower B acquires lease2 on the EXACT SAME THREAD (reusing underlying raw_created[0]).
    lease2, hit2 = pool.acquire(key, _make_mock)
    assert hit2 is True
    assert len(raw_created) == 1
    assert lease2 == lease1
    assert lease2 == raw_created[0]
    assert lease2 is not lease1
    assert pool.size() == 0

    # Borrower A calls stale legacy release(key, lease1) WITHOUT lease_token on the SAME THREAD.
    assert pool.release(key, lease1, healthy=False) is False
    assert pool.release(key, lease1, healthy=True) is False
    assert raw_created[0].close.called is False
    assert pool.size() == 0

    # Passing the raw unwrapped session directly without proxy or matching lease_token MUST also be refused.
    assert pool.release(key, raw_created[0], healthy=False) is False
    assert pool.release(key, raw_created[0], healthy=True) is False
    assert raw_created[0].close.called is False
    assert pool.size() == 0

    # Borrower B releases lease2 cleanly and returns the underlying transport to the idle pool.
    assert pool.release(key, lease2, healthy=True) is True
    assert pool.size() == 1
    assert raw_created[0].close.called is False

    # Stale duplicate release of lease2 after release MUST also fail cleanly.
    assert pool.release(key, lease2, healthy=False) is False
    assert pool.size() == 1
    assert raw_created[0].close.called is False

    pool.close_all()
    assert pool.size() == 0
    assert raw_created[0].close.called is True


def test_r3_stderr_chunk_read_before_io_lock_during_rebind_does_not_leak(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    attempt_a = tmp_path / "attempt_a"
    attempt_b = tmp_path / "attempt_b"
    attempt_a.mkdir()
    attempt_b.mkdir()
    log_a = attempt_a / "stderr.log"
    log_b = attempt_b / "stderr.log"

    wd_a = ActivityWatchdog(15.0)
    wd_b = ActivityWatchdog(15.0)
    wd_b_lines: list[str] = []
    orig_mark_b = wd_b.mark_stderr

    def _record_b(line: str) -> None:
        wd_b_lines.append(line)
        orig_mark_b(line)

    wd_b.mark_stderr = _record_b  # type: ignore[method-assign]

    sess = ACPClientSession(
        binary="fixture",
        work_dir=tmp_path,
        attempt_dir=attempt_a,
        env={},
        access=AccessMode.READ_ONLY,
        sandbox_mode=SANDBOX_NATIVE,
        disable_shell_tools=True,
        watchdog=wd_a,
        tracker=_tracker(attempt_a, 1),
        events_file=attempt_a / "events.ndjson",
        stderr_file=log_a,
        append_logs=False,
        lease_lost=threading.Event(),
    )
    sess._transport_opened = True
    sess._mp = Mock(poll=Mock(return_value=None), popen=Mock(pid=1234, stderr=object()))
    sess._open_attempt_io(append=False)

    # Verify detach_session() sets _io_detached=True and advances _rebound_at_ns.
    rebound_initial = sess._rebound_at_ns
    assert sess.detach_session() is True
    assert sess._io_detached is True
    assert sess._rebound_at_ns > rebound_initial

    # Re-open Attempt A so we can deterministically pause _stderr_reader AFTER _read_chunk + timestamp
    # and BEFORE acquiring _io_lock, then run rebind_attempt() to Attempt B.
    sess._open_attempt_io(append=False)
    assert sess._io_detached is False

    chunk_ts_captured = threading.Event()
    allow_stale_chunk_lock = threading.Event()
    allow_b_chunk = threading.Event()
    read_step = 0

    def _fake_read_chunk(_stream: Any, _size: int) -> bytes:
        nonlocal read_step
        read_step += 1
        if read_step == 1:
            return b"stale-from-attempt-A\n"
        if read_step == 2:
            assert allow_b_chunk.wait(timeout=5.0)
            return b"fresh-from-attempt-B\n"
        return b""

    real_next_io_ns = sess._next_io_ns
    stale_blocked_once = False

    def _hooked_next_io_ns() -> int:
        nonlocal stale_blocked_once
        ts = real_next_io_ns()
        if not stale_blocked_once and threading.current_thread() is reader_thread:
            stale_blocked_once = True
            chunk_ts_captured.set()
            assert allow_stale_chunk_lock.wait(timeout=5.0)
        return ts

    monkeypatch.setattr(acp, "_read_chunk", _fake_read_chunk)
    monkeypatch.setattr(sess, "_next_io_ns", _hooked_next_io_ns)

    reader_thread = threading.Thread(target=sess._stderr_reader, daemon=True)
    reader_thread.start()
    try:
        # 1. Wait until _stderr_reader has read Attempt A's chunk & recorded chunk_ts, paused before _io_lock.
        assert chunk_ts_captured.wait(timeout=5.0)

        # 2. Main thread rebinds to Attempt B (advancing _rebound_at_ns past stale chunk_ts).
        sess.rebind_attempt(
            attempt_dir=attempt_b,
            watchdog=wd_b,
            tracker=_tracker(attempt_b, 2),
            events_file=attempt_b / "events.ndjson",
            stderr_file=log_b,
            append_logs=False,
            lease_lost=threading.Event(),
        )

        # 3. Unblock the stale reader chunk and then deliver Attempt B's fresh chunk.
        allow_stale_chunk_lock.set()
        allow_b_chunk.set()
        reader_thread.join(timeout=5.0)
        assert not reader_thread.is_alive()

        assert log_b.read_bytes() == b"fresh-from-attempt-B\n"
        assert b"stale-from-attempt-A" not in log_b.read_bytes()
        assert wd_b_lines == ["fresh-from-attempt-B\n"]
        assert sess._snapshot_stderr_chunks() == ["fresh-from-attempt-B\n"]
    finally:
        allow_stale_chunk_lock.set()
        allow_b_chunk.set()
        sess._stop_delivery.set()
        reader_thread.join(timeout=5.0)
        sess._detach_attempt_io()


def test_r3_non_git_integration_worktree_fails_closed_when_missing_symlink_or_outside(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = tmp_path / "nongit_failclosed"
    project.mkdir()
    (project / "app.py").write_text("BASE = 1\n", encoding="utf-8")
    (project / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    agent = AgentRecord(
        agent_id="codex",
        adapter="codex",
        display_name="Codex",
        family="openai",
        vendor="openai",
        selected_binary=sys.executable,
        capabilities=["code_read", "code_write"],
    )
    ledger.save_agent_record(agent)

    def _run_with_int_wt(case_name: str, int_wt_value: str) -> Any:
        run_id = f"r-fc-{case_name}"
        brief = TaskBrief(goal="Stage 1", access=AccessMode.WRITE, write_scope=["impl.py"])
        row, _ = ledger.prepare_task(
            run_id=run_id,
            request_id=f"req-{case_name}",
            project_root=str(project),
            brief=brief,
            agent_id=agent.agent_id,
            family=agent.family,
            model="gpt-5",
            effort="high",
        )
        ledger.set_run_integration_info(run_id, worktree=int_wt_value)
        return runner.execute_task(str(row["task_id"]), paths=paths)

    # 1. Missing integration_worktree directory -> MUST fail closed (NOT fall back to baseline_snapshot).
    missing_path = paths.runs_dir / "r-fc-missing" / "integration" / "snapshot"
    res_missing = _run_with_int_wt("missing", str(missing_path))
    assert res_missing.state == TaskState.FAILED
    assert res_missing.observed.failure_kind == FailureKind.CRASH
    assert "integration_worktree" in (res_missing.observed.failure_detail or "")

    # 2. Directory outside run_dir/integration/snapshot -> MUST fail closed.
    outside_dir = tmp_path / "outside_snapshot"
    outside_dir.mkdir()
    (outside_dir / "app.py").write_text("EVIL = 1\n", encoding="utf-8")
    res_outside = _run_with_int_wt("outside", str(outside_dir))
    assert res_outside.state == TaskState.FAILED
    assert res_outside.observed.failure_kind == FailureKind.CRASH
    assert "does not match run snapshot" in (res_outside.observed.failure_detail or "")

    # 3. Reparse / symlink integration_worktree -> MUST fail closed (simulated deterministically via is_reparse_or_symlink).
    real_snap = paths.runs_dir / "r-fc-reparse" / "integration" / "snapshot"
    real_snap.mkdir(parents=True, exist_ok=True)
    (real_snap / "app.py").write_text("OK = 1\n", encoding="utf-8")
    orig_is_reparse = runner.is_reparse_or_symlink
    monkeypatch.setattr(
        runner,
        "is_reparse_or_symlink",
        lambda p: True if Path(p) == real_snap else orig_is_reparse(p),
    )
    res_reparse = _run_with_int_wt("reparse", str(real_snap))
    assert res_reparse.state == TaskState.FAILED
    assert res_reparse.observed.failure_kind == FailureKind.CRASH
    assert "symlink/reparse" in (res_reparse.observed.failure_detail or "")


def test_r3_non_git_native_stage1_refresh_and_prepare_from_integration_snapshot(
    tmp_path: Path,
) -> None:
    from oh_bros import native_verify
    from oh_bros.contracts import DecisionKind
    from oh_bros.workspace.integrator import integrate_accepted_tasks

    project = tmp_path / "nongit_native_dag"
    project.mkdir()
    (project / "app.py").write_text("BASE = 1\n", encoding="utf-8")
    (project / "plugin").mkdir()
    (project / "plugin" / "manifest.json").write_text('{"plugin": true}\n', encoding="utf-8")
    (project / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    run_id = "r-nongit-native"

    # Prepare BOTH Stage 0 and Stage 1 upfront at DAG prepare time (before Stage 0 integrates).
    brief0 = TaskBrief(goal="Stage 0 native contracts", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row0, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="req-n0",
        project_root=str(project),
        brief=brief0,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid0 = str(row0["task_id"])
    run_row0 = ledger.get_run(run_id)
    assert run_row0 is not None
    prepped0 = native_verify.prepare_native_write_workspace(row0, run_row0, brief0, ledger=ledger, paths=paths)

    brief1 = TaskBrief(
        goal="Stage 1 native impl",
        access=AccessMode.WRITE,
        write_scope=["impl.py"],
        depends_on=[tid0],
    )
    row1, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="req-n1",
        project_root=str(project),
        brief=brief1,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid1 = str(row1["task_id"])
    prepped1 = native_verify.prepare_native_write_workspace(row1, run_row0, brief1, ledger=ledger, paths=paths)
    work1 = Path(prepped1["worktree_path"])
    assert not (work1 / "contracts.py").exists()
    assert (work1 / "plugin" / "manifest.json").is_file()

    # Stage 0 writes contracts.py, submits, gets accepted, and integrates into integration/snapshot.
    work0 = Path(prepped0["worktree_path"])
    (work0 / "contracts.py").write_text('API_VERSION = "v1"\n', encoding="utf-8")
    ledger.ack_native_task(run_id, tid0)
    t0_running = ledger.get_task(tid0)
    assert t0_running is not None
    state0, obs0 = native_verify.verify_native_write_submission(
        t0_running,
        run_row0,
        brief0,
        attempt=int(t0_running["attempt"]),
        raw_report="done",
        files_touched=["contracts.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert state0 == TaskState.SUCCEEDED, obs0.failure_detail
    from oh_bros.contracts import ClaimedReport, TaskExecutionResult

    assert ledger.commit_attempt_result(
        result=TaskExecutionResult(
            run_id=run_id,
            task_id=tid0,
            attempt=int(t0_running["attempt"]),
            state=state0,
            observed=obs0,
            claimed=ClaimedReport(status="done"),
        ),
        slot_id=str(next(x for x in ledger.list_active_leases() if x["task_id"] == tid0)["slot_id"]),
    )
    t0_done = ledger.get_task(tid0)
    assert t0_done is not None
    ledger.record_decision(
        run_id=run_id,
        task_id=tid0,
        expected_revision=int(t0_done["revision"]),
        decision=DecisionKind.ACCEPT,
        feedback="accept stage 0",
    )
    outcome0 = integrate_accepted_tasks(run_id, ledger=ledger, paths=paths, defer_verification=True)
    assert tid0 in outcome0.merged_tasks
    int_snap = Path(str(outcome0.integration_worktree))
    assert (int_snap / "contracts.py").is_file()
    (int_snap / ".oh-bros-verify-deferred.json").write_text("{}", encoding="utf-8")

    # Stage 1 transitions prepared -> running and calls refresh_non_git_native_worktree_from_integration.
    ledger.ack_native_task(run_id, tid1)
    assert native_verify.refresh_non_git_native_worktree_from_integration(run_id, tid1, ledger, paths) is True
    # Worktree AND its per-task baseline snapshot MUST now contain contracts.py and plugin/manifest.json, NOT markers.
    assert (work1 / "contracts.py").read_text(encoding="utf-8").strip() == 'API_VERSION = "v1"'
    assert (work1 / "plugin" / "manifest.json").is_file()
    assert not (work1 / ".oh-bros-verify-deferred.json").exists()
    snap1 = paths.runs_dir / run_id / "tasks" / tid1 / "snapshots" / work1.name
    assert (snap1 / "contracts.py").read_text(encoding="utf-8").strip() == 'API_VERSION = "v1"'
    assert (snap1 / "plugin" / "manifest.json").is_file()

    # Calling refresh a second time when already synced is an idempotent no-op.
    assert native_verify.refresh_non_git_native_worktree_from_integration(run_id, tid1, ledger, paths) is False

    # Stage 1 edits impl.py: refresh MUST refuse to overwrite dirty edits, and submission MUST pass cleanly.
    (work1 / "impl.py").write_text("from contracts import API_VERSION\n", encoding="utf-8")
    assert native_verify.refresh_non_git_native_worktree_from_integration(run_id, tid1, ledger, paths) is False
    assert (work1 / "impl.py").is_file()

    t1_running = ledger.get_task(tid1)
    run_row1 = ledger.get_run(run_id)
    assert t1_running is not None and run_row1 is not None
    state1, obs1 = native_verify.verify_native_write_submission(
        t1_running,
        run_row1,
        brief1,
        attempt=int(t1_running["attempt"]),
        raw_report="done",
        files_touched=["impl.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert state1 == TaskState.SUCCEEDED, obs1.failure_detail
    assert obs1.scope_violations == []
    assert obs1.reverted_violations == []
    assert set(obs1.diff_files) | set(obs1.untracked_files) == {"impl.py"}

    # Preparing a brand-new Stage 2 native task AFTER integration MUST copy directly from integration/snapshot.
    brief2 = TaskBrief(goal="Stage 2 native", access=AccessMode.WRITE, write_scope=["extra.py"], depends_on=[tid0])
    row2, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="req-n2",
        project_root=str(project),
        brief=brief2,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    prepped2 = native_verify.prepare_native_write_workspace(row2, run_row1, brief2, ledger=ledger, paths=paths)
    work2 = Path(prepped2["worktree_path"])
    snap2 = paths.runs_dir / run_id / "tasks" / str(row2["task_id"]) / "snapshots" / work2.name
    assert (work2 / "contracts.py").read_text(encoding="utf-8").strip() == 'API_VERSION = "v1"'
    assert (work2 / "plugin" / "manifest.json").is_file()
    assert not (work2 / ".oh-bros-verify-deferred.json").exists()
    assert (snap2 / "contracts.py").is_file()


def test_r3_runner_conflicting_final_session_id_without_started_sets_resume_hit_false(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.adapters.base import NormalizedEvent

    # Direct unit checks on _has_valid_resumed_session_event: any conflicting session_id rejects resume hit.
    assert runner._has_valid_resumed_session_event(
        [NormalizedEvent(kind="final", session_id="brand-new-sid")],
        "sid-resume-1",
    ) is False
    assert runner._has_valid_resumed_session_event(
        [
            NormalizedEvent(kind="session_started", session_id="sid-resume-1"),
            NormalizedEvent(kind="final", session_id="brand-new-sid"),
        ],
        "sid-resume-1",
    ) is False
    assert runner._has_valid_resumed_session_event(
        [NormalizedEvent(kind="final", session_id="sid-resume-1")],
        "sid-resume-1",
    ) is True

    # End-to-end runner check: Codex CLI emits NO thread.started (started_sids is empty),
    # emits turn.completed (kind="final") with a DIFFERENT thread_id, and exits 0 -> session_resume_hit MUST be False.
    paths, ledger, tid = _prepare_cli_resume_task(tmp_path, request_id="final-conflict-sid")
    script_file = tmp_path / "stub_final_conflict.py"
    script_file.write_text(
        'import json\n'
        'print(json.dumps({"type": "item.completed", "item": {"type": "agent_message", '
        '"text": "## Status\\ndone\\n## Summary\\nok"}}), flush=True)\n'
        'print(json.dumps({"type": "turn.completed", "thread_id": "new-different-sid"}), flush=True)\n',
        encoding="utf-8",
    )
    real_spawn = runner.spawn_managed_process

    def _wrapped_spawn(argv: Any, *, cwd: Any, env: Any, stdin_bytes: bytes = b"", **kw: Any) -> Any:
        assert isinstance(argv, list) and "resume" in argv and "sid-resume-1" in argv
        return real_spawn(
            [sys.executable, "-I", str(script_file)],
            cwd=cwd,
            env=env,
            stdin_bytes=stdin_bytes,
            **kw,
        )

    monkeypatch.setattr(runner, "spawn_managed_process", _wrapped_spawn)
    res = runner.execute_task(tid, paths=paths)
    assert res.state == TaskState.SUCCEEDED, res.observed.failure_detail
    assert res.observed.exit_code == 0
    assert res.observed.phase_timings.get("session_resume_hit") is False
    (phase_row,) = ledger.get_attempt_phases(tid, res.attempt)
    assert phase_row["session_resume_hit"] == 0


def test_r3_ui_service_ignores_json_float_attempt_1_0_on_attempt2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(service.DiscoveryEngine, "discover", lambda *args, **kwargs: [])
    paths, ledger, tid = _prepare_cli_resume_task(tmp_path, request_id="ui-float-attempt")
    view = service._View(paths, ledger)

    for raw_attempt in (1.0, "1.0"):
        stale_result = {
            "run_id": "r-cli-resume",
            "task_id": tid,
            "attempt": raw_attempt,
            "state": "failed",
            "observed": {
                "phase_timings": {
                    "worktree_s": 9.5,
                    "process_warm_hit": True,
                    "session_resume_hit": True,
                }
            },
        }
        with ledger._tx(immediate=True) as conn:
            conn.execute(
                "UPDATE tasks SET attempt=2, state='running', result_json=? WHERE task_id=?",
                (json.dumps(stale_result), tid),
            )
        row2 = ledger.get_task(tid)
        assert row2 is not None
        assert service.task_view(view, row2, {})["phase_timings"] == {}, raw_attempt
        assert service.task_detail("r-cli-resume", tid, paths=paths)["task"]["phase_timings"] == {}, raw_attempt

    # Matching whole-number float attempt (2.0 on attempt 2) IS accepted cleanly.
    matching_result = {
        "run_id": "r-cli-resume",
        "task_id": tid,
        "attempt": 2.0,
        "state": "succeeded",
        "observed": {"phase_timings": {"worktree_s": 0.75, "process_warm_hit": False}},
    }
    with ledger._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET attempt=2, state='succeeded', result_json=? WHERE task_id=?",
            (json.dumps(matching_result), tid),
        )
    row2_ok = ledger.get_task(tid)
    assert row2_ok is not None
    assert service.task_view(view, row2_ok, {})["phase_timings"] == {
        "worktree_s": 0.75,
        "process_warm_hit": False,
    }
