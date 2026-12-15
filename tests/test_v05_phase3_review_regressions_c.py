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
    ledger.ack_native_task(run_id, tid0, lease_token=row0["lease_token"])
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
    ledger.ack_native_task(run_id, tid1, lease_token=row1["lease_token"])
    assert native_verify.refresh_non_git_native_worktree_from_integration(run_id, tid1, ledger, paths) is True
    # Worktree AND its per-task baseline snapshot MUST now contain contracts.py and plugin/manifest.json, NOT markers.
    assert (work1 / "contracts.py").read_text(encoding="utf-8").strip() == 'API_VERSION = "v1"'
    assert (work1 / "plugin" / "manifest.json").is_file()
    assert not (work1 / ".oh-bros-verify-deferred.json").exists()
    snap1 = paths.runs_dir / run_id / "tasks" / tid1 / "baselines" / work1.name
    assert (snap1 / "contracts.py").read_text(encoding="utf-8").strip() == 'API_VERSION = "v1"'
    assert (snap1 / "plugin" / "manifest.json").is_file()
    sibling1 = work1.parent / f"{work1.name}.baseline"
    assert (sibling1 / "contracts.py").read_text(encoding="utf-8").strip() == 'API_VERSION = "v1"'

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
    snap2 = paths.runs_dir / run_id / "tasks" / str(row2["task_id"]) / "baselines" / work2.name
    assert (work2 / "contracts.py").read_text(encoding="utf-8").strip() == 'API_VERSION = "v1"'
    assert (work2 / "plugin" / "manifest.json").is_file()
    assert not (work2 / ".oh-bros-verify-deferred.json").exists()
    assert (snap2 / "contracts.py").is_file()
    assert (work2.parent / f"{work2.name}.baseline" / "contracts.py").is_file()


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


# ── Codex Part B Round-4 Blind Review Regressions ────────────────────────────


def test_r4_shared_py_assert_tuple_in_borrower_list_rejected_by_is_orphaned_active_lease() -> None:
    pool = ACPTransportPool(max_idle=2, idle_ttl_s=120.0)
    key = ACPTransportKey("bin", "/dir/shared-tuple", "env-1", "read_only", "native", True)
    raw_sessions: list[Mock] = []

    def _factory() -> Mock:
        m = Mock(is_transport_alive=Mock(return_value=True), close=Mock())
        raw_sessions.append(m)
        return m

    stale_a, hit_a = pool.acquire(key, _factory)
    assert hit_a is False
    assert pool.release(key, stale_a, healthy=True) is True
    assert pool.size() == 1

    # Leak the `(active_lease, True)` tuple into an external borrower container while pytest's
    # assert-rewriter ALSO binds the exact same tuple to `@py_assert*` in this frame!
    borrower: list[tuple[Any, bool]] = []

    def _leak(pair: tuple[Any, bool]) -> tuple[Any, bool]:
        borrower.append(pair)
        return pair

    # Stale proxy `stale_a` MUST NOT steal the checkout held via `borrower[0]`!
    assert _leak(pool.acquire(key, _factory)) == (stale_a, True) and not pool.release(key, stale_a, healthy=True)
    assert len(borrower) == 1
    assert pool.size() == 0
    assert raw_sessions[0].close.called is False

    # Active borrower releases cleanly, and an unshared inline assert-rewrite check STILL works.
    active_b = borrower.pop()[0]
    assert pool.release(key, active_b, healthy=True) is True
    assert pool.size() == 1
    assert pool.acquire(key, _factory) == (stale_a, True) and pool.release(key, stale_a, healthy=True)
    assert pool.size() == 1
    pool.close_all()
    assert raw_sessions[0].close.called is True


def test_r4_stderr_preempted_before_timestamp_dropped_via_read_started_active_and_epoch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    attempt_a = tmp_path / "r4_a"
    attempt_b = tmp_path / "r4_b"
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
    sess._mp = Mock(poll=Mock(return_value=None), popen=Mock(pid=4321, stderr=object()))
    sess._open_attempt_io(append=False)

    # Case 1: Attempt A is active (`read_started_active=True`); `_read_chunk` returns stale bytes,
    # then `_stderr_reader` is paused BEFORE taking `chunk_ts` while main thread rebinds to Attempt B!
    read_returned = threading.Event()
    allow_timestamp = threading.Event()
    calls = 0

    def _fake_read_chunk(_stream: Any, _size: int = 8192) -> bytes:
        nonlocal calls
        calls += 1
        if calls == 1:
            read_returned.set()
            assert allow_timestamp.wait(timeout=5.0)
            return b"stale-preempted-before-ts\n"
        if calls == 2:
            return b"fresh-attempt-B-line\n"
        return b""

    monkeypatch.setattr(acp, "_read_chunk", _fake_read_chunk)
    t_err = threading.Thread(target=sess._stderr_reader, daemon=True)
    t_err.start()
    try:
        assert read_returned.wait(timeout=5.0)
        # Rebind while `_stderr_reader` is paused INSIDE `_read_chunk` (before `chunk_ts = _next_io_ns()`).
        sess.rebind_attempt(
            attempt_dir=attempt_b,
            watchdog=wd_b,
            tracker=_tracker(attempt_b, 2),
            events_file=attempt_b / "events.ndjson",
            stderr_file=log_b,
            append_logs=False,
            lease_lost=threading.Event(),
        )
        allow_timestamp.set()
        t_err.join(timeout=5.0)
        assert not t_err.is_alive()
        assert log_b.read_bytes() == b"fresh-attempt-B-line\n"
        assert b"stale-preempted-before-ts" not in log_b.read_bytes()
        assert wd_b_lines == ["fresh-attempt-B-line\n"]
        assert sess._snapshot_stderr_chunks() == ["fresh-attempt-B-line\n"]
    finally:
        allow_timestamp.set()
        sess._stop_delivery.set()
        t_err.join(timeout=5.0)
        sess._detach_attempt_io()

    # Case 2: Idle reader started while detached (`read_started_active=False`) delivers Attempt B bytes cleanly.
    attempt_c = tmp_path / "r4_c"
    attempt_c.mkdir()
    log_c = attempt_c / "stderr.log"
    wd_c = ActivityWatchdog(15.0)
    sess._stop_delivery.clear()
    sess._detach_attempt_io()
    assert sess._io_detached is True

    idle_entered = threading.Event()
    allow_c_bytes = threading.Event()
    idle_calls = 0

    def _idle_read_chunk(_stream: Any, _size: int = 8192) -> bytes:
        nonlocal idle_calls
        idle_calls += 1
        if idle_calls == 1:
            idle_entered.set()
            assert allow_c_bytes.wait(timeout=5.0)
            return b"delivered-to-attempt-C\n"
        return b""

    monkeypatch.setattr(acp, "_read_chunk", _idle_read_chunk)
    t_idle = threading.Thread(target=sess._stderr_reader, daemon=True)
    t_idle.start()
    try:
        assert idle_entered.wait(timeout=5.0)
        sess.rebind_attempt(
            attempt_dir=attempt_c,
            watchdog=wd_c,
            tracker=_tracker(attempt_c, 3),
            events_file=attempt_c / "events.ndjson",
            stderr_file=log_c,
            append_logs=False,
            lease_lost=threading.Event(),
        )
        allow_c_bytes.set()
        t_idle.join(timeout=5.0)
        assert not t_idle.is_alive()
        assert log_c.read_bytes() == b"delivered-to-attempt-C\n"
    finally:
        allow_c_bytes.set()
        sess._stop_delivery.set()
        t_idle.join(timeout=5.0)
        sess._detach_attempt_io()


def test_r4_late_session_update_dropped_while_session_id_is_none_or_mismatched(tmp_path: Path) -> None:
    attempt_b = tmp_path / "attempt_b"
    attempt_b.mkdir()
    events_b = attempt_b / "events.ndjson"
    stderr_b = attempt_b / "stderr.log"
    tracker_b = Mock()

    sess = ACPClientSession(
        binary="fixture",
        work_dir=tmp_path,
        attempt_dir=attempt_b,
        env={},
        access=AccessMode.READ_ONLY,
        sandbox_mode=SANDBOX_NATIVE,
        disable_shell_tools=True,
        watchdog=ActivityWatchdog(15.0),
        tracker=tracker_b,
        events_file=events_b,
        stderr_file=stderr_b,
        append_logs=False,
        lease_lost=threading.Event(),
    )
    sess._open_attempt_io(append=False)
    try:
        # Between rebind_attempt() and session/new response, `_session_id` is None:
        # EVERY incoming `session/update` (from prior Attempt A or missing sessionId) MUST be dropped completely.
        assert sess._session_id is None
        for sid_payload in ("sid-attempt-A", None):
            params: dict[str, Any] = {
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": "leaked-from-A"},
                }
            }
            if sid_payload is not None:
                params["sessionId"] = sid_payload
            msg = {"jsonrpc": "2.0", "method": "session/update", "params": params}
            sess._dispatch_incoming(msg, track_turn=False, force_cancel_perms=True)
            sess._dispatch_incoming(msg, track_turn=True, force_cancel_perms=True)

        assert events_b.read_text(encoding="utf-8") == ""
        assert sess._events == []
        assert tracker_b.record_event.call_count == 0

        # Once Attempt B's session_id is bound, wrong/missing sessionId is still dropped even for track_turn=False.
        sess._session_id = "sid-attempt-B"
        for bad_params in (
            {"sessionId": "sid-attempt-A", "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "wrong"}}},
            {"update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "missing-sid"}}},
        ):
            bad_msg = {"jsonrpc": "2.0", "method": "session/update", "params": bad_params}
            sess._dispatch_incoming(bad_msg, track_turn=False, force_cancel_perms=True)
            sess._dispatch_incoming(bad_msg, track_turn=True, force_cancel_perms=True)
        assert events_b.read_text(encoding="utf-8") == ""
        assert sess._events == []
        assert tracker_b.record_event.call_count == 0

        # Matching `sessionId == "sid-attempt-B"` IS delivered cleanly.
        good_msg = {
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "sid-attempt-B",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": "hello-B"},
                },
            },
        }
        sess._dispatch_incoming(good_msg, track_turn=True, force_cancel_perms=False)
        assert "hello-B" in events_b.read_text(encoding="utf-8")
        assert len(sess._events) == 1
        assert tracker_b.record_event.call_count == 1
    finally:
        sess._detach_attempt_io()


def test_r4_non_git_symlinked_run_dir_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.workspace.isolation import WorkspaceSnapshotError

    project = tmp_path / "nongit_symlink_rundir"
    project.mkdir()
    (project / "app.py").write_text("BASE = 1\n", encoding="utf-8")
    (project / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    run_a = "r-sym-a"
    run_b = "r-sym-b"
    run_a_dir = paths.runs_dir / run_a
    run_b_dir = paths.runs_dir / run_b
    snap_a = run_a_dir / "integration" / "snapshot"
    snap_b = run_b_dir / "integration" / "snapshot"
    snap_a.mkdir(parents=True, exist_ok=True)
    snap_b.mkdir(parents=True, exist_ok=True)
    (snap_a / "app.py").write_text("A = 1\n", encoding="utf-8")
    (snap_b / "app.py").write_text("B = 2\n", encoding="utf-8")

    # 1. `is_reparse_or_symlink(run_dir) == True` fails closed directly.
    orig_is_reparse = runner.is_reparse_or_symlink
    monkeypatch.setattr(
        runner,
        "is_reparse_or_symlink",
        lambda p: True if Path(p) == run_a_dir else orig_is_reparse(p),
    )
    with pytest.raises(WorkspaceSnapshotError, match="symlink/reparse"):
        runner._resolve_non_git_integration_snapshot(
            {"run_id": run_a, "integration_worktree": str(snap_a)},
            run_a_dir,
            paths=paths,
        )
    monkeypatch.setattr(runner, "is_reparse_or_symlink", orig_is_reparse)

    # 2. Even if `run_dir` resolves to another run (`runs/B` instead of `runs/A`), `paths` verification fails closed!
    with pytest.raises(WorkspaceSnapshotError, match="resolves to"):
        runner._resolve_non_git_integration_snapshot(
            {"run_id": run_a, "integration_worktree": str(snap_b)},
            run_b_dir,
            paths=paths,
        )

    # 3. End-to-end via runner.execute_task: symlinked `run_dir` fails closed with TaskState.FAILED.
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
    row, _ = ledger.prepare_task(
        run_id=run_a,
        request_id="req-sym-rundir",
        project_root=str(project),
        brief=TaskBrief(goal="Stage 1", access=AccessMode.WRITE, write_scope=["impl.py"]),
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    ledger.set_run_integration_info(run_a, worktree=str(snap_a))
    monkeypatch.setattr(
        runner,
        "is_reparse_or_symlink",
        lambda p: True if Path(p) == run_a_dir else orig_is_reparse(p),
    )
    res = runner.execute_task(str(row["task_id"]), paths=paths)
    assert res.state == TaskState.FAILED
    assert res.observed.failure_kind == FailureKind.CRASH
    assert "symlink/reparse" in (res.observed.failure_detail or "")


def test_r4_runner_post_claim_unmet_transitive_ancestor_aborts_cleanly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.contracts import ClaimedReport, DecisionKind, ObservedReport, TaskExecutionResult

    project = tmp_path / "post_claim_dag"
    project.mkdir()
    (project / "app.py").write_text("X = 1\n", encoding="utf-8")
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

    def _build_abc_chain(run_id: str) -> tuple[str, str, str]:
        row_a, _ = ledger.prepare_task(
            run_id=run_id,
            request_id=f"{run_id}-a",
            project_root=str(project),
            brief=TaskBrief(goal="Stage A", access=AccessMode.WRITE, write_scope=["a.py"]),
            agent_id=agent.agent_id,
            family=agent.family,
            model="gpt-5",
            effort="high",
        )
        tid_a = str(row_a["task_id"])
        row_b, _ = ledger.prepare_task(
            run_id=run_id,
            request_id=f"{run_id}-b",
            project_root=str(project),
            brief=TaskBrief(goal="Stage B", access=AccessMode.WRITE, write_scope=["b.py"], depends_on=[tid_a]),
            agent_id=agent.agent_id,
            family=agent.family,
            model="gpt-5",
            effort="high",
        )
        tid_b = str(row_b["task_id"])
        row_c, _ = ledger.prepare_task(
            run_id=run_id,
            request_id=f"{run_id}-c",
            project_root=str(project),
            brief=TaskBrief(goal="Stage C", access=AccessMode.WRITE, write_scope=["c.py"], depends_on=[tid_b]),
            agent_id=agent.agent_id,
            family=agent.family,
            model="gpt-5",
            effort="high",
        )
        tid_c = str(row_c["task_id"])
        # Mark A and B succeeded -> accepted -> integrated so C is initially unblocked.
        for tid in (tid_a, tid_b):
            claim = ledger.try_claim_attempt_fence(task_id=tid, pid=os.getpid(), lease_ttl_s=120)
            assert claim is not None
            att, slot = claim
            ledger.commit_attempt_result(
                result=TaskExecutionResult(
                    run_id=run_id,
                    task_id=tid,
                    attempt=att,
                    state=TaskState.SUCCEEDED,
                    claimed=ClaimedReport(status="done"),
                    observed=ObservedReport(
                        agent_id=agent.agent_id, family=agent.family, cwd=str(project), exit_code=0, duration_s=0.1
                    ),
                ),
                slot_id=slot,
            )
            t_done = ledger.get_task(tid)
            assert t_done is not None
            ledger.record_decision(
                run_id=run_id,
                task_id=tid,
                expected_revision=int(t_done["revision"]),
                decision=DecisionKind.ACCEPT,
                feedback="ok",
            )
            ledger.mark_task_integrated(run_id=run_id, task_id=tid, status="merged", detail="ok")
        assert ledger.get_unmet_dependencies(tid_c) == []
        return tid_a, tid_b, tid_c

    # Case 1: Ancestor A is reopened via `continue` WHILE C waits for / right after claiming its attempt fence.
    tid_a1, _tid_b1, tid_c1 = _build_abc_chain("r-post-claim-fence")
    spawn_spy = Mock(side_effect=AssertionError("agent must NEVER execute when transitive ancestor is unmet"))
    monkeypatch.setattr(runner, "spawn_managed_process", spawn_spy)

    orig_wait_fence = runner._wait_for_attempt_fence

    def _reopen_a_on_fence_claim(led: Ledger, *, task_id: str, **kw: Any) -> tuple[tuple[int, str] | None, float]:
        claim, waited = orig_wait_fence(led, task_id=task_id, **kw)
        if task_id == tid_c1 and claim is not None:
            row_a = led.get_task(tid_a1)
            assert row_a is not None
            led.record_decision(
                run_id="r-post-claim-fence",
                task_id=tid_a1,
                expected_revision=int(row_a["revision"]),
                decision=DecisionKind.CONTINUE,
                feedback="reopen ancestor A during C lease wait",
            )
        return claim, waited

    monkeypatch.setattr(runner, "_wait_for_attempt_fence", _reopen_a_on_fence_claim)
    res1 = runner.execute_task(tid_c1, paths=paths)
    assert res1.state == TaskState.INTERRUPTED
    assert res1.observed.failure_kind == FailureKind.CANCELLED
    assert tid_a1 in (res1.observed.failure_detail or "")
    assert spawn_spy.called is False
    assert [lease for lease in ledger.list_active_leases() if lease["task_id"] == tid_c1] == []

    # Case 2: Ancestor A is reopened WHILE C waits for its decoupled channel lease.
    monkeypatch.setattr(runner, "_wait_for_attempt_fence", orig_wait_fence)
    tid_a2, _tid_b2, tid_c2 = _build_abc_chain("r-post-claim-chan")
    orig_wait_chan = runner._wait_for_channel_lease

    def _reopen_a_on_chan_lease(led: Ledger, *, task_id: str, **kw: Any) -> tuple[str | None, float]:
        slot, waited = orig_wait_chan(led, task_id=task_id, **kw)
        if task_id == tid_c2 and slot is not None:
            row_a = led.get_task(tid_a2)
            assert row_a is not None
            led.record_decision(
                run_id="r-post-claim-chan",
                task_id=tid_a2,
                expected_revision=int(row_a["revision"]),
                decision=DecisionKind.CONTINUE,
                feedback="reopen ancestor A during C channel wait",
            )
        return slot, waited

    monkeypatch.setattr(runner, "_wait_for_channel_lease", _reopen_a_on_chan_lease)
    res2 = runner.execute_task(tid_c2, paths=paths)
    assert res2.state == TaskState.INTERRUPTED
    assert res2.observed.failure_kind == FailureKind.CANCELLED
    assert tid_a2 in (res2.observed.failure_detail or "")
    assert spawn_spy.called is False
    assert [lease for lease in ledger.list_active_leases() if lease["task_id"] == tid_c2] == []


def test_r4_non_git_read_only_dependant_reads_integration_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import native_verify
    from oh_bros.contracts import ClaimedReport, DecisionKind, TaskExecutionResult
    from oh_bros.workspace.integrator import integrate_accepted_tasks

    project = tmp_path / "nongit_ro_dep"
    project.mkdir()
    (project / "app.py").write_text("BASE = 1\n", encoding="utf-8")
    (project / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    run_id = "r-nongit-ro-dep"

    # Stage 0 native writer creates contracts.py and integrates into integration/snapshot (NOT project_root!).
    brief0 = TaskBrief(goal="Stage 0 contracts", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row0, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="req-ro-0",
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
    (Path(prepped0["worktree_path"]) / "contracts.py").write_text('CONTRACT = "stage0"\n', encoding="utf-8")
    ledger.ack_native_task(run_id, tid0, lease_token=row0["lease_token"])
    t0_run = ledger.get_task(tid0)
    assert t0_run is not None
    st0, obs0 = native_verify.verify_native_write_submission(
        t0_run,
        run_row0,
        brief0,
        attempt=int(t0_run["attempt"]),
        raw_report="done",
        files_touched=["contracts.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert st0 == TaskState.SUCCEEDED, obs0.failure_detail
    assert ledger.commit_attempt_result(
        result=TaskExecutionResult(
            run_id=run_id,
            task_id=tid0,
            attempt=int(t0_run["attempt"]),
            state=st0,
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
        feedback="ok",
    )
    outcome0 = integrate_accepted_tasks(run_id, ledger=ledger, paths=paths, defer_verification=True)
    assert tid0 in outcome0.merged_tasks
    int_snap = Path(str(outcome0.integration_worktree))
    (int_snap / ".oh-bros-verify-deferred.json").write_text("{}", encoding="utf-8")
    assert not (project / "contracts.py").exists()

    # Stage 1 read-only dependant on `codex` (which supports direct read-only!).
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
    row1, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="req-ro-1",
        project_root=str(project),
        brief=TaskBrief(goal="Review Stage 0 contracts", access=AccessMode.READ_ONLY, depends_on=[tid0]),
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    tid1 = str(row1["task_id"])

    observed_cwd: dict[str, Any] = {}
    stub = tmp_path / "stub_ro_dep.py"
    stub.write_text(
        'import json\n'
        'print(json.dumps({"type": "item.completed", "item": {"type": "agent_message", '
        '"text": "## Status\\ndone\\n## Summary\\nsaw contracts"}}), flush=True)\n'
        'print(json.dumps({"type": "turn.completed"}), flush=True)\n',
        encoding="utf-8",
    )
    real_spawn = runner.spawn_managed_process

    def _inspect_cwd_spawn(argv: Any, *, cwd: Any, env: Any, stdin_bytes: bytes = b"", **kw: Any) -> Any:
        cpath = Path(cwd)
        observed_cwd["path"] = cpath
        observed_cwd["has_contracts"] = (cpath / "contracts.py").is_file()
        observed_cwd["contracts_text"] = (
            (cpath / "contracts.py").read_text(encoding="utf-8").strip()
            if (cpath / "contracts.py").is_file()
            else ""
        )
        observed_cwd["has_marker"] = (cpath / ".oh-bros-verify-deferred.json").exists()
        return real_spawn([sys.executable, "-I", str(stub)], cwd=cwd, env=env, stdin_bytes=stdin_bytes, **kw)

    monkeypatch.setattr(runner, "spawn_managed_process", _inspect_cwd_spawn)
    res1 = runner.execute_task(tid1, paths=paths)
    assert res1.state == TaskState.SUCCEEDED, res1.observed.failure_detail
    assert observed_cwd["path"].resolve() != project.resolve()
    assert observed_cwd["path"].resolve() != (paths.runs_dir / run_id / "baseline_snapshot").resolve()
    assert observed_cwd["path"].resolve() != int_snap.resolve()
    assert observed_cwd["has_contracts"] is True
    assert observed_cwd["contracts_text"] == 'CONTRACT = "stage0"'
    assert observed_cwd["has_marker"] is False
    # Disposable read-only copy is cleaned up after attempt finishes.
    assert not observed_cwd["path"].exists()


def test_r4_native_verify_baselines_hydration_at_final_path_cache_and_git_refresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify
    from oh_bros.contracts import AcceptanceCriterion, ClaimedReport, DecisionKind, TaskExecutionResult
    from oh_bros.workspace.hydrate import HydrationResult
    from oh_bros.workspace.integrator import integrate_accepted_tasks

    # ── Part A: Non-Git baselines/, in-place hydration at final work_dir, red_to_green cache, revert 1->0 ──
    ng_proj = tmp_path / "nongit_r4"
    ng_proj.mkdir()
    (ng_proj / "shared.py").write_text("VAL = 0\n", encoding="utf-8")
    (ng_proj / "target.py").write_text("READY = False\n", encoding="utf-8")
    (ng_proj / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: true\n",
        encoding="utf-8",
    )

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    run_ng = "r-ng-r4"

    brief_a = TaskBrief(goal="Stage 0 set VAL=1", access=AccessMode.WRITE, write_scope=["shared.py"])
    row_a, _ = ledger.prepare_task(
        run_id=run_ng,
        request_id="ng-r4-0",
        project_root=str(ng_proj),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_a = str(row_a["task_id"])
    run_row_ng = ledger.get_run(run_ng)
    assert run_row_ng is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, run_row_ng, brief_a, ledger=ledger, paths=paths)

    # Stage 1 has a `red_to_green` check that requires `shared.VAL == 0 and target.READY is True`.
    r2g_cmd = f'"{sys.executable}" -c "import shared, target; assert shared.VAL == 0 and target.READY"'
    brief_b = TaskBrief(
        goal="Stage 1 revert shared.py to 0 and enable target.READY",
        access=AccessMode.WRITE,
        write_scope=["shared.py", "target.py"],
        depends_on=[tid_a],
        acceptance_criteria=[
            AcceptanceCriterion(id="r2g", text="shared==0 and ready", check=r2g_cmd, mode="red_to_green")
        ],
    )
    row_b, _ = ledger.prepare_task(
        run_id=run_ng,
        request_id="ng-r4-1",
        project_root=str(ng_proj),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_b = str(row_b["task_id"])
    prep_b = native_verify.prepare_native_write_workspace(row_b, run_row_ng, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])

    # Before Stage 0 integrates, refresh reports `already_synced`.
    assert native_verify.refresh_native_worktree_from_integration(run_ng, tid_b, ledger, paths)[0] == "already_synced"

    # Stage 0 changes shared.py 0 -> 1 and integrates.
    (Path(prep_a["worktree_path"]) / "shared.py").write_text("VAL = 1\n", encoding="utf-8")
    ledger.ack_native_task(run_ng, tid_a, lease_token=row_a["lease_token"])
    t_a_run = ledger.get_task(tid_a)
    assert t_a_run is not None
    st_a, obs_a = native_verify.verify_native_write_submission(
        t_a_run,
        run_row_ng,
        brief_a,
        attempt=int(t_a_run["attempt"]),
        raw_report="done",
        files_touched=["shared.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert st_a == TaskState.SUCCEEDED, obs_a.failure_detail
    assert ledger.commit_attempt_result(
        result=TaskExecutionResult(
            run_id=run_ng,
            task_id=tid_a,
            attempt=int(t_a_run["attempt"]),
            state=st_a,
            observed=obs_a,
            claimed=ClaimedReport(status="done"),
        ),
        slot_id=str(next(x for x in ledger.list_active_leases() if x["task_id"] == tid_a)["slot_id"]),
    )
    t_a_done = ledger.get_task(tid_a)
    assert t_a_done is not None
    ledger.record_decision(
        run_id=run_ng,
        task_id=tid_a,
        expected_revision=int(t_a_done["revision"]),
        decision=DecisionKind.ACCEPT,
        feedback="ok",
    )
    out_a = integrate_accepted_tasks(run_ng, ledger=ledger, paths=paths, defer_verification=True)
    assert tid_a in out_a.merged_tasks

    # Spy on hydrate_workspace during Stage 1 refresh: MUST receive final `work_b`, NEVER a staged path!
    hydrate_cwds: list[Path] = []
    real_hydrate = native_verify.hydrate_workspace

    def _spy_hydrate(**kw: Any) -> HydrationResult:
        hydrate_cwds.append(Path(kw["work_dir"]))
        return real_hydrate(**kw)

    monkeypatch.setattr(native_verify, "hydrate_workspace", _spy_hydrate)
    ledger.ack_native_task(run_ng, tid_b, lease_token=row_b["lease_token"])
    status_b, detail_b = native_verify.refresh_native_worktree_from_integration(run_ng, tid_b, ledger, paths)
    assert status_b == "refreshed", detail_b
    assert hydrate_cwds == [work_b]
    assert (work_b / "shared.py").read_text(encoding="utf-8").strip() == "VAL = 1"

    # Baseline saved in `tasks/<tid>/baselines/<work.name>` AND sibling `{work.name}.baseline` (NOT `snapshots/`).
    task_b_baseline = paths.runs_dir / run_ng / "tasks" / tid_b / "baselines" / work_b.name
    sibling_b_baseline = work_b.parent / f"{work_b.name}.baseline"
    assert (task_b_baseline / "shared.py").read_text(encoding="utf-8").strip() == "VAL = 1"
    assert (sibling_b_baseline / "shared.py").read_text(encoding="utf-8").strip() == "VAL = 1"
    assert not (paths.runs_dir / run_ng / "tasks" / tid_b / "snapshots" / work_b.name).exists()

    # Second refresh on clean synced worktree returns `already_synced`.
    assert native_verify.refresh_native_worktree_from_integration(run_ng, tid_b, ledger, paths)[0] == "already_synced"

    # Stage 1 reverts shared.py `1 -> 0` and sets target.READY = True; already-synced worktree
    # keeps local edits and reports `already_synced` (never falsely rejects as `dirty_conflict`).
    (work_b / "shared.py").write_text("VAL = 0\n", encoding="utf-8")
    (work_b / "target.py").write_text("READY = True\n", encoding="utf-8")
    assert native_verify.refresh_native_worktree_from_integration(run_ng, tid_b, ledger, paths)[0] == "already_synced"
    assert (work_b / "shared.py").read_text(encoding="utf-8").strip() == "VAL = 0"

    # Submission passes `red_to_green` (fresh baseline cache hit!) AND integrates revert `1 -> 0` cleanly!
    t_b_run = ledger.get_task(tid_b)
    run_row_ng2 = ledger.get_run(run_ng)
    assert t_b_run is not None and run_row_ng2 is not None
    st_b, obs_b = native_verify.verify_native_write_submission(
        t_b_run,
        run_row_ng2,
        brief_b,
        attempt=int(t_b_run["attempt"]),
        raw_report="reverted shared.py and enabled target",
        files_touched=["shared.py", "target.py"],
        duration_s=0.2,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert st_b == TaskState.SUCCEEDED, obs_b.failure_detail
    assert len(obs_b.checks) == 1 and obs_b.checks[0].passed is True and obs_b.checks[0].baseline_exit_code == 1
    assert ledger.commit_attempt_result(
        result=TaskExecutionResult(
            run_id=run_ng,
            task_id=tid_b,
            attempt=int(t_b_run["attempt"]),
            state=st_b,
            observed=obs_b,
            claimed=ClaimedReport(status="done"),
        ),
        slot_id=str(next(x for x in ledger.list_active_leases() if x["task_id"] == tid_b)["slot_id"]),
    )
    t_b_done = ledger.get_task(tid_b)
    assert t_b_done is not None
    ledger.record_decision(
        run_id=run_ng,
        task_id=tid_b,
        expected_revision=int(t_b_done["revision"]),
        decision=DecisionKind.ACCEPT,
        feedback="ok",
    )
    out_b = integrate_accepted_tasks(run_ng, ledger=ledger, paths=paths, defer_verification=True)
    assert tid_b in out_b.merged_tasks
    assert (Path(str(out_b.integration_worktree)) / "shared.py").read_text(encoding="utf-8").strip() == "VAL = 0"

    # ── Part B: Git Stage 1 native refresh fast-forwards to Stage 0 integration tip & detects dirty_conflict ──
    monkeypatch.setattr(native_verify, "hydrate_workspace", real_hydrate)
    git_repo = tmp_path / "git_r4"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / "base.txt").write_text("v0\n", encoding="utf-8")
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=git_repo, check=True, capture_output=True)
    base_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_git = "r-git-r4"
    g_brief0 = TaskBrief(goal="Git Stage 0", access=AccessMode.WRITE, write_scope=["contracts.py"])
    g_row0, _ = ledger.prepare_task(
        run_id=run_git,
        request_id="git-r4-0",
        project_root=str(git_repo),
        brief=g_brief0,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=base_sha,
    )
    g_tid0 = str(g_row0["task_id"])
    g_run0 = ledger.get_run(run_git)
    assert g_run0 is not None
    g_prep0 = native_verify.prepare_native_write_workspace(g_row0, g_run0, g_brief0, ledger=ledger, paths=paths)

    g_brief1 = TaskBrief(
        goal="Git Stage 1", access=AccessMode.WRITE, write_scope=["impl.py"], depends_on=[g_tid0]
    )
    g_row1, _ = ledger.prepare_task(
        run_id=run_git,
        request_id="git-r4-1",
        project_root=str(git_repo),
        brief=g_brief1,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=base_sha,
    )
    g_tid1 = str(g_row1["task_id"])
    g_prep1 = native_verify.prepare_native_write_workspace(g_row1, g_run0, g_brief1, ledger=ledger, paths=paths)
    g_work1 = Path(g_prep1["worktree_path"])
    assert not (g_work1 / "contracts.py").exists()

    # Stage 0 integrates onto integration branch, advancing tip past `base_sha`.
    (Path(g_prep0["worktree_path"]) / "contracts.py").write_text('GIT_CONTRACT = "v1"\n', encoding="utf-8")
    ledger.ack_native_task(run_git, g_tid0, lease_token=g_row0["lease_token"])
    g_t0_run = ledger.get_task(g_tid0)
    assert g_t0_run is not None
    g_st0, g_obs0 = native_verify.verify_native_write_submission(
        g_t0_run,
        g_run0,
        g_brief0,
        attempt=int(g_t0_run["attempt"]),
        raw_report="done",
        files_touched=["contracts.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert g_st0 == TaskState.SUCCEEDED, g_obs0.failure_detail
    assert ledger.commit_attempt_result(
        result=TaskExecutionResult(
            run_id=run_git,
            task_id=g_tid0,
            attempt=int(g_t0_run["attempt"]),
            state=g_st0,
            observed=g_obs0,
            claimed=ClaimedReport(status="done"),
        ),
        slot_id=str(next(x for x in ledger.list_active_leases() if x["task_id"] == g_tid0)["slot_id"]),
    )
    g_t0_done = ledger.get_task(g_tid0)
    assert g_t0_done is not None
    ledger.record_decision(
        run_id=run_git,
        task_id=g_tid0,
        expected_revision=int(g_t0_done["revision"]),
        decision=DecisionKind.ACCEPT,
        feedback="ok",
    )
    g_out0 = integrate_accepted_tasks(run_git, ledger=ledger, paths=paths, defer_verification=True)
    assert g_tid0 in g_out0.merged_tasks
    g_run1 = ledger.get_run(run_git)
    assert g_run1 is not None and g_run1.get("integration_branch")
    int_tip = subprocess.run(
        ["git", "rev-parse", f"refs/heads/{g_run1['integration_branch']}"],
        cwd=git_repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    assert int_tip != base_sha

    # Refresh Git Stage 1 clean worktree -> fast-forwards to `int_tip` & updates `base_commit_used`!
    ledger.ack_native_task(run_git, g_tid1, lease_token=g_row1["lease_token"])
    g_status, g_detail = native_verify.refresh_native_worktree_from_integration(run_git, g_tid1, ledger, paths)
    assert g_status == "refreshed", g_detail
    assert (g_work1 / "contracts.py").read_text(encoding="utf-8").strip() == 'GIT_CONTRACT = "v1"'
    g_head1 = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=g_work1, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert g_head1 == int_tip
    g_t1_row = ledger.get_task(g_tid1)
    assert g_t1_row is not None and g_t1_row["base_commit_used"] == int_tip

    # Idempotent second call -> `already_synced`.
    assert native_verify.refresh_native_worktree_from_integration(run_git, g_tid1, ledger, paths)[0] == "already_synced"

    # Local edits on an already-synced Git worktree -> `already_synced` (never overwrites local edits!).
    (g_work1 / "impl.py").write_text("from contracts import GIT_CONTRACT\n", encoding="utf-8")
    assert native_verify.refresh_native_worktree_from_integration(run_git, g_tid1, ledger, paths)[0] == "already_synced"
    assert (g_work1 / "impl.py").is_file()


def test_r4_ui_service_rejects_invalid_attempt_and_hides_stale_attempt1_fields_on_attempt2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(service.DiscoveryEngine, "discover", lambda *args, **kwargs: [])
    paths, ledger, tid = _prepare_cli_resume_task(tmp_path, request_id="ui-r4-attempt")
    view = service._View(paths, ledger)

    full_obs = {
        "duration_s": 12.5,
        "diff_files": ["a.py"],
        "checks": [{"id": "c1", "cmd": "pytest", "passed": True, "exit_code": 0, "excerpt": "ok"}],
        "review_verdict": "fail",
        "review_independence": "independent",
        "failure_kind": "crash",
        "added_lines": 42,
        "input_tokens": 900,
        "phase_timings": {"worktree_s": 3.5, "process_warm_hit": True},
    }
    full_claimed = {
        "status": "failed",
        "findings": [{"severity": "high", "kind": "bug", "location": "a.py:1", "detail": "stale finding"}],
        "open_questions": ["stale question"],
    }

    # 1. Invalid `attempt` types (fractional float, bool, garbage string, None) MUST fail closed on Attempt 1 & 2.
    for bad_attempt in (1.5, True, False, "bad", "1.5", None):
        payload = {"run_id": "r-cli-resume", "task_id": tid, "attempt": bad_attempt, "observed": full_obs, "claimed": full_claimed}
        for cur_attempt in (1, 2):
            with ledger._tx(immediate=True) as conn:
                conn.execute(
                    "UPDATE tasks SET attempt=?, state='running', result_json=? WHERE task_id=?",
                    (cur_attempt, json.dumps(payload), tid),
                )
            row = ledger.get_task(tid)
            assert row is not None
            tv = service.task_view(view, row, {})
            td = service.task_detail("r-cli-resume", tid, paths=paths)
            assert tv["phase_timings"] == {}, (bad_attempt, cur_attempt)
            assert tv["duration_s"] is None, (bad_attempt, cur_attempt)
            assert tv["checks_total"] == 0 and tv["checks_passed"] == 0, (bad_attempt, cur_attempt)
            assert tv["findings_count"] == 0 and tv["failure_kind"] is None, (bad_attempt, cur_attempt)
            assert td["checks"] == [] and td["findings"] == [] and td["review_verdict"] is None, (bad_attempt, cur_attempt)
            assert td["added_lines"] is None and td["input_tokens"] is None, (bad_attempt, cur_attempt)

    # 2. Attempt 1's valid result_json MUST NOT leak duration/checks/verdict/findings onto Attempt 2!
    att1_payload = {"run_id": "r-cli-resume", "task_id": tid, "attempt": 1, "observed": full_obs, "claimed": full_claimed}
    with ledger._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET attempt=2, state='running', result_json=? WHERE task_id=?",
            (json.dumps(att1_payload), tid),
        )
    row2 = ledger.get_task(tid)
    assert row2 is not None
    tv2 = service.task_view(view, row2, {})
    td2 = service.task_detail("r-cli-resume", tid, paths=paths)
    assert tv2["duration_s"] is None
    assert tv2["checks_total"] == 0 and tv2["checks_passed"] == 0
    assert tv2["findings_count"] == 0 and tv2["files_count"] == 0
    assert tv2["failure_kind"] is None and tv2["phase_timings"] == {}
    assert td2["checks"] == [] and td2["findings"] == []
    assert td2["review_verdict"] is None and td2["review_independence"] is None
    assert td2["open_questions"] == [] and td2["added_lines"] is None and td2["input_tokens"] is None

    # 3. Matching Attempt 2 payload displays all observed & claimed fields normally.
    att2_payload = {"run_id": "r-cli-resume", "task_id": tid, "attempt": 2, "observed": full_obs, "claimed": full_claimed}
    with ledger._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET attempt=2, state='succeeded', result_json=? WHERE task_id=?",
            (json.dumps(att2_payload), tid),
        )
    row2_ok = ledger.get_task(tid)
    assert row2_ok is not None
    tv2_ok = service.task_view(view, row2_ok, {})
    td2_ok = service.task_detail("r-cli-resume", tid, paths=paths)
    assert tv2_ok["duration_s"] == 12.5
    assert tv2_ok["checks_total"] == 1 and tv2_ok["checks_passed"] == 1
    assert tv2_ok["findings_count"] == 1 and tv2_ok["failure_kind"] == "crash"
    assert td2_ok["review_verdict"] == "fail" and len(td2_ok["checks"]) == 1 and td2_ok["added_lines"] == 42


# ── Codex Part B Round-5 Blind Review Regressions ────────────────────────────


def _init_git_repo_r5(repo: Path) -> str:
    import subprocess

    repo.mkdir(parents=True, exist_ok=True)
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=repo, check=True, capture_output=True)
    (repo / "base.txt").write_text("v0\n", encoding="utf-8")
    (repo / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)
    return subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()


def _complete_and_integrate_native_writer(
    ledger: Ledger,
    paths: Any,
    *,
    run_id: str,
    task_id: str,
    lease_token: str,
    brief: TaskBrief,
    work_dir: Path,
    rel_file: str,
    content: str,
) -> Any:
    from oh_bros import native_verify
    from oh_bros.contracts import ClaimedReport, DecisionKind, TaskExecutionResult
    from oh_bros.workspace.integrator import integrate_accepted_tasks

    target = work_dir / rel_file
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")
    ledger.ack_native_task(run_id, task_id, lease_token=lease_token)
    t_run = ledger.get_task(task_id)
    run_row = ledger.get_run(run_id)
    assert t_run is not None and run_row is not None
    st, obs = native_verify.verify_native_write_submission(
        t_run,
        run_row,
        brief,
        attempt=int(t_run["attempt"]),
        raw_report="## Status\ndone\n\n## Summary\nwrote file",
        files_touched=[rel_file],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert st == TaskState.SUCCEEDED, obs.failure_detail
    slot_id = str(next(x for x in ledger.list_active_leases() if x["task_id"] == task_id)["slot_id"])
    assert ledger.commit_attempt_result(
        result=TaskExecutionResult(
            run_id=run_id,
            task_id=task_id,
            attempt=int(t_run["attempt"]),
            state=st,
            observed=obs,
            claimed=ClaimedReport(status="done"),
        ),
        slot_id=slot_id,
    )
    t_done = ledger.get_task(task_id)
    assert t_done is not None
    ledger.record_decision(
        run_id=run_id,
        task_id=task_id,
        expected_revision=int(t_done["revision"]),
        decision=DecisionKind.ACCEPT,
        feedback="ok",
    )
    return integrate_accepted_tasks(run_id, ledger=ledger, paths=paths, defer_verification=True)


def test_r5_native_already_synced_edits_submit_vs_stale_dirty_conflict(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import mcp_server, native_verify

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    # 1. Git already-synced: A integrates BEFORE B is prepared -> B edits app.py ->
    #    refresh returns `already_synced` AND direct `oh_bros_report_submit` succeeds!
    git_synced = tmp_path / "git_r5_synced"
    base_sha = _init_git_repo_r5(git_synced)
    run_g1 = "r-r5-git-synced"
    brief_a1 = TaskBrief(goal="Git Stage A", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_a1, _ = ledger.prepare_task(
        run_id=run_g1,
        request_id="g1-a",
        project_root=str(git_synced),
        brief=brief_a1,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=base_sha,
    )
    tid_a1 = str(row_a1["task_id"])
    r_g1 = ledger.get_run(run_g1)
    assert r_g1 is not None
    prep_a1 = native_verify.prepare_native_write_workspace(row_a1, r_g1, brief_a1, ledger=ledger, paths=paths)
    out_a1 = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_g1,
        task_id=tid_a1,
        brief=brief_a1,
        work_dir=Path(prep_a1["worktree_path"]),
        rel_file="contracts.py",
        content='VERSION = "v1"\n',
        lease_token=row_a1["lease_token"],
    )
    assert tid_a1 in out_a1.merged_tasks

    brief_b1 = TaskBrief(
        goal="Git Stage B after A integrated",
        access=AccessMode.WRITE,
        write_scope=["app.py"],
        depends_on=[tid_a1],
    )
    row_b1, _ = ledger.prepare_task(
        run_id=run_g1,
        request_id="g1-b",
        project_root=str(git_synced),
        brief=brief_b1,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=base_sha,
    )
    tid_b1 = str(row_b1["task_id"])
    r_g1_after = ledger.get_run(run_g1)
    assert r_g1_after is not None
    prep_b1 = native_verify.prepare_native_write_workspace(row_b1, r_g1_after, brief_b1, ledger=ledger, paths=paths)
    work_b1 = Path(prep_b1["worktree_path"])
    assert (work_b1 / "contracts.py").is_file()
    (work_b1 / "app.py").write_text("from contracts import VERSION\n", encoding="utf-8")

    st_g1, detail_g1 = native_verify.refresh_native_worktree_from_integration(run_g1, tid_b1, ledger, paths)
    assert st_g1 == "already_synced", detail_g1
    assert (work_b1 / "app.py").is_file()

    submit_g1 = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id=run_g1,
            task_id=tid_b1,
            raw_report="## Status\ndone\n\n## Summary\nimplemented app.py",
            files_touched=["app.py"],
            lease_token=row_b1["lease_token"],
        )
    )
    assert submit_g1["ok"] is True, submit_g1
    assert submit_g1["state"] == TaskState.SUCCEEDED.value

    # 2. Git stale dirty: B prepared BEFORE A integrates -> A integrates -> B edits app.py ->
    #    refresh STILL returns `dirty_conflict` AND direct `oh_bros_report_submit` fails closed!
    git_stale = tmp_path / "git_r5_stale"
    base_sha2 = _init_git_repo_r5(git_stale)
    run_g2 = "r-r5-git-stale"
    brief_a2 = TaskBrief(goal="Git Stage A2", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_a2, _ = ledger.prepare_task(
        run_id=run_g2,
        request_id="g2-a",
        project_root=str(git_stale),
        brief=brief_a2,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=base_sha2,
    )
    tid_a2 = str(row_a2["task_id"])
    r_g2 = ledger.get_run(run_g2)
    assert r_g2 is not None
    prep_a2 = native_verify.prepare_native_write_workspace(row_a2, r_g2, brief_a2, ledger=ledger, paths=paths)

    brief_b2 = TaskBrief(
        goal="Git Stage B2 prepared before A2 integrated",
        access=AccessMode.WRITE,
        write_scope=["app.py"],
        depends_on=[tid_a2],
    )
    row_b2, _ = ledger.prepare_task(
        run_id=run_g2,
        request_id="g2-b",
        project_root=str(git_stale),
        brief=brief_b2,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=base_sha2,
    )
    tid_b2 = str(row_b2["task_id"])
    prep_b2 = native_verify.prepare_native_write_workspace(row_b2, r_g2, brief_b2, ledger=ledger, paths=paths)
    work_b2 = Path(prep_b2["worktree_path"])

    out_a2 = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_g2,
        task_id=tid_a2,
        brief=brief_a2,
        work_dir=Path(prep_a2["worktree_path"]),
        rel_file="contracts.py",
        content='VERSION = "v2"\n',
        lease_token=row_a2["lease_token"],
    )
    assert tid_a2 in out_a2.merged_tasks

    (work_b2 / "app.py").write_text("STALE_EDIT = True\n", encoding="utf-8")
    st_g2, detail_g2 = native_verify.refresh_native_worktree_from_integration(run_g2, tid_b2, ledger, paths)
    assert st_g2 == "dirty_conflict", detail_g2
    submit_g2 = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id=run_g2,
            task_id=tid_b2,
            raw_report="## Status\ndone\n\n## Summary\nstale edit",
            files_touched=["app.py"],
            lease_token=row_b2["lease_token"],
        )
    )
    assert submit_g2["ok"] is False
    assert "dirty_conflict" in submit_g2["error"]

    # 3. Non-Git already-synced vs stale dirty:
    ng_synced = tmp_path / "ng_r5_synced"
    ng_synced.mkdir()
    (ng_synced / "base.txt").write_text("v0\n", encoding="utf-8")
    (ng_synced / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )
    run_ng1 = "r-r5-ng-synced"
    brief_na1 = TaskBrief(goal="NG Stage A", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_na1, _ = ledger.prepare_task(
        run_id=run_ng1,
        request_id="ng1-a",
        project_root=str(ng_synced),
        brief=brief_na1,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_na1 = str(row_na1["task_id"])
    r_ng1 = ledger.get_run(run_ng1)
    assert r_ng1 is not None
    prep_na1 = native_verify.prepare_native_write_workspace(row_na1, r_ng1, brief_na1, ledger=ledger, paths=paths)
    out_na1 = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_ng1,
        task_id=tid_na1,
        brief=brief_na1,
        work_dir=Path(prep_na1["worktree_path"]),
        rel_file="contracts.py",
        content='NG_VER = "v1"\n',
        lease_token=row_na1["lease_token"],
    )
    assert tid_na1 in out_na1.merged_tasks

    brief_nb1 = TaskBrief(
        goal="NG Stage B after A integrated",
        access=AccessMode.WRITE,
        write_scope=["app.py"],
        depends_on=[tid_na1],
    )
    row_nb1, _ = ledger.prepare_task(
        run_id=run_ng1,
        request_id="ng1-b",
        project_root=str(ng_synced),
        brief=brief_nb1,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_nb1 = str(row_nb1["task_id"])
    r_ng1_after = ledger.get_run(run_ng1)
    assert r_ng1_after is not None
    prep_nb1 = native_verify.prepare_native_write_workspace(row_nb1, r_ng1_after, brief_nb1, ledger=ledger, paths=paths)
    work_nb1 = Path(prep_nb1["worktree_path"])
    assert (work_nb1 / "contracts.py").is_file()
    (work_nb1 / "app.py").write_text("from contracts import NG_VER\n", encoding="utf-8")

    st_ng1, detail_ng1 = native_verify.refresh_native_worktree_from_integration(run_ng1, tid_nb1, ledger, paths)
    assert st_ng1 == "already_synced", detail_ng1
    submit_ng1 = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id=run_ng1,
            task_id=tid_nb1,
            raw_report="## Status\ndone\n\n## Summary\nnon-git app.py",
            files_touched=["app.py"],
            lease_token=row_nb1["lease_token"],
        )
    )
    assert submit_ng1["ok"] is True, submit_ng1
    assert submit_ng1["state"] == TaskState.SUCCEEDED.value

    # Non-Git stale dirty: B prepared BEFORE A integrates -> A integrates -> B edits app.py -> `dirty_conflict`.
    ng_stale = tmp_path / "ng_r5_stale"
    ng_stale.mkdir()
    (ng_stale / "base.txt").write_text("v0\n", encoding="utf-8")
    (ng_stale / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )
    run_ng2 = "r-r5-ng-stale"
    brief_na2 = TaskBrief(goal="NG Stage A2", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_na2, _ = ledger.prepare_task(
        run_id=run_ng2,
        request_id="ng2-a",
        project_root=str(ng_stale),
        brief=brief_na2,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_na2 = str(row_na2["task_id"])
    r_ng2 = ledger.get_run(run_ng2)
    assert r_ng2 is not None
    prep_na2 = native_verify.prepare_native_write_workspace(row_na2, r_ng2, brief_na2, ledger=ledger, paths=paths)

    brief_nb2 = TaskBrief(
        goal="NG Stage B2 prepared before A2 integrated",
        access=AccessMode.WRITE,
        write_scope=["app.py"],
        depends_on=[tid_na2],
    )
    row_nb2, _ = ledger.prepare_task(
        run_id=run_ng2,
        request_id="ng2-b",
        project_root=str(ng_stale),
        brief=brief_nb2,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_nb2 = str(row_nb2["task_id"])
    prep_nb2 = native_verify.prepare_native_write_workspace(row_nb2, r_ng2, brief_nb2, ledger=ledger, paths=paths)
    work_nb2 = Path(prep_nb2["worktree_path"])

    out_na2 = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_ng2,
        task_id=tid_na2,
        brief=brief_na2,
        work_dir=Path(prep_na2["worktree_path"]),
        rel_file="contracts.py",
        content='NG_VER = "v2"\n',
        lease_token=row_na2["lease_token"],
    )
    assert tid_na2 in out_na2.merged_tasks

    (work_nb2 / "app.py").write_text("STALE_NG = True\n", encoding="utf-8")
    st_ng2, detail_ng2 = native_verify.refresh_native_worktree_from_integration(run_ng2, tid_nb2, ledger, paths)
    assert st_ng2 == "dirty_conflict", detail_ng2
    submit_ng2 = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id=run_ng2,
            task_id=tid_nb2,
            raw_report="## Status\ndone\n\n## Summary\nstale non-git edit",
            files_touched=["app.py"],
            lease_token=row_nb2["lease_token"],
        )
    )
    assert submit_ng2["ok"] is False
    assert "dirty_conflict" in submit_ng2["error"]


def test_r5_integrated_upstream_tip_expands_transitive_ancestors_across_read_only(
    tmp_path: Path,
) -> None:
    import subprocess

    from oh_bros import native_verify
    from oh_bros.contracts import ClaimedReport, DecisionKind, ObservedReport, TaskExecutionResult

    git_repo = tmp_path / "git_r5_transitive"
    base_sha = _init_git_repo_r5(git_repo)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    run_id = "r-r5-transitive"

    # A (write) -> integrated at tipA
    brief_a = TaskBrief(goal="Write contracts", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="tr-a",
        project_root=str(git_repo),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=base_sha,
    )
    tid_a = str(row_a["task_id"])
    run_row0 = ledger.get_run(run_id)
    assert run_row0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, run_row0, brief_a, ledger=ledger, paths=paths)
    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="contracts.py",
        content='STAGE_A = "ok"\n',
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks
    run_row1 = ledger.get_run(run_id)
    assert run_row1 is not None and run_row1.get("integration_branch")
    tip_a = subprocess.run(
        ["git", "rev-parse", f"refs/heads/{run_row1['integration_branch']}"],
        cwd=git_repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    assert tip_a != base_sha

    # B (read_only, accepted, depends_on=[A], integrated=0)
    brief_b = TaskBrief(goal="Read-only review of A", access=AccessMode.READ_ONLY, depends_on=[tid_a])
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="tr-b",
        project_root=str(git_repo),
        brief=brief_b,
        agent_id="native:research",
        family="google",
        model="gemini",
        effort="high",
        base_commit=base_sha,
    )
    tid_b = str(row_b["task_id"])
    ledger.submit_native_result(
        TaskExecutionResult(
            run_id=run_id,
            task_id=tid_b,
            attempt=1,
            state=TaskState.SUCCEEDED,
            observed=ObservedReport(
                agent_id="native:research",
                family="google",
                cwd=str(git_repo),
                exit_code=0,
                duration_s=0.1,
            ),
            claimed=ClaimedReport(status="done", summary="reviewed A"),
        ),
        lease_token=row_b["lease_token"],
    )
    b_done = ledger.get_task(tid_b)
    assert b_done is not None
    ledger.record_decision(
        run_id=run_id,
        task_id=tid_b,
        expected_revision=int(b_done["revision"]),
        decision=DecisionKind.ACCEPT,
        feedback="ok",
    )
    b_acc = ledger.get_task(tid_b)
    assert b_acc is not None and int(b_acc["integrated"]) == 0

    # C (write, depends_on=[B]) MUST resolve tip_a transitively through read-only B!
    brief_c = TaskBrief(
        goal="Write C using A's contracts via read-only B",
        access=AccessMode.WRITE,
        write_scope=["impl.py"],
        depends_on=[tid_b],
    )
    resolved_tip = runner._integrated_upstream_tip(ledger, run_row1, brief_c, git_repo)
    assert resolved_tip == tip_a

    # Cycle guard sanity check: cyclic ancestor graph terminates cleanly without recursing forever.
    class _CyclicLedger:
        def get_task(self, tid: str) -> dict[str, Any]:
            nxt = "t-y" if tid == "t-x" else "t-x"
            return {"task_id": tid, "run_id": run_id, "depends_on_json": json.dumps([nxt])}

    assert runner._expand_dependency_ancestors(_CyclicLedger(), run_id, ["t-x"]) == ["t-x", "t-y"]  # type: ignore[arg-type]


def test_r5_channel_wait_aborts_on_upstream_reintegration_git_and_non_git(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify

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

    # ── Part 1: Git upstream re-integrates (H1 -> H2) while C waits for channel lease ──
    git_repo = tmp_path / "git_r5_reint"
    base_sha = _init_git_repo_r5(git_repo)
    run_git = "r-r5-chan-git"
    brief_a = TaskBrief(goal="Upstream A", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_a, _ = ledger.prepare_task(
        run_id=run_git,
        request_id="cg-a",
        project_root=str(git_repo),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=base_sha,
    )
    tid_a = str(row_a["task_id"])
    r_git0 = ledger.get_run(run_git)
    assert r_git0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r_git0, brief_a, ledger=ledger, paths=paths)
    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_git,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="contracts.py",
        content='REV = "H1"\n',
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks
    r_git1 = ledger.get_run(run_git)
    assert r_git1 is not None and r_git1.get("integration_branch") and r_git1.get("integration_worktree")
    int_wt = Path(str(r_git1["integration_worktree"]))
    h1_sha = subprocess.run(
        ["git", "rev-parse", f"refs/heads/{r_git1['integration_branch']}"],
        cwd=git_repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()

    brief_c = TaskBrief(
        goal="Downstream C",
        access=AccessMode.WRITE,
        write_scope=["impl.py"],
        depends_on=[tid_a],
    )
    row_c, _ = ledger.prepare_task(
        run_id=run_git,
        request_id="cg-c",
        project_root=str(git_repo),
        brief=brief_c,
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
        base_commit=base_sha,
    )
    tid_c = str(row_c["task_id"])

    real_wait_channel = runner._wait_for_channel_lease
    h2_holder: dict[str, str] = {}

    def _reintegrate_during_git_channel_wait(*args: Any, **kwargs: Any) -> tuple[str | None, float]:
        # Simulate upstream A completing a continue+re-integrate (H1 -> H2) while C waits for channel lease;
        # A remains accepted+integrated so `get_unmet_dependencies(tid_c)` is still `[]`.
        (int_wt / "contracts.py").write_text('REV = "H2"\n', encoding="utf-8")
        subprocess.run(["git", "add", "contracts.py"], cwd=int_wt, check=True, capture_output=True)
        subprocess.run(["git", "commit", "-m", "re-integrate A as H2"], cwd=int_wt, check=True, capture_output=True)
        h2_sha = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=int_wt, check=True, capture_output=True, text=True
        ).stdout.strip()
        assert h2_sha != h1_sha
        h2_holder["sha"] = h2_sha
        ledger.mark_task_integrated(run_id=run_git, task_id=tid_a, status="merged", commit_sha=h2_sha, detail="H2")
        assert ledger.get_unmet_dependencies(tid_c) == []
        return real_wait_channel(*args, **kwargs)

    spawn_spy = Mock(side_effect=AssertionError("agent subprocess MUST NOT run on stale H1 worktree"))
    monkeypatch.setattr(runner, "_wait_for_channel_lease", _reintegrate_during_git_channel_wait)
    monkeypatch.setattr(runner, "spawn_managed_process", spawn_spy)

    res_git = runner.execute_task(tid_c, paths=paths)
    assert res_git.state == TaskState.INTERRUPTED
    assert res_git.observed.failure_kind == FailureKind.CANCELLED
    assert h1_sha[:12] in res_git.observed.failure_detail
    assert h2_holder["sha"][:12] in res_git.observed.failure_detail
    assert spawn_spy.called is False
    c_after = ledger.get_task(tid_c)
    assert c_after is not None and not c_after.get("worktree_path")

    # ── Part 2: Non-Git upstream snapshot changes (S1 -> S2) while C waits for channel lease ──
    ng_proj = tmp_path / "ng_r5_reint"
    ng_proj.mkdir()
    (ng_proj / "base.txt").write_text("v0\n", encoding="utf-8")
    (ng_proj / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )
    run_ng = "r-r5-chan-ng"
    brief_na = TaskBrief(goal="NG Upstream A", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_na, _ = ledger.prepare_task(
        run_id=run_ng,
        request_id="cng-a",
        project_root=str(ng_proj),
        brief=brief_na,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_na = str(row_na["task_id"])
    r_ng0 = ledger.get_run(run_ng)
    assert r_ng0 is not None
    prep_na = native_verify.prepare_native_write_workspace(row_na, r_ng0, brief_na, ledger=ledger, paths=paths)
    out_na = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_ng,
        task_id=tid_na,
        brief=brief_na,
        work_dir=Path(prep_na["worktree_path"]),
        rel_file="contracts.py",
        content='NG_REV = "S1"\n',
        lease_token=row_na["lease_token"],
    )
    assert tid_na in out_na.merged_tasks
    int_snap = Path(str(out_na.integration_worktree))

    brief_nc = TaskBrief(
        goal="NG Downstream C",
        access=AccessMode.WRITE,
        write_scope=["impl.py"],
        depends_on=[tid_na],
    )
    row_nc, _ = ledger.prepare_task(
        run_id=run_ng,
        request_id="cng-c",
        project_root=str(ng_proj),
        brief=brief_nc,
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    tid_nc = str(row_nc["task_id"])

    def _reintegrate_during_ng_channel_wait(*args: Any, **kwargs: Any) -> tuple[str | None, float]:
        (int_snap / "contracts.py").write_text('NG_REV = "S2"\n', encoding="utf-8")
        assert ledger.get_unmet_dependencies(tid_nc) == []
        return real_wait_channel(*args, **kwargs)

    spawn_spy_ng = Mock(side_effect=AssertionError("agent subprocess MUST NOT run on stale non-Git snapshot"))
    monkeypatch.setattr(runner, "_wait_for_channel_lease", _reintegrate_during_ng_channel_wait)
    monkeypatch.setattr(runner, "spawn_managed_process", spawn_spy_ng)

    res_ng = runner.execute_task(tid_nc, paths=paths)
    assert res_ng.state == TaskState.INTERRUPTED
    assert res_ng.observed.failure_kind == FailureKind.CANCELLED
    assert "integration snapshot changed" in res_ng.observed.failure_detail
    assert spawn_spy_ng.called is False
    nc_after = ledger.get_task(tid_nc)
    assert nc_after is not None and not nc_after.get("worktree_path")


def test_r5_ensure_run_baseline_snapshot_records_baseline_symlinks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj = tmp_path / "proj_symlinks"
    proj.mkdir()
    (proj / "app.py").write_text("print('hi')\n", encoding="utf-8")
    (proj / ".venv").mkdir()
    (proj / ".venv" / "ignored_link").write_text("x", encoding="utf-8")
    (proj / "ignored_dir").mkdir()
    (proj / "ignored_dir" / "excluded_link").write_text("y", encoding="utf-8")
    target_dir = tmp_path / "external_target"
    target_dir.mkdir()
    (target_dir / "data.txt").write_text("ext", encoding="utf-8")

    # Create a real link if permitted (or simulate via monkeypatch when running unprivileged on Windows).
    real_link = proj / "preexisting_link"
    created_real_link = False
    try:
        os.symlink(str(target_dir), str(real_link), target_is_directory=True)
        created_real_link = True
    except OSError:
        real_link.write_text("placeholder", encoding="utf-8")
        real_is_reparse = runner.is_reparse_or_symlink
        real_readlink = os.readlink
        fake_links = {
            real_link.resolve(): str(target_dir),
            (proj / ".venv" / "ignored_link").resolve(): str(target_dir),
            (proj / "ignored_dir" / "excluded_link").resolve(): str(target_dir),
        }

        def _fake_is_reparse(path: Path) -> bool:
            if path.resolve() in fake_links:
                return True
            return real_is_reparse(path)

        def _fake_readlink(path: Any) -> str:
            p = Path(path).resolve()
            if p in fake_links:
                return fake_links[p]
            return real_readlink(path)

        monkeypatch.setattr(runner, "is_reparse_or_symlink", _fake_is_reparse)
        monkeypatch.setattr(os, "readlink", _fake_readlink)

    run_dir = tmp_path / "run_dir"
    baseline = runner._ensure_run_baseline_snapshot(
        run_dir,
        proj,
        extra_excludes=["ignored_dir/**"],
    )
    assert baseline.is_dir()
    symlinks_file = run_dir / "baseline_symlinks.json"
    assert symlinks_file.is_file()
    recorded = json.loads(symlinks_file.read_text(encoding="utf-8"))
    assert "preexisting_link" in recorded
    assert recorded["preexisting_link"] == (os.readlink(real_link) if created_real_link else str(target_dir))
    assert ".venv/ignored_link" not in recorded
    assert "ignored_dir/excluded_link" not in recorded


def test_r5_ui_service_decimal_attempt_parsing() -> None:
    assert service._parse_result_attempt("2.0000000000000001") is None
    assert service._parse_result_attempt("2.0") == 2
    assert service._parse_result_attempt("2") == 2
    assert service._parse_result_attempt("1.5") is None
    assert service._parse_result_attempt("NaN") is None
    assert service._parse_result_attempt("sNaN") is None
    assert service._parse_result_attempt("Infinity") is None
    assert service._parse_result_attempt("-Infinity") is None
    assert service._parse_result_attempt("1e1000") is None
    assert service._result_attempt_matches({"attempt": 2}, {"attempt": "2.0000000000000001"}) is False
    assert service._result_attempt_matches({"attempt": 2}, {"attempt": "2.0"}) is True
    assert service._result_attempt_matches({"attempt": 2}, {"attempt": "2"}) is True


def test_r5_acp_read_only_non_strict_rejects_plan_only_mode(tmp_path: Path) -> None:
    plan_only_peer = """
import json, sys
for line in sys.stdin:
    req = json.loads(line)
    method = req.get("method")
    with open("wire.jsonl", "a", encoding="utf-8") as log:
        log.write(json.dumps({"method": method}) + "\\n")
    if method == "initialize":
        result = {"protocolVersion": 1, "agentCapabilities": {"sessionCapabilities": {"resume": {}, "close": {}}}}
        print(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": result}), flush=True)
    elif method == "session/new":
        option = {
            "id": "mode",
            "type": "select",
            "name": "mode",
            "currentValue": "plan",
            "options": [{"value": "plan", "name": "plan"}],
        }
        print(
            json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": {"sessionId": "sid-plan", "configOptions": [option]}}),
            flush=True,
        )
    elif method == "session/prompt":
        print(
            json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": {"stopReason": "end_turn"}}),
            flush=True,
        )
"""
    close_default_acp_transport_pool()
    work_dir = tmp_path / "work_plan_only"
    work_dir.mkdir()
    (work_dir / "acp").write_text(plan_only_peer, encoding="utf-8")
    try:
        res = run_acp_turn(
            **_turn_kwargs(work_dir, tmp_path / "a1", env=dict(os.environ), prompt_text="hello"),
            strict_config=False,
        )
        assert res.fallback_to_cli is True
        assert "plan" in (res.fallback_reason or "").lower()
        methods = _wire_methods(work_dir)
        assert "session/new" in methods
        assert "session/prompt" not in methods
    finally:
        close_default_acp_transport_pool()


# ── Codex Part B Round-6 Blind Review Regressions ────────────────────────────


def test_r6_resumed_write_task_aborts_on_pre_resume_upstream_drift_git_and_non_git(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess
    from types import SimpleNamespace

    from oh_bros import native_verify
    from oh_bros.contracts import DecisionKind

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

    launched_cwds: list[Path] = []
    adapter_cls = type(runner.get_adapter("codex", paths=paths))

    def _fake_build(self: Any, *, brief: TaskBrief, cwd: Path, attempt_dir: Path, **kw: Any) -> Any:
        launched_cwds.append(cwd)
        report = "## Status\ndone\n## Summary\nok\n## Findings\n- none\n## Open Questions\n- none"
        script = (
            "from pathlib import Path\n"
            "Path('impl.py').write_text('IMPL = True\\n', encoding='utf-8')\n"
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

    # ── Part 1: Non-Git resumed write task (S1 == S1 proceeds; S1 -> S2 before resume aborts) ──
    ng_proj = tmp_path / "ng_r6_resume"
    ng_proj.mkdir()
    (ng_proj / "base.txt").write_text("v0\n", encoding="utf-8")
    (ng_proj / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )
    run_ng = "r-r6-resume-ng"
    brief_na = TaskBrief(goal="NG Upstream A", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_na, _ = ledger.prepare_task(
        run_id=run_ng,
        request_id="r6-ng-a",
        project_root=str(ng_proj),
        brief=brief_na,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_na = str(row_na["task_id"])
    r_ng0 = ledger.get_run(run_ng)
    assert r_ng0 is not None
    prep_na = native_verify.prepare_native_write_workspace(row_na, r_ng0, brief_na, ledger=ledger, paths=paths)
    out_na = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_ng,
        task_id=tid_na,
        brief=brief_na,
        work_dir=Path(prep_na["worktree_path"]),
        rel_file="contracts.py",
        content='NG_REV = "S1"\n',
        lease_token=row_na["lease_token"],
    )
    assert tid_na in out_na.merged_tasks
    int_snap = Path(str(out_na.integration_worktree))

    brief_nc = TaskBrief(
        goal="NG Downstream C",
        access=AccessMode.WRITE,
        write_scope=["impl.py"],
        depends_on=[tid_na],
    )
    row_nc, _ = ledger.prepare_task(
        run_id=run_ng,
        request_id="r6-ng-c",
        project_root=str(ng_proj),
        brief=brief_nc,
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    tid_nc = str(row_nc["task_id"])

    # Attempt 1 runs fresh on S1 and persists `upstream_snapshot_digest.txt`.
    res_ng1 = runner.execute_task(tid_nc, paths=paths)
    assert res_ng1.state == TaskState.SUCCEEDED, res_ng1.observed.failure_detail
    nc_after1 = ledger.get_task(tid_nc)
    assert nc_after1 is not None and nc_after1.get("worktree_path")
    wt_ng = Path(str(nc_after1["worktree_path"]))
    digest_file = paths.runs_dir / run_ng / "tasks" / tid_nc / "upstream_snapshot_digest.txt"
    assert digest_file.is_file()
    saved_s1_digest = digest_file.read_text(encoding="utf-8").strip()
    assert saved_s1_digest == runner._non_git_integration_snapshot_digest(paths.runs_dir / run_ng, int_snap)

    # Continue with S1 unchanged (S1 == S1) -> resume MUST proceed normally on the same worktree.
    brief_nc_resume = brief_nc.model_copy(update={"session_mode": "resume"})
    ledger.record_decision(
        run_id=run_ng,
        task_id=tid_nc,
        expected_revision=int(nc_after1["revision"]),
        decision=DecisionKind.CONTINUE,
        feedback="continue on unchanged S1",
        new_brief=brief_nc_resume,
    )
    launched_before = len(launched_cwds)
    res_ng2 = runner.execute_task(tid_nc, paths=paths)
    assert res_ng2.state == TaskState.SUCCEEDED, res_ng2.observed.failure_detail
    assert len(launched_cwds) == launched_before + 1
    assert launched_cwds[-1] == wt_ng

    # Continue again, but upstream integrates S2 BEFORE downstream resumes!
    nc_after2 = ledger.get_task(tid_nc)
    assert nc_after2 is not None
    ledger.record_decision(
        run_id=run_ng,
        task_id=tid_nc,
        expected_revision=int(nc_after2["revision"]),
        decision=DecisionKind.CONTINUE,
        feedback="continue after S2",
        new_brief=brief_nc_resume,
    )
    (int_snap / "contracts.py").write_text('NG_REV = "S2"\n', encoding="utf-8")
    assert ledger.get_unmet_dependencies(tid_nc) == []

    spawn_spy_ng = Mock(side_effect=AssertionError("agent subprocess MUST NOT launch on stale S1 worktree"))
    monkeypatch.setattr(runner, "spawn_managed_process", spawn_spy_ng)
    launched_before_s2 = len(launched_cwds)

    res_ng3 = runner.execute_task(tid_nc, paths=paths)
    assert res_ng3.state == TaskState.INTERRUPTED
    assert res_ng3.observed.failure_kind == FailureKind.CANCELLED
    assert "before resume" in res_ng3.observed.failure_detail
    assert saved_s1_digest[:12] in res_ng3.observed.failure_detail
    assert spawn_spy_ng.called is False
    assert len(launched_cwds) == launched_before_s2

    # ── Part 2: Git resumed write task (H1 -> H2 before resume MUST abort cleanly) ──
    monkeypatch.undo()
    monkeypatch.setattr(adapter_cls, "build_invocation", _fake_build)
    git_repo = tmp_path / "git_r6_resume"
    base_sha = _init_git_repo_r5(git_repo)
    run_git = "r-r6-resume-git"
    brief_ga = TaskBrief(goal="Git Upstream A", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_ga, _ = ledger.prepare_task(
        run_id=run_git,
        request_id="r6-git-a",
        project_root=str(git_repo),
        brief=brief_ga,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=base_sha,
    )
    tid_ga = str(row_ga["task_id"])
    r_git0 = ledger.get_run(run_git)
    assert r_git0 is not None
    prep_ga = native_verify.prepare_native_write_workspace(row_ga, r_git0, brief_ga, ledger=ledger, paths=paths)
    out_ga = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_git,
        task_id=tid_ga,
        brief=brief_ga,
        work_dir=Path(prep_ga["worktree_path"]),
        rel_file="contracts.py",
        content='REV = "H1"\n',
        lease_token=row_ga["lease_token"],
    )
    assert tid_ga in out_ga.merged_tasks
    r_git1 = ledger.get_run(run_git)
    assert r_git1 is not None and r_git1.get("integration_branch") and r_git1.get("integration_worktree")
    int_wt = Path(str(r_git1["integration_worktree"]))
    h1_sha = subprocess.run(
        ["git", "rev-parse", f"refs/heads/{r_git1['integration_branch']}"],
        cwd=git_repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()

    brief_gc = TaskBrief(
        goal="Git Downstream C",
        access=AccessMode.WRITE,
        write_scope=["impl.py"],
        depends_on=[tid_ga],
    )
    row_gc, _ = ledger.prepare_task(
        run_id=run_git,
        request_id="r6-git-c",
        project_root=str(git_repo),
        brief=brief_gc,
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
        base_commit=base_sha,
    )
    tid_gc = str(row_gc["task_id"])
    res_git1 = runner.execute_task(tid_gc, paths=paths)
    assert res_git1.state == TaskState.SUCCEEDED, res_git1.observed.failure_detail
    gc_after1 = ledger.get_task(tid_gc)
    assert gc_after1 is not None and gc_after1.get("base_commit_used") == h1_sha

    # Continue Git task, then move integration branch H1 -> H2 BEFORE attempt 2 starts.
    ledger.record_decision(
        run_id=run_git,
        task_id=tid_gc,
        expected_revision=int(gc_after1["revision"]),
        decision=DecisionKind.CONTINUE,
        feedback="continue after H2",
        new_brief=brief_gc.model_copy(update={"session_mode": "resume"}),
    )
    (int_wt / "contracts.py").write_text('REV = "H2"\n', encoding="utf-8")
    subprocess.run(["git", "add", "contracts.py"], cwd=int_wt, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "re-integrate A as H2"], cwd=int_wt, check=True, capture_output=True)
    h2_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=int_wt, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert h2_sha != h1_sha
    ledger.mark_task_integrated(run_id=run_git, task_id=tid_ga, status="merged", commit_sha=h2_sha, detail="H2")

    spawn_spy_git = Mock(side_effect=AssertionError("agent subprocess MUST NOT launch on stale H1 worktree"))
    monkeypatch.setattr(runner, "spawn_managed_process", spawn_spy_git)
    launched_before_h2 = len(launched_cwds)

    res_git2 = runner.execute_task(tid_gc, paths=paths)
    assert res_git2.state == TaskState.INTERRUPTED
    assert res_git2.observed.failure_kind == FailureKind.CANCELLED
    assert "before resume" in res_git2.observed.failure_detail
    assert h1_sha[:12] in res_git2.observed.failure_detail
    assert h2_sha[:12] in res_git2.observed.failure_detail
    assert spawn_spy_git.called is False
    assert len(launched_cwds) == launched_before_h2


def test_r6_native_custom_hydration_already_synced_vs_real_upstream_drift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import mcp_server, native_verify

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    ng_proj = tmp_path / "ng_r6_custom_hydration"
    ng_proj.mkdir()
    (ng_proj / "base.txt").write_text("v0\n", encoding="utf-8")
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; Path(\'generated.txt\').write_text(\'hydrated\\n\', encoding=\'utf-8\')"'
    )
    (ng_proj / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        "  baseline_required: false\n",
        encoding="utf-8",
    )

    run_id = "r-r6-ng-hydrate"
    brief_a = TaskBrief(goal="NG Hydrated A", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r6-hyd-a",
        project_root=str(ng_proj),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)
    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="contracts.py",
        content='HYD_VER = "v1"\n',
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks
    int_snap = Path(str(out_a.integration_worktree))
    assert (int_snap / "contracts.py").is_file()
    assert not (int_snap / "generated.txt").exists()

    # Prepare downstream native write task B AFTER A integrated; custom hydration creates `generated.txt`
    # in B's worktree and `target_baseline`, which does NOT exist in `int_snap`.
    brief_b = TaskBrief(
        goal="NG Hydrated B",
        access=AccessMode.WRITE,
        write_scope=["app.py"],
        depends_on=[tid_a],
    )
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r6-hyd-b",
        project_root=str(ng_proj),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_b = str(row_b["task_id"])
    r1 = ledger.get_run(run_id)
    assert r1 is not None
    prep_b = native_verify.prepare_native_write_workspace(row_b, r1, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])
    assert (work_b / "generated.txt").is_file()
    meta_b = json.loads(Path(prep_b["prompt_path"]).read_text(encoding="utf-8"))
    assert isinstance(meta_b.get("integration_snapshot_digest"), str) and meta_b["integration_snapshot_digest"]

    # Worker edits in-scope `app.py` -> refresh MUST return `already_synced` and submit MUST succeed!
    (work_b / "app.py").write_text("from contracts import HYD_VER\n", encoding="utf-8")
    st_b, detail_b = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)
    assert st_b == "already_synced", detail_b
    submit_b = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id=run_id,
            task_id=tid_b,
            raw_report="## Status\ndone\n\n## Summary\nimplemented app.py with custom hydration",
            files_touched=["app.py"],
            lease_token=row_b["lease_token"],
        )
    )
    assert submit_b["ok"] is True, submit_b
    assert submit_b["state"] == TaskState.SUCCEEDED.value

    # Prepare B2 on the same hydrated snapshot, edit `app2.py`, then advance `int_snap` ->
    # refresh MUST still fail closed with `dirty_conflict`!
    brief_b2 = TaskBrief(
        goal="NG Hydrated B2",
        access=AccessMode.WRITE,
        write_scope=["app2.py"],
        depends_on=[tid_a],
    )
    row_b2, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r6-hyd-b2",
        project_root=str(ng_proj),
        brief=brief_b2,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_b2 = str(row_b2["task_id"])
    prep_b2 = native_verify.prepare_native_write_workspace(row_b2, r1, brief_b2, ledger=ledger, paths=paths)
    work_b2 = Path(prep_b2["worktree_path"])
    assert (work_b2 / "generated.txt").is_file()
    (work_b2 / "app2.py").write_text("LOCAL_EDIT = True\n", encoding="utf-8")

    # Upstream integration advances while B2 has local edits.
    (int_snap / "contracts.py").write_text('HYD_VER = "v2"\n', encoding="utf-8")
    st_b2, detail_b2 = native_verify.refresh_native_worktree_from_integration(run_id, tid_b2, ledger, paths)
    assert st_b2 == "dirty_conflict", detail_b2
    submit_b2 = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id=run_id,
            task_id=tid_b2,
            raw_report="## Status\ndone\n\n## Summary\nstale edit",
            files_touched=["app2.py"],
            lease_token=row_b2["lease_token"],
        )
    )
    assert submit_b2["ok"] is False
    assert "dirty_conflict" in submit_b2["error"]


def test_r6_ui_service_unquoted_float_attempt_precision_loss(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(service.DiscoveryEngine, "discover", lambda *args, **kwargs: [])
    # Unquoted JSON float `2.0000000000000001` rounds to `2.0` under standard `json.loads`,
    # so `_result_attempt_matches` MUST inspect the raw JSON with Decimal precision.
    raw_bad = '{"attempt": 2.0000000000000001, "observed": {"exit_code": 0}}'
    assert service._result_attempt_matches({"attempt": 2, "result_json": raw_bad}, {"attempt": 2.0}) is False
    raw_exact = '{"attempt": 2.0, "observed": {"exit_code": 0}}'
    assert service._result_attempt_matches({"attempt": 2, "result_json": raw_exact}, {"attempt": 2.0}) is True
    raw_mixed = '{"attempt": 2.0000000000000001, "other": 1e9999999999999999999}'
    assert service._result_attempt_matches({"attempt": 2, "result_json": raw_mixed}, {"attempt": 2.0}) is False

    # End-to-end `service.task_detail` MUST hide Attempt 1 fields when `result_json` has `2.0000000000000001`.
    paths, ledger, tid = _prepare_cli_resume_task(tmp_path, request_id="r6-unquoted-float")
    stale_json = (
        '{"attempt": 2.0000000000000001, '
        '"observed": {"exit_code": 0, "diff_files": ["stale_a1.py"], "review_verdict": "approve", '
        '"added_lines": 42, "phase_timings": {"agent_exec_s": 9.5, "process_warm_hit": true}}, '
        '"claimed": {"status": "done", "summary": "stale a1", '
        '"findings": [{"severity": "high", "kind": "bug", "location": "a.py:1", "detail": "stale"}]}}'
    )
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET attempt = 2, result_json = ? WHERE task_id = ?", (stale_json, tid))

    detail = service.task_detail("r-cli-resume", tid, paths=paths)
    assert detail["ok"] is True
    assert detail["task"]["diff_files"] == []
    assert detail["task"]["phase_timings"] == {}
    assert detail["task"]["findings_count"] == 0
    assert detail["findings"] == []
    assert detail["review_verdict"] is None
    assert detail["added_lines"] is None


# ── Codex Part B Round-7 Blind Review Regressions ────────────────────────────


def test_r7_pre_upgrade_non_git_resume_tolerates_hydrated_files_and_catches_drift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from oh_bros import native_verify
    from oh_bros.contracts import DecisionKind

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

    launched_cwds: list[Path] = []
    adapter_cls = type(runner.get_adapter("codex", paths=paths))

    def _fake_build(self: Any, *, brief: TaskBrief, cwd: Path, attempt_dir: Path, **kw: Any) -> Any:
        launched_cwds.append(cwd)
        report = "## Status\ndone\n## Summary\nok\n## Findings\n- none\n## Open Questions\n- none"
        script = (
            "from pathlib import Path\n"
            "Path('impl.py').write_text('IMPL = True\\n', encoding='utf-8')\n"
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

    ng_proj = tmp_path / "ng_r7_pre_upgrade_resume"
    ng_proj.mkdir()
    (ng_proj / "base.txt").write_text("v0\n", encoding="utf-8")
    (ng_proj / "to_delete.txt").write_text("legacy\n", encoding="utf-8")
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; Path(\'generated.txt\').write_text(\'hydrated\\n\', encoding=\'utf-8\')"'
    )
    (ng_proj / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        "  baseline_required: false\n",
        encoding="utf-8",
    )

    run_ng = "r-r7-pre-upgrade-ng"
    brief_a = TaskBrief(goal="NG Upstream A", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_a, _ = ledger.prepare_task(
        run_id=run_ng,
        request_id="r7-ng-a",
        project_root=str(ng_proj),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_ng)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)
    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_ng,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="contracts.py",
        content='NG_REV = "S1"\n',
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks
    int_snap = Path(str(out_a.integration_worktree))
    assert not (int_snap / "generated.txt").exists()

    brief_c = TaskBrief(
        goal="NG Downstream C",
        access=AccessMode.WRITE,
        write_scope=["impl.py"],
        depends_on=[tid_a],
    )
    row_c, _ = ledger.prepare_task(
        run_id=run_ng,
        request_id="r7-ng-c",
        project_root=str(ng_proj),
        brief=brief_c,
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    tid_c = str(row_c["task_id"])

    # Attempt 1 runs fresh and produces a hydrated `resume_baseline` containing `generated.txt`.
    res1 = runner.execute_task(tid_c, paths=paths)
    assert res1.state == TaskState.SUCCEEDED, res1.observed.failure_detail
    c_after1 = ledger.get_task(tid_c)
    assert c_after1 is not None and c_after1.get("worktree_path")
    wt_c = Path(str(c_after1["worktree_path"]))
    task_dir = paths.runs_dir / run_ng / "tasks" / tid_c
    resume_baseline = task_dir / "baselines" / wt_c.name
    assert (resume_baseline / "generated.txt").is_file()

    # Simulate a pre-upgrade task by removing `upstream_snapshot_digest.txt`.
    digest_file = task_dir / "upstream_snapshot_digest.txt"
    assert digest_file.is_file()
    digest_file.unlink()
    assert not digest_file.exists()

    # 1. Unchanged upstream integration/snapshot with extra hydrated `generated.txt` -> resume MUST succeed!
    brief_c_resume = brief_c.model_copy(update={"session_mode": "resume"})
    ledger.record_decision(
        run_id=run_ng,
        task_id=tid_c,
        expected_revision=int(c_after1["revision"]),
        decision=DecisionKind.CONTINUE,
        feedback="pre-upgrade resume with custom hydration",
        new_brief=brief_c_resume,
    )
    launched_before = len(launched_cwds)
    res2 = runner.execute_task(tid_c, paths=paths)
    assert res2.state == TaskState.SUCCEEDED, res2.observed.failure_detail
    assert len(launched_cwds) == launched_before + 1
    assert launched_cwds[-1] == wt_c

    # 2. Same pre-upgrade setup, but upstream MODIFIES `contracts.py` -> resume MUST abort as INTERRUPTED.
    c_after2 = ledger.get_task(tid_c)
    assert c_after2 is not None
    ledger.record_decision(
        run_id=run_ng,
        task_id=tid_c,
        expected_revision=int(c_after2["revision"]),
        decision=DecisionKind.CONTINUE,
        feedback="pre-upgrade resume after upstream modify",
        new_brief=brief_c_resume,
    )
    (int_snap / "contracts.py").write_text('NG_REV = "S2"\n', encoding="utf-8")
    spawn_spy = Mock(side_effect=AssertionError("agent MUST NOT launch on drifted pre-upgrade snapshot"))
    monkeypatch.setattr(runner, "spawn_managed_process", spawn_spy)
    launched_before_mod = len(launched_cwds)

    res3 = runner.execute_task(tid_c, paths=paths)
    assert res3.state == TaskState.INTERRUPTED
    assert res3.observed.failure_kind == FailureKind.CANCELLED
    assert "before resume" in res3.observed.failure_detail
    assert spawn_spy.called is False
    assert len(launched_cwds) == launched_before_mod

    # 3. Restore `contracts.py` to S1 and DELETE `to_delete.txt` upstream (manifest `new_sha256=None`) ->
    #    resume MUST STILL abort as INTERRUPTED.
    (int_snap / "contracts.py").write_text('NG_REV = "S1"\n', encoding="utf-8")
    (int_snap / "to_delete.txt").unlink()
    manifest_path = paths.runs_dir / run_ng / "integration" / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["files"]["to_delete.txt"] = {
        "task_id": tid_a,
        "op": "delete",
        "baseline_sha256": "deadbeef",
        "new_sha256": None,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    c_after3 = ledger.get_task(tid_c)
    assert c_after3 is not None
    ledger.record_decision(
        run_id=run_ng,
        task_id=tid_c,
        expected_revision=int(c_after3["revision"]),
        decision=DecisionKind.CONTINUE,
        feedback="pre-upgrade resume after upstream delete",
        new_brief=brief_c_resume,
        override_reason="verify upstream delete drift after modify test",
    )
    res4 = runner.execute_task(tid_c, paths=paths)
    assert res4.state == TaskState.INTERRUPTED
    assert res4.observed.failure_kind == FailureKind.CANCELLED
    assert "before resume" in res4.observed.failure_detail
    assert spawn_spy.called is False
    assert len(launched_cwds) == launched_before_mod


def test_r7_pool_external_release_rejects_isolation_field_mismatch(tmp_path: Path) -> None:
    pool = ACPTransportPool(max_idle=4, idle_ttl_s=120.0)
    dir_a = tmp_path / "dir_a"
    dir_b = tmp_path / "dir_b"
    dir_a.mkdir()
    dir_b.mkdir()
    env_a = {"KEY": "A"}
    env_b = {"KEY": "B"}
    key_a = ACPTransportKey(
        "bin", str(dir_a.resolve()), acp._env_digest(env_a), AccessMode.READ_ONLY.value, SANDBOX_NATIVE, True
    )
    key_b = ACPTransportKey(
        "bin", str(dir_b.resolve()), acp._env_digest(env_a), AccessMode.READ_ONLY.value, SANDBOX_NATIVE, True
    )

    try:
        # 1. External healthy session with `work_dir=dir_a` released under `key_b` MUST be rejected & closed.
        sess_a = Mock(work_dir=dir_a, is_transport_alive=Mock(return_value=True), close=Mock())
        assert pool.release(key_b, sess_a, healthy=True) is False
        assert sess_a.close.called is True
        assert pool.size() == 0

        fresh_b = Mock(work_dir=dir_b, is_transport_alive=Mock(return_value=True), close=Mock())
        got_b, hit_b = pool.acquire(key_b, lambda: fresh_b)
        assert hit_b is False
        assert got_b != sess_a
        assert got_b == fresh_b
        assert pool.release(key_b, got_b, healthy=True) is True
        pool.close_all()

        # 2. Matching external session with `work_dir=dir_a` pools cleanly under `key_a`.
        sess_match = Mock(work_dir=dir_a, is_transport_alive=Mock(return_value=True), close=Mock())
        assert pool.release(key_a, sess_match, healthy=True) is True
        assert sess_match.close.called is False
        assert pool.size() == 1
        pool.close_all()

        # 3. Real ACPClientSession enforces all 6 isolation fields (binary, work_dir, env, access, sandbox, shell).
        def _real_session() -> ACPClientSession:
            s = ACPClientSession(
                binary="bin",
                work_dir=dir_a,
                attempt_dir=tmp_path / "attempt",
                env=env_a,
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
            s._transport_opened = True
            s._mp = Mock(poll=Mock(return_value=None))
            s.close = Mock()  # type: ignore[method-assign]
            return s

        mismatched_keys = [
            key_a._replace(binary="other-bin"),
            key_a._replace(resolved_work_dir=str(dir_b.resolve())),
            key_a._replace(env_digest=acp._env_digest(env_b)),
            key_a._replace(access_mode=AccessMode.WRITE.value),
            key_a._replace(sandbox_mode="worktree_unconfined"),
            key_a._replace(disable_shell_tools=False),
        ]
        for bad_key in mismatched_keys:
            real_s = _real_session()
            assert pool.release(bad_key, real_s, healthy=True) is False, bad_key
            assert real_s.close.called is True  # type: ignore[attr-defined]
            assert pool.size() == 0

        good_real = _real_session()
        assert pool.release(key_a, good_real, healthy=True) is True
        assert good_real.close.called is False  # type: ignore[attr-defined]
        assert pool.size() == 1
    finally:
        pool.close_all()


def test_r7_native_prepare_checks_snapshot_budget_before_hashing_and_skips_excluded_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import native_verify
    from oh_bros.workspace.isolation import WorkspaceSnapshotError

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    ng_proj = tmp_path / "ng_r7_budget"
    ng_proj.mkdir()
    (ng_proj / "base.txt").write_text("v0\n", encoding="utf-8")
    (ng_proj / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "max_snapshot_bytes: 2048\n"
        "snapshot_exclude:\n"
        "  - 'excluded_dir/**'\n"
        "  - '*.skip'\n"
        "hydration:\n"
        "  mode: none\n"
        "verification:\n"
        "  baseline_required: false\n",
        encoding="utf-8",
    )

    run_id = "r-r7-ng-budget"
    brief_a = TaskBrief(goal="NG Upstream A", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r7-bud-a",
        project_root=str(ng_proj),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)
    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="contracts.py",
        content='VER = "v1"\n',
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks
    int_snap = Path(str(out_a.integration_worktree))

    # Prepare one clean native task BEFORE making `int_snap` oversized so we can also test refresh.
    brief_b0 = TaskBrief(goal="NG Downstream B0", access=AccessMode.WRITE, write_scope=["b0.py"], depends_on=[tid_a])
    row_b0, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r7-bud-b0",
        project_root=str(ng_proj),
        brief=brief_b0,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_b0 = str(row_b0["task_id"])
    r1 = ledger.get_run(run_id)
    assert r1 is not None
    native_verify.prepare_native_write_workspace(row_b0, r1, brief_b0, ledger=ledger, paths=paths)

    # Grow `integration/snapshot` beyond `max_snapshot_bytes` (2048 bytes).
    (int_snap / "huge.dat").write_bytes(b"X" * 4096)

    digest_spy = Mock(wraps=native_verify._non_git_snapshot_digest)
    monkeypatch.setattr(native_verify, "_non_git_snapshot_digest", digest_spy)

    # 1. `prepare_native_write_workspace` MUST fail on `preflight_snapshot_budget` BEFORE hashing `int_snap`.
    brief_b = TaskBrief(goal="NG Downstream B", access=AccessMode.WRITE, write_scope=["app.py"], depends_on=[tid_a])
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r7-bud-b",
        project_root=str(ng_proj),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    with pytest.raises(WorkspaceSnapshotError, match="size exceeds limit"):
        native_verify.prepare_native_write_workspace(row_b, r1, brief_b, ledger=ledger, paths=paths)
    assert digest_spy.call_count == 0

    # 2. `refresh_native_worktree_from_integration` MUST ALSO fail on budget BEFORE hashing `int_snap`.
    status, detail = native_verify.refresh_native_worktree_from_integration(run_id, tid_b0, ledger, paths)
    assert status == "error"
    assert "size exceeds limit" in detail
    assert digest_spy.call_count == 0

    # 3. `_filtered_snapshot_hashes` skips excluded dirs/files and secrets BEFORE opening/hashing them.
    tree = tmp_path / "filter_tree"
    (tree / "excluded_dir" / "nested").mkdir(parents=True)
    (tree / "sub").mkdir(parents=True)
    (tree / "keep.py").write_text("OK = 1\n", encoding="utf-8")
    (tree / "excluded_dir" / "nested" / "big.bin").write_bytes(b"Z" * 1024)
    (tree / "sub" / "ignored.skip").write_text("skip\n", encoding="utf-8")
    (tree / ".env").write_text("SECRET=1\n", encoding="utf-8")

    if sys.platform == "win32":
        hashed_paths: list[str] = []
        real_hasher = native_verify._sha256_regular_file_nofollow

        def _spy_hasher(path: Path, root_resolved: Path) -> str:
            hashed_paths.append(path.relative_to(tree).as_posix())
            return real_hasher(path, root_resolved)

        monkeypatch.setattr(native_verify, "_sha256_regular_file_nofollow", _spy_hasher)
        filtered = native_verify._filtered_snapshot_hashes(tree, ["excluded_dir/**", "*.skip"])
        assert list(filtered.keys()) == ["keep.py"]
        assert hashed_paths == ["keep.py"]
    else:
        opened_names: list[str] = []
        real_open = os.open

        def _spy_open(path: Any, flags: int, *args: Any, **kwargs: Any) -> int:
            if kwargs.get("dir_fd") is not None:
                opened_names.append(os.fspath(path))
            return real_open(path, flags, *args, **kwargs)

        monkeypatch.setattr(os, "open", _spy_open)
        filtered = native_verify._filtered_snapshot_hashes(tree, ["excluded_dir/**", "*.skip"])
        assert list(filtered.keys()) == ["keep.py"]
        assert "keep.py" in opened_names
        assert "excluded_dir" not in opened_names
        assert "big.bin" not in opened_names
        assert "ignored.skip" not in opened_names
        assert ".env" not in opened_names


def test_r8_acp_session_copies_and_freezes_env_against_caller_mutation(tmp_path: Path) -> None:
    pool = ACPTransportPool(max_idle=4, idle_ttl_s=60.0)
    work_dir = tmp_path / "acp_env_mut"
    work_dir.mkdir()
    try:
        caller_env = {"FORMAT": "plain"}
        key_plain = ACPTransportKey(
            "bin",
            str(work_dir.resolve()),
            acp._env_digest({"FORMAT": "plain"}),
            AccessMode.READ_ONLY.value,
            SANDBOX_NATIVE,
            True,
        )
        key_json = key_plain._replace(env_digest=acp._env_digest({"FORMAT": "json"}))

        def _make_alive_session(env_ref: dict[str, str]) -> ACPClientSession:
            s = ACPClientSession(
                binary="bin",
                work_dir=work_dir,
                attempt_dir=tmp_path / "attempt",
                env=env_ref,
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
            s._transport_opened = True
            s._mp = Mock(poll=Mock(return_value=None))
            s.close = Mock()  # type: ignore[method-assign]
            return s

        # 1. Mutating caller's `env` dict after construction must NOT alter `session._env` or `_env_digest`,
        #    and releasing under `key_json` MUST be rejected (closed, never pooled).
        sess_bad = _make_alive_session(caller_env)
        caller_env["FORMAT"] = "json"
        assert sess_bad._env == {"FORMAT": "plain"}
        assert sess_bad._env_digest == key_plain.env_digest
        assert pool.release(key_json, sess_bad, healthy=True) is False
        assert sess_bad.close.called is True  # type: ignore[attr-defined]
        assert pool.size() == 0

        # 2. A session created with FORMAT=plain still matches `key_plain` after caller mutates `env`.
        caller_env2 = {"FORMAT": "plain"}
        sess_good = _make_alive_session(caller_env2)
        caller_env2["FORMAT"] = "json"
        assert pool.release(key_plain, sess_good, healthy=True) is True
        assert sess_good.close.called is False  # type: ignore[attr-defined]
        assert pool.size() == 1
        pool.close_all()

        # 3. Even direct mutation of `session._env` cannot bypass frozen `_env_digest`.
        sess_tampered = _make_alive_session({"FORMAT": "plain"})
        sess_tampered._env["FORMAT"] = "json"
        assert pool.release(key_json, sess_tampered, healthy=True) is False
        assert sess_tampered.close.called is True  # type: ignore[attr-defined]
        assert pool.size() == 0

        # 4. External fake session exposing only `env` (without `env_digest`) falls back to hashing `env`.
        fake_plain = Mock(
            work_dir=work_dir,
            env={"FORMAT": "plain"},
            is_transport_alive=Mock(return_value=True),
            close=Mock(),
        )
        assert pool.release(key_json, fake_plain, healthy=True) is False
        assert fake_plain.close.called is True
        fake_plain_ok = Mock(
            work_dir=work_dir,
            env={"FORMAT": "plain"},
            is_transport_alive=Mock(return_value=True),
            close=Mock(),
        )
        assert pool.release(key_plain, fake_plain_ok, healthy=True) is True
        assert fake_plain_ok.close.called is False
    finally:
        pool.close_all()


def test_r8_filtered_snapshot_hashes_propagates_scandir_oserror_and_uses_posix_dir_fd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import errno
    import hashlib
    import stat

    from oh_bros import native_verify

    tree = tmp_path / "scan_err_tree"
    (tree / "sub").mkdir(parents=True)
    (tree / "keep.py").write_text("X = 1\n", encoding="utf-8")

    # 1. `os.scandir` OSError (e.g. EMFILE) MUST propagate — NEVER return `{}`!
    def _boom_scandir(_path: Any) -> Any:
        raise OSError(errno.EMFILE, "Too many open files")

    with monkeypatch.context() as mp:
        mp.setattr(os, "scandir", _boom_scandir)
        with pytest.raises(OSError) as exc_info:
            native_verify._filtered_snapshot_hashes(tree, [])
    assert exc_info.value.errno == errno.EMFILE

    # 2. Unit-test the POSIX dir-fd helper directly to verify `O_NOFOLLOW | O_DIRECTORY`, `dir_fd`,
    #    exclusion/secret/symlink pruning before open, fd cleanup, and OSError propagation.
    fake_o_nofollow = 0x20000
    fake_o_directory = 0x10000
    fake_o_cloexec = 0x80000
    fake_o_nonblock = 0x00800

    # Virtual tree under root:
    #   keep.py (file, b"KEEP")
    #   .env (file, secret -> never opened)
    #   excluded_dir/ (dir -> pruned before open)
    #   .git/ (dir -> pruned before open)
    #   escape_link (symlink -> skipped before open)
    #   sub/ (dir -> opened with dir_fd=root_fd + O_DIRECTORY | O_NOFOLLOW)
    #     nested.py (file, b"NESTED")
    #     ignored.skip (file -> excluded before open)
    #     fifo_swap (lstat=REG, fstat=FIFO -> skipped safely)
    fake_root = Path("/virtual/snap")
    dir_entries: dict[str, dict[str, tuple[int, bytes]]] = {
        "": {
            "keep.py": (stat.S_IFREG | 0o644, b"KEEP"),
            ".env": (stat.S_IFREG | 0o600, b"SECRET=1"),
            "excluded_dir": (stat.S_IFDIR | 0o755, b""),
            ".git": (stat.S_IFDIR | 0o755, b""),
            "escape_link": (stat.S_IFLNK | 0o777, b""),
            "sub": (stat.S_IFDIR | 0o755, b""),
        },
        "sub": {
            "nested.py": (stat.S_IFREG | 0o644, b"NESTED"),
            "ignored.skip": (stat.S_IFREG | 0o644, b"SKIP"),
            "fifo_swap": (stat.S_IFREG | 0o644, b""),
        },
    }

    open_calls: list[tuple[str, int, int | None]] = []
    open_fds: dict[int, tuple[str, str, int, bytes, int]] = {}  # fd -> (kind, key, mode, payload, pos)
    closed_fds: set[int] = set()
    next_fd = 10000

    real_open = os.open
    real_scandir = os.scandir
    real_lstat = os.lstat
    real_fstat = os.fstat
    real_read = os.read
    real_close = os.close

    class _FakeDirEntry:
        def __init__(self, name: str) -> None:
            self.name = name

    class _FakeScandirCtx:
        def __init__(self, names: list[str]) -> None:
            self._entries = [_FakeDirEntry(n) for n in names]

        def __enter__(self) -> list[_FakeDirEntry]:
            return self._entries

        def __exit__(self, *args: Any) -> None:
            return None

    def _fake_open(path: Any, flags: int, *args: Any, dir_fd: int | None = None, **kwargs: Any) -> int:
        nonlocal next_fd
        p_str = os.fspath(path)
        if dir_fd is None and Path(p_str) != fake_root:
            return real_open(path, flags, *args, **kwargs)
        open_calls.append((p_str, flags, dir_fd))
        fd = next_fd
        next_fd += 1
        if dir_fd is None:
            assert (flags & fake_o_directory) == fake_o_directory
            assert (flags & fake_o_nofollow) == fake_o_nofollow
            open_fds[fd] = ("dir", "", stat.S_IFDIR | 0o755, b"", 0)
            return fd
        assert dir_fd in open_fds and dir_fd not in closed_fds
        parent_kind, parent_key, _, _, _ = open_fds[dir_fd]
        assert parent_kind == "dir"
        assert (flags & fake_o_nofollow) == fake_o_nofollow
        mode, payload = dir_entries[parent_key][p_str]
        child_key = f"{parent_key}/{p_str}" if parent_key else p_str
        if stat.S_ISDIR(mode):
            assert (flags & fake_o_directory) == fake_o_directory
            open_fds[fd] = ("dir", child_key, mode, b"", 0)
        else:
            fstat_mode = (stat.S_IFIFO | 0o644) if p_str == "fifo_swap" else mode
            open_fds[fd] = ("file", child_key, fstat_mode, payload, 0)
        return fd

    def _fake_scandir(fd_or_path: Any) -> Any:
        if not isinstance(fd_or_path, int) or fd_or_path not in open_fds:
            return real_scandir(fd_or_path)
        assert fd_or_path not in closed_fds
        kind, key, _, _, _ = open_fds[fd_or_path]
        assert kind == "dir"
        return _FakeScandirCtx(list(dir_entries[key].keys()))

    def _fake_lstat(name: Any, *, dir_fd: int | None = None) -> os.stat_result:
        if dir_fd is None or dir_fd not in open_fds:
            return real_lstat(name)
        assert dir_fd not in closed_fds
        _, key, _, _, _ = open_fds[dir_fd]
        mode, payload = dir_entries[key][os.fspath(name)]
        return os.stat_result((mode, 0, 0, 1, 0, 0, len(payload), 0, 0, 0))

    def _fake_fstat(fd: int) -> os.stat_result:
        if fd not in open_fds:
            return real_fstat(fd)
        assert fd not in closed_fds
        _, _, mode, payload, _ = open_fds[fd]
        return os.stat_result((mode, 0, 0, 1, 0, 0, len(payload), 0, 0, 0))

    def _fake_read(fd: int, size: int) -> bytes:
        if fd not in open_fds:
            return real_read(fd, size)
        assert fd not in closed_fds
        kind, key, mode, payload, pos = open_fds[fd]
        chunk = payload[pos : pos + size]
        open_fds[fd] = (kind, key, mode, payload, pos + len(chunk))
        return chunk

    def _fake_close(fd: int) -> None:
        if fd not in open_fds:
            real_close(fd)
            return
        assert fd not in closed_fds
        closed_fds.add(fd)

    patterns = native_verify._normalized_exclude_patterns(["excluded_dir/**", "*.skip"])
    with monkeypatch.context() as mp:
        mp.setattr(os, "O_NOFOLLOW", fake_o_nofollow, raising=False)
        mp.setattr(os, "O_DIRECTORY", fake_o_directory, raising=False)
        mp.setattr(os, "O_CLOEXEC", fake_o_cloexec, raising=False)
        mp.setattr(os, "O_NONBLOCK", fake_o_nonblock, raising=False)
        mp.setattr(os, "open", _fake_open)
        mp.setattr(os, "scandir", _fake_scandir)
        mp.setattr(os, "lstat", _fake_lstat)
        mp.setattr(os, "fstat", _fake_fstat)
        mp.setattr(os, "read", _fake_read)
        mp.setattr(os, "close", _fake_close)

        out = native_verify._filtered_snapshot_hashes_posix(fake_root, patterns)

    assert out == {
        "keep.py": hashlib.sha256(b"KEEP").hexdigest(),
        "sub/nested.py": hashlib.sha256(b"NESTED").hexdigest(),
    }
    # Every opened fd must be closed.
    assert set(open_fds.keys()) == closed_fds
    # Excluded / secret / symlink entries must NEVER be opened.
    opened_child_names = [name for name, _flags, dfd in open_calls if dfd is not None]
    assert set(opened_child_names) == {"keep.py", "sub", "nested.py", "fifo_swap"}
    for forbidden in ("excluded_dir", ".git", ".env", "escape_link", "ignored.skip"):
        assert forbidden not in opened_child_names

    # 3. POSIX scandir OSError propagates AND closes `root_fd` cleanly.
    open_fds.clear()
    closed_fds.clear()

    def _boom_fd_scandir(fd_or_path: Any) -> Any:
        if isinstance(fd_or_path, int) and fd_or_path in open_fds:
            raise OSError(errno.EACCES, "denied")
        return real_scandir(fd_or_path)

    with monkeypatch.context() as mp:
        mp.setattr(os, "O_NOFOLLOW", fake_o_nofollow, raising=False)
        mp.setattr(os, "O_DIRECTORY", fake_o_directory, raising=False)
        mp.setattr(os, "O_CLOEXEC", fake_o_cloexec, raising=False)
        mp.setattr(os, "O_NONBLOCK", fake_o_nonblock, raising=False)
        mp.setattr(os, "open", _fake_open)
        mp.setattr(os, "scandir", _boom_fd_scandir)
        mp.setattr(os, "close", _fake_close)
        with pytest.raises(OSError) as posix_exc:
            native_verify._filtered_snapshot_hashes_posix(fake_root, patterns)
    assert posix_exc.value.errno == errno.EACCES
    assert len(open_fds) == 1 and set(open_fds.keys()) == closed_fds


def test_r8_git_native_refresh_allows_untouched_hydrated_files_and_rejects_edits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r8_hydrated"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / "base.txt").write_text("v0\n", encoding="utf-8")
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; Path(\'generated.txt\').write_text(\'hydrated-v1\\n\', encoding=\'utf-8\')"'
    )
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        "  baseline_required: false\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r8-git-hydrated"
    brief_a = TaskBrief(goal="Git Upstream A", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r8-git-a",
        project_root=str(git_repo),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)

    # Prepare two downstream tasks B_clean and B_edited on H1; custom hydration creates unignored `generated.txt`.
    brief_b = TaskBrief(goal="Git Downstream B clean", access=AccessMode.WRITE, write_scope=["b.py"], depends_on=[tid_a])
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r8-git-b",
        project_root=str(git_repo),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_b = str(row_b["task_id"])
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "hydrated-v1\n"
    meta_b = json.loads(Path(prep_b["prompt_path"]).read_text(encoding="utf-8"))
    assert "generated.txt" in meta_b.get("hydrated_file_hashes", {})

    brief_b2 = TaskBrief(
        goal="Git Downstream B edited", access=AccessMode.WRITE, write_scope=["b2.py"], depends_on=[tid_a]
    )
    row_b2, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r8-git-b2",
        project_root=str(git_repo),
        brief=brief_b2,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_b2 = str(row_b2["task_id"])
    prep_b2 = native_verify.prepare_native_write_workspace(row_b2, r0, brief_b2, ledger=ledger, paths=paths)
    work_b2 = Path(prep_b2["worktree_path"])
    assert (work_b2 / "generated.txt").is_file()

    # Upstream A integrates to H2 on the integration branch.
    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="contracts.py",
        content='VER = "H2"\n',
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks

    # 1. Clean B_clean (untouched `generated.txt`) MUST refresh cleanly to H2 (NOT `dirty_conflict`!).
    ledger.ack_native_task(run_id, tid_b, lease_token=row_b["lease_token"])
    status_b, detail_b = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)
    assert status_b == "refreshed", detail_b
    assert (work_b / "contracts.py").read_text(encoding="utf-8").strip() == 'VER = "H2"'
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "hydrated-v1\n"
    meta_b_after = json.loads(Path(prep_b["prompt_path"]).read_text(encoding="utf-8"))
    assert "generated.txt" in meta_b_after.get("hydrated_file_hashes", {})

    # 2. A second upstream integration (H2 -> H3) ALSO refreshes cleanly on B_clean (fresh hashes persisted!).
    brief_a2 = TaskBrief(
        goal="Git Upstream A2", access=AccessMode.WRITE, write_scope=["contracts.py"], depends_on=[tid_a]
    )
    row_a2, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r8-git-a2",
        project_root=str(git_repo),
        brief=brief_a2,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_a2 = str(row_a2["task_id"])
    r1 = ledger.get_run(run_id)
    assert r1 is not None
    prep_a2 = native_verify.prepare_native_write_workspace(row_a2, r1, brief_a2, ledger=ledger, paths=paths)
    out_a2 = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a2,
        brief=brief_a2,
        work_dir=Path(prep_a2["worktree_path"]),
        rel_file="contracts.py",
        content='VER = "H3"\n',
        lease_token=row_a2["lease_token"],
    )
    assert tid_a2 in out_a2.merged_tasks
    status_b_h3, detail_b_h3 = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)
    assert status_b_h3 == "refreshed", detail_b_h3
    assert (work_b / "contracts.py").read_text(encoding="utf-8").strip() == 'VER = "H3"'
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "hydrated-v1\n"

    # 3. Edited B_edited (worker modified `generated.txt`) MUST STILL reject with `dirty_conflict`!
    (work_b2 / "generated.txt").write_text("worker-edited\n", encoding="utf-8")
    ledger.ack_native_task(run_id, tid_b2, lease_token=row_b2["lease_token"])
    status_b2, detail_b2 = native_verify.refresh_native_worktree_from_integration(run_id, tid_b2, ledger, paths)
    assert status_b2 == "dirty_conflict", detail_b2

    # 4. Restoring `generated.txt` but creating a brand-new untracked file MUST STILL reject with `dirty_conflict`!
    (work_b2 / "generated.txt").write_text("hydrated-v1\n", encoding="utf-8")
    (work_b2 / "stray.txt").write_text("new-untracked\n", encoding="utf-8")
    status_b2_stray, detail_b2_stray = native_verify.refresh_native_worktree_from_integration(
        run_id, tid_b2, ledger, paths
    )
    assert status_b2_stray == "dirty_conflict", detail_b2_stray


def test_r8_non_git_cli_dependants_check_snapshot_budget_before_hashing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import native_verify

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    ng_proj = tmp_path / "ng_r8_cli_budget"
    ng_proj.mkdir()
    (ng_proj / "base.txt").write_text("v0\n", encoding="utf-8")
    (ng_proj / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "max_snapshot_bytes: 2048\n"
        "hydration:\n"
        "  mode: none\n"
        "verification:\n"
        "  baseline_required: false\n",
        encoding="utf-8",
    )

    run_id = "r-r8-cli-ng-budget"
    brief_a = TaskBrief(goal="NG Upstream A", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r8-cli-bud-a",
        project_root=str(ng_proj),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)
    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="contracts.py",
        content='VER = "v1"\n',
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks
    int_snap = Path(str(out_a.integration_worktree))

    # Grow `integration/snapshot` beyond `max_snapshot_bytes` (2048 bytes).
    (int_snap / "huge.dat").write_bytes(b"X" * 4096)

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

    digest_spy = Mock(wraps=runner._non_git_integration_snapshot_digest)
    monkeypatch.setattr(runner, "_non_git_integration_snapshot_digest", digest_spy)

    # 1. Read-only CLI dependant MUST fail on snapshot budget BEFORE `_non_git_integration_snapshot_digest` is called.
    row_ro, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r8-cli-bud-ro",
        project_root=str(ng_proj),
        brief=TaskBrief(goal="RO Dependant", access=AccessMode.READ_ONLY, depends_on=[tid_a]),
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    res_ro = runner.execute_task(str(row_ro["task_id"]), paths=paths)
    assert res_ro.state == TaskState.FAILED
    assert res_ro.observed.failure_kind == FailureKind.CRASH
    assert "size exceeds limit" in (res_ro.observed.failure_detail or "")
    assert digest_spy.call_count == 0

    # 2. Write CLI dependant MUST ALSO fail on snapshot budget BEFORE `_non_git_integration_snapshot_digest` is called.
    row_wr, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r8-cli-bud-wr",
        project_root=str(ng_proj),
        brief=TaskBrief(goal="Write Dependant", access=AccessMode.WRITE, write_scope=["app.py"], depends_on=[tid_a]),
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    res_wr = runner.execute_task(str(row_wr["task_id"]), paths=paths)
    assert res_wr.state == TaskState.FAILED
    assert res_wr.observed.failure_kind == FailureKind.CRASH
    assert "size exceeds limit" in (res_wr.observed.failure_detail or "")
    assert digest_spy.call_count == 0


# ── Codex Part B Round-9 Blind Review Regressions ────────────────────────────


def test_r9_git_native_submit_ignores_untouched_hydrated_file_and_keeps_it_for_checks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify
    from oh_bros.contracts import AcceptanceCriterion, ClaimedReport, DecisionKind, TaskExecutionResult
    from oh_bros.workspace.integrator import integrate_accepted_tasks

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r9_submit_hydrated"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / "base.txt").write_text("v0\n", encoding="utf-8")
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; Path(\'generated.txt\').write_text(\'hydrated-v1\\n\', encoding=\'utf-8\')"'
    )
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        "  baseline_required: false\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r9-git-submit-hydrated"
    check_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "assert Path('generated.txt').read_text(encoding='utf-8') == 'hydrated-v1\\n'; "
        "assert Path('b.py').read_text(encoding='utf-8').strip() == 'B = 1'\""
    )
    brief_b = TaskBrief(
        goal="Edit b.py while relying on hydrated generated.txt",
        access=AccessMode.WRITE,
        write_scope=["b.py"],
        acceptance_criteria=[
            AcceptanceCriterion(id="AC-1", text="generated.txt preserved during check", check=check_cmd)
        ],
    )
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r9-git-submit-clean",
        project_root=str(git_repo),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_b = str(row_b["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "hydrated-v1\n"

    # 1. Worker edits ONLY in-scope `b.py` and submits: untouched `generated.txt` MUST NOT be flagged or deleted.
    (work_b / "b.py").write_text("B = 1\n", encoding="utf-8")
    ledger.ack_native_task(run_id, tid_b, lease_token=row_b["lease_token"])
    row_b_run = ledger.get_task(tid_b)
    assert row_b_run is not None
    state_b, obs_b = native_verify.verify_native_write_submission(
        row_b_run,
        r0,
        brief_b,
        attempt=int(row_b_run["attempt"]),
        raw_report="## Status\ndone\n\n## Summary\nwrote b.py",
        files_touched=["b.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert state_b == TaskState.SUCCEEDED, obs_b.failure_detail
    assert obs_b.scope_violations == []
    assert obs_b.reverted_violations == []
    assert obs_b.untracked_files == ["b.py"]
    assert len(obs_b.checks) == 1 and obs_b.checks[0].passed is True
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "hydrated-v1\n"
    assert obs_b.diff_artifact_ref is not None
    patch_text = Path(obs_b.diff_artifact_ref).read_text(encoding="utf-8")
    assert "b.py" in patch_text
    assert "generated.txt" not in patch_text

    # Integrating task B MUST commit only `b.py` and NEVER leak `generated.txt` into the integration branch.
    slot_b = str(next(x for x in ledger.list_active_leases() if x["task_id"] == tid_b)["slot_id"])
    assert ledger.commit_attempt_result(
        result=TaskExecutionResult(
            run_id=run_id,
            task_id=tid_b,
            attempt=int(row_b_run["attempt"]),
            state=state_b,
            claimed=ClaimedReport(status="done", summary="wrote b.py", files_touched=["b.py"]),
            observed=obs_b,
        ),
        slot_id=slot_b,
    )
    row_b_done = ledger.get_task(tid_b)
    assert row_b_done is not None
    ledger.record_decision(
        run_id=run_id,
        task_id=tid_b,
        expected_revision=int(row_b_done["revision"]),
        decision=DecisionKind.ACCEPT,
        feedback="ok",
    )
    out_b = integrate_accepted_tasks(run_id, ledger=ledger, paths=paths, defer_verification=True)
    assert tid_b in out_b.merged_tasks
    assert out_b.integration_branch is not None
    int_files = subprocess.run(
        ["git", "ls-tree", "-r", "--name-only", out_b.integration_branch],
        cwd=git_repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.splitlines()
    assert "b.py" in int_files
    assert "generated.txt" not in int_files

    # 2. Unrestricted write_scope=[] also keeps untouched `generated.txt` strictly local (not in diff.patch or integration).
    brief_open = TaskBrief(goal="Unrestricted edit c.py", access=AccessMode.WRITE, write_scope=[])
    row_open, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r9-git-submit-open",
        project_root=str(git_repo),
        brief=brief_open,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_open = str(row_open["task_id"])
    r_open = ledger.get_run(run_id)
    assert r_open is not None
    prep_open = native_verify.prepare_native_write_workspace(row_open, r_open, brief_open, ledger=ledger, paths=paths)
    work_open = Path(prep_open["worktree_path"])
    (work_open / "c.py").write_text("C = 1\n", encoding="utf-8")
    ledger.ack_native_task(run_id, tid_open, lease_token=row_open["lease_token"])
    row_open_run = ledger.get_task(tid_open)
    assert row_open_run is not None
    state_open, obs_open = native_verify.verify_native_write_submission(
        row_open_run,
        r_open,
        brief_open,
        attempt=int(row_open_run["attempt"]),
        raw_report="## Status\ndone\n\n## Summary\nwrote c.py",
        files_touched=["c.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert state_open == TaskState.SUCCEEDED, obs_open.failure_detail
    assert obs_open.untracked_files == ["c.py"]
    assert obs_open.diff_artifact_ref is not None
    assert "generated.txt" not in Path(obs_open.diff_artifact_ref).read_text(encoding="utf-8")
    slot_open = str(next(x for x in ledger.list_active_leases() if x["task_id"] == tid_open)["slot_id"])
    assert ledger.commit_attempt_result(
        result=TaskExecutionResult(
            run_id=run_id,
            task_id=tid_open,
            attempt=int(row_open_run["attempt"]),
            state=state_open,
            claimed=ClaimedReport(status="done", summary="wrote c.py", files_touched=["c.py"]),
            observed=obs_open,
        ),
        slot_id=slot_open,
    )
    row_open_done = ledger.get_task(tid_open)
    assert row_open_done is not None
    ledger.record_decision(
        run_id=run_id,
        task_id=tid_open,
        expected_revision=int(row_open_done["revision"]),
        decision=DecisionKind.ACCEPT,
        feedback="ok",
    )
    out_open = integrate_accepted_tasks(run_id, ledger=ledger, paths=paths, defer_verification=True)
    assert tid_open in out_open.merged_tasks
    int_files_after = subprocess.run(
        ["git", "ls-tree", "-r", "--name-only", out_b.integration_branch],
        cwd=git_repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.splitlines()
    assert "c.py" in int_files_after
    assert "generated.txt" not in int_files_after

    # 3. Worker editing out-of-scope hydrated `generated.txt` (hash differs): revert deletes the untracked
    #    file, and post-revert hydration baseline verification (R11 HIGH #1) MUST fail closed with
    #    `TaskState.FAILED`, recording `generated.txt` in both `scope_violations` and `revert_failures`.
    brief_tamper = TaskBrief(
        goal="Tamper with generated.txt",
        access=AccessMode.WRITE,
        write_scope=["b2.py"],
    )
    row_tamper, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r9-git-submit-tamper",
        project_root=str(git_repo),
        brief=brief_tamper,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_tamper = str(row_tamper["task_id"])
    r_tamper = ledger.get_run(run_id)
    assert r_tamper is not None
    prep_tamper = native_verify.prepare_native_write_workspace(
        row_tamper, r_tamper, brief_tamper, ledger=ledger, paths=paths
    )
    work_tamper = Path(prep_tamper["worktree_path"])
    (work_tamper / "b2.py").write_text("B2 = 1\n", encoding="utf-8")
    (work_tamper / "generated.txt").write_text("worker-tampered\n", encoding="utf-8")
    ledger.ack_native_task(run_id, tid_tamper, lease_token=row_tamper["lease_token"])
    row_tamper_run = ledger.get_task(tid_tamper)
    assert row_tamper_run is not None
    state_tamper, obs_tamper = native_verify.verify_native_write_submission(
        row_tamper_run,
        r_tamper,
        brief_tamper,
        attempt=int(row_tamper_run["attempt"]),
        raw_report="## Status\ndone\n\n## Summary\nwrote b2.py",
        files_touched=["b2.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert state_tamper == TaskState.FAILED
    assert obs_tamper.scope_violations == ["generated.txt"]
    assert obs_tamper.revert_failures == ["generated.txt"]
    assert obs_tamper.reverted_violations == []
    assert not (work_tamper / "generated.txt").exists()


def test_r9_git_native_refresh_rollback_overwrites_h2_hydrated_file_with_h1_backup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify
    from oh_bros.contracts import AcceptanceCriterion

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r9_rollback"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / "version.txt").write_text("v1\n", encoding="utf-8")
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('generated.txt').write_text(v + '\\n', encoding='utf-8'); "
        "(Path('h2_only.txt').write_text('h2\\n', encoding='utf-8') if v == 'v2' else None)\""
    )
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        "  baseline_required: true\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r9-git-rollback"
    noop_check = f'"{sys.executable}" -c "import sys; sys.exit(0)"'
    brief_a = TaskBrief(goal="Advance version.txt to v2", access=AccessMode.WRITE, write_scope=["version.txt"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r9-rb-a",
        project_root=str(git_repo),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)

    brief_b = TaskBrief(
        goal="Downstream B on H1",
        access=AccessMode.WRITE,
        write_scope=["b.py"],
        depends_on=[tid_a],
        acceptance_criteria=[AcceptanceCriterion(id="AC-1", text="noop", check=noop_check)],
    )
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r9-rb-b",
        project_root=str(git_repo),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_b = str(row_b["task_id"])
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])
    meta_b_path = Path(prep_b["prompt_path"])
    meta_b_h1_text = meta_b_path.read_text(encoding="utf-8")
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "v1\n"

    # Upstream A integrates version.txt = "v2\n" to create H2 on the integration branch.
    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="version.txt",
        content="v2\n",
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks

    # During refresh of B from H1 -> H2, H2 hydration writes `generated.txt = "v2\n"` and `h2_only.txt`,
    # then `ensure_baseline` raises. Rollback MUST overwrite `generated.txt` back to `"v1\n"`, delete `h2_only.txt`,
    # restore HEAD == H1, and restore H1 metadata.
    saw_h2_hydrated = False

    def _fail_ensure_baseline(*args: Any, **kwargs: Any) -> Any:
        nonlocal saw_h2_hydrated
        assert (work_b / "generated.txt").read_text(encoding="utf-8") == "v2\n"
        assert (work_b / "h2_only.txt").read_text(encoding="utf-8") == "h2\n"
        saw_h2_hydrated = True
        raise RuntimeError("baseline failed on H2")

    monkeypatch.setattr(native_verify, "ensure_baseline", _fail_ensure_baseline)
    ledger.ack_native_task(run_id, tid_b, lease_token=row_b["lease_token"])
    status, detail = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)
    assert status == "error"
    assert "baseline failed on H2" in detail
    assert saw_h2_hydrated is True

    head_after = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head_after == h1_sha
    assert (work_b / "version.txt").read_text(encoding="utf-8") == "v1\n"
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "v1\n"
    assert not (work_b / "h2_only.txt").exists()
    assert meta_b_path.read_text(encoding="utf-8") == meta_b_h1_text
    row_b_after = ledger.get_task(tid_b)
    assert row_b_after is not None and row_b_after["base_commit_used"] == h1_sha


def test_r9_runner_checks_snapshot_budget_before_hashing_on_resume_and_post_channel_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import native_verify
    from oh_bros.paths import resolve_worktree_root
    from oh_bros.workspace import isolation

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    ng_proj = tmp_path / "ng_r9_runner_budget"
    ng_proj.mkdir()
    (ng_proj / "base.txt").write_text("v0\n", encoding="utf-8")
    (ng_proj / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "max_snapshot_bytes: 2048\n"
        "hydration:\n"
        "  mode: none\n"
        "verification:\n"
        "  baseline_required: false\n",
        encoding="utf-8",
    )

    run_id = "r-r9-runner-ng-budget"
    brief_a = TaskBrief(goal="NG Upstream A", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r9-run-bud-a",
        project_root=str(ng_proj),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)
    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="contracts.py",
        content='VER = "v1"\n',
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks
    int_snap = Path(str(out_a.integration_worktree))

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

    # 1. Resume path (`runner.py:2085`): oversized `integration/snapshot` MUST fail on budget BEFORE hashing.
    row_resume, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r9-run-bud-resume",
        project_root=str(ng_proj),
        brief=TaskBrief(
            goal="Resume Write Dependant",
            access=AccessMode.WRITE,
            write_scope=["app.py"],
            depends_on=[tid_a],
            session_mode="resume",
            resume_session_id="sid-r9-resume",
        ),
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    tid_resume = str(row_resume["task_id"])
    wt_root = resolve_worktree_root(ng_proj, paths=paths)
    reuse_dir = wt_root / f"{run_id[:8]}-{tid_resume}-a1"
    reuse_dir.mkdir(parents=True, exist_ok=True)
    (reuse_dir / "base.txt").write_text("v0\n", encoding="utf-8")
    (reuse_dir / "contracts.py").write_text('VER = "v1"\n', encoding="utf-8")
    resume_task_dir = paths.runs_dir / run_id / "tasks" / tid_resume
    resume_baseline = resume_task_dir / "baselines" / reuse_dir.name
    resume_baseline.mkdir(parents=True, exist_ok=True)
    (resume_baseline / "base.txt").write_text("v0\n", encoding="utf-8")
    (resume_baseline / "contracts.py").write_text('VER = "v1"\n', encoding="utf-8")
    (resume_task_dir / "upstream_snapshot_digest.txt").write_text("prior-digest", encoding="utf-8")
    ledger.set_task_paths(tid_resume, prompt_path="", worktree_path=str(reuse_dir))

    huge_file = int_snap / "huge.dat"
    huge_file.write_bytes(b"X" * 4096)

    digest_spy = Mock(wraps=runner._non_git_integration_snapshot_digest)
    spawn_spy = Mock(side_effect=AssertionError("spawn_managed_process must not run on budget breach"))
    with monkeypatch.context() as mp:
        mp.setattr(runner, "_non_git_integration_snapshot_digest", digest_spy)
        mp.setattr(runner, "spawn_managed_process", spawn_spy)
        res_resume = runner.execute_task(tid_resume, paths=paths)
    assert res_resume.state == TaskState.FAILED
    assert res_resume.observed.failure_kind == FailureKind.CRASH
    assert "size exceeds limit" in (res_resume.observed.failure_detail or "")
    assert digest_spy.call_count == 0
    assert spawn_spy.call_count == 0

    # 2. Post-channel-wait path (`runner.py:2851`): `integration/snapshot` grows oversized WHILE waiting for
    #    channel lease -> MUST abort cleanly on budget BEFORE `_non_git_integration_snapshot_digest` is called.
    real_wait_channel = runner._wait_for_channel_lease
    for req_id, access, write_scope in (
        ("r9-run-bud-wait-wr", AccessMode.WRITE, ["app2.py"]),
        ("r9-run-bud-wait-ro", AccessMode.READ_ONLY, []),
    ):
        if huge_file.exists():
            huge_file.unlink()
        row_wait, _ = ledger.prepare_task(
            run_id=run_id,
            request_id=req_id,
            project_root=str(ng_proj),
            brief=TaskBrief(
                goal=f"Post-wait {access.value} dependant",
                access=access,
                write_scope=write_scope,
                depends_on=[tid_a],
            ),
            agent_id=agent.agent_id,
            family=agent.family,
            model="gpt-5",
            effort="high",
        )
        post_wait_digest_spy = Mock(wraps=runner._non_git_integration_snapshot_digest)
        file_hash_spy = Mock(wraps=isolation._sha256_regular_file_nofollow)
        wait_spawn_spy = Mock(side_effect=AssertionError("spawn_managed_process must not run after post-wait breach"))

        def _grow_snapshot_during_wait(*args: Any, **kwargs: Any) -> tuple[str | None, float]:
            slot, waited = real_wait_channel(*args, **kwargs)
            huge_file.write_bytes(b"X" * 4096)
            post_wait_digest_spy.reset_mock()
            return slot, waited

        with monkeypatch.context() as mp:
            mp.setattr(runner, "_non_git_integration_snapshot_digest", post_wait_digest_spy)
            mp.setattr(isolation, "_sha256_regular_file_nofollow", file_hash_spy)
            mp.setattr(runner, "_wait_for_channel_lease", _grow_snapshot_during_wait)
            mp.setattr(runner, "spawn_managed_process", wait_spawn_spy)
            res_wait = runner.execute_task(str(row_wait["task_id"]), paths=paths)
        assert res_wait.state == TaskState.INTERRUPTED
        assert res_wait.observed.failure_kind == FailureKind.CANCELLED
        expected = "Read-only snapshot exceeds budget" if access == AccessMode.READ_ONLY else "size exceeds limit"
        assert expected in (res_wait.observed.failure_detail or "")
        assert all(call.args[0] != huge_file for call in file_hash_spy.call_args_list)
        assert post_wait_digest_spy.call_count == 0
        assert wait_spawn_spy.call_count == 0


# ── Codex Part B Round-10 Blind Review Regressions ───────────────────────────


def test_r10_deleting_out_of_scope_hydrated_file_triggers_scope_violation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r10_delete_hydrated"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / "base.txt").write_text("v0\n", encoding="utf-8")
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; Path(\'generated.txt\').write_text(\'hydrated-v1\\n\', encoding=\'utf-8\')"'
    )
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        "  baseline_required: false\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r10-delete-hydrated"

    # Case 1: Worker edits in-scope `b.py` AND DELETES out-of-scope hydrated `generated.txt` -> MUST fail closed.
    brief_del = TaskBrief(goal="Delete hydrated file", access=AccessMode.WRITE, write_scope=["b.py"])
    row_del, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r10-del",
        project_root=str(git_repo),
        brief=brief_del,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_del = str(row_del["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_del = native_verify.prepare_native_write_workspace(row_del, r0, brief_del, ledger=ledger, paths=paths)
    work_del = Path(prep_del["worktree_path"])
    assert (work_del / "generated.txt").is_file()

    (work_del / "b.py").write_text("B = 1\n", encoding="utf-8")
    (work_del / "generated.txt").unlink()
    ledger.ack_native_task(run_id, tid_del, lease_token=row_del["lease_token"])
    row_del_run = ledger.get_task(tid_del)
    assert row_del_run is not None
    state_del, obs_del = native_verify.verify_native_write_submission(
        row_del_run,
        r0,
        brief_del,
        attempt=int(row_del_run["attempt"]),
        raw_report="## Status\ndone\n\n## Summary\nwrote b.py",
        files_touched=["b.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert state_del == TaskState.FAILED
    assert "generated.txt" in obs_del.scope_violations
    assert "generated.txt" in obs_del.revert_failures

    # Case 2: Worker replaces out-of-scope hydrated `generated.txt` with an empty directory -> MUST fail closed.
    brief_dir = TaskBrief(goal="Replace hydrated file with dir", access=AccessMode.WRITE, write_scope=["b2.py"])
    row_dir, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r10-dir",
        project_root=str(git_repo),
        brief=brief_dir,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_dir = str(row_dir["task_id"])
    prep_dir = native_verify.prepare_native_write_workspace(row_dir, r0, brief_dir, ledger=ledger, paths=paths)
    work_dir = Path(prep_dir["worktree_path"])
    (work_dir / "b2.py").write_text("B2 = 1\n", encoding="utf-8")
    (work_dir / "generated.txt").unlink()
    (work_dir / "generated.txt").mkdir()
    ledger.ack_native_task(run_id, tid_dir, lease_token=row_dir["lease_token"])
    row_dir_run = ledger.get_task(tid_dir)
    assert row_dir_run is not None
    state_dir, obs_dir = native_verify.verify_native_write_submission(
        row_dir_run,
        r0,
        brief_dir,
        attempt=int(row_dir_run["attempt"]),
        raw_report="## Status\ndone\n\n## Summary\nwrote b2.py",
        files_touched=["b2.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert state_dir == TaskState.FAILED
    assert "generated.txt" in obs_dir.scope_violations
    assert "generated.txt" in obs_dir.revert_failures

    # Case 3: Replacing hydrated `generated.txt` with a reparse/symlink (even with identical bytes) -> MUST fail closed.
    brief_lnk = TaskBrief(goal="Replace hydrated file with link", access=AccessMode.WRITE, write_scope=["b3.py"])
    row_lnk, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r10-lnk",
        project_root=str(git_repo),
        brief=brief_lnk,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_lnk = str(row_lnk["task_id"])
    prep_lnk = native_verify.prepare_native_write_workspace(row_lnk, r0, brief_lnk, ledger=ledger, paths=paths)
    work_lnk = Path(prep_lnk["worktree_path"])
    (work_lnk / "b3.py").write_text("B3 = 1\n", encoding="utf-8")
    ledger.ack_native_task(run_id, tid_lnk, lease_token=row_lnk["lease_token"])
    row_lnk_run = ledger.get_task(tid_lnk)
    assert row_lnk_run is not None
    orig_is_reparse = native_verify.is_reparse_or_symlink
    target_gen = (work_lnk / "generated.txt").resolve()
    with monkeypatch.context() as mp:
        mp.setattr(
            native_verify,
            "is_reparse_or_symlink",
            lambda p: True if Path(p).resolve() == target_gen else orig_is_reparse(p),
        )
        state_lnk, obs_lnk = native_verify.verify_native_write_submission(
            row_lnk_run,
            r0,
            brief_lnk,
            attempt=int(row_lnk_run["attempt"]),
            raw_report="## Status\ndone\n\n## Summary\nwrote b3.py",
            files_touched=["b3.py"],
            duration_s=0.1,
            claimed_succeeded=True,
            ledger=ledger,
            paths=paths,
        )
    assert state_lnk == TaskState.FAILED
    assert "generated.txt" in obs_lnk.scope_violations
    assert "generated.txt" in obs_lnk.revert_failures


def test_r10_git_refresh_rollback_preserves_similar_name_without_stripping(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify
    from oh_bros.contracts import AcceptanceCriterion

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)

    # Part 1: Direct unit assertions on `_resolve_raw_inside` (verbatim whitespace + traversal/drive rejection).
    wt = tmp_path / "raw_wt"
    wt.mkdir()
    (wt / "cache").mkdir()
    (wt / "cache" / "keep.txt").write_text("keep\n", encoding="utf-8")
    (wt / "link_dir").mkdir()

    trailing = native_verify._resolve_raw_inside(wt, "cache ")
    assert trailing is not None
    assert trailing.name == "cache "
    assert trailing != wt / "cache"
    leading = native_verify._resolve_raw_inside(wt, " cache")
    assert leading is not None and leading.name == " cache"
    nested = native_verify._resolve_raw_inside(wt, "dir/sub ")
    assert nested is not None and nested.name == "sub " and nested.parent == wt / "dir"

    for bad in (
        "",
        "a\x00b",
        "/etc/passwd",
        "../escape",
        "a/../b",
        ".",
        "..",
        "./a",
        "a//b",
        "a/",
        "C:/evil",
        "C:evil",
        "c:\\evil",
    ):
        assert native_verify._resolve_raw_inside(wt, bad) is None, bad

    orig_reparse = native_verify.is_reparse_or_symlink
    link_dir_resolved = (wt / "link_dir").resolve()
    with monkeypatch.context() as mp:
        mp.setattr(
            native_verify,
            "is_reparse_or_symlink",
            lambda p: True if Path(p).resolve() == link_dir_resolved else orig_reparse(p),
        )
        # Symlink parent MUST be rejected, while leaf symlink itself stays addressable without following.
        assert native_verify._resolve_raw_inside(wt, "link_dir/inside.txt") is None
        assert native_verify._resolve_raw_inside(wt, "link_dir") == wt / "link_dir"

    # Part 2: Full Git refresh rollback with raw `-z` path `"cache "` MUST NEVER delete sibling `"cache"` dir.
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r10_raw_space"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / ".gitignore").write_text("cache/\n", encoding="utf-8")
    (git_repo / "version.txt").write_text("v1\n", encoding="utf-8")
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"import sys; from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "(Path('cache ').write_text('h2-space\\n', encoding='utf-8') if (v == 'v2' and sys.platform != 'win32') else None)\""
    )
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        "  baseline_required: true\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r10-raw-space"
    noop_check = f'"{sys.executable}" -c "import sys; sys.exit(0)"'
    brief_a = TaskBrief(goal="Advance to H2", access=AccessMode.WRITE, write_scope=["version.txt"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r10-sp-a",
        project_root=str(git_repo),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)

    brief_b = TaskBrief(
        goal="Downstream B with cache dir",
        access=AccessMode.WRITE,
        write_scope=["b.py"],
        depends_on=[tid_a],
        acceptance_criteria=[AcceptanceCriterion(id="AC-1", text="noop", check=noop_check)],
    )
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r10-sp-b",
        project_root=str(git_repo),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_b = str(row_b["task_id"])
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])
    (work_b / "cache").mkdir(parents=True, exist_ok=True)
    (work_b / "cache" / "keep.txt").write_text("precious\n", encoding="utf-8")

    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="version.txt",
        content="v2\n",
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks

    real_git = native_verify._git
    checked_out_h2 = False

    def _git_with_trailing_space_status(cwd: Path, *args: str) -> bytes:
        nonlocal checked_out_h2
        out = real_git(cwd, *args)
        if Path(cwd) == work_b and "checkout" in args and "--force" not in args:
            checked_out_h2 = True
        if (
            Path(cwd) == work_b
            and checked_out_h2
            and "status" in args
            and "--ignored=matching" in args
            and b"?? cache \x00" not in out
        ):
            out = out + b"?? cache \x00"
        return out

    monkeypatch.setattr(native_verify, "_git", _git_with_trailing_space_status)
    monkeypatch.setattr(
        native_verify,
        "ensure_baseline",
        lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("baseline fail")),
    )

    ledger.ack_native_task(run_id, tid_b, lease_token=row_b["lease_token"])
    status, detail = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)
    assert status == "error"
    assert "baseline fail" in detail
    assert (work_b / "cache").is_dir()
    assert (work_b / "cache" / "keep.txt").read_text(encoding="utf-8") == "precious\n"
    if sys.platform != "win32":
        assert not os.path.lexists(work_b / "cache ")


def test_r10_git_refresh_rollback_cleans_newly_created_gitignored_file_and_keeps_preexisting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify
    from oh_bros.contracts import AcceptanceCriterion

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r10_ignored_rollback"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / ".gitignore").write_text("*.log\nignored_dir/\n", encoding="utf-8")
    (git_repo / "version.txt").write_text("v1\n", encoding="utf-8")
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('generated.txt').write_text(v + '\\n', encoding='utf-8'); "
        "(Path('h2.log').write_text('h2-log\\n', encoding='utf-8') if v == 'v2' else None); "
        "(Path('ignored_dir').mkdir(exist_ok=True), "
        "Path('ignored_dir/h2_only.dat').write_text('h2-ign\\n', encoding='utf-8')) if v == 'v2' else None\""
    )
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        "  baseline_required: true\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r10-git-ignored-rb"
    noop_check = f'"{sys.executable}" -c "import sys; sys.exit(0)"'
    brief_a = TaskBrief(goal="Advance version.txt", access=AccessMode.WRITE, write_scope=["version.txt"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r10-ign-a",
        project_root=str(git_repo),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)

    brief_b = TaskBrief(
        goal="Downstream B on H1 with pre-existing ignored files",
        access=AccessMode.WRITE,
        write_scope=["b.py"],
        depends_on=[tid_a],
        acceptance_criteria=[AcceptanceCriterion(id="AC-1", text="noop", check=noop_check)],
    )
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r10-ign-b",
        project_root=str(git_repo),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_b = str(row_b["task_id"])
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])

    # Pre-existing gitignored files under H1 MUST survive H2 rollback.
    (work_b / "pre.log").write_text("pre-existing-log\n", encoding="utf-8")
    (work_b / "ignored_dir").mkdir(parents=True, exist_ok=True)
    (work_b / "ignored_dir" / "pre_keep.dat").write_text("pre-existing-dir-file\n", encoding="utf-8")

    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="version.txt",
        content="v2\n",
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks

    saw_h2_ignored = False

    def _fail_after_seeing_h2_ignored(*args: Any, **kwargs: Any) -> Any:
        nonlocal saw_h2_ignored
        assert (work_b / "h2.log").read_text(encoding="utf-8") == "h2-log\n"
        assert (work_b / "ignored_dir" / "h2_only.dat").read_text(encoding="utf-8") == "h2-ign\n"
        saw_h2_ignored = True
        raise RuntimeError("H2 baseline boom")

    monkeypatch.setattr(native_verify, "ensure_baseline", _fail_after_seeing_h2_ignored)
    ledger.ack_native_task(run_id, tid_b, lease_token=row_b["lease_token"])
    status, detail = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)
    assert status == "error"
    assert "H2 baseline boom" in detail
    assert saw_h2_ignored is True

    # Newly created H2 gitignored files MUST be deleted; pre-existing H1 gitignored files MUST be preserved!
    assert not (work_b / "h2.log").exists()
    assert not (work_b / "ignored_dir" / "h2_only.dat").exists()
    assert (work_b / "pre.log").read_text(encoding="utf-8") == "pre-existing-log\n"
    assert (work_b / "ignored_dir" / "pre_keep.dat").read_text(encoding="utf-8") == "pre-existing-dir-file\n"
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "v1\n"
    head_after = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head_after == h1_sha


def test_r10_git_refresh_rollback_handles_tracked_modification_and_verifies_head_before_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify
    from oh_bros.contracts import AcceptanceCriterion

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r10_tracked_mod_rb"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / "version.txt").write_text("v1\n", encoding="utf-8")
    # On H2, custom hydration ALSO modifies the tracked file `version.txt` (which differs between H1 and H2)!
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('generated.txt').write_text(v + '\\n', encoding='utf-8'); "
        "(Path('version.txt').write_text('v2-mutated-by-hydrate\\n', encoding='utf-8') if v == 'v2' else None)\""
    )
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        "  baseline_required: true\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r10-tracked-rb"
    noop_check = f'"{sys.executable}" -c "import sys; sys.exit(0)"'
    brief_a = TaskBrief(goal="Advance version.txt to v2", access=AccessMode.WRITE, write_scope=["version.txt"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r10-tr-a",
        project_root=str(git_repo),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)

    brief_b = TaskBrief(
        goal="Downstream B tracked mod rollback",
        access=AccessMode.WRITE,
        write_scope=["b.py"],
        depends_on=[tid_a],
        acceptance_criteria=[AcceptanceCriterion(id="AC-1", text="noop", check=noop_check)],
    )
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r10-tr-b",
        project_root=str(git_repo),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_b = str(row_b["task_id"])
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])
    meta_b_path = Path(prep_b["prompt_path"])
    meta_b_h1_text = meta_b_path.read_text(encoding="utf-8")

    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="version.txt",
        content="v2\n",
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks
    assert out_a.integration_branch is not None
    h2_sha = subprocess.run(
        ["git", "rev-parse", out_a.integration_branch], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert h2_sha != h1_sha

    # Part A: H2 hydration modified tracked `version.txt` before `ensure_baseline` failed ->
    # rollback MUST force-reset/checkout cleanly back to H1 and restore H1 files + metadata.
    saw_mutated_tracked = False

    def _fail_after_tracked_mod(*args: Any, **kwargs: Any) -> Any:
        nonlocal saw_mutated_tracked
        assert (work_b / "version.txt").read_text(encoding="utf-8") == "v2-mutated-by-hydrate\n"
        saw_mutated_tracked = True
        raise RuntimeError("baseline failed after tracked mod")

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "ensure_baseline", _fail_after_tracked_mod)
        ledger.ack_native_task(run_id, tid_b, lease_token=row_b["lease_token"])
        status_a, detail_a = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)
    assert status_a == "error"
    assert "baseline failed after tracked mod" in detail_a
    assert "rollback failed" not in detail_a
    assert saw_mutated_tracked is True
    head_a = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head_a == h1_sha
    assert (work_b / "version.txt").read_text(encoding="utf-8") == "v1\n"
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "v1\n"
    assert meta_b_path.read_text(encoding="utf-8") == meta_b_h1_text

    # Part B: If rollback checkout fails so HEAD stays at H2 after H2 metadata was written,
    # H1 metadata MUST NOT be written back and returned detail MUST preserve the rollback failure reason!
    real_git = native_verify._git
    real_write_text = native_verify.write_text_atomic
    meta_writes: list[str] = []

    def _spy_write_text(path: Path, text: str) -> None:
        if Path(path) == meta_b_path:
            meta_writes.append(text)
        real_write_text(path, text)

    def _fail_rollback_checkout(cwd: Path, *args: str) -> bytes:
        if Path(cwd) == work_b and args[:3] == ("checkout", "--force", "--detach"):
            raise RuntimeError("checkout locked during rollback")
        return real_git(cwd, *args)

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "write_text_atomic", _spy_write_text)
        mp.setattr(native_verify, "_git", _fail_rollback_checkout)
        mp.setattr(
            ledger,
            "set_task_base_commit_used",
            lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("ledger update boom")),
        )
        status_b, detail_b = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)

    assert status_b == "error"
    assert "ledger update boom" in detail_b
    assert "rollback failed" in detail_b
    assert "checkout locked during rollback" in detail_b
    assert "HEAD mismatch" in detail_b
    head_b = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head_b == h2_sha
    # Only the forward H2 metadata write occurred; H1 metadata was NOT written back!
    assert len(meta_writes) == 1
    assert json.loads(meta_b_path.read_text(encoding="utf-8"))["base_commit"] == h2_sha


def test_r10_native_verify_added_lines_excludes_untouched_hydrated_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r10_added_lines"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / "base.txt").write_text("v0\n", encoding="utf-8")
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "Path('generated.txt').write_text(''.join(f'hydrated-line-{i}\\n' for i in range(100)), encoding='utf-8')\""
    )
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        "  baseline_required: false\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r10-added-lines"
    brief_b = TaskBrief(goal="Add 1 line in b.py", access=AccessMode.WRITE, write_scope=["b.py"])
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r10-lines-b",
        project_root=str(git_repo),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_b = str(row_b["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])
    assert len((work_b / "generated.txt").read_text(encoding="utf-8").splitlines()) == 100

    # Worker adds ONLY 1 line in `b.py`, leaving 100-line `generated.txt` untouched.
    (work_b / "b.py").write_text("B = 1\n", encoding="utf-8")
    ledger.ack_native_task(run_id, tid_b, lease_token=row_b["lease_token"])
    row_b_run = ledger.get_task(tid_b)
    assert row_b_run is not None
    state_b, obs_b = native_verify.verify_native_write_submission(
        row_b_run,
        r0,
        brief_b,
        attempt=int(row_b_run["attempt"]),
        raw_report="## Status\ndone\n\n## Summary\nwrote b.py",
        files_touched=["b.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert state_b == TaskState.SUCCEEDED, obs_b.failure_detail
    assert obs_b.untracked_files == ["b.py"]
    assert obs_b.diff_files == []
    assert obs_b.added_lines == 1
    assert obs_b.removed_lines == 0
    assert (work_b / "generated.txt").is_file()


def test_r10_runner_non_git_snapshot_digest_respects_excludes_and_preflights_resume_baseline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from oh_bros import native_verify
    from oh_bros.paths import resolve_worktree_root
    from oh_bros.workspace.isolation import WorkspaceSnapshotError

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    ng_proj = tmp_path / "ng_r10_excludes_and_resume"
    ng_proj.mkdir()
    (ng_proj / "base.txt").write_text("v0\n", encoding="utf-8")
    (ng_proj / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "max_snapshot_bytes: 2048\n"
        "snapshot_exclude:\n"
        "  - 'cache/**'\n"
        "  - '*.cache'\n"
        "hydration:\n"
        "  mode: none\n"
        "verification:\n"
        "  baseline_required: false\n",
        encoding="utf-8",
    )

    run_id = "r-r10-runner-excl-resume"
    brief_a = TaskBrief(goal="NG Upstream A", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r10-excl-a",
        project_root=str(ng_proj),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)
    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="contracts.py",
        content='VER = "v1"\n',
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks
    int_snap = Path(str(out_a.integration_worktree))
    run_dir = paths.runs_dir / run_id

    # Part A: Large excluded cache files in `integration/snapshot` (> max_snapshot_bytes=2048) MUST NEVER be read/hashed!
    (int_snap / "cache").mkdir(parents=True, exist_ok=True)
    (int_snap / "cache" / "huge.bin").write_bytes(b"C" * 8192)
    (int_snap / "sub").mkdir(parents=True, exist_ok=True)
    (int_snap / "sub" / "ignored.cache").write_bytes(b"D" * 8192)

    contract = runner.load_project_contract(ng_proj)
    excludes = runner._non_git_integration_budget_excludes(contract, is_read_only=False)

    if sys.platform == "win32":
        hashed_files: list[str] = []
        real_bounded = runner._sha256_regular_file_nofollow_bounded

        def _spy_bounded(path: Path, root_resolved: Path, **kw: Any) -> tuple[str, int]:
            hashed_files.append(path.relative_to(int_snap).as_posix())
            return real_bounded(path, root_resolved, **kw)

        with monkeypatch.context() as mp:
            mp.setattr(runner, "_sha256_regular_file_nofollow_bounded", _spy_bounded)
            digest1 = runner._non_git_integration_snapshot_digest(
                run_dir,
                int_snap,
                exclude_patterns=excludes,
                max_files=contract.max_snapshot_files,
                max_bytes=contract.max_snapshot_bytes,
            )
        assert "contracts.py" in hashed_files
        assert "cache/huge.bin" not in hashed_files
        assert "sub/ignored.cache" not in hashed_files
    else:
        opened_names: list[str] = []
        real_open = os.open

        def _spy_open(path: Any, flags: int, *args: Any, **kwargs: Any) -> int:
            if kwargs.get("dir_fd") is not None:
                opened_names.append(os.fspath(path))
            return real_open(path, flags, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(os, "open", _spy_open)
            digest1 = runner._non_git_integration_snapshot_digest(
                run_dir,
                int_snap,
                exclude_patterns=excludes,
                max_files=contract.max_snapshot_files,
                max_bytes=contract.max_snapshot_bytes,
            )
        assert "contracts.py" in opened_names
        assert "cache" not in opened_names
        assert "huge.bin" not in opened_names
        assert "ignored.cache" not in opened_names

    # Mutating excluded cache files MUST NOT change the integration snapshot digest.
    (int_snap / "cache" / "huge.bin").write_bytes(b"E" * 16384)
    digest2 = runner._non_git_integration_snapshot_digest(
        run_dir,
        int_snap,
        exclude_patterns=excludes,
        max_files=contract.max_snapshot_files,
        max_bytes=contract.max_snapshot_bytes,
    )
    assert digest2 == digest1

    # Direct budget enforcement on `_bounded_filtered_snapshot_hashes` raises `WorkspaceSnapshotError` on overflow.
    overflow_tree = tmp_path / "overflow_tree"
    overflow_tree.mkdir()
    (overflow_tree / "a.txt").write_bytes(b"A" * 64)
    (overflow_tree / "b.txt").write_bytes(b"B" * 64)
    with pytest.raises(WorkspaceSnapshotError, match="file count exceeded"):
        runner._bounded_filtered_snapshot_hashes(overflow_tree, max_files=1, max_bytes=1024)
    with pytest.raises(WorkspaceSnapshotError, match="size exceeded"):
        runner._bounded_filtered_snapshot_hashes(overflow_tree, max_files=10, max_bytes=100)

    # Full `runner.execute_task` on a non-Git write dependant succeeds cleanly with excluded 16KiB cache in `int_snap`.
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
    adapter_cls = type(runner.get_adapter("codex", paths=paths))

    def _fake_build(self: Any, *, brief: TaskBrief, cwd: Path, attempt_dir: Path, **kw: Any) -> Any:
        report = "## Status\ndone\n## Summary\nok\n## Findings\n- none\n## Open Questions\n- none"
        script = (
            "from pathlib import Path\n"
            "assert not Path('cache/huge.bin').exists()\n"
            "Path('impl.py').write_text('OK = 1\\n', encoding='utf-8')\n"
            f"Path({str(attempt_dir / 'last.md')!r}).write_text({report!r}, encoding='utf-8')\n"
        )
        return SimpleNamespace(
            argv=[sys.executable, "-I", "-c", script],
            cwd=cwd,
            env=os.environ.copy(),
            stdin_bytes=b"",
            last_message_file=attempt_dir / "last.md",
        )

    row_wr, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r10-excl-wr",
        project_root=str(ng_proj),
        brief=TaskBrief(goal="Write dependant with excluded cache", access=AccessMode.WRITE, write_scope=["impl.py"], depends_on=[tid_a]),
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    with monkeypatch.context() as mp:
        mp.setattr(adapter_cls, "build_invocation", _fake_build)
        res_wr = runner.execute_task(str(row_wr["task_id"]), paths=paths)
    assert res_wr.state == TaskState.SUCCEEDED, res_wr.observed.failure_detail

    # Part B: Legacy `resume_baseline` (no `upstream_snapshot_digest.txt`) MUST run `preflight_snapshot_budget`
    # on `resume_baseline` BEFORE hashing `resume_baseline`!
    row_resume, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r10-legacy-resume",
        project_root=str(ng_proj),
        brief=TaskBrief(
            goal="Legacy resume preflight check",
            access=AccessMode.WRITE,
            write_scope=["impl2.py"],
            depends_on=[tid_a],
            session_mode="resume",
            resume_session_id="sid-r10-legacy",
        ),
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    tid_resume = str(row_resume["task_id"])
    wt_root = resolve_worktree_root(ng_proj, paths=paths)
    reuse_dir = wt_root / f"{run_id[:8]}-{tid_resume}-a1"
    reuse_dir.mkdir(parents=True, exist_ok=True)
    (reuse_dir / "base.txt").write_text("v0\n", encoding="utf-8")
    (reuse_dir / "contracts.py").write_text('VER = "v1"\n', encoding="utf-8")
    resume_task_dir = run_dir / "tasks" / tid_resume
    resume_baseline = resume_task_dir / "baselines" / reuse_dir.name
    resume_baseline.mkdir(parents=True, exist_ok=True)
    (resume_baseline / "base.txt").write_text("v0\n", encoding="utf-8")
    (resume_baseline / "contracts.py").write_text('VER = "v1"\n', encoding="utf-8")
    # Oversized NON-excluded file in `resume_baseline` (> max_snapshot_bytes=2048); NO digest file (legacy path!).
    (resume_baseline / "oversized_legacy.dat").write_bytes(b"Z" * 4096)
    assert not (resume_task_dir / "upstream_snapshot_digest.txt").exists()
    ledger.set_task_paths(tid_resume, prompt_path="", worktree_path=str(reuse_dir))

    preflight_spy = Mock(wraps=runner.preflight_snapshot_budget)
    hash_spy = Mock(wraps=runner._bounded_filtered_snapshot_hashes)
    spawn_spy = Mock(side_effect=AssertionError("spawn_managed_process must not run on legacy resume budget breach"))

    with monkeypatch.context() as mp:
        mp.setattr(runner, "preflight_snapshot_budget", preflight_spy)
        mp.setattr(runner, "_bounded_filtered_snapshot_hashes", hash_spy)
        mp.setattr(runner, "spawn_managed_process", spawn_spy)
        res_resume = runner.execute_task(tid_resume, paths=paths)

    assert res_resume.state == TaskState.FAILED
    assert res_resume.observed.failure_kind == FailureKind.CRASH
    assert "size exceeds limit" in (res_resume.observed.failure_detail or "")
    assert any(Path(call.args[0]) == resume_baseline for call in preflight_spy.call_args_list)
    assert not any(Path(call.args[0]) == resume_baseline for call in hash_spy.call_args_list)
    assert spawn_spy.call_count == 0


# ── Codex Part B Round-11 Blind Review Regressions ───────────────────────────


def test_r11_revert_out_of_scope_deleted_hydrated_file_records_revert_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r11_post_revert_hydrated"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / "base.txt").write_text("v0\n", encoding="utf-8")
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        "\"from pathlib import Path; Path('generated.txt').write_text('hydrated-v1\\n', encoding='utf-8')\""
    )
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        "  baseline_required: false\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r11-post-revert-hyd"

    # Case 1: Worker modifies out-of-scope hydrated `generated.txt` -> revert_out_of_scope deletes it ->
    # post-revert observation MUST re-check hydrated baseline and fail closed with revert_failures!
    brief_mod = TaskBrief(goal="Modify hydrated file out-of-scope", access=AccessMode.WRITE, write_scope=["a.py"])
    row_mod, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-mod",
        project_root=str(git_repo),
        brief=brief_mod,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_mod = str(row_mod["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_mod = native_verify.prepare_native_write_workspace(row_mod, r0, brief_mod, ledger=ledger, paths=paths)
    work_mod = Path(prep_mod["worktree_path"])
    (work_mod / "a.py").write_text("A = 1\n", encoding="utf-8")
    (work_mod / "generated.txt").write_text("mutated-by-worker\n", encoding="utf-8")
    ledger.ack_native_task(run_id, tid_mod, lease_token=row_mod["lease_token"])
    row_mod_run = ledger.get_task(tid_mod)
    assert row_mod_run is not None

    state_mod, obs_mod = native_verify.verify_native_write_submission(
        row_mod_run,
        r0,
        brief_mod,
        attempt=int(row_mod_run["attempt"]),
        raw_report="## Status\ndone\n\n## Summary\nwrote a.py",
        files_touched=["a.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert state_mod == TaskState.FAILED
    assert "generated.txt" in obs_mod.scope_violations
    assert "generated.txt" in obs_mod.revert_failures
    assert "generated.txt" not in obs_mod.reverted_violations

    # Case 2: Deletion of out-of-scope hydrated `generated.txt` occurring BETWEEN first and second observations
    # MUST also be caught by post-revert baseline re-verification!
    brief_race = TaskBrief(goal="Mid-verify deletion", access=AccessMode.WRITE, write_scope=["b.py"])
    row_race, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-race",
        project_root=str(git_repo),
        brief=brief_race,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_race = str(row_race["task_id"])
    prep_race = native_verify.prepare_native_write_workspace(row_race, r0, brief_race, ledger=ledger, paths=paths)
    work_race = Path(prep_race["worktree_path"])
    (work_race / "b.py").write_text("B = 1\n", encoding="utf-8")
    ledger.ack_native_task(run_id, tid_race, lease_token=row_race["lease_token"])
    row_race_run = ledger.get_task(tid_race)
    assert row_race_run is not None

    real_enforce = native_verify.enforce_and_revert_out_of_scope

    def _delete_during_revert(*args: Any, **kwargs: Any) -> Any:
        res = real_enforce(*args, **kwargs)
        (work_race / "generated.txt").unlink()
        return res

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "enforce_and_revert_out_of_scope", _delete_during_revert)
        state_race, obs_race = native_verify.verify_native_write_submission(
            row_race_run,
            r0,
            brief_race,
            attempt=int(row_race_run["attempt"]),
            raw_report="## Status\ndone\n\n## Summary\nwrote b.py",
            files_touched=["b.py"],
            duration_s=0.1,
            claimed_succeeded=True,
            ledger=ledger,
            paths=paths,
        )
    assert state_race == TaskState.FAILED
    assert "generated.txt" in obs_race.scope_violations
    assert "generated.txt" in obs_race.revert_failures


def test_r11_git_refresh_rollback_restores_overwritten_preexisting_ignored_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify
    from oh_bros.contracts import AcceptanceCriterion

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r11_preexist_overwrite"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / ".gitignore").write_text("*.log\nignored_dir/\n", encoding="utf-8")
    (git_repo / "version.txt").write_text("v1\n", encoding="utf-8")
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('generated.txt').write_text(v + '\\n', encoding='utf-8'); "
        "(Path('pre.log').write_text('h2\\n', encoding='utf-8') if v == 'v2' else None); "
        "(Path('ignored_dir/pre_del.dat').unlink() if (v == 'v2' and Path('ignored_dir/pre_del.dat').exists()) else None)\""
    )
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        "  baseline_required: true\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r11-preexist-ow"
    noop_check = f'"{sys.executable}" -c "import sys; sys.exit(0)"'
    brief_a = TaskBrief(goal="Advance to H2", access=AccessMode.WRITE, write_scope=["version.txt"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-ow-a",
        project_root=str(git_repo),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)

    brief_b = TaskBrief(
        goal="Downstream B with pre-existing ignored files",
        access=AccessMode.WRITE,
        write_scope=["b.py"],
        depends_on=[tid_a],
        acceptance_criteria=[AcceptanceCriterion(id="AC-1", text="noop", check=noop_check)],
    )
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-ow-b",
        project_root=str(git_repo),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_b = str(row_b["task_id"])
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])

    # Pre-existing gitignored files under H1 that H2 hydration will overwrite / delete!
    (work_b / "pre.log").write_text("h1\n", encoding="utf-8")
    (work_b / "ignored_dir").mkdir(parents=True, exist_ok=True)
    (work_b / "ignored_dir" / "pre_del.dat").write_text("keep-h1\n", encoding="utf-8")

    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="version.txt",
        content="v2\n",
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks

    saw_h2_overwrite = False

    def _fail_after_h2_overwrite(*args: Any, **kwargs: Any) -> Any:
        nonlocal saw_h2_overwrite
        assert (work_b / "pre.log").read_text(encoding="utf-8") == "h2\n"
        assert not (work_b / "ignored_dir" / "pre_del.dat").exists()
        saw_h2_overwrite = True
        raise RuntimeError("H2 baseline boom")

    monkeypatch.setattr(native_verify, "ensure_baseline", _fail_after_h2_overwrite)
    ledger.ack_native_task(run_id, tid_b, lease_token=row_b["lease_token"])
    status, detail = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)
    assert status == "error"
    assert "H2 baseline boom" in detail
    assert "rollback failed" not in detail
    assert saw_h2_overwrite is True

    # Rollback MUST restore exact H1 bytes for overwritten AND deleted pre-existing files!
    assert (work_b / "pre.log").read_text(encoding="utf-8") == "h1\n"
    assert (work_b / "ignored_dir" / "pre_del.dat").read_text(encoding="utf-8") == "keep-h1\n"
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "v1\n"
    head_after = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head_after == h1_sha


def test_r11_git_refresh_rejects_staged_index_diff_even_when_worktree_matches_head(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r11_staged_index"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / "version.txt").write_text("v1\n", encoding="utf-8")
    (git_repo / "app.txt").write_text("orig\n", encoding="utf-8")
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r11-staged-idx"
    brief_a = TaskBrief(goal="Advance version.txt", access=AccessMode.WRITE, write_scope=["version.txt"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-stg-a",
        project_root=str(git_repo),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)

    brief_b = TaskBrief(goal="Downstream B", access=AccessMode.WRITE, write_scope=["app.txt"], depends_on=[tid_a])
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-stg-b",
        project_root=str(git_repo),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_b = str(row_b["task_id"])
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])

    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="version.txt",
        content="v2\n",
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks

    # Stage a different version of `app.txt` in the Git index, then restore worktree bytes to equal H1!
    (work_b / "app.txt").write_text("staged-only-content\n", encoding="utf-8")
    subprocess.run(["git", "add", "app.txt"], cwd=work_b, check=True, capture_output=True)
    (work_b / "app.txt").write_text("orig\n", encoding="utf-8")
    # Confirm `git diff --numstat H1` is empty while index holds staged content.
    numstat = subprocess.run(
        ["git", "diff", "--numstat", h1_sha], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout
    assert numstat == ""

    ledger.ack_native_task(run_id, tid_b, lease_token=row_b["lease_token"])
    status, detail = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)
    assert status == "dirty_conflict", detail
    # Staged index content and HEAD MUST be preserved untouched!
    staged_blob = subprocess.run(
        ["git", "show", ":app.txt"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout
    assert staged_blob == "staged-only-content\n"
    head_after = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head_after == h1_sha


def test_r11_raw_cleanup_and_restore_reject_swapped_parent_symlink_and_handle_trailing_space_parent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify
    from oh_bros.contracts import AcceptanceCriterion

    # Part A: Swapped parent directory -> real symlink (POSIX) or NTFS junction (Windows) MUST fail closed
    # on BOTH handle-bound deletion AND handle-bound restoration without touching the external target!
    wt = tmp_path / "wt_link_guard"
    wt.mkdir()
    outside = tmp_path / "outside_victim"
    outside.mkdir()
    victim = outside / "secret.txt"
    victim.write_text("precious-outside\n", encoding="utf-8")

    swapped_parent = wt / "sub"
    if sys.platform == "win32":
        import _winapi

        _winapi.CreateJunction(str(outside), str(swapped_parent))
    else:
        os.symlink(str(outside), str(swapped_parent), target_is_directory=True)
    try:
        with pytest.raises(OSError):
            native_verify._remove_raw_entry_inside(wt, "sub/secret.txt")
        assert victim.read_text(encoding="utf-8") == "precious-outside\n"

        with pytest.raises(OSError):
            native_verify._restore_raw_file_inside(wt, "sub/secret.txt", b"overwritten\n")
        assert victim.read_text(encoding="utf-8") == "precious-outside\n"
    finally:
        if sys.platform == "win32":
            os.rmdir(swapped_parent)
        else:
            os.unlink(swapped_parent)

    # Part B: Parent directory with trailing space (`dir `) MUST normalize `\\?\` prefix for `commonpath`
    # without raising `ValueError`, and support verbatim restore + cleanup on Windows & POSIX!
    trailing_parent = wt / "dir "
    verb_trailing_parent = native_verify._win32_verbatim_path(trailing_parent)
    os.mkdir(verb_trailing_parent)
    try:
        resolved = native_verify._resolve_raw_inside(wt, "dir /child.txt")
        assert resolved is not None
        assert resolved == wt / "dir " / "child.txt"

        native_verify._restore_raw_file_inside(wt, "dir /child.txt", b"trailing-ok\n")
        verb_child = native_verify._win32_verbatim_path(wt / "dir " / "child.txt")
        assert verb_child.read_bytes() == b"trailing-ok\n"

        native_verify._remove_raw_entry_inside(wt, "dir /child.txt")
        assert not os.path.lexists(verb_child)
    finally:
        if os.path.lexists(verb_trailing_parent):
            os.rmdir(verb_trailing_parent)

    # Part C: During Git refresh rollback, an unresolvable H2 cleanup path (`_resolve_raw_inside -> None`)
    # MUST NOT be silently skipped — it MUST be recorded in `rollback_errors`!
    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r11_unresolvable_cleanup"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / "version.txt").write_text("v1\n", encoding="utf-8")
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: true\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r11-unres-clean"
    noop_check = f'"{sys.executable}" -c "import sys; sys.exit(0)"'
    brief_a = TaskBrief(goal="Advance to H2", access=AccessMode.WRITE, write_scope=["version.txt"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-ur-a",
        project_root=str(git_repo),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)

    brief_b = TaskBrief(
        goal="Downstream B",
        access=AccessMode.WRITE,
        write_scope=["b.py"],
        depends_on=[tid_a],
        acceptance_criteria=[AcceptanceCriterion(id="AC-1", text="noop", check=noop_check)],
    )
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-ur-b",
        project_root=str(git_repo),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_b = str(row_b["task_id"])
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])

    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="version.txt",
        content="v2\n",
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks

    real_extra = native_verify._git_untracked_and_ignored_files
    calls = 0

    def _inject_bad_h2_artifact(w: Path) -> set[str]:
        nonlocal calls
        res = real_extra(w)
        if Path(w) == work_b:
            calls += 1
            if calls >= 2:
                res.add("../escaped_h2_artifact.tmp")
        return res

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "_git_untracked_and_ignored_files", _inject_bad_h2_artifact)
        mp.setattr(
            native_verify,
            "ensure_baseline",
            lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("baseline fail")),
        )
        ledger.ack_native_task(run_id, tid_b, lease_token=row_b["lease_token"])
        status, detail = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)
    assert status == "error"
    assert "rollback failed" in detail
    assert "../escaped_h2_artifact.tmp" in detail


def test_r11_custom_hydration_gitignored_file_recorded_in_baseline_and_deletion_caught(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r11_ignored_hydrated"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / ".gitignore").write_text("*.cfg\ngen_ignored/\n.venv/\n__pycache__/\n", encoding="utf-8")
    (git_repo / "version.txt").write_text("v1\n", encoding="utf-8")
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('hydrated.cfg').write_text('cfg-' + v + '\\n', encoding='utf-8'); "
        "Path('gen_ignored').mkdir(exist_ok=True); "
        "Path('gen_ignored/settings.json').write_text('settings=' + v + '\\n', encoding='utf-8'); "
        "Path('.venv').mkdir(exist_ok=True); Path('.venv/skip.txt').write_text('env\\n', encoding='utf-8'); "
        "Path('__pycache__').mkdir(exist_ok=True); Path('__pycache__/skip.pyc').write_bytes(b'pyc'); "
        "(Path('h2_only.cfg').write_text('only-h2\\n', encoding='utf-8') if v == 'v2' else None)\""
    )
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        "  baseline_required: false\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r11-ign-hyd"
    brief_ok = TaskBrief(goal="Edit b.py leaving ignored hydrated untouched", access=AccessMode.WRITE, write_scope=["b.py"])
    row_ok, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-ign-ok",
        project_root=str(git_repo),
        brief=brief_ok,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_ok = str(row_ok["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_ok = native_verify.prepare_native_write_workspace(row_ok, r0, brief_ok, ledger=ledger, paths=paths)
    meta_ok = json.loads(Path(prep_ok["prompt_path"]).read_text(encoding="utf-8"))
    hyd_hashes = meta_ok.get("hydrated_file_hashes", {})
    assert "hydrated.cfg" in hyd_hashes
    assert "gen_ignored/settings.json" in hyd_hashes
    assert ".venv/skip.txt" not in hyd_hashes
    assert "__pycache__/skip.pyc" not in hyd_hashes

    # Deleting out-of-scope gitignored hydrated config file MUST trigger `scope_violations` & `TaskState.FAILED`!
    work_ok = Path(prep_ok["worktree_path"])
    (work_ok / "b.py").write_text("B = 1\n", encoding="utf-8")
    (work_ok / "hydrated.cfg").unlink()
    ledger.ack_native_task(run_id, tid_ok, lease_token=row_ok["lease_token"])
    row_ok_run = ledger.get_task(tid_ok)
    assert row_ok_run is not None
    state_del, obs_del = native_verify.verify_native_write_submission(
        row_ok_run,
        r0,
        brief_ok,
        attempt=int(row_ok_run["attempt"]),
        raw_report="## Status\ndone\n\n## Summary\nwrote b.py",
        files_touched=["b.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert state_del == TaskState.FAILED
    assert "hydrated.cfg" in obs_del.scope_violations
    assert "hydrated.cfg" in obs_del.revert_failures

    # Also verify Git refresh (H1 -> H2) captures H2's newly generated gitignored file in baseline!
    brief_a = TaskBrief(goal="Advance version.txt to v2", access=AccessMode.WRITE, write_scope=["version.txt"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-ign-a",
        project_root=str(git_repo),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_a = str(row_a["task_id"])
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)

    brief_b = TaskBrief(goal="Downstream B on H2", access=AccessMode.WRITE, write_scope=["c.py"], depends_on=[tid_a])
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-ign-b",
        project_root=str(git_repo),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_b = str(row_b["task_id"])
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])

    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="version.txt",
        content="v2\n",
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks

    ledger.ack_native_task(run_id, tid_b, lease_token=row_b["lease_token"])
    status_ref, detail_ref = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)
    assert status_ref == "refreshed", detail_ref
    meta_b_after = json.loads(Path(prep_b["prompt_path"]).read_text(encoding="utf-8"))
    assert "h2_only.cfg" in meta_b_after.get("hydrated_file_hashes", {})

    # Out-of-scope deletion of `h2_only.cfg` after refresh MUST fail closed!
    (work_b / "c.py").write_text("C = 1\n", encoding="utf-8")
    (work_b / "h2_only.cfg").unlink()
    row_b_run = ledger.get_task(tid_b)
    assert row_b_run is not None
    r_now = ledger.get_run(run_id)
    assert r_now is not None
    state_b, obs_b = native_verify.verify_native_write_submission(
        row_b_run,
        r_now,
        brief_b,
        attempt=int(row_b_run["attempt"]),
        raw_report="## Status\ndone\n\n## Summary\nwrote c.py",
        files_touched=["c.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=ledger,
        paths=paths,
    )
    assert state_b == TaskState.FAILED
    assert "h2_only.cfg" in obs_b.scope_violations
    assert "h2_only.cfg" in obs_b.revert_failures


def test_r11_posix_backslash_hydrated_filename_does_not_exclude_slash_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify
    from oh_bros.workspace.isolation import WorkspaceObservation
    from oh_bros.workspace.scope_guard import ScopeRevertResult

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r11_posix_backslash"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / "base.txt").write_text("v0\n", encoding="utf-8")
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r11-posix-bs"
    brief = TaskBrief(goal="Add pkg/data", access=AccessMode.WRITE, write_scope=["pkg/data"])
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-bs-1",
        project_root=str(git_repo),
        brief=brief,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid = str(row["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep = native_verify.prepare_native_write_workspace(row, r0, brief, ledger=ledger, paths=paths)
    work = Path(prep["worktree_path"])
    meta_path = Path(prep["prompt_path"])

    (work / "pkg").mkdir(parents=True, exist_ok=True)
    (work / "pkg" / "data").write_text("new-in-scope\n", encoding="utf-8")

    # Record a POSIX literal-backslash hydrated filename `pkg\data` in metadata!
    hints = json.loads(meta_path.read_text(encoding="utf-8"))
    bs_name = "pkg\\data"
    if sys.platform != "win32":
        import hashlib

        (work / bs_name).write_text("hydrated-bs\n", encoding="utf-8")
        hints["hydrated_file_hashes"] = {bs_name: hashlib.sha256(b"hydrated-bs\n").hexdigest()}
        meta_path.write_text(json.dumps(hints), encoding="utf-8")

        ledger.ack_native_task(run_id, tid, lease_token=row["lease_token"])
        row_run = ledger.get_task(tid)
        assert row_run is not None
        state, obs = native_verify.verify_native_write_submission(
            row_run,
            r0,
            brief,
            attempt=int(row_run["attempt"]),
            raw_report="## Status\ndone\n\n## Summary\nadded pkg/data",
            files_touched=["pkg/data"],
            duration_s=0.1,
            claimed_succeeded=True,
            ledger=ledger,
            paths=paths,
        )
        assert state == TaskState.SUCCEEDED, obs.failure_detail
        assert obs.diff_artifact_ref is not None
        patch_text = Path(obs.diff_artifact_ref).read_text(encoding="utf-8")
        assert "pkg/data" in patch_text
        assert "hydrated-bs" not in patch_text
        manifest_path = Path(obs.diff_artifact_ref).parent / "hydration_manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        assert manifest["copied_env_files"] == [bs_name]
    else:
        # On Windows, literal `\` cannot exist in filenames; simulate POSIX mode deterministically!
        hints["hydrated_file_hashes"] = {bs_name: "fake-sha"}
        meta_path.write_text(json.dumps(hints), encoding="utf-8")

        captured_excludes: list[tuple[str, ...]] = []

        def _fake_observe(ws: Any, **kwargs: Any) -> WorkspaceObservation:
            return WorkspaceObservation(untracked_files=["pkg/data", bs_name], added_lines=2)

        def _fake_inspect(w: Path, h: Any, *, visible_paths: set[str]) -> tuple[set[str], list[str], list[str]]:
            return ({bs_name}, [], [])

        def _fake_export(
            task_wt: Path,
            base_commit: str,
            patch_path: Path,
            *,
            write_scope: list[str] | None = None,
            exclude_paths: tuple[str, ...] = (),
        ) -> bool:
            captured_excludes.append(exclude_paths)
            patch_path.parent.mkdir(parents=True, exist_ok=True)
            patch_path.write_bytes(b"diff --git a/pkg/data b/pkg/data\n")
            return True

        ledger.ack_native_task(run_id, tid, lease_token=row["lease_token"])
        row_run = ledger.get_task(tid)
        assert row_run is not None
        with monkeypatch.context() as mp:
            mp.setattr(native_verify, "IS_WINDOWS", False)
            mp.setattr(native_verify, "observe_workspace_changes", _fake_observe)
            mp.setattr(native_verify, "_inspect_hydrated_baseline", _fake_inspect)
            mp.setattr(
                native_verify,
                "enforce_and_revert_out_of_scope",
                lambda *a, **kw: ScopeRevertResult(),
            )
            mp.setattr(native_verify, "export_task_patch_git", _fake_export)
            state, obs = native_verify.verify_native_write_submission(
                row_run,
                r0,
                brief,
                attempt=int(row_run["attempt"]),
                raw_report="## Status\ndone\n\n## Summary\nadded pkg/data",
                files_touched=["pkg/data"],
                duration_s=0.1,
                claimed_succeeded=True,
                ledger=ledger,
                paths=paths,
            )
        assert state == TaskState.SUCCEEDED, obs.failure_detail
        assert captured_excludes == [(bs_name,)]
        assert "pkg/data" not in captured_excludes[0]
        assert obs.diff_artifact_ref is not None
        manifest_path = Path(obs.diff_artifact_ref).parent / "hydration_manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        assert manifest["copied_env_files"] == [bs_name]
        assert "pkg/data" not in manifest["copied_env_files"]


def test_r11_git_refresh_rollback_restores_h1_files_even_if_one_h2_cleanup_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify
    from oh_bros.contracts import AcceptanceCriterion

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / "git_r11_partial_h2_cleanup"
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / ".gitignore").write_text("*.log\n", encoding="utf-8")
    (git_repo / "version.txt").write_text("v1\n", encoding="utf-8")
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('generated.txt').write_text('gen-' + v + '\\n', encoding='utf-8'); "
        "(Path('h1_extra.txt').write_text('extra-v1\\n', encoding='utf-8') if v == 'v1' else None); "
        "(Path('h2_locked.log').write_text('locked-h2\\n', encoding='utf-8') if v == 'v2' else None); "
        "(Path('pre.log').write_text('pre-h2\\n', encoding='utf-8') if v == 'v2' else None)\""
    )
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        "  baseline_required: true\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    run_id = "r-r11-partial-rb"
    noop_check = f'"{sys.executable}" -c "import sys; sys.exit(0)"'
    brief_a = TaskBrief(goal="Advance to H2", access=AccessMode.WRITE, write_scope=["version.txt"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-prb-a",
        project_root=str(git_repo),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)

    brief_b = TaskBrief(
        goal="Downstream B",
        access=AccessMode.WRITE,
        write_scope=["b.py"],
        depends_on=[tid_a],
        acceptance_criteria=[AcceptanceCriterion(id="AC-1", text="noop", check=noop_check)],
    )
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-prb-b",
        project_root=str(git_repo),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_b = str(row_b["task_id"])
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])
    meta_b_path = Path(prep_b["prompt_path"])
    (work_b / "pre.log").write_text("pre-h1\n", encoding="utf-8")

    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="version.txt",
        content="v2\n",
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks
    assert out_a.integration_branch is not None
    h2_sha = subprocess.run(
        ["git", "rev-parse", out_a.integration_branch], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    real_remove_inside = native_verify._remove_raw_entry_inside
    real_write_text = native_verify.write_text_atomic
    meta_writes: list[str] = []

    def _fail_locked_log(root: Path, rel: str) -> None:
        if Path(root) == work_b and rel == "h2_locked.log":
            raise PermissionError("locked log file")
        real_remove_inside(root, rel)

    def _spy_write_text(path: Path, text: str) -> None:
        if Path(path) == meta_b_path:
            meta_writes.append(text)
        real_write_text(path, text)

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "_remove_raw_entry_inside", _fail_locked_log)
        mp.setattr(native_verify, "write_text_atomic", _spy_write_text)
        mp.setattr(
            ledger,
            "set_task_base_commit_used",
            lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("ledger update boom")),
        )
        ledger.ack_native_task(run_id, tid_b, lease_token=row_b["lease_token"])
        status, detail = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)

    assert status == "error"
    assert "ledger update boom" in detail
    assert "rollback failed" in detail
    assert "h2_locked.log" in detail
    head_after = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head_after == h1_sha
    # Even though `h2_locked.log` cleanup failed, ALL H1 hydrated + pre-existing files MUST still be restored!
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "gen-v1\n"
    assert (work_b / "h1_extra.txt").read_text(encoding="utf-8") == "extra-v1\n"
    assert (work_b / "pre.log").read_text(encoding="utf-8") == "pre-h1\n"
    # H1 metadata MUST NOT be written back while `rollback_errors` is non-empty!
    assert len(meta_writes) == 1
    assert json.loads(meta_b_path.read_text(encoding="utf-8"))["base_commit"] == h2_sha


def test_r11_runner_resume_uses_bounded_filtered_hashes_and_caps_manifest_size(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from oh_bros import native_verify
    from oh_bros.paths import resolve_worktree_root
    from oh_bros.workspace.isolation import WorkspaceSnapshotError

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    ng_proj = tmp_path / "ng_r11_resume_manifest"
    ng_proj.mkdir()
    (ng_proj / "base.txt").write_text("v0\n", encoding="utf-8")
    (ng_proj / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "max_snapshot_bytes: 2048\n"
        "snapshot_exclude:\n"
        "  - 'cache/**'\n"
        "hydration:\n"
        "  mode: none\n"
        "verification:\n"
        "  baseline_required: false\n",
        encoding="utf-8",
    )

    run_id = "r-r11-res-man"
    brief_a = TaskBrief(goal="Upstream A", access=AccessMode.WRITE, write_scope=["contracts.py"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-rm-a",
        project_root=str(ng_proj),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)
    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="contracts.py",
        content='VER = "v1"\n',
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks
    int_snap = Path(str(out_a.integration_worktree))
    run_dir = paths.runs_dir / run_id
    manifest_path = run_dir / "integration" / "manifest.json"
    orig_manifest_bytes = manifest_path.read_bytes()

    # Part A: Non-Git resume MUST NOT call unbounded `snapshot_directory_hashes` or read huge excluded cache!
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
    adapter_cls = type(runner.get_adapter("codex", paths=paths))

    row_res, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-rm-res",
        project_root=str(ng_proj),
        brief=TaskBrief(
            goal="Resume with huge excluded cache",
            access=AccessMode.WRITE,
            write_scope=["impl2.py"],
            depends_on=[tid_a],
            session_mode="resume",
            resume_session_id="sid-r11-resume",
        ),
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    tid_res = str(row_res["task_id"])
    wt_root = resolve_worktree_root(ng_proj, paths=paths)
    reuse_dir = wt_root / f"{run_id[:8]}-{tid_res}-a1"
    reuse_dir.mkdir(parents=True, exist_ok=True)
    cfg_text = (ng_proj / ".oh-bros.yaml").read_text(encoding="utf-8")
    (reuse_dir / ".oh-bros.yaml").write_text(cfg_text, encoding="utf-8")
    (reuse_dir / "base.txt").write_text("v0\n", encoding="utf-8")
    (reuse_dir / "contracts.py").write_text('VER = "v1"\n', encoding="utf-8")
    (reuse_dir / "cache").mkdir(parents=True, exist_ok=True)
    (reuse_dir / "cache" / "huge.bin").write_bytes(b"H" * 8192)

    resume_task_dir = run_dir / "tasks" / tid_res
    resume_baseline = resume_task_dir / "baselines" / reuse_dir.name
    resume_baseline.mkdir(parents=True, exist_ok=True)
    (resume_baseline / ".oh-bros.yaml").write_text(cfg_text, encoding="utf-8")
    (resume_baseline / "base.txt").write_text("v0\n", encoding="utf-8")
    (resume_baseline / "contracts.py").write_text('VER = "v1"\n', encoding="utf-8")
    (resume_baseline / "cache").mkdir(parents=True, exist_ok=True)
    (resume_baseline / "cache" / "huge.bin").write_bytes(b"B" * 8192)
    ledger.set_task_paths(tid_res, prompt_path="", worktree_path=str(reuse_dir))

    def _fake_build(self: Any, *, brief: TaskBrief, cwd: Path, attempt_dir: Path, **kw: Any) -> Any:
        report = "## Status\ndone\n## Summary\nok\n## Findings\n- none\n## Open Questions\n- none"
        script = (
            "from pathlib import Path\n"
            "Path('impl2.py').write_text('OK = 2\\n', encoding='utf-8')\n"
            f"Path({str(attempt_dir / 'last.md')!r}).write_text({report!r}, encoding='utf-8')\n"
        )
        return SimpleNamespace(
            argv=[sys.executable, "-I", "-c", script],
            cwd=cwd,
            env=os.environ.copy(),
            stdin_bytes=b"",
            last_message_file=attempt_dir / "last.md",
        )

    unbounded_spy = Mock(side_effect=AssertionError("unbounded snapshot_directory_hashes must not run on resume"))
    hashed_paths: list[str] = []
    if sys.platform == "win32":
        real_bounded = runner._sha256_regular_file_nofollow_bounded

        def _spy_hash(path: Path, root_resolved: Path, **kw: Any) -> tuple[str, int]:
            hashed_paths.append(os.fspath(path).replace("\\", "/"))
            return real_bounded(path, root_resolved, **kw)
    else:
        real_open_r = os.open

        def _spy_open_r(path: Any, flags: int, *args: Any, **kwargs: Any) -> int:
            if kwargs.get("dir_fd") is not None:
                hashed_paths.append(os.fspath(path))
            return real_open_r(path, flags, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(runner, "snapshot_directory_hashes", unbounded_spy)
        mp.setattr(adapter_cls, "build_invocation", _fake_build)
        if sys.platform == "win32":
            mp.setattr(runner, "_sha256_regular_file_nofollow_bounded", _spy_hash)
        else:
            mp.setattr(os, "open", _spy_open_r)
        res_ok = runner.execute_task(tid_res, paths=paths)

    assert res_ok.state == TaskState.SUCCEEDED, res_ok.observed.failure_detail
    assert res_ok.observed.untracked_files == ["impl2.py"]
    assert res_ok.observed.scope_violations == []
    assert unbounded_spy.call_count == 0
    assert not any("huge.bin" in p for p in hashed_paths)

    # Part B: Oversized `integration/manifest.json` MUST raise `WorkspaceSnapshotError` without allocating full file!
    contract = runner.load_project_contract(ng_proj)
    excludes = runner._non_git_integration_budget_excludes(contract, is_read_only=False)
    try:
        with manifest_path.open("wb") as mf:
            mf.seek(16 * 1024 * 1024)
            mf.write(b"x")
        read_spy = Mock(wraps=os.read)
        with monkeypatch.context() as mp:
            mp.setattr(os, "read", read_spy)
            with pytest.raises(WorkspaceSnapshotError, match="integration manifest exceeds size budget"):
                runner._read_bounded_manifest_bytes(manifest_path)
        assert read_spy.call_count == 0

        with pytest.raises(WorkspaceSnapshotError, match="integration manifest exceeds size budget"):
            runner._non_git_integration_snapshot_digest(
                run_dir,
                int_snap,
                exclude_patterns=excludes,
                max_files=contract.max_snapshot_files,
                max_bytes=contract.max_snapshot_bytes,
            )
        with pytest.raises(WorkspaceSnapshotError, match="integration manifest exceeds size budget"):
            runner._pre_upgrade_baseline_matches_integration(
                run_dir,
                int_snap,
                resume_baseline,
                exclude_patterns=excludes,
                max_files=contract.max_snapshot_files,
                max_bytes=contract.max_snapshot_bytes,
            )

        # Streaming read cap when file grows beyond fstat size: reads at most `max_bytes + 1` bytes!
        tiny_manifest = tmp_path / "streaming_manifest.json"
        tiny_manifest.write_bytes(b"A" * 256)
        real_fstat = os.fstat
        real_read = os.read
        bytes_read = 0

        def _fake_small_fstat(fd: int) -> Any:
            st = real_fstat(fd)
            return SimpleNamespace(
                st_mode=st.st_mode,
                st_ino=st.st_ino,
                st_dev=st.st_dev,
                st_size=0,
            )

        def _count_read(fd: int, n: int) -> bytes:
            nonlocal bytes_read
            chunk = real_read(fd, n)
            bytes_read += len(chunk)
            return chunk

        with monkeypatch.context() as mp:
            mp.setattr(os, "fstat", _fake_small_fstat)
            mp.setattr(os, "read", _count_read)
            with pytest.raises(WorkspaceSnapshotError, match="integration manifest exceeds size budget"):
                runner._read_bounded_manifest_bytes(tiny_manifest, max_bytes=64)
        assert bytes_read <= 65
    finally:
        manifest_path.write_bytes(orig_manifest_bytes)

    # Part C: Legacy non-Git refresh in `native_verify.py` (no `integration_snapshot_digest` in hints)
    # MUST preflight AND bound-hash `current_baseline` (rejecting oversized non-excluded, skipping excluded cache)!
    row_leg, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r11-ng-leg",
        project_root=str(ng_proj),
        brief=TaskBrief(goal="Legacy NG native refresh", access=AccessMode.WRITE, write_scope=["x.py"]),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_leg = str(row_leg["task_id"])
    r_leg = ledger.get_run(run_id)
    assert r_leg is not None
    prep_leg = native_verify.prepare_native_write_workspace(
        row_leg,
        r_leg,
        TaskBrief(goal="Legacy NG native refresh", access=AccessMode.WRITE, write_scope=["x.py"]),
        ledger=ledger,
        paths=paths,
    )
    work_leg = Path(prep_leg["worktree_path"])
    meta_leg = Path(prep_leg["prompt_path"])
    # Strip `integration_snapshot_digest` to force the legacy non-Git refresh branch!
    leg_hints = json.loads(meta_leg.read_text(encoding="utf-8"))
    leg_hints.pop("integration_snapshot_digest", None)
    meta_leg.write_text(json.dumps(leg_hints), encoding="utf-8")

    leg_task_dir = run_dir / "tasks" / tid_leg
    leg_baseline = leg_task_dir / "baselines" / work_leg.name
    assert leg_baseline.is_dir()
    (leg_baseline / "oversized_non_excluded.dat").write_bytes(b"O" * 4096)

    nv_preflight_spy = Mock(wraps=native_verify.preflight_snapshot_budget)
    nv_hash_spy = Mock(wraps=runner._bounded_filtered_snapshot_hashes)
    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "preflight_snapshot_budget", nv_preflight_spy)
        mp.setattr(runner, "_bounded_filtered_snapshot_hashes", nv_hash_spy)
        status_over, detail_over = native_verify.refresh_native_worktree_from_integration(run_id, tid_leg, ledger, paths)
    assert status_over == "error"
    assert "size exceeds limit" in detail_over
    assert any(Path(call.args[0]) == leg_baseline for call in nv_preflight_spy.call_args_list)
    assert not any(Path(call.args[0]) == leg_baseline for call in nv_hash_spy.call_args_list)

    # Remove oversized non-excluded file and add huge EXCLUDED cache in both `int_snap` and `leg_baseline` ->
    # legacy refresh preflights & bound-hashes both (skipping `cache/**`) and returns `already_synced`!
    (leg_baseline / "oversized_non_excluded.dat").unlink()
    (leg_baseline / "cache").mkdir(parents=True, exist_ok=True)
    (leg_baseline / "cache" / "huge.bin").write_bytes(b"C" * 8192)
    (int_snap / "cache").mkdir(parents=True, exist_ok=True)
    (int_snap / "cache" / "huge.bin").write_bytes(b"D" * 8192)

    nv_preflight_spy2 = Mock(wraps=native_verify.preflight_snapshot_budget)
    nv_hash_spy2 = Mock(wraps=runner._bounded_filtered_snapshot_hashes)
    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "preflight_snapshot_budget", nv_preflight_spy2)
        mp.setattr(runner, "_bounded_filtered_snapshot_hashes", nv_hash_spy2)
        status_sync, detail_sync = native_verify.refresh_native_worktree_from_integration(run_id, tid_leg, ledger, paths)
    assert status_sync == "already_synced", detail_sync
    assert any(Path(call.args[0]) == leg_baseline for call in nv_preflight_spy2.call_args_list)
    assert any(Path(call.args[0]) == leg_baseline for call in nv_hash_spy2.call_args_list)
    assert any(Path(call.args[0]) == int_snap for call in nv_hash_spy2.call_args_list)


# ── Codex Part B Round-12 Blind Review Regressions ────────────────────────────


def _setup_r12_git_h1_h2(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    name: str,
    run_id: str,
    gitignore: str,
    hydrate_cmd: str,
    baseline_required: bool = True,
) -> tuple[Any, Ledger, Path, str, str, str, Path, Path, str]:
    """Create a Git repo at H1, prepare downstream task B at H1, and advance integration branch to H2."""
    import subprocess

    from oh_bros import native_verify
    from oh_bros.contracts import AcceptanceCriterion

    monkeypatch.delenv("OH_BROS_WORKER_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    git_repo = tmp_path / name
    git_repo.mkdir()
    for cmd in (
        ["git", "init"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(cmd, cwd=git_repo, check=True, capture_output=True)
    (git_repo / ".gitignore").write_text(gitignore, encoding="utf-8")
    (git_repo / "version.txt").write_text("v1\n", encoding="utf-8")
    (git_repo / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "hydration:\n"
        "  mode: custom\n"
        "  custom_commands:\n"
        f"    - {json.dumps(hydrate_cmd)}\n"
        "verification:\n"
        f"  baseline_required: {'true' if baseline_required else 'false'}\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "H1"], cwd=git_repo, check=True, capture_output=True)
    h1_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    brief_a = TaskBrief(goal="Advance to H2", access=AccessMode.WRITE, write_scope=["version.txt"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id=f"{name}-a",
        project_root=str(git_repo),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)

    noop_check = f'"{sys.executable}" -c "import sys; sys.exit(0)"'
    brief_b = TaskBrief(
        goal="Downstream B",
        access=AccessMode.WRITE,
        write_scope=["b.py"],
        depends_on=[tid_a],
        acceptance_criteria=[AcceptanceCriterion(id="AC-1", text="noop", check=noop_check)] if baseline_required else [],
    )
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id=f"{name}-b",
        project_root=str(git_repo),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    tid_b = str(row_b["task_id"])
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])
    meta_b = Path(prep_b["prompt_path"])

    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="version.txt",
        content="v2\n",
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks
    assert out_a.integration_branch is not None
    h2_sha = subprocess.run(
        ["git", "rev-parse", out_a.integration_branch], cwd=git_repo, check=True, capture_output=True, text=True
    ).stdout.strip()
    return paths, ledger, git_repo, h1_sha, h2_sha, tid_b, work_b, meta_b, row_b["lease_token"]


def test_r12_backup_failure_aborts_git_refresh_before_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify

    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('generated.txt').write_text('gen-' + v + '\\n', encoding='utf-8')\""
    )
    paths, ledger, _repo, h1_sha, _h2_sha, tid_b, work_b, meta_b, lease_token = _setup_r12_git_h1_h2(
        tmp_path,
        monkeypatch,
        name="git_r12_backup_fail",
        run_id="r-r12-bak-fail",
        gitignore="*.log\n",
        hydrate_cmd=hydrate_cmd,
        baseline_required=False,
    )
    (work_b / "locked.log").write_text("precious-h1-log\n", encoding="utf-8")

    # Also verify direct backup write failure raises instead of silently returning None.
    missing_backup_dir = tmp_path / "nonexistent_dir_r12" / "out.bak"
    with pytest.raises(OSError):
        native_verify._backup_raw_regular_file_inside(
            work_b, "locked.log", missing_backup_dir, max_remaining_bytes=1024 * 1024
        )

    git_calls: list[tuple[Any, ...]] = []
    real_git = native_verify._git

    def _spy_git(cwd: Path, *args: str) -> bytes:
        git_calls.append((Path(cwd), *args))
        return real_git(cwd, *args)

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "_git", _spy_git)
        if native_verify._use_posix_dir_fd():
            real_open = os.open

            def _fail_open(path: Any, flags: int, *args: Any, **kwargs: Any) -> int:
                if os.fspath(path) == "locked.log" and kwargs.get("dir_fd") is not None:
                    raise PermissionError(13, "sharing violation on locked.log", "locked.log")
                return real_open(path, flags, *args, **kwargs)

            mp.setattr(os, "open", _fail_open)
        else:
            real_win_open = native_verify._win32_open_verified_file_fd

            def _fail_win_open(verb_leaf: Path, root_norm: str, expected_norm: str, *, write: bool) -> int:
                if verb_leaf.name == "locked.log" and not write:
                    raise PermissionError(13, "sharing violation on locked.log", os.fspath(verb_leaf))
                return real_win_open(verb_leaf, root_norm, expected_norm, write=write)

            mp.setattr(native_verify, "_win32_open_verified_file_fd", _fail_win_open)

        ledger.ack_native_task("r-r12-bak-fail", tid_b, lease_token=lease_token)
        status, detail = native_verify.refresh_native_worktree_from_integration("r-r12-bak-fail", tid_b, ledger, paths)

    assert status == "error", detail
    assert "sharing violation" in detail
    # Must abort BEFORE git checkout / reset!
    assert not any(
        cwd == work_b and len(args) >= 1 and args[0] == "checkout"
        for cwd, *args in git_calls
    )
    head_after = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head_after == h1_sha
    assert (work_b / "locked.log").read_text(encoding="utf-8") == "precious-h1-log\n"
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "gen-v1\n"
    assert json.loads(meta_b.read_text(encoding="utf-8"))["base_commit"] == h1_sha


def test_r12_restore_replaces_atomically_preserving_hardlink_and_mode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import stat

    from oh_bros import native_verify

    # Part A: Atomic replacement preserves external hardlink target (NEVER truncates in place!).
    wt = tmp_path / "wt_hardlink"
    wt.mkdir()
    outside = tmp_path / "outside_hardlink"
    outside.mkdir()
    ext_file = outside / "shared.txt"
    ext_file.write_bytes(b"external-hardlink-original\n")
    wt_file = wt / "target.txt"
    os.link(ext_file, wt_file)
    ext_ino_before = os.lstat(ext_file).st_ino
    assert os.lstat(wt_file).st_ino == ext_ino_before

    native_verify._restore_raw_file_inside(wt, "target.txt", b"restored-new-bytes\n", mode=0o755)
    assert wt_file.read_bytes() == b"restored-new-bytes\n"
    assert ext_file.read_bytes() == b"external-hardlink-original\n"
    assert os.lstat(wt_file).st_ino != ext_ino_before

    # Part B: POSIX mode preservation & verification (real POSIX on Unix; deterministic simulation on Windows).
    if native_verify._use_posix_dir_fd():
        script = wt / "run.sh"
        script.write_text("#!/bin/sh\necho hi\n", encoding="utf-8")
        os.chmod(script, 0o755)
        bak_path = tmp_path / "run.bak"
        backed = native_verify._backup_raw_regular_file_inside(
            wt, "run.sh", bak_path, max_remaining_bytes=1024 * 1024
        )
        assert backed is not None
        sha, _nbytes, orig_mode = backed
        assert orig_mode == 0o755

        # Changing mode alone (same content!) must fail hash+mode match.
        os.chmod(script, 0o600)
        assert native_verify._matches_raw_regular_file_hash(wt, "run.sh", sha, expected_mode=0o755) is False

        old_umask = os.umask(0o077)
        try:
            native_verify._restore_raw_file_inside(wt, "run.sh", bak_path, mode=orig_mode)
        finally:
            os.umask(old_umask)
        assert stat.S_IMODE(os.lstat(script).st_mode) == 0o755
        assert native_verify._matches_raw_regular_file_hash(wt, "run.sh", sha, expected_mode=0o755) is True
    else:
        from types import SimpleNamespace

        recorded_open: list[tuple[str, int, int]] = []
        recorded_fchmod: list[tuple[int, int]] = []
        recorded_replace: list[tuple[str, str]] = []
        closed_fds: list[int] = []
        lstat_mode = {"val": stat.S_IFREG | 0o755}

        def _fake_open_parent(root: Path, parent_parts: tuple[str, ...], *, create_missing: bool = False) -> int:
            return 100

        def _fake_lstat(path: Any, *, dir_fd: int | None = None) -> Any:
            if dir_fd == 100 and os.fspath(path) == "run.sh":
                if not recorded_replace:
                    raise FileNotFoundError("not yet")
                return SimpleNamespace(st_mode=lstat_mode["val"])
            return SimpleNamespace(st_mode=stat.S_IFREG | 0o600)

        def _fake_open(path: Any, flags: int, mode: int = 0o777, *, dir_fd: int | None = None) -> int:
            recorded_open.append((os.fspath(path), flags, mode))
            return 200

        def _fake_fstat(fd: int) -> Any:
            return SimpleNamespace(st_mode=stat.S_IFREG | 0o755)

        def _fake_write(fd: int, data: Any) -> int:
            return len(bytes(data))

        def _fake_fchmod(fd: int, mode: int) -> None:
            recorded_fchmod.append((fd, mode))

        def _fake_close(fd: int) -> None:
            closed_fds.append(fd)

        def _fake_replace(src: Any, dst: Any, *, src_dir_fd: int | None = None, dst_dir_fd: int | None = None) -> None:
            assert src_dir_fd == 100 and dst_dir_fd == 100
            recorded_replace.append((os.fspath(src), os.fspath(dst)))

        with monkeypatch.context() as mp:
            mp.setattr(sys, "platform", "linux")
            mp.setattr(native_verify, "_posix_open_parent_fd", _fake_open_parent)
            mp.setattr(os, "lstat", _fake_lstat)
            mp.setattr(os, "open", _fake_open)
            mp.setattr(os, "fstat", _fake_fstat)
            mp.setattr(os, "write", _fake_write)
            mp.setattr(os, "fchmod", _fake_fchmod, raising=False)
            mp.setattr(os, "close", _fake_close)
            mp.setattr(os, "replace", _fake_replace)
            native_verify._posix_restore_file_inside(wt, "run.sh", b"#!/bin/sh\n", mode=0o755)

            assert len(recorded_open) == 1
            tmp_name, open_flags, open_mode = recorded_open[0]
            assert tmp_name != "run.sh"
            assert open_flags & os.O_CREAT and open_flags & os.O_EXCL
            assert not (open_flags & os.O_TRUNC)
            assert open_mode == 0o755
            assert recorded_fchmod == [(200, 0o755)]
            assert recorded_replace == [(tmp_name, "run.sh")]

            # If restored mode does NOT match requested `0o755`, verification MUST raise OSError!
            recorded_replace.clear()
            lstat_mode["val"] = stat.S_IFREG | 0o644
            with pytest.raises(OSError, match="restored mode"):
                native_verify._posix_restore_file_inside(wt, "run.sh", b"#!/bin/sh\n", mode=0o755)


def test_r12_existing_ignored_dir_with_venv_not_recursively_deleted_on_rollback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import native_verify

    # H2 hydration deletes `cache/old.txt`, leaving `cache/` containing ONLY `.venv/`!
    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "p = Path('cache/old.txt'); "
        "(p.unlink() if (v == 'v2' and p.exists()) else None)\""
    )
    paths, ledger, _repo, _h1_sha, _h2_sha, tid_b, work_b, _meta_b, lease_token = _setup_r12_git_h1_h2(
        tmp_path,
        monkeypatch,
        name="git_r12_cache_venv",
        run_id="r-r12-cache-venv",
        gitignore="cache/\n",
        hydrate_cmd=hydrate_cmd,
        baseline_required=True,
    )
    # Create pre-existing `cache/` holding `old.txt` AND `.venv/keep.txt` BEFORE H2 refresh!
    (work_b / "cache" / ".venv").mkdir(parents=True, exist_ok=True)
    (work_b / "cache" / ".venv" / "keep.txt").write_text("precious-venv-file\n", encoding="utf-8")
    (work_b / "cache" / "old.txt").write_text("old-cache-v1\n", encoding="utf-8")

    # Even if `cur_extra_files` emits `"cache"` directly, rollback MUST refuse recursive deletion of pre-existing `cache/`!
    real_extra = native_verify._git_untracked_and_ignored_files
    extra_calls = 0

    def _wrap_extra(w: Path) -> set[str]:
        nonlocal extra_calls
        res = real_extra(w)
        if Path(w) == work_b:
            extra_calls += 1
            if extra_calls >= 3:
                res.add("cache")
        return res

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "_git_untracked_and_ignored_files", _wrap_extra)
        mp.setattr(
            native_verify,
            "ensure_baseline",
            lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("baseline fail")),
        )
        ledger.ack_native_task("r-r12-cache-venv", tid_b, lease_token=lease_token)
        status, detail = native_verify.refresh_native_worktree_from_integration("r-r12-cache-venv", tid_b, ledger, paths)

    assert status == "error"
    assert "baseline fail" in detail
    assert (work_b / "cache").is_dir()
    assert (work_b / "cache" / ".venv" / "keep.txt").read_text(encoding="utf-8") == "precious-venv-file\n"
    assert (work_b / "cache" / "old.txt").read_text(encoding="utf-8") == "old-cache-v1\n"


def test_r12_hydrated_file_hash_oserror_aborts_baseline_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify

    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('hydrated.cfg').write_text('cfg-' + v + '\\n', encoding='utf-8'); "
        "(Path('h2_only.cfg').write_text('h2-only\\n', encoding='utf-8') if v == 'v2' else None)\""
    )
    paths, ledger, git_repo, h1_sha, _h2_sha, tid_b, work_b, meta_b, lease_token = _setup_r12_git_h1_h2(
        tmp_path,
        monkeypatch,
        name="git_r12_hash_oserr",
        run_id="r-r12-hash-oserr",
        gitignore="*.cfg\n",
        hydrate_cmd=hydrate_cmd,
        baseline_required=False,
    )

    # Part A: During `prepare_native_write_workspace`, OSError hashing `hydrated.cfg` aborts prepare cleanly!
    brief_prep = TaskBrief(goal="Prep hash failure", access=AccessMode.WRITE, write_scope=["x.py"])
    row_prep, _ = ledger.prepare_task(
        run_id="r-r12-hash-oserr",
        request_id="r12-hash-prep",
        project_root=str(git_repo),
        brief=brief_prep,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
        base_commit=h1_sha,
    )
    r_now = ledger.get_run("r-r12-hash-oserr")
    assert r_now is not None
    real_sha = native_verify._sha256_regular_file_nofollow

    def _fail_hydrated_cfg(path: Path, root_resolved: Path) -> str:
        if path.name == "hydrated.cfg":
            raise PermissionError(13, "denied", os.fspath(path))
        return real_sha(path, root_resolved)

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "_sha256_regular_file_nofollow", _fail_hydrated_cfg)
        with pytest.raises(OSError, match="hydrated.cfg"):
            native_verify.prepare_native_write_workspace(row_prep, r_now, brief_prep, ledger=ledger, paths=paths)
    prep_meta = paths.runs_dir / "r-r12-hash-oserr" / "tasks" / str(row_prep["task_id"]) / "native_workspace.json"
    assert not prep_meta.exists()

    # Part B: During Git refresh, OSError hashing `h2_only.cfg` aborts refresh, reports path, and rolls back to H1!
    def _fail_h2_only(path: Path, root_resolved: Path) -> str:
        if path.name == "h2_only.cfg":
            raise PermissionError(13, "unreadable h2 cfg", os.fspath(path))
        return real_sha(path, root_resolved)

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "_sha256_regular_file_nofollow", _fail_h2_only)
        ledger.ack_native_task("r-r12-hash-oserr", tid_b, lease_token=lease_token)
        status, detail = native_verify.refresh_native_worktree_from_integration("r-r12-hash-oserr", tid_b, ledger, paths)

    assert status == "error"
    assert "h2_only.cfg" in detail
    head_after = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head_after == h1_sha
    assert json.loads(meta_b.read_text(encoding="utf-8"))["base_commit"] == h1_sha
    assert (work_b / "hydrated.cfg").read_text(encoding="utf-8") == "cfg-v1\n"


def test_r12_git_refresh_rechecks_staged_index_right_before_checkout_and_retains_backup_on_restore_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import hashlib
    import subprocess

    from oh_bros import native_verify

    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('generated.txt').write_text('gen-' + v + '\\n', encoding='utf-8'); "
        "(Path('pre.log').write_text('pre-h2\\n', encoding='utf-8') if v == 'v2' else None)\""
    )
    paths, ledger, _repo, h1_sha, _h2_sha, tid_b, work_b, meta_b, lease_token = _setup_r12_git_h1_h2(
        tmp_path,
        monkeypatch,
        name="git_r12_recheck_and_retain",
        run_id="r-r12-recheck-ret",
        gitignore="*.log\n",
        hydrate_cmd=hydrate_cmd,
        baseline_required=True,
    )
    (work_b / "pre.log").write_bytes(b"precious-pre-h1\n")

    # Part A: Concurrent staged change right before checkout MUST return `dirty_conflict`,
    # skip `git checkout`, preserve the staged blob, AND restore removed H1 hydrated files!
    real_check_clean = native_verify._check_git_clean_head_and_index
    check_calls = 0

    def _inject_concurrent_stage(work: Path, *, expected_head: str | None = None) -> str | None:
        nonlocal check_calls
        if Path(work) == work_b:
            check_calls += 1
            if check_calls == 2:
                # Simulate a concurrent writer staging a change in the index right before checkout!
                blob_sha = subprocess.run(
                    ["git", "hash-object", "-w", "--stdin"],
                    cwd=work_b,
                    input="concurrent-staged-v1\n",
                    text=True,
                    check=True,
                    capture_output=True,
                ).stdout.strip()
                subprocess.run(
                    ["git", "update-index", "--cacheinfo", f"100644,{blob_sha},version.txt"],
                    cwd=work_b,
                    check=True,
                    capture_output=True,
                )
        return real_check_clean(work, expected_head=expected_head)

    git_calls: list[tuple[Any, ...]] = []
    real_git = native_verify._git

    def _spy_git(cwd: Path, *args: str) -> bytes:
        git_calls.append((Path(cwd), *args))
        return real_git(cwd, *args)

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "_check_git_clean_head_and_index", _inject_concurrent_stage)
        mp.setattr(native_verify, "_git", _spy_git)
        ledger.ack_native_task("r-r12-recheck-ret", tid_b, lease_token=lease_token)
        status_a, detail_a = native_verify.refresh_native_worktree_from_integration("r-r12-recheck-ret", tid_b, ledger, paths)

    assert status_a == "dirty_conflict", detail_a
    assert check_calls == 2
    assert not any(
        cwd == work_b and len(args) >= 1 and args[0] == "checkout"
        for cwd, *args in git_calls
    )
    staged_blob = subprocess.run(
        ["git", "show", ":version.txt"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout
    assert staged_blob == "concurrent-staged-v1\n"
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "gen-v1\n"
    assert (work_b / "pre.log").read_text(encoding="utf-8") == "precious-pre-h1\n"

    # Reset index cleanly back to H1 so Part B can test rollback restore failure + durable backup retention!
    subprocess.run(["git", "reset", "--hard", h1_sha], cwd=work_b, check=True, capture_output=True)

    # Part B: Restore failure during rollback MUST persist durable `recovery_backup_dir` + `backup_manifest.json`!
    real_restore = native_verify._restore_raw_file_inside

    def _fail_pre_log_restore(root: Path, raw_rel: str, source: bytes | Path, *, mode: int | None = None) -> None:
        if Path(root) == work_b and raw_rel == "pre.log":
            raise PermissionError(13, "restore target locked", raw_rel)
        real_restore(root, raw_rel, source, mode=mode)

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "_restore_raw_file_inside", _fail_pre_log_restore)
        mp.setattr(
            native_verify,
            "ensure_baseline",
            lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("baseline boom")),
        )
        status_b, detail_b = native_verify.refresh_native_worktree_from_integration("r-r12-recheck-ret", tid_b, ledger, paths)

    assert status_b == "error"
    assert "rollback failed" in detail_b
    assert "recovery_backup_dir=" in detail_b
    rec_dir_str = detail_b.split("recovery_backup_dir=", 1)[1].strip()
    rec_dir = Path(rec_dir_str)
    assert rec_dir.is_dir(), f"Expected durable recovery_backup_dir at {rec_dir}"
    manifest_file = rec_dir / "backup_manifest.json"
    assert manifest_file.is_file()
    manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
    assert "pre.log" in manifest["failed_files"]
    pre_entry = manifest["failed_files"]["pre.log"]
    assert pre_entry["sha256"] == hashlib.sha256(b"precious-pre-h1\n").hexdigest()
    assert isinstance(pre_entry["mode"], int)
    bak_saved = rec_dir / pre_entry["backup_file"]
    assert bak_saved.is_file()
    assert bak_saved.read_bytes() == b"precious-pre-h1\n"
    assert json.loads(meta_b.read_text(encoding="utf-8"))["base_commit"] == h1_sha


def test_r12_nongit_refresh_rollback_swap_failure_does_not_restore_h1_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import native_verify
    from oh_bros.contracts import AcceptanceCriterion

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    ng_proj = tmp_path / "ng_r12_swap_fail"
    ng_proj.mkdir()
    (ng_proj / "app.txt").write_text("v1\n", encoding="utf-8")
    (ng_proj / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: true\n",
        encoding="utf-8",
    )

    run_id = "r-r12-ng-swap"
    brief_a = TaskBrief(goal="Upstream A", access=AccessMode.WRITE, write_scope=["app.txt"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r12-ng-a",
        project_root=str(ng_proj),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)

    noop_check = f'"{sys.executable}" -c "import sys; sys.exit(0)"'
    brief_b = TaskBrief(
        goal="Downstream B",
        access=AccessMode.WRITE,
        write_scope=["b.txt"],
        depends_on=[tid_a],
        acceptance_criteria=[AcceptanceCriterion(id="AC-1", text="noop", check=noop_check)],
    )
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r12-ng-b",
        project_root=str(ng_proj),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_b = str(row_b["task_id"])
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])
    meta_b = Path(prep_b["prompt_path"])

    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="app.txt",
        content="v2\n",
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks

    real_rename = os.rename
    real_write_text = native_verify.write_text_atomic
    meta_writes: list[str] = []

    def _fail_work_swap_back(src: Any, dst: Any) -> None:
        src_p = Path(src)
        dst_p = Path(dst)
        if src_p == work_b and ".refresh-" in dst_p.name:
            raise PermissionError(13, "worktree handle locked during rollback", os.fspath(src_p))
        real_rename(src, dst)

    def _spy_write_text(path: Path, text: str) -> None:
        if Path(path) == meta_b:
            meta_writes.append(text)
        real_write_text(path, text)

    with monkeypatch.context() as mp:
        mp.setattr(os, "rename", _fail_work_swap_back)
        mp.setattr(native_verify, "write_text_atomic", _spy_write_text)
        mp.setattr(
            native_verify,
            "ensure_baseline",
            lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("ng baseline fail")),
        )
        ledger.ack_native_task(run_id, tid_b, lease_token=row_b["lease_token"])
        status, detail = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)

    assert status == "error"
    assert "ng baseline fail" in detail
    assert "unusable/corrupted" in detail
    assert "worktree=False" in detail
    assert "preserved_paths=" in detail
    # MUST NOT call write_text_atomic to write back H1 metadata when swap-back failed!
    assert meta_writes == []
    preserved_json = detail.split("preserved_paths=", 1)[1]
    preserved = json.loads(preserved_json)
    assert "backup_work" in preserved
    assert Path(preserved["backup_work"]).is_dir()
    assert (Path(preserved["backup_work"]) / "app.txt").read_text(encoding="utf-8") == "v1\n"
    assert "work" in preserved
    assert (Path(preserved["work"]) / "app.txt").read_text(encoding="utf-8") == "v2\n"


def test_r12_legacy_nongit_refresh_reuses_bounded_hashes_and_runner_resume_rejects_missing_baseline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from oh_bros import native_verify
    from oh_bros.paths import resolve_worktree_root

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    ng_proj = tmp_path / "ng_r12_legacy_and_resume"
    ng_proj.mkdir()
    (ng_proj / "base.txt").write_text("v1\n", encoding="utf-8")
    (ng_proj / ".oh-bros.yaml").write_text(
        "version: 1\n"
        "max_snapshot_bytes: 2048\n"
        "snapshot_exclude:\n"
        "  - 'cache/**'\n"
        "hydration:\n"
        "  mode: none\n"
        "verification:\n"
        "  baseline_required: false\n",
        encoding="utf-8",
    )

    run_id = "r-r12-leg-res"
    brief_a = TaskBrief(goal="Upstream A", access=AccessMode.WRITE, write_scope=["base.txt"])
    row_a, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r12-lr-a",
        project_root=str(ng_proj),
        brief=brief_a,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_a = str(row_a["task_id"])
    r0 = ledger.get_run(run_id)
    assert r0 is not None
    prep_a = native_verify.prepare_native_write_workspace(row_a, r0, brief_a, ledger=ledger, paths=paths)

    # Part A: Legacy non-Git refresh (no `integration_snapshot_digest`) WITH upstream change
    # MUST reuse bounded baseline hashes, NEVER call unbounded `snapshot_directory_hashes`,
    # NEVER read excluded `cache/huge.bin`, and NOT falsely report `dirty_conflict`!
    brief_b = TaskBrief(goal="Legacy B", access=AccessMode.WRITE, write_scope=["b.py"], depends_on=[tid_a])
    row_b, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="r12-lr-b",
        project_root=str(ng_proj),
        brief=brief_b,
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    tid_b = str(row_b["task_id"])
    prep_b = native_verify.prepare_native_write_workspace(row_b, r0, brief_b, ledger=ledger, paths=paths)
    work_b = Path(prep_b["worktree_path"])
    meta_b = Path(prep_b["prompt_path"])
    leg_hints = json.loads(meta_b.read_text(encoding="utf-8"))
    leg_hints.pop("integration_snapshot_digest", None)
    meta_b.write_text(json.dumps(leg_hints), encoding="utf-8")

    # Add huge excluded caches (different bytes in work vs baseline, exceeding 2048B budget!).
    run_dir = paths.runs_dir / run_id
    b_baseline = run_dir / "baseline_snapshot"
    (b_baseline / "cache").mkdir(parents=True, exist_ok=True)
    (b_baseline / "cache" / "huge.bin").write_bytes(b"B" * 8192)
    (work_b / "cache").mkdir(parents=True, exist_ok=True)
    (work_b / "cache" / "huge.bin").write_bytes(b"W" * 8192)

    out_a = _complete_and_integrate_native_writer(
        ledger,
        paths,
        run_id=run_id,
        task_id=tid_a,
        brief=brief_a,
        work_dir=Path(prep_a["worktree_path"]),
        rel_file="base.txt",
        content="v2\n",
        lease_token=row_a["lease_token"],
    )
    assert tid_a in out_a.merged_tasks

    unbounded_spy = Mock(side_effect=AssertionError("unbounded snapshot_directory_hashes must not run"))
    unbounded_obs_spy = Mock(side_effect=AssertionError("unbounded observe_workspace_changes must not run"))
    bounded_hash_calls: list[Path] = []
    real_bounded = runner._bounded_filtered_snapshot_hashes

    def _spy_bounded(root: Path, **kw: Any) -> dict[str, str]:
        bounded_hash_calls.append(Path(root))
        return real_bounded(root, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "snapshot_directory_hashes", unbounded_spy)
        mp.setattr(native_verify, "observe_workspace_changes", unbounded_obs_spy)
        mp.setattr(runner, "_bounded_filtered_snapshot_hashes", _spy_bounded)
        ledger.ack_native_task(run_id, tid_b, lease_token=row_b["lease_token"])
        status_b, detail_b = native_verify.refresh_native_worktree_from_integration(run_id, tid_b, ledger, paths)

    assert status_b == "refreshed", detail_b
    assert unbounded_spy.call_count == 0
    assert unbounded_obs_spy.call_count == 0
    # `b_baseline` hashed ONCE (reused, never hashed a second time!).
    assert bounded_hash_calls.count(b_baseline) == 1
    assert (work_b / "base.txt").read_text(encoding="utf-8") == "v2\n"

    # Part B: Non-Git `runner.execute_task` resume with missing baseline directories MUST fail closed
    # BEFORE launching the worker (never start with empty `{}` baseline dict)!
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
    adapter_cls = type(runner.get_adapter("codex", paths=paths))

    run_missing = "r-r12-missing-base"
    row_miss, _ = ledger.prepare_task(
        run_id=run_missing,
        request_id="r12-miss-1",
        project_root=str(ng_proj),
        brief=TaskBrief(
            goal="Resume without baseline",
            access=AccessMode.WRITE,
            write_scope=["out.py"],
            session_mode="resume",
            resume_session_id="sid-r12-miss",
        ),
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    tid_miss = str(row_miss["task_id"])
    wt_root = resolve_worktree_root(ng_proj, paths=paths)
    reuse_miss = wt_root / f"{run_missing[:8]}-{tid_miss}-a1"
    reuse_miss.mkdir(parents=True, exist_ok=True)
    (reuse_miss / "base.txt").write_text("v1\n", encoding="utf-8")
    ledger.set_task_paths(tid_miss, prompt_path="", worktree_path=str(reuse_miss))

    build_spy = Mock(side_effect=AssertionError("worker must NOT launch when resume baseline is missing"))
    with monkeypatch.context() as mp:
        mp.setattr(adapter_cls, "build_invocation", build_spy)
        res_miss = runner.execute_task(tid_miss, paths=paths)

    assert res_miss.state == TaskState.FAILED
    assert "baseline" in (res_miss.observed.failure_detail or "").lower()
    assert build_spy.call_count == 0

    # Verify an existing EMPTY baseline directory IS accepted cleanly!
    run_empty = "r-r12-empty-base"
    row_empty, _ = ledger.prepare_task(
        run_id=run_empty,
        request_id="r12-empty-base",
        project_root=str(ng_proj),
        brief=TaskBrief(
            goal="Resume with valid empty baseline",
            access=AccessMode.WRITE,
            write_scope=["empty_out.py"],
            session_mode="resume",
            resume_session_id="sid-r12-empty",
        ),
        agent_id=agent.agent_id,
        family=agent.family,
        model="gpt-5",
        effort="high",
    )
    tid_empty = str(row_empty["task_id"])
    reuse_empty = wt_root / f"{run_empty[:8]}-{tid_empty}-a1"
    reuse_empty.mkdir(parents=True, exist_ok=True)
    (paths.runs_dir / run_empty / "tasks" / tid_empty / "baselines" / reuse_empty.name).mkdir(
        parents=True, exist_ok=True
    )
    ledger.set_task_paths(tid_empty, prompt_path="", worktree_path=str(reuse_empty))

    def _fake_build_empty(self: Any, *, brief: TaskBrief, cwd: Path, attempt_dir: Path, **kw: Any) -> Any:
        report = "## Status\ndone\n## Summary\nok\n## Findings\n- none\n## Open Questions\n- none"
        script = (
            "from pathlib import Path\n"
            "Path('empty_out.py').write_text('X = 1\\n', encoding='utf-8')\n"
            f"Path({str(attempt_dir / 'last.md')!r}).write_text({report!r}, encoding='utf-8')\n"
        )
        return SimpleNamespace(
            argv=[sys.executable, "-I", "-c", script],
            cwd=cwd,
            env=os.environ.copy(),
            stdin_bytes=b"",
            last_message_file=attempt_dir / "last.md",
        )

    with monkeypatch.context() as mp:
        mp.setattr(adapter_cls, "build_invocation", _fake_build_empty)
        res_empty = runner.execute_task(tid_empty, paths=paths)
    assert res_empty.state == TaskState.SUCCEEDED, res_empty.observed.failure_detail


def test_r12_bounded_observe_enforces_byte_budget_on_growth_and_digest_rejects_dir_or_unreadable_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from oh_bros.workspace.isolation import PreparedWorkspace, WorkspaceSnapshotError

    # Part A: File growing between hash pass and line-count read in `_observe_bounded_non_git_workspace`
    # MUST enforce `max_bytes` and raise `WorkspaceSnapshotError` without unbounded reads!
    work_dir = tmp_path / "work_grow"
    base_dir = tmp_path / "base_grow"
    work_dir.mkdir()
    base_dir.mkdir()
    (base_dir / "keep.txt").write_text("ok\n", encoding="utf-8")
    (work_dir / "keep.txt").write_text("ok\n", encoding="utf-8")
    growing = work_dir / "added.txt"
    growing.write_text("small\n", encoding="utf-8")

    ws = PreparedWorkspace(
        mode="dir_snapshot",
        work_dir=work_dir,
        project_root=tmp_path,
        base_commit=None,
        baseline_dir=base_dir,
        baseline_hashes=runner._bounded_filtered_snapshot_hashes(base_dir),
    )

    real_bounded_hash = runner._bounded_filtered_snapshot_hashes

    def _grow_after_hash(root: Path, **kw: Any) -> dict[str, str]:
        res = real_bounded_hash(root, **kw)
        if Path(root) == work_dir:
            growing.write_bytes(b"G" * 512)
        return res

    with monkeypatch.context() as mp:
        mp.setattr(runner, "_bounded_filtered_snapshot_hashes", _grow_after_hash)
        with pytest.raises(WorkspaceSnapshotError, match="size exceeded limit"):
            runner._observe_bounded_non_git_workspace(
                ws,
                read_only=False,
                write_scope=["added.txt"],
                exclude_patterns=(),
                max_files=50,
                max_bytes=128,
                preflight_dest_parent=tmp_path,
            )

    # Also test streaming growth past reported `fstat.st_size` reads at most `max_remaining_bytes + 1` bytes!
    growing.write_bytes(b"Z" * 512)
    real_lstat = os.lstat
    real_fstat = os.fstat
    real_read = os.read
    read_bytes = 0

    def _fake_small_lstat(path: Any, *args: Any, **kwargs: Any) -> Any:
        st = real_lstat(path, *args, **kwargs)
        if os.fspath(path).endswith("added.txt"):
            return SimpleNamespace(
                st_mode=st.st_mode,
                st_ino=st.st_ino,
                st_dev=st.st_dev,
                st_size=8,
                st_file_attributes=getattr(st, "st_file_attributes", 0),
            )
        return st

    def _fake_small_fstat(fd: int) -> Any:
        st = real_fstat(fd)
        return SimpleNamespace(st_mode=st.st_mode, st_ino=st.st_ino, st_dev=st.st_dev, st_size=8)

    def _count_read(fd: int, n: int) -> bytes:
        nonlocal read_bytes
        chunk = real_read(fd, n)
        read_bytes += len(chunk)
        return chunk

    with monkeypatch.context() as mp:
        mp.setattr(os, "lstat", _fake_small_lstat)
        mp.setattr(os, "fstat", _fake_small_fstat)
        mp.setattr(os, "read", _count_read)
        with pytest.raises(WorkspaceSnapshotError, match="size exceeded limit"):
            runner._read_regular_file_bytes_bounded(
                work_dir, "added.txt", max_remaining_bytes=64, eff_max_bytes=64
            )
    assert read_bytes <= 65

    # Part B: `_non_git_integration_snapshot_digest` MUST reject directory or unreadable `manifest.json`!
    run_dir = tmp_path / "run_manifest_check"
    int_dir = run_dir / "integration"
    int_snap = int_dir / "snapshot"
    int_snap.mkdir(parents=True, exist_ok=True)
    (int_snap / "app.py").write_text("A = 1\n", encoding="utf-8")

    # 1. Absent manifest -> succeeds cleanly!
    absent_digest = runner._non_git_integration_snapshot_digest(run_dir, int_snap)
    assert len(absent_digest) == 64

    # 2. Directory at `integration/manifest.json` -> MUST raise `WorkspaceSnapshotError`!
    manifest_path = int_dir / "manifest.json"
    manifest_path.mkdir()
    with pytest.raises(WorkspaceSnapshotError, match="non-regular integration manifest"):
        runner._non_git_integration_snapshot_digest(run_dir, int_snap)
    manifest_path.rmdir()

    # 3. Unreadable `integration/manifest.json` (`PermissionError`) -> MUST raise (NEVER `"manifest-unreadable"`)!
    manifest_path.write_text('{"files": {}}', encoding="utf-8")
    with monkeypatch.context() as mp:
        mp.setattr(
            runner,
            "_read_bounded_manifest_bytes",
            Mock(side_effect=PermissionError(13, "denied", str(manifest_path))),
        )
        with pytest.raises(WorkspaceSnapshotError, match="Unable to read integration manifest"):
            runner._non_git_integration_snapshot_digest(run_dir, int_snap)


# ── Codex Part B Round-13 Blind Review Regressions ───────────────────────────


def test_r13_backup_mkdtemp_survives_gc_when_durable_copy_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import gc
    import hashlib
    import shutil

    from oh_bros import native_verify

    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('generated.txt').write_text('gen-' + v + '\\n', encoding='utf-8'); "
        "(Path('pre.log').write_text('pre-h2\\n', encoding='utf-8') if v == 'v2' else None)\""
    )
    paths, ledger, _repo, _h1_sha, _h2_sha, tid_b, work_b, _meta_b, lease_token = _setup_r12_git_h1_h2(
        tmp_path,
        monkeypatch,
        name="git_r13_mkdtemp_gc",
        run_id="r-r13-mkdtemp-gc",
        gitignore="*.log\n",
        hydrate_cmd=hydrate_cmd,
        baseline_required=True,
    )
    (work_b / "pre.log").write_bytes(b"precious-pre-h1\n")

    real_restore = native_verify._restore_raw_file_inside

    def _fail_pre_restore(root: Path, raw_rel: str, source: bytes | Path, *, mode: int | None = None) -> None:
        if Path(root) == work_b and raw_rel == "pre.log":
            raise PermissionError(13, "restore target locked", raw_rel)
        real_restore(root, raw_rel, source, mode=mode)

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "_restore_raw_file_inside", _fail_pre_restore)
        mp.setattr(
            native_verify.shutil,
            "copytree",
            Mock(side_effect=PermissionError(13, "run_dir read-only")),
        )
        mp.setattr(
            native_verify,
            "ensure_baseline",
            lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("baseline boom")),
        )
        ledger.ack_native_task("r-r13-mkdtemp-gc", tid_b, lease_token=lease_token)
        status, detail = native_verify.refresh_native_worktree_from_integration(
            "r-r13-mkdtemp-gc", tid_b, ledger, paths
        )

    assert status == "error"
    assert "recovery_backup_dir=" in detail
    rec_dir = Path(detail.split("recovery_backup_dir=", 1)[1].strip())
    try:
        assert rec_dir.name.startswith("oh-bros-refresh-bak-")
        # Force full GC: mkdtemp fallback dir MUST survive with zero TemporaryDirectory finalizer deletion!
        gc.collect()
        gc.collect()
        assert rec_dir.is_dir(), f"Fallback backup dir vanished after GC: {rec_dir}"
        manifest = json.loads((rec_dir / "backup_manifest.json").read_text(encoding="utf-8"))
        assert "pre.log" in manifest["failed_files"]
        entry = manifest["failed_files"]["pre.log"]
        assert entry["sha256"] == hashlib.sha256(b"precious-pre-h1\n").hexdigest()
        assert (rec_dir / entry["backup_file"]).read_bytes() == b"precious-pre-h1\n"
    finally:
        shutil.rmtree(rec_dir, ignore_errors=True)


def test_r13_git_refresh_checkout_uses_no_overwrite_ignore(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify

    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('generated.txt').write_text('gen-' + v + '\\n', encoding='utf-8')\""
    )
    paths, ledger, git_repo, h1_sha, h2_sha, tid_b, work_b, meta_b, lease_token = _setup_r12_git_h1_h2(
        tmp_path,
        monkeypatch,
        name="git_r13_no_overwrite_ignore",
        run_id="r-r13-no-ow-ignore",
        gitignore="config.local\n",
        hydrate_cmd=hydrate_cmd,
        baseline_required=False,
    )
    # Advance integration branch so H2 starts tracking `config.local` (still ignored at H1).
    run_row = ledger.get_run("r-r13-no-ow-ignore")
    assert run_row is not None
    int_branch = str(run_row["integration_branch"])
    blob_sha = subprocess.run(
        ["git", "hash-object", "-w", "--stdin"],
        cwd=git_repo,
        input="h2-tracked-default\n",
        text=True,
        check=True,
        capture_output=True,
    ).stdout.strip()
    tmp_idx = tmp_path / "r13_h2_idx"
    idx_env = {**os.environ, "GIT_INDEX_FILE": str(tmp_idx)}
    subprocess.run(["git", "read-tree", h2_sha], cwd=git_repo, env=idx_env, check=True, capture_output=True)
    subprocess.run(
        ["git", "update-index", "--add", "--cacheinfo", f"100644,{blob_sha},config.local"],
        cwd=git_repo,
        env=idx_env,
        check=True,
        capture_output=True,
    )
    tree_sha = subprocess.run(
        ["git", "write-tree"], cwd=git_repo, env=idx_env, check=True, capture_output=True, text=True
    ).stdout.strip()
    h2_with_cfg = subprocess.run(
        ["git", "commit-tree", tree_sha, "-p", h2_sha, "-m", "H2 tracks config.local"],
        cwd=git_repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    subprocess.run(
        ["git", "update-ref", f"refs/heads/{int_branch}", h2_with_cfg],
        cwd=git_repo,
        check=True,
        capture_output=True,
    )

    (work_b / "config.local").write_text("local-secret-h1\n", encoding="utf-8")

    git_calls: list[tuple[Any, ...]] = []
    real_git = native_verify._git

    def _spy_git(cwd: Path, *args: str) -> bytes:
        git_calls.append((Path(cwd), *args))
        return real_git(cwd, *args)

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "_git", _spy_git)
        ledger.ack_native_task("r-r13-no-ow-ignore", tid_b, lease_token=lease_token)
        status, detail = native_verify.refresh_native_worktree_from_integration(
            "r-r13-no-ow-ignore", tid_b, ledger, paths
        )

    assert status == "error", detail
    assert "config.local" in detail
    assert any(
        cwd == work_b and args[:3] == ["checkout", "--detach", "--no-overwrite-ignore"]
        for cwd, *args in git_calls
    )
    assert (work_b / "config.local").read_text(encoding="utf-8") == "local-secret-h1\n"
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "gen-v1\n"
    head_after = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head_after == h1_sha
    assert json.loads(meta_b.read_text(encoding="utf-8"))["base_commit"] == h1_sha


def test_r13_pre_checkout_dirty_conflict_does_not_overwrite_appended_ignored_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify

    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('generated.txt').write_text('gen-' + v + '\\n', encoding='utf-8')\""
    )
    paths, ledger, _repo, _h1_sha, _h2_sha, tid_b, work_b, _meta_b, lease_token = _setup_r12_git_h1_h2(
        tmp_path,
        monkeypatch,
        name="git_r13_live_log",
        run_id="r-r13-live-log",
        gitignore="*.log\n",
        hydrate_cmd=hydrate_cmd,
        baseline_required=False,
    )
    build_log = work_b / "build.log"
    build_log.write_text("line-1\n", encoding="utf-8")

    real_check_clean = native_verify._check_git_clean_head_and_index
    check_calls = 0

    def _append_log_and_stage(work: Path, *, expected_head: str | None = None) -> str | None:
        nonlocal check_calls
        if Path(work) == work_b:
            check_calls += 1
            if check_calls == 2:
                # Concurrent writer appends to build.log AFTER backup and stages a tracked edit BEFORE checkout!
                with build_log.open("a", encoding="utf-8") as fh:
                    fh.write("line-2-live\n")
                blob_sha = subprocess.run(
                    ["git", "hash-object", "-w", "--stdin"],
                    cwd=work_b,
                    input="staged-v1\n",
                    text=True,
                    check=True,
                    capture_output=True,
                ).stdout.strip()
                subprocess.run(
                    ["git", "update-index", "--cacheinfo", f"100644,{blob_sha},version.txt"],
                    cwd=work_b,
                    check=True,
                    capture_output=True,
                )
        return real_check_clean(work, expected_head=expected_head)

    git_calls: list[tuple[Any, ...]] = []
    real_git = native_verify._git

    def _spy_git(cwd: Path, *args: str) -> bytes:
        git_calls.append((Path(cwd), *args))
        return real_git(cwd, *args)

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "_check_git_clean_head_and_index", _append_log_and_stage)
        mp.setattr(native_verify, "_git", _spy_git)
        ledger.ack_native_task("r-r13-live-log", tid_b, lease_token=lease_token)
        status, detail = native_verify.refresh_native_worktree_from_integration(
            "r-r13-live-log", tid_b, ledger, paths
        )

    assert status == "dirty_conflict", detail
    assert check_calls == 2
    assert not any(
        cwd == work_b and len(args) >= 1 and args[0] == "checkout"
        for cwd, *args in git_calls
    )
    assert build_log.read_text(encoding="utf-8") == "line-1\nline-2-live\n"
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "gen-v1\n"


def test_r13_keyboard_interrupt_during_h2_hydration_rolls_back_to_h1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import gc
    import shutil
    import subprocess
    import tempfile

    from oh_bros import native_verify

    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('generated.txt').write_text('gen-' + v + '\\n', encoding='utf-8')\""
    )
    paths, ledger, _repo, h1_sha, _h2_sha, tid_b, work_b, meta_b, lease_token = _setup_r12_git_h1_h2(
        tmp_path,
        monkeypatch,
        name="git_r13_kb_interrupt",
        run_id="r-r13-kb-int",
        gitignore="*.log\n",
        hydrate_cmd=hydrate_cmd,
        baseline_required=False,
    )
    (work_b / "pre.log").write_text("precious-h1-log\n", encoding="utf-8")

    # Part A: KeyboardInterrupt during H2 hydration rolls back HEAD to H1 and restores overwritten H1 ignored file!
    def _interrupt_hydration(**kwargs: Any) -> Any:
        wd = Path(kwargs["work_dir"])
        (wd / "pre.log").write_text("corrupted-by-h2\n", encoding="utf-8")
        (wd / "h2_only.log").write_text("h2-junk\n", encoding="utf-8")
        raise KeyboardInterrupt("interrupted during H2 hydration")

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "hydrate_workspace", _interrupt_hydration)
        ledger.ack_native_task("r-r13-kb-int", tid_b, lease_token=lease_token)
        with pytest.raises(KeyboardInterrupt, match="interrupted during H2 hydration"):
            native_verify.refresh_native_worktree_from_integration("r-r13-kb-int", tid_b, ledger, paths)

    head_after = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head_after == h1_sha
    assert (work_b / "pre.log").read_text(encoding="utf-8") == "precious-h1-log\n"
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "gen-v1\n"
    assert not (work_b / "h2_only.log").exists()
    assert json.loads(meta_b.read_text(encoding="utf-8"))["base_commit"] == h1_sha

    # Part B: If rollback also fails under KeyboardInterrupt, backup dir is preserved (`cleanup_backup=False`)!
    created_baks: list[Path] = []
    real_mkdtemp = tempfile.mkdtemp
    real_restore = native_verify._restore_raw_file_inside

    def _spy_mkdtemp(*args: Any, **kwargs: Any) -> str:
        d = real_mkdtemp(*args, **kwargs)
        created_baks.append(Path(d))
        return d

    def _fail_pre_restore(root: Path, raw_rel: str, source: bytes | Path, *, mode: int | None = None) -> None:
        if Path(root) == work_b and raw_rel == "pre.log":
            raise PermissionError(13, "restore locked", raw_rel)
        real_restore(root, raw_rel, source, mode=mode)

    try:
        with monkeypatch.context() as mp:
            mp.setattr(native_verify.tempfile, "mkdtemp", _spy_mkdtemp)
            mp.setattr(native_verify, "hydrate_workspace", _interrupt_hydration)
            mp.setattr(native_verify, "_restore_raw_file_inside", _fail_pre_restore)
            mp.setattr(
                native_verify.shutil,
                "copytree",
                Mock(side_effect=PermissionError(13, "run_dir read-only")),
            )
            with pytest.raises(KeyboardInterrupt, match="interrupted during H2 hydration"):
                native_verify.refresh_native_worktree_from_integration("r-r13-kb-int", tid_b, ledger, paths)
        gc.collect()
        assert len(created_baks) == 1
        assert created_baks[0].is_dir()
        manifest = json.loads((created_baks[0] / "backup_manifest.json").read_text(encoding="utf-8"))
        assert "pre.log" in manifest["failed_files"]
    finally:
        for d in created_baks:
            shutil.rmtree(d, ignore_errors=True)


def test_r13_unreadable_ignored_dir_scandir_permission_error_aborts_refresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify

    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('generated.txt').write_text('gen-' + v + '\\n', encoding='utf-8')\""
    )
    paths, ledger, _repo, h1_sha, _h2_sha, tid_b, work_b, _meta_b, lease_token = _setup_r12_git_h1_h2(
        tmp_path,
        monkeypatch,
        name="git_r13_scandir_perm",
        run_id="r-r13-scandir-perm",
        gitignore="secret_dir/\n",
        hydrate_cmd=hydrate_cmd,
        baseline_required=False,
    )
    secret_dir = work_b / "secret_dir"
    secret_dir.mkdir()
    (secret_dir / "precious.txt").write_text("do-not-lose\n", encoding="utf-8")

    real_scandir = os.scandir

    def _deny_secret_dir(path: Any = ".") -> Any:
        if Path(os.fspath(path)).name == "secret_dir":
            raise PermissionError(13, "scandir denied on secret_dir", os.fspath(path))
        return real_scandir(path)

    # Direct `_walk_raw_extra_dir` MUST raise `PermissionError` (never swallow as a dir entry).
    with monkeypatch.context() as mp:
        mp.setattr(os, "scandir", _deny_secret_dir)
        with pytest.raises(PermissionError, match="scandir denied on secret_dir"):
            native_verify._walk_raw_extra_dir(work_b, "secret_dir", set())

    # Full refresh MUST abort cleanly BEFORE `git checkout` and restore removed H1 hydrated files!
    git_calls: list[tuple[Any, ...]] = []
    real_git = native_verify._git

    def _spy_git(cwd: Path, *args: str) -> bytes:
        git_calls.append((Path(cwd), *args))
        return real_git(cwd, *args)

    with monkeypatch.context() as mp:
        mp.setattr(os, "scandir", _deny_secret_dir)
        mp.setattr(native_verify, "_git", _spy_git)
        ledger.ack_native_task("r-r13-scandir-perm", tid_b, lease_token=lease_token)
        status, detail = native_verify.refresh_native_worktree_from_integration(
            "r-r13-scandir-perm", tid_b, ledger, paths
        )

    assert status == "error"
    assert "scandir denied on secret_dir" in detail
    assert not any(
        cwd == work_b and len(args) >= 1 and args[0] == "checkout"
        for cwd, *args in git_calls
    )
    head_after = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head_after == h1_sha
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "gen-v1\n"
    assert (secret_dir / "precious.txt").read_text(encoding="utf-8") == "do-not-lose\n"


def test_r13_runner_normalize_bounded_rel_preserves_posix_backslash_and_manifest_lstat_permission_error_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import hashlib

    from oh_bros.workspace.isolation import WorkspaceSnapshotError

    # Part A: Simulated POSIX MUST preserve literal backslashes in `_normalize_bounded_rel`
    # and MUST NOT alias or merge `a\b` with `a/b` in `_compute_bounded_workspace_diff_sha256`!
    h_bs = hashlib.sha256(b"backslash-file").hexdigest()
    h_sl = hashlib.sha256(b"slash-file").hexdigest()
    with monkeypatch.context() as mp:
        mp.setattr(runner, "IS_WINDOWS", False)
        mp.setattr(os, "name", "posix")
        assert runner._normalize_bounded_rel(r"a\b") == r"a\b"
        assert runner._normalize_bounded_rel("a/b") == "a/b"
        assert runner._normalize_bounded_rel(r"a\b") != runner._normalize_bounded_rel("a/b")
        d_both = runner._compute_bounded_workspace_diff_sha256(
            tmp_path,
            [r"a\b", "a/b"],
            hashed_files={r"a\b": h_bs, "a/b": h_sl},
            reparse_violations=set(),
            remaining_bytes=1024,
            eff_max_bytes=1024,
        )
        d_only_slash = runner._compute_bounded_workspace_diff_sha256(
            tmp_path,
            ["a/b"],
            hashed_files={"a/b": h_sl},
            reparse_violations=set(),
            remaining_bytes=1024,
            eff_max_bytes=1024,
        )
        assert d_both != d_only_slash

    # Part B: `PermissionError` from `os.lstat(manifest_path)` MUST raise `WorkspaceSnapshotError`
    # in BOTH `_non_git_integration_snapshot_digest` and `_pre_upgrade_baseline_matches_integration`!
    run_dir = tmp_path / "run_r13_lstat_perm"
    int_dir = run_dir / "integration"
    int_snap = int_dir / "snapshot"
    resume_base = tmp_path / "resume_r13_lstat_perm"
    int_snap.mkdir(parents=True, exist_ok=True)
    resume_base.mkdir(parents=True, exist_ok=True)
    (int_snap / "app.py").write_text("X = 1\n", encoding="utf-8")
    (resume_base / "app.py").write_text("X = 1\n", encoding="utf-8")
    manifest_path = int_dir / "manifest.json"
    manifest_path.write_text('{"files": {}}', encoding="utf-8")

    real_lstat = os.lstat

    def _deny_manifest_lstat(path: Any, *args: Any, **kwargs: Any) -> Any:
        if not args and not kwargs and Path(os.fspath(path)) == manifest_path:
            raise PermissionError(13, "lstat permission denied", os.fspath(path))
        return real_lstat(path, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(os, "lstat", _deny_manifest_lstat)
        with pytest.raises(WorkspaceSnapshotError, match="Unable to stat integration manifest"):
            runner._non_git_integration_snapshot_digest(run_dir, int_snap)
        with pytest.raises(WorkspaceSnapshotError, match="Unable to stat integration manifest"):
            runner._pre_upgrade_baseline_matches_integration(run_dir, int_snap, resume_base)


# ── Codex Part B Round-14 Blind Review Regressions ───────────────────────────


def test_r14_checkout_no_overwrite_ignore_rejection_preserves_appended_build_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify

    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('generated.txt').write_text('gen-' + v + '\\n', encoding='utf-8')\""
    )
    paths, ledger, git_repo, h1_sha, h2_sha, tid_b, work_b, meta_b, lease_token = _setup_r12_git_h1_h2(
        tmp_path,
        monkeypatch,
        name="git_r14_no_ow_live_log",
        run_id="r-r14-no-ow-log",
        gitignore="config.local\n*.log\n",
        hydrate_cmd=hydrate_cmd,
        baseline_required=False,
    )
    run_row = ledger.get_run("r-r14-no-ow-log")
    assert run_row is not None
    int_branch = str(run_row["integration_branch"])
    blob_sha = subprocess.run(
        ["git", "hash-object", "-w", "--stdin"],
        cwd=git_repo,
        input="h2-tracked-config\n",
        text=True,
        check=True,
        capture_output=True,
    ).stdout.strip()
    tmp_idx = tmp_path / "r14_h2_idx"
    idx_env = {**os.environ, "GIT_INDEX_FILE": str(tmp_idx)}
    subprocess.run(["git", "read-tree", h2_sha], cwd=git_repo, env=idx_env, check=True, capture_output=True)
    subprocess.run(
        ["git", "update-index", "--add", "--cacheinfo", f"100644,{blob_sha},config.local"],
        cwd=git_repo,
        env=idx_env,
        check=True,
        capture_output=True,
    )
    tree_sha = subprocess.run(
        ["git", "write-tree"], cwd=git_repo, env=idx_env, check=True, capture_output=True, text=True
    ).stdout.strip()
    h2_with_cfg = subprocess.run(
        ["git", "commit-tree", tree_sha, "-p", h2_sha, "-m", "H2 tracks config.local"],
        cwd=git_repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    subprocess.run(
        ["git", "update-ref", f"refs/heads/{int_branch}", h2_with_cfg],
        cwd=git_repo,
        check=True,
        capture_output=True,
    )

    (work_b / "config.local").write_text("local-secret-h1\n", encoding="utf-8")
    build_log = work_b / "build.log"
    build_log.write_text("line-1\n", encoding="utf-8")

    git_calls: list[tuple[Any, ...]] = []
    real_git = native_verify._git

    def _spy_git_append_before_checkout(cwd: Path, *args: str) -> bytes:
        git_calls.append((Path(cwd), *args))
        if Path(cwd) == work_b and args[:3] == ("checkout", "--detach", "--no-overwrite-ignore"):
            # Concurrent writer appends to build.log AFTER pre-refresh backup, right before checkout rejects.
            with build_log.open("a", encoding="utf-8") as fh:
                fh.write("line-2-live\n")
        return real_git(cwd, *args)

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "_git", _spy_git_append_before_checkout)
        ledger.ack_native_task("r-r14-no-ow-log", tid_b, lease_token=lease_token)
        status, detail = native_verify.refresh_native_worktree_from_integration(
            "r-r14-no-ow-log", tid_b, ledger, paths
        )

    assert status == "error", detail
    assert "config.local" in detail
    assert any(
        cwd == work_b and args[:3] == ["checkout", "--detach", "--no-overwrite-ignore"]
        for cwd, *args in git_calls
    )
    assert not any(
        cwd == work_b and len(args) >= 2 and args[:2] == ["reset", "--hard"]
        for cwd, *args in git_calls
    )
    head_after = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head_after == h1_sha
    assert (work_b / "config.local").read_text(encoding="utf-8") == "local-secret-h1\n"
    assert (work_b / "generated.txt").read_text(encoding="utf-8") == "gen-v1\n"
    assert build_log.read_text(encoding="utf-8") == "line-1\nline-2-live\n"
    assert json.loads(meta_b.read_text(encoding="utf-8"))["base_commit"] == h1_sha


def test_r14_checkout_rejection_with_third_commit_h3_preserves_worktree_and_backup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    from oh_bros import native_verify

    hydrate_cmd = (
        f'"{sys.executable}" -c '
        '"from pathlib import Path; '
        "v = Path('version.txt').read_text(encoding='utf-8').strip(); "
        "Path('generated.txt').write_text('gen-' + v + '\\n', encoding='utf-8')\""
    )
    paths, ledger, git_repo, h1_sha, h2_sha, tid_b, work_b, meta_b, lease_token = _setup_r12_git_h1_h2(
        tmp_path,
        monkeypatch,
        name="git_r14_third_commit_h3",
        run_id="r-r14-third-h3",
        gitignore="*.log\n",
        hydrate_cmd=hydrate_cmd,
        baseline_required=False,
    )
    # Create an unrelated third commit H3 != H1 and H3 != H2 in the repo.
    tree_h1 = subprocess.run(
        ["git", "rev-parse", f"{h1_sha}^{{tree}}"],
        cwd=git_repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    h3_sha = subprocess.run(
        ["git", "commit-tree", tree_h1, "-p", h1_sha, "-m", "concurrent third commit H3"],
        cwd=git_repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    assert h3_sha not in {h1_sha, h2_sha}

    build_log = work_b / "build.log"
    build_log.write_text("line-1\n", encoding="utf-8")

    # Case 1: Checkout rejects while another process moved HEAD to unexpected third commit H3.
    git_calls: list[tuple[Any, ...]] = []
    real_git = native_verify._git

    def _spy_git_concurrent_h3(cwd: Path, *args: str) -> bytes:
        git_calls.append((Path(cwd), *args))
        if Path(cwd) == work_b and args[:3] == ("checkout", "--detach", "--no-overwrite-ignore"):
            with build_log.open("a", encoding="utf-8") as fh:
                fh.write("line-2-live\n")
            subprocess.run(
                ["git", "update-ref", "--no-deref", "HEAD", h3_sha],
                cwd=work_b,
                check=True,
                capture_output=True,
            )
            raise RuntimeError("checkout rejected while concurrent process moved HEAD")
        return real_git(cwd, *args)

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "_git", _spy_git_concurrent_h3)
        ledger.ack_native_task("r-r14-third-h3", tid_b, lease_token=lease_token)
        status, detail = native_verify.refresh_native_worktree_from_integration(
            "r-r14-third-h3", tid_b, ledger, paths
        )

    assert status == "error", detail
    assert (
        f"concurrent HEAD change to unexpected commit {h3_sha[:12]} "
        f"(expected {h1_sha[:12]} or {h2_sha[:12]})"
    ) in detail
    assert "recovery_backup_dir=" in detail
    recovery_dir = Path(detail.split("recovery_backup_dir=", 1)[1].strip())
    assert recovery_dir.is_dir()
    manifest = json.loads((recovery_dir / "backup_manifest.json").read_text(encoding="utf-8"))
    assert "generated.txt" in manifest["failed_files"]
    assert any(h3_sha[:12] in err for err in manifest["rollback_errors"])
    assert not any(
        cwd == work_b and len(args) >= 2 and args[:2] == ["reset", "--hard"]
        for cwd, *args in git_calls
    )
    assert not any(
        cwd == work_b and len(args) >= 2 and args[:2] == ["checkout", "--force"]
        for cwd, *args in git_calls
    )
    head_after = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=work_b, check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head_after == h3_sha
    assert build_log.read_text(encoding="utf-8") == "line-1\nline-2-live\n"
    assert json.loads(meta_b.read_text(encoding="utf-8"))["base_commit"] == h1_sha

    # Case 2: If reading HEAD after checkout failure fails/returns empty, preserve worktree & backup!
    subprocess.run(
        ["git", "update-ref", "--no-deref", "HEAD", h1_sha],
        cwd=work_b,
        check=True,
        capture_output=True,
    )
    (work_b / "generated.txt").write_text("gen-v1\n", encoding="utf-8")
    git_calls_2: list[tuple[Any, ...]] = []
    checkout_failed = False

    def _spy_git_head_unreadable(cwd: Path, *args: str) -> bytes:
        nonlocal checkout_failed
        git_calls_2.append((Path(cwd), *args))
        if Path(cwd) == work_b and args[:3] == ("checkout", "--detach", "--no-overwrite-ignore"):
            checkout_failed = True
            with build_log.open("a", encoding="utf-8") as fh:
                fh.write("line-3-live\n")
            raise RuntimeError("checkout aborted")
        if checkout_failed and Path(cwd) == work_b and args == ("rev-parse", "HEAD"):
            return b""
        return real_git(cwd, *args)

    with monkeypatch.context() as mp:
        mp.setattr(native_verify, "_git", _spy_git_head_unreadable)
        status2, detail2 = native_verify.refresh_native_worktree_from_integration(
            "r-r14-third-h3", tid_b, ledger, paths
        )

    assert status2 == "error", detail2
    assert "unable to verify HEAD after checkout failure" in detail2
    assert "recovery_backup_dir=" in detail2
    recovery_dir2 = Path(detail2.split("recovery_backup_dir=", 1)[1].strip())
    assert recovery_dir2.is_dir()
    assert not any(
        cwd == work_b and len(args) >= 2 and args[:2] == ["reset", "--hard"]
        for cwd, *args in git_calls_2
    )
    assert build_log.read_text(encoding="utf-8") == "line-1\nline-2-live\nline-3-live\n"


def test_r14_pre_upgrade_baseline_matches_preserves_posix_backslash_manifest_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import hashlib

    run_dir = tmp_path / "run_r14_posix_bs"
    int_dir = run_dir / "integration"
    int_snap = int_dir / "snapshot"
    resume_base = tmp_path / "resume_r14_posix_bs"
    int_snap.mkdir(parents=True, exist_ok=True)
    resume_base.mkdir(parents=True, exist_ok=True)
    manifest_path = int_dir / "manifest.json"

    h_bs = hashlib.sha256(b"posix-backslash-file").hexdigest()
    h_sl = hashlib.sha256(b"posix-slash-file").hexdigest()

    # 1. Exact POSIX match: manifest key `a\b` matches `{r"a\b": h_bs, "a/b": h_sl}` in both snapshots.
    manifest_path.write_text(
        json.dumps({"files": {r"a\b": {"new_sha256": h_bs}, "a/b": {"new_sha256": h_sl}}}),
        encoding="utf-8",
    )
    with monkeypatch.context() as mp:
        mp.setattr(runner, "IS_WINDOWS", False)
        mp.setattr(os, "name", "posix")
        mp.setattr(
            runner,
            "_bounded_filtered_snapshot_hashes",
            lambda _root, **_kw: {r"a\b": h_bs, "a/b": h_sl},
        )
        assert runner._pre_upgrade_baseline_matches_integration(run_dir, int_snap, resume_base) is True

    # 2. Non-aliasing: manifest key `a\b` MUST NOT match an unrelated `a/b` entry on POSIX.
    manifest_path.write_text(
        json.dumps({"files": {r"a\b": {"new_sha256": h_sl}}}),
        encoding="utf-8",
    )
    with monkeypatch.context() as mp:
        mp.setattr(runner, "IS_WINDOWS", False)
        mp.setattr(os, "name", "posix")
        mp.setattr(
            runner,
            "_bounded_filtered_snapshot_hashes",
            lambda _root, **_kw: {"a/b": h_sl},
        )
        assert runner._pre_upgrade_baseline_matches_integration(run_dir, int_snap, resume_base) is False

    # 3. Deletion entry `a\b: None` MUST NOT falsely collide with live `a/b` on POSIX.
    manifest_path.write_text(
        json.dumps({"files": {r"a\b": {"new_sha256": None}, "a/b": {"new_sha256": h_sl}}}),
        encoding="utf-8",
    )
    with monkeypatch.context() as mp:
        mp.setattr(runner, "IS_WINDOWS", False)
        mp.setattr(os, "name", "posix")
        mp.setattr(
            runner,
            "_bounded_filtered_snapshot_hashes",
            lambda _root, **_kw: {"a/b": h_sl},
        )
        assert runner._pre_upgrade_baseline_matches_integration(run_dir, int_snap, resume_base) is True

    # 4. Absolute manifest key `/a/b` MUST return False even when both snapshots have `"a/b"` with matching SHA.
    manifest_path.write_text(
        json.dumps({"files": {"/a/b": {"new_sha256": h_sl}}}),
        encoding="utf-8",
    )
    for is_win, os_name in ((False, "posix"), (True, "nt")):
        with monkeypatch.context() as mp:
            mp.setattr(runner, "IS_WINDOWS", is_win)
            mp.setattr(os, "name", os_name)
            mp.setattr(
                runner,
                "_bounded_filtered_snapshot_hashes",
                lambda _root, **_kw: {"a/b": h_sl},
            )
            assert runner._pre_upgrade_baseline_matches_integration(run_dir, int_snap, resume_base) is False









