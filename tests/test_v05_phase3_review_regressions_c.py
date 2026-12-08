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
    assert hit2 is True and s1_again is s1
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
    project = tmp_path / f"proj_{request_id}"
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
