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
    assert hit2 is True and s2 is s1 and tok_b > tok_a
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
        assert b_holder["hit"] is True and b_holder["session"] is s1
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
        assert hit_ctx is True and s_ctx is s1 and tok_ctx > tok_b
        assert pool.size() == 0
    assert pool.size() == 1 and s1.close.called is False

    with pytest.raises(RuntimeError, match="boom"):
        with pool.checkout(key, _make_mock) as (s_fail, hit_fail, _tok_fail):
            assert hit_fail is True and s_fail is s1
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
                    "manifest.json",
                )
                if (cwd / m).exists()
            ]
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

    # Drop synthetic internal markers inside integration_worktree to verify runner skips them.
    for marker in (".oh-bros-verify-deferred.json", ".oh-bros-proof.json", ".oh-bros-failed.json", "manifest.json"):
        (int_wt / marker).write_text("{}", encoding="utf-8")

    # Stage 1: MUST copy from integration_worktree (seeing contracts.py) and skip internal markers.
    res1 = runner.execute_task(tid1, paths=paths)
    assert res1.state == TaskState.SUCCEEDED, res1.observed.failure_detail
    assert seen_in_stage1["has_contract"] is True
    assert seen_in_stage1["contract_text"].strip() == 'CONTRACT = "v1"'
    assert seen_in_stage1["markers_present"] == []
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
