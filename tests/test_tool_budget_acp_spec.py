"""P3 executable spec: Kimi ACP live tool-budget guard parity."""

from __future__ import annotations

import json
import os
import sys
import threading
from pathlib import Path
from typing import Any

import pytest

from oh_bros.contracts import AccessMode
from oh_bros.execution.acp_bridge import (
    ACPClientSession,
    ACPTransportPool,
    ACPTurnResult,
    close_default_acp_transport_pool,
    run_acp_turn,
)
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE
from oh_bros.execution.tool_budget import ToolBudgetPlan, ToolBudgetTracker
from oh_bros.execution.watchdog import ActivityWatchdog
from oh_bros.ui.live_state import LiveActivityTracker

_PEER = r'''
import json, sys, uuid
from pathlib import Path

root = Path.cwd()
cfg = json.loads((root / "case.json").read_text(encoding="utf-8"))
sid = ""
prompt_id = None

def send(**fields):
    print(json.dumps({"jsonrpc": "2.0", **fields}), flush=True)

def recv():
    packet = json.loads(input())
    with (root / "wire.jsonl").open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"method": packet.get("method"), "id": packet.get("id"), "params": packet.get("params")}) + "\n")
    return packet

def update(session_id, update_type, **fields):
    send(method="session/update", params={"sessionId": session_id, "update": {"sessionUpdate": update_type, **fields}})

while True:
    req = recv()
    method, params = req.get("method"), req.get("params") or {}
    if method == "initialize":
        result = {"protocolVersion": 1, "agentCapabilities": {"sessionCapabilities": {"resume": {}, "close": {}}}, "authMethods": []}
    elif method in ("session/new", "session/resume"):
        sid = params.get("sessionId") or uuid.uuid4().hex
        result = {"sessionId": sid, "configOptions": [{"id": "mode", "currentValue": "default", "options": [{"value": "default"}]}]}
    elif method == "session/set_config_option":
        result = {"configOptions": [{"id": params.get("configId"), "currentValue": params.get("value")}]}
    elif method == "session/prompt":
        prompt_id = req["id"]
        for index in range(int(cfg.get("tools", 0))):
            call_id = f"t{index}"
            update(sid, "tool_call", toolCallId=call_id, title=cfg.get("tool_name", "Shell"), kind="execute", status="pending")
            if cfg.get("duplicate"):
                update(sid, "tool_call", toolCallId=call_id, title=cfg.get("tool_name", "Shell"), kind="execute", status="pending")
            update(sid, "tool_call_update", toolCallId=call_id, status="completed", content={"type": "text", "text": "ok"})
        if cfg.get("foreign"):
            update("foreign-sid", "tool_call", toolCallId="fx", title="Shell", kind="execute", status="pending")
        if cfg.get("wait_cancel"):
            continue
        send(id=prompt_id, result={"stopReason": "end_turn"})
        continue
    elif method == "session/cancel":
        result = {"stopReason": "end_turn"} if cfg.get("late_end") else {"stopReason": "cancelled"}
        if cfg.get("cancel_usage"):
            result["usage"] = cfg["cancel_usage"]
        send(id=prompt_id, result=result)
        continue
    elif method == "session/close":
        send(id=req["id"], result={})
        sid = ""
        continue
    else:
        raise AssertionError(method)
    send(id=req["id"], result=result)
'''


def _plan(mode: str = "strict", *, strict: int = 1, raw: int = 8, work: int = 16, drain: float = 20.0) -> ToolBudgetPlan:
    return ToolBudgetPlan(
        mode=mode,  # type: ignore[arg-type]
        source="test",
        enabled=True,
        base_limit=max(1, strict or 4),
        step_limit=4,
        work_limit_quarters=work,
        raw_limit=raw,
        effective_raw_limit=raw if mode == "adaptive" else max(1, strict),
        strict_limit=strict,
        replay_limit_quarter_bytes=10**9,
        drain_window_s=drain,
        timeout_s=900.0,
    )


def _live_tracker(attempt_dir: Path) -> LiveActivityTracker:
    return LiveActivityTracker(
        attempt_dir, run_id="r-budget", task_id="t-budget", attempt=1, agent_id="kimi-code", family="moonshot",
    )


def _session(tmp_path: Path, tracker: ToolBudgetTracker | None = None) -> ACPClientSession:
    return ACPClientSession(
        binary="fixture",
        work_dir=tmp_path,
        attempt_dir=tmp_path,
        env={},
        access=AccessMode.READ_ONLY,
        sandbox_mode=SANDBOX_NATIVE,
        disable_shell_tools=False,
        watchdog=ActivityWatchdog(30.0),
        tracker=_live_tracker(tmp_path),
        events_file=tmp_path / "events.ndjson",
        stderr_file=tmp_path / "stderr.log",
        append_logs=False,
        lease_lost=threading.Event(),
        budget_tracker=tracker,
    )


def _update(session_id: str, update_type: str, **fields: Any) -> dict[str, Any]:
    return {"params": {"sessionId": session_id, "update": {"sessionUpdate": update_type, **fields}}}


def _perm(session_id: str, req_id: str = "p1") -> dict[str, Any]:
    return {
        "id": req_id,
        "params": {
            "sessionId": session_id,
            "toolCall": {"toolCallId": "n1", "title": "Read", "kind": "read", "rawInput": {"file_path": "app.txt"}},
            "options": [
                {"kind": "reject_once", "name": "reject", "optionId": "no"},
                {"kind": "allow_once", "name": "allow", "optionId": "yes"},
            ],
        },
    }


def _prepare_peer(tmp_path: Path, **cfg: Any) -> Path:
    work = tmp_path / "work"
    work.mkdir()
    (work / "acp").write_text(_PEER, encoding="utf-8")
    (work / "case.json").write_text(json.dumps(cfg), encoding="utf-8")
    return work


def _turn_kwargs(tmp_path: Path, work: Path, tracker: ToolBudgetTracker | None, pool: ACPTransportPool | None) -> dict[str, Any]:
    attempt = tmp_path / "attempt"
    attempt.mkdir(exist_ok=True)
    return {
        "binary": sys.executable,
        "work_dir": work,
        "attempt_dir": attempt,
        "env": dict(os.environ),
        "prompt_text": "inspect",
        "access": AccessMode.READ_ONLY,
        "sandbox_mode": SANDBOX_NATIVE,
        "disable_shell_tools": True,
        "model": None,
        "effort": None,
        "resume_session_id": None,
        "watchdog": ActivityWatchdog(20.0),
        "tracker": _live_tracker(attempt),
        "events_file": attempt / "events.ndjson",
        "stderr_file": attempt / "stderr.log",
        "append_logs": False,
        "lease_lost": threading.Event(),
        "transport_pool": pool,
        "use_pool": pool is not None,
        "budget_tracker": tracker,
    }


def _wire_methods(work: Path) -> list[str]:
    path = work / "wire.jsonl"
    if not path.exists():
        return []
    return [json.loads(line)["method"] for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def test_acp_turn_result_budget_defaults_are_clean() -> None:
    result = ACPTurnResult()
    assert result.tool_budget_aborted is False
    assert result.tool_budget_reason is None
    assert result.tool_budget_detail == ""
    assert result.fallback_to_cli is False
    assert result.timed_out_reason == ""


def test_duplicate_tool_call_and_foreign_session_do_not_double_charge(tmp_path: Path) -> None:
    tracker = ToolBudgetTracker(_plan("strict", strict=10), role="implement")
    session = _session(tmp_path, tracker)
    session._session_id = "sid-1"
    session._handle_session_update(
        _update("sid-1", "tool_call", toolCallId="a", title="Shell", kind="execute"),
        track_turn=True,
    )
    session._handle_session_update(
        _update("sid-1", "tool_call", toolCallId="a", title="Shell", kind="execute"),
        track_turn=True,
    )
    session._handle_session_update(
        _update("other", "tool_call", toolCallId="b", title="Shell", kind="execute"),
        track_turn=True,
    )
    session._handle_session_update(
        _update("sid-1", "tool_call", toolCallId="c", title="Shell", kind="execute"),
        track_turn=False,
    )
    assert tracker.raw_calls == 1
    assert session._tool_use_count == 1


def test_permission_denied_while_draining_locks_abort(tmp_path: Path) -> None:
    tracker = ToolBudgetTracker(_plan("adaptive", raw=20, work=4, drain=20.0), role="implement")
    from oh_bros.adapters.base import NormalizedEvent

    tracker.observe_frame(
        [NormalizedEvent(kind="tool_start", tool_name="shell", call_id="s0")],
        adapter_kind="kimi-code",
        buffers_tool_start=False,
    )
    assert tracker.is_draining()
    session = _session(tmp_path, tracker)
    session._session_id = "sid-1"
    session._turn_active = True
    sent: list[dict[str, Any]] = []
    session._send_packet = lambda packet: sent.append(packet) or True  # type: ignore[method-assign]
    session._handle_permission_request(_perm("sid-1"), force_cancel=False)
    assert session._tool_budget_aborted is True
    assert session._tool_budget_reason == "tool_started_while_draining"
    assert session._tool_budget_detail.startswith("tool_call_budget_exceeded:")
    assert tracker.abort_reason == "tool_started_while_draining"
    assert sent and sent[0]["result"]["outcome"]["outcome"] == "selected"


def test_foreign_session_permission_during_draining_does_not_abort(tmp_path: Path) -> None:
    tracker = ToolBudgetTracker(_plan("adaptive", raw=20, work=4, drain=20.0), role="implement")
    from oh_bros.adapters.base import NormalizedEvent

    tracker.observe_frame(
        [NormalizedEvent(kind="tool_start", tool_name="shell", call_id="s0")],
        adapter_kind="kimi-code",
        buffers_tool_start=False,
    )
    assert tracker.is_draining()
    session = _session(tmp_path, tracker)
    session._session_id = "sid-1"
    session._turn_active = True
    sent: list[dict[str, Any]] = []
    session._send_packet = lambda packet: sent.append(packet) or True  # type: ignore[method-assign]
    session._handle_permission_request(_perm("foreign-sid"), force_cancel=False)
    assert session._tool_budget_aborted is False
    assert tracker.is_draining()
    assert tracker.abort_reason is None
    assert sent[0]["result"]["outcome"]["outcome"] == "cancelled"


def test_permission_denied_during_abort(tmp_path: Path) -> None:
    tracker = ToolBudgetTracker(_plan("strict", strict=1), role="worker")
    session = _session(tmp_path, tracker)
    session._session_id = "sid-1"
    session._turn_active = True
    session._tool_budget_aborted = True
    session._tool_budget_reason = "strict_raw_limit"
    sent: list[dict[str, Any]] = []
    session._send_packet = lambda packet: sent.append(packet) or True  # type: ignore[method-assign]
    session._handle_permission_request(_perm("sid-1"), force_cancel=False)
    assert sent[0]["result"]["outcome"]["optionId"] == "no"
    assert session._tool_budget_reason == "strict_raw_limit"


def test_wait_rpc_prefers_locked_budget_abort_over_queued_end_turn(tmp_path: Path) -> None:
    session = _session(tmp_path, ToolBudgetTracker(_plan("strict", strict=1), role="worker"))
    session._tool_budget_aborted = True
    session._msg_queue.put({"jsonrpc": "2.0", "id": 7, "result": {"stopReason": "end_turn"}})
    resp, status = session._wait_rpc_response(7, timeout_s=1.0, track_turn=True, poll_watchdog=True)
    assert resp is None and status == "tool_budget"


def test_wait_rpc_budget_abort_wins_over_watchdog_hit(tmp_path: Path) -> None:
    session = _session(tmp_path, ToolBudgetTracker(_plan("strict", strict=1), role="worker"))
    session._tool_budget_aborted = True
    session._tool_budget_reason = "strict_raw_limit"
    watchdog_calls: list[int] = []

    def _hit() -> tuple[bool, str]:
        watchdog_calls.append(1)
        return True, "timeout"

    session._watchdog.check = _hit  # type: ignore[method-assign]
    resp, status = session._wait_rpc_response(7, timeout_s=1.0, track_turn=True, poll_watchdog=True)
    assert resp is None and status == "tool_budget"
    assert session._tool_budget_reason == "strict_raw_limit"
    assert watchdog_calls == []


def test_wait_rpc_evaluates_budget_before_watchdog_hit(tmp_path: Path) -> None:
    tracker = ToolBudgetTracker(_plan("strict", strict=1), role="worker")
    from oh_bros.adapters.base import NormalizedEvent

    tracker.observe_frame([NormalizedEvent(kind="tool_start", tool_name="shell", call_id="s0")])
    session = _session(tmp_path, tracker)
    watchdog_calls: list[int] = []

    def _hit() -> tuple[bool, str]:
        watchdog_calls.append(1)
        return True, "timeout"

    session._watchdog.check = _hit  # type: ignore[method-assign]
    resp, status = session._wait_rpc_response(7, timeout_s=1.0, track_turn=True, poll_watchdog=True)
    assert resp is None and status == "tool_budget"
    assert session._tool_budget_aborted is True
    assert session._tool_budget_reason == "strict_raw_limit"
    assert watchdog_calls == []


def test_wrapup_fence_permission_request_aborts_without_any_prior_tool_call(tmp_path: Path) -> None:
    tracker = ToolBudgetTracker(
        _plan("strict", strict=1), role="explore", deny_all_tools=True
    )
    session = _session(tmp_path, tracker)
    session._session_id = "sid-1"
    session._turn_active = True
    sent: list[dict[str, Any]] = []
    session._send_packet = lambda packet: sent.append(packet) or True  # type: ignore[method-assign]
    session._handle_permission_request(_perm("sid-1"), force_cancel=False)
    assert tracker.raw_calls == 0
    assert tracker.abort_reason == "wrapup_tool_violation"
    assert session._tool_budget_aborted is True
    assert session._tool_budget_reason == "wrapup_tool_violation"
    assert session._tool_budget_detail.startswith("tool_call_budget_exceeded:")
    assert sent[0]["result"]["outcome"]["optionId"] == "no"


def test_strict_live_abort_cancel_close_and_pool_eviction(tmp_path: Path) -> None:
    close_default_acp_transport_pool()
    work = _prepare_peer(tmp_path, tools=2, wait_cancel=True, tool_name="Shell")
    tracker = ToolBudgetTracker(_plan("strict", strict=1), role="implement")
    pool = ACPTransportPool()
    try:
        result = run_acp_turn(**_turn_kwargs(tmp_path, work, tracker, pool))
        assert result.tool_budget_aborted is True
        assert result.timed_out_reason == ""
        assert result.fallback_to_cli is False
        assert result.tool_budget_reason == "strict_raw_limit"
        assert result.tool_budget_detail.startswith("tool_call_budget_exceeded:")
        methods = _wire_methods(work)
        assert methods[-2:] == ["session/cancel", "session/close"]
        assert pool.size() == 0
    finally:
        pool.close_all()
        close_default_acp_transport_pool()


def test_adaptive_live_abort_preserves_reason(tmp_path: Path) -> None:
    work = _prepare_peer(tmp_path, tools=2, wait_cancel=True, tool_name="Shell")
    tracker = ToolBudgetTracker(_plan("adaptive", raw=1, work=100, drain=20.0), role="explore")
    pool = ACPTransportPool()
    try:
        result = run_acp_turn(**_turn_kwargs(tmp_path, work, tracker, pool))
        assert result.tool_budget_aborted is True
        assert result.tool_budget_reason == "adaptive_raw_limit"
        assert result.timed_out_reason == ""
        assert result.fallback_to_cli is False
        assert pool.size() == 0
    finally:
        pool.close_all()


def test_cancel_grace_usage_is_preserved_without_clearing_budget_abort(tmp_path: Path) -> None:
    work = _prepare_peer(
        tmp_path,
        tools=2,
        wait_cancel=True,
        tool_name="Shell",
        cancel_usage={"inputTokens": 321, "outputTokens": 12, "costUsd": 0.07},
    )
    tracker = ToolBudgetTracker(_plan("strict", strict=1), role="implement")
    pool = ACPTransportPool()
    try:
        result = run_acp_turn(**_turn_kwargs(tmp_path, work, tracker, pool))
        assert result.tool_budget_aborted is True
        assert result.tool_budget_reason == "strict_raw_limit"
        assert (result.input_tokens, result.output_tokens) == (321, 12)
        assert result.cost_usd == pytest.approx(0.07)
    finally:
        pool.close_all()


def test_late_end_turn_after_cancel_cannot_clear_budget_abort(tmp_path: Path) -> None:
    work = _prepare_peer(tmp_path, tools=2, wait_cancel=True, late_end=True, tool_name="Shell")
    tracker = ToolBudgetTracker(_plan("strict", strict=1), role="implement")
    pool = ACPTransportPool()
    try:
        result = run_acp_turn(**_turn_kwargs(tmp_path, work, tracker, pool))
        assert result.tool_budget_aborted is True
        assert result.tool_budget_reason == "strict_raw_limit"
        assert result.stop_reason != "end_turn" or result.tool_budget_aborted
        assert result.timed_out_reason == ""
        assert result.fallback_to_cli is False
    finally:
        pool.close_all()


def test_warm_transport_rebind_starts_clean_with_fresh_tracker(tmp_path: Path) -> None:
    work = _prepare_peer(tmp_path, tools=1, tool_name="Shell")
    pool = ACPTransportPool()
    first = ToolBudgetTracker(_plan("strict", strict=10), role="implement")
    second = ToolBudgetTracker(_plan("strict", strict=10), role="implement")
    try:
        r1 = run_acp_turn(**_turn_kwargs(tmp_path, work, first, pool))
        assert r1.exit_code == 0 and not r1.tool_budget_aborted
        assert first.raw_calls == 1
        assert pool.size() == 1
        kwargs = _turn_kwargs(tmp_path, work, second, pool)
        kwargs["attempt_dir"] = tmp_path / "attempt2"
        kwargs["attempt_dir"].mkdir()
        kwargs["tracker"] = _live_tracker(kwargs["attempt_dir"])
        kwargs["events_file"] = kwargs["attempt_dir"] / "events.ndjson"
        kwargs["stderr_file"] = kwargs["attempt_dir"] / "stderr.log"
        r2 = run_acp_turn(**kwargs)
        assert r2.exit_code == 0 and r2.process_warm_hit is True
        assert second.raw_calls == 1
        assert first.raw_calls == 1
        assert not r2.tool_budget_aborted
    finally:
        pool.close_all()


def test_legacy_callers_and_fake_sessions_without_budget_tracker(tmp_path: Path, monkeypatch: Any) -> None:
    from oh_bros.execution import acp_bridge as acp

    work = _prepare_peer(tmp_path, tools=0)
    kwargs = _turn_kwargs(tmp_path, work, None, None)
    kwargs.pop("budget_tracker")
    kwargs["use_pool"] = False
    result = run_acp_turn(**kwargs)
    assert result.exit_code == 0
    assert result.tool_budget_aborted is False

    class _FakeSession:
        def __init__(
            self,
            *,
            binary: str,
            work_dir: Path,
            attempt_dir: Path,
            env: dict[str, str],
            access: AccessMode,
            sandbox_mode: str,
            disable_shell_tools: bool,
            watchdog: Any,
            tracker: Any,
            events_file: Path,
            stderr_file: Path,
            append_logs: bool,
            lease_lost: threading.Event,
            dispatched_state: dict[str, bool] | None = None,
            on_poll_tick: Any = None,
        ) -> None:
            self.binary = binary

        def run_turn(self, **_kwargs: Any) -> ACPTurnResult:
            return ACPTurnResult(exit_code=0, final_text="legacy-ok")

    monkeypatch.setattr(acp, "ACPClientSession", _FakeSession)
    fake = run_acp_turn(**_turn_kwargs(tmp_path, work, ToolBudgetTracker(_plan(), role="worker"), None))
    assert fake.exit_code == 0
    assert fake.final_text == "legacy-ok"


def test_rebind_attempt_resets_budget_flags(tmp_path: Path) -> None:
    session = _session(tmp_path, ToolBudgetTracker(_plan(), role="worker"))
    session._tool_budget_aborted = True
    session._tool_budget_reason = "strict_raw_limit"
    session._tool_budget_detail = "tool_call_budget_exceeded: stale"
    session._budget_cancelling = True
    fresh = ToolBudgetTracker(_plan("strict", strict=5), role="explore")
    session.rebind_attempt(
        attempt_dir=tmp_path / "next",
        watchdog=ActivityWatchdog(10.0),
        tracker=_live_tracker(tmp_path / "next"),
        events_file=tmp_path / "next" / "events.ndjson",
        stderr_file=tmp_path / "next" / "stderr.log",
        append_logs=False,
        lease_lost=threading.Event(),
        budget_tracker=fresh,
    )
    assert session._budget_tracker is fresh
    assert session._tool_budget_aborted is False
    assert session._tool_budget_reason is None
    assert session._tool_budget_detail == ""
    assert session._budget_cancelling is False
    session.close()


def test_thought_and_message_chunks_are_observed(tmp_path: Path) -> None:
    tracker = ToolBudgetTracker(_plan("adaptive", raw=20, work=16), role="implement")
    session = _session(tmp_path, tracker)
    session._session_id = "sid-1"
    session._handle_session_update(_update("sid-1", "agent_thought_chunk", content={"type": "text", "text": "hmm"}), track_turn=True)
    session._handle_session_update(_update("sid-1", "agent_message_chunk", content={"type": "text", "text": "hello"}), track_turn=True)
    assert tracker.visible_history_bytes >= len("hello".encode("utf-8"))
    session.close()
