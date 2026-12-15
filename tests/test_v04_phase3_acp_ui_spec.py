"""Executable Phase 3 contracts through the runner and dashboard's production entry points.

Wire reference: https://agentclientprotocol.com/protocol/v1/schema
Kimi's explicit PromptResponse.usage case follows docs/dev/v0.4-liveness-kimi-contracts.md.
"""

import json
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from oh_bros.adapters.base import NormalizedEvent
from oh_bros.contracts import AccessMode, AgentRecord, FailureKind, TaskBrief, TaskState
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED
from oh_bros.execution.watchdog import ActivityWatchdog
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.ui.live_state import LiveActivityTracker

MODEL = "kimi-code/k3.1-pro"
LARGE = "0123456789abcdef" * 4097
REPORT = "## Status\ndone\n\n## Summary\nstreamed report"
READ, WRITE = AccessMode.READ_ONLY, AccessMode.WRITE

# This program only uses stdlib, and only communicates with the client over stdio.
# Trace and heartbeat files are out-of-band test observations under tmp_path.
SERVER = r'''
import json, os, sys, threading, time, uuid
from pathlib import Path

root = Path(sys.argv[1])
cfg = json.loads((root / "case.json").read_text(encoding="utf-8"))
case = cfg["case"]
timer = threading.Timer(18 + 5 * len(cfg["requests"]), lambda: os._exit(81))
timer.daemon = True
timer.start()

def trace(**fields):
    with (root / "wire.jsonl").open("a", encoding="utf-8") as f:
        f.write(json.dumps(fields) + "\n")

def send(**fields):
    print(json.dumps({"jsonrpc": "2.0", **fields}), flush=True)

def recv():
    packet = json.loads(input())
    assert packet["jsonrpc"] == "2.0", packet
    trace(packet=packet)
    return packet

def update(update_type, **fields):
    send(method="session/update", params={"sessionId": sid, "update": {"sessionUpdate": update_type, **fields}})

def gated_update(label, update_type, **fields):
    # No further wire bytes until T1 advances for this particular update.
    last = time.monotonic()
    while time.monotonic() == last:  # Adjacent frames can share a clock tick on Windows.
        time.sleep(0.001)
    before = time.monotonic()
    update(update_type, **fields)
    deadline = before + 5
    while time.monotonic() < deadline:
        ticks = (root / "ticks").read_text(encoding="ascii").splitlines()
        expected = {"start": "tool_start", "end": "tool_end"}.get(label)
        for line in ticks:
            parts = line.split()
            if len(parts) == 3 and float(parts[0]) >= before and (not expected or parts[1] == expected):
                trace(stage=label, tick=parts[1:])
                return
        time.sleep(0.01)
    raise AssertionError("No T1 progress during " + label)

if "acp" not in sys.argv[2:]:
    assert case in ("init-error", "early-exit")
    print(json.dumps({"role": "assistant", "content": cfg["report"]}), flush=True)
    sys.exit(0)

options = []
for key, values in {"model": ["kimi-code/other", cfg["model"]], "thinking": ["low", "high"],
                    "mode": ["auto", "plan", "default"]}.items():
    options.append(dict(id=key, name=key, type="select", currentValue=values[0],
                        options=[dict(value=v, name=v) for v in values]))
while True:
    req = recv()
    method, p = req["method"], req["params"]
    if method != "session/cancel":
        assert req.get("id") is not None
    if method == "initialize":
        if case == "init-error":
            send(id=req["id"], error={"code": -32603, "message": "initialize failed"})
            break
        result = {"protocolVersion": 1, "agentCapabilities": {"sessionCapabilities": {"resume": {}, "close": {}}},
                  "authMethods": []}
    elif method in ("session/new", "session/resume"):
        if case == "early-exit":
            sys.exit(23)
        sid = p["sessionId"] if method == "session/resume" else uuid.uuid4().hex
        result = {"configOptions": options}
        if method == "session/new":
            result["sessionId"] = sid
        trace(sid=sid)
    elif method == "session/set_config_option":
        assert p["sessionId"] == sid
        option = next(o for o in options if o["id"] == p["configId"])
        assert p["value"] in [o["value"] for o in option["options"]]
        option["currentValue"] = p["value"]
        result = {"configOptions": options}
    elif method == "session/prompt":
        assert p["sessionId"] == sid
        prompt_id = req["id"]
        if case == "cancel":
            (root / "turn-active").touch()
            continue
        if case == "permission":
            for i, (name, kind, target) in enumerate(cfg["requests"]):
                prompt_dir = Path(cfg["attempt"]) / "prompt_in"
                target = {"@prompt": str(prompt_dir / "prompt.md"), "@prompt-dir": str(prompt_dir)}.get(target, target)
                args = ({"command": "echo ok"} if kind == "execute" else
                        {"pattern": "app", "path": target} if kind == "search" else {"file_path": target})
                tool = dict(toolCallId=str(i), title=name, kind=kind, rawInput=args)
                if target:
                    tool["locations"] = [{"path": str((Path.cwd() / target).resolve())}]
                choices = [dict(kind=k, name=k, optionId=f"{i}-{j}") for j, k in enumerate(
                    ("reject_once", "allow_once"))]
                started = time.monotonic()
                send(id=f"permission-{i}", method="session/request_permission",
                     params=dict(sessionId=sid, toolCall=tool, options=choices))
                reply = recv()
                elapsed = time.monotonic() - started
                assert reply["id"] == f"permission-{i}"
                trace(permission=i, elapsed=elapsed, outcome=reply["result"]["outcome"])
        else:
            gated_update("thought", "agent_thought_chunk", content={"type": "text", "text": "considering"})
            gated_update("start", "tool_call", toolCallId="r1", title="Read", kind="read", status="pending")
            gated_update("intermediate", "tool_call_update", toolCallId="r1", status="in_progress")
            status = "failed" if case == "explicit" else "completed"
            gated_update("end", "tool_call_update", toolCallId="r1", status=status)
            gated_update("occupancy", "usage_update", used=12000, size=1000000)
        for index, chunk in enumerate((cfg["report"][:-6], cfg["report"][-6:])):
            content = {"type": "text", "text": chunk}
            if case == "permission":
                update("agent_message_chunk", content=content)
            else:
                gated_update(f"message-{index}", "agent_message_chunk", content=content)
        trace(prompt_completed=time.perf_counter())
        result = {"stopReason": "end_turn"}
        if case == "explicit":
            result["usage"] = {"inputTokens": 120, "outputTokens": 45}
    elif method == "session/cancel":
        assert case == "cancel" and "id" not in req and p["sessionId"] == sid
        send(id=prompt_id, result={"stopReason": "cancelled"})
        continue
    elif method == "session/close":
        assert p["sessionId"] == sid
        trace(closed=time.monotonic())
        send(id=req["id"], result={})
        if case == "cancel":
            time.sleep(30)  # Force the final process-tree cleanup after the cooperative reply.
        break
    else:
        raise AssertionError(method)
    send(id=req["id"], result=result)
'''


def _rows(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()] if path.exists() else []


def _task(tmp_path, brief):
    project = tmp_path / "project"
    project.mkdir()
    (project / "app.txt").write_text("app", encoding="utf-8")
    (project / ".oh-bros.yaml").write_text("version: 1\nhydration:\n  mode: none\n", encoding="utf-8")
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    agent = AgentRecord(agent_id="kimi-code", display_name="Kimi", family="moonshot", vendor="moonshot",
                        selected_binary=sys.executable, capabilities=["code_read", "code_write", "resume", "shell"])
    ledger.save_agent_record(agent)
    row, _ = ledger.prepare_task(run_id="p3", request_id="case", project_root=str(project), brief=brief,
                                 agent_id=agent.agent_id, family=agent.family, model=MODEL, effort="high")
    return paths, ledger, row["task_id"]


def _turn(tmp_path, monkeypatch, case, *, access=READ, resume=None, mode=SANDBOX_NATIVE, disabled=False, requests=()):
    # Lazy imports keep the independent UI cases and pytest collection runnable on the RED baseline.
    from oh_bros.execution import acp_bridge
    from oh_bros.adapters import kimi_code
    from oh_bros import runner
    from oh_bros.execution import process_tree

    brief = TaskBrief(goal=LARGE if case in ("occupancy", "explicit") else "Inspect app.txt", access=access,
                      write_scope=["app.txt"] if access == WRITE else [], timeout_s=25 + 5 * len(requests),
                      session_mode="resume" if resume else "fresh", resume_session_id=resume)
    paths, ledger, tid = _task(tmp_path, brief)
    if resume:
        # A read-only resume needs an existing binding on this task.
        with ledger._tx(immediate=True) as db:
            db.execute("UPDATE tasks SET session_id = ? WHERE task_id = ?", (resume, tid))
    attempt = paths.runs_dir / "p3" / "tasks" / tid / "a1"
    prompt_in = attempt / "prompt_in"
    prompt_in.mkdir(parents=True)
    (prompt_in / "prompt.md").write_text("prompt", encoding="utf-8")
    cfg = dict(case=case, attempt=str(attempt), requests=requests, model=MODEL, report=REPORT)
    (tmp_path / "case.json").write_text(json.dumps(cfg), encoding="utf-8")
    script = tmp_path / "peer.py"
    script.write_text(SERVER, encoding="utf-8")
    ticks = tmp_path / "ticks"
    ticks.touch()
    launches, events, terminations = [], [], []
    real_spawn = process_tree.spawn_managed_process

    def spawn(argv, **kwargs):
        assert isinstance(argv, (tuple, list)) and Path(argv[0]) == Path(sys.executable), argv
        launches.append(list(argv[1:]))
        return real_spawn([sys.executable, "-u", str(script), str(tmp_path), *argv[1:]], **kwargs)

    for module in (process_tree, runner, acp_bridge, kimi_code):
        if getattr(module, "spawn_managed_process", None) is real_spawn:
            monkeypatch.setattr(module, "spawn_managed_process", spawn)
    monkeypatch.setattr(runner, "_native_dsh_file_only", lambda *args: disabled)
    if mode == SANDBOX_WORKTREE_UNCONFINED:
        (paths.config_dir / "machine.yaml").write_text(
            "sandbox:\n  per_agent:\n    kimi-code: worktree_unconfined\n", encoding="utf-8")

    mark, record = ActivityWatchdog.mark_event, LiveActivityTracker.record_event

    def mark_event(wd, *, event_type="other", call_id=None):
        previous = wd.last_event_at
        mark(wd, event_type=event_type, call_id=call_id)
        if wd.last_event_at > previous:
            with ticks.open("a", encoding="ascii") as f:
                f.write(f"{wd.last_event_at} {event_type} {call_id or '-'}\n")

    def record_event(tracker, ev, **kwargs):
        events.append((time.perf_counter(), ev))
        return record(tracker, ev, **kwargs)

    monkeypatch.setattr(ActivityWatchdog, "mark_event", mark_event)
    monkeypatch.setattr(LiveActivityTracker, "record_event", record_event)
    if case == "cancel":
        check = ActivityWatchdog.check
        terminate = process_tree.ManagedProcess.terminate_tree

        def check_deadline(wd):
            if (tmp_path / "turn-active").exists():
                wd.started_at = time.monotonic() - wd.total_timeout_s - 1
            return check(wd)

        def terminate_tree(mp, *args, **kwargs):
            terminations.append(time.monotonic())
            return terminate(mp, *args, **kwargs)

        monkeypatch.setattr(ActivityWatchdog, "check", check_deadline)
        monkeypatch.setattr(process_tree.ManagedProcess, "terminate_tree", terminate_tree)
    result = runner.execute_task(tid, paths=paths)
    log = _rows(tmp_path / "wire.jsonl")
    packets = [row["packet"] for row in log if "packet" in row and "method" in row["packet"]]
    return SimpleNamespace(result=result, obs=result.observed, launches=launches, events=events, log=log,
                           packets=packets, methods=[p["method"] for p in packets], attempt=attempt, kills=terminations)


def _metadata(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from _metadata(child)
    elif isinstance(value, list):
        for child in value:
            yield from _metadata(child)


@pytest.mark.parametrize(("case", "resume", "counts"), [
    ("occupancy", None, (None, None)), ("explicit", "existing-sid", (120, 45)),
])
def test_ac_p3_1_streamed_turn(tmp_path, monkeypatch, case, resume, counts):
    turn = _turn(tmp_path, monkeypatch, case, resume=resume)
    assert turn.result.state == TaskState.SUCCEEDED, turn.obs.failure_detail
    assert len(turn.launches) == 1 and "acp" in turn.launches[0]
    assert all(LARGE not in arg for arg in turn.launches[0])
    opening = "session/resume" if resume else "session/new"
    assert turn.methods == ["initialize", opening, *(["session/set_config_option"] * 3),
                            "session/prompt", "session/close"]
    init, opened, *config, prompt, close = [p["params"] for p in turn.packets]
    assert init["protocolVersion"] == 1 and init["clientCapabilities"] == {}
    assert Path(opened["cwd"]) == Path(turn.obs.cwd)
    sid = next(r["sid"] for r in turn.log if "sid" in r)
    if resume:
        assert opened["sessionId"] == sid == resume
    else:
        assert opened["mcpServers"] == []
    assert all(p["sessionId"] == sid for p in [*config, prompt, close])
    settings = {p["configId"]: p["value"] for p in config}
    assert settings == {"model": MODEL, "thinking": "high", "mode": "default"}
    expected = (turn.attempt / "prompt.md").read_text(encoding="utf-8")
    assert LARGE in expected and prompt["prompt"] == [{"type": "text", "text": expected}]
    assert sid == turn.obs.session_id and any("closed" in r for r in turn.log)
    ticks = {r["stage"]: r["tick"] for r in turn.log if "stage" in r}
    assert set(ticks) == {"thought", "start", "intermediate", "end", "occupancy", "message-0", "message-1"}
    assert ticks["start"] == ["tool_start", "r1"] and ticks["end"] == ["tool_end", "r1"]
    assert ticks["intermediate"][0] != "tool_end"
    completed = next(r["prompt_completed"] for r in turn.log if "prompt_completed" in r)
    live = [ev for when, ev in turn.events if when <= completed and isinstance(ev, NormalizedEvent)]
    assert any(ev.kind == "thinking_delta" and ev.text == "considering" for ev in live)
    assert [(ev.kind, ev.call_id) for ev in live if ev.kind in ("tool_start", "tool_end")] == [
        ("tool_start", "r1"), ("tool_end", "r1")]
    assert next(ev.tool_name for ev in live if ev.kind == "tool_start") == "Read"
    assert Path(turn.obs.report_artifact_ref).read_text(encoding="utf-8").strip() == REPORT
    assert (turn.obs.input_tokens, turn.obs.output_tokens) == counts
    metadata = [turn.obs.model_dump(), *[vars(ev) for _, ev in turn.events],
                *_rows(turn.attempt / "events.ndjson")]
    assert any(d.get("context_used") == 12000 and d.get("context_size") == 1000000 for d in _metadata(metadata))


@pytest.mark.parametrize(("access", "mode", "disabled"), [
    (READ, SANDBOX_NATIVE, False), (WRITE, SANDBOX_NATIVE, False),
    (WRITE, SANDBOX_WORKTREE_UNCONFINED, False), (WRITE, SANDBOX_WORKTREE_UNCONFINED, True),
])
def test_ac_p3_2_permissions(tmp_path, monkeypatch, access, mode, disabled):
    write = access == WRITE
    shell = write and mode == SANDBOX_WORKTREE_UNCONFINED and not disabled
    cases = [("Read", "read", "app.txt", True), ("Glob", "search", ".", True), ("Grep", "search", ".", True)]
    if not write:
        cases += [("Read", "read", "@prompt", True), ("Glob", "search", "@prompt-dir", True),
                  ("Grep", "search", "@prompt-dir", True)]
    cases += [("Write", "edit", "app.txt", write), ("Edit", "edit", "app.txt", write),
              ("Bash", "execute", "", shell), ("Shell", "execute", "", shell),
              ("Read", "read", "../outside.txt", False), ("Write", "edit", "../outside.txt", False),
              ("Glob", "search", "..", False), ("Grep", "search", "..", False),
              ("mcp__untrusted__read", "read", "app.txt", False)]
    turn = _turn(tmp_path, monkeypatch, "permission", access=access, mode=mode, disabled=disabled,
                 requests=[(name, kind, path) for name, kind, path, _ in cases])
    assert turn.result.state == TaskState.SUCCEEDED, turn.obs.failure_detail
    answers = [r for r in turn.log if "permission" in r]
    assert [r["permission"] for r in answers] == list(range(len(cases)))
    for i, (row, case) in enumerate(zip(answers, cases, strict=True)):
        assert row["elapsed"] < 5, case
        outcome = row["outcome"]
        if not case[-1] and outcome["outcome"] == "cancelled":
            continue
        assert outcome["outcome"] == "selected" and outcome["optionId"] == f"{i}-{int(case[-1])}", case


def test_ac_p3_2_cancel_before_close_and_kill(tmp_path, monkeypatch):
    turn = _turn(tmp_path, monkeypatch, "cancel")
    assert turn.obs.failure_kind == FailureKind.TIMEOUT, turn.obs.failure_detail
    assert turn.methods[-3:] == ["session/prompt", "session/cancel", "session/close"]
    sid = next(r["sid"] for r in turn.log if "sid" in r)
    assert turn.obs.session_id == sid
    assert all(p["params"]["sessionId"] == sid for p in turn.packets[-3:])
    assert next(r["closed"] for r in turn.log if "closed" in r) <= min(turn.kills)


@pytest.mark.parametrize("case", ["init-error", "early-exit"])
def test_ac_p3_2_runner_cli_fallback(tmp_path, monkeypatch, case, caplog):
    caplog.set_level("INFO")
    turn = _turn(tmp_path, monkeypatch, case)
    assert turn.methods == (["initialize"] if case == "init-error" else ["initialize", "session/new"])
    acp, cli = turn.launches
    assert "acp" in acp and "-p" in cli and cli[cli.index("--output-format") + 1] == "stream-json"
    assert turn.result.state == TaskState.SUCCEEDED and turn.result.claimed.summary == "streamed report"
    logs = [caplog.text, turn.obs.model_dump_json()]
    for name in ("events.ndjson", "live_events.jsonl", "stderr.log"):
        if (path := turn.attempt / name).exists():
            logs.append(path.read_text(encoding="utf-8"))
    assert any("acp_fallback_to_cli" in log for log in logs)


@pytest.fixture
def ui_task(tmp_path, monkeypatch):
    from oh_bros.ui import service

    monkeypatch.setattr(service.DiscoveryEngine, "discover", lambda *args, **kwargs: [])
    return (service, *_task(tmp_path, TaskBrief(goal="Inspect")))


def test_ac_p3_3_active_worker_liveness(ui_task):
    service, paths, ledger, tid = ui_task
    with ledger._tx() as db:
        db.execute("UPDATE tasks SET state='running', attempt=1 WHERE task_id=?", (tid,))
    attempt = paths.runs_dir / "p3" / "tasks" / tid / "a1"
    attempt.mkdir(parents=True)
    live = dict(phase="model_wait", state="quiet", silent_s=43.5, tcp_established=True, cpu_active=False, verdict=None)
    (attempt / "live_state.json").write_text(json.dumps({"phase": "running", "liveness": live}), encoding="utf-8")
    workers = service.build_snapshot("p3", paths=paths)["active_workers"]
    assert next(w for w in workers if w["task_id"] == tid)["live_state"]["liveness"] == live


def test_ac_p3_3_task_detail_observed_diagnostics(ui_task):
    service, paths, ledger, tid = ui_task
    diagnostics = dict(verdict="dead_tool_hang", attribution="agent_tool", silent_s=121.5, tcp_established=False)
    with ledger._tx() as db:
        db.execute("UPDATE tasks SET state='interrupted', result_json=? WHERE task_id=?",
                   (json.dumps({"observed": {"liveness_diagnostics": diagnostics}}), tid))
    assert service.task_detail("p3", tid, paths=paths)["liveness_diagnostics"] == diagnostics
