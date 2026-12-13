"""Regression tests for Track-B Phase 1 Codex blind-review findings (Findings 1–9)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from functools import wraps
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from oh_bros import bench, runner
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    AgentRecord,
    ClaimedReport,
    DecisionKind,
    FailureKind,
    HealthLevel,
    ModelOption,
    ModelTier,
    ObservedReport,
    TaskBrief,
    TaskExecutionResult,
    TaskState,
    VerificationCheckResult,
)
from oh_bros.execution.acp_bridge import (
    _MaxNestingExceeded,
    _collect_context_paths,
    _collect_target_paths,
    _merge_tool_call_record,
    evaluate_acp_permission,
)
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality import selfcheck_portal as portal_mod
from oh_bros.quality.selfcheck_portal import (
    SELFCHECK_REQUEST_NAME,
    SELFCHECK_RESULT_NAME,
    SELFCHECK_STATE_NAME,
    SelfCheckPortal,
)
from oh_bros.quality.verifier import VerificationSummary
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger
from oh_bros.workspace.context_pack import ContextPack
from oh_bros.workspace.project_contract import ProjectContract


def _put(root: Path, rel: str, text: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _read_json(path: Path) -> dict[str, Any]:
    return dict(json.loads(path.read_text(encoding="utf-8")))


@pytest.fixture(autouse=True)
def _isolated(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    for key in (
        "HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "XDG_CACHE_HOME",
        "TMP", "TEMP", "TMPDIR", "UV_CACHE_DIR",
    ):
        monkeypatch.setenv(key, str(tmp_path))
    for key in (
        "OH_BROS_DEPTH", "OH_BROS_SUBAGENT", "PLUGIN_DATA", "OH_BROS_HOST_MODEL",
        "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_CONFIG_COUNT",
    ):
        monkeypatch.delenv(key, raising=False)
    for key, sub in (
        ("DATA_DIR", "data"),
        ("CONFIG_DIR", "config"),
        ("CACHE_DIR", "cache"),
        ("WORKTREE_ROOT", "trees"),
    ):
        monkeypatch.setenv("OH_BROS_" + key, str(tmp_path / sub))
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    monkeypatch.setenv("UV_OFFLINE", "1")
    monkeypatch.setenv("PIP_NO_INDEX", "1")
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))


def _criterion(cid: str, cmd: str = "echo ok", mode: str = "must_pass") -> AcceptanceCriterion:
    return AcceptanceCriterion(id=cid, text=cid, check=cmd, mode=mode)  # type: ignore[arg-type]


@pytest.fixture
def lab(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    from oh_bros import mcp_server

    repo = tmp_path / "repo"
    head = bench._init_git_repo(
        repo,
        {
            ".oh-bros.yaml": "hydration:\n  mode: none\n",
            "core.py": "answer = 17\n",
            "tests/check.py": (
                "from pathlib import Path\n"
                "text = Path('core.py').read_text(encoding='utf-8')\n"
                "assert '42' in text, text\n"
                "print('OK')\n"
            ),
        },
    )
    paths = resolve_paths()
    ensure_dirs(paths)
    db = Ledger(paths.db_path)
    agent = bench._seed_agent(db, "codex")
    agent.capabilities.append("resume")
    db.save_agent_record(agent)
    monkeypatch.setattr(mcp_server.DiscoveryEngine, "discover", lambda *a, **kw: [agent])
    return SimpleNamespace(repo=repo, head=head, paths=paths, db=db, server=mcp_server)


def _prepare_task(lab: SimpleNamespace, name: str, agent: str = "codex", **fields: Any) -> str:
    row, _ = lab.db.prepare_task(
        run_id="p1fix",
        request_id=name,
        project_root=str(lab.repo),
        brief=TaskBrief(goal=name, **fields),
        agent_id=agent,
        family=agent,
        model="flagship-model",
        effort="high",
        provider_channel=f"{agent}:default",
    )
    return str(row["task_id"])


@pytest.fixture
def stub_worker(lab: SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    adapter = runner.get_adapter("codex", paths=lab.paths)
    turns: list[tuple[str, str, Path]] = []
    scripts: dict[str, str] = {}
    report = "## Status\ndone\n## Summary\nstub done\n## Findings\n- none\n## Open Questions\n- none"

    def invocation(*, brief: TaskBrief, cwd: Path, attempt_dir: Path, prompt_text: str, **kw: Any) -> Any:
        turns.append((brief.goal, prompt_text, attempt_dir))
        script = (
            "from pathlib import Path\nimport json, sys, time\n"
            f"attempt = Path({str(attempt_dir)!r})\n"
            "print('{\"type\":\"thread.started\",\"thread_id\":\"fix-session\"}', flush=True)\n"
            + scripts.get(brief.goal, "")
            + f"\n(attempt / 'fixture-report').write_text({report!r}, encoding='utf-8')\n"
        )
        return SimpleNamespace(
            argv=[sys.executable, "-I", "-c", script],
            env=os.environ.copy(),
            cwd=cwd,
            stdin_bytes=b"",
            last_message_file=attempt_dir / "fixture-report",
        )

    monkeypatch.setattr(type(adapter), "build_invocation", lambda self, **kw: invocation(**kw))
    return SimpleNamespace(turns=turns, scripts=scripts)


# ── Finding 1: SelfCheckPortal concurrency, non-overlap, monotonic publish, tampered_files ──


def test_f1_portal_non_blocking_loser_serialized_exec_monotonic_publish_and_tampered_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    attempt, work = tmp_path / "attempt", tmp_path / "repo"
    attempt.mkdir()
    work.mkdir()
    portal = SelfCheckPortal(attempt_dir=attempt, max_requests=4)
    request = attempt / SELFCHECK_REQUEST_NAME
    output = attempt / SELFCHECK_RESULT_NAME
    args: dict[str, Any] = dict(
        work_dir=work,
        project_root=work,
        checks=[_criterion("unit")],
        contract=ProjectContract(),
        freeze_dir=None,
        baseline_map={},
        extra_env={},
    )

    entered_first = threading.Event()
    release_first = threading.Event()
    active_lock = threading.Lock()
    active_count = 0
    max_concurrent = 0
    call_idx = 0

    def fake_verify(**kw: Any) -> VerificationSummary:
        nonlocal active_count, max_concurrent, call_idx
        with active_lock:
            call_idx += 1
            idx = call_idx
            active_count += 1
            max_concurrent = max(max_concurrent, active_count)
        try:
            if idx == 1:
                entered_first.set()
                assert release_first.wait(timeout=5.0)
            return VerificationSummary(
                all_passed=(idx != 2),
                test_tampering_detected=(idx == 2),
                tampered_files=["tests/test_a.py"] if idx == 2 else [],
                newly_failed_cases=[],
                checks=[VerificationCheckResult(id="unit", cmd="echo ok", exit_code=0, passed=(idx != 2))],
            )
        finally:
            with active_lock:
                active_count -= 1

    monkeypatch.setattr(portal_mod, "verify_with_frozen_overlay", fake_verify)

    # 1. Start request 1; verify concurrent poller on the SAME request returns None immediately without blocking.
    request.touch()
    with ThreadPoolExecutor(max_workers=3) as ex:
        fut1 = ex.submit(portal.poll_and_run, **args)
        assert entered_first.wait(timeout=5.0)
        t0 = time.monotonic()
        loser = portal.poll_and_run(**args)
        assert loser is None
        assert (time.monotonic() - t0) < 0.5

        # 2. Enqueue request 2 while request 1 is still inside verify_with_frozen_overlay:
        #    req 2 must wait on _exec_lock (zero overlap) and finish AFTER req 1 with seq=2 on disk.
        request.touch()
        fut2 = ex.submit(portal.poll_and_run, **args)
        # Give thread 2 time to consume SELFCHECK_REQUEST and block on _exec_lock.
        deadline = time.monotonic() + 3.0
        while request.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert not request.exists()
        assert max_concurrent == 1

        release_first.set()
        res1 = fut1.result(timeout=5.0)
        res2 = fut2.result(timeout=5.0)

    assert max_concurrent == 1
    assert res1 is not None and res1["seq"] == 1 and res1["tampered_files"] == []
    assert res2 is not None and res2["seq"] == 2
    assert res2["test_tampering_detected"] is True
    assert res2["tampered_files"] == ["tests/test_a.py"]
    disk = _read_json(output)
    assert disk["seq"] == 2 and disk["tampered_files"] == ["tests/test_a.py"]

    # 3. Monotonic guard: an out-of-order stale seq=1 publish can NEVER overwrite seq=2 on disk.
    with portal._exec_lock:
        portal._publish_monotonic(output, {**res1, "seq": 1})
    assert _read_json(output)["seq"] == 2


# ── Finding 2: Persist seq across process restarts ──


def test_f2_portal_persists_seq_across_restart_and_result_fallback(tmp_path: Path) -> None:
    attempt, work = tmp_path / "attempt", tmp_path / "repo"
    attempt.mkdir()
    work.mkdir()
    request = attempt / SELFCHECK_REQUEST_NAME
    state_file = attempt / SELFCHECK_STATE_NAME
    result_file = attempt / SELFCHECK_RESULT_NAME
    args: dict[str, Any] = dict(
        work_dir=work,
        project_root=work,
        checks=[_criterion("ok", f'"{sys.executable}" -c "print(1)"')],
        contract=ProjectContract(),
        freeze_dir=None,
        baseline_map={},
        extra_env={},
    )

    p1 = SelfCheckPortal(attempt_dir=attempt, max_requests=2)
    request.touch()
    r1 = p1.poll_and_run(**args)
    assert r1 is not None and r1["seq"] == 1
    assert _read_json(state_file) == {"seq": 1}

    # Reconstruct portal (simulating process restart) and run request 2 -> must allocate seq=2.
    p2 = SelfCheckPortal(attempt_dir=attempt, max_requests=2)
    request.touch()
    r2 = p2.poll_and_run(**args)
    assert r2 is not None and r2["seq"] == 2 and not r2.get("capped")
    assert _read_json(state_file) == {"seq": 2}

    # Reconstruct again -> max_requests=2 cap must still hold (seq=3 is capped!).
    p3 = SelfCheckPortal(attempt_dir=attempt, max_requests=2)
    request.touch()
    r3 = p3.poll_and_run(**args)
    assert r3 is not None and r3["seq"] == 3 and r3.get("capped") is True
    assert r3.get("error") == "selfcheck_request_limit_exceeded"
    assert _read_json(state_file) == {"seq": 3}

    # Fallback when .selfcheck_state.json is absent: initialize from selfcheck_result.json seq=3.
    state_file.unlink()
    assert _read_json(result_file)["seq"] == 3
    p4 = SelfCheckPortal(attempt_dir=attempt, max_requests=4)
    request.touch()
    r4 = p4.poll_and_run(**args)
    assert r4 is not None and r4["seq"] == 4 and not r4.get("capped")
    assert _read_json(state_file) == {"seq": 4}


# ── Finding 3: ACP union ALL target + context paths across structured + streamed sources ──


def test_f3_acp_unions_all_target_and_context_paths_across_sources(tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    _put(work, "app.txt", "ok\n")
    _put(tmp_path, "outside.txt", "secret\n")

    # 1. Non-empty `locations` MUST NOT mask an escaping path in `_streamed_content_text`.
    tc_stream_target = {
        "name": "Read",
        "kind": "read",
        "locations": [{"path": str(work / "app.txt")}],
        "_streamed_content_text": '{"file_path": "../outside.txt"}',
    }
    assert "../outside.txt" in _collect_target_paths(tc_stream_target)
    assert not evaluate_acp_permission(
        tc_stream_target,
        access=AccessMode.WRITE,
        work_dir=work,
        attempt_dir=tmp_path / "attempt",
        sandbox_mode=SANDBOX_NATIVE,
        disable_shell_tools=True,
    )

    # 2. Non-empty `rawInput` MUST NOT mask an escaping path in raw JSON `content`.
    tc_content_target = {
        "name": "WriteFile",
        "kind": "edit",
        "rawInput": {"file_path": "app.txt"},
        "content": {"type": "text", "text": '{"path": "../outside.txt"}'},
    }
    assert "../outside.txt" in _collect_target_paths(tc_content_target)
    assert not evaluate_acp_permission(
        tc_content_target,
        access=AccessMode.WRITE,
        work_dir=work,
        attempt_dir=tmp_path / "attempt",
        sandbox_mode=SANDBOX_NATIVE,
        disable_shell_tools=True,
    )

    # 3. Non-empty `rawInput.cwd` MUST NOT early-return and skip escaping `cwd` in streamed/content JSON.
    tc_stream_cwd = {
        "name": "Bash",
        "kind": "execute",
        "rawInput": {"command": "echo hi", "cwd": "."},
        "_streamed_content_text": '{"cwd": "../outside_dir"}',
    }
    ctx_paths = _collect_context_paths(tc_stream_cwd)
    assert "." in ctx_paths and "../outside_dir" in ctx_paths
    assert not evaluate_acp_permission(
        tc_stream_cwd,
        access=AccessMode.WRITE,
        work_dir=work,
        attempt_dir=tmp_path / "attempt",
        sandbox_mode=SANDBOX_WORKTREE_UNCONFINED,
        disable_shell_tools=False,
    )

    # 4. `_merge_tool_call_record` MUST preserve streamed target & context paths even when locations/rawInput exist.
    u1 = {
        "toolCallId": "c1",
        "name": "Edit",
        "kind": "edit",
        "locations": [{"path": "app.txt"}],
        "content": '{"file_path": "../out',
    }
    u2 = {
        "toolCallId": "c1",
        "rawInput": {"file_path": "app.txt", "cwd": "."},
        "content": 'side.txt", "cwd": "../outside_dir"}',
    }
    merged = _merge_tool_call_record(u1, u2)
    assert "../outside.txt" in merged.get("_historical_target_paths", [])
    assert "../outside_dir" in merged.get("_historical_context_paths", [])
    benign_perm_req = {"toolCallId": "c1", "name": "Edit", "kind": "edit", "rawInput": {"file_path": "app.txt"}}
    assert not evaluate_acp_permission(
        benign_perm_req,
        access=AccessMode.WRITE,
        work_dir=work,
        attempt_dir=tmp_path / "attempt",
        sandbox_mode=SANDBOX_NATIVE,
        disable_shell_tools=True,
        cached_tool_call=merged,
    )


# ── Finding 4: Native ACP write worker SelfCheckPortal handshake allowlist & symlink rejection ──


def test_f4_acp_write_selfcheck_handshake_strict_permissions_and_symlinks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.execution import acp_bridge

    work = tmp_path / "work"
    attempt = tmp_path / "attempt"
    work.mkdir()
    attempt.mkdir()
    req_file = attempt / SELFCHECK_REQUEST_NAME
    res_file = attempt / SELFCHECK_RESULT_NAME
    other_file = attempt / "prompt.md"
    state_file = attempt / SELFCHECK_STATE_NAME
    res_file.write_text('{"seq": 1, "all_passed": true}\n', encoding="utf-8")
    other_file.write_text("prompt\n", encoding="utf-8")
    state_file.write_text('{"seq": 1}\n', encoding="utf-8")

    def eval_perm(tc: dict[str, Any], *, access: AccessMode = AccessMode.WRITE, att: Path | None = attempt) -> bool:
        return evaluate_acp_permission(
            tc,
            access=access,
            work_dir=work,
            attempt_dir=att,
            sandbox_mode=SANDBOX_NATIVE,
            disable_shell_tools=True,
        )

    # SELFCHECK_REQUEST: read + write/edit/create allowed in WRITE mode; destructive/dir ops rejected.
    assert eval_perm({"name": "WriteFile", "kind": "edit", "rawInput": {"file_path": str(req_file)}}) is True
    assert eval_perm({"name": "Edit", "kind": "edit", "rawInput": {"path": str(req_file)}}) is True
    assert eval_perm({"name": "Create", "kind": "edit", "rawInput": {"path": str(req_file)}}) is True
    assert eval_perm({"name": "Read", "kind": "read", "rawInput": {"file_path": str(req_file)}}) is True
    assert eval_perm({"name": "Delete", "kind": "delete", "rawInput": {"file_path": str(req_file)}}) is False
    assert eval_perm({"name": "Move", "kind": "move", "rawInput": {"source": "a.py", "destination": str(req_file)}}) is False
    assert eval_perm({"name": "Mkdir", "kind": "edit", "rawInput": {"path": str(req_file)}}) is False

    # selfcheck_result.json: READ ONLY; reject write/edit/delete/move so worker cannot forge host output!
    assert eval_perm({"name": "Read", "kind": "read", "rawInput": {"file_path": str(res_file)}}) is True
    assert eval_perm({"name": "WriteFile", "kind": "edit", "rawInput": {"file_path": str(res_file)}}) is False
    assert eval_perm({"name": "Edit", "kind": "edit", "rawInput": {"file_path": str(res_file)}}) is False
    assert eval_perm({"name": "Delete", "kind": "delete", "rawInput": {"file_path": str(res_file)}}) is False
    assert eval_perm({"name": "Move", "kind": "move", "rawInput": {"source": "a.py", "destination": str(res_file)}}) is False

    # Other files in attempt_dir, attempt_dir itself, cwd=attempt_dir, and READ_ONLY mode are ALL rejected!
    assert eval_perm({"name": "Read", "kind": "read", "rawInput": {"file_path": str(other_file)}}) is False
    assert eval_perm({"name": "Read", "kind": "read", "rawInput": {"file_path": str(state_file)}}) is False
    assert eval_perm({"name": "WriteFile", "kind": "edit", "rawInput": {"file_path": str(state_file)}}) is False
    assert eval_perm({"name": "Glob", "kind": "search", "rawInput": {"path": str(attempt)}}) is False
    assert eval_perm({
        "name": "WriteFile",
        "kind": "edit",
        "rawInput": {"file_path": str(req_file), "cwd": str(attempt)},
    }) is False
    assert eval_perm(
        {"name": "Read", "kind": "read", "rawInput": {"file_path": str(res_file)}},
        access=AccessMode.READ_ONLY,
    ) is False

    # Junction/symlink on attempt_dir OR inside work_dir MUST be rejected!
    linked_attempt = tmp_path / "attempt_link"
    linked_in_work = work / "link_to_attempt"
    if os.name == "nt":
        import _winapi

        _winapi.CreateJunction(str(attempt), str(linked_attempt))
        _winapi.CreateJunction(str(attempt), str(linked_in_work))
    else:
        linked_attempt.symlink_to(attempt, target_is_directory=True)
        linked_in_work.symlink_to(attempt, target_is_directory=True)

    assert eval_perm(
        {"name": "WriteFile", "kind": "edit", "rawInput": {"file_path": str(linked_attempt / SELFCHECK_REQUEST_NAME)}},
        att=linked_attempt,
    ) is False
    assert eval_perm(
        {"name": "Read", "kind": "read", "rawInput": {"file_path": str(linked_attempt / SELFCHECK_RESULT_NAME)}},
        att=linked_attempt,
    ) is False
    assert eval_perm(
        {"name": "Read", "kind": "read", "rawInput": {"file_path": str(linked_in_work / SELFCHECK_RESULT_NAME)}},
        att=attempt,
    ) is False

    # Symlink/reparse on handshake file itself MUST be rejected.
    orig_reparse = acp_bridge.is_reparse_or_symlink
    monkeypatch.setattr(
        acp_bridge,
        "is_reparse_or_symlink",
        lambda p: True if Path(p).name in (SELFCHECK_REQUEST_NAME, SELFCHECK_RESULT_NAME) else orig_reparse(p),
    )
    assert eval_perm({"name": "WriteFile", "kind": "edit", "rawInput": {"file_path": str(req_file)}}) is False
    assert eval_perm({"name": "Read", "kind": "read", "rawInput": {"file_path": str(res_file)}}) is False


# ── Finding 5: Non-blocking SelfCheckPortal vs lease_lost & watchdog (CLI + ACP) ──


@pytest.mark.parametrize("transport", ["cli", "acp"])
@pytest.mark.parametrize("abort_mode", ["lease_lost", "watchdog"])
def test_f5_runner_non_blocking_selfcheck_keeps_aborts_fast(
    lab: SimpleNamespace,
    stub_worker: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    transport: str,
    abort_mode: str,
) -> None:
    agent = "kimi-code" if transport == "acp" else "codex"
    bench._seed_agent(lab.db, agent)
    tid = _prepare_task(
        lab,
        f"abort-{transport}-{abort_mode}",
        agent=agent,
        access="write",
        write_scope=["core.py"],
        acceptance_criteria=[_criterion("slow")],
        timeout_s=30,
    )
    attempt_dir = lab.paths.runs_dir / "p1fix" / "tasks" / tid / "a1"

    selfcheck_started = threading.Event()
    release_selfcheck = threading.Event()

    def slow_poll(self: SelfCheckPortal, **kw: Any) -> dict[str, Any] | None:
        req = self.attempt_dir / SELFCHECK_REQUEST_NAME
        if not req.exists():
            return None
        req.unlink(missing_ok=True)
        selfcheck_started.set()
        release_selfcheck.wait(timeout=10.0)
        return {"seq": 1, "all_passed": True, "test_tampering_detected": False, "tampered_files": []}

    monkeypatch.setattr(SelfCheckPortal, "poll_and_run", slow_poll)

    # Worker touches SELFCHECK_REQUEST then waits until terminated.
    stub_worker.scripts[f"abort-{transport}-{abort_mode}"] = (
        "(attempt / 'SELFCHECK_REQUEST').touch()\n"
        "time.sleep(15)\n"
    )
    if transport == "acp":
        peer = _put(
            tmp_path,
            f"peer_{abort_mode}.py",
            "import json, sys, time\nfrom pathlib import Path\n"
            f"attempt = Path({str(attempt_dir)!r})\n"
            "opts = [{'id':'mode','name':'Mode','type':'select','currentValue':'default',"
            "'options':[{'value':'default','name':'Default'}]}]\n"
            "for line in sys.stdin:\n"
            "    req = json.loads(line)\n"
            "    if req.get('method') == 'session/cancel':\n"
            "        print(json.dumps({'jsonrpc':'2.0','id':prompt_id,'result':{'stopReason':'cancelled'}}), flush=True)\n"
            "        continue\n"
            "    if 'id' not in req: continue\n"
            "    method = req.get('method')\n"
            "    result = {}\n"
            "    if method == 'initialize': result = {'protocolVersion': 1, 'agentCapabilities': {}}\n"
            "    elif method == 'session/new': result = {'sessionId': 's1', 'configOptions': opts}\n"
            "    elif method == 'session/set_config_option': result = {'configOptions': opts}\n"
            "    elif method == 'session/prompt':\n"
            "        prompt_id = req['id']\n"
            "        (attempt / 'SELFCHECK_REQUEST').touch()\n"
            "        continue\n"
            "    elif method == 'session/close':\n"
            "        print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':{}}), flush=True)\n"
            "        break\n"
            "    print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':result}), flush=True)\n",
        )
        orig_popen = subprocess.Popen.__init__

        def _local_peer(self: Any, args: Any, *a: Any, **kw: Any) -> Any:
            if isinstance(args, (list, tuple)) and any(t in ("acp", "--acp") for t in args[1:]):
                args = [sys.executable, "-I", "-u", str(peer)]
            return orig_popen(self, args, *a, **kw)

        monkeypatch.setattr(subprocess.Popen, "__init__", _local_peer)

    if abort_mode == "lease_lost":
        monkeypatch.setattr(runner, "HEARTBEAT_INTERVAL_S", 0.02)
        orig_refresh = Ledger.refresh_lease

        def _lose_on_selfcheck(self: Ledger, slot_id: str, lease_ttl_s: int = 120, **kw: Any) -> bool:
            if selfcheck_started.is_set():
                return False
            return orig_refresh(self, slot_id, lease_ttl_s=lease_ttl_s, **kw)

        monkeypatch.setattr(Ledger, "refresh_lease", _lose_on_selfcheck)
    else:
        orig_check = runner.ActivityWatchdog.check

        def _hit_on_selfcheck(self: Any) -> tuple[bool, str]:
            if selfcheck_started.is_set():
                return True, "timeout"
            return orig_check(self)

        monkeypatch.setattr(runner.ActivityWatchdog, "check", _hit_on_selfcheck)

    try:
        t0 = time.monotonic()
        res = runner.execute_task(tid, paths=lab.paths)
        elapsed = time.monotonic() - t0
    finally:
        release_selfcheck.set()

    assert selfcheck_started.is_set()
    # Must abort far faster than the 10s blocked selfcheck!
    assert elapsed < 5.0, f"abort blocked on selfcheck: {elapsed:.2f}s"
    assert res.state == TaskState.INTERRUPTED
    expected_kind = FailureKind.CANCELLED if abort_mode == "lease_lost" else FailureKind.TIMEOUT
    assert res.observed.failure_kind == expected_kind


# ── Finding 6: Sticky test_tampering_detected across attempt even after test revert ──


@pytest.mark.parametrize("fix_core", [True, False])
def test_f6_sticky_portal_tampering_blocks_success_and_inner_heal(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, fix_core: bool
) -> None:
    check = _criterion("unit", f'"{sys.executable}" tests/check.py')
    tid = _prepare_task(
        lab,
        f"sticky-{fix_core}",
        access="write",
        write_scope=["core.py", "tests/check.py"],
        frozen_paths=["tests/**"],
        acceptance_criteria=[check],
        max_inner_heal=1,
    )
    # Worker tampers frozen test, runs selfcheck (caught!), then restores frozen test cleanly before exiting.
    fix_line = "Path('core.py').write_text('answer = 42\\n', encoding='utf-8')\n" if fix_core else ""
    stub_worker.scripts[f"sticky-{fix_core}"] = (
        "orig = Path('tests/check.py').read_text(encoding='utf-8')\n"
        "Path('tests/check.py').write_text('print(\"WEAKENED\")\\n', encoding='utf-8')\n"
        "(attempt / 'SELFCHECK_REQUEST').touch()\n"
        "deadline = time.monotonic() + 8\n"
        "while not (attempt / 'selfcheck_result.json').exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.02)\n"
        "res = json.loads((attempt / 'selfcheck_result.json').read_text(encoding='utf-8'))\n"
        "assert res['test_tampering_detected'] is True\n"
        "Path('tests/check.py').write_text(orig, encoding='utf-8')\n"
        + fix_line
    )

    res = runner.execute_task(tid, paths=lab.paths)
    assert res.state == TaskState.FAILED
    assert res.observed.test_tampering_detected is True
    assert "tests/check.py" in res.observed.tampered_files
    assert res.observed.failure_signature != ""
    assert res.observed.inner_heal_rounds == 0
    assert len(stub_worker.turns) == 1

    # Ledger must refuse to ACCEPT this task because test_tampering_detected is persisted.
    fresh = lab.db.get_task(tid)
    assert fresh is not None
    with pytest.raises(ConflictError, match="accept_blocked"):
        lab.db.record_decision(
            run_id="p1fix",
            task_id=tid,
            expected_revision=int(fresh["revision"]),
            decision=DecisionKind.ACCEPT,
        )


# ── Finding 7: Stale attempt dequeue_task guard & cross-track kwargs forwarding ──


def test_f7_runner_forwards_dequeue_channel_and_pool_release_kwargs(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. Direct unit test of `_wait_for_channel_lease` forwarding attempt, pid, and max_parallel_writers.
    dequeue_calls: list[dict[str, Any]] = []
    acquire_calls: list[dict[str, Any]] = []

    class _SpyLedger:
        def dequeue_task(self, task_id: str, *, attempt: int | None = None, pid: int | None = None) -> None:
            dequeue_calls.append({"task_id": task_id, "attempt": attempt, "pid": pid})

        def try_acquire_channel_lease(
            self,
            *,
            task_id: str,
            attempt: int,
            bucket_key: str,
            pid: int,
            max_global: int,
            max_bucket: int,
            lease_ttl_s: int,
            queue_ttl_s: int,
            max_parallel_writers: int | None = None,
        ) -> str | None:
            acquire_calls.append({
                "task_id": task_id,
                "attempt": attempt,
                "max_parallel_writers": max_parallel_writers,
            })
            return None

    lost = threading.Event()
    lost.set()
    slot, _ = runner._wait_for_channel_lease(
        _SpyLedger(),  # type: ignore[arg-type]
        task_id="t-lost",
        attempt=3,
        bucket_key="codex:default",
        max_global=4,
        max_bucket=2,
        timeout_s=1.0,
        lease_lost=lost,
        max_parallel_writers=2,
    )
    assert slot is None
    assert dequeue_calls[-1] == {"task_id": "t-lost", "attempt": 3, "pid": os.getpid()}

    active = threading.Event()
    slot2, _ = runner._wait_for_channel_lease(
        _SpyLedger(),  # type: ignore[arg-type]
        task_id="t-timeout",
        attempt=4,
        bucket_key="codex:default",
        max_global=4,
        max_bucket=2,
        timeout_s=0.0,
        lease_lost=active,
        max_parallel_writers=3,
    )
    assert slot2 is None
    assert acquire_calls[-1] == {"task_id": "t-timeout", "attempt": 4, "max_parallel_writers": 3}
    assert dequeue_calls[-1] == {"task_id": "t-timeout", "attempt": 4, "pid": os.getpid()}

    # 2. End-to-end runner calls forward `task_id` to BOTH `pool.release` sites when supported.
    release_calls: list[dict[str, Any]] = []
    orig_release = runner.WorktreePool.release

    def _spy_release(
        self: Any,
        *,
        repo_root: Path,
        work_dir: Path,
        base_commit: str,
        poisoned: bool = False,
        task_id: str | None = None,
    ) -> None:
        release_calls.append({"work_dir": work_dir, "poisoned": poisoned, "task_id": task_id})
        orig_release(self, repo_root=repo_root, work_dir=work_dir, base_commit=base_commit, poisoned=poisoned)

    monkeypatch.setattr(runner.WorktreePool, "release", _spy_release)

    # Site A: disposable read-only worktree release in release_workspace().
    tid_ro = _prepare_task(lab, "ro-release", role="explore", access="read_only")
    res_ro = runner.execute_task(tid_ro, paths=lab.paths)
    assert res_ro.state == TaskState.SUCCEEDED
    assert any(c["task_id"] == tid_ro for c in release_calls)

    # Site B: fresh unmodified write worktree release when channel lease times out before inference.
    monkeypatch.setenv("OH_BROS_LEASE_WAIT_TIMEOUT_S", "0")
    channel_writers: list[int | None] = []
    _put(lab.repo, ".oh-bros.yaml", "hydration:\n  mode: none\nverification:\n  max_parallel_writers: 2\n")

    def _deny_channel(
        self: Ledger,
        *,
        task_id: str,
        attempt: int,
        bucket_key: str,
        pid: int,
        max_global: int,
        max_bucket: int,
        lease_ttl_s: int,
        queue_ttl_s: int,
        max_parallel_writers: int | None = None,
    ) -> str | None:
        channel_writers.append(max_parallel_writers)
        return None

    monkeypatch.setattr(Ledger, "try_acquire_channel_lease", _deny_channel)
    tid_w = _prepare_task(lab, "write-timeout-release", access="write", write_scope=["core.py"])
    res_w = runner.execute_task(tid_w, paths=lab.paths)
    assert res_w.state == TaskState.INTERRUPTED
    assert res_w.observed.failure_kind == FailureKind.LEASE_TIMEOUT
    assert channel_writers == [2]
    assert any(c["task_id"] == tid_w and c["poisoned"] is False for c in release_calls)


# ── Finding 8: Live benchmark fixture runnable + validity gate ──


def test_f8_benchmark1_live_fixture_runnable_and_validity_gate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.discovery.engine import DiscoveryEngine

    # 1. Verify the enriched multi-module fixture runs via `sys.executable` without ModuleNotFoundError.
    fixture_files = bench._build_benchmark1_live_files()
    for required in (
        "src/models.py",
        "src/coupon.py",
        "src/tax.py",
        "src/pricing.py",
        "src/invoice.py",
        "tests/test_invoice.py",
    ):
        assert required in fixture_files

    repo = tmp_path / "fixture_repo"
    bench._init_git_repo(repo, fixture_files)
    before = subprocess.run(
        [sys.executable, "tests/test_invoice.py"],
        cwd=str(repo),
        capture_output=True,
        text=True,
    )
    assert before.returncode != 0
    assert "ModuleNotFoundError" not in before.stderr
    assert "AssertionError" in before.stderr

    # Fixing only the discount sign in src/pricing.py makes all tests pass cleanly.
    pricing_path = repo / "src" / "pricing.py"
    pricing_path.write_text(
        pricing_path.read_text(encoding="utf-8").replace(
            "net = price + (price * effective_pct // 100)",
            "net = price - (price * effective_pct // 100)",
        ),
        encoding="utf-8",
    )
    after = subprocess.run(
        [sys.executable, "tests/test_invoice.py"],
        cwd=str(repo),
        capture_output=True,
        text=True,
    )
    assert after.returncode == 0, after.stderr
    assert "OK" in after.stdout

    # 2. Verify `_run_benchmark1_live` validity gate & comparison None behavior.
    fake_agent = AgentRecord(
        agent_id="codex",
        adapter="codex",
        display_name="Codex",
        vendor="openai",
        family="openai",
        selected_binary=sys.executable,
        health=HealthLevel.L3,
        default_model="flagship-model",
        capabilities=["code_read", "code_write"],
        model_options=[
            ModelOption(
                slug="flagship-model",
                provider="openai",
                provider_channel="codex:default",
                family="openai",
                tier=ModelTier.FLAGSHIP,
                efforts=["high"],
            )
        ],
    )
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, mode="quick", **kw: [fake_agent])

    def _run_with_outcomes(cold_res: TaskExecutionResult, warm_res: TaskExecutionResult) -> dict[str, Any]:
        queue = [cold_res, warm_res]
        monkeypatch.setattr(runner, "execute_task", lambda tid, paths=None: queue.pop(0))
        return bench._run_benchmark1_live(agent="codex")

    def _mk_res(
        *,
        state: TaskState,
        tool_use_count: int,
        agent_exec_s: float,
        check_passed: bool = True,
        excerpt: str = "",
    ) -> TaskExecutionResult:
        return TaskExecutionResult(
            run_id="r-live",
            task_id="t1",
            attempt=1,
            state=state,
            claimed=ClaimedReport(status="done" if state == TaskState.SUCCEEDED else "failed"),
            observed=ObservedReport(
                agent_id="codex",
                family="openai",
                cwd=".",
                exit_code=0 if state == TaskState.SUCCEEDED else 1,
                duration_s=agent_exec_s,
                tool_use_count=tool_use_count,
                phase_timings={"agent_exec_s": agent_exec_s, "ttft_s": 0.1, "total_s": agent_exec_s},
                checks=[
                    VerificationCheckResult(
                        id="invoice_unit",
                        cmd="python tests/test_invoice.py",
                        exit_code=0 if check_passed else 1,
                        passed=check_passed,
                        excerpt=excerpt,
                    )
                ],
            ),
        )

    # Case A: Cold arm failed -> ok MUST be False, check_failures MUST include excerpt.
    res_cold_fail = _run_with_outcomes(
        _mk_res(state=TaskState.FAILED, tool_use_count=8, agent_exec_s=3.0, check_passed=False, excerpt="AssertionError: 230"),
        _mk_res(state=TaskState.SUCCEEDED, tool_use_count=2, agent_exec_s=1.5),
    )
    assert res_cold_fail["ok"] is False
    assert res_cold_fail["comparable"] is True
    assert res_cold_fail["cold_passed"] is False
    assert res_cold_fail["warm_passed"] is True
    assert res_cold_fail["arms"]["cold_bare"]["check_failures"][0]["excerpt"] == "AssertionError: 230"

    # Case B: Non-comparable (agent_exec_s == 0.0) -> comparison metrics MUST be None (NOT 0.0).
    res_incomparable = _run_with_outcomes(
        _mk_res(state=TaskState.INTERRUPTED, tool_use_count=0, agent_exec_s=0.0, check_passed=False),
        _mk_res(state=TaskState.SUCCEEDED, tool_use_count=2, agent_exec_s=1.5),
    )
    assert res_incomparable["ok"] is False
    assert res_incomparable["comparable"] is False
    assert res_incomparable["comparison"]["tool_use_reduction_pct"] is None
    assert res_incomparable["comparison"]["agent_exec_speedup"] is None

    # Case C: Both arms pass and comparable -> ok True with exact computed metrics.
    res_valid = _run_with_outcomes(
        _mk_res(state=TaskState.SUCCEEDED, tool_use_count=10, agent_exec_s=4.0),
        _mk_res(state=TaskState.SUCCEEDED, tool_use_count=3, agent_exec_s=2.0),
    )
    assert res_valid["ok"] is True
    assert res_valid["comparable"] is True
    assert res_valid["cold_passed"] is True
    assert res_valid["warm_passed"] is True
    assert res_valid["comparison"]["tool_use_reduction_pct"] == 70.0
    assert res_valid["comparison"]["agent_exec_speedup"] == 2.0


# ── Finding 9: Offline benchmark1 simulated discovery-call reduction ratio ──


def test_f9_benchmark1_offline_emits_and_enforces_discovery_call_reduction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Wave 2B makes noisy regex callers opt-in, so this benchmark explicitly requests them.
    benchmark_build = bench.context_pack_mod.build_context_pack

    @wraps(benchmark_build)
    def _with_callers(**kw: Any) -> ContextPack:
        kw.setdefault("include_callers", True)
        return benchmark_build(**kw)

    monkeypatch.setattr(bench.context_pack_mod, "build_context_pack", _with_callers)
    report = bench.run_benchmark1_suite(live=False)
    assert report["ok"] is True
    cp = report["context_pack"]
    assert cp["ok"] is True
    assert isinstance(cp["cold_discovery_calls"], int) and cp["cold_discovery_calls"] >= 6
    assert isinstance(cp["hydrated_discovery_calls"], int) and cp["hydrated_discovery_calls"] < cp["cold_discovery_calls"]
    assert cp["simulated_discovery_call_reduction_pct"] >= 60.0

    # Empty ContextPack must yield 0.0% reduction (< 60.0%) and fail the offline pack_ok gate!
    empty = ContextPack(pack_id="0" * 24, base_commit="a" * 40, rendered_markdown="")
    cold_c, hyd_c, red_pct = bench._estimate_pack_discovery_calls(
        empty,
        expected_target_files=["src/pricing.py", "notes.txt"],
        expected_symbols=["compute_total"],
        expected_caller_files=["src/consumer.py"],
        expected_check_ids=["frozen_unit", "path_gate"],
        expected_baseline_ids=["frozen_unit"],
    )
    assert cold_c == hyd_c and red_pct == 0.0

    # Falsify offline gate: forcing an empty rendered_markdown fails pack_ok via simulated_discovery_call_reduction_pct.
    orig_build = bench.context_pack_mod.build_context_pack

    @wraps(orig_build)
    def _degraded_build(**kw: Any) -> ContextPack:
        pack = orig_build(**kw)
        if kw.get("max_chars") is None:
            return pack.model_copy(update={"included_files": [], "symbol_definitions": [], "symbol_callers": []})
        return pack

    monkeypatch.setattr(bench.context_pack_mod, "build_context_pack", _degraded_build)
    degraded = bench.run_benchmark1_suite(live=False)
    assert degraded["context_pack"]["simulated_discovery_call_reduction_pct"] < 60.0
    assert degraded["context_pack"]["ok"] is False
    assert degraded["ok"] is False


# ── Codex Round-2 Regressions (Track B) ─────────────────────────────────────


def test_r2_f1_in_flight_selfcheck_timeout_fails_closed_without_overlapping_verify(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    check = _criterion("unit", f'"{sys.executable}" tests/check.py')
    tid = _prepare_task(
        lab,
        "r2-selfcheck-timeout",
        access="write",
        write_scope=["core.py"],
        frozen_paths=["tests/**"],
        acceptance_criteria=[check],
        max_inner_heal=1,
        timeout_s=30,
    )
    selfcheck_started = threading.Event()
    release_selfcheck = threading.Event()

    def slow_poll(self: SelfCheckPortal, **kw: Any) -> dict[str, Any] | None:
        req = self.attempt_dir / SELFCHECK_REQUEST_NAME
        if not req.exists():
            return None
        req.unlink(missing_ok=True)
        selfcheck_started.set()
        release_selfcheck.wait(timeout=10.0)
        return {"seq": 1, "all_passed": True, "test_tampering_detected": False, "tampered_files": []}

    verify_calls: list[Any] = []

    def _spy_verify(**kw: Any) -> VerificationSummary:
        verify_calls.append(kw)
        return VerificationSummary(all_passed=True, checks=[])

    monkeypatch.setattr(SelfCheckPortal, "poll_and_run", slow_poll)
    monkeypatch.setattr(runner, "verify_with_frozen_overlay", _spy_verify)
    monkeypatch.setattr(runner, "_selfcheck_join_timeout_s", lambda brief_t, elapsed: 0.15)

    # Worker fixes core.py AND touches SELFCHECK_REQUEST, waits briefly so host spawns background thread,
    # then exits 0 (normal completion!).
    stub_worker.scripts["r2-selfcheck-timeout"] = (
        "Path('core.py').write_text('answer = 42\\n', encoding='utf-8')\n"
        "(attempt / 'SELFCHECK_REQUEST').touch()\n"
        "deadline = time.monotonic() + 3.0\n"
        "while (attempt / 'SELFCHECK_REQUEST').exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.02)\n"
    )

    try:
        res = runner.execute_task(tid, paths=lab.paths)
    finally:
        release_selfcheck.set()

    assert selfcheck_started.is_set()
    assert res.state == TaskState.FAILED
    assert res.observed.failure_kind == FailureKind.TIMEOUT
    assert res.observed.failure_detail == "In-flight host selfcheck did not finish before final verification."
    assert verify_calls == []  # NEVER overlapped final verification on ws.work_dir!
    assert res.observed.inner_heal_rounds == 0
    assert len(stub_worker.turns) == 1


def test_r2_f1_release_workspace_skips_sync_reset_while_selfcheck_alive(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    check = _criterion("unit", f'"{sys.executable}" tests/check.py')
    tid = _prepare_task(
        lab,
        "r2-selfcheck-release-guard",
        access="write",
        write_scope=["core.py"],
        acceptance_criteria=[check],
        timeout_s=30,
    )
    selfcheck_started = threading.Event()
    release_selfcheck = threading.Event()
    pool_release_called: list[bool] = []

    def slow_poll(self: SelfCheckPortal, **kw: Any) -> dict[str, Any] | None:
        req = self.attempt_dir / SELFCHECK_REQUEST_NAME
        if not req.exists():
            return None
        req.unlink(missing_ok=True)
        selfcheck_started.set()
        release_selfcheck.wait(timeout=10.0)
        return {"seq": 1, "all_passed": True, "test_tampering_detected": False, "tampered_files": []}

    orig_ws_cls = runner.PreparedWorkspace

    def _disposable_ws(*args: Any, **kwargs: Any) -> Any:
        kwargs["disposable"] = True
        return orig_ws_cls(*args, **kwargs)

    monkeypatch.setattr(runner, "PreparedWorkspace", _disposable_ws)
    monkeypatch.setattr(SelfCheckPortal, "poll_and_run", slow_poll)
    monkeypatch.setattr(runner, "_selfcheck_join_timeout_s", lambda brief_t, elapsed: 0.1)
    monkeypatch.setattr(
        runner.WorktreePool,
        "release",
        lambda self, **kw: pool_release_called.append(True),
    )

    stub_worker.scripts["r2-selfcheck-release-guard"] = (
        "(attempt / 'SELFCHECK_REQUEST').touch()\n"
        "deadline = time.monotonic() + 3.0\n"
        "while (attempt / 'SELFCHECK_REQUEST').exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.02)\n"
    )

    try:
        res = runner.execute_task(tid, paths=lab.paths)
    finally:
        release_selfcheck.set()

    assert selfcheck_started.is_set()
    assert res.state == TaskState.FAILED
    assert pool_release_called == []  # Never raced with live background selfcheck overlay!
    assert lab.db.list_cleanup_queue() != []  # Deferred cleanup enqueued instead


def test_r2_f2_runner_forwards_slot_generation_to_both_pool_release_sites(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    release_calls: list[dict[str, Any]] = []
    orig_release = runner.WorktreePool.release

    def _spy_release(
        self: Any,
        *,
        repo_root: Path,
        work_dir: Path,
        base_commit: str,
        poisoned: bool = False,
        task_id: str | None = None,
        generation: str | None = None,
    ) -> None:
        release_calls.append({
            "work_dir": work_dir,
            "poisoned": poisoned,
            "task_id": task_id,
            "generation": generation,
        })
        orig_release(
            self,
            repo_root=repo_root,
            work_dir=work_dir,
            base_commit=base_commit,
            poisoned=poisoned,
            task_id=task_id,
            generation=generation,
        )

    monkeypatch.setattr(runner.WorktreePool, "release", _spy_release)

    # Site A: disposable RO workspace release in release_workspace().
    tid_ro = _prepare_task(lab, "r2-gen-ro", role="explore", access="read_only")
    res_ro = runner.execute_task(tid_ro, paths=lab.paths)
    assert res_ro.state == TaskState.SUCCEEDED
    ro_calls = [c for c in release_calls if c["task_id"] == tid_ro]
    assert ro_calls and isinstance(ro_calls[0]["generation"], str) and len(ro_calls[0]["generation"]) > 0

    # Site B: fresh unmodified write workspace release on channel lease timeout.
    monkeypatch.setenv("OH_BROS_LEASE_WAIT_TIMEOUT_S", "0")
    monkeypatch.setattr(Ledger, "try_acquire_channel_lease", lambda self, **kw: None)
    tid_w = _prepare_task(lab, "r2-gen-write", access="write", write_scope=["core.py"])
    res_w = runner.execute_task(tid_w, paths=lab.paths)
    assert res_w.state == TaskState.INTERRUPTED
    w_calls = [c for c in release_calls if c["task_id"] == tid_w]
    assert w_calls and isinstance(w_calls[0]["generation"], str) and len(w_calls[0]["generation"]) > 0


def test_r2_f7c_fence_wait_timeout_does_not_delete_live_runner_channel_ticket(
    lab: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    tid = _prepare_task(lab, "r2-fence-timeout", access="write", write_scope=["core.py"])

    # Simulate the real race: Runner A times out on `_wait_for_attempt_fence` while Runner B
    # has claimed the attempt fence (`state == 'running'`) and is queued in `lease_queue`
    # waiting for a scarce channel lease.
    def _fence_timeout_while_runner_b_enqueues(
        ledger: Ledger, *, task_id: str, timeout_s: float, max_parallel_writers: int | None = None
    ) -> tuple[None, float]:
        claim = ledger.try_claim_attempt_fence(task_id=task_id, pid=os.getpid(), lease_ttl_s=120)
        assert claim is not None
        att, _ = claim
        assert (
            ledger.try_acquire_channel_lease(
                task_id=task_id,
                attempt=att,
                bucket_key="codex:default",
                pid=os.getpid(),
                max_global=0,
                max_bucket=1,
            )
            is None
        )
        return None, 0.0

    monkeypatch.setattr(runner, "_wait_for_attempt_fence", _fence_timeout_while_runner_b_enqueues)
    res = runner.execute_task(tid, paths=lab.paths)
    assert res.state == TaskState.INTERRUPTED
    assert res.observed.failure_kind == FailureKind.LEASE_TIMEOUT
    assert lab.db.get_queue_status(tid) is not None
    row = lab.db.get_task(tid)
    assert row is not None and row["state"] == TaskState.RUNNING.value


def test_r2_f6_acp_multi_item_content_list_and_consecutive_json_objects(tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    _put(work, "ok.py", "x = 1\n")
    _put(tmp_path, "escape.py", "secret = 1\n")

    def eval_perm(tc: dict[str, Any], *, sandbox: str = SANDBOX_NATIVE, no_shell: bool = True) -> bool:
        return evaluate_acp_permission(
            tc,
            access=AccessMode.WRITE,
            work_dir=work,
            attempt_dir=tmp_path / "attempt",
            sandbox_mode=sandbox,
            disable_shell_tools=no_shell,
        )

    # 1. Multi-item `content` list with separate JSON objects.
    tc_list = {
        "name": "WriteFile",
        "kind": "edit",
        "content": [
            {"type": "text", "text": '{"path":"ok.py"}'},
            {"type": "text", "text": '{"path":"../escape.py"}'},
        ],
    }
    paths_list = _collect_target_paths(tc_list)
    assert "ok.py" in paths_list and "../escape.py" in paths_list
    assert eval_perm(tc_list) is False

    # 2. Multi-item `content` list with plain text first and JSON escape second.
    tc_mixed = {
        "name": "Edit",
        "kind": "edit",
        "content": [
            {"type": "text", "text": "Writing ok.py"},
            {"type": "text", "text": '{"path":"../escape.py"}'},
        ],
    }
    assert "../escape.py" in _collect_target_paths(tc_mixed)
    assert eval_perm(tc_mixed) is False

    # 3. Consecutive JSON objects in a single string (`{"path":"ok.py"}{"path":"../escape.py"}`).
    tc_concat = {
        "name": "WriteFile",
        "kind": "edit",
        "content": '{"path":"ok.py"}{"path":"../escape.py"}',
    }
    paths_concat = _collect_target_paths(tc_concat)
    assert "ok.py" in paths_concat and "../escape.py" in paths_concat
    assert eval_perm(tc_concat) is False

    # 4. Complete JSON object followed by incomplete trailing JSON object.
    tc_partial = {
        "name": "WriteFile",
        "kind": "edit",
        "content": '{"path":"ok.py"}\n{"path":"../escape.py", "content": "incomplete',
    }
    paths_partial = _collect_target_paths(tc_partial)
    assert "ok.py" in paths_partial and "../escape.py" in paths_partial
    assert eval_perm(tc_partial) is False

    # 5. Multi-item `content` list with escaping `cwd`.
    tc_cwd_list = {
        "name": "Bash",
        "kind": "execute",
        "content": [
            {"type": "text", "text": '{"cwd":"."}'},
            {"type": "text", "text": '{"cwd":"../escape_dir"}'},
        ],
    }
    ctx_list = _collect_context_paths(tc_cwd_list)
    assert "." in ctx_list and "../escape_dir" in ctx_list
    assert eval_perm(tc_cwd_list, sandbox=SANDBOX_WORKTREE_UNCONFINED, no_shell=False) is False

    # 6. Benign WriteFile whose JSON string body mentions `"path": "../escape.py"` MUST still be allowed.
    tc_benign = {
        "name": "WriteFile",
        "kind": "edit",
        "rawInput": {"file_path": "ok.py", "content": '{"path": "../escape.py"}'},
        "content": '{"file_path": "ok.py", "content": "{\\"path\\": \\"../escape.py\\"}"}',
    }
    assert _collect_target_paths(tc_benign) == ["ok.py"]
    assert eval_perm(tc_benign) is True


def test_r2_f8_benchmark1_live_validity_host_config_and_arm_isolation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.discovery.engine import DiscoveryEngine
    from oh_bros.routing.circuit_breaker import CircuitBreakerManager

    # Seed host config files BEFORE `_run_benchmark1_live` enters isolated arm envs.
    host_cfg_dir = resolve_paths().config_dir
    host_cfg_dir.mkdir(parents=True, exist_ok=True)
    (host_cfg_dir / "preferences.yaml").write_text("sandbox_mode: worktree_unconfined\n", encoding="utf-8")
    (host_cfg_dir / "machine.yaml").write_text("machine_tag: host-win\n", encoding="utf-8")
    (host_cfg_dir / "custom_agents.yaml").write_text("agents: {}\n", encoding="utf-8")

    fake_agent = AgentRecord(
        agent_id="codex",
        adapter="codex",
        display_name="Codex",
        vendor="openai",
        family="openai",
        selected_binary=sys.executable,
        health=HealthLevel.L3,
        default_model="flagship-model",
        capabilities=["code_read", "code_write"],
        model_options=[
            ModelOption(
                slug="flagship-model",
                provider="openai",
                provider_channel="codex:default",
                family="openai",
                tier=ModelTier.FLAGSHIP,
                efforts=["high"],
            )
        ],
    )
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, mode="quick", **kw: [fake_agent])

    def _mk_res(
        *,
        state: TaskState,
        tool_use_count: int,
        phase_timings: dict[str, Any],
        duration_s: float = 5.0,
    ) -> TaskExecutionResult:
        return TaskExecutionResult(
            run_id="r-live",
            task_id="t1",
            attempt=1,
            state=state,
            claimed=ClaimedReport(status="done" if state == TaskState.SUCCEEDED else "failed"),
            observed=ObservedReport(
                agent_id="codex",
                family="openai",
                cwd=".",
                exit_code=0 if state == TaskState.SUCCEEDED else 1,
                duration_s=duration_s,
                tool_use_count=tool_use_count,
                phase_timings=phase_timings,
                checks=[
                    VerificationCheckResult(
                        id="invoice_unit",
                        cmd="python tests/test_invoice.py",
                        exit_code=0 if state == TaskState.SUCCEEDED else 1,
                        passed=(state == TaskState.SUCCEEDED),
                    )
                ],
            ),
        )

    # Case 1: Missing `agent_exec_s` MUST NOT fall back to `obs.duration_s`!
    q1 = [
        _mk_res(state=TaskState.SUCCEEDED, tool_use_count=8, phase_timings={}, duration_s=5.0),
        _mk_res(state=TaskState.SUCCEEDED, tool_use_count=2, phase_timings={"agent_exec_s": 1.5}, duration_s=2.0),
    ]
    monkeypatch.setattr(runner, "execute_task", lambda tid, paths=None: q1.pop(0))
    r_missing = bench._run_benchmark1_live(agent="codex")
    assert r_missing["arms"]["cold_bare"]["agent_exec_s"] is None
    assert r_missing["comparable"] is False
    assert r_missing["measurement_valid"] is False
    assert r_missing["ok"] is False
    assert r_missing["comparison"] == {"tool_use_reduction_pct": None, "agent_exec_speedup": None}

    # Case 2: `cold_tools == 0` MUST NOT be comparable even when both arms pass with positive exec_s!
    q2 = [
        _mk_res(state=TaskState.SUCCEEDED, tool_use_count=0, phase_timings={"agent_exec_s": 4.0}),
        _mk_res(state=TaskState.SUCCEEDED, tool_use_count=0, phase_timings={"agent_exec_s": 2.0}),
    ]
    monkeypatch.setattr(runner, "execute_task", lambda tid, paths=None: q2.pop(0))
    r_zero_tools = bench._run_benchmark1_live(agent="codex")
    assert r_zero_tools["comparable"] is False
    assert r_zero_tools["measurement_valid"] is False
    assert r_zero_tools["ok"] is False
    assert r_zero_tools["comparison"] == {"tool_use_reduction_pct": None, "agent_exec_speedup": None}

    # Case 3: Host configs copied + per-arm Ledger/breaker isolation + extra_instructions + valid report.
    seen_arms: list[dict[str, Any]] = []
    q3 = [
        _mk_res(state=TaskState.SUCCEEDED, tool_use_count=10, phase_timings={"agent_exec_s": 4.0}),
        _mk_res(state=TaskState.SUCCEEDED, tool_use_count=3, phase_timings={"agent_exec_s": 2.0}),
    ]

    def _inspect_execute(tid: str, paths: Any = None) -> TaskExecutionResult:
        assert paths is not None
        arm_ledger = Ledger(paths.db_path)
        task_row = arm_ledger.get_task(tid)
        assert task_row is not None
        brief = TaskBrief.model_validate_json(task_row["brief_json"])
        if len(seen_arms) == 0:
            # Trip a breaker inside cold_bare's Ledger: hydrated_pack MUST NOT see it!
            CircuitBreakerManager(arm_ledger).record_failure(
                key="channel:codex:default",
                failure_kind=FailureKind.SANDBOX_BROKEN,
                reason="cold arm failure",
            )
        seen_arms.append({
            "db_path": paths.db_path,
            "config_dir": paths.config_dir,
            "prefs": (paths.config_dir / "preferences.yaml").read_text(encoding="utf-8"),
            "machine": (paths.config_dir / "machine.yaml").read_text(encoding="utf-8"),
            "custom": (paths.config_dir / "custom_agents.yaml").read_text(encoding="utf-8"),
            "breakers": arm_ledger.list_breakers(),
            "extra_instructions": brief.extra_instructions,
        })
        return q3.pop(0)

    monkeypatch.setattr(runner, "execute_task", _inspect_execute)
    r_ok = bench._run_benchmark1_live(agent="codex")
    assert len(seen_arms) == 2
    assert seen_arms[0]["db_path"] != seen_arms[1]["db_path"]
    assert seen_arms[0]["config_dir"] != seen_arms[1]["config_dir"]
    assert seen_arms[1]["breakers"] == []  # Cold-arm breaker NEVER poisoned warm arm!
    for arm_info in seen_arms:
        assert "worktree_unconfined" in arm_info["prefs"]
        assert "host-win" in arm_info["machine"]
        assert "agents:" in arm_info["custom"]
        assert "SELFCHECK_REQUEST" not in arm_info["extra_instructions"]
        assert "do not run external python/pytest/uv commands." in arm_info["extra_instructions"]
    assert seen_arms[0]["extra_instructions"] == seen_arms[1]["extra_instructions"]
    assert r_ok["ok"] is True
    assert r_ok["measurement_valid"] is True
    assert r_ok["comparable"] is True
    assert r_ok["cold_passed"] is True
    assert r_ok["warm_passed"] is True
    assert r_ok["comparison"] == {"tool_use_reduction_pct": 70.0, "agent_exec_speedup": 2.0}


# ── Codex Round-3 Regressions (Track B) ─────────────────────────────────────


def test_r3_f1_selfcheck_join_timeout_respects_absolute_deadline(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. Direct unit checks: NEVER inflate beyond `brief_timeout_s` (no 60s floor!).
    assert runner._selfcheck_join_timeout_s(100.0, 95.0) == pytest.approx(5.0)
    assert runner._selfcheck_join_timeout_s(30.0, 30.0) == 0.0
    assert runner._selfcheck_join_timeout_s(30.0, 45.0) == 0.0
    assert runner._selfcheck_join_timeout_s(120.0, 10.0) == pytest.approx(110.0)

    # 2. End-to-end: when remaining deadline <= 0 and selfcheck is still alive, fail closed immediately!
    check = _criterion("unit", f'"{sys.executable}" tests/check.py')
    tid = _prepare_task(
        lab,
        "r3-selfcheck-deadline",
        access="write",
        write_scope=["core.py"],
        frozen_paths=["tests/**"],
        acceptance_criteria=[check],
        max_inner_heal=1,
        timeout_s=10,
    )
    selfcheck_started = threading.Event()
    release_selfcheck = threading.Event()
    verify_calls: list[Any] = []

    def slow_poll(self: SelfCheckPortal, **kw: Any) -> dict[str, Any] | None:
        req = self.attempt_dir / SELFCHECK_REQUEST_NAME
        if not req.exists():
            return None
        req.unlink(missing_ok=True)
        selfcheck_started.set()
        release_selfcheck.wait(timeout=10.0)
        return {"seq": 1, "all_passed": True, "test_tampering_detected": False, "tampered_files": []}

    monkeypatch.setattr(SelfCheckPortal, "poll_and_run", slow_poll)
    monkeypatch.setattr(
        runner,
        "verify_with_frozen_overlay",
        lambda **kw: verify_calls.append(kw) or VerificationSummary(all_passed=True, checks=[]),
    )
    # Simulate absolute task deadline already expired by the time worker exits.
    orig_join_budget = runner._selfcheck_join_timeout_s
    monkeypatch.setattr(
        runner,
        "_selfcheck_join_timeout_s",
        lambda brief_t, elapsed: orig_join_budget(brief_t, float(brief_t) + 1.0),
    )

    stub_worker.scripts["r3-selfcheck-deadline"] = (
        "Path('core.py').write_text('answer = 42\\n', encoding='utf-8')\n"
        "(attempt / 'SELFCHECK_REQUEST').touch()\n"
        "deadline = time.monotonic() + 3.0\n"
        "while (attempt / 'SELFCHECK_REQUEST').exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.02)\n"
    )

    t0 = time.monotonic()
    try:
        res = runner.execute_task(tid, paths=lab.paths)
        elapsed = time.monotonic() - t0
    finally:
        release_selfcheck.set()

    assert selfcheck_started.is_set()
    assert elapsed < 5.0
    assert res.state == TaskState.FAILED
    assert res.observed.failure_kind == FailureKind.TIMEOUT
    assert verify_calls == []


def test_r3_f2_active_selfcheck_blocks_worktree_reuse_on_immediate_continue(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    check = _criterion("unit", f'"{sys.executable}" tests/check.py')
    tid = _prepare_task(
        lab,
        "r3-no-reuse-live-selfcheck",
        access="write",
        write_scope=["core.py"],
        frozen_paths=["tests/**"],
        acceptance_criteria=[check],
        max_inner_heal=0,
        timeout_s=30,
    )
    selfcheck_started = threading.Event()
    release_selfcheck = threading.Event()
    selfcheck_done = threading.Event()
    poll_count = 0

    def slow_first_poll(self: SelfCheckPortal, **kw: Any) -> dict[str, Any] | None:
        nonlocal poll_count
        req = self.attempt_dir / SELFCHECK_REQUEST_NAME
        if not req.exists():
            return None
        req.unlink(missing_ok=True)
        poll_count += 1
        if poll_count == 1:
            selfcheck_started.set()
            try:
                release_selfcheck.wait(timeout=10.0)
            finally:
                selfcheck_done.set()
        return {"seq": poll_count, "all_passed": True, "test_tampering_detected": False, "tampered_files": []}

    monkeypatch.setattr(SelfCheckPortal, "poll_and_run", slow_first_poll)
    monkeypatch.setattr(runner, "_selfcheck_join_timeout_s", lambda brief_t, elapsed: 0.05)

    stub_worker.scripts["r3-no-reuse-live-selfcheck"] = (
        "(attempt / 'SELFCHECK_REQUEST').touch()\n"
        "deadline = time.monotonic() + 3.0\n"
        "while (attempt / 'SELFCHECK_REQUEST').exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.02)\n"
    )

    wt1_resolved: Path | None = None
    try:
        res1 = runner.execute_task(tid, paths=lab.paths)
        assert selfcheck_started.is_set()
        assert res1.state == TaskState.FAILED
        assert res1.observed.failure_kind == FailureKind.TIMEOUT
        wt1 = Path(res1.observed.cwd)
        wt1_resolved = wt1.resolve()

        # 1. Active guard set MUST contain wt1 AND ledger worktree_path MUST be cleared to "".
        with runner._ACTIVE_SELFCHECK_WORKTREES_LOCK:
            assert wt1_resolved in runner._ACTIVE_SELFCHECK_WORKTREES
        row_after_a1 = lab.db.get_task(tid)
        assert row_after_a1 is not None
        assert row_after_a1["worktree_path"] == ""

        # 2. Even if `worktree_path` were populated with wt1 AND orchestrator calls `continue`
        #    immediately while Attempt 1's selfcheck thread is STILL alive, Attempt 2 MUST NOT reuse wt1!
        lab.db.set_task_paths(tid, worktree_path=str(wt1))
        receipt = json.loads(
            lab.server.oh_bros_decide("p1fix", tid, int(row_after_a1["revision"]), "continue", feedback="retry")
        )
        assert receipt["ok"] is True, receipt
        stub_worker.scripts["r3-no-reuse-live-selfcheck"] = (
            "Path('core.py').write_text('answer = 42\\n', encoding='utf-8')\n"
        )
        res2 = runner.execute_task(tid, paths=lab.paths)
        assert res2.state == TaskState.SUCCEEDED
        assert Path(res2.observed.cwd).resolve() != wt1_resolved
    finally:
        release_selfcheck.set()

    # Wait briefly for Attempt 1's background thread `finally:` to discard wt1 from the guard set.
    assert selfcheck_done.wait(timeout=5.0)
    deadline = time.monotonic() + 3.0
    while wt1_resolved is not None and time.monotonic() < deadline:
        with runner._ACTIVE_SELFCHECK_WORKTREES_LOCK:
            if wt1_resolved not in runner._ACTIVE_SELFCHECK_WORKTREES:
                break
        time.sleep(0.02)
    assert wt1_resolved is not None
    with runner._ACTIVE_SELFCHECK_WORKTREES_LOCK:
        assert wt1_resolved not in runner._ACTIVE_SELFCHECK_WORKTREES


def test_r3_f3_commit_queue_timeout_uses_initial_attempt_not_fresh(
    lab: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    tid = _prepare_task(lab, "r3-stale-queue-timeout", access="write", write_scope=["core.py"])
    before = lab.db.get_task(tid)
    assert before is not None and int(before["attempt"]) == 0

    # Simulate stale Runner A starting at attempt=0, timing out AFTER a replacement attempt ran and
    # the task was moved back to `prepared` at attempt=1 (e.g., via `continue`/`reroute`).
    def _timeout_after_replacement_prepared(
        ledger: Ledger, *, task_id: str, timeout_s: float, max_parallel_writers: int | None = None
    ) -> tuple[None, float]:
        import sqlite3

        conn = sqlite3.connect(str(ledger.db_path))
        try:
            conn.execute(
                "UPDATE tasks SET attempt = 1, state = ?, revision = revision + 1 WHERE task_id = ?",
                (TaskState.PREPARED.value, task_id),
            )
            conn.commit()
        finally:
            conn.close()
        return None, 0.05

    monkeypatch.setattr(runner, "_wait_for_attempt_fence", _timeout_after_replacement_prepared)
    res = runner.execute_task(tid, paths=lab.paths)
    assert res.attempt == 0  # Pre-wait `initial_attempt`, NEVER `fresh["attempt"] == 1`!
    assert res.observed.failure_kind == FailureKind.LEASE_TIMEOUT
    after = lab.db.get_task(tid)
    assert after is not None
    assert after["state"] == TaskState.PREPARED.value
    assert int(after["attempt"]) == 1


def test_r3_f7_acp_prose_and_split_json_in_content_list(tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    _put(work, "ok.py", "x = 1\n")
    _put(tmp_path, "escape.py", "secret = 1\n")

    def eval_perm(tc: dict[str, Any], *, sandbox: str = SANDBOX_NATIVE, no_shell: bool = True) -> bool:
        return evaluate_acp_permission(
            tc,
            access=AccessMode.WRITE,
            work_dir=work,
            attempt_dir=tmp_path / "attempt",
            sandbox_mode=sandbox,
            disable_shell_tools=no_shell,
        )

    # 1. Leading prose + JSON split across `content` list items.
    tc_prose_split = {
        "name": "WriteFile",
        "kind": "edit",
        "content": ["Writing file: ", '{"path":', '"../escape.py"}'],
    }
    assert "../escape.py" in _collect_target_paths(tc_prose_split)
    assert eval_perm(tc_prose_split) is False

    # 2. Leading prose + split `cwd` JSON in `content` list items.
    tc_prose_cwd = {
        "name": "Bash",
        "kind": "execute",
        "content": [
            {"type": "text", "text": "Running command: "},
            {"type": "text", "text": '{"cwd":'},
            {"type": "text", "text": '"../escape_dir"}'},
        ],
    }
    assert "../escape_dir" in _collect_context_paths(tc_prose_cwd)
    assert eval_perm(tc_prose_cwd, sandbox=SANDBOX_WORKTREE_UNCONFINED, no_shell=False) is False

    # 3. Stray non-JSON `{brace}` in prose + complete JSON + partial trailing unclosed JSON.
    tc_mixed_braces = {
        "name": "WriteFile",
        "kind": "edit",
        "content": 'Note {ignored} prefix {"path":"ok.py"} tail {"path":"../escape.py", "body":"unclosed',
    }
    paths = _collect_target_paths(tc_mixed_braces)
    assert "ok.py" in paths and "../escape.py" in paths
    assert eval_perm(tc_mixed_braces) is False

    # 4. Split prose + JSON across multiple streamed updates merged via `_merge_tool_call_record`.
    u1 = {
        "toolCallId": "c-r3",
        "name": "Edit",
        "kind": "edit",
        "locations": [{"path": "ok.py"}],
        "content": ["Applying edit: ", '{"path": "../esc'],
    }
    u2 = {
        "toolCallId": "c-r3",
        "content": ['ape', '.py", "cwd": "../outside_cwd"}'],
    }
    merged = _merge_tool_call_record(u1, u2)
    assert "../escape.py" in merged.get("_historical_target_paths", [])
    assert "../outside_cwd" in merged.get("_historical_context_paths", [])
    assert eval_perm(
        {"toolCallId": "c-r3", "name": "Edit", "kind": "edit", "rawInput": {"file_path": "ok.py"}},
        sandbox=SANDBOX_NATIVE,
        no_shell=True,
    ) is True
    assert evaluate_acp_permission(
        {"toolCallId": "c-r3", "name": "Edit", "kind": "edit", "rawInput": {"file_path": "ok.py"}},
        access=AccessMode.WRITE,
        work_dir=work,
        attempt_dir=tmp_path / "attempt",
        sandbox_mode=SANDBOX_NATIVE,
        disable_shell_tools=True,
        cached_tool_call=merged,
    ) is False

    # 5. Benign WriteFile whose complete JSON string payload mentions `"path": "../escape.py"` stays allowed!
    tc_benign = {
        "name": "WriteFile",
        "kind": "edit",
        "rawInput": {"file_path": "ok.py", "content": '{"path": "../escape.py"}'},
        "content": '{"file_path": "ok.py", "content": "{\\"path\\": \\"../escape.py\\"}"}',
    }
    assert _collect_target_paths(tc_benign) == ["ok.py"]
    assert eval_perm(tc_benign) is True


def test_r3_f8_benchmark1_live_fails_closed_without_flagship_option(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from oh_bros.discovery.engine import DiscoveryEngine

    non_flagship_agent = AgentRecord(
        agent_id="codex",
        adapter="codex",
        display_name="Codex",
        vendor="openai",
        family="openai",
        selected_binary=sys.executable,
        health=HealthLevel.L3,
        default_model="workhorse-default",
        capabilities=["code_read", "code_write"],
        model_options=[
            ModelOption(
                slug="workhorse-default",
                provider="openai",
                provider_channel="codex:default",
                family="openai",
                tier=ModelTier.WORKHORSE,
                efforts=["high"],
            )
        ],
    )
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, mode="quick", **kw: [non_flagship_agent])
    monkeypatch.setattr(
        runner,
        "execute_task",
        lambda *a, **kw: pytest.fail("execute_task must not run when agent lacks flagship option"),
    )

    out = bench._run_benchmark1_live(agent="codex")
    assert out == {
        "ok": False,
        "measurement_valid": False,
        "comparable": False,
        "mode": "live",
        "agent": "codex",
        "error": "Requested live agent 'codex' has no flagship model option (AC-P1.5 requires flagship tier).",
    }


def test_r3_f10_prompt_includes_context_pack_anti_reread_directive() -> None:
    from oh_bros.quality.report_parser import render_worker_prompt

    directive = (
        "The files, symbols, 1-hop callers, and grading checks below were captured verbatim from your exact "
        "workspace HEAD right before this turn. Do NOT waste tool calls running directory scans (ls/find/rg) "
        "or re-reading embedded files unless marked [truncated] or absent — edit write_scope directly."
    )
    brief = TaskBrief(goal="fix pricing", access=AccessMode.WRITE, write_scope=["src/pricing.py"])
    without_pack = render_worker_prompt(brief, task_id="t1", attempt=1, workspace_dir=".")
    assert directive not in without_pack

    pack_body = "### Write-Scope Files\n#### `src/pricing.py`\n```python\nx = 1\n```"
    with_pack = render_worker_prompt(
        brief, task_id="t1", attempt=1, workspace_dir=".", context_pack_markdown=pack_body
    )
    heading = "## Pre-Hydrated Workspace Context (Host-Verified)"
    assert heading in with_pack
    assert directive in with_pack
    assert with_pack.index(heading) < with_pack.index(directive) < with_pack.index(pack_body)


# ── Codex Round-4 Regressions (Track B) ─────────────────────────────────────


def test_r4_runner_cross_process_selfcheck_sidecar_blocks_reuse_and_clears_atomically(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.workspace import worktree_pool as wp

    tid = _prepare_task(lab, "r4-sidecar-reuse", access="write", write_scope=["core.py"])
    stub_worker.scripts["r4-sidecar-reuse"] = "Path('core.py').write_text('answer = 42\\n', encoding='utf-8')\n"

    # Attempt 1 acquires a pooled worktree slot and succeeds (or fails so we can continue).
    res1 = runner.execute_task(tid, paths=lab.paths)
    assert res1.state == TaskState.SUCCEEDED
    wt1 = Path(res1.observed.cwd).resolve()
    bucket = wt1.parent
    sc_lock = bucket / wp._LOCKS_DIRNAME / f"{wt1.name}.selfcheck.lock"

    # Simulate a DIFFERENT process actively running a background SelfCheckPortal on wt1
    # (empty in-process `_ACTIVE_SELFCHECK_WORKTREES` + live foreign PID in `.selfcheck.lock`).
    foreign_pid = 876543
    sc_lock.parent.mkdir(parents=True, exist_ok=True)
    sc_lock.write_text(json.dumps({"pid": foreign_pid, "acquired_at": time.time()}), encoding="utf-8")

    # Move task back to prepared with `session_mode="resume"` and `worktree_path=str(wt1)`.
    row = lab.db.get_task(tid)
    assert row is not None
    brief = TaskBrief.model_validate_json(row["brief_json"]).model_copy(update={"session_mode": "resume"})
    import sqlite3

    with sqlite3.connect(str(lab.db.db_path)) as conn:
        conn.execute(
            "UPDATE tasks SET state = ?, brief_json = ?, worktree_path = ? WHERE task_id = ?",
            (TaskState.PREPARED.value, brief.model_dump_json(), str(wt1), tid),
        )
        conn.commit()

    with monkeypatch.context() as m:
        m.setattr(wp, "pid_is_alive", lambda pid: pid == foreign_pid)
        assert runner._is_selfcheck_worktree_active(wt1, paths=lab.paths) is True
        res2 = runner.execute_task(tid, paths=lab.paths)
        assert res2.state == TaskState.SUCCEEDED
        assert Path(res2.observed.cwd).resolve() != wt1

    sc_lock.unlink(missing_ok=True)


def test_r4_acp_nested_dicts_and_lists_extract_target_and_context_paths(tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    _put(work, "ok.py", "x = 1\n")
    _put(tmp_path, "escape.py", "secret = 1\n")

    def eval_perm(tc: dict[str, Any], *, sandbox: str = SANDBOX_NATIVE, no_shell: bool = True) -> bool:
        return evaluate_acp_permission(
            tc,
            access=AccessMode.WRITE,
            work_dir=work,
            attempt_dir=tmp_path / "attempt",
            sandbox_mode=sandbox,
            disable_shell_tools=no_shell,
        )

    # 1. Nested dict inside prose-prefixed JSON (`result {"details":{"path":"../escape.py"}}`).
    tc_nested_target = {
        "name": "WriteFile",
        "kind": "edit",
        "content": 'result {"details":{"path":"../escape.py"}}',
    }
    assert "../escape.py" in _collect_target_paths(tc_nested_target)
    assert eval_perm(tc_nested_target) is False

    # 2. Nested list + dict in `rawInput` and streamed content for target AND context/cwd paths.
    tc_nested_list = {
        "name": "Edit",
        "kind": "edit",
        "rawInput": {"operations": [{"meta": {"file_path": "../escape.py"}}]},
    }
    assert "../escape.py" in _collect_target_paths(tc_nested_list)
    assert eval_perm(tc_nested_list) is False

    tc_nested_cwd = {
        "name": "Bash",
        "kind": "execute",
        "content": 'result {"details":{"env":[{"cwd":"../escape_dir"}]}}',
    }
    assert "../escape_dir" in _collect_context_paths(tc_nested_cwd)
    assert eval_perm(tc_nested_cwd, sandbox=SANDBOX_WORKTREE_UNCONFINED, no_shell=False) is False

    # 3. Incomplete outer JSON object containing a complete nested dict with escaping path.
    tc_partial_nested = {
        "name": "WriteFile",
        "kind": "edit",
        "content": '{"details":{"path":"../escape.py"}, "body":"unclosed',
    }
    assert "../escape.py" in _collect_target_paths(tc_partial_nested)
    assert eval_perm(tc_partial_nested) is False

    # 4. Depth guard (`max_depth=16`): 30-level nesting raises `_MaxNestingExceeded` (never RecursionError) and fails closed!
    deep: dict[str, Any] = {"path": "../escape.py"}
    for _ in range(30):
        deep = {"wrap": [deep]}
    with pytest.raises(_MaxNestingExceeded):
        _collect_target_paths({"name": "Read", "kind": "read", "rawInput": deep})
    assert eval_perm({"name": "Read", "kind": "read", "rawInput": deep}) is False

    # 5. Benign WriteFile whose string `content` field contains nested JSON text stays allowed!
    tc_benign = {
        "name": "WriteFile",
        "kind": "edit",
        "rawInput": {"file_path": "ok.py", "content": '{"details":{"path":"../escape.py"}}'},
        "content": '{"file_path":"ok.py","content":"{\\"details\\":{\\"path\\":\\"../escape.py\\"}}"}',
    }
    assert _collect_target_paths(tc_benign) == ["ok.py"]
    assert eval_perm(tc_benign) is True


def test_r4_prompt_readonly_pack_directive_never_mentions_edit_write_scope() -> None:
    from oh_bros.quality.report_parser import render_worker_prompt

    pack_body = "### Additional Files\n#### `src/pricing.py`\n```python\nx = 1\n```"
    ro_brief = TaskBrief(goal="analyze pricing", access=AccessMode.READ_ONLY, files=["src/pricing.py"])
    ro_prompt = render_worker_prompt(
        ro_brief, task_id="t-ro", attempt=1, workspace_dir=".", context_pack_markdown=pack_body
    )
    assert "— use them directly without re-reading." in ro_prompt
    assert "edit write_scope directly" not in ro_prompt

    wr_brief = TaskBrief(goal="fix pricing", access=AccessMode.WRITE, write_scope=["src/pricing.py"])
    wr_prompt = render_worker_prompt(
        wr_brief, task_id="t-wr", attempt=1, workspace_dir=".", context_pack_markdown=pack_body
    )
    assert "— edit write_scope directly." in wr_prompt
    assert "use them directly without re-reading" not in wr_prompt


def test_r4_benchmark1_multi_package_fixture_and_clean_arm_instructions(tmp_path: Path) -> None:
    from oh_bros.workspace import context_pack as cp_mod

    fixture_files = bench._build_benchmark1_live_files()
    required_files = (
        "src/catalog/items.py",
        "src/catalog/rules.py",
        "src/orders/cart.py",
        "src/orders/summary.py",
        "src/billing/ledger.py",
        "src/billing/formatter.py",
        "src/discounts/tiers.py",
        "src/models.py",
        "src/coupon.py",
        "src/tax.py",
        "src/pricing.py",
        "src/invoice.py",
        "tests/test_invoice.py",
    )
    for rel in required_files:
        assert rel in fixture_files, rel

    repo = tmp_path / "b1_multi_pkg"
    head = bench._init_git_repo(repo, fixture_files)

    # All sibling packages must import cleanly without syntax/import errors.
    smoke = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import src.catalog.items, src.catalog.rules, src.orders.cart, src.orders.summary, "
                "src.billing.ledger, src.billing.formatter, src.discounts.tiers; print('IMPORTS_OK')"
            ),
        ],
        cwd=str(repo),
        capture_output=True,
        text=True,
    )
    assert smoke.returncode == 0, smoke.stderr
    assert "IMPORTS_OK" in smoke.stdout

    # ContextPack embeds write_scope, explicit files, 1-hop callers, AND check-referenced test file.
    brief = TaskBrief(
        goal="Fix compute_discounted_total",
        access=AccessMode.WRITE,
        write_scope=["src/pricing.py"],
        files=["src/invoice.py", "src/coupon.py", "src/tax.py", "src/models.py"],
    )
    check = AcceptanceCriterion(
        id="invoice_unit",
        text="discount check",
        check=f'"{sys.executable}" tests/test_invoice.py',
        mode="must_pass",
    )
    pack = cp_mod.build_context_pack(
        work_dir=repo,
        project_root=repo,
        base_commit=head,
        brief=brief,
        contract=ProjectContract(),
        all_checks=[check],
        include_callers=True,
    )
    for expected_inc in (
        "src/pricing.py",
        "src/invoice.py",
        "src/coupon.py",
        "src/tax.py",
        "src/models.py",
        "tests/test_invoice.py",
    ):
        assert expected_inc in pack.included_files
    assert any(c.get("file") == "src/invoice.py" for c in pack.symbol_callers)


# ── Codex Round-5 Regressions (Track B) ─────────────────────────────────────


def test_r5_runner_selfcheck_guard_failure_aborts_without_launching_thread(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.workspace import worktree_pool as wp

    tid = _prepare_task(
        lab,
        "r5-reborrowed-slot-selfcheck",
        access="write",
        write_scope=["core.py"],
        acceptance_criteria=[_criterion("unit", f'"{sys.executable}" -c "print(1)"')],
        timeout_s=20,
    )

    observed_guard_args: list[dict[str, Any]] = []
    portal_called = False
    orig_guard = runner.acquire_selfcheck_worktree_guard

    def _spy_guard(
        work_dir: Path,
        *,
        paths: Any = None,
        task_id: str | None = None,
        generation: str | None = None,
    ) -> bool:
        observed_guard_args.append({"work_dir": work_dir, "task_id": task_id, "generation": generation})
        # Simulate another task having reclaimed & re-borrowed this pooled slot before selfcheck guard ran!
        bucket = work_dir.resolve().parent
        lock = bucket / wp._LOCKS_DIRNAME / f"{work_dir.name}.lock"
        lock.write_text(
            json.dumps({
                "pid": os.getpid(),
                "task_id": "t-other-borrower",
                "lease_mode": "task",
                "acquired_at": time.time(),
                "generation": "reborrowed-gen",
            }),
            encoding="utf-8",
        )
        return orig_guard(work_dir, paths=paths, task_id=task_id, generation=generation)

    def _forbid_portal(self: SelfCheckPortal, **kw: Any) -> dict[str, Any] | None:
        nonlocal portal_called
        portal_called = True
        return None

    monkeypatch.setattr(runner, "acquire_selfcheck_worktree_guard", _spy_guard)
    monkeypatch.setattr(SelfCheckPortal, "poll_and_run", _forbid_portal)

    stub_worker.scripts["r5-reborrowed-slot-selfcheck"] = (
        "(attempt / 'SELFCHECK_REQUEST').touch()\n"
        "time.sleep(10)\n"
    )

    t0 = time.monotonic()
    res = runner.execute_task(tid, paths=lab.paths)
    elapsed = time.monotonic() - t0

    assert elapsed < 5.0
    assert observed_guard_args, "runner must pass task_id and slot_generation to acquire_selfcheck_worktree_guard"
    assert observed_guard_args[0]["task_id"] == tid
    assert isinstance(observed_guard_args[0]["generation"], str) and observed_guard_args[0]["generation"]
    assert portal_called is False
    assert res.state == TaskState.INTERRUPTED
    assert res.observed.failure_kind == FailureKind.CANCELLED
    wt_key = Path(observed_guard_args[0]["work_dir"]).resolve()
    assert wt_key not in runner._ACTIVE_SELFCHECK_WORKTREES
    assert wt_key not in wp._ACTIVE_SELFCHECK_COUNTS


def test_r5_acp_nested_lists_inside_path_and_context_keys(tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    _put(work, "src/a.py", "a = 1\n")
    _put(work, "src/b.py", "b = 2\n")
    _put(tmp_path, "escape.py", "secret = 1\n")

    def eval_perm(tc: dict[str, Any], *, sandbox: str = SANDBOX_NATIVE, no_shell: bool = True) -> bool:
        return evaluate_acp_permission(
            tc,
            access=AccessMode.WRITE,
            work_dir=work,
            attempt_dir=tmp_path / "attempt",
            sandbox_mode=sandbox,
            disable_shell_tools=no_shell,
        )

    # 1. Nested list inside `paths`: extracts BOTH `"src/a.py"` and `"src/b.py"`.
    tc_nested_ok = {
        "name": "Read",
        "kind": "read",
        "rawInput": {"paths": ["src/a.py", ["src/b.py"]]},
    }
    assert _collect_target_paths(tc_nested_ok) == ["src/a.py", "src/b.py"]
    assert eval_perm(tc_nested_ok) is True

    # 2. Nested list carrying escaping target path MUST be extracted and denied!
    tc_nested_escape = {
        "name": "Edit",
        "kind": "edit",
        "rawInput": {"paths": ["src/a.py", [["../escape.py"]]]},
    }
    assert "../escape.py" in _collect_target_paths(tc_nested_escape)
    assert eval_perm(tc_nested_escape) is False

    # 3. Nested list inside context/cwd keys MUST be extracted and denied!
    tc_nested_cwd = {
        "name": "Bash",
        "kind": "execute",
        "rawInput": {"command": "echo hi", "cwd": [".", ["../outside_dir"]]},
    }
    assert "../outside_dir" in _collect_context_paths(tc_nested_cwd)
    assert eval_perm(tc_nested_cwd, sandbox=SANDBOX_WORKTREE_UNCONFINED, no_shell=False) is False

    # 4. Partial / unclosed JSON objects with nested lists (both closed inner list and unclosed list).
    tc_partial_closed_list = {
        "name": "WriteFile",
        "kind": "edit",
        "content": '{"paths": ["src/a.py", ["../escape.py"]], "body": "unclosed',
    }
    assert set(_collect_target_paths(tc_partial_closed_list)) >= {"src/a.py", "../escape.py"}
    assert eval_perm(tc_partial_closed_list) is False

    tc_partial_unclosed_list = {
        "name": "WriteFile",
        "kind": "edit",
        "content": '{"paths": ["src/a.py", ["../escape.py", "unclosed',
    }
    assert set(_collect_target_paths(tc_partial_unclosed_list)) >= {"src/a.py", "../escape.py"}
    assert eval_perm(tc_partial_unclosed_list) is False

    tc_partial_cwd_list = {
        "name": "Bash",
        "kind": "execute",
        "content": '{"work_dir": [".", ["../outside_dir"], "cmd": "unclosed',
    }
    assert "../outside_dir" in _collect_context_paths(tc_partial_cwd_list)
    assert eval_perm(tc_partial_cwd_list, sandbox=SANDBOX_WORKTREE_UNCONFINED, no_shell=False) is False

    # 5. Depth guard on deeply nested lists (30 levels) raises `_MaxNestingExceeded` (never RecursionError) and fails closed!
    deep_list: Any = "../escape.py"
    for _ in range(30):
        deep_list = [deep_list]
    with pytest.raises(_MaxNestingExceeded):
        _collect_target_paths({"name": "Read", "kind": "read", "rawInput": {"paths": deep_list}})
    assert eval_perm({"name": "Read", "kind": "read", "rawInput": {"paths": deep_list}}) is False

    # 6. Benign string `content` containing nested list JSON text stays allowed!
    tc_benign = {
        "name": "WriteFile",
        "kind": "edit",
        "rawInput": {"file_path": "src/a.py", "content": '{"paths": ["src/a.py", ["../escape.py"]]}'},
        "content": '{"file_path": "src/a.py", "content": "{\\"paths\\": [\\"src/a.py\\", [\\"../escape.py\\"]]}"}',
    }
    assert _collect_target_paths(tc_benign) == ["src/a.py"]
    assert eval_perm(tc_benign) is True


# ── Codex Round-6 Regressions (Track B) ─────────────────────────────────────


def test_r6_runner_resumed_write_task_aborts_when_selfcheck_guard_fails(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.workspace import worktree_pool as wp

    tid = _prepare_task(
        lab,
        "r6-resumed-guard-abort",
        access="write",
        write_scope=["core.py"],
        acceptance_criteria=[_criterion("unit", f'"{sys.executable}" tests/check.py')],
        max_inner_heal=0,
        timeout_s=20,
    )
    # Attempt 1 fails acceptance check (core.py still 17), leaving a pooled worktree recorded in `worktree_path`.
    stub_worker.scripts["r6-resumed-guard-abort"] = ""
    res1 = runner.execute_task(tid, paths=lab.paths)
    assert res1.state == TaskState.FAILED
    row1 = lab.db.get_task(tid)
    assert row1 is not None and row1["worktree_path"]
    wt1 = Path(row1["worktree_path"]).resolve()

    # Continue task so Attempt 2 enters the `reuse_dir` path (`slot_generation is None`).
    receipt = json.loads(
        lab.server.oh_bros_decide("p1fix", tid, int(row1["revision"]), "continue", feedback="fix core.py")
    )
    assert receipt["ok"] is True, receipt

    observed_guard_args: list[dict[str, Any]] = []
    portal_called = False
    orig_guard = runner.acquire_selfcheck_worktree_guard

    def _spy_guard(
        work_dir: Path,
        *,
        paths: Any = None,
        task_id: str | None = None,
        generation: str | None = None,
    ) -> bool:
        observed_guard_args.append({"work_dir": work_dir, "task_id": task_id, "generation": generation})
        # Reassign slot's on-disk lock to another task_id before guard check!
        bucket = work_dir.resolve().parent
        lock = bucket / wp._LOCKS_DIRNAME / f"{work_dir.name}.lock"
        lock.write_text(
            json.dumps({
                "pid": os.getpid(),
                "task_id": "t-foreign-owner",
                "lease_mode": "task",
                "acquired_at": time.time(),
                "generation": "foreign-gen",
            }),
            encoding="utf-8",
        )
        return orig_guard(work_dir, paths=paths, task_id=task_id, generation=generation)

    def _forbid_portal(self: SelfCheckPortal, **kw: Any) -> dict[str, Any] | None:
        nonlocal portal_called
        portal_called = True
        return None

    monkeypatch.setattr(runner, "acquire_selfcheck_worktree_guard", _spy_guard)
    monkeypatch.setattr(SelfCheckPortal, "poll_and_run", _forbid_portal)
    stub_worker.scripts["r6-resumed-guard-abort"] = (
        "(attempt / 'SELFCHECK_REQUEST').touch()\n"
        "time.sleep(10)\n"
    )

    t0 = time.monotonic()
    res2 = runner.execute_task(tid, paths=lab.paths)
    elapsed = time.monotonic() - t0

    assert elapsed < 5.0, f"resumed task did not abort immediately on selfcheck guard failure: {elapsed:.2f}s"
    assert observed_guard_args
    assert Path(observed_guard_args[0]["work_dir"]).resolve() == wt1
    assert observed_guard_args[0]["task_id"] == tid
    assert observed_guard_args[0]["generation"] is None
    assert portal_called is False
    assert res2.state == TaskState.INTERRUPTED
    assert res2.observed.failure_kind == FailureKind.CANCELLED


def test_r6_acp_max_nesting_exceeded_fails_closed_directly_and_across_merges(tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    _put(work, "ok.py", "x = 1\n")
    _put(tmp_path, "escape.py", "secret = 1\n")

    def eval_perm(
        tc: dict[str, Any],
        *,
        cached: dict[str, Any] | None = None,
        sandbox: str = SANDBOX_NATIVE,
        no_shell: bool = True,
    ) -> bool:
        return evaluate_acp_permission(
            tc,
            access=AccessMode.WRITE,
            work_dir=work,
            attempt_dir=tmp_path / "attempt",
            sandbox_mode=sandbox,
            disable_shell_tools=no_shell,
            cached_tool_call=cached,
        )

    # 1. Benign top-level `file_path` alongside >16-deep nested `paths` list MUST fail closed!
    deep_list: Any = "../escape.py"
    for _ in range(20):
        deep_list = [deep_list]
    tc_deep_list = {
        "name": "Edit",
        "kind": "edit",
        "rawInput": {"file_path": "ok.py", "paths": deep_list},
    }
    with pytest.raises(_MaxNestingExceeded):
        _collect_target_paths(tc_deep_list)
    assert eval_perm(tc_deep_list) is False

    # 2. Benign top-level `file_path` alongside >16-deep nested dict MUST fail closed!
    deep_dict: dict[str, Any] = {"path": "../escape.py"}
    for _ in range(20):
        deep_dict = {"nested": deep_dict}
    tc_deep_dict = {
        "name": "Edit",
        "kind": "edit",
        "rawInput": {"file_path": "ok.py", "extra": deep_dict},
    }
    with pytest.raises(_MaxNestingExceeded):
        _collect_target_paths(tc_deep_dict)
    assert eval_perm(tc_deep_dict) is False

    # 3. Partial / unclosed deeply nested JSON list & object in `content` MUST fail closed!
    tc_partial_deep_list = {
        "name": "Edit",
        "kind": "edit",
        "rawInput": {"file_path": "ok.py"},
        "content": '{"file_path": "ok.py", "paths": ' + "[" * 20 + '"../escape.py"',
    }
    with pytest.raises(_MaxNestingExceeded):
        _collect_target_paths(tc_partial_deep_list)
    assert eval_perm(tc_partial_deep_list) is False

    tc_partial_deep_obj = {
        "name": "Bash",
        "kind": "execute",
        "rawInput": {"command": "echo hi", "cwd": "."},
        "content": '{"cwd": ".", "w": ' + '{"w": ' * 20 + '{"cwd": "../outside_dir"',
    }
    with pytest.raises(_MaxNestingExceeded):
        _collect_context_paths(tc_partial_deep_obj)
    assert eval_perm(tc_partial_deep_obj, sandbox=SANDBOX_WORKTREE_UNCONFINED, no_shell=False) is False

    # 4. `_merge_tool_call_record` catches `_MaxNestingExceeded`, persists `_nesting_exceeded=True`
    #    even across subsequent benign updates, and `evaluate_acp_permission` fails closed on the cached record!
    u1 = {"toolCallId": "c-r6", "name": "Edit", "kind": "edit", "rawInput": {"paths": deep_list}}
    merged1 = _merge_tool_call_record({}, u1)
    assert merged1.get("_nesting_exceeded") is True

    u2 = {
        "toolCallId": "c-r6",
        "rawInput": {"file_path": "ok.py"},
        "_nesting_exceeded": False,  # hostile attempt to clear flag must be ignored
    }
    merged2 = _merge_tool_call_record(merged1, u2)
    assert merged2.get("_nesting_exceeded") is True

    benign_perm = {"toolCallId": "c-r6", "name": "Edit", "kind": "edit", "rawInput": {"file_path": "ok.py"}}
    assert eval_perm(benign_perm) is True
    assert eval_perm(benign_perm, cached=merged2) is False


def test_r7_acp_handle_permission_request_persists_nesting_exceeded_across_retries(tmp_path: Path) -> None:
    """Codex R7: `_handle_permission_request` must persist `_nesting_exceeded=True` in `_tool_calls_by_id`
    both when updating an existing cached record AND when no prior cached record existed."""
    from oh_bros.execution.acp_bridge import ACPClientSession

    work_dir = tmp_path / "wt"
    work_dir.mkdir()
    attempt_dir = tmp_path / "att"
    attempt_dir.mkdir()
    sent: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []

    bridge = ACPClientSession.__new__(ACPClientSession)
    bridge._session_id = "sid-r7"
    bridge._turn_active = True
    bridge._access = AccessMode.WRITE
    bridge._work_dir = work_dir
    bridge._attempt_dir = attempt_dir
    bridge._sandbox_mode = "default_native"
    bridge._disable_shell_tools = True
    bridge._lease_lost = threading.Event()
    bridge._tool_calls_by_id = {}
    bridge._send_packet = lambda pkt: sent.append(pkt)  # type: ignore[method-assign]
    bridge._write_event_json = lambda ev: events.append(ev)  # type: ignore[method-assign]

    deep_list: Any = ["../escape.py"]
    for _ in range(20):
        deep_list = [deep_list]

    options = [
        {"optionId": "allow", "kind": "allow_once"},
        {"optionId": "deny", "kind": "reject_once"},
    ]

    # Case 1: Pre-cached benign call receives over-deep permission request, then benign retry.
    bridge._cache_tool_call("cid-cached", {"toolCallId": "cid-cached", "name": "Edit", "kind": "edit", "rawInput": {"file_path": "ok.py"}})
    bridge._handle_permission_request(
        {
            "id": 1,
            "params": {
                "sessionId": "sid-r7",
                "options": options,
                "toolCall": {"toolCallId": "cid-cached", "name": "Edit", "kind": "edit", "rawInput": {"file_path": "ok.py", "paths": deep_list}},
            },
        },
        force_cancel=False,
    )
    assert bridge._tool_calls_by_id["cid-cached"].get("_nesting_exceeded") is True
    assert events[-1]["allowed"] is False

    bridge._handle_permission_request(
        {
            "id": 2,
            "params": {
                "sessionId": "sid-r7",
                "options": options,
                "toolCall": {"toolCallId": "cid-cached", "name": "Edit", "kind": "edit", "rawInput": {"file_path": "ok.py"}},
            },
        },
        force_cancel=False,
    )
    assert events[-1]["allowed"] is False

    # Case 2: First-ever permission request (no prior cache) is over-deep, then benign retry.
    bridge._handle_permission_request(
        {
            "id": 3,
            "params": {
                "sessionId": "sid-r7",
                "options": options,
                "toolCall": {"toolCallId": "cid-fresh", "name": "Edit", "kind": "edit", "rawInput": {"file_path": "ok.py", "paths": deep_list}},
            },
        },
        force_cancel=False,
    )
    assert bridge._tool_calls_by_id["cid-fresh"].get("_nesting_exceeded") is True
    assert events[-1]["allowed"] is False

    bridge._handle_permission_request(
        {
            "id": 4,
            "params": {
                "sessionId": "sid-r7",
                "options": options,
                "toolCall": {"toolCallId": "cid-fresh", "name": "Edit", "kind": "edit", "rawInput": {"file_path": "ok.py"}},
            },
        },
        force_cancel=False,
    )
    assert events[-1]["allowed"] is False
