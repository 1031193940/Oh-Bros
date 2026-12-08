"""Regression tests for all Round-1 cross-family blind review findings on Oh-Bros v0.5 Phase 0."""

from __future__ import annotations

import json
import os
import sqlite3
import stat
import subprocess
import sys
import threading
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from functools import wraps
from pathlib import Path
from unittest.mock import Mock

import pytest

from oh_bros import hooks_cmd, mcp_server, runner
from oh_bros.adapters.base import NormalizedEvent
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    AgentRecord,
    ClaimedReport,
    ModelOption,
    ObservedReport,
    TaskBrief,
    TaskExecutionResult,
    TaskState,
    VerificationCheckResult,
)
from oh_bros.execution import acp_bridge as acp
from oh_bros.paths import resolve_paths
from oh_bros.quality import baseline as baseline_mod
from oh_bros.quality import blind_review as review_mod
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.hydrate import HydrationResult
from oh_bros.workspace.project_contract import ProjectContract, VerificationConfig

RUN = "r-review-reg"


@pytest.fixture(autouse=True)
def isolated_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, _hermetic_oh_bros_env) -> None:
    for key in (
        "HOME",
        "USERPROFILE",
        "APPDATA",
        "LOCALAPPDATA",
        "DSH_HOME",
        "CODEX_HOME",
        "XDG_CONFIG_HOME",
        "XDG_CACHE_HOME",
    ):
        monkeypatch.setenv(key, str(tmp_path))
    monkeypatch.delenv("OH_BROS_SUBAGENT", raising=False)
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True)


def _init_repo(repo: Path, files: dict[str, str]) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init")
    for rel, content in files.items():
        target = repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-m", "seed")
    return _git(repo, "rev-parse", "HEAD").stdout.decode("ascii").strip()


def _record_external_review(db: Ledger, repo: Path, *, created_at: str, verdict: str = "pass") -> str:
    row, _ = db.prepare_task(
        run_id=RUN,
        request_id=f"rev-{created_at}",
        project_root=str(repo),
        brief=TaskBrief(goal="External review", role="verify_review", review_target="workspace_diff"),
        agent_id="codex",
        family="openai",
        model="gpt-5",
        effort="high",
    )
    tid = str(row["task_id"])
    obs = {
        "agent_id": "codex",
        "family": "openai",
        "cwd": str(repo),
        "duration_s": 1.0,
        "exit_code": 0,
        "review_verdict": verdict,
        "review_target": "workspace_diff",
    }
    res_json = json.dumps(
        {
            "run_id": RUN,
            "task_id": tid,
            "attempt": 1,
            "state": "succeeded",
            "observed": obs,
            "claimed": {"status": "done", "summary": "reviewed"},
        }
    )
    with closing(sqlite3.connect(db.db_path)) as conn, conn:
        conn.execute(
            "UPDATE tasks SET state='succeeded', created_at=?, updated_at=?, result_json=? WHERE task_id=?",
            (created_at, created_at, res_json, tid),
        )
    return tid


# ── Findings 1, 2, 3: hooks_cmd Stop gate hardening ─────────────────────────


def test_f01_mixed_tool_and_shell_edit_blocks_stop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from oh_bros.discovery.engine import DiscoveryEngine

    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *a, **kw: [])

    # Subcase A: 1-line tool edit followed by 1-line shell write to a second core file.
    repo_a = tmp_path / "repo_a"
    _init_repo(repo_a, {"a.py": "a = 1\n", "b.py": "b = 1\n"})
    payload_a = {"workspaceRoot": str(repo_a), "conversationId": "mixed-a"}
    (repo_a / "a.py").write_text("a = 2\n", encoding="utf-8")
    hooks_cmd.handle_post_tool({**payload_a, "toolCall": {"name": "edit_file", "args": {"Path": "a.py"}}})
    (repo_a / "b.py").write_text("b = 2\n", encoding="utf-8")
    assert hooks_cmd.handle_stop(payload_a)["decision"] == "continue"

    # Subcase B: SessionStart on clean repo -> shell untracked core file -> 1-line tool edit.
    repo_b = tmp_path / "repo_b"
    _init_repo(repo_b, {"a.py": "a = 1\n"})
    payload_b = {"workspaceRoot": str(repo_b), "conversationId": "mixed-b"}
    hooks_cmd.handle_session_start(payload_b)
    (repo_b / "config.yaml").write_text("strict: true\n", encoding="utf-8")
    (repo_b / "a.py").write_text("a = 2\n", encoding="utf-8")
    hooks_cmd.handle_post_tool({**payload_b, "toolCall": {"name": "edit_file", "args": {"Path": "a.py"}}})
    assert hooks_cmd.handle_stop(payload_b)["decision"] == "continue"


def test_f02_post_review_shell_write_and_delete_invalidate_stale_pass(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo, {"a.py": "a = 1\n", "b.py": "b = 1\n"})
    payload = {"workspaceRoot": str(repo), "conversationId": "freshness"}

    t1 = datetime.now(timezone.utc) - timedelta(seconds=120)
    t2 = t1 + timedelta(seconds=60)
    t3 = t2 + timedelta(seconds=30)

    (repo / "a.py").write_text("a = 2\n", encoding="utf-8")
    (repo / "b.py").write_text("b = 2\n", encoding="utf-8")
    os.utime(repo / "a.py", (t1.timestamp(), t1.timestamp()))
    os.utime(repo / "b.py", (t1.timestamp(), t1.timestamp()))

    for rel in ("a.py", "b.py"):
        hooks_cmd.handle_post_tool({**payload, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})
    session_file = resolve_paths().data_dir / "hook_sessions" / "freshness.json"
    state = json.loads(session_file.read_text(encoding="utf-8"))
    state["started_at"] = t1.isoformat()
    state["last_edit_at"] = t1.isoformat()
    session_file.write_text(json.dumps(state), encoding="utf-8")

    db = Ledger(resolve_paths().db_path)
    _record_external_review(db, repo, created_at=t2.isoformat())
    assert hooks_cmd.handle_stop(payload)["decision"] == "allow"

    # Post-review shell modification of tracked core file invalidates stale pass.
    (repo / "b.py").write_text("b = 3\n", encoding="utf-8")
    os.utime(repo / "b.py", (t3.timestamp(), t3.timestamp()))
    assert hooks_cmd.handle_stop(payload)["decision"] == "continue"

    # Reset block count and mtime -> passes again; then post-review deletion of tracked file invalidates pass.
    state = json.loads(session_file.read_text(encoding="utf-8"))
    state["stop_review_blocks"] = 0
    session_file.write_text(json.dumps(state), encoding="utf-8")
    os.utime(repo / "b.py", (t1.timestamp(), t1.timestamp()))
    assert hooks_cmd.handle_stop(payload)["decision"] == "allow"

    (repo / "a.py").unlink()
    assert hooks_cmd.handle_stop(payload)["decision"] == "continue"


def test_f03_git_scan_failure_and_timeout_fail_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo, {"a.py": "a = 1\n"})
    payload = {"workspaceRoot": str(repo), "conversationId": "git-fail-closed"}
    hooks_cmd.handle_post_tool({**payload, "toolCall": {"name": "run_command", "args": {"command": "echo hi"}}})

    real_run = hooks_cmd._run_git_stop

    def timeout_on_status(cwd: Path, args: list[str]) -> subprocess.CompletedProcess[str]:
        if "status" in args:
            raise subprocess.TimeoutExpired(["git", *args], hooks_cmd._STOP_GIT_TIMEOUT_S)
        return real_run(cwd, args)

    monkeypatch.setattr(hooks_cmd, "_run_git_stop", timeout_on_status)
    assert hooks_cmd._discover_dirty_core_files(str(repo)) == ([], False)
    assert hooks_cmd.handle_stop(payload)["decision"] == "continue"

    def error_on_status(cwd: Path, args: list[str]) -> subprocess.CompletedProcess[str]:
        if "status" in args:
            return subprocess.CompletedProcess(["git", *args], 128, "", "fatal: index locked")
        return real_run(cwd, args)

    monkeypatch.setattr(hooks_cmd, "_run_git_stop", error_on_status)
    assert hooks_cmd._discover_dirty_core_files(str(repo)) == ([], False)
    assert hooks_cmd.handle_stop(payload)["decision"] == "continue"

    # Non-git directory stays clean and allows Stop without invoking git.
    plain = tmp_path / "plain"
    plain.mkdir()
    assert hooks_cmd._discover_dirty_core_files(str(plain)) == ([], True)
    plain_payload = {"workspaceRoot": str(plain), "conversationId": "non-git"}
    assert hooks_cmd.handle_stop(plain_payload)["decision"] == "allow"


# ── Finding 4: Inherited allowlisted env + per-data-dir HMAC key ────────────


def test_f04_inherited_env_precedence_and_per_dir_hmac_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert not hasattr(baseline_mod, "_BASELINE_ENV_HMAC_KEY")

    repo = tmp_path / "repo"
    base_commit = _init_repo(repo, {"app.py": "x = 1\n"})

    # Precedence: os.environ (minus ENV_SELECTION_KEYS) < extra_env < .env
    monkeypatch.setenv("HOST_ONLY", "from-host")
    monkeypatch.setenv("OVERRIDDEN_BY_EXTRA", "from-host")
    monkeypatch.setenv("OVERRIDDEN_BY_DOTENV", "from-host")
    monkeypatch.setenv("PYTHONPATH", "/should/be/dropped")
    (repo / ".env").write_text("OVERRIDDEN_BY_DOTENV=from-dotenv\n", encoding="utf-8")

    eff = baseline_mod.effective_allowlist_env(
        repo,
        ["HOST_ONLY", "OVERRIDDEN_BY_EXTRA", "OVERRIDDEN_BY_DOTENV", "PYTHONPATH", "PYTHONUTF8"],
        extra_env={"OVERRIDDEN_BY_EXTRA": "from-extra", "OVERRIDDEN_BY_DOTENV": "from-extra"},
    )
    assert eff == {
        "HOST_ONLY": "from-host",
        "OVERRIDDEN_BY_EXTRA": "from-extra",
        "OVERRIDDEN_BY_DOTENV": "from-dotenv",
        "PYTHONUTF8": "1",
    }

    # Changing inherited host env variable invalidates ensure_baseline cache (no .env needed!).
    (repo / ".env").unlink()
    contract = ProjectContract(verification=VerificationConfig(env_allowlist=["HOST_ONLY"]))
    ac = AcceptanceCriterion(
        id="env_check",
        text="env check",
        check=f'"{sys.executable}" -c "import os, sys; sys.exit(0 if os.environ.get(\'HOST_ONLY\') == \'v1\' else 1)"',
        mode="must_pass",
    )
    db = Ledger(resolve_paths().db_path)

    monkeypatch.setenv("HOST_ONLY", "v1")
    r1 = baseline_mod.ensure_baseline(
        ledger=db, project_root=repo, base_commit=base_commit, baseline_cwd=repo, checks=[ac], contract=contract
    )
    assert r1["env_check"]["exit_code"] == 0

    monkeypatch.setenv("HOST_ONLY", "v2")
    r2 = baseline_mod.ensure_baseline(
        ledger=db, project_root=repo, base_commit=base_commit, baseline_cwd=repo, checks=[ac], contract=contract
    )
    assert r2["env_check"]["exit_code"] == 1

    # Per-data-dir 32-byte key file is persisted, deterministic across cache clears, and distinct per data_dir.
    dir_a = tmp_path / "data_a"
    dir_b = tmp_path / "data_b"
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(dir_a))
    k_a1 = baseline_mod.baseline_cache_key(ac, contract, project_root=repo, effective_env={"HOST_ONLY": "s"})
    key_file_a = dir_a / ".baseline_hmac_key"
    assert key_file_a.is_file() and len(key_file_a.read_bytes()) == 32
    if os.name != "nt":
        assert stat.S_IMODE(key_file_a.stat().st_mode) == 0o600

    baseline_mod._HMAC_KEY_CACHE.clear()
    k_a2 = baseline_mod.baseline_cache_key(ac, contract, project_root=repo, effective_env={"HOST_ONLY": "s"})
    assert k_a1 == k_a2

    monkeypatch.setenv("OH_BROS_DATA_DIR", str(dir_b))
    k_b = baseline_mod.baseline_cache_key(ac, contract, project_root=repo, effective_env={"HOST_ONLY": "s"})
    assert (dir_b / ".baseline_hmac_key").is_file()
    assert k_b != k_a1

    # Unwritable data_dir (points to an existing regular file) falls back cleanly and deterministically.
    unwritable = tmp_path / "not_a_dir"
    unwritable.write_text("file", encoding="utf-8")
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(unwritable))
    k_u1 = baseline_mod.baseline_cache_key(ac, contract, project_root=repo, effective_env={"HOST_ONLY": "s"})
    k_u2 = baseline_mod.baseline_cache_key(ac, contract, project_root=repo, effective_env={"HOST_ONLY": "s"})
    assert k_u1 == k_u2


# ── Findings 5 & 6: ACP final configOptions verification & true ttft_s ──────


@pytest.mark.parametrize("reverted_key", ["model", "thinking"])
def test_f05_acp_final_config_snapshot_catches_silent_revert(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reverted_key: str
) -> None:
    mp = Mock()
    mp.poll.return_value = 0
    monkeypatch.setattr(acp, "spawn_managed_process", lambda *a, **kw: mp)

    client = acp.ACPClientSession(
        binary="fixture",
        work_dir=tmp_path,
        attempt_dir=tmp_path,
        env={},
        access=AccessMode.READ_ONLY,
        sandbox_mode="native",
        disable_shell_tools=False,
        watchdog=Mock(),
        tracker=Mock(),
        events_file=tmp_path / "wire.jsonl",
        stderr_file=tmp_path / "stderr.log",
        append_logs=False,
        lease_lost=threading.Event(),
    )
    options = [
        {"id": "model", "currentValue": "other", "options": [{"value": "model-A"}, {"value": "other"}]},
        {"id": "thinking", "currentValue": "low", "options": [{"value": "high"}, {"value": "low"}]},
        {"id": "mode", "currentValue": "plan", "options": [{"value": "default"}, {"value": "plan"}]},
    ]

    def rpc(method: str, params: dict, **kwargs):
        if method == "session/set_config_option":
            cid = params["configId"]
            for opt in options:
                if opt["id"] == cid:
                    opt["currentValue"] = params["value"]
            if cid == "mode":
                # Setting mode=default silently reverts an earlier confirmed config!
                for opt in options:
                    if opt["id"] == reverted_key:
                        opt["currentValue"] = "other" if reverted_key == "model" else "low"
        return {"result": {"sessionId": "s1", "configOptions": [dict(o) for o in options]}}, "ok"

    monkeypatch.setattr(client, "_call_rpc", rpc)
    for name in ("_stdin_writer", "_stdout_reader", "_stderr_reader"):
        monkeypatch.setattr(client, name, lambda: None)
    client._watchdog.check.return_value = (False, "")
    send = Mock(return_value=False)
    monkeypatch.setattr(client, "_send_packet", send)

    result = client.run_turn(prompt_text="inspect", model="model-A", effort="high", resume_session_id=None)
    assert result.fallback_to_cli is True
    assert not send.called
    assert reverted_key in result.fallback_reason


def test_f06_acp_first_event_ts_yields_true_ttft_in_runner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. ACPClientSession captures first_event_ts on the first turn event only.
    now = [100.0]
    monkeypatch.setattr(acp.time, "monotonic", lambda: now[0])
    client = acp.ACPClientSession(
        binary="fixture",
        work_dir=tmp_path,
        attempt_dir=tmp_path,
        env={},
        access=AccessMode.READ_ONLY,
        sandbox_mode="native",
        disable_shell_tools=False,
        watchdog=Mock(),
        tracker=Mock(),
        events_file=tmp_path / "wire.jsonl",
        stderr_file=tmp_path / "stderr.log",
        append_logs=False,
        lease_lost=threading.Event(),
    )
    client._session_id = "s-ttft"
    # Pre-turn updates must NOT set first_event_ts.
    client._handle_session_update(
        {"params": {"sessionId": "s-ttft", "update": {"sessionUpdate": "agent_thought_chunk", "content": "pre"}}},
        track_turn=False,
    )
    assert client._first_event_ts is None
    now[0] = 100.25
    client._handle_session_update(
        {"params": {"sessionId": "s-ttft", "update": {"sessionUpdate": "agent_thought_chunk", "content": "first"}}},
        track_turn=True,
    )
    now[0] = 105.0
    client._handle_session_update(
        {"params": {"sessionId": "s-ttft", "update": {"sessionUpdate": "agent_message_chunk", "content": "final"}}},
        track_turn=True,
    )
    assert client._first_event_ts == 100.25

    # 2. Runner computes spawn-to-first-event ttft_s (< 1s) even on a 5s ACP turn.
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / ".oh-bros.yaml").write_text('{"hydration":{"mode":"none"},"verification":{"baseline_required":false}}')
    db = Ledger(resolve_paths().db_path)
    agent = AgentRecord(
        agent_id="kimi-code",
        adapter="kimi-code",
        display_name="Kimi",
        vendor="moonshot",
        family="moonshot",
        selected_binary=sys.executable,
        version="1.0.0",
        health="L3",
        auth_state="verified",
        default_model="k2",
        capabilities=["code_read", "code_write"],
    )
    db.save_agent_record(agent)
    row, _ = db.prepare_task(
        run_id=RUN,
        request_id="req-acp-ttft",
        project_root=str(repo),
        brief=TaskBrief(goal="Inspect via ACP", access=AccessMode.READ_ONLY),
        agent_id="kimi-code",
        family="moonshot",
        model="k2",
        effort="high",
    )
    tid = str(row["task_id"])

    real_clock = time.monotonic
    offset = [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: real_clock() + offset[0])

    def fake_run_acp_turn(**kwargs) -> acp.ACPTurnResult:
        offset[0] += 0.2
        first_ts = time.monotonic()
        offset[0] += 4.8
        return acp.ACPTurnResult(
            fallback_to_cli=False,
            session_id="s-acp",
            final_text="## Status\ndone\n\n## Summary\nFast first token.",
            events=[NormalizedEvent(kind="thinking_delta", text="hi")],
            exit_code=0,
            stop_reason="end_turn",
            first_event_ts=first_ts,
        )

    monkeypatch.setattr(runner, "run_acp_turn", fake_run_acp_turn)
    result = runner.execute_task(tid, paths=resolve_paths())
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert result.observed.phase_timings["agent_exec_s"] >= 4.9
    assert 0.15 <= result.observed.phase_timings["ttft_s"] < 1.0
    (persisted,) = db.get_attempt_phases(tid, result.attempt)
    assert persisted["ttft_s"] == result.observed.phase_timings["ttft_s"]


# ── Finding 7: blind_review chunks 400+ long pathspecs safely ───────────────


def test_f07_blind_review_chunks_400_long_paths_under_cli_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    prefix = "src/" + "/".join(["long_module_segment"] * 4)
    normal_paths = [f"{prefix}/file_{i:04d}.py" for i in range(399)]
    rename_old = f"{prefix}/renamed_from_source_file.py"
    rename_new = f"{prefix}/renamed_to_destination_file.py"

    # Build NUL-delimited `--name-status -z` output for 399 modified files + 1 rename right across batch end.
    records: list[str] = []
    for p in normal_paths[:115]:
        records.extend(["M", p])
    records.extend(["R100", rename_old, rename_new])
    for p in normal_paths[115:]:
        records.extend(["M", p])
    name_status_out = "\0".join(records) + "\0"

    content_calls: list[list[str]] = []

    def fake_run_git(root: Path, args: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
        if "--name-status" in args:
            return subprocess.CompletedProcess(["git", *args], 0, name_status_out, "")
        if "ls-files" in args:
            return subprocess.CompletedProcess(["git", *args], 0, "", "")
        if "diff" in args:
            sep = args.index("--")
            specs = args[sep + 1 :]
            content_calls.append(specs)
            sections: list[str] = []
            seen: set[str] = set()
            for spec in specs:
                if spec == rename_old:
                    continue
                if spec == rename_new:
                    if rename_old in specs:
                        sections.append(
                            f"diff --git a/{rename_old} b/{rename_new}\n"
                            f"rename from {rename_old}\nrename to {rename_new}\n"
                        )
                    else:
                        sections.append(f"diff --git a/{rename_new} b/{rename_new}\n+renamed\n")
                    continue
                if spec not in seen:
                    seen.add(spec)
                    sections.append(f"diff --git a/{spec} b/{spec}\n@@ -1 +1 @@\n-old\n+new\n")
            return subprocess.CompletedProcess(["git", *args], 0, "".join(sections), "")
        raise AssertionError(f"Unexpected git call: {args}")

    monkeypatch.setattr(review_mod, "_run_git", fake_run_git)
    diff_text, files = review_mod._workspace_diff_git(tmp_path, None, "HEAD")

    assert len(files) == 400
    assert rename_new in files
    assert len(content_calls) >= 3
    for batch in content_calls:
        assert len(batch) <= review_mod._DIFF_BATCH_MAX_PATHS
        cmd_len = sum(len(p) + 3 for p in batch)
        assert cmd_len <= review_mod._DIFF_BATCH_MAX_CHARS + 512
        assert cmd_len < 32_767
    # Rename pair must stay together in the same batch.
    assert any(rename_old in b and rename_new in b for b in content_calls)
    assert f"diff --git a/{rename_old} b/{rename_new}" in diff_text


# ── Finding 8: Concurrent discovery cache invalidation generation counter ───


def test_f08_concurrent_discovery_invalidation_blocks_stale_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = resolve_paths()
    db = Ledger(paths.db_path)
    mcp_server._invalidate_quick_discovery_cache()

    stale = AgentRecord(
        agent_id="stale-agent",
        display_name="Stale",
        vendor="example",
        family="example",
        selected_binary=sys.executable,
        health="L3",
        model_options=[ModelOption(slug="m-stale", family="example", tier="flagship")],
    )
    fresh = stale.model_copy(update={"agent_id": "fresh-agent", "display_name": "Fresh"})

    entered = threading.Event()
    release = threading.Event()
    calls: list[int] = []

    def discover(self, *, mode: str = "quick", **kwargs):
        calls.append(1)
        if len(calls) == 1:
            entered.set()
            assert release.wait(timeout=5.0)
            return [stale]
        return [fresh]

    monkeypatch.setattr(mcp_server.DiscoveryEngine, "discover", discover)

    result_a: list[AgentRecord] = []

    def worker_a() -> None:
        result_a.extend(mcp_server._quick_discovery_cached(db, paths))

    t = threading.Thread(target=worker_a)
    t.start()
    assert entered.wait(timeout=5.0)

    # Concurrent invalidation bumps generation while worker_a is mid-scan.
    gen_before = mcp_server._DISCOVERY_CACHE_GEN
    mcp_server._invalidate_quick_discovery_cache()
    assert mcp_server._DISCOVERY_CACHE_GEN == gen_before + 1

    release.set()
    t.join(timeout=5.0)
    assert [a.agent_id for a in result_a] == ["stale-agent"]

    # Next call MUST NOT get the stale entry — it must re-scan and observe fresh-agent.
    got = mcp_server._quick_discovery_cached(db, paths)
    assert [a.agent_id for a in got] == ["fresh-agent"]
    assert len(calls) == 2


# ── Finding 9: Atomic commit_attempt_result + early-failure phase timings ───


def test_f09a_commit_attempt_result_is_atomic_across_phases_and_checks(tmp_path: Path) -> None:
    db = Ledger(resolve_paths().db_path)
    row, _ = db.prepare_task(
        run_id=RUN,
        request_id="req-atomic-ok",
        project_root=str(tmp_path),
        brief=TaskBrief(goal="Atomic commit ok"),
        agent_id="codex",
        family="openai",
        model="gpt-5",
        effort="high",
    )
    tid = str(row["task_id"])
    attempt, slot_id = db.claim_task_attempt(task_id=tid, account_key="openai:default", pid=os.getpid())
    chk = VerificationCheckResult(id="unit", cmd="pytest", mode="must_pass", exit_code=0, passed=True, duration_s=0.5)
    res = TaskExecutionResult(
        run_id=RUN,
        task_id=tid,
        attempt=attempt,
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="ok"),
        observed=ObservedReport(
            agent_id="codex",
            family="openai",
            cwd=str(tmp_path),
            exit_code=0,
            duration_s=1.0,
            checks=[chk],
            phase_timings={"checks_s": 0.5, "total_s": 1.0},
        ),
    )
    assert db.commit_attempt_result(
        result=res, slot_id=slot_id, phase_timings=res.observed.phase_timings, checks=[chk]
    ) is True
    assert len(db.get_attempt_phases(tid, attempt)) == 1
    assert len(db.get_check_runs(tid, attempt)) == 1

    # Inject a failure during check_runs insert -> task, telemetry, attempt_phases, and check_runs must ALL roll back.
    row2, _ = db.prepare_task(
        run_id=RUN,
        request_id="req-atomic-fail",
        project_root=str(tmp_path),
        brief=TaskBrief(goal="Atomic commit rollback"),
        agent_id="codex",
        family="openai",
        model="gpt-5",
        effort="high",
    )
    tid2 = str(row2["task_id"])
    att2, slot2 = db.claim_task_attempt(task_id=tid2, account_key="openai:default", pid=os.getpid())
    with closing(sqlite3.connect(db.db_path)) as conn, conn:
        conn.execute(
            "CREATE TRIGGER fail_check_insert BEFORE INSERT ON check_runs "
            "BEGIN SELECT RAISE(ABORT, 'injected_check_failure'); END"
        )
    res2 = res.model_copy(update={"task_id": tid2, "attempt": att2})
    with pytest.raises(sqlite3.IntegrityError, match="injected_check_failure"):
        db.commit_attempt_result(
            result=res2, slot_id=slot2, phase_timings={"checks_s": 0.5, "total_s": 1.0}, checks=[chk]
        )

    after_task = db.get_task(tid2)
    assert after_task is not None
    assert after_task["state"] == TaskState.RUNNING.value
    assert after_task["result_json"] is None
    assert db.get_attempt_phases(tid2) == []
    assert db.get_check_runs(tid2) == []
    with closing(sqlite3.connect(db.db_path)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM telemetry WHERE task_id = ?", (tid2,)).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM leases WHERE slot_id = ?", (slot2,)).fetchone()[0] == 1


def test_f09b_runner_early_hydration_failure_persists_phase_timings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "app.py").write_text("x = 1\n", encoding="utf-8")

    db = Ledger(resolve_paths().db_path)
    agent = AgentRecord(
        agent_id="codex",
        adapter="codex",
        display_name="Codex",
        vendor="openai",
        family="openai",
        selected_binary=sys.executable,
        version="1.2.3",
        health="L2",
        auth_state="verified",
        default_model="default",
        capabilities=["code_read", "code_write"],
    )
    db.save_agent_record(agent)
    row, _ = db.prepare_task(
        run_id=RUN,
        request_id="req-early-hyd-fail",
        project_root=str(repo),
        brief=TaskBrief(goal="Hydration failure", access=AccessMode.WRITE, write_scope=["app.py"]),
        agent_id="codex",
        family="openai",
        model="default",
        effort="high",
    )
    tid = str(row["task_id"])

    real_clock = time.monotonic
    offset = [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: real_clock() + offset[0])

    orig_prep = runner.prepare_isolated_workspace

    @wraps(orig_prep)
    def slow_prep(*args, **kwargs):
        offset[0] += 1.0
        return orig_prep(*args, **kwargs)

    def failing_hydrate(*args, **kwargs) -> HydrationResult:
        offset[0] += 1.5
        return HydrationResult(ok=False, error="simulated uv sync failure")

    monkeypatch.setattr(runner, "prepare_isolated_workspace", slow_prep)
    monkeypatch.setattr(runner, "hydrate_workspace", failing_hydrate)

    result = runner.execute_task(tid, paths=resolve_paths())
    assert result.state == TaskState.FAILED
    assert "Hydration failed" in result.observed.failure_detail

    timings = result.observed.phase_timings
    assert timings["worktree_s"] >= 1.0
    assert timings["hydrate_s"] >= 1.5
    assert timings["total_s"] >= 2.5
    (persisted,) = db.get_attempt_phases(tid, result.attempt)
    assert persisted["worktree_s"] == timings["worktree_s"]
    assert persisted["hydrate_s"] == timings["hydrate_s"]
    assert persisted["total_s"] == timings["total_s"]
