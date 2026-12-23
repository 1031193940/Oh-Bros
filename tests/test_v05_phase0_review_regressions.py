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
    payload_a = {"workspaceRoot": str(repo_a), "conversationId": "mixed-a", "lastUserInput": "/bros-orchestrate guardrail test"}
    (repo_a / "a.py").write_text("a = 2\n", encoding="utf-8")
    hooks_cmd.handle_post_tool({**payload_a, "toolCall": {"name": "edit_file", "args": {"Path": "a.py"}}})
    (repo_a / "b.py").write_text("b = 2\n", encoding="utf-8")
    assert hooks_cmd.handle_stop(payload_a)["decision"] == "continue"

    # Subcase B: SessionStart on clean repo -> shell untracked core file -> 1-line tool edit.
    repo_b = tmp_path / "repo_b"
    _init_repo(repo_b, {"a.py": "a = 1\n"})
    payload_b = {"workspaceRoot": str(repo_b), "conversationId": "mixed-b", "lastUserInput": "/bros-orchestrate guardrail test"}
    hooks_cmd.handle_session_start(payload_b)
    (repo_b / "config.yaml").write_text("strict: true\n", encoding="utf-8")
    (repo_b / "a.py").write_text("a = 2\n", encoding="utf-8")
    hooks_cmd.handle_post_tool({**payload_b, "toolCall": {"name": "edit_file", "args": {"Path": "a.py"}}})
    assert hooks_cmd.handle_stop(payload_b)["decision"] == "continue"


def test_f02_post_review_shell_write_and_delete_invalidate_stale_pass(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo, {"a.py": "a = 1\n", "b.py": "b = 1\n"})
    payload = {"workspaceRoot": str(repo), "conversationId": "freshness", "lastUserInput": "/bros-orchestrate guardrail test"}

    t1 = datetime.now(timezone.utc) - timedelta(seconds=120)
    t2 = t1 + timedelta(seconds=60)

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
    db.save_agent_record(
        AgentRecord(
            agent_id="codex",
            adapter="codex",
            display_name="Codex",
            vendor="openai",
            family="openai",
            selected_binary=sys.executable,
            version="1.0.0",
            health="L3",
            auth_state="verified",
            capabilities=["code_read"],
        )
    )
    _record_external_review(db, repo, created_at=t2.isoformat())
    assert hooks_cmd.handle_stop(payload)["decision"] == "allow"

    # (a) Post-review shell edit of b.py WITH mtime restored back to old t1 STILL blocks Stop!
    (repo / "b.py").write_text("b = 3\n", encoding="utf-8")
    os.utime(repo / "b.py", (t1.timestamp(), t1.timestamp()))
    assert hooks_cmd.handle_stop(payload)["decision"] == "continue"

    # Fresh passing review after the content-hash bump allows Stop again.
    t_rev2 = datetime.now(timezone.utc)
    _record_external_review(db, repo, created_at=t_rev2.isoformat())
    assert hooks_cmd.handle_stop(payload)["decision"] == "allow"

    # (b) Post-review deletion of tracked file invalidates pass, and re-reviewing deletion cleanly allows!
    time.sleep(0.02)
    (repo / "a.py").unlink()
    assert hooks_cmd.handle_stop(payload)["decision"] == "continue"

    t_rev3 = datetime.now(timezone.utc)
    _record_external_review(db, repo, created_at=t_rev3.isoformat())
    assert hooks_cmd.handle_stop(payload)["decision"] == "allow"


def test_f03_git_scan_failure_and_timeout_fail_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo, {"a.py": "a = 1\n"})
    payload = {"workspaceRoot": str(repo), "conversationId": "git-fail-closed", "lastUserInput": "/bros-orchestrate guardrail test"}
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
    plain_payload = {"workspaceRoot": str(plain), "conversationId": "non-git", "lastUserInput": "/bros-orchestrate guardrail test"}
    assert hooks_cmd.handle_stop(plain_payload)["decision"] == "allow"


# ── Finding 4: Inherited allowlisted env + per-data-dir HMAC key ────────────


def test_f04_inherited_env_precedence_and_per_dir_hmac_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert not hasattr(baseline_mod, "_BASELINE_ENV_HMAC_KEY")

    repo = tmp_path / "repo"
    base_commit = _init_repo(repo, {"app.py": "x = 1\n"})

    # Precedence (aligned with Phase 3 per-slot isolation): os.environ (minus ENV_SELECTION_KEYS) < .env < extra_env
    monkeypatch.setenv("HOST_ONLY", "from-host")
    monkeypatch.setenv("OVERRIDDEN_BY_DOTENV", "from-host")
    monkeypatch.setenv("OVERRIDDEN_BY_EXTRA", "from-host")
    monkeypatch.setenv("PYTHONPATH", "/should/be/dropped")
    (repo / ".env").write_text("OVERRIDDEN_BY_DOTENV=from-dotenv\nOVERRIDDEN_BY_EXTRA=from-dotenv\n", encoding="utf-8")

    eff = baseline_mod.effective_allowlist_env(
        repo,
        ["HOST_ONLY", "OVERRIDDEN_BY_EXTRA", "OVERRIDDEN_BY_DOTENV", "PYTHONPATH", "PYTHONUTF8"],
        extra_env={"OVERRIDDEN_BY_EXTRA": "from-extra"},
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


# ── Round-2 blind review regression tests ───────────────────────────────────


def test_r2_f02_shell_first_without_session_start_caught_by_stop(tmp_path: Path) -> None:
    # Subcase A: shell writes two files then PostToolUse(run_command) fires without SessionStart.
    repo_a = tmp_path / "shell_first_a"
    _init_repo(repo_a, {"a.py": "a = 1\n", "b.py": "b = 1\n"})
    payload_a = {"workspaceRoot": str(repo_a), "conversationId": "shell-first-a", "lastUserInput": "/bros-orchestrate guardrail test"}
    (repo_a / "a.py").write_text("a = 2\n", encoding="utf-8")
    (repo_a / "b.py").write_text("b = 2\n", encoding="utf-8")
    hooks_cmd.handle_post_tool({**payload_a, "toolCall": {"name": "run_command", "args": {"command": "sed -i ..."}}})
    session_a = json.loads((resolve_paths().data_dir / "hook_sessions" / "shell-first-a.json").read_text("utf-8"))
    assert session_a["preexisting_dirty"] == {}
    assert hooks_cmd.handle_stop(payload_a)["decision"] == "continue"

    # Subcase B: shell writes b.py silently, then 1-line edit_file on a.py without SessionStart.
    repo_b = tmp_path / "shell_first_b"
    _init_repo(repo_b, {"a.py": "a = 1\n", "b.py": "b = 1\n"})
    payload_b = {"workspaceRoot": str(repo_b), "conversationId": "shell-first-b", "lastUserInput": "/bros-orchestrate guardrail test"}
    (repo_b / "b.py").write_text("b = 2\n", encoding="utf-8")
    (repo_b / "a.py").write_text("a = 2\n", encoding="utf-8")
    hooks_cmd.handle_post_tool({**payload_b, "toolCall": {"name": "edit_file", "args": {"Path": "a.py"}}})
    session_b = json.loads((resolve_paths().data_dir / "hook_sessions" / "shell-first-b.json").read_text("utf-8"))
    assert session_b["preexisting_dirty"] == {}
    assert hooks_cmd.handle_stop(payload_b)["decision"] == "continue"


def test_r2_f03_first_ratchet_write_enforces_initial_brief_risk(tmp_path: Path) -> None:
    db = Ledger(resolve_paths().db_path)
    med_row, _ = db.prepare_task(
        run_id=RUN, request_id="rat-med", project_root=str(tmp_path),
        brief=TaskBrief(goal="Medium task", risk="medium"),
        agent_id="codex", family="openai", model=None, effort=None,
    )
    med_tid = str(med_row["task_id"])
    with pytest.raises(ValueError, match="initial risk"):
        db.append_risk_ratchet(RUN, med_tid, "T0", "low", "low")
    assert db.get_risk_ratchet(med_tid) == []

    # Missing task row also defaults to medium (fail-closed).
    with pytest.raises(ValueError, match="initial risk"):
        db.append_risk_ratchet(RUN, "t-unknown-task", "T0", "low", "low")

    # Explicit low-risk task allows low->low audit and low->medium upgrade.
    low_row, _ = db.prepare_task(
        run_id=RUN, request_id="rat-low", project_root=str(tmp_path),
        brief=TaskBrief(goal="Low task", risk="low"),
        agent_id="codex", family="openai", model=None, effort=None,
    )
    low_tid = str(low_row["task_id"])
    assert db.append_risk_ratchet(RUN, low_tid, "T0", "low", "low") is False
    assert db.append_risk_ratchet(RUN, low_tid, "T1", "low", "medium") is True
    assert db.get_effective_risk(low_tid) == "medium"


def test_r2_f04_future_schema_v8_not_downgraded(tmp_path: Path) -> None:
    db_path = tmp_path / "future.sqlite"
    Ledger(db_path)
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute("UPDATE schema_meta SET value = '8' WHERE key = 'version'")
    Ledger(db_path)
    with closing(sqlite3.connect(db_path)) as conn:
        assert conn.execute("SELECT value FROM schema_meta WHERE key = 'version'").fetchone() == ("8",)


def test_r2_f05_bench_telemetry_rejects_all_zero_timings() -> None:
    from oh_bros import bench as bench_mod

    zero_phase = {k: 0.0 for k in bench_mod._PHASE_SECOND_KEYS}
    errors, checks_sum, _ = bench_mod._validate_telemetry_metrics(
        wall_s=30.0,
        all_passed=True,
        expected_checks_count=1,
        persisted_phases=[zero_phase],
        persisted_checks=[{"check_id": "chk_a", "duration_s": 0.0}],
    )
    assert checks_sum == 0.0
    assert any("check duration sum" in e for e in errors)
    assert any("checks_s" in e for e in errors)
    assert any("total_s" in e for e in errors)

    real_report = bench_mod.run_telemetry_suite()
    assert real_report["ok"] is True, real_report
    assert real_report["wall_s"] >= 0.05
    assert real_report["persisted_checks_sum_s"] > 0.0


def test_r2_f06_bench_meta_uses_real_cli_main_return_code(monkeypatch: pytest.MonkeyPatch) -> None:
    from oh_bros import bench as bench_mod
    from oh_bros import cli

    calls: list[list[str]] = []

    def always_zero(argv: list[str] | None = None) -> int:
        calls.append(list(argv or []))
        print(json.dumps({"ok": True, "suites": {"telemetry": {"errors": []}}}))
        return 0

    monkeypatch.setattr(cli, "main", always_zero)
    broken = bench_mod.run_meta_suite()
    assert len(calls) == 2
    assert broken["ok"] is False
    assert broken["healthy_control"]["exit_code"] == 0
    assert broken["regressed_control"]["exit_code"] == 0

    codes = iter([0, 7])

    def custom_codes(argv: list[str] | None = None) -> int:
        code = next(codes)
        print(
            json.dumps(
                {
                    "ok": code == 0,
                    "suites": {
                        "telemetry": {
                            "ok": code == 0,
                            "checks_count": 2,
                            "errors": []
                            if code == 0
                            else ["persisted check duration (999999s) exceeds measured wall clock (0.2s)"],
                        }
                    },
                }
            )
        )
        return code

    monkeypatch.setattr(cli, "main", custom_codes)
    custom = bench_mod.run_meta_suite()
    assert custom["ok"] is True
    assert custom["healthy_control"]["exit_code"] == 0
    assert custom["regressed_control"]["exit_code"] == 7


def test_r2_f07_bench_base_rejects_random_uuid_and_speed_requires_single_exec(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import uuid
    from oh_bros import bench as bench_mod

    # Random UUID cache keys must fail ALL four base-01..04 quality fixtures.
    def random_key(ac, contract, *, project_root=None, effective_env=None, frozen_digest=""):
        return uuid.uuid4().hex

    with monkeypatch.context() as patch:
        patch.setattr(baseline_mod, "baseline_cache_key", random_key)
        base_fixtures = [
            (fid, fn) for fid, _cat, fn in bench_mod._build_quality_fixtures() if fid.startswith("base-")
        ]
        assert len(base_fixtures) == 4
        for fid, fn in base_fixtures:
            froot = tmp_path / fid
            froot.mkdir()
            assert fn(froot) is False, f"{fid} unexpectedly passed with random UUID key"

    # Normal speed suite executes the baseline check exactly once (1 miss + 5 cache hits).
    speed_ok = bench_mod.run_speed_suite()
    assert speed_ok["ok"] is True
    assert speed_ok["workloads"]["baseline"]["exec_calls"] == 1

    # Broken baseline cache (always miss) must fail the speed baseline workload.
    with monkeypatch.context() as patch:
        patch.setattr(Ledger, "get_baseline", lambda *a, **kw: None)
        speed_miss = bench_mod.run_speed_suite()
        assert speed_miss["workloads"]["baseline"]["exec_calls"] == 6
        assert speed_miss["workloads"]["baseline"]["ok"] is False
        assert speed_miss["ok"] is False


def test_r2_f08_atomic_hmac_key_o_excl_race_preserves_existing_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "hmac_race"
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(data_dir))
    baseline_mod._HMAC_KEY_CACHE.clear()

    peer_key = b"\x5a" * 32
    key_path = data_dir / ".baseline_hmac_key"
    real_lock = baseline_mod._baseline_lock
    raced = False

    from contextlib import contextmanager

    @contextmanager
    def racing_lock(lock_file: Path, *, timeout_s: float = 600.0):
        nonlocal raced
        with real_lock(lock_file, timeout_s=timeout_s):
            if not raced:
                raced = True
                # Simulate a peer winning the lock right before us and publishing a full 32-byte key.
                key_path.write_bytes(peer_key)
            yield

    monkeypatch.setattr(baseline_mod, "_baseline_lock", racing_lock)
    got = baseline_mod._get_baseline_env_hmac_key()
    assert raced is True
    assert got == peer_key
    assert key_path.read_bytes() == peer_key
    assert not list(data_dir.glob(".baseline_hmac_key.*.tmp"))

    # Also verify a corrupt 0-byte leftover file is repaired atomically under the mutex.
    baseline_mod._HMAC_KEY_CACHE.clear()
    monkeypatch.setattr(baseline_mod, "_baseline_lock", real_lock)
    key_path.write_bytes(b"")
    repaired = baseline_mod._get_baseline_env_hmac_key()
    assert len(repaired) == 32
    assert key_path.read_bytes() == repaired
    assert not list(data_dir.glob(".baseline_hmac_key.*.tmp"))


def test_r2_f09_consistent_frozen_digest_across_writer_native_and_integrator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import native_verify
    from oh_bros.quality import verifier as verifier_mod
    from oh_bros.workspace import integrator

    assert baseline_mod.compute_frozen_dir_digest(None) == ""
    empty_dir = tmp_path / "empty_freeze"
    empty_dir.mkdir()
    assert baseline_mod.compute_frozen_dir_digest(empty_dir) == ""

    repo = tmp_path / "repo"
    base_commit = _init_repo(
        repo,
        {
            "src/app.py": "VAL = 1\n",
            "tests/test_app.py": "assert True\n",
            ".oh-bros.yaml": '{"hydration":{"mode":"none"},"verification":{"baseline_required":true,"frozen_paths":["tests/**"]}}',
        },
    )
    f1 = verifier_mod.freeze_test_paths(
        source_root=repo, run_dir=tmp_path / "run1", frozen_paths=["tests/**"], base_commit=base_commit
    )
    f2 = verifier_mod.freeze_test_paths(
        source_root=repo, run_dir=tmp_path / "run2", frozen_paths=["tests/**"], base_commit=base_commit
    )
    d1 = baseline_mod.compute_frozen_dir_digest(f1)
    assert d1 and d1 == baseline_mod.compute_frozen_dir_digest(f2)

    # ensure_baseline binds frozen_digest into the cache key.
    db = Ledger(resolve_paths().db_path)
    contract = ProjectContract(verification=VerificationConfig(baseline_required=True, frozen_paths=["tests/**"]))
    ac = AcceptanceCriterion(id="unit", text="unit", check=f'"{sys.executable}" -B -c "from src.app import VAL; assert VAL in (1, 2)"', mode="must_pass")
    execs = 0
    real_run = baseline_mod.run_trusted_check_command

    def counted_run(*args, **kwargs):
        nonlocal execs
        execs += 1
        return real_run(*args, **kwargs)

    monkeypatch.setattr(baseline_mod, "run_trusted_check_command", counted_run)
    baseline_mod.ensure_baseline(
        ledger=db, project_root=repo, base_commit=base_commit, baseline_cwd=repo,
        checks=[ac], contract=contract, frozen_digest=d1,
    )
    baseline_mod.ensure_baseline(
        ledger=db, project_root=repo, base_commit=base_commit, baseline_cwd=repo,
        checks=[ac], contract=contract, frozen_digest=d1,
    )
    assert execs == 1
    baseline_mod.ensure_baseline(
        ledger=db, project_root=repo, base_commit=base_commit, baseline_cwd=repo,
        checks=[ac], contract=contract, frozen_digest="differentdigest0",
    )
    assert execs == 2

    # Native prepare -> native verify -> integrator all query the exact same baseline cache key (with frozen_digest).
    paths = resolve_paths()
    row, _ = db.prepare_task(
        run_id=RUN, request_id="native-frozen-key", project_root=str(repo), base_commit=base_commit,
        brief=TaskBrief(
            goal="Update app", access=AccessMode.WRITE, write_scope=["src/app.py"],
            frozen_paths=["tests/**"], acceptance_criteria=[ac],
        ),
        agent_id="native:self", family="google", model=None, effort=None,
    )
    run_row = db.get_run(RUN)
    assert run_row is not None
    brief = TaskBrief.model_validate_json(row["brief_json"])
    prepped = native_verify.prepare_native_write_workspace(row, run_row, brief, ledger=db, paths=paths)
    (Path(prepped["worktree_path"]) / "src" / "app.py").write_text("VAL = 2\n", encoding="utf-8")

    lookup_hits: list[tuple[str, bool]] = []
    orig_get = Ledger.get_baseline

    def spy_get(self: Ledger, *, repo_hash: str, base_commit: str, check_id: str):
        hit = orig_get(self, repo_hash=repo_hash, base_commit=base_commit, check_id=check_id)
        lookup_hits.append((check_id, hit is not None))
        return hit

    monkeypatch.setattr(Ledger, "get_baseline", spy_get)
    task_fresh = db.get_task(str(row["task_id"]))
    assert task_fresh is not None
    state, _obs = native_verify.verify_native_write_submission(
        task_fresh, run_row, brief, attempt=1, raw_report="done", files_touched=["src/app.py"],
        duration_s=0.1, claimed_succeeded=True, ledger=db, paths=paths,
    )
    assert state == TaskState.SUCCEEDED
    assert lookup_hits and all(found for _, found in lookup_hits)

    # Mark accepted and integrate: integrator must ALSO hit the cached baseline with the same frozen_digest!
    res = TaskExecutionResult(
        run_id=RUN, task_id=str(row["task_id"]), attempt=1, state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done"), observed=_obs,
    )
    db.submit_native_result(res, lease_token=row["lease_token"])
    t_acc = db.get_task(str(row["task_id"]))
    assert t_acc is not None
    from oh_bros.contracts import DecisionKind

    db.record_decision(run_id=RUN, task_id=str(row["task_id"]), expected_revision=int(t_acc["revision"]), decision=DecisionKind.ACCEPT)
    before_int = len(lookup_hits)
    outcome = integrator.integrate_accepted_tasks(RUN, ledger=db, paths=paths)
    assert outcome.verification_passed is True
    assert len(lookup_hits) > before_int
    assert all(found for _, found in lookup_hits[before_int:])


def test_r2_f10_runner_preserves_checks_s_on_verification_exception(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from test_windows_sandbox_policy import _RecordedWorker

    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / ".oh-bros.yaml").write_text('{"hydration":{"mode":"none"},"verification":{"baseline_required":false}}')
    db = Ledger(resolve_paths().db_path)
    agent = AgentRecord(
        agent_id="codex", adapter="codex", display_name="Codex", vendor="openai", family="openai",
        selected_binary=sys.executable, version="1.2.3", health="L2", auth_state="verified",
        default_model="default", capabilities=["code_read", "code_write"],
    )
    db.save_agent_record(agent)
    ac = AcceptanceCriterion(id="unit", text="unit", check="echo ok", mode="must_pass")
    row, _ = db.prepare_task(
        run_id=RUN, request_id="req-ver-exc", project_root=str(repo),
        brief=TaskBrief(goal="Crash during verify", access=AccessMode.WRITE, write_scope=["app.py"], acceptance_criteria=[ac]),
        agent_id="codex", family="openai", model="default", effort="high",
    )
    tid = str(row["task_id"])
    events = [{"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n"}}]
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _RecordedWorker(events))

    real_clock = time.monotonic
    offset = [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: real_clock() + offset[0])

    def exploding_verify(**kwargs):
        offset[0] += 1.75
        raise RuntimeError("simulated verification crash")

    monkeypatch.setattr(runner, "verify_with_frozen_overlay", exploding_verify)
    with pytest.raises(RuntimeError, match="simulated verification crash"):
        runner.execute_task(tid, paths=resolve_paths())

    (persisted,) = db.get_attempt_phases(tid, 1)
    assert persisted["checks_s"] >= 1.75
    assert persisted["total_s"] >= persisted["checks_s"]


def test_r2_f11_blind_review_oversized_single_rename_pair_avoids_argv_overflow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    deep_a = "src/" + "/".join(["seg_old_" + "a" * 24] * 250) + "/old.py"
    deep_b = "src/" + "/".join(["seg_new_" + "b" * 24] * 250) + "/new.py"
    assert len(deep_a) + len(deep_b) > review_mod._DIFF_BATCH_MAX_CHARS

    name_status_out = "\0".join(["R100", deep_a, deep_b, "M", ".env"]) + "\0"
    diff_calls: list[list[str]] = []

    def fake_run_git(root: Path, args: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
        if "--name-status" in args:
            return subprocess.CompletedProcess(["git", *args], 0, name_status_out, "")
        if "ls-files" in args:
            return subprocess.CompletedProcess(["git", *args], 0, "", "")
        if "diff" in args:
            diff_calls.append(list(args))
            assert "--" not in args, "oversized rename pair must not be placed on argv"
            assert sum(len(a) + 1 for a in args) < 1024
            out = (
                f"diff --git a/{deep_a} b/{deep_b}\nrename from {deep_a}\nrename to {deep_b}\n"
                "diff --git a/.env b/.env\n+SECRET_TOKEN=leaked\n"
            )
            return subprocess.CompletedProcess(["git", *args], 0, out, "")
        raise AssertionError(f"Unexpected git call: {args}")

    monkeypatch.setattr(review_mod, "_run_git", fake_run_git)
    diff_text, files = review_mod._workspace_diff_git(tmp_path, None, "HEAD")
    assert files == {deep_b}
    assert len(diff_calls) == 1
    assert f"diff --git a/{deep_a} b/{deep_b}" in diff_text
    assert "SECRET_TOKEN" not in diff_text


def test_r3_f01_reverting_one_of_reviewed_files_invalidates_review(tmp_path: Path) -> None:
    repo = tmp_path / "repo_revert"
    _init_repo(repo, {"a.py": "a = 1\n", "b.py": "b = 1\n", "c.py": "c = 1\n"})
    payload = {"workspaceRoot": str(repo), "conversationId": "r3-revert-check", "lastUserInput": "/bros-orchestrate guardrail test"}
    hooks_cmd.handle_session_start(payload)
    t1 = datetime.now(timezone.utc) - timedelta(seconds=120)
    t2 = t1 + timedelta(seconds=60)
    for fname in ("a.py", "b.py", "c.py"):
        (repo / fname).write_text(f"{fname[0]} = 2\n", encoding="utf-8")
        hooks_cmd.handle_post_tool({**payload, "toolCall": {"name": "edit_file", "args": {"Path": fname}}})
    session_file = resolve_paths().data_dir / "hook_sessions" / "r3-revert-check.json"
    state = json.loads(session_file.read_text(encoding="utf-8"))
    state["started_at"] = t1.isoformat()
    state["last_edit_at"] = t1.isoformat()
    session_file.write_text(json.dumps(state), encoding="utf-8")

    db = Ledger(resolve_paths().db_path)
    db.save_agent_record(
        AgentRecord(
            agent_id="codex",
            adapter="codex",
            display_name="Codex",
            vendor="openai",
            family="openai",
            selected_binary=sys.executable,
            version="1.0.0",
            health="L3",
            auth_state="verified",
            capabilities=["code_read"],
        )
    )
    _record_external_review(db, repo, created_at=t2.isoformat())
    assert hooks_cmd.handle_stop(payload)["decision"] == "allow"

    # Revert a.py back to HEAD via shell: remaining b.py and c.py are unchanged, but the diff changed!
    (repo / "a.py").write_text("a = 1\n", encoding="utf-8")
    assert hooks_cmd.handle_stop(payload)["decision"] == "continue"

    # Re-reviewing the reduced diff (b.py + c.py) converges cleanly back to allow.
    t_rev2 = datetime.now(timezone.utc)
    _record_external_review(db, repo, created_at=t_rev2.isoformat())
    assert hooks_cmd.handle_stop(payload)["decision"] == "allow"


def test_r3_f02_blind_review_path_with_space_b_slash_and_missing_omission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    old_tricky = "old b/" + "/".join(["seg_old_" + "a" * 24] * 250) + "/module.py"
    new_tricky = "new/" + "/".join(["seg_new_" + "b" * 24] * 250) + "/module.py"
    assert len(old_tricky) + len(new_tricky) > review_mod._DIFF_BATCH_MAX_CHARS
    name_status_out = "\0".join(["R100", old_tricky, new_tricky]) + "\0"

    def fake_run_git(root: Path, args: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
        if "--name-status" in args:
            return subprocess.CompletedProcess(["git", *args], 0, name_status_out, "")
        if "ls-files" in args:
            return subprocess.CompletedProcess(["git", *args], 0, "", "")
        if "diff" in args:
            out = (
                f"diff --git a/{old_tricky} b/{new_tricky}\n"
                f"rename from {old_tricky}\nrename to {new_tricky}\n"
                f"--- a/{old_tricky}\n+++ b/{new_tricky}\n@@ -1 +1 @@\n-old\n+new\n"
            )
            return subprocess.CompletedProcess(["git", *args], 0, out, "")
        raise AssertionError(f"Unexpected git call: {args}")

    monkeypatch.setattr(review_mod, "_run_git", fake_run_git)
    diff_text, files = review_mod._workspace_diff_git(tmp_path, None, "HEAD")
    assert files == {new_tricky}
    assert f"diff --git a/{old_tricky} b/{new_tricky}" in diff_text

    # Also verify build_blind_review_pack matches `a/old b/... b/new/...` accurately without silently dropping it.
    db = Ledger(resolve_paths().db_path)
    row, _ = db.prepare_task(
        run_id=RUN, request_id="r3-tricky-pack", project_root=str(tmp_path),
        brief=TaskBrief(goal="Rename tricky path"),
        agent_id="codex", family="openai", model=None, effort=None,
    )
    tid = str(row["task_id"])
    patch_file = tmp_path / "tricky.patch"
    patch_file.write_text(diff_text, encoding="utf-8")
    with closing(sqlite3.connect(db.db_path)) as conn, conn:
        conn.execute(
            "UPDATE tasks SET result_json=? WHERE task_id=?",
            (json.dumps({"observed": {"diff_files": [new_tricky], "diff_artifact_ref": str(patch_file)}}), tid),
        )
    built = review_mod.build_blind_review_pack(RUN, target=tid, ledger=db, paths=resolve_paths())
    assert built.omitted_files == []
    assert built.truncated is False
    assert f"diff --git a/{old_tricky} b/{new_tricky}" in built.pack_path.read_text(encoding="utf-8")


def test_r4_f01_blind_review_disambiguates_colliding_space_b_slash_headers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Case 1: colliding targets `p b/q.py` and `q.py b/p b/q.py` in build_blind_review_pack.
    f1, f2 = "p b/q.py", "q.py b/p b/q.py"
    patch_both = (
        f"diff --git a/{f1} b/{f1}\n--- a/{f1}\n+++ b/{f1}\n@@ -1 +1 @@\n-a\n+MARKER_F1\n"
        f"diff --git a/{f2} b/{f2}\n--- a/{f2}\n+++ b/{f2}\n@@ -1 +1 @@\n-b\n+MARKER_F2\n"
    )
    db = Ledger(resolve_paths().db_path)
    row, _ = db.prepare_task(
        run_id=RUN, request_id="r4-collide-pack", project_root=str(tmp_path),
        brief=TaskBrief(goal="Disambiguate colliding paths"),
        agent_id="codex", family="openai", model=None, effort=None,
    )
    tid = str(row["task_id"])
    pfile = tmp_path / "collide.patch"
    pfile.write_text(patch_both, encoding="utf-8")
    with closing(sqlite3.connect(db.db_path)) as conn, conn:
        conn.execute(
            "UPDATE tasks SET result_json=? WHERE task_id=?",
            (json.dumps({"observed": {"diff_files": [f1, f2], "diff_artifact_ref": str(pfile)}}), tid),
        )
    built = review_mod.build_blind_review_pack(RUN, target=tid, ledger=db, paths=resolve_paths())
    text = built.pack_path.read_text(encoding="utf-8")
    assert built.omitted_files == [] and built.truncated is False
    assert "MARKER_F1" in text and "MARKER_F2" in text

    # Case 2: two renames sharing exact same `diff --git a/p b/q b/r.py` header line!
    name_status = "\0".join(["R100", "p", "q b/r.py", "R100", "p b/q", "r.py"]) + "\0"
    raw_diff = (
        "diff --git a/p b/q b/r.py\nrename from p\nrename to q b/r.py\n"
        "--- a/p\n+++ b/q b/r.py\n@@ -1 +1 @@\n-1\n+FIRST_RENAME\n"
        "diff --git a/p b/q b/r.py\nrename from p b/q\nrename to r.py\n"
        "--- a/p b/q\n+++ b/r.py\n@@ -1 +1 @@\n-2\n+SECOND_RENAME\n"
    )

    def fake_git(root: Path, args: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
        if "--name-status" in args:
            return subprocess.CompletedProcess(["git", *args], 0, name_status, "")
        if "ls-files" in args:
            return subprocess.CompletedProcess(["git", *args], 0, "", "")
        if "diff" in args:
            return subprocess.CompletedProcess(["git", *args], 0, raw_diff, "")
        raise AssertionError(args)

    monkeypatch.setattr(review_mod, "_run_git", fake_git)
    out_diff, out_files = review_mod._workspace_diff_git(tmp_path, None, "HEAD")
    assert out_files == {"q b/r.py", "r.py"}
    assert "FIRST_RENAME" in out_diff and "SECOND_RENAME" in out_diff
