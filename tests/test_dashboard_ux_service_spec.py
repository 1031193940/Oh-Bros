"""Track B2 dashboard UX service spec.

Covers: `_derive_task_summary` + cross-run `run_objective`, the 8-state `agent_view.status_summary`,
pre-truncation `overview_summary`, secure allowlisted `launch_login` / `check_login` / `verify_login`,
and conflict-safe `preset` switching in `config_save`.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from oh_bros import mcp_server
from oh_bros.contracts import (
    AccessMode, AgentRecord, AuthState, BinaryCandidate, BreakerState, CircuitBreakerRecord, CredentialFingerprint,
    ExecutorKind, FailureKind, HealthLevel, ModelOption, ModelTier, ModeProbeResult, TaskBrief,
)
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.routing.circuit_breaker import CircuitBreakerManager
from oh_bros.routing.policy import RoutingPolicy
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.ui import app_tools
from oh_bros.ui import service as svc


def rec(agent_id: str, *, adapter: str | None = None, native: bool = False, health: HealthLevel = HealthLevel.L3,
        auth: AuthState = AuthState.VERIFIED, channels: tuple[tuple[str, str], ...] = (("gpt-pro", "openai:default"),),
        probes: dict[str, ModeProbeResult] | None = None, version: str | None = "1.0",
        selected_binary: str | None = None, candidates: list[BinaryCandidate] | None = None,
        fingerprint_paths: list[str] | None = None) -> AgentRecord:
    vendor = "google" if native else "openai"
    return AgentRecord(
        agent_id=agent_id, adapter=("native" if native else (adapter or agent_id)), display_name=agent_id,
        vendor=vendor, family="google" if native else "openai",
        executor=ExecutorKind.NATIVE if native else ExecutorKind.CLI,
        provider_channel=channels[0][1] if channels else "openai:default",
        account_fingerprint="default", selected_binary=selected_binary or ("native" if native else None),
        selected_entry_type="exe", version=version, health=health, auth_state=auth,
        capabilities=["code_read", "code_write"], efforts=["high"],
        model_options=[ModelOption(slug=slug, provider=vendor, provider_channel=channel, family="openai",
                                   tier=ModelTier.WORKHORSE, credential="verified", efforts=["high"])
                       for slug, channel in channels],
        mode_probes=probes or ({} if native else {"write": ModeProbeResult(mode="write", passed=True)}),
        candidates=candidates or [],
        credential_fingerprint=CredentialFingerprint(paths=fingerprint_paths or [], digest="d" * 24),
    )


def breaker(key: str, state: BreakerState, kind: FailureKind, *, reason: str = "r",
            cooldown: str | None = None) -> CircuitBreakerRecord:
    return CircuitBreakerRecord(key=key, state=state, failure_kind=kind, reason=reason, cooldown_until=cooldown)


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    for var, sub in {"OH_BROS_DATA_DIR": "data", "OH_BROS_CONFIG_DIR": "config", "OH_BROS_CACHE_DIR": "cache",
                     "OH_BROS_WORKTREE_ROOT": "wt"}.items():
        monkeypatch.setenv(var, str(tmp_path / sub))
    for var in ("OH_BROS_DEPTH", "OH_BROS_UI_HTML"):
        monkeypatch.delenv(var, raising=False)
    calls: list[dict] = []
    state = SimpleNamespace(records=[])

    def discover(self, *, mode="quick", reset_breaker=None, probe_agents=None, **_):
        calls.append({"mode": mode, "reset_breaker": reset_breaker, "probe_agents": probe_agents})
        if reset_breaker:
            self.breakers.reset(reset_breaker)
        return list(state.records)

    monkeypatch.setattr(DiscoveryEngine, "discover", discover)
    svc._JOBS.clear()
    svc._LOGIN_JOBS.clear()
    paths = resolve_paths()
    ensure_dirs(paths)
    project = tmp_path / "project"
    project.mkdir()
    return SimpleNamespace(paths=paths, ledger=Ledger(paths.db_path), calls=calls, state=state,
                           tmp=tmp_path, project=project)


def call(name: str, **kwargs) -> dict:
    result = getattr(app_tools, name)(**kwargs)
    assert isinstance(result.structured_content, dict), name
    return result.structured_content


def _view_status(env: SimpleNamespace, record: AgentRecord, *, breakers=(), disabled=frozenset()) -> dict:
    view = svc._View(env.paths, env.ledger)
    out = svc.agent_view(view, record, policy=RoutingPolicy(), prefs={}, router=None,
                         breakers=list(breakers), disabled=set(disabled))
    return out["status_summary"]


def _prepare(env: SimpleNamespace, request: str, *, agent: str = "codex", access: str = "read_only",
             brief: TaskBrief | None = None, run_id: str = "run-a") -> str:
    row, _ = env.ledger.prepare_task(
        run_id=run_id, request_id=request, project_root=str(env.project),
        brief=brief or TaskBrief(goal=f"goal {request}", access=AccessMode(access)), agent_id=agent,
        family="google" if agent.startswith("native:") else "openai", model="gpt-pro", effort="high",
        provider_channel="openai:default", tier="workhorse",
    )
    return row["task_id"]


def _set_state(env: SimpleNamespace, task_id: str, state: str) -> None:
    with env.ledger._tx() as conn:
        conn.execute("UPDATE tasks SET state = ?, revision = revision + 1 WHERE task_id = ?", (state, task_id))


# ── _derive_task_summary ────────────────────────────────────────────────────


def test_derive_task_summary_prefers_explicit_summary():
    brief = TaskBrief(goal="# 被忽略的标题", summary="  自定义摘要  文本  ", role="implement")
    assert svc._derive_task_summary(brief, "implement") == "自定义摘要 文本"
    assert svc._derive_task_summary(brief, None) == "自定义摘要 文本"


@pytest.mark.parametrize("goal,expected", [
    ("## 修复登录界面\n\n- 其他内容", "修复登录界面"),
    ("- 实现增量同步", "实现增量同步"),
    ("> 引用一段背景说明", "引用一段背景说明"),
    ("1. 首先初始化配置", "首先初始化配置"),
    ("* 重点*标记", "重点*标记"),
    ("`kimi login` 后重试", "kimi login 后重试"),
    ("- `code` fix", "code fix"),
    ("  多行   空白   折叠  ", "多行 空白 折叠"),
])
def test_derive_task_summary_markdown_goal_fallback(goal, expected):
    assert svc._derive_task_summary(TaskBrief(goal=goal, role="explore"), "explore") == expected


def test_derive_task_summary_skips_marker_only_lines():
    brief = TaskBrief(goal="#\n- * \n真正内容在这里", role="design")
    assert svc._derive_task_summary(brief, "design") == "真正内容在这里"


@pytest.mark.parametrize("role,expected", [
    ("explore", "代码调研"), ("design", "方案设计"), ("implement", "代码实现"),
    ("verify_review", "独立评审"), ("verify_ui", "界面验证"), ("weird", "任务执行"), (None, "任务执行"),
])
def test_derive_task_summary_role_label_fallback(role, expected):
    assert svc._derive_task_summary(TaskBrief(goal="  ", role="implement"), role) == expected
    assert svc._derive_task_summary(None, role) == expected


def test_derive_task_summary_cjk_truncation_is_utf8_clean():
    brief = TaskBrief(goal="实" * 100, role="implement")
    summary = svc._derive_task_summary(brief, "implement")
    assert summary.endswith("…")
    assert len(summary.encode("utf-8")) <= 96
    assert summary[:-1] == "实" * 31  # 93 bytes + 3-byte ellipsis, no split code points
    ascii_summary = svc._derive_task_summary(TaskBrief(goal="x" * 200, role="implement"), "implement")
    assert ascii_summary == "x" * 93 + "…"


def test_worker_view_and_task_view_emit_summary_and_run_objective(env):
    env.ledger.ensure_run("run-b", str(env.project), objective="交付目标 B")
    brief = TaskBrief(goal="## 修复登录界面\n\n- 先补测试", role="implement", summary="")
    tid = _prepare(env, "w1", brief=brief, run_id="run-b", access="write")
    env.ledger.claim_task_attempt(task_id=tid, account_key="openai:default", pid=os.getpid())
    snap = svc.build_snapshot("run-b", paths=env.paths)
    worker = next(w for w in snap["active_workers"] if w["task_id"] == tid)
    assert worker["summary"] == "修复登录界面"
    assert worker["run_objective"] == "交付目标 B"
    assert worker["goal"].startswith("## 修复登录界面")  # goal itself unchanged
    task = next(t for t in snap["selected_run"]["tasks"] if t["task_id"] == tid)
    assert task["summary"] == "修复登录界面"
    assert task["goal"].startswith("## 修复登录界面")


# ── agent_view.status_summary (8 canonical states) ──────────────────────────


def test_status_summary_ready_and_native(env):
    ss = _view_status(env, rec("codex"))
    assert (ss["status"], ss["severity"], ss["label_zh"], ss["action_kind"]) == ("ready", "ok", "可用", None)
    assert ss["login_supported"] and ss["login_command_display"] == "codex login"
    assert ss["auth_unverified"] is False
    native_ss = _view_status(env, rec("native:research", native=True))
    assert (native_ss["status"], native_ss["label_zh"], native_ss["is_native"]) == ("ready", "内置可用", True)
    assert native_ss["login_supported"] is False and native_ss["action_kind"] is None


def test_status_summary_disabled_with_secondary_breaker_note(env):
    record = rec("codex")
    quota = breaker("account:openai:default", BreakerState.OPEN, FailureKind.QUOTA_EXHAUSTED)
    ss = _view_status(env, record, breakers=[quota], disabled={"codex"})
    assert (ss["status"], ss["severity"], ss["label_zh"], ss["action_kind"]) == ("disabled", "muted", "已手动停用", "enable")
    assert any("额度已用尽" in note for note in ss["secondary_reasons_zh"])


def test_status_summary_absent(env):
    ss = _view_status(env, rec("kimi-code", health=HealthLevel.ABSENT, auth=AuthState.UNKNOWN))
    assert (ss["status"], ss["severity"], ss["label_zh"], ss["action_kind"]) == ("absent", "muted", "未安装", "refresh")


def test_status_summary_needs_login_variants(env):
    expired = breaker("account:openai:default", BreakerState.OPEN, FailureKind.AUTH_EXPIRED)
    ss = _view_status(env, rec("codex", auth=AuthState.UNKNOWN), breakers=[expired])
    assert (ss["status"], ss["severity"], ss["label_zh"], ss["action_kind"]) == (
        "needs_login", "error", "需要登录", "login")
    assert ss["cooldown_until"] is None or isinstance(ss["cooldown_until"], str)
    ss = _view_status(env, rec("codex", auth=AuthState.REQUIRED))
    assert ss["status"] == "needs_login" and ss["label_zh"] == "需要登录"
    ss = _view_status(env, rec("codex", auth=AuthState.FAILED))
    assert ss["status"] == "needs_login" and "凭证校验失败" in ss["reason_zh"]
    # HALF_OPEN auth-expired still demands login.
    half = breaker("account:openai:default", BreakerState.HALF_OPEN, FailureKind.AUTH_EXPIRED)
    assert _view_status(env, rec("codex"), breakers=[half])["status"] == "needs_login"


def test_status_summary_auth_unknown_never_misclassified_as_needs_login(env):
    record = rec("codex", auth=AuthState.UNKNOWN, fingerprint_paths=["/home/u/.codex/auth.json"])
    ss = _view_status(env, record)
    assert ss["status"] == "ready"
    assert ss["auth_unverified"] is True
    assert "尚未验证凭据，可点击深度检测确认" in ss["secondary_reasons_zh"]
    # API-key / Bedrock custom bindings report configure_auth instead of an interactive login.
    cfg = env.paths.config_dir / "custom_agents.yaml"
    cfg.write_text(yaml.safe_dump({"agents": {"codex": {"env": {"OPENAI_API_KEY": "sk-test-secret-value"}}}}),
                   encoding="utf-8")
    try:
        ss = _view_status(env, rec("codex", auth=AuthState.REQUIRED))
        assert ss["status"] == "needs_login" and ss["label_zh"] == "需要配置凭证"
        assert ss["action_kind"] == "configure_auth" and ss["login_supported"] is False
        assert "OPENAI_API_KEY" in ss["env_keys"]  # name only, never the value
        assert not any("sk-test-secret-value" in str(v) for v in json.loads(json.dumps(ss)).values())
    finally:
        cfg.unlink()


def test_status_summary_quota_rate_and_breaker_open(env):
    channels = (("gpt-pro", "openai:default"),)
    quota = breaker("account:openai:default", BreakerState.OPEN, FailureKind.QUOTA_EXHAUSTED,
                    cooldown="2026-12-09T12:00:00+00:00")
    ss = _view_status(env, rec("codex", channels=channels), breakers=[quota])
    assert (ss["status"], ss["severity"], ss["label_zh"], ss["action_kind"]) == (
        "quota_exhausted", "error", "额度已用尽", "reset_breaker")
    assert ss["cooldown_until"] == "2026-12-09T12:00:00+00:00"
    rate = breaker("account:openai:default", BreakerState.OPEN, FailureKind.RATE_LIMITED)
    ss = _view_status(env, rec("codex", channels=channels), breakers=[rate])
    assert (ss["status"], ss["label_zh"], ss["action_kind"]) == ("rate_limited", "限流冷却中", "reset_breaker")
    open_other = breaker("account:openai:default", BreakerState.OPEN, FailureKind.TIMEOUT, reason="连续超时")
    ss = _view_status(env, rec("codex", channels=channels), breakers=[open_other])
    assert (ss["status"], ss["label_zh"], ss["action_kind"]) == ("breaker_open", "已熔断断开", "reset_breaker")
    assert "连续超时" in ss["reason_zh"]


def test_status_summary_degraded_partial_channel_write_probe_and_half_open(env):
    two_channels = (("gpt-pro", "openai:default"), ("claude-opus", "anthropic:other"))
    partial = breaker("channel:anthropic:other", BreakerState.OPEN, FailureKind.RATE_LIMITED)
    ss = _view_status(env, rec("codex", channels=two_channels), breakers=[partial])
    assert (ss["status"], ss["label_zh"], ss["action_kind"]) == ("degraded", "能力受限", "reset_breaker")
    ss = _view_status(env, rec("codex", probes={"write": ModeProbeResult(mode="write", passed=False)}))
    assert ss["status"] == "degraded" and ss["action_kind"] == "probe"
    assert any("写入模式探测未通过" in note for note in ss["secondary_reasons_zh"])
    sandbox = breaker("mode:codex:1.0:write", BreakerState.OPEN, FailureKind.SANDBOX_BROKEN)
    ss = _view_status(env, rec("codex"), breakers=[sandbox])
    assert ss["status"] == "degraded" and "沙箱不可用" in ss["reason_zh"]
    half = breaker("account:openai:default", BreakerState.HALF_OPEN, FailureKind.TIMEOUT)
    ss = _view_status(env, rec("codex"), breakers=[half])
    assert (ss["status"], ss["label_zh"]) == ("degraded", "待验证恢复")


def test_status_summary_ignores_stale_version_and_foreign_breakers(env):
    stale = breaker("mode:codex:0.9:write", BreakerState.OPEN, FailureKind.TIMEOUT)
    foreign = breaker("channel:google:default", BreakerState.OPEN, FailureKind.QUOTA_EXHAUSTED)
    ss = _view_status(env, rec("codex", version="1.0"), breakers=[stale, foreign])
    assert ss["status"] == "ready"


# ── overview_summary ────────────────────────────────────────────────────────


def test_overview_summary_counts_and_emergency_preservation(env):
    env.state.records = [
        rec("codex"),
        rec("kimi-code", health=HealthLevel.ABSENT, auth=AuthState.UNKNOWN),
        rec("native:research", native=True),
        rec("claude-code", auth=AuthState.REQUIRED),
    ]
    t_running = _prepare(env, "r1", access="write")
    t_queued = _prepare(env, "r2")
    t_decision = _prepare(env, "r3")
    t_failed = _prepare(env, "r4")
    _prepare(env, "r5", agent="native:research")  # prepared native -> prepared_pending bucket
    env.ledger.claim_task_attempt(task_id=t_running, account_key="openai:default", pid=os.getpid())
    _set_state(env, t_queued, "queued")
    _set_state(env, t_decision, "needs_decision")
    _set_state(env, t_failed, "failed")
    snap = svc.build_snapshot(paths=env.paths)
    overview = snap["overview_summary"]
    assert overview["running_count"] == 1  # queued CLI task must NOT be double-counted as running
    assert overview["queued_count"] == 2  # queued CLI + prepared native
    assert overview["selected_attention_count"] == 2
    assert overview["global_attention_count"] == 2
    assert (overview["agents_total"], overview["agents_ready"], overview["agents_issue_count"]) == (2, 1, 1)
    assert [a["agent_id"] for a in overview["issue_agents"]] == ["claude-code"]
    assert overview["issue_agents"][0]["action_kind"] == "login"
    trimmed = svc._fit_snapshot(snap, limit=200)
    assert trimmed["overview_summary"] == overview  # preserved verbatim under emergency truncation
    assert len(json.dumps(trimmed, ensure_ascii=False).encode("utf-8")) <= svc.SNAPSHOT_MAX_BYTES


# ── launch_login security ───────────────────────────────────────────────────


class _FakeProc:
    pid = 4242

    def __init__(self) -> None:
        self.returncode: int | None = None

    def poll(self) -> int | None:
        return self.returncode


def _popen_spy(monkeypatch: pytest.MonkeyPatch, *, os_name: str = "nt") -> tuple[list, list]:
    calls: list[tuple[list, dict]] = []
    procs: list[_FakeProc] = []

    def fake(args, **kwargs):
        calls.append((list(args), kwargs))
        proc = _FakeProc()
        procs.append(proc)
        return proc

    # Exercise the Windows console branch without changing the host OS seen by pathlib.
    monkeypatch.setattr(svc, "os", SimpleNamespace(name=os_name, environ=os.environ))
    monkeypatch.setattr(subprocess, "Popen", fake)
    return calls, procs


def _exe(tmp: Path, name: str = "cli.exe") -> str:
    path = tmp / "bin" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"MZ")
    return str(path)


def test_launch_login_rejects_native_and_unknown(env):
    env.state.records = [rec("native:research", native=True)]
    out = svc.agent_action("launch_login", "native:research", paths=env.paths)
    assert not out["ok"] and "Native" in out["error"]
    assert svc.agent_action("launch_login", "ghost", paths=env.paths)["ok"] is False


@pytest.mark.parametrize("adapter,expected_args,display", [
    ("claude-code", ["auth", "login"], "claude auth login"),
    ("codex", ["login"], "codex login"),
    ("kimi-code", ["login"], "kimi login"),
])
def test_launch_login_allowlisted_argv(env, monkeypatch, adapter, expected_args, display):
    exe = _exe(env.tmp, f"{adapter}.exe")
    env.state.records = [rec(adapter, selected_binary=exe,
                             candidates=[BinaryCandidate(path=exe, source="known", entry_type="exe")])]
    calls, _ = _popen_spy(monkeypatch)
    monkeypatch.setenv("OH_BROS_SECRET_MARKER", "should-not-inherit")
    out = svc.agent_action("launch_login", adapter, paths=env.paths)
    assert out["ok"] and out["mode"] == "launched" and out["command_display"] == display
    assert len(calls) == 1
    args, kwargs = calls[0]
    assert args[:2] == [sys.executable, "-c"]
    assert args[3:] == [exe, *expected_args]
    child_env = kwargs["env"]
    assert not any(k.startswith("OH_BROS_") and k != "OH_BROS_DEPTH" for k in child_env)
    assert child_env["OH_BROS_DEPTH"] == "1"
    assert kwargs["stdin"] is None and kwargs["stdout"] is None and kwargs["stderr"] is None
    assert kwargs["close_fds"] is True
    assert Path(kwargs["cwd"]).is_dir()


def test_launch_login_posix_uses_manual_guide_even_for_known_exe(env, monkeypatch):
    calls, _ = _popen_spy(monkeypatch, os_name="posix")
    exe = _exe(env.tmp, "codex.exe")
    env.state.records = [rec("codex", selected_binary=exe, candidates=[BinaryCandidate(path=exe, source="known")])]
    out = svc.agent_action("launch_login", "codex", paths=env.paths)
    assert out["ok"] and out["mode"] == "manual_guide"
    assert not calls and not svc._LOGIN_JOBS


def test_launch_login_manual_guide_for_unsupported_and_api_key_modes(env, monkeypatch):
    calls, _ = _popen_spy(monkeypatch)
    dsh = _exe(env.tmp, "dsh.exe")
    env.state.records = [rec("deepseek-harness", adapter="deepseek-harness", selected_binary=dsh,
                             candidates=[BinaryCandidate(path=dsh, source="known")])]
    out = svc.agent_action("launch_login", "deepseek-harness", paths=env.paths)
    assert out["ok"] and out["mode"] == "manual_guide" and out["reason"] == "unsupported_adapter"
    assert "DEEPSEEK_API_KEY" in out["env_keys"] and calls == []
    custom = _exe(env.tmp, "mine.exe")
    env.state.records = [rec("my-cli", adapter=None, selected_binary=custom,
                             candidates=[BinaryCandidate(path=custom, source="user_config")])]
    out = svc.agent_action("launch_login", "my-cli", paths=env.paths)
    assert out["mode"] == "manual_guide" and calls == []
    cfg = env.paths.config_dir / "custom_agents.yaml"
    cfg.write_text(yaml.safe_dump({"agents": {"codex": {
        "adapter": "codex", "env": {"OPENAI_API_KEY": "sk-live-secret", "CODEX_HOME": str(env.tmp / "cx")}}}}),
        encoding="utf-8")
    exe = _exe(env.tmp, "codex.exe")
    env.state.records = [rec("codex", selected_binary=exe,
                             candidates=[BinaryCandidate(path=exe, source="known")])]
    out = svc.agent_action("launch_login", "codex", paths=env.paths)
    assert out["mode"] == "manual_guide" and out["reason"] == "api_key_or_unsupported"
    assert "CODEX_HOME" in out["env_keys"] and "当前已绑定独立配置目录：CODEX_HOME" in out["guide_zh"]
    assert "sk-live-secret" not in json.dumps(out, ensure_ascii=False)
    cfg.write_text(yaml.safe_dump({"agents": {"codex": {"env": {"CLAUDE_CODE_USE_BEDROCK": "true"}}}}),
                   encoding="utf-8")
    out = svc.agent_action("launch_login", "codex", paths=env.paths)
    assert out["mode"] == "manual_guide" and calls == []


def test_launch_login_cmd_trust_rules(env, monkeypatch):
    calls, _ = _popen_spy(monkeypatch)
    untrusted = env.tmp / "bin" / "evil.cmd"
    untrusted.parent.mkdir(parents=True, exist_ok=True)
    untrusted.write_text("@echo off\n")
    env.state.records = [rec("codex", selected_binary=str(untrusted),
                             candidates=[BinaryCandidate(path=str(untrusted), source="user_config", entry_type="cmd")])]
    out = svc.agent_action("launch_login", "codex", paths=env.paths)
    assert out["mode"] == "manual_guide" and out["reason"] == "binary_not_trusted" and calls == []
    # A trusted npm shim only launches as [node_exe, entry_js, ...] with verified local node.
    shim_dir = env.tmp / "npm"
    entry = shim_dir / "node_modules" / "@openai" / "codex" / "bin" / "codex.js"
    entry.parent.mkdir(parents=True)
    entry.write_text("// cli\n", encoding="utf-8")
    (shim_dir / "node.exe").write_bytes(b"MZ")
    shim = shim_dir / "codex.cmd"
    shim.write_text(f'@IF EXIST "%~dp0\\node.exe" SET "_prog=%~dp0\\node.exe"\n"%_prog%" "%~dp0\\{entry.relative_to(shim_dir)}" %*\n',
                    encoding="utf-8")
    env.state.records = [rec("codex", selected_binary=str(shim),
                             candidates=[BinaryCandidate(path=str(shim), source="known", entry_type="cmd")])]
    out = svc.agent_action("launch_login", "codex", paths=env.paths)
    assert out["ok"] and out["mode"] == "launched"
    args, _ = calls[-1]
    assert args[3:] == [str(shim_dir / "node.exe"), str(entry), "login"]
    # Missing local node.exe and no shim entrypoint -> fail closed to the manual guide.
    (shim_dir / "node.exe").unlink()
    shim.write_text("@echo off\r\nnode whatever.js %*\r\n", encoding="utf-8")
    svc._LOGIN_JOBS.clear()  # dedup must not resurrect the previous active job
    env.state.records = [rec("codex", selected_binary=str(shim),
                             candidates=[BinaryCandidate(path=str(shim), source="localappdata", entry_type="cmd")])]
    out = svc.agent_action("launch_login", "codex", paths=env.paths)
    assert out["mode"] == "manual_guide" and out["reason"] == "binary_not_trusted"


def test_launch_login_deduplicates_active_binding(env, monkeypatch):
    exe = _exe(env.tmp, "codex.exe")
    env.state.records = [rec("codex", selected_binary=exe,
                             candidates=[BinaryCandidate(path=exe, source="known")])]
    _popen_spy(monkeypatch)
    first = svc.agent_action("launch_login", "codex", paths=env.paths)
    second = svc.agent_action("launch_login", "codex", paths=env.paths)
    assert first["ok"] and second["ok"] and second["job_id"] == first["job_id"]
    assert second.get("deduplicated") is True
    assert len(svc._LOGIN_JOBS) == 1


# ── check_login / verify_login ──────────────────────────────────────────────


def _launch_codex(env, monkeypatch) -> tuple[str, list]:
    exe = _exe(env.tmp, "codex.exe")
    env.state.records = [rec("codex", selected_binary=exe,
                             candidates=[BinaryCandidate(path=exe, source="known")])]
    calls, _ = _popen_spy(monkeypatch)
    out = svc.agent_action("launch_login", "codex", paths=env.paths)
    assert out["ok"] and out["mode"] == "launched"
    return out["job_id"], calls


def test_check_login_unchanged_exited_and_expired(env, monkeypatch):
    job_id, _ = _launch_codex(env, monkeypatch)
    out = svc.agent_action("check_login", "codex", job_id, paths=env.paths)
    assert (out["ok"], out["status"], out["job_id"]) == (True, "unchanged", job_id)
    assert "等待完成认证" in out["message_zh"]
    svc._LOGIN_JOBS[job_id]["proc"].returncode = 0
    out = svc.agent_action("check_login", "codex", job_id, paths=env.paths)
    assert out["status"] == "exited_unchanged" and "未检测到凭据变更" in out["message_zh"]
    assert svc._LOGIN_JOBS[job_id]["status"] == "exited_unchanged"
    svc._LOGIN_JOBS[job_id]["expires_at"] = time.time() - 1
    assert svc.check_agent_login("codex", job_id, paths=env.paths)["status"] == "exited_unchanged"
    job_id, _ = _launch_codex(env, monkeypatch)
    svc._LOGIN_JOBS[job_id]["expires_at"] = time.time() - 1
    out = svc.agent_action("check_login", "codex", job_id, paths=env.paths)
    assert out["status"] == "expired"
    assert svc.agent_action("check_login", "codex", "login-nope", paths=env.paths)["ok"] is False
    assert svc.agent_action("check_login", "codex", None, paths=env.paths)["ok"] is True  # latest job


def test_verify_login_recovers_only_auth_expired_breakers(env, monkeypatch):
    job_id, _ = _launch_codex(env, monkeypatch)
    owned_auth = breaker("account:openai:default", BreakerState.OPEN, FailureKind.AUTH_EXPIRED)
    owned_quota = breaker("channel:openai:default", BreakerState.OPEN, FailureKind.QUOTA_EXHAUSTED)
    foreign_rate = breaker("channel:google:default", BreakerState.OPEN, FailureKind.RATE_LIMITED)
    for b in (owned_auth, owned_quota, foreign_rate):
        env.ledger.save_breaker(b)
    invalidated: list[str] = []
    monkeypatch.setattr(mcp_server, "_invalidate_quick_discovery_cache", lambda: invalidated.append("hit"))
    changed = {"flag": False}
    real_fingerprint = svc.capture_credential_fingerprint

    def fake_fingerprint(agent_id, **kwargs):
        if changed["flag"]:
            return CredentialFingerprint(digest="z" * 24)
        return real_fingerprint(agent_id, **kwargs)

    monkeypatch.setattr(svc, "capture_credential_fingerprint", fake_fingerprint)
    changed["flag"] = True  # credential files touched -> check delegates to verify
    env.state.records = [rec("codex", selected_binary=_exe(env.tmp, "codex.exe"),
                             candidates=[BinaryCandidate(path=_exe(env.tmp, "codex.exe"), source="known")])]
    out = svc.agent_action("check_login", "codex", job_id, paths=env.paths)
    assert out["status"] == "verified" and out["auth_state"] == "verified"
    assert out["cleared_breakers"] == ["account:openai:default"]
    remaining = {b.key for b in env.ledger.list_breakers()}
    assert "channel:openai:default" in remaining and "channel:google:default" in remaining
    assert invalidated == ["hit"]
    assert env.calls[-1]["mode"] == "quick"  # quick discovery refreshed for this agent
    assert svc._LOGIN_JOBS[job_id]["status"] == "verified"
    svc._LOGIN_JOBS[job_id]["expires_at"] = time.time() - 1
    for _ in range(2):
        assert svc.check_agent_login("codex", job_id, paths=env.paths)["status"] == "verified"
    assert invalidated == ["hit"]


def test_verify_login_still_blocked_keeps_everything(env):
    env.ledger.save_breaker(breaker("account:openai:default", BreakerState.OPEN, FailureKind.AUTH_EXPIRED))
    env.state.records = [rec("codex", auth=AuthState.UNKNOWN)]
    out = svc.agent_action("verify_login", "codex", None, paths=env.paths)
    assert out["ok"] and out["status"] == "still_blocked"
    assert "凭证过期熔断" in out["reason_zh"]
    assert {b.key for b in env.ledger.list_breakers()} == {"account:openai:default"}
    for b in env.ledger.list_breakers():
        env.ledger.delete_breaker(b.key)
    env.ledger.save_breaker(breaker("channel:openai:default", BreakerState.CLOSED, FailureKind.AUTH_EXPIRED))
    env.state.records = [rec("codex", auth=AuthState.FAILED)]
    out = svc.agent_action("verify_login", "codex", None, paths=env.paths)
    assert out["status"] == "still_blocked" and "凭证校验仍未通过" in out["reason_zh"]
    assert len(env.ledger.list_breakers()) == 1  # nothing deleted on failure


def test_recursion_guard_blocks_login_actions_before_any_side_effect(env, monkeypatch):
    exe = _exe(env.tmp, "codex.exe")
    env.state.records = [rec("codex", selected_binary=exe,
                             candidates=[BinaryCandidate(path=exe, source="known")])]
    calls, _ = _popen_spy(monkeypatch)
    monkeypatch.setenv("OH_BROS_DEPTH", "1")
    for action in ("launch_login", "check_login", "verify_login"):
        out = call("oh_bros_ui_agent_action", action=action, agent_id="codex")
        assert not out["ok"] and "Recursion blocked" in out["error"], action
    assert calls == [] and env.calls == [] and not svc._LOGIN_JOBS


# ── config_save preset switching ────────────────────────────────────────────


PREFS_TEXT = (
    "# user comment\n"
    "routing:\n"
    "  preset: default\n"
    "  min_tier: flagship\n"
    "  min_effort: high\n"
    "  per_role:\n"
    "    verify_review:\n"
    "      min_tier: workhorse\n"
    "  denied_models: [gpt-pro]\n"
    "  min_lane: standard\n"
    "concurrency:\n"
    "  max_global: 4\n"
    "disabled_agents: [codex]\n"
)


def test_config_get_exposes_raw_sha256(env):
    prefs = env.paths.config_dir / "preferences.yaml"
    prefs.write_text(PREFS_TEXT, encoding="utf-8")
    got = svc.config_get(paths=env.paths)
    assert got["preferences"]["raw_sha256"] == hashlib.sha256(prefs.read_bytes()).hexdigest()


def test_config_save_preset_removes_stale_globals_and_preserves_the_rest(env):
    prefs = env.paths.config_dir / "preferences.yaml"
    prefs.write_text(PREFS_TEXT, encoding="utf-8")
    sha = hashlib.sha256(prefs.read_bytes()).hexdigest()
    out = svc.config_save("preferences", preset="no_fast", expected_sha256=sha, paths=env.paths)
    assert out["ok"] and out["preview"]["valid"]
    assert out["raw_sha256"] == hashlib.sha256(prefs.read_bytes()).hexdigest()
    saved = yaml.safe_load(prefs.read_text(encoding="utf-8"))
    routing = saved["routing"]
    assert routing["preset"] == "no_fast"
    assert "min_tier" not in routing and "min_effort" not in routing
    assert routing["per_role"] == {"verify_review": {"min_tier": "workhorse"}}
    assert routing["denied_models"] == ["gpt-pro"] and routing["min_lane"] == "standard"
    assert saved["concurrency"] == {"max_global": 4} and saved["disabled_agents"] == ["codex"]
    policy = svc.validate_preferences(saved)
    assert policy.preset == "no_fast" and policy.min_tier == ModelTier.WORKHORSE
    assert policy.min_effort is None
    # Unknown preset and conflict are rejected without touching disk.
    prefs.write_text(PREFS_TEXT, encoding="utf-8")
    bad = svc.config_save("preferences", preset="nope", expected_sha256=sha, paths=env.paths)
    assert not bad["ok"] and "preset" in bad["error"]
    conflict = svc.config_save("preferences", preset="no_fast", expected_sha256="0" * 64, paths=env.paths)
    assert conflict["ok"] is False and conflict["conflict"] is True
    assert conflict["error"] == "配置文件已被其他操作更新，请刷新后重试。"
    assert prefs.read_text(encoding="utf-8") == PREFS_TEXT


def test_config_save_expected_sha256_on_plain_saves_and_callers_keep_working(env):
    prefs = env.paths.config_dir / "preferences.yaml"
    prefs.write_text(PREFS_TEXT, encoding="utf-8")
    data = {"routing": {"preset": "flagship"}}
    conflict = svc.config_save("preferences", data=data, expected_sha256="f" * 64, paths=env.paths)
    assert conflict["conflict"] is True and not conflict["ok"]
    out = svc.config_save("preferences", data=data, expected_sha256=hashlib.sha256(prefs.read_bytes()).hexdigest(), paths=env.paths)
    assert out["ok"] and out["raw_sha256"] == hashlib.sha256(prefs.read_bytes()).hexdigest()
    # Existing callers (no new kwargs) still work end to end.
    out = call("oh_bros_ui_config_save", target="preferences", raw_yaml="routing:\n  preset: default\n")
    assert out["ok"] and yaml.safe_load(prefs.read_text(encoding="utf-8")) == {"routing": {"preset": "default"}}
    out = call("oh_bros_ui_config_save", target="preferences", preset="flagship")
    assert out["ok"] and yaml.safe_load(prefs.read_text(encoding="utf-8"))["routing"]["preset"] == "flagship"
    # toggle_disabled participates in the same lock and still flips membership.
    toggled = call("oh_bros_ui_agent_action", action="toggle_disabled", agent_id="codex")
    assert toggled["ok"] and toggled["disabled"] is True
    toggled = call("oh_bros_ui_agent_action", action="toggle_disabled", agent_id="codex")
    assert toggled["ok"] and toggled["disabled"] is False


@pytest.mark.parametrize("kind,expected", [
    (FailureKind.AUTH_EXPIRED, "needs_login"), (FailureKind.QUOTA_EXHAUSTED, "quota_exhausted"),
    (FailureKind.RATE_LIMITED, "rate_limited"), (FailureKind.TIMEOUT, "breaker_open"),
])
def test_status_distinguishes_remaining_routes_from_total_outage(env, kind, expected):
    record = rec("codex", channels=(("first", "a:one"), ("other", "b:two"), ("spare", "b:two")))
    first = breaker("channel:a:one", BreakerState.OPEN, kind)
    other = breaker("model:b:two#other", BreakerState.OPEN, kind)
    partial = _view_status(env, record, breakers=[first, other])
    assert partial["status"] == "degraded"
    assert any("channel:a:one" in note for note in partial["secondary_reasons_zh"])
    for last in ("model:b:two#spare", "channel:b:two"):
        assert _view_status(env, record, breakers=[first, other, breaker(last, BreakerState.OPEN, kind)])["status"] == expected


def test_unknown_version_mode_breakers_follow_available_modes(env):
    record = rec("codex", version=None)
    write = breaker("mode:codex:unknown:write", BreakerState.OPEN, FailureKind.TIMEOUT)
    assert _view_status(env, record, breakers=[write])["status"] == "degraded"
    read = breaker("mode:codex:unknown:read_only", BreakerState.OPEN, FailureKind.TIMEOUT)
    assert _view_status(env, record, breakers=[write, read])["status"] == "breaker_open"


def test_overview_counts_ignore_row_limits_and_native_queued_overlap(env, monkeypatch):
    _prepare(env, "attention", run_id="other")
    env.ledger.ensure_run("selected", str(env.project), objective="larger than the view")
    with env.ledger._tx() as conn:
        conn.execute("UPDATE tasks SET state='failed' WHERE run_id='other'")
        groups = [("native:research", "prepared", 205), ("native:research", "queued", 2),
                  ("codex", "queued", 1), ("codex", "needs_decision", 221), ("codex", "failed", 81)]
        for agent, state, n in groups:
            conn.executemany("""
                INSERT INTO tasks(task_id, run_id, request_id, role, agent_id, family, state, brief_json, created_at, updated_at)
                VALUES (?, 'selected', ?, 'implement', ?, 'openai', ?, '{}', '2026-01-01', '2026-01-01')
            """, [(f"{agent}-{state}-{i}", f"{agent}-{state}-{i}", agent, state) for i in range(n)])
    # Exercise the real slice limits and aggregate queries without per-row filesystem projections.
    monkeypatch.setattr(svc, "task_view", lambda view, row, scopes: {"state": row["state"]})
    overview = svc.build_snapshot("selected", paths=env.paths)["overview_summary"]
    assert (overview["queued_count"], overview["running_count"]) == (208, 0)
    assert (overview["selected_attention_count"], overview["global_attention_count"]) == (302, 303)


def test_login_requires_trusted_exe_and_adapter_entry(env, monkeypatch):
    calls, _ = _popen_spy(monkeypatch)
    exe = _exe(env.tmp, "codex.exe")
    env.state.records = [rec("codex", selected_binary=exe, candidates=[BinaryCandidate(path=exe, source="user_config")])]
    assert svc.launch_agent_login("codex", paths=env.paths)["mode"] == "manual_guide"
    root = env.tmp / "npm"
    root.mkdir()
    shim = root / "codex.cmd"
    env.state.records = [rec("codex", selected_binary=str(shim), candidates=[BinaryCandidate(path=str(shim), source="path")])]
    (root / "node.exe").touch()
    for rel in ("../npm-extra/node_modules/@openai/codex/bin/codex.js", "node_modules/@fake/codex/bin/codex.js",
                "node_modules/@openai/codex/private.js"):
        entry = root / rel
        entry.parent.mkdir(parents=True, exist_ok=True)
        entry.touch()
        shim.write_text(f'"%~dp0/{rel}" %*', encoding="utf-8")
        assert svc.launch_agent_login("codex", paths=env.paths)["mode"] == "manual_guide"
    entry = root / "node_modules/@openai/codex/bin/codex.js"
    entry.parent.mkdir(parents=True, exist_ok=True)
    entry.touch()
    shim.write_text('"%~dp0/node_modules/@openai/codex/bin/codex.js" %*')
    for node in (root / "node.cmd", root / "directory.exe", root / "missing.exe"):
        if node.suffix == ".cmd":
            node.touch()
        elif node.name == "directory.exe":
            node.mkdir()
        monkeypatch.setattr(svc, "_resolve_node_exe", lambda _, candidate=node: candidate)
        assert svc.launch_agent_login("codex", paths=env.paths)["mode"] == "manual_guide"
    assert calls == []


def test_check_and_verify_reject_native_and_validate_job_before_probe(env, monkeypatch):
    job_id, _ = _launch_codex(env, monkeypatch)
    alias = rec("builtin", native=True)
    env.state.records += [alias, rec("other")]
    env.ledger.save_agent_record(alias)
    auth = breaker("account:openai:default", BreakerState.OPEN, FailureKind.AUTH_EXPIRED)
    env.ledger.save_breaker(auth)
    env.calls.clear()
    for action in (svc.check_agent_login, svc.verify_agent_login):
        for native in ("native:research", "builtin"):
            assert not action(native, paths=env.paths)["ok"]
        assert not action("codex", "missing", paths=env.paths)["ok"]
        assert not action("other", job_id, paths=env.paths)["ok"]
    env.state.records[0] = rec("codex").model_copy(update={"account_fingerprint": "changed"})
    assert not svc.verify_agent_login("codex", job_id, paths=env.paths)["ok"]
    svc._LOGIN_JOBS[job_id]["expires_at"] = time.time() - 1
    assert svc.verify_agent_login("codex", job_id, paths=env.paths)["status"] == "expired"
    assert svc._LOGIN_JOBS[job_id]["status"] == "expired"
    assert all(call["mode"] == "quick" for call in env.calls)
    assert env.ledger.get_breaker(auth.key) == auth


def test_login_uses_bound_credentials_and_keeps_env_values_out_of_jobs(env, monkeypatch):
    calls, _ = _popen_spy(monkeypatch)
    exe = _exe(env.tmp)
    env.state.records = [rec("codex", selected_binary=exe, candidates=[BinaryCandidate(path=exe, source="known")])]
    config_path = env.paths.config_dir / "custom_agents.yaml"
    creds = str(env.tmp / "custom-auth")
    binding = {"credential_paths": [creds], "env": {"EXTRA_LOGIN_MARKER": "private-binding-value"}}
    config_path.write_text(yaml.safe_dump({"agents": {"codex": binding}}))
    assert svc.launch_agent_login("codex", paths=env.paths)["mode"] == "manual_guide"
    assert not _view_status(env, env.state.records[0])["login_supported"]
    assert not calls
    binding["env"]["CODEX_HOME"] = str(env.tmp)
    config_path.write_text(yaml.safe_dump({"agents": {"codex": binding}}))
    monkeypatch.setenv("OPENAI_API_KEY", "inherited-key")
    job = svc.launch_agent_login("codex", paths=env.paths)
    assert job["mode"] == "launched"
    child = calls[0][1]["env"]
    assert "OPENAI_API_KEY" not in child and child["CODEX_HOME"] == str(env.tmp)
    stored = svc._LOGIN_JOBS[job["job_id"]]
    assert stored["credential_paths"] == [creds]
    assert "env_overrides" not in stored and "private-binding-value" not in repr(stored)
    assert svc.check_agent_login("codex", job["job_id"], paths=env.paths)["status"] == "unchanged"


def test_launch_immediately_replaces_closed_window(env, monkeypatch):
    job_id, calls = _launch_codex(env, monkeypatch)
    svc._LOGIN_JOBS[job_id]["proc"].returncode = 0
    fresh = svc.launch_agent_login("codex", paths=env.paths)
    assert fresh["mode"] == "launched" and fresh["job_id"] != job_id and len(calls) == 2
    assert svc.check_agent_login("codex", job_id, paths=env.paths)["status"] == "exited_unchanged"


def test_probe_and_quick_refresh_cannot_change_real_unrelated_breakers(env, monkeypatch):
    record = rec("codex", channels=(("gpt", "openai:default"), ("shared", "proxy:shared")))
    cases = {
        "account:openai:default": FailureKind.AUTH_EXPIRED, "channel:openai:default": FailureKind.QUOTA_EXHAUSTED,
        "model:openai:default#gpt": FailureKind.RATE_LIMITED, "channel:proxy:shared": FailureKind.AUTH_EXPIRED,
        "channel:other:default": FailureKind.RATE_LIMITED,
    }
    originals = [breaker(key, BreakerState.OPEN, kind, cooldown="2000-01-01T00:00:00+00:00") for key, kind in cases.items()]
    for original in originals:
        env.ledger.save_breaker(original)

    def discover(self, *, mode, probe_agents=None):
        assert isinstance(self.breakers, CircuitBreakerManager)
        if mode == "probe":
            assert probe_agents == ["codex"]
            for key in ("account:openai:default", "channel:openai:default", "model:openai:default#gpt"):
                self.breakers.record_success(key)
        else:
            for key in cases:
                self.breakers.evaluate(key)
        return [record]

    monkeypatch.setattr(DiscoveryEngine, "discover", discover)
    verified = svc.verify_agent_login("codex", paths=env.paths)
    assert verified["status"] == "verified" and verified["cleared_breakers"] == ["account:openai:default"]
    for original in originals[1:]:
        assert env.ledger.get_breaker(original.key) == original


@pytest.mark.parametrize("failure", ["inactive_verified", "probe_auth_expired"])
def test_verified_status_needs_evidence_on_active_channel(env, monkeypatch, failure):
    job_id, _ = _launch_codex(env, monkeypatch)
    record = rec("codex", channels=(("gpt", "openai:default"), ("shared", "proxy:shared")))
    observed = breaker("channel:openai:default", BreakerState.OPEN, FailureKind.AUTH_EXPIRED)
    env.ledger.save_breaker(observed)

    def discover(self, *, mode, probe_agents=None):
        if mode == "probe":
            if failure == "inactive_verified":
                record.model_options[0] = record.model_options[0].model_copy(update={"credential": "present"})
            else:
                self.breakers.record_failure(key=observed.key, failure_kind=FailureKind.AUTH_EXPIRED, reason="expired")
        return [record]

    monkeypatch.setattr(DiscoveryEngine, "discover", discover)
    assert svc.verify_agent_login("codex", job_id, paths=env.paths)["status"] == "still_blocked"
    svc._LOGIN_JOBS[job_id]["expires_at"] = time.time() - 1
    assert svc.check_agent_login("codex", job_id, paths=env.paths)["status"] == "still_blocked"
    assert env.ledger.get_breaker(observed.key) == observed


@pytest.mark.parametrize("kind", [FailureKind.QUOTA_EXHAUSTED, FailureKind.AUTH_EXPIRED])
def test_verify_conditional_delete_preserves_newer_failure(env, monkeypatch, kind):
    original = breaker("channel:openai:default", BreakerState.OPEN, FailureKind.AUTH_EXPIRED)
    replacement = original.model_copy(update={"failure_kind": kind, "opened_at": "new" if kind == original.failure_kind else None})
    env.ledger.save_breaker(original)

    def discover(self, *, mode, probe_agents=None):
        if mode == "probe":
            env.ledger.save_breaker(replacement)
        return [rec("codex")]

    monkeypatch.setattr(DiscoveryEngine, "discover", discover)
    assert svc.verify_agent_login("codex", paths=env.paths)["cleared_breakers"] == []
    assert env.ledger.get_breaker(original.key) == replacement
    assert not env.ledger.delete_breaker_if_matches(original.key, failure_kind=FailureKind.RATE_LIMITED.value)
    assert env.ledger.delete_breaker_if_matches(original.key, failure_kind=kind.value)


@pytest.mark.parametrize("content", [{"data": {}}, {"raw_yaml": ""}])
def test_preferences_cas_uses_exact_bom_crlf_bytes_and_rejects_mixed_inputs(env, content):
    prefs = env.paths.config_dir / "preferences.yaml"
    raw = b"\xef\xbb\xbf" + PREFS_TEXT.replace("\n", "\r\n").encode()
    prefs.write_bytes(raw)
    initial = svc.config_get(paths=env.paths)["preferences"]
    assert initial["raw_sha256"] == hashlib.sha256(raw).hexdigest()
    rejected = svc.config_save("preferences", paths=env.paths, preset="no_fast", **content)
    assert rejected == {"ok": False, "error": "preset cannot be combined with data or raw_yaml."}
    assert prefs.read_bytes() == raw
    saved = svc.config_save("preferences", paths=env.paths, preset="no_fast", expected_sha256=initial["raw_sha256"])
    assert saved["ok"] and Path(saved["backup_path"]).read_bytes() == raw
    assert saved["raw_sha256"] == hashlib.sha256(prefs.read_bytes()).hexdigest()
    assert svc.config_get(paths=env.paths)["preferences"]["raw_sha256"] == saved["raw_sha256"]


def _competing_preferences_writer(action, sha, attempting, results):
    paths = resolve_paths()
    real_mutex = svc._file_mutex

    def signal_lock_attempt(path):
        assert path == paths.config_dir / ".preferences.lock"
        attempting.set()
        return real_mutex(path)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(svc, "_file_mutex", signal_lock_attempt)
        if action == "toggle":
            result = svc.toggle_disabled("codex", paths=paths)
        elif action == "preset":
            result = svc.config_save("preferences", paths=paths, preset="default", expected_sha256=sha)
        else:
            result = svc.config_save("preferences", paths=paths, data={}, expected_sha256=sha)
        results.put(result)


@pytest.mark.parametrize("action", ["plain", "preset", "toggle"])
def test_preferences_writers_serialize_across_processes(env, monkeypatch, action):
    import multiprocessing

    prefs = env.paths.config_dir / "preferences.yaml"
    prefs.write_bytes(b"{}\n")
    sha = hashlib.sha256(prefs.read_bytes()).hexdigest()
    ctx = multiprocessing.get_context("spawn")
    attempting, results = ctx.Event(), ctx.Queue()
    contender = ctx.Process(target=_competing_preferences_writer, args=(action, sha, attempting, results))
    preview = svc.config_preview

    def start_contender_inside_save(*args, **kwargs):
        contender.start()
        assert attempting.wait(30), "competing writer did not reach the preferences file lock"
        return preview(*args, **kwargs)

    monkeypatch.setattr(svc, "config_preview", start_contender_inside_save)
    try:
        first = svc.config_save("preferences", paths=env.paths, preset="no_fast", expected_sha256=sha)
        assert first["ok"]
        contender.join(30)
        assert contender.exitcode == 0
        second = results.get(timeout=3)
        final = yaml.safe_load(prefs.read_bytes())
        assert final["routing"]["preset"] == "no_fast"
        if action == "toggle":
            assert second["ok"] and final["disabled_agents"] == ["codex"]
        else:
            assert not second["ok"] and second["conflict"]
            assert hashlib.sha256(prefs.read_bytes()).hexdigest() == first["raw_sha256"]
    finally:
        if contender.is_alive():
            contender.terminate()
            contender.join(5)
        results.close()
