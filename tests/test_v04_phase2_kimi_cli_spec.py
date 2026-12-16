"""Frozen cross-family specification tests for v0.4 Phase 2 (`kimi-code`).

Covers ``docs/dev/v0.4-liveness-kimi-contracts.md`` AC-P2.1..AC-P2.4. New production
symbols are imported lazily inside test bodies so ``pytest --collect-only`` succeeds on
the pre-Phase-2 baseline while the tests fail RED until the implementation lands.
Every test is hermetic: temporary HOME, KIMI_CODE_HOME, PATH, config roots and ledger.
"""

from __future__ import annotations

import inspect
import json
import os
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

from oh_bros.adapters.base import NormalizedEvent
from oh_bros.contracts import AccessMode, AgentRecord, AuthState, CredentialStatus, FailureKind, ModelTier, TaskBrief
from oh_bros.discovery import engine as engine_module
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger

SENTINEL = "sk-KIMI-SENTINEL-SECRET-999"
AUTH_ENV_KEYS = ("KIMI_API_KEY", "MOONSHOT_API_KEY", "KIMI_MODEL_API_KEY")
MODEL_EFFORTS: dict[str, tuple[list[str], str]] = {
    "kimi-code/kimi-for-coding": (["low", "high", "max"], "high"),
    "kimi-code/k3": (["low", "high", "max"], "high"),
    "kimi-code/k3.1-pro": (["low", "high", "max"], "max"),
    "kimi-code/k3.1-pro-highspeed": (["low", "high"], "high"),
    "kimi-code/kimi-for-coding-highspeed": (["low", "high"], "high"),
    "kimi-code/acme-quantum-coder-7": (["low", "high"], "high"),
    "anthropic/acme-q7": (["low", "high"], "high"),
}


@pytest.fixture()
def isolated_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    empty_path = tmp_path / "empty-path"
    empty_path.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.setenv("PATH", str(empty_path))
    monkeypatch.setattr(Path, "home", classmethod(lambda _cls: home))
    for key in AUTH_ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    for key, name in (
        ("KIMI_CODE_HOME", "kimi_home"),
        ("CODEX_HOME", "codex_home"),
        ("DSH_HOME", "dsh_home"),
        ("CLAUDE_CONFIG_DIR", "claude_home"),
    ):
        monkeypatch.setenv(key, str(tmp_path / name))
    return tmp_path


@pytest.fixture()
def spec_paths(isolated_env: Path, monkeypatch: pytest.MonkeyPatch) -> OhBrosPaths:
    for name in ("locate_claude_code", "locate_codex", "locate_deepseek_harness", "locate_antigravity"):
        monkeypatch.setattr(engine_module, name, lambda *_args, **_kwargs: [], raising=False)
    if hasattr(engine_module, "_quick_windows_codex_candidates"):
        monkeypatch.setattr(engine_module, "_quick_windows_codex_candidates", lambda *_args, **_kwargs: [], raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    _write_yaml(paths.config_dir / "machine.yaml", {"agents": {"kimi-code": {"binary": sys.executable}}})
    return paths


def _write_yaml(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data, allow_unicode=True, sort_keys=False), encoding="utf-8")


def _write_kimi_home(root: Path, *, models: bool = True, providers: bool = True, api_key: bool = True,
                     credentials: bool = False) -> None:
    root.mkdir(parents=True, exist_ok=True)
    lines: list[str] = ['model = "kimi-code/kimi-for-coding"', ""] if models else []
    if providers:
        lines += ["[providers.kimi]", 'type = "kimi"']
        if api_key:
            lines.append(f'api_key = "{SENTINEL}"')
        lines += ["", "[providers.anthropic]", 'type = "anthropic"', ""]
    if models:
        lines.append("[models]")
        for slug, (efforts, default_effort) in MODEL_EFFORTS.items():
            provider = "anthropic" if slug.startswith("anthropic/") else "kimi"
            lines.append(f'"{slug}" = {{ provider = "{provider}", support_efforts = {json.dumps(efforts)}, '
                         f'default_effort = "{default_effort}" }}')
    (root / "config.toml").write_text("\n".join(lines) + "\n", encoding="utf-8")
    if credentials:
        cred_dir = root / "credentials"
        cred_dir.mkdir()
        (cred_dir / "kimi-code.json").write_text(json.dumps({"access_token": SENTINEL}), encoding="utf-8")


def _discover(paths: OhBrosPaths) -> list[AgentRecord]:
    return DiscoveryEngine(Ledger(paths.db_path), paths=paths).discover(mode="quick")


def _kimi_record(paths: OhBrosPaths) -> AgentRecord:
    record = next((item for item in _discover(paths) if item.agent_id == "kimi-code"), None)
    assert record is not None, "DiscoveryEngine.discover must register the built-in kimi-code agent"
    return record


def _make_kimi_bins(directory: Path) -> list[Path]:
    directory.mkdir(parents=True, exist_ok=True)
    created = []
    for name in ("kimi", "kimi.exe"):
        binary = directory / name
        binary.write_text("", encoding="utf-8")
        if os.name != "nt":
            binary.chmod(0o755)
        created.append(binary)
    return created


# ── AC-P2.1: locator ─────────────────────────────────────────────────────────


def test_ac_p2_1_locate_kimi_code_override_path_and_kimi_home(isolated_env: Path,
                                                              monkeypatch: pytest.MonkeyPatch) -> None:
    from oh_bros.discovery.locators import locate_kimi_code

    path_bins = _make_kimi_bins(isolated_env / "path-bin")
    monkeypatch.setenv("PATH", str(path_bins[0].parent))
    located = locate_kimi_code({})
    assert any(c.source == "path" and Path(c.path).resolve().parent == path_bins[0].parent.resolve() for c in located)
    override = isolated_env / "override" / "kimi-override.exe"
    override.parent.mkdir()
    override.write_text("", encoding="utf-8")
    located = locate_kimi_code({"agents": {"kimi-code": {"binary": str(override)}}})
    assert located and located[0].source == "user_config" and Path(located[0].path).resolve() == override.resolve()
    empty_path = isolated_env / "empty-path-2"
    empty_path.mkdir()
    monkeypatch.setenv("PATH", str(empty_path))
    env_bins = _make_kimi_bins(Path(os.environ["KIMI_CODE_HOME"]) / "bin")
    assert any(Path(c.path).resolve().parent == env_bins[0].parent.resolve() for c in locate_kimi_code({}))
    monkeypatch.delenv("KIMI_CODE_HOME")
    home_bins = _make_kimi_bins(Path.home() / ".kimi-code" / "bin")
    assert any(Path(c.path).resolve().parent == home_bins[0].parent.resolve() for c in locate_kimi_code({}))


# ── AC-P2.1: discovery, auth and secret isolation ────────────────────────────


def test_ac_p2_1_discovery_models_efforts_and_per_model_family(spec_paths: OhBrosPaths) -> None:
    _write_kimi_home(Path(os.environ["KIMI_CODE_HOME"]), api_key=True)
    record = _kimi_record(spec_paths)
    assert record.vendor == "moonshot" and record.family == "moonshot"
    assert {"code_read", "code_write", "shell", "resume"} <= set(record.capabilities)
    assert set(record.efforts) == {"low", "high", "max"}
    assert set(MODEL_EFFORTS) <= set(record.models)
    options = {option.slug: option for option in record.model_options}
    for slug, (efforts, _default_effort) in MODEL_EFFORTS.items():
        expected_family = "anthropic" if slug.startswith("anthropic/") else "moonshot"
        assert set(options[slug].efforts) == set(efforts), slug
        assert options[slug].family == expected_family, slug
    assert record.auth_state == AuthState.VERIFIED
    assert options["kimi-code/k3.1-pro"].credential in (CredentialStatus.PRESENT, CredentialStatus.VERIFIED)


def test_ac_p2_1_unauthenticated_discovery_is_required(spec_paths: OhBrosPaths) -> None:
    _write_kimi_home(Path(os.environ["KIMI_CODE_HOME"]), models=False, providers=False)
    record = _kimi_record(spec_paths)
    assert record.auth_state == AuthState.REQUIRED
    assert "kimi login" in record.model_dump_json()


def test_ac_p2_1_credentials_file_authenticates_and_fingerprints_content(spec_paths: OhBrosPaths) -> None:
    root = Path(os.environ["KIMI_CODE_HOME"])
    _write_kimi_home(root, api_key=False, credentials=True)
    first = _kimi_record(spec_paths)
    assert first.auth_state == AuthState.VERIFIED
    assert any(o.credential in (CredentialStatus.PRESENT, CredentialStatus.VERIFIED) for o in first.model_options)
    assert {"config.toml", "kimi-code.json"} <= {Path(p).name for p in first.credential_fingerprint.paths}
    assert SENTINEL not in first.model_dump_json()
    credential_file = root / "credentials" / "kimi-code.json"
    stat = credential_file.stat()
    os.utime(credential_file, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000_000))
    second = _kimi_record(spec_paths)
    assert first.credential_fingerprint.digest.startswith("v2:")
    assert first.credential_fingerprint.digest == second.credential_fingerprint.digest
    rotated = SENTINEL[:-1] + "8"
    credential_file.write_text(json.dumps({"access_token": rotated}), encoding="utf-8")
    os.utime(credential_file, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    third = _kimi_record(spec_paths)
    assert first.credential_fingerprint.digest != third.credential_fingerprint.digest
    assert rotated not in third.model_dump_json()


def test_ac_p2_1_zero_secret_value_leakage(spec_paths: OhBrosPaths, capsys: pytest.CaptureFixture[str]) -> None:
    _write_kimi_home(Path(os.environ["KIMI_CODE_HOME"]), api_key=True, credentials=True)
    records = _discover(spec_paths)
    assert any(record.agent_id == "kimi-code" for record in records)
    serialized = json.dumps([record.model_dump(mode="json") for record in records])
    stored = Ledger(spec_paths.db_path).get_agent_record("kimi-code")
    assert stored is not None
    serialized += stored.model_dump_json()
    from oh_bros.cli import _print_doctor_table
    from oh_bros.setup_cmd import run_doctor

    report = run_doctor(paths=spec_paths)
    assert any(item["agent_id"] == "kimi-code" for item in report["agents"])
    _print_doctor_table(report)
    captured = capsys.readouterr()
    assert SENTINEL not in serialized
    assert SENTINEL not in json.dumps(report, default=str)
    assert SENTINEL not in captured.out + captured.err


# ── AC-P2.2: adapter invocation safety ───────────────────────────────────────


def _agent_record() -> AgentRecord:
    return AgentRecord(agent_id="kimi-code", display_name="Kimi Code", vendor="moonshot", family="moonshot",
                       selected_binary=sys.executable, capabilities=["code_read", "code_write", "shell", "resume"])


def _invoke(tmp_path: Path, *, access: AccessMode, prompt: str, resume: str | None = None,
            sandbox_mode: str = SANDBOX_NATIVE, disable_shell_tools: bool = False,
            prior_access: AccessMode | None = None, attempt_name: str = "attempt") -> tuple[Any, Any]:
    from oh_bros.adapters.kimi_code import KimiCodeAdapter

    adapter = KimiCodeAdapter()
    attempt_dir = tmp_path / attempt_name
    attempt_dir.mkdir(exist_ok=True)
    kwargs: dict[str, Any] = {
        "agent": _agent_record(), "brief": TaskBrief(goal="phase2 spec", access=access), "prompt_text": prompt,
        "cwd": tmp_path, "attempt_dir": attempt_dir, "model": "kimi-code/k3", "effort": "max",
        "resume_session_id": resume, "fallback_write_sandbox": False, "sandbox_mode": sandbox_mode,
        "disable_shell_tools": disable_shell_tools,
    }
    if prior_access is not None:
        parameters = inspect.signature(adapter.build_invocation).parameters
        names = [name for name in ("resume_access", "previous_access", "session_access") if name in parameters]
        if not names:
            pytest.fail("KimiCodeAdapter.build_invocation must accept the resumed session's prior access mode "
                        "(`resume_access`/`previous_access`) to reject WRITE -> READ_ONLY cross-access resume")
        kwargs[names[0]] = prior_access
    return adapter, adapter.build_invocation(**kwargs)


def _argv(spec: Any) -> list[str]:
    assert isinstance(spec.argv, list), "kimi-code invocation argv must be a token list"
    return spec.argv


def _frontmatter(path: Path) -> tuple[dict[str, Any], str]:
    text = path.read_text(encoding="utf-8")
    assert text.startswith("---"), path
    _empty, front, body = text.split("---", 2)
    data = yaml.safe_load(front)
    assert isinstance(data, dict), path
    return data, body.strip()


def test_ac_p2_2_read_only_agent_file_and_environment(tmp_path: Path) -> None:
    adapter, spec = _invoke(tmp_path, access=AccessMode.READ_ONLY, prompt="KIMI_RO_PAYLOAD")
    assert adapter.buffers_tool_start is True
    argv = _argv(spec)
    assert "-p" in argv and "stream-json" in argv
    assert not ({"--plan", "--yolo", "--auto"} & set(argv))
    agent_file = tmp_path / "attempt" / "kimi_readonly_agent.md"
    assert agent_file.is_file()
    front, body = _frontmatter(agent_file)
    assert front["tools"] == ["Read", "Glob", "Grep"]
    disallowed = {str(value) for value in front["disallowedTools"]}
    assert {"Write", "Edit", "Bash", "Shell", "Agent", "Task", "AskUserQuestion", "mcp__*"} <= disallowed
    assert front["subagents"] == []
    assert body
    assert argv[argv.index("--agent-file") + 1] == str(agent_file)
    assert "KIMI_RO_PAYLOAD" in argv[argv.index("-p") + 1]
    expected_env = {
        "KIMI_CODE_NO_AUTO_UPDATE": "1", "KIMI_DISABLE_TELEMETRY": "1", "KIMI_CODE_TRUST_WORKSPACE": "1",
        "KIMI_CODE_INFINITE_RETRY": "0", "KIMI_CODE_LLM_HEADERS_TIMEOUT_MS": "120000",
        "KIMI_MCP_STARTUP_WAIT_MS": "300000", "KIMI_CODE_BACKGROUND_PRINT_BACKGROUND_MODE": "exit",
        "KIMI_MODEL_THINKING_EFFORT": "max",
    }
    assert {key: spec.env.get(key) for key in expected_env} == expected_env


def test_ac_p2_2_write_agent_file_shell_policy(tmp_path: Path) -> None:
    cases = (
        (SANDBOX_NATIVE, False, True), (SANDBOX_NATIVE, True, True),
        (SANDBOX_WORKTREE_UNCONFINED, False, False), (SANDBOX_WORKTREE_UNCONFINED, True, True),
    )
    for sandbox_mode, disable_shell_tools, shell_disallowed in cases:
        attempt = f"attempt-{sandbox_mode}-{disable_shell_tools}"
        _adapter, spec = _invoke(tmp_path, access=AccessMode.WRITE, prompt="KIMI_WRITE_PAYLOAD",
                                 sandbox_mode=sandbox_mode, disable_shell_tools=disable_shell_tools,
                                 attempt_name=attempt)
        argv = _argv(spec)
        assert "-p" in argv and "stream-json" in argv
        assert not ({"--plan", "--yolo", "--auto"} & set(argv))
        agent_file = tmp_path / attempt / "kimi_write_agent.md"
        front, _body = _frontmatter(agent_file)
        disallowed = {str(value) for value in front["disallowedTools"]}
        assert {"AskUserQuestion", "mcp__*"} <= disallowed
        assert front["subagents"] == []
        assert ({"Bash", "Shell"} <= disallowed) is shell_disallowed
        assert argv[argv.index("--agent-file") + 1] == str(agent_file)


def test_ac_p2_2_resume_uses_session_and_omits_agent_file(tmp_path: Path) -> None:
    _adapter, spec = _invoke(tmp_path, access=AccessMode.READ_ONLY, prompt="resume payload", resume="sess-kimi-1")
    argv = _argv(spec)
    assert argv[argv.index("-S") + 1] == "sess-kimi-1"
    assert "--agent-file" not in argv
    assert "-p" in argv
    assert not ({"--plan", "--yolo", "--auto"} & set(argv))


def test_ac_p2_2_resume_rejects_write_session_in_read_only(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        _invoke(tmp_path, access=AccessMode.READ_ONLY, prompt="resume", resume="sess-write",
                prior_access=AccessMode.WRITE)
    _adapter, spec = _invoke(tmp_path, access=AccessMode.WRITE, prompt="resume", resume="sess-write",
                             prior_access=AccessMode.WRITE, attempt_name="attempt-control")
    assert "-S" in _argv(spec) and not ({"--plan", "--yolo", "--auto"} & set(_argv(spec)))


def test_ac_p2_2_large_prompt_indirection_keeps_argv_short(tmp_path: Path) -> None:
    marker = "UNTRUSTED-DIFF-MARKER-64K"
    prompt = marker + "\n" + "\n".join(f"+ diff line {index}" for index in range(6000))
    assert len(prompt) > 64_000
    _adapter, spec = _invoke(tmp_path, access=AccessMode.READ_ONLY, prompt=prompt)
    argv = _argv(spec)
    prompt_file = tmp_path / "attempt" / "prompt_in" / "task_prompt.md"
    assert prompt_file.is_file()
    assert prompt_file.read_text(encoding="utf-8") == prompt
    assert "--add-dir" in argv
    assert Path(argv[argv.index("--add-dir") + 1]).resolve() == prompt_file.parent.resolve()
    pointer = argv[argv.index("-p") + 1]
    assert marker not in pointer and len(pointer) < 500
    assert "prompt_in/task_prompt.md" in pointer.replace("\\", "/")
    assert sum(len(str(part)) for part in argv) + len(argv) < 2000
    assert marker not in (tmp_path / "attempt" / "kimi_readonly_agent.md").read_text(encoding="utf-8")
    _adapter, small = _invoke(tmp_path, access=AccessMode.READ_ONLY, prompt="short payload",
                              attempt_name="attempt-small")
    assert not (tmp_path / "attempt-small" / "prompt_in").exists()
    assert "short payload" in _argv(small)[_argv(small).index("-p") + 1]


# ── AC-P2.3: streaming event parsing and failure classification ──────────────


def _kimi_adapter() -> Any:
    from oh_bros.adapters.kimi_code import KimiCodeAdapter
    return KimiCodeAdapter()


def test_ac_p2_3_meta_parallel_tool_events_and_resume_hint() -> None:
    adapter = _kimi_adapter()
    version = adapter.parse_event_line(json.dumps({"role": "meta", "type": "system.version", "version": "0.42.0"}))
    assert isinstance(version, NormalizedEvent) and version.kind == "other"
    retrying = adapter.parse_event_line(json.dumps({"role": "meta", "type": "turn.step.retrying", "attempt": 1}))
    assert isinstance(retrying, NormalizedEvent) and retrying.kind == "warning"
    hint = adapter.parse_event_line(json.dumps({"role": "meta", "type": "session.resume_hint", "session_id": "sess-9"}))
    assert isinstance(hint, NormalizedEvent)
    assert hint.kind == "final" and hint.session_id == "sess-9" and hint.text is None
    line = json.dumps({"role": "assistant", "content": "", "tool_calls": [
        {"id": "call-1", "type": "function", "function": {"name": "Read", "arguments": '{"path":"a.py"}'}},
        {"id": "call-2", "type": "function", "function": {"name": "Grep", "arguments": '{"pattern":"x"}'}},
    ]})
    events = adapter.parse_event_line(line)
    assert isinstance(events, list) and len(events) == 2
    assert [event.kind for event in events] == ["tool_start", "tool_start"]
    assert {event.call_id for event in events} == {"call-1", "call-2"}
    assert {event.tool_name for event in events} == {"Read", "Grep"}
    assert all("arguments" in json.dumps(event.raw or {}) for event in events)
    mixed = adapter.parse_event_line(json.dumps({"role": "assistant", "content": "working", "tool_calls": [
        {"id": "call-3", "type": "function", "function": {"name": "Read", "arguments": "{}"}}]}))
    assert isinstance(mixed, list) and {event.kind for event in mixed} == {"message", "tool_start"}
    message = adapter.parse_event_line(json.dumps({"role": "assistant", "content": "hello"}))
    assert isinstance(message, NormalizedEvent) and message.kind == "message" and message.text == "hello"
    tool = adapter.parse_event_line(json.dumps({"role": "tool", "tool_call_id": "call-1", "content": "file body"}))
    assert isinstance(tool, NormalizedEvent)
    assert tool.kind == "tool_end" and tool.call_id == "call-1" and tool.text == "file body"


def test_ac_p2_3_extract_final_text_ignores_resume_hint_and_strips_bullets() -> None:
    adapter = _kimi_adapter()
    events = [NormalizedEvent(kind="message", text="first draft"), NormalizedEvent(kind="message", text="final answer"),
              NormalizedEvent(kind="final", session_id="sess-9", text=None)]
    assert adapter.extract_final_text(events=events, stdout_text="ignored", last_message_file=None) == "final answer"
    hint_only = [NormalizedEvent(kind="final", session_id="sess-9", text=None)]
    assert adapter.extract_final_text(events=hint_only, stdout_text="", last_message_file=None).strip() == ""
    fallback = adapter.extract_final_text(events=[], stdout_text="• Alpha\n• Beta\n", last_message_file=None)
    assert "•" not in fallback and "Alpha" in fallback and "Beta" in fallback


def test_ac_p2_3_exit_code_4_and_session_held_are_transient() -> None:
    from oh_bros.routing.circuit_breaker import classify_failure

    cases = ({"exit_code": 4, "stdout_text": "", "stderr_text": ""},
             {"exit_code": 1, "stdout_text": "", "stderr_text": "Error: session held by another process"})
    for case in cases:
        kind, detail = classify_failure(**case)
        assert kind == FailureKind.TRANSIENT_ERROR, (case, kind, detail)


# ── AC-P2.4: trust preflight, hooks, redaction and priors ────────────────────


def _call_kimi_preflight(work_dir: Path, paths: OhBrosPaths) -> Any:
    import oh_bros.runner as runner

    names = ("kimi_project_config_preflight", "check_kimi_project_config_preflight",
             "_kimi_project_config_preflight", "kimi_repo_config_preflight", "preflight_kimi_project_config")
    function = next((getattr(runner, name) for name in names if callable(getattr(runner, name, None))), None)
    if function is None:
        pytest.fail("oh_bros.runner must expose the repo `.kimi-code/` trust preflight gate")
    parameters = inspect.signature(function).parameters
    kwargs: dict[str, Any] = {}
    if "paths" in parameters:
        kwargs["paths"] = paths
    elif "machine_cfg" in parameters:
        kwargs["machine_cfg"] = yaml.safe_load((paths.config_dir / "machine.yaml").read_text(encoding="utf-8")) or {}
    if "agent_id" in parameters:
        kwargs["agent_id"] = "kimi-code"
    return function(work_dir, **kwargs)


def _is_permission_blocked(result: Any) -> bool:
    if result is None or result is False:
        return False
    if result is True:
        return True
    if isinstance(result, FailureKind):
        return result == FailureKind.PERMISSION_BLOCKED
    if isinstance(result, str):
        return "permission_blocked" in result.casefold()
    if isinstance(result, (tuple, list, set)):
        return any(_is_permission_blocked(item) for item in result)
    if isinstance(result, dict):
        return any(_is_permission_blocked(item) for item in result.values()) or result.get("blocked") is True
    nested = getattr(result, "failure_kind", None)
    return _is_permission_blocked(nested) if nested is not None else getattr(result, "blocked", None) is True


def test_ac_p2_4_kimi_project_config_preflight(spec_paths: OhBrosPaths) -> None:
    work_dir = spec_paths.runs_dir / "wt"
    work_dir.mkdir(parents=True)
    assert not _is_permission_blocked(_call_kimi_preflight(work_dir, spec_paths))
    (work_dir / ".kimi-code" / "agents").mkdir(parents=True)
    assert _is_permission_blocked(_call_kimi_preflight(work_dir, spec_paths))
    _write_yaml(spec_paths.config_dir / "machine.yaml", {"kimi": {"allow_project_config": True}})
    assert not _is_permission_blocked(_call_kimi_preflight(work_dir, spec_paths))
    mcp_work_dir = spec_paths.runs_dir / "wt-mcp"
    (mcp_work_dir / ".kimi-code").mkdir(parents=True)
    (mcp_work_dir / ".kimi-code" / "mcp.json").write_text("{}", encoding="utf-8")
    _write_yaml(spec_paths.config_dir / "machine.yaml", {"sandbox": {"per_agent": {"kimi-code": "worktree_unconfined"}}})
    assert _is_permission_blocked(_call_kimi_preflight(mcp_work_dir, spec_paths))
    _write_yaml(spec_paths.config_dir / "machine.yaml",
                {"kimi": {"allow_project_config": True}, "sandbox": {"per_agent": {"kimi-code": "worktree_unconfined"}}})
    assert not _is_permission_blocked(_call_kimi_preflight(mcp_work_dir, spec_paths))


def test_ac_p2_4_hooks_block_direct_kimi_cli() -> None:
    from oh_bros.hooks_cmd import handle_pre_tool

    for command in ("kimi -p hi", "kimi.exe --auto", "kimi-code --print hi", 'cmd /c "kimi -p hi"',
                    "uv run kimi --auto"):
        result = handle_pre_tool({"toolCall": {"name": "run_command", "args": {"CommandLine": command}}})
        assert result["decision"] == "deny", (command, result)
    ordinary = handle_pre_tool({"toolCall": {"name": "run_command", "args": {"CommandLine": "git status"}}})
    assert ordinary["decision"] == "ask"


def test_ac_p2_4_blind_review_redacts_kimi_and_moonshot() -> None:
    from oh_bros.quality.blind_review import _sanitize_text

    for token in ("kimi-code", "Kimi Code", "kimi-k3", "kimi-for-coding", "k3.1-pro", "K3.1 Pro", "moonshot"):
        sanitized = _sanitize_text(f"const agent = '{token}';")
        assert "[REDACTED_AUTHOR]" in sanitized, token
        assert token.casefold() not in sanitized.casefold(), token


def test_ac_p2_4_priors_kimi_agent_tiers_and_fallback_chains() -> None:
    from oh_bros.discovery.engine import classify_model_tier, load_priors

    priors = load_priors()
    kimi = priors["agents"]["kimi-code"]
    assert kimi["vendor"] == "moonshot" and kimi["family"] == "moonshot"
    assert {"code_read", "code_write", "shell", "resume"} <= set(kimi["capabilities"])
    assert {"low", "high", "max"} <= set(kimi["efforts"])
    assert kimi["default_effort"] == "high"
    for role in ("explore", "design", "implement", "verify_review"):
        assert "kimi-code" in priors["fallback_chains"][role], role
    for slug in ("kimi-code/kimi-for-coding", "kimi-code/k3", "kimi-code/k3.1-pro",
                 "kimi-code/k3.1-pro-highspeed", "kimi-code/k3-256k"):
        assert classify_model_tier(slug) == (ModelTier.FLAGSHIP, "rule"), slug
    for slug in ("kimi-code/kimi-for-coding-highspeed", "kimi-code/kimi-k2"):
        assert classify_model_tier(slug) == (ModelTier.WORKHORSE, "rule"), slug
