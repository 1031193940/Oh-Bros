"""Hermetic contracts for the Cursor Agent CLI, model discovery and login governance."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from oh_bros import hooks_cmd
from oh_bros.adapters import cursor_agent
from oh_bros.adapters.base import ADAPTER_AUTH_ENV_KEYS, NormalizedEvent, _IDENTITY_ENV_KEYS
from oh_bros.adapters.cursor_agent import CursorAgentAdapter, build_cursor_agent_launcher, resolve_cursor_agent_direct_launch
from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AuthState,
    BinaryCandidate,
    CredentialStatus,
    ExecutorKind,
    FailureKind,
    ModelOption,
    ModelTier,
    TaskBrief,
    TaskRole,
)
from oh_bros.discovery import credentials, locators
from oh_bros.execution import sandbox_policy
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED
from oh_bros.paths import ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import hydrate

AUTH_KEYS = {"CURSOR_API_KEY", "GROK_BUILD_API_KEY", "CURSOR_AUTH_TOKEN", "GROK_BUILD_AUTH_TOKEN"}
IDENTITY_KEYS = {"CURSOR_CONFIG_DIR", "CURSOR_API_ENDPOINT"}
PARAM_MODEL = "gpt-5.4[reasoning=high,context=1m]"
GROK_MODEL = "grok-4.7"
GROK_PARAM_MODEL = "grok-4.7[reasoning=high,context=1m]"


@pytest.fixture(autouse=True)
def isolated_homes(tmp_path, monkeypatch):
    for key, directory in (
        ("HOME", "home"), ("USERPROFILE", "home"), ("LOCALAPPDATA", "local"),
        ("APPDATA", "roaming"), ("XDG_CONFIG_HOME", "xdg"), ("DSH_HOME", "dsh"),
        ("CODEX_HOME", "codex"), ("CLAUDE_CONFIG_DIR", "claude"),
    ):
        monkeypatch.setenv(key, str(tmp_path / directory))


def test_host_cursor_settings_are_scrubbed():
    assert (AUTH_KEYS | IDENTITY_KEYS).isdisjoint(os.environ)


def runtime(directory: Path) -> list[str]:
    directory.mkdir(parents=True, exist_ok=True)
    files = [directory / name for name in ("node.exe", "index.js")]
    for path in files:
        path.touch()
    return [str(path) for path in files]


@pytest.mark.parametrize(("suffix", "entry_type"), [(".cmd", "cmd"), (".bat", "cmd"), (".ps1", "script")])
@pytest.mark.parametrize("layout", ["sibling", "versions"])
def test_shims_launch_bundled_runtime(tmp_path, monkeypatch, suffix, entry_type, layout):
    shim = tmp_path / ("cursor-agent" + suffix)
    shim.touch()
    versioned = runtime(tmp_path / "versions" / "2026.5.2-abcd")
    expected = runtime(tmp_path) if layout == "sibling" else versioned
    monkeypatch.delenv("NODE_COMPILE_CACHE", raising=False)
    env = {"CURSOR_INVOKED_AS": "cursor-agent", "NODE_COMPILE_CACHE": str(tmp_path / "local" / "cursor-compile-cache")}
    assert resolve_cursor_agent_direct_launch(shim) == (expected, env)
    argv, launcher_env, _ = build_cursor_agent_launcher(str(shim), entry_type, ["--model", PARAM_MODEL])
    assert argv == [*expected, "--model", PARAM_MODEL]
    assert launcher_env == env


@pytest.mark.parametrize(("versions", "newest"), [
    (["2026.9.30-ffff", "2026.10.2-abcd"], "2026.10.2-abcd"),
    (["2026.5.9-ffff", "2026.5.10-abcd"], "2026.5.10-abcd"),
    (["2026.5.2-ffff", "2026.5.2-09-59-59-ffff", "2026.5.2-10-00-00-abcd"], "2026.5.2-10-00-00-abcd"),
])
def test_version_selection_uses_numeric_date_and_time(tmp_path, monkeypatch, versions, newest):
    root = tmp_path / "versions"
    for version in [*versions, "latest", "2999.12.31-nothex"]:
        runtime(root / version)
    incomplete = root / "2999.12.31-abcd"
    incomplete.mkdir()
    (incomplete / "node.exe").touch()
    monkeypatch.setenv("NODE_COMPILE_CACHE", str(tmp_path / "custom-cache"))
    direct = resolve_cursor_agent_direct_launch(tmp_path / "cursor-agent.cmd")
    assert direct is not None
    argv, env = direct
    assert argv == [str(root / newest / name) for name in ("node.exe", "index.js")]
    assert env["NODE_COMPILE_CACHE"] == str(tmp_path / "custom-cache")


@pytest.mark.parametrize(("exit_code", "output", "expected"), [
    (0, "cursor-agent 2026.12.10-bbb5732", "2026.12.10-bbb5732"),
    (1, "startup diagnostic for 2026.12.10-bbb5732", None), (0, "startup diagnostic", None),
])
def test_quick_version_uses_cursor_runtime_and_sanitizes_output(tmp_path, monkeypatch, exit_code, output, expected):
    from oh_bros.discovery import engine

    argv = runtime(tmp_path / "versions" / "2026.12.10-bbb5732")
    shim = tmp_path / "cursor-agent.cmd"
    shim.touch()
    candidate = BinaryCandidate(path=str(shim), source="known", entry_type="cmd", accessible=True)
    monkeypatch.setenv("NODE_COMPILE_CACHE", "host-cache")
    monkeypatch.delenv("CURSOR_INVOKED_AS", raising=False)
    run = Mock(return_value=subprocess.CompletedProcess([], exit_code, "", output))
    monkeypatch.setattr(engine.subprocess, "run", run)
    assert engine._run_quick_version("cursor-agent", candidate, {"NODE_COMPILE_CACHE": "account-cache"}) == expected
    assert run.call_count == 1
    assert run.call_args.args == ([*argv, "--version"],)
    assert run.call_args.kwargs["env"]["CURSOR_INVOKED_AS"] == "cursor-agent"
    assert run.call_args.kwargs["env"]["NODE_COMPILE_CACHE"] == "account-cache"


def test_native_executable_passes_through(tmp_path):
    binary = tmp_path / "cursor-agent.exe"
    runtime(tmp_path)
    assert resolve_cursor_agent_direct_launch(binary) is None
    argv, env, _ = build_cursor_agent_launcher(str(binary), "exe", ["models"])
    assert (argv, env) == ([str(binary), "models"], {})


def test_windows_batch_fallback_quotes_tokens(tmp_path, monkeypatch):
    monkeypatch.setattr(cursor_agent, "IS_WINDOWS", True)
    monkeypatch.setattr(hydrate, "IS_WINDOWS", True)
    monkeypatch.setattr(hydrate, "_resolve_comspec", lambda: "cmd.exe")
    binary = str(tmp_path / "install dir" / "cursor-agent.cmd")
    command, env, _ = build_cursor_agent_launcher(binary, "cmd", ["--workspace", "a & b!"])
    assert command == f'"cmd.exe" /d /v:off /s /c ""{binary}" "--workspace" "a & b!""'
    assert env == {}


@pytest.mark.parametrize("unsafe", ["%", '"', "\0", "\r", "\n"])
def test_batch_fallback_rejects_unsafe_tokens(tmp_path, monkeypatch, unsafe):
    monkeypatch.setattr(cursor_agent, "IS_WINDOWS", True)
    with pytest.raises(ValueError, match="quoting"):
        build_cursor_agent_launcher(str(tmp_path / "cursor-agent.cmd"), "cmd", ["--workspace", "a" + unsafe + "b"])


def test_windows_ps1_fallback_uses_powershell_without_node_runtime(tmp_path, monkeypatch):
    monkeypatch.setattr(cursor_agent, "IS_WINDOWS", True)
    shim = tmp_path / "cursor-agent.ps1"
    shim.touch()
    argv, env, notes = build_cursor_agent_launcher(str(shim), "script", ["--model", PARAM_MODEL])
    assert argv == [
        "powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(shim), "--model", PARAM_MODEL,
    ]
    assert env == {}
    assert notes == ["Using PowerShell wrapper fallback."]


def agent(binary: Path, **kwargs) -> AgentRecord:
    return AgentRecord(
        agent_id="cursor-agent", display_name="Cursor Agent", vendor="cursor", family="cursor",
        adapter="cursor-agent", selected_binary=str(binary), **kwargs,
    )


@pytest.fixture
def invoke(tmp_path):
    workspace = tmp_path / "project"
    workspace.mkdir()

    def build(access=AccessMode.READ_ONLY, *, account="default", **overrides):
        args = dict(
            attempt_dir=tmp_path / "attempt", model=None, effort=None,
            resume_session_id=None, fallback_write_sandbox=False,
        )
        return CursorAgentAdapter().build_invocation(
            agent=agent(tmp_path / "cursor-agent.exe", account_fingerprint=account, default_model=GROK_MODEL),
            brief=TaskBrief(goal="Inspect workspace", access=access),
            prompt_text="第一行\nsnow 雪 🚀", cwd=workspace,
            **(args | overrides),
        )

    return build


def assert_config(spec, attempt_dir, deny):
    config = Path(spec.env["CURSOR_CONFIG_DIR"])
    assert config.resolve().is_relative_to(attempt_dir.resolve())
    permissions = json.loads((config / "cli-config.json").read_text(encoding="utf-8"))["permissions"]
    assert permissions == {"allow": [], "deny": deny}


def set_cursor_platform(monkeypatch, platform):
    monkeypatch.setattr(sandbox_policy, "sys", SimpleNamespace(platform=platform))
    monkeypatch.setattr(cursor_agent, "IS_WINDOWS", platform == "win32")


@pytest.mark.parametrize("platform", ["linux", "darwin", "win32"])
@pytest.mark.parametrize("fallback", [False, True])
def test_read_only_invocation(tmp_path, invoke, fallback, platform, monkeypatch):
    set_cursor_platform(monkeypatch, platform)
    sandbox = "disabled" if platform == "win32" else "enabled"
    spec = invoke(fallback_write_sandbox=fallback, sandbox_mode=SANDBOX_WORKTREE_UNCONFINED)
    argv = spec.argv
    assert isinstance(argv, list)
    assert {"--print", "--trust"} <= set(argv)
    assert {"--force", "--yolo", "--approve-mcps"}.isdisjoint(argv)
    for flag, value in (
        ("--output-format", "stream-json"), ("--workspace", str(tmp_path / "project")),
        ("--mode", "ask"), ("--sandbox", sandbox),
    ):
        assert argv[argv.index(flag) + 1] == value
    assert argv == [
        str(tmp_path / "cursor-agent.exe"), "--print", "--output-format", "stream-json",
        "--workspace", str(tmp_path / "project"), "--trust", "--mode", "ask", "--sandbox", sandbox,
        "--model", GROK_MODEL,
    ]
    assert spec.stdin_bytes == "第一行\nsnow 雪 🚀".encode("utf-8")
    assert_config(spec, tmp_path / "attempt", ["Mcp(*)", "Shell(*)"])


@pytest.mark.parametrize("platform", ["linux", "darwin", "win32"])
@pytest.mark.parametrize(("mode", "sandbox"), [(SANDBOX_NATIVE, "enabled"), (SANDBOX_WORKTREE_UNCONFINED, "disabled")])
@pytest.mark.parametrize("disable_shell", [False, True])
def test_write_invocation(tmp_path, invoke, mode, sandbox, disable_shell, platform, monkeypatch):
    set_cursor_platform(monkeypatch, platform)
    if platform == "win32" and mode == SANDBOX_NATIVE:
        with pytest.raises(ValueError, match="cursor-agent has no OS sandbox on Windows") as error:
            invoke(AccessMode.WRITE, sandbox_mode=mode, disable_shell_tools=disable_shell)
        assert "sandbox: { per_agent: { cursor-agent: worktree_unconfined } } in <config_dir>/machine.yaml" in str(error.value)
        return
    spec = invoke(AccessMode.WRITE, sandbox_mode=mode, disable_shell_tools=disable_shell)
    assert {"--print", "--trust", "--force"} <= set(spec.argv)
    assert "--approve-mcps" not in spec.argv
    assert spec.argv[spec.argv.index("--sandbox") + 1] == sandbox
    assert spec.argv == [
        str(tmp_path / "cursor-agent.exe"), "--print", "--output-format", "stream-json",
        "--workspace", str(tmp_path / "project"), "--trust", "--force", "--sandbox", sandbox,
        "--model", GROK_MODEL,
    ]
    assert_config(spec, tmp_path / "attempt", ["Mcp(*)", "Shell(*)"] if disable_shell else ["Mcp(*)"])


def test_nondefault_account_strips_inherited_auth(monkeypatch, invoke):
    for key in AUTH_KEYS:
        monkeypatch.setenv(key, "inherited-marker")
    assert AUTH_KEYS <= invoke().env.keys()
    assert AUTH_KEYS.isdisjoint(invoke(account="team").env)


@pytest.mark.parametrize("platform", ["linux", "darwin", "win32"])
@pytest.mark.parametrize("key", ["CURSOR_CONFIG_DIR", "cursor_config_dir"])
def test_bound_config_preserved(tmp_path, invoke, platform, key, monkeypatch):
    set_cursor_platform(monkeypatch, platform)
    directory = tmp_path / "bound"
    directory.mkdir()
    config = directory / "cli-config.json"
    content = b'{"userSetting": true}\n'
    config.write_bytes(content)
    if platform == "win32":
        with pytest.raises(ValueError, match=r"Shell\(\*\).*Mcp\(\*\).*CURSOR_CONFIG_DIR"):
            invoke(account="team", env_overrides={key: str(directory)})
    else:
        spec = invoke(account="team", env_overrides={key: str(directory)})
        assert spec.env[key] == str(directory)
    assert config.read_bytes() == content


@pytest.mark.parametrize("slug", ["grok-4.1", GROK_PARAM_MODEL])
def test_resume_and_model_are_distinct_arguments(invoke, slug):
    argv = invoke(resume_session_id="sid-1", resume_access=AccessMode.READ_ONLY, model=slug).argv
    assert argv[argv.index("--resume") + 1] == "sid-1"
    assert argv[argv.index("--model") + 1] == slug


@pytest.mark.parametrize(("model", "effort", "expect_note"), [
    (GROK_MODEL, "default", False), ("grok-4", "high", True), (None, "low", True),
    ("grok-4.7[context=1m,effort=HIGH]", "high", False), (GROK_PARAM_MODEL, "high", False),
    ("grok-4-xhigh[context=1m]", "xhigh", False), ("grok-4-thinking", "high", False),
    ("grok-5-high[reasoning=low]", "high", True), ("grok-5[other_effort=high]", "high", True),
])
def test_invocation_reports_unencoded_effort(invoke, model, effort, expect_note):
    spec = invoke(model=model, effort=effort)
    assert "--effort" not in spec.argv
    if model:
        assert spec.argv[spec.argv.index("--model") + 1] == model
    assert spec.notes == ([
        f"Cursor Agent CLI selects reasoning effort via model variant slugs; standalone effort '{effort}' "
        "was not passed as a CLI flag."
    ] if expect_note else [])


def test_write_session_cannot_resume_read_only(invoke):
    with pytest.raises(ValueError, match="resume"):
        invoke(resume_session_id="sid-1", resume_access=AccessMode.WRITE)


def parse(**data) -> NormalizedEvent:
    event = CursorAgentAdapter().parse_event_line(json.dumps(data))
    assert isinstance(event, NormalizedEvent)
    return event


@pytest.mark.parametrize("wire_format", ["proto3-json", "raw-proto"])
@pytest.mark.parametrize(("tool", "status", "output", "code", "text"), [
    ("read", "success", {"content": [{"type": "text", "text": "file body"}]}, 0, "file body"),
    ("shell", "success", {"stdout": "one", "stderr": "two", "exitCode": 17}, 17, "one\ntwo"),
    ("shell", "failure", {"interleavedOutput": "combined"}, 1, "combined"),
    ("edit", "rejected", {"reason": "cancelled"}, 1, "cancelled"),
    ("read", "permissionDenied", {"error": {"message": "denied"}}, 1, "denied"),
    ("shell", "timeout", {"error": "timed out"}, 1, "timed out"),
])
def test_tool_event_lifecycle(wire_format, tool, status, output, code, text):
    case = tool + "ToolCall"
    payload = {"args": {"path": "file.py"}}
    if wire_format == "raw-proto":
        envelope = {"tool": {"case": case, "value": payload}}
        result = {"result": {"case": status, "value": output}}
    else:
        envelope = {case: payload}
        result = {status: output}
    event = dict(type="tool_call", call_id="call-1", tool_call=envelope)
    start = parse(subtype="started", **event)
    assert (start.kind, start.call_id, start.tool_name) == ("tool_start", "call-1", tool)
    payload["result"] = result
    end = parse(subtype="completed", **event)
    assert (end.kind, end.call_id, end.tool_name, end.exit_code, end.text) == ("tool_end", "call-1", tool, code, text)


def test_cursor_2026_12_10_stream_sequence():
    # 2026.12.10-bbb5732, 5698.index.js event sequence with fixture IDs and content.
    args = {"command": "echo ok"}
    rows = [
        {"type": "system", "subtype": "init", "model": "composer-2"},
        {"type": "tool_call", "subtype": "started", "call_id": "c1",
         "tool_call": {"shellToolCall": {"args": args}}},
        {"type": "tool_call", "subtype": "completed", "call_id": "c1",
         "tool_call": {"shellToolCall": {"args": args, "result": {"success": {"stdout": "ok", "exitCode": 0}}}}},
        {"type": "assistant", "message": {"role": "assistant", "content": [{"type": "text", "text": "Done."}]}},
        {"type": "result", "subtype": "success", "is_error": False, "result": "Done.",
         "usage": {"inputTokens": 13, "outputTokens": 5}},
    ]
    events = [parse(**row, session_id="s1") for row in rows]
    assert [e.kind for e in events] == ["session_started", "tool_start", "tool_end", "message", "final"]
    assert {e.session_id for e in events} == {"s1"}
    assert [(e.call_id, e.tool_name) for e in events[1:3]] == [("c1", "shell")] * 2
    assert (events[2].text, events[2].exit_code) == ("ok", 0)
    assert (events[3].text, events[4].text, events[4].input_tokens, events[4].output_tokens) == ("Done.", "Done.", 13, 5)


def test_stream_field_aliases():
    assert parse(type="system", subtype="init", sessionId="s2").session_id == "s2"
    tool = parse(type="tool_call", subtype="completed", callId="c2", sessionId="s2",
                 toolCall={"shellToolCall": {"result": {"failure": {"interleaved_output": "failed"}}}})
    assert (tool.kind, tool.tool_name, tool.call_id, tool.session_id, tool.exit_code, tool.text) == (
        "tool_end", "shell", "c2", "s2", 1, "failed",
    )
    error = parse(type="result", subtype="success", isError=True, result="failed", sessionId="s2")
    assert (error.kind, error.text, error.session_id) == ("error", "failed", "s2")


def test_session_assistant_thinking_and_error_events():
    init = parse(type="system", subtype="init", session_id="s-12")
    assert (init.kind, init.session_id) == ("session_started", "s-12")
    message = parse(type="assistant", message={"content": [{"type": "text", "text": "answer"}]})
    assert (message.kind, message.text) == ("message", "answer")
    assert parse(type="thinking", text="draft").kind == "other"
    error = parse(type="error", error={"message": "sign-in failed"})
    assert (error.kind, error.text) == ("error", "sign-in failed")
    assert CursorAgentAdapter().parse_event_line("invalid json") is None


@pytest.mark.parametrize(("failed", "kind"), [(False, "final"), (True, "error")])
def test_usage_is_accounted_only_by_result(failed, kind):
    counts = {"inputTokens": 13, "outputTokens": 5}
    intermediate = parse(type="usage", usage=counts, **counts)
    assert (intermediate.kind, intermediate.input_tokens, intermediate.output_tokens) == ("other", None, None)
    result = parse(type="result", is_error=failed, result="end", usage=counts, cost_usd=0.125)
    assert (result.kind, result.text, result.input_tokens, result.output_tokens, result.cost_usd) == (
        kind, "end", 13, 5, 0.125,
    )


def test_result_error_subtype_and_camelcase_or_nested_call_id():
    errored = parse(type="result", subtype="error_during_execution", result="tool failed")
    assert (errored.kind, errored.text) == ("error", "tool failed")
    errored_fallback = parse(type="result", subtype="error_max_turns", error={"message": "limit reached"})
    assert (errored_fallback.kind, errored_fallback.text) == ("error", "limit reached")
    succeeded = parse(type="result", subtype="success", result="done")
    assert (succeeded.kind, succeeded.text) == ("final", "done")

    top_camel = parse(type="tool_call", subtype="started", callId="call-top", tool_call={"shellToolCall": {"args": {}}})
    assert (top_camel.kind, top_camel.call_id, top_camel.tool_name) == ("tool_start", "call-top", "shell")

    nested_camel = parse(
        type="tool_call", subtype="started",
        tool_call={"readToolCall": {"callId": "call-nested-camel", "args": {"path": "a.py"}}},
    )
    assert (nested_camel.kind, nested_camel.call_id, nested_camel.tool_name) == ("tool_start", "call-nested-camel", "read")

    nested_snake = parse(
        type="tool_call", subtype="completed",
        tool_call={
            "tool": {
                "case": "readToolCall",
                "value": {"call_id": "call-nested-snake", "result": {"success": {"content": "ok"}}},
            },
        },
    )
    assert (nested_snake.kind, nested_snake.call_id, nested_snake.tool_name, nested_snake.exit_code, nested_snake.text) == (
        "tool_end", "call-nested-snake", "read", 0, "ok",
    )


@pytest.mark.parametrize(("finals", "messages", "expected"), [
    (["old final", " chosen final ", " "], ["late message"], "chosen final"),
    ([" "], ["old message", " chosen message "], "chosen message"),
    ([], [], "raw text"),
])
def test_final_text_precedence(finals, messages, expected):
    events = [NormalizedEvent(kind="final", text=text) for text in finals]
    events.extend(NormalizedEvent(kind="message", text=text) for text in messages)
    events.append(NormalizedEvent(kind="tool_end", text="tool output"))
    assert CursorAgentAdapter().extract_final_text(events=events, stdout_text=" raw text ", last_message_file=None) == expected


def test_locator_prefers_machine_override_and_ignores_bare_agent_on_path(tmp_path, monkeypatch):
    # Simulate the Windows lookup names on either host, with a private PATH.
    monkeypatch.setattr(locators, "IS_WINDOWS", True)
    path_bin = tmp_path / "bin"
    path_bin.mkdir()
    monkeypatch.setenv("PATH", str(path_bin))
    monkeypatch.setenv("PATHEXT", ".EXE;.CMD")
    for name in ("agent", "agent.exe", "agent.cmd"):
        path = path_bin / name
        path.touch()
        path.chmod(0o755)
    assert not locators.locate_cursor_agent({})
    binary = path_bin / "cursor-agent.exe"
    binary.touch()
    binary.chmod(0o755)
    override = tmp_path / "pinned.exe"
    override.touch()
    found = locators.locate_cursor_agent({"agents": {"cursor-agent": {"binary": str(override)}}})
    assert [(Path(c.path), c.source, c.accessible) for c in found] == [
        (override, "user_config", True), (binary, "path", True),
    ]


@pytest.mark.parametrize("windows", [False, True])
def test_locator_known_install_locations(tmp_path, monkeypatch, windows):
    monkeypatch.setattr(locators, "IS_WINDOWS", windows)
    monkeypatch.setattr(locators.shutil, "which", lambda _: None)
    local_bin = tmp_path / "home" / ".local" / "bin"
    install = tmp_path / "local" / "cursor-agent"
    system_bins = {
        "/opt/homebrew/bin/cursor-agent": tmp_path / "homebrew" / "bin" / "cursor-agent",
        "/usr/local/bin/cursor-agent": tmp_path / "usr-local" / "bin" / "cursor-agent",
    }
    known = (
        [install / "agent.cmd", install / "cursor-agent.cmd", local_bin / "cursor-agent.cmd", local_bin / "cursor-agent.exe"]
        if windows else [local_bin / "cursor-agent", *system_bins.values()]
    )
    for path in known:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
    # Rebase the two absolute Unix installation paths so stat and symlink resolution stay in the fixture.
    fixture_path = Mock(wraps=Path, side_effect=lambda value: Path(system_bins.get(str(value), value)))
    fixture_path.home.return_value = Path.home()
    monkeypatch.setattr(locators, "Path", fixture_path)
    found = locators.locate_cursor_agent({})
    assert {Path(candidate.path) for candidate in found if candidate.accessible and candidate.source == "known"} == set(known)


def test_locate_on_path_normalizes_relative_which_hit(tmp_path, monkeypatch):
    shim = tmp_path / "cursor-agent.cmd"
    shim.touch()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(locators.shutil, "which", lambda _name: os.path.join(".", shim.name))
    monkeypatch.setattr(Path, "resolve", lambda *_: pytest.fail("A launcher path must retain its shim"))
    hit, = locators._locate_on_path(["cursor-agent"])
    override, = locators._locate_from_machine_override("custom", {"agents": {"custom": {"binary": shim.name}}})
    for candidate, source in ((hit, "path"), (override, "user_config")):
        assert Path(candidate.path) == shim
        assert (candidate.source, candidate.entry_type, candidate.accessible) == (source, "cmd", True)


def test_locators_keep_symlink_name_and_entry_type(tmp_path, monkeypatch):
    target = tmp_path / "launcher.exe"
    target.touch()
    shim = tmp_path / "cursor-agent.cmd"
    try:
        shim.symlink_to(target)
    except OSError as exc:
        if getattr(exc, "winerror", None) != 1314:
            raise
        pytest.skip("Windows requires symlink creation privileges")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(locators.shutil, "which", lambda _: shim.name)
    hit, = locators._locate_on_path(["cursor-agent"])
    override, = locators._locate_from_machine_override("custom", {"agents": {"custom": {"candidates": [shim.name]}}})
    for candidate in (hit, override):
        assert (Path(candidate.path), candidate.entry_type, candidate.accessible) == (shim, "cmd", True)


def test_config_directory_precedence(tmp_path):
    xdg = {"XDG_CONFIG_HOME": str(tmp_path / "xdg")}
    assert credentials.resolve_cursor_config_dir({}) == tmp_path / "home" / ".cursor"
    assert credentials.resolve_cursor_config_dir(xdg) == tmp_path / "xdg" / "cursor"
    assert credentials.resolve_cursor_config_dir(xdg | {"CURSOR_CONFIG_DIR": "~/bound"}) == tmp_path / "home" / "bound"
    assert AUTH_KEYS == set(ADAPTER_AUTH_ENV_KEYS["cursor-agent"])
    assert IDENTITY_KEYS <= _IDENTITY_ENV_KEYS


@pytest.mark.parametrize(("platform", "key", "override", "default"), [
    ("win32", "APPDATA", "custom/Cursor/auth.json", "home/AppData/Roaming/Cursor/auth.json"),
    ("linux", "XDG_CONFIG_HOME", "custom/cursor/auth.json", "home/.config/cursor/auth.json"),
    ("darwin", "XDG_CONFIG_HOME", "home/.cursor/auth.json", "home/.cursor/auth.json"),
])
def test_auth_file_locations(tmp_path, monkeypatch, platform, key, override, default):
    monkeypatch.setattr(credentials, "sys", SimpleNamespace(platform=platform))
    assert credentials.cursor_auth_file({}) == tmp_path / default
    assert credentials.cursor_auth_file({key: str(tmp_path / "custom")}) == tmp_path / override


def test_cursor_credential_fingerprint_detects_content_rotation(tmp_path, monkeypatch):
    monkeypatch.setenv("CURSOR_CONFIG_DIR", str(tmp_path / "profile"))
    directory = credentials.resolve_cursor_config_dir()
    directory.mkdir()
    (directory / "auth.json").write_bytes(b"ignored")
    config = directory / "cli-config.json"
    config.touch()
    bound = credentials.capture_credential_fingerprint("cursor-agent", env_overrides={"CURSOR_CONFIG_DIR": str(directory)})
    assert list(map(Path, bound.paths)) == [config.resolve()]
    auth = credentials.cursor_auth_file()
    auth.parent.mkdir(parents=True)

    def checked_open(path, mode):
        assert Path(path).resolve() in {auth.resolve(), config.resolve()} and mode == "rb"
        return open(path, mode)

    monkeypatch.setattr(credentials, "open", checked_open, raising=False)

    def capture(content, timestamp):
        auth.write_bytes(content)
        os.utime(auth, ns=(timestamp, timestamp))
        fingerprint = credentials.capture_credential_fingerprint("cursor-agent")
        assert set(map(Path, fingerprint.paths)) == {auth.resolve(), config.resolve()}
        assert fingerprint.digest.startswith("v2:")
        assert content.decode() not in fingerprint.model_dump_json()
        return fingerprint.digest

    fixed = 1_700_000_000_000_000_000
    later = fixed + 4_000_000_000
    original = capture(b"test-A", fixed)
    assert capture(b"test-A", later) == original
    rotated = capture(b"test-B", fixed)
    assert rotated != original
    assert capture(b"test-B", later) == rotated
    assert capture(b"longer-test-B", later) != rotated


@pytest.mark.parametrize(("slug", "family"), [
    ("composer-2", "cursor"), ("composer-1.5", "cursor"), ("cursor-small", "cursor"), ("cursor", "cursor"),
    ("grok-4.7", "xai"), ("claude-opus-4-8", "anthropic"), ("gpt-5.4", "openai"), ("gemini-3-pro", "google"),
])
def test_cursor_catalog_model_families(slug, family):
    from oh_bros.discovery import engine

    assert engine.infer_model_family(slug) == family


@pytest.mark.parametrize(("slug", "tier"), [
    ("composer-2", ModelTier.FLAGSHIP), ("composer-1.5", ModelTier.FLAGSHIP), ("grok-4.7", ModelTier.FLAGSHIP),
    ("composer-2-fast", ModelTier.FAST), ("cursor-small", ModelTier.FAST), ("grok-code-fast", ModelTier.FAST),
    ("auto", ModelTier.WORKHORSE), ("composer-1", ModelTier.WORKHORSE),
])
def test_cursor_catalog_model_tiers(slug, tier):
    from oh_bros.discovery import engine

    assert engine.classify_model_tier(slug)[0] == tier


@pytest.mark.parametrize(("rows", "slugs", "active"), [
    (["\x1b[1mAvailable models\x1b[0m", "No models available", "Tip: select a model"], [], None),
    (["auto", "cursor-small", "auto"], ["auto", "cursor-small"], None),
    (["Model", "Models", "ID", "NAME", "sLuG", "A single spaced sentence",
      "composer-2   Composer 2 (default)", "grok-4  Grok 4"], ["composer-2", "grok-4"], "composer-2"),
    (["\x1b[32mcomposer-2\x1b[0m - Composer Two (default)"], ["composer-2"], "composer-2"),
    ([f"{PARAM_MODEL} (current, default)"], [PARAM_MODEL], PARAM_MODEL),
    (["composer-2 - Composer Two (current)", "grok-4.7 (default)"], ["composer-2", "grok-4.7"], "composer-2"),
    (
        [
            "- Available models",
            "- grok-4 - Grok 4 (default)",
            "• composer-2",
            "* claude-opus-4-8[effort=high] (current)",
            "- Tip: pass --model",
        ],
        ["grok-4", "composer-2", "claude-opus-4-8[effort=high]"],
        "claude-opus-4-8[effort=high]",
    ),
    (["- grok-4 - Grok 4 (default)", "• composer-2"], ["grok-4", "composer-2"], "grok-4"),
    (["gpt-5.4[reasoning=high, context=1m] (default)"], ["gpt-5.4[reasoning=high, context=1m]"], "gpt-5.4[reasoning=high, context=1m]"),
])
def test_models_output_parser(rows, slugs, active):
    from oh_bros.discovery import engine

    assert engine.parse_cursor_agent_models_output("\n".join(rows)) == (slugs, active)


@pytest.mark.parametrize(("platform", "auth_key"), [("win32", "APPDATA"), ("linux", "XDG_CONFIG_HOME"), ("darwin", None)])
def test_inspect_bound_cursor_models_uses_selected_config_and_own_auth(tmp_path, monkeypatch, platform, auth_key):
    from oh_bros.discovery import engine

    monkeypatch.setenv("CURSOR_API_KEY", "unrelated-account")
    directory = tmp_path / "bound"
    directory.mkdir()
    (directory / "cli-config.json").write_text(
        json.dumps({"selectedModel": {"modelId": GROK_PARAM_MODEL}}), encoding="utf-8",
    )
    (directory / "auth.json").write_bytes(b"ignored")
    simulated = SimpleNamespace(platform=platform)
    monkeypatch.setattr(engine, "sys", simulated)
    monkeypatch.setattr(credentials, "sys", simulated)
    monkeypatch.setattr(engine, "IS_WINDOWS", platform == "win32")
    base_env = {"CURSOR_CONFIG_DIR": str(directory)}
    home_env = {key: str(tmp_path / key) for key in ("APPDATA", "XDG_CONFIG_HOME")}
    auth = credentials.cursor_auth_file(home_env)
    auth.parent.mkdir(parents=True)
    auth.write_bytes(b"fixture")
    cases = [
        ({}, [], CredentialStatus.MISSING),
        ({}, [str(auth)], CredentialStatus.PRESENT),
        ({"CURSOR_API_KEY": "own-key"}, [], CredentialStatus.PRESENT),
    ]
    for key, value in home_env.items():
        cases.append(({key: value}, [], CredentialStatus.PRESENT if key == auth_key else CredentialStatus.MISSING))
    for env, paths, expected in cases:
        options, provider, source, default, credential = engine._inspect_cursor_agent_models(
            None, ["default"], base_env | env, bound=True, cached=None, fetch_live=False, credential_paths=paths,
        )
        assert (provider, source, default, credential) == ("cursor", "cli-config.json", GROK_PARAM_MODEL, expected)
        assert [(o.slug, o.family, o.efforts, o.credential) for o in options] == [
            (GROK_PARAM_MODEL, "xai", ["high"], expected),
        ]


def test_bound_cursor_credential_paths_without_config_dir_runs_live_models(discovery, tmp_path, monkeypatch):
    from oh_bros.discovery import engine

    monkeypatch.setenv("CURSOR_API_KEY", "unrelated-host-key")
    binary = tmp_path / "cursor-agent.exe"
    binary.touch()
    cred_file = tmp_path / "team" / "auth.json"
    cred_file.parent.mkdir()
    cred_file.write_bytes(b'{"token":"present"}')
    candidate = BinaryCandidate(path=str(binary), source="user_config", entry_type="exe", accessible=True)
    calls: list[list[str] | str] = []

    def fake_run(argv, **kwargs):
        calls.append(argv)
        if argv == [str(binary), "--version"]:
            return subprocess.CompletedProcess(argv, 0, "cursor-agent 1.5.0", "")
        if argv == [str(binary), "models"]:
            return subprocess.CompletedProcess(argv, 0, "- grok-4 - Grok 4 (default)\n• composer-2\n", "")
        raise AssertionError(f"Unexpected command: {argv}")

    monkeypatch.setattr(engine.subprocess, "run", fake_run)
    options, provider, source, default, credential = engine._inspect_cursor_agent_models(
        candidate, ["high"], {}, bound=True, cached=None, fetch_live=True, credential_paths=[str(cred_file)],
    )
    assert (provider, source, default, credential) == (
        "cursor", "cursor-agent models", "grok-4", CredentialStatus.PRESENT,
    )
    assert [(o.slug, o.family, o.credential) for o in options] == [("grok-4", "xai", CredentialStatus.PRESENT)]
    assert calls == [[str(binary), "models"]]

    calls.clear()
    save_yaml_file(
        discovery.paths.config_dir / "custom_agents.yaml",
        {
            "agents": {
                "cursor-team": {
                    "adapter": "cursor-agent",
                    "command": str(binary),
                    "credential_paths": [str(cred_file)],
                }
            }
        },
    )
    record = next(rec for rec in discovery.discover(mode="full") if rec.agent_id == "cursor-team")
    assert record.account_fingerprint != "default"
    assert record.auth_state == AuthState.VERIFIED
    assert record.default_model == "grok-4"
    assert {o.slug: o.credential for o in record.model_options} == {"grok-4": CredentialStatus.PRESENT}
    assert "composer-2" not in record.models
    assert [str(binary), "models"] in calls


@pytest.fixture
def discovery(monkeypatch):
    from oh_bros.discovery import engine

    for name in (
        "locate_claude_code", "locate_codex", "_quick_windows_codex_candidates", "locate_deepseek_harness",
        "locate_kimi_code", "locate_omp", "locate_cursor_agent", "locate_antigravity",
    ):
        monkeypatch.setattr(engine, name, lambda *_: [])
    paths = resolve_paths()
    ensure_dirs(paths)
    return engine.DiscoveryEngine(Ledger(paths.db_path), paths)


def test_undetected_cursor_is_omitted_from_roster(discovery, monkeypatch):
    from oh_bros.discovery import engine

    monkeypatch.setattr(engine.subprocess, "run", lambda *_a, **_kw: pytest.fail("Quick discovery launched a subprocess"))
    assert "cursor-agent" not in {rec.agent_id for rec in discovery.discover(mode="quick")}


@pytest.fixture
def installed_cursor(discovery, tmp_path, monkeypatch):
    from oh_bros.discovery import engine

    binary = tmp_path / "cursor-agent.exe"
    binary.touch()
    candidate = BinaryCandidate(path=str(binary), source="known", entry_type="exe", version="1.2.3")
    monkeypatch.setattr(engine, "locate_cursor_agent", lambda _: [candidate])
    auth = credentials.cursor_auth_file()
    auth.parent.mkdir(parents=True, exist_ok=True)
    auth.write_bytes(b"test credential")

    def discover(mode):
        return next(record for record in discovery.discover(mode=mode) if record.agent_id == "cursor-agent")

    return binary, auth, discover


@pytest.mark.parametrize(("slug", "expected"), [
    ("gpt-5-low", ["low"]), ("gpt-5[reasoning=MEDIUM]", ["medium"]),
    ("claude-opus-4-8[context=1m,effort=max]", ["max"]), ("plain[reasoning=highest]", ["custom"]),
    ("gpt-5-medium[effort=high]", ["high"]), ("gpt-5-medium[context=1m]", ["medium"]),
    ("plain[other_reasoning=high]", ["custom"]), ("plain-effort=high", ["custom"]),
])
def test_effort_inference_recognizes_only_encoded_levels(slug, expected):
    from oh_bros.discovery import engine

    fallback = ["custom"]
    result = engine._infer_cursor_model_efforts(slug, fallback)
    assert result == expected
    assert result is not fallback


def test_full_fetch_and_quick_catalog_reuse(installed_cursor, monkeypatch):
    from oh_bros.discovery import engine

    assert engine.load_priors()["agents"]["cursor-agent"]["default_effort"] == "default"
    binary, _, discover = installed_cursor
    calls = []

    def list_models(argv, **kwargs):
        calls.append(argv)
        catalog = ["grok-4.7", "composer-2 (current, default)", PARAM_MODEL, "gpt-5-xhigh", "sonnet-4-thinking"]
        return subprocess.CompletedProcess(argv, 0, "\n".join(catalog), "")

    monkeypatch.setattr(engine.subprocess, "run", list_models)
    for mode in ("full", "quick"):
        record = discover(mode)
        assert record.selected_binary == str(binary)
        assert record.models_source == "cursor-agent models"
        assert record.default_model == "grok-4.7"
        assert record.efforts == ["default"]
        assert {o.credential for o in record.model_options} == {CredentialStatus.PRESENT}
        assert {o.slug: (o.family, o.efforts) for o in record.model_options} == {"grok-4.7": ("xai", ["default"])}
    assert calls == [[str(binary), "models"]]


def test_auth_failure_survives_quick_refresh_until_login_changes(installed_cursor, monkeypatch):
    from oh_bros.discovery import engine

    binary, auth, discover = installed_cursor
    calls = []

    def login_required(argv, **kwargs):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 1, "", "authentication required")

    monkeypatch.setattr(engine.subprocess, "run", login_required)
    assert discover("quick").auth_state == AuthState.VERIFIED
    denied = discover("full")
    for record in (denied, discover("quick")):
        assert record.auth_state == AuthState.REQUIRED
        assert record.model_options == []
        assert any("cursor-agent login" in note for note in record.notes)
    auth.write_bytes(b"refreshed test credential")
    recovered = discover("quick")
    assert recovered.credential_fingerprint.digest != denied.credential_fingerprint.digest
    assert recovered.model_options == []
    assert recovered.auth_state == AuthState.VERIFIED
    assert calls == [[str(binary), "models"]]


@pytest.mark.parametrize("name", ["mcp.json", "hooks.json"])
def test_project_config_requires_machine_opt_in(tmp_path, name):
    from oh_bros import runner
    from oh_bros.ui import service

    project = tmp_path / "project"
    config = project / ".cursor"
    config.mkdir(parents=True)
    paths = resolve_paths()
    machine = paths.config_dir / "machine.yaml"
    assert runner.cursor_agent_project_config_preflight(project, paths=paths) is None
    (config / name).write_text("{}", encoding="utf-8")
    for value in (None, False, "true"):
        if value is not None:
            save_yaml_file(machine, {"cursor_agent": {"allow_project_config": value}})
        blocked = runner.cursor_agent_project_config_preflight(project, paths=paths)
        assert blocked is not None and blocked[0] == FailureKind.PERMISSION_BLOCKED
        assert "cursor_agent.allow_project_config" in blocked[1]
    config_data = {"cursor_agent": {"allow_project_config": True}}
    assert "cursor_agent" in service._MACHINE_KEYS
    assert service.validate_machine(config_data) == []
    save_yaml_file(machine, config_data)
    assert runner.cursor_agent_project_config_preflight(project, paths=paths) is None


def test_registered_adapter_supports_direct_read_only(tmp_path):
    from oh_bros import runner
    from oh_bros.adapters.registry import get_adapter

    assert isinstance(get_adapter("cursor-agent"), CursorAgentAdapter)
    supported, _ = runner._adapter_supports_direct_read_only(agent(tmp_path / "cursor-agent.exe"), resolve_paths())
    assert supported


def test_cli_hook_blocks_cursor_agent():
    assert "cursor-agent" in hooks_cmd._BLOCKED_CLIS and "agent" not in hooks_cmd._BLOCKED_CLIS
    for command, decision in (
        ("cursor-agent --version", "deny"),
        (r"C:\Users\me\AppData\Local\cursor-agent\agent.cmd --print", "deny"),
        ("/opt/cursor-agent/agent --print", "deny"),
        (r"cmd /c C:\Users\me\AppData\Local\cursor-agent\agent.cmd --print", "deny"),
        ("pwsh -Command /opt/cursor-agent/agent", "deny"),
        ("agent --version", "ask"),
    ):
        payload = {"toolCall": {"name": "run_command", "args": {"CommandLine": command}}}
        assert hooks_cmd.handle_pre_tool(payload)["decision"] == decision


@pytest.mark.parametrize("identity", [
    "cursor-agent", "grok-build", "Grok Build", "Cursor Agent", "grok-4.7", "composer-2", "grok-code-fast", "xAI",
    "CursorAgentAdapter", "cursor_agent", "cursor_agent.py", "GrokBuild",
])
def test_blind_review_redacts_cursor_identity(identity):
    from oh_bros.quality.blind_review import sanitize_blind_review_text

    cleaned = sanitize_blind_review_text(f"Reviewed by {identity} for correctness.")
    assert cleaned == "Reviewed by [REDACTED_AUTHOR] for correctness."
    assert sanitize_blind_review_text("Move the cursor and notify the agent.") == "Move the cursor and notify the agent."


@pytest.mark.parametrize(("platform", "auth_key"), [("win32", "APPDATA"), ("linux", "XDG_CONFIG_HOME"), ("darwin", None)])
def test_login_guidance_for_bound_accounts(tmp_path, monkeypatch, platform, auth_key):
    from oh_bros.ui import service

    assert service._LOGIN_ARGV["cursor-agent"] == (["login"], "cursor-agent login")
    guide = service._config_guide_zh("cursor-agent")
    for word in ("登录", "cursor-agent login", "CURSOR_API_KEY", "GROK_BUILD_API_KEY"):
        assert word in guide
    config = {"credential_paths": [str(tmp_path / "bound" / "auth.json")]}
    assert service._manual_binding_reason("cursor-agent", config, {}) == "credential_paths_without_cli_home"
    bound = {"CURSOR_CONFIG_DIR": str(tmp_path / "bound")}
    monkeypatch.setattr(service, "sys", SimpleNamespace(platform=platform))
    assert service._manual_binding_reason("cursor-agent", config, bound) == "credential_paths_without_cli_home"
    for key in ("APPDATA", "XDG_CONFIG_HOME"):
        reason = service._manual_binding_reason("cursor-agent", config, bound | {key: str(tmp_path / key)})
        assert reason == (None if key == auth_key else "credential_paths_without_cli_home")
    assert service._manual_binding_reason("cursor-agent", config, bound | {"GROK_BUILD_API_KEY": "test"}) == "api_key_or_unsupported"


@pytest.fixture
def login_shim(tmp_path, monkeypatch):
    from oh_bros.ui import service

    # Only the UI login dispatcher is Windows-specific. Keep the host's concrete Path class.
    monkeypatch.setattr(service, "os", SimpleNamespace(name="nt"))
    directory = tmp_path / "install"
    direct = runtime(directory / "versions" / "2026.5.2-abcd")
    shim = directory / "cursor-agent.cmd"
    shim.touch()
    candidate = BinaryCandidate(path=str(shim), entry_type="cmd", source="known")
    return agent(shim, selected_entry_type="cmd", candidates=[candidate]), direct


def test_ui_login_launches_verified_runtime(login_shim, monkeypatch):
    from oh_bros.ui import service

    record, runtime_argv = login_shim
    monkeypatch.setenv("NODE_COMPILE_CACHE", "selected-cache")
    env = {"EXISTING": "kept"}
    assert service._resolve_login_argv(record, ["login"], launcher_env=env) == [*runtime_argv, "login"]
    assert env == {"EXISTING": "kept", "CURSOR_INVOKED_AS": "cursor-agent", "NODE_COMPILE_CACHE": "selected-cache"}


@pytest.mark.parametrize("escaped", ["node.exe", "index.js"])
def test_ui_login_rechecks_both_resolved_paths(login_shim, tmp_path, monkeypatch, escaped):
    from oh_bros.ui import service

    record, direct = login_shim
    # Each path exists and starts lexically inside the installation. Only one resolves outside.
    install = tmp_path / "install"
    outside = tmp_path / "install-other"
    runtime(outside)
    escaped_path = install / ".." / outside.name / escaped
    argv = [str(escaped_path) if Path(p).name == escaped else p for p in direct]
    monkeypatch.setattr(cursor_agent, "resolve_cursor_agent_direct_launch", lambda _: (argv, {"CURSOR_INVOKED_AS": "cursor-agent"}))
    env = {}
    assert service._resolve_login_argv(record, ["login"], launcher_env=env) is None
    assert env == {}


def test_task_scoped_cursor_config_preserves_chats_and_refreshes_deny(tmp_path, invoke):
    task_dir = tmp_path / "tasks" / "t-1"
    expected_dir = task_dir / "cursor_config"

    spec1 = invoke(AccessMode.WRITE, attempt_dir=task_dir / "a1", sandbox_mode=SANDBOX_WORKTREE_UNCONFINED)
    assert Path(spec1.env["CURSOR_CONFIG_DIR"]) == expected_dir
    assert json.loads((expected_dir / "cli-config.json").read_text(encoding="utf-8"))["permissions"] == {
        "allow": [], "deny": ["Mcp(*)"],
    }

    chat_db = expected_dir / "chats" / "s1" / "store.db"
    chat_db.parent.mkdir(parents=True, exist_ok=True)
    chat_db.write_bytes(b"sqlite-session-state")

    spec2 = invoke(
        AccessMode.WRITE, attempt_dir=task_dir / "a2", disable_shell_tools=True, sandbox_mode=SANDBOX_WORKTREE_UNCONFINED,
        resume_session_id="s1", resume_access=AccessMode.WRITE,
    )
    assert Path(spec2.env["CURSOR_CONFIG_DIR"]) == expected_dir
    wrapup = invoke(
        AccessMode.WRITE, attempt_dir=task_dir / "a2" / "wrapup", disable_shell_tools=True,
        sandbox_mode=SANDBOX_WORKTREE_UNCONFINED, resume_session_id="s1", resume_access=AccessMode.WRITE,
    )
    assert Path(wrapup.env["CURSOR_CONFIG_DIR"]) == expected_dir
    assert not (task_dir / "a2" / "wrapup" / "cursor_config").exists()
    assert chat_db.read_bytes() == b"sqlite-session-state"
    assert json.loads((expected_dir / "cli-config.json").read_text(encoding="utf-8"))["permissions"] == {
        "allow": [], "deny": ["Mcp(*)", "Shell(*)"],
    }

    standalone = invoke(AccessMode.READ_ONLY, attempt_dir=tmp_path / "attempt")
    assert Path(standalone.env["CURSOR_CONFIG_DIR"]) == tmp_path / "attempt" / "cursor_config"


def test_case_insensitive_cursor_config_dir_opt_out_non_windows(tmp_path, monkeypatch, invoke):
    set_cursor_platform(monkeypatch, "linux")
    directory = tmp_path / "bound-lower"
    directory.mkdir()
    config = directory / "cli-config.json"
    content = b'{"userSetting": true}\n'
    config.write_bytes(content)

    spec = invoke(account="team", env_overrides={"cursor_config_dir": str(directory)})
    assert spec.env["cursor_config_dir"] == str(directory)
    assert "CURSOR_CONFIG_DIR" not in spec.env
    assert not (tmp_path / "attempt" / "cursor_config").exists()
    assert config.read_bytes() == content


def test_router_riq_effort_floor_rejects_unranked_cursor_default_on_deliverables(tmp_path):
    from oh_bros.routing.router import Router

    paths = resolve_paths()
    ensure_dirs(paths)
    router = Router(Ledger(paths.db_path), paths)
    binary = tmp_path / "cursor-agent.exe"
    binary.touch()

    def cursor_option(slug: str, family: str, efforts: list[str]) -> ModelOption:
        return ModelOption(
            slug=slug, provider="cursor", provider_channel="cursor:default", family=family,
            tier=ModelTier.FLAGSHIP, tier_src="explicit", credential=CredentialStatus.PRESENT, efforts=efforts,
        )

    unranked = cursor_option(GROK_MODEL, "xai", ["default"])
    cursor_only = agent(
        binary, health="L3", auth_state=AuthState.VERIFIED, capabilities=["code_read", "code_write"],
        efforts=["default"], default_model=GROK_MODEL, model_options=[unranked],
    )
    deliverable_roles = (TaskRole.DESIGN, TaskRole.IMPLEMENT, TaskRole.VERIFY_REVIEW)
    for role in deliverable_roles:
        access = AccessMode.WRITE if role == TaskRole.IMPLEMENT else AccessMode.READ_ONLY
        write_scope = ["src/app.py"] if access == AccessMode.WRITE else []
        decision = router.route(
            TaskBrief(goal="deliver", role=role, risk="medium", access=access, write_scope=write_scope),
            [cursor_only],
        )
        assert decision.selected_agent is None
        assert any("cannot meet min_effort" in reason for reason in decision.filtered_out.values())

    for slug, efforts in (
        (GROK_PARAM_MODEL, ["high"]),
        ("grok-4.7-xhigh", ["xhigh"]),
        ("grok-4-thinking", ["high"]),
    ):
        mixed = agent(
            binary, health="L3", auth_state=AuthState.VERIFIED, capabilities=["code_read", "code_write"],
            efforts=["default"], default_model=GROK_MODEL,
            model_options=[unranked, cursor_option(slug, "xai", efforts)],
        )
        for role in deliverable_roles:
            access = AccessMode.WRITE if role == TaskRole.IMPLEMENT else AccessMode.READ_ONLY
            write_scope = ["src/app.py"] if access == AccessMode.WRITE else []
            decision = router.route(
                TaskBrief(goal="deliver", role=role, risk="medium", access=access, write_scope=write_scope),
                [mixed],
            )
            assert decision.selected_agent is not None and decision.selected_model == slug
            assert any(
                GROK_MODEL in key and "cannot meet min_effort" in reason
                for key, reason in decision.filtered_out.items()
            )

    explore = router.route(
        TaskBrief(goal="explore", role=TaskRole.EXPLORE, risk="low", access=AccessMode.READ_ONLY),
        [cursor_only],
    )
    assert explore.selected_agent is not None and explore.selected_model == GROK_MODEL
    needs_shell = router.route(
        TaskBrief(goal="explore", role=TaskRole.EXPLORE, risk="low", access=AccessMode.READ_ONLY, requires_shell=True),
        [cursor_only],
    )
    assert needs_shell.selected_agent is None
    assert any("denies Shell(*)" in reason for reason in needs_shell.filtered_out.values())

    native_opt = ModelOption(
        slug="native-flagship", provider="google", provider_channel="google:default", family="google",
        tier=ModelTier.FLAGSHIP, tier_src="explicit", credential=CredentialStatus.PRESENT, efforts=["default"],
    )
    native_self = AgentRecord(
        agent_id="native:self", display_name="Native Self", vendor="google", family="google",
        executor=ExecutorKind.NATIVE, selected_binary="native", health="L3", auth_state=AuthState.VERIFIED,
        capabilities=["code_read", "code_write"], efforts=["default"], default_model="native-flagship",
        model_options=[native_opt],
    )
    native_decision = router.route(
        TaskBrief(
            goal="implement", role=TaskRole.IMPLEMENT, risk="medium",
            access=AccessMode.WRITE, write_scope=["src/app.py"],
        ),
        [native_self],
    )
    assert native_decision.selected_agent is not None and native_decision.selected_agent.agent_id == "native:self"
