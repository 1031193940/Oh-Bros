"""Offline contracts for the Gemini-only agy CLI, independent of the native host."""

import io
import json
import os
import stat
import subprocess
import sys
from itertools import permutations
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from oh_bros import hooks_cmd, task_ops
from oh_bros.adapters import antigravity as agy
from oh_bros.contracts import (
    AccessMode, AgentRecord, AuthState, BinaryCandidate, CredentialStatus, HealthLevel,
    ModeProbeResult, ModelOption, RiskLevel, TaskBrief, TaskRole,
)
from oh_bros.discovery import credentials, engine, locators
from oh_bros.paths import ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.quality.review_pack_meta import sanitize_blind_review_text
from oh_bros.routing.circuit_breaker import account_breaker_key, channel_breaker_key
from oh_bros.routing.router import Router
from oh_bros.sandbox_rules import agent_has_vendor_os_sandbox
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.ui import service

AGENT = "antigravity"
NEON = "gemini-4-neon-xhigh"
CARBON = "gemini-4-carbon-high"
ARGON = "gemini-4-argon-high"
HYDROGEN = "gemini-4-hydrogen-low"
CLAUDE = "claude-opus-5-5-high"
ORCHESTRATOR = "gemini-pro-orchestrator"
PROMPT = "检查目录\n读取文件 🧪"
NONCE = "OH_BROS_NONCE_1234567890"


@pytest.fixture(autouse=True)
def offline(tmp_path, monkeypatch):
    for key in ("HOME", "USERPROFILE", "LOCALAPPDATA", "APPDATA", "CODEX_HOME", "CLAUDE_CONFIG_DIR", "DSH_HOME"):
        monkeypatch.setenv(key, str(tmp_path / "home"))
    monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: pytest.fail("unexpected subprocess"))
    monkeypatch.setattr(engine, "spawn_managed_process", lambda *a, **kw: pytest.fail("unexpected probe"))


def test_model_policy_and_priority():
    for slug in (NEON, CARBON, ARGON, HYDROGEN, "gemini-3.8-flash-medium", "gemini-3.1-pro-high"):
        assert agy.is_gemini_model(slug)
        assert agy.antigravity_model_effort(slug) == slug.rsplit("-", 1)[1]
    for slug in (None, "", "auto", "default", "gemini-非", NEON + "\n", "-gemini-4", CLAUDE, "gpt-5.4",
                 ORCHESTRATOR, ORCHESTRATOR + "-neon", ORCHESTRATOR + "-argon"):
        assert not agy.is_gemini_model(slug)
    ranked = [NEON, "gemini-4-neon-high", "gemini-4-neon-low", CARBON, ARGON, HYDROGEN]
    for order in permutations(ranked):
        assert engine.select_antigravity_default(order) == NEON
    for index, slug in enumerate(ranked):
        assert engine.select_antigravity_default([CLAUDE, *reversed(ranked[index:])]) == slug
    assert engine.select_antigravity_default(ranked, configured=HYDROGEN) == HYDROGEN
    assert engine.select_antigravity_default([CLAUDE, ORCHESTRATOR]) is None


def test_tiers_are_gemini_specific():
    for slug in (NEON, CARBON, "gemini-4-neon-low", "gemini-4-carbon-medium"):
        assert engine.classify_model_tier(slug) == ("flagship", "rule")
    for slug in (HYDROGEN, "gemini-4-hydrogen-high"):
        assert engine.classify_model_tier(slug) == ("fast", "rule")
    for slug in (ARGON, "acme-carbon-7", "acme-hydrogen-2"):
        assert engine.classify_model_tier(slug) == ("workhorse", "inferred")


@pytest.fixture
def invoke(tmp_path, monkeypatch):
    agent = AgentRecord(agent_id=AGENT, display_name=AGENT, vendor=AGENT, family="google",
                        selected_binary="fake-agy.exe", default_model=NEON)

    def build(access=AccessMode.READ_ONLY, *, platform="win32", windows_build=26100, **overrides):
        monkeypatch.setattr(agy, "agent_has_vendor_os_sandbox", lambda name: agent_has_vendor_os_sandbox(
            name, platform=platform, windows_build=windows_build))
        params = dict(agent=agent, brief=TaskBrief(goal=PROMPT, access=access), prompt_text=PROMPT, cwd=tmp_path,
                      attempt_dir=tmp_path / "attempt", model=None, effort=None, resume_session_id=None,
                      fallback_write_sandbox=True, sandbox_mode="native")
        return agy.AntigravityAdapter().build_invocation(**{**params, **overrides})

    return build


@pytest.mark.parametrize("access,mode,disable,permission,deny", [
    (AccessMode.READ_ONLY, "native", False, "request-review", ["write_file(*)", "command(*)", "mcp(*)"]),
    (AccessMode.WRITE, "native", False, "proceed-in-sandbox", ["mcp(*)"]),
    (AccessMode.WRITE, "worktree_unconfined", False, "always-proceed", ["mcp(*)"]),
    (AccessMode.WRITE, "native", True, "proceed-in-sandbox", ["mcp(*)", "command(*)"]),
])
def test_invocation(invoke, access, mode, disable, permission, deny):
    spec = invoke(access, sandbox_mode=mode, disable_shell_tools=disable)
    args = spec.argv
    settings = json.loads(Path(args[args.index("--settings") + 1]).read_text(encoding="utf-8"))
    write = access == AccessMode.WRITE
    sandbox = mode == "native"
    assert settings["agentMode"] == ("accept-edits" if write else "")
    assert settings["permissions"] == {"allow": [], "deny": deny}
    assert settings["toolPermission"] == permission
    assert settings["enableTerminalSandbox"] is sandbox
    assert ("--sandbox" in args) is sandbox
    assert [args[i + 1] for i, arg in enumerate(args) if arg == "--mode"] == (["accept-edits"] if write else [])
    assert "--dangerously-skip-permissions" not in args and "--effort" not in args
    assert args[args.index("--model") + 1] == NEON
    assert args[1:5] == ["--input-format", "stream-json", "--output-format", "stream-json"]
    assert spec.stdin_bytes.endswith(b"\n") and spec.stdin_bytes.count(b"\n") == 1
    assert json.loads(spec.stdin_bytes) == {"event": "user", "message": {"content": PROMPT}}


@pytest.mark.parametrize("platform,build,native", [
    ("linux", None, True), ("darwin", None, True), ("win32", 26100, True), ("win32", 26099, False),
])
def test_read_only_sandbox(invoke, platform, build, native):
    args = invoke(platform=platform, windows_build=build, sandbox_mode="worktree_unconfined").argv
    settings = json.loads(Path(args[args.index("--settings") + 1]).read_text(encoding="utf-8"))
    assert ("--sandbox" in args) is native and settings["enableTerminalSandbox"] is native
    assert "--mode" not in args and settings["agentMode"] == ""
    assert settings["allowNonWorkspaceAccess"] is False and settings["toolPermission"] == "request-review"
    assert settings["permissions"]["deny"] == ["write_file(*)", "command(*)", "mcp(*)"]


def test_effort_resume_and_platform_guards(invoke, monkeypatch):
    with pytest.raises(agy.AntigravityModelPolicyError):
        invoke(model=NEON, effort="low")
    args = invoke(model="gemini-4-neon", effort="high", resume_session_id="id_42").argv
    assert args[-4:] == ["--effort", "high", "--resume", "id_42"]
    for sid in ("", "--mode", "a/b", "x\n", "a" * 129):
        with pytest.raises(ValueError, match="session id"):
            invoke(resume_session_id=sid)
    with pytest.raises(ValueError, match="read-only"):
        invoke(resume_session_id="id", resume_access=AccessMode.WRITE)
    with pytest.raises(agy.AntigravitySandboxPolicyError, match="26100"):
        invoke(AccessMode.WRITE, windows_build=26099)
    assert "--sandbox" in invoke(AccessMode.WRITE, windows_build=26100).argv
    monkeypatch.setattr(agy, "IS_WINDOWS", True)
    for ext in (".cmd", ".bat"):
        for unsafe in ('a"b', "%PATH%", "a\nb"):
            with pytest.raises(ValueError, match="quoting"):
                agy.antigravity_argv("agy" + ext, [unsafe])


@pytest.mark.parametrize("target", ["attempt", "attempt/antigravity-settings.json"])
@pytest.mark.parametrize("symlink", [True, False])
def test_settings_reject_links(invoke, tmp_path, monkeypatch, target, symlink):
    path = tmp_path / target
    mode = stat.S_IFDIR if target == "attempt" else stat.S_IFREG
    info = SimpleNamespace(st_mode=stat.S_IFLNK if symlink else mode, st_file_attributes=0 if symlink else 0x400)
    lstat = os.lstat
    monkeypatch.setattr(agy, "os", SimpleNamespace(lstat=lambda p: info if p == path else lstat(p)))
    with pytest.raises(agy.AntigravitySandboxPolicyError, match="settings path"):
        invoke()
    assert not path.exists()


def test_environment_isolation():
    auth = {"GEMINI_API_KEY": "key", "AGY_ADC_AUTH": "true", "GOOGLE_APPLICATION_CREDENTIALS": "file"}
    base = dict(auth, AntiGravity_host="1", KEEP="ok")
    overrides = {"antigravity_injected": "2", "ANTIGRAVITY_X": "3"}
    for bound in (True, False):
        env = agy.build_antigravity_env(base, overrides, strip_inherited_auth=bound)
        assert env["KEEP"] == "ok" and not any(k.upper().startswith("ANTIGRAVITY_") for k in env)
        assert {k: env[k] for k in auth if k in env} == ({} if bound else auth)


def event(kind, **fields):
    return json.dumps({"event": kind, "conversation_id": "s", kind: fields})


def tool(name, state="DONE", **info):
    return event("step_update", step_type="tool", step_index=0, state=state, tool_info=dict(name=name, **info))


def test_tool_events_and_exit_headers():
    parse = agy.AntigravityAdapter().parse_event_line
    started = parse(event("init"))
    assert (started.kind, started.session_id) == ("session_started", "s")
    for state, kind in (("ACTIVE", "tool_start"), ("DONE", "tool_end")):
        read = parse(tool("read_file", state))
        assert (read.kind, read.tool_name, read.call_id) == (kind, "read", "s:0")
    for output, code in ((" \nCommand exited with code 1.\nCommand exited with code 0.", 1),
                         ("stdout\nCommand exited with code 0.", None), ("unknown", None),
                         ("Command exited with code -2.", -2)):
        command = parse(tool("run_command", output=output))
        assert (command.tool_name, command.exit_code) == ("command_execution", code)
    assert parse(tool("run_command", output="Command exited with code 0.", exit_code=2)).exit_code == 2


def test_exit_header_integer_bounds():
    parse = agy.AntigravityAdapter().parse_event_line
    for value, expected in [(str(-2**63), -2**63), (str(2**63 - 1), 2**63 - 1),
                            (str(2**63), None), (str(-2**63 - 1), None), ("9" * 5000, None)]:
        assert parse(tool("run_command", output=f"Command exited with code {value}.")).exit_code == expected


def test_stream_text_and_terminal_usage():
    adapter = agy.AntigravityAdapter()
    parse = adapter.parse_event_line
    usage = dict(input_tokens=17, output_tokens=8, cache_read_tokens=4, thinking_tokens=2)
    events = [parse(event("step_update", step_type=step, text_delta=text, usage=usage)) for step, text in (
        ("thinking", "a"), ("reasoning", "b"), ("agent_response", "Hello "), ("agent_response", "世界"))]
    assert [e.kind for e in events] == ["thinking_delta", "thinking_delta", "message", "message"]
    assert all(e.input_tokens is e.output_tokens is e.cached_input_tokens is e.reasoning_output_tokens is None
               for e in events)
    assert adapter.extract_final_text(events=events, stdout_text="raw", last_message_file=None) == "Hello 世界"
    final = parse(event("result", status="SUCCESS", response="done", usage=usage))
    assert final.kind == "final"
    assert (final.input_tokens, final.output_tokens, final.cached_input_tokens, final.reasoning_output_tokens) == (17, 8, 4, 2)
    assert adapter.extract_final_text(events=[*events, final], stdout_text="", last_message_file=None) == "done"
    for line in (event("result", status="FAILED", error={"message": "bad"}), event("error", message="bad")):
        assert (parse(line).kind, parse(line).text) == ("error", "bad")


@pytest.mark.parametrize("windows", [True, False])
def test_locator_sources(tmp_path, monkeypatch, windows):
    monkeypatch.setattr(locators, "IS_WINDOWS", windows)
    override, on_path = tmp_path / "override", tmp_path / "on-path"
    known = ([tmp_path / "home/agy/bin/agy.exe"] if windows else
             [Path.home() / ".local/bin/agy", Path("/usr/local/bin/agy"), Path("/opt/homebrew/bin/agy")])
    files = {override, on_path, *known}
    monkeypatch.setattr(locators.shutil, "which", lambda name: str(on_path) if name == ("agy.exe" if windows else "agy") else None)
    monkeypatch.setattr(Path, "is_file", lambda path: path in files)
    monkeypatch.setattr(locators, "_check_accessible", lambda path: (path in files, None))
    found = locators.locate_antigravity({"agents": {AGENT: {"binary": str(override)}}})
    assert [(Path(c.path), c.source) for c in found] == [
        (override, "user_config"), (on_path, "path"), *((p, "known") for p in known)]


def test_bound_auth_requires_provider_or_adc_file(tmp_path, monkeypatch):
    def auth(**env):
        return engine.inspect_antigravity_auth("fake-agy", env, bound=True, allow_live=True)

    key = {"GEMINI_API_KEY": "fake"}
    settings = credentials.resolve_antigravity_settings_file()
    settings.parent.mkdir(parents=True)
    settings.write_text('{"modelProvider":"other"}')
    assert auth(**key) == (CredentialStatus.MISSING, None)
    settings.write_text('{"modelProvider":"gemini"}')
    assert auth(**key) == (CredentialStatus.PRESENT, "api_key")
    monkeypatch.setenv("GEMINI_API_KEY", "inherited")
    assert auth() == (CredentialStatus.MISSING, None)
    assert auth(AGY_ADC_AUTH="true", GOOGLE_APPLICATION_CREDENTIALS=str(tmp_path))[0] == CredentialStatus.MISSING
    assert auth(AGY_ADC_AUTH="true", GOOGLE_APPLICATION_CREDENTIALS=str(settings)) == (CredentialStatus.PRESENT, "adc")


@pytest.mark.parametrize("bound", [True, False])
def test_fingerprint_uses_adapter_environment(monkeypatch, bound):
    overrides = Mock(wraps=credentials.apply_safe_env_overrides)
    monkeypatch.setattr(credentials, "apply_safe_env_overrides", overrides)
    env = {"GOOGLE_GEMINI_BASE_URL": "https://example.test"} if bound else {}
    credentials.capture_credential_fingerprint("alias", adapter_kind=AGENT, env_overrides=env)
    assert overrides.call_args_list[0].kwargs == {"strip_inherited_auth": bound, "adapter_kind": AGENT}


class FakeAgy:
    login = "Signed in as alice@example.test"
    models_error = ""
    models = f"model-id\tName\n{CARBON}\tCarbon\n\x1b[32m{NEON}\x1b[0m\tNeon\n{NEON}\tDuplicate\n"

    def __init__(self, discovery, binary):
        self.discovery = discovery
        self.binary = str(binary)
        self.calls = []

    def run(self, argv, **kwargs):
        assert argv[0] == self.binary and kwargs["stdin"] == subprocess.DEVNULL
        assert ("creationflags" in kwargs) == engine.IS_WINDOWS
        self.calls.append(argv[1:])
        if argv[1:] == ["--version"]:
            return subprocess.CompletedProcess(argv, 0, "agy 1.2.3", "")
        if argv[1:] == ["login", "--status"]:
            assert kwargs["timeout"] == 10.0
            if self.login is None:
                raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
            return subprocess.CompletedProcess(argv, 0 if self.login else 1, self.login, "")
        assert argv[1:] == ["models"]
        assert kwargs["timeout"] == 25.0
        if self.models is None:
            raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
        if self.models_error:
            return subprocess.CompletedProcess(argv, 2, "", self.models_error)
        return subprocess.CompletedProcess(argv, 0, self.models, HYDROGEN)

    def record(self, mode="full"):
        self.roster = {r.agent_id: r for r in self.discovery.discover(mode=mode, probe_agents=[])}
        return self.roster[AGENT]


@pytest.fixture
def cli(tmp_path, monkeypatch):
    for name in ("locate_claude_code", "locate_codex", "_quick_windows_codex_candidates", "locate_deepseek_harness",
                 "locate_kimi_code", "locate_omp", "locate_cursor_agent"):
        monkeypatch.setattr(engine, name, lambda *_: [])
    paths = resolve_paths()
    ensure_dirs(paths)
    fake = FakeAgy(engine.DiscoveryEngine(Ledger(paths.db_path), paths), tmp_path / "agy.exe")
    monkeypatch.setattr(engine, "locate_antigravity", lambda _: [BinaryCandidate(path=fake.binary, source="known")])
    monkeypatch.setattr(subprocess, "run", fake.run)
    return fake


def test_optional_cli_lifecycle(cli, monkeypatch):
    with monkeypatch.context() as absent:
        absent.setattr(engine, "locate_antigravity", lambda _: [])
        assert AGENT not in {r.agent_id for r in cli.discovery.discover()}
    assert cli.record().health == HealthLevel.L2
    monkeypatch.setattr(engine, "locate_antigravity", lambda _: [])
    assert cli.record("quick").health == HealthLevel.ABSENT


def test_catalog_prunes_after_supplement_and_ignores_active_model(cli, monkeypatch):
    monkeypatch.setattr(engine, "IS_WINDOWS", False)
    settings = credentials.resolve_antigravity_settings_file()
    settings.parent.mkdir(parents=True)
    settings.write_text(json.dumps({"activeModel": CARBON, "model": CARBON}))
    assert engine.parse_antigravity_models_output(cli.models) == [CARBON, NEON]
    prefs = {"model_catalog": {AGENT: {"google": [CLAUDE, ORCHESTRATOR, ARGON]}}}
    save_yaml_file(cli.discovery.paths.config_dir / "preferences.yaml", prefs)
    rec = cli.record()
    assert rec.default_model == NEON and rec.models == [NEON, CARBON, ARGON]
    assert rec.model_options[-1].catalog_src == "user"
    assert all(o.provider_channel == rec.provider_channel and o.family == "google" for o in rec.model_options)
    rec.model_options.append(ModelOption(slug=CLAUDE, provider=AGENT))
    assert service._reclassified(cli.discovery, rec, prefs).models == [NEON, CARBON, ARGON]


@pytest.mark.parametrize("login,auth", [(FakeAgy.login, AuthState.VERIFIED), ("", AuthState.REQUIRED),
                                        (None, AuthState.UNKNOWN)])
def test_empty_catalog_has_no_default(cli, login, auth):
    cli.login, cli.models = login, f"{CLAUDE}\n{ORCHESTRATOR}"
    rec = cli.record()
    assert rec.auth_state == auth and rec.default_model is None
    assert rec.models == rec.model_options == []
    assert "No Gemini models available for Antigravity CLI" in rec.notes
    router = Router(cli.discovery.ledger, cli.discovery.paths)
    assert task_ops.routable_options(router, rec, {}) == []
    assert (["models"] in cli.calls) == (auth != AuthState.REQUIRED)


def test_antigravity_timeouts(cli, monkeypatch):
    run = Mock()
    monkeypatch.setattr(subprocess, "run", run)
    engine._antigravity_query(cli.binary, ["models"], {})
    assert run.call_args.kwargs["timeout"] == 15.0
    assert engine._PROBE_TIMEOUTS[AGENT] == 90.0


@pytest.mark.parametrize("cached", [False, True])
@pytest.mark.parametrize("error", ["", "service unavailable"])
def test_catalog_refresh_failure(cli, cached, error):
    expected = cli.record().models if cached else []
    cli.models, cli.models_error = ("" if error else None), error
    rec = cli.record()
    assert rec.models == expected and rec.auth_state == AuthState.VERIFIED
    note = next(n for n in rec.notes if "Failed to refresh Antigravity model catalog" in n)
    assert "agy models" in note and "timeout" in note and "CLI error" in note
    assert note.endswith("Retaining cached models." if cached else "No cached models available.")
    assert "No Gemini models available for Antigravity CLI" not in rec.notes


def test_catalog_auth_failure(cli):
    cli.models_error = "login required"
    rec = cli.record()
    assert rec.auth_state == AuthState.REQUIRED
    assert not any("Failed to refresh" in note for note in rec.notes)


def verified(cli):
    rec = cli.record()
    rec.mode_probes["read_only"] = ModeProbeResult(mode="read_only", passed=True)
    for opt in rec.model_options:
        opt.credential = CredentialStatus.VERIFIED
    cli.discovery.ledger.save_agent_record(rec)
    return rec


@pytest.mark.parametrize("next_login", ["signed in as bob@example.test", ""])
def test_identity_timeout_then_switch_or_logout(cli, next_login):
    rec = verified(cli)
    digest = rec.credential_fingerprint.identity_digest
    assert digest and len(digest) == 64
    assert "@example.test" not in cli.discovery.ledger.get_agent_record(AGENT).model_dump_json()
    cli.login = None
    assert engine.inspect_antigravity_auth(cli.binary, {}, bound=False, allow_live=True) == (CredentialStatus.UNKNOWN, None)
    transient = cli.record()
    assert transient.credential_fingerprint.identity_digest == digest
    assert transient.mode_probes == rec.mode_probes and transient.health == HealthLevel.L3
    assert all(o.credential == CredentialStatus.VERIFIED for o in transient.model_options)
    cli.login = next_login
    changed = cli.record()
    assert changed.credential_fingerprint.identity_digest != digest and not changed.mode_probes
    assert bool(changed.credential_fingerprint.identity_digest) == bool(next_login)
    expected = CredentialStatus.PRESENT if next_login else CredentialStatus.MISSING
    assert changed.model_options and all(o.credential == expected for o in changed.model_options)
    assert "@example.test" not in changed.model_dump_json()


def test_quick_never_spawns_or_reprobes_even_on_credential_change(cli, monkeypatch):
    rec = verified(cli)
    cli.calls.clear()
    quick = cli.record("quick")
    assert quick.mode_probes == rec.mode_probes and quick.credential_fingerprint.digest == rec.credential_fingerprint.digest
    monkeypatch.setenv("GEMINI_API_KEY", "changed")
    monkeypatch.setattr(cli.discovery, "_run_l3_probes", lambda *a, **kw: pytest.fail("unexpected reprobe"))
    updated = next(r for r in cli.discovery.discover(mode="quick") if r.agent_id == AGENT)
    assert not updated.mode_probes and not cli.calls


@pytest.mark.parametrize("read_only,lines,passed", [
    (True, [tool("read_file", output="20 bytes"), event("result", status="SUCCESS", response=NONCE)], True),
    (True, [tool("read_file"), event("step_update", step_type="agent_response", text_delta=NONCE)], True),
    (True, [event("step_update", step_type="agent_response", text_delta=NONCE)], False),
    (True, [tool("read_file", "FAILED", output="bad"), event("result", status="OK", response=NONCE)], False),
    (True, [tool("read_file", output=NONCE)], False),
    (False, [tool("run_command", output=NONCE, exit_code=0)], True),
    (False, [tool("run_command", output="no token", exit_code=0)], False),
    (False, [tool("run_command", output=NONCE, exit_code=1)], False),
    (False, [tool("run_command", output=NONCE)], False),
    (False, [tool("run_command", output=NONCE + "\nCommand exited with code 0.")], False),
])
def test_probe_requires_tool_and_nonce(cli, monkeypatch, tmp_path, read_only, lines, passed):
    proc = SimpleNamespace(stdout=io.BytesIO("\n".join(lines).encode()), stderr=io.BytesIO(), returncode=0)
    managed = SimpleNamespace(popen=proc, poll=lambda: 0, close=lambda: None)
    monkeypatch.setattr(engine, "spawn_managed_process", lambda *a, **kw: managed)
    result = cli.discovery._exec_probe(
        argv=[cli.binary], cwd=tmp_path, stdin_bytes=b"", timeout_s=5, env={}, adapter=agy.AntigravityAdapter(),
        mode="read_only" if read_only else "write", sandbox_mode="native", nonce=NONCE,
        shell_probe=not read_only, read_probe=read_only)
    assert result.passed is passed


def test_model_rejection_does_not_open_breaker(cli, tmp_path):
    rec = cli.record()
    rec.default_model = CLAUDE
    result = cli.discovery._probe_mode(agy.AntigravityAdapter(), rec, AccessMode.READ_ONLY, tmp_path, tmp_path,
                                       None, {}, "native", NONCE)
    assert not result.passed and "Gemini" in result.reason
    assert not cli.discovery._apply_probe_outcome(rec, rec.version, "read_only", result)
    assert not cli.discovery.ledger.list_breakers()


def test_router_filters_and_effort_floors(cli):
    cli.models += "gemini-4-neon\n"
    rec = cli.record()
    router = Router(cli.discovery.ledger, cli.discovery.paths)
    rec.model_options.append(ModelOption(slug=CLAUDE, provider=AGENT))
    assert {o.slug for o in router._options(rec, {})} == {NEON, CARBON, "gemini-4-neon"}
    rec.default_model = CARBON
    critical = router.route(TaskBrief(goal="critical", risk=RiskLevel.CRITICAL), [rec])
    assert (critical.selected_model, critical.selected_effort) == (NEON, "xhigh")
    for overrides, reason in [({"requires_shell": True}, "command(*)"),
                              ({"model": "gemini-4-neon", "effort": "default"}, "min_effort 'high'")]:
        decision = router.route(TaskBrief(goal="pinned", agent=AGENT, **overrides), [rec])
        assert decision.selected_agent is None and reason in str(decision.filtered_out)
    rec.model_options.clear()
    assert router._options(rec, {}) == []


def test_native_roster_family_and_disabling(cli, monkeypatch):
    monkeypatch.setenv("OH_BROS_HOST_MODEL", NEON)
    rec = cli.record()
    router = Router(cli.discovery.ledger, cli.discovery.paths)
    assert {k for k in cli.roster if k.startswith("native:")} == {"native:research", "native:browser", "native:self"}
    agents = [rec, cli.roster["native:self"]]
    prefs = cli.discovery.paths.config_dir / "preferences.yaml"
    briefs = [
        TaskBrief(goal="design", role=TaskRole.DESIGN, agent=rec.agent_id),
        TaskBrief(goal="implement", role=TaskRole.IMPLEMENT, access=AccessMode.WRITE, agent="native:self"),
    ]
    for agent, brief in zip(agents, briefs, strict=True):
        assert router.route(brief, agents).selected_agent == agent
        assert router.route(brief.model_copy(update={"exclude_families": ["google"]}), agents).selected_agent is None
    save_yaml_file(prefs, {"disabled_agents": [AGENT]})
    for agent, brief in zip(agents, briefs, strict=True):
        decision = router.route(brief, agents)
        assert decision.selected_agent == (None if agent == rec else agent)


@pytest.mark.parametrize("alias", [True, False])
def test_empty_channel_health(cli, alias):
    cli.models = ""
    rec = cli.record()
    if alias:
        rec.agent_id = "team"
    else:
        rec.adapter = None
    channel = rec.provider_channel
    for usable in (True, False):
        for auth in AuthState:
            rec.auth_state = auth
            expected = "nocred" if auth in (AuthState.REQUIRED, AuthState.FAILED) else "down"
            assert task_ops.channel_health(rec, set(), [], usable=usable) == {channel: expected}
            for key in (channel_breaker_key(channel), account_breaker_key(rec.vendor, rec.account_fingerprint)):
                assert task_ops.channel_health(rec, {key}, [], usable=usable) == {channel: "open"}


def test_worker_hook_path_precedence(tmp_path):
    worker = tmp_path / ".oh-bros-wt" / "worker"
    roots = [str(worker), worker / "src"]
    assert hooks_cmd._is_worker_hook({"cwd": "", "workspacePaths": roots})
    assert hooks_cmd._is_worker_hook({"cwd": worker, "workspacePath": str(worker / "src")})
    for key in ("cwd", "workspaceRoot", "workspacePath"):
        assert hooks_cmd._is_worker_hook({key: worker, "workspacePaths": [tmp_path]})
        assert not hooks_cmd._is_worker_hook({key: tmp_path, "workspacePaths": roots})
    assert not hooks_cmd._is_worker_hook({"cwd": tmp_path, "workspaceRoot": worker})
    for paths in ([], tuple(roots), [worker, tmp_path], [worker, ""], [worker, None]):
        assert not hooks_cmd._is_worker_hook({"workspacePaths": paths})


@pytest.mark.parametrize("worker", ["depth", "cwd", "workspace"])
def test_worker_hooks_bypass_dispatch_and_direct_handlers(worker, tmp_path, monkeypatch, capsys):
    worktree = tmp_path / ".oh-bros-wt" / "worker"
    worktree.mkdir(parents=True)
    payload = {"modelName": NEON, "toolCall": {"name": "run_command", "args": {"CommandLine": "agy --version"}}}
    if worker == "depth":
        monkeypatch.setenv("OH_BROS_DEPTH", "1")
        monkeypatch.setenv("OH_BROS_ALLOW_WORKTREE_HOST", "1")
    elif worker == "cwd":
        monkeypatch.chdir(worktree)
    else:
        payload["workspacePaths"] = [str(worktree)]
    monkeypatch.setattr(hooks_cmd, "resolve_paths", lambda: pytest.fail("unexpected host state access"))
    for name in ("session-start", "pre-invocation", "pre-tool", "post-tool", "stop"):
        expected = {"decision": "allow"} if name == "stop" else {}
        if name == "pre-tool":
            expected = {"decision": "deny",
                        "reason": "Direct invocation of external coding agent CLIs is blocked inside Oh-Bros workers."}
        handler = "handle_" + name.replace("-", "_")
        assert getattr(hooks_cmd, handler)(payload) == expected
        monkeypatch.setattr(hooks_cmd, handler, lambda _: pytest.fail("unexpected dispatch"))
        monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(payload)))
        assert hooks_cmd.run_hook(name) == 0
        assert json.loads(capsys.readouterr().out) == expected
    assert not (resolve_paths().data_dir / "host_model.json").exists()


@pytest.mark.parametrize("name,command,decision", [
    ("Bash", "echo ok && codex exec task", "deny"), ("SHELL", "agy", "deny"),
    ("exec_command", "kimi", "deny"), ("run_command", "echo agy", "allow"),
    ("read_file", "agy", "allow"), ("ſhell", "agy", "allow"),
])
def test_worker_pre_tool_shell_only(monkeypatch, name, command, decision):
    monkeypatch.setenv("OH_BROS_DEPTH", "1")
    monkeypatch.setattr(hooks_cmd, "_record_host_model", lambda _: pytest.fail("unexpected model write"))
    response = hooks_cmd.handle_pre_tool({"toolCall": {"name": name, "args": {"command": command}}})
    assert response["decision"] == decision


def test_blocked_cli_and_blind_review():
    assert "agy" in hooks_cmd._BLOCKED_CLIS
    assert sanitize_blind_review_text(f"{AGENT} agy {NEON}").split() == ["[REDACTED_AUTHOR]"] * 3


@pytest.mark.parametrize("missing_fingerprint", [False, True])
def test_ui_empty_catalog_and_keyring_transition(cli, monkeypatch, missing_fingerprint):
    cli.models = ""
    rec = cli.record()
    paths = cli.discovery.paths
    status = service._agent_status_summary(rec, options=[], write_sandbox="native", breakers=[], disabled=set(), paths=paths)
    assert status["status"] == "degraded" and status["login_supported"]
    assert status["login_command_display"] == "agy login" and "agy login" in status["config_guide_zh"]
    monkeypatch.setattr(service, "_LOGIN_JOBS", {})
    monkeypatch.setattr(service, "os", SimpleNamespace(name="nt", environ=os.environ))
    if missing_fingerprint:
        rec = rec.model_copy(update={"credential_fingerprint": None})
    monkeypatch.setattr(service, "_discover", lambda *_: [rec])
    monkeypatch.setattr(service, "_resolve_login_argv", lambda r, args: [r.selected_binary, *args])
    popen = Mock(return_value=SimpleNamespace(pid=42, poll=lambda: None))
    monkeypatch.setattr(subprocess, "Popen", popen)
    launch = service.launch_agent_login(AGENT, paths=paths)
    assert launch["ok"] and popen.call_args.args[0][-2:] == [cli.binary, "login"]
    job_id = launch["job_id"]
    verify = Mock(return_value={"ok": True, "status": "verified"})
    monkeypatch.setattr(service, "verify_agent_login", verify)
    job = service._LOGIN_JOBS[job_id]
    assert (job["before_identity"] is None) is missing_fingerprint
    with monkeypatch.context() as patch:
        patch.setattr(service, "inspect_antigravity_auth", lambda *a, **kw: (CredentialStatus.PRESENT, None))
        assert service.check_agent_login(AGENT, job_id, paths=paths)["status"] == "unchanged"
    if not missing_fingerprint:
        job["next_check"] = 0
        assert service.check_agent_login(AGENT, job_id, paths=paths)["status"] == "unchanged"
    verify.assert_not_called()
    job["next_check"] = 0
    cli.login = "signed in as bob@example.test"
    reply = service.check_agent_login(AGENT, job_id, paths=paths)
    verify.assert_called_once_with(AGENT, job_id=job_id, paths=paths)
    assert reply["status"] == "verified"
    assert "@example.test" not in str((service._LOGIN_JOBS, reply, launch, status))
