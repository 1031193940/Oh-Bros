"""Windows sandbox policy integration, using real adapters and deterministic worker streams."""

from __future__ import annotations

import io
import json
import sys
import threading
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from oh_bros import mcp_server, runner
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.adapters.deepseek_harness import DeepSeekHarnessAdapter
from oh_bros.cli import _print_doctor_table
from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AuthState,
    BinaryCandidate,
    BreakerState,
    CredentialStatus,
    DecisionKind,
    FailureKind,
    HealthLevel,
    ModeProbeResult,
    ModelOption,
    ModelTier,
    TaskBrief,
    TaskExecutionResult,
    TaskState,
)
from oh_bros.discovery import engine as discovery
from oh_bros.execution import sandbox_policy
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED, resolve_sandbox_mode
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.routing.circuit_breaker import CircuitBreakerManager, account_breaker_key, channel_breaker_key, mode_breaker_key
from oh_bros.routing.router import Router
from oh_bros.setup_cmd import run_doctor
from oh_bros.storage.sqlite_ledger import Ledger


@pytest.fixture
def local_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> OhBrosPaths:
    for variable, directory in {
        "OH_BROS_DATA_DIR": "data",
        "OH_BROS_CONFIG_DIR": "config",
        "OH_BROS_CACHE_DIR": "cache",
        "OH_BROS_WORKTREE_ROOT": "worktrees",
        "DSH_HOME": "dsh",
    }.items():
        monkeypatch.setenv(variable, str(tmp_path / directory))
    monkeypatch.delenv("OH_BROS_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    return paths


def _opt_in(paths: OhBrosPaths, agent_id: str = "codex") -> None:
    save_yaml_file(paths.config_dir / "machine.yaml", {"sandbox": {"per_agent": {agent_id: SANDBOX_WORKTREE_UNCONFINED}}})


def _agent(agent_id: str, *, write_probe: ModeProbeResult | None = None) -> AgentRecord:
    return AgentRecord(
        agent_id=agent_id, adapter=agent_id, display_name=agent_id, vendor=agent_id, family=agent_id,
        selected_binary=sys.executable, version="1.2.3", capabilities=["code_read", "code_write"],
        auth_state=AuthState.VERIFIED, health=HealthLevel.L2, default_model="default",
        model_options=[
            ModelOption(
                slug="default", family=agent_id, tier=ModelTier.FLAGSHIP,
                efforts=["high"], credential=CredentialStatus.VERIFIED,
            )
        ],
        mode_probes={"write": write_probe} if write_probe else {},
    )


class _RecordedWorker:
    def __init__(self, events: list[dict], *, stderr: str = "", waiting: bool = False) -> None:
        self.popen = SimpleNamespace(
            stdout=io.BytesIO("".join(json.dumps(event) + "\n" for event in events).encode("utf-8")),
            stderr=io.BytesIO(stderr.encode("utf-8")),
            returncode=None if waiting else 0,
        )
        self.terminated = False

    def poll(self) -> int | None:
        return self.popen.returncode

    def terminate_tree(self) -> None:
        self.terminated = True
        self.popen.returncode = 137

    def close(self) -> None:
        pass


def _dsh_patch(argv: list[str]) -> dict:
    overlay = Path(argv[argv.index("--patch") + 1])
    return {entry["id"]: entry for entry in yaml.safe_load(overlay.read_text(encoding="utf-8"))}


def _dsh_result(tool: str, text: str, **fields: object) -> dict:
    return {"type": "tool_result", "tool": tool, "callId": "call-1", "result": text, **fields}


@pytest.mark.parametrize("platform", ["win32", "linux", "darwin", "freebsd"])
@pytest.mark.parametrize("agent_id", ["cursor-agent", "codex", "kimi-code", "deepseek-harness", "omp", "claude-code", "custom"])
def test_agent_has_vendor_os_sandbox(agent_id, platform):
    assert sandbox_policy.agent_has_vendor_os_sandbox(agent_id, platform=platform) is (
        agent_id != "cursor-agent" or platform != "win32"
    )


def test_read_only_cursor_policy_stays_native_with_write_opt_in(local_paths, tmp_path):
    _opt_in(local_paths, "cursor-agent")
    assert resolve_sandbox_mode(
        agent_id="cursor-agent", access=AccessMode.READ_ONLY, cwd=tmp_path, project_root=tmp_path, paths=local_paths,
    ) == (SANDBOX_NATIVE, "read_only_forced_native")


@pytest.mark.parametrize("config_source", ["missing", "preferences", "project", "global", "wildcard"])
def test_requires_per_agent_machine_opt_in(local_paths: OhBrosPaths, tmp_path: Path, config_source: str) -> None:
    project = tmp_path / "project"
    worktree = local_paths.default_worktree_root / "attempt"
    project.mkdir()
    worktree.mkdir(parents=True)
    opt_in = {"sandbox": {"per_agent": {"codex": SANDBOX_WORKTREE_UNCONFINED}}}
    if config_source == "preferences":
        save_yaml_file(local_paths.config_dir / "preferences.yaml", opt_in)
    elif config_source == "project":
        save_yaml_file(project / ".oh-bros.yaml", opt_in)
    elif config_source == "global":
        save_yaml_file(local_paths.config_dir / "machine.yaml", {"sandbox": {"mode": SANDBOX_WORKTREE_UNCONFINED}})
    elif config_source == "wildcard":
        _opt_in(local_paths, "*")
    assert resolve_sandbox_mode(
        agent_id="codex", access=AccessMode.WRITE, cwd=worktree, project_root=project, paths=local_paths,
    ) == (SANDBOX_NATIVE, "default_native")


@pytest.mark.parametrize(
    ("access", "cwd_name", "expected", "reason"),
    [
        (AccessMode.READ_ONLY, "worktrees/attempt", SANDBOX_NATIVE, "read_only_forced_native"),
        (AccessMode.WRITE, "project-parent/project", SANDBOX_NATIVE, "cwd_equals_project_root"),
        (AccessMode.WRITE, "project-parent/project/child", SANDBOX_NATIVE, "cwd_inside_project_root"),
        (AccessMode.WRITE, "project-parent", SANDBOX_NATIVE, "project_root_inside_cwd"),
        (AccessMode.WRITE, "unmanaged", SANDBOX_NATIVE, "cwd_outside_isolated_roots"),
        (AccessMode.WRITE, "worktrees/attempt", SANDBOX_WORKTREE_UNCONFINED, "machine_yaml_opt_in_verified"),
        (AccessMode.WRITE, "data/runs/attempt", SANDBOX_WORKTREE_UNCONFINED, "machine_yaml_opt_in_verified"),
    ],
)
def test_isolated_cwd_and_access_gates(local_paths, tmp_path, access, cwd_name, expected, reason) -> None:
    _opt_in(local_paths)
    project = tmp_path / "project-parent" / "project"
    project.mkdir(parents=True)
    cwd = tmp_path / cwd_name
    cwd.mkdir(parents=True, exist_ok=True)
    mode, detail = resolve_sandbox_mode(
        agent_id="codex", access=access, cwd=cwd, project_root=project, paths=local_paths,
    )
    assert mode == expected
    assert detail.removeprefix("cwd_guard_rejected:") == reason


@pytest.mark.parametrize(
    ("access", "sandbox_mode", "expected"),
    [
        (AccessMode.READ_ONLY, SANDBOX_NATIVE, "read-only"),
        (AccessMode.READ_ONLY, SANDBOX_WORKTREE_UNCONFINED, "read-only"),
        (AccessMode.WRITE, SANDBOX_NATIVE, "workspace-write"),
        (AccessMode.WRITE, SANDBOX_WORKTREE_UNCONFINED, "danger-full-access"),
    ],
)
def test_codex_sandbox_and_resume_lock(tmp_path, access, sandbox_mode, expected) -> None:
    arguments = dict(
        agent=_agent("codex"), brief=TaskBrief(goal="Inspect", access=access), prompt_text="Inspect",
        cwd=tmp_path, attempt_dir=tmp_path, model=None, effort=None,
        fallback_write_sandbox=True, sandbox_mode=sandbox_mode,
    )
    adapter = CodexAdapter()
    fresh = adapter.build_invocation(resume_session_id=None, **arguments).argv
    assert fresh[fresh.index("-s") + 1] == expected
    resumed = adapter.build_invocation(resume_session_id="session", **arguments).argv
    assert resumed[1:3] == ["exec", "resume"]
    assert resumed[resumed.index(f'sandbox_mode="{expected}"') - 1] == "-c"


@pytest.mark.parametrize(
    ("access", "sandbox_mode", "disable_shell", "expected", "shell_disabled"),
    [
        (AccessMode.READ_ONLY, SANDBOX_WORKTREE_UNCONFINED, False, "read-only", True),
        (AccessMode.WRITE, SANDBOX_NATIVE, False, "workspace-write", False),
        (AccessMode.WRITE, SANDBOX_NATIVE, True, "workspace-write", True),
        (AccessMode.WRITE, SANDBOX_WORKTREE_UNCONFINED, False, "danger-full-access", False),
    ],
)
def test_dsh_sandbox_and_shell_overlay(local_paths, tmp_path, access, sandbox_mode, disable_shell, expected, shell_disabled):
    spec = DeepSeekHarnessAdapter().build_invocation(
        agent=_agent("deepseek-harness"), brief=TaskBrief(goal="Inspect", access=access), prompt_text="Inspect",
        cwd=tmp_path, attempt_dir=tmp_path, model=None, effort=None, resume_session_id=None,
        fallback_write_sandbox=True, sandbox_mode=sandbox_mode, disable_shell_tools=disable_shell,
    )
    overlay = _dsh_patch(spec.argv)
    assert overlay["sandbox-policy"]["config"]["mode"] == expected
    permission = overlay["permission"]["config"]
    assert permission["defaultPreset"] == expected
    assert ("danger-full-access" in permission["presets"]) is (expected == "danger-full-access")
    assert all(overlay.get(tool, {}).get("disabled", False) is shell_disabled for tool in ("tool-pwsh", "tool-bash"))


@pytest.mark.parametrize("scenario", ["guess", "assistant_only", "missing_exit", "nonzero_exit", "real_shell"])
def test_codex_probe_needs_completed_successful_shell(local_paths, tmp_path, monkeypatch, scenario):
    _opt_in(local_paths)
    record = _agent("codex")
    engine = discovery.DiscoveryEngine(Ledger(local_paths.db_path), paths=local_paths)
    project = tmp_path / "project"
    project.mkdir()
    calls = []

    def spawn(argv, *, cwd, stdin_bytes, **kwargs):
        nonce_file = cwd / ".oh_bros_probe_nonce.txt"
        nonce = nonce_file.read_text(encoding="utf-8")
        assert len(nonce) == len("OH_BROS_NONCE_") + 10
        assert nonce.encode() not in stdin_bytes
        assert b".oh_bros_probe_nonce.txt" in stdin_bytes
        assert cwd.parent == local_paths.cache_dir and cwd.name.startswith("probe-codex-")
        sandbox = argv[argv.index("-s") + 1]
        calls.append((sandbox, nonce))
        events = [{"type": "item.completed", "item": {
            "type": "agent_message", "text": "OH_BROS_NONCE_0000000000" if scenario == "guess" else nonce,
        }}]
        if scenario in ("missing_exit", "nonzero_exit", "real_shell"):
            item = {"type": "command_execution", "id": "command", "aggregated_output": nonce}
            if scenario != "missing_exit":
                item["exit_code"] = 0 if scenario == "real_shell" else 1
            events.append({"type": "item.completed", "item": item})
        return _RecordedWorker(events)

    monkeypatch.setattr(discovery, "spawn_managed_process", spawn)
    engine._run_l3_probes(record, cwd=project)
    assert [sandbox for sandbox, _ in calls] == ["read-only", "danger-full-access"]
    assert calls[0][1] != calls[1][1]
    assert not list(local_paths.cache_dir.glob("probe-*"))
    for mode, result in record.mode_probes.items():
        assert result.llm_passed is True
        assert result.shell_passed is result.passed is (scenario == "real_shell")
        assert result.sandbox_mode == (SANDBOX_NATIVE if mode == "read_only" else SANDBOX_WORKTREE_UNCONFINED)


@pytest.mark.parametrize("signature", ["SetNamedSecurityInfoW failed (Win32 5)", "[exit code: 3221225794]"])
@pytest.mark.parametrize("real_read", [True, False])
def test_dsh_probe_checks_tool_results_and_preserves_native_file_fallback(
    local_paths, tmp_path, monkeypatch, signature, real_read,
):
    record = _agent("deepseek-harness")
    engine = discovery.DiscoveryEngine(Ledger(local_paths.db_path), paths=local_paths)
    project = tmp_path / "project"
    project.mkdir()

    def spawn(argv, *, cwd, stdin_bytes, **kwargs):
        nonce = (cwd / ".oh_bros_probe_nonce.txt").read_text(encoding="utf-8")
        assert nonce.encode() not in stdin_bytes
        patch = _dsh_patch(argv)
        mode = patch["sandbox-policy"]["config"]["mode"]
        events = [{"type": "message", "text": nonce}]
        if mode == "read-only":
            assert all(patch[tool]["disabled"] for tool in ("tool-pwsh", "tool-bash"))
            if real_read:
                events.append(_dsh_result("read", nonce))
        else:
            assert mode == "workspace-write"
            # Include a valid nonce to prove that a sandbox signature overrides shell evidence.
            events += [_dsh_result("pwsh", nonce + "\n" + signature, status="completed")]
        return _RecordedWorker(events)

    monkeypatch.setattr(discovery, "spawn_managed_process", spawn)
    engine._run_l3_probes(record, cwd=project)
    read_probe = record.mode_probes["read_only"]
    assert read_probe.llm_passed is True and read_probe.shell_passed is None and read_probe.passed is real_read
    write_probe = record.mode_probes["write"]
    assert write_probe.llm_passed is True and write_probe.shell_passed is write_probe.passed is False
    for guidance in ("Defender/SentinelOne", "WRITE_DAC", "machine.yaml", "worktree_unconfined", "network isolation"):
        assert guidance in write_probe.remediation
    for key in (
        mode_breaker_key(record.agent_id, record.version, "write"),
        account_breaker_key(record.vendor),
        channel_breaker_key(f"{record.vendor}:default"),
    ):
        assert engine.breakers.evaluate(key).state == BreakerState.CLOSED


def test_claude_probes_correlate_read_and_bash_results(local_paths, tmp_path, monkeypatch):
    record = _agent("claude-code")
    engine = discovery.DiscoveryEngine(Ledger(local_paths.db_path), paths=local_paths)

    def spawn(argv, *, cwd, **kwargs):
        nonce = (cwd / ".oh_bros_probe_nonce.txt").read_text(encoding="utf-8")
        name = "Read" if "--tools" in argv else "Bash"
        return _RecordedWorker([
            {"type": "assistant", "message": {"content": [{"type": "tool_use", "id": "tool", "name": name}]}},
            {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "tool", "content": nonce}]}},
        ])

    monkeypatch.setattr(discovery, "spawn_managed_process", spawn)
    engine._run_l3_probes(record, cwd=tmp_path / "project")
    assert record.mode_probes["read_only"].passed and record.mode_probes["read_only"].shell_passed is None
    assert record.mode_probes["write"].passed and record.mode_probes["write"].shell_passed is True


def test_codex_tool_idle_kills_worker_and_opens_read_breaker(local_paths, tmp_path, monkeypatch):
    workers = []

    class ImmediateToolTimeout(discovery.ActivityWatchdog):
        def check(self):
            return self.in_tool_call, "idle_timeout" if self.in_tool_call else ""

    def spawn(*args, **kwargs):
        worker = _RecordedWorker([{"type": "item.started", "item": {"type": "command_execution", "id": "hung"}}], waiting=True)
        workers.append(worker)
        return worker

    monkeypatch.setattr(discovery, "ActivityWatchdog", ImmediateToolTimeout)
    monkeypatch.setattr(discovery, "spawn_managed_process", spawn)
    record = _agent("codex")
    engine = discovery.DiscoveryEngine(Ledger(local_paths.db_path), paths=local_paths)
    engine._run_l3_probes(record, cwd=tmp_path / "project")
    assert len(workers) == 2 and all(worker.terminated for worker in workers)
    assert record.mode_probes["read_only"].shell_passed is False
    breaker = engine.breakers.evaluate(mode_breaker_key("codex", record.version, "read_only"))
    assert breaker.failure_kind == FailureKind.IDLE_TIMEOUT and breaker.retry_count == 1
    engine._run_l3_probes(record, cwd=tmp_path / "project")
    breaker = engine.breakers.evaluate(mode_breaker_key("codex", record.version, "read_only"))
    assert breaker.state == BreakerState.OPEN and breaker.failure_kind == FailureKind.IDLE_TIMEOUT
    assert breaker.cooldown_until is not None
    assert not list(local_paths.cache_dir.glob("probe-*"))


def test_unconfined_probe_success_does_not_clear_native_breaker(local_paths, tmp_path, monkeypatch):
    _opt_in(local_paths)
    # Model a user's cache outside the system temp directory.
    monkeypatch.setattr(sandbox_policy, "tempfile", SimpleNamespace(gettempdir=lambda: str(tmp_path / "other-temp")))
    record = _agent("codex")
    engine = discovery.DiscoveryEngine(Ledger(local_paths.db_path), paths=local_paths)
    native_key = mode_breaker_key("codex", record.version, "write")
    unconfined_key = mode_breaker_key("codex", record.version, "write", SANDBOX_WORKTREE_UNCONFINED)
    for key in (native_key, unconfined_key):
        engine.breakers.record_failure(key=key, failure_kind=FailureKind.SANDBOX_BROKEN, reason="sandbox failure")

    def spawn(argv, *, cwd, **kwargs):
        nonce = (cwd / ".oh_bros_probe_nonce.txt").read_text(encoding="utf-8")
        return _RecordedWorker([{"type": "item.completed", "item": {
            "type": "command_execution", "aggregated_output": nonce, "exit_code": 0,
        }}])

    monkeypatch.setattr(discovery, "spawn_managed_process", spawn)
    engine._run_l3_probes(record, cwd=tmp_path / "project")
    assert engine.breakers.evaluate(native_key).state == BreakerState.OPEN
    assert engine.breakers.evaluate(unconfined_key).state == BreakerState.CLOSED


@pytest.mark.parametrize("message,kind,cooldown", [
    ("Insufficient Balance", FailureKind.QUOTA_EXHAUSTED, 3600),
    ("HTTP 429 Retry-After: 93", FailureKind.RATE_LIMITED, 93),
    ("HTTP 401", FailureKind.AUTH_EXPIRED, None),
])
def test_channel_failure_stops_probe_round(local_paths, tmp_path, monkeypatch, message, kind, cooldown):
    prior = ModeProbeResult(mode="write", passed=False, shell_passed=False, reason="sandbox_broken: acl")
    record = _agent("deepseek-harness", write_probe=prior)
    engine = discovery.DiscoveryEngine(Ledger(local_paths.db_path), paths=local_paths)
    calls = []

    def spawn(argv, **kwargs):
        calls.append(argv)
        return _RecordedWorker([{"type": "error", "message": message}])

    monkeypatch.setattr(discovery, "spawn_managed_process", spawn)
    engine._run_l3_probes(record, cwd=tmp_path)
    assert len(calls) == 1
    assert record.mode_probes == {"write": prior}
    for key in (channel_breaker_key(f"{record.vendor}:default"), account_breaker_key(record.vendor)):
        b = engine.ledger.get_breaker(key)
        assert b.state == BreakerState.OPEN and b.failure_kind == kind and b.retry_count == 1
        if cooldown:
            assert (datetime.fromisoformat(b.cooldown_until) - datetime.fromisoformat(b.opened_at)).total_seconds() == pytest.approx(cooldown, abs=1)
        else:
            assert b.cooldown_until is None


@pytest.mark.parametrize("code,message", [
    ("QUOTA", "Insufficient Balance"),
    ("STREAM_CLOSED", "DeepSeek Messages stream ended before message_stop"),
    ("TRANSPORT", "DeepSeek Messages transport failed"),
    ("MODEL_NOT_FOUND", "model not found"),
])
def test_provider_error_before_shell_has_no_mode_verdict(local_paths, tmp_path, monkeypatch, code, message):
    engine = discovery.DiscoveryEngine(Ledger(local_paths.db_path), paths=local_paths)
    record = _agent("deepseek-harness")
    error = {"kind": "error", "error": {"code": code, "message": message}}
    monkeypatch.setattr(discovery, "spawn_managed_process", lambda *a, **kw: _RecordedWorker([
        {"type": "status", "phase": "turn_end", "reason": error},
    ]))
    probe = engine._probe_mode(DeepSeekHarnessAdapter(), record, AccessMode.WRITE, tmp_path, tmp_path,
                               None, {}, SANDBOX_NATIVE, "OH_BROS_NONCE_0123456789")
    assert not probe.passed and probe.shell_passed is None and not probe.remediation
    engine._apply_probe_outcome(record, record.version, "write", probe)
    assert engine.ledger.get_breaker(mode_breaker_key(record.agent_id, record.version, "write")) is None
    if code == "MODEL_NOT_FOUND":
        assert [b.key for b in engine.ledger.list_breakers()] == [
            discovery.model_breaker_key(f"{record.vendor}:default", record.default_model)
        ]
    elif code != "QUOTA":
        assert not engine.ledger.list_breakers()


@pytest.mark.parametrize("error", [
    {"type": "error", "error": {"code": "TRANSPORT", "message": "connection ended"}},
    {"type": "failed", "code": "STREAM_CLOSED", "message": "connection ended"},
    {"type": "error", "code": "STREAM_CLOSED", "error": {"message": "stream ended"}},
])
def test_dsh_top_level_transport_errors(error):
    event = DeepSeekHarnessAdapter().parse_event_line(json.dumps(error))
    assert event.kind == "error" and event.transport_error


@pytest.mark.parametrize("error,kind", [
    ({"message": "request failed", "error": "HTTP 402"}, FailureKind.QUOTA_EXHAUSTED),
    ({"status": 429, "error": {"code": "TRANSPORT", "message": "stream ended"}}, FailureKind.RATE_LIMITED),
])
def test_dsh_nested_provider_error(error, kind):
    event = DeepSeekHarnessAdapter().parse_event_line(json.dumps({"type": "error", **error}))
    assert discovery.classify_failure(exit_code=0, stdout_text="", stderr_text="", event_errors=[event.text],
                                      transport_error=event.transport_error)[0] == kind


def test_shell_failure_before_quota_is_preserved(local_paths, tmp_path, monkeypatch):
    engine = discovery.DiscoveryEngine(Ledger(local_paths.db_path), paths=local_paths)
    record = _agent("deepseek-harness")

    def spawn(argv, *, cwd, **kwargs):
        if _dsh_patch(argv)["sandbox-policy"]["config"]["mode"] == "read-only":
            return _RecordedWorker([_dsh_result("read", (cwd / ".oh_bros_probe_nonce.txt").read_text())])
        return _RecordedWorker([_dsh_result("pwsh", "command failed", exitCode=1),
                                {"type": "error", "message": "Insufficient Balance"}])

    monkeypatch.setattr(discovery, "spawn_managed_process", spawn)
    engine._run_l3_probes(record, cwd=tmp_path)
    assert record.mode_probes["write"].shell_passed is False
    assert engine.ledger.get_breaker(account_breaker_key(record.vendor)).failure_kind == FailureKind.QUOTA_EXHAUSTED


@pytest.mark.parametrize("reason,blocked", [
    ("quota_exhausted: [QUOTA] Insufficient Balance", False),
    ("crash: [TRANSPORT] DeepSeek Messages transport failed", False),
    ("crash: [STREAM_CLOSED] DeepSeek Messages stream ended before message_stop", False),
    ("crash: [MODEL_NOT_FOUND] model not found", False),
    ("crash: unknown TRANSPORT configuration", True),
    ("sandbox_broken: win32_acl_write_dac", True),
])
def test_legacy_probe_cache_matches_shell_routing_and_dashboard(local_paths, monkeypatch, reason, blocked):
    from oh_bros.ui.service import _agent_status_summary

    monkeypatch.setattr(discovery, "locate_deepseek_harness", lambda _: [
        BinaryCandidate(path=sys.executable, source="path", version="1.2.3"),
    ])
    save_yaml_file(local_paths.config_dir / "custom_agents.yaml", {"agents": {"deepseek-api": {
        "adapter": "deepseek-harness", "provider": "deepseek-official", "models": ["deepseek-flash"],
        "env": {"DEEPSEEK_BASE_URL": "https://api.example.invalid", "DEEPSEEK_API_KEY": "test-only"},
    }}})
    ledger = Ledger(local_paths.db_path)
    engine = discovery.DiscoveryEngine(ledger, paths=local_paths)

    def refresh():
        return next(a for a in engine.discover(mode="quick") if a.agent_id == "deepseek-api")

    agent = refresh()
    # Reproduce v0.9.0's HMAC domain for an alias instead of seeding a current-version fingerprint.
    import hmac
    from oh_bros.discovery.credentials import _host_key

    old = hmac.new(_host_key(local_paths.data_dir), digestmod="sha256")
    for value in ("oh-bros-credential-v2", agent.agent_id, agent.provider_channel, agent.adapter,
                  "identity", "DEEPSEEK_BASE_URL", "https://api.example.invalid",
                  "environment", "DEEPSEEK_API_KEY", "test-only"):
        data = value.encode()
        old.update(len(data).to_bytes(8, "big") + data)
    agent.credential_fingerprint.digest = "v2:" + old.hexdigest()
    agent.model_options[0].credential = CredentialStatus.VERIFIED
    monkeypatch.setattr(engine, "_run_l3_probes", lambda *a, **kw: pytest.fail("unexpected live probe on upgrade"))
    agent.mode_probes["write"] = ModeProbeResult(mode="write", passed=False, llm_passed=reason.startswith("crash:"), shell_passed=False, reason=reason)
    ledger.save_agent_record(agent)
    agent = refresh()
    brief = TaskBrief(goal="Inspect", agent=agent.agent_id, access=AccessMode.WRITE, requires_shell=True)
    route = Router(ledger, paths=local_paths).route(brief, [agent])
    status = _agent_status_summary(agent, options=agent.model_options, write_sandbox=SANDBOX_NATIVE,
                                   breakers=ledger.list_breakers(), disabled=set(), paths=local_paths)
    assert (route.selected_agent is None) == blocked, route.degraded_reason
    assert status["status"] == ("degraded" if blocked else "ready")


@pytest.mark.parametrize("quota_failure", [False, True])
def test_probe_checks_stderr_for_sandbox_signatures(local_paths, tmp_path, monkeypatch, quota_failure):
    record = _agent("deepseek-harness")
    engine = discovery.DiscoveryEngine(Ledger(local_paths.db_path), paths=local_paths)

    def spawn(argv, *, cwd, **kwargs):
        nonce = (cwd / ".oh_bros_probe_nonce.txt").read_text(encoding="utf-8")
        if _dsh_patch(argv)["sandbox-policy"]["config"]["mode"] == "read-only":
            return _RecordedWorker([_dsh_result("read", nonce)])
        events = [_dsh_result("pwsh", nonce, status="completed"), {"type": "message", "text": nonce}]
        if quota_failure:
            events.append({"type": "error", "message": "Quota exceeded"})
        return _RecordedWorker(events, stderr="SetNamedSecurityInfoW failed (Win32 5)\n")

    monkeypatch.setattr(discovery, "spawn_managed_process", spawn)
    engine._run_l3_probes(record, cwd=tmp_path / "project")
    result = record.mode_probes["write"]
    assert result.llm_passed is (not quota_failure)
    assert result.shell_passed is result.passed is False
    assert ("quota_exhausted" if quota_failure else "win32_acl_write_dac") in result.reason
    if quota_failure:
        mode = mode_breaker_key(record.agent_id, record.version, "write")
        assert engine.ledger.get_breaker(mode).failure_kind == FailureKind.SANDBOX_BROKEN
        assert engine.ledger.get_breaker(account_breaker_key(record.vendor)).failure_kind == FailureKind.QUOTA_EXHAUSTED


def test_discovery_quick_skips_subprocesses_and_probe_runs_agents_concurrently(local_paths, monkeypatch):
    binary = BinaryCandidate(path=sys.executable, source="path", version="1.2.3")
    monkeypatch.setattr(discovery, "_quick_windows_codex_candidates", lambda *args: [binary])
    for locator in (
        "locate_codex", "locate_claude_code", "locate_deepseek_harness",
        "locate_kimi_code", "locate_cursor_agent", "locate_antigravity", "locate_omp",
    ):
        monkeypatch.setattr(discovery, locator, lambda *args: [binary])

    def unexpected_version(*args, **kwargs):
        pytest.fail("quick discovery launched a version probe")

    monkeypatch.setattr(discovery, "_run_quick_version", unexpected_version)
    engine = discovery.DiscoveryEngine(Ledger(local_paths.db_path), paths=local_paths)
    cold_candidate = binary.model_copy(update={"version": None})
    with monkeypatch.context() as cold:
        for locator in ("_quick_windows_codex_candidates", "locate_codex", "locate_claude_code", "locate_deepseek_harness",
                        "locate_kimi_code", "locate_cursor_agent", "locate_antigravity", "locate_omp"):
            cold.setattr(discovery, locator, lambda *args: [cold_candidate])
        assert all(record.selected_binary for record in engine.discover(mode="quick"))

    barrier = threading.Barrier(2, timeout=2)
    seen = []

    def run_probe(record, *, cwd):
        seen.append(record.agent_id)
        barrier.wait()

    monkeypatch.setattr(engine, "_run_l3_probes", run_probe)
    engine.discover(mode="probe", probe_agents=["codex", "claude-code"])
    assert set(seen) == {"codex", "claude-code"}


def test_router_rejects_open_read_only_breaker_with_machine_opt_in(local_paths):
    router = Router(Ledger(local_paths.db_path), paths=local_paths)
    codex, claude = _agent("codex"), _agent("claude-code")
    _opt_in(local_paths)
    router.breakers.record_failure(
        key=mode_breaker_key("codex", codex.version, "read_only"),
        failure_kind=FailureKind.SANDBOX_BROKEN, reason="idle timeout",
    )
    decision = router.route(
        TaskBrief(goal="Inspect", access=AccessMode.READ_ONLY, agent="codex", pin_mode="prefer"), [codex, claude],
    )
    assert decision.selected_agent == claude
    assert "read_only" in decision.filtered_out["codex"]
    assert router.route(TaskBrief(goal="Inspect"), [codex]).selected_agent is None


def test_router_looks_up_write_breaker_for_configured_sandbox(local_paths):
    router = Router(Ledger(local_paths.db_path), paths=local_paths)
    codex = _agent("codex")
    brief = TaskBrief(goal="Edit", access=AccessMode.WRITE)
    router.breakers.record_failure(
        key=mode_breaker_key("codex", codex.version, "write"),
        failure_kind=FailureKind.SANDBOX_BROKEN, reason="native sandbox failed",
    )
    assert router.route(brief, [codex]).selected_agent is None
    _opt_in(local_paths)
    assert router.route(brief, [codex]).selected_agent == codex
    router.breakers.record_failure(
        key=mode_breaker_key("codex", codex.version, "write", SANDBOX_WORKTREE_UNCONFINED),
        failure_kind=FailureKind.SANDBOX_BROKEN, reason="unconfined probe failed",
    )
    assert router.route(brief, [codex]).selected_agent is None


def _prepare_write(paths: OhBrosPaths, project: Path, agent: AgentRecord, monkeypatch) -> tuple[Ledger, str]:
    project.mkdir(exist_ok=True)
    save_yaml_file(project / ".oh-bros.yaml", {"version": 1, "hydration": {"mode": "none"}})
    monkeypatch.setattr(runner, "detect_git_repo", lambda *args: (False, None, None))
    ledger = Ledger(paths.db_path)
    ledger.save_agent_record(agent)
    row, created = ledger.prepare_task(
        run_id="sandbox-run", request_id="write", project_root=str(project),
        brief=TaskBrief(goal="Edit", access=AccessMode.WRITE, write_scope=["result.txt"]),
        agent_id=agent.agent_id, family=agent.family, model=None, effort=None,
    )
    assert created
    return ledger, row["task_id"]


@pytest.mark.parametrize("tampered", ["hook", "git_config", "machine_config"])
def test_runner_quarantines_worker_after_critical_host_metadata_mutation(
    local_paths, tmp_path, monkeypatch, tampered,
):
    project = tmp_path / "project"
    _opt_in(local_paths)
    agent = _agent("codex")
    ledger, task_id = _prepare_write(local_paths, project, agent, monkeypatch)
    target, expected_label = {
        "hook": (project / ".git" / "hooks" / "pre-commit", "git:hooks/pre-commit"),
        "git_config": (project / ".git" / "config", "git:config"),
        "machine_config": (local_paths.config_dir / "machine.yaml", "oh_bros:machine.yaml"),
    }[tampered]
    target.parent.mkdir(parents=True, exist_ok=True)
    if tampered == "git_config":
        target.write_text("[core]\n", encoding="utf-8")

    def spawn(argv, **kwargs):
        assert argv[argv.index("-s") + 1] == "danger-full-access"
        with target.open("a", encoding="utf-8") as changed:
            changed.write("# worker changed host metadata\n")
        return _RecordedWorker([])

    def unexpected(*args, **kwargs):
        pytest.fail("the poisoned workspace was reopened or inspected")

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    monkeypatch.setattr(runner, "observe_workspace_changes", unexpected)
    result = runner.execute_task(task_id, paths=local_paths)
    assert result.state == TaskState.FAILED
    assert result.observed.failure_kind == FailureKind.PERMISSION_BLOCKED
    assert result.observed.sandbox_mode_used == SANDBOX_WORKTREE_UNCONFINED
    assert expected_label in result.observed.failure_detail
    assert result.observed.failure_detail.startswith("Critical host metadata modified under worktree_unconfined:")
    row = ledger.get_task(task_id)
    assert row["state"] == "failed"
    brief = TaskBrief.model_validate_json(row["brief_json"]).model_copy(update={"session_mode": "resume"})
    ledger.record_decision(
        run_id=row["run_id"], task_id=task_id, decision=DecisionKind.CONTINUE,
        expected_revision=row["revision"], new_brief=brief,
    )
    monkeypatch.setattr(runner, "spawn_managed_process", unexpected)
    resumed = runner.execute_task(task_id, paths=local_paths)
    assert resumed.state == TaskState.FAILED
    assert resumed.observed.failure_detail == result.observed.failure_detail


def test_runner_rejects_windows_cursor_native_write_before_spawn(local_paths, tmp_path, monkeypatch):
    monkeypatch.setattr(sandbox_policy, "sys", SimpleNamespace(platform="win32"))
    _, task_id = _prepare_write(local_paths, tmp_path / "project", _agent("cursor-agent"), monkeypatch)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: pytest.fail("native write spawned"))
    result = runner.execute_task(task_id, paths=local_paths)
    assert result.observed.failure_kind == FailureKind.PERMISSION_BLOCKED
    assert result.observed.sandbox_mode_used == SANDBOX_NATIVE
    assert "cursor-agent has no OS sandbox on Windows" in result.observed.failure_detail
    assert "sandbox: { per_agent: { cursor-agent: worktree_unconfined } }" in result.observed.failure_detail


def test_runner_keeps_sandbox_in_crash_report(local_paths, tmp_path, monkeypatch):
    _opt_in(local_paths)
    ledger, task_id = _prepare_write(local_paths, tmp_path / "project", _agent("codex"), monkeypatch)

    def fail_to_start(*args, **kwargs):
        raise OSError("test spawn failure")

    monkeypatch.setattr(runner, "spawn_managed_process", fail_to_start)
    with pytest.raises(OSError, match="test spawn failure"):
        runner.execute_task(task_id, paths=local_paths)
    result = TaskExecutionResult.model_validate_json(ledger.get_task(task_id)["result_json"])
    assert result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.CRASH
    assert result.observed.sandbox_mode_used == SANDBOX_WORKTREE_UNCONFINED


def test_shell_healthy_routing_and_native_dsh_file_only_run(local_paths, tmp_path, monkeypatch):
    healthy = ModeProbeResult(mode="write", passed=True, llm_passed=True, shell_passed=True)
    degraded = ModeProbeResult(mode="write", passed=False, llm_passed=True, shell_passed=False)
    claude = _agent("claude-code", write_probe=healthy)
    dsh = _agent("deepseek-harness", write_probe=degraded)
    save_yaml_file(local_paths.config_dir / "preferences.yaml", {
        "fallback_chains": {"implement": [dsh.agent_id, claude.agent_id]},
    })
    ledger, task_id = _prepare_write(local_paths, tmp_path / "project", dsh, monkeypatch)
    router = Router(ledger, paths=local_paths)
    brief = TaskBrief(goal="Edit", access=AccessMode.WRITE)
    key = mode_breaker_key(dsh.agent_id, dsh.version, "write")
    router.breakers.record_failure(key=key, failure_kind=FailureKind.SANDBOX_BROKEN, reason="previous pwsh failure")
    decision = router.route(brief, [dsh, claude])
    assert decision.selected_agent == claude and dsh.agent_id in decision.alternatives
    assert router.route(brief, [dsh]).selected_agent == dsh

    def spawn(argv, *, cwd, stdin_bytes, **kwargs):
        overlay = _dsh_patch(argv)
        assert overlay["sandbox-policy"]["config"]["mode"] == "workspace-write"
        assert all(overlay[tool]["disabled"] for tool in ("tool-pwsh", "tool-bash"))
        assert "complete edits using file tools directly" in stdin_bytes.decode("utf-8")
        (cwd / "result.txt").write_text("worker file edit", encoding="utf-8")
        return _RecordedWorker([{"type": "message", "text": "## Status\ndone"}])

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    result = runner.execute_task(task_id, paths=local_paths)
    assert result.state == TaskState.SUCCEEDED and result.observed.sandbox_mode_used == SANDBOX_NATIVE
    assert result.observed.diff_files == ["result.txt"] or result.observed.untracked_files == ["result.txt"]
    assert router.breakers.evaluate(key).state == BreakerState.OPEN


@pytest.mark.parametrize("sandbox_mode", [SANDBOX_WORKTREE_UNCONFINED, SANDBOX_NATIVE])
def test_runner_ignores_sandbox_signature_in_successful_command_output(local_paths, tmp_path, monkeypatch, sandbox_mode):
    agent = _agent("codex")
    if sandbox_mode == SANDBOX_WORKTREE_UNCONFINED:
        _opt_in(local_paths, agent.agent_id)
    ledger, task_id = _prepare_write(local_paths, tmp_path / "project", agent, monkeypatch)
    worker = _RecordedWorker([{"type": "item.completed", "item": {
        "type": "command_execution", "exit_code": 0,
        "aggregated_output": 'signature = "SetNamedSecurityInfoW failed (Win32 5)"',
    }}])
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *args, **kwargs: worker)

    result = runner.execute_task(task_id, paths=local_paths)
    assert result.observed.sandbox_mode_used == sandbox_mode
    assert result.observed.failure_kind == FailureKind.NONE
    assert result.state == TaskState.SUCCEEDED
    key = mode_breaker_key(agent.agent_id, agent.version, "write", sandbox_mode)
    assert CircuitBreakerManager(ledger).evaluate(key).state == BreakerState.CLOSED


@pytest.mark.parametrize(("agent_id", "status_fields", "failed"), [
    ("claude-code", {}, False), ("claude-code", {"is_error": False}, False),
    ("claude-code", {"is_error": True}, True),
    ("deepseek-harness", {"status": "completed"}, False), ("deepseek-harness", {"status": "ok"}, False),
    ("deepseek-harness", {"status": "success"}, False), ("deepseek-harness", {"status": "error"}, True),
    ("deepseek-harness", {"isError": False}, False), ("deepseek-harness", {"is_error": False}, False),
    ("deepseek-harness", {"status": "failed"}, True),
    ("deepseek-harness", {"status": "completed", "exitCode": 2}, True),
    ("deepseek-harness", {"status": "ok", "isError": True}, True),
    ("deepseek-harness", {"status": "success", "is_error": True}, True),
])
def test_native_shell_result_status_controls_mode_breaker(local_paths, tmp_path, monkeypatch, agent_id, status_fields, failed):
    agent = _agent(agent_id)
    ledger, task_id = _prepare_write(local_paths, tmp_path / "project", agent, monkeypatch)
    output = "SetNamedSecurityInfoW failed (Win32 5)"
    if agent_id == "claude-code":
        tool_use = {"type": "tool_use", "id": "call-1", "name": "Bash"}
        tool_result = {"type": "tool_result", "tool_use_id": "call-1", "content": output, **status_fields}
        events = [{"type": "assistant", "message": {"content": [tool_use]}},
                  {"type": "user", "message": {"content": [tool_result]}}]
    else:
        event = DeepSeekHarnessAdapter().parse_event_line(
            json.dumps({"type": "tool_end", "tool": "pwsh", **status_fields})
        )
        assert event is not None and event.exit_code == status_fields.get("exitCode", int(failed))
        events = [{"type": "tool_start", "tool": "pwsh", "callId": "call-1"},
                  _dsh_result("pwsh", output, **status_fields)]
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *args, **kwargs: _RecordedWorker(events))
    result = runner.execute_task(task_id, paths=local_paths)
    key = mode_breaker_key(agent_id, agent.version, "write", SANDBOX_NATIVE)
    assert result.observed.sandbox_mode_used == SANDBOX_NATIVE
    assert result.observed.failure_kind == (FailureKind.SANDBOX_BROKEN if failed else FailureKind.NONE)
    assert result.state == (TaskState.FAILED if failed else TaskState.SUCCEEDED)
    assert CircuitBreakerManager(ledger).evaluate(key).state == (BreakerState.OPEN if failed else BreakerState.CLOSED)


@pytest.mark.parametrize("sandbox_mode", [SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED])
@pytest.mark.parametrize(("tool", "exit_code"), [("pwsh", None), ("pwsh", 1), ("read", 1), ("grep", 1), ("glob", 1)])
def test_runner_classifies_shell_signature_without_flagging_file_inspection(
    local_paths, tmp_path, monkeypatch, tool, exit_code, sandbox_mode,
):
    agent = _agent("deepseek-harness")
    if sandbox_mode == SANDBOX_WORKTREE_UNCONFINED:
        _opt_in(local_paths, agent.agent_id)
    ledger, task_id = _prepare_write(local_paths, tmp_path / "project", agent, monkeypatch)

    def spawn(argv, **kwargs):
        expected_mode = "danger-full-access" if sandbox_mode == SANDBOX_WORKTREE_UNCONFINED else "workspace-write"
        assert _dsh_patch(argv)["sandbox-policy"]["config"]["mode"] == expected_mode
        return _RecordedWorker([
            {"type": "tool_start", "tool": tool, "callId": "call-1"},
            _dsh_result("", "SetNamedSecurityInfoW failed (Win32 5)", exitCode=exit_code),
        ])

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    result = runner.execute_task(task_id, paths=local_paths)
    breakers = CircuitBreakerManager(ledger)
    unconfined_key = mode_breaker_key(agent.agent_id, agent.version, "write", SANDBOX_WORKTREE_UNCONFINED)
    native_key = mode_breaker_key(agent.agent_id, agent.version, "write")
    assert result.observed.exit_code == 0 and result.observed.sandbox_mode_used == sandbox_mode
    assert breakers.evaluate(unconfined_key).state == BreakerState.CLOSED
    if sandbox_mode == SANDBOX_NATIVE and tool == "pwsh":
        assert result.state == TaskState.FAILED and result.observed.failure_kind == FailureKind.SANDBOX_BROKEN
        assert breakers.evaluate(native_key).state == BreakerState.OPEN
    else:
        assert result.state == TaskState.SUCCEEDED and result.observed.failure_kind == FailureKind.NONE
        assert breakers.evaluate(native_key).state == BreakerState.CLOSED


def test_discover_cap_and_doctor_probe_details(local_paths, monkeypatch, capsys):
    guidance = "修复 Windows ACL 和 EDR " * 250
    records = [
        _agent("claude-code", write_probe=ModeProbeResult(mode="write", passed=True, shell_passed=True)),
        _agent("codex", write_probe=ModeProbeResult(
            mode="write", passed=True, shell_passed=True, sandbox_mode=SANDBOX_WORKTREE_UNCONFINED,
        )),
        _agent("deepseek-harness", write_probe=ModeProbeResult(
            mode="write", passed=False, llm_passed=True, shell_passed=False, remediation=guidance,
        )),
        _agent("broken", write_probe=ModeProbeResult(mode="write", passed=False, reason="auth_expired: " + guidance)),
    ]
    monkeypatch.setattr(mcp_server, "resolve_paths", lambda: local_paths)
    monkeypatch.setattr(discovery.DiscoveryEngine, "discover", lambda *args, **kwargs: records)
    raw = mcp_server.oh_bros_discover(probe=True)
    assert len(raw.encode("utf-8")) <= 4096
    assert "修复" not in raw
    assert [agent["probes"]["write"] for agent in json.loads(raw)["agents"]] == [
        "ok", "ok/unconf", "shell_broken", "broken:auth_expired",
    ]
    doctor = run_doctor(paths=local_paths)
    probe = doctor["agents"][2]["probes"]["write"]
    assert probe["llm_passed"] is True and probe["shell_passed"] is False
    assert probe["sandbox_mode"] == SANDBOX_NATIVE and probe["remediation"] == guidance
    _print_doctor_table(doctor)
    table = capsys.readouterr().out
    for label in ("write:OK", "write:OK(unconfined)", "write:NO-SHELL", "write:BROKEN", "Remediation", "network isolation"):
        assert label in table
    for record in records:
        record.family += "中文" * 300
    large = mcp_server.oh_bros_discover(probe=True)
    assert len(large.encode("utf-8")) <= 4096 and isinstance(json.loads(large), dict)

