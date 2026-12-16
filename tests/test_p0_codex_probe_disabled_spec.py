"""P0-1 contract defaults, Codex WindowsApps PowerShell, and discovery probe skip/recovery."""

from __future__ import annotations

import io
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from oh_bros.adapters.codex import CodexAdapter, _stabilize_windows_powershell_path
from oh_bros.cli import _print_doctor_table
from oh_bros.contracts import (
    AgentRecord,
    AuthState,
    BinaryCandidate,
    BreakerState,
    CircuitBreakerRecord,
    CredentialStatus,
    FailureKind,
    HealthLevel,
    ModeProbeResult,
    ModelOption,
    ModelTier,
    ToolBudgetObservation,
)
from oh_bros.discovery import engine as discovery
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.routing.circuit_breaker import mode_breaker_key
from oh_bros.setup_cmd import run_doctor
from oh_bros.storage.sqlite_ledger import Ledger

_SPAWN_FAILURE = "CreateProcessAsUserW failed: 5"
_NONCE = "OH_BROS_NONCE_0123456789"


def test_additive_contract_defaults() -> None:
    probe = ModeProbeResult(mode="write", passed=True)
    budget = ToolBudgetObservation()
    assert probe.recovered_shell_failures == 0
    assert budget.wrapup_failure_reason is None
    assert ModeProbeResult.model_validate({"mode": "read_only", "passed": False}).recovered_shell_failures == 0
    assert ToolBudgetObservation.model_validate({}).wrapup_failure_reason is None


def _touch(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"")
    return path


def test_explicit_windowsapps_codex_powershell_path_is_replaced(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    windowsapps = tmp_path / "Users" / "sandbox" / "AppData" / "Local" / "Microsoft" / "WindowsApps"
    alias = _touch(windowsapps / "pwsh.exe")
    later = _touch(tmp_path / "tools" / "PowerShell" / "7" / "pwsh.exe")
    monkeypatch.delenv("ProgramFiles", raising=False)
    monkeypatch.delenv("ProgramW6432", raising=False)
    env = {
        "PATH": f"{windowsapps};{later.parent}",
        "CODEX_POWERSHELL_PATH": str(alias),
    }
    notes: list[str] = []
    _stabilize_windows_powershell_path(env, notes)
    assert env["CODEX_POWERSHELL_PATH"] == str(later)
    assert any("CODEX_POWERSHELL_PATH" in note and "WindowsApps" in note for note in notes)


def test_explicit_windowsapps_codex_powershell_path_is_removed_when_unreplaced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    windowsapps = tmp_path / "Users" / "sandbox" / "AppData" / "Local" / "Microsoft" / "WindowsApps"
    alias = _touch(windowsapps / "pwsh.exe")
    for name in ("ProgramFiles", "ProgramW6432", "SystemRoot", "WINDIR"):
        monkeypatch.delenv(name, raising=False)
    env = {"PATH": str(windowsapps), "codex_powershell_path": str(alias)}
    notes: list[str] = []
    _stabilize_windows_powershell_path(env, notes)
    assert not any(key.upper() == "CODEX_POWERSHELL_PATH" for key in env)


def test_explicit_non_windowsapps_codex_powershell_path_is_preserved(tmp_path: Path) -> None:
    custom = _touch(tmp_path / "custom" / "pwsh.exe")
    windowsapps = tmp_path / "Users" / "sandbox" / "AppData" / "Local" / "Microsoft" / "WindowsApps"
    _touch(windowsapps / "pwsh.exe")
    env = {"PATH": str(windowsapps), "CODEX_POWERSHELL_PATH": str(custom)}
    notes: list[str] = []
    _stabilize_windows_powershell_path(env, notes)
    assert env["CODEX_POWERSHELL_PATH"] == str(custom)
    assert notes == []


class _ProbeWorker:
    def __init__(self, events: list[dict], *, stderr: str = "") -> None:
        self.popen = SimpleNamespace(
            stdout=io.BytesIO("".join(json.dumps(event) + "\n" for event in events).encode("utf-8")),
            stderr=io.BytesIO(stderr.encode("utf-8")),
            returncode=0,
        )

    def poll(self) -> int:
        return self.popen.returncode

    def terminate_tree(self) -> None:
        self.popen.returncode = 137

    def close(self) -> None:
        pass


def _shell_item(call_id: str, output: str, exit_code: int) -> dict:
    return {
        "type": "item.completed",
        "item": {"type": "command_execution", "id": call_id, "aggregated_output": output, "exit_code": exit_code},
    }


def test_exec_probe_counts_recovered_sandbox_shell_failures(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        discovery, "spawn_managed_process",
        lambda *args, **kwargs: _ProbeWorker(
            [_shell_item("item_1", _SPAWN_FAILURE, 1), _shell_item("item_2", _NONCE, 0)],
            stderr=f"ERROR {_SPAWN_FAILURE}\n",
        ),
    )
    result = discovery.DiscoveryEngine(Ledger(tmp_path / "ledger.db"))._exec_probe(
        argv=["codex", "exec"], cwd=tmp_path, stdin_bytes=b"", timeout_s=5.0, env={},
        adapter=CodexAdapter(), mode="write", sandbox_mode=SANDBOX_NATIVE, nonce=_NONCE,
        shell_probe=True, read_probe=False,
    )
    assert result.passed is True
    assert result.recovered_shell_failures == 1


@pytest.fixture
def local_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> OhBrosPaths:
    for variable, directory in {
        "OH_BROS_DATA_DIR": "data",
        "OH_BROS_CONFIG_DIR": "config",
        "OH_BROS_CACHE_DIR": "cache",
        "OH_BROS_WORKTREE_ROOT": "worktrees",
    }.items():
        monkeypatch.setenv(variable, str(tmp_path / directory))
    paths = resolve_paths()
    ensure_dirs(paths)
    return paths


def _stub_discovery(monkeypatch: pytest.MonkeyPatch, binary: BinaryCandidate) -> None:
    def candidates(*_args: object, **_kwargs: object) -> list[BinaryCandidate]:
        return [binary.model_copy()]

    monkeypatch.setattr(discovery, "_quick_windows_codex_candidates", candidates)
    for locator in (
        "locate_codex", "locate_claude_code", "locate_deepseek_harness",
        "locate_kimi_code", "locate_cursor_agent", "locate_antigravity", "locate_omp",
    ):
        monkeypatch.setattr(discovery, locator, candidates)


def test_disabled_agents_skip_probe_and_version_unless_named(
    local_paths: OhBrosPaths, monkeypatch: pytest.MonkeyPatch,
) -> None:
    binary = BinaryCandidate(path=sys.executable, source="path")
    _stub_discovery(monkeypatch, binary)
    save_yaml_file(local_paths.config_dir / "preferences.yaml", {"disabled_agents": ["codex", "kimi-code"]})
    version_calls: list[str] = []
    probe_calls: list[str] = []

    def track_version(agent_id: str, cand: BinaryCandidate, *args: object, **kwargs: object) -> str:
        version_calls.append(agent_id)
        return "1.2.3"

    monkeypatch.setattr(discovery, "_run_quick_version", track_version)
    engine = discovery.DiscoveryEngine(Ledger(local_paths.db_path), paths=local_paths)
    monkeypatch.setattr(engine, "_run_l3_probes", lambda rec, *, cwd: probe_calls.append(rec.agent_id))

    engine.discover(mode="probe")
    assert "codex" not in probe_calls and "kimi-code" not in probe_calls
    assert "claude-code" in probe_calls
    assert "codex" not in version_calls and "kimi-code" not in version_calls
    assert "claude-code" in version_calls

    probe_calls.clear()
    version_calls.clear()
    engine.discover(mode="probe", probe_agents=["codex"])
    assert probe_calls == ["codex"]
    assert version_calls == ["codex"]


def test_refresh_channel_states_evaluates_mode_breaker_freshness(local_paths: OhBrosPaths) -> None:
    ledger = Ledger(local_paths.db_path)
    engine = discovery.DiscoveryEngine(ledger, paths=local_paths)
    past = (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat()
    keys = [
        mode_breaker_key("codex", "1.2.3", mode, sandbox_mode=sandbox)
        for mode in ("read_only", "write")
        for sandbox in (SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED)
    ]
    for key in keys:
        ledger.save_breaker(CircuitBreakerRecord(
            key=key, state=BreakerState.OPEN, failure_kind=FailureKind.SANDBOX_BROKEN,
            reason="sandbox failed", cooldown_until=past,
        ))
    rec = AgentRecord(
        agent_id="codex", adapter="codex", display_name="Codex", vendor="openai", family="openai",
        selected_binary=sys.executable, version="1.2.3", health=HealthLevel.L2,
        auth_state=AuthState.VERIFIED, default_model="default",
        model_options=[ModelOption(slug="default", family="openai", credential=CredentialStatus.VERIFIED)],
    )
    engine._refresh_channel_states(rec)
    for key in keys:
        breaker = ledger.get_breaker(key)
        assert breaker is not None
        assert breaker.state == BreakerState.HALF_OPEN


def test_l3_probe_notes_recovered_shell_failures(local_paths: OhBrosPaths, monkeypatch: pytest.MonkeyPatch) -> None:
    record = AgentRecord(
        agent_id="codex", adapter="codex", display_name="Codex", vendor="openai", family="openai",
        selected_binary=sys.executable, version="1.2.3", capabilities=["code_read", "code_write"],
        auth_state=AuthState.VERIFIED, health=HealthLevel.L2, default_model="default",
        model_options=[ModelOption(
            slug="default", family="openai", tier=ModelTier.FLAGSHIP, efforts=["high"],
            credential=CredentialStatus.VERIFIED,
        )],
    )
    engine = discovery.DiscoveryEngine(Ledger(local_paths.db_path), paths=local_paths)
    project = local_paths.cache_dir / "project"
    project.mkdir()

    def spawn(argv, *, cwd, stdin_bytes, **kwargs):
        nonce = (cwd / ".oh_bros_probe_nonce.txt").read_text(encoding="utf-8")
        return _ProbeWorker([
            _shell_item("fail", _SPAWN_FAILURE, 1),
            _shell_item("ok", nonce, 0),
            {"type": "item.completed", "item": {"type": "agent_message", "text": nonce}},
        ])

    monkeypatch.setattr(discovery, "spawn_managed_process", spawn)
    engine._run_l3_probes(record, cwd=project)
    assert record.mode_probes["write"].recovered_shell_failures == 1
    assert any("recovered 1 shell err" in note for note in record.notes)


def test_doctor_and_cli_report_recovered_shell_failures(
    local_paths: OhBrosPaths, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    binary = BinaryCandidate(path=sys.executable, source="path", version="1.2.3")
    _stub_discovery(monkeypatch, binary)
    monkeypatch.setattr(discovery, "_run_quick_version", lambda *args, **kwargs: "1.2.3")

    def fake_probe(self: discovery.DiscoveryEngine, rec: AgentRecord, *, cwd: Path) -> None:
        rec.mode_probes = {
            "read_only": ModeProbeResult(mode="read_only", passed=True, recovered_shell_failures=2),
            "write": ModeProbeResult(mode="write", passed=True, recovered_shell_failures=0),
        }
        rec.health = HealthLevel.L3

    monkeypatch.setattr(discovery.DiscoveryEngine, "_run_l3_probes", fake_probe)
    report = run_doctor(probe=True, paths=local_paths)
    codex = next(item for item in report["agents"] if item["agent_id"] == "codex")
    assert codex["probes"]["read_only"]["recovered_shell_failures"] == 2
    assert codex["probes"]["write"]["recovered_shell_failures"] == 0
    _print_doctor_table(report)
    printed = capsys.readouterr().out
    assert "read_only:OK (recovered 2 shell err)" in printed
    assert "write:OK (recovered" not in printed


@pytest.mark.parametrize("kind", [FailureKind.QUOTA_EXHAUSTED, FailureKind.AUTH_EXPIRED])
def test_dsh_failure_stops_only_aliases_on_the_same_channel(local_paths, monkeypatch, kind):
    _stub_discovery(monkeypatch, BinaryCandidate(path=sys.executable, source="path", version="1.2.3"))
    monkeypatch.setattr(discovery, "_run_quick_version", lambda *a, **kw: "1.2.3")
    bindings = {"dsh-a": "shared", "dsh-b": "shared", "dsh-c": "independent"}
    save_yaml_file(local_paths.config_dir / "custom_agents.yaml", {"agents": {
        name: {"adapter": "deepseek-harness", "provider": "deepseek-official", "models": ["deepseek-flash"],
               "env": {"DEEPSEEK_BASE_URL": f"https://{endpoint}.invalid"}} for name, endpoint in bindings.items()
    }})
    engine = discovery.DiscoveryEngine(Ledger(local_paths.db_path), paths=local_paths)
    calls = []

    def probe(adapter, rec, mode, *args):
        calls.append((rec.provider_channel, mode.value))
        if bindings[rec.agent_id] == "shared":
            return ModeProbeResult(mode=mode.value, passed=False, provider_failure=kind, reason=f"{kind.value}: rejected")
        return ModeProbeResult(mode=mode.value, passed=True, shell_passed=True)

    monkeypatch.setattr(engine, "_probe_mode", probe)
    records = {r.agent_id: r for r in engine.discover(mode="probe", probe_agents=list(bindings))}
    a, b, c = (records[name] for name in bindings)
    assert a.provider_channel == b.provider_channel != c.provider_channel
    assert [mode for channel, mode in calls if channel == a.provider_channel] == ["read_only"]
    assert [mode for channel, mode in calls if channel == c.provider_channel] == ["read_only", "write"]
    breaker = engine.ledger.get_breaker(discovery.channel_breaker_key(a.provider_channel))
    assert breaker and breaker.state == BreakerState.OPEN and breaker.failure_kind == kind
    assert breaker.retry_count == 1 and a.breaker == b.breaker == breaker
    assert c.health == HealthLevel.L3
