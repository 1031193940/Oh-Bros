"""Windows Cursor probes exercise the real adapter against a simulated vendor process."""

import io
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from oh_bros.cli import _print_doctor_table
from oh_bros.contracts import AgentRecord
from oh_bros.discovery import engine as discovery
from oh_bros.execution import sandbox_policy
from oh_bros.paths import ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.setup_cmd import run_doctor
from oh_bros.storage.sqlite_ledger import Ledger


@pytest.mark.parametrize("opt_in", [False, True])
def test_windows_cursor_doctor_probes(opt_in, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(sandbox_policy, "sys", SimpleNamespace(platform="win32"))
    paths = resolve_paths()
    ensure_dirs(paths)
    project = tmp_path / "project"
    project.mkdir()
    if opt_in:
        save_yaml_file(paths.config_dir / "machine.yaml", {"sandbox": {"per_agent": {"cursor-agent": "worktree_unconfined"}}})
    record = AgentRecord(
        agent_id="cursor-agent", adapter="cursor-agent", display_name="Cursor Agent", vendor="cursor",
        family="cursor", selected_binary="cursor-agent.exe", default_model="grok-4.7",
    )
    engine = discovery.DiscoveryEngine(Ledger(paths.db_path), paths=paths)
    tools_used = []

    def spawn(argv, *, cwd, env, **kwargs):
        nonce = (cwd / ".oh_bros_probe_nonce.txt").read_text(encoding="utf-8")
        assert argv[argv.index("--sandbox") + 1] == "disabled"
        if "--force" in argv:
            assert opt_in, "write probe spawned without machine.yaml opt-in"
            tool = "shell"
        else:
            assert argv[argv.index("--mode") + 1] == "ask"
            config = Path(env["CURSOR_CONFIG_DIR"]) / "cli-config.json"
            assert json.loads(config.read_text(encoding="utf-8"))["permissions"] == {
                "allow": [], "deny": ["Mcp(*)", "Shell(*)"],
            }
            tool = "read"
        tools_used.append(tool)
        event = {
            "type": "tool_call", "subtype": "completed", "call_id": "probe",
            "tool_call": {f"{tool}ToolCall": {"result": {"success": {"content": nonce}}}},
        }
        return Mock(
            poll=Mock(return_value=0),
            popen=SimpleNamespace(returncode=0, stdout=io.BytesIO(json.dumps(event).encode()), stderr=io.BytesIO()),
        )

    monkeypatch.setattr(discovery, "spawn_managed_process", spawn)
    engine._run_l3_probes(record, cwd=project)
    assert tools_used == (["read", "shell"] if opt_in else ["read"])
    assert record.mode_probes["read_only"].passed
    write = record.mode_probes["write"]
    assert write.passed is opt_in
    if opt_in:
        assert write.shell_passed and write.sandbox_mode == "worktree_unconfined"
        return
    assert write.sandbox_mode == "native" and write.shell_passed is None and write.llm_passed is None
    assert "cursor-agent has no OS sandbox on Windows" in write.reason
    assert "requires machine.yaml opt-in" in write.reason
    assert "sandbox: { per_agent: { cursor-agent: worktree_unconfined } }" in write.remediation
    assert str(paths.config_dir / "machine.yaml") in write.remediation
    monkeypatch.setattr(discovery.DiscoveryEngine, "discover", lambda *args, **kwargs: [record])
    _print_doctor_table(run_doctor(paths=paths, probe=True))
    table = capsys.readouterr().out
    read_status = "read_only:OK(no_os_sandbox)" if sys.platform == "win32" else "read_only:OK"
    assert f"{read_status}, write:requires machine.yaml opt-in" in table
    assert write.remediation in table
    assert all(word not in table for word in ("Defender", "WRITE_DAC", "DLL", "crash:"))
