"""Wave 1 S1 regressions for generated hooks, installation and worktree cleanup."""

from __future__ import annotations

import json
import os
import re
import runpy
import shlex
import shutil
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest

from oh_bros import __version__, hooks_cmd as hooks, setup_cmd as setup

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def paths(monkeypatch):
    monkeypatch.delenv("OH_BROS_SUBAGENT", raising=False)
    monkeypatch.setattr(setup.DiscoveryEngine, "discover", lambda *a, **kw: [])
    return setup.resolve_paths()


def test_generated_matcher_and_release_guard(tmp_path):
    verifier = runpy.run_path(str(ROOT / "scripts/verify_release_bundle.py"))
    venv = tmp_path / "active"
    python = verifier["_venv_python"](venv)
    python.parent.mkdir(parents=True)
    python.touch()
    mcp = python.with_name("oh-bros-mcp" + python.suffix)
    mcp.touch()
    plugin = tmp_path / ".agents/plugins/oh-bros"
    setup._copy_plugin_assets(plugin, mcp_cmd=str(mcp), mcp_args=[], cli_path=str(python),
                              py_exe=str(python), anchor_root=tmp_path)
    cfg = plugin / "hooks.json"
    data = json.loads(cfg.read_text("utf-8"))
    entry = data["oh-bros-lifecycle"]["PostToolUse"][0]
    assert entry["matcher"] == (
        "write_file|edit_file|write_to_file|replace_file_content|multi_replace_file_content|"
        "read_file|Read|view_file|view_file_outline|view_code_item|oh_bros_prepare|oh_bros_prepare_dag|oh_bros_native_ack"
    )
    validate = verifier["_assert_project_plugin"]
    validate(tmp_path, venv)
    entry["matcher"] = entry["matcher"].replace("|Read|", "|")
    cfg.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(verifier["VerifyError"], match="PostToolUse"):
        validate(tmp_path, venv)


@pytest.mark.parametrize("name", ["how", "why", "arena", "forge", "interrogate", "crucible"])
def test_native_skills_use_ack_replacements(name):
    rel = Path("skills", f"bros-{name}", "SKILL.md")
    source = (ROOT / "plugins/oh-bros" / rel).read_bytes()
    assert source == (ROOT / "src/oh_bros/assets/plugin" / rel).read_bytes()
    text = source.decode()
    assert "(v0.5)" not in text
    sections = [s for s in text.split("## ") if "oh_bros_native_ack" in s]
    assert len(sections) == (2 if name == "arena" else 1)
    for section in sections:
        before, after = section.split("oh_bros_native_ack", 1)
        assert all(key in before for key in ("lease_token", "expected_attempt", "expected_revision"))
        assert "replacement credentials" in after and "oh_bros_report_submit" in after


@pytest.mark.parametrize("bad", [
    "/project/.venv/bin/python", r"C:\work\VENV\Scripts\python.exe", "/home/me/.conda/envs/foo/python",
    r"C:\Users\me\Conda\envs\foo\python.exe", r"C:\local\Microsoft\WindowsApps\python.exe",
])
def test_shim_skips_ephemeral_path_and_preserves_only_runtime(bad, monkeypatch, tmp_path):
    runtime = str(tmp_path / "tools/oh-bros/Scripts/python.exe")
    stable = str(tmp_path / "system python")
    monkeypatch.setattr(sys, "_base_executable", None, raising=False)
    monkeypatch.setattr(shutil, "which", {"python3": bad, "python": stable}.get)
    assert setup._shim_python(runtime) == stable
    monkeypatch.setattr(shutil, "which", lambda name: bad)
    assert setup._shim_python(runtime) == runtime
    Path(stable).touch()
    monkeypatch.setattr(sys, "_base_executable", stable)
    assert setup._shim_python(runtime) == stable


def test_doctor_version_and_command_paths(paths, tmp_path, monkeypatch):
    runtime = tmp_path / "tool python.exe"
    runtime.touch()
    launcher = tmp_path / "stable python.exe"
    launcher.touch()
    mcp = tmp_path / "oh-bros-mcp.exe"
    mcp.touch()
    monkeypatch.setattr(sys, "_base_executable", str(launcher), raising=False)
    monkeypatch.setattr(setup, "_resolve_installed_executables", lambda: (str(mcp), [], "", str(runtime)))
    result = setup.run_setup(paths=paths)
    plugin = Path(result["plugin_dir"])
    health = result["doctor"]["install_health"]
    assert health["ok"] and health["plugin_version"] == __version__ and not health["warnings"]
    config = json.loads((plugin / "hooks.json").read_text("utf-8"))
    command = config["oh-bros-lifecycle"]["PostToolUse"][0]["hooks"][0]["command"]
    args = [arg.strip('"') for arg in shlex.split(command, posix=os.name != "nt")]
    assert args[0] == str(launcher) and args[2] == str(runtime)
    (plugin / "plugin.json").write_text('{"version":"0.1.0"}', encoding="utf-8")
    mcp.unlink()
    runtime.unlink()
    launcher.unlink()
    doctor = setup.run_doctor(paths=paths)
    assert {"agents", "git", "uv", "policy_warnings", "routing_policy"} <= doctor.keys()
    assert not doctor["install_health"]["ok"]
    warnings = "\n".join(doctor["install_health"]["warnings"])
    for part in ("plugin.json", "0.1.0", __version__, "mcp_config.json", mcp.name, "hooks.json",
                 runtime.name, launcher.name):
        assert part in warnings


def test_doctor_malformed_and_missing_configs(paths):
    plugin = paths.global_plugin_dir
    plugin.mkdir(parents=True)
    (plugin / "hooks.json").write_text('{"oh-bros-lifecycle":{"Stop":[null]}}', encoding="utf-8")
    (plugin / "plugin.json").write_text("{", encoding="utf-8")
    health = setup.run_doctor(paths=paths)["install_health"]
    assert not health["ok"]
    assert {w.split(":")[0] for w in health["warnings"]} == {"plugin.json", "mcp_config.json", "hooks.json"}


@pytest.mark.parametrize("cli", ["codex", "claude", "kimi", "dsh", "omp", "cursor-agent", "agy"])
def test_subagent_follows_only_open_parent_or_task_marker(paths, cli):
    minimal = {"toolCall": {"name": "run_command", "args": {"CommandLine": f"{cli} --version"}}}
    assert hooks.handle_pre_tool(minimal)["decision"] == "deny"
    assert hooks.handle_pre_tool(dict(minimal, conversationId=" ", prompt=" "))["decision"] == "deny"
    for context in ({"isSubagent": True}, {"parentConversationId": "parent"},
                    {"conversationId": "child"}, {"prompt": "ordinary question"}):
        assert hooks.handle_pre_tool({**minimal, **context}) == {"decision": "ask"}
    child = dict(minimal, conversationId="child", isSubagent=True, parentConversationId="parent",
                 lastUserInput="ordinary worker")
    assert hooks.handle_pre_tool(child) == {"decision": "ask"}
    hooks.handle_pre_invocation(child)
    later = dict(minimal, conversationId="child")
    assert hooks.handle_pre_tool(later) == {"decision": "ask"}
    assert hooks.handle_pre_tool(dict(child, prompt="[oh-bros task=t-0123456789]"))["decision"] == "deny"
    parent = {"conversationId": "parent", "lastUserInput": "/bros-review"}
    hooks.handle_pre_invocation(parent)
    assert hooks.handle_pre_tool(later)["decision"] == "deny"
    assert hooks.handle_pre_tool(child)["decision"] == "deny"
    assert hooks.handle_pre_tool(dict(minimal, parentConversationId="parent"))["decision"] == "deny"
    assert hooks.handle_stop(parent)["decision"] == "allow"
    assert hooks.handle_pre_tool(later) == {"decision": "ask"}
    assert hooks.handle_pre_tool(child) == {"decision": "ask"}


@pytest.mark.parametrize("key", ["effort", "reasoningEffort", "reasoning_effort", "modelEffort"])
@pytest.mark.parametrize("container", [None, "model", "settings"])
def test_host_model_effort(paths, key, container):
    path = paths.data_dir / "host_model.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    original = {"modelName": "host-a", "verified": False}
    path.write_text(json.dumps(original), encoding="utf-8")
    for value in ("low", "medium", " HIGH ", "xhigh", "max"):
        data = {key: value}
        hooks.handle_pre_invocation({"modelName": "host-a", **({container: data} if container else data)})
        assert json.loads(path.read_text("utf-8")) == {**original, "effort": value.strip().lower()}
    for bad in (None, "", "auto", True, 1, ["high"]):
        hooks.handle_pre_invocation({"modelName": "host-a", key: bad})
        assert json.loads(path.read_text("utf-8")) == {**original, "effort": "max"}
    hooks.handle_pre_invocation({"modelName": "host-b", "effort": "unsupported"})
    assert json.loads(path.read_text("utf-8")) == {"modelName": "host-b"}


@pytest.mark.parametrize("state,verdict,family,observed,brief,expected", [
    ("findings_logged", "pass", "external", {"review_target": "workspace_diff"}, "{}", True),
    ("findings_logged", "fail", "external", {"review_target": "workspace_diff"}, "{}", False),
    ("findings_logged", "pass", "host", {"review_target": "workspace_diff"}, "{}", False),
    ("cancelled", "pass", "external", {"review_target": "workspace_diff"}, "{}", False),
    # A passing design interrogation has no code target. A missing or unreadable brief cannot prove one.
    ("findings_logged", "pass", "external", {}, "{}", False),
    ("succeeded", "pass", "external", {"review_target": None}, '{"review_target": null}', False),
    ("accepted", "pass", "external", {}, "broken JSON", False),
    ("succeeded", "pass", "external", {}, "[]", False),
    # Legacy reports may omit the target. Only fall back when an observed target is absent or null.
    ("succeeded", "pass", "external", {}, '{"review_target": "integration"}', True),
    ("accepted", "pass", "external", {"review_target": None}, '{"review_target": "workspace_diff"}', True),
    ("succeeded", "pass", "external", {"review_target": "t-123"}, '{"review_target": "integration"}', False),
    ("accepted", "pass", "external", {"review_target": ""}, '{"review_target": "integration"}', False),
    ("succeeded", "pass", "external", {"review_target": True}, '{"review_target": "integration"}', False),
])
def test_stop_review_still_checks_freshness_family_and_verdict(
    paths, tmp_path, monkeypatch, state, verdict, family, observed, brief, expected
):
    db = paths.db_path
    db.parent.mkdir(parents=True, exist_ok=True)
    root = hooks._normalize_root(str(tmp_path))
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("CREATE TABLE runs(run_id, project_root)")
        conn.execute("INSERT INTO runs VALUES (1, ?)", (root,))
        conn.execute("CREATE TABLE tasks(run_id, role, state, family, agent_id, created_at, result_json, brief_json)")
        conn.execute("INSERT INTO tasks VALUES(1, 'verify_review', ?, ?, 'cli', '2026-01-02T00:00:00Z', ?, ?)",
                     (state, family, json.dumps({"observed": {**observed, "review_verdict": verdict}}), brief))
    assert hooks._has_fresh_passing_external_review(db, root, "2026-01-01T00:00:00Z", "host") is expected
    assert not hooks._has_fresh_passing_external_review(db, root, "2026-01-03T00:00:00Z", "host")
    monkeypatch.setattr(hooks, "resolve_host_native_family", lambda _: ("host", None))
    payload = {"conversationId": "review"}
    session = hooks._default_session()
    session.update(explicit_oh_bros=True, workspace_root=root, core_files=["a.py", "b.py"],
                   last_edit_at="2026-01-01T00:00:00Z")
    path = hooks._session_path(payload, paths.data_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    hooks._write_session(path, session)
    assert hooks.handle_stop(payload)["decision"] == ("allow" if expected else "continue")


@pytest.mark.parametrize("state,integrated,leased,protect", [
    ("cancelled", 0, False, False), ("superseded", 0, False, False), ("findings_logged", 0, False, False),
    ("cancelled", 0, True, True), ("running", 0, False, True), ("succeeded", 0, False, True),
    ("accepted", 0, False, True), ("accepted", 1, False, False), ("failed", 0, False, True),
])
def test_clean_protection(paths, state, integrated, leased, protect):
    db = paths.db_path
    db.parent.mkdir(parents=True, exist_ok=True)
    worktree = paths.default_worktree_root / "oh-bros--t-1234567890"
    worktree.mkdir(parents=True)
    baseline = worktree.with_suffix(".baseline")
    baseline.mkdir()
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("CREATE TABLE tasks(task_id, state, worktree_path, access, integrated)")
        conn.execute("INSERT INTO tasks VALUES('t-1234567890', ?, ?, 'write', ?)", (state, str(worktree), integrated))
        if leased:
            conn.execute("CREATE TABLE leases(task_id, pid, expires_at)")
            conn.execute("INSERT INTO leases VALUES('t-1234567890', 0, '2999-01-01T00:00:00Z')")
    _, managed, protected, _ = setup._collect_db_clean_state(db)
    assert setup._norm_clean_path(worktree, resolve=False) in managed
    for path in (worktree, baseline):
        assert (setup._norm_clean_path(path, resolve=False) in protected) is protect
    assert setup.clean_safe_worktrees(paths)["ok"]
    assert worktree.exists() is protect
    assert baseline.exists() is protect


def _batch(name):
    return (ROOT / "scripts" / name).read_text(encoding="utf-8")


def test_windows_stops_before_uv_and_checks_recovery():
    upgrade = _batch("upgrade.bat")
    uninstall = _batch("uninstall.bat")
    for script, operation in [(upgrade, "uv.exe tool install --force"), (uninstall, "uv.exe tool uninstall oh-bros")]:
        assert "taskkill" not in script.lower()
        before = script[script.index('set "PS_SECTION=stop_tool"'):script.index(operation)]
        assert "%PS_RUNNER%" in before and "if errorlevel 1" in before and "goto :fail" in before
    recovery = upgrade.split("uv.exe tool install --force")[1].split("echo [5/5]")[0]
    probe = recovery.index("oh-bros.exe --version")
    assert probe < recovery.index("if errorlevel 1", probe) < recovery.index("install.bat")
    assert recovery.index("install.bat") < recovery.index(") else (") < recovery.index("oh-bros.exe setup")


@pytest.mark.skipif(os.name != "nt", reason="embedded Windows PowerShell")
@pytest.mark.parametrize("name", ["upgrade.bat", "uninstall.bat"])
def test_windows_lock_filter_with_simulated_processes(name):
    body = re.split(r"(?m)^:ps_\w+$", _batch(name).split(":ps_stop_tool\n", 1)[1])[0]
    # Shadow all external calls. Simulate a respawn, inaccessible paths, and
    # same-name launchers in both sibling tools and unrelated installations.
    probe = r"""
$ErrorActionPreference = 'Stop'
function uv.exe { $global:LASTEXITCODE = 0; 'C:\Tool Dir' }
$script:scans = 0
$script:killed = @()
function Get-CimInstance {
    $script:scans++
    $i = 0
    foreach ($path in @('oh-bros\Scripts\oh-bros.exe','oh-bros\Scripts\oh-bros-mcp.exe',
                        'OH-BROS\Scripts\python.exe','oh-bros\Scripts\pythonw.exe',
                        'oh-bros-old\Scripts\python.exe','other\oh-bros.exe')) {
        $i++
        if ($i -le 4 -and $script:scans -gt 1 -and !($i -eq 2 -and $script:scans -eq 2)) { continue }
        [pscustomobject]@{ProcessId=$i; ExecutablePath="C:\Tool Dir\$path"}
    }
    [pscustomobject]@{ProcessId=7; ExecutablePath=$null}
    [pscustomobject]@{ProcessId=8; ExecutablePath='D:\other\oh-bros\oh-bros.exe'}
}
function Stop-Process { param($Id, [switch]$Force) $script:killed += $Id }
function Start-Sleep { param($Milliseconds) }
function Stop-Tool {
""" + body + r"""
}
Stop-Tool
if (($script:killed -join ',') -ne '1,2,3,4,2' -or $script:scans -ne 3) { throw 'wrong process set' }
function Get-CimInstance { [pscustomobject]@{ProcessId=9; ExecutablePath='C:\Tool Dir\oh-bros\python.exe'} }
try { Stop-Tool; throw 'continued with a locked tool' }
catch { if ($_.Exception.Message -notlike '*still in use*') { throw } }
Write-Output 'ok'
"""
    result = subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", probe],
                            capture_output=True, text=True, timeout=20)
    assert result.returncode == 0 and result.stdout.strip() == "ok", result.stderr
