"""Tests for cross-platform process-tree termination (Win32 Job Object / POSIX pgid) and Antigravity hooks."""

from __future__ import annotations

import os
import re
import subprocess
import sys
import time
from pathlib import Path

from oh_bros.execution.process_tree import IS_WINDOWS, spawn_managed_process
from oh_bros.hooks_cmd import handle_pre_tool, handle_session_start, handle_stop


def _pid_alive(pid: int) -> bool:
    if IS_WINDOWS:
        res = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}", "/NH"],
            capture_output=True,
            text=True,
            encoding="mbcs",
            errors="replace",
            creationflags=0x08000000,
        )
        if res.returncode != 0:
            raise RuntimeError(f"tasklist failed ({res.returncode}): {res.stderr}")
        for line in (res.stdout or "").splitlines():
            if not line.strip():
                continue
            match = re.search(r"\s+(\d+)\s+\S+\s+\d+\s+[\d,]+\s+\S+\s*$", line)
            if match is None:
                match = re.match(r"^\s*\S.*?\s+(\d+)\s+\S", line)
            if match is not None and int(match.group(1)) == pid:
                return True
        return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def test_process_tree_kills_grandchild_cleanly(tmp_path: Path) -> None:
    """Spawn a parent Python process that spawns a long-sleeping grandchild, then kill tree and verify BOTH exit."""
    grandchild_pid_file = tmp_path / "grandchild.pid"
    parent_script = tmp_path / "parent.py"
    parent_script.write_text(
        f"""
import pathlib, subprocess, sys, time
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
pathlib.Path(r"{grandchild_pid_file}").write_text(str(child.pid), encoding="utf-8")
time.sleep(120)
""",
        encoding="utf-8",
    )

    mp = spawn_managed_process(
        [sys.executable, str(parent_script)],
        cwd=tmp_path,
        stdin_bytes=b"",
    )
    try:
        deadline = time.monotonic() + 8.0
        while not grandchild_pid_file.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert grandchild_pid_file.exists(), "Grandchild PID file was not created"
        grandchild_pid = int(grandchild_pid_file.read_text(encoding="utf-8").strip())
        assert _pid_alive(mp.pid)
        assert _pid_alive(grandchild_pid)

        mp.terminate_tree()
        time.sleep(0.5)
        assert not _pid_alive(mp.pid), "Parent process survived terminate_tree"
        assert not _pid_alive(grandchild_pid), "Grandchild process survived terminate_tree!"
    finally:
        mp.terminate_tree()


def test_pre_tool_hook_allowlist_and_denylist() -> None:
    # 1. Strictly matched oh-bros exec -> allow
    r1 = handle_pre_tool({"toolCall": {"name": "run_command", "args": {"CommandLine": "oh-bros exec t-0123abcdef"}}})
    assert r1["decision"] == "allow"

    # 2. Quoted absolute executable path -> allow
    r2 = handle_pre_tool(
        {"toolCall": {"name": "run_command", "args": {"CommandLine": '"C:\\Users\\demo\\.local\\bin\\oh-bros.exe" exec t-abcdef0123'}}}
    )
    assert r2["decision"] == "allow"

    # 3. Argument smuggling attempt alongside oh-bros exec -> NOT allowed!
    r3 = handle_pre_tool(
        {"toolCall": {"name": "run_command", "args": {"CommandLine": "oh-bros exec t-0123abcdef && rm -rf /"}}}
    )
    assert r3["decision"] != "allow"

    # 4. Direct invocation of claude / codex / dsh -> hard DENY!
    for bad in ("claude -p 'hello'", "codex exec 'fix bug'", r'& "D:\DeepSeekHarness\dsh.cmd" headless "hi"'):
        res = handle_pre_tool({"toolCall": {"name": "run_command", "args": {"CommandLine": bad}}})
        assert res["decision"] == "deny", f"Expected deny for: {bad}"

    # 5. Ordinary commands -> ask (normal Antigravity policy)
    r5 = handle_pre_tool({"toolCall": {"name": "run_command", "args": {"CommandLine": "git status"}}})
    assert r5["decision"] == "ask"


def test_session_start_and_stop_hooks(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))

    ss = handle_session_start({"lastUserInput": "/bros-orchestrate hook smoke test"})
    assert "injectSteps" in ss
    msg = ss["injectSteps"][0]["systemMessage"]["systemMessage"]
    assert "[Oh-Bros Roster]" in msg

    # No prepared tasks -> allow stop
    assert handle_stop({"continuationActive": False})["decision"] == "allow"
    # continuationActive=True -> always allow stop to avoid infinite loop
    assert handle_stop({"continuationActive": True})["decision"] == "allow"
