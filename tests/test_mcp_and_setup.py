"""End-to-end tests for 5-tool MCP server (<=4 KiB cap + recursion guard), workspace isolation,
and full `setup` -> `uninstall --purge` zero-residue lifecycle.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from oh_bros import mcp_server
from oh_bros.paths import OhBrosPaths
from oh_bros.runner import execute_task
from oh_bros.setup_cmd import run_setup, run_uninstall
from oh_bros.storage.artifacts import MCP_MAX_BYTES, cap_mcp_json
from oh_bros.workspace.isolation import (
    cleanup_workspace,
    observe_workspace_changes,
    prepare_isolated_workspace,
)


def test_mcp_4kib_cap_and_recursion_guard(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))

    # Payload exceeding 4 KiB is deterministically capped
    huge = {"ok": True, "tasks": [{"id": f"t-{i}", "text": "中" * 200} for i in range(40)]}
    capped = cap_mcp_json(huge)
    assert len(capped.encode("utf-8")) <= MCP_MAX_BYTES
    parsed = json.loads(capped)
    assert parsed.get("_truncated") is True

    # Discover returns <= 4 KiB JSON containing native agents
    disc_raw = mcp_server.oh_bros_discover()
    assert len(disc_raw.encode("utf-8")) <= MCP_MAX_BYTES
    disc = json.loads(disc_raw)
    assert disc["ok"] is True
    ids = {a["id"] for a in disc["agents"]}
    assert {"native:research", "native:browser", "native:self"}.issubset(ids)

    # Anti-recursion guard blocks oh_bros_prepare when OH_BROS_DEPTH=1
    monkeypatch.setenv("OH_BROS_DEPTH", "1")
    blocked = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="r1",
            request_id="q1",
            project_root=str(tmp_path),
            goal="Should be blocked",
        )
    )
    assert blocked["ok"] is False
    assert "Recursion blocked" in blocked["error"]


def test_custom_cli_runner_utf8_and_non_git_snapshot(tmp_path: Path, monkeypatch) -> None:
    """Exercise full MCP prepare -> oh-bros exec -> observed diff -> artifact pagination -> decide loop
    using a deterministic custom CLI agent handling Chinese UTF-8 stdin.
    """
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(tmp_path / "wt"))
    monkeypatch.delenv("OH_BROS_DEPTH", raising=False)

    # Create a tiny project directory (non-git, with a space & Chinese filename!)
    proj = tmp_path / "my project"
    proj.mkdir()
    (proj / "hello.txt").write_text("初始内容\n", encoding="utf-8")

    # Create a mock CLI executable script that echoes Chinese UTF-8 prompt + writes a file
    mock_agent = tmp_path / "mock_agent.py"
    mock_agent.write_text(
        """
import pathlib, sys
prompt = sys.stdin.buffer.read().decode("utf-8")
pathlib.Path("created_by_agent.txt").write_text("你好 Oh-Bros\\n", encoding="utf-8")
assert "测试中文输入" in prompt
print("## Status\\ndone\\n\\n## Summary\\n已成功处理中文任务并创建文件。\\n\\n## Findings\\n- [low][note] hello.txt:1 — 示例发现\\n\\n## Open Questions\\n- none")
""",
        encoding="utf-8",
    )

    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    (cfg_dir / "custom_agents.yaml").write_text(
        f"""
agents:
  mock-bro:
    display_name: Mock Bro
    vendor: mock
    family: mock
    command: "{sys.executable.replace(chr(92), chr(92)*2)}"
    args: ["{str(mock_agent).replace(chr(92), chr(92)*2)}"]
    capabilities: [code_read, code_write]
""",
        encoding="utf-8",
    )

    prep = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-utf8",
            request_id="req-1",
            project_root=str(proj),
            goal="测试中文输入：创建新文件并回报",
            role="implement",
            risk="low",
            access="write",
            agent="mock-bro",
            write_scope=["created_by_agent.txt"],
        )
    )
    assert prep["ok"] is True
    task_id = prep["task_id"]
    assert prep["exec_command"] == f"oh-bros exec {task_id}"

    # Execute runner
    res = execute_task(task_id)
    assert res.state.value == "succeeded"
    assert len(res.digest.encode("utf-8")) <= 512
    assert "created_by_agent.txt" in res.observed.untracked_files
    assert res.observed.scope_violations == []
    assert "已成功处理中文任务" in res.claimed.summary

    # Main project untouched (isolated snapshot!)
    assert not (proj / "created_by_agent.txt").exists()

    # Check status & artifact pagination
    st = json.loads(mcp_server.oh_bros_status("run-utf8"))
    assert st["ok"] is True
    assert len(st["tasks"]) == 1
    report_ref = st["tasks"][0]["refs"]["report"]
    art = json.loads(mcp_server.oh_bros_artifact(report_ref, offset=0, limit=500))
    assert art["ok"] is True
    assert "已成功处理中文任务" in art["content"]

    # Decide accept with exact revision
    dec = json.loads(
        mcp_server.oh_bros_decide(
            run_id="run-utf8",
            task_id=task_id,
            revision=st["tasks"][0]["rev"],
            decision="accept",
        )
    )
    assert dec["ok"] is True
    assert dec["state"] == "accepted"


def test_setup_and_uninstall_purge_zero_residue(tmp_path: Path, monkeypatch) -> None:
    paths = OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugins" / "oh-bros",
    )
    setup_res = run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    plugin_dir = Path(setup_res["plugin_dir"])
    assert (plugin_dir / "plugin.json").exists()
    assert (plugin_dir / "mcp_config.json").exists()
    assert (plugin_dir / "hooks.json").exists()
    assert (plugin_dir / "rules" / "AGENTS.md").exists()
    assert (plugin_dir / "skills" / "orchestrate" / "SKILL.md").exists()
    assert (plugin_dir / "skills" / "review" / "SKILL.md").exists()

    # Also test generic-mcp snippet output
    gen_res = run_setup(host="generic-mcp", probe=False, paths=paths)
    assert "oh-bros" in gen_res["generic_mcp_config"]["mcpServers"]

    # Clean uninstall with --purge leaves zero residue!
    un_res = run_uninstall(scope="all", purge=True, paths=paths)
    assert un_res["ok"] is True
    assert not plugin_dir.exists()
    assert not paths.data_dir.exists()
    assert not paths.config_dir.exists()
    assert not paths.cache_dir.exists()
    assert not paths.default_worktree_root.exists()


def test_read_only_workspace_violation_detection(tmp_path: Path) -> None:
    proj = tmp_path / "repo"
    proj.mkdir()
    (proj / "a.py").write_text("x = 1\n", encoding="utf-8")
    paths = OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugins" / "oh-bros",
    )
    ws = prepare_isolated_workspace(
        project_root=proj,
        run_id="r-ro",
        task_id="t-0000000001",
        attempt=1,
        disposable=True,
        paths=paths,
    )
    try:
        (ws.work_dir / "sneaky.txt").write_text("oops", encoding="utf-8")
        obs = observe_workspace_changes(ws, read_only=True, write_scope=[])
        assert "sneaky.txt" in obs.scope_violations
    finally:
        cleanup_workspace(ws)
    assert not ws.work_dir.exists()
    assert not (proj / "sneaky.txt").exists()
