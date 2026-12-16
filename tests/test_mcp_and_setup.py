"""End-to-end tests for 5-tool MCP server (<=4 KiB cap + recursion guard), workspace isolation,
and full `setup` -> `uninstall --purge` zero-residue lifecycle.
"""

from __future__ import annotations

import json
import os
import stat
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from oh_bros import mcp_server
from oh_bros.contracts import TaskBrief
from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.runner import execute_task
from oh_bros.setup_cmd import (
    PLUGIN_SKILL_NAMES,
    _assert_no_reparse_on_write_path,
    _copy_plugin_assets,
    _open_prepared_plugin_root,
    _remove_legacy_skill_dir,
    _remove_verified_dir_from_root,
    _supports_posix_fd_bound_write,
    _win32_is_verified_short_alias,
    _win32_open_verified_dir,
    _win32_paths_exact_equal,
    _win32_short_path_name,
    _write_plugin_text,
    _write_plugin_text_dirfd,
    clean_safe_worktrees,
    run_clean,
    run_setup,
    run_uninstall,
)
from oh_bros.storage.artifacts import MCP_MAX_BYTES, cap_mcp_json
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.isolation import (
    cleanup_workspace,
    is_reparse_or_symlink,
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
    monkeypatch.setattr("oh_bros.setup_cmd.DiscoveryEngine.discover", lambda *args, **kwargs: [])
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
    for skill in PLUGIN_SKILL_NAMES:
        relative = Path("skills") / skill / "SKILL.md"
        source = Path(__file__).resolve().parents[1] / "plugins/oh-bros" / relative
        assert (plugin_dir / relative).read_text(encoding="utf-8") == source.read_text(encoding="utf-8")
    for legacy in ("orchestrate", "review"):
        assert not (plugin_dir / "skills" / legacy).exists()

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


def test_setup_removes_legacy_skill_dirs_but_preserves_reparse_flagged_dirs(
    tmp_path: Path, monkeypatch
) -> None:
    """In-place setup/upgrade deletes legacy `orchestrate`/`review` skill dirs and installs
    all registered `bros-*` skills, but NEVER removes a legacy dir flagged as a symlink/junction."""
    paths = OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugins" / "oh-bros",
    )
    plugin_dir = paths.global_plugin_dir
    skills_root = plugin_dir / "skills"
    for legacy in ("orchestrate", "review"):
        legacy_dir = skills_root / legacy
        legacy_dir.mkdir(parents=True)
        (legacy_dir / "SKILL.md").write_text(f"legacy {legacy}\n", encoding="utf-8")

    setup_res = run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    assert Path(setup_res["plugin_dir"]) == plugin_dir
    for skill in PLUGIN_SKILL_NAMES:
        assert (skills_root / skill / "SKILL.md").exists()
    for legacy in ("orchestrate", "review"):
        assert not (skills_root / legacy).exists()

    # Deterministic cross-platform coverage: a legacy dir flagged by is_reparse_or_symlink
    # (e.g. a Windows junction or POSIX symlink) must be left untouched by upgrades.
    flagged = skills_root / "review"
    flagged.mkdir()
    (flagged / "SKILL.md").write_text("do not delete\n", encoding="utf-8")

    def fake_is_reparse(path):
        if Path(path) == flagged:
            return True
        return is_reparse_or_symlink(path)

    monkeypatch.setattr("oh_bros.setup_cmd.is_reparse_or_symlink", fake_is_reparse)
    run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    assert (flagged / "SKILL.md").read_text(encoding="utf-8") == "do not delete\n"


def test_setup_preserves_real_symlink_or_junction_legacy_dir_and_external_target(
    tmp_path: Path,
) -> None:
    """A legacy skill dir that is a REAL OS symlink (POSIX) or NTFS junction (Windows)
    pointing OUTSIDE the plugin must survive `run_setup`, and the external target must
    keep its sentinel file byte-for-byte (no dereference, no follow-through deletion)."""
    paths = OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugins" / "oh-bros",
    )
    skills_root = paths.global_plugin_dir / "skills"
    skills_root.mkdir(parents=True)

    external = tmp_path / "external_keep"
    external.mkdir()
    sentinel = external / "sentinel.txt"
    sentinel.write_text("do not delete\n", encoding="utf-8")

    legacy_link = skills_root / "review"
    try:
        _make_dir_link(external, legacy_link)
    except OSError as exc:  # OS denies link creation (e.g. missing privilege)
        pytest.skip(f"OS denied dir link creation: {exc}")

    run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    for skill in PLUGIN_SKILL_NAMES:
        assert (skills_root / skill / "SKILL.md").exists()
    # The link itself was NOT unlinked, and the external target was NOT traversed.
    assert is_reparse_or_symlink(legacy_link)
    assert sentinel.read_text(encoding="utf-8") == "do not delete\n"


def test_setup_fail_closed_when_skills_root_flagged_or_lstat_raises(
    tmp_path: Path, monkeypatch
) -> None:
    """`_copy_plugin_assets` must fail closed on the `skills_root` guard: a reparse-flagged
    root, or `is_reparse_or_symlink` raising OSError, makes `run_setup` raise OSError
    BEFORE writing any skill file, and legacy dirs stay untouched."""
    paths = OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugins" / "oh-bros",
    )
    skills_root = paths.global_plugin_dir / "skills"
    legacy_dir = skills_root / "orchestrate"
    legacy_dir.mkdir(parents=True)
    (legacy_dir / "SKILL.md").write_text("keep me\n", encoding="utf-8")

    # Case 1: skills_root itself flagged as a reparse point -> refuse BEFORE writing skill files.
    def flagged_root(path):
        if Path(path) == skills_root:
            return True
        return is_reparse_or_symlink(path)

    monkeypatch.setattr("oh_bros.setup_cmd.is_reparse_or_symlink", flagged_root)
    with pytest.raises(OSError, match="Refusing to write plugin asset"):
        run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    assert not (skills_root / "bros-why" / "SKILL.md").exists()  # zero skill files written
    assert (legacy_dir / "SKILL.md").read_text(encoding="utf-8") == "keep me\n"

    # Case 2: is_reparse_or_symlink raises OSError -> fail closed, legacy dir survives.
    def raising(path):
        raise OSError("simulated lstat failure")

    monkeypatch.setattr("oh_bros.setup_cmd.is_reparse_or_symlink", raising)
    with pytest.raises(OSError, match="Refusing to write plugin asset"):
        run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    assert (legacy_dir / "SKILL.md").read_text(encoding="utf-8") == "keep me\n"

    # Sanity: unpatched, the same legacy dir IS removed.
    monkeypatch.undo()
    run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    assert not legacy_dir.exists()


def test_setup_refuses_to_write_through_symlink_or_junction_skills_root(tmp_path: Path) -> None:
    """A `skills/` root that is a REAL OS symlink (POSIX) or NTFS junction (Windows) pointing
    OUTSIDE the plugin must make `run_setup` raise OSError BEFORE any write through it, and
    the external target directory must stay completely empty (ZERO writes through the link)."""
    paths = OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugins" / "oh-bros",
    )
    plugin_dir = paths.global_plugin_dir
    plugin_dir.mkdir(parents=True)
    external = tmp_path / "external_skills"
    external.mkdir()
    skills_link = plugin_dir / "skills"
    try:
        _make_dir_link(external, skills_link)
    except OSError as exc:  # OS denies link creation (e.g. missing privilege)
        pytest.skip(f"OS denied dir link creation: {exc}")

    with pytest.raises(OSError, match="Refusing to write plugin asset"):
        run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    assert is_reparse_or_symlink(skills_link)  # the link itself is untouched
    assert list(external.iterdir()) == []  # ZERO writes through the link


def test_setup_raises_when_verified_legacy_skill_dir_cannot_be_removed(
    tmp_path: Path, monkeypatch
) -> None:
    """A verified non-symlink legacy skill dir that cannot be removed (locked/unremovable)
    must fail `run_setup` loudly with OSError instead of being silently swallowed."""
    paths = OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugins" / "oh-bros",
    )
    skills_root = paths.global_plugin_dir / "skills"
    legacy_dir = skills_root / "review"
    legacy_dir.mkdir(parents=True)
    (legacy_dir / "SKILL.md").write_text("locked\n", encoding="utf-8")

    # Simulate a locked dir whose handle-bound deletion silently accomplishes nothing.
    monkeypatch.setattr(
        "oh_bros.setup_cmd._remove_legacy_skill_dir",
        lambda dest_dir, legacy, *, dest_real, dest_fd=None: None,
    )
    with pytest.raises(OSError, match="Failed to remove obsolete legacy skill directory"):
        run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    assert (legacy_dir / "SKILL.md").read_text(encoding="utf-8") == "locked\n"


def test_setup_fail_closed_when_lstat_raises_permission_error_on_write_path(
    tmp_path: Path, monkeypatch
) -> None:
    """`os.lstat` PermissionError on the write path must fail loudly (never misread as "missing")."""
    paths = OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugins" / "oh-bros",
    )
    skills_root = paths.global_plugin_dir / "skills"
    skills_root.mkdir(parents=True)

    real_lstat = os.lstat

    def fake_lstat(path, *args, **kwargs):
        if Path(path) == skills_root:
            raise PermissionError("simulated lstat permission failure")
        return real_lstat(path, *args, **kwargs)

    monkeypatch.setattr(os, "lstat", fake_lstat)
    with pytest.raises(OSError, match="Refusing to write plugin asset through unverified path"):
        run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    # The unverified skills root must never be written through.
    assert not (skills_root / "bros-why" / "SKILL.md").exists()


def test_setup_fail_closed_when_lstat_raises_permission_error_after_legacy_removal(
    tmp_path: Path, monkeypatch
) -> None:
    """Post-removal `os.lstat` PermissionError must fail loudly (never misread as "removed")."""
    paths = OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugins" / "oh-bros",
    )
    skills_root = paths.global_plugin_dir / "skills"
    legacy_dir = skills_root / "review"
    legacy_dir.mkdir(parents=True)
    (legacy_dir / "SKILL.md").write_text("locked\n", encoding="utf-8")

    real_lstat = os.lstat
    removed = {"done": False}

    def spy_remove_legacy(dest_dir, legacy, *, dest_real, dest_fd=None):
        # Simulate a locked dir whose handle-bound deletion silently accomplishes nothing.
        removed["done"] = True

    monkeypatch.setattr("oh_bros.setup_cmd._remove_legacy_skill_dir", spy_remove_legacy)

    def fake_lstat(path, *args, **kwargs):
        if removed["done"] and Path(path) == legacy_dir:
            raise PermissionError("simulated post-removal lstat failure")
        return real_lstat(path, *args, **kwargs)

    monkeypatch.setattr(os, "lstat", fake_lstat)
    with pytest.raises(OSError, match="Failed to verify removal of obsolete legacy skill directory"):
        run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    assert (legacy_dir / "SKILL.md").read_text(encoding="utf-8") == "locked\n"


@pytest.mark.skipif(sys.platform != "win32", reason="fd-bound final-path verification is win32-only")
def test_write_plugin_text_refuses_when_final_path_escapes_dest_dir(tmp_path: Path, monkeypatch) -> None:
    """A final NT path outside `dest_dir` must close the fd and raise WITHOUT writing (fail-closed)."""
    dest_dir = tmp_path / "dest"
    dest_dir.mkdir()
    target = dest_dir / "plugin.json"
    sentinel = b"SENTINEL-BYTES-DO-NOT-TRUNCATE\n"
    target.write_bytes(sentinel)  # pre-filled target must survive the refused write byte-for-byte
    external = tmp_path / "external.json"
    external.write_text("original\n", encoding="utf-8")

    # Force the fd probe to report a final path outside `dest_dir` for the opened handle.
    monkeypatch.setattr("oh_bros.setup_cmd._win32_final_path_for_fd", lambda fd: str(external))

    with pytest.raises(OSError, match="Refusing to write plugin asset through unverified path"):
        _write_plugin_text(dest_dir, target, "malicious payload")
    assert external.read_text(encoding="utf-8") == "original\n"  # never truncated or written
    assert target.read_bytes() == sentinel  # pre-filled bytes retained: no accidental O_TRUNC


def test_write_plugin_text_refuses_out_of_tree_target(tmp_path: Path) -> None:
    """A `target` outside `dest_dir` must fail closed BEFORE any syscall (never silently contained)."""
    dest_dir = tmp_path / "dest"
    dest_dir.mkdir()
    outside = tmp_path / "outside.json"
    with pytest.raises(OSError, match="outside plugin dir"):
        _write_plugin_text(dest_dir, outside, "payload")
    assert not outside.exists()  # nothing was ever created outside the plugin dir


def test_write_plugin_text_refuses_parent_traversal_segments(tmp_path: Path) -> None:
    """A `target` with `..` segments must fail closed BEFORE any syscall: the refusal happens
    inside `_write_path_components`, so no intermediate dir or escaped file is ever created."""
    dest_dir = tmp_path / "dest"
    dest_dir.mkdir()
    with pytest.raises(OSError, match="parent traversal"):
        _write_plugin_text(dest_dir, dest_dir / "sub" / ".." / ".." / "outside.json", "nope")
    assert not (dest_dir / "sub").exists()  # no intermediate component was ever created
    assert not (dest_dir.parent / "outside.json").exists()  # nothing escaped the plugin dir


def test_project_setup_refuses_symlinked_agents_plugins_ancestor(tmp_path: Path) -> None:
    """Project-scoped `run_setup` must fail closed BEFORE creating/writing/deleting anything
    when `.agents/plugins` is a symlink/junction to a shared dir (even if `oh-bros` is normal)."""
    paths = OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "global_plugin",
    )
    shared = tmp_path / "shared_plugins"
    shared_review = shared / "oh-bros" / "skills" / "review"
    shared_review.mkdir(parents=True)
    (shared_review / "SKILL.md").write_text("shared review\n", encoding="utf-8")

    proj = tmp_path / "proj"
    (proj / ".agents").mkdir(parents=True)
    try:
        _make_dir_link(shared, proj / ".agents" / "plugins")
    except OSError as exc:
        pytest.skip(f"OS denied dir link creation: {exc}")

    with pytest.raises(OSError, match="Refusing to write plugin asset"):
        run_setup(host="antigravity", scope="project", project_dir=proj, probe=False, paths=paths)
    assert (shared_review / "SKILL.md").read_text(encoding="utf-8") == "shared review\n"
    assert not (shared / "oh-bros" / "skills" / "bros-why").exists()


def test_remove_legacy_skill_dir_fails_closed_on_handle_verification_error(
    tmp_path: Path, monkeypatch
) -> None:
    """`_remove_legacy_skill_dir` must refuse and leave files untouched on handle verification failure."""
    dest_dir = tmp_path / "plugin"
    legacy_dir = dest_dir / "skills" / "review"
    legacy_dir.mkdir(parents=True)
    (legacy_dir / "SKILL.md").write_text("keep me\n", encoding="utf-8")

    wrong_dest = tmp_path / "other"
    wrong_dest.mkdir()
    with pytest.raises(OSError):
        _remove_legacy_skill_dir(dest_dir, "review", dest_real=wrong_dest.resolve())
    assert (legacy_dir / "SKILL.md").read_text(encoding="utf-8") == "keep me\n"

    if sys.platform == "win32":
        def failing_handle(path: Path, expected: Path, *, delete_access: bool = False):
            raise OSError(f"simulated handle mismatch: {path} != {expected}")

        monkeypatch.setattr("oh_bros.setup_cmd._win32_open_verified_dir", failing_handle)
        with pytest.raises(OSError, match="simulated handle mismatch"):
            _remove_legacy_skill_dir(dest_dir, "review", dest_real=dest_dir.resolve())
        assert (legacy_dir / "SKILL.md").read_text(encoding="utf-8") == "keep me\n"


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 parent-handle verification is win32-only")
def test_write_plugin_text_win32_fails_before_open_creat_when_parent_handle_fails(
    tmp_path: Path, monkeypatch
) -> None:
    """On Win32, parent handle failure must raise BEFORE `os.open(..., O_CREAT)` (no stray file)."""
    dest_dir = tmp_path / "dest"
    dest_dir.mkdir()
    target = dest_dir / "new_asset.json"
    nested = dest_dir / "sub" / "new_asset.json"
    open_calls: list[object] = []

    def fail_parent(path: Path, expected: Path, *, delete_access: bool = False):
        raise OSError(f"simulated parent handle failure: {path}")

    def spy_open(*args, **kwargs):
        open_calls.append(args)
        raise AssertionError("os.open should never be called after parent handle failure")

    monkeypatch.setattr("oh_bros.setup_cmd._win32_open_verified_dir", fail_parent)
    monkeypatch.setattr(os, "open", spy_open)

    with pytest.raises(OSError, match="simulated parent handle failure"):
        _write_plugin_text(dest_dir, target, "payload")
    assert not target.exists()
    assert open_calls == []

    with pytest.raises(OSError, match="simulated parent handle failure"):
        _write_plugin_text(dest_dir, nested, "payload")
    assert not nested.parent.exists()
    assert not nested.exists()
    assert open_calls == []


def test_win32_paths_exact_equal_rejects_case_mismatch_and_accepts_extended_prefix() -> None:
    """`_win32_paths_exact_equal` rejects case mismatches while accepting exact and `\\\\?\\` forms."""
    expected = Path(r"C:\Project\skills\review")
    assert _win32_paths_exact_equal(r"C:\Project\skills\review", expected)
    assert _win32_paths_exact_equal(r"\\?\C:\Project\skills\review", expected)
    assert _win32_paths_exact_equal(r"\\?\c:\Project\skills\review\\", expected)
    assert _win32_paths_exact_equal("C:/Project/skills/review", expected)
    assert _win32_paths_exact_equal(r"\\?\UNC\srv\share\Project\skills", Path(r"\\srv\share\Project\skills"))
    assert not _win32_paths_exact_equal(r"C:\project\skills\review", expected)
    assert not _win32_paths_exact_equal(r"\\?\C:\Project\Skills\review", expected)
    assert not _win32_paths_exact_equal(r"D:\Project\skills\review", expected)


def _test_paths(tmp_path: Path, plugin_dir: Path) -> OhBrosPaths:
    return OhBrosPaths(
        data_dir=tmp_path / "data", config_dir=tmp_path / "config", cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite", runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt", global_plugin_dir=plugin_dir,
    )


def test_global_setup_refuses_symlinked_or_reparse_ancestor(tmp_path: Path, monkeypatch) -> None:
    """Global `run_setup(scope='global')` validates ancestors and refuses symlinked/reparse ones."""
    real_root = tmp_path / "real_target"
    real_review = real_root / "plugins" / "oh-bros" / "skills" / "review"
    real_review.mkdir(parents=True)
    (real_review / "SKILL.md").write_text("keep global target\n", encoding="utf-8")

    alias = tmp_path / "alias"
    try:
        _make_dir_link(real_root, alias)
    except OSError:
        alias.mkdir()
    else:
        with pytest.raises(OSError, match="Refusing to write plugin asset"):
            run_setup(host="antigravity", scope="global", probe=False, paths=_test_paths(tmp_path, alias / "plugins" / "oh-bros"))
        assert (real_review / "SKILL.md").read_text(encoding="utf-8") == "keep global target\n"
        assert not (real_root / "plugins" / "oh-bros" / "plugin.json").exists()

    flagged_alias = tmp_path / "flagged_alias"
    flagged_review = flagged_alias / "plugins" / "oh-bros" / "skills" / "review"
    flagged_review.mkdir(parents=True)
    (flagged_review / "SKILL.md").write_text("keep flagged\n", encoding="utf-8")
    monkeypatch.setattr(
        "oh_bros.setup_cmd.is_reparse_or_symlink",
        lambda p: True if Path(p) == flagged_alias else is_reparse_or_symlink(p),
    )
    with pytest.raises(OSError, match="Refusing to write plugin asset"):
        run_setup(host="antigravity", scope="global", probe=False, paths=_test_paths(tmp_path, flagged_alias / "plugins" / "oh-bros"))
    assert (flagged_review / "SKILL.md").read_text(encoding="utf-8") == "keep flagged\n"
    assert not (flagged_alias / "plugins" / "oh-bros" / "plugin.json").exists()


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 final-path verification is win32-only")
def test_write_plugin_text_win32_final_path_failure_leaves_no_target_or_temp(tmp_path: Path, monkeypatch) -> None:
    """Win32 final-path validation failure leaves NO empty target file and NO `.oh-bros-tmp-*` files."""
    dest_dir, external = tmp_path / "dest", tmp_path / "external.json"
    dest_dir.mkdir()
    external.write_text("original\n", encoding="utf-8")
    target = dest_dir / "plugin.json"
    monkeypatch.setattr("oh_bros.setup_cmd._win32_final_path_for_fd", lambda fd: str(external))

    with pytest.raises(OSError, match="Refusing to write plugin asset through unverified path"):
        _write_plugin_text(dest_dir, target, '{"name": "oh-bros"}\n')
    assert not target.exists() and list(dest_dir.glob(".oh-bros-tmp-*")) == [] and list(dest_dir.iterdir()) == []
    assert external.read_text(encoding="utf-8") == "original\n"


def test_write_plugin_text_replaces_hard_link_without_modifying_outside_file(tmp_path: Path) -> None:
    """`_write_plugin_text` replaces a hard-linked target atomically without modifying `outside`."""
    dest_dir = tmp_path / "dest"
    dest_dir.mkdir()
    outside = tmp_path / "outside_secret.txt"
    outside.write_text("outside bytes must stay intact\n", encoding="utf-8")
    target = dest_dir / "plugin.json"
    try:
        os.link(outside, target)
    except OSError as exc:
        pytest.skip(f"Filesystem denied hard link creation: {exc}")

    _write_plugin_text(dest_dir, target, '{"replaced": true}\n')
    assert target.read_text(encoding="utf-8") == '{"replaced": true}\n'
    assert outside.read_text(encoding="utf-8") == "outside bytes must stay intact\n"
    assert not os.path.samefile(target, outside) and list(dest_dir.glob(".oh-bros-tmp-*")) == []


def test_setup_unlinks_nested_link_inside_legacy_dir_without_touching_external_target(tmp_path: Path) -> None:
    """Nested NTFS junction/symlink inside legacy `skills/review` is unlinked while external target survives."""
    paths = _test_paths(tmp_path, tmp_path / "plugins" / "oh-bros")
    legacy_dir = paths.global_plugin_dir / "skills" / "review"
    legacy_dir.mkdir(parents=True)
    (legacy_dir / "SKILL.md").write_text("legacy review\n", encoding="utf-8")
    if sys.platform == "win32":
        ro_sub = legacy_dir / "ro_sub"
        ro_sub.mkdir()
        ro_file = ro_sub / "ro.txt"
        ro_file.write_text("readonly\n", encoding="utf-8")
        os.chmod(ro_file, stat.S_IREAD)
        os.chmod(ro_sub, stat.S_IREAD)

    external = tmp_path / "external_nested_target"
    external.mkdir()
    sentinel = external / "keep.txt"
    sentinel.write_text("do not touch external\n", encoding="utf-8")
    try:
        _make_dir_link(external, legacy_dir / "nested_link")
    except OSError as exc:
        pytest.skip(f"OS denied dir link creation: {exc}")

    run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    assert not legacy_dir.exists() and external.is_dir()
    assert sentinel.read_text(encoding="utf-8") == "do not touch external\n"
    for skill in PLUGIN_SKILL_NAMES:
        assert (paths.global_plugin_dir / "skills" / skill / "SKILL.md").exists()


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


def _make_dir_link(target: Path, link: Path) -> None:
    if sys.platform == "win32":
        import _winapi

        _winapi.CreateJunction(str(target), str(link))
    else:
        link.symlink_to(target, target_is_directory=True)


def test_clean_skips_symlink_or_junction_worktree_root_without_deleting_target(tmp_path: Path, monkeypatch) -> None:
    target = tmp_path / "real_target"
    target.mkdir()
    wt_link = tmp_path / "wt_link"
    _make_dir_link(target, wt_link)

    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(wt_link))

    paths = resolve_paths()
    assert paths.default_worktree_root == wt_link

    # Empty target MUST NOT be deleted (would leave wt_link dangling!)
    res = clean_safe_worktrees(paths, remove_empty_default_root=True)
    assert res["ok"] is True
    assert res["removed"] == []
    assert target.is_dir() and wt_link.exists()

    # Non-empty target containing a managed-looking child MUST NOT be traversed either
    child = target / "oh-bros--t-0000000001"
    child.mkdir()
    (child / "keep.txt").write_text("safe", encoding="utf-8")
    res2 = clean_safe_worktrees(paths, remove_empty_default_root=True)
    assert res2["ok"] is True
    assert res2["removed"] == []
    assert (child / "keep.txt").read_text(encoding="utf-8") == "safe"


def test_clean_skips_intermediate_symlink_or_junction_ancestor_in_worktree_root(
    tmp_path: Path, monkeypatch
) -> None:
    real_base = tmp_path / "real_base"
    real_wt = real_base / "wt"
    real_wt.mkdir(parents=True)
    alias = tmp_path / "alias"
    _make_dir_link(real_base, alias)
    aliased_wt = alias / "wt"

    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(aliased_wt))

    paths = resolve_paths()
    assert paths.default_worktree_root == aliased_wt

    # Empty nested `alias/wt` must NOT delete `real_base/wt`
    res = clean_safe_worktrees(paths, remove_empty_default_root=True)
    assert res["ok"] is True
    assert res["removed"] == []
    assert str(aliased_wt) in res["skipped"]
    assert real_wt.is_dir()

    # Non-empty nested `alias/wt` must NOT delete managed-looking children in `real_base/wt`
    child = real_wt / "oh-bros--t-0000000001"
    child.mkdir()
    (child / "keep.txt").write_text("safe", encoding="utf-8")
    res2 = clean_safe_worktrees(paths, remove_empty_default_root=True)
    assert res2["ok"] is True
    assert res2["removed"] == []
    assert (child / "keep.txt").read_text(encoding="utf-8") == "safe"


@pytest.mark.parametrize("linked", [False, True], ids=["ordinary", "linked"])
def test_clean_stale_ledger_symlink_unregistered_dash_t_and_cancelled_write(
    tmp_path: Path, monkeypatch, linked: bool
) -> None:
    import sqlite3
    from contextlib import closing

    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(tmp_path / "wt"))
    paths = resolve_paths()
    root = paths.default_worktree_root
    root.mkdir(parents=True)

    personal = root / "personal"
    personal.mkdir()
    (personal / "secret.txt").write_text("mine", encoding="utf-8")

    # 1. Stale integrated worktree, optionally replaced by a link to `personal`.
    stale_wt = root / "old-integrated-wt"
    if linked:
        try:
            _make_dir_link(personal, stale_wt)
        except PermissionError as exc:
            if sys.platform != "win32" or exc.winerror != 5:
                raise
            pytest.skip(f"Windows denied junction creation: {exc}")
    else:
        stale_wt.mkdir()

    # 2. Unregistered directory matching `<anything>-t-<10hex>` (must NOT be deleted)
    archive = root / "archive-t-1234567890"
    archive.mkdir()
    (archive / "notes.txt").write_text("keep", encoding="utf-8")

    # 3. Cancelled writers can be cleaned up, running writers must stay protected.
    cancelled_wt = root / "oh-bros--t-0000000099"
    cancelled_wt.mkdir()
    (cancelled_wt / "wip.py").write_text("x = 1\n", encoding="utf-8")
    running_wt = root / "oh-bros--t-0000000077"
    running_wt.mkdir()
    (running_wt / "wip.py").write_text("x = 2\n", encoding="utf-8")

    # 4. Genuine stale orphan Oh-Bros worktree (must be removed)
    orphan = root / "oh-bros--t-0000000088"
    orphan.mkdir()

    ledger = Ledger(paths.db_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    done_row, _ = ledger.prepare_task(
        run_id="r-clean-safety",
        request_id="done-writer",
        project_root=str(repo),
        agent_id="native:self",
        family="google",
        model=None,
        effort=None,
        brief=TaskBrief(goal="done", access="write", write_scope=["a.py"]),
    )
    cancel_row, _ = ledger.prepare_task(
        run_id="r-clean-safety",
        request_id="cancel-writer",
        project_root=str(repo),
        agent_id="native:self",
        family="google",
        model=None,
        effort=None,
        brief=TaskBrief(goal="cancelled", access="write", write_scope=["b.py"]),
    )
    running_row, _ = ledger.prepare_task(
        run_id="r-clean-safety", request_id="running-writer", project_root=str(repo),
        agent_id="native:self", family="google", model=None, effort=None,
        brief=TaskBrief(goal="running", access="write", write_scope=["c.py"]),
    )
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute(
            "UPDATE tasks SET state = 'running', worktree_path = ? WHERE task_id = ?",
            (str(running_wt), running_row["task_id"]),
        )
        conn.execute(
            "UPDATE tasks SET state = 'accepted', integrated = 1, worktree_path = ? WHERE task_id = ?",
            (str(stale_wt), done_row["task_id"]),
        )
        conn.execute(
            "UPDATE tasks SET state = 'cancelled', integrated = 0, worktree_path = ? WHERE task_id = ?",
            (str(cancelled_wt), cancel_row["task_id"]),
        )

    res = clean_safe_worktrees(paths, project_dir=repo)
    assert res["ok"] is True
    assert not orphan.exists()
    if linked:
        assert stale_wt.samefile(personal)
    else:
        assert not stale_wt.exists()
    assert (personal / "secret.txt").read_text(encoding="utf-8") == "mine"
    assert (archive / "notes.txt").read_text(encoding="utf-8") == "keep"
    assert not cancelled_wt.exists()
    assert (running_wt / "wip.py").read_text(encoding="utf-8") == "x = 2\n"


def test_supports_posix_fd_bound_write_cpython312_capability_set() -> None:
    cap312 = {os.open, os.rename, os.mkdir, os.unlink, os.rmdir, os.stat}
    assert _supports_posix_fd_bound_write(
        platform_name="linux", supports_dir_fd=cap312, has_nofollow=True, has_directory=True
    )
    assert not _supports_posix_fd_bound_write(
        platform_name="linux", supports_dir_fd=cap312 - {os.rename}, has_nofollow=True, has_directory=True
    )
    assert not _supports_posix_fd_bound_write(
        platform_name="win32", supports_dir_fd=cap312, has_nofollow=True, has_directory=True
    )
    assert not _supports_posix_fd_bound_write(
        platform_name="linux", supports_dir_fd=cap312, has_nofollow=False, has_directory=True
    )


def test_run_setup_global_env_var_refuses_symlink_without_injected_paths(tmp_path: Path, monkeypatch) -> None:
    real_target = tmp_path / "real_env_target"
    real_target.mkdir()
    alias = tmp_path / "env_alias"
    try:
        _make_dir_link(real_target, alias)
    except OSError as exc:
        pytest.skip(f"OS denied dir link creation: {exc}")

    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("OH_BROS_GLOBAL_PLUGIN_DIR", str(alias / "plugins" / "oh-bros"))
    assert resolve_paths().global_plugin_dir == alias / "plugins" / "oh-bros"

    with pytest.raises(OSError, match="Refusing to write plugin asset"):
        run_setup(host="antigravity", scope="global", probe=False)
    assert list(real_target.iterdir()) == []


def test_run_setup_project_refuses_symlink_project_dir(tmp_path: Path, monkeypatch) -> None:
    real_proj = tmp_path / "real_proj"
    real_proj.mkdir()
    symlink_proj = tmp_path / "symlink_proj"
    try:
        _make_dir_link(real_proj, symlink_proj)
    except OSError as exc:
        pytest.skip(f"OS denied dir link creation: {exc}")

    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    with pytest.raises(OSError, match="Refusing to write plugin asset"):
        run_setup(host="antigravity", scope="project", project_dir=symlink_proj, probe=False)
    assert list(real_proj.iterdir()) == []


def test_global_setup_refuses_outer_symlink_above_config_and_plugin_dir(tmp_path: Path) -> None:
    real_outer = tmp_path / "real_outer"
    real_outer.mkdir()
    outer_link = tmp_path / "outer_link"
    try:
        _make_dir_link(real_outer, outer_link)
    except OSError as exc:
        pytest.skip(f"OS denied dir link creation: {exc}")

    paths = OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=outer_link / "sub" / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=outer_link / "sub" / "plugins" / "oh-bros",
    )
    with pytest.raises(OSError, match="Refusing to write plugin asset"):
        run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    assert not (real_outer / "sub" / "config").exists()
    assert not (real_outer / "sub" / "plugins").exists()
    assert list(real_outer.iterdir()) == []
    assert not paths.data_dir.exists()

    with pytest.raises(OSError, match="Refusing to write plugin asset"):
        _copy_plugin_assets(
            paths.global_plugin_dir,
            mcp_cmd="x", mcp_args=[], cli_path="x", py_exe="x",
            anchor_root=outer_link / "sub",
        )
    assert list(real_outer.iterdir()) == []


def test_setup_preflight_writes_zero_assets_when_skills_is_hostile_link(tmp_path: Path) -> None:
    paths = _test_paths(tmp_path, tmp_path / "plugins" / "oh-bros")
    plugin_dir = paths.global_plugin_dir
    plugin_dir.mkdir(parents=True)
    external = tmp_path / "external_preflight"
    external.mkdir()
    try:
        _make_dir_link(external, plugin_dir / "skills")
    except OSError as exc:
        pytest.skip(f"OS denied dir link creation: {exc}")

    with pytest.raises(OSError, match="Refusing to write plugin asset"):
        run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    for rel in ("plugin.json", "hook_shim.py", "rules/AGENTS.md", "mcp_config.json", "hooks.json"):
        assert not (plugin_dir / rel).exists()
    assert list(external.iterdir()) == []


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 read-only hard-link protection is win32-only")
def test_win32_legacy_cleanup_refuses_readonly_hard_linked_file(tmp_path: Path) -> None:
    paths = _test_paths(tmp_path, tmp_path / "plugins" / "oh-bros")
    outside = tmp_path / "outside_ro.txt"
    outside.write_text("keep ro\n", encoding="utf-8")
    legacy_dir = paths.global_plugin_dir / "skills" / "review"
    legacy_dir.mkdir(parents=True)
    linked = legacy_dir / "linked_ro.txt"
    try:
        os.link(outside, linked)
    except OSError as exc:
        pytest.skip(f"Filesystem denied hard link creation: {exc}")
    os.chmod(outside, stat.S_IREAD)
    try:
        with pytest.raises(OSError, match="hard-linked legacy file"):
            run_setup(host="antigravity", scope="global", probe=False, paths=paths)
        assert not (os.lstat(outside).st_mode & stat.S_IWRITE)
        assert linked.exists() and outside.read_text(encoding="utf-8") == "keep ro\n"
    finally:
        os.chmod(outside, stat.S_IWRITE)


def test_posix_write_plugin_text_dirfd_preserves_mode_and_uses_dirfd_replace(tmp_path: Path, monkeypatch) -> None:
    written = bytearray()
    fchmod_calls: list[tuple[int, int]] = []
    replace_calls: list[tuple[str, str, int | None, int | None]] = []

    class _FakeFile:
        def __enter__(self) -> _FakeFile:
            return self

        def __exit__(self, *args: object) -> None:
            pass

        def write(self, data: bytes) -> int:
            written.extend(data)
            return len(data)

    monkeypatch.setattr(os, "O_NOFOLLOW", 0x20000, raising=False)
    monkeypatch.setattr(os, "O_DIRECTORY", 0x10000, raising=False)
    monkeypatch.setattr(os, "lstat", lambda name, *, dir_fd=None: SimpleNamespace(st_mode=stat.S_IFREG | 0o600))
    monkeypatch.setattr(os, "open", lambda name, flags, mode=0o777, *, dir_fd=None: 42)
    monkeypatch.setattr(os, "fchmod", lambda fd, mode: fchmod_calls.append((fd, mode)), raising=False)
    monkeypatch.setattr(os, "fdopen", lambda fd, mode="r": _FakeFile())
    monkeypatch.setattr(
        os,
        "replace",
        lambda src, dst, *, src_dir_fd=None, dst_dir_fd=None: replace_calls.append((src, dst, src_dir_fd, dst_dir_fd)),
    )

    _write_plugin_text_dirfd(tmp_path, tmp_path / "plugin.json", [], b'{"ok": true}\n', dest_fd=10)
    assert fchmod_calls == [(42, 0o600)]
    assert bytes(written) == b'{"ok": true}\n'
    assert len(replace_calls) == 1 and replace_calls[0][1:] == ("plugin.json", 10, 10)
    assert replace_calls[0][0].startswith(".oh-bros-tmp-")


def test_clean_safe_worktrees_does_not_report_removed_when_lstat_raises_permission_error(
    tmp_path: Path, monkeypatch
) -> None:
    paths = _test_paths(tmp_path, tmp_path / "plugins" / "oh-bros")
    orphan = paths.default_worktree_root / "oh-bros--t-0000000077"
    orphan.mkdir(parents=True)
    (orphan / "a.txt").write_text("locked", encoding="utf-8")

    real_lstat = os.lstat
    attempted = {"flag": False}

    def noop_remove(target: Path) -> None:
        attempted["flag"] = True

    def fake_lstat(path, *args, **kwargs):
        if attempted["flag"] and Path(path) == orphan:
            raise PermissionError("simulated lstat permission denied")
        return real_lstat(path, *args, **kwargs)

    monkeypatch.setattr("oh_bros.setup_cmd._safe_remove_tree", noop_remove)
    monkeypatch.setattr(os, "lstat", fake_lstat)
    res = clean_safe_worktrees(paths, remove_empty_default_root=False)
    assert res["ok"] is True and attempted["flag"] is True
    assert str(orphan) not in res["removed"]
    assert str(orphan) in res["skipped"]
    assert res["approx_mb_freed"] == 0.0
    assert real_lstat(orphan) is not None


def test_setup_preflight_rejects_existing_directory_at_planned_asset_path(tmp_path: Path) -> None:
    paths = _test_paths(tmp_path, tmp_path / "plugins" / "oh-bros")
    plugin_dir, legacy_dir = paths.global_plugin_dir, paths.global_plugin_dir / "skills" / "review"
    (plugin_dir / "hooks.json").mkdir(parents=True)
    legacy_dir.mkdir(parents=True)
    (legacy_dir / "SKILL.md").write_text("legacy keep\n", encoding="utf-8")
    with pytest.raises(OSError, match="Refusing to overwrite directory with plugin asset file"):
        run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    assert all(not (plugin_dir / r).exists() for r in ("plugin.json", "hook_shim.py", "rules/AGENTS.md", "mcp_config.json"))
    assert (plugin_dir / "hooks.json").is_dir() and (legacy_dir / "SKILL.md").read_text(encoding="utf-8") == "legacy keep\n"


def test_assert_no_reparse_on_write_path_allows_macos_tmp_root_symlink(monkeypatch) -> None:
    monkeypatch.setattr(sys, "platform", "darwin")
    tmp_root = Path("/tmp")
    monkeypatch.setattr(
        os, "lstat",
        lambda p, *a, **kw: SimpleNamespace(st_mode=stat.S_IFLNK | 0o777) if Path(p) == tmp_root else (_ for _ in ()).throw(FileNotFoundError(p)),
    )
    monkeypatch.setattr("oh_bros.setup_cmd.is_reparse_or_symlink", lambda p: Path(p) == tmp_root)
    monkeypatch.setattr(os, "readlink", lambda p: "private/tmp" if Path(p) == tmp_root else "/evil")
    _assert_no_reparse_on_write_path(tmp_root, tmp_root / "oh-bros" / "plugin.json")
    monkeypatch.setattr(os, "readlink", lambda p: "/evil/tmp")
    with pytest.raises(OSError, match="Refusing to write plugin asset through symlink/reparse path"):
        _assert_no_reparse_on_write_path(tmp_root, tmp_root / "oh-bros" / "plugin.json")


def test_run_uninstall_refuses_symlinked_global_plugin_dir_and_omits_from_removed(tmp_path: Path) -> None:
    real_plugin, link_plugin = tmp_path / "real_plugin", tmp_path / "plugins" / "oh-bros"
    real_plugin.mkdir()
    (real_plugin / "keep.txt").write_text("preserve target\n", encoding="utf-8")
    link_plugin.parent.mkdir(parents=True)
    try:
        _make_dir_link(real_plugin, link_plugin)
    except OSError as exc:
        pytest.skip(f"OS denied dir link creation: {exc}")
    res = run_uninstall(scope="global", purge=False, paths=_test_paths(tmp_path, link_plugin))
    assert res["ok"] is True and str(link_plugin) not in res["removed"]
    assert is_reparse_or_symlink(link_plugin) and (real_plugin / "keep.txt").read_text(encoding="utf-8") == "preserve target\n"


def test_run_uninstall_purge_refuses_symlinked_env_config_dir_without_injected_paths(tmp_path: Path, monkeypatch) -> None:
    real_cfg, cfg_link = tmp_path / "real_config", tmp_path / "config_link"
    real_cfg.mkdir()
    (real_cfg / "keep.yaml").write_text("keep: true\n", encoding="utf-8")
    try:
        _make_dir_link(real_cfg, cfg_link)
    except OSError as exc:
        pytest.skip(f"OS denied dir link creation: {exc}")
    data_dir, cache_dir, plugin_dir = tmp_path / "data", tmp_path / "cache", tmp_path / "plugins" / "oh-bros"
    for d in (data_dir, cache_dir, plugin_dir):
        d.mkdir(parents=True)
    for k, v in (("OH_BROS_DATA_DIR", data_dir), ("OH_BROS_CONFIG_DIR", cfg_link), ("OH_BROS_CACHE_DIR", cache_dir), ("OH_BROS_WORKTREE_ROOT", tmp_path / "wt"), ("OH_BROS_GLOBAL_PLUGIN_DIR", plugin_dir)):
        monkeypatch.setenv(k, str(v))
    assert resolve_paths().config_dir == real_cfg.resolve()
    res = run_uninstall(scope="global", purge=True)
    assert res["ok"] is True and str(cfg_link) not in res["removed"] and str(real_cfg) not in res["removed"]
    assert is_reparse_or_symlink(cfg_link) and (real_cfg / "keep.yaml").read_text(encoding="utf-8") == "keep: true\n"
    assert not plugin_dir.exists() and not data_dir.exists() and not cache_dir.exists()


def test_open_prepared_root_and_run_setup_reject_dotdot_traversal_before_folding(tmp_path: Path, monkeypatch) -> None:
    dotdot_dest = tmp_path / "sub" / ".." / "plugins" / "oh-bros"
    with pytest.raises(OSError, match=r"\.\."), _open_prepared_plugin_root(dotdot_dest):
        pass
    with pytest.raises(OSError, match=r"\.\."), _open_prepared_plugin_root(tmp_path / "plugins" / "oh-bros", anchor_root=tmp_path / "sub" / ".."):
        pass
    for k, v in (("OH_BROS_DATA_DIR", tmp_path / "data"), ("OH_BROS_CONFIG_DIR", tmp_path / "config"), ("OH_BROS_CACHE_DIR", tmp_path / "cache"), ("OH_BROS_GLOBAL_PLUGIN_DIR", dotdot_dest)):
        monkeypatch.setenv(k, str(v))
    with pytest.raises(OSError, match=r"\.\."):
        run_setup(host="antigravity", scope="global", probe=False)
    monkeypatch.delenv("OH_BROS_GLOBAL_PLUGIN_DIR", raising=False)
    with pytest.raises(OSError, match=r"\.\."):
        run_setup(host="antigravity", scope="project", project_dir=tmp_path / "sub" / ".." / "proj", probe=False)
    assert not (tmp_path / "plugins").exists() and not (tmp_path / "proj").exists()


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 hard-link refusal is win32-only")
def test_win32_legacy_cleanup_refuses_writable_hard_linked_file(tmp_path: Path) -> None:
    paths = _test_paths(tmp_path, tmp_path / "plugins" / "oh-bros")
    outside, legacy_dir = tmp_path / "outside_rw.txt", paths.global_plugin_dir / "skills" / "review"
    outside.write_text("keep writable\n", encoding="utf-8")
    legacy_dir.mkdir(parents=True)
    linked = legacy_dir / "linked_rw.txt"
    try:
        os.link(outside, linked)
    except OSError as exc:
        pytest.skip(f"Filesystem denied hard link creation: {exc}")
    assert os.lstat(outside).st_mode & stat.S_IWRITE
    with pytest.raises(OSError, match="hard-linked legacy file"):
        run_setup(host="antigravity", scope="global", probe=False, paths=paths)
    assert linked.exists() and outside.read_text(encoding="utf-8") == "keep writable\n"


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 8.3 short-alias verification is win32-only")
def test_win32_is_verified_short_alias_rejects_tilde_case_mismatch_and_accepts_short_name(tmp_path: Path, monkeypatch) -> None:
    base = tmp_path.resolve()
    tilde_dir, long_dir = base / "Build~Debug", base / "VeryLongDirectoryNameForAlias"
    tilde_dir.mkdir()
    long_dir.mkdir()
    assert not _win32_is_verified_short_alias("build~debug", tilde_dir, base)
    assert not _win32_is_verified_short_alias("BOGUS~9", long_dir, base)
    real_short = _win32_short_path_name(long_dir)
    if real_short and "~" in Path(real_short).name:
        assert _win32_is_verified_short_alias(Path(real_short).name, long_dir, base)
    monkeypatch.setattr("oh_bros.setup_cmd._win32_short_path_name", lambda p: str(base / "VERYLO~1") if p == long_dir else str(p))
    assert _win32_is_verified_short_alias("VERYLO~1", long_dir, base) and _win32_is_verified_short_alias("verylo~1", long_dir, base)
    assert not _win32_is_verified_short_alias("VERYLO~2", long_dir, base) and not _win32_is_verified_short_alias("build~debug", tilde_dir, base)


def test_run_uninstall_purge_preserves_lexical_posix_default_symlink_config_dir(tmp_path: Path, monkeypatch) -> None:
    real_cfg, cfg_link = tmp_path / "real_posix_cfg", tmp_path / "posix_cfg_link"
    real_cfg.mkdir()
    (real_cfg / "keep.yaml").write_text("keep: true\n", encoding="utf-8")
    try:
        _make_dir_link(real_cfg, cfg_link)
    except OSError as exc:
        pytest.skip(f"OS denied dir link creation: {exc}")
    data_dir, cache_dir, plugin_dir = tmp_path / "data", tmp_path / "cache", tmp_path / "plugins" / "oh-bros"
    for d in (data_dir, cache_dir, plugin_dir):
        d.mkdir(parents=True)
    for k in ("OH_BROS_DATA_DIR", "OH_BROS_CONFIG_DIR", "OH_BROS_CACHE_DIR"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(tmp_path / "wt"))
    monkeypatch.setenv("OH_BROS_GLOBAL_PLUGIN_DIR", str(plugin_dir))
    monkeypatch.setattr("oh_bros.paths.platform.system", lambda: "Linux")
    for fn, p in (("user_data_dir", data_dir), ("user_config_dir", cfg_link), ("user_cache_dir", cache_dir)):
        monkeypatch.setattr(f"oh_bros.paths.{fn}", lambda *a, _p=p, **kw: str(_p))
    assert resolve_paths().config_dir == real_cfg.resolve()
    res = run_uninstall(scope="global", purge=True)
    assert res["ok"] is True and str(cfg_link) not in res["removed"] and str(real_cfg) not in res["removed"]
    assert is_reparse_or_symlink(cfg_link) and (real_cfg / "keep.yaml").read_text(encoding="utf-8") == "keep: true\n"
    assert not plugin_dir.exists() and not data_dir.exists() and not cache_dir.exists()


def test_dotdot_worktree_and_global_plugin_env_not_folded_in_clean_and_uninstall(tmp_path: Path, monkeypatch) -> None:
    wt_entry, plugin_dir = tmp_path / "wt" / "oh-bros--t-0000000011", tmp_path / "plugin"
    for d in (tmp_path / "stage", wt_entry, plugin_dir):
        d.mkdir(parents=True)
    (wt_entry / "keep.txt").write_text("wt keep\n", encoding="utf-8")
    (plugin_dir / "keep.txt").write_text("plugin keep\n", encoding="utf-8")
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(tmp_path / "stage" / ".." / "wt"))
    monkeypatch.setenv("OH_BROS_GLOBAL_PLUGIN_DIR", str(tmp_path / "stage" / ".." / "plugin"))
    paths = resolve_paths()
    assert ".." in paths.default_worktree_root.parts and ".." in paths.global_plugin_dir.parts
    clean_res = clean_safe_worktrees(paths)
    assert clean_res["removed"] == [] and str(paths.default_worktree_root) in clean_res["skipped"] and run_clean() == []
    un_res = run_uninstall(scope="global", purge=False, paths=resolve_paths())
    assert un_res["ok"] is True and un_res["removed"] == []
    assert (wt_entry / "keep.txt").exists() and (plugin_dir / "keep.txt").exists()


def test_unrelated_dotdot_global_plugin_env_allows_project_and_generic_setup(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("OH_BROS_GLOBAL_PLUGIN_DIR", str(tmp_path / "stage" / ".." / "plugin"))
    proj = tmp_path / "proj"
    proj.mkdir()
    proj_res = run_setup(host="antigravity", scope="project", project_dir=proj, probe=False)
    assert proj_res["scope"] == "project" and (proj / ".agents" / "plugins" / "oh-bros" / "plugin.json").exists()
    assert "generic_mcp_config" in run_setup(host="generic-mcp", scope="global", probe=False)
    assert not (tmp_path / "plugin").exists()


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 8.3 short-leaf delete is win32-only")
def test_win32_verified_delete_accepts_short_leaf_alias_and_rejects_case_mismatch(tmp_path: Path) -> None:
    base = tmp_path.resolve()
    tilde_dir, long_dir = base / "Build~Debug", base / "VeryLongDirectoryNameForAlias"
    tilde_dir.mkdir()
    (tilde_dir / "keep.txt").write_text("keep\n", encoding="utf-8")
    (long_dir / "nested").mkdir(parents=True)
    (long_dir / "nested" / "child.txt").write_text("bye\n", encoding="utf-8")
    wrong_case = base / "build~debug"
    with pytest.raises(OSError, match="mismatched final path"), _win32_open_verified_dir(wrong_case, wrong_case, allow_short_leaf=True):
        pass
    assert _remove_verified_dir_from_root(wrong_case) is False and (tilde_dir / "keep.txt").exists()
    real_short = _win32_short_path_name(long_dir)
    if real_short and "~" in Path(real_short).name:
        short_leaf = base / Path(real_short).name
        with pytest.raises(OSError, match="mismatched final path"), _win32_open_verified_dir(short_leaf, short_leaf, allow_short_leaf=False):
            pass
        with _win32_open_verified_dir(short_leaf, short_leaf, allow_short_leaf=True) as h:
            assert h > 0
        assert _remove_verified_dir_from_root(short_leaf) is True and not long_dir.exists()


def test_run_uninstall_purge_preserves_symlinked_default_cache_worktrees_without_env_overrides(
    tmp_path: Path, monkeypatch
) -> None:
    real_cache, cache_link = tmp_path / "real_posix_cache", tmp_path / "posix_cache_link"
    pool_keep = real_cache / "wt" / "pool" / "keep.txt"
    pool_keep.parent.mkdir(parents=True)
    pool_keep.write_text("keep pool\n", encoding="utf-8")
    try:
        _make_dir_link(real_cache, cache_link)
    except OSError as exc:
        pytest.skip(f"OS denied dir link creation: {exc}")
    data_dir, cfg_dir, plugin_dir = tmp_path / "data", tmp_path / "config", tmp_path / "plugins" / "oh-bros"
    for d in (data_dir, cfg_dir, plugin_dir):
        d.mkdir(parents=True)
    for k in ("PLUGIN_DATA", "OH_BROS_DATA_DIR", "OH_BROS_CONFIG_DIR", "OH_BROS_CACHE_DIR", "OH_BROS_WORKTREE_ROOT"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("OH_BROS_GLOBAL_PLUGIN_DIR", str(plugin_dir))
    monkeypatch.setattr("oh_bros.paths.platform.system", lambda: "Linux")
    for fn, p in (("user_data_dir", data_dir), ("user_config_dir", cfg_dir), ("user_cache_dir", cache_link)):
        monkeypatch.setattr(f"oh_bros.paths.{fn}", lambda *a, _p=p, **kw: str(_p))
    paths = resolve_paths()
    assert paths.cache_dir == real_cache.resolve() and paths.default_worktree_root == cache_link / "wt"
    res = run_uninstall(scope="global", purge=True)
    assert res["ok"] is True and str(cache_link) not in res["removed"] and str(real_cache) not in res["removed"]
    assert real_cache.is_dir() and is_reparse_or_symlink(cache_link) and pool_keep.read_text(encoding="utf-8") == "keep pool\n"
    assert not plugin_dir.exists() and not data_dir.exists() and not cfg_dir.exists()
