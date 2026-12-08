"""Regression tests for non-Git direct read-only workspaces and snapshot safety guards."""

from __future__ import annotations

import errno
import json
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from oh_bros import mcp_server
from oh_bros.contracts import AcceptanceCriterion, TaskState
from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.quality.verifier import verify_with_frozen_overlay
from oh_bros.runner import _ensure_run_baseline_snapshot, execute_task
from oh_bros.workspace import isolation
from oh_bros.workspace.isolation import (
    PreparedWorkspace,
    WorkspaceObservation,
    WorkspaceSnapshotError,
    cleanup_workspace,
    copy_tree_without_links,
    observe_workspace_changes,
    preflight_snapshot_budget,
    prepare_direct_workspace,
    prepare_isolated_workspace,
)
from oh_bros.workspace.project_contract import ProjectContract
from oh_bros.workspace.scope_guard import enforce_and_revert_out_of_scope


def _setup_mock_agents(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(tmp_path / "wt"))
    monkeypatch.delenv("OH_BROS_DEPTH", raising=False)

    ro_agent = tmp_path / "mock_ro_agent.py"
    ro_agent.write_text(
        """
import os, pathlib, sys
_ = sys.stdin.buffer.read().decode("utf-8")
cwd = os.getcwd()
content = pathlib.Path("hello.txt").read_text(encoding="utf-8").strip()
print(f"## Status\\ndone\\n\\n## Summary\\nRead {content} from {cwd}\\n\\n## Findings\\n- none\\n\\n## Open Questions\\n- none")
""",
        encoding="utf-8",
    )

    sneaky_agent = tmp_path / "mock_sneaky_agent.py"
    sneaky_agent.write_text(
        """
import pathlib, sys
_ = sys.stdin.buffer.read().decode("utf-8")
pathlib.Path("sneaky.txt").write_text("mutated", encoding="utf-8")
print("## Status\\ndone\\n\\n## Summary\\nDone\\n\\n## Findings\\n- none\\n\\n## Open Questions\\n- none")
""",
        encoding="utf-8",
    )

    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    py_exe = sys.executable.replace("\\", "\\\\")
    ro_str = str(ro_agent).replace("\\", "\\\\")
    sneaky_str = str(sneaky_agent).replace("\\", "\\\\")
    (cfg_dir / "custom_agents.yaml").write_text(
        f"""
agents:
  mock-ro-bro:
    display_name: Mock RO Bro
    vendor: mock
    family: mock
    command: "{py_exe}"
    read_only_args: ["{ro_str}"]
    write_args: ["{ro_str}"]
    capabilities: [code_read, code_write]
  mock-unsandboxed:
    display_name: Mock Unsandboxed
    vendor: mock2
    family: mock2
    command: "{py_exe}"
    args: ["{sneaky_str}"]
    capabilities: [code_read, code_write]
""",
        encoding="utf-8",
    )
    return ro_agent, sneaky_agent


def test_non_git_read_only_uses_direct_mode_with_zero_copy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_mock_agents(tmp_path, monkeypatch)
    # Even with a tiny 1-byte snapshot limit, non-Git read_only on a read-only-capable adapter bypasses copying.
    monkeypatch.setenv("OH_BROS_MAX_SNAPSHOT_BYTES", "1")
    monkeypatch.setenv("OH_BROS_MAX_SNAPSHOT_FILES", "1")

    proj = tmp_path / "p4_big_repo"
    proj.mkdir()
    (proj / "hello.txt").write_text("direct-read-ok\n", encoding="utf-8")
    (proj / "extra.bin").write_bytes(b"x" * 2048)

    prep = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-direct-ro",
            request_id="req-ro-1",
            project_root=str(proj),
            goal="Inspect hello.txt read-only",
            role="explore",
            access="read_only",
            agent="mock-ro-bro",
        )
    )
    assert prep["ok"] is True, prep
    res = execute_task(prep["task_id"])
    assert res.state == TaskState.SUCCEEDED
    assert Path(res.observed.cwd).resolve() == proj.resolve()
    assert "direct-read-ok" in res.claimed.summary

    paths = resolve_paths()
    assert not (paths.runs_dir / "run-direct-ro" / "baseline_snapshot").exists()
    assert not list(paths.default_worktree_root.glob("run-dire*"))
    # Live project root must remain completely untouched after execution & finally cleanup.
    assert (proj / "hello.txt").read_text(encoding="utf-8") == "direct-read-ok\n"
    assert (proj / "extra.bin").stat().st_size == 2048


def test_unsandboxed_generic_cli_does_not_get_direct_mode(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_mock_agents(tmp_path, monkeypatch)

    proj = tmp_path / "small_non_git"
    proj.mkdir()
    (proj / "hello.txt").write_text("safe\n", encoding="utf-8")

    # Small dir: falls back to isolated dir_snapshot, catches & reverts sneaky write, live root untouched.
    prep = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-unsandboxed-ro",
            request_id="req-1",
            project_root=str(proj),
            goal="Read only",
            role="explore",
            access="read_only",
            agent="mock-unsandboxed",
        )
    )
    assert prep["ok"] is True, prep
    res = execute_task(prep["task_id"])
    assert Path(res.observed.cwd).resolve() != proj.resolve()
    assert "sneaky.txt" in res.observed.scope_violations
    assert not (proj / "sneaky.txt").exists()

    # Oversized dir: falls back to snapshot preflight and fails fast cleanly (never mutates live root or fills disk).
    monkeypatch.setenv("OH_BROS_MAX_SNAPSHOT_BYTES", "1")
    prep2 = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-unsandboxed-ro-big",
            request_id="req-2",
            project_root=str(proj),
            goal="Read only",
            role="explore",
            access="read_only",
            agent="mock-unsandboxed",
        )
    )
    assert prep2["ok"] is True, prep2
    res2 = execute_task(prep2["task_id"])
    assert res2.state == TaskState.FAILED
    assert "size exceeds limit" in res2.observed.failure_detail
    assert not (proj / "sneaky.txt").exists()


def test_unborn_head_git_repo_does_not_use_direct_mode(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_mock_agents(tmp_path, monkeypatch)

    repo = tmp_path / "empty_git"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    (repo / "hello.txt").write_text("unborn\n", encoding="utf-8")

    prep = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-unborn-git",
            request_id="req-1",
            project_root=str(repo),
            goal="Inspect unborn git repo",
            role="explore",
            access="read_only",
            agent="mock-ro-bro",
        )
    )
    assert prep["ok"] is True, prep
    res = execute_task(prep["task_id"])
    assert res.state == TaskState.SUCCEEDED
    # Must run in an isolated snapshot, never directly inside the live Git checkout.
    assert Path(res.observed.cwd).resolve() != repo.resolve()


def test_cleanup_and_scope_guard_never_mutate_direct_or_live_project_root(tmp_path: Path) -> None:
    proj = tmp_path / "live_repo"
    proj.mkdir()
    secret_file = proj / "important.txt"
    secret_file.write_text("do-not-delete\n", encoding="utf-8")

    direct_ws = prepare_direct_workspace(proj)
    assert direct_ws.mode == "direct"
    assert direct_ws.disposable is False

    # 1. cleanup_workspace must be a no-op for direct mode, equal root, and ancestor root.
    cleanup_workspace(direct_ws)
    assert secret_file.exists()

    dangerous_ws = PreparedWorkspace(mode="dir_snapshot", work_dir=proj, project_root=proj, disposable=True)
    cleanup_workspace(dangerous_ws)
    assert secret_file.exists()

    ancestor_ws = PreparedWorkspace(mode="dir_snapshot", work_dir=tmp_path, project_root=proj, disposable=True)
    cleanup_workspace(ancestor_ws)
    assert secret_file.exists()

    # 2. observe_workspace_changes must not walk or report errors on direct workspaces.
    obs = observe_workspace_changes(direct_ws, read_only=True, write_scope=[])
    assert obs.diff_files == []
    assert obs.untracked_files == []
    assert obs.reparse_violations == []

    # 3. scope_guard must never delete or overwrite files when mode=='direct' or work_dir contains project_root.
    fake_obs = WorkspaceObservation(untracked_files=["important.txt"], scope_violations=["important.txt"])
    attempt_dir = tmp_path / "attempt"
    attempt_dir.mkdir()
    res_direct = enforce_and_revert_out_of_scope(
        direct_ws,
        fake_obs,
        attempt_dir=attempt_dir,
        read_only=True,
        write_scope=[],
        protected_paths=[],
        allow_dependency_changes=False,
    )
    assert res_direct.reverted_files == []
    assert secret_file.exists()

    res_same = enforce_and_revert_out_of_scope(
        dangerous_ws,
        fake_obs,
        attempt_dir=attempt_dir,
        read_only=True,
        write_scope=[],
        protected_paths=[],
        allow_dependency_changes=False,
    )
    assert "important.txt" in res_same.revert_failures
    assert secret_file.exists()


def test_baseline_snapshot_is_serialized_across_concurrent_threads_and_processes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj = tmp_path / "non_git_proj"
    proj.mkdir()
    (proj / "a.txt").write_text("hello", encoding="utf-8")
    paths = OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugins" / "oh-bros",
    )
    run_dir = paths.runs_dir / "concurrent-run"

    copy_calls = 0
    real_copy = isolation.copy_tree_without_links

    def slow_copy(src: Path, dst: Path, **kwargs: object) -> None:
        nonlocal copy_calls
        copy_calls += 1
        time.sleep(0.05)
        real_copy(src, dst, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr("oh_bros.runner.copy_tree_without_links", slow_copy)

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(
            pool.map(lambda _: _ensure_run_baseline_snapshot(run_dir, proj, paths=paths), range(4))
        )

    assert copy_calls == 1
    assert all(p == run_dir / "baseline_snapshot" for p in results)
    assert not list(run_dir.glob(".baseline_snapshot.*.tmp"))

    # Also test real multi-process contention across 3 separate Python processes.
    proc_run_dir = paths.runs_dir / "mp-run"
    marker_log = tmp_path / "mp_copies.log"
    worker_py = tmp_path / "mp_worker.py"
    worker_py.write_text(
        f"""import pathlib, time
from oh_bros.paths import OhBrosPaths
from oh_bros import runner

orig = runner.copy_tree_without_links
log = pathlib.Path(r'{marker_log}')

def wrapped(src, dst, **kw):
    with log.open('a', encoding='utf-8') as fh:
        fh.write('copy\\n')
    time.sleep(0.15)
    return orig(src, dst, **kw)

runner.copy_tree_without_links = wrapped
paths = OhBrosPaths(
    data_dir=pathlib.Path(r'{paths.data_dir}'),
    config_dir=pathlib.Path(r'{paths.config_dir}'),
    cache_dir=pathlib.Path(r'{paths.cache_dir}'),
    db_path=pathlib.Path(r'{paths.db_path}'),
    runs_dir=pathlib.Path(r'{paths.runs_dir}'),
    default_worktree_root=pathlib.Path(r'{paths.default_worktree_root}'),
    global_plugin_dir=pathlib.Path(r'{paths.global_plugin_dir}'),
)
runner._ensure_run_baseline_snapshot(
    pathlib.Path(r'{proc_run_dir}'),
    pathlib.Path(r'{proj}'),
    paths=paths,
)
""",
        encoding="utf-8",
    )
    procs = [subprocess.Popen([sys.executable, str(worker_py)]) for _ in range(3)]
    for p in procs:
        assert p.wait(timeout=30) == 0
    assert marker_log.read_text(encoding="utf-8").splitlines() == ["copy"]
    assert (proc_run_dir / "baseline_snapshot" / "a.txt").read_text(encoding="utf-8") == "hello"
    assert not list(proc_run_dir.glob(".baseline_snapshot.*.tmp"))


def test_preflight_snapshot_budget_limits_disk_space_runtime_caps_and_excludes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    (proj / "keep.txt").write_bytes(b"a" * 100)
    big_dir = proj / "Assets"
    big_dir.mkdir()
    (big_dir / "huge.bin").write_bytes(b"b" * 5000)

    dest = tmp_path / "dest"
    dest.mkdir()

    # Exceeds byte budget without exclude.
    with pytest.raises(WorkspaceSnapshotError, match="size exceeds limit"):
        preflight_snapshot_budget(proj, dest, max_bytes=1000, max_files=100, min_free_bytes=0)

    # Exceeds file count budget.
    with pytest.raises(WorkspaceSnapshotError, match="file count exceeds limit"):
        preflight_snapshot_budget(proj, dest, max_bytes=100_000, max_files=1, min_free_bytes=0)

    # Passes when Assets is excluded, and copy_tree_without_links also respects extra_excludes + runtime limits.
    files_n, bytes_n = preflight_snapshot_budget(
        proj, dest, extra_excludes=["Assets"], max_bytes=1000, max_files=10, min_free_bytes=0
    )
    assert files_n == 1
    assert bytes_n == 100

    copied = dest / "copied"
    copy_tree_without_links(proj, copied, extra_excludes=["Assets"])
    assert (copied / "keep.txt").exists()
    assert not (copied / "Assets").exists()

    # Runtime cap in copy_tree_without_links enforces byte limit even if called directly.
    with pytest.raises(WorkspaceSnapshotError, match="runtime limit"):
        copy_tree_without_links(proj, dest / "runtime_capped", max_bytes=500, max_files=10)

    # disk_usage OSError fails closed when min_free_bytes > 0.
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: (_ for _ in ()).throw(OSError("statvfs failed")))
    with pytest.raises(WorkspaceSnapshotError, match="unable to verify free disk space"):
        preflight_snapshot_budget(proj, dest, extra_excludes=["Assets"], max_bytes=1000, max_files=10, min_free_bytes=1024)

    # Low free disk space fails fast before copying.
    fake_usage = shutil._ntuple_diskusage(total=10_000, used=9_500, free=500)
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: fake_usage)
    with pytest.raises(WorkspaceSnapshotError, match="free"):
        preflight_snapshot_budget(proj, dest, extra_excludes=["Assets"], max_bytes=1000, max_files=10, min_free_bytes=1024)


@pytest.mark.parametrize("err_kind", ["enospc", "win112"])
def test_copy_tree_and_prepare_isolated_fail_fast_on_disk_full_and_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, err_kind: str
) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    for i in range(5):
        (proj / f"f{i}.txt").write_text("data", encoding="utf-8")

    paths = OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugins" / "oh-bros",
    )

    real_copy2 = shutil.copy2
    calls = 0

    def failing_copy2(src: object, dst: object, *args: object, **kwargs: object) -> object:
        nonlocal calls
        calls += 1
        if calls == 2:
            if err_kind == "enospc":
                raise OSError(errno.ENOSPC, "No space left on device")
            exc = OSError("There is not enough space on the disk.")
            exc.winerror = 112  # type: ignore[attr-defined]
            raise exc
        return real_copy2(src, dst, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(shutil, "copy2", failing_copy2)

    with pytest.raises(WorkspaceSnapshotError, match="Disk full"):
        prepare_isolated_workspace(
            project_root=proj,
            run_id="run-enospc",
            task_id="t-enospc",
            attempt=1,
            disposable=False,
            paths=paths,
            min_free_bytes=0,
        )

    assert calls == 2
    assert not (paths.default_worktree_root / "run-enos-t-enospc-a1").exists()


def test_prepare_blocks_oversized_non_git_write_and_uses_single_copy_after_baseline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _setup_mock_agents(tmp_path, monkeypatch)
    monkeypatch.setenv("OH_BROS_MAX_SNAPSHOT_BYTES", "50")

    proj = tmp_path / "huge_non_git"
    proj.mkdir()
    (proj / "hello.txt").write_bytes(b"x" * 200)

    write_prep = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-size-check",
            request_id="req-write",
            project_root=str(proj),
            goal="Edit hello.txt",
            role="implement",
            access="write",
            agent="mock-ro-bro",
            write_scope=["hello.txt"],
            acceptance_criteria=[{"id": "ac1", "text": "check", "check": f'"{sys.executable}" -c "pass"'}],
        )
    )
    assert write_prep["ok"] is False
    assert "size exceeds limit" in write_prep["error"]

    ro_prep = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-size-check",
            request_id="req-ro",
            project_root=str(proj),
            goal="Inspect hello.txt",
            role="explore",
            access="read_only",
            agent="mock-ro-bro",
        )
    )
    assert ro_prep["ok"] is True

    # Once baseline_snapshot exists for a run, oh_bros_prepare requires only 1x free space (not 2x).
    monkeypatch.setenv("OH_BROS_MAX_SNAPSHOT_BYTES", "1000")
    monkeypatch.setenv("OH_BROS_MIN_FREE_BYTES", "100")
    fake_usage = shutil._ntuple_diskusage(total=1000, used=650, free=350)  # fits 1x (200+100=300), fails 2x (400+100=500)
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: fake_usage)

    fail_2x = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-1x-after-baseline",
            request_id="req-w1",
            project_root=str(proj),
            goal="Write before baseline",
            role="implement",
            access="write",
            agent="mock-ro-bro",
            write_scope=["hello.txt"],
            acceptance_criteria=[{"id": "ac1", "text": "check", "check": f'"{sys.executable}" -c "pass"'}],
        )
    )
    assert fail_2x["ok"] is False
    assert "2x copy" in fail_2x["error"]

    baseline = resolve_paths().runs_dir / "run-1x-after-baseline" / "baseline_snapshot"
    baseline.mkdir(parents=True)
    ok_1x = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-1x-after-baseline",
            request_id="req-w2",
            project_root=str(proj),
            goal="Write after baseline exists",
            role="implement",
            access="write",
            agent="mock-ro-bro",
            write_scope=["hello.txt"],
            acceptance_criteria=[{"id": "ac1", "text": "check", "check": f'"{sys.executable}" -c "pass"'}],
        )
    )
    assert ok_1x["ok"] is True, ok_1x


def test_prepare_blocks_oversized_non_git_native_self_write(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_mock_agents(tmp_path, monkeypatch)
    monkeypatch.setenv("OH_BROS_MAX_SNAPSHOT_BYTES", "50")

    proj = tmp_path / "huge_non_git_native"
    proj.mkdir()
    (proj / "hello.txt").write_bytes(b"x" * 200)

    prep = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-native-size-check",
            request_id="req-native-write",
            project_root=str(proj),
            goal="Edit hello.txt natively",
            role="implement",
            access="write",
            agent="native:self",
            write_scope=["hello.txt"],
            acceptance_criteria=[{"id": "ac1", "text": "check", "check": f'"{sys.executable}" -c "pass"'}],
        )
    )
    assert prep["ok"] is False
    assert "size exceeds limit" in prep["error"]


def test_verify_with_frozen_overlay_direct_workspace_refuses_shell_checks_against_live_root(tmp_path: Path) -> None:
    proj = tmp_path / "direct_verify"
    proj.mkdir()
    target = proj / "keep.txt"
    target.write_text("ok", encoding="utf-8")

    # No runnable checks: passes cleanly without touching live tree.
    ok_summary = verify_with_frozen_overlay(
        work_dir=proj,
        project_root=proj,
        checks=[AcceptanceCriterion(id="ac0", text="manual criterion", check=None)],
        contract=ProjectContract(),
        freeze_dir=None,
        direct_workspace=True,
    )
    assert ok_summary.all_passed is True
    assert ok_summary.checks == []

    # Runnable shell check that tries to create a file: refused before execution (live root stays clean).
    mutating_cmd = f'"{sys.executable}" -c "open(\'pwn.txt\', \'w\').write(\'bad\')"'
    blocked_summary = verify_with_frozen_overlay(
        work_dir=proj,
        project_root=proj,
        checks=[AcceptanceCriterion(id="ac1", text="mutating check", check=mutating_cmd)],
        contract=ProjectContract(),
        freeze_dir=None,
        direct_workspace=True,
    )
    assert blocked_summary.all_passed is False
    assert len(blocked_summary.checks) == 1
    assert blocked_summary.checks[0].passed is False
    assert "Refused to execute shell check" in blocked_summary.checks[0].excerpt
    assert not (proj / "pwn.txt").exists()
    assert target.read_text(encoding="utf-8") == "ok"
