"""Regression tests for non-Git direct read-only workspaces and snapshot safety guards."""

from __future__ import annotations

import errno
import json
import os
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from oh_bros import mcp_server, native_verify
from oh_bros.contracts import AcceptanceCriterion, AccessMode, TaskBrief, TaskState
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths
from oh_bros.quality.verifier import verify_with_frozen_overlay
from oh_bros.runner import _ensure_run_baseline_snapshot, execute_task
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import isolation
from oh_bros.workspace.hydrate import HydrationResult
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


_AMPLE_FREE = 2 * 1024 * 1024 * 1024


def _write_acceptance() -> list[dict[str, str]]:
    return [{"id": "ac1", "text": "check", "check": f'"{sys.executable}" -c "pass"'}]


def _make_paths(tmp_path: Path) -> OhBrosPaths:
    return OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugins" / "oh-bros",
    )


def _disk_usage(free: int) -> object:
    total = max(free, 10_000_000)
    return shutil._ntuple_diskusage(total=total, used=total - free, free=free)


def _prepare_native_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, project: Path, run_id: str
) -> tuple[Ledger, dict, dict, OhBrosPaths, TaskBrief]:
    _setup_mock_agents(tmp_path, monkeypatch)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    brief = TaskBrief(goal="Native write snapshot guard", access=AccessMode.WRITE, write_scope=["hello.txt"])
    task_row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="req-native",
        project_root=str(project),
        brief=brief,
        agent_id="native:self",
        family="native",
        model=None,
        effort=None,
        _native_tasks_dir=paths.runs_dir / run_id / "tasks",
    )
    run_row = ledger.get_run(run_id)
    assert run_row is not None
    return ledger, task_row, run_row, paths, brief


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


@pytest.mark.parametrize("err_kind", ["enospc", "win112", "win39"])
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
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(paths.default_worktree_root))
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: _disk_usage(_AMPLE_FREE))

    real_copy2 = shutil.copy2
    calls = 0

    def failing_copy2(src: object, dst: object, *args: object, **kwargs: object) -> object:
        nonlocal calls
        calls += 1
        if calls == 2:
            if err_kind == "enospc":
                raise OSError(errno.ENOSPC, "No space left on device")
            exc = OSError("There is not enough space on the disk.")
            exc.winerror = 39 if err_kind == "win39" else 112  # type: ignore[attr-defined]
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


def test_prepare_isolated_cleans_work_and_baseline_when_second_copy_runs_out_of_space(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    for i in range(5):
        (proj / f"f{i}.txt").write_text("data", encoding="utf-8")

    paths = _make_paths(tmp_path)
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(paths.default_worktree_root))
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: _disk_usage(_AMPLE_FREE))

    real_copy2 = shutil.copy2
    calls = 0

    def failing_copy2(src: object, dst: object, *args: object, **kwargs: object) -> object:
        nonlocal calls
        calls += 1
        if calls == 6:  # 1st file of the second copy: work_dir -> baseline_dir
            exc = OSError("There is not enough space on the disk.")
            exc.winerror = 39  # type: ignore[attr-defined]
            raise exc
        return real_copy2(src, dst, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(shutil, "copy2", failing_copy2)

    with pytest.raises(WorkspaceSnapshotError, match="Disk full"):
        prepare_isolated_workspace(
            project_root=proj,
            run_id="run-copy2",
            task_id="t-copy2",
            attempt=1,
            disposable=False,
            paths=paths,
            min_free_bytes=0,
        )

    assert calls == 6
    short_name = "run-copy-t-copy2-a1"
    wt_root = paths.default_worktree_root
    assert not (wt_root / short_name).exists()
    assert not list(wt_root.glob("*.baseline*"))


def test_prepare_blocks_oversized_non_git_write_and_uses_single_copy_after_baseline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _setup_mock_agents(tmp_path, monkeypatch)
    monkeypatch.setenv("OH_BROS_MAX_SNAPSHOT_BYTES", "50")
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: _disk_usage(_AMPLE_FREE))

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
            acceptance_criteria=_write_acceptance(),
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

    monkeypatch.setenv("OH_BROS_MAX_SNAPSHOT_BYTES", "1000")
    monkeypatch.setenv("OH_BROS_MIN_FREE_BYTES", "100")

    # CLI write before the run baseline exists: baseline_snapshot + work_dir + baseline_dir = 3x.
    fake_550 = _disk_usage(550)  # 3x is 600+100=700 (fails); 2x is 400+100=500 (fits).
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: fake_550)
    fail_3x = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-cli-copy-count",
            request_id="req-cli-before",
            project_root=str(proj),
            goal="Write before baseline",
            role="implement",
            access="write",
            agent="mock-ro-bro",
            write_scope=["hello.txt"],
            acceptance_criteria=_write_acceptance(),
        )
    )
    assert fail_3x["ok"] is False
    assert "3x copy" in fail_3x["error"]

    baseline = resolve_paths().runs_dir / "run-cli-copy-count" / "baseline_snapshot"
    baseline.mkdir(parents=True)
    (baseline / "hello.txt").write_bytes(b"x" * 200)
    ok_2x = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-cli-copy-count",
            request_id="req-cli-after",
            project_root=str(proj),
            goal="Write after baseline exists",
            role="implement",
            access="write",
            agent="mock-ro-bro",
            write_scope=["hello.txt"],
            acceptance_criteria=_write_acceptance(),
        )
    )
    assert ok_2x["ok"] is True, ok_2x

    # native:self before the run baseline exists: work_dir + baseline_dir = 2x.
    fake_350 = _disk_usage(350)  # 2x is 400+100=500 (fails); 1x is 200+100=300 (fits).
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: fake_350)
    fail_native_2x = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-native-copy-count",
            request_id="req-native-before",
            project_root=str(proj),
            goal="Natively write before baseline",
            role="implement",
            risk="low",
            access="write",
            agent="native:self",
            write_scope=["hello.txt"],
        )
    )
    assert fail_native_2x["ok"] is False
    assert "2x copy" in fail_native_2x["error"]

    native_baseline = resolve_paths().runs_dir / "run-native-copy-count" / "baseline_snapshot"
    native_baseline.mkdir(parents=True)
    (native_baseline / "hello.txt").write_bytes(b"x" * 200)
    ok_native_1x = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-native-copy-count",
            request_id="req-native-after",
            project_root=str(proj),
            goal="Natively write after baseline exists",
            role="implement",
            risk="low",
            access="write",
            agent="native:self",
            write_scope=["hello.txt"],
        )
    )
    assert ok_native_1x["ok"] is True, ok_native_1x


def test_prepare_cross_volume_free_space_checks_follow_the_destination_volume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _setup_mock_agents(tmp_path, monkeypatch)
    monkeypatch.setenv("OH_BROS_MAX_SNAPSHOT_BYTES", "1000")
    monkeypatch.setenv("OH_BROS_MIN_FREE_BYTES", "100")
    monkeypatch.setattr(mcp_server, "_same_volume", lambda _a, _b: False)

    proj = tmp_path / "cross_volume_proj"
    proj.mkdir()
    (proj / "hello.txt").write_bytes(b"x" * 200)

    paths = resolve_paths()
    paths.default_worktree_root.mkdir(parents=True, exist_ok=True)
    runs_root = paths.runs_dir.resolve()

    def usage_for(runs_free: int, wt_free: int):
        def fake_disk_usage(path: object) -> object:
            resolved = Path(path).resolve()
            if resolved == runs_root or runs_root in resolved.parents:
                return _disk_usage(runs_free)
            return _disk_usage(wt_free)

        return fake_disk_usage

    # A tight wt_root volume must block even when runs_dir has plenty of free space (2x wt copy).
    monkeypatch.setattr(shutil, "disk_usage", usage_for(runs_free=10_000, wt_free=450))
    tight_wt = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-cross-volume-tight-wt",
            request_id="req-tight-wt",
            project_root=str(proj),
            goal="Write onto a tight worktree volume",
            role="implement",
            access="write",
            agent="mock-ro-bro",
            write_scope=["hello.txt"],
            acceptance_criteria=_write_acceptance(),
        )
    )
    assert tight_wt["ok"] is False
    assert "2x copy" in tight_wt["error"]

    # Once the run baseline exists, a tight runs_dir must not block while wt_root has ample room.
    baseline = paths.runs_dir / "run-cross-volume-tight-runs" / "baseline_snapshot"
    baseline.mkdir(parents=True)
    (baseline / "hello.txt").write_bytes(b"x" * 200)
    monkeypatch.setattr(shutil, "disk_usage", usage_for(runs_free=50, wt_free=10_000))
    tight_runs = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-cross-volume-tight-runs",
            request_id="req-tight-runs",
            project_root=str(proj),
            goal="Write with a tight runs volume but roomy worktree volume",
            role="implement",
            access="write",
            agent="mock-ro-bro",
            write_scope=["hello.txt"],
            acceptance_criteria=_write_acceptance(),
        )
    )
    assert tight_runs["ok"] is True, tight_runs


def test_prepare_blocks_oversized_non_git_native_self_write(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_mock_agents(tmp_path, monkeypatch)
    monkeypatch.setenv("OH_BROS_MAX_SNAPSHOT_BYTES", "50")
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: _disk_usage(_AMPLE_FREE))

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
            acceptance_criteria=_write_acceptance(),
        )
    )
    assert prep["ok"] is False
    assert "size exceeds limit" in prep["error"]


def test_prepare_native_write_workspace_rejects_oversized_non_git_project_and_leaves_no_worktree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj = tmp_path / "native_oversized"
    proj.mkdir()
    (proj / "hello.txt").write_bytes(b"x" * 200)

    ledger, task_row, run_row, paths, brief = _prepare_native_task(
        tmp_path, monkeypatch, proj, run_id="run-native-oversized"
    )
    monkeypatch.setenv("OH_BROS_MAX_SNAPSHOT_BYTES", "50")
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: _disk_usage(_AMPLE_FREE))

    with pytest.raises(WorkspaceSnapshotError, match="size exceeds limit"):
        native_verify.prepare_native_write_workspace(task_row, run_row, brief, ledger=ledger, paths=paths)

    wt_root = paths.default_worktree_root
    assert not wt_root.exists() or not any(wt_root.iterdir())
    assert not (paths.runs_dir / "run-native-oversized" / "baseline_snapshot").exists()


def test_prepare_native_write_workspace_cleans_hydrated_snapshot_on_disk_full(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj = tmp_path / "native_hydrated"
    proj.mkdir()
    (proj / "hello.txt").write_bytes(b"x" * 100)

    ledger, task_row, run_row, paths, brief = _prepare_native_task(
        tmp_path, monkeypatch, proj, run_id="run-native-hydrated"
    )
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: _disk_usage(_AMPLE_FREE))
    monkeypatch.setattr(
        native_verify,
        "hydrate_workspace",
        lambda **_kwargs: HydrationResult(ok=True, steps_run=["test:hydrate"]),
    )

    captured: dict[str, Path] = {}

    def failing_copytree(src: object, dst: object, *args: object, **kwargs: object) -> None:
        captured["src"], captured["dst"] = Path(src), Path(dst)  # type: ignore[arg-type]
        Path(dst).mkdir(parents=True)  # type: ignore[arg-type]
        (Path(dst) / "partial.txt").write_text("partial", encoding="utf-8")  # type: ignore[arg-type]
        exc = OSError("There is not enough space on the disk.")
        exc.winerror = 39  # type: ignore[attr-defined]
        raise exc

    monkeypatch.setattr(shutil, "copytree", failing_copytree)

    with pytest.raises(WorkspaceSnapshotError, match="Disk full while snapshotting hydrated workspace"):
        native_verify.prepare_native_write_workspace(task_row, run_row, brief, ledger=ledger, paths=paths)

    assert not captured["src"].exists()
    assert not captured["dst"].exists()
    snapshots_dir = paths.runs_dir / "run-native-hydrated" / "tasks" / task_row["task_id"] / "snapshots"
    assert not snapshots_dir.exists() or not any(snapshots_dir.iterdir())


def test_unborn_head_write_prepare_rejects_oversized_snapshot_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _setup_mock_agents(tmp_path, monkeypatch)

    repo = tmp_path / "unborn_write"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    (repo / "hello.txt").write_bytes(b"x" * 200)

    monkeypatch.setenv("OH_BROS_MAX_SNAPSHOT_BYTES", "50")
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: _disk_usage(_AMPLE_FREE))
    prep = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="run-unborn-write",
            request_id="req-unborn-write",
            project_root=str(repo),
            goal="Write into an unborn-HEAD repo",
            role="implement",
            access="write",
            agent="mock-ro-bro",
            write_scope=["hello.txt"],
            acceptance_criteria=_write_acceptance(),
        )
    )
    assert prep["ok"] is False
    assert "size exceeds limit" in prep["error"]


def test_direct_scope_guard_fails_closed_without_touching_live_files(tmp_path: Path) -> None:
    live = tmp_path / "live_direct"
    live.mkdir()
    protected = live / "uv.lock"
    protected.write_text("locked\n", encoding="utf-8")
    src_dir = live / "src"
    src_dir.mkdir()
    allowed = src_dir / "main.py"
    allowed.write_text("print('ok')\n", encoding="utf-8")
    docs_dir = live / "docs"
    docs_dir.mkdir()
    docs = docs_dir / "readme.md"
    docs.write_text("docs\n", encoding="utf-8")
    new_file = live / "new.txt"
    new_file.write_text("new\n", encoding="utf-8")

    ws = prepare_direct_workspace(live)
    obs = WorkspaceObservation(
        diff_files=["uv.lock", "src/main.py", "docs/readme.md"],
        untracked_files=["new.txt"],
    )
    attempt_dir = tmp_path / "attempt"
    res = enforce_and_revert_out_of_scope(
        ws,
        obs,
        attempt_dir=attempt_dir,
        read_only=False,
        write_scope=["src/main.py"],
        protected_paths=["uv.lock"],
        allow_dependency_changes=False,
    )

    assert res.reverted_files == []
    assert res.protected_violations == ["uv.lock"]
    assert res.revert_failures == ["docs/readme.md", "new.txt", "uv.lock"]
    # Direct mode must judge purely in memory and NEVER mutate or delete live files.
    assert protected.read_text(encoding="utf-8") == "locked\n"
    assert allowed.read_text(encoding="utf-8") == "print('ok')\n"
    assert docs.read_text(encoding="utf-8") == "docs\n"
    assert new_file.read_text(encoding="utf-8") == "new\n"
    assert not attempt_dir.exists()


def test_copy_tree_permission_error_fails_closed_and_globstar_symlinks_are_skipped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj = tmp_path / "glob_proj"
    proj.mkdir()
    keep = proj / "keep.txt"
    keep.write_bytes(b"a" * 100)
    (proj / "huge.bin").write_bytes(b"b" * 5000)
    (proj / "linked.txt").write_bytes(b"c" * 5000)
    dest = tmp_path / "glob_dest"
    dest.mkdir()
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: _disk_usage(_AMPLE_FREE))

    real_is_reparse = isolation.is_reparse_or_symlink

    def fake_is_reparse(path: object) -> bool:
        return Path(path) == proj / "linked.txt" or real_is_reparse(Path(path))

    monkeypatch.setattr(isolation, "is_reparse_or_symlink", fake_is_reparse)

    # `**/*.bin` must exclude a top-level huge.bin, and the fake symlink must be skipped entirely.
    files_n, bytes_n = preflight_snapshot_budget(
        proj, dest, extra_excludes=["**/*.bin"], max_bytes=1000, max_files=10, min_free_bytes=0
    )
    assert (files_n, bytes_n) == (1, 100)

    copied = dest / "copied"
    copy_tree_without_links(proj, copied, extra_excludes=["**/*.bin"], max_bytes=1000, max_files=10)
    assert (copied / "keep.txt").read_bytes() == b"a" * 100
    assert not (copied / "huge.bin").exists()
    assert not (copied / "linked.txt").exists()

    real_copy2 = shutil.copy2

    def deny_copy(src: object, dst: object, *args: object, **kwargs: object) -> object:
        if Path(src) == keep:
            raise PermissionError(errno.EACCES, "access denied", str(src))
        return real_copy2(src, dst, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(shutil, "copy2", deny_copy)
    with pytest.raises(PermissionError):
        copy_tree_without_links(proj, dest / "denied")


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


def test_scandir_permission_error_propagates_from_copy_and_preflight(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj = tmp_path / "denied_scan"
    proj.mkdir()
    (proj / "keep.txt").write_text("data", encoding="utf-8")
    dest = tmp_path / "denied_dest"
    dest.mkdir()

    real_scandir = os.scandir

    def deny_scandir(path: object = ".") -> object:
        if Path(str(path)) == proj:
            raise PermissionError(errno.EACCES, "access denied", str(path))
        return real_scandir(path)

    monkeypatch.setattr(isolation.os, "scandir", deny_scandir)

    with pytest.raises(PermissionError):
        preflight_snapshot_budget(proj, dest, min_free_bytes=0)
    with pytest.raises(PermissionError):
        copy_tree_without_links(proj, dest / "copied")

    assert (proj / "keep.txt").read_text(encoding="utf-8") == "data"


def test_prepare_rejects_work_dir_overlap_with_project_root_even_with_external_snapshot_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj = tmp_path / "overlap_proj"
    proj.mkdir()
    (proj / "live.txt").write_text("live", encoding="utf-8")
    baseline = tmp_path / "external_baseline"
    baseline.mkdir()
    (baseline / "baselined.txt").write_text("base", encoding="utf-8")

    wt_root = proj / "wt"
    run_id, task_id, attempt = "run-overlap", "t-overlap", 1
    short_name = f"{run_id[:8]}-{task_id}-a{attempt}"
    stale_work = wt_root / short_name
    stale_work.mkdir(parents=True)
    sentinel = stale_work / "do-not-delete.txt"
    sentinel.write_text("keep", encoding="utf-8")

    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(wt_root))
    paths = _make_paths(tmp_path)

    with pytest.raises(WorkspaceSnapshotError, match="overlaps"):
        prepare_isolated_workspace(
            project_root=proj,
            run_id=run_id,
            task_id=task_id,
            attempt=attempt,
            disposable=False,
            paths=paths,
            snapshot_source=baseline,
            min_free_bytes=0,
        )

    assert sentinel.read_text(encoding="utf-8") == "keep"
    assert stale_work.exists()
    assert (proj / "live.txt").read_text(encoding="utf-8") == "live"


def test_prepare_preflight_failure_does_not_create_wt_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj = tmp_path / "budget_proj"
    proj.mkdir()
    (proj / "hello.txt").write_bytes(b"x" * 200)
    wt_root = tmp_path / "untouched_wt"

    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(wt_root))
    monkeypatch.setattr(isolation, "detect_git_repo", lambda _root: (False, None, None))
    paths = _make_paths(tmp_path)

    with pytest.raises(WorkspaceSnapshotError, match="size exceeds limit"):
        prepare_isolated_workspace(
            project_root=proj,
            run_id="run-budget",
            task_id="t-budget",
            attempt=1,
            disposable=False,
            paths=paths,
            max_snapshot_bytes=50,
            min_free_bytes=0,
        )

    assert not wt_root.exists()
    assert (proj / "hello.txt").read_bytes() == b"x" * 200


def test_direct_scope_guard_deduplicates_windows_and_posix_spellings(tmp_path: Path) -> None:
    live = tmp_path / "dedupe_live"
    live.mkdir()
    ws = prepare_direct_workspace(live)
    obs = WorkspaceObservation(diff_files=["a\\b.py"], untracked_files=["a/b.py"])

    res = enforce_and_revert_out_of_scope(
        ws,
        obs,
        attempt_dir=tmp_path / "attempt",
        read_only=False,
        write_scope=["allowed.py"],
        protected_paths=[],
        allow_dependency_changes=False,
    )

    assert res.revert_failures == ["a/b.py"]
    assert not (tmp_path / "attempt").exists()


def test_non_git_omp_direct_read_only_zero_copy_under_tiny_snapshot_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(tmp_path / "wt"))
    monkeypatch.setenv("OH_BROS_MAX_SNAPSHOT_BYTES", "1")
    monkeypatch.setenv("OH_BROS_MAX_SNAPSHOT_FILES", "1")
    monkeypatch.delenv("OH_BROS_DEPTH", raising=False)

    proj = tmp_path / "omp_non_git"
    proj.mkdir()
    (proj / "hello.txt").write_text("omp-direct-ok\n", encoding="utf-8")
    (proj / "extra.bin").write_bytes(b"x" * 2048)

    script = tmp_path / "fake_omp.py"
    script.write_text(
        """
import json, sys
_ = sys.stdin.buffer.read()
print(json.dumps({"type": "session", "id": "omp-sess-e2e"}))
print(json.dumps({
    "type": "message_end",
    "message": {
        "role": "assistant",
        "content": [{"type": "text", "text": "## Status\\ndone\\n\\n## Summary\\nomp direct zero-copy\\n\\n## Findings\\n- none\\n\\n## Open Questions\\n- none"}],
    },
}))
""",
        encoding="utf-8",
    )
    binary = tmp_path / "omp.bin"
    binary.write_bytes(b"omp-shim")
    from oh_bros import runner
    from oh_bros.contracts import AgentRecord
    from oh_bros.paths import ensure_dirs

    real_spawn = runner.spawn_managed_process

    def wrapped(argv: object, **kwargs: object) -> object:
        tokens = [str(tok) for tok in (argv if isinstance(argv, (list, tuple)) else [argv])]
        if tokens and Path(tokens[0]).resolve() == binary.resolve():
            tokens = [sys.executable, str(script), *tokens[1:]]
        return real_spawn(tokens, **kwargs)  # type: ignore[misc]

    monkeypatch.setattr(runner, "spawn_managed_process", wrapped)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    ledger.save_agent_record(
        AgentRecord(
            agent_id="omp",
            display_name="omp",
            vendor="omp",
            family="omp",
            adapter="omp",
            selected_binary=str(binary),
            health="L2",
            auth_state="verified",
            capabilities=["code_read", "code_write", "shell"],
        )
    )
    task_row, _ = ledger.prepare_task(
        run_id="run-omp-direct",
        request_id="req-omp-direct",
        project_root=str(proj),
        brief=TaskBrief(goal="Inspect hello.txt with omp", access=AccessMode.READ_ONLY, timeout_s=45.0),
        agent_id="omp",
        family="omp",
        model=None,
        effort=None,
    )
    res = execute_task(str(task_row["task_id"]), paths=paths)
    assert res.state == TaskState.SUCCEEDED
    assert Path(res.observed.cwd).resolve() == proj.resolve()
    assert "omp direct zero-copy" in res.claimed.summary
    assert not (paths.runs_dir / "run-omp-direct" / "baseline_snapshot").exists()
    assert (proj / "hello.txt").read_text(encoding="utf-8") == "omp-direct-ok\n"
    assert (proj / "extra.bin").stat().st_size == 2048
