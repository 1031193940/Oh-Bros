"""Executable contracts for T1B-3 (docs/dev/v0.3-wave1b-contracts.md)."""

from __future__ import annotations

import errno
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
from unittest.mock import Mock

import pytest

from oh_bros.contracts import AcceptanceCriterion
from oh_bros.quality import baseline, verifier
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import hydrate, isolation, worktree_pool
from oh_bros.workspace.project_contract import HydrationConfig, ProjectContract


def put(path, data=b"fixture"):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def directory_link(link, target):
    link.parent.mkdir(parents=True, exist_ok=True)
    if os.name == "nt":
        import _winapi

        _winapi.CreateJunction(str(target), str(link))
    else:
        link.symlink_to(target, target_is_directory=True)


def model_link(monkeypatch, module, link, targets):
    """Expose link metadata for one ordinary entry without requiring Windows symlink rights."""
    detect, readlink = module.is_reparse_or_symlink, os.readlink
    monkeypatch.setattr(module, "is_reparse_or_symlink", lambda p: Path(p) == link or detect(p))
    monkeypatch.setattr(os, "readlink", lambda p, **kw: targets[0] if Path(p) == link else readlink(p, **kw))


def git(root, *args, data=None):
    return subprocess.run(["git", *args], cwd=root, input=data, capture_output=True, check=True).stdout.strip()


@pytest.fixture
def repo(tmp_path, monkeypatch):
    # A developer's global excludes, hooks or signing settings must not change the fixture.
    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR", "GIT_CONFIG_COUNT"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    root = tmp_path / "repo"
    git(tmp_path, "init", "--template=", str(root))
    git(root, "config", "user.email", "worker@example.invalid")
    git(root, "config", "user.name", "Test Worker")
    put(root / "config/app.toml")
    git(root, "add", "config/app.toml")
    git(root, "commit", "-m", "initial")
    return root


# AC1B-3.1
@pytest.mark.parametrize(("observed", "recorded"), [
    (r"\\?\C:\build\deps", "C:/build/deps"),
    (r"\\?\UNC\build\share\deps", "//build/share/deps"),
    (r"\??\uNc\build\share\deps", "//build/share/deps"),
    (r"\??\C:\build\deps", "C:/build/deps"),
    (r"..\vendor\deps", "../vendor/deps"),
])
def test_scan_link_target_spelling(tmp_path, monkeypatch, observed, recorded):
    link = put(tmp_path / "tracked")
    model_link(monkeypatch, isolation, link, [observed])
    monkeypatch.setattr(isolation, "IS_WINDOWS", True)
    assert isolation.scan_reparse_points(tmp_path, allowed_targets={"tracked": recorded.swapcase()}) == []
    monkeypatch.setattr(isolation, "IS_WINDOWS", False)
    assert isolation.scan_reparse_points(tmp_path, allowed_targets={"tracked": recorded}) == ["tracked"]
    assert isolation.scan_reparse_points(tmp_path, allowed_targets={"tracked": observed}) == []


def test_observe_checks_committed_link_and_hydration_targets(repo, monkeypatch):
    link = put(repo / "tracked", b"deps/original")
    targets = ["deps/original"]
    model_link(monkeypatch, isolation, link, targets)
    # Store a genuine 120000 entry, even on hosts that check out symlinks as regular files.
    def stage(target):
        oid = git(repo, "hash-object", "-w", "--stdin", data=target.encode()).decode()
        git(repo, "update-index", "--add", "--cacheinfo", f"120000,{oid},tracked")

    stage(targets[0])
    git(repo, "commit", "-m", "tracked link")
    head = git(repo, "rev-parse", "HEAD").decode()
    stage("deps/changed")  # comparing with the mutable index would bless the wrong target
    run_git = isolation._run_git
    monkeypatch.setattr(isolation, "_run_git", lambda cwd, args, **kw: run_git(cwd, ["-c", "core.symlinks=false", *args], **kw))
    directory_link(repo / "node_modules", repo / "config")
    ws = isolation.PreparedWorkspace("git_worktree", repo, repo, base_commit=head)
    ws.allowed_reparse_targets["node_modules"] = str(repo / "config")
    def violations():
        return isolation.observe_workspace_changes(ws, read_only=False, write_scope=[]).reparse_violations

    assert violations() == []
    targets[0] = "deps/changed"
    assert violations() == ["tracked"]


@pytest.mark.parametrize("rel", [".venv", "node_modules", ".oh-bros-cargo-target"])
def test_environment_root_link_requires_authorization(tmp_path, rel):
    root, target = tmp_path / "work", tmp_path / "cache"
    target.mkdir()
    directory_link(root / rel, target)
    assert isolation.scan_reparse_points(root) == [rel]
    assert isolation.scan_reparse_points(root, {rel}) == []
    targets = {rel: str(target)}
    assert isolation.scan_reparse_points(root, allowed_targets=targets) == []
    hydrate.remove_entry(root / rel)
    (tmp_path / "cache2").mkdir()
    directory_link(root / rel, tmp_path / "cache2")
    assert isolation.scan_reparse_points(root, {rel}, allowed_targets=targets) == [rel]


def test_hydration_records_links_and_scan_distinguishes_new_links(tmp_path):
    root, source, outside = tmp_path / "work", tmp_path / "source", tmp_path / "cache"
    inside = root / "lib"
    for directory in (inside, source, outside):
        directory.mkdir(parents=True)
    recorded = [f"{env}/existing" for env in (".venv", "node_modules", ".oh-bros-cargo-target")]
    for rel in recorded:
        directory_link(root / rel, outside)
    result = hydrate.hydrate_workspace(project_root=source, work_dir=root, read_only=False, attempt_dir=tmp_path / "a1")
    targets = result.allowed_reparse_targets
    assert result.ok and set(recorded) <= targets.keys()
    assert isolation.scan_reparse_points(root, allowed_targets=targets) == []
    directory_link(root / "node_modules/internal", inside)
    directory_link(root / "node_modules/new", outside)
    assert set(isolation.scan_reparse_points(root)) == {*recorded, "node_modules/new"}
    assert set(isolation.scan_reparse_points(root, allowed_targets=targets)) == {"node_modules/internal", "node_modules/new"}


def test_readonly_node_cache_identity_survives_hydration(tmp_path):
    source, root = tmp_path / "source", tmp_path / "work"
    put(source / "node_modules/package/index.js")
    root.mkdir()
    result = hydrate.hydrate_workspace(project_root=source, work_dir=root, read_only=True, attempt_dir=tmp_path / "a1")
    assert result.ok and "node_modules" in result.allowed_reparse_targets
    assert isolation.scan_reparse_points(root, allowed_targets=result.allowed_reparse_targets) == []


@pytest.mark.parametrize("entry", ["prepare", "acquire"])
def test_cold_worktree_preserves_git_config(repo, tmp_path, monkeypatch, entry):
    git(repo, "config", "core.longpaths", "false")
    config = repo / ".git/config"
    before = hashlib.sha256(config.read_bytes()).digest()
    module = isolation if entry == "prepare" else worktree_pool
    monkeypatch.setattr(module, "_run_git", Mock(wraps=module._run_git))
    if entry == "prepare":
        ws = isolation.prepare_isolated_workspace(project_root=repo, run_id="run", task_id="t", attempt=1, disposable=True)
        assert ws.mode == "git_worktree"
        dest = ws.work_dir
    else:
        dest, pooled = worktree_pool.WorktreePool().acquire(
            repo_root=repo, base_commit=git(repo, "rev-parse", "HEAD").decode(), target_dir=tmp_path / "cold")
        assert not pooled
    assert (dest / "config/app.toml").is_file()
    assert hashlib.sha256(config.read_bytes()).digest() == before
    if os.name == "nt":
        assert any(c.args[1][:4] == ["-c", "core.longpaths=true", "worktree", "add"] for c in module._run_git.call_args_list)


def test_untracked_cargo_artifacts_are_excluded(repo, tmp_path):
    put(repo / ".oh-bros-cargo-target/debug/artifact")
    put(repo / "untracked.txt")
    ws = isolation.PreparedWorkspace("git_worktree", repo, repo, base_commit=git(repo, "rev-parse", "HEAD").decode())
    obs = isolation.observe_workspace_changes(ws, read_only=True, write_scope=[])
    for env in (".venv", "node_modules", "__pycache__"):
        put(repo / env / "artifact")
    hashes = isolation.snapshot_directory_hashes(repo)
    isolation.copy_tree_without_links(repo, tmp_path / "snapshot")
    assert obs.untracked_files == obs.scope_violations == ["untracked.txt"]
    assert set(hashes) == {"config/app.toml", "untracked.txt"}
    assert not (tmp_path / "snapshot/.oh-bros-cargo-target").exists()


# AC1B-3.2
@pytest.mark.parametrize("read_only", [False, True])
def test_custom_mode_only_runs_custom_commands_and_copies_allowlist(tmp_path, monkeypatch, read_only):
    source, root, attempt = tmp_path / "source", tmp_path / "work", tmp_path / "a1"
    for name in ("uv.lock", "pyproject.toml", "package-lock.json", "Cargo.toml"):
        put(root / name)
    put(source / "node_modules/package.json")
    put(source / ".env.local")
    cfg = HydrationConfig(mode="custom", custom_commands=["echo first", "echo second"])
    cfg.python.verify_editable_root = False
    contract = ProjectContract(hydration=cfg, env_files_copy_allowlist=[".env.local"])
    monkeypatch.setattr(shutil, "which", lambda name: name)
    monkeypatch.setattr(hydrate, "_run_cmd", Mock(return_value=subprocess.CompletedProcess([], 0, "", "")))
    result = hydrate.hydrate_workspace(project_root=source, work_dir=root, read_only=read_only, attempt_dir=attempt, contract=contract)
    assert result.ok and not os.path.lexists(root / "node_modules")
    assert [c.args[0] for c in hydrate._run_cmd.call_args_list] == [hydrate.build_shell_invocation(cmd) for cmd in cfg.custom_commands]
    assert result.steps_run == [f"custom:{cmd}" for cmd in cfg.custom_commands]
    assert "CARGO_TARGET_DIR" not in result.extra_env
    assert (root / ".env.local").read_bytes() == (source / ".env.local").read_bytes()
    manifest = json.loads((attempt / "hydration_manifest.json").read_text(encoding="utf-8"))
    assert manifest["steps_run"] == result.steps_run
    assert manifest["copied_env_files"] == result.copied_env_files == [".env.local"]


@pytest.mark.parametrize("use_git", [True, False], ids=["git-index", "prior-manifest"])
def test_resume_only_reports_eligible_matching_env_files(tmp_path, repo, use_git):
    source = repo if use_git else tmp_path / "source"
    root = tmp_path / "work"
    if use_git:
        git(repo, "worktree", "add", "--detach", str(root), "HEAD")
    else:
        put(source / "config/app.toml")
        put(root / "config/app.toml")  # same bytes but never copied by hydration
    put(source / ".env.local")
    put(source / ".env.changed")
    contract = ProjectContract(env_files_copy_allowlist=[".env.local", ".env.changed", "config/app.toml"])
    def attempt(n):
        return hydrate.hydrate_workspace(project_root=source, work_dir=root, read_only=False,
                                        attempt_dir=tmp_path / "task" / f"a{n}", contract=contract)

    first = attempt(1)
    assert first.ok and set(first.copied_env_files) == {".env.local", ".env.changed"}
    if use_git:  # A stale manifest cannot override the actual Git index in either direction.
        manifest = json.loads(first.manifest_path.read_text(encoding="utf-8"))
        manifest["copied_env_files"] = ["config/app.toml"]
        first.manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    put(root / ".env.changed", b"local edit")
    second = attempt(2)
    assert second.ok and second.copied_env_files == [".env.local"]
    assert (root / ".env.changed").read_bytes() == b"local edit"


# AC1B-3.3
@pytest.fixture
def pool_setup(tmp_path, monkeypatch):
    repo, bucket = put(tmp_path / "repo/source.txt").parent, tmp_path / "pool/bucket"
    pool = worktree_pool.WorktreePool()
    pool.max_pool = 1
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    monkeypatch.setattr(pool, "_reset_pooled_worktree", lambda *a: True)
    monkeypatch.setattr(pool, "_destroy_worktree", lambda repo, slot: shutil.rmtree(slot))

    def move(repo, args):
        assert args[:2] == ["worktree", "move"]
        Path(args[2]).rename(args[3])
        assert sum(name.startswith("slot-") for name in os.listdir(bucket)) <= pool.max_pool
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(worktree_pool, "_run_git", move)
    return pool, repo, bucket


@pytest.mark.parametrize("cleanup_error", [False, True])
def test_release_keeps_slot_locked_through_venv_removal(pool_setup, tmp_path, monkeypatch, cleanup_error):
    pool, repo, bucket = pool_setup
    work = tmp_path / "fresh"
    put(work / ".venv/marker")
    move, rmtree = worktree_pool._run_git, shutil.rmtree
    observations = []

    def locked(slot):
        return pool._lock_is_live(pool._lock_path(bucket, slot))

    def before_move(repo, args):
        observations.append(("before move", locked(Path(args[-1]))))
        return move(repo, args)

    def during_cleanup(path, *args, **kw):
        if Path(path).name == ".venv":
            observations.append(("removing", locked(Path(path).parent)))
            if cleanup_error:
                raise OSError("simulated cleanup failure")
            rmtree(path, *args, **kw)
            observations.append(("removed", locked(Path(path).parent)))
        else:
            rmtree(path, *args, **kw)

    monkeypatch.setattr(worktree_pool, "_run_git", before_move)
    monkeypatch.setattr(shutil, "rmtree", during_cleanup)
    pool.release(repo_root=repo, work_dir=work, base_commit="base")
    expected = [("before move", True), ("removing", True)]
    assert observations == (expected if cleanup_error else [*expected, ("removed", True)])
    assert len(list(bucket.glob("slot-*"))) == (0 if cleanup_error else 1)
    assert not list(pool._locks_dir(bucket).glob("*.lock"))


def test_concurrent_releases_respect_capacity_under_bucket_mutex(pool_setup, tmp_path, monkeypatch):
    pool, repo, bucket = pool_setup
    unlocked_scans = threading.Barrier(2)
    local = threading.local()
    mutex, iterdir = pool._bucket_mutex, Path.iterdir

    @contextmanager
    def tracked_mutex(path):
        with mutex(path):
            local.locked = True
            try:
                yield
            finally:
                local.locked = False

    def list_entries(path):
        entries = list(iterdir(path))
        if path == bucket and not getattr(local, "locked", False):
            # Both unfenced capacity reads see the same empty bucket before either can move.
            unlocked_scans.wait(timeout=10)
        return iter(entries)

    monkeypatch.setattr(pool, "_bucket_mutex", tracked_mutex)
    monkeypatch.setattr(Path, "iterdir", list_entries)
    slots = [tmp_path / "one", tmp_path / "two"]
    for slot in slots:
        slot.mkdir()
    with ThreadPoolExecutor(2) as workers:
        list(workers.map(lambda p: pool.release(repo_root=repo, work_dir=p, base_commit="base"), slots))
    assert len([p for p in iterdir(bucket) if p.is_dir() and p != pool._locks_dir(bucket)]) == 1
    assert not any(slot.exists() for slot in slots)


# AC1B-3.4
@pytest.mark.parametrize("output", [
    "\x1b[31mFAILED\x1b[0m tests/test_a.py::test_x",
    "\x1b[?25l\x1b[2KFAILED \x1b[1;31mtests/test_a.py::test_x\x1b[0m\x1b[?25h",
    "\x1b[0 qFAILED tests/test_a.py::test_x",
])
def test_parse_csi_decorated_pytest_failure(output):
    assert baseline.parse_failed_test_cases(output) == ["tests/test_a.py::test_x"]


@pytest.fixture
def baseline_args(tmp_path):
    root = put(tmp_path / "project/source.txt").parent
    return dict(project_root=root, baseline_cwd=root, base_commit=None, contract=ProjectContract(),
                checks=[AcceptanceCriterion(id="unit", text="unit tests", check="unit")])


def test_concurrent_cache_misses_share_one_sqlite_guarded_run(tmp_path, monkeypatch, baseline_args):
    db = tmp_path / "state/ledger.sqlite"
    ledgers = [Ledger(db), Ledger(db)]
    lock_dir = db.parent / "workspace_locks"
    misses = threading.Barrier(2)
    get = Ledger.get_baseline

    def concurrent_get(self, **key):
        value = get(self, **key)
        if value is None and not list(lock_dir.glob("baseline-*.sqlite")):
            # Synchronize optimistic misses; a lookup already inside the SQLite lock must never wait.
            misses.wait(timeout=10)
        return value

    lock_observations = []
    def command(*args, **kw):
        locks = list(lock_dir.glob("baseline-*.sqlite"))
        lock_observations.append(len(locks))
        for lock in locks:
            with closing(sqlite3.connect(lock, timeout=0)) as contender:
                with pytest.raises(sqlite3.OperationalError, match="locked"):
                    contender.execute("BEGIN IMMEDIATE")
        return 0, "one run", []

    monkeypatch.setattr(Ledger, "get_baseline", concurrent_get)
    monkeypatch.setattr(baseline, "run_trusted_check_command", command)
    with ThreadPoolExecutor(2) as workers:
        results = list(workers.map(lambda ledger: baseline.ensure_baseline(ledger=ledger, **baseline_args), ledgers))
    assert sorted(results, key=lambda row: row["unit"]["cache_hit"]) == [
        {"unit": {"exit_code": 0, "failed_cases": [], "excerpt": "one run", "cache_hit": hit}}
        for hit in (False, True)
    ]
    assert lock_observations == [1]  # one invocation, with one locked SQLite database


@pytest.mark.parametrize("rc", [124, 127], ids=["timeout", "launch-failure"])
def test_transient_baseline_is_retried(tmp_path, monkeypatch, baseline_args, rc):
    ledger = Ledger(tmp_path / "state/ledger.sqlite")
    run = Mock(side_effect=[(rc, "temporary failure", []), (0, "recovered", [])])
    monkeypatch.setattr(baseline, "run_trusted_check_command", run)
    results = [baseline.ensure_baseline(ledger=ledger, **baseline_args)["unit"]["exit_code"] for _ in range(3)]
    assert results == [rc, 0, 0] and run.call_count == 2


# AC1B-3.5
@pytest.mark.parametrize("placement", ["added", "replaced"])
@pytest.mark.parametrize("kind", ["directory", "dangling-directory", "file"])
def test_cross_volume_frozen_overlay_preserves_links(tmp_path, monkeypatch, placement, kind):
    work, outside = tmp_path / "pool/bucket/slot-1", tmp_path / "outside"
    rel = "tests/test_a.py" if placement == "replaced" else "tests/added"
    frozen_file = put(work / "tests/test_a.py", b"original")
    freeze = verifier.freeze_test_paths(source_root=work, run_dir=tmp_path / "run", frozen_paths=["tests/"])
    assert freeze is not None
    if placement == "replaced":
        frozen_file.unlink()
    link = work / rel
    sentinel = put(outside / "sentinel", b"unchanged")
    target = sentinel if kind == "file" else outside / "directory"
    if kind == "file" and os.name == "nt":
        put(link, b"modeled Windows file symlink")
        model_link(monkeypatch, verifier, link, [str(target)])
    elif kind == "file":
        link.symlink_to(os.path.relpath(target, link.parent))
    else:
        target.mkdir()
        directory_link(link, target)
        if kind == "dangling-directory":
            target.rmdir()
        else:
            sentinel = put(target / "payload", b"unchanged")

    original_target, original_inode = os.readlink(link), link.lstat().st_ino
    replace, move = os.replace, shutil.move
    forced = []
    def cross_volume(src, dst, *a, **kw):
        if Path(src) == link:
            assert Path(dst).drive == work.drive and not Path(dst).is_relative_to(tmp_path / "pool")
            forced.append(link)
            raise OSError(errno.EXDEV, "simulated cross-device move")
        return replace(src, dst, *a, **kw)

    def safe_move(src, dst, *a, **kw):
        if Path(src) == link or verifier.is_reparse_or_symlink(Path(src)):
            pytest.fail("shutil.move received a link")
        return move(src, dst, *a, **kw)

    def check(*a, **kw):
        if placement == "added":
            assert not os.path.lexists(link)
        else:
            assert not verifier.is_reparse_or_symlink(link) and link.read_bytes() == b"original"
        assert sentinel.read_bytes() == b"unchanged"
        return 0, "", []

    monkeypatch.setattr(os, "replace", cross_volume)
    monkeypatch.setattr(shutil, "move", safe_move)
    monkeypatch.setattr(verifier, "run_trusted_check_command", Mock(side_effect=check))
    summary = verifier.verify_with_frozen_overlay(
        work_dir=work, project_root=work, contract=ProjectContract(), freeze_dir=freeze,
        checks=[AcceptanceCriterion(id="unit", text="frozen bytes", check="unit")])
    assert forced and os.path.lexists(link) and verifier.is_reparse_or_symlink(link)
    assert os.readlink(link) == original_target
    assert sentinel.read_bytes() == b"unchanged"
    if os.name == "nt" and kind != "directory":
        assert link.lstat().st_ino == original_inode and summary.overlay_errors and summary.checks[0].passed is False
        verifier.run_trusted_check_command.assert_not_called()
        if kind == "file":
            assert link.read_bytes() == b"modeled Windows file symlink"
        else:
            assert link.is_junction() and not target.exists()
    else:
        assert not summary.overlay_errors and summary.checks[0].passed is True
        verifier.run_trusted_check_command.assert_called_once()
        if os.name == "nt":
            assert link.is_junction() and (link / "payload").read_bytes() == b"unchanged"


@pytest.mark.parametrize("pattern", ["/tests/", "tests/**/test_*.py"])
def test_freeze_captures_top_level_test(tmp_path, pattern):
    source = tmp_path / "project"
    put(source / "tests/test_a.py")
    put(source / "src/test_a.py")
    freeze = verifier.freeze_test_paths(source_root=source, run_dir=tmp_path / "run", frozen_paths=[pattern])
    assert freeze == tmp_path / "run/frozen_tests"
    assert (freeze / "files/tests/test_a.py").read_bytes() == b"fixture"
    assert set(json.loads((freeze / "manifest.json").read_text(encoding="utf-8"))["files"]) == {"tests/test_a.py"}


def test_freeze_dir_keys_commit_and_sorted_patterns(tmp_path):
    source, run = tmp_path / "work", tmp_path / "run"
    patterns = ["tests/", "spec/"]
    resolve = verifier.resolve_freeze_dir
    assert resolve(run, base_commit=None) is None
    assert resolve(run, base_commit=None, frozen_paths=patterns) == run / "frozen_tests"
    dirs = []
    for commit in ("aaa", "bbb"):
        put(source / "tests/test_a.py", commit.encode())
        dest = verifier.freeze_test_paths(source_root=source, run_dir=run, frozen_paths=patterns, base_commit=commit)
        assert dest == resolve(run, base_commit=commit, frozen_paths=list(reversed(patterns)))
        assert dest != resolve(run, base_commit=commit, frozen_paths=["tests/"])
        assert dest.parent == run / "frozen_tests" and len(bytes.fromhex(dest.name)) == 8
        dirs.append(dest)
    assert dirs[0] != dirs[1]
    assert [(d / "files/tests/test_a.py").read_bytes() for d in dirs] == [b"aaa", b"bbb"]


@pytest.mark.parametrize(("check_id", "rc", "passed"), [
    ("spec-t1b3", 1, False), ("specification", 1, False), ("spec-t1b3", 0, True), ("unit", 1, True),
])
def test_spec_checks_require_literal_success(tmp_path, monkeypatch, check_id, rc, passed):
    case = "tests/test_a.py::test_x"
    result = (rc, f"FAILED {case}", [case]) if rc else (0, "", [])
    monkeypatch.setattr(verifier, "run_trusted_check_command", Mock(return_value=result))
    summary = verifier.verify_with_frozen_overlay(
        work_dir=tmp_path, project_root=tmp_path, contract=ProjectContract(),
        checks=[AcceptanceCriterion(id=check_id, text="run tests", check="unit")],
        baseline_map={check_id: {"exit_code": 1, "failed_cases": [case]}})
    assert summary.checks[0].exit_code == rc
    assert summary.checks[0].passed is passed and summary.all_passed is passed
