"""Phase 1 Track-A review regressions: one executable counterexample per Codex finding.

Covers worktree_pool ownership/generation + cleanup drain, hydrate venv/python-version stamp
integrity, context_pack TOCTOU-safe reads + dirty worktree cache keys, ledger FIFO/writer fencing,
and strict auto-handoff verification.
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from oh_bros.contracts import AccessMode, TaskBrief, TaskRole
from oh_bros.paths import resolve_paths
from oh_bros.storage import sqlite_ledger
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger
from oh_bros.workspace import context_pack, hydrate, worktree_pool
from oh_bros.workspace.project_contract import ProjectContract

RUN = "review-a"


def put(root: Path, rel: str, body: str | bytes) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(body, bytes):
        path.write_bytes(body)
    else:
        path.write_text(body, encoding="utf-8")
    return path


def sql_rows(db: Path, query: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    conn = sqlite3.connect(str(db))
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(query, params).fetchall()]
    finally:
        conn.close()


def sql_exec(db: Path, query: str, params: tuple[Any, ...] = ()) -> None:
    conn = sqlite3.connect(str(db))
    try:
        conn.execute(query, params)
        conn.commit()
    finally:
        conn.close()


def make_ledger(tmp_path: Path) -> Ledger:
    return Ledger(tmp_path / "review.db")


def prep(
    ledger: Ledger,
    repo: Path,
    name: str,
    *,
    access: AccessMode = AccessMode.WRITE,
    write_scope: list[str] | None = None,
    role: TaskRole = TaskRole.IMPLEMENT,
) -> str:
    brief = TaskBrief(
        role=role,
        goal=name,
        access=access,
        write_scope=list(write_scope) if write_scope is not None else (
            ["src/a.py"] if access == AccessMode.WRITE else []
        ),
    )
    row, created = ledger.prepare_task(
        run_id=RUN,
        request_id=name,
        project_root=str(repo),
        brief=brief,
        agent_id="codex",
        family="codex",
        model=None,
        effort=None,
    )
    assert created is True
    return str(row["task_id"])


# ── Finding 1: `release` ownership / generation verification ────────────────


def make_pool(bucket: Path, monkeypatch: pytest.MonkeyPatch) -> worktree_pool.WorktreePool:
    pool = worktree_pool.WorktreePool()
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    monkeypatch.setattr(worktree_pool, "pid_is_alive", lambda pid: True)
    bucket.mkdir(parents=True, exist_ok=True)
    return pool


def put_lock(lock: Path, **payload: Any) -> None:
    lock.parent.mkdir(parents=True, exist_ok=True)
    lock.write_text(json.dumps(payload), encoding="utf-8")


def test_release_refuses_live_peer_and_wrong_generation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bucket = tmp_path / "pool" / "bucket"
    pool = make_pool(bucket, monkeypatch)
    slot = bucket / "slot-peer"
    marker = put(slot, "keep.txt", "keep")
    lock = pool._lock_path(bucket, slot)
    put_lock(lock, pid=424242, task_id="other-task", lease_mode="pid", generation="peer-gen")

    calls: list[str] = []
    monkeypatch.setattr(pool, "_reset_pooled_worktree", lambda *a, **kw: calls.append("reset") or True)
    monkeypatch.setattr(pool, "_destroy_worktree", lambda *a, **kw: calls.append("destroy"))

    repo = tmp_path / "repo"
    repo.mkdir()
    # (a) wrong generation; (b) live foreign PID without proof.
    pool.release(repo_root=repo, work_dir=slot, base_commit="base", generation="wrong-gen")
    pool.release(repo_root=repo, work_dir=slot, base_commit="base")
    # (c) recorded generation mismatch (this pool instance acquired a different generation).
    pool._acquired[pool._slot_key(slot)] = ("other-task", "recorded-gen")
    pool.release(repo_root=repo, work_dir=slot, base_commit="base")
    assert calls == []
    assert marker.read_text(encoding="utf-8") == "keep"
    assert json.loads(lock.read_text(encoding="utf-8"))["generation"] == "peer-gen"

    # (d) caller that explicitly proves task_id + generation may release a foreign live lock.
    seen: list[dict[str, Any]] = []

    def reset_after_ownership(wt: Path, base: str) -> bool:
        seen.append(json.loads(lock.read_text(encoding="utf-8")))
        return True

    monkeypatch.setattr(pool, "_reset_pooled_worktree", reset_after_ownership)
    pool.release(
        repo_root=repo, work_dir=slot, base_commit="base",
        task_id="other-task", generation="peer-gen",
    )
    assert calls == []  # the unproven attempts never touched the slot
    assert seen and seen[0]["lease_mode"] == "pid" and seen[0]["task_id"] is None
    assert seen[0]["generation"] != "peer-gen"
    assert not lock.exists() and marker.exists()


def test_release_maintenance_lock_blocks_concurrent_borrow(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bucket = tmp_path / "pool" / "bucket"
    pool = make_pool(bucket, monkeypatch)
    slot = bucket / "slot-owned"
    put(slot, "keep.txt", "keep")
    lock = pool._lock_path(bucket, slot)
    generation = pool._write_lock(lock, "owner-task", lease_mode="task")
    pool._acquired[pool._slot_key(slot)] = ("owner-task", generation)
    observed: list[dict[str, Any]] = []

    def reset_while_locked(wt: Path, base: str) -> bool:
        observed.append(json.loads(lock.read_text(encoding="utf-8")))
        return True

    monkeypatch.setattr(pool, "_reset_pooled_worktree", reset_while_locked)
    pool.release(repo_root=tmp_path / "repo", work_dir=slot, base_commit="base")
    assert observed and observed[0]["lease_mode"] == "pid" and observed[0]["task_id"] is None
    assert observed[0]["generation"] != generation
    assert not lock.exists()  # maintenance lock released only after the reset finished
    assert (slot / "keep.txt").exists()


def test_release_without_lock_fails_closed_for_recorded_slot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bucket = tmp_path / "pool" / "bucket"
    pool = make_pool(bucket, monkeypatch)
    slot = bucket / "slot-recorded"
    marker = put(slot, "keep.txt", "keep")
    pool._acquired[pool._slot_key(slot)] = ("owner-task", "gone-gen")
    called: list[str] = []
    monkeypatch.setattr(pool, "_reset_pooled_worktree", lambda *a, **kw: called.append("reset") or True)
    monkeypatch.setattr(pool, "_destroy_worktree", lambda *a, **kw: called.append("destroy"))
    pool.release(repo_root=tmp_path / "repo", work_dir=slot, base_commit="base")
    assert called == [] and marker.exists()
    assert not pool._lock_path(bucket, slot).exists()


# ── Finding 2: cleanup drain must never delete a re-borrowed live slot ──────


def test_drain_cleanup_queue_skips_reborrowed_live_slot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = make_ledger(tmp_path)
    bucket = tmp_path / "wt" / "pool" / "bucket"
    slot = bucket / "slot-reborrowed"
    keep = put(slot, "keep.txt", "keep")
    ledger.enqueue_cleanup(str(slot), "git_worktree")
    pool = worktree_pool.WorktreePool(ledger)
    monkeypatch.setattr(worktree_pool, "pid_is_alive", lambda pid: True)
    lock = pool._lock_path(bucket, slot)
    pool._write_lock(lock, "live-task", lease_mode="task")

    assert pool.drain_cleanup_queue() == 1
    assert keep.read_text(encoding="utf-8") == "keep"
    assert lock.exists()
    assert ledger.list_cleanup_queue() == []  # stale item dropped, slot left alone


def test_drain_cleanup_queue_removes_stale_slot_under_maintenance_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = make_ledger(tmp_path)
    bucket = tmp_path / "wt" / "pool" / "bucket"
    slot = bucket / "slot-garbage"
    put(slot, "junk.txt", "x")
    ledger.enqueue_cleanup(str(slot), "git_worktree")
    pool = worktree_pool.WorktreePool(ledger)
    monkeypatch.setattr(worktree_pool, "pid_is_alive", lambda pid: False)
    lock = pool._lock_path(bucket, slot)
    put_lock(lock, pid=999999, task_id=None, lease_mode="pid", generation="dead-gen")

    observed: list[dict[str, Any]] = []
    real_rmtree = shutil.rmtree

    def tracking_rmtree(path: Any, *args: Any, **kwargs: Any) -> None:
        if Path(path) == slot:
            observed.append(json.loads(lock.read_text(encoding="utf-8")))
        real_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(worktree_pool.shutil, "rmtree", tracking_rmtree)
    assert pool.drain_cleanup_queue() == 1
    assert observed and observed[0]["lease_mode"] == "destroying" and observed[0]["task_id"] is None
    assert observed[0]["generation"] != "dead-gen"
    assert not slot.exists() and not lock.exists()
    assert ledger.list_cleanup_queue() == []


# ── Finding 3/4: `.venv` manifest + interpreter version warm-stamp keys ─────


def fake_venv(work: Path, *, pyvenv: str | None = None, site_packages: bool = True) -> Path:
    put(work, "uv.lock", "v1")
    put(work, "pyproject.toml", "")
    bindir = hydrate.worktree_venv_bin(work)
    put(bindir, "python.exe" if os.name == "nt" else "python", "")
    if pyvenv is not None:
        put(work, ".venv/pyvenv.cfg", pyvenv)
    if site_packages:
        put(work, ".venv/site-packages/pkg/__init__.py", "VALUE = 1\n")
        put(work, ".venv/site-packages/pkg-1.0.dist-info/METADATA", "Name: pkg\n")
        put(work, ".venv/site-packages/pkg-1.0.dist-info/RECORD", "")
    return work


def test_venv_manifest_digest_invalidates_warm_stamp(tmp_path: Path) -> None:
    work = fake_venv(tmp_path / "work", pyvenv="version = 3.12.1\n")
    cfg = ProjectContract()
    payload = hydrate._hydrate_stamp_payload(work, cfg)
    assert payload["venv_manifest_digest"]
    hydrate._write_hydrate_stamp(work, cfg)
    assert hydrate._hydrate_stamp_matches(work, cfg)
    first = hydrate._compute_venv_manifest_digest(work)
    hydrate._write_hydrate_stamp(work, cfg)
    assert hydrate._compute_venv_manifest_digest(work) == first  # stamp never perturbs its own digest

    # Mutating a dependency's dist-info METADATA invalidates the warm hit.
    put(work, ".venv/site-packages/pkg-1.0.dist-info/METADATA", "Name: pkg\nVersion: 2.0\n")
    assert hydrate._compute_venv_manifest_digest(work) != first
    assert not hydrate._hydrate_stamp_matches(work, cfg)

    # Deleting a top-level package invalidates as well.
    hydrate._write_hydrate_stamp(work, cfg)
    assert hydrate._hydrate_stamp_matches(work, cfg)
    shutil.rmtree(work / ".venv/site-packages/pkg")
    assert not hydrate._hydrate_stamp_matches(work, cfg)

    # Adding a venv launcher invalidates through the bin/Scripts entry list.
    hydrate._write_hydrate_stamp(work, cfg)
    assert hydrate._hydrate_stamp_matches(work, cfg)
    put(hydrate.worktree_venv_bin(work), "pytest", "")
    assert not hydrate._hydrate_stamp_matches(work, cfg)


def test_minimal_fake_venv_without_site_packages_has_stable_digest(tmp_path: Path) -> None:
    work = fake_venv(tmp_path / "work", site_packages=False)
    cfg = ProjectContract()
    hydrate._write_hydrate_stamp(work, cfg)
    assert hydrate._hydrate_stamp_matches(work, cfg)
    digest = hydrate._compute_venv_manifest_digest(work)
    hydrate._write_hydrate_stamp(work, cfg)
    assert hydrate._compute_venv_manifest_digest(work) == digest
    assert hydrate._hydrate_stamp_matches(work, cfg)


def test_python_version_change_invalidates_and_pyvenv_reports_actual_interpreter(tmp_path: Path) -> None:
    work = fake_venv(tmp_path / "work", pyvenv="version = 3.11.9\n")
    cfg = ProjectContract()
    hydrate._write_hydrate_stamp(work, cfg)
    assert hydrate._hydrate_stamp_matches(work, cfg)
    assert hydrate._hydrate_stamp_payload(work, cfg)["python_version"] == "3.11"

    put(work, ".python-version", "3.12.0\n")
    assert not hydrate._hydrate_stamp_matches(work, cfg)  # `.python-version` is part of the lock digest

    # pyvenv.cfg wins over `.python-version` and changing it invalidates the stamp.
    hydrate._write_hydrate_stamp(work, cfg)
    assert hydrate._hydrate_stamp_matches(work, cfg)
    assert hydrate._hydrate_stamp_payload(work, cfg)["python_version"] == "3.11"
    put(work, ".venv/pyvenv.cfg", "version = 3.13.0\n")
    assert not hydrate._hydrate_stamp_matches(work, cfg)
    assert hydrate._hydrate_stamp_payload(work, cfg)["python_version"] == "3.13"

    # No pyvenv.cfg: fall back to `.python-version` content.
    (work / ".venv/pyvenv.cfg").unlink()
    assert hydrate._hydrate_stamp_payload(work, cfg)["python_version"] == "3.12"


# ── Finding 5: TOCTOU-safe file reads ───────────────────────────────────────


def test_read_file_bytes_safe_bounds_and_rejects_non_regular(tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    resolved = work.resolve()
    put(work, "data.txt", b"0123456789")
    assert context_pack._read_file_bytes_safe(work, resolved, "data.txt") == b"0123456789"
    assert context_pack._read_file_bytes_safe(work, resolved, "data.txt", max_bytes=4) == b"0123"
    assert context_pack._read_file_bytes_safe(work, resolved, "missing.txt") is None
    (work / "adir").mkdir()
    assert context_pack._read_file_bytes_safe(work, resolved, "adir") is None
    assert context_pack._read_file_bytes_safe(work, resolved, "../data.txt") is None
    assert context_pack._read_file_bytes_safe(work, resolved, ".env") is None


@pytest.mark.skipif(os.name != "nt", reason="Windows junction-specific regression")
def test_read_file_bytes_safe_rejects_reparse_escape(tmp_path: Path) -> None:
    import _winapi

    work = tmp_path / "work"
    work.mkdir()
    resolved = work.resolve()
    outside = tmp_path / "outside"
    outside.mkdir()
    put(outside, "secret.py", "SECRET_FIXTURE\n")
    _winapi.CreateJunction(str(outside), str(work / "link"))
    put(work, "data.txt", "data")
    assert context_pack._read_file_bytes_safe(work, resolved, "link/secret.py") is None
    empty = context_pack._content_fingerprint(work, resolved, ["link/secret.py"])
    hashed = context_pack._content_fingerprint(work, resolved, ["data.txt"])
    assert empty != hashed


def test_read_file_bytes_safe_rejects_symlink_files(tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    resolved = work.resolve()
    outside = put(tmp_path / "outside", "secret.py", "SECRET_FIXTURE\n")
    link = work / "secret_link.py"
    try:
        link.symlink_to(outside)
    except (OSError, NotImplementedError):
        pytest.skip("symlink creation unavailable")
    assert context_pack._read_file_bytes_safe(work, resolved, "secret_link.py") is None


# ── Finding 6: dirty/carried worktree content must key the pack cache ───────


def git(cwd: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")
    return subprocess.run(
        ["git", *args], cwd=str(cwd), capture_output=True, text=True, env=env, timeout=60
    )


def init_repo(root: Path) -> str:
    root.mkdir(parents=True, exist_ok=True)
    assert git(root, "init").returncode == 0
    put(root, "core.py", "answer = 17\n")
    assert git(root, "add", ".").returncode == 0
    assert git(
        root, "-c", "user.name=Review", "-c", "user.email=review@example.invalid", "commit", "-m", "seed"
    ).returncode == 0
    return git(root, "rev-parse", "HEAD").stdout.strip()


def build(repo: Path, head: str, cache: Path, brief: TaskBrief) -> context_pack.ContextPack:
    return context_pack.build_context_pack(
        work_dir=repo,
        project_root=repo,
        base_commit=head,
        brief=brief,
        contract=ProjectContract(),
        cache_dir=cache,
        include_callers=True,
    )


def test_dirty_worktree_never_reuses_clean_commit_cache(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    head = init_repo(repo)
    cache = tmp_path / "packs"
    brief = TaskBrief(goal="inspect", write_scope=["core.py"], files=[])

    clean = build(repo, head, cache, brief)
    warm = build(repo, head, cache, brief)
    assert warm.cache_hit and warm.pack_id == clean.pack_id

    put(repo, "core.py", "answer = 99\n")
    dirty = build(repo, head, cache, brief)
    assert not dirty.cache_hit and dirty.pack_id != clean.pack_id
    assert "answer = 99" in dirty.rendered_markdown
    dirty_warm = build(repo, head, cache, brief)
    assert dirty_warm.cache_hit and dirty_warm.pack_id == dirty.pack_id

    put(repo, "core.py", "answer = 123\n")
    assert build(repo, head, cache, brief).pack_id != dirty.pack_id

    # Carried untracked work also changes the key even when it is outside the rendered file set.
    assert git(repo, "checkout", "--", "core.py").returncode == 0
    put(repo, "carried.py", "carried = True\n")
    untracked = build(repo, head, cache, brief)
    assert untracked.pack_id != clean.pack_id
    (repo / "carried.py").unlink()
    clean_again = build(repo, head, cache, brief)
    assert clean_again.pack_id == clean.pack_id and clean_again.cache_hit


# ── Finding 7: FIFO head-of-line deadlock between running + queued writers ──


@pytest.mark.parametrize("writer_cap", [None, 1])
def test_running_fenced_writer_is_not_blocked_by_queued_writer(
    tmp_path: Path, writer_cap: int | None
) -> None:
    ledger = make_ledger(tmp_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    running = prep(ledger, repo, "running", write_scope=["src/a.py"])
    queued = prep(ledger, repo, "queued", write_scope=["src/b.py"])
    claim = ledger.try_claim_attempt_fence(task_id=running, pid=os.getpid(), lease_ttl_s=120)
    assert claim is not None
    attempt, _ = claim
    bucket = "codex:default"
    ledger.enqueue_task_wait(task_id=queued, bucket_key=bucket, pid=424242)

    slot = ledger.try_acquire_channel_lease(
        task_id=running, attempt=attempt, bucket_key=bucket, pid=os.getpid(),
        max_parallel_writers=writer_cap,
    )
    assert slot is not None  # already-fenced RUNNING writer wins over the cap-blocked queue head
    assert sql_rows(ledger.db_path, "SELECT * FROM lease_queue WHERE task_id = ?", (queued,)) != []


def test_queued_writer_is_not_skipped_when_writer_cap_allows_it(tmp_path: Path) -> None:
    ledger = make_ledger(tmp_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    first = prep(ledger, repo, "first", write_scope=["src/a.py"])
    queued = prep(ledger, repo, "second", write_scope=["src/b.py"])
    claim = ledger.try_claim_attempt_fence(task_id=first, pid=os.getpid(), lease_ttl_s=120)
    assert claim is not None
    attempt, _ = claim
    bucket = "codex:default"
    ledger.enqueue_task_wait(task_id=queued, bucket_key=bucket, pid=424242)
    # The queued writer is eligible under a cap of 3, so it stays FIFO head and blocks a running peer
    # behind it (normal queueing, not the deadlock break).
    slot = ledger.try_acquire_channel_lease(
        task_id=first, attempt=attempt, bucket_key=bucket, pid=os.getpid(), max_parallel_writers=3,
    )
    assert slot is None


# ── Finding 8: refresh_lease must never resurrect a stale lease ─────────────


def stale(ledger: Ledger, slot_id: str, *, pid: int) -> None:
    past_hb = (datetime.now(timezone.utc) - timedelta(seconds=120)).isoformat()
    past_exp = (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat()
    sql_exec(
        ledger.db_path,
        "UPDATE leases SET heartbeat_at = ?, expires_at = ?, pid = ? WHERE slot_id = ?",
        (past_hb, past_exp, pid, slot_id),
    )


def test_refresh_lease_reaps_stale_attempt_and_never_resurrects_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = make_ledger(tmp_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = prep(ledger, repo, "stale")
    attempt, slot = ledger.claim_task_attempt(task_id=task_id, account_key="acct", pid=999999)
    revision = int(ledger.get_task(task_id)["revision"])
    monkeypatch.setattr(sqlite_ledger, "pid_is_alive", lambda pid: False)
    stale(ledger, slot, pid=999999)

    assert ledger.refresh_lease(slot) is False
    assert sql_rows(ledger.db_path, "SELECT * FROM leases WHERE slot_id = ?", (slot,)) == []
    row = ledger.get_task(task_id)
    assert row is not None
    assert row["state"] == "interrupted"
    assert int(row["attempt"]) == attempt + 1
    assert int(row["revision"]) == revision + 1
    # A second refresh must not find (or resurrect) the reaped lease.
    assert ledger.refresh_lease(slot) is False


def test_refresh_stale_fence_reaps_all_attempt_leases(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ledger = make_ledger(tmp_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = prep(ledger, repo, "fence-stale")
    claim = ledger.try_claim_attempt_fence(task_id=task_id, pid=999999, lease_ttl_s=120)
    assert claim is not None
    attempt, fence_slot = claim
    channel_slot = f"channel-{task_id}-{attempt}-fixture"
    now = datetime.now(timezone.utc)
    sql_exec(
        ledger.db_path,
        """INSERT INTO leases(slot_id, account_key, task_id, attempt, pid, heartbeat_at, expires_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        (
            channel_slot, "codex:default", task_id, attempt, 999999,
            now.isoformat(), (now + timedelta(seconds=60)).isoformat(),
        ),
    )
    monkeypatch.setattr(sqlite_ledger, "pid_is_alive", lambda pid: False)
    stale(ledger, fence_slot, pid=999999)

    assert ledger.refresh_lease(fence_slot) is False
    assert sql_rows(ledger.db_path, "SELECT * FROM leases WHERE task_id = ?", (task_id,)) == []
    row = ledger.get_task(task_id)
    assert row is not None and row["state"] == "interrupted" and int(row["attempt"]) == attempt + 1


def test_refresh_live_lease_still_refreshes(tmp_path: Path) -> None:
    ledger = make_ledger(tmp_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = prep(ledger, repo, "live")
    _, slot = ledger.claim_task_attempt(task_id=task_id, account_key="acct", pid=os.getpid())
    assert ledger.refresh_lease(slot) is True


# ── Finding 9: stale attempt/pid must not delete a newer queue ticket ───────


def test_stale_attempt_does_not_delete_newer_queue_ticket(tmp_path: Path) -> None:
    ledger = make_ledger(tmp_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = prep(ledger, repo, "fenced-queue")
    bucket = "codex:default"
    ledger.enqueue_task_wait(task_id=task_id, bucket_key=bucket, pid=os.getpid())
    sql_exec(ledger.db_path, "UPDATE tasks SET attempt = 2 WHERE task_id = ?", (task_id,))

    with pytest.raises(ConflictError):
        ledger.try_acquire_channel_lease(
            task_id=task_id, attempt=1, bucket_key=bucket, pid=os.getpid()
        )
    assert sql_rows(ledger.db_path, "SELECT * FROM lease_queue WHERE task_id = ?", (task_id,)) != []

    # Same attempt but no longer RUNNING: the ticket IS stale and may be dropped.
    sql_exec(ledger.db_path, "UPDATE tasks SET attempt = 1 WHERE task_id = ?", (task_id,))
    with pytest.raises(ConflictError):
        ledger.try_acquire_channel_lease(
            task_id=task_id, attempt=1, bucket_key=bucket, pid=os.getpid()
        )
    assert sql_rows(ledger.db_path, "SELECT * FROM lease_queue WHERE task_id = ?", (task_id,)) == []


def test_dequeue_task_is_attempt_and_pid_fenced(tmp_path: Path) -> None:
    ledger = make_ledger(tmp_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = prep(ledger, repo, "dequeue")
    bucket = "codex:default"
    ledger.enqueue_task_wait(task_id=task_id, bucket_key=bucket, pid=1111)
    sql_exec(ledger.db_path, "UPDATE tasks SET attempt = 2 WHERE task_id = ?", (task_id,))

    ledger.dequeue_task(task_id, attempt=1, pid=1111)  # stale attempt -> no-op
    assert sql_rows(ledger.db_path, "SELECT * FROM lease_queue WHERE task_id = ?", (task_id,)) != []
    ledger.dequeue_task(task_id, attempt=2, pid=2222)  # wrong pid -> no-op
    assert sql_rows(ledger.db_path, "SELECT * FROM lease_queue WHERE task_id = ?", (task_id,)) != []
    ledger.dequeue_task(task_id, attempt=2, pid=1111)  # exact attempt + pid -> removed
    assert sql_rows(ledger.db_path, "SELECT * FROM lease_queue WHERE task_id = ?", (task_id,)) == []


# ── Finding 10: strict auto-handoff attempt/path/safety verification ────────


def auto_patch(tmp_path: Path, task_id: str, attempt: int) -> Path:
    paths = resolve_paths()
    folder = paths.runs_dir / RUN / "tasks" / task_id / f"a{attempt}"
    folder.mkdir(parents=True, exist_ok=True)
    patch = folder / "diff.patch"
    patch.write_text(
        "diff --git a/core.py b/core.py\n--- a/core.py\n+++ b/core.py\n"
        "@@ -1 +1 @@\n-answer = 17\n+answer = 42\n",
        encoding="utf-8",
    )
    return patch


def obs_for(patch: Path | None, **overrides: Any) -> dict[str, Any]:
    obs: dict[str, Any] = {
        "test_tampering_detected": False,
        "head_moved": False,
        "reparse_violations": [],
        "revert_failures": [],
        "scope_violations": [],
        "diff_artifact_ref": str(patch) if patch is not None else None,
    }
    obs.update(overrides)
    for key in [k for k, v in overrides.items() if v is None and k != "diff_artifact_ref"]:
        obs.pop(key, None)
    return obs


def row_for(task_id: str, attempt: int, parsed: dict[str, Any] | None) -> dict[str, Any]:
    return {
        "task_id": task_id,
        "run_id": RUN,
        "attempt": attempt,
        "result_json": json.dumps(parsed) if parsed is not None else None,
    }


def resolved(
    parsed: dict[str, Any], *, row_task_id: str | None = None, row_attempt: int = 1
) -> tuple[str, Path | None]:
    from oh_bros.mcp_server import _resolve_auto_handoff

    task_id = row_task_id if row_task_id is not None else str(parsed.get("task_id", ""))
    return _resolve_auto_handoff(row_for(task_id, row_attempt, parsed), paths=resolve_paths())


def test_auto_handoff_accepts_only_exact_clean_attempt_evidence(tmp_path: Path) -> None:
    task_id = "t-auto"
    patch = auto_patch(tmp_path, task_id, 1)
    parsed = {"task_id": task_id, "attempt": 1, "observed": obs_for(patch)}
    mode, path = resolved(parsed)
    assert mode == "carry_diff" and path == patch


@pytest.mark.parametrize(
    "override",
    [
        {"test_tampering_detected": None},
        {"test_tampering_detected": 1},
        {"head_moved": None},
        {"head_moved": "false"},
        {"reparse_violations": None},
        {"reparse_violations": ["link"]},
        {"revert_failures": None},
        {"revert_failures": ["core.py"]},
        {"scope_violations": None},
        {"scope_violations": "none"},
    ],
)
def test_auto_handoff_requires_all_five_clean_safety_fields(
    tmp_path: Path, override: dict[str, Any]
) -> None:
    task_id = "t-safety"
    patch = auto_patch(tmp_path, task_id, 1)
    parsed = {"task_id": task_id, "attempt": 1, "observed": obs_for(patch, **override)}
    assert resolved(parsed) == ("clean_base", None)


def test_auto_handoff_requires_matching_strict_attempt_and_task(tmp_path: Path) -> None:
    task_id = "t-attempt"
    patch = auto_patch(tmp_path, task_id, 1)
    valid_obs = obs_for(patch)

    assert resolved({"task_id": task_id, "attempt": 1, "observed": valid_obs})[0] == "carry_diff"
    assert resolved({"task_id": task_id, "attempt": 0, "observed": valid_obs}) == ("clean_base", None)
    assert resolved({"task_id": task_id, "attempt": 2, "observed": valid_obs}) == ("clean_base", None)
    assert resolved({"task_id": task_id, "observed": valid_obs}) == ("clean_base", None)
    assert resolved(
        {"task_id": "other", "attempt": 1, "observed": valid_obs}, row_task_id=task_id
    ) == ("clean_base", None)

    # Task row itself with a zero attempt can never auto-hand off.
    from oh_bros.mcp_server import _resolve_auto_handoff

    zero_row = row_for(task_id, 0, {"task_id": task_id, "attempt": 1, "observed": valid_obs})
    assert _resolve_auto_handoff(zero_row, paths=resolve_paths()) == ("clean_base", None)


def test_auto_handoff_rejects_wrong_or_reparse_diff_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    task_id = "t-path"
    patch = auto_patch(tmp_path, task_id, 1)
    outside = tmp_path / "outside.patch"
    outside.write_text("diff --git a/x b/x\n", encoding="utf-8")

    other = {"task_id": task_id, "attempt": 1, "observed": obs_for(outside)}
    assert resolved(other) == ("clean_base", None)

    from oh_bros import mcp_server

    monkeypatch.setattr(mcp_server, "is_reparse_or_symlink", lambda p: Path(p) == patch)
    reparse = {"task_id": task_id, "attempt": 1, "observed": obs_for(patch)}
    assert resolved(reparse) == ("clean_base", None)

    empty = auto_patch(tmp_path, task_id, 2)
    empty.write_text("", encoding="utf-8")
    empty_result = {"task_id": task_id, "attempt": 2, "observed": obs_for(empty)}
    assert resolved(empty_result) == ("clean_base", None)


# ── Codex Round-2 Regressions (Track A) ─────────────────────────────────────


def test_r2_release_enforces_recorded_generation_even_when_task_id_matches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bucket = tmp_path / "pool" / "bucket"
    pool = make_pool(bucket, monkeypatch)
    slot = bucket / "slot-same-task"
    marker = put(slot, "keep.txt", "keep")
    lock = pool._lock_path(bucket, slot)
    # Same-task retry: pool recorded gen-old for "same-task", but disk lock now has gen-new.
    pool._acquired[pool._slot_key(slot)] = ("same-task", "gen-old")
    assert pool.get_lock_generation(slot) == "gen-old"
    put_lock(lock, pid=os.getpid(), task_id="same-task", lease_mode="task", generation="gen-new")

    calls: list[str] = []
    monkeypatch.setattr(pool, "_reset_pooled_worktree", lambda *a, **kw: calls.append("reset") or True)
    monkeypatch.setattr(pool, "_destroy_worktree", lambda *a, **kw: calls.append("destroy"))

    repo = tmp_path / "repo"
    repo.mkdir()
    # Passing task_id without explicit generation MUST NOT bypass recorded generation check!
    pool.release(repo_root=repo, work_dir=slot, base_commit="base", task_id="same-task")
    assert calls == []
    assert marker.read_text(encoding="utf-8") == "keep"
    assert json.loads(lock.read_text(encoding="utf-8"))["generation"] == "gen-new"

    # Foreign live PID with same task_id and fresh pool (no recorded state) also requires matching generation.
    put_lock(lock, pid=424242, task_id="same-task", lease_mode="task", generation="gen-new")
    fresh_pool = make_pool(bucket, monkeypatch)
    monkeypatch.setattr(fresh_pool, "_reset_pooled_worktree", lambda *a, **kw: calls.append("reset") or True)
    monkeypatch.setattr(fresh_pool, "_destroy_worktree", lambda *a, **kw: calls.append("destroy"))
    fresh_pool.release(repo_root=repo, work_dir=slot, base_commit="base", task_id="same-task")
    assert calls == []
    assert json.loads(lock.read_text(encoding="utf-8"))["generation"] == "gen-new"

    # Explicit matching task_id + generation succeeds.
    fresh_pool.release(
        repo_root=repo, work_dir=slot, base_commit="base", task_id="same-task", generation="gen-new"
    )
    assert calls == ["reset"]
    assert not lock.exists()


def test_r2_release_resolves_actual_slot_bucket_after_lockfile_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt_root = tmp_path / "wt"
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(wt_root))
    paths = resolve_paths()
    repo = tmp_path / "repo"
    head = init_repo(repo)
    put(repo, "uv.lock", "v1\n")

    pool = worktree_pool.WorktreePool(paths=paths)
    slot, _ = pool.acquire(
        repo_root=repo, base_commit=head, target_dir=wt_root / "fallback", task_id="t1", lease_mode="pid"
    )
    old_bucket = slot.parent
    old_gen = pool.get_lock_generation(slot)
    assert old_gen is not None
    old_lock = pool._lock_path(old_bucket, slot)
    assert old_lock.exists()

    # Mutate repo lockfile so `_pool_bucket(repo)` points to a NEW bucket!
    put(repo, "uv.lock", "v2-changed\n")
    new_bucket = worktree_pool._pool_bucket(repo, paths=paths)
    assert new_bucket != old_bucket

    # (a) If a peer re-acquired the slot in old_bucket with a newer generation, release() MUST stay inside
    #     old_bucket's ownership check and refuse to reset/move/destroy it.
    put_lock(old_lock, pid=424242, task_id="peer", lease_mode="pid", generation="peer-new-gen")
    monkeypatch.setattr(worktree_pool, "pid_is_alive", lambda pid: True)
    pool.release(repo_root=repo, work_dir=slot, base_commit=head, task_id="t1", generation=old_gen)
    assert slot.exists()
    assert json.loads(old_lock.read_text(encoding="utf-8"))["generation"] == "peer-new-gen"

    # (b) With matching generation, release() resets in place inside old_bucket and removes old_lock.
    pool.release(repo_root=repo, work_dir=slot, base_commit=head, task_id="peer", generation="peer-new-gen")
    assert slot.exists()
    assert not old_lock.exists()


def test_r2_read_file_bytes_safe_descriptor_bound_containment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = tmp_path / "work"
    outside = tmp_path / "outside"
    work.mkdir()
    outside.mkdir()
    inside_file = put(work, "sub/a.py", b"INSIDE_OK\n")
    outside_file = put(outside, "secret.py", b"OUTSIDE_SECRET\n")
    work_resolved = work.resolve()

    assert context_pack._read_file_bytes_safe(work, work_resolved, "sub/a.py") == b"INSIDE_OK\n"

    if os.name == "nt":
        # Simulate TOCTOU swap-and-restore on Windows: path looks clean before/after os.open,
        # but the actual open fd points to `outside/secret.py`.
        real_open = os.open

        def _swapped_open(path: Any, flags: int, *args: Any, **kwargs: Any) -> int:
            if Path(path).resolve() == inside_file.resolve():
                return real_open(outside_file, flags, *args, **kwargs)
            return real_open(path, flags, *args, **kwargs)

        monkeypatch.setattr(os, "open", _swapped_open)
        assert context_pack._read_file_bytes_safe(work, work_resolved, "sub/a.py") is None
    else:
        sym_dir = work / "sym_dir"
        sym_dir.symlink_to(outside, target_is_directory=True)
        assert context_pack._read_file_bytes_safe(work, work_resolved, "sym_dir/secret.py") is None


def test_r2_dirty_context_pack_invalidates_on_edits_inside_untracked_directory(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    head = init_repo(repo)
    put(repo, "core.py", "def compute_total(x: int) -> int:\n    return x\n")
    assert git(repo, "add", "core.py").returncode == 0
    assert git(
        repo, "-c", "user.name=Review", "-c", "user.email=review@example.invalid", "commit", "-m", "core"
    ).returncode == 0
    head = git(repo, "rev-parse", "HEAD").stdout.strip()

    cache = tmp_path / "packs"
    brief = TaskBrief(goal="inspect", write_scope=["core.py"], files=[])

    # Create a caller inside a brand-new UNTRACKED directory.
    put(repo, "untracked_pkg/caller.py", "val = compute_total(111)\n")
    p1 = build(repo, head, cache, brief)
    assert not p1.cache_hit
    assert "compute_total(111)" in p1.rendered_markdown

    # Mutate the file inside the untracked directory: `-uall` must expose the file and invalidate cache!
    put(repo, "untracked_pkg/caller.py", "val = compute_total(999)\n")
    p2 = build(repo, head, cache, brief)
    assert not p2.cache_hit
    assert p2.pack_id != p1.pack_id
    assert "compute_total(999)" in p2.rendered_markdown


def test_r2_venv_manifest_digest_detects_nested_py_edit_and_deletion(tmp_path: Path) -> None:
    work = fake_venv(tmp_path / "work", pyvenv="version = 3.12.1\n")
    nested = put(work, ".venv/site-packages/pkg/sub/helper.py", "VALUE = 1\n")
    cfg = ProjectContract()
    hydrate._write_hydrate_stamp(work, cfg)
    assert hydrate._hydrate_stamp_matches(work, cfg)
    base_digest = hydrate._compute_venv_manifest_digest(work)

    # Files inside `__pycache__` must NOT perturb the digest.
    put(work, ".venv/site-packages/pkg/sub/__pycache__/helper.cpython-312.pyc", b"\x00\x01")
    put(work, ".venv/site-packages/pkg/sub/__pycache__/helper.cpython-312.pyo", b"\x00\x02")
    assert hydrate._compute_venv_manifest_digest(work) == base_digest
    assert hydrate._hydrate_stamp_matches(work, cfg)

    # Mutating a nested `.py` file (even same byte length with bumped mtime_ns) MUST invalidate.
    nested.write_text("VALUE = 9\n", encoding="utf-8")
    st = nested.stat()
    os.utime(nested, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))
    mutated_digest = hydrate._compute_venv_manifest_digest(work)
    assert mutated_digest != base_digest
    assert not hydrate._hydrate_stamp_matches(work, cfg)

    # Deleting the nested `.py` file MUST also invalidate.
    hydrate._write_hydrate_stamp(work, cfg)
    assert hydrate._hydrate_stamp_matches(work, cfg)
    nested.unlink()
    assert hydrate._compute_venv_manifest_digest(work) != mutated_digest
    assert not hydrate._hydrate_stamp_matches(work, cfg)


def test_r2_auto_handoff_rejects_non_int_attempt_and_ancestor_junction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import mcp_server

    task_id = "t-r2-auto"
    patch = auto_patch(tmp_path, task_id, 1)
    valid_obs = obs_for(patch)

    # Finding 5a: float/bool/str attempts must be rejected for BOTH parsed and task_row.
    for bad_attempt in (1.9, 1.0, True, "1"):
        assert resolved({"task_id": task_id, "attempt": bad_attempt, "observed": valid_obs}) == (
            "clean_base",
            None,
        )
        bad_row: dict[str, Any] = {
            "task_id": task_id,
            "run_id": RUN,
            "attempt": bad_attempt,
            "result_json": json.dumps({"task_id": task_id, "attempt": 1, "observed": valid_obs}),
        }
        assert mcp_server._resolve_auto_handoff(bad_row, paths=resolve_paths()) == ("clean_base", None)

    # Finding 5b: real junction/symlink on the `a1` parent directory MUST be rejected!
    j_task = "t-r2-junc"
    paths = resolve_paths()
    outside_a1 = tmp_path / "outside_a1"
    outside_a1.mkdir()
    put(
        outside_a1,
        "diff.patch",
        "diff --git a/core.py b/core.py\n--- a/core.py\n+++ b/core.py\n@@ -1 +1 @@\n-a\n+b\n",
    )
    task_root = paths.runs_dir / RUN / "tasks" / j_task
    task_root.mkdir(parents=True, exist_ok=True)
    a1_link = task_root / "a1"
    if os.name == "nt":
        import _winapi

        _winapi.CreateJunction(str(outside_a1), str(a1_link))
    else:
        a1_link.symlink_to(outside_a1, target_is_directory=True)
    j_patch = a1_link / "diff.patch"
    assert resolved({"task_id": j_task, "attempt": 1, "observed": obs_for(j_patch)}) == (
        "clean_base",
        None,
    )

    # Also reject if an ancestor directory reports `is_reparse_or_symlink == True`.
    monkeypatch.setattr(
        mcp_server,
        "is_reparse_or_symlink",
        lambda p: Path(p) == patch.parent,
    )
    assert resolved({"task_id": task_id, "attempt": 1, "observed": valid_obs}) == ("clean_base", None)


def test_r2_refresh_lease_reads_now_inside_write_tx(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = make_ledger(tmp_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = prep(ledger, repo, "refresh-now-in-tx")
    _, slot = ledger.claim_task_attempt(task_id=task_id, account_key="acct", pid=999999)
    monkeypatch.setattr(sqlite_ledger, "pid_is_alive", lambda pid: False)

    # Set expires_at to T+10s; simulate blocking on BEGIN IMMEDIATE by advancing `_now()` only
    # AFTER `_tx` enters!
    t0 = datetime.now(timezone.utc)
    sql_exec(
        ledger.db_path,
        "UPDATE leases SET heartbeat_at = ?, expires_at = ? WHERE slot_id = ?",
        (t0.isoformat(), (t0 + timedelta(seconds=10)).isoformat(), slot),
    )
    in_tx = {"flag": False}
    orig_tx = ledger._tx

    from contextlib import contextmanager

    @contextmanager
    def _tracking_tx(*args: Any, **kwargs: Any) -> Any:
        with orig_tx(*args, **kwargs) as conn:
            in_tx["flag"] = True
            try:
                yield conn
            finally:
                in_tx["flag"] = False

    monkeypatch.setattr(ledger, "_tx", _tracking_tx)
    monkeypatch.setattr(
        sqlite_ledger,
        "_now",
        lambda: (t0 + timedelta(seconds=30)) if in_tx["flag"] else (t0 + timedelta(seconds=1)),
    )

    assert ledger.refresh_lease(slot) is False
    assert sql_rows(ledger.db_path, "SELECT * FROM leases WHERE slot_id = ?", (slot,)) == []
    row = ledger.get_task(task_id)
    assert row is not None and row["state"] == "interrupted"


def test_r2_commit_queue_timeout_preserves_lease_queue_when_returning_false(tmp_path: Path) -> None:
    from oh_bros.contracts import ClaimedReport, FailureKind, ObservedReport, TaskExecutionResult, TaskState

    ledger = make_ledger(tmp_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    task_id = prep(ledger, repo, "queue-timeout-preserve")
    claim = ledger.try_claim_attempt_fence(task_id=task_id, pid=os.getpid(), lease_ttl_s=120)
    assert claim is not None
    attempt, _ = claim
    # Running task enqueues its own channel-lease wait ticket when channel capacity is full.
    assert (
        ledger.try_acquire_channel_lease(
            task_id=task_id, attempt=attempt, bucket_key="codex:default", pid=os.getpid(), max_global=0, max_bucket=1
        )
        is None
    )
    assert sql_rows(ledger.db_path, "SELECT * FROM lease_queue WHERE task_id = ?", (task_id,)) != []

    def _mk_timeout(att: int) -> TaskExecutionResult:
        return TaskExecutionResult(
            run_id=RUN,
            task_id=task_id,
            attempt=att,
            state=TaskState.INTERRUPTED,
            claimed=ClaimedReport(status="failed", summary="timeout"),
            observed=ObservedReport(
                agent_id="codex",
                family="codex",
                cwd=str(repo),
                exit_code=-1,
                duration_s=0.1,
                failure_kind=FailureKind.LEASE_TIMEOUT,
            ),
        )

    # Wrong attempt (0) AND running task state (attempt=1) must BOTH return False without deleting lease_queue!
    assert ledger.commit_queue_timeout(_mk_timeout(0), queue_waited_s=0.1) is False
    assert sql_rows(ledger.db_path, "SELECT * FROM lease_queue WHERE task_id = ?", (task_id,)) != []
    assert ledger.commit_queue_timeout(_mk_timeout(attempt), queue_waited_s=0.1) is False
    assert sql_rows(ledger.db_path, "SELECT * FROM lease_queue WHERE task_id = ?", (task_id,)) != []


# ── Codex Round-3 Regressions (Track A) ─────────────────────────────────────


def test_r3_release_blocks_same_pid_repeat_and_cross_instance_live_locks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = make_ledger(tmp_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    bucket = tmp_path / "pool" / "bucket"
    bucket.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    monkeypatch.setattr(worktree_pool, "pid_is_alive", lambda pid: True)

    slot = bucket / "slot-same-pid"
    marker = put(slot, "keep.txt", "keep")
    pool1 = worktree_pool.WorktreePool(ledger=ledger)
    pool2 = worktree_pool.WorktreePool(ledger=ledger)
    pool3 = worktree_pool.WorktreePool(ledger=ledger)

    lock = pool1._lock_path(bucket, slot)
    # 1. Same-PID repeat release: pool1 acquires + releases, then pool2 acquires in the SAME PID.
    gen1 = pool1._write_lock(lock, "t1", lease_mode="pid")
    pool1._acquired[pool1._slot_key(slot)] = ("t1", gen1)

    resets: list[str] = []
    destroys: list[str] = []
    for p in (pool1, pool2, pool3):
        monkeypatch.setattr(p, "_reset_pooled_worktree", lambda *a, **kw: resets.append("reset") or True)
        monkeypatch.setattr(p, "_destroy_worktree", lambda *a, **kw: destroys.append("destroy"))

    pool1.release(repo_root=repo, work_dir=slot, base_commit="base")
    assert resets == ["reset"] and not lock.exists()
    resets.clear()

    # pool2 now holds a live same-PID lock on the same slot.
    gen2 = pool2._write_lock(lock, "t2", lease_mode="pid")
    pool2._acquired[pool2._slot_key(slot)] = ("t2", gen2)

    # Repeat release from pool1 (recorded popped!) MUST refuse while pool2's lock is live!
    pool1.release(repo_root=repo, work_dir=slot, base_commit="base")
    # Unowned release from fresh pool3 (same PID, never acquired slot) MUST also refuse!
    pool3.release(repo_root=repo, work_dir=slot, base_commit="base")
    assert resets == [] and destroys == []
    assert marker.read_text(encoding="utf-8") == "keep"
    assert json.loads(lock.read_text(encoding="utf-8"))["generation"] == gen2

    # 2. Same-PID task-mode live lock: cross-instance unowned release MUST refuse while task is active.
    tid = prep(ledger, repo, "active-task")
    gen3 = pool2._write_lock(lock, tid, lease_mode="task")
    pool2._acquired[pool2._slot_key(slot)] = (tid, gen3)
    pool3.release(repo_root=repo, work_dir=slot, base_commit="base")
    assert resets == [] and destroys == []
    assert json.loads(lock.read_text(encoding="utf-8"))["generation"] == gen3

    # 3. Once the task is finalized (`cancelled`), the lock is NO LONGER live -> unowned release may reclaim.
    sql_exec(ledger.db_path, "UPDATE tasks SET state = 'cancelled' WHERE task_id = ?", (tid,))
    pool3.release(repo_root=repo, work_dir=slot, base_commit="base")
    assert resets == ["reset"] and not lock.exists()

    # 4. Dead PID lock -> unowned release may reclaim.
    resets.clear()
    put_lock(lock, pid=999999, task_id="dead-t", lease_mode="pid", generation="dead-gen")
    monkeypatch.setattr(worktree_pool, "pid_is_alive", lambda pid: False)
    pool3.release(repo_root=repo, work_dir=slot, base_commit="base")
    assert resets == ["reset"] and not lock.exists()


def test_r3_context_pack_posix_flags_nofollow_root_and_nonblock_leaf(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import stat as stat_mod

    work = tmp_path / "work"
    work.mkdir()
    put(work, "sub/file.py", "x = 1\n")
    work_resolved = work.resolve()

    fake_nofollow = 0x20000
    fake_nonblock = 0x800
    fake_dir = 0x10000
    monkeypatch.setattr(context_pack.sys, "platform", "linux")
    monkeypatch.setattr(os, "O_NOFOLLOW", fake_nofollow, raising=False)
    monkeypatch.setattr(os, "O_NONBLOCK", fake_nonblock, raising=False)
    monkeypatch.setattr(os, "O_DIRECTORY", fake_dir, raising=False)

    open_calls: list[tuple[Any, int, Any]] = []
    closed_fds: list[int] = []
    read_calls: list[int] = []
    fd_seq = iter([101, 102, 103, 201, 202, 203])

    def fake_open(path: Any, flags: int, *args: Any, dir_fd: Any = None) -> int:
        open_calls.append((path, flags, dir_fd))
        return next(fd_seq)

    def fake_close(fd: int) -> None:
        closed_fds.append(fd)

    # First run: regular file -> succeeds and passes O_NOFOLLOW on root + O_NOFOLLOW|O_NONBLOCK on leaf.
    reg_stat = os.stat_result((stat_mod.S_IFREG | 0o644, 0, 0, 1, 0, 0, 6, 0, 0, 0))
    monkeypatch.setattr(os, "open", fake_open)
    monkeypatch.setattr(os, "close", fake_close)
    monkeypatch.setattr(os, "fstat", lambda fd: reg_stat)
    chunks = iter([b"x = 1\n", b""])
    monkeypatch.setattr(os, "read", lambda fd, n: read_calls.append(fd) or next(chunks))

    assert context_pack._read_file_bytes_safe(work, work_resolved, "sub/file.py") == b"x = 1\n"
    assert len(open_calls) == 3
    root_path, root_flags, root_dir_fd = open_calls[0]
    assert root_path == work_resolved and root_dir_fd is None
    assert (root_flags & fake_nofollow) == fake_nofollow
    assert (root_flags & fake_dir) == fake_dir
    leaf_name, leaf_flags, leaf_dir_fd = open_calls[2]
    assert leaf_name == "file.py" and leaf_dir_fd == 102
    assert (leaf_flags & fake_nofollow) == fake_nofollow
    assert (leaf_flags & fake_nonblock) == fake_nonblock
    assert set(closed_fds) == {101, 102, 103}

    # Second run: swapped-in FIFO -> fstat rejects immediately without calling os.read!
    read_calls.clear()
    fifo_stat = os.stat_result((stat_mod.S_IFIFO | 0o600, 0, 0, 1, 0, 0, 0, 0, 0, 0))
    monkeypatch.setattr(os, "fstat", lambda fd: fifo_stat)
    assert context_pack._read_file_bytes_safe(work, work_resolved, "sub/file.py") is None
    assert read_calls == []
    assert 203 in closed_fds


def test_r3_context_pack_auto_embeds_check_referenced_test_files_safely(tmp_path: Path) -> None:
    import sys as sys_mod

    from oh_bros.contracts import AcceptanceCriterion

    repo = tmp_path / "repo"
    head = init_repo(repo)
    put(repo, "tests/test_invoice.py", "def test_total():\n    assert 1 == 1  # CHECK_TEST_SENTINEL\n")
    put(repo, "tests/test_nodeid.py", "def test_case():\n    assert True  # NODEID_SENTINEL\n")
    put(repo, "tests/blob.bin", b"\x00\x01\x02BINARY_SENTINEL\x00")
    put(repo, ".env", "SECRET_TOKEN=NEVER_EMBED\n")
    outside = put(tmp_path / "outside", "leak.py", "OUTSIDE_LEAK_SENTINEL\n")
    assert git(repo, "add", "tests/test_invoice.py", "tests/test_nodeid.py", "tests/blob.bin").returncode == 0
    assert git(
        repo, "-c", "user.name=Review", "-c", "user.email=review@example.invalid", "commit", "-m", "tests"
    ).returncode == 0
    head = git(repo, "rev-parse", "HEAD").stdout.strip()

    # 1. Check commands with no real repo files leave included_files untouched.
    cache = tmp_path / "packs"
    brief = TaskBrief(goal="fix", write_scope=["core.py"], files=[])
    no_file_pack = context_pack.build_context_pack(
        work_dir=repo,
        project_root=repo,
        base_commit=head,
        brief=brief,
        contract=ProjectContract(),
        all_checks=[AcceptanceCriterion(id="echo", text="echo", check="echo locked")],
        cache_dir=cache,
    )
    assert no_file_pack.included_files == ["core.py"]

    # 2. Check commands referencing real repo test files auto-embed them, while skipping secrets/binary/outside.
    checks = [
        AcceptanceCriterion(id="unit", text="unit", check=f'"{sys_mod.executable}" tests/test_invoice.py'),
        AcceptanceCriterion(id="node", text="node", check="pytest -q tests/test_nodeid.py::test_case"),
        AcceptanceCriterion(
            id="unsafe",
            text="unsafe",
            check=f'python .env tests/blob.bin ../outside/leak.py "{outside}" core.py',
        ),
    ]
    pack = context_pack.build_context_pack(
        work_dir=repo,
        project_root=repo,
        base_commit=head,
        brief=brief,
        contract=ProjectContract(),
        all_checks=checks,
        cache_dir=cache,
    )
    assert pack.included_files == ["core.py", "tests/test_invoice.py", "tests/test_nodeid.py"]
    assert "CHECK_TEST_SENTINEL" in pack.rendered_markdown
    assert "NODEID_SENTINEL" in pack.rendered_markdown
    assert "NEVER_EMBED" not in pack.model_dump_json()
    assert "BINARY_SENTINEL" not in pack.model_dump_json()
    assert "OUTSIDE_LEAK_SENTINEL" not in pack.model_dump_json()

    # 3. Mutating check-referenced file on dirty / non-git tree invalidates cache key and updates body.
    put(repo, "tests/test_invoice.py", "def test_total():\n    assert 2 == 2  # UPDATED_TEST_SENTINEL\n")
    dirty_pack = context_pack.build_context_pack(
        work_dir=repo,
        project_root=repo,
        base_commit=head,
        brief=brief,
        contract=ProjectContract(),
        all_checks=checks,
        cache_dir=cache,
    )
    assert not dirty_pack.cache_hit and dirty_pack.pack_id != pack.pack_id
    assert "UPDATED_TEST_SENTINEL" in dirty_pack.rendered_markdown

    nongit_p1 = context_pack.build_context_pack(
        work_dir=repo,
        project_root=repo,
        base_commit=None,
        brief=brief,
        contract=ProjectContract(),
        all_checks=checks,
        cache_dir=cache,
    )
    put(repo, "tests/test_invoice.py", "def test_total():\n    assert 3 == 3  # NONGIT_SENTINEL\n")
    nongit_p2 = context_pack.build_context_pack(
        work_dir=repo,
        project_root=repo,
        base_commit=None,
        brief=brief,
        contract=ProjectContract(),
        all_checks=checks,
        cache_dir=cache,
    )
    assert nongit_p2.pack_id != nongit_p1.pack_id
    assert "NONGIT_SENTINEL" in nongit_p2.rendered_markdown


def test_r3_venv_manifest_digest_tracks_standalone_pyc_outside_pycache(tmp_path: Path) -> None:
    work = fake_venv(tmp_path / "work", pyvenv="version = 3.12.1\n")
    cfg = ProjectContract()
    hydrate._write_hydrate_stamp(work, cfg)
    assert hydrate._hydrate_stamp_matches(work, cfg)
    base_digest = hydrate._compute_venv_manifest_digest(work)

    # `__pycache__` contents remain ignored so normal interpreter bytecode writes keep warm hits.
    put(work, ".venv/site-packages/pkg/__pycache__/__init__.cpython-312.pyc", b"\x00\x01\x02")
    assert hydrate._compute_venv_manifest_digest(work) == base_digest
    assert hydrate._hydrate_stamp_matches(work, cfg)

    # Standalone sourceless `.pyc` / `.pyo` outside `__pycache__` MUST invalidate on add, edit, and delete!
    standalone = put(work, ".venv/site-packages/vendor_only.pyc", b"PYC_V1")
    assert hydrate._compute_venv_manifest_digest(work) != base_digest
    assert not hydrate._hydrate_stamp_matches(work, cfg)

    hydrate._write_hydrate_stamp(work, cfg)
    assert hydrate._hydrate_stamp_matches(work, cfg)
    with_pyc_digest = hydrate._compute_venv_manifest_digest(work)

    standalone.write_bytes(b"PYC_V2")
    st = standalone.stat()
    os.utime(standalone, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))
    assert hydrate._compute_venv_manifest_digest(work) != with_pyc_digest
    assert not hydrate._hydrate_stamp_matches(work, cfg)

    hydrate._write_hydrate_stamp(work, cfg)
    assert hydrate._hydrate_stamp_matches(work, cfg)
    standalone.unlink()
    assert not hydrate._hydrate_stamp_matches(work, cfg)

    standalone_pyo = put(work, ".venv/site-packages/vendor_opt.pyo", b"PYO_V1")
    hydrate._write_hydrate_stamp(work, cfg)
    assert hydrate._hydrate_stamp_matches(work, cfg)
    standalone_pyo.unlink()
    assert not hydrate._hydrate_stamp_matches(work, cfg)


def test_r3_auto_handoff_single_fd_verified_bytes_no_double_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import mcp_server
    from oh_bros.contracts import (
        AgentRecord,
        ClaimedReport,
        HealthLevel,
        ModelOption,
        ModelTier,
        ObservedReport,
        TaskExecutionResult,
        TaskState,
    )
    from oh_bros.paths import ensure_dirs

    paths = resolve_paths()
    ensure_dirs(paths)
    task_id = "t-r3-single-fd"
    patch = auto_patch(tmp_path, task_id, 1)
    expected_bytes = patch.read_bytes()
    row = row_for(task_id, 1, {"task_id": task_id, "attempt": 1, "observed": obs_for(patch)})

    # 1. `_resolve_auto_handoff_bytes` returns verified bytes; `_resolve_auto_handoff` remains 2-tuple.
    mode, diff_p, raw_bytes = mcp_server._resolve_auto_handoff_bytes(row, paths=paths)
    assert mode == "carry_diff" and diff_p == patch and raw_bytes == expected_bytes
    assert mcp_server._resolve_auto_handoff(row, paths=paths) == ("carry_diff", patch)

    # 2. Descriptor-bound TOCTOU swap rejection on Windows (or POSIX O_NOFOLLOW|O_NONBLOCK check).
    if os.name == "nt":
        outside = put(tmp_path / "outside", "secret.patch", b"OUTSIDE_SECRET_PATCH\n")
        real_open = os.open

        def _swapped_open(path: Any, flags: int, *args: Any, **kwargs: Any) -> int:
            if Path(path).resolve() == patch.resolve():
                return real_open(outside, flags, *args, **kwargs)
            return real_open(path, flags, *args, **kwargs)

        with monkeypatch.context() as m:
            m.setattr(os, "open", _swapped_open)
            assert mcp_server._resolve_auto_handoff_bytes(row, paths=paths) == ("clean_base", None, None)

    # 3. Verify POSIX dir_fd + O_NOFOLLOW + O_NONBLOCK + FIFO rejection.
    import stat as stat_mod

    with monkeypatch.context() as m:
        fake_nofollow = 0x20000
        fake_nonblock = 0x800
        fake_dir = 0x10000
        m.setattr(mcp_server.sys, "platform", "linux")
        m.setattr(os, "O_NOFOLLOW", fake_nofollow, raising=False)
        m.setattr(os, "O_NONBLOCK", fake_nonblock, raising=False)
        m.setattr(os, "O_DIRECTORY", fake_dir, raising=False)
        calls: list[tuple[Any, int, Any]] = []
        fds = iter(range(300, 400))
        m.setattr(os, "open", lambda p, f, *a, dir_fd=None: calls.append((p, f, dir_fd)) or next(fds))
        m.setattr(os, "close", lambda fd: None)
        fifo_stat = os.stat_result((stat_mod.S_IFIFO | 0o600, 0, 0, 1, 0, 0, 0, 0, 0, 0))
        m.setattr(os, "fstat", lambda fd: fifo_stat)
        assert mcp_server._resolve_auto_handoff_bytes(row, paths=paths) == ("clean_base", None, None)
        assert calls[0][0] == "/"
        assert (calls[0][1] & fake_dir) == fake_dir
        assert calls[0][2] is None
        assert len(calls) >= 3
        for _, flags, dfd in calls[1:-1]:
            assert dfd is not None
            assert (flags & (fake_dir | fake_nofollow)) == (fake_dir | fake_nofollow)
        assert calls[-1][0] == "diff.patch"
        assert calls[-1][2] is not None
        assert (calls[-1][1] & (fake_nofollow | fake_nonblock)) == (fake_nofollow | fake_nonblock)

    # 4. End-to-end `oh_bros_decide(..., handoff_mode="auto")` MUST NEVER re-read `diff.patch` after
    #    `_resolve_auto_handoff_bytes` returns (simulating a disk swap right after verification!).
    ledger = Ledger(paths.db_path)
    repo = tmp_path / "decide_repo"
    init_repo(repo)
    agent = AgentRecord(
        agent_id="codex",
        adapter="codex",
        display_name="Codex",
        vendor="openai",
        family="openai",
        selected_binary="codex",
        health=HealthLevel.L3,
        default_model="flagship-model",
        capabilities=["code_read", "code_write"],
        model_options=[
            ModelOption(
                slug="flagship-model",
                provider="openai",
                provider_channel="codex:default",
                family="openai",
                tier=ModelTier.FLAGSHIP,
                efforts=["high"],
            )
        ],
    )
    ledger.save_agent_record(agent)
    monkeypatch.setattr(mcp_server.DiscoveryEngine, "discover", lambda *a, **kw: [agent])

    tid = prep(ledger, repo, "decide-auto-toctou", write_scope=["core.py"])
    ledger.enqueue_task_wait(task_id=tid, bucket_key="codex:default", pid=os.getpid())
    claim = ledger.try_claim_queued_attempt(task_id=tid, bucket_key="codex:default", pid=os.getpid())
    assert claim is not None
    att, slot = claim
    real_patch = auto_patch(tmp_path, tid, att)
    clean_bytes = real_patch.read_bytes()
    result = TaskExecutionResult(
        run_id=RUN,
        task_id=tid,
        attempt=att,
        state=TaskState.FAILED,
        claimed=ClaimedReport(status="failed"),
        observed=ObservedReport(
            agent_id="codex",
            family="openai",
            cwd=str(repo),
            exit_code=1,
            duration_s=1.0,
            diff_artifact_ref=str(real_patch),
        ),
    )
    assert ledger.commit_attempt_result(result=result, slot_id=slot)

    orig_resolve_bytes = mcp_server._resolve_auto_handoff_bytes
    resolve_calls = 0

    def _swap_after_single_verified_read(
        t_row: dict[str, Any], *, paths: Any = None
    ) -> tuple[Any, Path | None, bytes | None]:
        nonlocal resolve_calls
        resolve_calls += 1
        out = orig_resolve_bytes(t_row, paths=paths)
        # Immediately poison `diff.patch` on disk after the single verified read completes!
        real_patch.write_bytes(b"POISONED_SECOND_READ_PAYLOAD\n")
        return out

    monkeypatch.setattr(mcp_server, "_resolve_auto_handoff_bytes", _swap_after_single_verified_read)
    fresh_row = ledger.get_task(tid)
    assert fresh_row is not None
    receipt = json.loads(
        mcp_server.oh_bros_decide(
            RUN, tid, int(fresh_row["revision"]), "reroute", handoff_mode="auto", reroute_agent="codex"
        )
    )
    assert receipt["ok"] is True, receipt
    assert resolve_calls == 1
    updated = ledger.get_task(tid)
    assert updated is not None
    brief_out = json.loads(updated["brief_json"])
    assert brief_out["handoff_mode"] == "carry_diff"
    carry_path = Path(brief_out["carry_patch_path"])
    assert carry_path.read_bytes() == clean_bytes
    assert b"POISONED_SECOND_READ_PAYLOAD" not in carry_path.read_bytes()
    handoff_doc = Path(brief_out["upstream_refs"][-1])
    assert "POISONED_SECOND_READ_PAYLOAD" not in handoff_doc.read_text(encoding="utf-8")


# ── Codex Round-4 Regressions (Track A) ─────────────────────────────────────


def test_r4_clear_task_worktree_path_atomic_attempt_and_path_fenced(tmp_path: Path) -> None:
    ledger = make_ledger(tmp_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    tid = prep(ledger, repo, "atomic-clear-wt")
    sql_exec(ledger.db_path, "UPDATE tasks SET attempt = 1 WHERE task_id = ?", (tid,))
    ledger.set_task_paths(tid, prompt_path="/runs/a1/prompt.md", worktree_path="/wt/slot-1")

    # Wrong attempt MUST NOT clear worktree_path or touch prompt_path.
    assert ledger.clear_task_worktree_path(tid, attempt=2, expected_worktree_path="/wt/slot-1") is False
    row = ledger.get_task(tid)
    assert row is not None
    assert row["worktree_path"] == "/wt/slot-1"
    assert row["prompt_path"] == "/runs/a1/prompt.md"

    # Wrong expected_worktree_path MUST NOT clear worktree_path or touch prompt_path.
    assert ledger.clear_task_worktree_path(tid, attempt=1, expected_worktree_path="/wt/other") is False
    row = ledger.get_task(tid)
    assert row is not None
    assert row["worktree_path"] == "/wt/slot-1"
    assert row["prompt_path"] == "/runs/a1/prompt.md"

    # Exact match clears worktree_path atomically and leaves prompt_path completely untouched!
    assert ledger.clear_task_worktree_path(tid, attempt=1, expected_worktree_path="/wt/slot-1") is True
    row = ledger.get_task(tid)
    assert row is not None
    assert row["worktree_path"] == ""
    assert row["prompt_path"] == "/runs/a1/prompt.md"

    # Second identical clear is a no-op returning False.
    assert ledger.clear_task_worktree_path(tid, attempt=1, expected_worktree_path="/wt/slot-1") is False

    # Simulate Attempt 2 starting with a new worktree & prompt; stale Attempt 1 clear MUST NOT clobber either!
    sql_exec(ledger.db_path, "UPDATE tasks SET attempt = 2 WHERE task_id = ?", (tid,))
    ledger.set_task_paths(tid, prompt_path="/runs/a2/prompt.md", worktree_path="/wt/slot-2")
    assert ledger.clear_task_worktree_path(tid, attempt=1, expected_worktree_path="/wt/slot-2") is False
    assert ledger.clear_task_worktree_path(tid, attempt=1, expected_worktree_path="/wt/slot-1") is False
    row = ledger.get_task(tid)
    assert row is not None
    assert row["worktree_path"] == "/wt/slot-2"
    assert row["prompt_path"] == "/runs/a2/prompt.md"


def test_r4_worktree_pool_same_instance_g1_g2_unkeyed_release_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt_root = tmp_path / "wt"
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(wt_root))
    paths = resolve_paths()
    repo = tmp_path / "repo"
    head = init_repo(repo)
    ledger = make_ledger(tmp_path)

    # Vector A: clean G1 release -> G2 re-borrow in `task` mode on SAME pool instance -> unkeyed release REFUSED!
    t1 = prep(ledger, repo, "g1-clean", write_scope=["src/g1.py"])
    t2 = prep(ledger, repo, "g2-task", write_scope=["src/g2.py"])
    pool = worktree_pool.WorktreePool(ledger=ledger, paths=paths)
    pool.max_pool = 1
    bucket = worktree_pool._pool_bucket(repo, paths=paths)

    slot1, from_pool1 = pool.acquire(
        repo_root=repo, base_commit=head, target_dir=wt_root / "fb1", task_id=t1, lease_mode="task"
    )
    assert not from_pool1
    pool.release(repo_root=repo, work_dir=slot1, base_commit=head)
    assert pool._prior_slot_generations[slot1.resolve()] == 1

    slot2, from_pool2 = pool.acquire(
        repo_root=repo, base_commit=head, target_dir=wt_root / "fb2", task_id=t2, lease_mode="task"
    )
    assert from_pool2 and slot2 == slot1
    gen2 = pool.get_lock_generation(slot2)
    assert gen2 is not None
    marker2 = put(slot2, "g2_edit.txt", "keep-g2")

    # Delayed/stale G1 unkeyed release on the SAME pool instance MUST BE REFUSED while G2's task lease is live!
    pool.release(repo_root=repo, work_dir=slot2, base_commit=head, poisoned=True)
    assert slot2.exists() and marker2.read_text(encoding="utf-8") == "keep-g2"
    assert json.loads(pool._lock_path(bucket, slot2).read_text(encoding="utf-8"))["generation"] == gen2

    # Explicit keyed release with G2's generation succeeds cleanly!
    pool.release(repo_root=repo, work_dir=slot2, base_commit=head, task_id=t2, generation=gen2)
    assert not pool._lock_path(bucket, slot2).exists()

    # Vector B: unreleased G1 -> t1 cancelled -> G2 re-borrows on SAME pool instance (even `pid` mode!) ->
    # slot marked in `_ambiguous_slots` -> unkeyed release REFUSED!
    t3 = prep(ledger, repo, "g3-unreleased", write_scope=["src/g3.py"])
    slot3, from_pool3 = pool.acquire(
        repo_root=repo, base_commit=head, target_dir=wt_root / "fb3", task_id=t3, lease_mode="task"
    )
    assert from_pool3 and slot3 == slot1
    # Finalize t3 WITHOUT calling pool.release -> slot3 remains in `pool._acquired`!
    sql_exec(ledger.db_path, "UPDATE tasks SET state = 'cancelled' WHERE task_id = ?", (t3,))

    slot4, from_pool4 = pool.acquire(
        repo_root=repo, base_commit=head, target_dir=wt_root / "fb4", task_id="t4-pid", lease_mode="pid"
    )
    assert from_pool4 and slot4 == slot3
    assert slot4.resolve() in pool._ambiguous_slots
    gen4 = pool.get_lock_generation(slot4)
    assert gen4 is not None
    marker4 = put(slot4, "g4_edit.txt", "keep-g4")

    # Unkeyed release MUST BE REFUSED even in `pid` mode because slot is ambiguous!
    pool.release(repo_root=repo, work_dir=slot4, base_commit=head, poisoned=True)
    assert slot4.exists() and marker4.read_text(encoding="utf-8") == "keep-g4"
    assert json.loads(pool._lock_path(bucket, slot4).read_text(encoding="utf-8"))["generation"] == gen4

    # Explicit keyed release with G4's generation succeeds!
    pool.release(repo_root=repo, work_dir=slot4, base_commit=head, poisoned=True, task_id="t4-pid", generation=gen4)
    assert not slot4.exists()


def test_r4_worktree_pool_cross_process_and_inproc_selfcheck_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt_root = tmp_path / "wt"
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(wt_root))
    paths = resolve_paths()
    repo = tmp_path / "repo"
    head = init_repo(repo)
    ledger = make_ledger(tmp_path)

    tid = prep(ledger, repo, "sc-guard-task", write_scope=["src/sc.py"])
    pool = worktree_pool.WorktreePool(ledger=ledger, paths=paths)
    pool.max_pool = 1
    bucket = worktree_pool._pool_bucket(repo, paths=paths)
    slot, _ = pool.acquire(
        repo_root=repo, base_commit=head, target_dir=wt_root / "fb", task_id=tid, lease_mode="task"
    )
    gen = pool.get_lock_generation(slot)
    assert gen is not None
    lock = pool._lock_path(bucket, slot)
    sc_lock = bucket / worktree_pool._LOCKS_DIRNAME / f"{slot.name}.selfcheck.lock"

    # Cancel task in SQLite: normally lock would no longer be live!
    sql_exec(ledger.db_path, "UPDATE tasks SET state = 'cancelled' WHERE task_id = ?", (tid,))
    assert not pool._lock_is_live(lock)

    # 1. In-process refcounted guard (2 nested acquires) + sidecar lock.
    worktree_pool.acquire_selfcheck_worktree_guard(slot, paths=paths)
    worktree_pool.acquire_selfcheck_worktree_guard(slot, paths=paths)
    try:
        assert sc_lock.is_file()
        assert json.loads(sc_lock.read_text(encoding="utf-8"))["pid"] == os.getpid()
        assert worktree_pool.is_worktree_busy_in_selfcheck(slot, paths=paths) is True
        assert pool._lock_is_live(lock) is True  # LIVE even though SQLite task is cancelled!
        assert pool._claim_free_slot(bucket, "other", "pid") == []

        # release() MUST refuse even with exact task_id + generation + poisoned=True!
        pool.release(repo_root=repo, work_dir=slot, base_commit=head, poisoned=True, task_id=tid, generation=gen)
        assert slot.exists()

        # drain_cleanup_queue() MUST defer deletion WITHOUT dropping the cleanup queue item!
        ledger.enqueue_cleanup(str(slot), "git_worktree", "deferred selfcheck")
        assert pool.drain_cleanup_queue(repo_root=repo) == 0
        assert slot.exists()
        assert len(ledger.list_cleanup_queue()) == 1

        # First release decrements refcount 2 -> 1: sidecar stays, still guarded!
        worktree_pool.release_selfcheck_worktree_guard(slot, paths=paths)
        assert sc_lock.is_file()
        assert worktree_pool.is_worktree_busy_in_selfcheck(slot, paths=paths) is True
        assert pool._lock_is_live(lock) is True
    finally:
        worktree_pool.release_selfcheck_worktree_guard(slot, paths=paths)

    # After refcount hits 0: sidecar unlinked, no longer live!
    assert not sc_lock.exists()
    assert worktree_pool.is_worktree_busy_in_selfcheck(slot, paths=paths) is False
    assert pool._lock_is_live(lock) is False

    # 2. Cross-process sidecar guard (no in-process refcount, foreign live PID in `.selfcheck.lock`).
    foreign_pid = 987654
    put_lock(sc_lock, pid=foreign_pid, acquired_at=123456.0)
    with monkeypatch.context() as m:
        m.setattr(worktree_pool, "pid_is_alive", lambda pid: pid == foreign_pid)
        assert worktree_pool.is_worktree_busy_in_selfcheck(slot, paths=paths) is True
        assert pool._lock_is_live(lock) is True
        assert pool._claim_free_slot(bucket, "other", "pid") == []
        pool.release(repo_root=repo, work_dir=slot, base_commit=head, poisoned=True, task_id=tid, generation=gen)
        assert slot.exists()
        assert pool.drain_cleanup_queue(repo_root=repo) == 0
        assert slot.exists() and len(ledger.list_cleanup_queue()) == 1

    # Once foreign PID dies, sidecar is no longer live -> drain_cleanup_queue removes slot and clears queue!
    with monkeypatch.context() as m:
        m.setattr(worktree_pool, "pid_is_alive", lambda pid: False)
        assert worktree_pool.is_worktree_busy_in_selfcheck(slot, paths=paths) is False
        assert pool._lock_is_live(lock) is False
        assert pool.drain_cleanup_queue(repo_root=repo) == 1
        assert not slot.exists()
        assert ledger.list_cleanup_queue() == []


def test_r4_auto_handoff_posix_opens_abspath_no_resolve_and_verifies_samestat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import errno

    from oh_bros import mcp_server

    paths = resolve_paths()
    task_id = "t-r4-posix"
    patch = auto_patch(tmp_path, task_id, 1)
    other = put(tmp_path, "other.patch", "diff --git a/x b/x\n")
    expected_bytes = patch.read_bytes()
    row = row_for(task_id, 1, {"task_id": task_id, "attempt": 1, "observed": obs_for(patch)})

    fake_nofollow = 0x20000
    fake_nonblock = 0x800
    fake_dir = 0x10000
    fake_cloexec = 0x80000

    # 1. Verify full step-by-step walk from `/` through runs_canonical.parts[1:] + rel_parts and samestat proof.
    real_lstat = os.lstat
    patch_stat = real_lstat(patch)
    other_stat = real_lstat(other)
    runs_canonical = paths.runs_dir.resolve()
    expected_canonical = runs_canonical / RUN / "tasks" / task_id / "a1" / "diff.patch"
    expected_canonical_str = str(expected_canonical)

    with monkeypatch.context() as m:
        m.setattr(mcp_server.sys, "platform", "linux")
        m.setattr(os, "O_NOFOLLOW", fake_nofollow, raising=False)
        m.setattr(os, "O_NONBLOCK", fake_nonblock, raising=False)
        m.setattr(os, "O_DIRECTORY", fake_dir, raising=False)
        m.setattr(os, "O_CLOEXEC", fake_cloexec, raising=False)

        open_calls: list[tuple[Any, int, Any]] = []
        closed_fds: list[int] = []
        fds = iter(range(400, 500))
        m.setattr(os, "open", lambda p, f, *a, dir_fd=None: open_calls.append((p, f, dir_fd)) or next(fds))
        m.setattr(os, "close", lambda fd: closed_fds.append(fd))
        m.setattr(os, "fstat", lambda fd: patch_stat)
        chunks = iter([expected_bytes, b""])
        m.setattr(os, "read", lambda fd, n: next(chunks))

        mode, out_path, out_bytes = mcp_server._resolve_auto_handoff_bytes(row, paths=paths)
        assert mode == "carry_diff" and out_path == patch and out_bytes == expected_bytes
        assert open_calls[0][0] == "/"
        assert (open_calls[0][1] & (fake_dir | fake_cloexec)) == (fake_dir | fake_cloexec)
        assert open_calls[0][2] is None
        expected_walk = [*runs_canonical.parts[1:], RUN, "tasks", task_id, "a1", "diff.patch"]
        assert [c[0] for c in open_calls[1:]] == expected_walk
        assert all(c[2] is not None for c in open_calls[1:])
        for _, flags, _ in open_calls[1:-1]:
            assert (flags & (fake_dir | fake_nofollow | fake_cloexec)) == (fake_dir | fake_nofollow | fake_cloexec)
        assert (open_calls[-1][1] & (fake_nofollow | fake_nonblock | fake_cloexec)) == (
            fake_nofollow | fake_nonblock | fake_cloexec
        )
        # Every opened fd (including intermediate parent dir_fds and final leaf_fd) was closed cleanly.
        assert len(closed_fds) == len(open_calls)

        # 2. If any walked directory component was swapped to a symlink -> os.open raises ELOOP -> fails closed!
        def _eloop_open(p: Any, f: int, *a: Any, dir_fd: Any = None) -> int:
            if p == runs_canonical.parts[-1]:
                raise OSError(errno.ELOOP, "Too many levels of symbolic links")
            return next(fds)

        m.setattr(os, "open", _eloop_open)
        assert mcp_server._resolve_auto_handoff_bytes(row, paths=paths) == ("clean_base", None, None)

        # 3. If leaf lstat inode mismatches fstat(leaf_fd) (TOCTOU swap!) -> samestat fails closed!
        fds2 = iter(range(500, 600))
        m.setattr(os, "open", lambda p, f, *a, dir_fd=None: next(fds2))
        m.setattr(
            os,
            "lstat",
            lambda p: other_stat if str(p) == expected_canonical_str else real_lstat(p),
        )
        assert mcp_server._resolve_auto_handoff_bytes(row, paths=paths) == ("clean_base", None, None)


def test_r4_context_pack_v2_cache_key_and_strict_utf8_binary_filter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.contracts import AcceptanceCriterion

    assert context_pack._PACK_FORMAT_VERSION == "v2"

    repo = tmp_path / "repo"
    head = init_repo(repo)
    put(repo, "tests/utf8_ok.py", "# café unicode\nassert True\n")
    put(repo, "tests/non_nul_binary.dat", b"\xff\xfe\x80\x81BINARY_NO_NUL_SENTINEL")
    assert git(repo, "add", "tests/utf8_ok.py", "tests/non_nul_binary.dat").returncode == 0
    assert git(
        repo, "-c", "user.name=Review", "-c", "user.email=review@example.invalid", "commit", "-m", "utf8"
    ).returncode == 0
    head = git(repo, "rev-parse", "HEAD").stdout.strip()

    # 1. `_read_text_safe` strictly rejects NUL-free invalid UTF-8 while accepting valid UTF-8.
    resolved = repo.resolve()
    assert context_pack._read_text_safe(repo, resolved, "tests/non_nul_binary.dat") is None
    ok_text = context_pack._read_text_safe(repo, resolved, "tests/utf8_ok.py")
    assert ok_text is not None and "café" in ok_text

    # 2. `build_context_pack` excludes the NUL-free binary file even when referenced by checks/files.
    cache = tmp_path / "packs"
    brief = TaskBrief(goal="fix", write_scope=["core.py"], files=["tests/non_nul_binary.dat"])
    checks = [
        AcceptanceCriterion(
            id="chk",
            text="chk",
            check="python tests/utf8_ok.py tests/non_nul_binary.dat",
        )
    ]
    pack_v2 = context_pack.build_context_pack(
        work_dir=repo,
        project_root=repo,
        base_commit=head,
        brief=brief,
        contract=ProjectContract(),
        all_checks=checks,
        cache_dir=cache,
    )
    assert "tests/utf8_ok.py" in pack_v2.included_files
    assert "BINARY_NO_NUL_SENTINEL" not in pack_v2.model_dump_json()

    # 3. A v1 pack_id MUST NOT collide with a v2 pack_id for the exact same inputs!
    with monkeypatch.context() as m:
        m.setattr(context_pack, "_PACK_FORMAT_VERSION", "v1")
        v1_id = context_pack._compute_pack_id(
            project_root=repo,
            commit_or_fp=head,
            write_scope=brief.write_scope,
            files=brief.files,
            grading_checks=pack_v2.grading_checks,
            baseline_map=pack_v2.baseline_excerpts,
            max_chars=20_000,
            max_lines_per_file=120,
        )
    assert v1_id != pack_v2.pack_id


# ── Codex Round-5 Regressions (Track A) ─────────────────────────────────────


def test_r5_selfcheck_guard_mutex_ownership_and_fail_closed_on_io_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    wt_root = tmp_path / "wt"
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(wt_root))
    paths = resolve_paths()
    repo = tmp_path / "repo"
    head = init_repo(repo)
    ledger = make_ledger(tmp_path)

    tid = prep(ledger, repo, "r5-sc-owner", write_scope=["src/a.py"])
    pool = worktree_pool.WorktreePool(ledger=ledger, paths=paths)
    pool.max_pool = 1
    bucket = worktree_pool._pool_bucket(repo, paths=paths)
    slot, _ = pool.acquire(
        repo_root=repo, base_commit=head, target_dir=wt_root / "fb", task_id=tid, lease_mode="task"
    )
    gen = pool.get_lock_generation(slot)
    assert gen is not None
    lock = pool._lock_path(bucket, slot)
    sc_lock = bucket / worktree_pool._LOCKS_DIRNAME / f"{slot.name}.selfcheck.lock"
    key = slot.resolve()

    # 1. Acquires WorktreePool._bucket_mutex_for(bucket) and succeeds with matching task_id + generation.
    mutex_buckets: list[Path] = []
    real_mutex_for = worktree_pool.WorktreePool._bucket_mutex_for

    @contextmanager
    def _tracking_mutex(b: Path) -> Any:
        mutex_buckets.append(b)
        with real_mutex_for(b):
            yield

    with monkeypatch.context() as m:
        m.setattr(worktree_pool.WorktreePool, "_bucket_mutex_for", staticmethod(_tracking_mutex))
        assert worktree_pool.acquire_selfcheck_worktree_guard(
            slot, paths=paths, task_id=tid, generation=gen
        ) is True
        assert mutex_buckets == [bucket.resolve()]
        assert sc_lock.is_file()
        assert worktree_pool._ACTIVE_SELFCHECK_COUNTS.get(key) == 1
        worktree_pool.release_selfcheck_worktree_guard(slot, paths=paths)
        assert not sc_lock.exists()
        assert key not in worktree_pool._ACTIVE_SELFCHECK_COUNTS

    # 2. Wrong generation or wrong task_id MUST return False without writing sidecar or incrementing refcount!
    assert worktree_pool.acquire_selfcheck_worktree_guard(
        slot, paths=paths, task_id=tid, generation="stale-gen"
    ) is False
    assert worktree_pool.acquire_selfcheck_worktree_guard(
        slot, paths=paths, task_id="other-task", generation=gen
    ) is False
    assert not sc_lock.exists()
    assert key not in worktree_pool._ACTIVE_SELFCHECK_COUNTS

    # 3. Missing main lock fails closed when task_id or generation is supplied.
    saved_lock = lock.read_bytes()
    lock.unlink()
    try:
        assert worktree_pool.acquire_selfcheck_worktree_guard(
            slot, paths=paths, task_id=tid
        ) is False
        assert worktree_pool.acquire_selfcheck_worktree_guard(
            slot, paths=paths, generation=gen
        ) is False
        assert not sc_lock.exists()
        assert key not in worktree_pool._ACTIVE_SELFCHECK_COUNTS
    finally:
        lock.write_bytes(saved_lock)

    # 4. OSError during sidecar write/replace MUST fail closed (return False, clean tmp, NO refcount increment!).
    real_replace = Path.replace

    def _fail_sc_replace(self: Path, target: Path) -> Path:
        if target == sc_lock:
            raise OSError("simulated permission denied on .selfcheck.lock")
        return real_replace(self, target)

    with monkeypatch.context() as m:
        m.setattr(Path, "replace", _fail_sc_replace)
        assert worktree_pool.acquire_selfcheck_worktree_guard(
            slot, paths=paths, task_id=tid, generation=gen
        ) is False
    assert not sc_lock.exists()
    assert not list((bucket / worktree_pool._LOCKS_DIRNAME).glob("*.tmp"))
    assert key not in worktree_pool._ACTIVE_SELFCHECK_COUNTS

    # 5. sqlite3.Error while acquiring bucket mutex MUST fail closed (return False, NO refcount increment!).
    @contextmanager
    def _failing_mutex(b: Path) -> Any:
        raise sqlite3.OperationalError("database is locked")
        yield  # pragma: no cover

    with monkeypatch.context() as m:
        m.setattr(worktree_pool.WorktreePool, "_bucket_mutex_for", staticmethod(_failing_mutex))
        assert worktree_pool.acquire_selfcheck_worktree_guard(
            slot, paths=paths, task_id=tid, generation=gen
        ) is False
    assert not sc_lock.exists()
    assert key not in worktree_pool._ACTIVE_SELFCHECK_COUNTS

    # 6. Dedicated non-pooled worktree returns True and tracks in-process refcount cleanly.
    dedicated = tmp_path / "dedicated_wt"
    dedicated.mkdir()
    assert worktree_pool.acquire_selfcheck_worktree_guard(
        dedicated, paths=paths, task_id=tid, generation=None
    ) is True
    assert worktree_pool._ACTIVE_SELFCHECK_COUNTS.get(dedicated.resolve()) == 1
    worktree_pool.release_selfcheck_worktree_guard(dedicated, paths=paths)
    assert dedicated.resolve() not in worktree_pool._ACTIVE_SELFCHECK_COUNTS


def test_r5_release_strict_task_id_equality_rejects_unowned_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bucket = tmp_path / "pool" / "bucket"
    pool = make_pool(bucket, monkeypatch)
    slot = bucket / "slot-strict-task"
    marker = put(slot, "keep.txt", "keep")
    lock = pool._lock_path(bucket, slot)
    # Disk lock is held by a `task_id=None` pid borrower (unowned task_id).
    put_lock(lock, pid=os.getpid(), task_id=None, lease_mode="pid", generation="unowned-gen")
    pool._acquired[pool._slot_key(slot)] = (None, "unowned-gen")

    calls: list[str] = []
    monkeypatch.setattr(pool, "_reset_pooled_worktree", lambda *a, **kw: calls.append("reset") or True)
    monkeypatch.setattr(pool, "_destroy_worktree", lambda *a, **kw: calls.append("destroy"))

    repo = tmp_path / "repo"
    repo.mkdir()
    # Passing a non-None task_id MUST NEVER match an on-disk lock with `task_id=None` (even with same generation!).
    pool.release(repo_root=repo, work_dir=slot, base_commit="base", task_id="t-caller")
    pool.release(
        repo_root=repo, work_dir=slot, base_commit="base", task_id="t-caller", generation="unowned-gen"
    )
    assert calls == []
    assert marker.read_text(encoding="utf-8") == "keep"
    assert json.loads(lock.read_text(encoding="utf-8"))["generation"] == "unowned-gen"

    # Explicit matching `task_id=None` + `generation="unowned-gen"` succeeds cleanly.
    pool.release(repo_root=repo, work_dir=slot, base_commit="base", task_id=None, generation="unowned-gen")
    assert calls == ["reset"]
    assert not lock.exists()


def test_r5_auto_handoff_posix_pre_resolve_guard_and_macos_var_canonicalization(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import mcp_server

    paths = resolve_paths()
    task_id = "t-r5-guard"
    patch = auto_patch(tmp_path, task_id, 1)
    expected_bytes = patch.read_bytes()
    row = row_for(task_id, 1, {"task_id": task_id, "attempt": 1, "observed": obs_for(patch)})

    # 1. Symlinked `runs_dir` OR `data_dir` MUST be rejected BEFORE `Path.resolve()` is ever called!
    for bad_dir in (paths.runs_dir, paths.data_dir):
        resolve_called = False
        orig_resolve = Path.resolve

        def _fail_if_resolve(self: Path, *args: Any, **kwargs: Any) -> Path:
            nonlocal resolve_called
            resolve_called = True
            return orig_resolve(self, *args, **kwargs)

        with monkeypatch.context() as m:
            m.setattr(mcp_server.sys, "platform", "linux")
            m.setattr(mcp_server, "is_reparse_or_symlink", lambda p, bd=bad_dir: Path(p) == bd)
            m.setattr(Path, "resolve", _fail_if_resolve)
            assert mcp_server._resolve_auto_handoff_bytes(row, paths=paths) == ("clean_base", None, None)
            assert resolve_called is False

    # 2. Simulate macOS OS-level `/var` -> `/private/var` ancestor symlink:
    #    `data_dir` and `runs_dir` are real dirs, while an ancestor resolves to a canonical prefix.
    fake_nofollow = 0x20000
    fake_nonblock = 0x800
    fake_dir = 0x10000
    fake_cloexec = 0x80000
    patch_stat = os.lstat(patch)
    canon_runs = tmp_path / "private" / "data" / "runs"
    canon_patch = canon_runs / RUN / "tasks" / task_id / "a1" / "diff.patch"
    canon_patch.parent.mkdir(parents=True, exist_ok=True)
    canon_patch.write_bytes(expected_bytes)
    orig_resolve = Path.resolve

    def _macos_resolve(self: Path, *args: Any, **kwargs: Any) -> Path:
        assert self not in (paths.data_dir, paths.runs_dir, patch)
        if self == paths.data_dir.parent:
            return (tmp_path / "private").resolve()
        return orig_resolve(self, *args, **kwargs)

    with monkeypatch.context() as m:
        m.setattr(mcp_server.sys, "platform", "darwin")
        m.setattr(Path, "resolve", _macos_resolve)
        m.setattr(os, "O_NOFOLLOW", fake_nofollow, raising=False)
        m.setattr(os, "O_NONBLOCK", fake_nonblock, raising=False)
        m.setattr(os, "O_DIRECTORY", fake_dir, raising=False)
        m.setattr(os, "O_CLOEXEC", fake_cloexec, raising=False)
        open_calls: list[tuple[Any, int, Any]] = []
        fds = iter(range(700, 800))
        m.setattr(os, "open", lambda p, f, *a, dir_fd=None: open_calls.append((p, f, dir_fd)) or next(fds))
        m.setattr(os, "close", lambda fd: None)
        m.setattr(os, "fstat", lambda fd: patch_stat)
        m.setattr(os, "lstat", lambda p: patch_stat if str(p) == str(canon_patch.resolve()) else os.stat(p))
        chunks = iter([expected_bytes, b""])
        m.setattr(os, "read", lambda fd, n: next(chunks))

        mode, out_path, out_bytes = mcp_server._resolve_auto_handoff_bytes(row, paths=paths)
        assert mode == "carry_diff" and out_path == patch and out_bytes == expected_bytes
        assert open_calls[0][0] == "/"
        assert [c[0] for c in open_calls[1:]] == [
            *canon_runs.resolve().parts[1:], RUN, "tasks", task_id, "a1", "diff.patch"
        ]

        # A symlink component under `runs_dir` MUST still be rejected!
        m.setattr(mcp_server, "is_reparse_or_symlink", lambda p: Path(p) == patch.parent)
        assert mcp_server._resolve_auto_handoff_bytes(row, paths=paths) == ("clean_base", None, None)


def test_r5_context_pack_streaming_strict_utf8_across_512k_boundary_and_tail_binary(
    tmp_path: Path,
) -> None:
    work = tmp_path / "work"
    work.mkdir()
    resolved = work.resolve()
    cap = context_pack._MAX_FILE_BYTES  # 524,288 bytes (8 * 64 KiB)

    # 1. Valid 3-byte Chinese char '中' straddling byte 524,288 (`b"\xe4"` at 524287, `b"\xb8\xad"` at 524288..524289).
    zh_bytes = "中".encode("utf-8")
    assert len(zh_bytes) == 3
    put(work, "zh_straddle.py", b"a" * (cap - 1) + zh_bytes + b"b" * 1000)
    zh_text = context_pack._read_text_safe(work, resolved, "zh_straddle.py")
    assert zh_text is not None
    assert zh_text == ("a" * (cap - 1) + "中")

    # 2. Valid 4-byte emoji '🚀' straddling byte 524,288 (2 bytes before, 2 bytes after).
    emoji_bytes = "🚀".encode("utf-8")
    assert len(emoji_bytes) == 4
    put(work, "emoji_straddle.py", b"x" * (cap - 2) + emoji_bytes + b"y" * 2048)
    emoji_text = context_pack._read_text_safe(work, resolved, "emoji_straddle.py")
    assert emoji_text is not None
    assert emoji_text == ("x" * (cap - 2) + "🚀")

    # 3. NUL byte AFTER byte 524,288 MUST still reject the entire file as binary!
    put(work, "tail_nul.dat", b"TAIL_NUL_HEAD_SENTINEL\n" + b"a" * (cap + 70_000) + b"\x00tail")
    assert context_pack._read_text_safe(work, resolved, "tail_nul.dat") is None

    # 4. Invalid UTF-8 byte AFTER byte 524,288 MUST still reject the entire file as binary!
    put(work, "tail_bad_utf8.dat", b"TAIL_BAD_UTF8_HEAD_SENTINEL\n" + b"a" * (cap + 70_000) + b"\xff\xfe")
    assert context_pack._read_text_safe(work, resolved, "tail_bad_utf8.dat") is None

    # 5. Truncated multi-byte UTF-8 sequence at EOF past 512 KiB MUST reject via `final=True` flush!
    put(work, "tail_truncated_utf8.dat", b"a" * (cap + 10_000) + b"\xe4\xb8")
    assert context_pack._read_text_safe(work, resolved, "tail_truncated_utf8.dat") is None

    # 6. `build_context_pack` embeds valid straddling UTF-8 file, excludes >512 KiB tail-binary
    #    check-referenced files, and never embeds head bytes of explicit >512 KiB binary files.
    from oh_bros.contracts import AcceptanceCriterion

    brief = TaskBrief(
        goal="check utf8 streaming",
        write_scope=["zh_straddle.py"],
        files=["tail_nul.dat"],
    )
    checks = [
        AcceptanceCriterion(
            id="chk",
            text="chk",
            check="python zh_straddle.py tail_bad_utf8.dat",
        )
    ]
    pack = context_pack.build_context_pack(
        work_dir=work,
        project_root=work,
        base_commit="",
        brief=brief,
        contract=ProjectContract(),
        all_checks=checks,
    )
    assert "zh_straddle.py" in pack.included_files
    assert "tail_bad_utf8.dat" not in pack.included_files
    assert "TAIL_NUL_HEAD_SENTINEL" not in pack.rendered_markdown
    assert "TAIL_BAD_UTF8_HEAD_SENTINEL" not in pack.rendered_markdown


# ── Codex Round-6 Regressions (Track A) ─────────────────────────────────────


def test_r6_selfcheck_guard_fails_closed_on_unresolved_generation_or_reparse_workdir(
    tmp_path: Path,
) -> None:
    paths = resolve_paths()

    # 1. Caller holding a pool generation MUST fail closed when `work_dir` does not resolve to a pool slot.
    non_pool = tmp_path / "not_a_pool_dir"
    non_pool.mkdir()
    assert worktree_pool.acquire_selfcheck_worktree_guard(
        non_pool, paths=paths, task_id="t-r6", generation="pool-gen-1"
    ) is False
    assert non_pool.resolve() not in worktree_pool._ACTIVE_SELFCHECK_COUNTS

    # 2. A symlink/junction `work_dir` MUST fail closed even with `generation=None`.
    target = tmp_path / "real_target"
    target.mkdir()
    reparse_dir = tmp_path / "reparse_wt"
    if os.name == "nt":
        import _winapi

        _winapi.CreateJunction(str(target), str(reparse_dir))
    else:
        reparse_dir.symlink_to(target, target_is_directory=True)

    assert worktree_pool.acquire_selfcheck_worktree_guard(
        reparse_dir, paths=paths, task_id="t-r6", generation=None
    ) is False
    assert worktree_pool.acquire_selfcheck_worktree_guard(
        reparse_dir, paths=paths, task_id="t-r6", generation="pool-gen-1"
    ) is False
    assert target.resolve() not in worktree_pool._ACTIVE_SELFCHECK_COUNTS
    assert reparse_dir not in worktree_pool._ACTIVE_SELFCHECK_COUNTS


def test_r6_auto_handoff_posix_never_resolves_runs_data_or_diff_and_walks_from_anchor_parent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import errno
    from dataclasses import replace

    from oh_bros import mcp_server

    paths = resolve_paths()
    task_id = "t-r6-anchor"
    patch = auto_patch(tmp_path, task_id, 1)
    expected_bytes = patch.read_bytes()
    row = row_for(task_id, 1, {"task_id": task_id, "attempt": 1, "observed": obs_for(patch)})

    fake_nofollow = 0x20000
    fake_nonblock = 0x800
    fake_dir = 0x10000
    fake_cloexec = 0x80000
    patch_stat = os.lstat(patch)
    orig_resolve = Path.resolve

    # 1. Under `data_dir`: ONLY `data_dir.parent.resolve()` may be called — NEVER `data_dir`, `runs_dir`, or `patch`.
    resolved_paths: list[Path] = []

    def _recording_resolve(self: Path, *args: Any, **kwargs: Any) -> Path:
        resolved_paths.append(self)
        return orig_resolve(self, *args, **kwargs)

    with monkeypatch.context() as m:
        m.setattr(mcp_server.sys, "platform", "linux")
        m.setattr(Path, "resolve", _recording_resolve)
        m.setattr(os, "O_NOFOLLOW", fake_nofollow, raising=False)
        m.setattr(os, "O_NONBLOCK", fake_nonblock, raising=False)
        m.setattr(os, "O_DIRECTORY", fake_dir, raising=False)
        m.setattr(os, "O_CLOEXEC", fake_cloexec, raising=False)
        open_calls: list[tuple[Any, int, Any]] = []
        fds = iter(range(800, 900))
        m.setattr(os, "open", lambda p, f, *a, dir_fd=None: open_calls.append((p, f, dir_fd)) or next(fds))
        m.setattr(os, "close", lambda fd: None)
        m.setattr(os, "fstat", lambda fd: patch_stat)
        chunks = iter([expected_bytes, b""])
        m.setattr(os, "read", lambda fd, n: next(chunks))

        mode, out_path, out_bytes = mcp_server._resolve_auto_handoff_bytes(row, paths=paths)
        assert mode == "carry_diff" and out_path == patch and out_bytes == expected_bytes
        assert resolved_paths == [paths.data_dir.parent]
        assert paths.data_dir not in resolved_paths
        assert paths.runs_dir not in resolved_paths
        assert patch not in resolved_paths
        # Both `data` and `runs` segments were walked with O_NOFOLLOW from the anchor parent!
        walked = [c[0] for c in open_calls[1:]]
        assert walked[-7:] == [paths.data_dir.name, paths.runs_dir.name, RUN, "tasks", task_id, "a1", "diff.patch"]

        # Swapping `data` OR `runs` to a symlink during walk raises ELOOP -> fails closed!
        for swapped_seg in (paths.data_dir.name, paths.runs_dir.name):
            fds_eloop = iter(range(900, 1000))

            def _eloop_on(p: Any, f: int, *a: Any, dir_fd: Any = None, target: str = swapped_seg) -> int:
                if p == target:
                    raise OSError(errno.ELOOP, "symlink swap")
                return next(fds_eloop)

            m.setattr(os, "open", _eloop_on)
            assert mcp_server._resolve_auto_handoff_bytes(row, paths=paths) == ("clean_base", None, None)

        # 2. Custom `runs_dir` outside `data_dir`: resolves ONLY `runs_dir.parent`.
        custom_runs = tmp_path / "standalone_runs"
        custom_patch = custom_runs / RUN / "tasks" / task_id / "a1" / "diff.patch"
        custom_patch.parent.mkdir(parents=True, exist_ok=True)
        custom_patch.write_bytes(expected_bytes)
        custom_stat = os.lstat(custom_patch)
        custom_paths = replace(paths, runs_dir=custom_runs)
        custom_row = row_for(task_id, 1, {"task_id": task_id, "attempt": 1, "observed": obs_for(custom_patch)})

        resolved_paths.clear()
        open_calls.clear()
        fds_custom = iter(range(1000, 1100))
        m.setattr(os, "open", lambda p, f, *a, dir_fd=None: open_calls.append((p, f, dir_fd)) or next(fds_custom))
        m.setattr(os, "fstat", lambda fd: custom_stat)
        chunks_custom = iter([expected_bytes, b""])
        m.setattr(os, "read", lambda fd, n: next(chunks_custom))

        mode2, out_path2, out_bytes2 = mcp_server._resolve_auto_handoff_bytes(custom_row, paths=custom_paths)
        assert mode2 == "carry_diff" and out_path2 == custom_patch and out_bytes2 == expected_bytes
        assert resolved_paths == [custom_runs.parent]
        assert [c[0] for c in open_calls[1:]][-6:] == [
            custom_runs.name, RUN, "tasks", task_id, "a1", "diff.patch"
        ]


def test_r6_context_pack_fingerprint_streams_full_file_past_512k_boundary(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    head = init_repo(repo)
    cache = tmp_path / "packs"
    cap = context_pack._MAX_FILE_BYTES  # 524,288 bytes
    prefix = b"BIG_HEAD_SENTINEL = 1\n" + b"a" * (cap + 4096)

    # Start with a >512 KiB dirty valid UTF-8 file -> cached pack embeds its content.
    put(repo, "big.py", prefix + b"# tail-v1\n")
    brief = TaskBrief(goal="inspect big", write_scope=["core.py"], files=["big.py"])
    resolved = repo.resolve()
    fp1 = context_pack._content_fingerprint(repo, resolved, ["big.py"])
    pack1 = build(repo, head, cache, brief)
    assert "BIG_HEAD_SENTINEL" in pack1.rendered_markdown

    # Mutate ONLY bytes AFTER byte 524,288 into valid UTF-8 v2 -> fingerprint & pack_id MUST change!
    put(repo, "big.py", prefix + b"# tail-v2\n")
    fp2 = context_pack._content_fingerprint(repo, resolved, ["big.py"])
    assert fp2 != fp1
    pack2 = build(repo, head, cache, brief)
    assert not pack2.cache_hit and pack2.pack_id != pack1.pack_id
    assert "BIG_HEAD_SENTINEL" in pack2.rendered_markdown

    # Mutate ONLY bytes AFTER byte 524,288 into NUL/invalid UTF-8 tail -> cache miss AND body omitted!
    put(repo, "big.py", prefix + b"\x00\xff\xfeTAIL_BINARY")
    fp3 = context_pack._content_fingerprint(repo, resolved, ["big.py"])
    assert fp3 not in (fp1, fp2)
    pack3 = build(repo, head, cache, brief)
    assert not pack3.cache_hit and pack3.pack_id not in (pack1.pack_id, pack2.pack_id)
    assert "BIG_HEAD_SENTINEL" not in pack3.rendered_markdown
