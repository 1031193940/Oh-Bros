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
    assert observed and observed[0]["lease_mode"] == "pid" and observed[0]["task_id"] is None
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
