"""Pre-warmed Git worktree pool with <2s checkout reset and Windows lock-retry cleanup.

Busy markers live OUTSIDE every worktree (`<bucket>/_locks/<slot>.lock`), so `git clean`, the scope guard or a
hostile worker can never delete them. A lock is only recovered as stale when its recorded PID is no longer alive.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import time
import uuid
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any, Literal

from oh_bros.paths import OhBrosPaths, load_yaml_file, resolve_worktree_root
from oh_bros.storage.sqlite_ledger import Ledger, pid_is_alive
from oh_bros.workspace.hydrate import compute_lockfile_digest, remove_entry
from oh_bros.workspace.isolation import IS_WINDOWS, _run_git, is_reparse_or_symlink

MAX_POOL_PER_KEY = 4
_KEEP_EXCLUDES = [".venv", "node_modules", ".oh-bros-cargo-target"]
_LOCKS_DIRNAME = "_locks"
_LEGACY_MARKER = ".oh-bros-pool-busy"


def _pool_bucket(project_root: Path, paths: OhBrosPaths | None = None) -> Path:
    wt_root = resolve_worktree_root(project_root, paths=paths)
    repo_hash = hashlib.sha256(str(project_root.resolve()).encode("utf-8")).hexdigest()[:10]
    lock_hash = compute_lockfile_digest(project_root)
    return wt_root / "pool" / f"{repo_hash}-{lock_hash}"


def load_max_worktree_pool(paths: OhBrosPaths | None) -> int:
    if paths is None:
        return MAX_POOL_PER_KEY
    try:
        prefs = load_yaml_file(paths.config_dir / "preferences.yaml")
    except Exception:
        return MAX_POOL_PER_KEY
    conc = prefs.get("concurrency") if isinstance(prefs, dict) else None
    raw = conc.get("max_worktree_pool") if isinstance(conc, dict) else None
    try:
        val = int(raw) if raw is not None else MAX_POOL_PER_KEY
    except (TypeError, ValueError):
        return MAX_POOL_PER_KEY
    return max(0, min(val, 64))


class WorktreePool:
    """Manages reusable hydrated Git worktrees keyed by `(repo_hash, lockfile_digest)`."""

    def __init__(self, ledger: Ledger | None = None, paths: OhBrosPaths | None = None) -> None:
        self.ledger = ledger
        self.paths = paths
        self.max_pool = load_max_worktree_pool(paths)

    # ── Lock helpers (outside the worktree) ───────────────────────────────────

    @staticmethod
    def _locks_dir(bucket: Path) -> Path:
        return bucket / _LOCKS_DIRNAME

    def _lock_path(self, bucket: Path, slot: Path) -> Path:
        return self._locks_dir(bucket) / f"{slot.name}.lock"

    @contextmanager
    def _bucket_mutex(self, bucket: Path) -> Iterator[None]:
        """Short cross-process critical section (auto-released if the holder dies)."""
        locks = self._locks_dir(bucket)
        locks.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(str(locks / ".mutex.sqlite"), timeout=60)) as mutex:
            mutex.execute("BEGIN IMMEDIATE")
            try:
                yield
            finally:
                try:
                    mutex.execute("ROLLBACK")
                except sqlite3.Error:
                    pass

    @staticmethod
    def _read_lock(lock: Path) -> dict[str, Any] | None:
        try:
            data = json.loads(lock.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {}
        except FileNotFoundError:
            return None
        except (OSError, ValueError):
            return {}

    def _lock_is_live(self, lock: Path) -> bool:
        info = self._read_lock(lock)
        if info is None:
            return False
        if info.get("lease_mode") == "task":
            # Task-scoped persistent write lease: never reclaimed by dead-PID checks. It is LIVE unless the
            # owning task is finalized (`cancelled`, or `accepted` with `integrated`). Missing ledger / task
            # fails closed (live).
            if self.ledger is None:
                return True
            task_id = info.get("task_id")
            if not task_id:
                return True
            row = self.ledger.get_task(task_id)
            if row is None:
                return True
            state = row.get("state")
            if state == "cancelled":
                return False
            if state == "accepted" and bool(row.get("integrated")):
                return False
            return True
        try:
            pid = int(info.get("pid", 0))
        except (TypeError, ValueError):
            pid = 0
        if pid <= 0:
            # Unparseable / half-written marker: honour it only while it is young
            try:
                return (time.time() - lock.stat().st_mtime) < 120
            except OSError:
                return False
        return pid_is_alive(pid)

    @staticmethod
    def _write_lock(lock: Path, task_id: str | None, lease_mode: Literal["pid", "task"] = "pid") -> None:
        payload = {
            "pid": os.getpid(),
            "task_id": task_id,
            "lease_mode": lease_mode,
            "acquired_at": time.time(),
            "generation": uuid.uuid4().hex,
        }
        tmp = lock.with_name(f"{lock.name}.{os.getpid()}.{uuid.uuid4().hex[:6]}.tmp")
        tmp.write_bytes(json.dumps(payload).encode("utf-8"))
        tmp.replace(lock)

    def _claim_free_slot(
        self, bucket: Path, task_id: str | None, lease_mode: Literal["pid", "task"] = "pid"
    ) -> list[Path]:
        """Return pooled slots this process now owns (locked), in preference order."""
        claimed: list[Path] = []
        with self._bucket_mutex(bucket):
            for entry in sorted(bucket.iterdir()):
                if entry.name == _LOCKS_DIRNAME or not entry.is_dir():
                    continue
                lock = self._lock_path(bucket, entry)
                if lock.exists() and self._lock_is_live(lock):
                    continue
                self._write_lock(lock, task_id, lease_mode)
                claimed.append(entry)
                break
        return claimed

    def _unlock(self, bucket: Path, slot: Path) -> None:
        lock = self._lock_path(bucket, slot)
        try:
            with self._bucket_mutex(bucket):
                info = self._read_lock(lock)
                if info is None:
                    return
                if info and int(info.get("pid", 0) or 0) not in (0, os.getpid()) and self._lock_is_live(lock):
                    return  # never steal a live peer's lock
                lock.unlink(missing_ok=True)
        except (OSError, sqlite3.Error):
            pass

    # ── Public API ───────────────────────────────────────────────────────────

    def acquire(
        self,
        *,
        repo_root: Path,
        base_commit: str,
        target_dir: Path,
        task_id: str | None = None,
        allow_pool: bool = True,
        lease_mode: Literal["pid", "task"] = "pid",
    ) -> tuple[Path, bool]:
        """Try to check out a pre-warmed worktree from the pool and reset it to `base_commit`.

        Returns `(worktree_path, from_pool)`. If pool is empty (or `allow_pool=False`), creates a fresh dedicated
        worktree at `target_dir`. Write tasks pass `lease_mode="task"` so their slot is never reclaimed by a dead-PID
        check; it stays live until the owning task is integrated or cancelled.
        """
        bucket = _pool_bucket(repo_root, paths=self.paths)
        if allow_pool and self.max_pool > 0:
            if bucket.is_dir():
                for _ in range(self.max_pool + 1):
                    try:
                        claimed = self._claim_free_slot(bucket, task_id, lease_mode)
                    except (OSError, sqlite3.Error):
                        break
                    if not claimed:
                        break
                    entry = claimed[0]
                    (entry / _LEGACY_MARKER).unlink(missing_ok=True)
                    if self._reset_pooled_worktree(entry, base_commit):
                        return entry, True
                    # Dirty/broken pooled entry -> destroy (while still locked) and continue
                    self._destroy_worktree(repo_root, entry)
                    self._lock_path(bucket, entry).unlink(missing_ok=True)
            # No reusable slot: mint a fresh fixed-path slot directly under the bucket when capacity remains.
            slot = self._create_fixed_path_slot(bucket, repo_root, base_commit, task_id, lease_mode)
            if slot is not None:
                return slot, False

        # Cold path: create fresh detached worktree
        target_dir.parent.mkdir(parents=True, exist_ok=True)
        if target_dir.exists():
            self._destroy_worktree(repo_root, target_dir)
        wt_args = ["worktree", "add", "--detach", str(target_dir), base_commit]
        if IS_WINDOWS:
            wt_args = ["-c", "core.longpaths=true", *wt_args]
        res = _run_git(repo_root, wt_args)
        if res.returncode != 0:
            raise RuntimeError(f"git worktree add failed: {res.stderr.strip()}")
        return target_dir, False

    def _create_fixed_path_slot(
        self,
        bucket: Path,
        repo_root: Path,
        base_commit: str,
        task_id: str | None,
        lease_mode: Literal["pid", "task"],
    ) -> Path | None:
        """Create a new pooled slot at a fixed `bucket/slot-<hex>` path; returns `None` when capacity is full.

        The lock (with `lease_mode` + `task_id`) is written BEFORE `git worktree add` so a concurrent borrower can
        never claim the half-created slot. `-c core.longpaths=true` is preserved on Windows.
        """
        try:
            with self._bucket_mutex(bucket):
                existing_slots = [
                    p for p in bucket.iterdir() if p.is_dir() and p.name != _LOCKS_DIRNAME
                ]
                if len(existing_slots) >= self.max_pool:
                    return None
                slot = bucket / f"slot-{uuid.uuid4().hex[:10]}"
                lock = self._lock_path(bucket, slot)
                self._write_lock(lock, task_id, lease_mode)
                try:
                    wt_args = ["worktree", "add", "--detach", str(slot), base_commit]
                    if IS_WINDOWS:
                        wt_args = ["-c", "core.longpaths=true", *wt_args]
                    res = _run_git(repo_root, wt_args)
                    if res.returncode != 0:
                        lock.unlink(missing_ok=True)
                        raise RuntimeError(f"git worktree add failed: {res.stderr.strip()}")
                    return slot
                except Exception:
                    lock.unlink(missing_ok=True)
                    raise
        except (OSError, sqlite3.Error):
            return None

    def release(self, *, repo_root: Path, work_dir: Path, base_commit: str, poisoned: bool = False) -> None:
        """Return a clean worktree to the warm pool (up to `max_worktree_pool`), else destroy it."""
        bucket = _pool_bucket(repo_root, paths=self.paths)
        try:
            work_dir.resolve().relative_to(bucket.resolve())
            in_bucket = True
        except ValueError:
            in_bucket = False

        if not work_dir.exists():
            if in_bucket:
                self._unlock(bucket, work_dir)
            return
        if poisoned:
            self._destroy_worktree(repo_root, work_dir)
            if in_bucket and not os.path.lexists(work_dir):
                self._unlock(bucket, work_dir)
            return

        bucket.mkdir(parents=True, exist_ok=True)

        # Already inside bucket? Just reset & clear busy lock
        if in_bucket:
            if self._reset_pooled_worktree(work_dir, base_commit):
                self._unlock(bucket, work_dir)
                return
            self._destroy_worktree(repo_root, work_dir)
            if not os.path.lexists(work_dir):
                self._unlock(bucket, work_dir)
            return

        # Move fresh hydrated worktree into pool if capacity remains (serialized under bucket mutex;
        # dest is locked BEFORE the move and unlocked ONLY after `.venv` cleanup or destruction finishes).
        if self.max_pool > 0 and self._reset_pooled_worktree(work_dir, base_commit):
            dest: Path | None = None
            moved = False
            try:
                with self._bucket_mutex(bucket):
                    existing_pooled = [
                        p for p in bucket.iterdir() if p.is_dir() and p.name != _LOCKS_DIRNAME
                    ]
                    if len(existing_pooled) < self.max_pool:
                        cand = bucket / f"slot-{uuid.uuid4().hex[:10]}"
                        lock = self._lock_path(bucket, cand)
                        self._write_lock(lock, None)
                        try:
                            mv = _run_git(repo_root, ["worktree", "move", str(work_dir), str(cand)])
                            if mv.returncode == 0 and cand.exists():
                                dest = cand
                                moved = True
                            else:
                                if cand.exists():
                                    self._destroy_worktree(repo_root, cand)
                                lock.unlink(missing_ok=True)
                        except Exception:
                            lock.unlink(missing_ok=True)
                            raise
            except (OSError, sqlite3.Error):
                moved = False
                dest = None

            if moved and dest is not None:
                cleanup_failed = False
                try:
                    (dest / _LEGACY_MARKER).unlink(missing_ok=True)
                    # venv launchers / editable `.pth` files still point at the OLD path -> force clean re-hydration
                    venv = dest / ".venv"
                    if os.path.lexists(venv):
                        if is_reparse_or_symlink(venv) or venv.is_file():
                            remove_entry(venv)
                        else:
                            shutil.rmtree(venv)
                except OSError:
                    cleanup_failed = True
                    self._destroy_worktree(repo_root, dest)
                finally:
                    if not cleanup_failed or not os.path.lexists(dest):
                        self._unlock(bucket, dest)
                return

        self._destroy_worktree(repo_root, work_dir)

    def _reset_pooled_worktree(self, wt: Path, base_commit: str) -> bool:
        r1 = _run_git(wt, ["checkout", "--force", "--detach", base_commit])
        if r1.returncode != 0:
            return False
        r2 = _run_git(wt, ["reset", "--hard", base_commit])
        if r2.returncode != 0:
            return False
        clean_args = ["clean", "-fdx"]
        for ex in _KEEP_EXCLUDES:
            clean_args.extend(["-e", ex])
        r3 = _run_git(wt, clean_args)
        return r3.returncode == 0

    def _destroy_worktree(self, repo_root: Path, work_dir: Path) -> None:
        _run_git(repo_root, ["worktree", "remove", "--force", str(work_dir)])
        if work_dir.exists():
            try:
                shutil.rmtree(work_dir)
            except OSError as exc:
                # Queue for deferred retry (handles transient Windows Defender / file locks)
                if self.ledger is not None:
                    self.ledger.enqueue_cleanup(str(work_dir), "git_worktree", str(exc))

    def drain_cleanup_queue(self, repo_root: Path | None = None) -> int:
        """Retry removing any previously locked worktrees in `cleanup_queue`."""
        if self.ledger is None:
            return 0
        cleaned = 0
        for item in self.ledger.list_cleanup_queue():
            p = Path(item["path"])
            if not p.exists():
                self.ledger.remove_cleanup_item(int(item["id"]))
                cleaned += 1
                continue
            if repo_root and item.get("mode") == "git_worktree":
                _run_git(repo_root, ["worktree", "remove", "--force", str(p)])
            try:
                if p.exists():
                    shutil.rmtree(p)
                self.ledger.remove_cleanup_item(int(item["id"]))
                cleaned += 1
            except OSError:
                self.ledger.bump_cleanup_retry(int(item["id"]))
        return cleaned
