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
import stat
import subprocess
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any, Literal

from oh_bros.paths import OhBrosPaths, load_yaml_file, resolve_worktree_root
from oh_bros.storage.sqlite_ledger import Ledger, pid_is_alive
from oh_bros.workspace.hydrate import _open_regular_pth, _read_regular_small_text, compute_lockfile_digest, remove_entry
from oh_bros.workspace.isolation import IS_WINDOWS, _run_git, is_reparse_or_symlink

MAX_POOL_PER_KEY = 4
_KEEP_EXCLUDES = [".venv", "node_modules", ".oh-bros-cargo-target"]
_LOCKS_DIRNAME = "_locks"
_LEGACY_MARKER = ".oh-bros-pool-busy"
_SELFCHECK_LOCK_SUFFIX = ".selfcheck.lock"
_CLEAN_STAMP_SUFFIX = ".clean.json"
_ACTIVE_SELFCHECK_LOCK = threading.Lock()
_ACTIVE_SELFCHECK_COUNTS: dict[Path, int] = {}


def _resolve_guard_key(work_dir: Path) -> Path:
    try:
        return work_dir.resolve()
    except OSError:
        return Path(os.path.abspath(str(work_dir)))


def _selfcheck_lock_path(bucket: Path, slot: Path) -> Path:
    return bucket / _LOCKS_DIRNAME / f"{slot.name}{_SELFCHECK_LOCK_SUFFIX}"


def _resolve_pool_bucket_for_slot(
    work_dir: Path, *, paths: OhBrosPaths | None = None
) -> tuple[Path, Path] | None:
    """Return `(bucket, slot)` if `work_dir` lives inside a worktree pool bucket, else `None`."""
    slot = _resolve_guard_key(work_dir)
    if slot.name == _LOCKS_DIRNAME or slot.parent == slot:
        return None
    bucket = slot.parent
    candidate_roots: list[Path] = []
    if paths is not None:
        custom_pool_dir = getattr(paths, "worktree_pool_dir", None)
        if isinstance(custom_pool_dir, Path):
            candidate_roots.append(custom_pool_dir)
        candidate_roots.append(paths.default_worktree_root / "pool")
        try:
            machine_cfg = load_yaml_file(paths.config_dir / "machine.yaml")
            configured = machine_cfg.get("worktree_root")
            if isinstance(configured, str) and configured.strip():
                candidate_roots.append(Path(os.path.abspath(os.path.expanduser(configured.strip()))) / "pool")
        except Exception:
            pass
    env_wt = os.environ.get("OH_BROS_WORKTREE_ROOT")
    if env_wt and env_wt.strip():
        candidate_roots.append(Path(os.path.abspath(os.path.expanduser(env_wt.strip()))) / "pool")

    for raw_root in candidate_roots:
        resolved_root = _resolve_guard_key(raw_root)
        if (
            slot.is_relative_to(resolved_root)
            and bucket != resolved_root
            and bucket.parent == resolved_root
        ):
            return bucket, slot

    if (bucket / _LOCKS_DIRNAME).is_dir():
        return bucket, slot
    if bucket.parent != bucket and bucket.parent.name == "pool" and slot.name.startswith("slot-"):
        return bucket, slot
    return None


def _selfcheck_sidecar_is_live(sc_lock: Path) -> bool:
    info = WorktreePool._read_lock(sc_lock)
    if info is None:
        return False
    try:
        pid = int(info.get("pid", 0))
    except (TypeError, ValueError):
        pid = 0
    if pid <= 0:
        try:
            return (time.time() - sc_lock.stat().st_mtime) < 120
        except OSError:
            return False
    return pid_is_alive(pid)


def acquire_selfcheck_worktree_guard(
    work_dir: Path,
    *,
    paths: OhBrosPaths | None = None,
    task_id: str | None = None,
    generation: str | None = None,
) -> bool:
    """Mark `work_dir` busy in an active SelfCheckPortal run (in-process refcount + cross-process sidecar).

    For pooled worktree slots, acquires the bucket SQLite mutex (`WorktreePool._bucket_mutex_for`), verifies
    the slot's main lock matches any supplied `generation`/`task_id`, and atomically writes
    `<slot>.selfcheck.lock` before incrementing `_ACTIVE_SELFCHECK_COUNTS`. Fails closed (`False`) on any
    ownership mismatch or I/O / SQLite error.
    """
    try:
        if is_reparse_or_symlink(work_dir):
            return False
    except OSError:
        return False
    key = _resolve_guard_key(work_dir)
    resolved = _resolve_pool_bucket_for_slot(work_dir, paths=paths)
    if resolved is None:
        if generation is not None:
            return False
        with _ACTIVE_SELFCHECK_LOCK:
            _ACTIVE_SELFCHECK_COUNTS[key] = _ACTIVE_SELFCHECK_COUNTS.get(key, 0) + 1
        return True

    bucket, slot = resolved
    lock = WorktreePool._locks_dir(bucket) / f"{slot.name}.lock"
    sc_lock = _selfcheck_lock_path(bucket, slot)
    tmp = sc_lock.with_name(f"{sc_lock.name}.{os.getpid()}.{uuid.uuid4().hex[:6]}.tmp")
    try:
        with WorktreePool._bucket_mutex_for(bucket):
            info = WorktreePool._read_lock(lock)
            if generation is not None and (info is None or info.get("generation") != generation):
                return False
            if task_id is not None and (info is None or info.get("task_id") != task_id):
                return False
            payload = {"pid": os.getpid(), "acquired_at": time.time()}
            sc_lock.parent.mkdir(parents=True, exist_ok=True)
            tmp.write_bytes(json.dumps(payload).encode("utf-8"))
            tmp.replace(sc_lock)
            with _ACTIVE_SELFCHECK_LOCK:
                _ACTIVE_SELFCHECK_COUNTS[key] = _ACTIVE_SELFCHECK_COUNTS.get(key, 0) + 1
            return True
    except (OSError, sqlite3.Error):
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        return False


def release_selfcheck_worktree_guard(work_dir: Path, *, paths: OhBrosPaths | None = None) -> None:
    """Release one in-process SelfCheckPortal guard reference and unlink the sidecar when count hits 0."""
    key = _resolve_guard_key(work_dir)
    resolved = _resolve_pool_bucket_for_slot(work_dir, paths=paths)

    def _decrement_and_unlink(bucket: Path | None, slot: Path | None) -> None:
        with _ACTIVE_SELFCHECK_LOCK:
            current = _ACTIVE_SELFCHECK_COUNTS.get(key, 0)
            if current > 1:
                _ACTIVE_SELFCHECK_COUNTS[key] = current - 1
                return
            _ACTIVE_SELFCHECK_COUNTS.pop(key, None)
            if bucket is not None and slot is not None:
                sc_lock = _selfcheck_lock_path(bucket, slot)
                try:
                    info = WorktreePool._read_lock(sc_lock)
                    if info is None:
                        return
                    try:
                        pid = int(info.get("pid", 0))
                    except (TypeError, ValueError):
                        pid = 0
                    if pid in (0, os.getpid()) or not pid_is_alive(pid):
                        sc_lock.unlink(missing_ok=True)
                except OSError:
                    pass

    if resolved is not None and resolved[0].is_dir():
        bucket, slot = resolved
        try:
            with WorktreePool._bucket_mutex_for(bucket):
                _decrement_and_unlink(bucket, slot)
            return
        except (OSError, sqlite3.Error):
            pass
    _decrement_and_unlink(resolved[0] if resolved is not None else None, resolved[1] if resolved is not None else None)


def is_worktree_busy_in_selfcheck(work_dir: Path, *, paths: OhBrosPaths | None = None) -> bool:
    """Return True if `work_dir` has an active same-process or live cross-process SelfCheckPortal guard."""
    key = _resolve_guard_key(work_dir)
    with _ACTIVE_SELFCHECK_LOCK:
        if _ACTIVE_SELFCHECK_COUNTS.get(key, 0) > 0:
            return True
    resolved = _resolve_pool_bucket_for_slot(work_dir, paths=paths)
    if resolved is not None:
        bucket, slot = resolved
        if _selfcheck_sidecar_is_live(_selfcheck_lock_path(bucket, slot)):
            return True
    return False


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


def _is_link_stat(st: os.stat_result) -> bool:
    """True for symlinks/reparse points even when the platform reports `S_IFDIR` for a junction."""
    return stat.S_ISLNK(st.st_mode) or bool(
        IS_WINDOWS and (getattr(st, "st_file_attributes", 0) & 0x0400)
    )


def _worktree_gitdir(slot: Path) -> Path | None:
    """Resolve the real Git dir for a worktree without following a hostile `.git` link."""
    dotgit = slot / ".git"
    try:
        if is_reparse_or_symlink(dotgit):
            return None
        if dotgit.is_dir():
            return dotgit
        text = _read_regular_small_text(dotgit)
        if not text or not text.lower().startswith("gitdir:"):
            return None
        raw = text[len("gitdir:"):].strip()
        if not raw:
            return None
        gitdir = Path(raw)
        return gitdir if gitdir.is_absolute() else slot / gitdir
    except (OSError, ValueError):
        return None


def _slot_repo_root(slot: Path) -> Path | None:
    """Resolve the owning Git repo root for a linked worktree without following symlinks."""
    gitdir = _worktree_gitdir(slot)
    try:
        if gitdir is None or is_reparse_or_symlink(gitdir) or is_reparse_or_symlink(gitdir / "commondir"):
            return None
        if not (text := (_read_regular_small_text(gitdir / "commondir") or "").strip()):
            return None
        common = Path(text) if Path(text).is_absolute() else gitdir / text
        if is_reparse_or_symlink(common) or not (resolved := common.resolve()).is_dir():
            return None
        return resolved.parent if resolved.name == ".git" else resolved
    except (OSError, ValueError):
        return None


def _worktree_index_digest(gitdir: Path, *, max_bytes: int = 16 * 1024 * 1024) -> str | None:
    """Content-hash the worktree index. Missing or split indexes fail closed."""
    index_path = gitdir / "index"
    if not os.path.lexists(index_path):
        return None
    try:
        if is_reparse_or_symlink(index_path):
            return None
        dirs = [gitdir]
        commondir = gitdir / "commondir"
        if commondir.is_file():
            raw = _read_regular_small_text(commondir)
            if not raw:
                return None
            common = Path(raw.strip())
            if not common.is_absolute():
                common = gitdir / common
            if common != gitdir:
                dirs.append(common)
        for directory in dirs:
            with os.scandir(directory) as scanned:
                for count, entry in enumerate(scanned, 1):
                    if count > 4096 or entry.name.startswith("sharedindex."):
                        return None
        stream = _open_regular_pth(index_path)
        if stream is None:
            return None
        hasher, total = hashlib.sha256(), 0
        with stream:
            while chunk := stream.read(65536):
                total += len(chunk)
                if total > max_bytes:
                    return None
                hasher.update(chunk)
        return "sha256:" + hasher.hexdigest()
    except OSError:
        return None


def _has_tracked_env_files(slot: Path, *, timeout: float = 10.0) -> bool | None:
    """True iff a TOP-LEVEL kept env dir has a tracked file; `None` fails closed.

    Reads one stdout byte, so a huge tracked tree can never force full buffering.
    """
    proc: subprocess.Popen[bytes] | None = None
    timer: threading.Timer | None = None
    try:
        proc = subprocess.Popen(
            ["git", "-c", f"core.hooksPath={os.devnull}", "ls-files", "-z", "--", *_KEEP_EXCLUDES],
            cwd=str(slot),
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0) if IS_WINDOWS else 0,
        )
        assert proc.stdout is not None
        timer = threading.Timer(timeout, proc.kill)
        timer.start()
        if proc.stdout.read(1):
            return True
        return False if proc.wait(timeout=timeout) == 0 else None
    except (OSError, subprocess.SubprocessError):
        return None
    finally:
        if timer is not None:
            timer.cancel()
        if proc is not None:
            try:
                proc.kill()
                proc.wait(timeout=5)
            except (OSError, subprocess.SubprocessError):
                pass
            if proc.stdout is not None:
                proc.stdout.close()


def _worktree_tree_digest(
    slot: Path, *, max_entries: int = 20000, max_bytes: int = 32 * 1024 * 1024
) -> str | None:
    """Zero-spawn SHA-256 over the tree `git clean -ffdx` can remove/modify in `slot`.

    Top-level `.git` and kept env dirs are skipped, but untracked nested `.git` dirs are hashed. Regular
    files are content-hashed in bounded chunks (FIFOs open non-blockingly), so same-size/same-mtime edits
    are detected. The listing is bounded BEFORE sorting; any error/cap overrun fails closed with `None`.
    """
    hasher = hashlib.sha256()
    entry_count = 0
    total_bytes = 0
    stack: list[tuple[Path, str]] = [(slot, "")]
    try:
        while stack:
            directory, prefix = stack.pop()
            with os.scandir(directory) as scanned:
                entries: list[os.DirEntry[str]] = []
                for entry in scanned:
                    if not prefix and entry.name == ".git":
                        continue
                    entries.append(entry)
                    if entry_count + len(entries) > max_entries:
                        return None
                entries.sort(key=lambda entry: entry.name)
            for entry in entries:
                st = entry.stat(follow_symlinks=False)
                if (
                    not prefix
                    and entry.name in _KEEP_EXCLUDES
                    and entry.is_dir(follow_symlinks=False)
                    and not _is_link_stat(st)
                ):
                    continue
                entry_count += 1
                rel = f"{prefix}{entry.name}"
                hasher.update(rel.encode("utf-8", "surrogatepass"))
                hasher.update(b"\0")
                for value in (st.st_mode, st.st_size, st.st_mtime_ns):
                    hasher.update(str(value).encode("ascii"))
                    hasher.update(b"\0")
                if _is_link_stat(st):
                    hasher.update(os.readlink(entry.path).encode("utf-8", "surrogatepass"))
                    hasher.update(b"\0")
                elif stat.S_ISDIR(st.st_mode):
                    stack.append((Path(entry.path), rel + "/"))
                elif stat.S_ISREG(st.st_mode):
                    stream = _open_regular_pth(Path(entry.path))
                    if stream is None:
                        return None
                    with stream:
                        while True:
                            chunk = stream.read(65536)
                            if not chunk:
                                break
                            total_bytes += len(chunk)
                            if total_bytes > max_bytes:
                                return None
                            hasher.update(len(chunk).to_bytes(4, "big"))
                            hasher.update(chunk)
        return hasher.hexdigest()
    except (OSError, ValueError):
        return None


class WorktreePool:
    """Manages reusable hydrated Git worktrees keyed by `(repo_hash, lockfile_digest)`."""

    def __init__(self, ledger: Ledger | None = None, paths: OhBrosPaths | None = None) -> None:
        self.ledger = ledger
        self.paths = paths
        self.max_pool = load_max_worktree_pool(paths)
        # resolved slot -> (task_id, generation) recorded when THIS pool instance acquired it. `release`
        # uses this to refuse resetting/destroying a slot that was re-borrowed by another task.
        self._acquired: dict[str, tuple[str | None, str]] = {}
        self._prior_slot_generations: dict[Path, int] = {}
        self._ambiguous_slots: set[Path] = set()

    # ── Lock helpers (outside the worktree) ───────────────────────────────────

    @staticmethod
    def _locks_dir(bucket: Path) -> Path:
        return bucket / _LOCKS_DIRNAME

    @staticmethod
    def _resolved_slot(slot: Path) -> Path:
        return _resolve_guard_key(slot)

    @staticmethod
    def _slot_key(slot: Path) -> str:
        try:
            return os.path.normcase(str(slot.resolve()))
        except OSError:
            return os.path.normcase(os.path.abspath(str(slot)))

    def _lock_path(self, bucket: Path, slot: Path) -> Path:
        return self._locks_dir(bucket) / f"{slot.name}.lock"

    def _clean_stamp_path(self, bucket: Path, slot: Path) -> Path:
        return self._locks_dir(bucket) / f"{slot.name}{_CLEAN_STAMP_SUFFIX}"

    @staticmethod
    def _worktree_head(slot: Path) -> str | None:
        """Read the worktree's detached HEAD without spawning Git (linked worktrees use a `.git` file)."""
        gitdir = _worktree_gitdir(slot)
        if gitdir is None:
            return None
        try:
            return _read_regular_small_text(gitdir / "HEAD") or None
        except (OSError, ValueError):
            return None

    def _write_clean_stamp(self, bucket: Path, slot: Path, base_commit: str) -> None:
        """Record that `slot` was reset AND cleaned to `base_commit` (validated against live HEAD on acquire)."""
        gitdir = _worktree_gitdir(slot)
        index_digest = _worktree_index_digest(gitdir) if gitdir is not None else None
        if gitdir is None or index_digest is None:
            # No digest means the index state is unknowable (missing/hostile/split): never spawn Git.
            self._remove_clean_stamp(bucket, slot)
            return
        # A tracked env file survives `git clean -e /<dir>` and is invisible to the tree digest.
        if os.path.lexists(gitdir / "index") and _has_tracked_env_files(slot) is not False:
            self._remove_clean_stamp(bucket, slot)
            return
        tree_digest = _worktree_tree_digest(slot)
        if tree_digest is None:
            self._remove_clean_stamp(bucket, slot)
            return
        head = self._worktree_head(slot)
        payload = {
            "base_commit": str(base_commit),
            "head": head or "",
            "clean": True,
            "tree_digest": tree_digest,
            "index_digest": index_digest,
            "pid": os.getpid(),
            "cleaned_at": time.time(),
        }
        stamp = self._clean_stamp_path(bucket, slot)
        try:
            stamp.parent.mkdir(parents=True, exist_ok=True)
            tmp = stamp.with_name(f"{stamp.name}.{os.getpid()}.{uuid.uuid4().hex[:6]}.tmp")
            tmp.write_bytes(json.dumps(payload).encode("utf-8"))
            tmp.replace(stamp)
        except OSError:
            pass

    def _remove_clean_stamp(self, bucket: Path, slot: Path) -> bool:
        """Remove the clean stamp; False on any failure other than an already-absent stamp."""
        stamp = self._clean_stamp_path(bucket, slot)
        try:
            stamp.unlink()
        except FileNotFoundError:
            return True
        except OSError:
            return False
        return True

    def _clean_stamp_matches(self, bucket: Path, slot: Path, base_commit: str) -> bool:
        """True only when the last successful release cleaned this exact commit and HEAD is unchanged."""
        try:
            raw = _read_regular_small_text(self._clean_stamp_path(bucket, slot))
            if not raw:
                return False
            data = json.loads(raw)
        except (OSError, ValueError):
            return False
        if not isinstance(data, dict) or data.get("clean") is not True:
            return False
        if str(data.get("base_commit") or "") != str(base_commit):
            return False
        head = self._worktree_head(slot)
        stamp_head = str(data.get("head") or "")
        if not head or not stamp_head:
            return False
        tree_digest = data.get("tree_digest")
        if not isinstance(tree_digest, str) or not tree_digest:
            return False
        index_digest = data.get("index_digest")
        if not isinstance(index_digest, str) or not index_digest:
            return False
        gitdir = _worktree_gitdir(slot)
        if gitdir is None or _worktree_index_digest(gitdir) != index_digest:
            return False
        if _worktree_tree_digest(slot) != tree_digest:
            return False
        expected = str(base_commit).casefold()
        return head.casefold() == expected and stamp_head.casefold() == expected

    def _selfcheck_guard_is_live(self, bucket: Path, slot: Path) -> bool:
        key = self._resolved_slot(slot)
        with _ACTIVE_SELFCHECK_LOCK:
            if _ACTIVE_SELFCHECK_COUNTS.get(key, 0) > 0:
                return True
        return _selfcheck_sidecar_is_live(_selfcheck_lock_path(bucket, slot))

    @staticmethod
    @contextmanager
    def _bucket_mutex_for(bucket: Path) -> Iterator[None]:
        """Short cross-process critical section (auto-released if the holder dies)."""
        locks = WorktreePool._locks_dir(bucket)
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

    @contextmanager
    def _bucket_mutex(self, bucket: Path) -> Iterator[None]:
        """Short cross-process critical section (auto-released if the holder dies)."""
        with self._bucket_mutex_for(bucket):
            yield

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
        if lock.name.endswith(".lock"):
            slot_name = lock.name[:-5]
            if slot_name:
                if lock.parent.name == _LOCKS_DIRNAME:
                    bucket = lock.parent.parent
                    if self._selfcheck_guard_is_live(bucket, bucket / slot_name):
                        return True
                elif _selfcheck_sidecar_is_live(lock.with_name(f"{slot_name}{_SELFCHECK_LOCK_SUFFIX}")):
                    return True
        info = self._read_lock(lock)
        if info is None:
            return False
        if info.get("lease_mode") in ("destroying", "destroy"):
            # Pending/settled destruction is never reclaimable, even after the PID dies; only the queue clears it.
            return True
        if info.get("lease_mode") == "task":
            # Task-scoped persistent write lease: never reclaimed by dead-PID checks. It is LIVE unless the
            # owning task is finalized (`cancelled`/`findings_logged`/`superseded`, or `accepted` with
            # `integrated`). Missing ledger / task fails closed (live).
            if self.ledger is None:
                return True
            task_id = info.get("task_id")
            if not task_id:
                return True
            row = self.ledger.get_task(task_id)
            if row is None:
                return True
            state = row.get("state")
            if state in ("cancelled", "findings_logged", "superseded"):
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
    def _write_lock(
        lock: Path,
        task_id: str | None,
        lease_mode: Literal["pid", "task", "destroying", "destroy"] = "pid",
    ) -> str:
        payload = {
            "pid": os.getpid(),
            "task_id": task_id,
            "lease_mode": lease_mode,
            "acquired_at": time.time(),
            "generation": uuid.uuid4().hex,
        }
        tmp = lock.with_name(f"{lock.name}.{os.getpid()}.{uuid.uuid4().hex[:6]}.tmp")
        lock.parent.mkdir(parents=True, exist_ok=True)
        tmp.write_bytes(json.dumps(payload).encode("utf-8"))
        tmp.replace(lock)
        return str(payload["generation"])

    def _claim_free_slot(
        self, bucket: Path, task_id: str | None, lease_mode: Literal["pid", "task"] = "pid"
    ) -> list[tuple[Path, str]]:
        """Return pooled slots this process now owns (locked, with generation), in preference order."""
        claimed: list[tuple[Path, str]] = []
        with self._bucket_mutex(bucket):
            for entry in sorted(bucket.iterdir()):
                if entry.name == _LOCKS_DIRNAME or not entry.is_dir():
                    continue
                if self._selfcheck_guard_is_live(bucket, entry):
                    continue
                lock = self._lock_path(bucket, entry)
                had_lock = lock.exists()
                if had_lock and self._lock_is_live(lock):
                    continue
                generation = self._write_lock(lock, task_id, lease_mode)
                if had_lock:
                    resolved_entry = self._resolved_slot(entry)
                    self._prior_slot_generations[resolved_entry] = (
                        self._prior_slot_generations.get(resolved_entry, 0) + 1
                    )
                claimed.append((entry, generation))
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

    def get_lock_generation(self, work_dir: Path) -> str | None:
        """Return the lock generation recorded when THIS pool instance acquired `work_dir`, if any."""
        recorded = self._acquired.get(self._slot_key(work_dir))
        return recorded[1] if recorded is not None else None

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
                # Sweep orphaned destroy locks before claiming: they hide a slot and consume capacity.
                try:
                    self._reclaim_pending_destroys(bucket, repo_root)
                except (OSError, sqlite3.Error):
                    pass
                for _ in range(self.max_pool + 1):
                    try:
                        claimed = self._claim_free_slot(bucket, task_id, lease_mode)
                    except (OSError, sqlite3.Error):
                        break
                    if not claimed:
                        break
                    entry, generation = claimed[0]
                    slot_key = self._slot_key(entry)
                    resolved_entry = self._resolved_slot(entry)
                    if slot_key in self._acquired:
                        self._ambiguous_slots.add(resolved_entry)
                        if self._prior_slot_generations.get(resolved_entry, 0) < 1:
                            self._prior_slot_generations[resolved_entry] = 1
                    legacy_marker_existed = os.path.lexists(entry / _LEGACY_MARKER)
                    if legacy_marker_existed:
                        (entry / _LEGACY_MARKER).unlink(missing_ok=True)
                    # A stale cross-process busy marker means the tree state is not trustworthy even if a
                    # clean stamp still matches: always reset so a tracked marker is restored and an
                    # untracked one is removed by `git clean`.
                    clean_hit = not legacy_marker_existed and self._clean_stamp_matches(bucket, entry, base_commit)
                    # Invalidate the stamp BEFORE lending: a dirty borrower that dies without releasing
                    # must not leave a stamp that makes the next borrower skip its reset. If it cannot
                    # be removed, the slot is unverifiable/broken and must never be handed out.
                    stamp_cleared = self._remove_clean_stamp(bucket, entry)
                    if stamp_cleared and (clean_hit or self._reset_pooled_worktree(entry, base_commit)):
                        self._acquired[slot_key] = (task_id, generation)
                        return entry, True
                    # Dirty/broken pooled entry -> destroy (while still locked) and continue
                    self._acquired.pop(slot_key, None)
                    self._prior_slot_generations[resolved_entry] = (
                        self._prior_slot_generations.get(resolved_entry, 0) + 1
                    )
                    entry_lock = self._lock_path(bucket, entry)
                    self._write_lock(entry_lock, None, lease_mode="destroying")
                    self._destroy_worktree(repo_root, entry)
                    if os.path.lexists(entry):
                        self._write_lock(entry_lock, None, lease_mode="destroy")
                    else:
                        entry_lock.unlink(missing_ok=True)
            # No reusable slot: mint a fresh fixed-path slot directly under the bucket when capacity remains.
            created = self._create_fixed_path_slot(bucket, repo_root, base_commit, task_id, lease_mode)
            if created is not None:
                slot, generation = created
                slot_key = self._slot_key(slot)
                if slot_key in self._acquired:
                    self._ambiguous_slots.add(self._resolved_slot(slot))
                self._acquired[slot_key] = (task_id, generation)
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
    ) -> tuple[Path, str] | None:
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
                generation = self._write_lock(lock, task_id, lease_mode)
                try:
                    wt_args = ["worktree", "add", "--detach", str(slot), base_commit]
                    if IS_WINDOWS:
                        wt_args = ["-c", "core.longpaths=true", *wt_args]
                    res = _run_git(repo_root, wt_args)
                    if res.returncode != 0:
                        lock.unlink(missing_ok=True)
                        raise RuntimeError(f"git worktree add failed: {res.stderr.strip()}")
                    return slot, generation
                except Exception:
                    lock.unlink(missing_ok=True)
                    raise
        except (OSError, sqlite3.Error):
            return None

    def release(
        self,
        *,
        repo_root: Path,
        work_dir: Path,
        base_commit: str,
        poisoned: bool = False,
        task_id: str | None = None,
        generation: str | None = None,
    ) -> None:
        """Return a clean worktree to the warm pool (up to `max_worktree_pool`), else destroy it.

        For pooled slots, ownership is verified under the bucket mutex BEFORE any reset/destroy/unlock. This
        prevents a slow attempt from clobbering a slot that was re-borrowed by a newer task after its lock was
        reclaimed (the review's `release` generation/ownership finding). Whenever `task_id` is supplied, the
        on-disk lock MUST record the exact same `task_id` (`info.get("task_id") == task_id`; an unowned
        `task_id=None` lock never satisfies a keyed release).

        Unkeyed `release(work_dir=slot)` across sequential `lease_mode="pid"` reuse on the same `WorktreePool`
        instance is preserved solely for backward compatibility with frozen single-owner sequential callers
        (`test_v05_phase1_fpy_pool_spec.py:216-219`), while concurrent/production callers (`runner.py`,
        `bench.py`) MUST pass explicit `generation=pool.get_lock_generation(slot)`.
        """
        current_bucket = _pool_bucket(repo_root, paths=self.paths)
        key = self._slot_key(work_dir)
        recorded = self._acquired.get(key)
        in_bucket = False
        bucket = current_bucket
        try:
            work_resolved = work_dir.resolve()
        except OSError:
            work_resolved = None

        if work_resolved is not None and work_resolved.name != _LOCKS_DIRNAME:
            pool_roots: list[Path] = []
            raw_pool_roots: list[Path] = [resolve_worktree_root(repo_root, paths=self.paths) / "pool"]
            custom_pool_dir = getattr(self.paths, "worktree_pool_dir", None) if self.paths is not None else None
            if isinstance(custom_pool_dir, Path):
                raw_pool_roots.append(custom_pool_dir)
            try:
                cur_bucket_resolved = current_bucket.resolve()
            except OSError:
                cur_bucket_resolved = None
            if cur_bucket_resolved is not None and cur_bucket_resolved.parent.name == "pool":
                raw_pool_roots.append(cur_bucket_resolved.parent)
            for raw_root in raw_pool_roots:
                try:
                    resolved_root = raw_root.resolve()
                except OSError:
                    continue
                if resolved_root not in pool_roots:
                    pool_roots.append(resolved_root)

            for pool_root in pool_roots:
                if (
                    work_resolved.is_relative_to(pool_root)
                    and work_resolved.parent != pool_root
                    and work_resolved.parent.parent == pool_root
                ):
                    in_bucket = True
                    bucket = work_resolved.parent
                    break

            if (
                not in_bucket
                and cur_bucket_resolved is not None
                and work_resolved.is_relative_to(cur_bucket_resolved)
                and work_resolved != cur_bucket_resolved
                and work_resolved.parent == cur_bucket_resolved
            ):
                in_bucket = True
                bucket = cur_bucket_resolved

        if in_bucket:
            if self._release_pooled(
                bucket, repo_root, work_dir, base_commit, poisoned, task_id, generation, recorded
            ):
                self._acquired.pop(key, None)
                resolved_slot = self._resolved_slot(work_dir)
                self._prior_slot_generations[resolved_slot] = (
                    self._prior_slot_generations.get(resolved_slot, 0) + 1
                )
            return

        if is_worktree_busy_in_selfcheck(work_dir, paths=self.paths):
            return
        self._acquired.pop(key, None)
        if not work_dir.exists():
            return
        if poisoned:
            self._destroy_worktree(repo_root, work_dir)
            return

        bucket.mkdir(parents=True, exist_ok=True)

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
                        self._write_lock(lock, None, lease_mode="destroying")
                        try:
                            mv = _run_git(repo_root, ["worktree", "move", str(work_dir), str(cand)])
                            if mv.returncode == 0 and cand.exists():
                                dest = cand
                                moved = True
                            else:
                                if cand.exists():
                                    self._write_lock(lock, None, lease_mode="destroying")
                                    self._destroy_worktree(repo_root, cand)
                                    if os.path.lexists(cand):
                                        self._write_lock(lock, None, lease_mode="destroy")
                                    else:
                                        lock.unlink(missing_ok=True)
                                else:
                                    lock.unlink(missing_ok=True)
                        except Exception:
                            if os.path.lexists(cand):
                                self._write_lock(lock, None, lease_mode="destroy")
                            else:
                                lock.unlink(missing_ok=True)
                            raise
            except (OSError, sqlite3.Error):
                moved = False
                dest = None

            if moved and dest is not None:
                cleanup_done = False
                try:
                    (dest / _LEGACY_MARKER).unlink(missing_ok=True)
                    # venv launchers / editable `.pth` files still point at the OLD path -> force clean re-hydration
                    venv = dest / ".venv"
                    if os.path.lexists(venv):
                        if is_reparse_or_symlink(venv) or venv.is_file():
                            remove_entry(venv)
                        else:
                            shutil.rmtree(venv)
                    # Leave `.clean.json` absent after deleting `.venv` so the first borrow runs reset.
                    cleanup_done = self._remove_clean_stamp(bucket, dest)
                except OSError:
                    self._remove_clean_stamp(bucket, dest)
                    self._destroy_worktree(repo_root, dest)
                finally:
                    if not cleanup_done and os.path.lexists(dest):
                        # Cleanup failed: settled `destroy` stays unborrowable and keeps its cleanup row.
                        try:
                            self._write_lock(self._lock_path(bucket, dest), None, lease_mode="destroy")
                        except OSError:
                            pass
                    else:
                        self._unlock(bucket, dest)
                return

        self._destroy_worktree(repo_root, work_dir)

    def _release_pooled(
        self,
        bucket: Path,
        repo_root: Path,
        work_dir: Path,
        base_commit: str,
        poisoned: bool,
        task_id: str | None,
        generation: str | None,
        recorded: tuple[str | None, str] | None,
    ) -> bool:
        """Verify lock ownership, pin the slot with a maintenance lock, then reset/destroy OUTSIDE the mutex."""
        lock = self._lock_path(bucket, work_dir)
        resolved_slot = self._resolved_slot(work_dir)
        maint_gen: str | None = None
        with self._bucket_mutex(bucket):
            if self._selfcheck_guard_is_live(bucket, work_dir):
                return False
            info = self._read_lock(lock)
            if info is None:
                # No lock: only an unowned legacy release may proceed (and caller-recorded state is proof of a
                # lock that vanished unexpectedly -> fail closed instead of clobbering the slot).
                if task_id is not None or generation is not None or recorded is not None:
                    return False
                maint_gen = self._write_lock(
                    lock, None, lease_mode="destroying" if poisoned else "pid"
                )
            else:
                lock_live = self._lock_is_live(lock)
                if task_id is not None and info.get("task_id") != task_id:
                    return False
                if generation is not None:
                    if info.get("generation") != generation:
                        return False
                    pid = int(info.get("pid", 0) or 0)
                    if pid not in (0, os.getpid()) and lock_live:
                        if info.get("task_id") is not None and task_id != info.get("task_id"):
                            return False
                else:
                    if lock_live:
                        if resolved_slot in self._ambiguous_slots:
                            return False
                        if (
                            info.get("lease_mode") == "task"
                            and self._prior_slot_generations.get(resolved_slot, 0) >= 1
                        ):
                            return False
                    if recorded is not None:
                        if info.get("generation") != recorded[1]:
                            return False
                        if task_id is not None and recorded[0] != task_id:
                            return False
                        pid = int(info.get("pid", 0) or 0)
                        if pid not in (0, os.getpid()) and lock_live:
                            return False
                    else:
                        # Unowned release (this pool instance never acquired the slot or already released it):
                        # refuse whenever the slot lock is live (same-PID repeat release, cross-instance live lock,
                        # or live foreign PID/task lease). Only non-live locks may be reclaimed.
                        if lock_live:
                            return False
                maint_gen = self._write_lock(
                    lock, None, lease_mode="destroying" if poisoned else "pid"
                )

        # From here on a concurrent borrower cannot claim the slot: its lock is a live maintenance PID lock.
        destroyed = False
        try:
            if os.path.lexists(work_dir):
                if poisoned:
                    self._remove_clean_stamp(bucket, work_dir)
                    destroyed = True
                    self._destroy_worktree(repo_root, work_dir)
                else:
                    if not self._reset_pooled_worktree(work_dir, base_commit):
                        self._remove_clean_stamp(bucket, work_dir)
                        destroyed = True
                        maint_gen = self._write_lock(lock, None, lease_mode="destroying")
                        self._destroy_worktree(repo_root, work_dir)
                    else:
                        # Persisted under `_locks` (outside the worktree) so `git clean` cannot erase it.
                        self._write_clean_stamp(bucket, work_dir, base_commit)
        finally:
            # ALWAYS release the maintenance PID lock, even if an unexpected exception escapes the
            # reset/destroy path: a leaked lock would make the slot permanently unreclaimable.
            with self._bucket_mutex(bucket):
                current = self._read_lock(lock)
                if current is not None and maint_gen is not None and current.get("generation") == maint_gen:
                    if destroyed and os.path.lexists(work_dir):
                        # Failed destruction stays unborrowable until the cleanup queue retries it.
                        self._write_lock(lock, None, lease_mode="destroy")
                    else:
                        lock.unlink(missing_ok=True)
        return True

    def _reset_pooled_worktree(self, wt: Path, base_commit: str) -> bool:
        # `checkout --force --detach <base>` already rewrites index + worktree to that commit; a following
        # `reset --hard` is redundant and was two extra Git spawns per pooled reset.
        # Pin `core.hooksPath`: a repo `post-checkout` hook must NEVER run during a pooled reset (it could
        # rewrite a tracked file AFTER checkout but BEFORE the `.clean.json` stamp records the tree clean).
        try:
            r1 = _run_git(
                wt, ["-c", f"core.hooksPath={os.devnull}", "checkout", "--force", "--detach", base_commit]
            )
            if r1.returncode != 0:
                return False
            # `-ffdx` (double force) also removes untracked NESTED Git repositories; plain `-fdx` refuses
            # to delete embedded repos, leaving hostile `.git` dirs in a slot that is then stamped clean.
            clean_args = ["clean", "-ffdx"]
            for ex in _KEEP_EXCLUDES:
                # Anchor to the worktree root so clean and the tree digest agree on nested kept dirs.
                clean_args.extend(["-e", f"/{ex}"])
            r2 = _run_git(wt, clean_args)
            if r2.returncode != 0:
                return False
            # `git clean` does not descend into an initialized submodule, so a dirty submodule survives both
            # commands above. Never stamp such a slot clean: release destroys it instead of pooling it.
            r3 = _run_git(wt, ["status", "--porcelain", "--untracked-files=no", "--ignore-submodules=none"])
            if r3.returncode != 0 or (r3.stdout or "").strip():
                return False
            # Even a clean initialized submodule may retain ignored build artifacts that neither `git clean`
            # nor `git status` reports. `submodule status` prefixes uninitialized entries with `-`.
            r4 = _run_git(wt, ["submodule", "status", "--recursive"])
            if r4.returncode != 0:
                return False
            return not any(
                line.strip() and not line.strip().startswith("-")
                for line in (r4.stdout or "").splitlines()
            )
        except (OSError, subprocess.SubprocessError):
            # A timeout/launch failure must never leak the maintenance PID lock through an exception.
            return False

    def _destroy_worktree(self, repo_root: Path, work_dir: Path) -> None:
        try:
            _run_git(repo_root, ["worktree", "remove", "--force", str(work_dir)])
        except (OSError, subprocess.SubprocessError):
            # A timed-out/launch-failed `worktree remove` must never skip the filesystem fallback.
            pass
        if os.path.lexists(work_dir):
            try:
                remove_entry(work_dir)
            except OSError as exc:
                # Queue for deferred retry (handles transient Windows Defender / file locks)
                if self.ledger is not None:
                    self.ledger.enqueue_cleanup(str(work_dir), "git_worktree", str(exc))

    def _reclaim_pending_destroys(self, bucket: Path, repo_root: Path | None) -> int:
        """Sweep orphaned settled/dead destroy locks; queue-owned slots are left to `drain_cleanup_queue`."""
        locks_dir = self._locks_dir(bucket)
        if not locks_dir.is_dir():
            return 0
        queued: set[str] = set()
        if self.ledger is not None:
            try:
                queued = {self._slot_key(Path(i["path"])) for i in self.ledger.list_cleanup_queue()}
            except Exception:
                pass
        reclaimed = 0
        try:
            lock_files = sorted(locks_dir.glob("*.lock"))
        except OSError:
            return 0
        for lock in lock_files:
            slot = bucket / lock.name[:-5]
            if self._slot_key(slot) in queued:
                continue
            maint_gen: str | None = None
            try:
                with self._bucket_mutex(bucket):
                    if self._selfcheck_guard_is_live(bucket, slot):
                        continue
                    info = self._read_lock(lock)
                    mode = (info or {}).get("lease_mode")
                    if mode == "destroying":
                        pid = 0
                        try:
                            pid = int((info or {}).get("pid", 0) or 0)
                        except (TypeError, ValueError):
                            pass
                        if pid_is_alive(pid):
                            continue
                    elif mode != "destroy":
                        continue
                    maint_gen = self._write_lock(lock, None, lease_mode="destroying")
                owner = _slot_repo_root(slot) or repo_root
                if owner is not None:
                    self._destroy_worktree(owner, slot)
                if os.path.lexists(slot):
                    remove_entry(slot)
                if not os.path.lexists(slot):
                    reclaimed += 1
            except (OSError, sqlite3.Error, subprocess.SubprocessError):
                pass
            finally:
                if maint_gen is not None:
                    try:
                        with self._bucket_mutex(bucket):
                            current = self._read_lock(lock)
                            if current is not None and current.get("generation") == maint_gen:
                                if os.path.lexists(slot):
                                    self._write_lock(lock, None, lease_mode="destroy")
                                else:
                                    lock.unlink(missing_ok=True)
                    except (OSError, sqlite3.Error):
                        pass
        return reclaimed

    def drain_cleanup_queue(self, repo_root: Path | None = None) -> int:
        """Retry removing any previously locked worktrees in `cleanup_queue`.

        A queued path may have been re-borrowed from the warm pool since it was enqueued; a live slot lock
        means a real task owns it now, so the stale cleanup item is dropped WITHOUT deleting the slot.
        """
        if self.ledger is None:
            return 0
        cleaned = 0
        repo_bucket: Path | None = None
        if repo_root is not None:
            repo_bucket = _pool_bucket(repo_root, paths=self.paths)
            cleaned += self._reclaim_pending_destroys(repo_bucket, repo_root)
        elif self.paths is not None:
            pool_dir = self.paths.default_worktree_root / "pool"
            if pool_dir.is_dir():
                try:
                    for candidate in sorted(pool_dir.iterdir()):
                        if candidate.is_dir():
                            cleaned += self._reclaim_pending_destroys(candidate, None)
                except OSError:
                    pass
        for item in self.ledger.list_cleanup_queue():
            p = Path(item["path"])
            if not p.exists():
                self.ledger.remove_cleanup_item(int(item["id"]))
                cleaned += 1
                continue
            bucket: Path | None = None
            if (p.parent / _LOCKS_DIRNAME).is_dir():
                bucket = p.parent
            elif self.paths is not None:
                try:
                    pool_root = (
                        resolve_worktree_root(repo_root, paths=self.paths)
                        if repo_root is not None
                        else self.paths.default_worktree_root
                    )
                    p.resolve().relative_to((pool_root / "pool").resolve())
                    bucket = p.parent
                except (OSError, ValueError):
                    bucket = None
            if bucket is not None:
                if repo_root is not None and repo_bucket is not None and self._slot_key(bucket) != self._slot_key(repo_bucket):
                    continue
                if self._drain_pooled_cleanup_item(repo_root, bucket, p, item):
                    cleaned += 1
                continue
            if is_worktree_busy_in_selfcheck(p, paths=self.paths):
                continue
            owner = _slot_repo_root(p) or repo_root
            if owner and item.get("mode") == "git_worktree":
                _run_git(owner, ["worktree", "remove", "--force", str(p)])
            try:
                if p.exists():
                    shutil.rmtree(p)
                self.ledger.remove_cleanup_item(int(item["id"]))
                cleaned += 1
            except OSError:
                self.ledger.bump_cleanup_retry(int(item["id"]))
        return cleaned

    def _drain_pooled_cleanup_item(
        self, repo_root: Path | None, bucket: Path, slot: Path, item: dict[str, Any]
    ) -> bool:
        """Remove one queued pooled slot under a maintenance lock; returns True when the item was cleared."""
        ledger = self.ledger
        if ledger is None:
            return False
        lock = self._lock_path(bucket, slot)
        try:
            with self._bucket_mutex(bucket):
                if self._selfcheck_guard_is_live(bucket, slot):
                    return False
                info = self._read_lock(lock) if lock.exists() else None
                mode = (info or {}).get("lease_mode")
                if mode == "destroying":
                    try:
                        pid = int((info or {}).get("pid", 0) or 0)
                    except (TypeError, ValueError):
                        pid = 0
                    if pid_is_alive(pid):
                        return False
                elif mode != "destroy" and self._lock_is_live(lock):
                    ledger.remove_cleanup_item(int(item["id"]))
                    return True
                maint_gen = self._write_lock(lock, None, lease_mode="destroying")
        except (OSError, sqlite3.Error):
            return False
        try:
            owner = _slot_repo_root(slot) or repo_root
            if owner and item.get("mode") == "git_worktree":
                try:
                    _run_git(owner, ["worktree", "remove", "--force", str(slot)])
                except (OSError, subprocess.SubprocessError):
                    pass
            if os.path.lexists(slot):
                remove_entry(slot)
            ledger.remove_cleanup_item(int(item["id"]))
            self._acquired.pop(self._slot_key(slot), None)
            resolved_slot = self._resolved_slot(slot)
            self._prior_slot_generations[resolved_slot] = (
                self._prior_slot_generations.get(resolved_slot, 0) + 1
            )
            return True
        except OSError:
            ledger.bump_cleanup_retry(int(item["id"]))
            return False
        finally:
            try:
                with self._bucket_mutex(bucket):
                    current = self._read_lock(lock)
                    if current is not None and current.get("generation") == maint_gen:
                        if os.path.lexists(slot):
                            self._write_lock(lock, None, lease_mode="destroy")
                        else:
                            lock.unlink(missing_ok=True)
            except (OSError, sqlite3.Error):
                pass
