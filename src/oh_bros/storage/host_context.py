"""Best-effort host telemetry shared by hooks and the main process."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import stat
import sys
import tempfile
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any

from oh_bros.paths import OhBrosPaths

if TYPE_CHECKING:
    from oh_bros.contracts import TaskBrief

_CHANNELS = ("status", "artifact", "hook_inject")
INTENT_ACTIONS = ("add", "supersede", "tighten", "relax")
SUBSTANTIAL_INTENT_ACTIONS = frozenset(INTENT_ACTIONS)
STOPPING_INTENT_ACTIONS = frozenset({"supersede", "tighten"})
FORCE_FULL_CHECKPOINT_EPOCH = -1
_POLL_STATUS_VALUES = frozenset({"ok", "pending", "backlog"})
_HOST_CONTEXT_LOCK_DEFAULT_TIMEOUT_S = 1.0


def host_context_dir(paths: OhBrosPaths) -> Path:
    return paths.data_dir / "host_context"


def _key(identifier: str) -> str:
    return hashlib.sha256(identifier.encode("utf-8")).hexdigest()[:24]


def _is_link(path: Path) -> bool:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    return stat.S_ISLNK(info.st_mode) or bool(getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT)


def intent_log_path(run_dir: Path) -> Path:
    return run_dir / "context" / "intent_log.jsonl"


def _is_valid_intent_entry(entry: Mapping[str, Any]) -> bool:
    if type(entry.get("rev")) is not int or entry["rev"] <= 0:
        return False
    if any(not isinstance(entry.get(key), str) for key in ("source", "action", "target", "text")):
        return False
    if entry.get("old_ref") is not None and not isinstance(entry["old_ref"], str):
        return False
    try:
        validate_intent_amendment(
            entry["source"], entry["action"], entry["target"], entry["text"], entry.get("old_ref"),
        )
    except (ValueError, TypeError, AttributeError):
        return False
    return True


def resolve_intent_state(
    entries: Sequence[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    revisions: dict[int, Mapping[str, Any]] = {}
    superseded_revisions: set[int] = set()
    for entry in entries:
        if _is_valid_intent_entry(entry):
            revisions[entry["rev"]] = entry
    # A rolled-back append can share a revision with a later committed retry.
    for revision, entry in revisions.items():
        if entry.get("action") == "supersede":
            reference = str(entry.get("old_ref") or "").strip().removeprefix("rev:").strip()
            try:
                old_revision = int(reference)
            except ValueError:
                continue
            if reference.isdecimal() and old_revision < revision:
                superseded_revisions.add(old_revision)
    active: list[dict[str, Any]] = []
    superseded: list[dict[str, Any]] = []
    for revision, entry in sorted(revisions.items()):
        (superseded if revision in superseded_revisions else active).append(dict(entry))
    return active, superseded


def resolve_active_intent_amendments(entries: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    return resolve_intent_state(entries)[0]


def compute_effective_objective_sha256(objective: str, active_amendments: Sequence[Mapping[str, Any]]) -> str:
    amendments = [
        {
            "rev": int(entry["rev"]),
            "target": str(entry.get("target") or "run"),
            "action": str(entry.get("action") or ""),
            "text": str(entry.get("text") or ""),
        }
        for entry in sorted(active_amendments, key=lambda item: int(item["rev"]))
    ]
    canonical = json.dumps(
        {"objective": objective or "", "amendments": amendments},
        sort_keys=True, separators=(",", ":"), ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def read_intent_log(
    run_dir: Path, *, after_rev: int = 0, max_rev: int | None = None, max_bytes: int = 2_097_152,
) -> list[dict[str, Any]]:
    path = intent_log_path(run_dir)
    revisions: dict[int, dict[str, Any]] = {}
    try:
        if _is_link(run_dir) or _is_link(path.parent) or _is_link(path) or not path.is_file():
            return []
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
        with os.fdopen(os.open(path, flags), "rb") as stream:
            remaining = max_bytes
            while remaining > 0:
                line = stream.readline(remaining)
                if not line:
                    break
                remaining -= len(line)
                if not line.strip():
                    continue
                try:
                    entry = json.loads(line.decode("utf-8"))
                except (ValueError, RecursionError):
                    continue
                if not isinstance(entry, dict) or not _is_valid_intent_entry(entry):
                    continue
                revision = entry["rev"]
                if revision > after_rev and (max_rev is None or revision <= max_rev):
                    revisions[revision] = entry
    except OSError:
        return []
    return [revisions[revision] for revision in sorted(revisions)]


def validate_intent_amendment(source: str, action: str, target: str, text: str, old_ref: str | None) -> None:
    if source != "user_explicit":
        raise ValueError("Only user_explicit intent amendments are allowed.")
    if action not in INTENT_ACTIONS:
        raise ValueError("Invalid intent action.")
    for name, value in (("target", target), ("text", text)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Intent {name} must be a non-empty string.")
    if action == "supersede" and (not isinstance(old_ref, str) or not old_ref.strip()):
        raise ValueError("Intent supersede requires a non-empty old_ref.")


def append_intent_log_entry(run_dir: Path, entry: Mapping[str, Any]) -> Path:
    validate_intent_amendment(
        entry.get("source", ""), entry.get("action", ""), entry.get("target", ""), entry.get("text", ""),
        entry.get("old_ref"),
    )
    revision = entry.get("rev")
    if type(revision) is not int or revision < 1:
        raise ValueError("Intent rev must be a positive integer.")
    line = json.dumps(dict(entry), ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n"
    path = intent_log_path(run_dir)
    if _is_link(run_dir) or _is_link(path.parent) or _is_link(path):
        raise OSError("Refusing to append to a linked intent log path.")
    path.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    with os.fdopen(os.open(path, flags, 0o600), "ab") as stream:
        stream.write(line.encode("utf-8"))
        stream.flush()
        os.fsync(stream.fileno())
    return path


@contextmanager
def _host_context_lock(path: Path, *, deadline_monotonic: float | None = None) -> Iterator[None]:
    """Cross-process blocking mutex for host_context cursor/run state bounded by a monotonic deadline."""
    if _is_link(path.parent):
        raise OSError(f"Refusing to lock linked host_context dir: {path.parent}")
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_suffix(".lock")
    if _is_link(lock_path):
        raise OSError(f"Refusing to open linked host_context lock: {lock_path}")
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    fd = os.open(lock_path, flags, 0o600)
    try:
        with os.fdopen(fd, "r+b") as lock_file:
            fd = -1
            if sys.platform == "win32":
                import msvcrt

                lock_file.seek(0)
                if lock_file.read(1) == b"":
                    lock_file.write(b"\x00")
                    lock_file.flush()

                def _try_lock() -> None:
                    lock_file.seek(0)
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)

                def _unlock() -> None:
                    try:
                        lock_file.seek(0)
                        msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
                    except OSError:
                        pass
            else:
                import fcntl

                def _try_lock() -> None:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

                def _unlock() -> None:
                    try:
                        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
                    except OSError:
                        pass

            limit = (
                deadline_monotonic
                if deadline_monotonic is not None
                else time.monotonic() + _HOST_CONTEXT_LOCK_DEFAULT_TIMEOUT_S
            )
            while True:
                try:
                    _try_lock()
                    break
                except OSError:
                    if time.monotonic() >= limit:
                        raise TimeoutError(f"host_context lock deadline exceeded: {lock_path}")
                    time.sleep(0.005)
            try:
                yield
            finally:
                _unlock()
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass


def _read_strict(path: Path) -> tuple[dict[str, Any], bool]:
    """Return `(state, is_corrupt)`. Missing file is `( {}, False )`; link/invalid JSON is `( {}, True )`."""
    try:
        if _is_link(path.parent) or _is_link(path):
            return {}, True
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return {}, False
    except OSError:
        return {}, True
    try:
        data = json.loads(raw)
        return (data, False) if isinstance(data, dict) else ({}, True)
    except (ValueError, RecursionError):
        return {}, True


def _read(path: Path) -> dict[str, Any]:
    data, _ = _read_strict(path)
    return data


def _write(path: Path, state: dict[str, Any]) -> bool:
    try:
        if _is_link(path.parent) or _is_link(path):
            return False
        path.parent.mkdir(parents=True, exist_ok=True)
        descriptor, temporary = tempfile.mkstemp(dir=path.parent)
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
                json.dump(state, stream, allow_nan=False)
                stream.write("\n")
            os.replace(temporary, path)
            return True
        finally:
            Path(temporary).unlink(missing_ok=True)
    except (OSError, TypeError, ValueError, RecursionError):
        return False


def _cursor_metadata(state: dict[str, Any]) -> dict[str, Any]:
    """Persist counters, flags and digests only. Never copy transcript text into a cursor."""
    metadata: dict[str, Any] = {}
    for name, value in state.items():
        if not re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]{0,63}", name):
            continue
        if value is None or isinstance(value, (int, float)):
            metadata[name] = value
        elif name == "poll_status" and isinstance(value, str) and value in _POLL_STATUS_VALUES:
            metadata[name] = value
        elif name.endswith(("hash", "sha256", "digest", "fingerprint")):
            if isinstance(value, str) and re.fullmatch(r"[a-fA-F0-9]{1,64}", value):
                metadata[name] = value
    return metadata


def load_conversation_cursor(paths: OhBrosPaths, conversation_id: str) -> dict[str, Any]:
    return _cursor_metadata(_read(host_context_dir(paths) / f"conv-{_key(conversation_id)}.json"))


def save_conversation_cursor(
    paths: OhBrosPaths,
    conversation_id: str,
    state: dict[str, Any],
    *,
    deadline_monotonic: float | None = None,
) -> bool:
    target = host_context_dir(paths) / f"conv-{_key(conversation_id)}.json"
    try:
        with _host_context_lock(target, deadline_monotonic=deadline_monotonic):
            return _write(target, _cursor_metadata(state))
    except (OSError, TimeoutError):
        return False


def _run_path(paths: OhBrosPaths, run_id: str) -> Path:
    return host_context_dir(paths) / f"run-{_key(run_id)}.json"


def _epoch(state: dict[str, Any]) -> int:
    epoch = state.get("checkpoint_epoch")
    return epoch if type(epoch) is int and epoch > 0 else 0


def get_run_checkpoint_epoch(paths: OhBrosPaths, run_id: str) -> int:
    """Return current checkpoint epoch (`>= 0`), or `FORCE_FULL_CHECKPOINT_EPOCH` (`-1`)
    when the run state is `pending`, `backlog`, or corrupt/unreadable (never folding to `0`).
    """
    if not run_id.strip():
        return 0
    state, corrupt = _read_strict(_run_path(paths, run_id))
    if corrupt:
        return FORCE_FULL_CHECKPOINT_EPOCH
    if state.get("poll_status") in ("pending", "backlog"):
        return FORCE_FULL_CHECKPOINT_EPOCH
    return _epoch(state)


def is_run_checkpoint_force_full(paths: OhBrosPaths, run_id: str) -> bool:
    """Return True when pending/backlog/corrupt checkpoint state requires forced full-text delivery."""
    return get_run_checkpoint_epoch(paths, run_id) < 0


def mark_runs_poll_status(
    paths: OhBrosPaths,
    run_ids: Sequence[str],
    status: str,
    *,
    deadline_monotonic: float | None = None,
) -> bool:
    """Persist `poll_status` (`ok`/`pending`/`backlog`) across all bound runs under blocking mutex."""
    if status not in _POLL_STATUS_VALUES:
        raise ValueError(f"Invalid poll_status: {status!r}")
    all_ok = True
    for run_id in dict.fromkeys(run_ids):
        if not run_id.strip():
            continue
        path = _run_path(paths, run_id)
        try:
            with _host_context_lock(path, deadline_monotonic=deadline_monotonic):
                state, corrupt = _read_strict(path)
                if corrupt:
                    all_ok = False
                    continue
                if status == "ok":
                    state.pop("poll_status", None)
                else:
                    state["poll_status"] = status
                if not _write(path, state):
                    all_ok = False
        except (OSError, TimeoutError):
            all_ok = False
    return all_ok


def record_checkpoint_invalidation(
    paths: OhBrosPaths,
    conversation_id: str,
    checkpoint_step: int,
    run_ids: Sequence[str],
    *,
    deadline_monotonic: float | None = None,
) -> bool:
    conversation_key = _key(conversation_id)
    all_ok = True
    for run_id in dict.fromkeys(run_ids):
        if not run_id.strip():
            continue
        path = _run_path(paths, run_id)
        try:
            with _host_context_lock(path, deadline_monotonic=deadline_monotonic):
                state, corrupt = _read_strict(path)
                if corrupt:
                    all_ok = False
                    continue
                checkpoints = state.get("last_checkpoints")
                if not isinstance(checkpoints, dict):
                    checkpoints = {}
                previous = checkpoints.get(conversation_key)
                if type(previous) is int:
                    if previous == checkpoint_step:
                        continue
                    # A replay may arrive out of order. Keep earlier step numbers without transcript content.
                    history = state.get("prior_checkpoints")
                    if not isinstance(history, dict):
                        history = {}
                    prior_steps = history.get(conversation_key)
                    if not isinstance(prior_steps, list):
                        prior_steps = []
                    if checkpoint_step in prior_steps:
                        continue
                    history[conversation_key] = [*prior_steps, previous]
                    state["prior_checkpoints"] = history
                checkpoints[conversation_key] = checkpoint_step
                state.update(last_checkpoints=checkpoints, checkpoint_epoch=_epoch(state) + 1)
                if not _write(path, state):
                    all_ok = False
        except (OSError, TimeoutError):
            all_ok = False
    return all_ok


def _projection_bytes(state: dict[str, Any]) -> dict[str, int]:
    counts = state.get("projection_bytes")
    if not isinstance(counts, dict):
        return {}
    valid = {key: counts[key] for key in _CHANNELS if type(counts.get(key)) is int and counts[key] > 0}
    if valid:
        valid["total"] = sum(valid.values())
    return valid


def record_host_projection_bytes(paths: OhBrosPaths, run_id: str, *, channel: str, byte_count: int) -> None:
    if not run_id.strip() or channel not in _CHANNELS or type(byte_count) is not int or byte_count <= 0:
        return
    path = _run_path(paths, run_id)
    state = _read(path)
    counts = _projection_bytes(state)
    counts[channel] = counts.get(channel, 0) + byte_count
    counts["total"] = counts.get("total", 0) + byte_count
    state["projection_bytes"] = counts
    _write(path, state)


def get_host_projection_bytes(paths: OhBrosPaths, run_id: str) -> dict[str, int]:
    return _projection_bytes(_read(_run_path(paths, run_id))) if run_id.strip() else {}


def evidence_tree_key(root: Path) -> str:
    info = root.stat()
    return _key(f"{root.resolve()}:{info.st_dev}:{info.st_ino}")


_UNRESOLVED_JOB_TASKS = """SELECT t.task_id AS tid FROM integration_jobs j
    JOIN tasks t ON t.run_id=j.run_id AND t.task_id=json_extract(j.batch_json,'$.task_id')
    WHERE j.run_id=? AND j.state NOT IN ('passed','cancelled')
    AND t.revision=json_extract(j.batch_json,'$.revision')"""


class _CapsuleReader:
    """Read an existing ledger without importing the writer or initializing its schema."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(self.db_path.absolute().as_uri() + "?mode=ro", uri=True)) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("BEGIN")
            yield conn

    @staticmethod
    def _seq(conn: sqlite3.Connection, run_id: str) -> int:
        return int(conn.execute("SELECT COALESCE(MAX(seq),0) FROM context_changes WHERE run_id=?", (run_id,)).fetchone()[0])

    def _status_snapshot(self, run_id: str) -> tuple[dict[str, Any] | None, int, list[dict[str, Any]], list[str]]:
        with self._tx() as conn:
            run = conn.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
            tasks = conn.execute("SELECT * FROM tasks WHERE run_id=? ORDER BY created_at", (run_id,))
            return dict(run) if run else None, self._seq(conn, run_id), [dict(t) for t in tasks], []

    def latest_context_change_seq(self, run_id: str) -> int:
        with self._tx() as conn:
            return self._seq(conn, run_id)

    def get_integration_verify_gen(self, run_id: str) -> int:
        with self._tx() as conn:
            row = conn.execute("SELECT integration_verify_gen FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if row is None:
                raise KeyError(run_id)
            return int(row[0])

    def list_evidence_deliveries(self, run_id: str) -> list[dict[str, Any]]:
        with self._tx() as conn:
            rows = conn.execute("SELECT * FROM evidence_delivery WHERE run_id=? ORDER BY id", (run_id,))
            return [dict(row) for row in rows]


_capsule_ledger: Callable[[Path], Any] = _CapsuleReader


def _stored_capsule_gate(
    conn: sqlite3.Connection, run: dict[str, Any], tasks: list[dict[str, Any]],
    briefs: list[TaskBrief],
) -> dict[str, Any]:
    """Report ledger metadata only. Proof requires a live workspace check."""
    from oh_bros.check_rules import compute_spec_digest

    run_id = run["run_id"]
    merged = conn.execute("""SELECT task_id,commit_sha FROM integration_log
        WHERE run_id=? AND status='merged' ORDER BY seq""", (run_id,)).fetchall()
    logged = {row["task_id"] for row in merged}
    spec = compute_spec_digest([
        brief for task, brief in zip(tasks, briefs, strict=True)
        if brief.access == "write" and (task["integrated"] or task["task_id"] in logged)
    ])
    state = None
    if run["base_commit"] and merged and merged[-1]["commit_sha"]:
        state = "git:" + merged[-1]["commit_sha"]
    return dict(state_id=state, spec_digest=spec, proof_ok=False)


def build_host_capsule(run_id: str, *, ledger: Any = None, paths: OhBrosPaths | None = None) -> dict[str, Any]:
    """Make a JSON handoff. Large fields remain addressable through the full run status."""
    from oh_bros import ports
    from oh_bros.contracts import TaskBrief, validate_run_id
    from oh_bros.paths import resolve_paths

    def digest(value: Any) -> str:
        return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    paths = paths or resolve_paths()
    directory = paths.runs_dir / validate_run_id(run_id)
    ledger = ledger or _capsule_ledger(paths.db_path)
    run, seq, tasks, _ = ledger._status_snapshot(run_id)
    if not run:
        raise ValueError("Unknown run")
    amendments = json.loads(run["active_amendments_json"])
    objective_hash = compute_effective_objective_sha256(run["objective"], amendments)
    if run["effective_objective_sha256"] and objective_hash != run["effective_objective_sha256"]:
        raise ValueError("Intent digest mismatch")
    briefs = [TaskBrief.model_validate_json(task["brief_json"]) for task in tasks]
    frozen = {p for b in briefs for p in b.frozen_paths}
    pending = [{k: t[k] for k in ("task_id", "revision", "state")} for t in tasks
               if t["state"] not in ("accepted", "cancelled", "superseded", "findings_logged")
               or (t["state"] == "accepted" and t["access"] == "write" and not t["integrated"])]
    with ledger._tx() as conn:
        pending.extend(dict(j) for j in conn.execute("""SELECT job_id,state FROM integration_jobs
            WHERE run_id=? AND state NOT IN ('passed','cancelled') ORDER BY rowid""", (run_id,)))
    proof = directory / "integration/proof.json"
    if _is_link(directory) or _is_link(proof.parent) or _is_link(proof):
        raise ValueError("Unsafe integration proof path")
    if ports.collect_release_gate_evidence_port is not None:
        gate = ports.collect_release_gate_evidence_port(run, directory, ledger)
    else:
        with ledger._tx() as conn:
            gate = _stored_capsule_gate(conn, run, tasks, briefs)
    capsule: dict[str, Any] = dict(run_id=run_id, objective=run["objective"], intent_revision=run["intent_revision"],
        amendments=amendments, effective_objective_sha256=objective_hash, state_id=gate["state_id"],
        spec_digest=gate["spec_digest"], verify_gen=run["integration_verify_gen"], proof_ref=None,
        write_scope=sorted({p for b in briefs if b.access == "write" for p in b.write_scope or ["*"]}),
        open_items=pending, after_seq=seq)
    if gate["proof_ok"] and proof.is_file():
        doc = _read(proof)
        if (doc.get("run_id") == run_id and doc.get("integration_state_id") == gate["state_id"]
                and all(doc.get(k) == capsule[k] for k in ("verify_gen", "spec_digest")) and doc.get("passed") is True):
            capsule.update(proof_ref=f"{run_id}/integration/proof.json", proof_sha256=digest(doc))
            frozen.update(doc.get("frozen_paths", []))
    capsule["frozen_paths"] = sorted(frozen)
    receipts = ledger.list_evidence_deliveries(run_id)
    capsule["evidence_delivery"] = dict(
        cursor=receipts[-1]["id"] if receipts else 0, sha256=digest(receipts),
        confirmed=sum(r["transport_confirmed"] for r in receipts),
        checkpoint_epoch=get_run_checkpoint_epoch(paths, run_id),
    )
    if ledger.latest_context_change_seq(run_id) != seq or ledger.get_integration_verify_gen(run_id) != capsule["verify_gen"]:
        raise ValueError("Run changed while building capsule")
    for key in sorted(("objective", "amendments", "open_items", "write_scope", "frozen_paths"),
                      key=lambda k: -len(json.dumps(capsule[k]))):
        if len(json.dumps(capsule)) <= 6000:
            break
        capsule[key] = dict(ref=f"status/{run_id}/{key}", sha256=digest(capsule[key]), count=len(capsule[key]))
    capsule["sha256"] = digest(capsule)
    return capsule


def verify_host_capsule(capsule: Mapping[str, Any], **kwargs: Any) -> bool:
    """Rebind to authoritative state on resume, including fields omitted from the preview."""
    return capsule == build_host_capsule(str(capsule["run_id"]), **kwargs)
