"""Best-effort host telemetry shared by hooks and the main process."""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from oh_bros.paths import OhBrosPaths

_CHANNELS = ("status", "artifact", "hook_inject")
INTENT_ACTIONS = ("add", "supersede", "tighten", "relax")
SUBSTANTIAL_INTENT_ACTIONS = frozenset(INTENT_ACTIONS)
STOPPING_INTENT_ACTIONS = frozenset({"supersede", "tighten"})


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


def _read(path: Path) -> dict[str, Any]:
    try:
        if _is_link(path.parent) or _is_link(path):
            return {}
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError, RecursionError):
        return {}


def _write(path: Path, state: dict[str, Any]) -> None:
    try:
        if _is_link(path.parent) or _is_link(path):
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        descriptor, temporary = tempfile.mkstemp(dir=path.parent)
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
                json.dump(state, stream, allow_nan=False)
                stream.write("\n")
            os.replace(temporary, path)
        finally:
            Path(temporary).unlink(missing_ok=True)
    except (OSError, TypeError, ValueError, RecursionError):
        pass


def _cursor_metadata(state: dict[str, Any]) -> dict[str, Any]:
    """Persist counters, flags and digests only. Never copy transcript text into a cursor."""
    metadata: dict[str, Any] = {}
    for name, value in state.items():
        if not re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]{0,63}", name):
            continue
        if value is None or isinstance(value, (int, float)):
            metadata[name] = value
        elif name.endswith(("hash", "sha256", "digest", "fingerprint")):
            if isinstance(value, str) and re.fullmatch(r"[a-fA-F0-9]{1,64}", value):
                metadata[name] = value
    return metadata


def load_conversation_cursor(paths: OhBrosPaths, conversation_id: str) -> dict[str, Any]:
    return _cursor_metadata(_read(host_context_dir(paths) / f"conv-{_key(conversation_id)}.json"))


def save_conversation_cursor(paths: OhBrosPaths, conversation_id: str, state: dict[str, Any]) -> None:
    _write(host_context_dir(paths) / f"conv-{_key(conversation_id)}.json", _cursor_metadata(state))


def _run_path(paths: OhBrosPaths, run_id: str) -> Path:
    return host_context_dir(paths) / f"run-{_key(run_id)}.json"


def _epoch(state: dict[str, Any]) -> int:
    epoch = state.get("checkpoint_epoch")
    return epoch if type(epoch) is int and epoch > 0 else 0


def get_run_checkpoint_epoch(paths: OhBrosPaths, run_id: str) -> int:
    return _epoch(_read(_run_path(paths, run_id))) if run_id.strip() else 0


def record_checkpoint_invalidation(
    paths: OhBrosPaths, conversation_id: str, checkpoint_step: int, run_ids: Sequence[str]
) -> None:
    conversation_key = _key(conversation_id)
    for run_id in dict.fromkeys(run_ids):
        if not run_id.strip():
            continue
        path = _run_path(paths, run_id)
        state = _read(path)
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
        _write(path, state)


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
