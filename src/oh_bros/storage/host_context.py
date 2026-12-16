"""Best-effort host telemetry shared by hooks and the main process."""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from oh_bros.paths import OhBrosPaths

_CHANNELS = ("status", "artifact", "hook_inject")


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
