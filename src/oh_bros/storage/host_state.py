"""Bounded, atomic host-state snapshots for run recovery."""

from __future__ import annotations

import hashlib
import json
import os
import stat
from pathlib import Path

from oh_bros.contracts import HostStateSnapshot
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.checkpoint import _is_symlink_or_reparse, _open_checkpoint, _reject_json_constant
from oh_bros.storage.sqlite_ledger import validate_run_id

HOST_STATE_FILENAME = "host_state.json"
MAX_HOST_STATE_BYTES = 262_144


def host_state_rel_ref(run_id: str) -> str:
    return f"{validate_run_id(run_id)}/{HOST_STATE_FILENAME}"


def _host_state_exists(run_dir: Path) -> bool:
    target = run_dir / HOST_STATE_FILENAME
    try:
        if _is_symlink_or_reparse(run_dir) or not stat.S_ISDIR(run_dir.lstat().st_mode):
            raise OSError("unsafe host state run directory")
        if _is_symlink_or_reparse(target) or not stat.S_ISREG(target.lstat().st_mode):
            raise OSError("unsafe host state file")
    except FileNotFoundError:
        return False
    return True


def inspect_host_state(run_dir: Path) -> tuple[HostStateSnapshot | None, str | None]:
    """Distinguish absence from an unreadable snapshot without exposing its contents."""
    try:
        if not _host_state_exists(run_dir):
            return None, None
        with _open_checkpoint(run_dir, run_dir.resolve(), HOST_STATE_FILENAME) as fd:
            if fd is None:
                return None, "unsafe host state file"
            with os.fdopen(fd, "rb", closefd=False) as stream:
                raw = stream.read(MAX_HOST_STATE_BYTES + 1)
        if len(raw) > MAX_HOST_STATE_BYTES:
            return None, "host state exceeds size limit"
        data = json.loads(raw.decode("utf-8"), parse_constant=_reject_json_constant)
        state = HostStateSnapshot.model_validate(data)
        validate_run_id(state.run_id)
    except OSError:
        return None, "unsafe or unreadable host state"
    except (ValueError, RecursionError):
        return None, "invalid host state"
    return state, None


def load_host_state_readonly(run_dir: Path) -> HostStateSnapshot | None:
    state, err = inspect_host_state(run_dir)
    if err is not None:
        raise ValueError(err)
    return state


def save_host_state(run_dir: Path, state: HostStateSnapshot) -> tuple[Path, str]:
    state = HostStateSnapshot.model_validate(state.model_dump())
    validate_run_id(state.run_id)
    target = run_dir / HOST_STATE_FILENAME
    if _host_state_exists(run_dir):
        prev = load_host_state_readonly(run_dir)
        if prev is None:
            raise OSError("host state disappeared during update")
        if state.run_id != prev.run_id:
            raise ValueError("host state run_id mismatch")
        if state.version < prev.version:
            raise ValueError("host state version cannot decrease")
        if state.round < prev.round:
            raise ValueError("host state round cannot decrease")
        if state.max_rounds > prev.max_rounds:
            raise ValueError("host state max_rounds cannot increase")

    text = json.dumps(state.model_dump(), ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n"
    raw = text.encode("utf-8")
    if len(raw) > MAX_HOST_STATE_BYTES:
        raise ValueError(f"host state exceeds {MAX_HOST_STATE_BYTES} bytes")
    run_dir.mkdir(parents=True, exist_ok=True)
    write_text_atomic(target, text)
    return target, hashlib.sha256(raw).hexdigest()


def format_host_state_anchor(state: HostStateSnapshot) -> str:
    skill = " ".join(state.skill.split())
    return (
        f"ref={host_state_rel_ref(state.run_id)} skill={skill} v={state.version} "
        f"round={state.round}/{state.max_rounds} status={state.status} policy={state.source_policy}"
    )
