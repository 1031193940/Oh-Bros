"""Isolated temp-root evidence state (`state.json`) and `EvidenceReadV2` contract (S-layer).

Layer invariant: S-layer (`storage/`), depends ONLY on stdlib (ZERO `sqlite_ledger`,
ZERO `OH_BROS_DATA_DIR`, ZERO W/Q/X/E imports). Workers reading `state.json` via
`oh-bros evidence` never touch SQLite or any host state directory.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import shutil
import stat
import sys
import tempfile
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

EVIDENCE_STATE_ENV = "OH_BROS_EVIDENCE_STATE"
EVIDENCE_STATE_VERSION = 2
EVIDENCE_TEMP_PREFIX = "oh-bros-ev-"
DEFAULT_STATE_TTL_S = 3600

# Forbidden path-leak keys that MUST NEVER be written into worker-visible `state.json`.
_FORBIDDEN_STATE_KEYS = frozenset({"data_dir", "cache_dir", "config_dir", "db_path", "checkpoint_file", "runs_dir"})


def _utc_now_ts() -> float:
    return time.time()


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _is_link(path: Path) -> bool:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        return True
    return stat.S_ISLNK(info.st_mode) or bool(
        getattr(info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    )


def _is_within_or_equal(candidate: Path, root: Path) -> bool:
    try:
        c = os.path.normcase(str(candidate.resolve(strict=False)))
        r = os.path.normcase(str(root.resolve(strict=False)))
    except OSError:
        return True
    if c == r:
        return True
    sep = os.sep
    return c.startswith(r.rstrip("/\\") + sep)


def create_isolated_evidence_root(
    *,
    forbidden_roots: Sequence[Path] = (),
    base_temp_dir: Path | None = None,
) -> Path:
    """Create a random temp directory `oh-bros-ev-<hex>` strictly outside all host/project/worktree roots."""
    candidates: list[Path] = []
    if base_temp_dir is not None:
        candidates.append(Path(base_temp_dir))
    candidates.append(Path(tempfile.gettempdir()))

    chosen_base: Path | None = None
    for cand in candidates:
        if _is_link(cand):
            continue
        if any(_is_within_or_equal(cand, forb) or _is_within_or_equal(forb, cand) for forb in forbidden_roots):
            continue
        chosen_base = cand
        break

    if chosen_base is None:
        # Fallback: create under system temp root with random suffix, verifying final directory does not overlap.
        chosen_base = Path(tempfile.gettempdir())

    chosen_base.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix=EVIDENCE_TEMP_PREFIX, dir=str(chosen_base)))
    for forb in forbidden_roots:
        if _is_within_or_equal(root, forb) or _is_within_or_equal(forb, root):
            shutil.rmtree(root, ignore_errors=True)
            raise ValueError(f"evidence_temp_root_overlaps_forbidden: {root} vs {forb}")
    try:
        if sys.platform != "win32":
            os.chmod(root, 0o700)
    except OSError:
        pass
    return root


def _write_state_atomic(state_path: Path, payload: dict[str, Any]) -> Path:
    for bad in _FORBIDDEN_STATE_KEYS:
        if bad in payload:
            raise ValueError(f"forbidden_host_path_key_in_evidence_state:{bad}")
    if _is_link(state_path.parent) or _is_link(state_path):
        raise OSError(f"Refusing to write linked evidence state: {state_path}")
    state_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = state_path.with_name(f".state.{os.getpid()}.{secrets.token_hex(4)}.tmp")
    raw = (json.dumps(payload, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n").encode("utf-8")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    fd = os.open(tmp, flags, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            fd = -1
            stream.write(raw)
            stream.flush()
            try:
                os.fsync(stream.fileno())
            except OSError:
                pass
        os.replace(tmp, state_path)
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
        tmp.unlink(missing_ok=True)
    return state_path


def publish_evidence_state(
    state_dir: Path,
    *,
    run_id: str,
    task_id: str,
    attempt: int,
    round_id: str,
    session_key: str,
    counter_epoch: int,
    cursor: int,
    checkpoint_epoch: int,
    tree_key: str,
    policy_digest: str = "",
    protected_rules: Sequence[str] = (),
    confirmed_intervals: Sequence[Mapping[str, Any]] = (),
    snapshot_seq: int = 1,
    ttl_s: int = DEFAULT_STATE_TTL_S,
) -> Path:
    """Atomically publish worker-readable `state.json` containing zero host DB/data paths."""
    state_path = Path(state_dir) / "state.json"
    force_revoked = int(checkpoint_epoch) < 0
    payload: dict[str, Any] = {
        "v": EVIDENCE_STATE_VERSION,
        "run_id": str(run_id),
        "task_id": str(task_id),
        "attempt": int(attempt),
        "round_id": str(round_id),
        "session_key": str(session_key),
        "counter_epoch": int(counter_epoch),
        "cursor": int(cursor),
        "checkpoint_epoch": int(checkpoint_epoch),
        "snapshot_seq": int(snapshot_seq),
        "tree_key": str(tree_key),
        "policy_digest": str(policy_digest),
        "issued_at": _utc_now_iso(),
        "expires_at": datetime.fromtimestamp(_utc_now_ts() + max(10, int(ttl_s)), tz=timezone.utc).isoformat(),
        "active": not force_revoked,
        "revoked": force_revoked,
        "protected_rules": [str(p) for p in protected_rules],
        "confirmed_intervals": [dict(item) for item in confirmed_intervals],
    }
    return _write_state_atomic(state_path, payload)


def revoke_evidence_state(state_path: Path, *, reason: str = "revoked") -> bool:
    """Monotonically revoke `state.json` (`active=False, revoked=True, snapshot_seq += 1`).

    Irreversible within the same authorization generation: once revoked, a state file is
    never flipped back to `active=True`.
    """
    path = Path(state_path)
    if _is_link(path.parent) or _is_link(path):
        return False
    prev: dict[str, Any] = {}
    if path.is_file():
        try:
            parsed = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(parsed, dict):
                prev = parsed
        except (OSError, ValueError):
            prev = {}
    seq = prev.get("snapshot_seq", 0)
    next_seq = (seq + 1) if type(seq) is int and seq >= 0 else 1
    payload = {
        **prev,
        "v": EVIDENCE_STATE_VERSION,
        "snapshot_seq": next_seq,
        "active": False,
        "revoked": True,
        "revoke_reason": str(reason),
        "revoked_at": _utc_now_iso(),
    }
    for bad in _FORBIDDEN_STATE_KEYS:
        payload.pop(bad, None)
    try:
        _write_state_atomic(path, payload)
        return True
    except (OSError, ValueError):
        return False


def load_evidence_state_safe(state_path: Path | str | None) -> dict[str, Any] | None:
    """Safely read and validate `state.json` without SQLite. Returns None on any fault/revocation/expiry."""
    if not state_path:
        return None
    path = Path(state_path)
    try:
        if _is_link(path.parent) or _is_link(path) or not path.is_file():
            return None
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
        with os.fdopen(os.open(path, flags), "rb") as fh:
            st = os.fstat(fh.fileno())
            if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or st.st_size > 2 * 1024 * 1024:
                return None
            raw = fh.read()
        data = json.loads(raw.decode("utf-8"))
    except (OSError, ValueError, UnicodeDecodeError):
        return None
    if not isinstance(data, dict) or data.get("v") != EVIDENCE_STATE_VERSION:
        return None
    if any(bad in data for bad in _FORBIDDEN_STATE_KEYS):
        return None
    if data.get("revoked") is True or data.get("active") is not True:
        return None
    if type(data.get("checkpoint_epoch")) is not int or data["checkpoint_epoch"] < 0:
        return None
    if type(data.get("snapshot_seq")) is not int or data["snapshot_seq"] < 1:
        return None
    exp_raw = data.get("expires_at")
    if not isinstance(exp_raw, str):
        return None
    try:
        exp_dt = datetime.fromisoformat(exp_raw)
        if exp_dt.tzinfo is None:
            exp_dt = exp_dt.replace(tzinfo=timezone.utc)
        if exp_dt.timestamp() <= _utc_now_ts():
            return None
    except ValueError:
        return None
    return data


def cleanup_evidence_state_dir(state_dir: Path | None) -> None:
    """Revoke and delete the isolated temporary evidence root."""
    if state_dir is None:
        return
    path = Path(state_dir)
    if not path.name.startswith(EVIDENCE_TEMP_PREFIX) or _is_link(path):
        return
    revoke_evidence_state(path / "state.json", reason="round_closed")
    shutil.rmtree(path, ignore_errors=True)


@dataclass(frozen=True)
class EvidenceReadV2:
    """Self-describing worker evidence read payload emitted by zero-SQLite `oh-bros evidence --json`."""

    round_id: str | None
    rel_path: str
    requested_range: list[int | None]
    file_sha256: str
    rendered_sha256: str
    delivered_mode: str  # full | omitted | empty
    delivered_manifest: list[dict[str, Any]] = field(default_factory=list)
    omitted_intervals: list[dict[str, Any]] = field(default_factory=list)
    text: str = ""
    bypass_reason: str | None = None
    snapshot_seq: int | None = None
    s8_a_unavailable_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "v": EVIDENCE_STATE_VERSION,
            "round_id": self.round_id,
            "rel_path": self.rel_path,
            "requested_range": list(self.requested_range),
            "file_sha256": self.file_sha256,
            "rendered_sha256": self.rendered_sha256,
            "delivered_mode": self.delivered_mode,
            "delivered_manifest": list(self.delivered_manifest),
            "omitted_intervals": list(self.omitted_intervals),
            "omitted": list(self.omitted_intervals),
            "text": self.text,
            "bypass_reason": self.bypass_reason,
            "snapshot_seq": self.snapshot_seq,
            **({"s8_a_unavailable_reason": self.s8_a_unavailable_reason} if self.s8_a_unavailable_reason else {}),
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def parse_evidence_read_v2_strict(raw_text: str) -> dict[str, Any] | None:
    """Parse an `EvidenceReadV2` JSON string rejecting duplicate keys and malformed envelopes."""
    def _no_dups(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        obj: dict[str, Any] = {}
        for k, v in pairs:
            if k in obj:
                raise ValueError(f"duplicate_json_key:{k}")
            obj[k] = v
        return obj

    try:
        parsed = json.loads(raw_text, object_pairs_hook=_no_dups)
    except (ValueError, TypeError, RecursionError):
        return None
    if not isinstance(parsed, dict) or parsed.get("v") != EVIDENCE_STATE_VERSION:
        return None
    if parsed.get("delivered_mode") not in ("full", "omitted", "empty"):
        return None
    if not isinstance(parsed.get("rel_path"), str) or not parsed["rel_path"]:
        return None
    if not isinstance(parsed.get("file_sha256"), str) or not isinstance(parsed.get("rendered_sha256"), str):
        return None
    return parsed


def compute_evidence_output_digest(text: str) -> str:
    return hashlib.sha256(text.replace("\r\n", "\n").encode("utf-8")).hexdigest()


def s8_a_capability_status(
    *,
    access: str,
    role: str,
    adapter_kind: str,
    is_acp: bool = False,
    is_wrapup: bool = False,
    is_native: bool = False,
    shell_disabled: bool = False,
) -> tuple[bool, str | None]:
    """Honest adapter/surface S8-A eligibility check (R2-01 / S2-03).

    Returns `(eligible, unavailable_reason)`:
    - Kimi native sandbox (`kimi_code`, `kimi-cli`), ACP turns, wrap-up turns, Native subagents,
      shell-disabled turns, and read-only/review/UI tasks are explicitly marked `s8_a_unavailable`.
    """
    if access != "write" or role in ("verify_review", "verify_ui"):
        return False, "s8_a_unavailable:read_only_or_review"
    if is_native or adapter_kind.startswith("native"):
        return False, "s8_a_unavailable:native"
    if is_acp:
        return False, "s8_a_unavailable:acp"
    if is_wrapup:
        return False, "s8_a_unavailable:wrapup"
    if shell_disabled:
        return False, "s8_a_unavailable:shell_disabled"
    low = (adapter_kind or "").strip().lower()
    if low in ("kimi_code", "kimi-code", "kimi-cli", "kimi", "kimi_acp", "kimi-acp"):
        return False, "s8_a_unavailable:kimi_no_shell_exit"
    return True, None


__all__ = [
    "DEFAULT_STATE_TTL_S",
    "EVIDENCE_STATE_ENV",
    "EVIDENCE_STATE_VERSION",
    "EVIDENCE_TEMP_PREFIX",
    "EvidenceReadV2",
    "cleanup_evidence_state_dir",
    "compute_evidence_output_digest",
    "create_isolated_evidence_root",
    "load_evidence_state_safe",
    "parse_evidence_read_v2_strict",
    "publish_evidence_state",
    "revoke_evidence_state",
    "s8_a_capability_status",
]
