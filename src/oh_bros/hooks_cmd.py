"""Cross-platform all-Python Antigravity lifecycle hooks (`python -m oh_bros.hooks_cmd <event>`).

Eliminates OS shell script differences (`cmd /c` vs `sh -c`) by handling Antigravity's
camelCase JSON stdin/stdout protocol natively in Python, with lazy imports on hot paths.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import stat
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing, contextmanager, suppress
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import lru_cache, wraps
from hashlib import sha256
from io import BytesIO
from pathlib import Path, PureWindowsPath
from typing import TYPE_CHECKING, Any, Iterator

from oh_bros.ports import parse_utc_iso as _parse_utc_dt
from oh_bros.host_family import resolve_host_native_family
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths
from oh_bros.recursion_guard import is_worker_depth, path_inside_worker_worktree

if TYPE_CHECKING:
    from oh_bros.queue.dispatcher import ReviewedBaseline
    from oh_bros.storage.sqlite_ledger import Ledger

# Strict allowlist: ONLY `oh-bros exec t-<10 hex chars>` (with optional quoted absolute executable path).
# The task id is CAPTURED from the `exec` argument: scanning the whole command could falsely match a
# task id embedded in an installation directory path.
_OH_BROS_PREFIX = r'^[ \t]*(?:&[ \t]*)?(?:"(?:[^"\r\n]*[/\\])?oh-bros(?:\.exe)?"|oh-bros(?:\.exe)?)[ \t]+'
_ALLOWED_EXEC_RE = re.compile(
    _OH_BROS_PREFIX + r"exec[ \t]+(t-[a-f0-9]{10})[ \t]*$",
    re.IGNORECASE | re.ASCII,
)
_ALLOWED_CODE_QUERY_RE = re.compile(
    _OH_BROS_PREFIX
    + r"status[ \t]+--run-id[ \t]+([A-Za-z0-9_][A-Za-z0-9._-]{0,127})"
    + r"[ \t]+--code-query[ \t]+(q1\.[A-Za-z0-9_-]+)"
    + r"(?:[ \t]+--cursor[ \t]+([A-Za-z0-9_-]+))?"
    + r"(?:[ \t]+--json)?[ \t]*$",
    re.ASCII,
)

_TASK_TOKEN_RE = re.compile(r"\[oh-bros\s+task=(t-[a-f0-9]{10})\]", re.IGNORECASE | re.ASCII)
_TASK_ID_RE = re.compile(r"t-[a-f0-9]{10}", re.IGNORECASE | re.ASCII)
_RAW_TASK_PREFIX_RE = re.compile(r"\[oh-bros\s+task=", re.IGNORECASE | re.ASCII)


def _scan_prompt_managed_tokens(prompt: str) -> tuple[bool, list[str], str | None]:
    """Raw-text-first scanner for `[oh-bros task=t-xxxxxxxxxx]` tokens (R2-02 / S2-07).

    Returns `(has_raw_token, valid_header_tids, violation_reason)`:
    - If NO `_TASK_TOKEN_RE` or `[oh-bros task=` appears anywhere in raw text -> `(False, [], None)`.
    - Once ANY token/prefix appears in raw text, fail-open is FORBIDDEN:
      * tokens inside fenced code blocks or unclosed fences -> violation;
      * malformed/unclosed `[oh-bros task=...` prefix -> violation;
      * conflicting duplicate task IDs in one prompt -> violation;
      * token placed outside the leading control header -> violation.
    """
    if not _TASK_TOKEN_RE.search(prompt) and not _RAW_TASK_PREFIX_RE.search(prompt):
        return False, [], None

    fence: str | None = None
    header_open = True
    header_tids: list[str] = []
    all_tids: list[str] = []
    in_fence_token = False
    outside_header_token = False

    for raw_line in prompt.splitlines():
        stripped = raw_line.strip()
        fence_match = re.match(r"(`{3,}|~{3,})(.*)$", stripped)
        if fence_match:
            delim, rest = fence_match.groups()
            if fence is None:
                fence = delim[0] * len(delim)
            elif delim[0] == fence[0] and len(delim) >= len(fence) and not rest.strip():
                fence = None
            header_open = False
            continue

        line_has_prefix = bool(_RAW_TASK_PREFIX_RE.search(raw_line))
        line_tids = [m.lower() for m in _TASK_TOKEN_RE.findall(raw_line)]
        if fence is not None:
            if line_has_prefix or line_tids:
                in_fence_token = True
            continue

        if line_has_prefix and len(line_tids) < len(_RAW_TASK_PREFIX_RE.findall(raw_line)):
            return True, [], "Malformed or unclosed `[oh-bros task=...]` token in prompt."

        if line_tids:
            all_tids.extend(line_tids)
            if header_open:
                header_tids.extend(line_tids)
            else:
                outside_header_token = True

        if stripped:
            if stripped.startswith("[Oh-Bros Worktree Boundary]"):
                continue
            if line_tids and header_open:
                header_open = False
                continue
            header_open = False

    if in_fence_token:
        return True, [], "Managed `[oh-bros task=...]` token appeared inside a fenced code block."
    if fence is not None:
        return True, [], "Unclosed fenced code block alongside managed `[oh-bros task=...]` token."
    unique_all = list(dict.fromkeys(all_tids))
    if len(unique_all) > 1:
        return True, [], f"Conflicting managed task tokens in one prompt: {unique_all}."
    if outside_header_token or not header_tids:
        return True, [], "Managed `[oh-bros task=...]` token must appear in the leading control header."
    return True, list(dict.fromkeys(header_tids)), None
_SAFE_RUN_ID_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9._-]{0,127}")
_ENV_ASSIGN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=.*$")
_SHORT_C_FLAG_RE = re.compile(r"^-[a-z]*c$", re.IGNORECASE | re.ASCII)
_ABS_OR_REL_PATH_PREFIX_RE = re.compile(r"^(?:[A-Za-z]:[/\\]|\\\\|/|\.\.?[/\\])")

# Path-safe / CJK-safe explicit Oh-Bros invocation detector. The lookarounds exclude path
# separators, drive/URI separators, home-relative markers, identifier characters, and quote
# wrappers so `skills/bros-arena/SKILL.md`, `C:/bros-arena`, `D:\bros-arena`, `~/bros-review`,
# `bros-how.md`, `my-bros-arena`, and `"/bros-review"` never look like user intent.
_EXPLICIT_COMMAND_RE = re.compile(
    r"(?<![A-Za-z0-9_/\\.:~#?&=`\"'“”‘’「」『』-])"
    r"(?:/?bros-(?:orchestrate|review|why|how|arena|interrogate|"
    r"(?P<bugfix>bugfix)|(?P<forge>forge)|(?P<crucible>crucible))|/oh-bros)"
    r"(?![A-Za-z0-9_/\\:~`\"'“”‘’「」『』-]|\.[A-Za-z0-9])",
    # re.ASCII: `re.IGNORECASE` alone would let U+017F (`ſ`) fold onto ASCII `s`, so
    # `/broſ-review` would falsely opt in. CJK prefixes/quotes are unaffected.
    re.IGNORECASE | re.ASCII,
)
_BLOCKQUOTE_EXAMPLE_RE = re.compile(r"bros-(?:bugfix|forge|crucible)", re.IGNORECASE | re.ASCII)
# CommonMark fences: 3+ backticks OR 3+ tildes, optionally prefixed by blockquote and/or
# list-item containers, closed by a fence of the SAME character and AT LEAST the opening
# length. The line-by-line scanner below stays O(N), normalizes CRLF, and tracks blockquote
# depth plus list-item content indentation; a fence may only be closed from the same blockquote
# depth that opened it. These patterns are matched at an explicit cursor `pos`, so they must not
# use `^` (which matches only the true start of the string, never `pos`).
_FENCE_OPEN_RE = re.compile(r"[ ]{0,3}(`{3,}|~{3,})([^\n]*)$")
_FENCE_CLOSE_RE = re.compile(r"[ ]{0,3}(`{3,}|~{3,})[ \t]*$")
_BLOCKQUOTE_PREFIX_RE = re.compile(r"[ ]{0,3}>[ ]?")
# Capturing groups expose the marker and the whitespace after it so list content columns can be
# measured without regex backtracking (`_strip_fenced_and_indented_lines` never uses a prefix regex
# capable of exponential repetition).
_LIST_ITEM_PREFIX_RE = re.compile(r"[ ]{0,3}([-*+]|\d{1,9}[.)])([ \t]+|$)")
# Inline code, Markdown links, and quoted citations are prose; strict O(len(text)) scanners keep
# adversarial delimiters linear (never a backtracking regex).
_ASCII_LETTERS = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")
_ASCII_ALNUM = _ASCII_LETTERS | frozenset("0123456789")
_QUOTE_DELIMITERS: dict[str, str] = {
    "“": "”",
    "‘": "’",
    "「": "」",
    "『": "』",
    '"': '"',
    "'": "'",
}

HOST_READ_FILES_NAME = "host_read_files.jsonl"
WRITE_TOOL_NAMES = ("write_file", "edit_file", "write_to_file", "replace_file_content", "multi_replace_file_content")
READ_TOOL_NAMES = ("read_file", "Read", "view_file", "view_file_outline", "view_code_item")
_READ_TOOL_NAMES = frozenset(READ_TOOL_NAMES)
_READ_PATH_ARG_KEYS = ("Path", "path", "file_path", "AbsolutePath", "target_file")
# ONLY these host tools execute a shell command; any other tool's `command`-shaped args are inert.
_SHELL_EXEC_TOOL_NAMES = ("run_command", "bash", "shell", "exec_command")

_BLOCKED_CLIS = frozenset({"claude", "codex", "agy", "dsh", "deepseek-harness", "kimi", "kimi-code", "omp", "cursor-agent"})
_UV_RUN_VALUE_FLAGS = frozenset({
    "--directory", "--project", "--python", "--with", "--with-editable", "--with-requirements",
    "--extra", "--group", "--only-group", "--env-file", "--index", "--index-url", "--extra-index-url",
    "--cache-dir", "--config-file", "-p", "-w", "-C",
})

_SOURCE_SUFFIXES = {
    ".py", ".ts", ".tsx", ".js", ".jsx", ".go", ".rs", ".java",
    ".c", ".cpp", ".h", ".cs", ".rb", ".php",
    ".sql", ".yaml", ".yml", ".toml", ".json", ".sh", ".ps1",
}
# Critical config/governance files that count as core sources even without a code suffix.
_CORE_CONFIG_NAMES = frozenset({".oh-bros.yaml", "agents.md", "skill.md"})
_IGNORED_DIRS = {"scratch", ".gemini", ".system_generated", "tests", "tmp", "temp", ".tmp", ".temp"}
_VALID_STOP_REVIEW_TARGETS = frozenset({"workspace_diff", "integration"})
_STOP_FAST_PATH_LINE_LIMIT = 50
_STOP_MAX_PATHSPECS = 64
_STOP_MAX_BLOCKS = 2
# Per-session ceiling across fingerprint bumps. A fresh edit still resets the short burst counter,
# but cannot grant an unbounded number of review/fix cycles in one conversation.
_STOP_MAX_BLOCKS_TOTAL = 3
_STOP_BLOCKS_ENV = "OH_BROS_MAX_STOP_BLOCKS"
_STOP_GIT_TIMEOUT_S = 2.5
_LINE_COUNT_FIRST_CHUNK = 8192
_LINE_COUNT_CHUNK = 65536
_LINE_COUNT_SCAN_CAP = 1_048_576
_RO_SQLITE_TIMEOUT_S = 0.25
_TRANSCRIPT_POLL_CHUNK_BYTES = 4 * 1024 * 1024
_TRANSCRIPT_POLL_SKIP_LIMIT_BYTES = 64 * 1024 * 1024
_TRANSCRIPT_POLL_LOCK_BUDGET_S = 1.0


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _int_field(raw: Any, default: int = 0) -> int:
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    return default


def _read_json_dict(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError, RecursionError):
        return {}
    return data if isinstance(data, dict) else {}


def _write_text_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(path)


def _host_effort(payload: dict[str, Any]) -> str | None:
    for source in (payload, payload.get("model"), payload.get("settings")):
        if not isinstance(source, dict):
            continue
        for key in ("effort", "reasoningEffort", "reasoning_effort", "modelEffort"):
            value = source.get(key)
            if isinstance(value, str):
                effort = value.strip().casefold()
                if effort in ("low", "medium", "high", "xhigh", "max"):
                    return effort
    return None


def _record_host_model(payload: dict[str, Any]) -> None:
    name = payload.get("modelName")
    if not isinstance(name, str):
        return
    name = name.strip()
    if not name or name.casefold() == "auto":
        return
    with suppress(OSError):
        path = resolve_paths().data_dir / "host_model.json"
        previous = _read_json_dict(path)
        record = previous.copy() if previous.get("modelName") == name else {"modelName": name}
        if (effort := _host_effort(payload)) is not None:
            record["effort"] = effort
        if record != previous:
            _write_text_atomic(path, json.dumps(record))


def _connect_readonly(db_path: Path) -> sqlite3.Connection:
    return sqlite3.connect(
        f"{db_path.resolve().as_uri()}?mode=ro",
        uri=True,
        timeout=_RO_SQLITE_TIMEOUT_S,
    )


def _session_path(payload: dict[str, Any], data_dir: Path) -> Path | None:
    conversation_id = payload.get("conversationId")
    if not isinstance(conversation_id, str) or not conversation_id.strip():
        return None
    if re.fullmatch(r"[a-z0-9_-]{1,100}", conversation_id) and not PureWindowsPath(conversation_id).is_reserved():
        safe_conv_id = conversation_id
    else:
        safe_conv_id = "session." + sha256(conversation_id.encode("utf-8", errors="surrogatepass")).hexdigest()
    return data_dir / "hook_sessions" / f"{safe_conv_id}.json"


@contextmanager
def _session_lock(path: Path) -> Iterator[None]:
    """Serialize read-modify-write across hook processes using a stable sidecar."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_suffix(".lock").open("a+b") as lock_file:
        if sys.platform == "win32":
            import msvcrt

            def acquire() -> None:
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            def acquire() -> None:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

        deadline = time.monotonic() + 0.5
        while True:
            try:
                acquire()
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.01)
        yield  # Closing the file releases the lock on both platforms.


def _default_session() -> dict[str, Any]:
    started_at = _utc_now_iso()
    return {
        "started_at": started_at,
        "core_files": [],
        "edit_workspaces": [],
        "preexisting_dirty": {},
        "seen_dirty_fingerprints": {},
        "reminded_delegate": False,
        "reminded_stop_pending": [],
        "reminded_stop_review": False,
        "roster_announced": False,
        "is_subagent": False,
        "edit_seq": 0,
        "last_edit_at": None,
        "stop_review_blocks": 0,
        "stop_review_blocks_total": 0,
        "explicit_oh_bros": False,
        "explicit_turn_hash": None,
        "dispatch_activated": False,
        "turn_started_at": started_at,
        "explicit_ever": False,
        "turn_seq": 0,
        "turn_completed": False,
        "completed_seq": 0,
        "completed_max_step": -1,
        "completed_max_inv": -1,
        "prev_turn_hash": None,
        "recent_turn_hashes": [],
        "max_step_idx": -1,
        "max_step_turn_seq": -1,
        "max_invocation_num": -1,
        "max_invocation_turn_seq": -1,
        "bound_max_step": -1,
        "bound_max_inv": -1,
        "dispatch_prev_max_step": -1,
        "dispatch_prev_max_inv": -1,
        "turn_prev_max_step": -1,
        "turn_prev_max_inv": -1,
        "dirty_snapshotted": False,
    }


def _stop_max_blocks_total() -> int:
    """Session-wide Stop review cap (default 3), configurable via `OH_BROS_MAX_STOP_BLOCKS`."""
    raw = os.environ.get(_STOP_BLOCKS_ENV, "").strip()
    if not raw:
        return _STOP_MAX_BLOCKS_TOTAL
    try:
        return max(1, int(raw))
    except ValueError:
        return _STOP_MAX_BLOCKS_TOTAL


def _stop_cap_unblock_message(*, total_blocks: int, total_cap: int) -> str:
    """Distinguish the short 2-block burst cap from the session-wide ceiling."""
    if total_blocks >= total_cap:
        return (
            f"Oh-Bros Stop hook reached its {total_cap}-block session cap without a fresh passing "
            "external-family review (oh-bros apply still enforces Release Gate)."
        )
    return (
        f"Oh-Bros Stop hook reached its {_STOP_MAX_BLOCKS}-block burst cap without a fresh passing "
        f"external-family review; the {total_cap}-block session cap still applies "
        "(oh-bros apply still enforces Release Gate)."
    )


def _legacy_dispatch_floor(
    state: dict[str, Any], max_key: str, turn_key: str, completed_key: str
) -> int:
    """Legacy unbound-dispatch prior-turn floor: one below a same-turn counter is the safe bound."""
    if state.get("dispatch_activated") is not True:
        return -1
    max_value = _int_field(state.get(max_key), -1)
    completed_floor = (
        _int_field(state.get(completed_key), -1) if _int_field(state.get("completed_seq")) > 0 else -1
    )
    if _int_field(state.get(turn_key), -1) != _int_field(state.get("turn_seq")):
        return max(max_value, completed_floor)
    bound = max_value - 1 if max_value >= 0 else -1
    return max(bound, completed_floor)


def _read_session(path: Path) -> dict[str, Any]:
    with suppress(FileNotFoundError, ValueError):
        state = json.loads(path.read_text(encoding="utf-8"))
        if (
            isinstance(state, dict)
            and isinstance(state.get("started_at"), str)
            and isinstance(state.get("core_files"), list)
            and all(isinstance(file, str) for file in state["core_files"])
        ):
            # Backwards compatibility: v0.5.9 sessions predate explicit-invocation gating.
            state.setdefault("explicit_oh_bros", False)
            state.setdefault("explicit_turn_hash", None)
            state.setdefault("dispatch_activated", False)
            state.setdefault("turn_started_at", state["started_at"])
            state.setdefault("explicit_ever", False)
            state.setdefault("turn_seq", 0)
            state.setdefault("turn_completed", False)
            state.setdefault("completed_seq", 0)
            state.setdefault("prev_turn_hash", None)
            state.setdefault("max_step_idx", -1)
            state.setdefault("max_invocation_num", -1)
            # A finished turn's FINAL sequence floors (snapshot semantics in `_mark_turn_completed`);
            # legacy completed sessions backfill from their live counters. A pre-`completed_max_*`
            # session that already completed a turn and does not bind its live counter to an owner
            # must fail closed: the live counter may be the finished turn's final sequence, so a
            # replay at that number must never be able to re-open the open turn.
            for floor_key, max_key, turn_key in (
                ("completed_max_step", "max_step_idx", "max_step_turn_seq"),
                ("completed_max_inv", "max_invocation_num", "max_invocation_turn_seq"),
            ):
                raw_floor = state.get(floor_key)
                if not (isinstance(raw_floor, int) and not isinstance(raw_floor, bool)):
                    raw_owner = state.get(turn_key)
                    has_owner = isinstance(raw_owner, int) and not isinstance(raw_owner, bool)
                    if state.get("turn_completed") is True or (
                        _int_field(state.get("completed_seq")) > 0 and not has_owner
                    ):
                        state[floor_key] = _int_field(state.get(max_key), -1)
                    else:
                        state[floor_key] = -1
            # Prompt-bound sequence high-water marks. Only prompt-carrying events (plus a completed
            # turn's snapshot) may raise these floors, so a text-less sibling that races ahead of
            # the next prompt can never hide a newer distinct prompt. Legacy sessions fail closed:
            # assume every live counter was already published by a prompt.
            for bound_key, max_key in (
                ("bound_max_step", "max_step_idx"),
                ("bound_max_inv", "max_invocation_num"),
            ):
                raw_bound = state.get(bound_key)
                if not (isinstance(raw_bound, int) and not isinstance(raw_bound, bool)):
                    state[bound_key] = _int_field(state.get(max_key), -1)
            # Monotonic sequence counters are only meaningful when bound to the turn that owns
            # them. Legacy sessions predate that binding: backfill it from the persisted turn so
            # an old counter can never re-open/steal a later turn, or stay unbound forever.
            cur_turn = _int_field(state.get("turn_seq"))
            for turn_key, max_key, completed_key in (
                ("max_step_turn_seq", "max_step_idx", "completed_max_step"),
                ("max_invocation_turn_seq", "max_invocation_num", "completed_max_inv"),
            ):
                raw_turn = state.get(turn_key)
                if isinstance(raw_turn, int) and not isinstance(raw_turn, bool):
                    continue
                max_value = _int_field(state.get(max_key), -1)
                if (
                    state.get("turn_completed") is not True
                    and _int_field(state.get("completed_seq")) > 0
                    and cur_turn > 0
                    and max_value >= 0
                    and max_value <= _int_field(state.get(completed_key), -1)
                ):
                    # An open legacy turn whose counter never exceeded the last completed turn's
                    # final sequence cannot own it: bind it to that PRIOR completed turn so a
                    # mixed replay can never masquerade as a fresh same-turn sibling.
                    state[turn_key] = cur_turn - 1
                else:
                    state[turn_key] = cur_turn if max_value >= 0 else -1
            # Prior-turn sequence floors for an unbound dispatch turn. A prompt-carrying event may
            # only bind the dispatch when it is strictly newer than every sequence number a
            # PREVIOUS turn published: same-turn siblings may legitimately advance the live
            # counters past the prompt's own numbers, so the live counters are not the floor.
            raw_dispatch_step = state.get("dispatch_prev_max_step")
            if not (isinstance(raw_dispatch_step, int) and not isinstance(raw_dispatch_step, bool)):
                state["dispatch_prev_max_step"] = _legacy_dispatch_floor(
                    state, "max_step_idx", "max_step_turn_seq", "completed_max_step"
                )
            raw_dispatch_inv = state.get("dispatch_prev_max_inv")
            if not (isinstance(raw_dispatch_inv, int) and not isinstance(raw_dispatch_inv, bool)):
                state["dispatch_prev_max_inv"] = _legacy_dispatch_floor(
                    state, "max_invocation_num", "max_invocation_turn_seq", "completed_max_inv"
                )
            # Prior-turn floors for a BOUND open turn: a same-turn sibling may advance the live
            # counters past a validated live dispatch, so the prior turn's final sequences are
            # the floor that decides whether an event belongs to THIS turn or a replay.
            for floor_key, max_key, turn_key, dispatch_key, completed_key in (
                ("turn_prev_max_step", "max_step_idx", "max_step_turn_seq",
                 "dispatch_prev_max_step", "completed_max_step"),
                ("turn_prev_max_inv", "max_invocation_num", "max_invocation_turn_seq",
                 "dispatch_prev_max_inv", "completed_max_inv"),
            ):
                raw_prev = state.get(floor_key)
                if not (isinstance(raw_prev, int) and not isinstance(raw_prev, bool)):
                    completed_floor = (
                        _int_field(state.get(completed_key), -1)
                        if _int_field(state.get("completed_seq")) > 0
                        else -1
                    )
                    if (
                        _int_field(state.get("turn_seq")) == 0
                        and _int_field(state.get("completed_seq")) == 0
                    ):
                        state[floor_key] = -1
                    elif state.get("dispatch_activated") is True:
                        state[floor_key] = max(
                            _int_field(state.get(dispatch_key), -1), completed_floor
                        )
                    elif _int_field(state.get(turn_key), -1) != _int_field(state.get("turn_seq")):
                        state[floor_key] = max(_int_field(state.get(max_key), -1), completed_floor)
                    else:
                        max_value = _int_field(state.get(max_key), -1)
                        bound = max_value - 1 if max_value >= 0 else -1
                        state[floor_key] = max(bound, completed_floor)
            state.setdefault("dirty_snapshotted", bool(state.get("preexisting_dirty")))
            raw_recent = state.get("recent_turn_hashes")
            recent_hashes = [h for h in raw_recent if isinstance(h, str)] if isinstance(raw_recent, list) else []
            current_hash = state.get("explicit_turn_hash")
            legacy_prev = state.get("prev_turn_hash")
            if (
                isinstance(legacy_prev, str)
                and legacy_prev != current_hash
                and legacy_prev not in recent_hashes
            ):
                # Migrate the single-hash era into the bounded superseded-turn history. The
                # currently bound hash must never be resurrected as a superseded turn.
                recent_hashes.append(legacy_prev)
            state["recent_turn_hashes"] = recent_hashes[-16:]
            return state
    return _default_session()


def _write_session(path: Path, state: dict[str, Any]) -> None:
    temporary_path = path.with_suffix(".tmp")
    temporary_path.write_text(json.dumps(state, ensure_ascii=True), encoding="utf-8")
    temporary_path.replace(path)


def _extract_user_input(payload: dict[str, Any]) -> str | None:
    """Return the first non-empty user-utterance field, or `None`.

    Only line-ending whitespace is stripped so leading horizontal indentation is preserved
    (4-space indented code must not look like a command). Turn hashing uses this preserved
    text too, so `"    /bros-review"` is a distinct turn from `"/bros-review"`.
    """
    for key in ("lastUserInput", "userPrompt", "prompt", "initialPrompt", "message"):
        raw = payload.get(key)
        if isinstance(raw, str) and raw.strip():
            return raw.strip("\r\n")
    return None


def _leading_indent_and_pos(rest: str) -> tuple[int, int]:
    """Return the visual width of leading spaces/tabs and the first non-blank index.

    Tabs advance to the next 4-column stop, matching CommonMark's indentation rules.
    """
    indent = 0
    pos = 0
    while pos < len(rest):
        char = rest[pos]
        if char == " ":
            indent += 1
        elif char == "\t":
            indent += 4 - indent % 4
        else:
            break
        pos += 1
    return indent, pos


def _strip_blockquote_prefix(line: str) -> tuple[int, str]:
    """Peel repeated CommonMark blockquote markers in strict O(len(line)).

    Each marker is matched at an advancing integer cursor; no intermediate slices are taken
    inside the loop, so `d` nested `>` markers cost O(len(line)) rather than O(d^2).
    """
    depth = 0
    pos = 0
    while (prefix := _BLOCKQUOTE_PREFIX_RE.match(line, pos)) is not None:
        depth += 1
        pos = prefix.end()
    return depth, line[pos:]


def _consume_columns(line: str, pos: int, start_col: int, needed_cols: int) -> tuple[bool, int, int]:
    """Consume `needed_cols` visual columns of leading spaces/tabs at `pos` without slicing.

    Tabs advance to the next 4-column stop, matching CommonMark indentation. Returns
    `(ok, new_pos, new_col)`; `ok` is False when a non-blank character is reached first.
    """
    col = start_col
    target = start_col + needed_cols
    while pos < len(line) and col < target:
        char = line[pos]
        if char == " ":
            col += 1
        elif char == "\t":
            col += 4 - col % 4
        else:
            break
        pos += 1
    return col >= target, pos, col


def _measure_indent(line: str, pos: int, start_col: int) -> tuple[int, int, int]:
    """Return the visual leading width at `pos`, plus the first non-blank index and column."""
    col = start_col
    while pos < len(line):
        char = line[pos]
        if char == " ":
            col += 1
        elif char == "\t":
            col += 4 - col % 4
        else:
            break
        pos += 1
    return col - start_col, pos, col


def _advance_columns(line: str, pos: int, end: int, col: int) -> int:
    """Advance the visual column from `pos` to `end`, expanding tabs at 4-column stops."""
    while pos < end:
        if line[pos] == "\t":
            col += 4 - col % 4
        else:
            col += 1
        pos += 1
    return col


def _strip_fenced_and_indented_lines(text: str) -> list[tuple[str, bool, bool]]:
    """Return (content, is_quoted, break_before) in one O(N) container-stack pass.

    Each line is matched against an ordered outer-to-inner stack of open blockquote and list
    containers using integer cursors (`_consume_columns`), so nested `>` prefixes cost linear
    time and no regex ever backtracks over them. A fence remembers how many containers were open
    when it started; leaving any of them closes it without consuming that line. Outside a fence,
    a line indented at least four columns past the innermost container is an indented code line
    and is dropped. Unterminated fences run through end of input, per CommonMark.
    """
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    kept: list[tuple[str, bool, bool]] = []
    # Track transitions, not copies of the stack. Blank lines can retain deep lists.
    pending_break = False
    containers: list[tuple[str, int]] = []
    # Strictly increasing indices of the open ("quote", _) containers. A blank line/remainder
    # can jump to the next quote in O(1) instead of walking every nested list container.
    quote_indices: list[int] = []
    fence_char: str | None = None
    fence_len = 0
    fence_stack_len = 0
    for line in text.split("\n"):
        last_content = len(line) - 1
        while last_content >= 0 and line[last_content] in " \t":
            last_content -= 1
        # 1. Match the containers already open from previous lines, outer-to-inner.
        pos = 0
        col = 0
        matched = 0
        q_ptr = 0
        while matched < len(containers):
            if pos > last_content:
                # Blank remainder: every open list item stays open, but a blockquote cannot
                # match, so jump straight to the next open quote (or past the end) in O(1).
                matched = quote_indices[q_ptr] if q_ptr < len(quote_indices) else len(containers)
                break
            kind, req_col = containers[matched]
            if kind == "quote":
                prefix = _BLOCKQUOTE_PREFIX_RE.match(line, pos)
                if prefix is None:
                    break
                col = _advance_columns(line, pos, prefix.end(), col)
                pos = prefix.end()
                matched += 1
                q_ptr += 1
                continue
            consumable, next_pos, next_col = _consume_columns(line, pos, col, req_col)
            if not consumable:
                break
            pos, col = next_pos, next_col
            matched += 1
        if matched < len(containers):
            pending_break = True
            del containers[matched:]
        while quote_indices and quote_indices[-1] >= matched:
            quote_indices.pop()
        # 2. Fenced body/closing line handling.
        if fence_char is not None:
            if matched < fence_stack_len:
                # An enclosing blockquote or list item ended; process this line normally.
                fence_char = None
            else:
                rel_indent, content_pos, _ = _measure_indent(line, pos, col)
                if rel_indent <= 3:
                    closing = _FENCE_CLOSE_RE.match(line, content_pos)
                    if (
                        closing is not None
                        and closing.group(1)[0] == fence_char
                        and len(closing.group(1)) >= fence_len
                    ):
                        fence_char = None
                        continue
                # Any other line (blank and indented lines included) is fenced code.
                continue
        # 3. Open the blockquote/list containers introduced by this line, outer-to-inner.
        while True:
            rel_indent, content_pos, content_col = _measure_indent(line, pos, col)
            if content_pos >= len(line) or rel_indent >= 4:
                break
            quote = _BLOCKQUOTE_PREFIX_RE.match(line, content_pos)
            if quote is not None:
                pending_break = True
                quote_indices.append(len(containers))
                containers.append(("quote", 0))
                col = _advance_columns(line, content_pos, quote.end(), content_col)
                pos = quote.end()
                continue
            item = _LIST_ITEM_PREFIX_RE.match(line, content_pos)
            if item is not None:
                pending_break = True
                marker = item.group(1)
                marker_width = len(marker)
                marker_end = item.end(1)
                # CommonMark §5.2: content indent is marker + the 1..4 spaces after it. Five or
                # more spaces (or a blank remainder) means content indent marker + 1 and the
                # leftover spaces open an indented code block inside the list item.
                after_cols, after_pos, after_col = _measure_indent(
                    line, marker_end, content_col + marker_width
                )
                if after_pos >= len(line) or after_cols >= 5:
                    containers.append(("list", rel_indent + marker_width + 1))
                    _, end, col = _consume_columns(
                        line, marker_end, content_col + marker_width, 1
                    )
                else:
                    containers.append(("list", rel_indent + marker_width + after_cols))
                    end, col = after_pos, after_col
                pos = end
                continue
            break
        # 4. Drop indented code, consume a fence opener, or keep the line's remaining content.
        rel_indent, content_pos, _ = _measure_indent(line, pos, col)
        if content_pos >= len(line):
            kept.append(("", bool(quote_indices), True))
            pending_break = True
            continue
        if rel_indent >= 4:
            pending_break = True
            continue
        opening = _FENCE_OPEN_RE.match(line, content_pos)
        if opening is not None:
            marker = opening.group(1)
            # CommonMark forbids backticks in a backtick fence's info string, so an inline
            # span such as ```/bros-review``` is prose, not an opening fence.
            if marker[0] == "~" or "`" not in opening.group(2):
                pending_break = True
                fence_char = marker[0]
                fence_len = len(marker)
                fence_stack_len = len(containers)
                continue
        kept.append((line[pos:], bool(quote_indices), pending_break))
        pending_break = False
    return kept


def _suppress_blockquote_examples(value: str) -> str:
    # Keep token boundaries intact so a suffix like /bros-review cannot become a command.
    return _BLOCKQUOTE_EXAMPLE_RE.sub(lambda m: m[0][:-1] + "z", value)


def _strip_fenced_code_blocks(text: str) -> str:
    """Keep the text-only interface for callers that do not need inline block boundaries."""
    return "\n".join(
        _suppress_blockquote_examples(line) if quoted else line
        for line, quoted, _ in _strip_fenced_and_indented_lines(text)
    )


def _strip_inline_code_spans(text: str) -> str:
    """Blank CommonMark inline code spans in strict O(len(text)) via per-length run pairing."""
    runs: list[tuple[int, int]] = []
    pos = 0
    length = len(text)
    while pos < length:
        if text[pos] != "`":
            pos += 1
            continue
        start = pos
        while pos < length and text[pos] == "`":
            pos += 1
        runs.append((start, pos - start))
    if len(runs) < 2:
        return text

    positions_by_length: dict[int, list[int]] = {}
    for run_index, (_, run_length) in enumerate(runs):
        positions_by_length.setdefault(run_length, []).append(run_index)
    pointers = {run_length: 0 for run_length in positions_by_length}
    pieces: list[str] = []
    last = 0
    run_index = 0
    while run_index < len(runs):
        start, run_length = runs[run_index]
        candidates = positions_by_length[run_length]
        pointer = pointers[run_length]
        while pointer < len(candidates) and candidates[pointer] <= run_index:
            pointer += 1
        pointers[run_length] = pointer
        if pointer >= len(candidates):
            run_index += 1
            continue
        closing_index = candidates[pointer]
        pieces.append(text[last:start])
        pieces.append(" ")
        closing_start, closing_length = runs[closing_index]
        last = closing_start + closing_length
        run_index = closing_index + 1
    if not pieces:
        return text
    pieces.append(text[last:])
    return "".join(pieces)


def _next_char_positions(line: str, char: str) -> list[int]:
    """`table[i]` is the first index >= i holding `char`, or `len(line)` when absent."""
    length = len(line)
    table = [length] * (length + 1)
    for index in range(length - 1, -1, -1):
        table[index] = index if line[index] == char else table[index + 1]
    return table


def _strip_markdown_links_in_line(line: str) -> str:
    """Blank `[label](url)` / `[label][ref]` spans in one strict O(len(line)) pass."""
    length = len(line)
    if "[" not in line:
        return line
    match_close = [-1] * length
    stack: list[int] = []
    for index, char in enumerate(line):
        if char == "[":
            stack.append(index)
        elif char == "]" and stack:
            match_close[stack.pop()] = index
    next_rparen = _next_char_positions(line, ")")
    next_rbracket = _next_char_positions(line, "]")
    pieces: list[str] = []
    last = 0
    cursor = 0
    while cursor < length:
        if line[cursor] != "[":
            cursor += 1
            continue
        closing = match_close[cursor]
        if closing < 0 or closing + 1 >= length:
            cursor += 1
            continue
        following = line[closing + 1]
        end = -1
        if following == "(":
            paren = next_rparen[closing + 2]
            if paren < length:
                end = paren + 1
        elif following == "[":
            reference = next_rbracket[closing + 2]
            if reference < length:
                end = reference + 1
        if end < 0:
            cursor += 1
            continue
        pieces.append(line[last:cursor])
        pieces.append(" ")
        last = end
        cursor = end
    if not pieces:
        return line
    pieces.append(line[last:])
    return "".join(pieces)


def _strip_markdown_links(text: str) -> str:
    """Blank Markdown link labels/targets line by line in strict O(len(text))."""
    return "\n".join(_strip_markdown_links_in_line(line) for line in text.split("\n"))


def _next_quote_closer_positions(line: str, closer: str) -> list[int]:
    """`table[i]` is the next closing delimiter >= i; contractions stay interior content."""
    length = len(line)
    table = [length] * (length + 1)
    if closer == "'":
        for index in range(length - 1, -1, -1):
            if line[index] != "'":
                table[index] = table[index + 1]
            elif index + 1 >= length or line[index + 1] not in _ASCII_ALNUM:
                table[index] = index
            elif index > 0 and line[index - 1] in _ASCII_ALNUM and line[index + 1] in _ASCII_ALNUM:
                table[index] = table[index + 1]
            else:
                table[index] = length
        return table
    for index in range(length - 1, -1, -1):
        eligible = line[index] == closer
        if eligible and closer == "’":
            eligible = not (index > 0 and index + 1 < length and line[index - 1] in _ASCII_ALNUM and line[index + 1] in _ASCII_ALNUM)
        table[index] = index if eligible else table[index + 1]
    return table


def _strip_quoted_spans_in_line(line: str) -> str:
    """Blank single-line quoted citations in one strict O(len(line)) left-to-right pass."""
    if not any(opener in line for opener in _QUOTE_DELIMITERS):
        return line
    closers = {_QUOTE_DELIMITERS[opener] for opener in _QUOTE_DELIMITERS if opener in line}
    next_closer = {closer: _next_quote_closer_positions(line, closer) for closer in closers}
    length = len(line)
    pieces: list[str] = []
    dead: set[str] = set()
    last = 0
    cursor = 0
    while cursor < length:
        opener = line[cursor]
        closer = _QUOTE_DELIMITERS.get(opener)
        if closer is None or opener in dead:
            cursor += 1
            continue
        if opener == "'" and cursor > 0 and line[cursor - 1] in _ASCII_ALNUM:
            cursor += 1
            continue
        closing = next_closer[closer][cursor + 1]
        if closing >= length:
            dead.update({opener} - {"'"})  # A barrier only stops this opener; a later 'ok' may close.
            cursor += 1
            continue
        pieces.append(line[last:cursor])
        pieces.append(" ")
        last = closing + 1
        cursor = closing + 1
    if not pieces:
        return line
    pieces.append(line[last:])
    return "".join(pieces)


def _strip_quoted_spans(text: str) -> str:
    """Blank `“…”`, `‘…’`, `「…」`, `『…』`, `"…"`, and `'…'` citations in strict O(len(text))."""
    return "\n".join(_strip_quoted_spans_in_line(line) for line in text.split("\n"))


def _strip_code_spans(text: str) -> str:
    """Pair inline delimiters only across continuation lines of the same block."""
    blocks: list[str] = []
    lines: list[str] = []
    quoted = False

    def flush() -> None:
        if lines:
            value = _strip_inline_code_spans("\n".join(lines))
            value = _strip_quoted_spans(_strip_markdown_links(value))
            blocks.append(_suppress_blockquote_examples(value) if quoted else value)
            lines.clear()

    for line, is_quoted, break_before in _strip_fenced_and_indented_lines(text):
        if break_before or is_quoted != quoted or not line:
            flush()
        quoted = is_quoted
        if line:
            lines.append(line)
        else:
            blocks.append("")
    flush()
    return "\n".join(blocks)


def _has_explicit_oh_bros_command(text: str) -> bool:
    """True only for a genuine Oh-Bros command token, never paths, prose mentions, quotes, or code spans."""
    normalized = text.replace("\r\n", "\n").replace("\r", "\n")
    return bool(_EXPLICIT_COMMAND_RE.search(_strip_code_spans(normalized)))


def _turn_hash(raw_input: str) -> str:
    """Hash the turn text ignoring harmless trailing whitespace but preserving leading indentation.

    Leading indentation must stay significant so `"    /bros-review"` (a 4-space code block) never
    aliases `"/bros-review"`, while a trailing space typed after the command is still the same turn.
    """
    return sha256(raw_input.rstrip().encode("utf-8", errors="surrogatepass")).hexdigest()


def _step_idx(payload: dict[str, Any]) -> int | None:
    raw = payload.get("stepIdx")
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    return None


def _invocation_num(payload: dict[str, Any]) -> int | None:
    raw = payload.get("invocationNum")
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    return None


def _record_max_step(state: dict[str, Any], step_idx: int | None, *, bind_equal: bool = False) -> bool:
    """Advance `max_step_idx`, binding it to the owning `turn_seq` when it changes.

    `bind_equal=True` lets a legitimately opened turn claim an equal sequence value that was
    published by a previous turn (e.g. the initial `SessionStart(stepIdx=0)` ->
    `PreInvocation(stepIdx=0)` transition).
    """
    if step_idx is None:
        return False
    max_step = _int_field(state.get("max_step_idx"), -1)
    cur_turn = _int_field(state.get("turn_seq"))
    if step_idx > max_step or (
        bind_equal
        and step_idx == max_step
        and _int_field(state.get("max_step_turn_seq"), -1) != cur_turn
    ):
        state["max_step_idx"] = step_idx
        state["max_step_turn_seq"] = cur_turn
        return True
    return False


def _record_max_invocation(state: dict[str, Any], inv_num: int | None, *, bind_equal: bool = False) -> bool:
    """Advance `max_invocation_num`, binding it to the owning `turn_seq` when it changes."""
    if inv_num is None:
        return False
    max_inv = _int_field(state.get("max_invocation_num"), -1)
    cur_turn = _int_field(state.get("turn_seq"))
    if inv_num > max_inv or (
        bind_equal
        and inv_num == max_inv
        and _int_field(state.get("max_invocation_turn_seq"), -1) != cur_turn
    ):
        state["max_invocation_num"] = inv_num
        state["max_invocation_turn_seq"] = cur_turn
        return True
    return False


def _record_bound_seqs(state: dict[str, Any], inv_num: int | None, step_idx: int | None) -> bool:
    """Advance the prompt-bound sequence high-water marks (monotonic max, never lowered).

    Only prompt-carrying events call this, so a text-less sibling that advances the live
    monotonic counters can never masquerade as a bound turn's own sequence floor.
    """
    advanced = False
    if step_idx is not None and step_idx > _int_field(state.get("bound_max_step"), -1):
        state["bound_max_step"] = step_idx
        advanced = True
    if inv_num is not None and inv_num > _int_field(state.get("bound_max_inv"), -1):
        state["bound_max_inv"] = inv_num
        advanced = True
    return advanced


def _is_stale_seq(
    state: dict[str, Any],
    inv_num: int | None,
    step_idx: int | None,
    *,
    allow_completed_retry: bool = False,
) -> bool:
    """Staleness for sequence numbers bound to the turn that first published them.

    An equal sequence number is a replay of the turn that owns it: it may only re-enter that
    still-open same turn. A different turn bound the counter means the event belongs to a
    previous turn and must never reactivate / switch the current one.
    """
    cur_turn = _int_field(state.get("turn_seq"))
    if state.get("turn_completed") is not True and not _exceeds_turn_floors(state, inv_num, step_idx):
        # Every provided sequence number is at or below a PRIOR turn's floor: the event belongs to
        # that earlier turn, even when a legacy session never bound the live counter to its owner.
        return True
    completed_block = state.get("turn_completed") is True and not allow_completed_retry
    if inv_num is not None:
        max_inv = _int_field(state.get("max_invocation_num"), -1)
        if inv_num < max_inv or (
            inv_num == max_inv
            and (
                completed_block
                or _int_field(state.get("max_invocation_turn_seq"), -1) != cur_turn
            )
        ):
            return True
    if step_idx is not None:
        max_step = _int_field(state.get("max_step_idx"), -1)
        if step_idx < max_step or (
            step_idx == max_step
            and (
                completed_block
                or _int_field(state.get("max_step_turn_seq"), -1) != cur_turn
            )
        ):
            return True
    return False


def _exceeds_completed_floors(
    state: dict[str, Any],
    inv_num: int | None,
    step_idx: int | None,
) -> bool:
    """True when an event's sequences are newer than the finished turn's snapshotted floors."""
    inv_floor = _int_field(state.get("completed_max_inv"), -1)
    step_floor = _int_field(state.get("completed_max_step"), -1)
    if state.get("turn_completed") is True:
        # While the turn is still completed, its own `bound_max_*` belongs to the finished turn
        # too (text-less siblings of the next turn never mutate `bound_max_*`): a same-hash Stop
        # retry may have published a newer prompt-bound sequence before `completed_max_*` caught
        # up, and that retired sequence must never reopen the finished turn.
        # IMPORTANT: only fold while `turn_completed is True`, so open-turn callers such as
        # `completed_to_next_turn_bind` still compare against the finished prior turn's floors,
        # never the newly opened next turn's `bound_max_*`.
        inv_floor = max(inv_floor, _int_field(state.get("bound_max_inv"), -1))
        step_floor = max(step_floor, _int_field(state.get("bound_max_step"), -1))
    if inv_num is not None and inv_num <= inv_floor:
        return False
    if step_idx is not None and step_idx <= step_floor:
        return False
    return True


def _exceeds_bound_floors(
    state: dict[str, Any],
    inv_num: int | None,
    step_idx: int | None,
) -> bool:
    """True when every provided sequence number strictly exceeds the prompt-bound floors."""
    if inv_num is not None and inv_num <= _int_field(state.get("bound_max_inv"), -1):
        return False
    if step_idx is not None and step_idx <= _int_field(state.get("bound_max_step"), -1):
        return False
    return True


def _exceeds_turn_floors(
    state: dict[str, Any],
    inv_num: int | None,
    step_idx: int | None,
) -> bool:
    """True when every provided sequence number strictly exceeds the PRIOR turn's floors."""
    if inv_num is not None and inv_num <= _int_field(state.get("turn_prev_max_inv"), -1):
        return False
    if step_idx is not None and step_idx <= _int_field(state.get("turn_prev_max_step"), -1):
        return False
    return True


def _is_open_turn_advancing_seq(
    state: dict[str, Any],
    inv_num: int | None,
    step_idx: int | None,
) -> bool:
    """True when a stale-by-live-counter text-less event still advances the OPEN turn.

    A text-less sibling may race ahead in one dimension (`read_file(None, 8)`) and make that
    turn's own later sequenced sibling (`read_file(6, 7)`) look stale in the other. Above every
    PRIOR turn's floor and strictly advancing at least ONE live counter, it still belongs to the
    open turn: its advancing counter must be published instead of dropped. A completed turn is
    never recovered here (its `completed_max_*` floors fence it), so a stale out-of-order Stop
    behind a peer's newer step can never prematurely mark the turn completed.
    """
    if state.get("turn_completed") is True:
        return False
    if inv_num is None and step_idx is None:
        return False
    if not _exceeds_turn_floors(state, inv_num, step_idx):
        return False
    return (
        inv_num is not None and inv_num > _int_field(state.get("max_invocation_num"), -1)
    ) or (
        step_idx is not None and step_idx > _int_field(state.get("max_step_idx"), -1)
    )


def _is_open_turn_advancing_bound_seq(
    state: dict[str, Any],
    inv_num: int | None,
    step_idx: int | None,
) -> bool:
    """True when an out-of-order same-hash event still advances the still-open turn.

    The event must be above every PRIOR turn's floor and strictly advance at least ONE live or
    PROMPT-BOUND sequence dimension. A completed turn is never recovered here: a delayed same-hash
    Stop/replay behind a same-turn sibling's newer counter must stay stale (`ignored_stale=True`)
    instead of prematurely consuming the still-open turn.
    """
    if state.get("turn_completed") is True:
        return False
    if inv_num is None and step_idx is None:
        return False
    if not _exceeds_turn_floors(state, inv_num, step_idx):
        return False
    return (
        (inv_num is not None and inv_num > _int_field(state.get("bound_max_inv"), -1))
        or (step_idx is not None and step_idx > _int_field(state.get("bound_max_step"), -1))
        or (inv_num is not None and inv_num > _int_field(state.get("max_invocation_num"), -1))
        or (step_idx is not None and step_idx > _int_field(state.get("max_step_idx"), -1))
    )


def _transfer_post_completion_counters(
    state: dict[str, Any], from_turn_seq: int, to_turn_seq: int
) -> None:
    """Re-tag sibling counters bumped after `from_turn_seq` completed so `to_turn_seq` owns them."""
    if (
        _int_field(state.get("max_step_idx"), -1) > _int_field(state.get("completed_max_step"), -1)
        and _int_field(state.get("max_step_turn_seq"), -1) == from_turn_seq
    ):
        state["max_step_turn_seq"] = to_turn_seq
    if (
        _int_field(state.get("max_invocation_num"), -1) > _int_field(state.get("completed_max_inv"), -1)
        and _int_field(state.get("max_invocation_turn_seq"), -1) == from_turn_seq
    ):
        state["max_invocation_turn_seq"] = to_turn_seq


def _advance_completed_turn_seq(
    state: dict[str, Any],
    inv_num: int | None,
    step_idx: int | None,
) -> bool:
    """Record a completed turn's newer sequence metadata atomically (both-or-neither).

    BOTH sequence numbers are validated before EITHER monotonic counter is mutated, so a mixed
    stale event (newer `stepIdx` but replayed `invocationNum`) can never half-advance state.
    A post-completion out-of-order sibling (`(6, 7)` behind a `step=8` sibling) may still advance
    the dimension it strictly exceeds, but only above this finished turn's snapshotted
    `completed_max_*` floors (never the racing live counters): any `<= completed_max_*` replay or
    non-advancing duplicate stays a no-op.
    """
    if state.get("turn_completed") is True and (inv_num is not None or step_idx is not None):
        if not _exceeds_completed_floors(state, inv_num, step_idx):
            return False
        inv_advances = inv_num is not None and inv_num > _int_field(
            state.get("max_invocation_num"), -1
        )
        step_advances = step_idx is not None and step_idx > _int_field(
            state.get("max_step_idx"), -1
        )
        if not (inv_advances or step_advances):
            return False
        advanced = _record_max_step(state, step_idx)
        return _record_max_invocation(state, inv_num) or advanced
    if _is_stale_seq(state, inv_num, step_idx):
        return False
    advanced = _record_max_step(state, step_idx)
    return _record_max_invocation(state, inv_num) or advanced


def _sync_existing_session_passthrough(payload: dict[str, Any]) -> None:
    """Sync turn/step state on an existing session without creating files or running git."""
    with suppress(OSError, ValueError):
        _sync_passthrough_session(payload, read_only_post_tool=False)


def _sync_read_only_post_tool_session(payload: dict[str, Any]) -> None:
    _sync_passthrough_session(payload, read_only_post_tool=True)


def _sync_passthrough_session(payload: dict[str, Any], *, read_only_post_tool: bool) -> None:
    """Sync turn metadata without treating a tool's target as an edit or workspace."""
    session_path = _session_path(payload, resolve_paths().data_dir)
    if session_path is None:
        return
    raw_input = _extract_user_input(payload)
    step_idx = _step_idx(payload)
    inv_num = _invocation_num(payload)
    has_metadata = step_idx is not None or inv_num is not None or raw_input is not None
    if not has_metadata and not read_only_post_tool:
        return
    can_create = read_only_post_tool and raw_input is not None and _has_explicit_oh_bros_command(raw_input)
    if not session_path.exists() and not can_create:
        return
    if not has_metadata and _workspace_root(payload) is None:
        return

    with _session_lock(session_path):
        existed = session_path.exists()
        if not existed and not can_create:
            return
        state = _read_session(session_path)
        if raw_input is None and state.get("turn_completed") is True:
            if existed and _advance_completed_turn_seq(state, inv_num, step_idx):
                _write_session(session_path, state)
            return
        synced, _, ignored_stale = _sync_explicit_turn_state(
            state,
            payload,
            allow_late_event=True,
            allow_turn_switch=False,
            consume_completed=False,
        )
        if ignored_stale:
            return
        # Stop may arrive without a workspace. Only a current read can supply a missing root.
        if read_only_post_tool and not state.get("workspace_root"):
            workspace_root = _workspace_root(payload)
            if workspace_root:
                state["workspace_root"] = workspace_root
                synced = True
        if synced and (existed or state.get("explicit_oh_bros") is True):
            _write_session(session_path, state)


def _turn_needs_baseline_snapshot(state: dict[str, Any], payload: dict[str, Any]) -> bool:
    """True when a *new* explicit turn follows an earlier turn and needs a fresh dirty baseline."""
    raw_input = _extract_user_input(payload)
    if raw_input is None or not (_scope.get().dual or _has_explicit_oh_bros_command(raw_input)):
        return False
    turn_hash = _turn_hash(raw_input)
    is_new_turn = turn_hash != state.get("explicit_turn_hash") or state.get("turn_completed") is True
    has_prior_turn = (
        state.get("explicit_turn_hash") is not None
        or state.get("turn_completed") is True
        or _int_field(state.get("completed_seq")) > 0
    )
    return bool(is_new_turn and has_prior_turn)


def _mark_turn_completed(state: dict[str, Any]) -> bool:
    """Mark a cleanly finished turn so a consecutive identical prompt starts a fresh turn.

    `completed_seq` is a monotonic completion generation: every completed `allow` bumps it,
    even when the turn was already marked complete, so an overlapping Stop can detect that a
    peer finished the turn after this Stop snapshotted it.
    """
    state["completed_seq"] = _int_field(state.get("completed_seq")) + 1
    state["dispatch_activated"] = False
    if state.get("turn_completed") is True:
        return False
    # Snapshot only on `False -> True`: duplicate Stops/sibling events never overwrite these floors.
    state["completed_max_step"] = _int_field(state.get("max_step_idx"), -1)
    state["completed_max_inv"] = _int_field(state.get("max_invocation_num"), -1)
    # A finished turn's final sequences are also its prompt-bound high-water marks: a later prompt
    # must be strictly newer than everything this turn published, not just its last prompt.
    state["bound_max_step"] = max(
        _int_field(state.get("bound_max_step"), -1), state["completed_max_step"]
    )
    state["bound_max_inv"] = max(
        _int_field(state.get("bound_max_inv"), -1), state["completed_max_inv"]
    )
    state["turn_completed"] = True
    return True


def _is_current_dispatch_prompt(
    state: dict[str, Any],
    inv_num: int | None,
    step_idx: int | None,
    pending_input: str | None,
) -> bool:
    """True when a prompt-carrying event is newer than every PRIOR turn of an unbound dispatch.

    Same-turn siblings may advance the live monotonic counters past the prompt's own sequence
    number, so the dispatch turn records the counters published by the *previous* turns as floors.
    Text-less events and cross-turn replays (`<= dispatch_prev_max_*`) are never the prompt.
    """
    if (
        pending_input is None
        or state.get("dispatch_activated") is not True
        or state.get("turn_completed") is True
        or (inv_num is None and step_idx is None)
    ):
        return False
    if inv_num is not None and inv_num <= _int_field(state.get("dispatch_prev_max_inv"), -1):
        return False
    if step_idx is not None and step_idx <= _int_field(state.get("dispatch_prev_max_step"), -1):
        return False
    return True


def _is_virgin_session(state: dict[str, Any]) -> bool:
    """True before ANY turn has bound or completed.

    The initial text-less `SessionStart` may be followed by out-of-order text-less sibling
    events that advance the live counters before Turn 1's first prompt. Only a genuinely
    virgin session may ignore those counters: once a turn binds (or a Stop completes one), the
    same counters become strict replay floors.
    """
    return (
        _int_field(state.get("turn_seq")) == 0
        and _int_field(state.get("completed_seq")) == 0
        and state.get("turn_completed") is not True
        and state.get("explicit_turn_hash") is None
        and state.get("prev_turn_hash") is None
        and not state.get("recent_turn_hashes")
    )


def _is_stale_invocation(
    state: dict[str, Any],
    inv_num: int | None,
    pending_input: str | None,
    step_idx: int | None = None,
) -> bool:
    if _is_current_dispatch_prompt(state, inv_num, step_idx, pending_input):
        # A prompt-carrying event that is strictly newer than every PRIOR turn binds its own
        # unbound dispatch turn even when a same-turn sibling already advanced the live counters.
        return False
    if pending_input is not None and _is_virgin_session(state):
        # Virgin session (no turn has ever bound or completed): an out-of-order text-less
        # sibling tool event arriving before Turn 1's first PreInvocation must never lock out
        # Turn 1's prompt delivery. Live monotonic counters stay preserved when Turn 1 binds.
        return False
    if (
        state.get("turn_completed") is True
        and pending_input is not None
        and (inv_num is not None or step_idx is not None)
    ):
        # Only the finished turn's FINAL floors fence a completed turn: a text-less sibling of
        # the next turn arriving before PreInvocation must not lock out the next turn's prompt.
        return not _exceeds_completed_floors(state, inv_num, step_idx)
    if state.get("turn_completed") is not True and not _exceeds_turn_floors(state, inv_num, step_idx):
        # Same prior-turn floor rule as `_is_stale_seq`: a mixed replay may never look fresh.
        return True
    if pending_input is None and _is_open_turn_advancing_seq(state, inv_num, step_idx):
        # Still-open current turn's own text-less PreInvocation arriving out of order behind a
        # same-turn sibling: above prior-turn floors and strictly advances a live counter.
        return False
    if (
        pending_input is not None
        and state.get("explicit_turn_hash") is not None
        and _turn_hash(pending_input) == state.get("explicit_turn_hash")
        and _is_open_turn_advancing_bound_seq(state, inv_num, step_idx)
    ):
        # Still-open current turn's own PreInvocation arriving out of order behind a same-turn
        # sibling (e.g. `read_file(None, 8)` before `PreInvocation(B, 6, 7)`): above prior-turn
        # floors and advances live/bound sequence evidence, so record it identically to passthrough.
        return False
    if (
        state.get("turn_completed") is not True
        and pending_input is not None
        and (inv_num is not None or step_idx is not None)
        and state.get("explicit_turn_hash") is not None
        and _turn_hash(pending_input) != state.get("explicit_turn_hash")
        and (
            _has_explicit_oh_bros_command(pending_input)
            or (
                (
                    (inv_num is not None and _int_field(state.get("bound_max_inv"), -1) >= 0)
                    or (step_idx is not None and _int_field(state.get("bound_max_step"), -1) >= 0)
                    or (
                        inv_num is not None
                        and _int_field(state.get("max_invocation_num"), -1) >= 0
                        and inv_num > _int_field(state.get("max_invocation_num"), -1)
                    )
                    or (
                        step_idx is not None
                        and _int_field(state.get("max_step_idx"), -1) >= 0
                        and step_idx > _int_field(state.get("max_step_idx"), -1)
                    )
                )
                and (
                    inv_num >= _int_field(state.get("max_invocation_num"), -1)
                    if inv_num is not None
                    else (
                        step_idx is not None
                        and step_idx >= _int_field(state.get("max_step_idx"), -1)
                    )
                )
            )
        )
        and _exceeds_bound_floors(state, inv_num, step_idx)
    ):
        # A genuinely newer distinct prompt outranks the LIVE counters: they may have been
        # advanced by an out-of-order text-less sibling of the cancelled turn (which the new turn
        # now owns). `_exceeds_bound_floors` already proves every provided sequence is STRICTLY
        # newer than the prompt-bound floors, so a normal prompt carrying a sequence number that
        # strictly advances an already-recorded live counter also qualifies even when Turn 1 never
        # published a bound floor; a prompt merely at/above the live counter still needs a
        # prompt-bound floor in a provided dimension. The bound-floor test is deliberately
        # symmetric and bound by the PROVIDED
        # dimensions: an omitted dimension can never lend its bound floor to the other. A delayed
        # normal turn at/below those floors stays rejected and can never exploit a
        # sibling-advanced live counter. A normal prompt whose provided counter is BELOW the live
        # counter is a replay even when it exceeds the bound floors: only the turn owner may
        # publish that counter, so it cannot open a new turn.
        return False
    if step_idx is not None:
        max_step = _int_field(state.get("max_step_idx"), -1)
        if step_idx < max_step:
            return True
        if step_idx == max_step and (
            state.get("turn_completed") is True
            or (state.get("dispatch_activated") is True and pending_input is None)
            or _int_field(state.get("max_step_turn_seq"), -1) != _int_field(state.get("turn_seq"))
            or (
                pending_input is not None
                and state.get("explicit_turn_hash") is not None
                and _turn_hash(pending_input) != state.get("explicit_turn_hash")
            )
        ):
            return True
    if inv_num is None:
        return False
    max_inv = _int_field(state.get("max_invocation_num"), -1)
    if inv_num < max_inv:
        return True
    if inv_num == max_inv:
        # Equal invocationNum is a duplicate/replay of an already-recorded invocation.
        # It may only re-enter the same still-open bound turn; it must never consume a
        # completed turn, switch away from another bound turn, or steal an unbound dispatch.
        # A same-turn `PreInvocation` carrying its prompt IS that dispatch turn's first prompt
        # delivery (the counters are already bound to this turn), so only a text-less replay
        # may be rejected here.
        if state.get("turn_completed") is True or (
            state.get("dispatch_activated") is True and pending_input is None
        ):
            return True
        if _int_field(state.get("max_invocation_turn_seq"), -1) != _int_field(state.get("turn_seq")):
            # The counter is owned by a previous turn: this is a cross-turn replay, not a
            # still-open same-turn duplicate.
            return True
        current_hash = state.get("explicit_turn_hash")
        if (
            pending_input is not None
            and current_hash is not None
            and _turn_hash(pending_input) != current_hash
        ):
            return True
    return False


def _sync_explicit_turn_state(
    state: dict[str, Any],
    payload: dict[str, Any],
    *,
    allow_late_event: bool = False,
    consume_completed: bool = False,
    allow_turn_switch: bool = True,
    allow_completed_retry: bool = False,
    allow_rebind_archived: bool = False,
    check_seq: bool = True,
) -> tuple[bool, bool, bool]:
    """Bind persisted state to the payload's current user turn.

    Returns `(changed, needs_baseline_snapshot, ignored_stale)`. Turn-local edit counters are reset
    on every new explicit turn (and on explicit <-> non-explicit transitions) so edits from one turn
    can never leak into the next. `needs_baseline_snapshot` is True whenever a new explicit turn
    follows an earlier turn and therefore needs a fresh out-of-lock `preexisting_dirty` snapshot.

    `allow_late_event` is used by PostToolUse/Stop: an event carrying an older step index or a
    superseded turn hash is stale and must never resurrect that turn. `consume_completed` is True
    only for SessionStart/PreInvocation, where an identical prompt after a clean Stop is a genuinely
    new turn; a completed turn's delayed PostToolUse/duplicate Stop must not consume that state.
    `allow_turn_switch=False` (Stop only) forbids an event from replacing an already-tracked turn:
    Stop never starts a brand-new user turn, even after the prior hash fell out of the bounded
    superseded-turn history. `allow_completed_retry=True` (Stop only) lets a same-hash Stop
    re-enter an already-completed turn so Phase 2 can re-check post-review dirty fingerprints;
    PostToolUse keeps the default and still treats such events as stale without touching state.
    `allow_rebind_archived=True` (strictly newer invocations only) lets a genuinely newer event
    rebind a prompt still in the superseded-turn history; otherwise a replay must never steal the
    live text-less dispatch binding. `check_seq=False` (the Phase 3 activation commit only) skips
    ONLY the sequence staleness early returns: a sibling event in this same still-open turn may
    legitimately advance the monotonic counters while the out-of-lock baseline scan runs. Every
    hash/archived/turn-switch/completed check still applies.

    Independently of those flags, ANY prompt-carrying event satisfying `_is_current_dispatch_prompt`
    is that still-open unbound dispatch turn's own prompt delivery: it auto-binds the dispatch even
    across `_sync_existing_session_passthrough`, `_current_turn_is_explicit`, `handle_session_start`,
    `handle_post_tool`, and `handle_stop`, even when a same-turn sibling advanced the live counters
    past its own sequence numbers or its hash was archived in a prior finished turn. Replays with
    old (`<= dispatch_prev_max_*`) or missing sequence numbers remain strictly rejected.
    """
    if _scope.get().running:
        # All events up to handoff belong to the same already activated dispatch.
        return False, False, False
    raw_input = _extract_user_input(payload)
    step_idx = _step_idx(payload)
    inv_num = _invocation_num(payload)
    if raw_input is None:
        # Text-less events still carry sequence ordering. A late PostToolUse/Stop with an older
        # (or cross-turn equal) stepIdx/invocationNum is stale even without user text; a strictly
        # newer sequence number advances the monotonic counters bound to this turn.
        if allow_late_event and check_seq and _is_stale_seq(
            state, inv_num, step_idx, allow_completed_retry=allow_completed_retry
        ):
            if not allow_completed_retry and _is_open_turn_advancing_seq(state, inv_num, step_idx):
                # A text-less sibling may race one dimension ahead and make this turn's own later
                # sequenced sibling look stale in the other. It is still above every PRIOR turn's
                # floor and strictly advances a LIVE counter, so publish that counter (NEVER the
                # prompt-bound floors: no prompt carried it) instead of dropping it.
                changed = _record_max_step(state, step_idx)
                changed = _record_max_invocation(state, inv_num) or changed
                return changed, False, False
            return False, False, True
        changed = _record_max_step(state, step_idx)
        changed = _record_max_invocation(state, inv_num) or changed
        return changed, False, False
    is_dispatch_prompt = _is_current_dispatch_prompt(state, inv_num, step_idx, raw_input)
    is_virgin_prompt = _is_virgin_session(state)
    # A late Stop that binds the first prompt of an unbound dispatch/virgin turn must NOT also
    # complete that still-open turn when the prompt's own sequences trail newer text-less live
    # counters: binding and completion are separate decisions. Computed before any mutation.
    stale_stop_behind_live = bool(
        allow_late_event
        and allow_completed_retry
        and check_seq
        and (is_dispatch_prompt or is_virgin_prompt)
        and (
            (inv_num is not None and inv_num < _int_field(state.get("max_invocation_num"), -1))
            or (step_idx is not None and step_idx < _int_field(state.get("max_step_idx"), -1))
        )
    )
    effective_rebind_archived = allow_rebind_archived or is_dispatch_prompt
    effective_check_seq = check_seq and not is_dispatch_prompt and not is_virgin_prompt
    turn_hash = _turn_hash(raw_input)
    current_hash = state.get("explicit_turn_hash")
    raw_recent = state.get("recent_turn_hashes")
    recent_hashes = [h for h in raw_recent if isinstance(h, str)] if isinstance(raw_recent, list) else []
    legacy_prev = state.get("prev_turn_hash")
    if (
        isinstance(legacy_prev, str)
        and legacy_prev != current_hash
        and legacy_prev not in recent_hashes
    ):
        # Migrate the single-hash era into the bounded superseded-turn history. The currently
        # bound hash must never be resurrected as a superseded turn.
        recent_hashes.append(legacy_prev)
    if allow_late_event:
        if effective_check_seq and _is_stale_seq(
            state,
            inv_num,
            step_idx,
            allow_completed_retry=bool(allow_completed_retry and turn_hash == current_hash),
        ):
            # An older step/invocation, an equal sequence number owned by another turn, or a
            # replay of an already-completed turn must never reopen the current turn.
            if (
                not allow_completed_retry
                and turn_hash == current_hash
                and _is_open_turn_advancing_bound_seq(state, inv_num, step_idx)
            ):
                # The still-open current turn's own prompt event is merely out of order in one
                # dimension (a text-less sibling raced ahead in the other). It is not a replay:
                # its sequences are above every PRIOR turn's floors and strictly advance a LIVE or
                # PROMPT-BOUND counter, so publish them as prompt-bound high-water marks. A stale
                # same-hash Stop retry (`allow_completed_retry`) or a non-advancing replay must
                # never reach here: completing the turn is the Stop handler's decision, not this
                # recovery's.
                changed = _record_max_step(state, step_idx)
                changed = _record_max_invocation(state, inv_num) or changed
                changed = _record_bound_seqs(state, inv_num, step_idx) or changed
                return changed, False, False
            return False, False, True
        if (
            turn_hash != current_hash
            and turn_hash in recent_hashes
            and not (
                effective_rebind_archived
                and current_hash is None
                and state.get("explicit_oh_bros") is True
                and state.get("turn_completed") is not True
                and state.get("dispatch_activated") is True
            )
        ):
            # A delayed event from an archived finished turn must never reopen that turn or
            # hijack a turn that a text-less live dispatch (`oh-bros exec`/managed invoke)
            # just activated, even after that dispatch turn completes (`current_hash is None`).
            # A strictly newer prompt for that still-open unbound dispatch (`allow_rebind_archived`)
            # is exactly that dispatch's own prompt delivery, so it may reclaim the archived hash.
            return False, False, True
        if (
            not consume_completed
            and not allow_completed_retry
            and state.get("turn_completed") is True
            and turn_hash == current_hash
        ):
            # A delayed PostToolUse from a just-completed turn must never consume
            # `turn_completed` or start a fresh turn of its own. Stop (allow_completed_retry)
            # deliberately falls through so Phase 2 can detect post-review shell writes/reverts.
            return False, False, True
    if not allow_turn_switch and (
        (current_hash is not None and turn_hash != current_hash)
        or (state.get("turn_completed") is True and (not allow_completed_retry or current_hash is None))
    ):
        # Stop never legitimately opens a brand-new user turn over the already-tracked current
        # one. Without this, a delayed Stop whose old hash fell out of the bounded 16-entry
        # history could resurrect that turn after an arbitrary number of later turns. A late
        # non-switching event (PostToolUse/SessionStart) can never reopen a completed turn
        # either, even when `current_hash is None` or the hash has aged out of history.
        return False, False, True

    if turn_hash == current_hash and (
        state.get("turn_completed") is not True or allow_completed_retry
    ):
        # The same turn stays bound. A Stop retry may re-enter a completed turn without
        # consuming `turn_completed` or resetting any of its counters.
        step_advanced = _record_max_step(state, step_idx)
        inv_advanced = _record_max_invocation(state, inv_num)
        changed = step_advanced or inv_advanced
        if state.get("turn_completed") is True:
            # A finished turn may only promote a sequence to its prompt-bound floors when this
            # retry itself ADVANCED the live counter. A number already present there may have been
            # published by a text-less sibling of the next turn (e.g. a paused `oh-bros exec` whose
            # dispatch is waiting out of lock): retiring it here would fence that sibling out of its
            # own dispatch. R45's exact scenario (live (4, 4), retry (4, 5)/(5, 4)) does advance.
            changed = _record_bound_seqs(
                state,
                inv_num if inv_advanced else None,
                step_idx if step_advanced else None,
            ) or changed
            # A completed turn's prompt-bound high-water marks are ALSO its finished-turn floors:
            # `_mark_turn_completed` only snapshots on the first `False -> True`, so a same-hash
            # Stop retry that advances `bound_max_*` must raise `completed_max_*` monotonically.
            # Otherwise a delayed replay at the retired sequence (e.g. a step-only PreInvocation)
            # would exceed the stale floor and reopen the finished turn, and the next turn would
            # inherit too-low `turn_prev_max_*` floors. Text-less siblings of the next turn never
            # reach this branch (they never mutate `bound_max_*`).
            bound_step = _int_field(state.get("bound_max_step"), -1)
            if bound_step > _int_field(state.get("completed_max_step"), -1):
                state["completed_max_step"] = bound_step
                changed = True
            bound_inv = _int_field(state.get("bound_max_inv"), -1)
            if bound_inv > _int_field(state.get("completed_max_inv"), -1):
                state["completed_max_inv"] = bound_inv
                changed = True
        else:
            changed = _record_bound_seqs(state, inv_num, step_idx) or changed
        return changed, False, False

    is_explicit = _scope.get().dual or _has_explicit_oh_bros_command(raw_input)
    if (
        current_hash is None
        and state.get("explicit_oh_bros") is True
        and state.get("turn_completed") is not True
        and state.get("dispatch_activated") is True
    ):
        if (
            allow_late_event
            and inv_num is None
            and step_idx is None
            and (
                _int_field(state.get("dispatch_prev_max_step"), -1) >= 0
                or _int_field(state.get("dispatch_prev_max_inv"), -1) >= 0
                or _int_field(state.get("completed_seq")) > 0
                or _int_field(state.get("turn_seq")) > 0
            )
        ):
            # A late non-switching event with NO sequence numbers after an earlier turn can never
            # prove it belongs to this unbound dispatch (even after its hash ages out of the bounded
            # 16-entry history): only a sequenced same-turn event or PreInvocation may bind it.
            return False, False, True
        if turn_hash in recent_hashes and not effective_rebind_archived:
            # A replayed event for an archived finished turn must never steal the live
            # text-less dispatch binding (only a strictly newer invocation may rebind it).
            return False, False, True
        # A live text-less dispatch activated this turn before the host delivered its prompt.
        # Bind that prompt to the dispatch and keep the turn explicit, preserving every tracked
        # edit counter/baseline: the natural-language text is the dispatch turn, not a new turn.
        state["explicit_turn_hash"] = turn_hash
        state["dispatch_activated"] = False
        if turn_hash in recent_hashes:
            recent_hashes = [h for h in recent_hashes if h != turn_hash]
            if state.get("prev_turn_hash") == turn_hash:
                # The rebinding made `turn_hash` current again: a stale `prev_turn_hash` would
                # re-inject it into the superseded history on the next `_read_session`.
                state["prev_turn_hash"] = recent_hashes[-1] if recent_hashes else None
        state["recent_turn_hashes"] = recent_hashes[-16:]
        _record_max_step(state, step_idx)
        _record_max_invocation(state, inv_num)
        _record_bound_seqs(state, inv_num, step_idx)
        return True, False, stale_stop_behind_live
    had_prior_turn = (
        current_hash is not None
        or state.get("turn_completed") is True
        or _int_field(state.get("completed_seq")) > 0
    )
    was_explicit = state.get("explicit_oh_bros") is True
    if turn_hash != current_hash:
        if isinstance(current_hash, str) and (not recent_hashes or recent_hashes[-1] != current_hash):
            recent_hashes.append(current_hash)
        state["prev_turn_hash"] = current_hash
    if turn_hash in recent_hashes:
        # A genuine re-invocation of an older prompt makes it active again, never stale.
        recent_hashes = [h for h in recent_hashes if h != turn_hash]
        if state.get("prev_turn_hash") == turn_hash:
            # A stale `prev_turn_hash` would re-inject the now-current hash into the
            # superseded history on the next `_read_session`.
            state["prev_turn_hash"] = recent_hashes[-1] if recent_hashes else None
    state["recent_turn_hashes"] = recent_hashes[-16:]
    prev_turn_seq = _int_field(state.get("turn_seq"))
    next_turn_seq = prev_turn_seq + 1
    was_completed = state.get("turn_completed") is True
    if not had_prior_turn and prev_turn_seq == 0:
        # The virgin, unbound session published its initial sequence metadata before any turn
        # existed (`turn_seq=0`, e.g. `SessionStart(stepIdx=0)`). The FIRST turn to bind (even a
        # text-less-binding `PreToolUse`) inherits that ownership so its equal sequence numbers
        # are still treated as owned by the live turn instead of a replay from `turn_seq=0`.
        # Never transfer once a prior turn exists: a real later turn must not absorb old counters.
        if _int_field(state.get("max_step_turn_seq"), -1) == 0:
            state["max_step_turn_seq"] = next_turn_seq
        if _int_field(state.get("max_invocation_turn_seq"), -1) == 0:
            state["max_invocation_turn_seq"] = next_turn_seq
    state["turn_seq"] = next_turn_seq
    if was_completed:
        _transfer_post_completion_counters(state, prev_turn_seq, next_turn_seq)
    # Snapshot the PRIOR turn's floor for this newly opened turn: a same-turn sibling may later
    # advance the live counters past this turn's own validated dispatch, and only these floors
    # distinguish that live dispatch from a replay of the previous turn.
    prior_live_step = _int_field(state.get("max_step_idx"), -1)
    prior_live_inv = _int_field(state.get("max_invocation_num"), -1)
    prior_bound_step = _int_field(state.get("bound_max_step"), -1)
    prior_bound_inv = _int_field(state.get("bound_max_inv"), -1)
    # Prior-turn floors are strictly monotonic. A later turn switch may LOWER the naive floor
    # (e.g. the invocation dimension transfers a sibling while the step dimension is omitted, and
    # `prior_bound_step` is older than the floor this same turn already published). Never regress:
    # an event at a previously fenced step must stay rejected after any number of turn switches.
    prev_floor_step = _int_field(state.get("turn_prev_max_step"), -1)
    prev_floor_inv = _int_field(state.get("turn_prev_max_inv"), -1)
    if not had_prior_turn and prev_turn_seq == 0:
        state["turn_prev_max_step"] = -1
        state["turn_prev_max_inv"] = -1
    elif was_completed:
        state["turn_prev_max_step"] = max(
            prev_floor_step, _int_field(state.get("completed_max_step"), -1)
        )
        state["turn_prev_max_inv"] = max(
            prev_floor_inv, _int_field(state.get("completed_max_inv"), -1)
        )
    else:
        # The previous turn was cancelled without a Stop: its live counters are the floor. A new
        # turn that publishes explicit sequence numbers also proves every LOWER number belongs to
        # a previous turn, even when no event ever recorded it (a dispatch delayed in transport).
        # An out-of-order text-less sibling of the cancelled turn may have raced ahead (`bound <
        # seq < live`): that sibling belongs to the NEW turn, so the prompt's own predecessor -
        # not the sibling's number - is the prior floor, and the new turn owns the sibling counter.
        # The prompt may omit one sequence dimension entirely while that sibling advanced BOTH:
        # the transferred dimension proves the omitted one also belongs to this NEW turn.
        step_transferred = step_idx is not None and prior_bound_step < step_idx <= prior_live_step
        inv_transferred = inv_num is not None and prior_bound_inv < inv_num <= prior_live_inv
        if step_transferred and step_idx is not None:
            state["turn_prev_max_step"] = max(prev_floor_step, prior_bound_step, step_idx - 1)
            if _int_field(state.get("max_step_turn_seq"), -1) == prev_turn_seq:
                state["max_step_turn_seq"] = next_turn_seq
        elif inv_transferred and step_idx is None and prior_live_step > prior_bound_step:
            # The prompt omits the step dimension, but the sibling advanced it past the bound
            # floor; the sibling's transferred invocation proves that step belongs to the NEW turn.
            state["turn_prev_max_step"] = max(prev_floor_step, prior_bound_step)
            if _int_field(state.get("max_step_turn_seq"), -1) == prev_turn_seq:
                state["max_step_turn_seq"] = next_turn_seq
        else:
            state["turn_prev_max_step"] = (
                max(prev_floor_step, prior_live_step, step_idx - 1)
                if step_idx is not None
                else max(prev_floor_step, prior_live_step)
            )
        if inv_transferred and inv_num is not None:
            state["turn_prev_max_inv"] = max(prev_floor_inv, prior_bound_inv, inv_num - 1)
            if _int_field(state.get("max_invocation_turn_seq"), -1) == prev_turn_seq:
                state["max_invocation_turn_seq"] = next_turn_seq
        elif step_transferred and inv_num is None and prior_live_inv > prior_bound_inv:
            # Symmetric omitted dimension: the transferred step proves the sibling's invocation
            # also belongs to the NEW turn, so it is not the cancelled turn's prior floor.
            state["turn_prev_max_inv"] = max(prev_floor_inv, prior_bound_inv)
            if _int_field(state.get("max_invocation_turn_seq"), -1) == prev_turn_seq:
                state["max_invocation_turn_seq"] = next_turn_seq
        else:
            state["turn_prev_max_inv"] = (
                max(prev_floor_inv, prior_live_inv, inv_num - 1)
                if inv_num is not None
                else max(prev_floor_inv, prior_live_inv)
            )
    # A genuinely new turn now owns any equal sequence number a previous turn published (e.g.
    # `SessionStart(stepIdx=0)` -> the first `PreInvocation(stepIdx=0)` opens `turn_seq=1`).
    _record_max_step(state, step_idx, bind_equal=True)
    _record_max_invocation(state, inv_num, bind_equal=True)
    _record_bound_seqs(state, inv_num, step_idx)
    state["turn_completed"] = False
    state["explicit_turn_hash"] = turn_hash
    state["explicit_oh_bros"] = is_explicit
    state["turn_started_at"] = _utc_now_iso()
    if is_explicit:
        state["explicit_ever"] = True
    if had_prior_turn and (is_explicit != was_explicit or is_explicit):
        state["core_files"] = []
        state["edit_workspaces"] = []
        state["seen_dirty_fingerprints"] = {}
        state["reminded_delegate"] = False
        state["stop_review_blocks"] = 0
        state["reminded_stop_review"] = False
        state["last_edit_at"] = None
        state.pop("workspace_edits", None)
    return True, bool(had_prior_turn and is_explicit), stale_stop_behind_live


def _normalize_root(path: str) -> str:
    return os.path.normcase(os.path.realpath(os.path.abspath(os.path.expanduser(path))))


def _resolve_workspace_root(payload: dict[str, Any]) -> str:
    """Resolve raw workspace root from `workspaceRoot` > `cwd` > first non-empty `workspacePaths` entry."""
    for key in ("workspaceRoot", "cwd"):
        raw = payload.get(key)
        if isinstance(raw, str) and raw.strip():
            return raw.strip()
    workspace_paths = payload.get("workspacePaths")
    if isinstance(workspace_paths, list):
        for entry in workspace_paths:
            if isinstance(entry, str) and entry.strip():
                return entry.strip()
    return ""


def _workspace_root(payload: dict[str, Any]) -> str | None:
    raw = _resolve_workspace_root(payload)
    return _normalize_root(raw) if raw else None


def _is_trusted_subagent(payload: dict[str, Any]) -> bool:
    """Trusted subagent identity ONLY from host metadata or env (never from prompt text)."""
    if payload.get("isSubagent") is True:
        return True
    parent = payload.get("parentConversationId")
    if isinstance(parent, str) and parent.strip():
        return True
    if os.environ.get("OH_BROS_SUBAGENT") == "1":
        return True
    return False


def _remember_subagent(state: dict[str, Any], payload: dict[str, Any]) -> bool:
    changed = state.get("is_subagent") is not True
    state["is_subagent"] = True
    parent = payload.get("parentConversationId")
    if isinstance(parent, str) and parent.strip() and parent != state.get("parent_conversation_id"):
        state["parent_conversation_id"] = parent
        changed = True
    return changed


def _has_explicit_parent(parent: Any) -> bool:
    return (
        isinstance(parent, str) and bool(parent.strip())
        and _current_turn_is_explicit({"conversationId": parent})
    )


def _has_managed_parent(payload: dict[str, Any]) -> bool:
    if _has_explicit_parent(payload.get("parentConversationId")):
        return True
    with suppress(OSError, ValueError):
        path = _session_path(payload, resolve_paths().data_dir)
        if path is not None and path.exists():
            state = _read_session(path)
            return state.get("is_subagent") is True and _has_explicit_parent(state.get("parent_conversation_id"))
    return False


def _has_oh_bros_task_token(payload: dict[str, Any]) -> bool:
    """Detect an Oh-Bros task marker for roster suppression and direct CLI policy."""
    for key in ("prompt", "userPrompt", "initialPrompt", "message"):
        val = payload.get(key)
        if isinstance(val, str) and _TASK_TOKEN_RE.search(val):
            return True
    return False


def _load_session(path: Path, workspace_root: str | None) -> dict[str, Any]:
    """Initialize the session or remember new workspace information while holding its lock."""
    state = _read_session(path)
    if workspace_root and state.get("workspace_root") != workspace_root:
        state["workspace_root"] = workspace_root
        _write_session(path, state)
    elif not path.exists():
        _write_session(path, state)
    return state


def _activate_explicit_session(
    payload: dict[str, Any], *, expected_task_workspace: str | None = None
) -> None:
    """Best-effort: a real managed Oh-Bros execution (exec/invoke) opts this conversation in."""
    conversation_id = payload.get("conversationId")
    if not isinstance(conversation_id, str) or not conversation_id.strip() or _scope.get().running:
        return
    inv_num = _invocation_num(payload)
    step_idx = _step_idx(payload)
    with suppress(OSError, ValueError):
        paths = resolve_paths()
        session_path = _session_path(payload, paths.data_dir)
        if session_path is None:
            return

        ws_root: str | None = None
        pre_turn_seq = 0
        pre_edit_seq = 0
        initial_edit_seq = 0
        pre_completed_seq = 0
        pre_turn_completed = False
        pre_completed_max_step = -1
        pre_completed_max_inv = -1
        with _session_lock(session_path):
            state = _load_session(session_path, _workspace_root(payload))
            session_ws = state.get("workspace_root")
            if (
                expected_task_workspace is not None
                and isinstance(session_ws, str)
                and session_ws
                and not (_scope.get().dual and expected_task_workspace in _scope.get().roots)
                and _normalize_root(session_ws) != expected_task_workspace
            ):
                # The session is bound to another workspace: never activate a cross-repo task.
                return
            raw_input = _extract_user_input(payload)
            binding_unbound_peer = _is_current_dispatch_prompt(state, inv_num, step_idx, raw_input)
            same_open_turn_dispatch = False
            if state.get("turn_completed") is True:
                # Symmetric with Phase 3: only the finished turn's FINAL floors fence a completed
                # turn, so a same-turn sibling may bump the live counters past this dispatch's.
                if not _exceeds_completed_floors(state, inv_num, step_idx):
                    return
            else:
                # A validated dispatch for this still-open turn stays live even when a same-turn
                # sibling advanced the live counters past it; only prior-turn floors fence it.
                same_open_turn_dispatch = (
                    (inv_num is not None or step_idx is not None)
                    and _exceeds_turn_floors(state, inv_num, step_idx)
                )
                if (
                    not binding_unbound_peer
                    and not same_open_turn_dispatch
                    and _is_stale_seq(state, inv_num, step_idx)
                ):
                    # A dispatch replayed from an older still-open turn must never reopen this one.
                    # The live unbound dispatch's own prompt stays valid even after a same-turn
                    # sibling advanced the live counters past the prompt's own sequence numbers.
                    return
            opening_new_text_turn = (
                state.get("turn_completed") is True
                and raw_input is not None
                and (inv_num is not None or step_idx is not None)
                and _exceeds_completed_floors(state, inv_num, step_idx)
            )
            _, _, ignored_stale = _sync_explicit_turn_state(
                deepcopy(state),
                payload,
                allow_late_event=not opening_new_text_turn,
                allow_turn_switch=opening_new_text_turn,
                consume_completed=opening_new_text_turn,
                allow_rebind_archived=binding_unbound_peer,
                check_seq=not (
                    binding_unbound_peer
                    or same_open_turn_dispatch
                    or (state.get("turn_completed") is True and not opening_new_text_turn)
                ),
            )
            if ignored_stale:
                return
            needs_activation = state.get("explicit_oh_bros") is not True or state.get("turn_completed") is True
            if not needs_activation:
                synced, _, ignored_stale = _sync_explicit_turn_state(
                    state,
                    payload,
                    allow_late_event=True,
                    allow_turn_switch=False,
                    consume_completed=False,
                    allow_rebind_archived=binding_unbound_peer,
                    check_seq=not (binding_unbound_peer or same_open_turn_dispatch),
                )
                if _record_max_invocation(state, inv_num):
                    synced = True
                if not ignored_stale and synced:
                    _write_session(session_path, state)
                return
            pre_turn_seq = _int_field(state.get("turn_seq"))
            pre_edit_seq = _int_field(state.get("edit_seq"))
            initial_edit_seq = pre_edit_seq
            pre_completed_seq = _int_field(state.get("completed_seq"))
            pre_turn_completed = state.get("turn_completed") is True
            pre_completed_max_step = _int_field(state.get("completed_max_step"), -1)
            pre_completed_max_inv = _int_field(state.get("completed_max_inv"), -1)
            pre_had_hash = state.get("explicit_turn_hash") is not None
            raw_ws_root = state.get("workspace_root")
            ws_root = raw_ws_root if isinstance(raw_ws_root, str) and raw_ws_root else None
            # A dispatch that pauses in Phase 2 must still publish its validated sequence numbers,
            # including on a brand-new `turn_seq == 0` session: a later `PreInvocation` inherits
            # them, its `_mark_turn_completed` snapshots them into `completed_max_*`, and the
            # following dispatch turn snapshots those floors, so a duplicate/delayed re-delivery can
            # never hijack a newer turn. Turn 1 may complete while still at `turn_seq == 0` (a
            # text-less live exec binds its prompt without bumping `turn_seq`), so publication must
            # never be gated on prior-turn state.
            advanced = _record_max_step(state, step_idx)
            advanced = _record_max_invocation(state, inv_num) or advanced
            if advanced:
                _write_session(session_path, state)

        snapshot: dict[str, Any] | None = None
        scan_ok = True
        if ws_root and (_scope.get().dual or _root_supports_dirty_scan(Path(ws_root), allow_p4=True)):
            snapshot, scan_ok = _dirty_snapshot(ws_root, dispatch_root=expected_task_workspace)

        for attempt in range(2):
            retry = False
            with _session_lock(session_path):
                state = _read_session(session_path)
                session_ws = state.get("workspace_root")
                if (
                    expected_task_workspace is not None
                    and isinstance(session_ws, str)
                    and session_ws
                    and not (_scope.get().dual and expected_task_workspace in _scope.get().roots)
                    and _normalize_root(session_ws) != expected_task_workspace
                ):
                    # A concurrent workspace binding moved this session: never activate cross-repo.
                    return
                raw_input = _extract_user_input(payload)
                initial_unbound_bind = (
                    not pre_had_hash
                    and pre_turn_seq == 0
                    and _int_field(state.get("turn_seq")) == 1
                    and state.get("turn_completed") is not True
                    and state.get("prev_turn_hash") is None
                    and not state.get("recent_turn_hashes")
                    and not (state.get("explicit_ever") is True and state.get("explicit_oh_bros") is not True)
                    and (raw_input is None or _turn_hash(raw_input) == state.get("explicit_turn_hash"))
                )
                duplicate_completed_stop = (
                    pre_turn_completed
                    and _int_field(state.get("edit_seq")) == initial_edit_seq
                    and _int_field(state.get("completed_max_step"), -1) == pre_completed_max_step
                    and _int_field(state.get("completed_max_inv"), -1) == pre_completed_max_inv
                )
                still_completed_prior_turn = (
                    duplicate_completed_stop
                    and state.get("turn_completed") is True
                    and _int_field(state.get("turn_seq")) == pre_turn_seq
                )
                completed_to_next_turn_bind = (
                    pre_turn_completed
                    and _int_field(state.get("turn_seq")) == pre_turn_seq + 1
                    and (
                        _int_field(state.get("completed_seq")) == pre_completed_seq
                        # A pure duplicate clean Stop on the already-completed Turn A may bump the
                        # completion generation without publishing new floors or edits.
                        or duplicate_completed_stop
                    )
                    and state.get("turn_completed") is not True
                    and _exceeds_completed_floors(state, inv_num, step_idx)
                    and (
                        raw_input is None
                        or _turn_hash(raw_input) == state.get("explicit_turn_hash")
                        or (
                            state.get("dispatch_activated") is True
                            and state.get("explicit_turn_hash") is None
                        )
                    )
                )
                if (
                    _int_field(state.get("turn_seq")) != pre_turn_seq
                    and not initial_unbound_bind
                    and not completed_to_next_turn_bind
                ):
                    # Another turn committed while the out-of-lock dirty scan ran. Only the original
                    # unbound initial turn or the just-opened next turn may ever cross `turn_seq`.
                    return
                if (
                    _int_field(state.get("completed_seq")) != pre_completed_seq
                    and not still_completed_prior_turn
                    and not completed_to_next_turn_bind
                ):
                    # A peer dispatch activated and Stop already completed the turn this paused
                    # dispatch was racing: never archive it or reopen an unbound explicit turn.
                    return
                still_completed = state.get("turn_completed") is True
                if still_completed and not _exceeds_completed_floors(state, inv_num, step_idx):
                    # Only the FINAL floors fence a completed turn: a same-turn sibling may bump
                    # the live counters past the dispatch's numbers while the scan runs.
                    return
                same_edit_seq = _int_field(state.get("edit_seq")) == pre_edit_seq
                if attempt == 0 and not same_edit_seq:
                    pre_edit_seq = _int_field(state.get("edit_seq"))
                    retry = True
                else:
                    if state.get("explicit_oh_bros") is True and state.get("turn_completed") is not True:
                        # A peer already activated this exact turn while our scan ran: never reset its
                        # edits or baseline, but still persist monotonic metadata (e.g., a newer `stepIdx`).
                        binding_unbound_peer = (
                            state.get("dispatch_activated") is True
                            and raw_input is not None
                            and _is_current_dispatch_prompt(state, inv_num, step_idx, raw_input)
                        )
                        # A sibling may legitimately advance the live counters past a valid
                        # same-turn dispatch, so only prior-turn floors may fence it.
                        same_open_turn_peer = (
                            (inv_num is not None or step_idx is not None)
                            and _exceeds_turn_floors(state, inv_num, step_idx)
                        )
                        synced, _, ignored_stale = _sync_explicit_turn_state(
                            state,
                            payload,
                            allow_late_event=True,
                            allow_turn_switch=False,
                            consume_completed=False,
                            allow_rebind_archived=binding_unbound_peer,
                            check_seq=not (binding_unbound_peer or same_open_turn_peer),
                        )
                        if _record_max_invocation(state, inv_num):
                            synced = True
                        if not ignored_stale and synced:
                            _write_session(session_path, state)
                        return
                    # Phase 1 already validated this payload's completed floors; a completed floor
                    # cannot change while `turn_completed` stays True (completed_seq CAS gates it).
                    opening_new_text_turn_p3 = opening_new_text_turn and still_completed
                    prev_max_step = _int_field(state.get("max_step_idx"), -1)
                    prev_max_inv = _int_field(state.get("max_invocation_num"), -1)
                    if opening_new_text_turn_p3:
                        # A validated, strictly newer text-bearing live dispatch opens the next turn.
                        _sync_explicit_turn_state(
                            state,
                            payload,
                            allow_late_event=False,
                            allow_turn_switch=True,
                            consume_completed=True,
                        )
                    else:
                        # Phase 1 + Phase 3 validated staleness/floors/CAS: same-turn sibling
                        # counter advances must not drop a legitimate activation.
                        _, _, ignored_stale = _sync_explicit_turn_state(
                            state,
                            payload,
                            allow_late_event=True,
                            allow_turn_switch=False,
                            consume_completed=False,
                            check_seq=False,
                        )
                        if ignored_stale:
                            return
                    opening_new_dispatch_turn = state.get("turn_completed") is True and raw_input is None
                    if opening_new_dispatch_turn:
                        current_hash = state.get("explicit_turn_hash")
                        if isinstance(current_hash, str):
                            raw_recent = state.get("recent_turn_hashes")
                            recent_hashes = [h for h in raw_recent if isinstance(h, str)] if isinstance(raw_recent, list) else []
                            if current_hash not in recent_hashes:
                                recent_hashes.append(current_hash)
                            state["recent_turn_hashes"] = recent_hashes[-16:]
                            state["prev_turn_hash"] = current_hash
                        state["explicit_turn_hash"] = None
                        state["turn_seq"] = _int_field(state.get("turn_seq")) + 1
                        state["turn_prev_max_step"] = _int_field(state.get("completed_max_step"), -1)
                        state["turn_prev_max_inv"] = _int_field(state.get("completed_max_inv"), -1)
                    if opening_new_dispatch_turn or opening_new_text_turn_p3 or completed_to_next_turn_bind:
                        # A sibling-bumped live counter published during the scan belongs to the NEW
                        # turn, never to the completed turn it was sampled from.
                        _transfer_post_completion_counters(
                            state, pre_turn_seq, _int_field(state.get("turn_seq"))
                        )
                    # Tag both counters with the FINAL turn sequence of this activation.
                    _record_max_step(state, step_idx, bind_equal=True)
                    _record_max_invocation(state, inv_num, bind_equal=True)
                    state["explicit_oh_bros"] = True
                    state["explicit_ever"] = True
                    state["turn_completed"] = False
                    state["turn_started_at"] = _utc_now_iso()
                    dispatch_unbound = state.get("explicit_turn_hash") is None
                    state["dispatch_activated"] = dispatch_unbound
                    if dispatch_unbound:
                        # Remember the counters published by PRIOR turns: a prompt-carrying
                        # PreInvocation must be strictly newer than these to bind this dispatch,
                        # even if same-turn siblings advance the live counters past its own seq.
                        if opening_new_dispatch_turn:
                            # Live counters may include a COMPLETED-turn sibling advance: only its
                            # snapshotted final floors are a trustworthy prior-turn boundary.
                            state["dispatch_prev_max_step"] = _int_field(state.get("completed_max_step"), -1)
                            state["dispatch_prev_max_inv"] = _int_field(state.get("completed_max_inv"), -1)
                        else:
                            has_prior = (
                                _int_field(state.get("completed_seq")) > 0
                                or _int_field(state.get("turn_seq")) > 0
                            )
                            state["dispatch_prev_max_step"] = prev_max_step if has_prior else -1
                            state["dispatch_prev_max_inv"] = prev_max_inv if has_prior else -1
                    state["core_files"] = []
                    state["edit_workspaces"] = []
                    state["seen_dirty_fingerprints"] = {}
                    state["reminded_delegate"] = False
                    state["stop_review_blocks"] = 0
                    state["reminded_stop_review"] = False
                    state["last_edit_at"] = None
                    state.pop("workspace_edits", None)
                    if snapshot is not None and _int_field(state.get("edit_seq")) == pre_edit_seq:
                        state["preexisting_dirty"] = snapshot
                        state["dirty_snapshotted"] = scan_ok
                    _write_session(session_path, state)
            if not retry:
                break
            if ws_root and (_scope.get().dual or _root_supports_dirty_scan(Path(ws_root), allow_p4=True)):
                snapshot, scan_ok = _dirty_snapshot(ws_root, dispatch_root=expected_task_workspace)


def _current_turn_is_explicit(payload: dict[str, Any]) -> bool:
    """Best-effort current-turn opt-in check (never runs discovery, git, or Ledger work)."""
    raw_input = _extract_user_input(payload)
    conversation_id = payload.get("conversationId")
    if not isinstance(conversation_id, str) or not conversation_id.strip():
        return raw_input is not None and _has_explicit_oh_bros_command(raw_input)
    with suppress(OSError, ValueError):
        paths = resolve_paths()
        session_path = _session_path(payload, paths.data_dir)
        if session_path is None:
            return raw_input is not None and _has_explicit_oh_bros_command(raw_input)
        if raw_input is None:
            # No new turn to publish: only a previously persisted, still-open opt-in can apply.
            # A finished explicit turn (Stop -> allow) must never keep denying tool calls in the
            # follow-up PreToolUse that carries no user text. Sequence numbers are monotonic
            # metadata: enforce and persist them (never create a session file that does not exist),
            # but a sequence number owned by a previous turn must never keep this turn explicit.
            step_idx = _step_idx(payload)
            inv_num = _invocation_num(payload)
            if not session_path.exists():
                return False
            if step_idx is None and inv_num is None:
                persisted = _read_session(session_path)
                if persisted.get("turn_completed") is True:
                    return False
                return persisted.get("explicit_oh_bros") is True
            try:
                with _session_lock(session_path):
                    state = _read_session(session_path)
                    if state.get("turn_completed") is True:
                        # A text-less sibling of a finished turn never re-opens it, but a
                        # post-completion out-of-order sibling above the completed floors may still
                        # publish the live counter it advances. Matching every other text-less
                        # handler, the completed turn itself stays non-explicit.
                        if _advance_completed_turn_seq(state, inv_num, step_idx):
                            with suppress(OSError, ValueError):
                                _write_session(session_path, state)
                        return False
                    if _is_stale_seq(state, inv_num, step_idx) and not _is_open_turn_advancing_seq(
                        state, inv_num, step_idx
                    ):
                        # Out-of-order/stale sequence metadata must never mutate or advance this
                        # session (nor write it), but a still-open explicit turn keeps denying: only a
                        # normal/completed turn may fall back to `ask`.
                        return state.get("explicit_oh_bros") is True
                    advanced = _record_max_step(state, step_idx)
                    advanced = _record_max_invocation(state, inv_num) or advanced
                    if advanced:
                        # Advisory bookkeeping: persistence failure must not discard the decision.
                        with suppress(OSError, ValueError):
                            _write_session(session_path, state)
                    return state.get("explicit_oh_bros") is True
            except (OSError, ValueError):
                # A transient lock-file error must not hide an already-persisted open explicit
                # turn: read it back without the lock so `deny` never degrades to `ask`.
                persisted = _read_session(session_path)
                return (
                    persisted.get("explicit_oh_bros") is True
                    and persisted.get("turn_completed") is not True
                )
        if not session_path.exists():
            # A PreToolUse arriving before SessionStart/PreInvocation must not create an
            # un-snapshotted session file (a late SessionStart would then skip `preexisting_dirty`).
            return _has_explicit_oh_bros_command(raw_input)
        try:
            with _session_lock(session_path):
                state = _load_session(session_path, _workspace_root(payload))
                synced, _, ignored_stale = _sync_explicit_turn_state(
                    state,
                    payload,
                    allow_late_event=True,
                    allow_turn_switch=False,
                    consume_completed=False,
                )
                if ignored_stale:
                    # A delayed PreToolUse carrying an older turn's explicit text must never mutate
                    # the current turn (and must not persist any mutation), but it must not flip a
                    # still-open explicit turn to `ask` either.
                    return (
                        state.get("explicit_oh_bros") is True
                        and state.get("turn_completed") is not True
                    )
                if synced:
                    # Turn persistence is best-effort: never discard the evaluated decision.
                    with suppress(OSError, ValueError):
                        _write_session(session_path, state)
                return (
                    state.get("explicit_oh_bros") is True
                    and state.get("turn_completed") is not True
                )
        except (OSError, ValueError):
            # Lock failed: evaluate the persisted turn in memory so `deny` never becomes `ask`.
            if not session_path.exists():
                return raw_input is not None and _has_explicit_oh_bros_command(raw_input)
            persisted = _read_session(session_path)
            _sync_explicit_turn_state(
                persisted,
                payload,
                allow_late_event=True,
                allow_turn_switch=False,
                consume_completed=False,
            )
            return (
                persisted.get("explicit_oh_bros") is True
                and persisted.get("turn_completed") is not True
            )
    return raw_input is not None and _has_explicit_oh_bros_command(raw_input)


def _declared_workspace_roots(payload: dict[str, Any]) -> list[str]:
    roots: list[str] = []
    raw_root = payload.get("workspaceRoot")
    if isinstance(raw_root, str) and raw_root.strip():
        roots.append(raw_root.strip())
    workspace_paths = payload.get("workspacePaths")
    if isinstance(workspace_paths, list):
        for entry in workspace_paths:
            if isinstance(entry, str) and entry.strip():
                roots.append(entry.strip())
    return roots


def _best_matching_root(abs_lex: Path, abs_real: Path, candidates: list[str]) -> tuple[str, Path] | None:
    best: tuple[int, int, str, Path] | None = None
    for raw_root in candidates:
        cand_lex = Path(os.path.normcase(os.path.abspath(os.path.expanduser(raw_root))))
        cand_real_str = _normalize_root(raw_root)
        cand_real = Path(cand_real_str)
        rel: Path | None = None
        if abs_lex.is_relative_to(cand_lex):
            rel = abs_lex.relative_to(cand_lex)
        elif abs_real.is_relative_to(cand_real):
            rel = abs_real.relative_to(cand_real)
        if rel is not None:
            rank = (len(cand_real.parts), len(cand_real_str))
            if best is None or rank > (best[0], best[1]):
                best = (rank[0], rank[1], cand_real_str, rel)
    return (best[2], best[3]) if best is not None else None


def _is_core_source_file(path: Path) -> bool:
    return path.suffix.lower() in _SOURCE_SUFFIXES or path.name.casefold() in _CORE_CONFIG_NAMES


def _is_read_tool(payload: dict[str, Any]) -> bool:
    tool_call = payload.get("toolCall")
    if not isinstance(tool_call, dict):
        return False
    tool_name = tool_call.get("name")
    return isinstance(tool_name, str) and tool_name in _READ_TOOL_NAMES


def _edit_context(payload: dict[str, Any]) -> tuple[str | None, str | None]:
    raw_workspace = _resolve_workspace_root(payload)
    workspace_root = _normalize_root(raw_workspace) if raw_workspace else None
    if _is_read_tool(payload):
        return workspace_root, None
    tool_call = payload.get("toolCall")
    args = tool_call.get("args") if isinstance(tool_call, dict) else None
    if not isinstance(args, dict):
        return workspace_root, None
    target = (
        args.get("Path")
        or args.get("path")
        or args.get("TargetFile")
        or args.get("FilePath")
        or args.get("AbsolutePath")
        or args.get("file_path")
        or args.get("target_file")
    )
    if not isinstance(target, str) or not target.strip():
        return workspace_root, None
    source = Path(os.path.expanduser(target).replace("\\", "/"))
    if not _is_core_source_file(source):
        return workspace_root, None
    base = Path(os.path.abspath(os.path.expanduser(raw_workspace))) if raw_workspace else Path.cwd()
    if _scope.get().card:
        base = _execution_dir(payload, args)
        if not any(_inside(ws, base, target) for ws in _scope.get().roots):
            return workspace_root, None
    absolute = Path(os.path.abspath(base / source))
    abs_lex = Path(os.path.normcase(str(absolute)))
    abs_real = Path(_normalize_root(str(absolute)))
    matched = _best_matching_root(abs_lex, abs_real, _declared_workspace_roots(payload))
    if matched is None:
        raw_cwd = payload.get("cwd")
        if isinstance(raw_cwd, str) and raw_cwd.strip():
            matched = _best_matching_root(abs_lex, abs_real, [raw_cwd.strip()])
    if matched is not None:
        workspace_root, source = matched
    elif not raw_workspace and abs_lex.is_relative_to(Path(os.path.normcase(str(base)))):
        source = abs_lex.relative_to(Path(os.path.normcase(str(base))))
    else:
        source = absolute
        temp_dirs = (os.environ.get(key) for key in ("TMPDIR", "TEMP", "TMP"))
        if any(
            temp_dir and abs_lex.is_relative_to(Path(os.path.normcase(os.path.abspath(temp_dir))))
            for temp_dir in temp_dirs
        ):
            return None, None
    if any(part.lower() in _IGNORED_DIRS for part in source.parts[:-1]):
        return workspace_root, None
    return workspace_root, os.path.normcase(str(absolute))


def _external_task_ids(
    db_path: Path, condition: str, parameters: tuple[str, ...], workspace_root: str | None,
    *, first_only: bool = False,
) -> list[str]:
    if not db_path.exists():
        return []
    with closing(_connect_readonly(db_path)) as conn:
        columns = {column[1] for column in conn.execute("PRAGMA table_info(tasks)")}
        if not columns:
            return []
        # Older ledgers record the executor only through the native agent ID prefix.
        external = "tasks.agent_id NOT LIKE 'native:%'"
        if "executor" in columns:
            external += " AND tasks.executor IS NOT 'native'"
        query = "SELECT tasks.task_id FROM tasks"
        if workspace_root is not None or _scope.get().roots or _scope.get().owner:
            query += " JOIN runs ON runs.run_id = tasks.run_id"
            where, values = _run_filter(conn, workspace_root, purpose="lookup" if first_only else "remind")
            condition += f" AND {where}"
            parameters = (*parameters, *values)
        query += f" WHERE {external} AND ({condition})"
        query += " LIMIT 1" if first_only else " ORDER BY tasks.created_at, tasks.task_id"
        return [task_id for (task_id,) in conn.execute(query, parameters)]


def _has_external_task(
    db_path: Path, condition: str, parameters: tuple[str, ...] = (), workspace_root: str | None = None,
) -> bool:
    return bool(_external_task_ids(db_path, condition, parameters, workspace_root, first_only=True))


def _format_roster_message(ready: list[str], alerts: list[str]) -> str:
    msg = f"[Oh-Bros Roster] Ready: {', '.join(ready) or 'none'}."
    if alerts:
        msg += f" Alerts: {', '.join(alerts)}."
    msg += (
        " Explicit Oh-Bros command active: use `oh_bros_discover` / `oh_bros_prepare` + "
        "background `oh-bros exec <task_id>` to collaborate."
    )
    return msg


def _read_cached_roster(db_path: Path) -> str | None:
    """Strictly read-only query of `agents_cache` for PreInvocation (never constructs Ledger or probes)."""
    if not db_path.is_file():
        return None
    with closing(_connect_readonly(db_path)) as conn:
        tables = {str(row[0]) for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "agents_cache" not in tables:
            return None
        rows = conn.execute("SELECT agent_id, record_json FROM agents_cache ORDER BY agent_id").fetchall()

    ready: list[str] = []
    alerts: list[str] = []
    for agent_id, raw_json in rows:
        try:
            rec = json.loads(raw_json)
        except (TypeError, ValueError):
            continue
        if not isinstance(rec, dict):
            continue
        health = str(rec.get("health") or "").strip().casefold()
        if health == "absent":
            continue
        aid = str(rec.get("agent_id") or agent_id or "").strip()
        if not aid:
            continue
        family = str(rec.get("family") or "unknown").strip() or "unknown"
        breaker = rec.get("breaker")
        if isinstance(breaker, dict) and str(breaker.get("state") or "closed") != "closed":
            bstate = str(breaker.get("state") or "open")
            fkind = str(breaker.get("failure_kind") or "unknown")
            alerts.append(f"{aid}({bstate}:{fkind})")
        else:
            ready.append(f"{aid}[{family}]")
    if not ready and not alerts:
        return None
    return _format_roster_message(ready, alerts)


def _is_worker_hook(payload: dict[str, Any]) -> bool:
    if is_worker_depth():
        return True
    with suppress(OSError, RuntimeError, ValueError):
        if path_inside_worker_worktree(Path.cwd()):
            return True
    primary = [path for key in ("cwd", "workspaceRoot", "workspacePath")
               if isinstance(path := payload.get(key), (str, Path)) and str(path).strip()]
    if primary:
        return all(path_inside_worker_worktree(path) for path in primary)
    paths = payload.get("workspacePaths")
    return isinstance(paths, list) and bool(paths) and all(
        isinstance(path, (str, Path)) and str(path).strip() and path_inside_worker_worktree(path) for path in paths
    )


def _pre_tool_call(payload: dict[str, Any]) -> tuple[str, dict[str, Any], str | None]:
    tool_call = payload.get("toolCall")
    if not isinstance(tool_call, dict):
        return "", {}, None
    name = str(tool_call.get("name") or "").strip()
    args = tool_call["args"] if isinstance(tool_call.get("args"), dict) else {}
    # Unicode lookalikes (e.g. ſhell) must never match shell tool names via casefold.
    if name.isascii() and name.lower() in _SHELL_EXEC_TOOL_NAMES:
        return name, args, str(args.get("CommandLine") or args.get("command") or args.get("cmd") or "")
    return name, args, None


def _worker_hook_response(event: str, payload: dict[str, Any]) -> dict[str, str]:
    if event == "pre-tool":
        _, _, cmd = _pre_tool_call(payload)
        if cmd is not None and _command_invokes_direct_cli(cmd):
            return {
                "decision": "deny",
                "reason": "Direct invocation of external coding agent CLIs is blocked inside Oh-Bros workers.",
            }
    # "allow" defers to the remaining hooks and normal CLI permission checks.
    return {"decision": "allow"} if event in ("pre-tool", "stop") else {}



_PREPARE = ("oh_bros_prepare", "oh_bros_prepare_dag")
_ENVELOPE = re.compile(
    r"\[oh-bros-dispatch item_id=(\S+) dispatch_token=(\S+) dispatch_gen=([0-9]{1,18})\]"
)
_HOOK_ERRORS = (OSError, sqlite3.Error, RuntimeError, ValueError, KeyError, TypeError, subprocess.SubprocessError)


@dataclass
class _HookScope:
    owner: str = ""
    card: dict[str, Any] | None = None
    roots: tuple[str, ...] = ()
    released: bool = False
    stop_turn: str = ""
    baseline: ReviewedBaseline | None = None
    isolation_counts: dict[str, int] | None = None

    @property
    def running(self) -> bool:
        return bool(self.card and self.card["state"] == "running")

    @property
    def dual(self) -> bool:
        return len(self.roots) == 2


# One synchronous hook invocation, including nested helpers. Reset even on exceptions/reentrant hooks.
_scope: ContextVar[_HookScope] = ContextVar("hook_scope", default=_HookScope())


def _host_id(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    return value.strip() if isinstance(value, str) else ""


def _ancestor_path(data: Path, cid: str) -> Path:
    return data / "runtime" / "hook_ancestors" / (sha256(cid.encode()).hexdigest()[:32] + ".json")


def _host_root(data: Path, payload: dict[str, Any], index: list[dict[str, Any]]) -> str:
    cid = _host_id(payload, "conversationId")
    declared = _host_id(payload, "rootConversationId")
    parent = _host_id(payload, "parentConversationId")
    active = {r["conversation_id"]: r for r in index if r["conversation_id"]}
    seen: set[str] = set()
    current = cid or parent or declared
    while current:
        if current in seen or len(seen) >= 64:
            raise ValueError("ambiguous host ancestry")
        seen.add(current)
        path = _ancestor_path(data, current)
        cached = json.loads(path.read_bytes()) if path.is_file() else {}
        if not isinstance(cached, dict) or (cached and not isinstance(cached.get("root"), str)):
            raise ValueError("invalid host ancestry")
        prior = cached.get("root")
        if prior and prior in active:
            row = active[prior]
            if cached.get("item") and (
                cached["item"], cached["gen"], cached["project"]
            ) != (row["item_id"], row["dispatch_gen"], row["norm_project_root"]):
                raise ValueError("stale queue ancestry")
        if current in active:
            if (declared and declared != current) or (current == cid and parent):
                raise ValueError("conflicting host roots")
            return current
        if prior and prior in active and parent and current == cid and parent != prior:
            parent_link = _read_json_dict(_ancestor_path(data, parent))
            if parent_link.get("root") != prior:
                raise ValueError("conflicting parent")
        if prior and prior in active and declared and prior != declared:
            raise ValueError("conflicting cached root")
        next_id = (parent if current == cid else "") or prior
        if not next_id:
            break
        current = next_id
    if declared and declared in seen and declared != current:
        raise ValueError("cyclic host root")
    root = declared or current
    if root == cid and _is_trusted_subagent(payload):
        return ""
    return root


def _remember_root(data: Path, cid: str, scope: _HookScope) -> None:
    if not cid or not scope.owner or cid == scope.owner:
        return
    link: dict[str, Any] = {"root": scope.owner}
    if scope.card:
        link.update(item=scope.card["item_id"], gen=scope.card["dispatch_gen"], project=scope.card["norm_project_root"])
    path = _ancestor_path(data, cid)
    with _session_lock(path):
        if _read_json_dict(path) != link:
            _write_session(path, link)


def _activate_queue_session(data: Path, cid: str, card: dict[str, Any]) -> None:
    path = _session_path({"conversationId": cid}, data)
    if not path:
        raise ValueError("missing host identity")
    generation = [card["item_id"], card["dispatch_gen"]]
    with _session_lock(path):
        state = _read_session(path)
        if state.get("queue_generation") == generation:
            return
        state = _default_session()
        state.update(queue_generation=generation, workspace_root=card["isolation_path"],
                     explicit_oh_bros=True, explicit_ever=True, dirty_snapshotted=True,
                     is_subagent=cid != card["conversation_id"])
        _write_session(path, state)


def _dispatch_header(payload: dict[str, Any]) -> re.Match[str] | None:
    # Never search tool arguments, quoted lines or history for a dispatch credential.
    keys: tuple[str, ...] = ("rootInitialPrompt", "initialPrompt", "lastUserInput")
    if not _is_trusted_subagent(payload) or _host_id(payload, "rootConversationId") or _host_id(payload, "parentConversationId"):
        keys += ("userPrompt", "prompt")
    for key in keys:
        value = payload.get(key)
        if isinstance(value, list) and value and isinstance(value[0], dict):
            value = value[0].get("text")
        if isinstance(value, str) and value:
            match = _ENVELOPE.fullmatch(value.partition("\n")[0].removesuffix("\r"))
            if match:
                return match
    return None


def _running_scope(data: Path, payload: dict[str, Any]) -> _HookScope:
    from oh_bros.queue import ag_bridge

    try:
        index = ag_bridge.read_running_flag(data)
    except ag_bridge.BridgeError:
        ag_bridge.rebuild_running_flag(_queue_hook_ledger(resolve_paths().db_path, read_only=False))
        raise
    owner = _host_root(data, payload, index)
    cid = _host_id(payload, "conversationId")
    header = _dispatch_header(payload)
    matches = [r for r in index if (owner and owner == r["conversation_id"]) or (
        header and (r["item_id"] == header[1] or r["dispatch_token"] == header[2])
    )]
    if not matches:
        if index and not owner and _is_trusted_subagent(payload):
            raise ValueError("unresolved dispatch")
        return _HookScope(owner)
    if len(matches) != 1 or not owner or not cid:
        raise ValueError("ambiguous dispatch")
    row = matches[0]
    ledger = _queue_hook_ledger(resolve_paths().db_path, read_only=False)
    if header and (header[1], header[2], int(header[3])) != (
        row["item_id"], row["dispatch_token"], row["dispatch_gen"]
    ):
        raise ValueError("dispatch credential mismatch")
    if not row["conversation_id"]:
        from oh_bros.queue.dispatcher import bind_running_conversation

        workspace = _workspace_root(payload)
        if not header or (workspace and workspace not in (row["norm_project_root"], row["isolation_path"])):
            raise ValueError("unverified dispatch project")
        if not bind_running_conversation(
            ledger, row["item_id"], row["dispatch_gen"], row["dispatch_token"], row["norm_project_root"], owner
        ):
            raise ValueError("dispatch already claimed")
    with ag_bridge.runtime_lock(data, "queue_publish"):
        card = ledger.get_queue_item(row["item_id"])
    if not card or card["state"] != "running":
        return _HookScope(owner)
    if card["conversation_id"] != owner or any(
        card[k] != row[k] for k in ("dispatch_gen", "dispatch_token", "isolation_path", "norm_project_root")
    ):
        raise ValueError("dispatch changed")
    isolation = card["isolation_path"]
    main = Path(card["norm_project_root"])
    if (not Path(isolation).is_dir() or _normalize_root(isolation) != isolation
            or Path(isolation).is_relative_to(main) or main.is_relative_to(Path(isolation))):
        raise ValueError("invalid isolation")
    scope = _HookScope(owner, card, (isolation,))
    _remember_root(data, cid, scope)
    if _host_id(payload, "rootConversationId") == owner:
        # The first event can be a grandchild. Its host-supplied parent may
        # subsequently emit a tool event without repeating the root ID.
        _remember_root(data, _host_id(payload, "parentConversationId"), scope)
    for session_id in {owner, cid}:
        _activate_queue_session(data, session_id, card)
    return scope


def _foreground_scope(paths: OhBrosPaths, owner: str, payload: dict[str, Any]) -> _HookScope:
    workspace = _workspace_root(payload)
    if not workspace and owner and _pre_tool_call(payload)[0] in (*_PREPARE, "oh_bros_decide", "oh_bros_native_ack"):
        path = _session_path({"conversationId": owner}, paths.data_dir)
        if path and path.is_file():
            cached = _read_json_dict(path).get("workspace_root")
            if isinstance(cached, str) and cached:
                workspace = _normalize_root(cached)
    if owner and paths.db_path.is_file():
        with suppress(sqlite3.Error), _queue_hook_ledger(paths.db_path, read_only=True)._tx() as conn:
            row = conn.execute(
                "SELECT * FROM queue_items WHERE conversation_id=? AND state='handed_off'", (owner,)
            ).fetchone()
            if row:
                main = row["norm_project_root"]
                if row["scope_released"]:
                    return _HookScope(owner, roots=(main,), released=True)
                return _HookScope(owner, dict(row), (main, row["isolation_path"]))
    return _HookScope(owner, roots=(workspace,) if workspace else ())


def _resume_foreground(paths: OhBrosPaths, payload: dict[str, Any], scope: _HookScope) -> None:
    # Watcher handoff and interruption may have bypassed the normal Stop completion.
    # Retire first-turn activation exactly once before the next activation can snapshot.
    path = _session_path(payload, paths.data_dir)
    if not path or not path.exists():
        return
    with _session_lock(path):
        state = _read_session(path)
        if state.pop("queue_generation", None) is None:
            return
        state.update(workspace_root=scope.roots[0], explicit_oh_bros=False, dirty_snapshotted=False,
                     turn_completed=False, preexisting_dirty={}, core_files=[], edit_workspaces=[],
                     seen_dirty_fingerprints={}, workspace_edits={}, last_edit_at=None)
        _write_session(path, state)


def _refresh_window(paths: OhBrosPaths, payload: dict[str, Any], scope: _HookScope) -> None:
    if not all(os.environ.get("ANTIGRAVITY_" + k) for k in ("PROJECT_ID", "LS_ADDRESS", "CSRF_TOKEN")):
        return
    from oh_bros.queue import ag_bridge, dispatcher
    from oh_bros.storage.sqlite_ledger import Ledger

    root = scope.card["norm_project_root"] if scope.card else _workspace_root(payload)
    if root:
        if not paths.db_path.is_file():
            Ledger(paths.db_path)
        ledger = _queue_hook_ledger(paths.db_path, read_only=False)
        ag_bridge.refresh_bridge(ledger, root)
        dispatcher.quick_check_and_wake(ledger)


_Hook = Callable[[dict[str, Any]], dict[str, Any]]


def _has_host_identity(payload: dict[str, Any]) -> bool:
    return bool(
        _host_id(payload, "conversationId") or _host_id(payload, "parentConversationId")
        or _host_id(payload, "rootConversationId") or _dispatch_header(payload)
    )


def _write_data_dir() -> Path:
    # On Windows resolving config, cache and every ancestor costs more than the
    # entire ordinary-write budget. An absolute data override needs only one stat.
    for key in ("OH_BROS_DATA_DIR", "PLUGIN_DATA"):
        raw = os.environ.get(key, "").strip()
        if raw:
            path = Path(raw)
            if path.is_absolute() and ".." not in path.parts:
                return path
            return path.expanduser().resolve()
    return resolve_paths().data_dir


def _host_hook(event: str) -> Callable[[_Hook], _Hook]:
    def decorate(handler: _Hook) -> _Hook:
        @wraps(handler)
        def dispatch(payload: dict[str, Any]) -> dict[str, Any]:
            if event in ("pre-invocation", "stop"):
                payload = _transcript_session_payload(payload)
            name, args, _ = _pre_tool_call(payload)
            write = event == "pre-tool" and name in WRITE_TOOL_NAMES
            identified = _has_host_identity(payload)
            # Identified file writes share the same fence and default allow regardless of cwd.
            worker = (not write or not identified) and _is_worker_hook(payload)
            if worker and not identified:
                return _worker_hook_response(event, payload)
            try:
                known_paths = None if write or worker else resolve_paths()
                data = _write_data_dir() if known_paths is None else known_paths.data_dir
                flag = data / "runtime/queue_running.flag"
                if flag.exists():
                    scope = _running_scope(data, payload)
                elif worker or write:
                    scope = _HookScope()
                else:
                    scope = _HookScope(_host_root(data, payload, []))
                if worker and not scope.running:
                    return _worker_hook_response(event, payload)
                if write and not scope.running:
                    return {"decision": "allow"}
                paths = known_paths or resolve_paths()
                if not scope.running:
                    scope = _foreground_scope(paths, scope.owner, payload)
                    _remember_root(paths.data_dir, _host_id(payload, "conversationId"), scope)
                if event in ("session-start", "pre-invocation", "stop") and not worker:
                    with suppress(*_HOOK_ERRORS):
                        _refresh_window(paths, payload, scope)
                if scope.card or scope.released:
                    if not scope.running and event in ("pre-invocation", "pre-tool"):
                        _resume_foreground(paths, payload, scope)
                    payload = {
                        **payload, "cwd": payload.get("cwd") or _resolve_workspace_root(payload),
                        "workspaceRoot": scope.roots[0], "workspacePaths": list(scope.roots),
                    }
                    if scope.owner != payload.get("conversationId"):
                        payload["isSubagent"] = True
                    if scope.running and event == "session-start":
                        return {}
            except _HOOK_ERRORS:
                if event == "pre-tool":
                    return {"decision": "deny"}
                return {"decision": "continue"} if event == "stop" else {}

            token = _scope.set(scope)
            try:
                if event == "stop" and scope.card:
                    return _queue_stop(paths, payload, scope, handler)
                if event == "pre-tool":
                    try:
                        if scope.running and scope.card and scope.card["requeue_requested"]:
                            return {"decision": "deny"}
                        if name == "oh_bros_queue":
                            # Only the host hook sees trusted per-conversation ancestry.
                            if args.get("action") in ("list", "status"):
                                return _decision(True)
                            if scope.running:
                                return _decision(bool(scope.card and args.get("action") == "verify"
                                                      and args.get("item_id") == scope.card["item_id"]))
                            return _decision(bool(scope.owner) or not flag.exists())
                        if name in (*_PREPARE, "oh_bros_decide"):
                            return _guard_prepare(paths, name, args)
                        if write:
                            return _decision(_safe_targets(payload, args, scope.roots[0]))
                        if scope.running and name.lower() in _SHELL_EXEC_TOOL_NAMES:
                            return _queue_shell(paths, payload, args)
                    except _HOOK_ERRORS:
                        return {"decision": "deny"}
                if event == "post-tool" and name in (*_PREPARE, "oh_bros_native_ack"):
                    with suppress(*_HOOK_ERRORS):
                        _bind_response(paths, payload, name, args)
                    return {}
                result = handler(payload)
                if scope.running and name == "invoke_subagent" and result.get("decision") == "ask":
                    return {"decision": "deny"}
                return result
            finally:
                _scope.reset(token)
        return dispatch
    return decorate


def _decision(allowed: bool) -> dict[str, Any]:
    return {"decision": "allow" if allowed else "deny"}


def _run_filter(
    conn: sqlite3.Connection, workspace: str | None, *, exact: bool = False, purpose: str = "lookup",
) -> tuple[str, tuple[Any, ...]]:
    """One predicate for tasks, receipts, proofs and runs. Leases never confer ownership."""
    scope = _scope.get()
    cols = {r[1] for r in conn.execute("PRAGMA table_info(runs)")}
    conn.create_function("normalize_root", 1, _normalize_root)
    root = "normalize_root(runs.project_root)"
    if "norm_project_root" in cols:
        root = f"COALESCE(runs.norm_project_root, {root})"
    roots = scope.roots if scope.roots and not exact else ((workspace,) if workspace else ())
    where = f"{root} IN ({','.join('?' for _ in roots)})" if roots else "1"
    if "origin_kind" not in cols:
        return ("0", ()) if scope.card else (where, roots)
    card = scope.card
    if purpose == "conflict":
        if scope.running or not roots:
            return "0", ()
        return (
            f"runs.origin_kind='interactive' AND COALESCE(NULLIF(runs.logical_workspace_root,''),{root}) IN "
            f"(SELECT ? UNION SELECT logical_workspace_root FROM runs WHERE {root}=?)",
            (roots[0], roots[0]),
        )
    alternatives: list[str] = []
    params: list[Any] = list(roots)
    if not scope.owner and purpose == "lookup" and not scope.card:
        # Legacy transcript callers supply a workspace but no hook identity.
        return f"{where} AND runs.origin_kind='interactive' AND runs.owner_conversation_id=''", roots
    if not scope.card and purpose == "dispatch":
        # An explicit exec can take a transferable lease without transferring the
        # immutable conversation owner or inheriting its reminders/proofs.
        return f"{where} AND runs.origin_kind='interactive'", roots
    if not scope.running:
        blank = "runs.owner_conversation_id=''"
        params.append(scope.owner)
        if purpose != "remind":
            blank += (
                " AND NOT EXISTS (SELECT 1 FROM run_leases l WHERE l.run_id=runs.run_id "
                "AND l.owner_id<>? AND julianday(l.expires_at)>julianday('now'))"
            )
            params.append(scope.owner)
        if purpose in ("proof", "lookup", "guard"):
            blank += (
                " AND NOT EXISTS (SELECT 1 FROM runs other WHERE other.origin_kind='interactive' "
                "AND other.norm_project_root=runs.norm_project_root AND other.owner_conversation_id NOT IN ('',?) "
                "AND other.status='active')"
            )
            params.append(scope.owner)
        alternatives.append(
            f"(runs.origin_kind='interactive' AND ((runs.owner_conversation_id<>'' AND runs.owner_conversation_id=?) "
            f"OR ({blank})))"
        )
    if card:
        queue = (
            "(runs.origin_kind='queue' AND runs.queue_item_id=? AND runs.queue_dispatch_gen=? "
            "AND runs.norm_project_root=?"
        )
        params.extend((card["item_id"], card["dispatch_gen"], card["isolation_path"]))
        if not scope.running:
            queue += " AND runs.owner_conversation_id=?"
            params.append(scope.owner)
        alternatives.append(queue + ")")
    return f"{where} AND ({' OR '.join(alternatives)})", tuple(params)


def _authorized_run(
    db_path: Path, run_id: str, *, workspace: str | None = None, task_id: str = "", bind: bool = False,
    native: bool = False, new: bool = False, dispatch: bool = False, lease_check: bool = False,
) -> bool:
    scope = _scope.get()
    if not db_path.is_file():
        return new and not scope.running
    adapter = _existing_hook_ledger if lease_check else _queue_hook_ledger
    with adapter(db_path, read_only=True)._tx() as conn:
        if task_id:
            task = conn.execute("SELECT run_id, agent_id FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if not task or (run_id and task["run_id"] != run_id) or (native and not task["agent_id"].startswith("native:")):
                return False
            run_id = task["run_id"]
        if not conn.execute("SELECT 1 FROM runs WHERE run_id=?", (run_id,)).fetchone():
            return new
        purpose = "dispatch" if dispatch else ("bind" if bind else "guard")
        condition, params = _run_filter(conn, workspace, purpose=purpose)
        run = conn.execute(f"SELECT * FROM runs WHERE run_id=? AND {condition}", (run_id, *params)).fetchone()
        if not run or (workspace and _normalize_root(run["project_root"]) != workspace):
            return False
        if scope.card and _normalize_root(run["project_root"]) != run["norm_project_root"]:
            return False
        if "origin_kind" not in run.keys():
            return not scope.card
        if run["origin_kind"] == "queue":
            if new and not workspace:
                return False
            return bool(scope.card and not scope.card["requeue_requested"] and (
                scope.running or not new or run["applied_state"] == "unapplied"
            ))
        if not bind or (dispatch and run["owner_conversation_id"]):
            return True
        if not scope.owner or (not scope.roots and not (dispatch and workspace)):
            return False
    return _queue_hook_ledger(db_path, read_only=False).bind_interactive_run_owner(run_id, scope.owner)


def _guard_prepare(paths: OhBrosPaths, name: str, args: dict[str, Any]) -> dict[str, Any]:
    scope = _scope.get()
    prepare = name in _PREPARE
    raw = args.get("project_root")
    root = _normalize_root(raw) if isinstance(raw, str) and raw.strip() else None
    if scope.running and (args.get("override_reason") or (prepare and root != scope.roots[0])):
        return _decision(False)
    if root and scope.roots and root not in scope.roots:
        return _decision(False)
    run_id = args.get("run_id") or ""
    if not isinstance(run_id, str) or (not prepare and not run_id):
        return _decision(False)
    if paths.db_path.is_file() and root and not scope.running:
        with _queue_hook_ledger(paths.db_path, read_only=True)._tx() as conn:
            if conn.execute(
                "SELECT 1 FROM queue_items WHERE isolation_path=? AND state='running'", (root,)
            ).fetchone():
                return _decision(False)
    if prepare and not run_id:
        return _decision(True)
    if (not scope.roots or not scope.owner) and paths.db_path.is_file():
        with _queue_hook_ledger(paths.db_path, read_only=True)._tx() as conn:
            if conn.execute("SELECT 1 FROM runs WHERE run_id=?", (run_id,)).fetchone():
                return _decision(False)
    return _decision(_authorized_run(paths.db_path, run_id, workspace=root, new=prepare))


def _failed_response(value: dict[str, Any]) -> bool:
    return bool(
        value.get("isError") or value.get("error")
        or value.get("ok", True) is not True or value.get("success", True) is not True
        or str(value.get("status", "")).lower() in {"failed", "error", "cancelled", "canceled"}
    )


def _bind_response(paths: OhBrosPaths, payload: dict[str, Any], name: str, args: dict[str, Any]) -> None:
    scope = _scope.get()
    if not scope.owner or scope.running or _failed_response(payload):
        return
    value = payload.get("toolResponse", payload.get("toolResult", payload.get("result", payload.get("toolOutput"))))
    for _ in range(6):
        if isinstance(value, str):
            value = json.loads(value)
        elif isinstance(value, list) and len(value) == 1:
            value = value[0]
        elif isinstance(value, dict):
            if _failed_response(value):
                return
            if "run_id" in value:
                break
            if name == "oh_bros_native_ack" and value.get("ok") is True and "content" not in value:
                value = {**value, "run_id": args.get("run_id")}
                break
            value = next((value[k] for k in ("structuredContent", "content", "text", "result", "output") if k in value), None)
        else:
            return
    if not isinstance(value, dict):
        return
    run_id = value.get("run_id")
    if not isinstance(run_id, str) or not run_id or (args.get("run_id") and args["run_id"] != run_id):
        return
    ack = name == "oh_bros_native_ack"
    task_id = (value.get("task_id") or args.get("task_id")) if ack else ""
    if not isinstance(task_id, str) or (ack and (not task_id or args.get("task_id", task_id) != task_id)):
        return
    supplied = args.get("project_root")
    root = _normalize_root(supplied) if isinstance(supplied, str) and supplied.strip() else None
    _authorized_run(paths.db_path, run_id, workspace=root, task_id=task_id, bind=True, native=ack)


def _execution_dir(payload: dict[str, Any], args: dict[str, Any]) -> Path:
    values = [v for k, v in args.items() if k.lower().replace("_", "") in {"cwd", "workdir", "workingdir", "workingdirectory"}]
    if not values:
        # The queue wrapper preserved the original host directory in cwd.
        # A missing directory cannot make a relative target isolation-local.
        if not payload.get("cwd"):
            return Path()
        values = [payload["cwd"]]
    if len(values) != 1 or not isinstance(values[0], str) or not Path(values[0]).is_absolute():
        raise ValueError("unknown execution directory")
    return Path(values[0])


def _inside(root: str, cwd: Path, raw: str, *, directory: bool = False) -> bool:
    if not raw.strip() or "\0" in raw or raw.startswith(("~", "\\\\", "//")):
        return False
    path = cwd / Path(raw.replace("\\", "/"))
    if ".." in path.parts or ":" in str(path)[len(path.anchor):]:
        return False
    base = Path(root)
    if not path.is_relative_to(base) or _has_reparse_or_symlink_ancestor(path, stop_at=base):
        return False
    # Resolve the nearest existing ancestor strictly. Missing leaves are legitimate edits.
    existing = path
    while True:
        try:
            existing.lstat()
            break
        except FileNotFoundError:
            if existing == base:
                return False
            existing = existing.parent
    resolved = existing.resolve(strict=True) / path.relative_to(existing)
    # Only ancestors above the lexically checked worktree may be aliases.
    base = base.resolve(strict=True)
    if not resolved.is_relative_to(base) or (not directory and resolved == base):
        return False
    return not any(part.lower().rstrip(". ") in {".git", ".baseline", "base_manifest.json"}
                   for part in resolved.relative_to(base).parts)


def _safe_targets(payload: dict[str, Any], args: dict[str, Any], root: str) -> bool:
    cwd = _execution_dir(payload, args)
    keys = {"path", "filepath", "targetfile", "absolutepath", "file", "target", "targetpath",
            "paths", "files", "filepaths", "targetfiles", "targets"}
    targets: list[str] = []

    def visit(obj: Any, target: bool = False) -> None:
        if isinstance(obj, dict):
            before = len(targets)
            for key, value in obj.items():
                visit(value, key.replace("_", "").lower() in keys)
            if target and before == len(targets):
                raise ValueError("unresolved batch entry")
        elif isinstance(obj, list):
            for child in obj:
                visit(child, target)
        elif target:
            if not isinstance(obj, str):
                raise ValueError("invalid target")
            targets.append(obj)

    visit(args)
    return bool(targets) and all(_inside(root, cwd, target) for target in targets)


def _queue_shell(paths: OhBrosPaths, payload: dict[str, Any], args: dict[str, Any]) -> dict[str, Any]:
    scope = _scope.get()
    card = scope.card
    assert card
    root = scope.roots[0]
    cmd = _pre_tool_call(payload)[2] or ""
    if sum(bool(args.get(k)) for k in ("CommandLine", "command", "cmd")) != 1:
        return _decision(False)
    if any(k.lower().replace("_", "") in {"env", "environment", "environmentvariables", "envvars"} and v
           for source in (args, payload) for k, v in source.items()):
        return _decision(False)
    if any(os.environ.get(k) for k in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR")):
        return _decision(False)
    if any(c in cmd for c in "\n\r;|<>$%{}()[]\x00" + chr(96)) or "&" in cmd.lstrip().removeprefix("&"):
        return _decision(False)
    if match := _ALLOWED_EXEC_RE.fullmatch(cmd):
        task_id = match[1].lower()
        if not _is_live_ledger_task(paths.db_path, task_id, root):
            return _decision(False)
        _auto_lease_run(payload, task_id=task_id)
        return _decision(True)
    if cq := _ALLOWED_CODE_QUERY_RE.fullmatch(cmd):
        from oh_bros.recursion_guard import check_code_query_host_guard

        if check_code_query_host_guard(root) is not None:
            return _decision(False)
        return _decision(bool(_SAFE_RUN_ID_RE.fullmatch(cq[1])) and _authorized_run(paths.db_path, cq[1], workspace=root))
    if re.fullmatch(_OH_BROS_PREFIX + r"queue[ \t]+verify[ \t]+" + re.escape(card["item_id"]) + r"[ \t]*", cmd):
        return _decision(True)
    apply = re.fullmatch(_OH_BROS_PREFIX + r"apply[ \t]+([\w.-]+)[ \t]+--mode[ \t]+apply[ \t]*", cmd)
    if apply:
        return _decision(bool(_SAFE_RUN_ID_RE.fullmatch(apply[1])) and
                         _authorized_run(paths.db_path, apply[1], workspace=root))
    words = [v for v, _, _ in _tokenize_segment_with_spans(cmd, require_closed=True)]
    if not words or any(not w or w.startswith("@") or "=" in w for w in words):
        return _decision(False)
    cwd = _execution_dir(payload, args)
    tool, *rest = words
    if tool in {"pwd", "ls", "dir", "cat", "head", "tail", "wc", "Get-Location", "Get-Content", "Get-ChildItem"}:
        return _decision(all(not t.startswith("-") or t in {"-a", "-l", "-la", "-n", "-Force"} for t in rest))
    if tool == "rg":
        return _decision(bool(rest) and all(not t.startswith("-") or t in {"-n", "-i", "-l", "--files", "--"}
                                            for t in rest))
    if tool == "p4":
        return _decision(bool(rest) and rest[0] in {"info", "opened", "have", "where", "files", "fstat"}
                         and all(not t.startswith("-") for t in rest[1:]))
    if tool == "git":
        if len(rest) >= 3 and rest[0] == "-C":
            cwd, rest = cwd / rest[1], rest[2:]
        if not rest:
            return _decision(False)
        verb, *rest = rest
        if verb in {"status", "diff", "log", "show", "rev-parse", "ls-files", "branch"}:
            if verb == "branch":
                return _decision(rest == ["--show-current"])
            flags = {"-s", "-z", "--short", "--stat", "--cached", "--staged", "--name-only", "--oneline",
                     "--no-ext-diff", "--show-toplevel", "--porcelain", "--", "-1", "--check", "--no-pager"}
            return _decision(all(not t.startswith("-") or t in flags for t in rest))
        return _decision(verb == "add" and (Path(root) / ".git").is_file() and _inside(root, cwd, ".", directory=True) and
                         all(t in {"--", "-A"} or (not t.startswith("-") and _inside(root, cwd, t, directory=True))
                             for t in rest))
    if not _inside(root, cwd, ".", directory=True):
        return _decision(False)
    if tool == "uv" and rest[:2] == ["run", "--frozen"]:
        rest = rest[2:]
        if rest[:2] == ["--extra", "dev"]:
            rest = rest[2:]
        if not rest:
            return _decision(False)
        tool, *rest = rest
    if tool in {"python", "python3"} and rest[:1] == ["-m"] and len(rest) >= 2:
        tool, *rest = rest[1:]
    if tool == "ruff" and rest[:1] == ["check"]:
        rest = rest[1:]
    elif tool != "pytest":
        return _decision(False)
    return _decision(all(t in {"-q", "-v", "-x", "--quiet", "--no-cache"} or (
        not t.startswith("-") and _inside(root, cwd, t, directory=True)
    ) for t in rest))


@_host_hook("session-start")
def handle_session_start(payload: dict[str, Any]) -> dict[str, Any]:
    """Initialize session state; inject the roster ONLY when Oh-Bros was explicitly invoked."""
    _record_host_model(payload)
    paths = resolve_paths()
    ensure_dirs(paths)
    trusted_subagent = _is_trusted_subagent(payload)
    has_token = _has_oh_bros_task_token(payload)
    session_path = _session_path(payload, paths.data_dir)
    ws_root = _workspace_root(payload)
    raw_input = _extract_user_input(payload)
    already_subagent = False
    explicit_active = False
    snapshot_turn_seq = 0
    preexisting_dirty: dict[str, str] | None = None
    if session_path is not None and ws_root and not _scope.get().dual:
        # ONLY a genuinely brand-new session may snapshot. A late-arriving SessionStart after an
        # explicit PreInvocation (or shell writes) must never whitelist post-start edits as
        # preexisting dirty. PreInvocation never creates a session file on empty sessions, so a
        # normal before-SessionStart flow still reaches us with no file on disk.
        # Git snapshots stay on the existing cheap path; Perforce is probed only for an explicit
        # Oh-Bros SessionStart so ordinary conversations never spawn `p4`.
        root_path = Path(ws_root)
        git_ws = _is_git_workspace(root_path)
        explicit_start = raw_input is not None and _has_explicit_oh_bros_command(raw_input)
        needs_dirty_snapshot = not session_path.exists()
        if needs_dirty_snapshot and (
            git_ws or (explicit_start and _root_supports_dirty_scan(root_path, allow_p4=True))
        ):
            dirty_now, scan_ok = _discover_dirty_core_files_compat(ws_root, confirmed_p4=True)
            if scan_ok:
                preexisting_dirty = {_normalize_root(fp): _content_fingerprint(fp) for fp in dirty_now}

    if session_path is not None:
        with suppress(OSError, ValueError), _session_lock(session_path):
            existed = session_path.exists()
            state = _load_session(session_path, ws_root)
            changed = False
            if (
                preexisting_dirty is not None
                and state.get("dirty_snapshotted") is not True
                and not existed
            ):
                state["preexisting_dirty"] = preexisting_dirty
                state["dirty_snapshotted"] = True
                changed = True
            if trusted_subagent and _remember_subagent(state, payload):
                changed = True
            if raw_input is None and state.get("turn_completed") is True:
                # A text-less SessionStart after a finished turn belongs to that turn: never
                # revive it long enough to inject a roster again. It may still publish an
                # out-of-order counter it advances above the finished turn's `completed_max_*`
                # floors, matching every other text-less hook; the staleness check would drop it.
                if _advance_completed_turn_seq(state, _invocation_num(payload), _step_idx(payload)):
                    changed = True
                if changed:
                    _write_session(session_path, state)
                return {}
            synced, _, ignored_stale = _sync_explicit_turn_state(
                state,
                payload,
                allow_late_event=True,
                allow_turn_switch=False,
                consume_completed=False,
            )
            if ignored_stale:
                # A late SessionStart carrying an older superseded turn's text must never switch
                # the already-tracked (possibly normal) turn back, nor persist any mutation.
                return {}
            changed = changed or synced
            if changed:
                _write_session(session_path, state)
            already_subagent = state.get("is_subagent") is True
            explicit_active = state.get("explicit_oh_bros") is True
            snapshot_turn_seq = _int_field(state.get("turn_seq"))
    else:
        explicit_active = raw_input is not None and _has_explicit_oh_bros_command(raw_input)

    if _scope.get().dual or trusted_subagent or already_subagent or has_token:
        return {}

    if not explicit_active:
        # Normal Antigravity conversations are never disturbed by unsolicited Oh-Bros context.
        return {}

    from oh_bros.discovery.engine import DiscoveryEngine
    from oh_bros.storage.sqlite_ledger import Ledger

    ledger = Ledger(paths.db_path)
    engine = DiscoveryEngine(ledger, paths=paths)
    records = engine.discover(mode="quick")

    ready = []
    alerts = []
    for r in records:
        if r.health.value == "absent":
            continue
        if r.breaker and r.breaker.state.value != "closed":
            alerts.append(f"{r.agent_id}({r.breaker.state.value}:{r.breaker.failure_kind.value})")
        else:
            ready.append(f"{r.agent_id}[{r.family}]")

    msg = _format_roster_message(ready, alerts)

    if session_path is not None:
        should_announce = False
        with suppress(OSError, ValueError), _session_lock(session_path):
            state = _read_session(session_path)
            # Never announce a roster into a session that flipped to normal/subagent, completed,
            # already announced, or moved to a newer turn while discovery ran out of lock.
            if (
                state.get("is_subagent") is True
                or state.get("explicit_oh_bros") is not True
                or _int_field(state.get("turn_seq")) != snapshot_turn_seq
                or state.get("turn_completed") is True
                or state.get("roster_announced") is True
            ):
                return {}
            state["roster_announced"] = True
            _write_session(session_path, state)
            should_announce = True
        if not should_announce:
            # Fail closed: a lock or write failure must never fall through to roster injection.
            return {}

    return {
        "injectSteps": [
            {
                "systemMessage": {
                    "systemMessage": msg,
                }
            }
        ]
    }


# ── C2: Shell segment & wrapper inspection (`run_command`) ───────────────────


def _segment_is_cmd_shell(prefix: str) -> bool:
    """Return True if `prefix` begins a `cmd /c` or `cmd /k` invocation (where `#` is NOT a comment)."""
    tokens = _tokenize_segment_with_spans(prefix)
    idx = 0
    while idx < len(tokens):
        tok = tokens[idx][0]
        low = tok.casefold()
        if tok == "&" or low in ("call", "exec", "env") or _ENV_ASSIGN_RE.match(tok):
            idx += 1
            continue
        break
    if idx >= len(tokens):
        return False
    rest = tokens[idx:]
    if _cli_basename(rest[0][0]) != "cmd":
        return False
    return any(tok.casefold() in ("/c", "/k") for tok, _, _ in rest[1:])


def _split_shell_segments(text: str, *, shell_dialect: str = "auto") -> list[str]:
    """Split a shell command string on `&&`, `||`, `;`, `|`, `&`, newlines outside quotes."""
    segments: list[str] = []
    buf: list[str] = []
    quote: str | None = None
    in_cmd_line = False
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if quote is not None:
            buf.append(ch)
            if quote == '"' and ch == "\\" and i + 1 < n and text[i + 1] == '"':
                buf.append(text[i + 1])
                i += 2
                continue
            if ch == quote:
                quote = None
            i += 1
            continue
        if ch in ('"', "'"):
            quote = ch
            buf.append(ch)
            i += 1
            continue
        if ch == "#" and (not buf or buf[-1].isspace()):
            is_comment = shell_dialect == "posix" or (
                shell_dialect == "auto" and not in_cmd_line and not _segment_is_cmd_shell("".join(buf))
            )
            if is_comment:
                while i < n and text[i] not in ("\r", "\n"):
                    i += 1
                continue
        if ch in ("\r", "\n", ";"):
            seg = "".join(buf).strip()
            if seg:
                segments.append(seg)
            in_cmd_line = False
            buf.clear()
            i += 1
            continue
        if ch in ("&", "|"):
            seg = "".join(buf).strip()
            if seg:
                segments.append(seg)
                if shell_dialect == "auto" and _segment_is_cmd_shell(seg):
                    in_cmd_line = True
            buf.clear()
            if i + 1 < n and text[i + 1] == ch:
                i += 2
            else:
                i += 1
            continue
        buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        segments.append(tail)
    return segments


def _tokenize_segment_with_spans(segment: str, *, require_closed: bool = False) -> list[tuple[str, int, int]]:
    """Quote-aware tokenizer preserving Windows backslashes and source character spans."""
    tokens: list[tuple[str, int, int]] = []
    buf: list[str] = []
    quote: str | None = None
    in_token = False
    tok_start = 0
    i = 0
    n = len(segment)
    while i < n:
        ch = segment[i]
        if quote is not None:
            if quote == '"' and ch == "\\" and i + 1 < n and segment[i + 1] == '"':
                buf.append('"')
                i += 2
                continue
            if ch == quote:
                quote = None
            else:
                buf.append(ch)
            i += 1
            continue
        if ch.isspace():
            if in_token:
                tokens.append(("".join(buf), tok_start, i))
                buf.clear()
                in_token = False
            i += 1
            continue
        if not in_token:
            tok_start = i
            in_token = True
        if ch in ('"', "'"):
            quote = ch
            i += 1
            continue
        buf.append(ch)
        i += 1
    if require_closed and quote is not None:
        return []
    if in_token:
        tokens.append(("".join(buf), tok_start, n))
    return tokens


def _cli_basename(token: str) -> str:
    leaf = re.split(r"[/\\]", token.strip())[-1].casefold()
    for ext in (".exe", ".cmd", ".bat", ".ps1", ".com"):
        if leaf.endswith(ext):
            return leaf[:-len(ext)]
    return leaf


def _is_blocked_cli_token(token: str) -> bool:
    head = _cli_basename(token)
    if head in _BLOCKED_CLIS:
        return True
    if head == "agent":
        parts = [part.casefold() for part in re.split(r"[/\\]", token.strip()) if part]
        if len(parts) >= 2 and parts[-2] == "cursor-agent":
            return True
    return False


def _is_single_executable_path_token(token: str) -> bool:
    """True when `token` looks like a single executable path rather than a multi-token shell script."""
    stripped = token.strip()
    if not stripped:
        return False
    if not any(ch.isspace() for ch in stripped):
        return True
    return bool(_ABS_OR_REL_PATH_PREFIX_RE.match(stripped)) and not re.search(r"\s[/\\-]", stripped)


def _tokens_invoke_direct_cli(tokens: list[tuple[str, int, int]], segment: str, depth: int) -> bool:
    if depth > 4 or not tokens:
        return False

    idx = 0
    while idx < len(tokens):
        tok = tokens[idx][0]
        low = tok.casefold()
        if tok == "&" or low in ("call", "exec", "env") or _ENV_ASSIGN_RE.match(tok):
            idx += 1
            continue
        break
    if idx >= len(tokens):
        return False

    rest = tokens[idx:]
    head = _cli_basename(rest[0][0])
    if _is_blocked_cli_token(rest[0][0]):
        return True

    if head == "cmd":
        for i in range(1, len(rest)):
            if rest[i][0].casefold() in ("/c", "/k"):
                tail = rest[i + 1:]
                if not tail:
                    return False
                if len(tail) == 1:
                    single = tail[0][0]
                    if _is_single_executable_path_token(single) and _is_blocked_cli_token(single):
                        return True
                    return _command_invokes_direct_cli(single, depth + 1, shell_dialect="cmd")
                raw_inner = segment[tail[0][1]:].strip()
                return bool(raw_inner) and _command_invokes_direct_cli(
                    raw_inner, depth + 1, shell_dialect="cmd"
                )
        return False

    if head in ("powershell", "pwsh"):
        for i in range(1, len(rest)):
            if rest[i][0].casefold() in ("-command", "-c", "/command", "/c"):
                tail = rest[i + 1:]
                if not tail:
                    return False
                if len(tail) == 1:
                    single = tail[0][0]
                    if _is_single_executable_path_token(single) and _is_blocked_cli_token(single):
                        return True
                    return _command_invokes_direct_cli(single, depth + 1)
                raw_inner = segment[tail[0][1]:].strip()
                return bool(raw_inner) and _command_invokes_direct_cli(raw_inner, depth + 1)
        # Bare `pwsh dsh.ps1` without `-Command`
        for tok, _, _ in rest[1:]:
            if tok.startswith("-"):
                continue
            return _is_single_executable_path_token(tok) and _is_blocked_cli_token(tok)
        return False

    if head in ("bash", "sh", "zsh", "dash"):
        for i in range(1, len(rest)):
            if _SHORT_C_FLAG_RE.match(rest[i][0]):
                if i + 1 < len(rest):
                    return _command_invokes_direct_cli(rest[i + 1][0], depth + 1, shell_dialect="posix")
                return False
        return False

    if head == "uv" and len(rest) >= 2 and rest[1][0].casefold() == "run":
        j = 2
        while j < len(rest):
            tok = rest[j][0]
            if tok == "--":
                j += 1
                break
            if tok in _UV_RUN_VALUE_FLAGS:
                j += 2
                continue
            if tok.startswith("-"):
                j += 1
                continue
            break
        return _tokens_invoke_direct_cli(rest[j:], segment, depth + 1)

    return False


def _command_invokes_direct_cli(cmd: str, depth: int = 0, *, shell_dialect: str = "auto") -> bool:
    if depth > 4 or not cmd.strip():
        return False
    for segment in _split_shell_segments(cmd, shell_dialect=shell_dialect):
        tokens = _tokenize_segment_with_spans(segment)
        if _tokens_invoke_direct_cli(tokens, segment, depth):
            return True
    return False


# ── C2: Managed `invoke_subagent` validation & worktree injection ────────────


_UNQUOTED_END_CHARS = frozenset(' \t\r\n"\')]}:,;!?，。；：')


def _prompt_mentions_worktree(prompt: str, worktree_path: str) -> bool:
    """Boundary-aware check that `prompt` names `worktree_path` (rejecting prefix and quoted-space collisions)."""
    raw = worktree_path.strip()
    if not raw:
        return False
    stripped = raw.rstrip("/\\")
    if not stripped or (len(stripped) == 2 and stripped[1] == ":"):
        stripped = raw
    parts = re.split(r"[/\\]", stripped)
    escaped_path = r"[/\\]".join(re.escape(part) for part in parts)
    left_pat = r"(?:^|(?<![A-Za-z0-9_.\-/\\]))" + escaped_path
    flags = re.IGNORECASE if sys.platform == "win32" else 0

    for match in re.finditer(left_pat, prompt, flags):
        start, end = match.start(), match.end()
        opening_quote = prompt[start - 1] if start > 0 and prompt[start - 1] in ('"', "'", "`") else None

        sep_end = end
        while sep_end < len(prompt) and prompt[sep_end] in ("/", "\\"):
            sep_end += 1
        has_sep = sep_end > end

        if opening_quote is not None:
            # Inside quotes, require matching closing quote (directly or after trailing separator)
            # or a non-escaping subpath strictly inside this worktree directory.
            if sep_end < len(prompt) and prompt[sep_end] == opening_quote:
                return True
            if (
                has_sep
                and sep_end < len(prompt)
                and not prompt[sep_end].isspace()
                and prompt[sep_end] != opening_quote
            ):
                sub_rest = prompt[sep_end:].split(opening_quote, 1)[0]
                if ".." not in re.split(r"[/\\]", sub_rest):
                    return True
            continue

        if sep_end == len(prompt):
            return True
        if has_sep:
            if prompt[sep_end] in _UNQUOTED_END_CHARS:
                return True
            if not prompt[sep_end].isspace():
                sub_token = re.split(r"[\s\"'`)\]}:,;!?，。；：]", prompt[sep_end:], maxsplit=1)[0]
                if ".." not in re.split(r"[/\\]", sub_token):
                    return True
            continue

        nxt = prompt[end]
        if nxt in _UNQUOTED_END_CHARS:
            return True
        if nxt == "." and (end + 1 == len(prompt) or prompt[end + 1] in _UNQUOTED_END_CHARS):
            return True

    return False


def _check_readonly_dispatch(
    row: dict[str, Any], *, args: dict[str, Any], target: dict[str, Any], prompt: str, runs_dir: Path,
) -> str | None:
    from oh_bros.quality.arena_delivery import read_workspace_record, verify_arena_view
    from oh_bros.workspace.isolation import verify_readonly_integration_view, verify_readonly_source_view

    work = str(row.get("worktree_path") or "")
    if not work:
        return "Missing read-only workspace; re-prepare the task."
    normalized = os.path.normcase(prompt.replace("\\", "/")).replace("\\", "/")
    view = os.path.normcase(work.replace("\\", "/")).replace("\\", "/")
    if not re.search(r"""(?:^|[\s'"\x60=(])""" + re.escape(view) + r"""(?=$|[\s'"\x60),;])""", normalized):
        return "Prompt must bind the exact read-only view path."
    for forbidden in (row["project_root"], row.get("integration_worktree")):
        if forbidden and _prompt_mentions_worktree(prompt, str(forbidden)):
            return "Read-only dispatch points to a shared source directory."
    for payload in (args, target):
        for key, value in payload.items():
            if key.lower().replace("_", "") in ("cwd", "worktreepath", "workspaceroot", "workingdirectory"):
                if not isinstance(value, str) or ".." in Path(value).parts or Path(value) != Path(work):
                    return f"Read-only dispatch {key} differs from the bound view."
    try:
        run_dir = runs_dir / row["run_id"]
        meta = run_dir / "tasks" / row["task_id"] / "native_workspace.json"
        attempt = int(row["attempt"]) + int(row["state"] == "prepared")
        record = read_workspace_record(run_dir, meta)
        if record.get("view_kind") == "arena" or row.get("arena_review"):
            binding = verify_arena_view(run_dir=run_dir, task_id=row["task_id"], attempt=attempt, view=Path(work))
        elif record.get("view_kind") == "readonly_source" or Path(work).name.startswith("readonly-src-"):
            source_dir = Path(row["project_root"])
            if row.get("integration_worktree") and row.get("is_integration_review"):
                source_dir = Path(str(row["integration_worktree"]))
            binding = verify_readonly_source_view(
                run_dir=run_dir,
                task_id=row["task_id"],
                attempt=attempt,
                project_root=Path(row["project_root"]),
                source=source_dir,
                view=Path(work),
            )
        else:
            binding = verify_readonly_integration_view(
                run_dir=run_dir, task_id=row["task_id"], attempt=attempt, project_root=Path(row["project_root"]),
                source=Path(row["integration_worktree"] or ""), integration_seq=int(row["integration_seq"]), view=Path(work),
            )
        if record != dict(binding, attempt=attempt, readonly=True):
            return "Native read-only workspace metadata changed; re-prepare the task."
    except (OSError, ValueError, TypeError, KeyError, RuntimeError) as exc:
        return f"Stale or unavailable read-only view; re-prepare the task: {exc}"
    return None


def _handle_invoke_subagent(payload: dict[str, Any], args: dict[str, Any]) -> dict[str, Any]:
    targets: list[tuple[int | None, str, list[str]]] = []
    violation_decision = "deny" if _scope.get().card else "ask"
    subagents = args.get("Subagents")
    if isinstance(subagents, list):
        for idx, item in enumerate(subagents):
            if not isinstance(item, dict):
                continue
            prompt = item.get("Prompt")
            if isinstance(prompt, str):
                has_raw, tids, violation = _scan_prompt_managed_tokens(prompt)
                if violation is not None:
                    return {"decision": violation_decision, "reason": violation}
                if has_raw and tids:
                    targets.append((idx, prompt, tids))
    elif isinstance(args.get("Prompt"), str):
        prompt = args["Prompt"]
        has_raw, tids, violation = _scan_prompt_managed_tokens(prompt)
        if violation is not None:
            return {"decision": violation_decision, "reason": violation}
        if has_raw and tids:
            targets.append((None, prompt, tids))

    # Unmanaged subagent invocations (ordinary research/browser/etc.) fail open.
    if not targets:
        return {"decision": "allow"}

    paths = resolve_paths()
    if not paths.db_path.is_file():
        return {
            "decision": "ask",
            "reason": "Oh-Bros ledger is missing; cannot verify managed `[oh-bros task=...]` dispatch.",
        }

    workspace_root = _workspace_root(payload)
    all_tids = list(dict.fromkeys(tid for _, _, tids in targets for tid in tids))

    task_rows: dict[str, dict[str, Any]] = {}
    try:
        with closing(_connect_readonly(paths.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            task_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(tasks)")}
            run_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(runs)")}
            if not task_cols or not run_cols:
                return {
                    "decision": "ask",
                    "reason": "Oh-Bros ledger schema is unavailable; cannot verify managed subagent dispatch.",
                }
            has_access = "access" in task_cols
            has_norm_root = "norm_project_root" in run_cols
            placeholders = ", ".join("?" for _ in all_tids)
            query = (
                "SELECT tasks.task_id, tasks.agent_id, tasks.state, tasks.worktree_path, tasks.brief_json, "
                + ("tasks.access AS task_access, " if has_access else "'' AS task_access, ")
                + "tasks.run_id, "
                + ("tasks.attempt, " if "attempt" in task_cols else "")
                + ("runs.integration_worktree, " if "integration_worktree" in run_cols else "")
                + "runs.project_root, "
                + ("runs.norm_project_root AS norm_project_root " if has_norm_root else "NULL AS norm_project_root ")
                + f"FROM tasks JOIN runs ON runs.run_id = tasks.run_id WHERE tasks.task_id IN ({placeholders})"
            )
            where, params = _run_filter(conn, workspace_root, purpose="bind")
            for row in conn.execute(query + f" AND {where}", (*all_tids, *params)):
                info = dict(row)
                if info.get("brief_json"):
                    with suppress(TypeError, ValueError):
                        data = json.loads(info["brief_json"])
                        if isinstance(data, dict):
                            info["protocol_version"] = str(data.get("protocol_version") or "")
                            info["is_integration_review"] = (
                                data.get("role") == "verify_review" and data.get("review_target") == "integration"
                            )
                        info["arena_review"] = (
                            isinstance(data, dict) and data.get("role") == "verify_review" and not data.get("files")
                            and str(data.get("review_target")).startswith("competing_group:")
                        )
                if info.get("arena_review"):
                    info["needs_read_view"] = True
                elif info.get("integration_worktree") and (info.get("task_access") == "read_only" or not has_access):
                    info["integration_seq"] = conn.execute(
                        "SELECT COALESCE(MAX(seq), 0) FROM integration_log WHERE run_id = ? AND status = 'merged'",
                        (info["run_id"],),
                    ).fetchone()[0]
                    if not info.get("worktree_path") and "base_commit" in run_cols:
                        # A reader prepared before its ancestor merged must be prepared again.
                        info["needs_read_view"] = conn.execute(
                            """WITH RECURSIVE ancestors(id) AS (
                                   SELECT value FROM tasks, json_each(tasks.depends_on_json) WHERE tasks.task_id = ?
                                   UNION SELECT j.value FROM ancestors a JOIN tasks t ON t.task_id = a.id,
                                                json_each(t.depends_on_json) j WHERE t.run_id = ?
                               ) SELECT 1 FROM ancestors JOIN tasks ON task_id = ancestors.id
                               JOIN runs USING (run_id) WHERE run_id = ? AND COALESCE(base_commit, '') = ''
                               AND integrated = 1 AND tasks.access = 'write' LIMIT 1""",
                            (info["task_id"], info["run_id"], info["run_id"]),
                        ).fetchone() is not None
                task_rows[str(row["task_id"]).lower()] = info
    except (sqlite3.Error, OSError) as exc:
        return {
            "decision": "ask",
            "reason": f"Oh-Bros ledger is unreadable or locked ({exc}); cannot verify managed subagent dispatch.",
        }

    rewrites: list[tuple[int | None, str, list[str]]] = []
    for target_idx, prompt, tids in targets:
        missing_wts: list[str] = []
        for tid in tids:
            row = task_rows.get(tid)
            if row is None:
                return {
                    "decision": "deny",
                    "reason": f"Managed Oh-Bros task `{tid}` was not found in the ledger.",
                }
            agent_id = str(row.get("agent_id") or "")
            if not agent_id.startswith("native:"):
                return {
                    "decision": "deny",
                    "reason": (
                        f"Task `{tid}` is assigned to non-native agent `{agent_id}`; "
                        "run it via `oh-bros exec` instead of `invoke_subagent`."
                    ),
                }
            state = str(row.get("state") or "").strip().lower()
            if state not in ("prepared", "running"):
                return {
                    "decision": "deny",
                    "reason": f"Task `{tid}` is in state `{state}` and cannot be dispatched via `invoke_subagent`.",
                }
            if row.get("protocol_version") == "native_ack_v2" and state == "prepared":
                return {
                    "decision": "deny",
                    "reason": (
                        f"Task `{tid}` uses protocol_version=native_ack_v2 and must call `oh_bros_native_ack` "
                        "before `invoke_subagent` dispatch."
                    ),
                }
            if workspace_root is not None:
                raw_norm = row.get("norm_project_root")
                task_root = str(raw_norm) if isinstance(raw_norm, str) and raw_norm else _normalize_root(str(row["project_root"]))
                if task_root not in (_scope.get().roots or (workspace_root,)):
                    return {
                        "decision": "deny",
                        "reason": f"Task `{tid}` belongs to a different workspace (`{row['project_root']}`).",
                    }
            access = str(row.get("task_access") or "").strip().lower()
            if not access and row.get("brief_json"):
                try:
                    brief = json.loads(str(row["brief_json"]))
                    if isinstance(brief, dict):
                        access = str(brief.get("access") or "").strip().lower()
                except (TypeError, ValueError):
                    access = ""
            if access == "read_only":
                target = args if target_idx is None else args["Subagents"][target_idx]
                if agent_id == "native:self" or target.get("TypeName") not in ("research", "browser"):
                    return {
                        "decision": "deny",
                        "reason": "Managed read-only tasks forbid native:self and require TypeName research or browser.",
                    }
                if row.get("worktree_path") or row.get("needs_read_view"):
                    error = _check_readonly_dispatch(row, args=args, target=target, prompt=prompt, runs_dir=paths.runs_dir)
                    if error:
                        return {"decision": "deny", "reason": error}
            if access == "write":
                wt = str(row.get("worktree_path") or "").strip()
                if not wt:
                    return {
                        "decision": "deny",
                        "reason": (
                            f"Managed native write task `{tid}` has no allocated `worktree_path`; "
                            "refusing write dispatch without worktree isolation."
                        ),
                    }
                if not _prompt_mentions_worktree(prompt, wt) and wt not in missing_wts:
                    missing_wts.append(wt)
        if missing_wts:
            rewrites.append((target_idx, prompt, missing_wts))

    for run_id in dict.fromkeys(row["run_id"] for row in task_rows.values()):
        _auto_lease_run(payload, run_id=run_id)

    if rewrites:
        overwritten = deepcopy(args)
        for target_idx, prompt, missing_wts in rewrites:
            boundary = "\n".join(
                f"[Oh-Bros Worktree Boundary] ONLY edit files inside: {wt}" for wt in missing_wts
            )
            new_prompt = f"{boundary}\n\n{prompt}"
            if target_idx is None:
                overwritten["Prompt"] = new_prompt
            else:
                overwritten["Subagents"][target_idx]["Prompt"] = new_prompt
        return {"decision": "allow", "overwrite": overwritten}

    return {"decision": "allow"}


def _invoke_subagent_requests_managed_task(args: dict[str, Any]) -> bool:
    """True when `invoke_subagent` args carry any raw `[oh-bros task=...` marker (managed dispatch)."""
    subagents = args.get("Subagents")
    if isinstance(subagents, list):
        return any(
            isinstance(item, dict)
            and isinstance(item.get("Prompt"), str)
            and _scan_prompt_managed_tokens(item["Prompt"])[0]
            for item in subagents
        )
    prompt = args.get("Prompt")
    return isinstance(prompt, str) and _scan_prompt_managed_tokens(prompt)[0]


def _live_ledger_task_workspace(
    db_path: Path, task_id: str, workspace_root: str | None
) -> tuple[bool, str | None]:
    """Read-only fail-closed check that `task_id` is live, plus its normalized task workspace."""
    if _TASK_ID_RE.fullmatch(task_id) is None or not db_path.is_file():
        return False, None
    try:
        with closing(_connect_readonly(db_path)) as conn:
            task_cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(tasks)")}
            run_cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(runs)")}
            if "task_id" not in task_cols or "state" not in task_cols:
                return False, None
            joined = "run_id" in task_cols and "run_id" in run_cols and "project_root" in run_cols
            if joined:
                conn.create_function("normalize_root", 1, _normalize_root)
                root_expr = "normalize_root(runs.project_root)"
                if "norm_project_root" in run_cols:
                    root_expr = f"COALESCE(runs.norm_project_root, {root_expr})"
                query = (
                    f"SELECT tasks.state, {root_expr} AS task_ws FROM tasks "
                    "JOIN runs ON runs.run_id = tasks.run_id WHERE tasks.task_id = ?"
                )
                where, values = _run_filter(conn, workspace_root, purpose="dispatch")
                row = conn.execute(query + f" AND {where}", (task_id, *values)).fetchone()
            elif workspace_root is None:
                # Legacy schema without `runs.project_root`: existence/liveness only.
                row = conn.execute("SELECT state FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            else:
                return False, None
    except (OSError, ValueError, sqlite3.Error):
        return False, None
    if row is None or str(row[0] or "").strip().casefold() not in {"prepared", "queued", "running"}:
        return False, None
    task_ws = row[1] if len(row) > 1 and isinstance(row[1], str) and row[1] else None
    return True, task_ws


def _is_live_ledger_task(db_path: Path, task_id: str, workspace_root: str | None) -> bool:
    """Read-only fail-closed check that `task_id` exists, is live, and belongs to this workspace."""
    return _live_ledger_task_workspace(db_path, task_id, workspace_root)[0]


def _existing_hook_ledger(db_path: Path, *, read_only: bool) -> Ledger:
    """Use ledger transactions without migrations or lock waits on the hook path."""
    return _hook_ledger(db_path, read_only=read_only, timeout=0)


def _queue_hook_ledger(db_path: Path, *, read_only: bool) -> Ledger:
    """Allow brief writer contention for queue transitions and ownership backfills."""
    return _hook_ledger(db_path, read_only=read_only, timeout=0.25 if read_only else 1.5)


@lru_cache(maxsize=4)  # Cache adapters by mode and timeout, never their connections.
def _hook_ledger(db_path: Path, *, read_only: bool, timeout: float) -> Ledger:
    from oh_bros.storage.sqlite_ledger import Ledger

    class HookLedger(Ledger):
        def __init__(self, path: Path) -> None:
            self.db_path = path

        def _connect(self) -> sqlite3.Connection:
            mode = "ro" if read_only else "rw"
            conn = sqlite3.connect(
                f"{self.db_path.resolve().as_uri()}?mode={mode}", uri=True, isolation_level=None, timeout=timeout,
            )
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys = ON")
            return conn

    return HookLedger(db_path)


def _lease_command_target(cmd: str) -> tuple[str, str] | None:
    """Extract a single positional ID for leasing only. Never expand the exec allowlist."""
    cmd = cmd.lstrip().removeprefix("&")
    if "oh-bros" not in cmd.lower() or any(char in cmd for char in "&<>"):
        return None
    tokens = iter(token for token, _, _ in _tokenize_segment_with_spans(cmd, require_closed=True))
    executable = next(tokens, "")
    if executable == "env":
        executable = next(tokens, "")
    while _ENV_ASSIGN_RE.fullmatch(executable):
        executable = next(tokens, "")
    if not re.fullmatch(r"(?:.*[/\\])?oh-bros(?:\.exe)?", executable, re.IGNORECASE | re.ASCII):
        return None
    positional: list[str] = []
    for token in tokens:
        if token == "--":
            positional.extend(tokens)
            break
        if token in ("--json", "--wait", "--no-wait"):
            continue
        option, _, value = token.partition("=")
        if option in ("--max-workers", "--format", "--feedback"):
            if token == option:
                value = next(tokens, "")
            if not value or value.startswith("-"):
                return None
        elif token.startswith("-"):
            return None
        else:
            positional.append(token)
    if len(positional) != 2:
        return None
    verb, target = positional[0].lower(), positional[1]
    if verb == "exec" and _TASK_ID_RE.fullmatch(target):
        return verb, target.lower()
    if verb in ("run", "resume") and _SAFE_RUN_ID_RE.fullmatch(target):
        return verb, target
    return None


def _auto_lease_run(payload: dict[str, Any], *, run_id: str | None = None, task_id: str | None = None) -> None:
    owner = _scope.get().owner or payload.get("conversationId") or payload.get("conversation_id")
    if not isinstance(owner, str) or not owner.strip():
        return
    from oh_bros.storage.sqlite_ledger import ConflictError

    owner = owner.strip()
    with suppress(sqlite3.Error, ConflictError, OSError, ValueError, KeyError):
        paths = resolve_paths()
        ledger = _existing_hook_ledger(paths.db_path, read_only=False)
        if task_id:
            task = ledger.get_task(task_id)
            if not task:
                return
            run_id = task["run_id"]
        if not run_id:
            return
        workspace = _workspace_root(payload)
        if not workspace:
            session = _session_path({"conversationId": owner}, paths.data_dir)
            if session and session.exists():
                state = json.loads(session.read_text(encoding="utf-8-sig"))
                if not isinstance(state, dict):
                    return
                workspace = state.get("workspace_root")
        run = ledger.get_run(run_id)
        if not run or not _authorized_run(
            paths.db_path, run_id, workspace=None if _scope.get().dual else workspace, dispatch=bool(task_id),
            lease_check=True,
        ):
            return
        lease = ledger.get_run_lease(run_id)
        if not lease:
            ledger.acquire_run_lease(run_id, owner_id=owner, holder_kind="host", force=False)
        elif lease["owner_id"] == owner:
            ledger.renew_run_lease(run_id, owner_id=owner)


@_host_hook("pre-tool")
def handle_pre_tool(payload: dict[str, Any]) -> dict[str, Any]:
    """Validate `run_command` (allow `oh-bros exec`, block direct CLIs) and `invoke_subagent`."""
    _record_host_model(payload)
    tool_name, args, cmd = _pre_tool_call(payload)

    if tool_name == "invoke_subagent":
        result = _handle_invoke_subagent(payload, args)
        if result.get("decision") == "allow" and _invoke_subagent_requests_managed_task(args):
            _activate_explicit_session(payload)
        else:
            _sync_existing_session_passthrough(payload)
        return result

    if cmd is None:
        # A non-shell tool carrying a `command`-shaped argument must never match the exec
        # allowlist, the CLI denylist, or activate explicit mode.
        _sync_existing_session_passthrough(payload)
        return {"decision": "ask"}

    # Never allow shell chaining characters to smuggle commands alongside `oh-bros exec` / `--code-query`
    exec_match = _ALLOWED_EXEC_RE.match(cmd)
    standalone = not any(tok in cmd for tok in (";", "&&", "||", "|", "`", "$(", "\n", "\r", ">", "<"))
    cq_match = _ALLOWED_CODE_QUERY_RE.fullmatch(cmd)
    if cq_match is not None and standalone and "&" not in cmd.lstrip().removeprefix("&"):
        from oh_bros.recursion_guard import check_code_query_host_guard

        effective_ws = _workspace_root(payload)
        if (
            not any(k.lower().replace("_", "") in {"env", "environment", "environmentvariables", "envvars"} and v
                    for source in (args, payload) for k, v in source.items())
            and check_code_query_host_guard(effective_ws) is None
            and _SAFE_RUN_ID_RE.fullmatch(cq_match.group(1)) is not None
        ):
            _sync_existing_session_passthrough(payload)
            return {"decision": "allow"}
        return {"decision": "deny", "reason": "Blocked unauthorized or unsafe host --code-query command."}
    if exec_match is not None and standalone:
        # Extract the task id from the `exec` argument only: a task id embedded in the install
        # path must NEVER opt the conversation in.
        task_id = exec_match.group(1).lower()
        # Only a real live task in this workspace may opt the conversation into Oh-Bros. When the
        # host omits `workspaceRoot`, bind the ledger lookup to the persisted session workspace so
        # a live task id from another repo can never activate this session. A failed session read
        # must fail closed instead of degrading to a workspace-less (cross-repo) lookup.
        effective_ws = _workspace_root(payload)
        ws_lookup_failed = False
        if effective_ws is None:
            conversation_id = payload.get("conversationId")
            if isinstance(conversation_id, str) and conversation_id.strip():
                try:
                    session_path = _session_path(payload, resolve_paths().data_dir)
                except (OSError, ValueError):
                    session_path = None
                    ws_lookup_failed = True
                if session_path is not None and session_path.exists():
                    try:
                        persisted = json.loads(session_path.read_text(encoding="utf-8-sig"))
                    except (OSError, ValueError):
                        ws_lookup_failed = True
                    else:
                        if not isinstance(persisted, dict):
                            ws_lookup_failed = True
                        else:
                            raw_persisted_ws = persisted.get("workspace_root")
                            if isinstance(raw_persisted_ws, str) and raw_persisted_ws:
                                effective_ws = raw_persisted_ws
        if not ws_lookup_failed:
            live, task_ws = _live_ledger_task_workspace(
                resolve_paths().db_path, task_id, effective_ws
            )
            if live and effective_ws and task_ws != effective_ws and not _scope.get().dual:
                live = False
            if live:
                if _scope.get().owner and task_ws:
                    try:
                        if not _authorized_run(
                            resolve_paths().db_path, "", workspace=task_ws, task_id=task_id, bind=True, dispatch=True,
                        ):
                            return _decision(False)
                    except _HOOK_ERRORS:
                        return _decision(False)
                _activate_explicit_session(payload, expected_task_workspace=task_ws)
                _auto_lease_run(payload, task_id=task_id)
            else:
                if _scope.get().dual or _scope.get().released:
                    return _decision(False)
                _sync_existing_session_passthrough(payload)
        else:
            _sync_existing_session_passthrough(payload)
        return {
            "decision": "allow",
            "reason": "Oh-Bros approved worker execution command.",
        }

    if standalone and (lease_target := _lease_command_target(cmd)):
        verb, target = lease_target
        if verb == "exec":
            _auto_lease_run(payload, task_id=target)
        else:
            _auto_lease_run(payload, run_id=target)

    if _command_invokes_direct_cli(cmd):
        # Subagent identity alone says nothing about opt-in. Read the parent's open
        # turn without forwarding child text or sequence numbers into that session.
        conversation_id = payload.get("conversationId")
        parent = payload.get("parentConversationId")
        managed_subagent = _has_oh_bros_task_token(payload) or _has_managed_parent(payload)
        has_turn_context = (
            (isinstance(conversation_id, str) and bool(conversation_id.strip()))
            or (isinstance(parent, str) and bool(parent.strip()))
            or bool(payload.get("isSubagent"))
            or _extract_user_input(payload) is not None
        )
        if managed_subagent:
            _sync_existing_session_passthrough(payload)
        elif has_turn_context and not _current_turn_is_explicit(payload):
            return {"decision": "ask"}
        # Legacy calls with no turn context fail closed.
        return {
            "decision": "deny",
            "reason": (
                "Direct invocation of external coding agent CLIs is blocked by Oh-Bros. "
                "Only delegate via `oh_bros_prepare` and run the returned `oh-bros exec <task_id>` "
                "when the user explicitly invokes an Oh-Bros command."
            ),
        }

    _sync_existing_session_passthrough(payload)
    return {"decision": "ask"}


def _is_symlink_or_reparse(path: Path) -> bool:
    try:
        if path.is_symlink():
            return True
        st = os.lstat(path)
    except OSError:
        return False
    return sys.platform == "win32" and bool(getattr(st, "st_file_attributes", 0) & 0x0400)


def _lexical_path_key(path: Path) -> str:
    return os.path.normcase(os.path.abspath(os.fspath(path)))


def _has_reparse_or_symlink_ancestor(path: Path, *, stop_at: Path | None = None) -> bool:
    """Check `path` and its parents for symlinks/NTFS junctions up to and including `stop_at`.

    When `stop_at` is an ancestor of `path` the walk stops there so symlinked user-profile
    directories *outside* the receipts tree cannot cause false rejections. When `stop_at` is
    `None` (or not an ancestor) the walk continues to the filesystem root (fail closed).

    Both the ancestor test and the stop-boundary equality are LEXICAL (`abspath` + `normcase`):
    a case-variant Windows drive letter (`d:` vs `D:`) or mixed separators must never make the
    walk miss `stop_at` and keep traversing above it. `cur` is never resolved, because resolving
    a symlink would hide the very thing this guard is looking for.
    """
    current = Path(path)
    stop: str | None = None
    if stop_at is not None:
        stop = os.path.normcase(os.path.abspath(str(stop_at)))
        try:
            Path(os.path.normcase(os.path.abspath(str(current)))).relative_to(Path(stop))
        except ValueError:
            stop = None  # Not an ancestor: scan to the filesystem root instead.
    seen: set[str] = set()
    while True:
        key = os.path.normcase(os.path.abspath(str(current)))
        if key in seen:
            return False
        seen.add(key)
        if _is_symlink_or_reparse(current):
            return True
        if stop is not None and key == stop:
            return False
        parent = current.parent
        if parent == current:
            return False
        current = parent


def _normalize_host_read_path(raw: str) -> str:
    text = raw.strip().replace("\\", "/")
    while text.startswith("./"):
        text = text[2:]
    return text


def load_host_read_files(attempt_dir: Path, *, runs_root: Path | None = None) -> list[str]:
    """Read host-observed native read receipts, ignoring missing/link/malformed entries."""
    attempt = Path(attempt_dir)
    log_path = attempt / HOST_READ_FILES_NAME
    # Always reject a link/junction on `attempt_dir` itself; `runs_root` widens the ancestor check
    # to the whole receipts tree without rejecting symlinks in the OS user profile above it.
    stop_at = Path(runs_root) if runs_root is not None else attempt.parent
    if _has_reparse_or_symlink_ancestor(log_path, stop_at=stop_at):
        return []
    try:
        if not log_path.is_file():
            return []
        lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []
    files: list[str] = []
    seen: set[str] = set()
    for line in lines:
        try:
            record = json.loads(line)
        except (TypeError, ValueError, RecursionError):
            continue
        if not isinstance(record, dict):
            continue
        raw = record.get("path")
        if not isinstance(raw, str):
            continue
        normalized = _normalize_host_read_path(raw)
        if normalized and normalized not in seen:
            seen.add(normalized)
            files.append(normalized)
    return files


def _payload_task_id(payload: dict[str, Any]) -> str | None:
    for key in ("task_id", "taskId"):
        raw = payload.get(key)
        if not isinstance(raw, str):
            continue
        has_raw, tids, violation = _scan_prompt_managed_tokens(raw)
        if has_raw:
            return tids[0] if (violation is None and tids) else None
        direct = _TASK_ID_RE.fullmatch(raw.strip())
        if direct is not None:
            return direct.group(0).lower()
    for key in ("prompt", "userPrompt", "initialPrompt", "message"):
        raw = payload.get(key)
        if isinstance(raw, str):
            has_raw, tids, violation = _scan_prompt_managed_tokens(raw)
            if has_raw:
                return tids[0] if (violation is None and tids) else None
    return None


def _active_native_review_tasks(
    db_path: Path, task_id: str | None, workspace_root: str | None
) -> list[dict[str, Any]]:
    if task_id is None and not workspace_root:
        # Never broadcast a read receipt across every repo when neither binding is known.
        return []
    if not db_path.is_file():
        return []
    with closing(_connect_readonly(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        task_cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(tasks)")}
        run_cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(runs)")}
        if not task_cols or not run_cols:
            return []
        conditions = [
            "tasks.agent_id LIKE 'native:%'",
            "tasks.role = 'verify_review'",
            "tasks.state IN ('prepared', 'running')",
        ]
        parameters: list[str] = []
        if task_id is not None:
            conditions.append("tasks.task_id = ?")
            parameters.append(task_id)
        where, params = _run_filter(conn, workspace_root, purpose="bind")
        if (workspace_root and not _scope.get().card
                and (Path(workspace_root).name.startswith("arena-view-") or Path(workspace_root).name.startswith("readonly-src-"))
                and {"worktree_path", "brief_json"} <= task_cols):
            # A judge/reviewer may report its private cwd as the workspace root. Retain the
            # owner predicate and require this exact task view instead of the project.
            where, params = _run_filter(conn, None, purpose="bind", exact=True)
            conditions.append("normalize_root(COALESCE(tasks.worktree_path,'')) = ?")
            if Path(workspace_root).name.startswith("arena-view-"):
                conditions.append("review_target LIKE 'competing_group:%'")
            parameters.append(workspace_root)
        conditions.append(where)
        parameters.extend(params)
        extra = ", tasks.worktree_path" if "worktree_path" in task_cols else ", NULL AS worktree_path"
        extra += (", CASE WHEN json_valid(tasks.brief_json) THEN json_extract(tasks.brief_json, '$.review_target') END AS review_target"
                  if "brief_json" in task_cols else ", NULL AS review_target")
        if _scope.get().card:
            # A review can only name a target task from its own Run.
            extra += """, runs.integration_worktree,
                (SELECT target.worktree_path FROM tasks target
                 WHERE target.run_id = tasks.run_id
                   AND target.task_id = json_extract(tasks.brief_json, '$.review_target')) AS target_worktree"""
        query = (
            f"SELECT tasks.task_id, tasks.run_id, tasks.attempt, tasks.state, runs.project_root{extra} "
            "FROM tasks JOIN runs ON runs.run_id = tasks.run_id "
            f"WHERE {' AND '.join(conditions)} "
            "ORDER BY tasks.created_at, tasks.task_id"
        )
        rows = [dict(row) for row in conn.execute(query, tuple(parameters))]
        if task_id is None and len(rows) != 1:
            # >=2 concurrent native reviews in one workspace without an explicit task token:
            # ambiguous receipts are NEVER written (no cross-review leakage).
            return []
        return rows


def _record_native_review_read(payload: dict[str, Any]) -> None:
    """Append a host-observed read receipt for every active native blind-review task."""
    tool_call = payload.get("toolCall")
    if not isinstance(tool_call, dict):
        return
    tool_name = tool_call.get("name")
    if not isinstance(tool_name, str) or tool_name not in _READ_TOOL_NAMES:
        return
    args = tool_call.get("args")
    if not isinstance(args, dict):
        return
    raw_path: str | None = None
    for key in _READ_PATH_ARG_KEYS:
        value = args.get(key)
        if isinstance(value, str) and value.strip():
            raw_path = value.strip()
            break
    if raw_path is None:
        return

    paths = resolve_paths()
    workspace_root = _workspace_root(payload)
    rows = _active_native_review_tasks(paths.db_path, _payload_task_id(payload), workspace_root)
    for row in rows:
        run_id = str(row.get("run_id") or "")
        task_id = str(row.get("task_id") or "")
        try:
            attempt = int(str(row.get("attempt")))
        except (TypeError, ValueError):
            continue
        state = str(row.get("state") or "")
        if (
            not _SAFE_RUN_ID_RE.fullmatch(run_id)
            or ".." in run_id
            or _TASK_ID_RE.fullmatch(task_id) is None
        ):
            continue
        attempt_num = attempt if state == "running" else attempt + 1
        work = Path(row.get("worktree_path") or "")
        if work.name.startswith("arena-view-") or str(row.get("review_target")).startswith("competing_group:"):
            from oh_bros.quality.arena_delivery import arena_read_path

            entry = arena_read_path(run_dir=paths.runs_dir / run_id, task_id=task_id, attempt=attempt_num, view=work, raw=raw_path)
            if entry is None:
                continue
            recorded_path = str(entry)
        elif _scope.get().card:
            cwd = Path(row["project_root"])
            roots = (row["project_root"], row["integration_worktree"], row["target_worktree"],
                     str(paths.runs_dir / run_id / "reviews"))
            if not any(root and _inside(root, cwd, raw_path) for root in roots):
                continue
            recorded_path = os.path.abspath(cwd / raw_path.replace("\\", "/"))
        elif workspace_root:
            recorded_path = os.path.abspath(Path(workspace_root) / os.path.expanduser(raw_path))
        elif Path(os.path.expanduser(raw_path)).is_absolute():
            recorded_path = raw_path
        else:
            # A relative read without a declared workspace cannot prove which tree was read.
            continue
        line = json.dumps(
            {"ts": _utc_now_iso(), "tool": tool_name, "path": recorded_path}, ensure_ascii=False
        ) + "\n"
        log_dir = paths.runs_dir / run_id / "tasks" / task_id / f"a{attempt_num}"
        log_path = log_dir / HOST_READ_FILES_NAME
        if _has_reparse_or_symlink_ancestor(log_path, stop_at=paths.runs_dir):
            continue
        log_dir.mkdir(parents=True, exist_ok=True)
        with _session_lock(log_path.with_name(HOST_READ_FILES_NAME + ".lock")):
            with log_path.open("a", encoding="utf-8") as stream:
                stream.write(line)


@_host_hook("post-tool")
def handle_post_tool(payload: dict[str, Any]) -> dict[str, Any]:
    """Track direct core-source edits only while an explicit Oh-Bros turn is active."""
    _record_host_model(payload)
    with suppress(OSError, ValueError, sqlite3.Error):
        _record_native_review_read(payload)
    with suppress(OSError, ValueError):
        if _is_read_tool(payload):
            _sync_read_only_post_tool_session(payload)
            return {}
        workspace_root, source_path = _edit_context(payload)
        if workspace_root is not None or source_path is not None:
            session_path = _session_path(payload, resolve_paths().data_dir)
            if session_path is not None:
                source_fp = _content_fingerprint(source_path) if source_path is not None else None
                with _session_lock(session_path):
                    scope = _scope.get()
                    state = _load_session(session_path, scope.roots[0] if scope.card else workspace_root)
                    if _extract_user_input(payload) is None and state.get("turn_completed") is True:
                        # A text-less PostToolUse belongs to the finished turn: it must never
                        # mutate edit counters, fingerprints, or core_files.
                        step_idx = _step_idx(payload)
                        inv_num = _invocation_num(payload)
                        if _advance_completed_turn_seq(state, inv_num, step_idx):
                            _write_session(session_path, state)
                        return {}
                    synced, _, ignored_stale = _sync_explicit_turn_state(
                        state, payload, allow_late_event=True, allow_turn_switch=False
                    )
                    if ignored_stale:
                        # A stale/late event must never touch counters, baselines, or leaks edits.
                        return {}
                    changed = synced
                    if state.get("explicit_oh_bros") is True:
                        if source_path is not None:
                            core_files = set(state["core_files"])
                            if source_path not in core_files:
                                state["core_files"] = sorted(core_files | {source_path})
                            raw_pre = state.get("preexisting_dirty")
                            if isinstance(raw_pre, dict):
                                base_map = raw_pre.get(workspace_root, {}) if scope.dual else raw_pre
                                base_map.pop(_normalize_root(source_path), None)
                            edit_ws = workspace_root or state.get("workspace_root")
                            if isinstance(edit_ws, str) and edit_ws:
                                raw_ews = state.get("edit_workspaces")
                                ews = [w for w in raw_ews if isinstance(w, str)] if isinstance(raw_ews, list) else []
                                if edit_ws not in ews:
                                    ews.append(edit_ws)
                                state["edit_workspaces"] = ews
                            if source_fp is not None:
                                raw_seen = state.get("seen_dirty_fingerprints")
                                seen_fps = dict(raw_seen) if isinstance(raw_seen, dict) else {}
                                key_root = state.get("workspace_root") or workspace_root
                                fp_key = _fingerprint_key(
                                    source_path, key_root if isinstance(key_root, str) and key_root else None
                                )
                                if scope.card:
                                    fp_key = _normalize_root(source_path)
                                seen_fps[fp_key] = source_fp
                                state["seen_dirty_fingerprints"] = seen_fps
                            state["last_edit_at"] = _utc_now_iso()
                            if scope.card:
                                state.setdefault("workspace_edits", {})[edit_ws] = state["last_edit_at"]
                            state["edit_seq"] = _int_field(state.get("edit_seq")) + 1
                            state["stop_review_blocks"] = 0
                            state["reminded_stop_review"] = False
                            changed = True
                    elif source_path is not None and source_fp is not None:
                        # A normal (non-Oh-Bros) turn's edits become the baseline so a later
                        # explicit `/bros-how` style turn is not falsely blocked by them.
                        raw_pre = state.get("preexisting_dirty")
                        preexisting = dict(raw_pre) if isinstance(raw_pre, dict) else {}
                        preexisting[_normalize_root(source_path)] = source_fp
                        state["preexisting_dirty"] = preexisting
                        changed = True
                    if changed:
                        _write_session(session_path, state)
        else:
            _sync_existing_session_passthrough(payload)
    return {}


def _host_transcript_polling_enabled(paths: OhBrosPaths) -> bool:
    from oh_bros.paths import load_yaml_file

    preferences = load_yaml_file(paths.config_dir / "preferences.yaml")
    budget = preferences.get("context_budget", {})
    if not isinstance(budget, dict):
        return True
    mode = budget.get("mode", "shadow")
    host = budget.get("host")
    # YAML also reads an unquoted "off" as False.
    if mode == "off" or mode is False:
        return False
    return not isinstance(host, dict) or host.get("transcript_polling") is not False


def _bound_run_ids(db_path: Path, workspace_root: str | None, *, conflict: bool = False) -> list[str]:
    """Use the explicit conversation's workspace. Never fall back to global runs."""
    if not workspace_root or not db_path.is_file():
        return []
    with closing(_connect_readonly(db_path)) as conn:
        where, params = _run_filter(conn, workspace_root, purpose="conflict" if conflict else "lookup")
        rows = conn.execute(
            "SELECT run_id FROM runs WHERE status = 'active' AND applied_state != 'applied' "
            f"AND {where} ORDER BY updated_at DESC, run_id", params,
        )
        return [run_id for (run_id,) in rows if _SAFE_RUN_ID_RE.fullmatch(run_id)]


def _checkpoint_anchor(db_path: Path, run_ids: Sequence[str], step: int, runs_dir: Path | None = None) -> str:
    if not run_ids:
        return ""
    message = (
        f"Host context compacted (checkpoint step {step}). Call oh_bros_status(run_id='{run_ids[0]}', view='recovery') "
        "to reload the authoritative contract and active tasks before dispatching or deciding."
    )
    if runs_dir is not None:
        from oh_bros.storage.host_state import _host_state_exists, host_state_rel_ref, inspect_host_state

        run_dir = runs_dir / run_ids[0]
        state, error = inspect_host_state(run_dir)
        with suppress(OSError):
            if (state is not None and state.run_id == run_ids[0]) or (error is not None and _host_state_exists(run_dir)):
                message += f" Host state: {host_state_rel_ref(run_ids[0])}."
    if db_path.is_file():
        with suppress(sqlite3.Error, OSError), closing(_connect_readonly(db_path)) as conn:
            placeholders = ",".join("?" for _ in run_ids)
            rows = conn.execute(
                f"SELECT task_id FROM tasks WHERE run_id IN ({placeholders}) "
                "AND state IN ('running', 'needs_decision') ORDER BY task_id LIMIT 8", run_ids,
            )
            task_ids = [task_id for (task_id,) in rows if _TASK_ID_RE.fullmatch(task_id)]
            if task_ids:
                message += " Active tasks include " + ", ".join(task_ids) + "."
            else:
                count = conn.execute(
                    f"SELECT COUNT(*) FROM tasks WHERE run_id IN ({placeholders}) AND state = 'findings_logged'",
                    run_ids,
                ).fetchone()[0]
                if count:
                    message += f" Closed read-only tasks: {count}."
    for index, run_id in enumerate(run_ids[1:]):
        suffix = (" Other runs include " if index == 0 else ", ") + run_id
        if len(message) + len(suffix) > 600:
            break
        message += suffix
    return message[:600]


def _transcript_tokens(value: Any) -> int | None:
    return value if type(value) is int and value >= 0 else None


def _resolve_host_billing_target(
    paths: OhBrosPaths, *, conversation_id: str, bound_run_ids: Sequence[str],
    event_created_at: str | None = None, host_call_id: str | None = None,
) -> tuple[str | None, str]:
    """Choose a single charge without narrowing the checkpoint broadcast."""
    if not bound_run_ids:
        return None, ""
    candidates = set(bound_run_ids)
    leased: set[str] = set()
    matches: set[str] = set()
    if paths.db_path.is_file():
        ledger = _existing_hook_ledger(paths.db_path, read_only=True)
        if host_call_id:
            previous = ledger.find_host_call_run_id(host_call_id)
            if previous is not None:
                with closing(_connect_readonly(paths.db_path)) as conn:
                    frozen = conn.execute(
                        "SELECT 1 FROM host_usage WHERE run_id=? AND host_call_id=? AND attribution='unattributed'",
                        (previous, host_call_id),
                    ).fetchone()
                if frozen:
                    return previous, "existing_unattributed"
                # Empty attribution preserves the original value in the checked upsert.
                return previous, ""

        owner = conversation_id.strip()
        event_time = None
        with suppress(OverflowError):
            event_time = _parse_utc_dt(event_created_at)
        placeholders = ",".join("?" for _ in bound_run_ids)
        # Retain foreign leases as exclusions for the single-active-run fallback.
        with closing(_connect_readonly(paths.db_path)) as conn:
            leases = conn.execute(
                "SELECT run_id, owner_id = ?, acquired_at, expires_at FROM run_leases "
                f"WHERE run_id IN ({placeholders})", (owner, *bound_run_ids),
            ).fetchall()
        now = datetime.now(timezone.utc)
        for run_id, owned, start, end in leases:
            expires = _parse_utc_dt(end)
            if expires is None:
                continue
            current = now < expires
            acquired = _parse_utc_dt(start)
            in_window = current if event_time is None else acquired is not None and acquired <= event_time <= expires
            if current or in_window:
                leased.add(run_id)
            if owner and owned and in_window:
                matches.add(run_id)
        if len(matches) == 1:
            return next(iter(matches)), "lease"
        if matches:
            return bound_run_ids[0], "unattributed"

        if len(candidates) > 1:
            with closing(_connect_readonly(paths.db_path)) as conn:
                active = dict(conn.execute(
                    "SELECT run_id, MAX(state NOT IN ('accepted','cancelled','failed','findings_logged','superseded')) "
                    f"FROM tasks WHERE run_id IN ({placeholders}) GROUP BY run_id", bound_run_ids,
                ))
            # An empty run has unknown activity. Never narrow on incomplete task coverage.
            if len(active) == len(candidates) and any(active.values()):
                candidates = {run_id for run_id, live in active.items() if live}

    if len(candidates) == 1:
        target = next(iter(candidates))
        # A foreign or out-of-window lease must not become a match via task filtering.
        if target not in leased or target in matches:
            return target, "" if len(bound_run_ids) == 1 else "single_active_run"
    return bound_run_ids[0], "unattributed"


def _poll_host_transcript(
    paths: OhBrosPaths, *, conversation_id: str, transcript_path: str | Path,
    bound_run_ids: Sequence[str], ledger: Any = None, allow_inject: bool = False,
    lock_budget_s: float = _TRANSCRIPT_POLL_LOCK_BUDGET_S,
) -> str | None:
    """Consume complete JSONL records only. Persist counters and digests, never transcript text.

    Bounded by a single monotonic deadline (`<= 1.0s` default lock wait). Marks bound runs
    `pending` before reading, marks `backlog` when unread data exceeds 4 MiB or skips an
    overlong line, and retains the ENTIRE old cursor if any run invalidation fails.
    """
    if not conversation_id.strip() or not transcript_path or not _host_transcript_polling_enabled(paths):
        return None
    from oh_bros.host_usage import (
        _check_usage_lifecycle, antigravity_host_call_id, build_antigravity_host_usage_event, transcript_reasoning,
    )
    from oh_bros.storage.host_context import (
        load_conversation_cursor,
        mark_runs_poll_status,
        record_checkpoint_invalidation,
        record_host_projection_bytes,
        save_conversation_cursor,
    )

    deadline = time.monotonic() + min(max(0.05, float(lock_budget_s)), _TRANSCRIPT_POLL_LOCK_BUDGET_S)
    path = Path(transcript_path)
    try:
        if _is_symlink_or_reparse(path) or not path.is_file():
            return None
        path_sha256 = sha256(str(path.resolve()).encode("utf-8")).hexdigest()
        cursor = load_conversation_cursor(paths, conversation_id)
        with path.open("rb") as stream:
            info = os.fstat(stream.fileno())
            offset = max(0, _int_field(cursor.get("byte_offset")))
            rotated = (
                cursor.get("path_sha256") != path_sha256
                or info.st_size < offset
                or (info.st_ino and info.st_ino != cursor.get("file_ino"))
            )
            if rotated:
                offset = 0
                skipping = False
                last_step = previous_checkpoint = checkpoint = injected = -1
                last_input = 0
            else:
                skipping = cursor.get("skipping_oversized_line") is True
                last_step = _int_field(cursor.get("last_step_index"), -1)
                previous_checkpoint = checkpoint = _int_field(cursor.get("last_checkpoint_step"), -1)
                injected = _int_field(cursor.get("last_injected_checkpoint_step"), -1)
                last_input = _int_field(cursor.get("last_input_total"))
                # Stop can consume the checkpoint before an invocation can inject its anchor.
                if info.st_size == offset and not (
                    allow_inject and bound_run_ids and checkpoint >= 0 and checkpoint > injected
                ):
                    return None
            unread_bytes = max(0, info.st_size - offset)
            # Persist `pending` BEFORE parsing unread bytes so a mid-poll kill forces full text.
            if bound_run_ids and (unread_bytes > 0 or rotated):
                if not mark_runs_poll_status(paths, bound_run_ids, "pending", deadline_monotonic=deadline):
                    return None
            scan_budget = _TRANSCRIPT_POLL_SKIP_LIMIT_BYTES
            chunk = b""
            while offset < info.st_size:
                if skipping:
                    if scan_budget <= 0:
                        break
                    stream.seek(offset)
                    buffer = stream.read(min(info.st_size - offset, scan_budget, 65536))
                    if not buffer:
                        break
                    scan_budget -= len(buffer)
                    newline = buffer.find(b"\n")
                    if newline != -1:
                        offset += newline + 1
                        skipping = False
                    else:
                        offset += len(buffer)
                    continue
                stream.seek(offset)
                chunk = stream.read(min(info.st_size - offset, _TRANSCRIPT_POLL_CHUNK_BYTES))
                if not chunk:
                    break
                if b"\n" not in chunk and len(chunk) == _TRANSCRIPT_POLL_CHUNK_BYTES:
                    offset += len(chunk)
                    scan_budget = max(0, scan_budget - len(chunk))
                    skipping = True
                    chunk = b""
                    continue
                break
    except (OSError, ValueError, RuntimeError):
        return None

    retry_from: tuple[int, int, int, int] | None = None
    write_usage = None
    usage_v2 = None
    complete_bytes = 0
    records = BytesIO(chunk)
    for line in records:
        if not line.endswith(b"\n"):
            break
        complete_bytes = records.tell()
        try:
            event = json.loads(line)
        except (ValueError, RecursionError):
            continue
        if not isinstance(event, dict):
            continue
        step = _int_field(event.get("step_index"), -1)
        if step < 0:
            continue
        step_before = last_step
        last_step = max(last_step, step)
        event_type = event.get("type")
        if event_type not in ("PLANNER_RESPONSE", "CHECKPOINT"):
            continue
        inputs = _transcript_tokens(event.get("input_tokens"))
        cached = _transcript_tokens(event.get("cache_read_tokens"))
        outputs = _transcript_tokens(event.get("output_tokens"))
        if bound_run_ids and retry_from is None and (inputs is not None or cached is not None or outputs is not None):
            created_at = event.get("created_at")
            if not isinstance(created_at, str):
                created_at = ""
            try:
                if write_usage is None:
                    from oh_bros.storage.sqlite_ledger import Ledger

                    if ledger is None:
                        ledger = Ledger(paths.db_path)
                    # Some lightweight writers fabricate arbitrary methods on attribute lookup.
                    checked = None
                    if isinstance(ledger, Ledger) or "record_host_usage_checked" in dir(ledger):
                        checked = getattr(ledger, "record_host_usage_checked", None)
                    write_usage = checked if callable(checked) else ledger.record_host_usage
                host_call_id = antigravity_host_call_id(conversation_id, step, created_at, event_type)
                target, attribution = _resolve_host_billing_target(
                    paths, conversation_id=conversation_id, bound_run_ids=bound_run_ids,
                    event_created_at=created_at, host_call_id=host_call_id,
                )
                if target is not None and attribution != "existing_unattributed":
                    status = write_usage(
                        target, host_call_id, attribution=attribution,
                        input_tokens=inputs, cached_input_tokens=cached, output_tokens=outputs,
                        source="antigravity_checkpoint" if event_type == "CHECKPOINT" else "antigravity_transcript",
                    )
                    rejected = isinstance(status, dict) and (
                        status.get("recorded") is False or status.get("conflict") is True
                    )
                    if (not rejected and attribution != "unattributed" and inputs is not None
                            and cached is not None and outputs is not None
                            and callable(getattr(ledger, "record_usage_event_with_watermark", None))):
                        if usage_v2 is None:
                            from oh_bros.contracts import load_perf_rollout_config

                            usage_v2 = load_perf_rollout_config(paths).usage_v2
                        if usage_v2:
                            get_run = getattr(ledger, "get_run", None)
                            run = get_run(target) if callable(get_run) else None
                            lifecycle_id = (run or {}).get("lifecycle_id") or target
                            if isinstance(ledger, Ledger):
                                _check_usage_lifecycle(ledger, target, lifecycle_id)
                            ledger.record_usage_event_with_watermark(build_antigravity_host_usage_event(
                                run_id=target, lifecycle_id=lifecycle_id,
                                conversation_id=conversation_id, step_index=step, host_call_id=host_call_id,
                                input_tokens=inputs, cached_input_tokens=cached, output_tokens=outputs,
                                reasoning_output_tokens=transcript_reasoning(event.get("thinking_tokens"), outputs),
                            ))
            except sqlite3.OperationalError:
                # Don't wait for a busy ledger on every row. Retry from this line with its original cursor baseline.
                retry_from = (complete_bytes - len(line), last_input, step_before, checkpoint)
            except Exception:
                # Telemetry failure must not prevent checkpoint recovery.
                pass

        if event_type == "CHECKPOINT":
            if step >= checkpoint:
                checkpoint = step
                last_input = 0
        else:
            total = (inputs or 0) + (cached or 0)
            if step > checkpoint and last_input >= 50_000 and 0 < total * 5 < last_input * 2:
                checkpoint = step
            if total > 0:
                last_input = total

    message = None
    if bound_run_ids and checkpoint > previous_checkpoint:
        invalidation_ok = record_checkpoint_invalidation(
            paths, conversation_id, checkpoint, bound_run_ids, deadline_monotonic=deadline
        )
        if not invalidation_ok:
            # Any single run failure MUST retain the ENTIRE old conversation cursor untouched
            # (never advancing offset, last_step_index, last_checkpoint_step, or injected step).
            return None
    if not bound_run_ids:
        injected = max(injected, checkpoint)
    elif allow_inject and checkpoint >= 0 and checkpoint > injected:
        injected = checkpoint
        message = _checkpoint_anchor(paths.db_path, bound_run_ids, checkpoint, paths.runs_dir)
        record_host_projection_bytes(
            paths, bound_run_ids[0], channel="hook_inject", byte_count=len(message.encode("utf-8")),
        )
    if retry_from is not None:
        complete_bytes, last_input, last_step, checkpoint = retry_from
    final_offset = offset + complete_bytes
    still_behind = skipping or (info.st_size - final_offset > _TRANSCRIPT_POLL_CHUNK_BYTES) or retry_from is not None
    if bound_run_ids:
        target_status = "backlog" if still_behind else "ok"
        if not mark_runs_poll_status(paths, bound_run_ids, target_status, deadline_monotonic=deadline):
            return None
    save_conversation_cursor(
        paths,
        conversation_id,
        {
            "path_sha256": path_sha256,
            "file_ino": info.st_ino,
            "file_size": info.st_size,
            "byte_offset": final_offset,
            "last_step_index": last_step,
            "last_checkpoint_step": checkpoint,
            "last_injected_checkpoint_step": injected,
            "last_input_total": last_input,
            **({"skipping_oversized_line": True} if skipping else {}),
            **({"poll_status": "backlog"} if still_behind else {}),
        },
        deadline_monotonic=deadline,
    )
    return message


def _transcript_session_payload(payload: dict[str, Any]) -> dict[str, Any]:
    if not payload.get("conversationId") and (payload.get("transcriptPath") or payload.get("transcript_path")):
        return {**payload, "conversationId": payload.get("conversation_id")}
    return payload


def _poll_hook_transcript(
    paths: OhBrosPaths, payload: dict[str, Any], state: dict[str, Any], *, allow_inject: bool,
) -> str | None:
    transcript_path = payload.get("transcriptPath") or payload.get("transcript_path")
    conversation_id = payload.get("conversationId")
    if not isinstance(transcript_path, (str, Path)) or not transcript_path:
        return None
    if not isinstance(conversation_id, str) or not conversation_id.strip():
        return None
    with suppress(Exception):
        return _poll_host_transcript(
            paths, conversation_id=conversation_id, transcript_path=transcript_path,
            bound_run_ids=_bound_run_ids(paths.db_path, state.get("workspace_root")), allow_inject=allow_inject,
        )
    return None


def _check_intent_revision_steps(
    paths: OhBrosPaths, bound_run_ids: Sequence[str], state: dict[str, Any],
) -> tuple[list[dict[str, Any]], bool]:
    if not bound_run_ids or not paths.db_path.is_file():
        return [], False
    try:
        with closing(_connect_readonly(paths.db_path)) as conn:
            placeholders = ",".join("?" for _ in bound_run_ids)
            rows = conn.execute(
                "SELECT run_id, intent_revision, effective_objective_sha256 FROM runs "
                f"WHERE run_id IN ({placeholders})", bound_run_ids,
            )
            revisions = {run_id: _int_field(revision) for run_id, revision, _ in rows}
    except sqlite3.OperationalError:
        return [], False  # Older ledgers may not have intent columns yet.

    seen = state.get("seen_intent_revs")
    updates: dict[str, int] = {}
    steps: list[dict[str, Any]] = []
    for run_id in bound_run_ids:
        cur_rev = revisions.get(run_id, 0)
        prev_rev = _int_field(seen.get(run_id)) if isinstance(seen, dict) else 0
        if cur_rev <= 0 or cur_rev <= prev_rev:
            continue
        from oh_bros.storage.host_context import read_intent_log, record_host_projection_bytes
        from oh_bros.storage.live_state import redact_sensitive_text

        entries = read_intent_log(paths.runs_dir / run_id, after_rev=prev_rev, max_rev=cur_rev)
        summaries = []
        for entry in entries[-3:]:
            line = f"v{entry.get('rev')} [{entry.get('action')}]: {entry.get('text', '')}"
            summaries.append(" ".join(redact_sensitive_text(line).split())[:120])
        header = f"[Intent Updated v{prev_rev} -> v{cur_rev}] run_id='{run_id}'. "
        reload_hint = f" Call oh_bros_status(run_id='{run_id}', view='recovery') to reload the latest contract."
        summary = " | ".join(summaries)[:600 - len(header) - len(reload_hint)]
        message = header + summary + reload_hint
        steps.append({"systemMessage": {"systemMessage": message}})
        record_host_projection_bytes(paths, run_id, channel="hook_inject", byte_count=len(message.encode("utf-8")))
        updates[run_id] = cur_rev

    if updates:
        retained = {key: value for key, value in seen.items() if key not in updates} if isinstance(seen, dict) else {}
        retained.update(updates)
        state["seen_intent_revs"] = dict(list(retained.items())[-64:])
    return steps, bool(updates)


def _check_run_lease_conflict_steps(
    paths: OhBrosPaths, *, conversation_id: str, bound_run_ids: Sequence[str], state: dict[str, Any],
) -> tuple[list[dict[str, Any]], bool]:
    conversation_id = conversation_id.strip()
    if not conversation_id or not bound_run_ids or not paths.db_path.is_file():
        return [], False
    try:
        with closing(_connect_readonly(paths.db_path)) as conn:
            placeholders = ",".join("?" for _ in bound_run_ids)
            rows = conn.execute(
                "SELECT run_id, owner_id, holder_kind, acquired_at, expires_at FROM run_leases "
                f"WHERE run_id IN ({placeholders})", bound_run_ids,
            )
            leases = {row[0]: row for row in rows}
    except sqlite3.OperationalError:
        return [], False  # Older ledgers may not have run_leases yet.
    if not leases:
        return [], False

    from oh_bros.storage.host_context import record_host_projection_bytes
    from oh_bros.storage.live_state import redact_sensitive_text

    def compact(value: str, limit: int) -> str:
        text = redact_sensitive_text(value)
        return "".join(char if char.isprintable() else " " for char in text[:limit])

    stored = state.get("lease_conflict_keys")
    seen = [key for key in stored if isinstance(key, str)][-32:] if isinstance(stored, list) else []
    steps: list[dict[str, Any]] = []
    now = datetime.now(timezone.utc)
    for run_id in bound_run_ids:
        if run_id not in leases:
            continue
        _, owner_id, holder_kind, acquired_at, expires_at = leases[run_id]
        owner_id = str(owner_id).strip()
        if owner_id == conversation_id:
            continue
        try:
            expires_dt = _parse_utc_dt(expires_at)
        except OverflowError:  # An offset can push a boundary date outside the UTC range.
            continue
        if expires_dt is None or expires_dt <= now:
            continue
        # Heartbeat renewals change expires_at, but preserve the acquisition.
        key = f"{run_id}|{owner_id}|{acquired_at}"
        if key in seen:
            continue
        seen.append(key)

        # Bound each field separately so long identifiers cannot displace the advice.
        message = (
            f"[Run Lease Conflict] run_id={compact(run_id, 128)} owner_id={compact(owner_id, 48)} "
            f"holder_kind={compact(str(holder_kind), 8)} expires_at={compact(expires_at.strip(), 32)}. "
            "Do not dispatch overlapping writes until expiry, release or explicit takeover "
            "(force=True with takeover_reason)."
        )
        steps.append({"systemMessage": {"systemMessage": message}})
        with suppress(OSError, ValueError):
            record_host_projection_bytes(paths, run_id, channel="hook_inject", byte_count=len(message.encode("utf-8")))

    if steps:
        state["lease_conflict_keys"] = seen[-32:]
    return steps, bool(steps)


def _ensure_recovery_file(paths: OhBrosPaths, run_id: str) -> None:
    from oh_bros.storage.checkpoint import load_runtime_checkpoint_readonly
    from oh_bros.storage.mission_view import recovery_view_path, write_recovery_view_file

    run_dir = paths.runs_dir / run_id
    path = recovery_view_path(run_dir)
    if not paths.db_path.is_file() or path.is_file():
        return
    with closing(_connect_readonly(paths.db_path)) as conn:
        conn.row_factory = sqlite3.Row
        run = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        if run is None:
            return
        tasks = [dict(row) for row in conn.execute("SELECT * FROM tasks WHERE run_id = ?", (run_id,))]
    if not path.exists():
        write_recovery_view_file(
            run_dir, run=dict(run), tasks=tasks, runtime_checkpoint=load_runtime_checkpoint_readonly(run_dir),
        )


def _host_pressure_hint_step(
    paths: OhBrosPaths, *, conversation_id: str, bound_run_ids: Sequence[str], turn_seq: int, state: dict[str, Any],
) -> tuple[dict[str, Any] | None, bool]:
    if not conversation_id.strip() or not bound_run_ids:
        return None, False
    from oh_bros.storage.host_context import load_conversation_cursor

    cursor = load_conversation_cursor(paths, conversation_id)
    last_input = _int_field(cursor.get("last_input_total"))
    if last_input <= 0:
        return None, False
    from oh_bros.contracts import load_context_budget_config
    from oh_bros.execution.context_budget import evaluate_host_pressure_band

    cfg = load_context_budget_config(paths)
    band = evaluate_host_pressure_band(cfg, last_input_total=last_input)
    if band is None:
        return None, False
    run_id = bound_run_ids[0]
    dedup_key = f"{conversation_id}|{run_id}|{turn_seq}|{band}"
    raw_keys = state.get("pressure_hint_keys")
    keys = [key for key in raw_keys if isinstance(key, str)] if isinstance(raw_keys, list) else []
    if dedup_key in keys:
        return None, False

    ceiling = cfg.host.compact_ceiling_tokens
    user_markdown = (
        f"Host context **{band}** at {round(100 * last_input / ceiling)}% ({last_input} / {ceiling} tokens). "
        f"Use `/compact`, then `oh_bros_status(run_id='{run_id}', view='recovery')`."
    )
    if band == "high":
        with suppress(Exception):
            _ensure_recovery_file(paths, run_id)
        user_markdown += (
            f" At a wave boundary, start a fresh conversation with `/bros-orchestrate` and `run_id={run_id}`. "
            f"Recovery file `runs/{run_id}/context/recovery.v1.md`."
        )
    keys.append(dedup_key)
    state["pressure_hint_keys"] = keys[-32:]
    return {"systemMessage": {"systemMessage": "", "metadata": {"user_markdown": user_markdown}}}, True


@_host_hook("pre-invocation")
def handle_pre_invocation(payload: dict[str, Any]) -> dict[str, Any]:
    """Sync the current turn; inject roster/delegation hints ONLY in explicit Oh-Bros turns."""
    payload = _transcript_session_payload(payload)
    _record_host_model(payload)
    with suppress(OSError, ValueError, sqlite3.Error):
        paths = resolve_paths()
        session_path = _session_path(payload, paths.data_dir)
        if session_path is None:
            return {}

        trusted_subagent = _is_trusted_subagent(payload)
        has_token = _has_oh_bros_task_token(payload)
        pending_input = _extract_user_input(payload)
        pending_explicit = pending_input is not None and (_scope.get().dual or _has_explicit_oh_bros_command(pending_input))
        inv_num = _invocation_num(payload)
        step_idx = _step_idx(payload)

        if not session_path.exists() and not trusted_subagent and not pending_explicit:
            # Ordinary conversation before SessionStart: never create a session file (or .lock)
            # just because PreInvocation fired.
            return {}

        is_subagent = False
        explicit_now = False
        ws_root: str | None = None
        needs_baseline = False
        pre_turn_seq = 0
        pre_edit_seq = 0
        pre_completed_seq = 0
        expected_turn_seq = 0
        with _session_lock(session_path):
            existed = session_path.exists()
            state = _load_session(session_path, _workspace_root(payload))
            if pending_input is None and state.get("turn_completed") is True:
                # A text-less PreInvocation after a finished turn is not a new turn: never inject
                # roster/Player-Coach context into it. It may still publish an out-of-order counter
                # it advances above the finished turn's snapshotted floors (`completed_max_*`),
                # matching `_sync_existing_session_passthrough`, `_current_turn_is_explicit`,
                # `handle_post_tool`, and `handle_stop`; the staleness check below would drop it.
                if _advance_completed_turn_seq(state, inv_num, step_idx):
                    _write_session(session_path, state)
                return {}
            if _is_stale_invocation(state, inv_num, pending_input, step_idx=step_idx):
                # An older or replayed invocation already lost the race: never let it clobber
                # the newer turn or steal its binding/counters.
                return {}
            changed = trusted_subagent and _remember_subagent(state, payload)
            raw_ws_root = state.get("workspace_root")
            ws_root = raw_ws_root if isinstance(raw_ws_root, str) and raw_ws_root else None
            # A new explicit turn must re-baseline the workspace OUT OF LOCK. This includes a
            # brand-new session whose explicit PreInvocation arrives before SessionStart.
            baseline_candidate = _turn_needs_baseline_snapshot(state, payload) or (
                pending_explicit and (not existed or state.get("dirty_snapshotted") is not True)
            )
            needs_baseline = bool(
                baseline_candidate and not _scope.get().running
                and ws_root
                and (_scope.get().dual or _root_supports_dirty_scan(Path(ws_root), allow_p4=True))
            )
            if needs_baseline:
                pre_turn_seq = _int_field(state.get("turn_seq"))
                pre_edit_seq = _int_field(state.get("edit_seq"))
                pre_completed_seq = _int_field(state.get("completed_seq"))
                if changed:
                    _write_session(session_path, state)
            else:
                strictly_newer_inv = (
                    (inv_num is not None and inv_num > _int_field(state.get("max_invocation_num"), -1))
                    or (
                        inv_num is None
                        and step_idx is not None
                        and step_idx > _int_field(state.get("max_step_idx"), -1)
                    )
                )
                before_turn_seq = _int_field(state.get("turn_seq"))
                synced, _, ignored_stale = _sync_explicit_turn_state(
                    state,
                    payload,
                    consume_completed=True,
                    allow_rebind_archived=strictly_newer_inv
                    or _is_current_dispatch_prompt(state, inv_num, step_idx, pending_input),
                )
                if ignored_stale:
                    return {}
                new_turn_opened = _int_field(state.get("turn_seq")) != before_turn_seq
                changed = changed or synced
                if _record_max_invocation(state, inv_num, bind_equal=new_turn_opened):
                    changed = True
                if changed:
                    _write_session(session_path, state)
            is_subagent = state.get("is_subagent") is True
            explicit_now = state.get("explicit_oh_bros") is True
            expected_turn_seq = _int_field(state.get("turn_seq"))

        if needs_baseline and ws_root:
            snapshot, scan_ok = _dirty_snapshot(ws_root)
            raced_turn = False
            for attempt in range(2):
                retry = False
                with _session_lock(session_path):
                    state = _read_session(session_path)
                    if _int_field(state.get("completed_seq")) != pre_completed_seq:
                        # Only bail if THIS prompt (or an unbound initial turn) completed mid-scan.
                        # When an older Turn A completed right as a distinct new Turn B started
                        # scanning, Turn B must still proceed and open cleanly.
                        same_completed_turn = state.get("turn_completed") is True and (
                            state.get("explicit_turn_hash") is None
                            or (
                                pending_input is not None
                                and _turn_hash(pending_input) == state.get("explicit_turn_hash")
                            )
                        )
                        if same_completed_turn:
                            return {}
                    if _int_field(state.get("turn_seq")) != pre_turn_seq:
                        # Another turn committed while the out-of-lock dirty scan ran.
                        raced_turn = True
                        break
                    if _is_stale_invocation(state, inv_num, pending_input, step_idx=step_idx):
                        return {}
                    same_edit_seq = _int_field(state.get("edit_seq")) == pre_edit_seq
                    if attempt == 0 and not same_edit_seq:
                        # A text-less PostToolUse raced during the scan. Do not publish a partial
                        # baseline and do not sync yet: retry the scan ONCE with a fresh fence.
                        pre_edit_seq = _int_field(state.get("edit_seq"))
                        retry = True
                    else:
                        strictly_newer_inv = (
                            (inv_num is not None and inv_num > _int_field(state.get("max_invocation_num"), -1))
                            or (
                                inv_num is None
                                and step_idx is not None
                                and step_idx > _int_field(state.get("max_step_idx"), -1)
                            )
                        )
                        before_turn_seq = _int_field(state.get("turn_seq"))
                        synced, _, ignored_stale = _sync_explicit_turn_state(
                            state,
                            payload,
                            consume_completed=True,
                            allow_rebind_archived=strictly_newer_inv
                            or _is_current_dispatch_prompt(state, inv_num, step_idx, pending_input),
                        )
                        if ignored_stale:
                            return {}
                        new_turn_opened = _int_field(state.get("turn_seq")) != before_turn_seq
                        changed = synced
                        if _record_max_invocation(state, inv_num, bind_equal=new_turn_opened):
                            changed = True
                        if same_edit_seq and scan_ok and new_turn_opened:
                            # ONLY a newly opened turn may publish this scan. A paused explicit
                            # PreInvocation that a text-less dispatch activated mid-scan binds the
                            # dispatch turn without bumping `turn_seq`; shell edits made after that
                            # activation are turn edits, never `preexisting_dirty`.
                            # REPLACE (never merge) so fingerprints of files cleaned since the last
                            # turn can never mask fresh edits to the same content.
                            state["preexisting_dirty"] = snapshot
                            state["dirty_snapshotted"] = True
                            changed = True
                        if changed:
                            _write_session(session_path, state)
                        is_subagent = state.get("is_subagent") is True
                        explicit_now = state.get("explicit_oh_bros") is True
                        expected_turn_seq = _int_field(state.get("turn_seq"))
                if not retry:
                    break
                snapshot, scan_ok = _dirty_snapshot(ws_root)
            if raced_turn:
                with _session_lock(session_path):
                    state = _read_session(session_path)
                    if _is_stale_invocation(state, inv_num, pending_input, step_idx=step_idx):
                        return {}
                    strictly_newer = (
                        (inv_num is not None and inv_num > _int_field(state.get("max_invocation_num"), -1))
                        or (
                            inv_num is None
                            and step_idx is not None
                            and step_idx > _int_field(state.get("max_step_idx"), -1)
                        )
                    )
                    if strictly_newer or _is_current_dispatch_prompt(state, inv_num, step_idx, pending_input):
                        # Only a strictly newer invocation may reopen the turn after a race, or the
                        # same turn's own prompt delivery may bind the dispatch it opened; publish
                        # this turn's baseline too so the newer turn starts from a clean baseline.
                        before_turn_seq = _int_field(state.get("turn_seq"))
                        synced, _, ignored_stale = _sync_explicit_turn_state(
                            state, payload, consume_completed=True, allow_rebind_archived=True
                        )
                        if ignored_stale:
                            return {}
                        changed = synced
                        new_turn_opened = _int_field(state.get("turn_seq")) != before_turn_seq
                        if scan_ok and new_turn_opened:
                            # ONLY a newly opened turn gets this baseline. An overlapping invocation
                            # for the SAME already-open turn must never absorb post-activation shell
                            # edits into `preexisting_dirty`.
                            state["preexisting_dirty"] = snapshot
                            state["dirty_snapshotted"] = True
                            changed = True
                        if _record_max_invocation(state, inv_num, bind_equal=new_turn_opened):
                            changed = True
                        if changed:
                            _write_session(session_path, state)
                    elif (
                        pending_input is None
                        or _turn_hash(pending_input) != state.get("explicit_turn_hash")
                        or state.get("explicit_oh_bros") is not True
                        or state.get("turn_completed") is True
                    ):
                        # Another PreInvocation already published a different turn. Never clobber
                        # its turn hash, counters, baseline, or edit counters with this stale race.
                        return {}
                    is_subagent = state.get("is_subagent") is True
                    explicit_now = state.get("explicit_oh_bros") is True
                    expected_turn_seq = _int_field(state.get("turn_seq"))

        if is_subagent or not explicit_now:
            return {}

        steps: list[dict[str, Any]] = []
        with _session_lock(session_path):
            state = _read_session(session_path)
            # Never trust pre-lock booleans: a racing hook may have ended/flipped this turn.
            if (
                state.get("is_subagent") is True
                or state.get("explicit_oh_bros") is not True
                or _int_field(state.get("turn_seq")) != expected_turn_seq
                or state.get("turn_completed") is True
            ):
                return {}
            changed = False

            if not has_token and not state.get("roster_announced"):
                roster_msg: str | None = None
                with suppress(OSError, sqlite3.Error, ValueError):
                    roster_msg = _read_cached_roster(paths.db_path)
                if roster_msg:
                    state["roster_announced"] = True
                    changed = True
                    steps.append({"systemMessage": {"systemMessage": roster_msg}})

            turn_started_at = state.get("turn_started_at")
            if not isinstance(turn_started_at, str) or not turn_started_at:
                turn_started_at = state["started_at"]

            if len(state["core_files"]) >= 3 and not state.get("reminded_delegate"):
                has_ext: bool | None
                try:
                    has_ext = _has_external_task(
                        paths.db_path,
                        "tasks.created_at >= ?",
                        (turn_started_at,),
                        state.get("workspace_root"),
                    )
                except (OSError, sqlite3.Error, ValueError):
                    has_ext = None
                if has_ext is False:
                    state["reminded_delegate"] = True
                    changed = True
                    steps.append(
                        {
                            "systemMessage": {
                                "systemMessage": (
                                    "[Oh-Bros Player-Coach Reminder] You've edited at least three core source files "
                                    "directly in this conversation. Consider delegating the next substantial change "
                                    "through `oh_bros_prepare` with a focused `write_scope`."
                                )
                            }
                        }
                    )

            poll_state_snapshot = dict(state)
            if not has_token:
                with suppress(OSError, ValueError, sqlite3.Error):
                    bound_run_ids = _bound_run_ids(paths.db_path, state.get("workspace_root"))
                    intent_steps, intent_changed = _check_intent_revision_steps(paths, bound_run_ids, state)
                    steps.extend(intent_steps)
                    changed |= intent_changed
                    if not _scope.get().running:
                        lease_steps, lease_changed = _check_run_lease_conflict_steps(
                            paths, conversation_id=_scope.get().owner,
                            bound_run_ids=_bound_run_ids(paths.db_path, state.get("workspace_root"), conflict=True),
                            state=state,
                        )
                        steps.extend(lease_steps)
                        changed |= lease_changed
                    hint, hint_changed = _host_pressure_hint_step(
                        paths, conversation_id=str(payload.get("conversationId") or ""),
                        bound_run_ids=bound_run_ids, turn_seq=expected_turn_seq, state=state,
                    )
                    if hint:
                        steps.append(hint)
                    changed |= hint_changed
            if changed:
                _write_session(session_path, state)

        # Transcript poll runs strictly OUT of `_session_lock` under `<= 1.0s` monotonic budget.
        anchor = _poll_hook_transcript(paths, payload, poll_state_snapshot, allow_inject=True)
        if anchor:
            steps.append({"systemMessage": {"systemMessage": anchor}})

        if steps:
            return {"injectSteps": steps}
    return {}


# ── 5A: Bounded Stop Hook helpers (out-of-lock diff + strict review check) ───


def _prepared_task_ids(db_path: Path, workspace_root: str | None, started_at: str | None = None) -> list[str]:
    condition = "tasks.state = 'prepared'"
    parameters: tuple[str, ...] = ()
    if started_at is not None and not _scope.get().running:
        condition += " AND tasks.created_at >= ?"
        parameters = (started_at,)
    return _external_task_ids(db_path, condition, parameters, workspace_root)


def _safe_prepared_task_ids(db_path: Path, workspace_root: str | None, started_at: str | None = None) -> list[str]:
    try:
        return _prepared_task_ids(db_path, workspace_root, started_at)
    except (OSError, ValueError, sqlite3.Error):
        return []


def _pending_reminder(task_ids: list[str]) -> dict[str, Any]:
    if not task_ids:
        return {"decision": "allow"}
    ids = ", ".join(task_ids[:5])
    if len(task_ids) > 5:
        ids += f" (and {len(task_ids) - 5} more)"
    return {
        "decision": "continue",
        "reason": f"Oh-Bros has prepared tasks not yet executed: {ids}. Run `oh-bros exec <task_id>` or cancel them via `oh_bros_decide`.",
    }


def _run_git_stop(
    cwd: Path, args: list[str], *, stdin_text: str | None = None
) -> subprocess.CompletedProcess[str]:
    if sys.platform == "win32":
        return subprocess.run(
            ["git", *args],
            cwd=str(cwd),
            input=stdin_text,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=_STOP_GIT_TIMEOUT_S,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
    result: subprocess.CompletedProcess[bytes] = subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        input=stdin_text.encode("utf-8") if stdin_text is not None else None,
        capture_output=True,
        timeout=_STOP_GIT_TIMEOUT_S,
    )
    return subprocess.CompletedProcess(
        result.args,
        result.returncode,
        os.fsdecode(result.stdout),
        os.fsdecode(result.stderr),
    )


def _count_text_lines_in_file(path: Path, *, max_lines: int | None = None) -> int:
    """Count text lines in O(1) memory, optionally stopping as soon as `max_lines` is provable.

    A cap on bytes scanned bounds the work for a huge single-line file with no newline: once either the
    line cap or the byte cap is reached the answer is clamped to `max_lines` (callers only need `> 50`).
    """
    try:
        st = os.lstat(path)
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            return 0
        if sys.platform == "win32" and (getattr(st, "st_file_attributes", 0) & 0x0400):
            return 0
        line_count = 0
        total_bytes = 0
        last_byte = b""
        with path.open("rb") as stream:
            chunk = stream.read(_LINE_COUNT_FIRST_CHUNK)
            if not chunk or b"\x00" in chunk:
                return 0
            while chunk:
                total_bytes += len(chunk)
                line_count += chunk.count(b"\n")
                last_byte = chunk[-1:]
                if max_lines is not None and (
                    line_count >= max_lines or total_bytes >= _LINE_COUNT_SCAN_CAP
                ):
                    return max_lines
                chunk = stream.read(_LINE_COUNT_CHUNK)
    except OSError:
        return 0
    if not last_byte:
        return 0
    return line_count if last_byte == b"\n" else line_count + 1


def _count_git_changed_lines(
    core_files: list[str],
    workspace_root: str | None,
    repo_top: Path | None = None,
) -> int:
    """Count tracked diff lines + untracked text lines for `core_files` outside `_session_lock`.

    `repo_top` may be supplied when the caller already resolved the Git top-level (Stop fast path),
    avoiding a redundant `git rev-parse --show-toplevel`.
    """
    if workspace_root:
        try:
            root = Path(workspace_root)
            if card := _isolation_card(root):
                counts = _scope.get().isolation_counts
                if counts is None:
                    counts = {_normalize_root(k): v for k, v in _isolation_delta(root, card).items()}
                return sum(counts.get(_normalize_root(p), 0) for p in core_files)
        except _HOOK_ERRORS:
            return _STOP_FAST_PATH_LINE_LIMIT + 1
    if not core_files:
        return 0
    if repo_top is None:
        probe_dir: Path | None = None
        if workspace_root:
            candidate = Path(workspace_root)
            if candidate.is_dir():
                probe_dir = candidate
        if probe_dir is None:
            first_parent = Path(core_files[0]).parent
            if first_parent.is_dir():
                probe_dir = first_parent
        if probe_dir is None:
            return 0
        if not _is_git_workspace(probe_dir):
            return _count_p4_changed_lines(
                core_files, probe_dir, confirmed_p4=_root_supports_dirty_scan(probe_dir, allow_p4=True),
            )

        try:
            top_res = _run_git_stop(probe_dir, ["rev-parse", "--show-toplevel"])
        except (OSError, subprocess.SubprocessError):
            # Broken Git inside a Git workspace must fail closed; a genuine non-Git workspace stays 0.
            return _STOP_FAST_PATH_LINE_LIMIT + 1 if _is_git_workspace(probe_dir) else 0
        if top_res.returncode != 0 or not top_res.stdout.strip():
            return _STOP_FAST_PATH_LINE_LIMIT + 1 if _is_git_workspace(probe_dir) else 0

        repo_top = Path(top_res.stdout.strip())

    repo_top_real = os.path.realpath(str(repo_top))
    repo_top_norm = os.path.normcase(repo_top_real)

    pathspecs: list[str] = []
    seen_specs: set[str] = set()
    for raw_file in core_files:
        if len(pathspecs) >= _STOP_MAX_PATHSPECS:
            break
        try:
            abs_file = os.path.abspath(raw_file)
            # Never follow a symlink at the leaf: a tracked file replaced by a link must be diffed at
            # its OWN path, not silently re-pointed at an unchanged in-repo target.
            leaf = os.path.join(os.path.realpath(os.path.dirname(abs_file)), os.path.basename(abs_file))
            file_norm = os.path.normcase(leaf)
            if os.path.commonpath([file_norm, repo_top_norm]) != repo_top_norm:
                continue
            rel = os.path.relpath(leaf, repo_top_real)
            if os.name == "nt":
                rel = rel.replace("\\", "/")
            if not rel or rel in (".", "..") or rel.startswith("../"):
                continue
        except (OSError, ValueError):
            continue
        key = os.path.normcase(rel)
        if key not in seen_specs:
            seen_specs.add(key)
            pathspecs.append(rel)

    if not pathspecs:
        return 0

    diff_args = [
        "--literal-pathspecs", "-c", "core.quotePath=false",
        "diff", "--numstat", "-z", "--ignore-cr-at-eol", "--no-renames",
    ]
    stop_floor = _STOP_FAST_PATH_LINE_LIMIT + 1
    try:
        diff_res = _run_git_stop(repo_top, [*diff_args, "HEAD", "--", *pathspecs])
    except (OSError, subprocess.SubprocessError):
        # A failed diff on a large tracked deletion must still trip review (`> 50`), never report 1.
        return stop_floor
    if diff_res.returncode != 0:
        try:
            head_res = _run_git_stop(repo_top, ["rev-parse", "--verify", "--quiet", "HEAD"])
            sym_res = _run_git_stop(repo_top, ["symbolic-ref", "-q", "HEAD"])
        except (OSError, subprocess.SubprocessError):
            return stop_floor
        if head_res.returncode != 1 or sym_res.returncode != 0:
            # Committed repo or corrupt metadata: fail closed with the stop floor, no file rescan.
            return stop_floor
        # Genuine unborn HEAD: symbolically on a branch that does not resolve to a commit yet.
        try:
            empty_tree_res = _run_git_stop(
                repo_top, ["hash-object", "-t", "tree", "--stdin"], stdin_text=""
            )
            empty_tree = (empty_tree_res.stdout or "").strip()
            if empty_tree_res.returncode != 0 or not empty_tree:
                return stop_floor
            diff_res = _run_git_stop(repo_top, [*diff_args, empty_tree, "--", *pathspecs])
        except (OSError, subprocess.SubprocessError):
            return stop_floor
        if diff_res.returncode != 0:
            return stop_floor

    total_lines = 0
    for rec in (diff_res.stdout or "").split("\0"):
        if not rec:
            continue
        parts = rec.split("\t", 2)
        if len(parts) != 3:
            continue
        added, removed, _fname = parts
        if added == "-" or removed == "-":
            continue
        if added.isdigit():
            total_lines += int(added)
        if removed.isdigit():
            total_lines += int(removed)

    try:
        tracked_res = _run_git_stop(
            repo_top,
            ["--literal-pathspecs", "-c", "core.quotePath=false", "ls-files", "-z", "--", *pathspecs],
        )
    except (OSError, subprocess.SubprocessError):
        tracked_res = None

    if tracked_res is not None and tracked_res.returncode == 0:
        tracked_set = {
            os.path.normcase(p.replace("\\", "/") if os.name == "nt" else p)
            for p in (tracked_res.stdout or "").split("\0")
            if p
        }
        for rel in pathspecs:
            if os.path.normcase(rel) not in tracked_set:
                total_lines += _count_text_lines_in_file(repo_top / rel, max_lines=stop_floor)
    else:
        # `git ls-files` failed: never skip untracked files, fail closed with the larger count.
        total_lines = max(total_lines, stop_floor)

    return total_lines


def _is_git_workspace(root: Path) -> bool:
    """True when `root` (or an ancestor up to `GIT_CEILING_DIRECTORIES` / fs root) contains `.git`."""
    try:
        cur = Path(os.path.realpath(str(root)))
    except OSError:
        return False
    if not cur.is_dir():
        return False
    raw_ceilings = os.environ.get("GIT_CEILING_DIRECTORIES", "")
    ceilings: set[str] = set()
    for entry in raw_ceilings.split(os.pathsep):
        entry = entry.strip()
        if entry:
            with suppress(OSError):
                ceilings.add(os.path.normcase(os.path.realpath(entry)))
    while True:
        with suppress(OSError):
            if (cur / ".git").exists():
                return True
        if os.path.normcase(str(cur)) in ceilings:
            return False
        parent = cur.parent
        if parent == cur or os.path.normcase(str(parent)) in ceilings:
            return False
        cur = parent


def _p4_hooks_timeout() -> float:
    return _STOP_GIT_TIMEOUT_S


def _detect_p4_for_hooks(root: Path) -> tuple[bool, Path | None]:
    """Bounded Perforce detect for explicit Oh-Bros flows only."""
    try:
        from oh_bros.workspace.perforce import detect_p4_repo
    except ImportError:
        return False, None
    try:
        if not root.is_dir():
            return False, None
    except OSError:
        return False, None
    try:
        is_p4, client_root, _client = detect_p4_repo(root, timeout=_p4_hooks_timeout())
    except (OSError, subprocess.SubprocessError, ValueError):
        return False, None
    return bool(is_p4), client_root


_DEFAULT_DETECT_P4_FOR_HOOKS = _detect_p4_for_hooks


def _detect_p4_info_for_hooks(root: Path) -> Any:
    """Return full P4 workspace info, preserving `_detect_p4_for_hooks` monkeypatch compatibility."""
    try:
        from oh_bros.workspace.perforce import P4WorkspaceInfo, detect_p4_workspace
    except ImportError:
        return None
    if _detect_p4_for_hooks is not _DEFAULT_DETECT_P4_FOR_HOOKS:
        is_p4, client_root = _detect_p4_for_hooks(root)
        return P4WorkspaceInfo(
            bool(is_p4),
            client_root if isinstance(client_root, Path) else None,
            case_insensitive=(sys.platform == "win32"),
        )
    try:
        if not root.is_dir():
            return P4WorkspaceInfo(False)
    except OSError:
        return P4WorkspaceInfo(False)
    try:
        return detect_p4_workspace(root, timeout=_p4_hooks_timeout())
    except (OSError, subprocess.SubprocessError, ValueError):
        return P4WorkspaceInfo(False)



def _isolation_card(root: Path) -> dict[str, Any] | None:
    scope = _scope.get()
    if scope.card:
        return scope.card if _lexical_path_key(root) == scope.card["isolation_path"] else None
    # Direct scan callers may not be in a hook. A manifest alone cannot select this backend.
    if root.parent.name != "queue_snapshots" and not (root / "base_manifest.json").is_file():
        return None
    db = resolve_paths().db_path
    if db.is_file():
        return _queue_hook_ledger(db, read_only=True).get_queue_item_for_isolation(root)
    return None


def _isolation_delta(root: Path, card: dict[str, Any]) -> dict[str, int]:
    """Absolute core paths and added + deleted lines against the latest proven tree."""
    from oh_bros.queue import dispatcher as d
    from oh_bros.queue.prescan import _local, _p4_changes

    scope = _scope.get()
    baseline = scope.baseline
    counts: dict[str, int] = {}

    def core(name: str) -> bool:
        path = Path(name)
        return _is_core_source_file(path) and not any(part.lower() in _IGNORED_DIRS for part in path.parts[:-1])

    if not root.is_dir() or _normalize_root(str(root)) != card["isolation_path"]:
        raise ValueError("isolation root moved")
    if card["base_fingerprint"].startswith("p4:"):
        d.validate_snapshot_pin(root, card)
        if not (root / ".baseline").is_dir():
            raise ValueError("missing baseline copies")
        if not baseline or baseline.files is None or baseline.snapshot is None:
            for change in _p4_changes(root, card["base_fingerprint"]):
                if core(change.path):
                    counts[str(root / change.path)] = d._lines(change.old or b"", change.new or b"")
            return counts
        current = d._snapshot_files(root)
        for name in current.keys() | baseline.files.keys():
            if not core(name) or current.get(name) == baseline.files.get(name):
                continue
            old = _local(baseline.snapshot, name).read_bytes() if name in baseline.files else b""
            if name in baseline.files and sha256(old).hexdigest() != baseline.files[name]:
                raise ValueError("reviewed snapshot changed")
            new = _local(root, name).read_bytes() if name in current else b""
            counts[str(root / name)] = d._lines(old, new)
        return counts

    def git(*args: str) -> list[str]:
        result = _run_git_stop(root, list(args))
        if result.returncode or "\ufffd" in result.stdout:
            raise ValueError("unavailable queue diff")
        return [part for part in result.stdout.split("\0") if part]

    if not (root / ".git").exists() or any(
        os.environ.get(k) for k in ("GIT_DIR", "GIT_INDEX_FILE", "GIT_COMMON_DIR", "GIT_WORK_TREE")
    ):
        raise ValueError("unverified Git workspace")
    ref = baseline.fingerprint if baseline else card["base_fingerprint"]
    if not re.fullmatch("[a-f0-9]{40,64}", ref):
        raise ValueError("unknown queue tree")
    current_tree = d.live_tree(root)
    for entry in git("diff", "--no-ext-diff", "--no-renames", "--numstat", "-z", ref, current_tree, "--"):
        added, removed, name = entry.split("\t", 2)
        if core(name):
            count = int(added) + int(removed) if added.isdigit() and removed.isdigit() else 51
            counts[str(root / name)] = count
    return counts


def _dirty_snapshot(workspace: str, *, dispatch_root: str | None = None) -> tuple[dict[str, Any], bool]:
    scope = _scope.get()
    snapshot: dict[str, Any] = {}
    valid = True
    for root in scope.roots if scope.dual else (workspace,):
        # PreInvocation only needs the main root. Preserve the exec-first task snapshot
        # for existing sessions, but never use it as an isolation exemption at Stop.
        if scope.dual and scope.card and root == scope.card["isolation_path"] and root != dispatch_root:
            snapshot[root] = {}
            continue
        dirty, ok = _discover_dirty_core_files_compat(root, confirmed_p4=True)
        valid &= ok
        values = {_normalize_root(fp): _content_fingerprint(fp) for fp in dirty} if ok else {}
        if not scope.dual:
            return values, ok
        snapshot[root] = values
    return snapshot, valid


def _queue_gate(
    paths: OhBrosPaths, state: dict[str, Any], started_at: str, seen: dict[str, str],
) -> tuple[dict[str, Any] | None, dict[str, str], dict[str, str], str | None]:
    """Stop Phase 2. Each root has its own baseline, edit clock, and review obligation."""
    from oh_bros.queue import dispatcher

    scope = _scope.get()
    card = scope.card
    assert card
    clocks = dict(state.get("workspace_edits") or {})
    updated: dict[str, str] = {}
    bumped = None
    passed = True
    family = resolve_host_native_family(paths)[0]
    for root in scope.roots:
        isolation = root == card["isolation_path"]
        tops: list[Path] = []
        dirty: list[str] = []
        ok = False
        if isolation:
            try:
                scope.baseline = dispatcher.compute_reviewed_isolation_baseline(
                    _queue_hook_ledger(paths.db_path, read_only=True), card["item_id"], ignore_unapplied=True
                )
            except _HOOK_ERRORS:
                scope.baseline = None
        try:
            dirty, ok = _discover_dirty_core_files_compat(root, tops)
        except _HOOK_ERRORS:
            pass
        prior = state.get("preexisting_dirty", {}).get(root, {}) if scope.dual and not isolation else {}
        current: dict[str, str] = {}
        for path in dirty:
            key, digest = _normalize_root(path), _content_fingerprint(path)
            if digest in ("<unreadable>", "<non-file>"):
                ok = False
            if digest != prior.get(key):
                current[key] = digest
        # The isolation diff is exhaustive against FP_reviewed, even after HEAD moves.
        # An edit receipt for an already reviewed path cannot add it back to the gate.
        if not isolation:
            for path in state["core_files"]:
                if _core_file_rel(path, Path(root)):
                    current[_normalize_root(path)] = _content_fingerprint(path)
        updated.update(current)
        seen_for_root = {path: digest for path, digest in seen.items() if Path(path).is_relative_to(root)}
        if current != seen_for_root:
            bumped = _utc_now_iso()
            clocks[root] = bumped
        broken = isolation and (scope.baseline is None or not scope.baseline.continuous)
        needs = not ok or broken or len(current) >= 2
        if not needs and current:
            count = _count_git_changed_lines(list(current), root, repo_top=tops[0] if tops else None)
            if isolation:
                needs |= "/bros-bugfix" in card["prompt"].casefold()
                if base := scope.baseline:
                    if base.exempt_path and _normalize_root(str(Path(root) / base.exempt_path)) not in current:
                        needs = True
                    count += base.exempt_lines
            needs |= count > _STOP_FAST_PATH_LINE_LIMIT
        if broken or (needs and (not ok or not _has_fresh_passing_external_review(
            paths.db_path, root, clocks.get(root, started_at), family
        ))):
            passed = False
    candidate: dict[str, Any] | None = None
    if passed:
        candidate = _decision(True)
    elif _is_confirmed_external_offline(paths.db_path, family):
        candidate = {**_decision(True), "systemMessage": "review_independence: degraded (no healthy external-family agent available)."}
    return candidate, updated, clocks, bumped


def _queue_stop(paths: OhBrosPaths, payload: dict[str, Any], scope: _HookScope, gate: _Hook) -> dict[str, Any]:
    from oh_bros.queue import dispatcher

    card = scope.card
    assert card
    if _is_trusted_subagent(payload) or payload.get("conversationId") != scope.owner or card["requeue_requested"]:
        return _decision(True)
    reason = str(payload.get("terminationReason") or "").upper()
    idle = payload.get("fullyIdle") is not False
    continuation = payload.get("continuationActive") is True
    ledger = _queue_hook_ledger(paths.db_path, read_only=False)
    identity = (card["item_id"], card["dispatch_gen"], scope.owner)
    try:
        if not idle or continuation or reason in {"USER_CANCELED", "ERROR"}:
            if scope.running:
                dispatcher.handoff_running_item(
                    ledger, *identity, reason=reason, fully_idle=idle, continuation_active=continuation
                )
            return _decision(True)
        result = gate(payload)
        decision = result.get("decision", "block")
        normal = decision == "allow" and "systemMessage" not in result
        if scope.running:
            if decision != "allow" or scope.stop_turn:
                dispatcher.handoff_running_item(
                    ledger, *identity, decision=decision, normal_allow=normal, turn=scope.stop_turn or "pending"
                )
        elif decision == "allow" and scope.stop_turn:
            dispatcher.record_stop_evidence(ledger, *identity, normal_allow=normal, turn=scope.stop_turn)
        return result
    except _HOOK_ERRORS:
        return {"decision": "continue", "reason": "Oh-Bros could not confirm queue Stop. Retry the root Stop."}


def _root_supports_dirty_scan(root: Path, *, allow_p4: bool) -> bool:
    if _isolation_card(root):
        return True
    if _is_git_workspace(root):
        return True
    if not allow_p4:
        return False
    is_p4, _client_root = _detect_p4_for_hooks(root)
    return is_p4


def _core_file_rel(raw_file: str, root: Path) -> str | None:
    try:
        abs_file = os.path.abspath(raw_file)
        leaf = os.path.join(os.path.realpath(os.path.dirname(abs_file)), os.path.basename(abs_file))
        root_real = os.path.realpath(str(root))
        if os.path.commonpath([os.path.normcase(leaf), os.path.normcase(root_real)]) != os.path.normcase(root_real):
            return None
        rel = os.path.relpath(leaf, root_real)
        if os.name == "nt":
            rel = rel.replace("\\", "/")
        if not rel or rel in (".", "..") or rel.startswith("../"):
            return None
        return rel
    except (OSError, ValueError):
        return None


_UNIFIED_HUNK_RE = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")


def _count_unified_diff_lines(blob: str) -> int:
    total = 0
    in_hunk = False
    old_left = new_left = 0
    norm = blob.replace("\r\n", "\n")
    lines = norm[:-1].split("\n") if norm.endswith("\n") else norm.split("\n")
    for line in lines:
        if in_hunk and (old_left > 0 or new_left > 0):
            if line.startswith("\\"):
                continue
            if line.startswith("+") or line.startswith("-"):
                total += 1
            if line.startswith("-"):
                old_left = max(0, old_left - 1)
            elif line.startswith("+"):
                new_left = max(0, new_left - 1)
            else:
                old_left = max(0, old_left - 1)
                new_left = max(0, new_left - 1)
            if old_left == 0 and new_left == 0:
                in_hunk = False
            continue
        if line.startswith("@@"):
            match = _UNIFIED_HUNK_RE.match(line)
            in_hunk = True
            old_left = int(match.group(2)) if match and match.group(2) is not None else (1 if match else 0)
            new_left = int(match.group(4)) if match and match.group(4) is not None else (1 if match else 0)
            if old_left == 0 and new_left == 0:
                in_hunk = False
            continue
        if line.startswith(("+++", "---", "diff ", "==== ", "Binary ")):
            continue
        if line.startswith("+") or line.startswith("-"):
            total += 1
    return total


_P4_ADD_ACTIONS = frozenset({"add", "branch", "move/add"})
_P4_TRACKED_ACTIONS = frozenset({"edit", "integrate", "delete", "move/delete"})


def _count_p4_changed_lines(core_files: list[str], root: Path, *, confirmed_p4: bool = False) -> int:
    """Count P4 changed lines for Stop; fail closed to the review floor on confirmed-P4 errors."""
    stop_floor = _STOP_FAST_PATH_LINE_LIMIT + 1
    p4_info = _detect_p4_info_for_hooks(root)
    if p4_info is None or not p4_info.is_p4:
        return stop_floor if confirmed_p4 else 0
    client_root = p4_info.client_root
    scan_root = client_root if isinstance(client_root, Path) else root
    case_insensitive = bool(p4_info.case_insensitive) or sys.platform == "win32"

    def fold_rel(value: str) -> str:
        norm = value.replace("\\", "/")
        return norm.casefold() if case_insensitive else os.path.normcase(norm)

    try:
        root_resolved = Path(os.path.realpath(root))
    except OSError:
        root_resolved = Path(os.path.abspath(root))
    rels: list[str] = []
    seen: set[str] = set()
    for raw_file in core_files:
        if len(rels) >= _STOP_MAX_PATHSPECS:
            break
        rel = _core_file_rel(raw_file, root) or _core_file_rel(raw_file, scan_root)
        if rel is None:
            continue
        key = os.path.normcase(rel)
        if key not in seen:
            seen.add(key)
            rels.append(rel)
    if not rels:
        return 0
    try:
        from oh_bros.workspace.perforce import (
            build_p4_depot_map,
            diff_p4_files,
            inspect_p4_concrete_paths,
            list_p4_opened,
            print_p4_revision_bytes,
            probe_p4_local_path,
        )

        opened, opened_ok = list_p4_opened(root, timeout=_p4_hooks_timeout())
        if not opened_ok:
            return stop_floor
        inspected = inspect_p4_concrete_paths(
            root, rels, timeout=_p4_hooks_timeout(), case_insensitive=case_insensitive,
            raise_on_error=True,
        )
        depot_map = build_p4_depot_map(opened, inspected, rels, case_insensitive=case_insensitive)
    except (OSError, subprocess.SubprocessError, ValueError, ImportError):
        return stop_floor

    opened_by_rel: dict[str, Any] = {}
    for entry in opened:
        if entry.rel_path:
            opened_by_rel[fold_rel(entry.rel_path)] = entry

    def inspected_rec(rel: str) -> Mapping[str, str]:
        rec = inspected.get(rel)
        if rec is not None:
            return rec
        key = fold_rel(rel)
        for name, value in inspected.items():
            if fold_rel(name) == key:
                return value
        return {}

    added: list[str] = []
    tracked: list[str] = []
    deleted: list[str] = []
    for rel in rels:
        opened_entry = opened_by_rel.get(fold_rel(rel))
        action = (opened_entry.action or "").lower() if opened_entry is not None else ""
        rec = inspected_rec(rel)
        if action in {"delete", "move/delete"}:
            deleted.append(rel)
        elif action in _P4_ADD_ACTIONS or (
            action not in _P4_TRACKED_ACTIONS and not rec.get("depotFile") and not rec.get("haveRev")
        ):
            added.append(rel)
        else:
            tracked.append(rel)

    existing_tracked: list[str] = []
    try:
        for rel in tracked:
            state = probe_p4_local_path(root, root_resolved, rel)
            if state == "missing":
                deleted.append(rel)
            elif state == "regular":
                existing_tracked.append(rel)
            else:
                return stop_floor
    except OSError:
        return stop_floor

    total = 0
    for rel in deleted:
        opened_entry = opened_by_rel.get(fold_rel(rel))
        rec = inspected_rec(rel)
        depot = (opened_entry.depot_file if opened_entry is not None else "") or rec.get("depotFile", "")
        have_rev = (opened_entry.have_rev if opened_entry is not None else None) or rec.get("haveRev") or None
        if not depot:
            return stop_floor
        try:
            data, truncated = print_p4_revision_bytes(
                root, depot, have_rev, max_bytes=131072, timeout=_p4_hooks_timeout()
            )
        except (OSError, subprocess.SubprocessError, ValueError):
            return stop_floor
        if data is None or truncated or b"\x00" in data:
            total += stop_floor
        else:
            line_count = data.count(b"\n")
            if data and not data.endswith(b"\n"):
                line_count += 1
            total += min(line_count, stop_floor)
        if total >= stop_floor:
            return stop_floor
    if existing_tracked:
        try:
            diffs = diff_p4_files(
                root,
                existing_tracked,
                force_unopened=True,
                timeout=_p4_hooks_timeout(),
                raise_on_error=True,
                depot_to_rel=depot_map,
                case_insensitive=case_insensitive,
            )
        except (OSError, subprocess.SubprocessError, ValueError, ImportError):
            return stop_floor
        if existing_tracked and not diffs and not inspected:
            return stop_floor
        for rel in existing_tracked:
            item = diffs.get(rel)
            if item is None:
                key = fold_rel(rel)
                item = next(
                    (value for name, value in diffs.items() if fold_rel(name) == key),
                    None,
                )
            if item is None:
                continue
            blob, is_binary = item
            total += stop_floor if is_binary else _count_unified_diff_lines(blob)
            if total >= stop_floor:
                return total
    for rel in added:
        total += _count_text_lines_in_file(root / rel, max_lines=stop_floor)
        if total >= stop_floor:
            return stop_floor
    return total


def _discover_p4_dirty_core_files(
    root: Path, repo_top_out: list[Path] | None = None, *, confirmed_p4: bool = False,
) -> tuple[list[str], bool]:
    is_p4, client_root = _detect_p4_for_hooks(root)
    if not is_p4:
        # Confirmed-P4 transient detect failure must fail closed; otherwise offline P4 is not a Git scan failure.
        return ([], False) if confirmed_p4 else ([], True)
    if repo_top_out is not None:
        repo_top_out.append(client_root if isinstance(client_root, Path) else root)
    try:
        from oh_bros.workspace.perforce import list_p4_opened

        opened, opened_ok = list_p4_opened(root, timeout=_p4_hooks_timeout())
    except (OSError, subprocess.SubprocessError, ValueError, ImportError):
        return [], False
    if not opened_ok:
        return [], False
    found: list[str] = []
    seen: set[str] = set()
    for entry in opened:
        rel = entry.rel_path
        if not rel:
            continue
        candidate = Path(rel)
        if not _is_core_source_file(candidate):
            continue
        if any(part.lower() in _IGNORED_DIRS for part in candidate.parts[:-1]):
            continue
        mapped = os.path.normcase(str(root / rel))
        if mapped not in seen:
            seen.add(mapped)
            found.append(mapped)
    found.sort()
    return found, True


def _fingerprint_key(raw_path: str, workspace_root: str | None) -> str:
    """Normalized relative path inside `workspace_root`, or normalized absolute path if outside."""
    norm = _normalize_root(raw_path)
    if workspace_root:
        root_norm = _normalize_root(workspace_root)
        with suppress(ValueError):
            if os.path.commonpath([norm, root_norm]) == root_norm:
                rel = os.path.relpath(norm, root_norm).replace("\\", "/")
                if rel and rel != "." and not rel.startswith("../"):
                    return rel
    return norm


def _content_fingerprint(raw_path: str) -> str:
    """Return full SHA-256 hex digest of file bytes, or `'<deleted>'` when absent."""
    try:
        st = os.lstat(raw_path)
        if stat.S_ISLNK(st.st_mode):
            return "symlink:" + sha256(os.readlink(raw_path).encode("utf-8", errors="surrogateescape")).hexdigest()
        if not stat.S_ISREG(st.st_mode):
            return "<non-file>"
        with Path(raw_path).open("rb") as stream:
            hasher = sha256()
            for chunk in iter(lambda: stream.read(65536), b""):
                hasher.update(chunk)
            return hasher.hexdigest()
    except FileNotFoundError:
        return "<deleted>"
    except OSError:
        return "<unreadable>"


def _discover_dirty_core_files_compat(
    workspace_root: str | None,
    repo_top_out: list[Path] | None = None,
    *,
    confirmed_p4: bool = False,
) -> tuple[list[str], bool]:
    """Forward `confirmed_p4` when the current discover callable accepts it (test doubles may not)."""
    if workspace_root:
        try:
            root = Path(workspace_root)
            if card := _isolation_card(root):
                counts = _isolation_delta(root, card)
                if _scope.get().card:
                    _scope.get().isolation_counts = {_normalize_root(k): v for k, v in counts.items()}
                return sorted(counts), True
        except _HOOK_ERRORS:
            return [], False
    fn = _discover_dirty_core_files
    defaults = getattr(fn, "__kwdefaults__", None)
    code = getattr(fn, "__code__", None)
    if (isinstance(defaults, dict) and "confirmed_p4" in defaults) or (
        code is not None and bool(code.co_flags & 0x08)
    ):
        return fn(workspace_root, repo_top_out, confirmed_p4=confirmed_p4)
    return fn(workspace_root, repo_top_out)


def _discover_dirty_core_files(
    workspace_root: str | None, repo_top_out: list[Path] | None = None, *, confirmed_p4: bool = False,
) -> tuple[list[str], bool]:
    """Git-truth dirty/untracked core files (bounded by `_STOP_GIT_TIMEOUT_S`).

    Returns `(dirty_core_files, scan_ok)`. Outside a Git workspace returns `([], True)`;
    inside a Git workspace, git timeout or non-zero `git status` returns `([], False)` so Stop fails closed.
    When `repo_top_out` is given, the resolved top-level is appended so Stop can reuse it.
    """
    if not workspace_root:
        return [], True
    root = Path(workspace_root)
    if not root.is_dir():
        return [], True
    if not _is_git_workspace(root):
        return _discover_p4_dirty_core_files(root, repo_top_out, confirmed_p4=confirmed_p4)
    try:
        top_res = _run_git_stop(root, ["rev-parse", "--show-toplevel"])
    except (OSError, subprocess.SubprocessError):
        return [], False
    if top_res.returncode != 0 or not top_res.stdout.strip():
        return [], False
    repo_top = Path(top_res.stdout.strip())
    if repo_top_out is not None:
        repo_top_out.append(repo_top)

    names: set[str] = set()
    try:
        status_res = _run_git_stop(
            repo_top,
            [
                "--no-optional-locks", "-c", "core.quotePath=false", "status",
                "--porcelain=v1", "-z", "--untracked-files=all", "--no-renames",
            ],
        )
    except (OSError, subprocess.SubprocessError):
        return [], False
    if status_res.returncode != 0:
        return [], False
    for record in (status_res.stdout or "").split("\0"):
        if len(record) > 3:
            names.add(record[3:])
    try:
        # Status covers the worktree. Avoid rechecking unstaged stat changes against a stale index.
        diff_res = _run_git_stop(
            repo_top, ["--no-optional-locks", "-c", "core.quotePath=false", "diff", "--cached", "--name-only", "-z", "HEAD"],
        )
        if diff_res.returncode == 0:
            names.update(entry for entry in (diff_res.stdout or "").split("\0") if entry)
    except subprocess.TimeoutExpired:
        return [], False
    except (OSError, subprocess.SubprocessError):
        pass

    found: list[str] = []
    for rel in sorted(names):
        candidate = Path(rel)
        if not _is_core_source_file(candidate):
            continue
        if any(part.lower() in _IGNORED_DIRS for part in candidate.parts[:-1]):
            continue
        found.append(os.path.normcase(str(repo_top / rel)))
    return found, True


def _ambiguous_frontend(db_path: Path, workspace: str, owner: str) -> bool:
    """With no MCP receipt, two open tabs cannot claim the same anonymous review."""
    own = _session_path({"conversationId": owner}, db_path.parent)
    if own:
        for path in own.parent.glob("*.json"):
            if path == own:
                continue
            peer = _read_json_dict(path)
            if (peer.get("workspace_root") == workspace and peer.get("explicit_oh_bros")
                    and not peer.get("turn_completed") and not peer.get("is_subagent")):
                return True
    return False


def _has_fresh_passing_external_review(
    db_path: Path,
    workspace_root: str | None,
    last_edit_at: str,
    host_family: str,
) -> bool:
    """Strictly verify a fresh external-family `verify_review` task in the SAME workspace with `review_verdict == 'pass'`."""
    if not workspace_root or not db_path.is_file():
        return False
    cutoff_dt = _parse_utc_dt(last_edit_at)
    if cutoff_dt is None:
        return False
    host_fam_cf = host_family.strip().casefold()
    scope = _scope.get()
    is_isolation = bool(scope.card and _normalize_root(workspace_root) == scope.card["isolation_path"])
    applied_authors: set[str] = set()
    prior_run_authors: dict[str, list[tuple[int, set[str]]]] = {}

    try:
        with closing(_connect_readonly(db_path)) as conn:
            conn.row_factory = sqlite3.Row
            task_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(tasks)")}
            run_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(runs)")}
            if not task_cols or not run_cols:
                return False
            external = "tasks.agent_id NOT LIKE 'native:%'"
            if "executor" in task_cols:
                external += " AND tasks.executor IS NOT 'native'"
            where, params = _run_filter(conn, workspace_root, exact=True, purpose="proof")
            owner_column = "runs.owner_conversation_id" if "owner_conversation_id" in run_cols else "''"
            has_cc = bool(conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='context_changes'"
            ).fetchone())
            # A retry advances the review attempt without changing its task rowid.
            task_seq = (
                "COALESCE((SELECT max(seq) FROM context_changes WHERE entity_kind='task' "
                "AND entity_id=tasks.task_id AND (change_kind LIKE 'attempt_%' "
                "OR change_kind IN ('task_claimed', 'task_prepared'))), 0)"
                if has_cc else "0"
            )
            intent_columns = ", ".join(
                f"{table}.{key}" if key in columns else f"0 AS {key}"
                for table, columns, key in (
                    ("tasks", task_cols, "last_intent_revision"),
                    ("runs", run_cols, "intent_revision"),
                    ("runs", run_cols, "last_stopping_intent_revision"),
                )
            )
            query = (
                f"SELECT tasks.state, {intent_columns}, tasks.rowid AS task_rowid, tasks.run_id, tasks.family, tasks.created_at, "
                f"tasks.result_json, tasks.brief_json, {owner_column} AS owner, {task_seq} AS task_seq "
                "FROM tasks JOIN runs ON runs.run_id = tasks.run_id "
                f"WHERE {external} AND tasks.role = 'verify_review' "
                f"AND tasks.state IN ('succeeded', 'accepted', 'findings_logged') AND {where} "
                "ORDER BY task_seq DESC, tasks.created_at DESC, tasks.rowid DESC"
            )
            rows = conn.execute(query, params).fetchall()
            if rows and {"integrated", "brief_json", "state"} <= task_cols and "applied_state" in run_cols:
                from oh_bros.storage.sqlite_ledger import extract_task_author_families

                authors = "tasks.author_families_json" if "author_families_json" in task_cols else "NULL"
                for writer in conn.execute(
                    "SELECT tasks.rowid AS task_rowid, tasks.run_id, tasks.family, tasks.brief_json, "
                    f"tasks.result_json, {authors} AS author_families_json, runs.applied_state "
                    "FROM tasks JOIN runs ON runs.run_id = tasks.run_id "
                    f"WHERE tasks.integrated = 1 AND tasks.state NOT IN ('cancelled', 'superseded') AND {where}",
                    params,
                ):
                    brief = json.loads(writer["brief_json"] or "{}")
                    if not isinstance(brief, dict) or brief.get("access") != "write":
                        continue
                    fams = set(extract_task_author_families(dict(writer)))
                    if writer["applied_state"] == "applied":
                        applied_authors.update(fams)
                    elif writer["applied_state"] != "rolled_back":
                        prior_run_authors.setdefault(str(writer["run_id"]), []).append((writer["task_rowid"], fams))
    except (OSError, ValueError, sqlite3.Error):
        return False

    from oh_bros.check_rules import evaluate_reviewer_independence

    for row in rows:
        created_dt = _parse_utc_dt(row["created_at"])
        if created_dt is None or created_dt < cutoff_dt:
            continue

        raw_result = row["result_json"]
        if not isinstance(raw_result, str) or not raw_result.strip():
            continue
        try:
            result = json.loads(raw_result)
        except ValueError:
            continue
        if not isinstance(result, dict):
            continue
        observed = result.get("observed")
        if not isinstance(observed, dict):
            continue

        verdict = observed.get("review_verdict")
        if not isinstance(verdict, str) or verdict.strip().casefold() != "pass":
            continue

        try:
            brief = json.loads(row["brief_json"] or "{}")
        except (ValueError, TypeError):
            continue
        if not isinstance(brief, dict) or brief.get("review_paths"):
            continue
        from oh_bros.contracts import TaskBrief
        from oh_bros.quality.review_orchestrator import review_evidence_trusted

        if str(brief.get("review_target") or "").startswith("competing_group:"):
            continue  # A judge cannot certify workspace or integration edits.
        coverage = observed.get("review_coverage_ok")
        if isinstance(coverage, bool):
            try:
                parsed = TaskBrief.model_validate(brief)
            except ValueError:
                pass  # Older hooks also accepted partial non-arena briefs.
            else:
                coverage, _ = review_evidence_trusted(
                    brief=parsed, task_row=dict(row), observed=observed, run_row=dict(row),
                )
        if coverage is False:
            continue
        excluded = set(applied_authors)
        for w_rowid, fams in prior_run_authors.get(str(row["run_id"]), ()):
            if w_rowid < int(row["task_rowid"]):
                excluded.update(fams)
        if not evaluate_reviewer_independence(
            task_family=row["family"],
            observed_family=(observed["family"] if isinstance(observed["family"], str) else "")
            if "family" in observed else None,
            author_families={host_fam_cf} | excluded,
            observed_independence=observed.get("review_independence", "independent"),
            reviewer_families=observed.get("author_families"),
            strict_family_match=False, allow_legacy_alias=True,
        ).independent:
            continue

        review_target = observed.get("review_target")
        if review_target is None:
            review_target = brief.get("review_target")
        # Targetless design interrogations also use verify_review, but cannot cover workspace edits.
        if not row["owner"] and scope.owner and not scope.running and _ambiguous_frontend(db_path, workspace_root, scope.owner):
            continue
        if scope.card and review_target != "workspace_diff":
            continue
        if not isinstance(review_target, str) or review_target.strip() not in _VALID_STOP_REVIEW_TARGETS:
            continue
        if review_target.strip() == "workspace_diff" and observed.get("diff_sha256"):
            # The queue already pinned valid isolation reviews. Never revive a rejected proof here.
            if is_isolation:
                continue
            from oh_bros.quality.blind_review import compute_live_workspace_diff_sha256

            try:
                live_ws_diff = compute_live_workspace_diff_sha256(Path(workspace_root))
            except _HOOK_ERRORS:
                return False
            # A stale newest review must not fall back to an older match after a revert.
            if observed["diff_sha256"] != live_ws_diff:
                return False
        return True

    return False


def _is_confirmed_external_offline(db_path: Path, host_family: str) -> bool:
    """True ONLY when `agents_cache` is readable, fresh (<24h), non-empty, and has 0 healthy L2/L3 external agents."""
    if not db_path.is_file():
        return False
    host_fam_cf = host_family.strip().casefold()
    cutoff = datetime.now(timezone.utc) - timedelta(hours=24)

    try:
        with closing(_connect_readonly(db_path)) as conn:
            tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if "agents_cache" not in tables:
                return False
            rows = conn.execute("SELECT agent_id, record_json, updated_at FROM agents_cache").fetchall()
    except (OSError, ValueError, sqlite3.Error):
        return False

    if not rows:
        return False

    fresh_rows = 0
    for agent_id, raw_json, updated_at in rows:
        updated_dt = _parse_utc_dt(updated_at)
        if updated_dt is not None and updated_dt >= cutoff:
            fresh_rows += 1
        try:
            rec = json.loads(raw_json)
        except (TypeError, ValueError):
            return False
        if not isinstance(rec, dict):
            return False
        aid = str(rec.get("agent_id") or agent_id or "").strip()
        executor = str(rec.get("executor") or "").strip().lower()
        if aid.startswith("native:") or executor == "native":
            continue
        fam = str(rec.get("family") or "").strip().casefold()
        health = str(rec.get("health") or "").strip().upper()
        if fam and fam not in (host_fam_cf, "unknown") and health in ("L2", "L3"):
            return False

    return fresh_rows >= 1


@_host_hook("stop")
def handle_stop(payload: dict[str, Any]) -> dict[str, Any]:
    """Bounded Stop hook (Decision 5A): pending tasks, out-of-lock diff gate, strict review check,
    a 2-block burst cap, and a 3-block per-session ceiling across fingerprint bumps."""
    payload = _transcript_session_payload(payload)
    _record_host_model(payload)
    if (
        payload.get("fullyIdle") is False
        or str(payload.get("terminationReason") or "").upper() in {"USER_CANCELED", "ERROR"}
        or _is_trusted_subagent(payload)
    ):
        return {"decision": "allow"}

    with suppress(OSError, ValueError):
        paths = resolve_paths()
        workspace_root = _workspace_root(payload)
        continuing = payload.get("continuationActive") is True
        session_path = _session_path(payload, paths.data_dir)

        if continuing:
            if session_path is not None and (session_path.exists() or workspace_root is not None):
                with _session_lock(session_path):
                    _load_session(session_path, workspace_root)
            _sync_existing_session_passthrough(payload)
            return {"decision": "allow"}

        if session_path is None:
            # Session-less: a pending-task reminder only applies to an explicit Oh-Bros turn.
            raw_input = _extract_user_input(payload)
            if raw_input is not None and _has_explicit_oh_bros_command(raw_input):
                return _pending_reminder(_safe_prepared_task_ids(paths.db_path, workspace_root))
            return {"decision": "allow"}

        # Phase 1: Under lock — sync the explicit turn, then gate pending-task/edit review work.
        with _session_lock(session_path):
            existing_session = session_path.exists()
            if not existing_session and workspace_root is None:
                return {"decision": "allow"}
            state = _load_session(session_path, workspace_root)
            if not _scope.get().running and _extract_user_input(payload) is None and state.get("turn_completed") is True:
                # A text-less Stop cannot open a new turn. If the tracked turn already completed,
                # this belongs to that finished turn: allow without consulting prepared tasks or
                # running git (another tab's task must never hijack it).
                step_idx = _step_idx(payload)
                inv_num = _invocation_num(payload)
                if _advance_completed_turn_seq(state, inv_num, step_idx):
                    _write_session(session_path, state)
                return {"decision": "allow"}
            synced, _, ignored_stale = _sync_explicit_turn_state(
                state,
                payload,
                allow_late_event=True,
                consume_completed=False,
                allow_turn_switch=False,
                allow_completed_retry=True,
            )
            if synced:
                _write_session(session_path, state)
            if ignored_stale:
                # A late Stop for a superseded/completed turn — or a stale Stop that only bound an
                # unbound dispatch/virgin prompt behind newer live counters — must never prematurely
                # complete or re-block the current turn. Persist the binding first; with
                # `synced=False` this path still never writes.
                return {"decision": "allow"}
            if state.get("is_subagent") is True:
                _mark_turn_completed(state)
                _write_session(session_path, state)
                return {"decision": "allow"}

            explicit_now = state.get("explicit_oh_bros") is True
            effective_root = state.get("workspace_root")
            if not explicit_now:
                # Normal conversations never query tasks, run git, or block Stop — even when
                # another tab in the same workspace has a prepared task.
                _mark_turn_completed(state)
                _write_session(session_path, state)
                return {"decision": "allow"}

            stop_poll_state_snapshot = dict(state)
            turn_started_at = state.get("turn_started_at")
            if not isinstance(turn_started_at, str) or not turn_started_at:
                turn_started_at = state["started_at"]
            pending_started_at = turn_started_at if existing_session else None
            pending = _safe_prepared_task_ids(paths.db_path, effective_root, pending_started_at)
            if pending:
                raw_reminded = state.get("reminded_stop_pending")
                reminded = set(raw_reminded) if isinstance(raw_reminded, list) else set()
                new_ids = [task_id for task_id in pending if task_id not in reminded]
                if new_ids:
                    state["reminded_stop_pending"] = sorted(reminded.union(new_ids))
                    _write_session(session_path, state)
                    return _pending_reminder(new_ids)
            core_files = list(state["core_files"])
            raw_pre = state.get("preexisting_dirty")
            preexisting_dirty = raw_pre if isinstance(raw_pre, dict) else {}
            raw_seen_fps = state.get("seen_dirty_fingerprints")
            seen_dirty_fps: dict[str, str] = (
                {str(k): str(v) for k, v in raw_seen_fps.items()} if isinstance(raw_seen_fps, dict) else {}
            )
            raw_ews = state.get("edit_workspaces")
            if isinstance(raw_ews, list) and raw_ews:
                review_workspaces = [ws if isinstance(ws, str) else "" for ws in raw_ews]
            else:
                review_workspaces = [effective_root] if isinstance(effective_root, str) and effective_root else []
            snapshot_edit_seq = _int_field(state.get("edit_seq"))
            snapshot_turn_seq = _int_field(state.get("turn_seq"))
            snapshot_completed_seq = _int_field(state.get("completed_seq"))
            raw_last_edit = state.get("last_edit_at")
            last_edit_at = (
                raw_last_edit
                if isinstance(raw_last_edit, str) and raw_last_edit
                else turn_started_at
            )

        # Phase 2: Out of lock — transcript poll + union session core_files with git-truth dirty/untracked core files
        # (mixed tool+shell edits & post-review shell writes), track content fingerprints, then count lines + verify review.
        _poll_hook_transcript(paths, payload, stop_poll_state_snapshot, allow_inject=False)
        scope = _scope.get()
        workspace_clocks = None
        if scope.card:
            candidate_allow, updated_seen_fps, workspace_clocks, bumped_edit_at = _queue_gate(
                paths, state, turn_started_at, seen_dirty_fps
            )
        else:
            dirty_core_files: list[str] = []
            current_dirty_fps: dict[str, str] = {}
            git_scan_ok = True
            repo_tops: list[Path] = []
            is_git_ws = bool(isinstance(effective_root, str) and effective_root and _is_git_workspace(Path(effective_root)))
            is_p4_ws = bool(
                isinstance(effective_root, str)
                and effective_root
                and not is_git_ws
                and _root_supports_dirty_scan(Path(effective_root), allow_p4=True)
            )
            scan_ws = is_git_ws or is_p4_ws
            if isinstance(effective_root, str) and effective_root and scan_ws:
                discovered, git_scan_ok = _discover_dirty_core_files_compat(
                    effective_root, repo_tops, confirmed_p4=is_p4_ws,
                )
                for fp in discovered:
                    fp_norm = _normalize_root(fp)
                    cur_fp = _content_fingerprint(fp)
                    if fp_norm in preexisting_dirty and preexisting_dirty[fp_norm] == cur_fp:
                        continue
                    dirty_core_files.append(fp)
                    current_dirty_fps[_fingerprint_key(fp, effective_root)] = cur_fp
                if (dirty_core_files or not git_scan_ok) and effective_root not in review_workspaces:
                    review_workspaces.append(effective_root)
            repo_top = repo_tops[0] if repo_tops and is_git_ws else None

            updated_seen_fps = None
            if scan_ws and git_scan_ok:
                preserved_external = {k: v for k, v in seen_dirty_fps.items() if os.path.isabs(k)}
                merged_seen_fps = {**preserved_external, **current_dirty_fps}
                fingerprints_changed = merged_seen_fps != seen_dirty_fps
                if fingerprints_changed:
                    updated_seen_fps = merged_seen_fps
            else:
                fingerprints_changed = any(
                    seen_dirty_fps.get(rel_key) != digest
                    for rel_key, digest in current_dirty_fps.items()
                )

            effective_last_edit_at = last_edit_at
            bumped_edit_at = None
            if fingerprints_changed:
                now_iso = _utc_now_iso()
                base_dt = _parse_utc_dt(effective_last_edit_at)
                now_dt = _parse_utc_dt(now_iso)
                if base_dt is None or (now_dt is not None and now_dt > base_dt):
                    effective_last_edit_at = now_iso
                bumped_edit_at = effective_last_edit_at

            seen_core = {_normalize_root(p) for p in core_files}
            merged_core_files = list(core_files)
            for fp in dirty_core_files:
                fp_norm = _normalize_root(fp)
                if fp_norm not in seen_core:
                    seen_core.add(fp_norm)
                    merged_core_files.append(fp)

            candidate_allow = None
            needs_review = (not git_scan_ok) or len(merged_core_files) >= 2
            if not needs_review:
                diff_root = (
                    review_workspaces[0]
                    if len(review_workspaces) == 1 and review_workspaces[0]
                    else effective_root
                )
                # Only reuse the discovered repo top when the diff root is the same workspace;
                # a cross-workspace review must resolve its own top-level (never borrow another repo's).
                reuse_repo_top = bool(
                    repo_top is not None
                    and isinstance(effective_root, str)
                    and isinstance(diff_root, str)
                    and os.path.normcase(os.path.realpath(diff_root))
                    == os.path.normcase(os.path.realpath(effective_root))
                )
                changed_lines = _count_git_changed_lines(
                    merged_core_files, diff_root, repo_top=repo_top if reuse_repo_top else None
                )
                needs_review = changed_lines > _STOP_FAST_PATH_LINE_LIMIT
            if not needs_review:
                candidate_allow = {"decision": "allow"}
            else:
                host_family = resolve_host_native_family(paths)[0]
                review_passed = git_scan_ok and bool(review_workspaces) and all(
                    bool(ws) and _has_fresh_passing_external_review(paths.db_path, ws, effective_last_edit_at, host_family)
                    for ws in review_workspaces
                )
                if review_passed:
                    candidate_allow = {"decision": "allow"}
                elif _is_confirmed_external_offline(paths.db_path, host_family):
                    candidate_allow = {
                        "decision": "allow",
                        "systemMessage": "review_independence: degraded (no healthy external-family agent available).",
                    }

        # Phase 3: Re-acquire lock — evaluate every CAS check read-only before any state mutation,
        # so a stale Stop may never block or pollute a newer turn.
        with _session_lock(session_path):
            state = _read_session(session_path)
            if (
                state.get("is_subagent") is True
                or state.get("explicit_oh_bros") is not True
                or _int_field(state.get("turn_seq")) != snapshot_turn_seq
            ):
                return {"decision": "allow"}
            if _int_field(state.get("edit_seq")) != snapshot_edit_seq:
                # A peer Stop published new dirt after our snapshot. Allow only when BOTH that
                # peer and this Stop independently saw an allow-worthy tree; otherwise this Stop
                # may be looking at un-reviewed dirt, so never allow.
                if state.get("turn_completed") is True and candidate_allow is not None:
                    return {"decision": "allow"}
                if candidate_allow is None and state.get("turn_completed") is True:
                    # Clear ONLY the completion marker: a later text-less Stop must not
                    # short-circuit to allow before re-auditing the still-dirty tree.
                    state["turn_completed"] = False
                    _write_session(session_path, state)
                return {
                    "decision": "continue",
                    "reason": (
                        "Oh-Bros detected concurrent direct core source edits during the Stop check. "
                        'Please arrange an external blind review with `role="verify_review"` and '
                        '`review_target="workspace_diff"` before stopping.'
                    ),
                }
            if (
                bumped_edit_at is None
                and _int_field(state.get("completed_seq")) != snapshot_completed_seq
                and state.get("turn_completed") is True
            ):
                # A peer Stop completed this turn after our snapshot: allow without writing.
                return {"decision": "allow"}
            # All CAS checks passed: only now may this Stop persist fingerprints / reopen the turn.
            if workspace_clocks is not None:
                state["workspace_edits"] = workspace_clocks
            if updated_seen_fps is not None:
                state["seen_dirty_fingerprints"] = updated_seen_fps
            if bumped_edit_at is not None:
                state["last_edit_at"] = bumped_edit_at
                state["stop_review_blocks"] = 0
                state["reminded_stop_review"] = False
                # A post-review shell write / revert means the completed turn is dirty again:
                # reopen it so a later text-less Stop cannot short-circuit past this check.
                state["turn_completed"] = False
                # Also fence overlapping Stops that scanned a clean tree before this dirt landed.
                state["edit_seq"] = _int_field(state.get("edit_seq")) + 1
            if candidate_allow is not None:
                _mark_turn_completed(state)
                _write_session(session_path, state)
                scope.stop_turn = turn_started_at
                return candidate_allow
            blocks = _int_field(state.get("stop_review_blocks"))
            total_blocks = _int_field(state.get("stop_review_blocks_total"))
            total_cap = _stop_max_blocks_total()
            if blocks < _STOP_MAX_BLOCKS and total_blocks < total_cap:
                state["stop_review_blocks"] = blocks + 1
                state["stop_review_blocks_total"] = total_blocks + 1
                state["reminded_stop_review"] = True
                _write_session(session_path, state)
                return {
                    "decision": "continue",
                    "reason": (
                        "Oh-Bros recorded direct edits to core source files exceeding the fast-path threshold. "
                        'Please arrange an external blind review with `role="verify_review"` and '
                        '`review_target="workspace_diff"`, or confirm a low-risk exemption before stopping.'
                    ),
                }
            _mark_turn_completed(state)
            _write_session(session_path, state)
            scope.stop_turn = turn_started_at
            return {
                "decision": "allow",
                "systemMessage": _stop_cap_unblock_message(
                    total_blocks=total_blocks, total_cap=total_cap
                ),
            }
    return {"decision": "allow"}


def run_hook(event: str) -> int:
    stdin_buf = getattr(sys.stdin, "buffer", None)
    if stdin_buf is not None:
        raw = bytes(stdin_buf.read()).decode("utf-8", errors="replace")
    else:
        raw = sys.stdin.read()
    try:
        payload = json.loads(raw) if raw.strip() else {}
    except json.JSONDecodeError:
        payload = {}
    if not isinstance(payload, dict):
        payload = {}

    if event in ("pre-invocation", "stop"):
        payload = _transcript_session_payload(payload)
    if not _has_host_identity(payload) and _is_worker_hook(payload):
        out = _worker_hook_response(event, payload)
    elif event == "session-start":
        out = handle_session_start(payload)
    elif event == "pre-tool":
        out = handle_pre_tool(payload)
    elif event == "post-tool":
        out = handle_post_tool(payload)
    elif event == "pre-invocation":
        out = handle_pre_invocation(payload)
    elif event == "stop":
        out = handle_stop(payload)
    else:
        out = {}

    rendered = json.dumps(out, ensure_ascii=False) + "\n"
    stdout_buf = getattr(sys.stdout, "buffer", None)
    if stdout_buf is not None:
        sys.stdout.flush()
        stdout_buf.write(rendered.encode("utf-8"))
        stdout_buf.flush()
    else:
        sys.stdout.write(rendered)
        sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(run_hook(sys.argv[1] if len(sys.argv) > 1 else ""))
