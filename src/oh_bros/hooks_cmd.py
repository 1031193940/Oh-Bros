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
from contextlib import closing, contextmanager, suppress
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path, PureWindowsPath
from typing import Any, Iterator

from oh_bros.host_family import resolve_host_native_family
from oh_bros.paths import ensure_dirs, resolve_paths

# Strict allowlist: ONLY `oh-bros exec t-<10 hex chars>` (with optional quoted absolute executable path)
_ALLOWED_EXEC_RE = re.compile(
    r'^\s*(?:&\s*)?(?:"[^"\r\n]*oh-bros(?:\.exe)?"|oh-bros(?:\.exe)?)\s+exec\s+t-[a-f0-9]{10}\s*$',
    re.IGNORECASE,
)

_TASK_TOKEN_RE = re.compile(r"\[oh-bros\s+task=(t-[a-f0-9]{10})\]", re.IGNORECASE)
_TASK_ID_RE = re.compile(r"t-[a-f0-9]{10}", re.IGNORECASE)
_SAFE_RUN_ID_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9._-]{0,127}")
_ENV_ASSIGN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=.*$")
_SHORT_C_FLAG_RE = re.compile(r"^-[a-z]*c$", re.IGNORECASE)
_ABS_OR_REL_PATH_PREFIX_RE = re.compile(r"^(?:[A-Za-z]:[/\\]|\\\\|/|\.\.?[/\\])")

HOST_READ_FILES_NAME = "host_read_files.jsonl"
_READ_TOOL_NAMES = frozenset({"read_file", "Read", "view_file", "view_file_outline", "view_code_item"})
_READ_PATH_ARG_KEYS = ("Path", "path", "file_path", "AbsolutePath", "target_file")

_BLOCKED_CLIS = frozenset({"claude", "codex", "dsh", "deepseek-harness", "kimi", "kimi-code", "omp", "cursor-agent"})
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


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_utc_dt(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        dt = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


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


def _record_host_model(payload: dict[str, Any]) -> None:
    name = payload.get("modelName")
    if not isinstance(name, str):
        return
    name = name.strip()
    if not name or name.casefold() == "auto":
        return
    with suppress(OSError):
        path = resolve_paths().data_dir / "host_model.json"
        if _read_json_dict(path).get("modelName") != name:
            _write_text_atomic(path, json.dumps({"modelName": name}))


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
    return {
        "started_at": _utc_now_iso(),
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


def _read_session(path: Path) -> dict[str, Any]:
    with suppress(FileNotFoundError, ValueError):
        state = json.loads(path.read_text(encoding="utf-8"))
        if (
            isinstance(state, dict)
            and isinstance(state.get("started_at"), str)
            and isinstance(state.get("core_files"), list)
            and all(isinstance(file, str) for file in state["core_files"])
        ):
            return state
    return _default_session()


def _write_session(path: Path, state: dict[str, Any]) -> None:
    temporary_path = path.with_suffix(".tmp")
    temporary_path.write_text(json.dumps(state, ensure_ascii=True), encoding="utf-8")
    temporary_path.replace(path)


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


def _has_oh_bros_task_token(payload: dict[str, Any]) -> bool:
    """Detect `[oh-bros task=t-<10hex>]` in prompt fields (suppresses duplicate roster ONLY)."""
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


def _edit_context(payload: dict[str, Any]) -> tuple[str | None, str | None]:
    raw_workspace = _resolve_workspace_root(payload)
    workspace_root = _normalize_root(raw_workspace) if raw_workspace else None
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
    )
    if not isinstance(target, str) or not target.strip():
        return workspace_root, None
    source = Path(os.path.expanduser(target).replace("\\", "/"))
    if not _is_core_source_file(source):
        return workspace_root, None
    base = Path(os.path.abspath(os.path.expanduser(raw_workspace))) if raw_workspace else Path.cwd()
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
        if workspace_root is not None:
            query += " JOIN runs ON runs.run_id = tasks.run_id"
            run_columns = {column[1] for column in conn.execute("PRAGMA table_info(runs)")}
            conn.create_function("normalize_root", 1, _normalize_root)
            root = "normalize_root(runs.project_root)"
            if "norm_project_root" in run_columns:
                root = f"COALESCE(runs.norm_project_root, {root})"
            condition += f" AND {root} = ?"
            parameters = (*parameters, workspace_root)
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
    msg += " Use `oh_bros_discover` / `oh_bros_prepare` + background `oh-bros exec <task_id>` to collaborate."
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


def handle_session_start(payload: dict[str, Any]) -> dict[str, Any]:
    """Run <200ms incremental L0 discovery and inject compact roster summary (suppressed for subagents)."""
    _record_host_model(payload)
    paths = resolve_paths()
    ensure_dirs(paths)
    trusted_subagent = _is_trusted_subagent(payload)
    has_token = _has_oh_bros_task_token(payload)
    session_path = _session_path(payload, paths.data_dir)
    ws_root = _workspace_root(payload)
    already_subagent = False
    preexisting_dirty: dict[str, str] | None = None
    if session_path is not None and not session_path.exists() and ws_root and _is_git_workspace(Path(ws_root)):
        dirty_now, scan_ok = _discover_dirty_core_files(ws_root)
        if scan_ok:
            preexisting_dirty = {_normalize_root(fp): _content_fingerprint(fp) for fp in dirty_now}

    if session_path is not None:
        with suppress(OSError, ValueError), _session_lock(session_path):
            existed = session_path.exists()
            state = _load_session(session_path, ws_root)
            changed = False
            if not existed and preexisting_dirty is not None:
                state["preexisting_dirty"] = preexisting_dirty
                changed = True
            if trusted_subagent and state.get("is_subagent") is not True:
                state["is_subagent"] = True
                changed = True
            if changed:
                _write_session(session_path, state)
            already_subagent = state.get("is_subagent") is True

    if trusted_subagent or already_subagent or has_token:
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
        with suppress(OSError, ValueError), _session_lock(session_path):
            state = _load_session(session_path, _workspace_root(payload))
            if state.get("roster_announced") is not True:
                state["roster_announced"] = True
                _write_session(session_path, state)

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


def _tokenize_segment_with_spans(segment: str) -> list[tuple[str, int, int]]:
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


def _handle_invoke_subagent(payload: dict[str, Any], args: dict[str, Any]) -> dict[str, Any]:
    targets: list[tuple[int | None, str, list[str]]] = []
    subagents = args.get("Subagents")
    if isinstance(subagents, list):
        for idx, item in enumerate(subagents):
            if not isinstance(item, dict):
                continue
            prompt = item.get("Prompt")
            if isinstance(prompt, str):
                tids = [m.lower() for m in _TASK_TOKEN_RE.findall(prompt)]
                if tids:
                    targets.append((idx, prompt, tids))
    elif isinstance(args.get("Prompt"), str):
        prompt = args["Prompt"]
        tids = [m.lower() for m in _TASK_TOKEN_RE.findall(prompt)]
        if tids:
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
                + "runs.project_root, "
                + ("runs.norm_project_root AS norm_project_root " if has_norm_root else "NULL AS norm_project_root ")
                + f"FROM tasks JOIN runs ON runs.run_id = tasks.run_id WHERE tasks.task_id IN ({placeholders})"
            )
            for row in conn.execute(query, all_tids):
                task_rows[str(row["task_id"]).lower()] = dict(row)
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
            if workspace_root is not None:
                raw_norm = row.get("norm_project_root")
                task_root = str(raw_norm) if isinstance(raw_norm, str) and raw_norm else _normalize_root(str(row["project_root"]))
                if task_root != workspace_root:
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


def handle_pre_tool(payload: dict[str, Any]) -> dict[str, Any]:
    """Validate `run_command` (allow `oh-bros exec`, block direct CLIs) and `invoke_subagent`."""
    _record_host_model(payload)
    tool_call = payload.get("toolCall")
    tool_name = str(tool_call.get("name") or "").strip() if isinstance(tool_call, dict) else ""
    raw_args = tool_call.get("args") if isinstance(tool_call, dict) else {}
    args = raw_args if isinstance(raw_args, dict) else {}

    if tool_name == "invoke_subagent":
        return _handle_invoke_subagent(payload, args)

    cmd = str(args.get("CommandLine") or args.get("command") or "")

    # Never allow shell chaining characters to smuggle commands alongside `oh-bros exec`
    if _ALLOWED_EXEC_RE.match(cmd) and not any(tok in cmd for tok in (";", "&&", "||", "|", "`", "$(", "\n", "\r")):
        return {
            "decision": "allow",
            "reason": "Oh-Bros approved worker execution command.",
        }

    if _command_invokes_direct_cli(cmd):
        return {
            "decision": "deny",
            "reason": (
                "Direct invocation of external coding agent CLIs is blocked by Oh-Bros. "
                "Call `oh_bros_prepare` and run the returned `oh-bros exec <task_id>` instead."
            ),
        }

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
        token = _TASK_TOKEN_RE.search(raw)
        if token is not None:
            return token.group(1).lower()
        direct = _TASK_ID_RE.fullmatch(raw.strip())
        if direct is not None:
            return direct.group(0).lower()
    for key in ("prompt", "userPrompt", "initialPrompt", "message"):
        raw = payload.get(key)
        if isinstance(raw, str):
            token = _TASK_TOKEN_RE.search(raw)
            if token is not None:
                return token.group(1).lower()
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
        if workspace_root:
            # Even with an explicit task token, a payload-declared workspace must match the run's
            # project root: a token from repo A must never harvest reads performed in repo B.
            conn.create_function("normalize_root", 1, _normalize_root)
            root_expr = "normalize_root(runs.project_root)"
            if "norm_project_root" in run_cols:
                root_expr = f"COALESCE(runs.norm_project_root, {root_expr})"
            conditions.append(f"{root_expr} = ?")
            parameters.append(workspace_root)
        query = (
            "SELECT tasks.task_id, tasks.run_id, tasks.attempt, tasks.state "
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
    if not rows:
        return
    recorded_path = raw_path
    if workspace_root:
        # Receipts are version-bound to the reviewed tree: store an absolute path resolved against
        # the declared workspace so a relative receipt can never be reinterpreted later.
        candidate = Path(os.path.expanduser(raw_path))
        if not candidate.is_absolute():
            candidate = Path(workspace_root) / candidate
        recorded_path = os.path.abspath(str(candidate))
    elif not Path(os.path.expanduser(raw_path)).is_absolute():
        # No declared workspace => a bare relative receipt has no verifiable source tree (it could
        # be the reviewer's own base worktree). Fail closed instead of logging an unbound path.
        return
    line = json.dumps(
        {"ts": _utc_now_iso(), "tool": tool_name, "path": recorded_path}, ensure_ascii=False
    ) + "\n"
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
        log_dir = paths.runs_dir / run_id / "tasks" / task_id / f"a{attempt_num}"
        log_path = log_dir / HOST_READ_FILES_NAME
        if _has_reparse_or_symlink_ancestor(log_path, stop_at=paths.runs_dir):
            continue
        log_dir.mkdir(parents=True, exist_ok=True)
        with _session_lock(log_path.with_name(HOST_READ_FILES_NAME + ".lock")):
            with log_path.open("a", encoding="utf-8") as stream:
                stream.write(line)


def handle_post_tool(payload: dict[str, Any]) -> dict[str, Any]:
    """Record direct core-source edits, advancing edit_seq/last_edit_at and resetting Stop block cap."""
    _record_host_model(payload)
    with suppress(OSError, ValueError, sqlite3.Error):
        _record_native_review_read(payload)
    with suppress(OSError, ValueError):
        workspace_root, source_path = _edit_context(payload)
        if workspace_root is not None or source_path is not None:
            session_path = _session_path(payload, resolve_paths().data_dir)
            if session_path is not None:
                # Never populate `preexisting_dirty` inside `handle_post_tool`: only `SessionStart`
                # snapshots pre-session dirty files (otherwise shell-first edits would be whitelisted).
                source_fp = _content_fingerprint(source_path) if source_path is not None else None
                with _session_lock(session_path):
                    state = _load_session(session_path, workspace_root)
                    if source_path is not None:
                        core_files = set(state["core_files"])
                        if source_path not in core_files:
                            state["core_files"] = sorted(core_files | {source_path})
                        raw_pre = state.get("preexisting_dirty")
                        if isinstance(raw_pre, dict):
                            raw_pre.pop(_normalize_root(source_path), None)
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
                            seen_fps[fp_key] = source_fp
                            state["seen_dirty_fingerprints"] = seen_fps
                        state["last_edit_at"] = _utc_now_iso()
                        state["edit_seq"] = _int_field(state.get("edit_seq")) + 1
                        state["stop_review_blocks"] = 0
                        state["reminded_stop_review"] = False
                        _write_session(session_path, state)
    return {}


def handle_pre_invocation(payload: dict[str, Any]) -> dict[str, Any]:
    """Inject read-only cached roster once (when not subagent) and Player-Coach delegation reminder."""
    _record_host_model(payload)
    with suppress(OSError, ValueError, sqlite3.Error):
        paths = resolve_paths()
        session_path = _session_path(payload, paths.data_dir)
        if session_path is None:
            return {}

        trusted_subagent = _is_trusted_subagent(payload)
        has_token = _has_oh_bros_task_token(payload)
        if not session_path.exists() and not trusted_subagent:
            if has_token or not paths.db_path.is_file():
                return {}

        steps: list[dict[str, Any]] = []
        with _session_lock(session_path):
            state = _load_session(session_path, _workspace_root(payload))
            changed = False
            if trusted_subagent and state.get("is_subagent") is not True:
                state["is_subagent"] = True
                changed = True

            is_subagent = state.get("is_subagent") is True

            if not is_subagent and not has_token and not state.get("roster_announced"):
                roster_msg: str | None = None
                with suppress(OSError, sqlite3.Error, ValueError):
                    roster_msg = _read_cached_roster(paths.db_path)
                if roster_msg:
                    state["roster_announced"] = True
                    changed = True
                    steps.append({"systemMessage": {"systemMessage": roster_msg}})

            if not is_subagent and len(state["core_files"]) >= 3 and not state.get("reminded_delegate"):
                has_ext: bool | None
                try:
                    has_ext = _has_external_task(
                        paths.db_path,
                        "tasks.created_at >= ?",
                        (state["started_at"],),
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

            if changed:
                _write_session(session_path, state)

        if steps:
            return {"injectSteps": steps}
    return {}


# ── 5A: Bounded Stop Hook helpers (out-of-lock diff + strict review check) ───


def _prepared_task_ids(db_path: Path, workspace_root: str | None, started_at: str | None = None) -> list[str]:
    condition = "tasks.state = 'prepared'"
    parameters: tuple[str, ...] = ()
    if started_at is not None:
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


def _discover_dirty_core_files(
    workspace_root: str | None, repo_top_out: list[Path] | None = None,
) -> tuple[list[str], bool]:
    """Git-truth dirty/untracked core files (bounded by `_STOP_GIT_TIMEOUT_S`).

    Returns `(dirty_core_files, scan_ok)`. Outside a Git workspace returns `([], True)`;
    inside a Git workspace, git timeout or non-zero `git status` returns `([], False)` so Stop fails closed.
    When `repo_top_out` is given, the resolved top-level is appended so Stop can reuse it.
    """
    if not workspace_root:
        return [], True
    root = Path(workspace_root)
    if not root.is_dir() or not _is_git_workspace(root):
        return [], True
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
            ["-c", "core.quotePath=false", "status", "--porcelain=v1", "-z", "--untracked-files=all", "--no-renames"],
        )
    except (OSError, subprocess.SubprocessError):
        return [], False
    if status_res.returncode != 0:
        return [], False
    for record in (status_res.stdout or "").split("\0"):
        if len(record) > 3:
            names.add(record[3:])
    try:
        diff_res = _run_git_stop(repo_top, ["-c", "core.quotePath=false", "diff", "--name-only", "-z", "HEAD"])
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
            conn.create_function("normalize_root", 1, _normalize_root)
            root_expr = "normalize_root(runs.project_root)"
            if "norm_project_root" in run_cols:
                root_expr = f"COALESCE(runs.norm_project_root, {root_expr})"
            query = (
                "SELECT tasks.family, tasks.created_at, tasks.result_json, tasks.brief_json "
                "FROM tasks JOIN runs ON runs.run_id = tasks.run_id "
                f"WHERE {external} AND tasks.role = 'verify_review' "
                f"AND tasks.state IN ('succeeded', 'accepted') AND {root_expr} = ?"
            )
            rows = conn.execute(query, (workspace_root,)).fetchall()
    except (OSError, ValueError, sqlite3.Error):
        return False

    for row in rows:
        fam = str(row["family"] or "").strip().casefold()
        if not fam or fam in (host_fam_cf, "unknown"):
            continue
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

        review_target = observed.get("review_target")
        if review_target is None and isinstance(row["brief_json"], str) and row["brief_json"].strip():
            with suppress(ValueError):
                brief = json.loads(row["brief_json"])
                if isinstance(brief, dict):
                    review_target = brief.get("review_target")
        if review_target is not None:
            if not isinstance(review_target, str) or review_target.strip() not in _VALID_STOP_REVIEW_TARGETS:
                continue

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


def handle_stop(payload: dict[str, Any]) -> dict[str, Any]:
    """Bounded Stop hook (Decision 5A): pending tasks, out-of-lock diff gate, strict review check,
    a 2-block burst cap, and a 3-block per-session ceiling across fingerprint bumps."""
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
            return {"decision": "allow"}

        if session_path is None:
            return _pending_reminder(_safe_prepared_task_ids(paths.db_path, workspace_root))

        # Phase 1: Under lock — pending task reminders + snapshot edit state
        with _session_lock(session_path):
            existing_session = session_path.exists()
            if not existing_session and workspace_root is None:
                return {"decision": "allow"}
            state = _load_session(session_path, workspace_root)
            if state.get("is_subagent") is True:
                return {"decision": "allow"}
            effective_root = state.get("workspace_root")
            started_at = state["started_at"] if existing_session else None
            pending = _safe_prepared_task_ids(paths.db_path, effective_root, started_at)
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
            raw_last_edit = state.get("last_edit_at")
            last_edit_at = raw_last_edit if isinstance(raw_last_edit, str) and raw_last_edit else state["started_at"]

        # Phase 2: Out of lock — ALWAYS union session core_files with git-truth dirty/untracked core files
        # (mixed tool+shell edits & post-review shell writes), track content fingerprints, then count lines + verify review.
        dirty_core_files: list[str] = []
        current_dirty_fps: dict[str, str] = {}
        git_scan_ok = True
        repo_tops: list[Path] = []
        is_git_ws = bool(isinstance(effective_root, str) and effective_root and _is_git_workspace(Path(effective_root)))
        if isinstance(effective_root, str) and effective_root and is_git_ws:
            discovered, git_scan_ok = _discover_dirty_core_files(effective_root, repo_tops)
            for fp in discovered:
                fp_norm = _normalize_root(fp)
                cur_fp = _content_fingerprint(fp)
                if fp_norm in preexisting_dirty and preexisting_dirty[fp_norm] == cur_fp:
                    continue
                dirty_core_files.append(fp)
                current_dirty_fps[_fingerprint_key(fp, effective_root)] = cur_fp
            if (dirty_core_files or not git_scan_ok) and effective_root not in review_workspaces:
                review_workspaces.append(effective_root)
        repo_top = repo_tops[0] if repo_tops else None

        updated_seen_fps: dict[str, str] | None = None
        if is_git_ws and git_scan_ok:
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
        bumped_edit_at: str | None = None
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

        candidate_allow: dict[str, Any] | None = None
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

        # Phase 3: Re-acquire lock — ALWAYS verify edit_seq before returning allow OR consuming a block
        with _session_lock(session_path):
            state = _read_session(session_path)
            if _int_field(state.get("edit_seq")) != snapshot_edit_seq:
                return {
                    "decision": "continue",
                    "reason": (
                        "Oh-Bros detected concurrent direct core source edits during the Stop check. "
                        'Please arrange an external blind review with `role="verify_review"` and '
                        '`review_target="workspace_diff"` before stopping.'
                    ),
                }
            state_dirty = False
            if updated_seen_fps is not None:
                state["seen_dirty_fingerprints"] = updated_seen_fps
                state_dirty = True
            if bumped_edit_at is not None:
                state["last_edit_at"] = bumped_edit_at
                state["stop_review_blocks"] = 0
                state["reminded_stop_review"] = False
                state_dirty = True
            if candidate_allow is not None:
                if state_dirty:
                    _write_session(session_path, state)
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
            if state_dirty:
                _write_session(session_path, state)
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

    if event == "session-start":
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
