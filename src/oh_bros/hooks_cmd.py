"""Cross-platform all-Python Antigravity lifecycle hooks (`oh-bros hook <event>`).

Eliminates OS shell script differences (`cmd /c` vs `sh -c`) by handling Antigravity's
camelCase JSON stdin/stdout protocol natively in Python.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import time
from contextlib import closing, contextmanager, suppress
from hashlib import sha256
from pathlib import Path, PureWindowsPath
from typing import Any, Iterator

from oh_bros.contracts import utc_now_iso
from oh_bros.discovery.engine import DiscoveryEngine, _read_json_dict, resolve_host_native_family
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger

# Strict allowlist: ONLY `oh-bros exec t-<10 hex chars>` (with optional quoted absolute executable path)
_ALLOWED_EXEC_RE = re.compile(
    r'^\s*(?:&\s*)?(?:"[^"\r\n]*oh-bros(?:\.exe)?"|oh-bros(?:\.exe)?)\s+exec\s+t-[a-f0-9]{10}\s*$',
    re.IGNORECASE,
)

# Deny direct invocations of managed external CLIs bypassing Oh-Bros
_DIRECT_CLI_RE = re.compile(
    r'^\s*(?:&\s*)?["\']?(?:[^"\'\s]*[/\\])?(?:claude|codex|dsh|deepseek-harness)(?:\.exe|\.cmd)?["\']?(?:\s|$)',
    re.IGNORECASE,
)

_SOURCE_SUFFIXES = {
    ".py", ".ts", ".tsx", ".js", ".jsx", ".go", ".rs", ".java",
    ".c", ".cpp", ".h", ".cs", ".rb", ".php",
}
_IGNORED_DIRS = {"scratch", ".gemini", ".system_generated", "tests", "tmp", "temp", ".tmp", ".temp"}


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
            write_text_atomic(path, json.dumps({"modelName": name}))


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
    return {
        "started_at": utc_now_iso(), "core_files": [], "reminded_delegate": False,
        "reminded_stop_pending": [], "reminded_stop_review": False,
    }


def _write_session(path: Path, state: dict[str, Any]) -> None:
    temporary_path = path.with_suffix(".tmp")
    temporary_path.write_text(json.dumps(state, ensure_ascii=True), encoding="utf-8")
    temporary_path.replace(path)


def _normalize_root(path: str) -> str:
    return os.path.normcase(os.path.realpath(os.path.abspath(os.path.expanduser(path))))


def _workspace_root(payload: dict[str, Any]) -> str | None:
    workspace = payload.get("workspaceRoot") or payload.get("cwd")
    return _normalize_root(workspace) if isinstance(workspace, str) and workspace else None


def _load_session(path: Path, workspace_root: str | None) -> dict[str, Any]:
    """Initialize the session or remember new workspace information while holding its lock."""
    state = _read_session(path)
    if workspace_root and state.get("workspace_root") != workspace_root:
        state["workspace_root"] = workspace_root
        _write_session(path, state)
    elif not path.exists():
        _write_session(path, state)
    return state


def _edit_context(payload: dict[str, Any]) -> tuple[str | None, str | None]:
    workspace_root = _workspace_root(payload)
    tool_call = payload.get("toolCall")
    args = tool_call.get("args") if isinstance(tool_call, dict) else None
    if not isinstance(args, dict):
        return workspace_root, None
    target = args.get("Path") or args.get("path") or args.get("TargetFile")
    if not isinstance(target, str) or not target.strip():
        return workspace_root, None
    source = Path(os.path.expanduser(target).replace("\\", "/"))
    if source.suffix.lower() not in _SOURCE_SUFFIXES:
        return workspace_root, None
    workspace = payload.get("workspaceRoot") or payload.get("cwd")
    base = Path(os.path.abspath(os.path.expanduser(workspace))) if isinstance(workspace, str) and workspace else Path.cwd()
    absolute = Path(os.path.abspath(base / source))
    if absolute.is_relative_to(base):
        source = absolute.relative_to(base)
    else:
        source = absolute
        temp_dirs = (os.environ.get(key) for key in ("TMPDIR", "TEMP", "TMP"))
        if any(temp_dir and absolute.is_relative_to(Path(os.path.abspath(temp_dir))) for temp_dir in temp_dirs):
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
    with closing(sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True, timeout=0.25)) as conn:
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


def handle_session_start(payload: dict[str, Any]) -> dict[str, Any]:
    """Run <200ms incremental L0 discovery and inject compact roster summary."""
    _record_host_model(payload)
    paths = resolve_paths()
    ensure_dirs(paths)
    session_path = _session_path(payload, paths.data_dir)
    if session_path is not None:
        with suppress(OSError, ValueError), _session_lock(session_path):
            _load_session(session_path, _workspace_root(payload))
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

    msg = f"[Oh-Bros Roster] Ready: {', '.join(ready) or 'none'}."
    if alerts:
        msg += f" Alerts: {', '.join(alerts)}."
    msg += " Use `oh_bros_discover` / `oh_bros_prepare` + background `oh-bros exec <task_id>` to collaborate."

    return {
        "injectSteps": [
            {
                "systemMessage": {
                    "systemMessage": msg,
                }
            }
        ]
    }


def handle_pre_tool(payload: dict[str, Any]) -> dict[str, Any]:
    """Allow strict `oh-bros exec <task_id>`; block direct raw external CLI invocations."""
    _record_host_model(payload)
    tool_call = payload.get("toolCall", {})
    args = tool_call.get("args", {}) if isinstance(tool_call, dict) else {}
    cmd = str(args.get("CommandLine") or args.get("command") or "")

    # Never allow shell chaining characters to smuggle commands alongside `oh-bros exec`
    if _ALLOWED_EXEC_RE.match(cmd) and not any(tok in cmd for tok in (";", "&&", "||", "|", "`", "$(")):
        return {
            "decision": "allow",
            "reason": "Oh-Bros approved worker execution command.",
        }

    if _DIRECT_CLI_RE.match(cmd):
        return {
            "decision": "deny",
            "reason": (
                "Direct invocation of external coding agent CLIs is blocked by Oh-Bros. "
                "Call `oh_bros_prepare` and run the returned `oh-bros exec <task_id>` instead."
            ),
        }

    return {"decision": "ask"}


def handle_post_tool(payload: dict[str, Any]) -> dict[str, Any]:
    """Record unique direct source edits without affecting the tool result."""
    _record_host_model(payload)
    with suppress(OSError, ValueError):
        workspace_root, source_path = _edit_context(payload)
        if workspace_root is not None or source_path is not None:
            session_path = _session_path(payload, resolve_paths().data_dir)
            if session_path is not None:
                with _session_lock(session_path):
                    state = _load_session(session_path, workspace_root)
                    core_files = set(state["core_files"])
                    if source_path is not None and source_path not in core_files:
                        state["core_files"] = sorted(core_files | {source_path})
                        _write_session(session_path, state)
    return {}


def handle_pre_invocation(payload: dict[str, Any]) -> dict[str, Any]:
    """Suggest delegation once per conversation after three direct source edits."""
    _record_host_model(payload)
    with suppress(OSError, ValueError, sqlite3.Error):
        paths = resolve_paths()
        session_path = _session_path(payload, paths.data_dir)
        if session_path is None or not session_path.exists():
            return {}
        with _session_lock(session_path):
            state = _load_session(session_path, _workspace_root(payload))
            if len(state["core_files"]) < 3 or state.get("reminded_delegate"):
                return {}
            if _has_external_task(
                paths.db_path, "tasks.created_at >= ?", (state["started_at"],),
                state.get("workspace_root"),
            ):
                return {}
            state["reminded_delegate"] = True
            _write_session(session_path, state)
        return {
            "injectSteps": [{"systemMessage": {"systemMessage": (
                "[Oh-Bros Player-Coach Reminder] You've edited at least three core source files "
                "directly in this conversation. Consider delegating the next substantial change "
                "through `oh_bros_prepare` with a focused `write_scope`."
            )}}]
        }
    return {}


def _prepared_task_ids(db_path: Path, workspace_root: str | None, started_at: str | None = None) -> list[str]:
    condition = "tasks.state = 'prepared'"
    parameters: tuple[str, ...] = ()
    if started_at is not None:
        condition += " AND tasks.created_at >= ?"
        parameters = (started_at,)
    return _external_task_ids(db_path, condition, parameters, workspace_root)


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


def handle_stop(payload: dict[str, Any]) -> dict[str, Any]:
    """Remind once per conversation about scoped CLI tasks and direct-edit review."""
    _record_host_model(payload)
    with suppress(OSError, ValueError, sqlite3.Error):
        paths = resolve_paths()
        workspace_root = _workspace_root(payload)
        continuing = payload.get("continuationActive")
        if continuing and workspace_root is None:
            return {"decision": "allow"}
        session_path = _session_path(payload, paths.data_dir)
        if session_path is None:
            if continuing:
                return {"decision": "allow"}
            return _pending_reminder(_prepared_task_ids(paths.db_path, workspace_root))
        with _session_lock(session_path):
            existing_session = session_path.exists()
            if not existing_session and workspace_root is None:
                return {"decision": "allow"}
            state = _load_session(session_path, workspace_root)
            if continuing:
                return {"decision": "allow"}
            workspace_root = state.get("workspace_root")
            # With no earlier session event, the first Stop can identify tasks only by workspace.
            started_at = state["started_at"] if existing_session else None
            pending = _prepared_task_ids(paths.db_path, workspace_root, started_at)
            if pending:
                raw_reminded = state.get("reminded_stop_pending")
                reminded = set(raw_reminded) if isinstance(raw_reminded, list) else set()
                new_ids = [task_id for task_id in pending if task_id not in reminded]
                if new_ids:
                    state["reminded_stop_pending"] = sorted(reminded.union(new_ids))
                    _write_session(session_path, state)
                    return _pending_reminder(new_ids)
            if len(state["core_files"]) < 2 or state.get("reminded_stop_review"):
                return {"decision": "allow"}
            if not _has_external_task(
                paths.db_path,
                "tasks.role = 'verify_review' AND LOWER(tasks.family) NOT IN (?, 'unknown', '') "
                "AND tasks.state IN ('succeeded', 'accepted') AND tasks.created_at >= ?",
                (resolve_host_native_family(paths)[0].casefold(), state["started_at"]),
                workspace_root,
            ):
                state["reminded_stop_review"] = True
                _write_session(session_path, state)
                return {
                    "decision": "continue",
                    "reason": (
                        "Oh-Bros recorded direct edits to at least two core source files. "
                        'Please arrange an external blind review with `role="verify_review"` and '
                        '`review_target="workspace_diff"`, or confirm a low-risk exemption before stopping.'
                    ),
                }
    return {"decision": "allow"}


def run_hook(event: str) -> int:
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

    sys.stdout.write(json.dumps(out, ensure_ascii=False) + "\n")
    sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(run_hook(sys.argv[1] if len(sys.argv) > 1 else ""))
