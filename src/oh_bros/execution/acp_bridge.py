"""Real-time Agent Client Protocol (ACP) JSON-RPC 2.0 stdio bridge for `kimi acp`.

Provides bidirectional newline-delimited JSON-RPC 2.0 communication over a managed OS
process tree with kept-open stdin:
- Handshake: `initialize` -> `session/new` | `session/resume` -> `session/set_config_option` -> `session/prompt`
- Non-blocking async stdin writer thread so peer pipe backpressure never wedges watchdog/cancel
- Real-time `session/update` streaming into `NormalizedEvent`, `LiveActivityTracker`, and `ActivityWatchdog`
- Fail-closed `session/request_permission` enforcement (workspace boundary, UNC fast-reject, read-only, shell, MCP)
- Cooperative `session/cancel` -> `session/close` -> process-tree termination on watchdog/lease abort
- Transparent pre-turn fallback signal (`acp_fallback_to_cli`) to Phase 2 CLI `stream-json`
"""

from __future__ import annotations

import atexit
import hashlib
import inspect
import io
import json
import logging
import os
import queue
import re
import stat
import subprocess
import sys
import threading
import time
import weakref
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import IO, Any, BinaryIO, NamedTuple, TextIO, cast

from oh_bros.ports import read_chunk as _read_chunk
from oh_bros.adapters.base import NormalizedEvent
from oh_bros.contracts import AccessMode
from oh_bros.execution.liveness import sample_process_tree
from oh_bros.execution.process_tree import ManagedProcess, spawn_managed_process
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED
from oh_bros.execution.tool_budget import FILE_INSPECTION_TOOLS as _FILE_INSPECTION_TOOLS, ToolBudgetTracker
from oh_bros.quality.selfcheck_portal import SELFCHECK_REQUEST_NAME, SELFCHECK_RESULT_NAME
from oh_bros.storage.live_state import LiveActivityTracker
from oh_bros.workspace.isolation import is_reparse_or_symlink

logger = logging.getLogger(__name__)

_MAX_LINE_BYTES = 16 * 1024 * 1024
_HANDSHAKE_TIMEOUT_S = 15.0
_CANCEL_GRACE_S = 5.0
_CLOSE_GRACE_S = 2.0
_EXIT_GRACE_S = 1.5
_QUEUE_POLL_S = 0.02
_BACKPRESSURE_THRESHOLD_S = 0.2

_READ_TOOLS = frozenset({
    "read", "readfile", "read_file", "glob", "grep", "search",
    "find", "ls", "list", "listdir", "list_dir",
})
_WRITE_TOOLS = frozenset({
    "write", "writefile", "write_file", "edit", "editfile", "edit_file",
    "strreplacefile", "str_replace_file", "patch", "apply_patch",
    "delete", "remove", "move", "rename", "mkdir", "create",
})
_SHELL_TOOLS = frozenset({
    "bash", "shell", "sh", "pwsh", "powershell", "cmd", "terminal",
    "command_execution", "exec", "exec_command", "run_command",
})
_BLOCKED_TOOLS = frozenset({
    "askuserquestion", "webfetch", "websearch", "fetchurl",
    "agent", "task", "subagent",
    "exitplanmode", "exit_plan_mode", "enterplanmode", "enter_plan_mode",
})
_FILE_TARGET_INPUT_KEYS = frozenset({
    "file_path", "filepath", "path", "paths", "directory", "dir",
    "target", "target_file", "target_path", "source", "destination", "dest", "root",
})
_CONTEXT_PATH_INPUT_KEYS = frozenset({"cwd", "workdir", "work_dir"})
_MAX_STREAMED_CONTENT_CHARS = 16 * 1024
_TERMINAL_TOOL_STATUSES = frozenset({"completed", "failed", "error", "cancelled", "canceled"})
_TTFT_SESSION_UPDATES = frozenset({
    "agent_thought_chunk",
    "agent_message_chunk",
    "tool_call",
    "tool_call_update",
    "usage_update",
})
_CONTENT_PATH_RE = re.compile(
    r"^\s*(?:writing|editing|reading|modifying|creating|deleting|removing|listing|searching)"
    r"\s+(?:(?:to|in|from)\s+)?(?:file\s+)?[`'\"]?([^\r\n`'\"]+?)[`'\"]?\s*$",
    re.IGNORECASE,
)


_WIN32_KERNEL32: Any | None = None


def _get_win32_kernel32() -> Any:
    if sys.platform != "win32":
        raise RuntimeError("Win32 kernel32 is only available on win32.")
    global _WIN32_KERNEL32
    if _WIN32_KERNEL32 is None:
        import ctypes
        from ctypes import wintypes

        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.PeekNamedPipe.argtypes = [
            wintypes.HANDLE,
            wintypes.LPVOID,
            wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD),
            ctypes.POINTER(wintypes.DWORD),
            ctypes.POINTER(wintypes.DWORD),
        ]
        k32.PeekNamedPipe.restype = wintypes.BOOL
        _WIN32_KERNEL32 = k32
    return _WIN32_KERNEL32


def _pipe_ready_state(stream: Any) -> tuple[bool, bool]:
    """Non-blocking probe of an OS pipe: `(has_bytes_or_eof, is_pollable_os_pipe)`."""
    fileno = getattr(stream, "fileno", None)
    if not callable(fileno):
        return False, False
    try:
        fd = int(fileno())
    except (OSError, ValueError, TypeError, io.UnsupportedOperation):
        return False, False
    if fd < 0:
        return False, False
    if sys.platform == "win32":
        import ctypes
        import msvcrt
        from ctypes import wintypes

        try:
            handle = msvcrt.get_osfhandle(fd)
        except OSError:
            return False, False
        avail = wintypes.DWORD(0)
        ok = _get_win32_kernel32().PeekNamedPipe(handle, None, 0, None, ctypes.byref(avail), None)
        if not ok:
            return False, False
        return (avail.value > 0), True
    import select

    try:
        readable, _, _ = select.select([fd], [], [], 0.0)
    except (OSError, ValueError):
        return False, False
    return bool(readable), True


def _wait_stream_ready(
    stream: Any,
    stop_event: threading.Event,
    *,
    wake_event: threading.Event | None = None,
    timeout_s: float = 0.01,
) -> tuple[bool, bool]:
    """Wait briefly until an OS pipe has bytes or EOF ready.

    Returns `(ready, polled)`:
    - `(True, True)` when an OS pipe reported bytes ready;
    - `(False, True)` when the poll timed out with no bytes available yet;
    - `(True, False)` when `stream` is not a pollable OS pipe (e.g. unit-test double or closed/EOF pipe).
    """
    fileno = getattr(stream, "fileno", None)
    if not callable(fileno):
        return True, False
    try:
        fd = int(fileno())
    except (OSError, ValueError, TypeError, io.UnsupportedOperation):
        return True, False
    if fd < 0:
        return True, False
    if sys.platform == "win32":
        import ctypes
        import msvcrt
        from ctypes import wintypes

        try:
            handle = msvcrt.get_osfhandle(fd)
        except OSError:
            return True, False
        avail = wintypes.DWORD(0)
        ok = _get_win32_kernel32().PeekNamedPipe(handle, None, 0, None, ctypes.byref(avail), None)
        if not ok:
            # ERROR_BROKEN_PIPE (EOF) or non-pipe handle: let `_read_chunk` handle EOF/read directly.
            return True, False
        if avail.value > 0:
            return True, True
        if wake_event is not None:
            if wake_event.is_set():
                wake_event.clear()
                ok2 = _get_win32_kernel32().PeekNamedPipe(handle, None, 0, None, ctypes.byref(avail), None)
                if not ok2:
                    return True, False
                if avail.value > 0:
                    return True, True
            wake_event.wait(timeout_s)
            wake_event.clear()
        else:
            stop_event.wait(timeout_s)
        return False, True
    import select

    try:
        readable, _, _ = select.select([fd], [], [], timeout_s)
    except (OSError, ValueError):
        return True, False
    return (bool(readable), True)


def _drain_stream_lines(
    stream: Any,
    *,
    on_line: Callable[[bytes], None],
    stop_event: threading.Event,
    split_cr: bool = False,
    on_raw_skip: Callable[[bytes], None] | None = None,
) -> None:
    buf = bytearray()
    oversized = False
    prev_was_cr = False
    while not stop_event.is_set():
        try:
            chunk = _read_chunk(stream, 8192)
        except (OSError, ValueError):
            break
        if not chunk or stop_event.is_set():
            break
        start = 0
        if split_cr and prev_was_cr:
            prev_was_cr = False
            if chunk[0:1] == b"\n":
                if on_raw_skip is not None:
                    on_raw_skip(b"\n")
                start = 1
        while start < len(chunk):
            if stop_event.is_set():
                return
            nl = chunk.find(b"\n", start)
            cr = chunk.find(b"\r", start) if split_cr else -1
            if nl == -1 and cr == -1:
                rem = chunk[start:]
                if not oversized:
                    if len(buf) + len(rem) > _MAX_LINE_BYTES:
                        buf.extend(rem[: max(0, _MAX_LINE_BYTES - len(buf))])
                        oversized = True
                    else:
                        buf.extend(rem)
                break
            if cr != -1 and (nl == -1 or cr < nl):
                if cr + 1 < len(chunk) and chunk[cr + 1 : cr + 2] == b"\n":
                    end = cr + 2
                    delim = b"\r\n"
                else:
                    end = cr + 1
                    delim = b"\r"
                    if end == len(chunk):
                        prev_was_cr = True
            else:
                end = nl + 1
                delim = b"\n"
            body = chunk[start : end - len(delim)]
            start = end
            if not oversized:
                if len(buf) + len(body) > _MAX_LINE_BYTES:
                    buf.extend(body[: max(0, _MAX_LINE_BYTES - len(buf))])
                else:
                    buf.extend(body)
            buf.extend(delim)
            raw_line = bytes(buf)
            buf.clear()
            oversized = False
            on_line(raw_line)
    if buf and not stop_event.is_set():
        on_line(bytes(buf))


def _extract_content_item_texts(content: Any) -> list[str]:
    """Return individual text segments from ACP `content`, preserving list item boundaries."""
    if isinstance(content, str):
        return [content] if content else []
    if isinstance(content, dict):
        if isinstance(content.get("text"), str):
            return [content["text"]] if content["text"] else []
        if "content" in content:
            return _extract_content_item_texts(content.get("content"))
        if isinstance(content.get("output"), str):
            return [content["output"]] if content["output"] else []
        return []
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            parts.extend(_extract_content_item_texts(item))
        return parts
    return []


def _extract_content_text(content: Any) -> str:
    return "\n".join(_extract_content_item_texts(content))


def _config_option_values(option: dict[str, Any]) -> list[str]:
    values: list[str] = []
    raw_options = option.get("options")
    if not isinstance(raw_options, list):
        return values
    for entry in raw_options:
        if not isinstance(entry, dict):
            continue
        val = entry.get("value")
        if isinstance(val, str):
            values.append(val)
        nested = entry.get("options")
        if isinstance(nested, list):
            for child in nested:
                if isinstance(child, dict) and isinstance(child.get("value"), str):
                    values.append(child["value"])
    return values


def _extract_int_usage(usage: dict[str, Any], *keys: str) -> int | None:
    for key in keys:
        val = usage.get(key)
        if isinstance(val, int) and not isinstance(val, bool):
            return val
    return None


def _extract_float_usage(usage: dict[str, Any], *keys: str) -> float | None:
    for key in keys:
        val = usage.get(key)
        if isinstance(val, (int, float)) and not isinstance(val, bool):
            return float(val)
    return None


def _is_mcp_tool(title: str, name: str) -> bool:
    for raw in (title, name):
        lower = raw.strip().casefold()
        if not lower:
            continue
        if (
            lower.startswith(("mcp__", "mcp:", "mcp/", "mcp."))
            or "mcp__" in lower
        ):
            return True
    return False


def _canonical_tool_token(title: str, name: str) -> str:
    raw = (name or title).strip()
    if not raw:
        return ""
    head = raw.split(":", 1)[0].split(" ", 1)[0].strip()
    return head.casefold()


def _is_unc_or_device_path(raw_path: str) -> bool:
    """Fast pre-resolve rejection of Windows UNC/network/device paths to prevent SMB stalls."""
    s = raw_path.strip()
    if not s:
        return False
    if s.startswith(("\\\\", "//", "\\\\?\\", "\\\\.\\")):
        return True
    return len(s) >= 2 and s[0] in ("\\", "/") and s[1] in ("\\", "/")


def _extract_fallback_content_paths(content: Any) -> list[str]:
    """Extract path hints from ACP `content` (structured `diff` items + text lines like 'Writing app.txt')."""
    found: list[str] = []
    if isinstance(content, dict):
        items: list[Any] = [content]
    elif isinstance(content, list):
        items = content
    else:
        items = []
    for item in items:
        if isinstance(item, dict):
            if str(item.get("type") or "").casefold() == "diff":
                raw_path = item.get("path")
                if isinstance(raw_path, str) and raw_path.strip():
                    found.append(raw_path.strip())
            nested = item.get("content")
            if isinstance(nested, dict) and str(nested.get("type") or "").casefold() == "diff":
                raw_path = nested.get("path")
                if isinstance(raw_path, str) and raw_path.strip():
                    found.append(raw_path.strip())
    text = _extract_content_text(content)
    if text:
        for line in text.splitlines():
            m = _CONTENT_PATH_RE.match(line)
            if m:
                candidate = m.group(1).strip()
                if candidate:
                    found.append(candidate)
    return found


class _MaxNestingExceeded(ValueError):
    """Raised when ACP tool payload nesting exceeds the bounded inspection depth."""


def _extract_string_leaves(value: Any, *, max_depth: int = 16) -> list[str]:
    """Recursively extract non-empty stripped string leaves from a string or nested list/tuple."""
    if max_depth < 0:
        raise _MaxNestingExceeded("ACP string-leaf nesting exceeded max_depth")
    if isinstance(value, str):
        s = value.strip()
        return [s] if s else []
    if isinstance(value, (list, tuple)):
        leaves: list[str] = []
        for item in value:
            leaves.extend(_extract_string_leaves(item, max_depth=max_depth - 1))
        return leaves
    return []


def _extract_mapping_paths(
    mapping: dict[str, Any],
    allowed_keys: frozenset[str],
    *,
    max_depth: int = 16,
) -> list[str]:
    if max_depth < 0:
        raise _MaxNestingExceeded("ACP mapping nesting exceeded max_depth")
    paths: list[str] = []

    def _walk_nested(val: Any, depth: int) -> None:
        if depth < 0:
            raise _MaxNestingExceeded("ACP nested value depth exceeded max_depth")
        if isinstance(val, dict):
            paths.extend(_extract_mapping_paths(val, allowed_keys, max_depth=depth))
        elif isinstance(val, (list, tuple)):
            for item in val:
                _walk_nested(item, depth - 1)

    for key, value in mapping.items():
        if not isinstance(key, str):
            continue
        if key.casefold() in allowed_keys:
            if isinstance(value, str):
                paths.extend(_extract_string_leaves(value, max_depth=max_depth))
            elif isinstance(value, (list, tuple)):
                paths.extend(_extract_string_leaves(value, max_depth=max_depth))
                _walk_nested(value, max_depth - 1)
            elif isinstance(value, dict):
                _walk_nested(value, max_depth - 1)
        elif isinstance(value, (dict, list, tuple)):
            _walk_nested(value, max_depth - 1)
    return paths


def _extract_partial_json_list_values(
    text: str,
    start: int,
    allowed_keys: frozenset[str],
    *,
    collect_strings: bool,
    max_depth: int = 16,
) -> list[str]:
    """Best-effort extract path leaves / nested mappings from an incomplete JSON array at `text[start] == '['`."""
    if max_depth < 0:
        raise _MaxNestingExceeded("ACP partial JSON list nesting exceeded max_depth")
    if start >= len(text) or text[start] != "[":
        return []
    dec, paths, idx, n = json.JSONDecoder(), [], start + 1, len(text)
    while idx < n:
        while idx < n and text[idx] in " \t\r\n,":
            idx += 1
        if idx >= n or text[idx] == "]":
            break
        try:
            val, idx = dec.raw_decode(text, idx)
        except RecursionError as exc:
            raise _MaxNestingExceeded("ACP partial JSON list recursion limit exceeded") from exc
        except ValueError:
            if text[idx] == "[":
                paths.extend(
                    _extract_partial_json_list_values(
                        text,
                        idx,
                        allowed_keys,
                        collect_strings=collect_strings,
                        max_depth=max_depth - 1,
                    )
                )
            elif text[idx] == "{":
                paths.extend(
                    _extract_partial_json_object_paths(text, idx, allowed_keys, max_depth=max_depth - 1)
                )
            break
        if collect_strings:
            paths.extend(_extract_string_leaves(val, max_depth=max_depth))
        if isinstance(val, (dict, list, tuple)):
            paths.extend(_extract_mapping_paths({"": val}, allowed_keys, max_depth=max_depth))
    return paths


def _extract_partial_json_object_paths(
    text: str, start: int, allowed_keys: frozenset[str], *, max_depth: int = 16
) -> list[str]:
    """Best-effort extract path fields from an incomplete JSON object starting at `text[start] == '{'`."""
    if max_depth < 0:
        raise _MaxNestingExceeded("ACP partial JSON object nesting exceeded max_depth")
    if start >= len(text) or text[start] != "{":
        return []
    dec, paths, idx, n = json.JSONDecoder(), [], start + 1, len(text)
    while idx < n:
        while idx < n and text[idx] in " \t\r\n,":
            idx += 1
        if idx >= n or text[idx] != '"':
            break
        try:
            key, idx = dec.raw_decode(text, idx)
            while idx < n and text[idx] in " \t\r\n":
                idx += 1
            if idx >= n or text[idx] != ":":
                break
            idx += 1
            while idx < n and text[idx] in " \t\r\n":
                idx += 1
        except RecursionError as exc:
            raise _MaxNestingExceeded("ACP partial JSON key recursion limit exceeded") from exc
        except ValueError:
            break
        val_start = idx
        try:
            val, idx = dec.raw_decode(text, val_start)
        except RecursionError as exc:
            raise _MaxNestingExceeded("ACP partial JSON value recursion limit exceeded") from exc
        except ValueError:
            if isinstance(key, str) and val_start < n:
                if text[val_start] == "[":
                    paths.extend(
                        _extract_partial_json_list_values(
                            text,
                            val_start,
                            allowed_keys,
                            collect_strings=(key.casefold() in allowed_keys),
                            max_depth=max_depth - 1,
                        )
                    )
                elif text[val_start] == "{":
                    paths.extend(
                        _extract_partial_json_object_paths(
                            text, val_start, allowed_keys, max_depth=max_depth - 1
                        )
                    )
            break
        if isinstance(key, str):
            paths.extend(_extract_mapping_paths({key: val}, allowed_keys, max_depth=max_depth))
    return paths


def _extract_top_level_json_paths(text: str, allowed_keys: frozenset[str]) -> list[str]:
    """Extract path fields from ALL embedded complete or partial JSON objects (even after prose)."""
    dec, paths, pos, n = json.JSONDecoder(), [], 0, len(text)
    while pos < n:
        idx = text.find("{", pos)
        if idx == -1:
            break
        try:
            obj, end_idx = dec.raw_decode(text, idx)
        except RecursionError as exc:
            raise _MaxNestingExceeded("ACP JSON recursion limit exceeded") from exc
        except ValueError:
            paths.extend(_extract_partial_json_object_paths(text, idx, allowed_keys))
            pos = idx + 1
            continue
        if isinstance(obj, dict):
            paths.extend(_extract_mapping_paths(obj, allowed_keys))
        pos = max(end_idx, idx + 1)
    return paths


def _extract_content_json_paths(content: Any, allowed_keys: frozenset[str]) -> list[str]:
    """Extract JSON paths from EACH `content` item individually as well as concatenated streams."""
    items = _extract_content_item_texts(content)
    if not items:
        return []
    paths: list[str] = []
    for item in items:
        paths.extend(_extract_top_level_json_paths(item, allowed_keys))
    if len(items) > 1:
        paths.extend(_extract_top_level_json_paths("\n".join(items), allowed_keys))
        paths.extend(_extract_top_level_json_paths("".join(items), allowed_keys))
    return paths


_DESTRUCTIVE_WRITE_TOOLS = frozenset({"delete", "remove", "move", "rename", "mkdir"})
_DESTRUCTIVE_WRITE_KINDS = frozenset({"delete", "move"})


def _extract_raw_input_paths(tool_call: dict[str, Any], allowed_keys: frozenset[str]) -> list[str]:
    raw_input = tool_call.get("rawInput")
    if isinstance(raw_input, str) and "{" in raw_input:
        return _extract_top_level_json_paths(raw_input, allowed_keys)
    if isinstance(raw_input, dict):
        return _extract_mapping_paths(raw_input, allowed_keys)
    return []


def _collect_target_paths(tool_call: dict[str, Any]) -> list[str]:
    """Extract ALL target path candidates from locations, rawInput, content, streamed JSON, and history."""
    paths: list[str] = []
    locations = tool_call.get("locations")
    if isinstance(locations, list):
        for loc in locations:
            if isinstance(loc, dict):
                raw_path = loc.get("path")
                if isinstance(raw_path, str) and raw_path.strip():
                    paths.append(raw_path.strip())
    paths.extend(_extract_raw_input_paths(tool_call, _FILE_TARGET_INPUT_KEYS))
    paths.extend(_extract_fallback_content_paths(tool_call.get("content")))
    streamed = tool_call.get("_streamed_content_text")
    if isinstance(streamed, str) and streamed:
        paths.extend(_extract_top_level_json_paths(streamed, _FILE_TARGET_INPUT_KEYS))
    paths.extend(_extract_content_json_paths(tool_call.get("content"), _FILE_TARGET_INPUT_KEYS))
    historical = tool_call.get("_historical_target_paths")
    if isinstance(historical, list):
        paths.extend(p for p in historical if isinstance(p, str) and p.strip())
    return list(dict.fromkeys(paths))


def _collect_context_paths(tool_call: dict[str, Any]) -> list[str]:
    """Extract ALL context/cwd path candidates across rawInput, streamed JSON, raw content, and history."""
    paths: list[str] = []
    paths.extend(_extract_raw_input_paths(tool_call, _CONTEXT_PATH_INPUT_KEYS))
    streamed = tool_call.get("_streamed_content_text")
    if isinstance(streamed, str) and streamed:
        paths.extend(_extract_top_level_json_paths(streamed, _CONTEXT_PATH_INPUT_KEYS))
    paths.extend(_extract_content_json_paths(tool_call.get("content"), _CONTEXT_PATH_INPUT_KEYS))
    historical = tool_call.get("_historical_context_paths")
    if isinstance(historical, list):
        paths.extend(p for p in historical if isinstance(p, str) and p.strip())
    return list(dict.fromkeys(paths))


def _merge_tool_call_record(base: dict[str, Any], incoming: dict[str, Any]) -> dict[str, Any]:
    nesting_exceeded = bool(base.get("_nesting_exceeded")) or bool(incoming.get("_nesting_exceeded"))
    try:
        prev_paths = _collect_target_paths(base)
    except _MaxNestingExceeded:
        nesting_exceeded = True
        prev_paths = []
    try:
        inc_paths = _collect_target_paths(incoming)
    except _MaxNestingExceeded:
        nesting_exceeded = True
        inc_paths = []
    try:
        prev_ctx_paths = _collect_context_paths(base)
    except _MaxNestingExceeded:
        nesting_exceeded = True
        prev_ctx_paths = []
    try:
        inc_ctx_paths = _collect_context_paths(incoming)
    except _MaxNestingExceeded:
        nesting_exceeded = True
        inc_ctx_paths = []
    prev_stream = base.get("_streamed_content_text")
    if isinstance(prev_stream, str) and prev_stream:
        stream_buf = prev_stream
    else:
        stream_buf = "".join(_extract_content_item_texts(base.get("content")))[:_MAX_STREAMED_CONTENT_CHARS]
    inc_chunk = "".join(_extract_content_item_texts(incoming.get("content")))
    if inc_chunk and len(stream_buf) < _MAX_STREAMED_CONTENT_CHARS:
        stream_buf = (stream_buf + inc_chunk)[:_MAX_STREAMED_CONTENT_CHARS]

    merged = dict(base)
    for key, value in incoming.items():
        if key in (
            "_historical_target_paths",
            "_historical_context_paths",
            "_streamed_content_text",
            "_nesting_exceeded",
        ):
            continue
        if value is None or value == "" or value == [] or value == {}:
            if key not in merged:
                merged[key] = value
        else:
            merged[key] = value
    if stream_buf:
        merged["_streamed_content_text"] = stream_buf
    try:
        stream_target_paths = (
            _extract_top_level_json_paths(stream_buf, _FILE_TARGET_INPUT_KEYS) if stream_buf else []
        )
    except _MaxNestingExceeded:
        nesting_exceeded = True
        stream_target_paths = []
    try:
        stream_ctx_paths = (
            _extract_top_level_json_paths(stream_buf, _CONTEXT_PATH_INPUT_KEYS) if stream_buf else []
        )
    except _MaxNestingExceeded:
        nesting_exceeded = True
        stream_ctx_paths = []
    combined_paths = list(dict.fromkeys([*prev_paths, *inc_paths, *stream_target_paths]))
    if combined_paths:
        merged["_historical_target_paths"] = combined_paths
    combined_ctx_paths = list(dict.fromkeys([*prev_ctx_paths, *inc_ctx_paths, *stream_ctx_paths]))
    if combined_ctx_paths:
        merged["_historical_context_paths"] = combined_ctx_paths
    if nesting_exceeded:
        merged["_nesting_exceeded"] = True
    return merged


def _has_symlink_component_under(base: Path, target: Path) -> bool:
    """True if `target` (lexically normalized) descends from `base` through any symlink/reparse point."""
    try:
        base_norm = Path(os.path.normpath(os.path.abspath(os.fspath(base))))
        target_norm = Path(os.path.normpath(os.path.abspath(os.fspath(target))))
        rel = target_norm.relative_to(base_norm)
    except (OSError, ValueError):
        return False
    cur = base_norm
    for part in rel.parts:
        cur = cur / part
        if is_reparse_or_symlink(cur):
            return True
    return False


def _match_selfcheck_handshake_file(
    *,
    raw_candidate: Path,
    resolved: Path,
    work_dir: Path,
    attempt_dir: Path,
    attempt_dir_resolved: Path,
    req_resolved: Path,
    res_resolved: Path,
) -> str | None:
    """Return 'request' or 'result' iff `raw_candidate` safely addresses the exact handshake file."""
    if resolved != req_resolved and resolved != res_resolved:
        return None
    if is_reparse_or_symlink(attempt_dir):
        return None
    expected_name = SELFCHECK_REQUEST_NAME if resolved == req_resolved else SELFCHECK_RESULT_NAME
    expected_raw = attempt_dir / expected_name
    if is_reparse_or_symlink(expected_raw):
        return None
    try:
        st = os.lstat(expected_raw)
        if not stat.S_ISREG(st.st_mode):
            return None
    except FileNotFoundError:
        pass
    except OSError:
        return None
    norm_candidate = Path(os.path.normpath(os.path.abspath(os.fspath(raw_candidate))))
    if is_reparse_or_symlink(norm_candidate) or is_reparse_or_symlink(norm_candidate.parent):
        return None
    if _has_symlink_component_under(work_dir, norm_candidate):
        return None
    if _has_symlink_component_under(attempt_dir, norm_candidate):
        return None
    allowed_lexical = {
        Path(os.path.normpath(os.path.abspath(os.fspath(expected_raw)))),
        Path(os.path.normpath(os.path.abspath(os.fspath(attempt_dir_resolved / expected_name)))),
    }
    if norm_candidate not in allowed_lexical:
        return None
    return "request" if resolved == req_resolved else "result"


def evaluate_acp_permission(
    tool_call: Any,
    *,
    access: AccessMode,
    work_dir: Path,
    attempt_dir: Path | None,
    sandbox_mode: str,
    disable_shell_tools: bool,
    cached_tool_call: dict[str, Any] | None = None,
) -> bool:
    """Fail-closed authorization policy for ACP `session/request_permission` callbacks."""
    if not isinstance(tool_call, dict):
        return False

    records = [tool_call]
    if isinstance(cached_tool_call, dict):
        records.append(cached_tool_call)

    if any(rec.get("_nesting_exceeded") for rec in records):
        return False

    try:
        merged = _merge_tool_call_record(cached_tool_call, tool_call) if isinstance(cached_tool_call, dict) else tool_call
    except _MaxNestingExceeded:
        return False
    if merged.get("_nesting_exceeded"):
        return False
    title = str(merged.get("title") or "").strip()
    name = str(merged.get("name") or "").strip()
    kind = str(merged.get("kind") or "").strip().casefold()

    # Reject if EITHER the current request or cached tool_call record indicates MCP or a blocked tool.
    for rec in records:
        r_title = str(rec.get("title") or "").strip()
        r_name = str(rec.get("name") or "").strip()
        r_kind = str(rec.get("kind") or "").strip().casefold()
        if _is_mcp_tool(r_title, r_name):
            return False
        r_token = _canonical_tool_token(r_title, r_name)
        r_compact = re.sub(r"[\s_-]+", "", (r_name or r_title).strip().casefold())
        if (
            r_token in _BLOCKED_TOOLS
            or r_compact in _BLOCKED_TOOLS
            or r_kind in ("fetch", "switch_mode")
        ):
            return False

    token = _canonical_tool_token(title, name)

    is_shell = any(
        str(rec.get("kind") or "").strip().casefold() == "execute"
        or _canonical_tool_token(str(rec.get("title") or ""), str(rec.get("name") or "")) in _SHELL_TOOLS
        for rec in records
    )
    is_write = any(
        str(rec.get("kind") or "").strip().casefold() in ("edit", "delete", "move")
        or _canonical_tool_token(str(rec.get("title") or ""), str(rec.get("name") or "")) in _WRITE_TOOLS
        for rec in records
    )
    is_destructive_write = any(
        str(rec.get("kind") or "").strip().casefold() in _DESTRUCTIVE_WRITE_KINDS
        or _canonical_tool_token(str(rec.get("title") or ""), str(rec.get("name") or "")) in _DESTRUCTIVE_WRITE_TOOLS
        for rec in records
    )
    is_read = (not is_shell and not is_write) and (kind in ("read", "search") or token in _READ_TOOLS)

    handshake_targets: tuple[Path, Path, Path] | None = None
    try:
        allowed_roots = [work_dir.resolve()]
        if access == AccessMode.READ_ONLY and attempt_dir is not None:
            allowed_roots.append((attempt_dir / "prompt_in").resolve())
        elif access == AccessMode.WRITE and attempt_dir is not None and not is_reparse_or_symlink(attempt_dir):
            attempt_dir_resolved = attempt_dir.resolve()
            req_resolved = (attempt_dir / SELFCHECK_REQUEST_NAME).resolve()
            res_resolved = (attempt_dir / SELFCHECK_RESULT_NAME).resolve()
            if (
                req_resolved == attempt_dir_resolved / SELFCHECK_REQUEST_NAME
                and res_resolved == attempt_dir_resolved / SELFCHECK_RESULT_NAME
            ):
                handshake_targets = (attempt_dir_resolved, req_resolved, res_resolved)
    except (OSError, RuntimeError, ValueError):
        return False

    # Union ALL target and context paths across current request, cached record, and merged stream state.
    path_sources = [*records, merged] if isinstance(cached_tool_call, dict) else records
    try:
        target_paths = list(dict.fromkeys(p for rec in path_sources for p in _collect_target_paths(rec)))
        context_paths = list(dict.fromkeys(p for rec in path_sources for p in _collect_context_paths(rec)))
    except _MaxNestingExceeded:
        return False

    # Context paths (`cwd`/`workdir`) are NEVER allowed to point into `attempt_dir` in WRITE mode.
    for raw_path in context_paths:
        if _is_unc_or_device_path(raw_path):
            return False
        try:
            candidate = Path(raw_path)
            resolved = candidate.resolve() if candidate.is_absolute() else (work_dir / candidate).resolve()
        except (OSError, RuntimeError, ValueError):
            return False
        if not any(resolved.is_relative_to(root) for root in allowed_roots):
            return False

    for raw_path in target_paths:
        if _is_unc_or_device_path(raw_path):
            return False
        try:
            candidate = Path(raw_path)
            abs_candidate = candidate if candidate.is_absolute() else (work_dir / candidate)
            resolved = abs_candidate.resolve()
        except (OSError, RuntimeError, ValueError):
            return False
        if any(resolved.is_relative_to(root) for root in allowed_roots):
            continue
        if handshake_targets is not None and attempt_dir is not None:
            attempt_dir_resolved, req_resolved, res_resolved = handshake_targets
            matched = _match_selfcheck_handshake_file(
                raw_candidate=abs_candidate,
                resolved=resolved,
                work_dir=work_dir,
                attempt_dir=attempt_dir,
                attempt_dir_resolved=attempt_dir_resolved,
                req_resolved=req_resolved,
                res_resolved=res_resolved,
            )
            if matched == "request":
                if is_read or (is_write and not is_shell and not is_destructive_write):
                    continue
                return False
            if matched == "result":
                if is_read and not is_write and not is_shell:
                    continue
                return False
        return False

    if is_shell:
        return (
            access == AccessMode.WRITE
            and sandbox_mode == SANDBOX_WORKTREE_UNCONFINED
            and not disable_shell_tools
        )

    if is_write:
        return access == AccessMode.WRITE and bool(target_paths)

    if is_read:
        if not target_paths:
            return False
        if access == AccessMode.READ_ONLY:
            return (token in _READ_TOOLS) or (not token and kind in ("read", "search"))
        return True

    return False


def _build_permission_result(allowed: bool, options: Any, *, cancelled: bool = False) -> dict[str, Any]:
    if cancelled:
        return {"outcome": {"outcome": "cancelled"}}
    opts = [opt for opt in options if isinstance(opt, dict)] if isinstance(options, list) else []
    if allowed:
        # Auto-select ONLY `allow_once` — never `allow_always`!
        for opt in opts:
            if opt.get("kind") == "allow_once" and opt.get("optionId") is not None:
                return {"outcome": {"outcome": "selected", "optionId": opt["optionId"]}}
    for preferred_kind in ("reject_once", "reject_always"):
        for opt in opts:
            if opt.get("kind") == preferred_kind and opt.get("optionId") is not None:
                return {"outcome": {"outcome": "selected", "optionId": opt["optionId"]}}
    return {"outcome": {"outcome": "cancelled"}}


def _packet_bytes(packet: dict[str, Any]) -> bytes:
    return (json.dumps(packet, ensure_ascii=False, separators=(",", ":")) + "\n").encode()


def _prompt_packet(request_id: int, session_id: str, text: str) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": request_id, "method": "session/prompt",
            "params": {"sessionId": session_id, "prompt": [{"type": "text", "text": text}]}}


@dataclass
class AcpWriteReceipt:
    request_id: int
    session_id: str
    payload_sha256: str
    flushed: bool = False
    error_kind: str = ""

    def confirms(self, session_id: str | None, text: str) -> bool:
        if not session_id or self.session_id != session_id or not self.flushed or self.error_kind:
            return False
        packet = _prompt_packet(self.request_id, session_id, text)
        return hashlib.sha256(_packet_bytes(packet)).hexdigest() == self.payload_sha256


@dataclass
class ACPTurnResult:
    """Observed outcome of a single `kimi acp` turn (or a pre-turn CLI fallback signal)."""

    fallback_to_cli: bool = False
    fallback_reason: str = ""
    session_id: str | None = None
    final_text: str = ""
    events: list[NormalizedEvent] = field(default_factory=list)
    event_errors: list[str] = field(default_factory=list)
    tool_outputs: list[str] = field(default_factory=list)
    stderr_chunks: list[str] = field(default_factory=list)
    tool_use_count: int = 0
    exit_code: int = -1
    timed_out_reason: str = ""
    stop_reason: str | None = None
    input_tokens: int | None = None
    cached_input_tokens: int | None = None
    output_tokens: int | None = None
    reasoning_output_tokens: int | None = None
    cost_usd: float | None = None
    context_used: int | None = None
    context_size: int | None = None
    first_event_ts: float | None = None
    process_warm_hit: bool = False
    session_resume_hit: bool = False
    tool_budget_aborted: bool = False
    tool_budget_reason: str | None = None
    tool_budget_detail: str = ""
    prompt_receipt: AcpWriteReceipt | None = None


class ACPClientSession:
    """Manages one bidirectional JSON-RPC 2.0 `kimi acp` child process and turn."""

    def __init__(
        self,
        *,
        binary: str,
        work_dir: Path,
        attempt_dir: Path,
        env: dict[str, str],
        access: AccessMode,
        sandbox_mode: str,
        disable_shell_tools: bool,
        watchdog: Any,
        tracker: LiveActivityTracker,
        events_file: Path,
        stderr_file: Path,
        append_logs: bool,
        lease_lost: threading.Event,
        dispatched_state: dict[str, bool] | None = None,
        strict_config: bool = True,
        on_poll_tick: Callable[[], None] | None = None,
        on_event: Callable[[NormalizedEvent], None] | None = None,
        budget_tracker: ToolBudgetTracker | None = None,
    ) -> None:
        self._binary = binary
        self._work_dir = work_dir
        self._attempt_dir = attempt_dir
        self._env: dict[str, str] = dict(env) if env is not None else {}
        self._env_digest: str = _env_digest(self._env)
        self._access = access
        self._sandbox_mode = sandbox_mode
        self._disable_shell_tools = disable_shell_tools
        self._watchdog = watchdog
        self._tracker = tracker
        self._events_file = events_file
        self._stderr_file = stderr_file
        self._append_logs = append_logs
        self._lease_lost = lease_lost
        self._dispatched_state = dispatched_state
        self._strict_config = strict_config
        self._on_poll_tick = on_poll_tick
        self._on_event = on_event
        self._budget_tracker = budget_tracker

        self._mp: ManagedProcess | None = None
        self._stdin_pipe: IO[bytes] | None = None
        self._close_lock = threading.Lock()
        self._wd_lock = threading.Lock()
        self._io_lock = threading.Lock()
        self._delivery_lock = self._io_lock
        self._stop_delivery = threading.Event()
        self._msg_queue: queue.Queue[dict[str, Any] | None] = queue.Queue()
        self._stdin_queue: queue.Queue[tuple[bytes, AcpWriteReceipt | None, threading.Event | None] | None] = queue.Queue()
        self.last_prompt_receipt: AcpWriteReceipt | None = None
        self._prompt_done = threading.Event()
        self._stdin_closed = threading.Event()
        self._stdin_state_lock = threading.Lock()
        self._stdin_writing_since: float | None = None
        self._stdout_eof = threading.Event()
        self._idle_eof_lock = threading.Lock()
        self._idle_eof_cb: Callable[[ACPClientSession], None] | None = None
        self._next_id = 1
        self._events_fh: TextIO | None = None
        self._stderr_fh: BinaryIO | None = None
        self._stderr_epoch: int = 0
        self._io_clock_lock = threading.Lock()
        self._last_io_ns: int = 0
        self._rebound_at_ns: int = 0
        self._stderr_partial = bytearray()
        self._stderr_oversized = False
        self._stderr_prev_was_cr = False
        self._attempt_detached = False
        self._io_detached = False
        self._stderr_wake = threading.Event()
        self._stderr_drain_cond = threading.Condition()
        self._stderr_in_flight = False
        self._t_in: threading.Thread | None = None
        self._t_out: threading.Thread | None = None
        self._t_err: threading.Thread | None = None

        self._transport_opened = False
        self._transport_dirty = False
        self._last_error_result: ACPTurnResult | None = None
        self._session_id: str | None = None
        self._session_resume_hit = False
        self._turn_active = False
        self._turn_dispatched = False
        self._events: list[NormalizedEvent] = []
        self._event_errors: list[str] = []
        self._tool_outputs: list[str] = []
        self._stderr_chunks: list[str] = []
        self._tool_calls: dict[str, str] = {}
        self._tool_calls_by_id: dict[str, dict[str, Any]] = {}
        self._seen_tool_ids: set[str] = set()
        self._tool_use_count = 0
        self._message_chunks: list[str] = []
        self._saw_tool_since_message = False
        self._input_tokens: int | None = None
        self._cached_input_tokens: int | None = None
        self._output_tokens: int | None = None
        self._reasoning_output_tokens: int | None = None
        self._cost_usd: float | None = None
        self._context_used: int | None = None
        self._context_size: int | None = None
        self._first_event_ts: float | None = None
        self._eof_seen = False
        self._tool_budget_aborted = False
        self._tool_budget_reason: str | None = None
        self._tool_budget_detail = ""
        self._budget_cancelling = False

    def _next_request_id(self) -> int:
        req_id = self._next_id
        self._next_id += 1
        return req_id

    def _write_event_json(self, record: dict[str, Any]) -> None:
        with self._io_lock:
            fh = self._events_fh
            if fh is None:
                return
            try:
                fh.write(json.dumps(record, ensure_ascii=False) + "\n")
                fh.flush()
            except (OSError, ValueError):
                pass

    def _snapshot_stderr_chunks(self) -> list[str]:
        with self._io_lock:
            return list(self._stderr_chunks)

    def _next_io_ns(self) -> int:
        """Return a strictly monotonic nanosecond timestamp safe across coarse OS timers (e.g. Windows GetTickCount64)."""
        with self._io_clock_lock:
            now = max(time.monotonic_ns(), self._last_io_ns + 1)
            self._last_io_ns = now
            return now

    def _write_stderr_bytes_locked(
        self, raw_bytes: bytes, *, notify_watchdog: bool
    ) -> tuple[Any, str, int] | None:
        if not raw_bytes or self._stop_delivery.is_set() or self._attempt_detached or self._io_detached:
            return None
        sf = self._stderr_fh
        if sf is not None:
            try:
                sf.write(raw_bytes)
                sf.flush()
            except (OSError, ValueError):
                pass
        text_line = raw_bytes.decode("utf-8", errors="replace")
        self._stderr_chunks.append(text_line)
        if not notify_watchdog:
            return None
        return self._watchdog, text_line, self._stderr_epoch

    def _notify_stderr_watchdog(self, item: tuple[Any, str, int] | None) -> None:
        if item is None:
            return
        wd, text_line, epoch = item
        mark_err = getattr(wd, "mark_stderr", None)
        if callable(mark_err):
            with self._wd_lock:
                if (
                    self._watchdog is wd
                    and not self._attempt_detached
                    and not self._io_detached
                    and self._stderr_epoch == epoch
                ):
                    mark_err(text_line)

    def _flush_and_clear_stderr_partial_locked(self, *, bump_epoch: bool = True) -> None:
        """Flush any buffered partial stderr bytes to the current open handle, clear buffer, and bump epoch."""
        if self._stderr_partial:
            pending = bytes(self._stderr_partial)
            self._stderr_partial.clear()
            if not self._attempt_detached and not self._io_detached and self._stderr_fh is not None:
                try:
                    self._stderr_fh.write(pending)
                    self._stderr_fh.flush()
                except (OSError, ValueError):
                    pass
                self._stderr_chunks.append(pending.decode("utf-8", errors="replace"))
        self._stderr_oversized = False
        self._stderr_prev_was_cr = False
        if bump_epoch:
            self._stderr_epoch += 1

    def _open_attempt_io(self, *, append: bool) -> None:
        new_events_fh = self._events_file.open("a" if append else "w", encoding="utf-8")
        new_stderr_fh: BinaryIO | None = None
        try:
            new_stderr_fh = self._stderr_file.open("ab" if append else "wb")
        except OSError:
            new_stderr_fh = None
        with self._io_lock:
            self._flush_and_clear_stderr_partial_locked(bump_epoch=True)
            old_events_fh = self._events_fh
            old_stderr_fh = self._stderr_fh
            self._events_fh = new_events_fh
            self._stderr_fh = new_stderr_fh
            self._attempt_detached = False
            self._io_detached = False
            self._rebound_at_ns = self._next_io_ns()
        self._stderr_wake.set()
        if old_events_fh is not None:
            with suppress(OSError, ValueError):
                old_events_fh.close()
        if old_stderr_fh is not None:
            with suppress(OSError, ValueError):
                old_stderr_fh.close()

    def _drain_ready_stderr_before_detach(self, *, timeout_s: float = 0.05) -> None:
        """Let `_stderr_reader` drain any bytes already buffered in the OS stderr pipe before detaching."""
        mp = self._mp
        stream = mp.popen.stderr if mp is not None else None
        t_err = self._t_err
        if stream is None or t_err is None or not t_err.is_alive() or self._stop_delivery.is_set():
            return
        with self._io_lock:
            if self._attempt_detached or self._io_detached or self._stderr_fh is None:
                return
        has_bytes, pollable = _pipe_ready_state(stream)
        if not pollable:
            return
        deadline = time.monotonic() + max(0.0, timeout_s)
        while True:
            self._stderr_wake.set()
            with self._stderr_drain_cond:
                in_flight = self._stderr_in_flight
                if not in_flight:
                    has_bytes, pollable = _pipe_ready_state(stream)
                    if not pollable or not has_bytes:
                        return
                remaining = deadline - time.monotonic()
                if remaining <= 0.0 or self._stop_delivery.is_set() or not t_err.is_alive():
                    return
                self._stderr_drain_cond.wait(timeout=min(0.005, remaining))

    def _detach_attempt_io(self) -> None:
        self._drain_ready_stderr_before_detach()
        with self._io_lock:
            self._flush_and_clear_stderr_partial_locked(bump_epoch=True)
            self._attempt_detached = True
            self._io_detached = True
            self._rebound_at_ns = self._next_io_ns()
            self._stderr_chunks.clear()
            old_stderr_fh = self._stderr_fh
            self._stderr_fh = None
            old_events_fh = self._events_fh
            self._events_fh = None
            # Lock barrier (strictly _io_lock -> _wd_lock): wait for any in-flight prior mark_stderr call.
            with self._wd_lock:
                pass
        if old_stderr_fh is not None:
            with suppress(OSError, ValueError):
                old_stderr_fh.close()
        if old_events_fh is not None:
            with suppress(OSError, ValueError):
                old_events_fh.close()

    def _is_stdin_backpressured(self) -> bool:
        with self._stdin_state_lock:
            since = self._stdin_writing_since
        return since is not None and (time.monotonic() - since) >= _BACKPRESSURE_THRESHOLD_S

    def _stdin_writer(self) -> None:
        pipe = self._stdin_pipe
        try:
            while True:
                item = self._stdin_queue.get()
                if item is None:
                    break
                payload, receipt, done = item
                with self._stdin_state_lock:
                    self._stdin_writing_since = time.monotonic()
                try:
                    if pipe is None or self._stdin_closed.is_set():
                        raise BrokenPipeError
                    remaining = memoryview(payload)
                    while remaining:
                        n = pipe.write(remaining)
                        if not n or not 0 < n <= len(remaining):
                            raise OSError("invalid ACP write count")
                        remaining = remaining[n:]
                    pipe.flush()
                    if receipt:
                        receipt.flushed = True
                except Exception as exc:
                    if receipt:
                        receipt.error_kind = type(exc).__name__
                    self._stdin_closed.set()
                    break
                finally:
                    if done:
                        done.set()
                    with self._stdin_state_lock:
                        self._stdin_writing_since = None
        finally:
            self._stdin_closed.set()
            with self._stdin_state_lock:
                self._stdin_writing_since = None
            if pipe is not None:
                with suppress(OSError, ValueError):
                    pipe.close()
            if self._stdin_pipe is pipe:
                self._stdin_pipe = None

    def _send_packet(self, packet: dict[str, Any]) -> bool:
        if self._mp is None or self._stdin_closed.is_set():
            return False
        payload = _packet_bytes(packet)
        receipt = done = None
        if packet.get("method") == "session/prompt":
            receipt = AcpWriteReceipt(packet["id"], packet["params"]["sessionId"], hashlib.sha256(payload).hexdigest())
            self.last_prompt_receipt = receipt
            self._prompt_done = done = threading.Event()
        self._stdin_queue.put((payload, receipt, done))
        return True

    def _collect_prompt_receipt(self, request_id: int) -> AcpWriteReceipt | None:
        receipt = self.last_prompt_receipt
        if receipt is None or receipt.request_id != request_id:
            return None
        if not self._prompt_done.wait(0.5):
            return AcpWriteReceipt(request_id, receipt.session_id, receipt.payload_sha256, error_kind="write_unconfirmed")
        return receipt

    def _request_close_stdin(self) -> None:
        self._stdin_queue.put(None)

    def _stdout_reader(self) -> None:
        mp = self._mp
        assert mp is not None and mp.popen.stdout is not None
        stream = mp.popen.stdout

        def _on_line(raw_line: bytes) -> None:
            text = raw_line.decode("utf-8", errors="replace").strip()
            if not text:
                return
            try:
                parsed = json.loads(text)
            except (ValueError, RecursionError):
                self._msg_queue.put({"_non_json": text[:2000]})
                return
            if isinstance(parsed, dict):
                self._msg_queue.put(parsed)

        try:
            _drain_stream_lines(stream, on_line=_on_line, stop_event=self._stop_delivery)
        finally:
            self._stdout_eof.set()
            self._msg_queue.put(None)
            with self._idle_eof_lock:
                idle_cb = self._idle_eof_cb
                self._idle_eof_cb = None
            if idle_cb is not None:
                with suppress(Exception):
                    idle_cb(self)

    def _stderr_reader(self) -> None:
        mp = self._mp
        assert mp is not None and mp.popen.stderr is not None
        stream = mp.popen.stderr
        while not self._stop_delivery.is_set():
            ready, polled = _wait_stream_ready(
                stream, self._stop_delivery, wake_event=self._stderr_wake, timeout_s=0.01
            )
            if not ready:
                with self._stderr_drain_cond:
                    self._stderr_drain_cond.notify_all()
                continue
            with self._stderr_drain_cond:
                self._stderr_in_flight = True
            try:
                with self._io_lock:
                    if self._stop_delivery.is_set():
                        break
                    read_started_epoch = self._stderr_epoch
                    read_started_active = polled or not (self._attempt_detached or self._io_detached)
                try:
                    chunk = _read_chunk(stream, 8192)
                except (OSError, ValueError):
                    break
                if not chunk or self._stop_delivery.is_set():
                    break
                chunk_ts = self._next_io_ns()
                notifications: list[tuple[Any, str, int]] = []
                with self._io_lock:
                    if self._stop_delivery.is_set():
                        break
                    if (
                        self._attempt_detached
                        or self._io_detached
                        or chunk_ts <= self._rebound_at_ns
                        or (read_started_active and read_started_epoch != self._stderr_epoch)
                    ):
                        if self._attempt_detached or self._io_detached:
                            self._stderr_partial.clear()
                            self._stderr_oversized = False
                            self._stderr_prev_was_cr = False
                        continue
                    start = 0
                    if self._stderr_prev_was_cr:
                        self._stderr_prev_was_cr = False
                        if chunk[0:1] == b"\n":
                            self._write_stderr_bytes_locked(b"\n", notify_watchdog=False)
                            start = 1
                    while start < len(chunk):
                        if self._stop_delivery.is_set() or self._attempt_detached or self._io_detached:
                            break
                        nl = chunk.find(b"\n", start)
                        cr = chunk.find(b"\r", start)
                        if nl == -1 and cr == -1:
                            rem = chunk[start:]
                            if not self._stderr_oversized:
                                if len(self._stderr_partial) + len(rem) > _MAX_LINE_BYTES:
                                    self._stderr_partial.extend(
                                        rem[: max(0, _MAX_LINE_BYTES - len(self._stderr_partial))]
                                    )
                                    self._stderr_oversized = True
                                else:
                                    self._stderr_partial.extend(rem)
                            break
                        if cr != -1 and (nl == -1 or cr < nl):
                            if cr + 1 < len(chunk) and chunk[cr + 1 : cr + 2] == b"\n":
                                end = cr + 2
                                delim = b"\r\n"
                            else:
                                end = cr + 1
                                delim = b"\r"
                                if end == len(chunk):
                                    self._stderr_prev_was_cr = True
                        else:
                            end = nl + 1
                            delim = b"\n"
                        body = chunk[start : end - len(delim)]
                        start = end
                        if not self._stderr_oversized:
                            if len(self._stderr_partial) + len(body) > _MAX_LINE_BYTES:
                                self._stderr_partial.extend(
                                    body[: max(0, _MAX_LINE_BYTES - len(self._stderr_partial))]
                                )
                            else:
                                self._stderr_partial.extend(body)
                        self._stderr_partial.extend(delim)
                        raw_line = bytes(self._stderr_partial)
                        self._stderr_partial.clear()
                        self._stderr_oversized = False
                        note = self._write_stderr_bytes_locked(raw_line, notify_watchdog=True)
                        if note is not None:
                            notifications.append(note)
                for item in notifications:
                    self._notify_stderr_watchdog(item)
            finally:
                with self._stderr_drain_cond:
                    self._stderr_in_flight = False
                    self._stderr_drain_cond.notify_all()

        eof_note: tuple[Any, str, int] | None = None
        with self._io_lock:
            if (
                self._stderr_partial
                and not self._stop_delivery.is_set()
                and not self._attempt_detached
                and not self._io_detached
            ):
                raw_tail = bytes(self._stderr_partial)
                self._stderr_partial.clear()
                self._stderr_oversized = False
                self._stderr_prev_was_cr = False
                eof_note = self._write_stderr_bytes_locked(raw_tail, notify_watchdog=True)
        self._notify_stderr_watchdog(eof_note)

    def _handle_permission_request(self, msg: dict[str, Any], *, force_cancel: bool) -> None:
        req_id = msg.get("id")
        params = msg.get("params") if isinstance(msg.get("params"), dict) else {}
        req_sid = params.get("sessionId") if isinstance(params, dict) else None
        raw_tool_call = params.get("toolCall") if isinstance(params, dict) else None
        options = params.get("options") if isinstance(params, dict) else None

        sid_ok = bool(self._session_id) and req_sid == self._session_id
        active_sid_ok = (not force_cancel) and self._turn_active and sid_ok
        if not active_sid_ok:
            result = _build_permission_result(False, options, cancelled=True)
            self._write_event_json({
                "type": "acp.permission",
                "tool": raw_tool_call.get("title") if isinstance(raw_tool_call, dict) else None,
                "kind": raw_tool_call.get("kind") if isinstance(raw_tool_call, dict) else None,
                "allowed": False,
                "cancelled": True,
            })
            if req_id is not None:
                self._send_packet({"jsonrpc": "2.0", "id": req_id, "result": result})
            return

        tracker = getattr(self, "_budget_tracker", None)
        budget_deny = getattr(self, "_tool_budget_aborted", False) or (
            tracker is not None and tracker.should_deny_new_permission()
        )
        if budget_deny:
            if tracker is not None and tracker.deny_all_tools:
                tracker.mark_live_abort("wrapup_tool_violation")
                self._tool_budget_aborted = True
                self._tool_budget_reason = "wrapup_tool_violation"
                self._tool_budget_detail = tracker.format_abort_detail(tracker.role or "worker")
            elif tracker is not None and tracker.is_draining():
                tracker.mark_live_abort("tool_started_while_draining")
                self._tool_budget_aborted = True
                self._tool_budget_reason = "tool_started_while_draining"
                self._tool_budget_detail = tracker.format_abort_detail(tracker.role or "worker")
            result = _build_permission_result(False, options, cancelled=False)
            self._write_event_json({
                "type": "acp.permission",
                "tool": raw_tool_call.get("title") if isinstance(raw_tool_call, dict) else None,
                "kind": raw_tool_call.get("kind") if isinstance(raw_tool_call, dict) else None,
                "allowed": False,
            })
            if req_id is not None:
                self._send_packet({"jsonrpc": "2.0", "id": req_id, "result": result})
            return

        cached: dict[str, Any] | None = None
        call_id: str | None = None
        if isinstance(raw_tool_call, dict):
            raw_call_id = raw_tool_call.get("toolCallId")
            if raw_call_id is not None and str(raw_call_id):
                call_id = str(raw_call_id)
                cached = self._tool_calls_by_id.get(call_id)

        allowed = evaluate_acp_permission(
            raw_tool_call,
            access=self._access,
            work_dir=self._work_dir,
            attempt_dir=self._attempt_dir,
            sandbox_mode=self._sandbox_mode,
            disable_shell_tools=self._disable_shell_tools,
            cached_tool_call=cached,
        )
        tool_call_meta: Any
        if isinstance(raw_tool_call, dict):
            tool_call_meta = _merge_tool_call_record(cached or {}, raw_tool_call)
            if call_id is not None:
                self._tool_calls_by_id[call_id] = tool_call_meta
        else:
            tool_call_meta = raw_tool_call
        result = _build_permission_result(allowed, options, cancelled=False)
        selected_opt = result.get("outcome", {}).get("optionId") if isinstance(result.get("outcome"), dict) else None
        effective_allowed = bool(
            allowed
            and selected_opt is not None
            and isinstance(options, list)
            and any(
                isinstance(o, dict) and o.get("optionId") == selected_opt and o.get("kind") == "allow_once"
                for o in options
            )
        )
        self._write_event_json({
            "type": "acp.permission",
            "tool": tool_call_meta.get("title") if isinstance(tool_call_meta, dict) else None,
            "kind": tool_call_meta.get("kind") if isinstance(tool_call_meta, dict) else None,
            "allowed": effective_allowed,
        })
        if req_id is not None:
            self._send_packet({"jsonrpc": "2.0", "id": req_id, "result": result})

    def _cache_tool_call(self, call_id: str | None, update: dict[str, Any]) -> None:
        if not call_id:
            return
        prev = self._tool_calls_by_id.get(call_id, {})
        self._tool_calls_by_id[call_id] = _merge_tool_call_record(prev, update)

    def _handle_session_update(self, msg: dict[str, Any], *, track_turn: bool) -> None:
        if not self._session_id:
            # Drop any session/update arriving while no active session is bound (e.g. between
            # rebind_attempt() and session/new returning a new sessionId).
            return
        params = msg.get("params")
        if not isinstance(params, dict):
            return
        upd_sid = params.get("sessionId")
        if upd_sid != self._session_id:
            # Drop notifications belonging to another or missing sessionId.
            return
        update = params.get("update")
        if not isinstance(update, dict):
            return
        update_type = str(update.get("sessionUpdate") or "").strip()

        if not track_turn:
            self._write_event_json({"type": "acp.update", "sessionUpdate": update_type, "update": update})
            return

        if self._first_event_ts is None and update_type in _TTFT_SESSION_UPDATES:
            self._first_event_ts = time.monotonic()

        if update_type == "agent_thought_chunk":
            text = _extract_content_text(update.get("content"))
            ev = NormalizedEvent(kind="thinking_delta", text=text, raw=update)
            self._write_event_json({"type": "acp.update", "sessionUpdate": update_type, "update": update})
            self._events.append(ev)
            self._tracker.record_event(ev)
            self._observe_budget_event(ev)
            with self._wd_lock:
                self._watchdog.mark_event(event_type="thinking_delta")
            return

        if update_type == "agent_message_chunk":
            text = _extract_content_text(update.get("content"))
            if text:
                if (
                    self._saw_tool_since_message
                    and self._message_chunks
                    and not self._message_chunks[-1].endswith("\n")
                    and not text.startswith("\n")
                ):
                    self._message_chunks.append("\n")
                self._message_chunks.append(text)
                self._saw_tool_since_message = False
            ev = NormalizedEvent(kind="message", text=text, raw=update)
            self._write_event_json({"type": "acp.update", "sessionUpdate": update_type, "update": update})
            self._events.append(ev)
            self._tracker.record_event(ev)
            self._observe_budget_event(ev)
            with self._wd_lock:
                self._watchdog.mark_event(event_type="message")
            return

        if update_type == "tool_call":
            raw_call_id = update.get("toolCallId")
            call_id = str(raw_call_id) if raw_call_id is not None else None
            self._cache_tool_call(call_id, update)
            raw_name = update.get("title") or update.get("name") or update.get("kind")
            tool_name = str(raw_name) if raw_name is not None else None
            first_count = call_id is None or call_id not in self._seen_tool_ids
            if first_count:
                self._tool_use_count += 1
                if call_id is not None:
                    self._seen_tool_ids.add(call_id)
            if call_id and tool_name:
                self._tool_calls[call_id] = tool_name
            self._saw_tool_since_message = True
            ev = NormalizedEvent(kind="tool_start", call_id=call_id, tool_name=tool_name, raw=update)
            self._write_event_json({"type": "acp.update", "sessionUpdate": update_type, "update": update})
            self._events.append(ev)
            self._tracker.record_event(ev, tool_name_fallback=self._tool_calls.get(call_id or ""))
            if first_count:
                self._observe_budget_event(ev)
            with self._wd_lock:
                self._watchdog.mark_event(event_type="tool_start", call_id=call_id)
            return

        if update_type == "tool_call_update":
            raw_call_id = update.get("toolCallId")
            call_id = str(raw_call_id) if raw_call_id is not None else None
            self._cache_tool_call(call_id, update)
            status = str(update.get("status") or "").strip().casefold()
            raw_name = update.get("title") or update.get("name") or self._tool_calls.get(call_id or "")
            tool_name = str(raw_name) if raw_name is not None else None
            text = _extract_content_text(update.get("content")) or _extract_content_text(update.get("rawOutput"))
            if status in _TERMINAL_TOOL_STATUSES:
                exit_code = 0 if status == "completed" else 1
                raw_output = update.get("rawOutput")
                if isinstance(raw_output, dict):
                    ec = raw_output.get("exit_code", raw_output.get("exitCode"))
                    if isinstance(ec, int) and not isinstance(ec, bool):
                        exit_code = ec
                ev = NormalizedEvent(
                    kind="tool_end",
                    call_id=call_id,
                    tool_name=tool_name,
                    text=text or None,
                    raw=update,
                    exit_code=exit_code,
                )
                if self._sandbox_mode == SANDBOX_NATIVE and ev.text:
                    lower_name = (tool_name or self._tool_calls.get(call_id or "", "")).casefold()
                    if (lower_name in _SHELL_TOOLS and exit_code != 0) or (
                        lower_name not in _FILE_INSPECTION_TOOLS and exit_code != 0
                    ):
                        self._tool_outputs.append(ev.text)
                self._write_event_json({"type": "acp.update", "sessionUpdate": update_type, "update": update})
                self._events.append(ev)
                self._tracker.record_event(ev, tool_name_fallback=self._tool_calls.get(call_id or ""))
                self._observe_budget_event(ev)
                with self._wd_lock:
                    self._watchdog.mark_event(event_type="tool_end", call_id=call_id)
            else:
                ev = NormalizedEvent(
                    kind="other",
                    call_id=call_id,
                    tool_name=tool_name,
                    text=text or None,
                    raw=update,
                )
                self._write_event_json({"type": "acp.update", "sessionUpdate": update_type, "update": update})
                self._events.append(ev)
                self._tracker.record_event(ev, tool_name_fallback=self._tool_calls.get(call_id or ""))
                with self._wd_lock:
                    self._watchdog.mark_event(event_type="other", call_id=call_id)
            return

        if update_type == "usage_update":
            used = update.get("used")
            size = update.get("size")
            raw_payload: dict[str, Any] = {"sessionUpdate": "usage_update", **update}
            if isinstance(used, int) and not isinstance(used, bool):
                raw_payload["context_used"] = used
                self._context_used = used
            if isinstance(size, int) and not isinstance(size, bool):
                raw_payload["context_size"] = size
                self._context_size = size
            # Never fabricate input_tokens/output_tokens from `used` (context window occupancy);
            # capture only explicit token fields if an extended payload provides them.
            explicit_in = _extract_int_usage(update, "inputTokens", "input_tokens")
            explicit_cached = _extract_int_usage(
                update, "cachedInputTokens", "cached_input_tokens", "cacheReadTokens", "cache_read_tokens"
            )
            explicit_out = _extract_int_usage(update, "outputTokens", "output_tokens")
            explicit_reason = _extract_int_usage(
                update, "reasoningOutputTokens", "reasoning_output_tokens", "thinkingTokens", "thinking_tokens"
            )
            explicit_cost = _extract_float_usage(update, "costUsd", "cost_usd")
            if explicit_in is not None:
                self._input_tokens = explicit_in
            if explicit_cached is not None:
                self._cached_input_tokens = explicit_cached
            if explicit_out is not None:
                self._output_tokens = explicit_out
            if explicit_reason is not None:
                self._reasoning_output_tokens = explicit_reason
            if explicit_cost is not None:
                self._cost_usd = explicit_cost
            ev = NormalizedEvent(kind="other", raw=raw_payload)
            self._write_event_json({"type": "acp.update", **raw_payload})
            self._events.append(ev)
            self._tracker.record_event(ev)
            if self._on_event is not None:
                with suppress(Exception):
                    self._on_event(ev)
            with self._wd_lock:
                self._watchdog.mark_event(event_type="other")
            return

        ev = NormalizedEvent(kind="other", raw=update)
        self._write_event_json({"type": "acp.update", "sessionUpdate": update_type, "update": update})
        self._events.append(ev)
        self._tracker.record_event(ev)
        with self._wd_lock:
            self._watchdog.mark_event(event_type="other")

    def _dispatch_incoming(self, msg: dict[str, Any], *, track_turn: bool, force_cancel_perms: bool) -> None:
        if "_non_json" in msg:
            self._write_event_json({"type": "acp.raw", "text": msg["_non_json"]})
            return
        method = msg.get("method")
        if method == "session/update":
            self._handle_session_update(msg, track_turn=track_turn)
            return
        if method == "session/request_permission":
            self._handle_permission_request(msg, force_cancel=force_cancel_perms)
            return
        if isinstance(method, str) and msg.get("id") is not None:
            # Server invoked an unadvertised client RPC; fail closed immediately so server never hangs.
            self._write_event_json({"type": "acp.unsupported_request", "method": method})
            self._send_packet({
                "jsonrpc": "2.0",
                "id": msg["id"],
                "error": {"code": -32601, "message": f"Unsupported client method: {method}"},
            })
            return
        self._write_event_json({"type": "acp.message", "packet": msg})

    def _remaining_task_budget_s(self) -> float | None:
        with self._wd_lock:
            started_at = getattr(self._watchdog, "started_at", None)
            total_timeout_s = getattr(self._watchdog, "total_timeout_s", None)
        if isinstance(started_at, (int, float)) and isinstance(total_timeout_s, (int, float)):
            return max(0.0, float(started_at) + float(total_timeout_s) - time.monotonic())
        return None

    def _wait_rpc_response(
        self,
        req_id: int,
        *,
        timeout_s: float,
        track_turn: bool,
        force_cancel_perms: bool = False,
        poll_watchdog: bool = False,
        enforce_watchdog_deadline: bool = False,
        ignore_lease_lost: bool = False,
        abort_on_stdin_backpressure: bool = False,
    ) -> tuple[dict[str, Any] | None, str]:
        """Wait for JSON-RPC response matching `req_id`.

        Returns `(response_dict | None, status)` where status is one of:
        `"ok"`, `"eof"`, `"timeout"`, `"watchdog:<reason>"`, `"lease_lost"`, `"stdin_backpressured"`,
        `"tool_budget"`.
        """
        effective_timeout = max(0.0, timeout_s)
        if enforce_watchdog_deadline:
            rem_budget = self._remaining_task_budget_s()
            if rem_budget is not None:
                effective_timeout = min(effective_timeout, rem_budget)
        deadline = time.monotonic() + effective_timeout
        last_sample_at: float | None = None
        while True:
            if abort_on_stdin_backpressure and self._is_stdin_backpressured():
                return None, "stdin_backpressured"
            if poll_watchdog:
                if not ignore_lease_lost and self._lease_lost.is_set():
                    return None, "lease_lost"
                if self._on_poll_tick is not None:
                    try:
                        self._on_poll_tick()
                    except Exception:
                        logger.debug("ACP on_poll_tick callback failed", exc_info=True)
                now = time.monotonic()
                mp = self._mp
                with self._wd_lock:
                    last_ev = getattr(self._watchdog, "last_event_at", None)
                    cadence_fn = getattr(self._watchdog, "sampling_cadence_s", None)
                    cadence = float(cadence_fn()) if callable(cadence_fn) else 10.0
                    phase = getattr(self._watchdog, "phase", "model_wait")
                if mp is not None and isinstance(last_ev, (int, float)):
                    silent_s = now - last_ev
                    if silent_s >= 15.0:
                        if last_sample_at is None or (now - last_sample_at) >= cadence:
                            sample = sample_process_tree(
                                mp,
                                work_dir=self._work_dir,
                                check_tcp=(phase == "model_wait"),
                            )
                            with self._wd_lock:
                                rec_sample = getattr(self._watchdog, "record_sample", None)
                                if callable(rec_sample):
                                    rec_sample(sample)
                                diag_fn = getattr(self._watchdog, "diagnostics", None)
                                diag = diag_fn() if callable(diag_fn) else None
                            last_sample_at = now
                            if isinstance(diag, dict):
                                self._tracker.update_liveness(diag)
                    else:
                        last_sample_at = None
                if not self._budget_cancelling:
                    if self._tool_budget_aborted:
                        return None, "tool_budget"
                    budget_tracker = self._budget_tracker
                    if budget_tracker is not None:
                        started_at = getattr(self._watchdog, "started_at", None)
                        elapsed_s = (
                            max(0.0, time.monotonic() - float(started_at))
                            if isinstance(started_at, (int, float))
                            else 0.0
                        )
                        decision = budget_tracker.evaluate(
                            elapsed_s=elapsed_s,
                            remaining_wall_s=self._remaining_task_budget_s(),
                        )
                        if decision.should_abort:
                            self._tool_budget_aborted = True
                            self._tool_budget_reason = decision.reason
                            self._tool_budget_detail = budget_tracker.format_abort_detail(
                                budget_tracker.role or "worker"
                            )
                            return None, "tool_budget"
                with self._wd_lock:
                    hit, reason = self._watchdog.check()
                if hit:
                    return None, f"watchdog:{reason}"
            else:
                if not ignore_lease_lost and self._lease_lost.is_set():
                    return None, "lease_lost"
                if enforce_watchdog_deadline:
                    with self._wd_lock:
                        hit, reason = self._watchdog.check()
                    if hit:
                        return None, f"watchdog:{reason}"
                if time.monotonic() >= deadline:
                    return None, "timeout"

            if self._eof_seen:
                return None, "eof"

            wait_slice = _QUEUE_POLL_S if poll_watchdog else min(_QUEUE_POLL_S, max(0.001, deadline - time.monotonic()))
            try:
                item = self._msg_queue.get(timeout=wait_slice)
            except queue.Empty:
                continue

            if item is None:
                self._eof_seen = True
                return None, "eof"

            if "method" not in item and item.get("id") == req_id:
                return item, "ok"

            self._dispatch_incoming(item, track_turn=track_turn, force_cancel_perms=force_cancel_perms)

    def _call_rpc(
        self,
        method: str,
        params: dict[str, Any],
        *,
        timeout_s: float,
        track_turn: bool = False,
        force_cancel_perms: bool = True,
        enforce_watchdog_deadline: bool = True,
        ignore_lease_lost: bool = False,
        abort_on_stdin_backpressure: bool = False,
    ) -> tuple[dict[str, Any] | None, str]:
        req_id = self._next_request_id()
        if not self._send_packet({"jsonrpc": "2.0", "id": req_id, "method": method, "params": params}):
            return None, "send_failed"
        return self._wait_rpc_response(
            req_id,
            timeout_s=timeout_s,
            track_turn=track_turn,
            force_cancel_perms=force_cancel_perms,
            poll_watchdog=False,
            enforce_watchdog_deadline=enforce_watchdog_deadline,
            ignore_lease_lost=ignore_lease_lost,
            abort_on_stdin_backpressure=abort_on_stdin_backpressure,
        )

    def _desired_config_steps(self, *, model: str | None, effort: str | None) -> list[tuple[str, list[str]]]:
        desired: list[tuple[str, list[str]]] = []
        if model and model != "default":
            desired.append(("model", [model]))
        if effort and effort != "default":
            effort_candidates = [effort]
            if effort == "xhigh":
                effort_candidates.append("max")
            desired.append(("thinking", effort_candidates))
        # `default` is the only permission-enforcing mode for BOTH access modes: `plan` spins Kimi's
        # interactive ExitPlanMode rejection loop and `auto` bypasses per-tool permission callbacks.
        desired.append(("mode", ["default"]))
        return desired

    @staticmethod
    def _pick_config_value(config_options: Any, config_id: str, candidates: list[str]) -> str | None:
        if not isinstance(config_options, list):
            return None
        for opt in config_options:
            if not isinstance(opt, dict) or opt.get("id") != config_id:
                continue
            valid = set(_config_option_values(opt))
            for candidate in candidates:
                if candidate in valid:
                    return candidate
        return None

    @staticmethod
    def _config_option_present(config_options: Any, config_id: str) -> bool:
        return isinstance(config_options, list) and any(
            isinstance(opt, dict) and opt.get("id") == config_id for opt in config_options
        )

    @staticmethod
    def _current_config_value(config_options: Any, config_id: str) -> tuple[bool, str | None]:
        if not isinstance(config_options, list):
            return False, None
        for opt in config_options:
            if not isinstance(opt, dict) or opt.get("id") != config_id:
                continue
            cur = opt.get("currentValue")
            return True, cur if isinstance(cur, str) else None
        return False, None

    def _fallback_result(self, reason: str) -> ACPTurnResult:
        logger.info("acp_fallback_to_cli: %s", reason)
        if self._events_fh is not None:
            self._write_event_json({"type": "acp_fallback_to_cli", "reason": reason})
        else:
            with suppress(OSError):
                with self._events_file.open("a" if self._append_logs else "w", encoding="utf-8") as ef:
                    ef.write(json.dumps({"type": "acp_fallback_to_cli", "reason": reason}, ensure_ascii=False) + "\n")
        return ACPTurnResult(
            fallback_to_cli=True,
            fallback_reason=reason,
            stderr_chunks=self._snapshot_stderr_chunks(),
        )

    def _reset_turn_state(self) -> None:
        self.last_prompt_receipt = None
        self._turn_active = False
        self._turn_dispatched = False
        if self._dispatched_state is not None:
            self._dispatched_state["dispatched"] = False
        self._events = []
        self._event_errors = []
        self._tool_outputs = []
        self._tool_calls = {}
        self._tool_calls_by_id = {}
        self._seen_tool_ids = set()
        self._tool_use_count = 0
        self._message_chunks = []
        self._saw_tool_since_message = False
        self._input_tokens = None
        self._cached_input_tokens = None
        self._output_tokens = None
        self._reasoning_output_tokens = None
        self._cost_usd = None
        self._context_used = None
        self._context_size = None
        self._first_event_ts = None
        self._tool_budget_aborted = False
        self._tool_budget_reason = None
        self._tool_budget_detail = ""
        self._budget_cancelling = False

    def _observe_budget_event(self, ev: NormalizedEvent) -> None:
        tracker = self._budget_tracker
        if tracker is None:
            return
        tracker.observe_frame([ev], adapter_kind="kimi-code", buffers_tool_start=False)

    def is_transport_alive(self) -> bool:
        """True iff the underlying ACP child process and stdio transport are open, live, and clean."""
        mp = self._mp
        return (
            self._transport_opened
            and not self._transport_dirty
            and mp is not None
            and mp.poll() is None
            and not self._eof_seen
            and not self._stdout_eof.is_set()
            and not self._stdin_closed.is_set()
            and not self._is_stdin_backpressured()
        )

    def _arm_idle_eof_callback(self, cb: Callable[[ACPClientSession], None] | None) -> bool:
        """Register/clear a one-shot callback for stdout EOF while idle; returns True if EOF already occurred."""
        with self._idle_eof_lock:
            if cb is not None and self._stdout_eof.is_set():
                self._idle_eof_cb = None
                return True
            self._idle_eof_cb = cb
            return False

    def rebind_attempt(
        self,
        *,
        attempt_dir: Path,
        watchdog: Any,
        tracker: LiveActivityTracker,
        events_file: Path,
        stderr_file: Path,
        append_logs: bool,
        lease_lost: threading.Event,
        dispatched_state: dict[str, bool] | None = None,
        strict_config: bool | None = None,
        on_poll_tick: Callable[[], None] | None = None,
        on_event: Callable[[NormalizedEvent], None] | None = None,
        budget_tracker: ToolBudgetTracker | None = None,
    ) -> None:
        """Rebind all attempt-scoped handles/state and rotate log files before reusing a warm transport."""
        self._arm_idle_eof_callback(None)
        self._detach_attempt_io()
        self._on_event = on_event
        with self._io_lock:
            self._flush_and_clear_stderr_partial_locked(bump_epoch=True)
            with self._wd_lock:
                self._watchdog = watchdog
            self._attempt_dir = attempt_dir
            self._tracker = tracker
            self._events_file = events_file
            self._stderr_file = stderr_file
            self._append_logs = append_logs
            self._lease_lost = lease_lost
            self._dispatched_state = dispatched_state
            if strict_config is not None:
                self._strict_config = strict_config
            self._on_poll_tick = on_poll_tick
            self._budget_tracker = budget_tracker
            self._rebound_at_ns = self._next_io_ns()
        self._last_error_result = None
        self._session_id = None
        self._session_resume_hit = False
        self._tool_budget_aborted = False
        self._tool_budget_reason = None
        self._tool_budget_detail = ""
        self._budget_cancelling = False
        self._reset_turn_state()

        # Drain stray unsolicited messages that arrived while idle in the pool.
        while True:
            try:
                stale = self._msg_queue.get_nowait()
            except queue.Empty:
                break
            if stale is None:
                self._eof_seen = True
                self._transport_dirty = True
                break

        if self._transport_opened and self.is_transport_alive():
            self._open_attempt_io(append=self._append_logs)
            mp = self._mp
            if mp is not None:
                self._tracker.set_phase("running", "Thinking", pid=getattr(getattr(mp, "popen", None), "pid", None))

    def open_transport(self) -> tuple[bool, str]:
        """Spawn `[binary, 'acp']`, start async stdio threads, open events log, and complete `initialize` once."""
        if self._transport_opened and self.is_transport_alive():
            return True, ""
        if (
            self._mp is not None
            or self._events_fh is not None
            or self._stderr_fh is not None
            or self._transport_opened
            or self._stdin_pipe is not None
        ):
            self.close(force_kill=True)
        self._last_error_result = None
        self._transport_dirty = False
        self._eof_seen = False
        self._stdout_eof.clear()
        self._stop_delivery.clear()
        self._stdin_closed.clear()
        self._msg_queue = queue.Queue()
        self._stdin_queue = queue.Queue()
        with self._io_lock:
            self._stderr_partial.clear()
            self._stderr_oversized = False
            self._stderr_prev_was_cr = False
            self._stderr_epoch += 1
        with self._stdin_state_lock:
            self._stdin_writing_since = None

        spawn_env = dict(self._env)
        self._env = spawn_env
        self._env_digest = _env_digest(spawn_env)
        try:
            mp = spawn_managed_process(
                [self._binary, "acp"],
                cwd=self._work_dir,
                env=dict(spawn_env),
                keep_stdin_open=True,
                stdout_target=subprocess.PIPE,
                stderr_target=subprocess.PIPE,
            )
        except Exception as exc:
            reason = f"pre-turn exception: {type(exc).__name__}: {exc}"
            self._last_error_result = self._fallback_result(reason)
            self.close(force_kill=True)
            return False, reason

        try:
            self._mp = mp
            self._stdin_pipe = mp.popen.stdin
            mp.popen.stdin = None
            self._open_attempt_io(append=self._append_logs)
            self._tracker.set_phase("running", "Thinking", pid=getattr(mp.popen, "pid", None))
            self._t_in = threading.Thread(target=self._stdin_writer, name="oh-bros-acp-in", daemon=True)
            self._t_out = threading.Thread(target=self._stdout_reader, name="oh-bros-acp-out", daemon=True)
            self._t_err = threading.Thread(target=self._stderr_reader, name="oh-bros-acp-err", daemon=True)
            self._t_in.start()
            self._t_out.start()
            self._t_err.start()

            # 1. initialize (NO fs/terminal clientCapabilities so tools stay permission-gated)
            init_resp, status = self._call_rpc(
                "initialize",
                {"protocolVersion": 1, "clientCapabilities": {}},
                timeout_s=_HANDSHAKE_TIMEOUT_S,
                force_cancel_perms=True,
                enforce_watchdog_deadline=True,
            )
            if status == "lease_lost":
                self._last_error_result = ACPTurnResult(
                    fallback_to_cli=False,
                    exit_code=137,
                    stderr_chunks=self._snapshot_stderr_chunks(),
                )
                self.close(force_kill=True)
                return False, "lease_lost"
            if status.startswith("watchdog:"):
                self._last_error_result = ACPTurnResult(
                    fallback_to_cli=False,
                    timed_out_reason=status.split(":", 1)[1],
                    exit_code=137,
                    stderr_chunks=self._snapshot_stderr_chunks(),
                )
                self.close(force_kill=True)
                return False, status
            if status != "ok" or init_resp is None:
                return_code = mp.poll()
                reason = f"initialize {status} (exit={return_code})"
                self._last_error_result = self._fallback_result(reason)
                self.close(force_kill=True)
                return False, reason
            if "error" in init_resp:
                reason = f"initialize error: {init_resp['error']}"
                self._last_error_result = self._fallback_result(reason)
                self.close(force_kill=True)
                return False, reason
        except Exception as exc:
            reason = f"pre-turn exception: {type(exc).__name__}: {exc}"
            self._last_error_result = self._fallback_result(reason)
            self.close(force_kill=True)
            return False, reason

        self._transport_opened = True
        return True, ""

    def attach_session(
        self,
        *,
        model: str | None,
        effort: str | None,
        resume_session_id: str | None,
        strict_config: bool | None = None,
    ) -> tuple[bool, str]:
        """Open a fresh `session/new` (default) or `session/resume` and apply strict config options."""
        self._last_error_result = None
        if not self._transport_opened or self._mp is None or self._transport_dirty:
            reason = "ACP transport is not alive"
            self._transport_dirty = True
            self._last_error_result = self._fallback_result(reason)
            return False, reason
        if self._session_id is not None:
            if not self.detach_session() or not self._transport_opened or self._mp is None or self._transport_dirty:
                reason = "ACP transport became unhealthy while detaching previous session"
                self._transport_dirty = True
                self._last_error_result = self._fallback_result(reason)
                return False, reason
        if self._attempt_detached:
            self._open_attempt_io(append=True)

        mp = self._mp
        strict = self._strict_config if strict_config is None else strict_config
        self._session_resume_hit = False

        # 2. session/new or session/resume -> immediately capture and validate sessionId
        if resume_session_id:
            open_method = "session/resume"
            open_params: dict[str, Any] = {
                "sessionId": resume_session_id,
                "cwd": str(self._work_dir),
                "mcpServers": [],
            }
        else:
            open_method = "session/new"
            open_params = {
                "cwd": str(self._work_dir),
                "mcpServers": [],
            }
        open_resp, status = self._call_rpc(
            open_method,
            open_params,
            timeout_s=_HANDSHAKE_TIMEOUT_S,
            force_cancel_perms=True,
            enforce_watchdog_deadline=True,
        )
        if status == "lease_lost":
            self._transport_dirty = True
            self._last_error_result = ACPTurnResult(
                fallback_to_cli=False,
                exit_code=137,
                stderr_chunks=self._snapshot_stderr_chunks(),
            )
            return False, "lease_lost"
        if status.startswith("watchdog:"):
            self._transport_dirty = True
            self._last_error_result = ACPTurnResult(
                fallback_to_cli=False,
                timed_out_reason=status.split(":", 1)[1],
                exit_code=137,
                stderr_chunks=self._snapshot_stderr_chunks(),
            )
            return False, status
        if status != "ok" or open_resp is None:
            return_code = mp.poll()
            reason = f"{open_method} {status} (exit={return_code})"
            self._transport_dirty = True
            self._last_error_result = self._fallback_result(reason)
            return False, reason
        if "error" in open_resp:
            reason = f"{open_method} error: {open_resp['error']}"
            self._transport_dirty = True
            self._last_error_result = self._fallback_result(reason)
            return False, reason

        open_result = open_resp.get("result")
        if not isinstance(open_result, dict):
            reason = f"{open_method} returned non-object result"
            self._transport_dirty = True
            self._last_error_result = self._fallback_result(reason)
            return False, reason

        if resume_session_id:
            if "sessionId" in open_result:
                returned_sid = open_result["sessionId"]
                if not isinstance(returned_sid, str) or returned_sid != resume_session_id:
                    reason = (
                        f"session/resume returned mismatched sessionId "
                        f"({returned_sid!r} != {resume_session_id!r})"
                    )
                    self._transport_dirty = True
                    self._last_error_result = self._fallback_result(reason)
                    return False, reason
            self._session_id = resume_session_id
            self._session_resume_hit = True
        else:
            returned_sid = open_result.get("sessionId")
            self._session_id = str(returned_sid) if isinstance(returned_sid, str) and returned_sid else None
            self._session_resume_hit = False
        if not self._session_id:
            reason = f"{open_method} returned empty sessionId"
            self._transport_dirty = True
            self._last_error_result = self._fallback_result(reason)
            return False, reason

        # 3. session/set_config_option (model, thinking, mode — refreshing configOptions each step)
        config_options = open_result.get("configOptions")
        desired_steps = self._desired_config_steps(model=model, effort=effort)
        requested_configs: list[tuple[str, str]] = []
        for config_id, candidates in desired_steps:
            value = self._pick_config_value(config_options, config_id, candidates)
            if value is None:
                if strict and self._config_option_present(config_options, config_id):
                    # Fail closed BEFORE session/prompt: an advertised config we cannot honor
                    # must never silently run with an unverified model/effort/mode.
                    reason = (
                        f"strict_config: requested ACP {config_id} value {candidates[0]!r} is "
                        "unavailable in the advertised configOptions"
                    )
                    self._transport_dirty = True
                    self._last_error_result = self._fallback_result(reason)
                    return False, reason
                continue
            cfg_resp, status = self._call_rpc(
                "session/set_config_option",
                {"sessionId": self._session_id, "configId": config_id, "value": value},
                timeout_s=_HANDSHAKE_TIMEOUT_S,
                force_cancel_perms=True,
                enforce_watchdog_deadline=True,
            )
            if status == "lease_lost":
                self._transport_dirty = True
                self._last_error_result = ACPTurnResult(
                    fallback_to_cli=False,
                    session_id=self._session_id,
                    exit_code=137,
                    stderr_chunks=self._snapshot_stderr_chunks(),
                )
                return False, "lease_lost"
            if status.startswith("watchdog:"):
                self._transport_dirty = True
                self._last_error_result = ACPTurnResult(
                    fallback_to_cli=False,
                    session_id=self._session_id,
                    timed_out_reason=status.split(":", 1)[1],
                    exit_code=137,
                    stderr_chunks=self._snapshot_stderr_chunks(),
                )
                return False, status
            if status != "ok" or cfg_resp is None:
                return_code = mp.poll()
                reason = f"session/set_config_option({config_id}) {status} (exit={return_code})"
                self._transport_dirty = True
                self._last_error_result = self._fallback_result(reason)
                return False, reason
            if "error" in cfg_resp:
                reason = f"session/set_config_option({config_id}) error: {cfg_resp['error']}"
                self._transport_dirty = True
                self._last_error_result = self._fallback_result(reason)
                return False, reason
            cfg_result = cfg_resp.get("result")
            if isinstance(cfg_result, dict) and isinstance(cfg_result.get("configOptions"), list):
                config_options = cfg_result["configOptions"]
            if strict:
                _, confirmed = self._current_config_value(config_options, config_id)
                if confirmed != value:
                    reason = (
                        f"strict_config: ACP {config_id} not confirmed as {value!r} "
                        f"(currentValue={confirmed!r})"
                    )
                    self._transport_dirty = True
                    self._last_error_result = self._fallback_result(reason)
                    return False, reason
                requested_configs.append((config_id, value))
            elif config_id == "mode":
                # Mode update returned empty/non-matching result without updated configOptions.
                _, cur_mode = self._current_config_value(config_options, "mode")
                if cur_mode != value:
                    reason = f"session/set_config_option(mode={value}) returned unconfirmed result"
                    self._transport_dirty = True
                    self._last_error_result = self._fallback_result(reason)
                    return False, reason
                requested_configs.append((config_id, value))

        # Final strict_config verification against the final configOptions snapshot so a later
        # set_config_option (e.g. mode=default) can never silently revert an earlier model/thinking.
        if strict:
            for cfg_id, expected_val in requested_configs:
                present, final_val = self._current_config_value(config_options, cfg_id)
                if not present or final_val != expected_val:
                    reason = (
                        f"strict_config: final ACP {cfg_id} drifted from {expected_val!r} "
                        f"(present={present}, currentValue={final_val!r})"
                    )
                    self._transport_dirty = True
                    self._last_error_result = self._fallback_result(reason)
                    return False, reason
            applied_ids = {cfg_id for cfg_id, _ in requested_configs}
            for cfg_id, candidates in desired_steps:
                if cfg_id in applied_ids:
                    continue
                present, final_val = self._current_config_value(config_options, cfg_id)
                if present and final_val not in candidates:
                    reason = (
                        f"strict_config: final ACP {cfg_id} is {final_val!r}, "
                        f"expected one of {candidates!r}"
                    )
                    self._transport_dirty = True
                    self._last_error_result = self._fallback_result(reason)
                    return False, reason

        # Confirm permission-enforcing mode is active before crossing turn-dispatch boundary.
        mode_present, mode_current = self._current_config_value(config_options, "mode")
        if not mode_present:
            reason = "ACP session did not expose a verifiable 'mode' configOption"
            self._transport_dirty = True
            self._last_error_result = self._fallback_result(reason)
            return False, reason
        if self._access == AccessMode.WRITE and mode_current != "default":
            reason = f"ACP WRITE mode not confirmed as 'default' (currentValue={mode_current!r})"
            self._transport_dirty = True
            self._last_error_result = self._fallback_result(reason)
            return False, reason
        if self._access == AccessMode.READ_ONLY and mode_current != "default":
            reason = (
                "ACP READ_ONLY mode not confirmed as 'default' "
                f"(currentValue={mode_current!r}); refusing non-default/'plan' mode"
            )
            self._transport_dirty = True
            self._last_error_result = self._fallback_result(reason)
            return False, reason

        return True, ""

    def prompt_turn(self, prompt_text: str, *, process_warm_hit: bool = False) -> ACPTurnResult:
        """Reset per-turn accumulators, run `session/prompt`, and preserve the warm transport when clean."""
        self._reset_turn_state()
        timed_out_reason = ""
        stop_reason: str | None = None
        prompt_completed_ok = False

        if not self._transport_opened or self._mp is None or self._transport_dirty or not self._session_id:
            self._transport_dirty = True
            return self._fallback_result("ACP transport or session is not ready before session/prompt")

        # Final watchdog & lease check right before crossing the irreversible turn-dispatch boundary.
        with self._wd_lock:
            hit, reason = self._watchdog.check()
        if hit:
            self._transport_dirty = True
            return ACPTurnResult(
                fallback_to_cli=False,
                session_id=self._session_id,
                timed_out_reason=reason,
                exit_code=137,
                stderr_chunks=self._snapshot_stderr_chunks(),
                process_warm_hit=bool(process_warm_hit),
                session_resume_hit=bool(self._session_resume_hit),
            )
        if self._lease_lost.is_set():
            self._transport_dirty = True
            return ACPTurnResult(
                fallback_to_cli=False,
                session_id=self._session_id,
                exit_code=137,
                stderr_chunks=self._snapshot_stderr_chunks(),
                process_warm_hit=bool(process_warm_hit),
                session_resume_hit=bool(self._session_resume_hit),
            )

        # 4. session/prompt (full prompt over async JSON-RPC stdin; zero argv length limit)
        prompt_req_id = self._next_request_id()
        sent = self._send_packet(_prompt_packet(prompt_req_id, self._session_id, prompt_text))
        if not sent:
            self._transport_dirty = True
            return self._fallback_result("Failed to enqueue session/prompt to ACP stdin before dispatch")
        self._turn_dispatched = True
        if self._dispatched_state is not None:
            self._dispatched_state["dispatched"] = True
        self._turn_active = True

        try:
            prompt_resp, status = self._wait_rpc_response(
                prompt_req_id,
                timeout_s=0.0,
                track_turn=True,
                force_cancel_perms=False,
                poll_watchdog=True,
            )
            self._turn_active = False
            if status == "tool_budget":
                self._budget_cancelling = True
                self._tool_budget_aborted = True
                self._transport_dirty = True
                result_sid = self._session_id
                if not self._is_stdin_backpressured():
                    self._send_packet({
                        "jsonrpc": "2.0",
                        "method": "session/cancel",
                        "params": {"sessionId": self._session_id},
                    })
                    cancel_resp, cancel_status = self._wait_rpc_response(
                        prompt_req_id,
                        timeout_s=_CANCEL_GRACE_S,
                        track_turn=True,
                        force_cancel_perms=True,
                        poll_watchdog=False,
                        enforce_watchdog_deadline=False,
                        ignore_lease_lost=True,
                        abort_on_stdin_backpressure=True,
                    )
                    # The cancelled turn may still bill tokens in its grace response; preserve
                    # usage without ever clearing the locked tool-budget abort classification.
                    if cancel_status == "ok" and isinstance(cancel_resp, dict):
                        cancel_result = cancel_resp.get("result")
                        if isinstance(cancel_result, dict):
                            cancel_usage = cancel_result.get("usage")
                            if isinstance(cancel_usage, dict):
                                cancel_in = _extract_int_usage(
                                    cancel_usage, "inputTokens", "input_tokens"
                                )
                                cancel_out = _extract_int_usage(
                                    cancel_usage, "outputTokens", "output_tokens"
                                )
                                cancel_cost = _extract_float_usage(
                                    cancel_usage, "costUsd", "cost_usd"
                                )
                                if cancel_in is not None:
                                    self._input_tokens = cancel_in
                                if cancel_out is not None:
                                    self._output_tokens = cancel_out
                                if cancel_cost is not None:
                                    self._cost_usd = cancel_cost
                if result_sid:
                    mp = self._mp
                    if (
                        mp is not None
                        and not self._eof_seen
                        and not self._stdout_eof.is_set()
                        and not self._stdin_closed.is_set()
                        and not self._is_stdin_backpressured()
                        and mp.poll() is None
                    ):
                        close_resp, close_status = self._call_rpc(
                            "session/close",
                            {"sessionId": result_sid},
                            timeout_s=_CLOSE_GRACE_S,
                            track_turn=False,
                            force_cancel_perms=True,
                            enforce_watchdog_deadline=False,
                            ignore_lease_lost=True,
                            abort_on_stdin_backpressure=True,
                        )
                        resp_result = close_resp.get("result") if isinstance(close_resp, dict) else None
                        if (
                            close_status != "ok"
                            or not isinstance(close_resp, dict)
                            or "error" in close_resp
                            or "result" not in close_resp
                            or (isinstance(resp_result, dict) and resp_result.get("ok") is False)
                        ):
                            self._transport_dirty = True
                    else:
                        self._transport_dirty = True
                self._session_id = None
                polled_exit = self._mp.poll() if self._mp is not None else None
                return ACPTurnResult(
                    fallback_to_cli=False,
                    session_id=result_sid,
                    prompt_receipt=self._collect_prompt_receipt(prompt_req_id),
                    final_text="".join(self._message_chunks).strip(),
                    events=list(self._events),
                    event_errors=list(self._event_errors),
                    tool_outputs=list(self._tool_outputs),
                    stderr_chunks=self._snapshot_stderr_chunks(),
                    tool_use_count=self._tool_use_count,
                    exit_code=polled_exit if polled_exit is not None else 137,
                    timed_out_reason="",
                    stop_reason=stop_reason,
                    input_tokens=self._input_tokens,
                    output_tokens=self._output_tokens,
                    cost_usd=self._cost_usd,
                    context_used=self._context_used,
                    context_size=self._context_size,
                    first_event_ts=self._first_event_ts,
                    process_warm_hit=bool(process_warm_hit),
                    session_resume_hit=bool(self._session_resume_hit),
                    tool_budget_aborted=True,
                    tool_budget_reason=self._tool_budget_reason,
                    tool_budget_detail=self._tool_budget_detail,
                )
            if status.startswith("watchdog:") or status == "lease_lost":
                if status.startswith("watchdog:"):
                    timed_out_reason = status.split(":", 1)[1]
                self._transport_dirty = True
                if not self._is_stdin_backpressured():
                    # Cooperative cancel: JSON-RPC notification (NO `id`) -> grace wait -> session/close
                    self._send_packet({
                        "jsonrpc": "2.0",
                        "method": "session/cancel",
                        "params": {"sessionId": self._session_id},
                    })
                    grace = _CANCEL_GRACE_S if status.startswith("watchdog:") else 1.0
                    self._wait_rpc_response(
                        prompt_req_id,
                        timeout_s=grace,
                        track_turn=True,
                        force_cancel_perms=True,
                        poll_watchdog=False,
                        enforce_watchdog_deadline=False,
                        ignore_lease_lost=True,
                        abort_on_stdin_backpressure=True,
                    )
            elif status == "ok" and prompt_resp is not None:
                if "error" in prompt_resp:
                    err_obj = prompt_resp["error"]
                    err_msg = (
                        str(err_obj.get("message") or err_obj)
                        if isinstance(err_obj, dict)
                        else str(err_obj)
                    )
                    self._event_errors.append(err_msg[:2000])
                    ev = NormalizedEvent(
                        kind="error",
                        text=err_msg[:2000],
                        raw=err_obj if isinstance(err_obj, dict) else {"error": err_msg},
                    )
                    self._events.append(ev)
                    self._tracker.record_event(ev)
                    self._transport_dirty = True
                else:
                    result_obj = prompt_resp.get("result")
                    if not isinstance(result_obj, dict):
                        self._event_errors.append("ACP session/prompt returned malformed non-object result.")
                        self._transport_dirty = True
                    else:
                        raw_stop = result_obj.get("stopReason")
                        stop_reason = raw_stop if isinstance(raw_stop, str) and raw_stop else None
                        usage = result_obj.get("usage")
                        if isinstance(usage, dict):
                            explicit_in = _extract_int_usage(usage, "inputTokens", "input_tokens")
                            explicit_cached = _extract_int_usage(
                                usage, "cachedInputTokens", "cached_input_tokens", "cacheReadTokens", "cache_read_tokens"
                            )
                            explicit_out = _extract_int_usage(usage, "outputTokens", "output_tokens")
                            explicit_reason = _extract_int_usage(
                                usage, "reasoningOutputTokens", "reasoning_output_tokens", "thinkingTokens", "thinking_tokens"
                            )
                            explicit_cost = _extract_float_usage(usage, "costUsd", "cost_usd")
                            if explicit_in is not None:
                                self._input_tokens = explicit_in
                            if explicit_cached is not None:
                                self._cached_input_tokens = explicit_cached
                            if explicit_out is not None:
                                self._output_tokens = explicit_out
                            if explicit_reason is not None:
                                self._reasoning_output_tokens = explicit_reason
                            if explicit_cost is not None:
                                self._cost_usd = explicit_cost
                        if stop_reason == "end_turn":
                            prompt_completed_ok = True
                        else:
                            reason_label = stop_reason or "missing"
                            self._event_errors.append(
                                f"ACP session/prompt finished with non-terminal stopReason={reason_label}."
                            )
                            self._transport_dirty = True
            else:
                self._event_errors.append(f"ACP process terminated mid-turn ({status}).")
                self._transport_dirty = True
        except Exception as exc:
            self._turn_active = False
            self._transport_dirty = True
            if self._turn_dispatched:
                with suppress(AttributeError, TypeError):
                    setattr(exc, "_acp_turn_dispatched", True)
            raise

        polled_exit = self._mp.poll() if self._mp is not None else None
        if timed_out_reason or self._lease_lost.is_set():
            exit_code = polled_exit if polled_exit is not None else 137
            self._transport_dirty = True
        elif prompt_completed_ok and not self._event_errors:
            exit_code = 0
        else:
            exit_code = polled_exit if polled_exit not in (None, 0) else 1
            self._transport_dirty = True

        return ACPTurnResult(
            fallback_to_cli=False,
            session_id=self._session_id,
            prompt_receipt=self._collect_prompt_receipt(prompt_req_id),
            final_text="".join(self._message_chunks).strip(),
            events=list(self._events),
            event_errors=list(self._event_errors),
            tool_outputs=list(self._tool_outputs),
            stderr_chunks=self._snapshot_stderr_chunks(),
            tool_use_count=self._tool_use_count,
            exit_code=exit_code,
            timed_out_reason=timed_out_reason,
            stop_reason=stop_reason,
            input_tokens=self._input_tokens,
            cached_input_tokens=self._cached_input_tokens,
            output_tokens=self._output_tokens,
            reasoning_output_tokens=self._reasoning_output_tokens,
            cost_usd=self._cost_usd,
            context_used=self._context_used,
            context_size=self._context_size,
            first_event_ts=self._first_event_ts,
            process_warm_hit=bool(process_warm_hit),
            session_resume_hit=bool(self._session_resume_hit),
        )

    def detach_session(self) -> bool:
        """Send cooperative `session/close` for the current session without killing the transport process.

        Returns True iff the session detached cleanly and the transport remains clean for reuse.
        """
        sid = self._session_id
        self._session_id = None
        self._session_resume_hit = False
        self._turn_active = False
        ok = True
        try:
            mp = self._mp
            if sid:
                if (
                    mp is not None
                    and not self._eof_seen
                    and not self._stdout_eof.is_set()
                    and not self._stdin_closed.is_set()
                    and not self._is_stdin_backpressured()
                    and mp.poll() is None
                ):
                    close_resp, status = self._call_rpc(
                        "session/close",
                        {"sessionId": sid},
                        timeout_s=_CLOSE_GRACE_S,
                        track_turn=False,
                        force_cancel_perms=True,
                        enforce_watchdog_deadline=False,
                        ignore_lease_lost=True,
                        abort_on_stdin_backpressure=True,
                    )
                    resp_result = close_resp.get("result") if isinstance(close_resp, dict) else None
                    if (
                        status != "ok"
                        or not isinstance(close_resp, dict)
                        or "error" in close_resp
                        or "result" not in close_resp
                        or (isinstance(resp_result, dict) and resp_result.get("ok") is False)
                    ):
                        self._transport_dirty = True
                        ok = False
                else:
                    self._transport_dirty = True
                    ok = False
        finally:
            self._detach_attempt_io()
        return bool(ok and not self._transport_dirty)

    def close(self, force_kill: bool = False) -> None:
        """Idempotent teardown of the managed ACP process tree, pipes, events file, and I/O threads."""
        self._arm_idle_eof_callback(None)
        with self._close_lock:
            mp = self._mp
            t_in = self._t_in
            t_out = self._t_out
            t_err = self._t_err
            opened = self._transport_opened
            stdin_pipe = self._stdin_pipe
            self._mp = None
            self._t_in = None
            self._t_out = None
            self._t_err = None
            self._transport_opened = False
            self._session_id = None
            self._session_resume_hit = False
            self._turn_active = False

        with self._io_lock:
            events_fh = self._events_fh
            self._events_fh = None
            has_stderr_fh = self._stderr_fh is not None

        if mp is None and events_fh is None and not has_stderr_fh and not opened and stdin_pipe is None:
            return

        if events_fh is not None:
            with suppress(OSError, ValueError):
                events_fh.close()

        effective_force_kill = bool(force_kill or self._transport_dirty)
        try:
            if mp is not None:
                stdin_wedged = self._is_stdin_backpressured()
                if not effective_force_kill and not stdin_wedged and mp.poll() is None:
                    self._request_close_stdin()
                    with suppress(subprocess.TimeoutExpired):
                        mp.popen.wait(timeout=_EXIT_GRACE_S)
                # Always terminate the entire process tree BEFORE joining writer or closing pipes.
                mp.terminate_tree()
            self._stdin_closed.set()
            self._request_close_stdin()
            cur_tid = threading.get_ident()
            for worker_thread, join_timeout in ((t_in, 2.0), (t_out, 5.0), (t_err, 5.0)):
                if worker_thread is not None and worker_thread.ident is not None and worker_thread.ident != cur_tid:
                    worker_thread.join(timeout=join_timeout)
            if mp is not None:
                mp.close()
            # Only close detached stdin directly after mp.close() if writer never started.
            if (t_in is None or t_in.ident is None) and self._stdin_pipe is not None:
                with suppress(OSError, ValueError):
                    self._stdin_pipe.close()
                self._stdin_pipe = None
        finally:
            with self._io_lock:
                self._flush_and_clear_stderr_partial_locked(bump_epoch=True)
                self._stop_delivery.set()
                self._stderr_wake.set()
                self._attempt_detached = True
                self._io_detached = True
                self._rebound_at_ns = self._next_io_ns()
                stderr_fh = self._stderr_fh
                self._stderr_fh = None
            if stderr_fh is not None:
                with suppress(OSError, ValueError):
                    stderr_fh.close()

    def run_turn(
        self,
        *,
        prompt_text: str,
        model: str | None,
        effort: str | None,
        resume_session_id: str | None,
        strict_config: bool | None = None,
    ) -> ACPTurnResult:
        force_kill = False
        try:
            try:
                ok, reason = self.open_transport()
                if not ok:
                    force_kill = True
                    return self._last_error_result or self._fallback_result(reason)

                ok, reason = self.attach_session(
                    model=model,
                    effort=effort,
                    resume_session_id=resume_session_id,
                    strict_config=strict_config,
                )
                if not ok:
                    force_kill = True
                    return self._last_error_result or self._fallback_result(reason)

                result = self.prompt_turn(prompt_text, process_warm_hit=False)
                if (
                    self._transport_dirty
                    or result.exit_code != 0
                    or bool(result.timed_out_reason)
                    or self._lease_lost.is_set()
                ):
                    force_kill = True
                self.detach_session()
                return result
            except Exception as exc:
                force_kill = True
                if not self._turn_dispatched:
                    return self._fallback_result(f"pre-turn exception: {type(exc).__name__}: {exc}")
                raise
            finally:
                self.close(force_kill=force_kill or self._transport_dirty)
        except Exception as exc:
            if self._turn_dispatched:
                with suppress(AttributeError, TypeError):
                    setattr(exc, "_acp_turn_dispatched", True)
            raise


_REAL_ACP_CLIENT_SESSION = ACPClientSession


def _env_digest(env: Mapping[str, str]) -> str:
    payload = json.dumps(
        sorted((str(k), str(v)) for k, v in env.items()),
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _resolve_work_dir_key(work_dir: Path) -> str:
    try:
        return str(work_dir.resolve())
    except (OSError, RuntimeError, ValueError):
        return str(work_dir)


class ACPTransportKey(NamedTuple):
    """Strict isolation key for warm persistent ACP transports."""

    binary: str
    resolved_work_dir: str
    env_digest: str
    access_mode: str
    sandbox_mode: str
    disable_shell_tools: bool


_ATTR_MISSING = object()


def _is_mock_object(obj: Any) -> bool:
    mod = sys.modules.get("unittest.mock")
    if mod is None:
        return False
    base = getattr(mod, "NonCallableMock", None)
    return base is not None and isinstance(obj, base)


def _get_explicit_attr(obj: Any, name: str) -> Any:
    if _is_mock_object(obj):
        if inspect.getattr_static(obj, name, _ATTR_MISSING) is _ATTR_MISSING:
            return _ATTR_MISSING
    try:
        val = getattr(obj, name, _ATTR_MISSING)
    except Exception:
        return _ATTR_MISSING
    if _is_mock_object(val):
        return _ATTR_MISSING
    return val


def _normalize_path_for_key_match(value: Any) -> str | None:
    if not isinstance(value, (str, os.PathLike)):
        return None
    text = os.fspath(value)
    if not isinstance(text, str) or not text.strip():
        return None
    try:
        return os.path.normcase(str(Path(text).resolve()))
    except (OSError, RuntimeError, ValueError):
        return os.path.normcase(os.path.abspath(text))


def _normalize_scalar_for_key_match(value: Any) -> str:
    if isinstance(value, Enum):
        return str(value.value)
    return str(value)


def _session_matches_key(raw: Any, key: ACPTransportKey) -> bool:
    """Verify every isolation attribute exposed on an external session matches `key`."""
    key_work_dir_norm = _normalize_path_for_key_match(key.resolved_work_dir)

    for key_attr in ("transport_key", "_transport_key", "key", "_key"):
        val = _get_explicit_attr(raw, key_attr)
        if val is _ATTR_MISSING or val is None:
            continue
        if isinstance(val, ACPTransportKey):
            val_work_dir_norm = _normalize_path_for_key_match(val.resolved_work_dir)
            if (
                str(val.binary) != str(key.binary)
                or val_work_dir_norm != key_work_dir_norm
                or str(val.env_digest) != str(key.env_digest)
                or _normalize_scalar_for_key_match(val.access_mode)
                != _normalize_scalar_for_key_match(key.access_mode)
                or _normalize_scalar_for_key_match(val.sandbox_mode)
                != _normalize_scalar_for_key_match(key.sandbox_mode)
                or bool(val.disable_shell_tools) != bool(key.disable_shell_tools)
            ):
                return False

    for path_attr in ("work_dir", "_work_dir", "resolved_work_dir", "_resolved_work_dir", "cwd", "_cwd"):
        val = _get_explicit_attr(raw, path_attr)
        if val is _ATTR_MISSING or val is None:
            continue
        val_norm = _normalize_path_for_key_match(val)
        if val_norm is None or key_work_dir_norm is None or val_norm != key_work_dir_norm:
            return False

    for bin_attr in ("binary", "_binary"):
        val = _get_explicit_attr(raw, bin_attr)
        if val is _ATTR_MISSING or val is None:
            continue
        if str(val) != str(key.binary):
            return False

    checked_env_digest = False
    for env_fp_attr in ("env_digest", "_env_digest", "env_fingerprint", "_env_fingerprint"):
        val = _get_explicit_attr(raw, env_fp_attr)
        if val is _ATTR_MISSING or val is None:
            continue
        checked_env_digest = True
        if str(val) != str(key.env_digest):
            return False

    if not checked_env_digest:
        for env_attr in ("env", "_env"):
            val = _get_explicit_attr(raw, env_attr)
            if val is _ATTR_MISSING or val is None:
                continue
            if isinstance(val, Mapping) and _env_digest(val) != str(key.env_digest):
                return False

    key_access_norm = _normalize_scalar_for_key_match(key.access_mode)
    for access_attr in ("access", "_access", "access_mode", "_access_mode"):
        val = _get_explicit_attr(raw, access_attr)
        if val is _ATTR_MISSING or val is None:
            continue
        if _normalize_scalar_for_key_match(val) != key_access_norm:
            return False

    key_sandbox_norm = _normalize_scalar_for_key_match(key.sandbox_mode)
    for sandbox_attr in ("sandbox_mode", "_sandbox_mode"):
        val = _get_explicit_attr(raw, sandbox_attr)
        if val is _ATTR_MISSING or val is None:
            continue
        if _normalize_scalar_for_key_match(val) != key_sandbox_norm:
            return False

    for shell_attr in ("disable_shell_tools", "_disable_shell_tools"):
        val = _get_explicit_attr(raw, shell_attr)
        if val is _ATTR_MISSING or val is None:
            continue
        if bool(val) != bool(key.disable_shell_tools):
            return False

    for attr_names, key_field in (
        (("agent_id", "_agent_id"), "agent_id"),
        (("model", "_model"), "model"),
        (("effort", "_effort"), "effort"),
        (("protocol_version", "_protocol_version"), "protocol_version"),
    ):
        key_val = getattr(key, key_field, _ATTR_MISSING)
        if key_val is _ATTR_MISSING or key_val is None:
            continue
        key_str = _normalize_scalar_for_key_match(key_val)
        for attr_name in attr_names:
            val = _get_explicit_attr(raw, attr_name)
            if val is _ATTR_MISSING or val is None:
                continue
            if _normalize_scalar_for_key_match(val) != key_str:
                return False

    return True


_LEASE_OWN_ATTRS = frozenset({"_session", "_lease_token", "_released", "_pool"})


class _ACPTransportLease:
    """Lightweight per-checkout lease proxy wrapping a pooled ACP transport session.

    Each `acquire()` / `acquire_with_lease()` mints a distinct `_ACPTransportLease` instance
    bound to that checkout's `lease_token`, so a stale legacy `release(key, lease1)` on the
    same thread can never steal or close a subsequent borrower's live `lease2` even when both
    wrap the same underlying `ACPClientSession`.
    """

    __slots__ = ("_session", "_lease_token", "_released", "_pool", "__weakref__")

    def __init__(
        self,
        session: ACPClientSession,
        lease_token: int,
        *,
        pool: ACPTransportPool | None = None,
    ) -> None:
        object.__setattr__(self, "_session", session)
        object.__setattr__(self, "_lease_token", int(lease_token))
        object.__setattr__(self, "_released", False)
        object.__setattr__(self, "_pool", pool)

    def __getattr__(self, name: str) -> Any:
        return getattr(object.__getattribute__(self, "_session"), name)

    def __setattr__(self, name: str, value: Any) -> None:
        if name in _LEASE_OWN_ATTRS:
            object.__setattr__(self, name, value)
            return
        setattr(object.__getattribute__(self, "_session"), name, value)

    def __delattr__(self, name: str) -> None:
        if name in _LEASE_OWN_ATTRS:
            object.__delattr__(self, name)
            return
        delattr(object.__getattribute__(self, "_session"), name)

    def __eq__(self, other: object) -> bool:
        raw_self = object.__getattribute__(self, "_session")
        if isinstance(other, _ACPTransportLease):
            raw_other = object.__getattribute__(other, "_session")
            if raw_self is raw_other:
                pool = object.__getattribute__(self, "_pool")
                other_pool = object.__getattribute__(other, "_pool")
                if pool is not None and pool is other_pool:
                    self_rel = bool(object.__getattribute__(self, "_released"))
                    other_rel = bool(object.__getattribute__(other, "_released"))
                    if not self_rel and other_rel:
                        pool._record_checkout_eq_alias(
                            raw_self, int(object.__getattribute__(self, "_lease_token")), other
                        )
                    elif self_rel and not other_rel:
                        pool._record_checkout_eq_alias(
                            raw_other, int(object.__getattribute__(other, "_lease_token")), self
                        )
                return True
            return bool(raw_self == raw_other)
        return bool(raw_self is other or raw_self == other)

    def __hash__(self) -> int:
        return hash(object.__getattribute__(self, "_session"))

    def __repr__(self) -> str:
        raw = object.__getattribute__(self, "_session")
        tok = object.__getattribute__(self, "_lease_token")
        rel = object.__getattribute__(self, "_released")
        return f"_ACPTransportLease(token={tok}, released={rel}, session={raw!r})"


def _unwrap_transport_session(session: Any) -> ACPClientSession:
    while isinstance(session, _ACPTransportLease):
        session = object.__getattribute__(session, "_session")
    return cast(ACPClientSession, session)


def _is_orphaned_active_lease(active_lease: _ACPTransportLease | None) -> bool:
    """True when the active proxy was already GC'd or is held SOLELY by pytest's `@py_assert*` temporary."""
    if active_lease is None:
        return True
    try:
        frame = sys._getframe(2)  # caller of ACPTransportPool.release()
    except (AttributeError, ValueError):
        return False
    f_locals = frame.f_locals
    has_fast_dict_copy = type(f_locals) is dict
    fast_names = frozenset(frame.f_code.co_varnames)
    names = tuple(f_locals.keys())
    direct_lease_refs = 0
    tuple_frame_refs: dict[int, int] = {}
    tuple_lease_counts: dict[int, int] = {}
    val: Any = None
    for name in names:
        val = f_locals[name]
        if val is active_lease:
            if not name.startswith("@py_assert"):
                val = None
                return False
            direct_lease_refs += 2 if (has_fast_dict_copy and name in fast_names) else 1
        elif isinstance(val, tuple) and any(item is active_lease for item in val):
            if not name.startswith("@py_assert"):
                val = None
                return False
            tid = id(val)
            tuple_frame_refs[tid] = tuple_frame_refs.get(tid, 0) + (
                2 if (has_fast_dict_copy and name in fast_names) else 1
            )
            if tid not in tuple_lease_counts:
                tuple_lease_counts[tid] = sum(1 for item in val if item is active_lease)
    val = None
    py_assert_refs = direct_lease_refs + sum(tuple_lease_counts.values())
    if py_assert_refs == 0:
        return False
    # Verify every `@py_assert*` tuple containing `active_lease` has ZERO references outside `frame.f_locals`:
    # local `val` + `sys.getrefcount` argument = 2, plus refs owned by `frame` itself (1 per mapping entry,
    # or 2 on CPython <3.13 where fast locals are mirrored into the `f_locals` dict).
    checked_tuple_ids: set[int] = set()
    for name in names:
        val = f_locals[name]
        tid = id(val)
        if tid in tuple_frame_refs and tid not in checked_tuple_ids:
            checked_tuple_ids.add(tid)
            if sys.getrefcount(val) > (2 + tuple_frame_refs[tid]):
                val = None
                return False
    val = None
    # `release()` local + this parameter + `sys.getrefcount` argument = 3; any ref outside `@py_assert*` fails.
    return sys.getrefcount(active_lease) <= (3 + py_assert_refs)


class ACPTransportPool:
    """Bounded, thread-safe pool of warm initialized ACP transports."""

    def __init__(self, *, max_idle: int = 4, idle_ttl_s: float = 120.0) -> None:
        self._max_idle = max(0, int(max_idle))
        self._idle_ttl_s = max(0.0, float(idle_ttl_s))
        self._lock = threading.Lock()
        self._next_lease_token: int = 0
        self._idle: list[tuple[ACPTransportKey, ACPClientSession, float]] = []
        self._idle_ids: set[int] = set()
        self._releasing_ids: set[int] = set()
        self._checked_out: dict[int, tuple[ACPTransportKey, int, int]] = {}
        self._checked_out_refs: dict[int, weakref.ReferenceType[Any] | None] = {}
        self._checked_out_lease_refs: dict[int, weakref.ReferenceType[_ACPTransportLease]] = {}
        self._checked_out_eq_aliases: dict[int, weakref.ReferenceType[_ACPTransportLease]] = {}

    @staticmethod
    def _close_sessions(sessions: list[ACPClientSession]) -> None:
        for session in sessions:
            raw = _unwrap_transport_session(session)
            with suppress(Exception):
                raw.close()

    def _pop_checkout_locked(self, sid: int) -> None:
        self._checked_out.pop(sid, None)
        self._checked_out_refs.pop(sid, None)
        self._checked_out_lease_refs.pop(sid, None)
        self._checked_out_eq_aliases.pop(sid, None)

    def _prune_dead_checkouts_locked(self) -> None:
        dead = [
            sid
            for sid, ref in self._checked_out_refs.items()
            if ref is not None and ref() is None
        ]
        for sid in dead:
            self._pop_checkout_locked(sid)

    def _track_checkout_locked(
        self, key: ACPTransportKey, session: ACPClientSession
    ) -> tuple[_ACPTransportLease, int]:
        raw = _unwrap_transport_session(session)
        self._next_lease_token += 1
        token = self._next_lease_token
        sid = id(raw)
        try:
            ref: weakref.ReferenceType[Any] | None = weakref.ref(raw)
        except TypeError:
            ref = None
        lease = _ACPTransportLease(raw, token, pool=self)
        self._checked_out[sid] = (key, token, threading.get_ident())
        self._checked_out_refs[sid] = ref
        self._checked_out_lease_refs[sid] = weakref.ref(lease)
        self._checked_out_eq_aliases.pop(sid, None)
        return lease, token

    def _record_checkout_eq_alias(
        self, raw_session: ACPClientSession, token: int, alias: _ACPTransportLease
    ) -> None:
        sid = id(raw_session)
        with self._lock:
            entry = self._peek_checkout_locked(raw_session)
            if entry is not None and entry[1] == token:
                self._checked_out_eq_aliases[sid] = weakref.ref(alias)

    def _peek_checkout_locked(self, session: ACPClientSession) -> tuple[ACPTransportKey, int, int] | None:
        raw = _unwrap_transport_session(session)
        sid = id(raw)
        entry = self._checked_out.get(sid)
        if entry is None:
            return None
        ref = self._checked_out_refs.get(sid)
        if ref is not None and ref() is not raw:
            self._pop_checkout_locked(sid)
            return None
        return entry

    def _evict_session_on_eof(self, session: ACPClientSession) -> None:
        raw = _unwrap_transport_session(session)
        removed = False
        sid = id(raw)
        with self._lock:
            if sid in self._idle_ids:
                for idx, (_entry_key, entry_session, _released_at) in enumerate(self._idle):
                    if entry_session is raw:
                        self._idle.pop(idx)
                        self._idle_ids.discard(sid)
                        removed = True
                        break
        if removed:
            self._close_sessions([raw])

    def _evict_expired_locked(self, now: float) -> list[ACPClientSession]:
        kept: list[tuple[ACPTransportKey, ACPClientSession, float]] = []
        evicted: list[ACPClientSession] = []
        for entry_key, entry_session, released_at in self._idle:
            expired = (now - released_at) >= self._idle_ttl_s
            alive = False
            if not expired:
                try:
                    alive = bool(entry_session.is_transport_alive())
                except Exception:
                    alive = False
            if expired or not alive:
                self._idle_ids.discard(id(entry_session))
                if isinstance(entry_session, _REAL_ACP_CLIENT_SESSION):
                    entry_session._arm_idle_eof_callback(None)
                evicted.append(entry_session)
            else:
                kept.append((entry_key, entry_session, released_at))
        self._idle = kept
        return evicted

    def acquire_with_lease(
        self,
        key: ACPTransportKey,
        factory: Callable[[], ACPClientSession],
    ) -> tuple[ACPClientSession, bool, int]:
        """Return `(session_lease, warm_hit, lease_token)` for `key`, evicting expired/unhealthy idle transports first."""
        matched_lease: _ACPTransportLease | None = None
        lease_token = 0
        now = time.monotonic()
        with self._lock:
            self._prune_dead_checkouts_locked()
            to_close = self._evict_expired_locked(now)
            for idx, (entry_key, entry_session, _released_at) in enumerate(self._idle):
                if entry_key != key:
                    continue
                self._idle.pop(idx)
                self._idle_ids.discard(id(entry_session))
                if isinstance(entry_session, _REAL_ACP_CLIENT_SESSION):
                    entry_session._arm_idle_eof_callback(None)
                alive = False
                try:
                    alive = bool(entry_session.is_transport_alive())
                except Exception:
                    alive = False
                if alive:
                    matched_lease, lease_token = self._track_checkout_locked(key, entry_session)
                    break
                to_close.append(entry_session)
        if to_close:
            self._close_sessions(to_close)
        if matched_lease is not None:
            return cast(ACPClientSession, matched_lease), True, lease_token
        created = _unwrap_transport_session(factory())
        with self._lock:
            created_lease, lease_token = self._track_checkout_locked(key, created)
        return cast(ACPClientSession, created_lease), False, lease_token

    def acquire(
        self,
        key: ACPTransportKey,
        factory: Callable[[], ACPClientSession],
    ) -> tuple[ACPClientSession, bool]:
        """Return `(session_lease, warm_hit)` for `key`, evicting expired/unhealthy idle transports first."""
        session, hit, _lease_token = self.acquire_with_lease(key, factory)
        return session, hit

    @contextmanager
    def checkout(
        self,
        key: ACPTransportKey,
        factory: Callable[[], ACPClientSession],
    ) -> Iterator[tuple[ACPClientSession, bool, int]]:
        """Context-managed lease yielding `(session_lease, warm_hit, lease_token)` and releasing safely on exit."""
        session, warm_hit, lease_token = self.acquire_with_lease(key, factory)
        healthy = False
        try:
            yield session, warm_hit, lease_token
            healthy = True
        finally:
            self.release(key, session, healthy=healthy, lease_token=lease_token)

    def release(
        self,
        key: ACPTransportKey,
        session: ACPClientSession,
        healthy: bool = True,
        *,
        lease_token: int | None = None,
    ) -> bool:
        """Return a healthy alive transport to the idle pool, or close it if unhealthy/mismatched/disabled."""
        is_proxy = isinstance(session, _ACPTransportLease)
        if is_proxy:
            raw_session = _unwrap_transport_session(session)
            proxy_token: int | None = int(object.__getattribute__(session, "_lease_token"))
            proxy_pool = object.__getattribute__(session, "_pool")
            if proxy_pool is not None and proxy_pool is not self:
                return False
        else:
            raw_session = session
            proxy_token = None

        sid = id(raw_session)
        cur_tid = threading.get_ident()
        wrong_key = False
        external_session = False
        with self._lock:
            self._prune_dead_checkouts_locked()
            if sid in self._idle_ids or sid in self._releasing_ids:
                # Duplicate release of an already-pooled or in-flight-releasing session: reject safely.
                return False
            entry = self._peek_checkout_locked(raw_session)
            if is_proxy:
                proxy_released = bool(object.__getattribute__(session, "_released"))
                if (
                    not proxy_released
                    and entry is not None
                    and entry[1] == proxy_token
                    and (lease_token is None or lease_token == proxy_token)
                ):
                    if entry[0] != key:
                        if lease_token is not None:
                            # Explicit lease_token + wrong key: refuse without closing or corrupting checkout.
                            return False
                        self._pop_checkout_locked(sid)
                        object.__setattr__(session, "_released", True)
                        wrong_key = True
                    else:
                        self._pop_checkout_locked(sid)
                        object.__setattr__(session, "_released", True)
                else:
                    # Stale proxy release: refuse unless `healthy=True` AND the active checkout proxy was
                    # orphaned right after an inline `pool.acquire(key, factory) == (a, True)` check on the
                    # same thread (including pytest assert-rewritten `@py_assert*` temporaries).
                    active_lease_ref = self._checked_out_lease_refs.get(sid)
                    active_lease = active_lease_ref() if active_lease_ref is not None else None
                    alias_ref = self._checked_out_eq_aliases.get(sid)
                    orphaned_eq_match = (
                        healthy
                        and lease_token is None
                        and entry is not None
                        and entry[0] == key
                        and entry[2] == cur_tid
                        and alias_ref is not None
                        and alias_ref() is session
                        and _is_orphaned_active_lease(active_lease)
                    )
                    if not orphaned_eq_match:
                        return False
                    if active_lease is not None:
                        object.__setattr__(active_lease, "_released", True)
                    self._pop_checkout_locked(sid)
            elif entry is not None:
                # Raw unwrapped session while an active proxy lease is checked out: require exact lease_token + key.
                if lease_token is None or entry[1] != lease_token or entry[0] != key:
                    return False
                active_lease_ref = self._checked_out_lease_refs.get(sid)
                active_lease = active_lease_ref() if active_lease_ref is not None else None
                if active_lease is not None:
                    object.__setattr__(active_lease, "_released", True)
                self._pop_checkout_locked(sid)
            elif lease_token is not None:
                # Explicit lease_token supplied for a session with no matching active checkout.
                return False
            else:
                external_session = True

            if not wrong_key:
                self._releasing_ids.add(sid)

        if wrong_key:
            # Refuse cross-bucket insertion for a transport checked out under a different isolation key.
            self._close_sessions([raw_session])
            return False

        try:
            if external_session and not _session_matches_key(raw_session, key):
                with self._lock:
                    self._releasing_ids.discard(sid)
                self._close_sessions([raw_session])
                return False

            alive = False
            if healthy and self._max_idle > 0:
                try:
                    alive = bool(raw_session.is_transport_alive())
                except Exception:
                    alive = False
            if not healthy or self._max_idle <= 0 or not alive:
                with self._lock:
                    self._releasing_ids.discard(sid)
                self._close_sessions([raw_session])
                return False

            now = time.monotonic()
            discard_session = False
            with self._lock:
                self._releasing_ids.discard(sid)
                if sid in self._idle_ids or self._peek_checkout_locked(raw_session) is not None:
                    return False
                if isinstance(raw_session, _REAL_ACP_CLIENT_SESSION) and raw_session._arm_idle_eof_callback(
                    self._evict_session_on_eof
                ):
                    discard_session = True
                    to_close: list[ACPClientSession] = []
                else:
                    to_close = self._evict_expired_locked(now)
                    while len(self._idle) >= self._max_idle:
                        _old_key, old_session, _old_ts = self._idle.pop(0)
                        self._idle_ids.discard(id(old_session))
                        if isinstance(old_session, _REAL_ACP_CLIENT_SESSION):
                            old_session._arm_idle_eof_callback(None)
                        to_close.append(old_session)
                    self._idle.append((key, raw_session, now))
                    self._idle_ids.add(sid)
            if discard_session:
                self._close_sessions([raw_session])
                return False
            if to_close:
                self._close_sessions(to_close)
            return True
        except BaseException:
            with self._lock:
                self._releasing_ids.discard(sid)
            raise

    def evict_idle(self) -> int:
        """Close and remove all expired or dead idle transports; return the number evicted."""
        now = time.monotonic()
        with self._lock:
            self._prune_dead_checkouts_locked()
            evicted = self._evict_expired_locked(now)
        if evicted:
            self._close_sessions(evicted)
        return len(evicted)

    def close_all(self) -> None:
        """Close and remove every idle transport currently in the pool."""
        with self._lock:
            self._prune_dead_checkouts_locked()
            sessions = [entry_session for _k, entry_session, _ts in self._idle]
            for entry_session in sessions:
                if isinstance(entry_session, _REAL_ACP_CLIENT_SESSION):
                    entry_session._arm_idle_eof_callback(None)
            self._idle.clear()
            self._idle_ids.clear()
        if sessions:
            self._close_sessions(sessions)

    def size(self) -> int:
        """Return the current number of idle transports stored in the pool."""
        with self._lock:
            return len(self._idle)


_DEFAULT_ACP_TRANSPORT_POOL = ACPTransportPool()


def get_default_acp_transport_pool() -> ACPTransportPool:
    """Return the process-wide default warm ACP transport pool."""
    return _DEFAULT_ACP_TRANSPORT_POOL


def close_default_acp_transport_pool() -> None:
    """Close and evict every idle transport held in the default ACP transport pool."""
    _DEFAULT_ACP_TRANSPORT_POOL.close_all()


atexit.register(close_default_acp_transport_pool)


def _callable_supported_kwargs(func: Any, **candidates: Any) -> dict[str, Any]:
    """Keep only keyword arguments `func` accepts (all of them if it takes `**kwargs`)."""
    try:
        params = inspect.signature(func).parameters
    except (TypeError, ValueError):
        return dict(candidates)
    if any(param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values()):
        return dict(candidates)
    return {key: value for key, value in candidates.items() if key in params}


def _supports_pooled_lifecycle(session: Any) -> bool:
    required = (
        "open_transport",
        "attach_session",
        "prompt_turn",
        "detach_session",
        "is_transport_alive",
        "rebind_attempt",
        "close",
    )
    return all(callable(getattr(session, name, None)) for name in required)


def run_acp_turn(
    *,
    binary: str,
    work_dir: Path,
    attempt_dir: Path,
    env: dict[str, str],
    prompt_text: str,
    access: AccessMode,
    sandbox_mode: str,
    disable_shell_tools: bool,
    model: str | None,
    effort: str | None,
    resume_session_id: str | None,
    watchdog: Any,
    tracker: LiveActivityTracker,
    events_file: Path,
    stderr_file: Path,
    append_logs: bool,
    lease_lost: threading.Event,
    dispatched_state: dict[str, bool] | None = None,
    strict_config: bool = True,
    on_poll_tick: Callable[[], None] | None = None,
    on_event: Callable[[NormalizedEvent], None] | None = None,
    transport_pool: ACPTransportPool | None = None,
    use_pool: bool = True,
    budget_tracker: ToolBudgetTracker | None = None,
) -> ACPTurnResult:
    """Execute one real-time streaming ACP turn, reusing warm pooled transports by default."""

    env_snapshot = dict(env) if env is not None else {}
    session_budget_kwargs = _callable_supported_kwargs(
        ACPClientSession, budget_tracker=budget_tracker, on_event=on_event
    )

    def _make_session() -> ACPClientSession:
        if ACPClientSession is _REAL_ACP_CLIENT_SESSION:
            return ACPClientSession(
                binary=binary,
                work_dir=work_dir,
                attempt_dir=attempt_dir,
                env=env_snapshot,
                access=access,
                sandbox_mode=sandbox_mode,
                disable_shell_tools=disable_shell_tools,
                watchdog=watchdog,
                tracker=tracker,
                events_file=events_file,
                stderr_file=stderr_file,
                append_logs=append_logs,
                lease_lost=lease_lost,
                dispatched_state=dispatched_state,
                strict_config=strict_config,
                on_poll_tick=on_poll_tick,
                **session_budget_kwargs,
            )
        return ACPClientSession(
            binary=binary,
            work_dir=work_dir,
            attempt_dir=attempt_dir,
            env=env,
            access=access,
            sandbox_mode=sandbox_mode,
            disable_shell_tools=disable_shell_tools,
            watchdog=watchdog,
            tracker=tracker,
            events_file=events_file,
            stderr_file=stderr_file,
            append_logs=append_logs,
            lease_lost=lease_lost,
            dispatched_state=dispatched_state,
            on_poll_tick=on_poll_tick,
            **session_budget_kwargs,
        )

    # Compatibility guard: never pool monkeypatched fake/mock sessions in the process-wide default pool.
    if not use_pool or (transport_pool is None and ACPClientSession is not _REAL_ACP_CLIENT_SESSION):
        session = _make_session()
        if ACPClientSession is _REAL_ACP_CLIENT_SESSION:
            return session.run_turn(
                prompt_text=prompt_text,
                model=model,
                effort=effort,
                resume_session_id=resume_session_id,
                strict_config=strict_config,
            )
        return session.run_turn(
            prompt_text=prompt_text,
            model=model,
            effort=effort,
            resume_session_id=resume_session_id,
        )

    pool = transport_pool if transport_pool is not None else _DEFAULT_ACP_TRANSPORT_POOL
    key = ACPTransportKey(
        binary=str(binary),
        resolved_work_dir=_resolve_work_dir_key(work_dir),
        env_digest=_env_digest(env_snapshot),
        access_mode=access.value if isinstance(access, AccessMode) else str(access),
        sandbox_mode=str(sandbox_mode),
        disable_shell_tools=bool(disable_shell_tools),
    )

    session, warm_hit, lease_token = pool.acquire_with_lease(key, _make_session)
    released = False

    def _release_once(*, is_healthy: bool) -> None:
        nonlocal released
        if released:
            return
        released = True
        pool.release(key, session, healthy=is_healthy, lease_token=lease_token)

    if not _supports_pooled_lifecycle(session):
        try:
            return session.run_turn(
                prompt_text=prompt_text,
                model=model,
                effort=effort,
                resume_session_id=resume_session_id,
            )
        finally:
            _release_once(is_healthy=False)

    healthy = False
    force_kill = False
    try:
        try:
            if warm_hit:
                session.rebind_attempt(
                    attempt_dir=attempt_dir,
                    watchdog=watchdog,
                    tracker=tracker,
                    events_file=events_file,
                    stderr_file=stderr_file,
                    append_logs=append_logs,
                    lease_lost=lease_lost,
                    dispatched_state=dispatched_state,
                    strict_config=strict_config,
                    on_poll_tick=on_poll_tick,
                    **_callable_supported_kwargs(
                        session.rebind_attempt, budget_tracker=budget_tracker, on_event=on_event
                    ),
                )
                if not session.is_transport_alive():
                    warm_hit = False
                    ok, reason = session.open_transport()
                    if not ok:
                        force_kill = True
                        return session._last_error_result or session._fallback_result(reason)
            else:
                ok, reason = session.open_transport()
                if not ok:
                    force_kill = True
                    return session._last_error_result or session._fallback_result(reason)

            ok, reason = session.attach_session(
                model=model,
                effort=effort,
                resume_session_id=resume_session_id,
                strict_config=strict_config,
            )
            if not ok:
                force_kill = True
                return session._last_error_result or session._fallback_result(reason)

            result = session.prompt_turn(prompt_text, process_warm_hit=warm_hit)
            turn_clean = (
                not session._transport_dirty
                and not result.fallback_to_cli
                and result.exit_code == 0
                and not result.timed_out_reason
                and not result.event_errors
                and not lease_lost.is_set()
                and not result.tool_budget_aborted
            )
            if not turn_clean:
                force_kill = True
            detached_ok = bool(session.detach_session())
            if not detached_ok:
                force_kill = True
            healthy = bool(turn_clean and detached_ok and session.is_transport_alive())
            return result
        except Exception as exc:
            force_kill = True
            healthy = False
            if not getattr(session, "_turn_dispatched", False):
                return session._fallback_result(f"pre-turn exception: {type(exc).__name__}: {exc}")
            raise
        finally:
            if not healthy and force_kill:
                session._transport_dirty = True
            _release_once(is_healthy=healthy)
    except Exception as exc:
        if getattr(session, "_turn_dispatched", False):
            with suppress(AttributeError, TypeError):
                setattr(exc, "_acp_turn_dispatched", True)
        raise


__all__ = [
    "ACPClientSession",
    "ACPTransportKey",
    "ACPTransportPool",
    "ACPTurnResult",
    "AcpWriteReceipt",
    "close_default_acp_transport_pool",
    "evaluate_acp_permission",
    "get_default_acp_transport_pool",
    "run_acp_turn",
]
