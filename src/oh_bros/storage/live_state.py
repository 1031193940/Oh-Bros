"""Bounded, best-effort UI telemetry for a single worker attempt."""

from __future__ import annotations

import json
import re
import threading
from collections import deque
from collections.abc import Iterator
from contextlib import suppress
from pathlib import Path
from time import monotonic
from typing import Any

from oh_bros.contracts import NormalizedEvent, utc_now_iso
from oh_bros.storage.artifacts import write_text_atomic

LIVE_STATE_FILENAME = "live_state.json"
LIVE_EVENTS_FILENAME = "live_events.jsonl"
LIVENESS_SAMPLES_FILENAME = "liveness_samples.jsonl"
_EVENT_LIMIT = 500
_LIVENESS_SAMPLES_MAX_LINES = 512
_LIVENESS_SAMPLES_KEEP_LINES = 256
_LIVENESS_SAMPLES_MAX_BYTES = 262_144
_SECRET = re.compile(
    r"""\bauthorization["']?\s*[:=][^\r\n]*"""
    r"""|(?<=://)[^/\s:@"']+:[^/\s"']+(?=@)"""  # URL userinfo (basic-auth) credentials
    r"""|\b(?:sk-|AKIA|AIza|gh[pousr]_|github_pat_|xox[baprs]-)[\w-]+"""
    r"""|(?:(?<![\w-])["']?[\w-]*(?:api[-_]?key|token|password|secret)["']?\s*[:=]\s*"""
    r"""|(?:\bbearer|\bx-api-key|--(?:api[-_]?key|token|password|secret))[ \t]+)"""
    r"""(?:bearer[ \t]+)?(?:"(?:\\.|[^"\\])*(?:"|$)|'(?:\\.|[^'\\])*(?:'|$)|[^\s,;&"']+)""", re.I,
)
_SENSITIVE_KEY_RE = re.compile(
    r"(?i)(?:api[_-]?key|auth(?:orization)?|token|secret|password|passwd|credential)"
)
_FILE = re.compile(r"(?<![\w./\\-])(?:[a-zA-Z]:)?[\w./\\-]*[\w-]\.[a-zA-Z]\w{0,10}\b")
_PATH_KEYS = {"path", "paths", "file", "files", "file_path", "filepath", "filename", "file_name"}
_SHELL = {"shell", "command_execution", "bash", "pwsh", "exec_command", "powershell"}


def redact_sensitive_text(text: str) -> str:
    return _SECRET.sub("[REDACTED]", text)


def _redact_liveness_value(value: Any, depth: int = 0) -> Any:
    if depth > 8:
        return None
    if isinstance(value, str):
        return redact_sensitive_text(value)
    if isinstance(value, dict):
        redacted: dict[str, Any] = {}
        for key, child in value.items():
            name = str(key)
            safe_key = redact_sensitive_text(name)
            if (
                _SENSITIVE_KEY_RE.search(name)
                and child is not None
                and not isinstance(child, (bool, dict, list, tuple))
                and str(child).strip()
            ):
                # Key names such as `authorization` are not caught by `_SECRET` on their own,
                # so redact their scalar values here instead of serializing the raw secret.
                redacted[safe_key] = "[REDACTED]"
            else:
                # Containers still recurse so nested sensitive keys are redacted too.
                redacted[safe_key] = _redact_liveness_value(child, depth + 1)
        return redacted
    if isinstance(value, (list, tuple)):
        return [_redact_liveness_value(child, depth + 1) for child in value]
    if value is None or isinstance(value, (int, float, bool)):
        return value
    # Never defer to `json.dumps(default=str)`: that would serialize unredacted `__str__` output.
    return redact_sensitive_text(str(value))


def _excerpt(text: str, limit: int) -> str:
    return " ".join(redact_sensitive_text(text[:8192]).split())[:limit]


def _tool_fields(value: Any, key: str = "", depth: int = 0) -> Iterator[tuple[str, str]]:
    """Project display fields from Codex items, Claude content blocks and DSH tool payloads."""
    if depth > 8:
        return
    if isinstance(value, dict):
        for name, child in value.items():
            name = name.lower()
            if name in _PATH_KEYS or name in {
                "item", "message", "content", "tool", "tool_input", "input", "arguments", "args", "parameters",
                "changes", "command", "cmd", "output", "result", "aggregated_output",
            }:
                yield from _tool_fields(child, name, depth + 1)
    elif isinstance(value, list):
        if key in {"cmd", "command", "args", "arguments", "input"} and all(isinstance(arg, str) for arg in value[:50]):
            command = " ".join(arg[:8192] for arg in value[:50])[:8192]
            secret = _SECRET.search(command)
            yield key, command[:secret.start()] + "[REDACTED]" if secret else command
        else:
            for child in value[:50]:
                yield from _tool_fields(child, key, depth + 1)
    elif isinstance(value, str) and key in {"input", "arguments", "args"} and value[:8192].lstrip().startswith("{"):
        with suppress(ValueError, RecursionError):
            yield from _tool_fields(json.loads(value[:8192]), key, depth + 1)
    elif isinstance(value, str) and key in _PATH_KEYS | {"command", "cmd", "args", "arguments", "input", "output", "result", "aggregated_output"}:
        yield key, redact_sensitive_text(value[:8192])


class LiveActivityTracker:
    def __init__(self, attempt_dir: Path, *, run_id: str, task_id: str, attempt: int, agent_id: str,
                 family: str, model: str | None = None, effort: str | None = None, tier: str | None = None,
                 throttle_s: float = 0.25) -> None:
        self._dir = attempt_dir
        self._lock = threading.Lock()
        self._start = monotonic()
        self._throttle = throttle_s
        self._last_flush = float("-inf")
        self._lines = 0
        self._tools: dict[str, dict[str, Any]] = {}
        now = utc_now_iso()
        self._state: dict[str, Any] = {
            "run_id": run_id, "task_id": task_id, "attempt": attempt, "agent_id": agent_id,
            "family": family, "model": model, "effort": effort, "tier": tier, "phase": "claiming",
            "activity": "Claiming attempt", "active_tools": [], "tool_use_count": 0, "event_count": 0,
            "error_count": 0, "last_event_seq": 0, "last_event_at": None, "started_at": now, "updated_at": now,
            "elapsed_s": 0.0, "pid": None, "sandbox_mode": None, "worktree_path": None, "files_preview": [],
            "liveness": None, "thinking_events": 0, "thinking_chars": 0,
        }
        self._seen_tool_call_ids: set[str] = set()
        for key, value in self._state.items():
            if isinstance(value, str):
                self._state[key] = redact_sensitive_text(value)
        with suppress(OSError, ValueError):
            self._dir.mkdir(parents=True, exist_ok=True)
        self._flush()

    def _flush(self) -> None:
        with suppress(OSError, ValueError):
            write_text_atomic(self._dir / LIVE_STATE_FILENAME, json.dumps(self._state, ensure_ascii=False))
            self._last_flush = monotonic()

    def _emit(self, kind: str, summary: str, detail: str = "", *, tool: str | None = None,
              call_id: str | None = None, exit_code: int | None = None) -> None:
        state = self._state
        now = utc_now_iso()
        state["event_count"] += 1
        state.update(last_event_at=now, updated_at=now,
                     elapsed_s=round(monotonic() - self._start, 2), active_tools=list(self._tools.values()))
        event = dict(seq=state["event_count"], ts=now, kind=kind, phase=state["phase"], tool=tool,
                     call_id=call_id, exit_code=exit_code, summary=summary[:160], detail=detail[:500])
        # Reserve room for verification and the terminal phase without rewriting history.
        reserve = {"finished": 0, "verifying": 1}.get(state["phase"], 2)
        if self._lines < _EVENT_LIMIT - reserve:
            with suppress(OSError, ValueError):
                with (self._dir / LIVE_EVENTS_FILENAME).open("a", encoding="utf-8") as stream:
                    stream.write(json.dumps(event) + "\n")
                state["last_event_seq"] = event["seq"]
                self._lines += 1
        if kind in {"phase", "tool_start", "tool_end", "error"} or monotonic() - self._last_flush >= self._throttle:
            self._flush()

    def set_phase(self, phase: str, activity: str, *, pid: int | None = None, sandbox_mode: str | None = None,
                  worktree_path: str | None = None) -> None:
        with self._lock:
            if self._state["phase"] == "finished":
                return
            self._state.update(phase=redact_sensitive_text(phase), activity=_excerpt(activity, 160))
            for key, value in (("pid", pid), ("sandbox_mode", sandbox_mode), ("worktree_path", worktree_path)):
                if value is not None:
                    self._state[key] = redact_sensitive_text(value) if isinstance(value, str) else value
            self._emit("phase", self._state["activity"])

    def _add_file(self, path: str) -> None:
        preview = self._state["files_preview"]
        if path and path not in preview and len(preview) < 50:
            preview.append(path)

    def reset_tool_dedupe(self) -> None:
        with self._lock:
            self._seen_tool_call_ids.clear()

    def record_event(self, ev: NormalizedEvent, *, tool_name_fallback: str | None = None) -> None:
        kind = "message" if ev.kind == "final" else ev.kind
        if kind == "thinking_delta":
            with self._lock:
                state = self._state
                if state["phase"] == "finished":
                    return
                text = ev.text or ""
                state["thinking_events"] = int(state.get("thinking_events") or 0) + 1
                state["thinking_chars"] = int(state.get("thinking_chars") or 0) + len(text)
                state["updated_at"] = utc_now_iso()
                state["elapsed_s"] = round(monotonic() - self._start, 2)
                if state["phase"] in {"claiming", "running"}:
                    state["activity"] = "Thinking"
                if monotonic() - self._last_flush >= self._throttle:
                    self._flush()
            return
        if kind not in {"tool_start", "tool_end", "message", "error", "warning"}:
            return
        with self._lock:
            state = self._state
            if state["phase"] == "finished":
                return
            text = redact_sensitive_text((ev.text or "")[:8192])
            detail = " ".join(text.split())[:500]
            name = _excerpt(ev.tool_name or tool_name_fallback or "", 100)
            call_id = _excerpt(ev.call_id, 100) if ev.call_id else None
            if kind in {"tool_start", "tool_end"}:
                key = ev.call_id or name
                previous = self._tools.pop(key, {})
                name = name or previous.get("name", "tool")
                for field, value in _tool_fields(ev.raw):
                    if field in _PATH_KEYS:
                        self._add_file(value[:500])
                    else:
                        for match in _FILE.finditer(value[:8192]):
                            self._add_file(match[0])
                    detail = detail or " ".join(value.split())[:500]
                for match in _FILE.finditer(text):
                    self._add_file(match[0])
                if kind == "tool_start":
                    raw_call_id = ev.call_id if isinstance(ev.call_id, str) and ev.call_id else None
                    if raw_call_id is None or raw_call_id not in self._seen_tool_call_ids:
                        if raw_call_id is not None:
                            self._seen_tool_call_ids.add(raw_call_id)
                        state["tool_use_count"] += 1
                    self._tools[key] = dict(call_id=call_id, name=name, detail=detail, started_at=utc_now_iso())
                    if len(self._tools) > 20:
                        del self._tools[next(iter(self._tools))]
            if kind == "error":
                state["error_count"] += 1
            if state["phase"] in {"claiming", "running"}:
                state["activity"] = "Thinking"
                if self._tools:
                    active = next(reversed(self._tools.values()))
                    action = "Running shell" if active["name"].lower() in _SHELL else f"Using {active['name']}"
                    state["activity"] = f"{action}: {active['detail']}"[:160].rstrip(": ")
            summary = f"{name}: {detail}" if name else detail or ev.kind
            self._emit(kind, summary, detail, tool=name or None, call_id=call_id, exit_code=ev.exit_code)

    def update_liveness(self, liveness: dict[str, Any], *, force_flush: bool = False) -> None:
        """Persist stratified liveness telemetry in `live_state.json` without emitting a stream event."""
        with self._lock:
            if self._state["phase"] == "finished":
                return
            # Recursively redact nested dicts/lists (e.g. `liveness.telemetry`) before persisting.
            self._state["liveness"] = _redact_liveness_value(liveness)
            self._state["updated_at"] = utc_now_iso()
            self._state["elapsed_s"] = round(monotonic() - self._start, 2)
            if force_flush or monotonic() - self._last_flush >= self._throttle:
                self._flush()

    def finish(self, *, state: str, summary: str = "", files: list[str] | None = None) -> None:
        with self._lock:
            if self._state["phase"] == "finished":
                return
            self._tools.clear()
            for path in files or ():
                self._add_file(redact_sensitive_text(path))
            detail = _excerpt(summary, 500)
            activity = _excerpt(f"{state}: {detail}".rstrip(": "), 160)
            self._state.update(phase="finished", activity=activity)
            self._emit("phase", activity, detail)

    def _trim_liveness_samples(self, path: Path) -> None:
        try:
            text = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return
        lines = text.splitlines()
        # Hysteresis: only rewrite once the window crosses the hard ceiling, then trim well below
        # it so appends 257..512 do not rewrite the whole file on every single sample.
        if len(lines) <= _LIVENESS_SAMPLES_MAX_LINES and len(text.encode("utf-8")) <= _LIVENESS_SAMPLES_MAX_BYTES:
            return
        keep = lines[-_LIVENESS_SAMPLES_KEEP_LINES:]
        # Always retain at least the newest row, even when that single row exceeds the byte budget.
        while len(keep) > 1 and len(("\n".join(keep) + "\n").encode("utf-8")) > _LIVENESS_SAMPLES_MAX_BYTES:
            keep.pop(0)
        payload = "\n".join(keep)
        if payload:
            payload += "\n"
        with suppress(OSError, ValueError):
            write_text_atomic(path, payload)

    def record_liveness_sample(self, sample_row: dict[str, Any]) -> None:
        """Append one redacted sample to the bounded append-only liveness window."""
        try:
            row = _redact_liveness_value(sample_row)
            line = json.dumps(row, ensure_ascii=False, separators=(",", ":"))
            # Defense-in-depth: re-scan the final serialized line. Keep the already-redacted
            # serialization when the scan would consume JSON syntax (e.g. a bare `authorization`
            # key), which would otherwise leave an unparseable JSONL row.
            scanned = redact_sensitive_text(line)
            with suppress(ValueError):
                json.loads(scanned)
                line = scanned
        except (TypeError, ValueError):
            return
        with self._lock:
            with suppress(OSError, ValueError):
                self._dir.mkdir(parents=True, exist_ok=True)
                path = self._dir / LIVENESS_SAMPLES_FILENAME
                with path.open("a", encoding="utf-8", newline="\n") as stream:
                    stream.write(line + "\n")
                self._trim_liveness_samples(path)


def read_live_state(attempt_dir: Path) -> dict[str, Any] | None:
    with suppress(OSError, ValueError, RecursionError):
        state = json.loads((attempt_dir / LIVE_STATE_FILENAME).read_text(encoding="utf-8"))
        if isinstance(state, dict):
            return state
    return None


def read_live_events(attempt_dir: Path, *, since_seq: int = 0, limit: int = 100) -> list[dict[str, Any]]:
    if limit <= 0:
        return []
    events: deque[dict[str, Any]] = deque(maxlen=min(limit, _EVENT_LIMIT))
    with suppress(OSError, ValueError):
        with (attempt_dir / LIVE_EVENTS_FILENAME).open("rb") as stream:
            for line in stream:
                with suppress(ValueError, RecursionError):
                    event = json.loads(line)
                    if isinstance(event, dict) and type(event.get("seq")) is int and event["seq"] > since_seq:
                        events.append(event)
    return list(events)


def read_liveness_samples(attempt_dir: Path, *, limit: int = 200) -> list[dict[str, Any]]:
    """Return up to the latest `limit` valid JSON object rows from the append-only sample window."""
    if limit <= 0:
        return []
    rows: deque[dict[str, Any]] = deque(maxlen=limit)
    with suppress(OSError, ValueError):
        with (attempt_dir / LIVENESS_SAMPLES_FILENAME).open("rb") as stream:
            for line in stream:
                with suppress(ValueError, RecursionError):
                    row = json.loads(line)
                    if isinstance(row, dict):
                        rows.append(row)
    return list(rows)
