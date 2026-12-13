"""Kimi Code print-mode adapter for newline-delimited stream-json events."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

from oh_bros.adapters.base import AccessAwareSessionStreamAdapter, InvocationSpec, NormalizedEvent, apply_safe_env_overrides
from oh_bros.contracts import AccessMode, AgentRecord, TaskBrief
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED


def _extract_text_content(content: Any) -> str | None:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "\n".join(
            block["text"] for block in content
            if isinstance(block, dict) and block.get("type") == "text" and isinstance(block.get("text"), str)
        ) or None
    return None


_ERROR_TYPES = ("error", "turn.failed", "session.error")
_TERMINAL_QUOTA_RE = re.compile(
    r"insufficient[_\s-]*balance\b|insufficient[_\s-]?quota\b|quota[_\s-]+exceeded|"
    r"\b402\b|"
    r"resource[_\s-]exhausted.{0,64}\b(?:balance|quota|credit|billing)\b|"
    r"\b(?:balance|quota|credit|billing)\b.{0,64}resource[_\s-]exhausted",
    re.IGNORECASE,
)
_BARE_RATE_LIMIT_RE = re.compile(r"resource[_\s-]exhausted", re.IGNORECASE)


def _error_event_text(obj: dict[str, Any], *, allow_bare_rate_limit: bool = True) -> str | None:
    """Return the error text for a JSONL error frame, else None."""
    ev_type = obj.get("type")
    error = obj.get("error")

    pieces: list[str] = []

    def _append(value: str) -> None:
        text = value.strip()
        if text and text not in pieces:
            pieces.append(text)

    if isinstance(error, dict):
        for key in ("code", "type"):
            value = error.get(key)
            if value is not None:
                _append(str(value))
        err_msg = error.get("message")
        if isinstance(err_msg, str) and err_msg.strip():
            _append(err_msg)
    elif isinstance(error, str) and error.strip():
        _append(error)
    for key in ("code", "reason", "message"):
        value = obj.get(key)
        # Top-level `code` mirrors nested `error.code`: accept non-bool ints as well as strings.
        if key == "code" and isinstance(value, int) and not isinstance(value, bool):
            value = str(value)
        if isinstance(value, str):
            _append(value)

    is_error_type = isinstance(ev_type, str) and ev_type in _ERROR_TYPES
    if not is_error_type and not error:
        text = " ".join(pieces)
        if not pieces or not (
            _TERMINAL_QUOTA_RE.search(text)
            or (allow_bare_rate_limit and _BARE_RATE_LIMIT_RE.search(text))
        ):
            return None

    if pieces:
        return ": ".join(pieces)
    return str(ev_type) if is_error_type else "error"


def _write_agent_file(attempt_dir: Path, access: AccessMode, *, block_shell: bool) -> Path:
    readonly = access == AccessMode.READ_ONLY
    filename = "kimi_readonly_agent.md" if readonly else "kimi_write_agent.md"
    agent_name = "oh-bros-readonly" if readonly else "oh-bros-write"
    description = "Oh-Bros managed read-only worker" if readonly else "Oh-Bros managed write worker"
    path = attempt_dir / filename
    front = ["---", f"name: {agent_name}", f"description: {description}"]
    disallowed = ["AskUserQuestion", "mcp__*"]
    if readonly:
        front.append("tools: [Read, Glob, Grep]")
        disallowed += ["Write", "Edit", "WebFetch", "WebSearch", "FetchURL", "Agent", "Task"]
    if readonly or block_shell:
        disallowed += ["Bash", "Shell"]
    front.extend([f"disallowedTools: {json.dumps(disallowed)}", "subagents: []", "---", "${base_prompt}"])
    path.write_text("\n".join(front) + "\n", encoding="utf-8")
    return path


class KimiCodeAdapter(AccessAwareSessionStreamAdapter):
    agent_id = "kimi-code"
    buffers_tool_start = True

    def build_env(
        self,
        *,
        agent: AgentRecord,
        effort: str | None,
        env_overrides: dict[str, str] | None = None,
    ) -> dict[str, str]:
        env = apply_safe_env_overrides(
            os.environ.copy(),
            env_overrides,
            strip_inherited_auth=agent.account_fingerprint != "default",
            adapter_kind=self.agent_id,
        )
        env.update({
            "KIMI_CODE_NO_AUTO_UPDATE": "1", "KIMI_DISABLE_TELEMETRY": "1", "KIMI_CODE_TRUST_WORKSPACE": "1",
            "KIMI_CODE_INFINITE_RETRY": "0", "KIMI_CODE_LLM_HEADERS_TIMEOUT_MS": "120000",
            "KIMI_MCP_STARTUP_WAIT_MS": "300000", "KIMI_CODE_BACKGROUND_PRINT_BACKGROUND_MODE": "exit",
        })
        if effort and effort != "default":
            env["KIMI_MODEL_THINKING_EFFORT"] = effort
        return env

    def build_invocation(
        self,
        *,
        agent: AgentRecord,
        brief: TaskBrief,
        prompt_text: str,
        cwd: Path,
        attempt_dir: Path,
        model: str | None,
        effort: str | None,
        resume_session_id: str | None,
        fallback_write_sandbox: bool,
        provider: str | None = None,
        env_overrides: dict[str, str] | None = None,
        sandbox_mode: str = SANDBOX_NATIVE,
        disable_shell_tools: bool = False,
        resume_access: AccessMode | None = None,
    ) -> InvocationSpec:
        assert agent.selected_binary, "kimi-code binary missing"
        argv = [agent.selected_binary]
        if resume_session_id:
            if resume_access == AccessMode.WRITE and brief.access == AccessMode.READ_ONLY:
                raise ValueError("A Kimi write session cannot resume with read-only access.")
            argv.extend(["-S", resume_session_id])

        extra = []
        if len(prompt_text) > 12_000:
            prompt_dir = (attempt_dir / "prompt_in").absolute()
            prompt_dir.mkdir(exist_ok=True)
            path = prompt_dir / "task_prompt.md"
            path.write_text(prompt_text, encoding="utf-8", newline="")
            extra.extend(["--add-dir", str(prompt_dir)])
            location = path.as_posix()
            if len(location) > 400:
                location = "prompt_in/task_prompt.md in the directory provided by --add-dir"
            prompt_text = f"Use Read to read {location} and follow the task instructions there."
        argv.extend(["-p", prompt_text, "--output-format", "stream-json", *extra])
        if not resume_session_id:
            path = _write_agent_file(
                attempt_dir, brief.access, block_shell=disable_shell_tools or sandbox_mode != SANDBOX_WORKTREE_UNCONFINED,
            )
            argv.extend(["--agent-file", str(path)])
        if model and model != "default":
            argv.extend(["--model", model])
        env = self.build_env(agent=agent, effort=effort, env_overrides=env_overrides)
        return InvocationSpec(argv=argv, cwd=cwd, env=env, stdin_bytes=b"")

    def parse_event_line(self, line: str) -> NormalizedEvent | list[NormalizedEvent] | None:
        try:
            obj = json.loads(line)
        except (ValueError, RecursionError):
            return None
        if not isinstance(obj, dict):
            return None
        role = obj.get("role")
        ev_type = obj.get("type")
        if role == "meta" and ev_type == "turn.step.retrying":
            # Transient retrying `resource_exhausted` stays a warning: only terminal quota phrases escalate.
            retrying_text = _error_event_text(obj, allow_bare_rate_limit=False)
            if retrying_text is not None and _TERMINAL_QUOTA_RE.search(retrying_text):
                return NormalizedEvent(kind="error", text=retrying_text, raw=obj)
            return NormalizedEvent(kind="warning", raw=obj)
        if (isinstance(ev_type, str) and ev_type in _ERROR_TYPES) or (
            bool(obj.get("error")) and role != "tool"
        ):
            # An assistant frame carrying an `error` object is a failure, not a normal message.
            error_text = _error_event_text(obj)
            fallback = ev_type if isinstance(ev_type, str) else "error"
            return NormalizedEvent(kind="error", text=error_text or fallback, raw=obj)
        text = _extract_text_content(obj.get("content"))
        if role == "assistant":
            if obj.get("code") is not None or obj.get("reason") is not None:
                error_text = _error_event_text(obj)
                if error_text is not None:
                    return NormalizedEvent(kind="error", text=error_text, raw=obj)
            message = NormalizedEvent(kind="message", text=text, raw={**obj, "content": text})
            calls = obj.get("tool_calls")
            if not isinstance(calls, list) or not calls:
                return message
            events = [message] if text and text.strip() else []
            for call in calls:
                if not isinstance(call, dict) or not isinstance(function := call.get("function"), dict):
                    continue
                call_id = call.get("id")
                name = function.get("name")
                if isinstance(name, str):
                    events.append(NormalizedEvent(
                        kind="tool_start", call_id=call_id if isinstance(call_id, str) else None,
                        tool_name=name, raw=call,
                    ))
            return events
        if role == "tool":
            call_id = obj.get("tool_call_id")
            return NormalizedEvent(kind="tool_end", call_id=call_id if isinstance(call_id, str) else None,
                                   text=text, raw={**obj, "content": text})
        error_text = _error_event_text(obj)
        if error_text is not None:
            return NormalizedEvent(kind="error", text=error_text, raw=obj)
        if role == "meta":
            if ev_type == "session.resume_hint":
                session_id = obj.get("session_id")
                return NormalizedEvent(kind="final", session_id=session_id if isinstance(session_id, str) else None, raw=obj)
        return NormalizedEvent(kind="other", raw=obj)

    def extract_final_text(
        self, *, events: list[NormalizedEvent], stdout_text: str, last_message_file: Path | None,
    ) -> str:
        for event in reversed(events):
            if event.kind == "message" and event.text and event.text.strip():
                return event.text.strip()
        # Stream metadata and tool results are never a worker report.
        return "\n".join(
            line.removeprefix("• ") for line in stdout_text.splitlines()
            if self.parse_event_line(line) is None
        ).strip()
