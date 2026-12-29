"""Claude Code CLI adapter (UTF-8 stdin, stream-json, anti-recursion MCP strip, safe read-only)."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from oh_bros.adapters.base import (
    AdapterCapabilities, AdapterUsageSemantics, InvocationSpec, NormalizedEvent, apply_safe_env_overrides,
)
from oh_bros.contracts import AccessMode, AgentRecord, TaskBrief


def _tool_result_text(content: Any) -> str | None:
    """Flatten a Claude `tool_result.content` (string or list of `{type: text, text}` blocks) to text."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        texts = [
            str(block.get("text"))
            for block in content
            if isinstance(block, dict) and block.get("type") == "text" and isinstance(block.get("text"), str)
        ]
        return "\n".join(texts) if texts else None
    return None


def _int_or_none(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _claude_usage(raw: Any) -> tuple[int | None, int | None, int | None, int | None, int | None]:
    """Return ``(input_total, cached_input, cache_write, output_total, reasoning_output)`` from Claude usage."""
    if not isinstance(raw, dict):
        return None, None, None, None, None
    uncached = _int_or_none(raw.get("input_tokens"))
    cache_read = _int_or_none(raw.get("cache_read_input_tokens"))
    cache_write = _int_or_none(raw.get("cache_creation_input_tokens"))
    output = _int_or_none(raw.get("output_tokens"))
    reasoning = _int_or_none(raw.get("reasoning_output_tokens"))
    # Claude reports uncached input separately from cache reads/writes; the contract wants the total.
    total_in = (
        (uncached or 0) + (cache_read or 0) + (cache_write or 0)
        if uncached is not None or cache_read is not None or cache_write is not None
        else None
    )
    return total_in, cache_read, cache_write, output, reasoning


class ClaudeCodeAdapter:
    agent_id = "claude-code"
    usage_semantics = AdapterUsageSemantics(
        input_includes_cache_read=True,
        input_includes_cache_write=True,
        output_includes_reasoning=True,
    )
    capabilities = AdapterCapabilities(
        supports_native_prefix_cache=True,
        direct_read_only=True, resume=True, context_signal="per_step_total",
        read_only_offline_enforced=True, usage_semantics=usage_semantics,
    )

    def __init__(self) -> None:
        # Stateless by design: `runner._extract_round_usage` deduplicates per round, so no
        # cross-round/instance state can leak between resumed sessions.
        pass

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
        sandbox_mode: str = "native",
        disable_shell_tools: bool = False,
    ) -> InvocationSpec:
        assert agent.selected_binary, "claude-code binary missing"
        notes: list[str] = []

        # Empty MCP config strips Oh-Bros MCP from child to prevent recursion bombs
        empty_mcp = attempt_dir / "mcp.empty.json"
        empty_mcp.write_text('{"mcpServers":{}}\n', encoding="utf-8")

        argv: list[str] = [
            agent.selected_binary,
            "-p",
            "--output-format",
            "stream-json",
            "--verbose",
            "--strict-mcp-config",
            "--mcp-config",
            str(empty_mcp),
        ]

        if resume_session_id:
            argv.extend(["--resume", resume_session_id])
        if model and model != "default":
            argv.extend(["--model", model])
        if effort and effort != "default":
            argv.extend(["--effort", effort])

        # CRITICAL: Never combine `--permission-mode plan` with `--tools ""` (causes XML <invoke> degradation).
        if brief.access == AccessMode.READ_ONLY:
            argv.extend(["--permission-mode", "plan", "--tools", "Read,Glob,Grep"])
        else:
            # Native degraded mode (broken host shell sandbox): keep the healthy file tools, drop Bash.
            allowed_tools = "Read,Glob,Grep,Edit,Write" if disable_shell_tools else "Read,Glob,Grep,Edit,Write,Bash"
            if disable_shell_tools:
                notes.append("disable_shell_tools: Bash omitted from --allowedTools.")
            argv.extend(
                [
                    "--permission-mode",
                    "dontAsk",
                    "--allowedTools",
                    allowed_tools,
                ]
            )

        env = apply_safe_env_overrides(
            os.environ.copy(), env_overrides,
            strip_inherited_auth=(agent.account_fingerprint != "default"),
            adapter_kind=self.agent_id,
        )

        return InvocationSpec(
            argv=argv,
            cwd=cwd,
            env=env,
            stdin_bytes=prompt_text.encode("utf-8"),
            notes=notes,
        )

    def parse_event_line(self, line: str) -> NormalizedEvent | list[NormalizedEvent] | None:
        s = line.strip()
        if not s or not s.startswith("{"):
            return None
        try:
            obj = json.loads(s)
        except json.JSONDecodeError:
            return None
        if not isinstance(obj, dict):
            return None

        ev_type = str(obj.get("type", ""))
        sid = obj.get("session_id") or obj.get("sessionId")

        if ev_type == "system" and sid:
            return NormalizedEvent(kind="session_started", session_id=str(sid), raw=obj)

        if ev_type == "result":
            res_text = obj.get("result")
            is_err = bool(obj.get("is_error"))
            usage_raw = obj.get("usage")
            if not isinstance(usage_raw, dict):
                msg = obj.get("message")
                usage_raw = msg.get("usage") if isinstance(msg, dict) else None
            # Emit normalized usage unconditionally; the runner deduplicates it against assistant
            # usage within the same round, so no state is needed here.
            total_in, cached_in, cache_write, total_out, reasoning_out = _claude_usage(usage_raw)
            return NormalizedEvent(
                kind="error" if is_err else "final",
                session_id=str(sid) if sid else None,
                text=str(res_text) if isinstance(res_text, str) else None,
                raw=obj,
                input_tokens=total_in,
                cached_input_tokens=cached_in,
                cache_write_tokens=cache_write,
                output_tokens=total_out,
                reasoning_output_tokens=reasoning_out,
            )

        if ev_type == "assistant":
            msg = obj.get("message", {})
            content = msg.get("content", []) if isinstance(msg, dict) else []
            usage_raw = msg.get("usage") if isinstance(msg, dict) else None
            total_in, cached_in, cache_write, total_out, reasoning_out = _claude_usage(usage_raw)
            if isinstance(content, list):
                tool_blocks = [
                    block for block in content
                    if isinstance(block, dict) and block.get("type") == "tool_use"
                ]
                if tool_blocks:
                    events = [
                        NormalizedEvent(
                            kind="tool_start",
                            session_id=str(sid) if sid else None,
                            tool_name=str(block.get("name", "")),
                            raw=obj,
                            call_id=str(block.get("id") or "") or None,
                            # Attach usage once per assistant message, never once per tool block.
                            input_tokens=total_in if index == 0 else None,
                            cached_input_tokens=cached_in if index == 0 else None,
                            cache_write_tokens=cache_write if index == 0 else None,
                            output_tokens=total_out if index == 0 else None,
                            reasoning_output_tokens=reasoning_out if index == 0 else None,
                        )
                        for index, block in enumerate(tool_blocks)
                    ]
                    return events[0] if len(events) == 1 else events
                texts = [
                    str(b.get("text", ""))
                    for b in content
                    if isinstance(b, dict) and b.get("type") == "text"
                ]
                if texts:
                    return NormalizedEvent(
                        kind="message",
                        session_id=str(sid) if sid else None,
                        text="\n".join(texts),
                        raw=obj,
                        input_tokens=total_in,
                        cached_input_tokens=cached_in,
                        cache_write_tokens=cache_write,
                        output_tokens=total_out,
                        reasoning_output_tokens=reasoning_out,
                    )
            # Thinking-only / empty assistant frame: still report its usage.
            return NormalizedEvent(
                kind="other",
                session_id=str(sid) if sid else None,
                raw=obj,
                input_tokens=total_in,
                cached_input_tokens=cached_in,
                cache_write_tokens=cache_write,
                output_tokens=total_out,
                reasoning_output_tokens=reasoning_out,
            )

        if ev_type == "user":
            msg = obj.get("message", {})
            content = msg.get("content", []) if isinstance(msg, dict) else []
            if isinstance(content, list):
                results = [
                    NormalizedEvent(
                        kind="tool_end",
                        session_id=str(sid) if sid else None,
                        text=_tool_result_text(result_block.get("content")),
                        raw=obj,
                        call_id=str(result_block.get("tool_use_id") or "") or None,
                        exit_code=1 if result_block.get("is_error") is True else 0,
                    )
                    for result_block in content
                    if isinstance(result_block, dict) and result_block.get("type") == "tool_result"
                ]
                if results:
                    return results[0] if len(results) == 1 else results

        return NormalizedEvent(
            kind="other",
            session_id=str(sid) if sid else None,
            raw=obj,
        )

    def extract_final_text(
        self,
        *,
        events: list[NormalizedEvent],
        stdout_text: str,
        last_message_file: Path | None,
    ) -> str:
        for ev in reversed(events):
            if ev.kind == "final" and ev.text:
                return ev.text
        for ev in reversed(events):
            if ev.kind == "message" and ev.text:
                return ev.text
        return stdout_text.strip()
