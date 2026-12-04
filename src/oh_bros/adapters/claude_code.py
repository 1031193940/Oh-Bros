"""Claude Code CLI adapter (UTF-8 stdin, stream-json, anti-recursion MCP strip, safe read-only)."""

from __future__ import annotations

import json
import os
from pathlib import Path

from oh_bros.adapters.base import InvocationSpec, NormalizedEvent, apply_safe_env_overrides
from oh_bros.contracts import AccessMode, AgentRecord, TaskBrief


class ClaudeCodeAdapter:
    agent_id = "claude-code"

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
    ) -> InvocationSpec:
        assert agent.selected_binary, "claude-code binary missing"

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
            argv.extend(
                [
                    "--permission-mode",
                    "dontAsk",
                    "--allowedTools",
                    "Read,Glob,Grep,Edit,Write,Bash",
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
        )

    def parse_event_line(self, line: str) -> NormalizedEvent | None:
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
            return NormalizedEvent(
                kind="error" if is_err else "final",
                session_id=str(sid) if sid else None,
                text=str(res_text) if isinstance(res_text, str) else None,
                raw=obj,
            )

        if ev_type == "assistant":
            msg = obj.get("message", {})
            content = msg.get("content", []) if isinstance(msg, dict) else []
            if isinstance(content, list):
                for block in content:
                    if isinstance(block, dict) and block.get("type") == "tool_use":
                        return NormalizedEvent(
                            kind="tool_start",
                            session_id=str(sid) if sid else None,
                            tool_name=str(block.get("name", "")),
                            raw=obj,
                        )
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
                    )

        if ev_type == "user":
            msg = obj.get("message", {})
            content = msg.get("content", []) if isinstance(msg, dict) else []
            if isinstance(content, list) and any(
                isinstance(b, dict) and b.get("type") == "tool_result" for b in content
            ):
                return NormalizedEvent(kind="tool_end", session_id=str(sid) if sid else None, raw=obj)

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
