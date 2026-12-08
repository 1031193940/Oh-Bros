"""Codex CLI adapter (UTF-8 stdin, JSONL, session resume, Windows sandbox fallback)."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from oh_bros.adapters.base import InvocationSpec, NormalizedEvent, apply_safe_env_overrides
from oh_bros.contracts import AccessMode, AgentRecord, TaskBrief
from oh_bros.execution.sandbox_policy import SANDBOX_WORKTREE_UNCONFINED

_TOOL_ITEM_TYPES = ("command_execution", "tool_call", "mcp_tool_call")


def _int_or_none(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _float_or_none(value: Any) -> float | None:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


class CodexAdapter:
    agent_id = "codex"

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
        assert agent.selected_binary, "codex binary missing"
        last_msg = attempt_dir / "last_message.md"
        notes: list[str] = []

        # Hard policy: READ_ONLY is ALWAYS `read-only` (never escalated by breakers or unconfined opt-in);
        # WRITE is `danger-full-access` ONLY for the policy-verified `worktree_unconfined` mode.
        if brief.access == AccessMode.WRITE:
            sandbox = "danger-full-access" if sandbox_mode == SANDBOX_WORKTREE_UNCONFINED else "workspace-write"
        else:
            sandbox = "read-only"
            if fallback_write_sandbox:
                notes.append("read_only mode breaker is open, but read-only tasks never escalate; keeping read-only sandbox.")
        if sandbox == "danger-full-access":
            notes.append("worktree_unconfined: Codex OS sandbox disabled inside a verified isolated worktree.")
        if disable_shell_tools:
            notes.append("disable_shell_tools requested: Codex CLI has no per-tool switch; shell stays sandbox-governed.")

        if resume_session_id:
            argv: list[str] = [agent.selected_binary, "exec", "resume"]
            if model and model != "default":
                argv.extend(["-m", model])
            if effort and effort != "default":
                argv.extend(["-c", f'model_reasoning_effort="{effort}"'])
            argv.extend(
                [
                    "-c",
                    'approval_policy="never"',
                    # Pin the resolved sandbox so a resumed session cannot drift out of the policy.
                    "-c",
                    f'sandbox_mode="{sandbox}"',
                    "--skip-git-repo-check",
                    "--json",
                    "-o",
                    str(last_msg),
                    resume_session_id,
                    "-",
                ]
            )
        else:
            argv = [agent.selected_binary, "exec"]
            if model and model != "default":
                argv.extend(["-m", model])
            if effort and effort != "default":
                argv.extend(["-c", f'model_reasoning_effort="{effort}"'])
            argv.extend(
                [
                    "-c",
                    'approval_policy="never"',
                    "-s",
                    sandbox,
                    "-C",
                    str(cwd),
                    "--skip-git-repo-check",
                    "--color",
                    "never",
                    "--json",
                    "-o",
                    str(last_msg),
                    "-",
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
            last_message_file=last_msg,
            notes=notes,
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
        tid = obj.get("thread_id") or obj.get("session_id")
        if tid and ev_type in ("thread.started", "session.started", ""):
            return NormalizedEvent(kind="session_started", session_id=str(tid), raw=obj)

        if ev_type == "item.started":
            item = obj.get("item", {})
            if isinstance(item, dict) and item.get("type") in _TOOL_ITEM_TYPES:
                return NormalizedEvent(
                    kind="tool_start",
                    session_id=str(tid) if tid else None,
                    tool_name=str(item.get("type")),
                    raw=obj,
                    call_id=str(item.get("id") or "") or None,
                )

        if ev_type == "item.completed":
            item = obj.get("item", {})
            if isinstance(item, dict):
                itype = str(item.get("type", ""))
                if itype in _TOOL_ITEM_TYPES:
                    output = item.get("aggregated_output") or item.get("output")
                    exit_code = item.get("exit_code")
                    return NormalizedEvent(
                        kind="tool_end",
                        session_id=str(tid) if tid else None,
                        text=output if isinstance(output, str) else None,
                        tool_name=itype,
                        raw=obj,
                        call_id=str(item.get("id") or "") or None,
                        exit_code=exit_code if isinstance(exit_code, int) and not isinstance(exit_code, bool) else None,
                    )
                if itype == "agent_message" and isinstance(item.get("text"), str):
                    return NormalizedEvent(
                        kind="message",
                        session_id=str(tid) if tid else None,
                        text=item["text"],
                        raw=obj,
                    )

        if ev_type == "turn.completed":
            usage = obj.get("usage")
            in_tok = _int_or_none(usage.get("input_tokens")) if isinstance(usage, dict) else None
            out_tok = _int_or_none(usage.get("output_tokens")) if isinstance(usage, dict) else None
            raw_cost = obj.get("total_cost_usd", usage.get("cost_usd") if isinstance(usage, dict) else None)
            cost_usd = _float_or_none(raw_cost)
            return NormalizedEvent(
                kind="final",
                session_id=str(tid) if tid else None,
                raw=obj,
                input_tokens=in_tok,
                output_tokens=out_tok,
                cost_usd=cost_usd,
            )
        if ev_type in ("error", "turn.failed"):
            return NormalizedEvent(
                kind="error",
                session_id=str(tid) if tid else None,
                text=str(obj.get("message") or obj.get("error") or ""),
                raw=obj,
            )

        return NormalizedEvent(kind="other", session_id=str(tid) if tid else None, raw=obj)

    def extract_final_text(
        self,
        *,
        events: list[NormalizedEvent],
        stdout_text: str,
        last_message_file: Path | None,
    ) -> str:
        if last_message_file and last_message_file.exists():
            txt = last_message_file.read_text(encoding="utf-8", errors="replace").strip()
            if txt:
                return txt
        for ev in reversed(events):
            if ev.kind in ("final", "message") and ev.text:
                return ev.text
        return stdout_text.strip()
