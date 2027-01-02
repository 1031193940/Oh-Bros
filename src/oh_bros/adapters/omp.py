"""Oh My Pi print-mode adapter for live JSONL events."""

from __future__ import annotations

import json
import math
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from oh_bros.adapters.base import (
    AccessAwareSessionStreamAdapter,
    AdapterCapabilities,
    AdapterUsageSemantics,
    InvocationSpec,
    NormalizedEvent,
    apply_safe_env_overrides,
)
from oh_bros.adapters.kimi_code import _extract_text_content
from oh_bros.contracts import AccessMode, AgentRecord, TaskBrief
from oh_bros.sandbox_rules import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED

_OMP_IDENTITY_KEYS = ("PI_CODING_AGENT_DIR", "OMP_DIR", "PI_CONFIG_DIR")


def _int_or_none(value: Any) -> int | None:
    return value if type(value) is int else None


def _pop_env_case_insensitive(env: dict[str, str], key: str) -> str | None:
    """Remove every case variant of ``key`` (Windows env names are case-insensitive) and return its value."""
    names = [name for name in env if name.upper() == key.upper()]
    if not names:
        return None
    value = env.get(key, env[names[-1]])
    for name in names:
        del env[name]
    return value


def prepare_omp_env(env: dict[str, str], *, set_no_pty: bool = True) -> dict[str, str]:
    """Normalize omp identity variables and neutralize a Windows-absolute ``PI_CONFIG_DIR``.

    omp joins ``PI_CONFIG_DIR`` to the host home even for absolute paths, so the selected
    identity is passed through the absolute ``PI_CODING_AGENT_DIR`` setting instead.
    """
    agent_dir = _pop_env_case_insensitive(env, "PI_CODING_AGENT_DIR")
    omp_dir = _pop_env_case_insensitive(env, "OMP_DIR")
    config = _pop_env_case_insensitive(env, "PI_CONFIG_DIR")
    _pop_env_case_insensitive(env, "PI_NO_PTY")
    if agent_dir and agent_dir.strip():
        env["PI_CODING_AGENT_DIR"] = agent_dir
    if omp_dir and omp_dir.strip():
        env["OMP_DIR"] = omp_dir
    if set_no_pty:
        env["PI_NO_PTY"] = "1"
    if config and config.strip():
        expanded = Path(config.strip()).expanduser()
        if expanded.is_absolute() or bool(expanded.drive):
            if not env.get("PI_CODING_AGENT_DIR") and not env.get("OMP_DIR"):
                env["PI_CODING_AGENT_DIR"] = str(expanded / "agent")
        else:
            env["PI_CONFIG_DIR"] = config
    return env


def build_omp_env(
    base_env: Mapping[str, str],
    env_overrides: Mapping[str, Any] | None = None,
    *,
    strip_inherited_auth: bool = False,
    set_no_pty: bool = True,
) -> dict[str, str]:
    """Build an omp child environment, stripping competing host identity roots for overrides."""
    overrides = dict(env_overrides or {})
    base = dict(base_env)
    identity_override = any(key.upper() in _OMP_IDENTITY_KEYS for key in overrides)
    if strip_inherited_auth or identity_override:
        for key in list(base):
            if key.upper() in _OMP_IDENTITY_KEYS:
                del base[key]
    merged = apply_safe_env_overrides(
        base, overrides, strip_inherited_auth=strip_inherited_auth, adapter_kind="omp",
    )
    return prepare_omp_env(merged, set_no_pty=set_no_pty)


class OmpAdapter(AccessAwareSessionStreamAdapter):
    agent_id = "omp"
    buffers_tool_start = False
    usage_semantics = AdapterUsageSemantics(
        input_includes_cache_read=True,
        input_includes_cache_write=True,
        output_includes_reasoning=True,
    )
    capabilities = AdapterCapabilities(
        read_only_offline_enforced=True,
        direct_read_only=True, resume=False, retained_access_label="An omp",
        context_signal="per_step_total", usage_semantics=usage_semantics,
    )

    def build_env(
        self, *, agent: AgentRecord, effort: str | None = None, env_overrides: dict[str, str] | None = None,
    ) -> dict[str, str]:
        return build_omp_env(
            os.environ, env_overrides,
            strip_inherited_auth=agent.account_fingerprint != "default", set_no_pty=True,
        )

    def build_invocation(
        self, *, agent: AgentRecord, brief: TaskBrief, prompt_text: str, cwd: Path, attempt_dir: Path,
        model: str | None, effort: str | None, resume_session_id: str | None, fallback_write_sandbox: bool,
        provider: str | None = None, env_overrides: dict[str, str] | None = None,
        sandbox_mode: str = SANDBOX_NATIVE, disable_shell_tools: bool = False, resume_access: AccessMode | None = None,
    ) -> InvocationSpec:
        if resume_session_id and resume_access == AccessMode.WRITE and brief.access == AccessMode.READ_ONLY:
            raise ValueError("An omp write session cannot resume with read-only access.")
        assert agent.selected_binary, "omp binary missing"
        argv = [
            agent.selected_binary, "-p", "--mode", "json", "--no-extensions", "--no-skills", "--no-rules",
            "--no-context-files", "--no-title", "--no-session", "--auto-approve", "--no-pty",
        ]
        tools = "read,grep,glob,lsp"
        if brief.access == AccessMode.WRITE:
            shell = not disable_shell_tools and sandbox_mode == SANDBOX_WORKTREE_UNCONFINED
            tools = "read,edit,write,grep,glob,bash,lsp" if shell else "read,edit,write,grep,glob,lsp"
        argv.append(f"--tools={tools}")
        if model and model != "default":
            argv.append(f"--model={model}")
        effort = (effort or "").strip().casefold()
        if effort and effort != "default":
            selector = model if model and model != "default" else agent.default_model
            supported = next((
                option.efforts for option in agent.model_options if selector and option.slug.casefold() == selector.casefold()
            ), [])
            if effort == "xhigh" and supported and effort not in supported:
                effort = next((level for level in ("max", "high") if level in supported), effort)
            elif effort == "medium" and effort not in supported and "high" in supported:
                effort = "high"
            argv.append(f"--thinking={effort}")
        else:
            effort = None
        env = self.build_env(agent=agent, env_overrides=env_overrides)
        return InvocationSpec(
            argv=argv, cwd=cwd, env=env, stdin_bytes=prompt_text.encode("utf-8"), effective_effort=effort,
            effort_reported=True,
        )

    def parse_event_line(self, line: str) -> NormalizedEvent | None:
        try:
            obj = json.loads(line)
        except (ValueError, RecursionError):
            return None
        if not isinstance(obj, dict):
            return None
        kind = obj.get("type")
        if kind == "session":
            sid = obj.get("id")
            return NormalizedEvent(kind="session_started", session_id=sid if isinstance(sid, str) else None, raw=obj)
        if kind == "tool_execution_start":
            call_id, tool_name = obj.get("toolCallId"), obj.get("toolName")
            return NormalizedEvent(
                kind="tool_start",
                call_id=call_id if isinstance(call_id, str) else None,
                tool_name=tool_name if isinstance(tool_name, str) else None,
                raw=obj,
            )
        if kind == "tool_execution_end":
            result = obj.get("result")
            text = _extract_text_content(result.get("content")) if isinstance(result, dict) else None
            call_id, tool_name = obj.get("toolCallId"), obj.get("toolName")
            return NormalizedEvent(
                kind="tool_end",
                call_id=call_id if isinstance(call_id, str) else None,
                tool_name=tool_name if isinstance(tool_name, str) else None,
                text=text, exit_code=1 if obj.get("isError") else 0, raw=obj,
            )
        msg = obj.get("message")
        if kind == "message_end" and isinstance(msg, dict) and msg.get("role") == "assistant":
            text = _extract_text_content(msg.get("content"))
            usage = msg.get("usage")
            usage = usage if isinstance(usage, dict) else {}
            tokens_in = _int_or_none(usage.get("input"))
            cached_in = _int_or_none(usage.get("cacheRead"))
            cache_write = _int_or_none(usage.get("cacheWrite"))
            # omp reports uncached input separately; the unified contract treats input_tokens as the total.
            total_in = (
                (tokens_in or 0) + (cached_in or 0) + (cache_write or 0)
                if tokens_in is not None or cached_in is not None or cache_write is not None
                else None
            )
            tokens_out, cost = _int_or_none(usage.get("output")), usage.get("cost")
            reasoning_out = _int_or_none(usage.get("reasoning"))
            if reasoning_out is None:
                reasoning_out = _int_or_none(usage.get("reasoningTokens"))
            total = cost.get("total") if isinstance(cost, dict) else None
            cost_usd: float | None = None
            if isinstance(total, (int, float)) and not isinstance(total, bool):
                try:
                    amount = float(total)
                except (OverflowError, ValueError):
                    amount = math.nan
                if math.isfinite(amount):
                    cost_usd = amount
            return NormalizedEvent(
                kind="message" if text else "other", text=text or None, raw=obj,
                input_tokens=total_in,
                cached_input_tokens=cached_in,
                cache_write_tokens=cache_write,
                output_tokens=tokens_out,
                reasoning_output_tokens=reasoning_out,
                cost_usd=cost_usd,
            )
        if kind == "message_update":
            update = obj.get("assistantMessageEvent")
            if isinstance(update, dict) and update.get("type") in ("thinking_delta", "text_delta"):
                delta = update.get("delta")
                text = delta if isinstance(delta, str) else _extract_text_content(delta)
                return NormalizedEvent(kind=str(update["type"]), text=text, raw=obj)
        if kind == "agent_end":
            return NormalizedEvent(kind="final", raw=obj)
        if kind == "error":
            return NormalizedEvent(kind="error", text=str(msg or obj.get("error") or ""), raw=obj)
        return NormalizedEvent(kind="other", raw=obj)

    def extract_final_text(
        self, *, events: list[NormalizedEvent], stdout_text: str, last_message_file: Path | None,
    ) -> str:
        for event in reversed(events):
            if event.kind == "message" and event.text and event.text.strip():
                return event.text.strip()
        return stdout_text.strip()
