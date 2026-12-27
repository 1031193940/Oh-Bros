"""Gemini-only Antigravity CLI stream adapter."""

from __future__ import annotations

import json
import os
import re
import stat
from collections.abc import Mapping
from pathlib import Path
from typing import Any, TypeGuard

from oh_bros.adapters.base import (
    AccessAwareSessionStreamAdapter, AdapterCapabilities, AdapterUsageSemantics, InvocationSpec,
    NormalizedEvent, apply_safe_env_overrides, is_offline_network_policy,
)
from oh_bros.contracts import AccessMode, AgentRecord, TaskBrief
from oh_bros.host_family import infer_model_family
from oh_bros.runtime_primitives import IS_WINDOWS, build_shell_invocation
from oh_bros.sandbox_rules import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED, agent_has_vendor_os_sandbox
from oh_bros.storage.artifacts import write_text_atomic

ANTIGRAVITY_WRITE_OPT_IN_REQUIRED = (
    "antigravity has no OS sandbox on Windows builds below 26100 (Windows 11 24H2). "
    "Write access requires machine.yaml opt-in."
)
ANTIGRAVITY_EFFORTS = ("none", "low", "medium", "high", "xhigh", "max")
_FILE_ATTRIBUTE_REPARSE_POINT = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
_TOOL_NAMES = {
    "read_file": "read", "view_file": "read", "grep_search": "grep", "rg": "grep",
    "list_dir": "glob", "ls": "glob", "run_command": "command_execution",
    "run_terminal_cmd": "command_execution", "bash": "command_execution", "shell": "command_execution",
}


class AntigravitySandboxPolicyError(ValueError):
    def __init__(self, reason: str, remediation: str) -> None:
        super().__init__(f"{reason} {remediation}")
        self.remediation = remediation


class AntigravityModelPolicyError(AntigravitySandboxPolicyError):
    """The selected model or reasoning effort cannot be used by this adapter."""


def is_gemini_model(slug: str | None) -> TypeGuard[str]:
    if not isinstance(slug, str) or not slug.isascii() or not slug.isprintable():
        return False
    base = slug.strip().casefold()
    return (
        re.fullmatch(r"gemini-[a-z0-9][a-z0-9._-]*", base) is not None
        and not re.match(r"^gemini-pro-orchestrator(?:-|$)", base)
        and infer_model_family(base) == "google"
    )


def antigravity_model_effort(slug: str) -> str | None:
    _, separator, suffix = slug.strip().casefold().rpartition("-")
    return suffix if separator and suffix in ANTIGRAVITY_EFFORTS else None


def resolve_gemini_model(model: str | None, default_model: str | None) -> str:
    slug = model or ""
    if slug.strip().casefold() in ("", "auto", "default"):
        slug = default_model or ""
    if not is_gemini_model(slug):
        raise AntigravityModelPolicyError(
            "Antigravity CLI requires an explicit Gemini model.", "Pin a Gemini slug or refresh discovery.",
        )
    return slug.strip()


def build_antigravity_env(
    base_env: Mapping[str, str], env_overrides: dict[str, Any] | None = None, *, strip_inherited_auth: bool = False,
) -> dict[str, str]:
    def without_host(env: Mapping[str, str]) -> dict[str, str]:
        return {k: v for k, v in env.items() if not k.upper().startswith("ANTIGRAVITY_")}

    if IS_WINDOWS and env_overrides:
        env_overrides = {k.upper(): v for k, v in env_overrides.items()}
    return without_host(apply_safe_env_overrides(
        without_host(base_env), env_overrides, strip_inherited_auth=strip_inherited_auth, adapter_kind="antigravity",
    ))


def _write_managed_settings(attempt_dir: Path, settings: dict[str, Any]) -> Path:
    target = attempt_dir / "antigravity-settings.json"

    def check(path: Path, *, optional: bool) -> None:
        try:
            info = os.lstat(path)
        except FileNotFoundError:
            if optional:
                return
            raise
        expected = stat.S_ISDIR if path == attempt_dir else stat.S_ISREG
        if not expected(info.st_mode) or getattr(info, "st_file_attributes", 0) & _FILE_ATTRIBUTE_REPARSE_POINT:
            raise OSError("Unexpected file type or reparse point")

    try:
        check(attempt_dir, optional=True)
        check(target, optional=True)
        attempt_dir.mkdir(parents=True, exist_ok=True)
        check(attempt_dir, optional=False)
        check(target, optional=True)
        write_text_atomic(target, json.dumps(settings, ensure_ascii=False))
        check(attempt_dir, optional=False)
        check(target, optional=False)
    except (OSError, ValueError) as exc:
        raise AntigravitySandboxPolicyError(
            "Unsafe or inaccessible Antigravity settings path.",
            "Use a writable attempt directory without symlinks or reparse points.",
        ) from exc
    return target


def antigravity_argv(binary: str, args: list[str]) -> list[str] | str:
    tokens = [binary, *args]
    if IS_WINDOWS and Path(binary).suffix.lower() in (".cmd", ".bat"):
        if any(any(c in '%"\0\r\n' for c in token) for token in tokens):
            raise ValueError("Unsupported quoting character in Antigravity batch launcher arguments.")
        command = build_shell_invocation(" ".join(f'"{token}"' for token in tokens))
        assert isinstance(command, str)
        return command.replace(" /d /s /c ", " /d /v:off /s /c ", 1)
    return tokens


def _integer(value: object) -> int | None:
    return value if type(value) is int and -(2**63) <= value < 2**63 else None


def _tool_event(payload: dict[str, Any], sid: str | None, raw: dict[str, Any]) -> NormalizedEvent | None:
    state = payload.get("state")
    if state not in ("ACTIVE", "DONE", "FAILED", "ERROR"):
        return None
    info = payload["tool_info"] if isinstance(payload.get("tool_info"), dict) else {}
    name = str(info.get("name") or info.get("tool_name") or payload.get("tool_name") or "").strip().casefold()
    index = payload.get("step_index")
    event = NormalizedEvent(
        kind="tool_start" if state == "ACTIVE" else "tool_end", session_id=sid, raw=raw,
        tool_name=_TOOL_NAMES.get(name, name) or None,
        call_id=f"{sid or 'turn'}:{index}" if type(index) is int else None,
    )
    if state == "ACTIVE":
        return event
    event.text = info.get("output") if isinstance(info.get("output"), str) else None
    event.exit_code = _integer(info.get("exit_code"))
    if event.exit_code is None:
        event.exit_code = _integer(info.get("exitCode"))
    if event.exit_code is None:
        error = info.get("error")
        if isinstance(error, dict):
            event.exit_code = 1
            if not event.text and isinstance(error.get("message"), str):
                event.text = error["message"]
        elif state in ("FAILED", "ERROR"):
            event.exit_code = 1
        elif event.tool_name == "command_execution" and event.text:
            match = re.match(r"\s*Command exited with code (-?\d+)\.", event.text)
            if match and len(match[1]) <= 20:
                event.exit_code = _integer(int(match[1]))
    return event


class AntigravityAdapter(AccessAwareSessionStreamAdapter):
    agent_id = "antigravity"
    buffers_tool_start = False
    usage_semantics = AdapterUsageSemantics(
        input_includes_cache_read=False,
        input_includes_cache_write=True,
        output_includes_reasoning=True,
    )
    capabilities = AdapterCapabilities(
        supports_native_prefix_cache=True,
        read_only_offline_enforced=True,
        direct_read_only=True, resume=True, retained_access_label="An Antigravity",
        context_signal="per_step_total", supports_history_proxy=True,
        usage_semantics=usage_semantics,
    )

    def build_invocation(
        self, *, agent: AgentRecord, brief: TaskBrief, prompt_text: str, cwd: Path, attempt_dir: Path,
        model: str | None, effort: str | None, resume_session_id: str | None, fallback_write_sandbox: bool,
        provider: str | None = None, env_overrides: dict[str, str] | None = None,
        sandbox_mode: str = SANDBOX_NATIVE, disable_shell_tools: bool = False, resume_access: AccessMode | None = None,
    ) -> InvocationSpec:
        read_only = brief.access == AccessMode.READ_ONLY
        if resume_session_id is not None:
            if resume_access == AccessMode.WRITE and read_only:
                raise ValueError("An Antigravity write session cannot resume with read-only access.")
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", resume_session_id):
                raise ValueError("Invalid Antigravity session id.")
        assert agent.selected_binary, "antigravity binary missing"
        slug = resolve_gemini_model(model, agent.default_model)
        encoded = antigravity_model_effort(slug)
        requested = (effort or "default").casefold()
        if encoded and requested not in ("default", encoded):
            raise AntigravityModelPolicyError(
                "Antigravity effort conflicts with the model slug.", f"Select effort '{encoded}' or a different Gemini model.",
            )

        has_os_sandbox = agent_has_vendor_os_sandbox(self.agent_id)
        native = has_os_sandbox if read_only else sandbox_mode == SANDBOX_NATIVE
        if not read_only and sandbox_mode not in (SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED):
            raise AntigravitySandboxPolicyError("Invalid sandbox mode.", "Use the resolved sandbox mode.")
        if native and not has_os_sandbox:
            raise AntigravitySandboxPolicyError(
                ANTIGRAVITY_WRITE_OPT_IN_REQUIRED,
                f"Set sandbox: {{ per_agent: {{ {agent.agent_id}: worktree_unconfined }} }} "
                "in <config_dir>/machine.yaml and use an isolated worktree.",
            )
        deny = ["write_file(*)", "command(*)", "mcp(*)"] if read_only else ["mcp(*)"]
        if not read_only and disable_shell_tools:
            deny.append("command(*)")
        if is_offline_network_policy(brief):
            deny.extend(["search_web(*)", "read_url_content(*)"])
        settings_path = _write_managed_settings(attempt_dir, {
            "allowNonWorkspaceAccess": False, "disableSlashCommands": True, "notifications": False,
            "showTips": False, "showFeedbackSurvey": False, "permissions": {"allow": [], "deny": deny},
            "agentMode": "" if read_only else "accept-edits",
            "toolPermission": "request-review" if read_only else "proceed-in-sandbox" if native else "always-proceed",
            "enableTerminalSandbox": native,
        })
        args = ["--input-format", "stream-json", "--output-format", "stream-json", "--disable-slash-commands",
                "--settings", str(settings_path), "--model", slug]
        if not read_only:
            args.extend(["--mode", "accept-edits"])
        if native:
            args.append("--sandbox")
        if not encoded and requested in ANTIGRAVITY_EFFORTS:
            args.extend(["--effort", requested])
        if resume_session_id:
            args.extend(["--resume", resume_session_id])
        prompt = {"event": "user", "message": {"content": prompt_text}}
        return InvocationSpec(
            argv=antigravity_argv(agent.selected_binary, args), cwd=cwd,
            env=build_antigravity_env(os.environ, env_overrides, strip_inherited_auth=agent.account_fingerprint != "default"),
            stdin_bytes=(json.dumps(prompt, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"),
        )

    def parse_event_line(self, line: str) -> NormalizedEvent | None:
        try:
            obj = json.loads(line)
        except (ValueError, RecursionError):
            return None
        if not isinstance(obj, dict):
            return None
        kind = obj.get("event") or obj.get("type")
        if not isinstance(kind, str):
            return None
        payload = obj[kind] if isinstance(obj.get(kind), dict) else obj
        sid = obj.get("conversation_id") or payload.get("conversation_id")
        sid = sid if isinstance(sid, str) and sid else None
        if kind == "init":
            return NormalizedEvent(kind="session_started", session_id=sid, raw=obj)
        if kind == "step_update":
            step = payload.get("step_type")
            if step == "tool":
                return _tool_event(payload, sid, obj)
            delta = payload.get("text_delta")
            text = delta if isinstance(delta, str) else None
            if step in ("thinking", "reasoning"):
                return NormalizedEvent(kind="thinking_delta", text=text, session_id=sid, raw=obj)
            if step == "agent_response" and text:
                return NormalizedEvent(kind="message", text=text, session_id=sid, raw=obj)
            if step in ("agent_response", "checkpoint") and payload.get("state") == "DONE":
                return NormalizedEvent(kind="other", session_id=sid, raw=obj)
        if kind == "result":
            status = str(payload.get("status") or "").upper()
            err = payload.get("error")
            success = status in ("SUCCESS", "COMPLETED", "OK") and not err
            response = payload.get("response")
            text = response if isinstance(response, str) else None
            if not success:
                text = str((err.get("message") if isinstance(err, dict) else err) or text or status or "error")
            usage = payload.get("usage", obj.get("usage"))
            usage = usage if isinstance(usage, dict) else {}
            return NormalizedEvent(
                kind="final" if success else "error", session_id=sid, text=text, raw=obj,
                input_tokens=_integer(usage.get("input_tokens")), output_tokens=_integer(usage.get("output_tokens")),
                cached_input_tokens=_integer(usage.get("cache_read_tokens")),
                reasoning_output_tokens=_integer(usage.get("thinking_tokens")),
            )
        if kind == "error":
            text = str(payload.get("message") or payload.get("error") or "error")
            return NormalizedEvent(kind="error", session_id=sid, text=text, raw=obj)
        return None

    def extract_final_text(
        self, *, events: list[NormalizedEvent], stdout_text: str, last_message_file: Path | None,
    ) -> str:
        for event in reversed(events):
            if event.kind == "final" and event.text and event.text.strip():
                return event.text.strip()
        messages = "".join(e.text for e in events if e.kind == "message" and e.text)
        return messages.strip() or stdout_text.strip()
