"""Grok Build / Cursor Agent headless CLI adapter."""

from __future__ import annotations

import json
import math
import os
import re
from pathlib import Path
from typing import Any, TypeGuard

from oh_bros.adapters.base import (
    AccessAwareSessionStreamAdapter,
    AdapterCapabilities,
    InvocationSpec,
    NormalizedEvent,
    apply_safe_env_overrides,
    env_override_has_value,
)
from oh_bros.adapters.kimi_code import _extract_text_content
from oh_bros.contracts import AccessMode, AgentRecord, TaskBrief
from oh_bros.discovery.locators import IS_WINDOWS
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED, agent_has_vendor_os_sandbox
from oh_bros.host_family import infer_model_family

_VERSION_DIR = re.compile(r"(\d{4})\.(\d{1,2})\.(\d{1,2})(?:-(\d{2})-(\d{2})-(\d{2}))?-[a-fA-F0-9]+")
_RESULT_CASES = ("success", "failure", "rejected", "permissionDenied", "spawnError", "timeout", "error")


def _cursor_model_effort(slug: str) -> str | None:
    slug = slug.casefold()
    for params in re.findall(r"\[([^\[\]]*)\]", slug):
        match = re.search(r"(?:^|,)\s*(?:effort|reasoning)\s*=\s*(low|medium|high|xhigh|max)\s*(?:,|$)", params)
        if match:
            return match[1]
    suffix = re.search(r"-(low|medium|high|xhigh|max|thinking)$", slug.partition("[")[0])
    if suffix:
        return "high" if suffix[1] == "thinking" else suffix[1]
    return None


def resolve_cursor_agent_direct_launch(binary_path: Path) -> tuple[list[str], dict[str, str]] | None:
    if binary_path.suffix.lower() not in (".cmd", ".bat", ".ps1"):
        return None
    root = binary_path.parent
    runtime = root
    if not ((root / "node.exe").is_file() and (root / "index.js").is_file()):
        versions = []
        try:
            for directory in (root / "versions").iterdir():
                match = _VERSION_DIR.fullmatch(directory.name)
                if match and (directory / "node.exe").is_file() and (directory / "index.js").is_file():
                    versions.append((tuple(int(n) for n in match.groups("0")), directory))
        except OSError:
            return None
        if not versions:
            return None
        _, runtime = max(versions)
    env = {"CURSOR_INVOKED_AS": "cursor-agent"}
    if cache := os.environ.get("NODE_COMPILE_CACHE"):
        env["NODE_COMPILE_CACHE"] = cache
    elif local := os.environ.get("LOCALAPPDATA"):
        env["NODE_COMPILE_CACHE"] = str(Path(local) / "cursor-compile-cache")
    return [str(runtime / "node.exe"), str(runtime / "index.js")], env


def build_cursor_agent_launcher(
    binary: str, entry_type: str, args: list[str],
) -> tuple[list[str] | str, dict[str, str], list[str]]:
    tokens = [binary, *args]
    path = Path(binary)
    if entry_type in ("cmd", "script") and (direct := resolve_cursor_agent_direct_launch(path)):
        argv, env = direct
        return [*argv, *args], env, ["Launched Cursor Agent Node runtime directly (bypassed shell wrapper)."]
    if IS_WINDOWS and path.suffix.lower() in (".cmd", ".bat"):
        from oh_bros.workspace.hydrate import build_shell_invocation

        if any(any(c in '%"\0\r\n' for c in token) for token in tokens):
            raise ValueError("Unsupported quoting character in Cursor Agent batch launcher arguments.")
        command = build_shell_invocation(" ".join(f'"{token}"' for token in tokens))
        assert isinstance(command, str)
        return command.replace(" /d /s /c ", " /d /v:off /s /c ", 1), {}, ["Using controlled cmd wrapper."]
    if IS_WINDOWS and path.suffix.lower() == ".ps1":
        return (
            ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", binary, *args],
            {},
            ["Using PowerShell wrapper fallback."],
        )
    return tokens, {}, []


def _oneof(obj: dict[str, Any], group: str, cases: tuple[str, ...]) -> tuple[str | None, Any]:
    # Protobuf JSON flattens the oneof. Raw proto retains its group, case and value.
    wrapped = obj.get(group, obj)
    if isinstance(wrapped, dict) and isinstance(wrapped.get("case"), str):
        return wrapped["case"], wrapped.get("value")
    return next(((key, obj[key]) for key in cases if key in obj), (None, None))


def _int_value(value: object) -> int | None:
    return value if type(value) is int and -(2**63) <= value < 2**63 else None


def _cost_value(value: object) -> float | None:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return None
    try:
        amount = float(value)
    except OverflowError:
        return None
    return amount if math.isfinite(amount) else None


def _result_text(value: Any) -> str | None:
    if not isinstance(value, dict):
        return _extract_text_content(value)
    if text := _extract_text_content(value.get("content")):
        return text
    streams = [s for key in ("stdout", "stderr") if isinstance(s := value.get(key), str) and s]
    if streams:
        return "\n".join(streams)
    for key in ("interleavedOutput", "interleaved_output", "error", "reason", "message"):
        field = value.get(key)
        if isinstance(field, dict):
            field = field.get("message")
        if isinstance(field, str) and field:
            return field
    return None


def _tool_event(obj: dict[str, Any]) -> NormalizedEvent:
    envelope = obj.get("tool_call", obj.get("toolCall", obj))
    envelope = envelope if isinstance(envelope, dict) else {}
    tool_cases = tuple(k for k in envelope if k.endswith("ToolCall"))
    case, payload = _oneof(envelope, "tool", tool_cases)
    name = case.removesuffix("ToolCall").lower() if case else None
    call_id = next(
        (
            candidate
            for container in (obj, payload, envelope)
            if isinstance(container, dict)
            for key in ("call_id", "callId")
            if isinstance(candidate := container.get(key), str) and candidate
        ),
        None,
    )
    event = NormalizedEvent(kind="tool_start", tool_name=name, call_id=call_id, raw=obj)
    if obj.get("subtype") == "completed":
        event.kind = "tool_end"
        result = payload.get("result") if isinstance(payload, dict) else None
        if isinstance(result, dict):
            status, output = _oneof(result, "result", _RESULT_CASES)
            if status is None:
                output = result
            event.text = _result_text(output)
            if isinstance(output, dict):
                event.exit_code = _int_value(output.get("exitCode", output.get("exit_code")))
            if event.exit_code is None and status is not None:
                event.exit_code = 0 if status == "success" else 1
    return event


CURSOR_WRITE_OPT_IN_REQUIRED = "cursor-agent has no OS sandbox on Windows. Write access requires machine.yaml opt-in."


class CursorSandboxPolicyError(ValueError):
    """The requested Cursor invocation cannot satisfy the host sandbox policy."""

    def __init__(self, reason: str, remediation: str) -> None:
        super().__init__(f"{reason} {remediation}")
        self.remediation = remediation


class CursorModelPolicyError(CursorSandboxPolicyError):
    """The resolved model is not a Grok model; Grok Build only supports xAI Grok models."""


_UNSET_MODELS = frozenset({"auto", "default"})
_GROK_SLUG_RE = re.compile(r"(?:cursor-)?grok(?:[-.][a-z0-9._-]*)?")


def is_grok_model(slug: str | None) -> TypeGuard[str]:
    """True for an explicit xAI Grok model slug; `auto`, `default` and empty never qualify."""
    base = re.sub(r"(?:\[[^\[\]]*\])+$", "", (slug or "").strip().casefold())
    return _GROK_SLUG_RE.fullmatch(base) is not None and infer_model_family(base) == "xai"


def resolve_grok_model(model: str | None, default_model: str | None) -> str:
    """Return the Grok slug Grok Build runs with, or raise CursorModelPolicyError (fail closed).

    `auto`, `default` and an empty pin defer to the agent default, which must itself be a Grok slug.
    """
    slug = (model or "").strip()
    if not slug or slug.casefold() in _UNSET_MODELS:
        slug = (default_model or "").strip()
    if not is_grok_model(slug):
        raise CursorModelPolicyError(
            f"Grok Build only supports Grok models; '{slug or 'default'}' is not a Grok model.",
            "Pin a Grok model slug (for example 'grok-4.7') or rerun discovery to refresh the Grok default.",
        )
    return slug


class CursorAgentAdapter(AccessAwareSessionStreamAdapter):
    agent_id = "cursor-agent"
    buffers_tool_start = False
    capabilities = AdapterCapabilities(
        direct_read_only=True, resume=True, retained_access_label="A cursor-agent",
    )

    def build_invocation(
        self, *, agent: AgentRecord, brief: TaskBrief, prompt_text: str, cwd: Path, attempt_dir: Path,
        model: str | None, effort: str | None, resume_session_id: str | None, fallback_write_sandbox: bool,
        provider: str | None = None, env_overrides: dict[str, str] | None = None,
        sandbox_mode: str = SANDBOX_NATIVE, disable_shell_tools: bool = False, resume_access: AccessMode | None = None,
    ) -> InvocationSpec:
        read_only = brief.access == AccessMode.READ_ONLY
        if resume_session_id and resume_access == AccessMode.WRITE and read_only:
            raise ValueError("A cursor-agent write session cannot resume with read-only access.")
        assert agent.selected_binary, "cursor-agent binary missing"
        args = ["--print", "--output-format", "stream-json", "--workspace", str(cwd), "--trust"]
        has_os_sandbox = agent_has_vendor_os_sandbox(self.agent_id)
        if read_only:
            # Windows blind review relies solely on ask mode and the Shell/Mcp deny rules below.
            args.extend(["--mode", "ask", "--sandbox", "enabled" if has_os_sandbox else "disabled"])
        elif sandbox_mode == SANDBOX_WORKTREE_UNCONFINED:
            args.extend(["--force", "--sandbox", "disabled"])
        elif has_os_sandbox:
            args.extend(["--force", "--sandbox", "enabled"])
        else:
            raise CursorSandboxPolicyError(
                CURSOR_WRITE_OPT_IN_REQUIRED,
                f"Set sandbox: {{ per_agent: {{ {agent.agent_id}: worktree_unconfined }} }} "
                "in <config_dir>/machine.yaml and use an isolated worktree.",
            )
        if resume_session_id:
            args.extend(["--resume", resume_session_id])
        # Grok Build is Grok-only: the model is always explicit and never a non-Grok CLI default.
        grok_model = resolve_grok_model(model, agent.default_model)
        args.extend(["--model", grok_model])
        argv, launcher_env, notes = build_cursor_agent_launcher(agent.selected_binary, agent.selected_entry_type, args)
        if effort and effort != "default" and effort.casefold() != _cursor_model_effort(grok_model):
            notes.append(
                f"Cursor Agent CLI selects reasoning effort via model variant slugs; standalone effort '{effort}' "
                "was not passed as a CLI flag."
            )
        overrides = env_overrides or {}
        if IS_WINDOWS:
            overrides = {key.upper(): value for key, value in overrides.items()}
        env = apply_safe_env_overrides(
            os.environ.copy(), overrides, strip_inherited_auth=agent.account_fingerprint != "default",
            adapter_kind=self.agent_id,
        )
        for key, value in launcher_env.items():
            env.setdefault(key, value)
        has_custom_config_dir = any(
            k.upper() == "CURSOR_CONFIG_DIR" and env_override_has_value(k, v)
            for k, v in overrides.items()
        )
        if read_only and not has_os_sandbox and has_custom_config_dir:
            # Refuse a bound profile: overwriting user permissions or skipping the deny rules is unsafe.
            raise CursorSandboxPolicyError(
                "Windows read-only cursor-agent requires managed Shell(*) and Mcp(*) deny rules.",
                "Remove the custom CURSOR_CONFIG_DIR binding to use the attempt's cli-config.json.",
            )
        if not has_custom_config_dir:
            deny = ["Mcp(*)"]
            if read_only or disable_shell_tools:
                deny.append("Shell(*)")
            # chats/ session state lives under CURSOR_CONFIG_DIR while auth.json remains independent.
            config_dir = (
                attempt_dir.parent / "cursor_config"
                if re.fullmatch(r"a\d+", attempt_dir.name)
                else attempt_dir / "cursor_config"
            )
            config_dir.mkdir(parents=True, exist_ok=True)
            (config_dir / "cli-config.json").write_text(
                json.dumps({"version": 1, "permissions": {"allow": [], "deny": deny}}), encoding="utf-8",
            )
            # auth.json uses APPDATA, ~/.cursor or XDG_CONFIG_HOME independently, so
            # isolating cli-config.json preserves the default account's login.
            env["CURSOR_CONFIG_DIR"] = str(config_dir)
        return InvocationSpec(argv=argv, cwd=cwd, env=env, stdin_bytes=prompt_text.encode("utf-8"), notes=notes)

    def parse_event_line(self, line: str) -> NormalizedEvent | None:
        try:
            obj = json.loads(line)
        except (ValueError, RecursionError):
            return None
        if not isinstance(obj, dict):
            return None
        kind = obj.get("type")
        event = NormalizedEvent(kind="other", raw=obj)
        if kind == "system" and obj.get("subtype") == "init":
            event.kind = "session_started"
        elif kind == "tool_call" and obj.get("subtype") in ("started", "completed"):
            event = _tool_event(obj)
        elif kind == "assistant":
            message = obj.get("message")
            if isinstance(message, dict):
                event.text = _extract_text_content(message.get("content"))
                if event.text:
                    event.kind = "message"
        elif kind == "result":
            subtype = str(obj.get("subtype") or "").lower()
            is_error = bool(obj.get("is_error") or obj.get("isError")) or subtype.startswith("error")
            event.kind = "error" if is_error else "final"
            event.text = _result_text(obj.get("result"))
            if is_error and not event.text:
                event.text = _result_text(obj) or event.text
            usage = obj.get("usage")
            usage = usage if isinstance(usage, dict) else {}
            event.input_tokens = _int_value(usage.get("inputTokens", usage.get("input_tokens")))
            event.output_tokens = _int_value(usage.get("outputTokens", usage.get("output_tokens")))
            cost = obj.get("total_cost_usd", obj.get("totalCostUsd", obj.get("cost_usd")))
            event.cost_usd = _cost_value(cost if cost is not None else usage.get("costUsd", usage.get("cost_usd")))
        elif kind == "error":
            event.kind = "error"
            event.text = _result_text(obj.get("error")) or _result_text(obj)
        sid = obj.get("session_id") or obj.get("sessionId")
        event.session_id = sid if isinstance(sid, str) else None
        return event

    def extract_final_text(
        self, *, events: list[NormalizedEvent], stdout_text: str, last_message_file: Path | None,
    ) -> str:
        for kind in ("final", "message"):
            for event in reversed(events):
                if event.kind == kind and event.text and event.text.strip():
                    return event.text.strip()
        return stdout_text.strip()
