"""DeepSeek Harness (`dsh`) adapter with verified Cordis `--patch` isolation & Desktop credential reuse.

Cordis plugin IDs verified live against `dsh --profile headless --dump-default-config` (v0.2.1-rc.2):
- Re-enables `authorization`, `credentials`, and `deepseek-account` when `DEEPSEEK_API_KEY` is not exported,
  and carries over non-UI LLM provider layers (`llm-pi-ai`, `agent-default-model`) from desktop profile.
- Sets `approval.policy = never` + matching `permission.presets` to prevent headless approval deadlocks.
- Pins `sandbox-policy` to `read-only` or `workspace-write` + `workspaceRoot = cwd` (write tasks only may get
  `danger-full-access` when the sandbox policy guard verified a `worktree_unconfined` opt-in).
- Disables `user-questions`, `session-title-llm`, `mcp-resources`, any installed `@deepseek-ai/dsh-mcp-client`,
  and (in read-only mode or native degraded `disable_shell_tools` mode) `tool-bash`, `tool-pwsh`, `tool-jobs`,
  `tool-workflow`.
"""

from __future__ import annotations

import json
import os
import re
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import yaml

from oh_bros.runtime_primitives import IS_WINDOWS, parse_dsh_cmd_direct_launch, build_shell_invocation
from oh_bros.sandbox_rules import SANDBOX_WORKTREE_UNCONFINED
from oh_bros.adapters.base import (
    AdapterCapabilities, AdapterUsageSemantics, InvocationSpec, NormalizedEvent, apply_safe_env_overrides,
)
from oh_bros.contracts import AccessMode, AgentRecord, CredentialStatus, ModelOption, TaskBrief
from oh_bros.host_family import infer_model_family

_DSH_EFFORTS = ("low", "medium", "high", "max")
_NATIVE_PROVIDER = "deepseek-official"
_SECRET_KEY_PARTS = ("key", "token", "secret", "passw", "auth", "credential", "cookie", "bearer")
_SHELL_TOOL_IDS = ("tool-bash", "tool-pwsh", "tool-jobs", "tool-workflow")


def _dsh_home(env: Mapping[str, str]) -> Path:
    return Path(env.get("DSH_HOME") or Path.home() / ".dsh").expanduser()


def _safe_load_dsh_patch_list(path: Path) -> list[dict[str, Any]]:
    """Load a DSH `cordis.patch.yml` array, tolerating custom YAML tags like `!!js` safely."""
    if not path.exists() or not path.is_file():
        return []

    class _TolerantLoader(yaml.SafeLoader):
        pass

    _TolerantLoader.add_multi_constructor("tag:yaml.org,2002:js", lambda loader, suffix, node: None)
    _TolerantLoader.add_constructor("tag:yaml.org,2002:js", lambda loader, node: None)
    try:
        loaded = yaml.load(path.read_text(encoding="utf-8", errors="replace"), Loader=_TolerantLoader)
        return [e for e in loaded if isinstance(e, dict)] if isinstance(loaded, list) else []
    except Exception:
        return []


def inspect_dsh_desktop_model_config(
    *, env: Mapping[str, str] | None = None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Read non-secret `agent-default-model` and `llm-pi-ai` entries from `~/.dsh/profiles/desktop/cordis.patch.yml`."""
    entries = _safe_load_dsh_patch_list(
        _dsh_home(os.environ if env is None else env) / "profiles" / "desktop" / "cordis.patch.yml"
    )
    default_model_entry: dict[str, Any] | None = None
    pi_ai_entry: dict[str, Any] | None = None
    for entry in entries:
        eid = str(entry.get("id", ""))
        if eid == "agent-default-model":
            default_model_entry = entry
        elif eid == "llm-pi-ai":
            pi_ai_entry = entry
    return default_model_entry, pi_ai_entry


def _entry_config(entry: dict[str, Any] | None) -> dict[str, Any]:
    cfg = (entry or {}).get("config")
    return cfg if isinstance(cfg, dict) else {}


def _declared_slugs(models: Any) -> list[str]:
    if isinstance(models, dict):
        models = list(models)
    if not isinstance(models, list):
        return []
    slugs = []
    for model in models:
        if isinstance(model, dict):
            model = model.get("slug") or model.get("id") or model.get("model") or model.get("name")
        if isinstance(model, str) and model.strip():
            slugs.append(model.strip())
    return slugs


def inspect_dsh_all_model_options(*, env: Mapping[str, str] | None = None) -> list[ModelOption]:
    env = os.environ if env is None else env
    default_entry, provider_entry = inspect_dsh_desktop_model_config(env=env)
    default_cfg = _entry_config(default_entry)
    provider_cfg = _entry_config(provider_entry)
    default_provider = default_cfg.get("provider") or provider_cfg.get("provider") or _NATIVE_PROVIDER
    native_credential = CredentialStatus.MISSING
    if env.get("DEEPSEEK_API_KEY"):
        native_credential = CredentialStatus.PRESENT
    elif (_dsh_home(env) / "llm-deepseek").exists():
        native_credential = CredentialStatus.UNKNOWN

    credentials = {_NATIVE_PROVIDER: native_credential}
    options: dict[tuple[str, str], ModelOption] = {}

    def add_models(provider: Any, models: Any) -> None:
        if not isinstance(provider, str) or not provider.strip():
            return
        provider = provider.strip().lower()
        for slug in _declared_slugs(models):
            key = (provider, slug.casefold())
            if key not in options:
                options[key] = ModelOption(
                    slug=slug,
                    provider=provider,
                    provider_channel=f"{provider}:default",
                    family=infer_model_family(slug, fallback="unknown"),
                    credential=credentials.get(provider, CredentialStatus.PRESENT),
                    efforts=list(_DSH_EFFORTS),
                )

    add_models(default_provider, [default_cfg.get("model")])
    providers = provider_cfg.get("providers")
    if isinstance(providers, dict):
        for provider, entry in providers.items():
            add_models(provider, entry.get("models") if isinstance(entry, dict) else entry)
            if isinstance(entry, dict) and isinstance(entry.get("modelOverrides"), dict):
                add_models(provider, list(entry["modelOverrides"]))
    elif isinstance(providers, list):
        for entry in providers:
            if isinstance(entry, dict):
                provider = entry.get("id") or entry.get("provider") or entry.get("name")
                add_models(provider, entry.get("models"))
                if isinstance(entry.get("modelOverrides"), dict):
                    add_models(provider, list(entry["modelOverrides"]))
    add_models(provider_cfg.get("provider"), provider_cfg.get("models"))
    add_models(_NATIVE_PROVIDER, ["deepseek-flash", "deepseek-chat", "deepseek-reasoner"])
    return list(options.values())


def _find_user_mcp_plugin_ids(env: Mapping[str, str]) -> list[str]:
    """Detect any user-configured `@deepseek-ai/dsh-mcp-client` entries to disable during worker runs."""
    ids: list[str] = []
    for prof in ("headless", "desktop"):
        for fname in ("cordis.patch.yml", "cordis.yml"):
            for entry in _safe_load_dsh_patch_list(_dsh_home(env) / "profiles" / prof / fname):
                name = str(entry.get("name", ""))
                eid = str(entry.get("id", ""))
                if eid and eid not in ids and any(
                    marker in value.lower()
                    for marker in ("mcp-client", "mcp-server")
                    for value in (name, eid)
                ):
                    ids.append(eid)
    return ids


def _without_secrets(value: Any, parents: frozenset[int] = frozenset()) -> Any:
    if id(value) in parents:
        return None
    if isinstance(value, dict):
        sanitized = {}
        for key, item in value.items():
            name = str(key).casefold()
            if name == "headers" or any(part in name for part in _SECRET_KEY_PARTS):
                continue
            sanitized[key] = _without_secrets(item, parents | {id(value)})
        return sanitized
    if isinstance(value, list):
        return [_without_secrets(item, parents | {id(value)}) for item in value]
    return value


def generate_dsh_overlay(
    *,
    cwd: Path,
    read_only: bool,
    model: str | None = None,
    effort: str | None = None,
    reuse_desktop_credentials: bool = True,
    provider: str | None = None,
    env: Mapping[str, str] | None = None,
    sandbox_mode: str = "native",
    disable_shell_tools: bool = False,
) -> list[dict[str, Any]]:
    """Build the verified Cordis `--patch` overlay array for a single headless DSH task.

    Hard policy: `read_only` is ALWAYS `read-only` with shell tools disabled. Only a write task with the
    policy-verified `sandbox_mode="worktree_unconfined"` gets `danger-full-access`; every other value falls back to
    `workspace-write` with no `danger-full-access` preset. `disable_shell_tools` (native degraded mode for a broken
    Windows `pwsh` sandbox) disables shell tools so DSH sticks to its file tools.
    """
    if read_only:
        policy_mode = "read-only"
    elif sandbox_mode == SANDBOX_WORKTREE_UNCONFINED:
        policy_mode = "danger-full-access"
    else:
        policy_mode = "workspace-write"
    presets: dict[str, dict[str, str]] = {
        "read-only": {"sandbox": "read-only", "approval": "never"},
        "workspace-write": {"sandbox": "workspace-write", "approval": "never"},
    }
    if policy_mode == "danger-full-access":
        presets["danger-full-access"] = {"sandbox": "danger-full-access", "approval": "never"}
    plat = sys.platform if sys.platform in ("win32", "darwin") else None

    overlay: list[dict[str, Any]] = []
    env = os.environ if env is None else env

    if reuse_desktop_credentials:
        account_entry: dict[str, Any] = {"id": "deepseek-account", "disabled": False}
        if plat is not None:
            account_entry["config"] = {"desktopPlatform": plat}
        overlay.extend(
            [
                {"id": "authorization", "disabled": False},
                {"id": "credentials", "disabled": False},
                account_entry,
            ]
        )

    overlay.extend(
        [
            {"id": "approval", "config": {"policy": "never"}},
            {
                "id": "sandbox-policy",
                "config": {
                    "mode": policy_mode,
                    "workspaceRoot": str(cwd.resolve()),
                },
            },
            {
                "id": "permission",
                "config": {
                    "defaultPreset": policy_mode,
                    "presets": presets,
                },
            },
            {"id": "user-questions", "disabled": True},
            {"id": "session-title-llm", "disabled": True},
            {"id": "mcp-resources", "disabled": True},
        ]
    )

    # Strip any user-mounted MCP client plugins so DSH workers cannot recurse into Oh-Bros MCP
    for mcp_id in _find_user_mcp_plugin_ids(env):
        overlay.append({"id": mcp_id, "disabled": True})

    if read_only or disable_shell_tools:
        for tool_id in _SHELL_TOOL_IDS:
            overlay.append({"id": tool_id, "disabled": True})

    # Inherit Desktop LLM provider configuration (`llm-pi-ai` + `agent-default-model`) cleanly
    desktop_model, desktop_providers = inspect_dsh_desktop_model_config(env=env) if reuse_desktop_credentials else (None, None)
    if provider_cfg := _entry_config(desktop_providers):
        overlay.append({"id": "llm-pi-ai", "config": _without_secrets(provider_cfg)})
    cfg = _without_secrets(_entry_config(desktop_model))
    if provider:
        cfg["provider"] = provider
    if model and model != "default":
        cfg["model"] = model
    if effort and effort != "default":
        cfg["reasoningEffort"] = effort
    if cfg:
        overlay.append({"id": "agent-default-model", "config": cfg})

    return overlay


def write_dsh_overlay_file(path: Path, overlay: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        yaml.safe_dump(overlay, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    return path


def build_dsh_launcher(
    binary: str, entry_type: str, args: list[str],
) -> tuple[list[str] | str, dict[str, str], list[str]]:
    if entry_type != "cmd":
        return [binary, *args], {}, []
    direct = parse_dsh_cmd_direct_launch(Path(binary))
    if direct:
        direct_argv, env = direct
        return [*direct_argv, *args], env, ["Launched underlying Electron/Node binary directly (bypassed cmd.exe)."]

    tokens = [binary, *args]
    argv: list[str] | str
    if IS_WINDOWS and any(not token or any(c.isspace() or c in '&|<>()^%!"' for c in token) for token in tokens):
        if any(any(c in '%"\0\r\n' for c in token) for token in tokens):
            raise ValueError("Unsupported quoting character in DSH batch launcher arguments.")
        argv = build_shell_invocation(" ".join(f'"{token}"' for token in tokens))
        assert isinstance(argv, str)
        # Disable delayed expansion so exclamation marks in paths remain literal.
        argv = argv.replace(' /d /s /c "', ' /d /v:off /s /c "', 1)
    else:
        argv = ["cmd", "/d", "/s", "/c", *tokens]
    return argv, {}, ["Fallback to controlled cmd /d /s /c wrapper."]


def _int_or_none(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _float_or_none(value: Any) -> float | None:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _extract_usage(
    obj: dict[str, Any],
) -> tuple[int | None, int | None, float | None, int | None, int | None, int | None]:
    usage = obj.get("usage")
    if not isinstance(usage, dict):
        return None, None, None, None, None, None
    raw_in = _int_or_none(usage.get("inputTokens"))
    if raw_in is None:
        raw_in = _int_or_none(usage.get("input_tokens"))
    cache_read = _int_or_none(usage.get("cacheReadTokens"))
    if cache_read is None:
        cache_read = _int_or_none(usage.get("cache_read_tokens"))
    cache_write = _int_or_none(usage.get("cacheWriteTokens"))
    if cache_write is None:
        cache_write = _int_or_none(usage.get("cache_write_tokens"))
    # DSH's `inputTokens` is the uncached portion only; expose the provider-total as `input_tokens`.
    in_tok = (
        (raw_in or 0) + (cache_read or 0) + (cache_write or 0)
        if raw_in is not None or cache_read is not None or cache_write is not None
        else None
    )
    out_tok = _int_or_none(usage.get("outputTokens"))
    if out_tok is None:
        out_tok = _int_or_none(usage.get("output_tokens"))
    reasoning_tok = _int_or_none(usage.get("reasoningOutputTokens"))
    if reasoning_tok is None:
        reasoning_tok = _int_or_none(usage.get("reasoning_output_tokens"))
    if reasoning_tok is None:
        reasoning_tok = _int_or_none(usage.get("reasoningTokens"))
    if reasoning_tok is None:
        reasoning_tok = _int_or_none(usage.get("reasoning_tokens"))
    cost_usd = _float_or_none(obj.get("totalCostUsd"))
    if cost_usd is None:
        cost_usd = _float_or_none(obj.get("total_cost_usd"))
    if cost_usd is None:
        cost_usd = _float_or_none(usage.get("costUsd"))
    if cost_usd is None:
        cost_usd = _float_or_none(usage.get("cost_usd"))
    return in_tok, out_tok, cost_usd, cache_read, reasoning_tok, cache_write


def _tool_name(obj: dict[str, Any]) -> str:
    return str(obj.get("tool") or obj.get("name") or "")


def _error_info(event: dict[str, Any]) -> tuple[str, bool]:
    """DSH can split the status, transport code and diagnostic across two levels."""
    nested = event.get("error")
    parts = (event, nested) if isinstance(nested, dict) else (event,)
    messages = [value for part in parts for value in (part.get("error"), part.get("message"), part.get("detail"))
                if isinstance(value, (str, int)) and value]
    message = " ".join(dict.fromkeys(map(str, messages)))
    codes = [str(value).strip() for part in parts for key in ("code", "type", "status")
             if (value := part.get(key)) and value not in ("error", "failed")]
    prefix = "".join(f"[{code}] " for code in dict.fromkeys(codes)
                     if code and not re.search(rf"(?<!\w){re.escape(code)}(?!\w)", message))
    transport = any(part.get(key) in ("STREAM_CLOSED", "TRANSPORT") for part in parts for key in ("code", "type"))
    return (prefix + message).strip() or "DeepSeek Harness reported an error", transport


class DeepSeekHarnessAdapter:
    agent_id = "deepseek-harness"
    usage_semantics = AdapterUsageSemantics(
        input_includes_cache_read=True,
        input_includes_cache_write=True,
        output_includes_reasoning=True,
    )
    capabilities = AdapterCapabilities(
        supports_native_prefix_cache=True,
        direct_read_only=True, resume=True, context_signal="per_step_total",
        read_only_offline_enforced=False,  # No verified Cordis web-tool plugin ID yet.
        usage_semantics=usage_semantics,
    )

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
        overlay_path: Path | None = None,
        sandbox_mode: str = "native",
        disable_shell_tools: bool = False,
    ) -> InvocationSpec:
        assert agent.selected_binary, "deepseek-harness binary missing"
        env = apply_safe_env_overrides(
            os.environ.copy(), env_overrides,
            strip_inherited_auth=(agent.account_fingerprint != "default"),
            adapter_kind=self.agent_id,
        )
        provider = provider or brief.provider
        if not provider and brief.provider_channel:
            channel = brief.provider_channel
            matching = [
                option for option in agent.model_options
                if option.provider_channel == channel or option.provider_channel == f"{option.provider}:{channel}"
            ]
            option = next((option for option in matching if option.slug == model), matching[0] if matching else None)
            provider = option.provider if option else channel.split(":", 1)[0]
        if not provider and model:
            matching = [option for option in agent.model_options if option.slug.casefold() == model.casefold()]
            option = next((option for option in matching if option.provider_channel == agent.provider_channel), None)
            if option or len(matching) == 1:
                provider = (option or matching[0]).provider

        # Blocker B1: a read-only task stays read-only; `fallback_write_sandbox` NEVER flips it to a write sandbox.
        is_read_only = brief.access == AccessMode.READ_ONLY
        policy_notes: list[str] = []
        if is_read_only and fallback_write_sandbox:
            policy_notes.append("read_only mode breaker is open, but read-only tasks never escalate; keeping read-only sandbox.")
        overlay = generate_dsh_overlay(
            cwd=cwd,
            read_only=is_read_only,
            model=model,
            effort=effort,
            reuse_desktop_credentials=True,
            provider=provider,
            env=env,
            sandbox_mode="native" if is_read_only else sandbox_mode,
            disable_shell_tools=disable_shell_tools,
        )
        overlay_path = write_dsh_overlay_file(overlay_path or attempt_dir / "dsh_overlay.yml", overlay)

        args = [
            "--profile",
            "headless",
            "--patch",
            str(overlay_path),
            "--json",
        ]
        if resume_session_id:
            args.extend(["--session-id", resume_session_id])
        args.append("-")
        argv, launcher_env, notes = build_dsh_launcher(agent.selected_binary, agent.selected_entry_type, args)
        env.update(launcher_env)

        return InvocationSpec(
            argv=argv,
            cwd=cwd,
            env=env,
            stdin_bytes=prompt_text.encode("utf-8"),
            notes=[*policy_notes, *notes],
        )

    def parse_event_line(self, line: str) -> NormalizedEvent | None:
        s = line.strip()
        if not s or not s.startswith("{"):
            return None
        try:
            obj = json.loads(s)
        except (json.JSONDecodeError, ValueError, RecursionError):
            return None
        if not isinstance(obj, dict):
            return None

        sid = obj.get("sessionId") or obj.get("session_id")
        ev_type = str(obj.get("type") or obj.get("event") or "").lower()
        call_id = str(obj.get("callId") or obj.get("call_id") or "") or None

        if ev_type == "session" and sid:
            return NormalizedEvent(kind="session_started", session_id=str(sid), raw=obj)

        if ev_type == "status":
            phase = str(obj.get("phase") or "").lower()
            in_tok, out_tok, cost_usd, cached_tok, reasoning_tok, cache_write = (
                _extract_usage(obj) if phase == "step_end" else (None, None, None, None, None, None)
            )
            reason = obj.get("reason")
            if isinstance(reason, dict) and reason.get("kind") == "error":
                msg, transport_error = _error_info(reason)
                return NormalizedEvent(
                    kind="error",
                    transport_error=transport_error,
                    session_id=str(sid) if sid else None,
                    text=msg,
                    raw=obj,
                    input_tokens=in_tok,
                    cached_input_tokens=cached_tok,
                    cache_write_tokens=cache_write,
                    output_tokens=out_tok,
                    reasoning_output_tokens=reasoning_tok,
                    cost_usd=cost_usd,
                )
            return NormalizedEvent(
                kind="other",
                session_id=str(sid) if sid else None,
                raw=obj,
                input_tokens=in_tok,
                cached_input_tokens=cached_tok,
                cache_write_tokens=cache_write,
                output_tokens=out_tok,
                reasoning_output_tokens=reasoning_tok,
                cost_usd=cost_usd,
            )

        if "tool" in ev_type and ("end" in ev_type or "result" in ev_type):
            payload = obj.get("result") or obj.get("output")
            exit_code = _int_or_none(obj.get("exitCode", obj.get("exit_code")))
            if isinstance(payload, dict):
                nested = payload.get("output") or payload.get("stdout") or payload.get("text")
                if exit_code is None:
                    exit_code = _int_or_none(payload.get("exitCode", payload.get("exit_code")))
                payload = nested
            status = str(obj.get("status") or "").lower()
            if exit_code is None:
                if status in ("error", "failed") or obj.get("isError") is True or obj.get("is_error") is True:
                    exit_code = 1
                elif status in ("completed", "ok", "success") or (
                    not status and (obj.get("isError") is False or obj.get("is_error") is False)
                ):
                    exit_code = 0
            return NormalizedEvent(
                kind="tool_end",
                session_id=str(sid) if sid else None,
                text=payload if isinstance(payload, str) else None,
                tool_name=_tool_name(obj),
                raw=obj,
                call_id=call_id,
                exit_code=exit_code,
            )
        if "tool" in ev_type and ("start" in ev_type or "call" in ev_type):
            return NormalizedEvent(
                kind="tool_start",
                session_id=str(sid) if sid else None,
                tool_name=_tool_name(obj),
                raw=obj,
                call_id=call_id,
            )

        if ev_type == "final":
            text = obj.get("text") or obj.get("result")
            in_tok, out_tok, cost_usd, cached_tok, reasoning_tok, cache_write = _extract_usage(obj)
            return NormalizedEvent(
                kind="final",
                session_id=str(sid) if sid else None,
                text=str(text) if isinstance(text, str) else None,
                raw=obj,
                input_tokens=in_tok,
                cached_input_tokens=cached_tok,
                cache_write_tokens=cache_write,
                output_tokens=out_tok,
                reasoning_output_tokens=reasoning_tok,
                cost_usd=cost_usd,
            )

        if ev_type in ("text", "message", "assistant_message"):
            text = obj.get("text") or obj.get("content") or obj.get("message")
            return NormalizedEvent(
                kind="message",
                session_id=str(sid) if sid else None,
                text=str(text) if isinstance(text, str) else None,
                raw=obj,
            )

        if ev_type in ("error", "failed"):
            msg, transport_error = _error_info(obj)
            return NormalizedEvent(
                kind="error",
                session_id=str(sid) if sid else None,
                text=msg,
                transport_error=transport_error,
                raw=obj,
            )

        return NormalizedEvent(kind="other", session_id=str(sid) if sid else None, raw=obj)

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
        messages = [ev.text for ev in events if ev.kind == "message" and ev.text]
        if messages:
            return "".join(messages)
        return stdout_text.strip()
