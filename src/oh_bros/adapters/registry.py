"""Adapter registry helper."""

from __future__ import annotations

import dataclasses
from collections.abc import Callable
from typing import Any

from oh_bros.adapters.antigravity import AntigravityAdapter
from oh_bros.adapters.base import AdapterCapabilities, SessionStreamAdapter
from oh_bros.adapters.claude_code import ClaudeCodeAdapter
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.adapters.cursor_agent import CursorAgentAdapter
from oh_bros.adapters.deepseek_harness import DeepSeekHarnessAdapter
from oh_bros.adapters.generic_cli import GenericCLIAdapter
from oh_bros.adapters.kimi_code import KimiCodeAdapter
from oh_bros.adapters.omp import OmpAdapter
from oh_bros.paths import OhBrosPaths, load_yaml_file, resolve_paths


_BUILTIN_ADAPTERS: dict[str, Callable[[], SessionStreamAdapter]] = {
    "claude-code": ClaudeCodeAdapter,
    "codex": CodexAdapter,
    "antigravity": AntigravityAdapter,
    "cursor-agent": CursorAgentAdapter,
    "kimi-code": KimiCodeAdapter,
    "omp": OmpAdapter,
    "deepseek-harness": DeepSeekHarnessAdapter,
}


def _custom_config(agent_id: str, paths: OhBrosPaths | None) -> dict[str, Any] | None:
    custom_cfg = load_yaml_file((paths or resolve_paths()).config_dir / "custom_agents.yaml")
    agents_map = custom_cfg.get("agents", {})
    config = agents_map.get(agent_id) if isinstance(agents_map, dict) else None
    return config if isinstance(config, dict) else None


def adapter_capabilities(adapter: Any) -> AdapterCapabilities | None:
    """Return declared capabilities only when the adapter exposes a real AdapterCapabilities value."""
    caps = getattr(adapter, "capabilities", None)
    return caps if isinstance(caps, AdapterCapabilities) else None


def resolve_adapter_capabilities(adapter: Any, *, transport: str | None = None) -> AdapterCapabilities | None:
    caps = adapter_capabilities(adapter)
    if caps is None:
        return None
    if (transport or "").strip().lower() in ("acp", "kimi-acp"):
        return dataclasses.replace(caps, context_signal="reported_window", fresh_session_supported=True)
    return caps


def adapter_declares_direct_read_only(adapter: Any) -> bool:
    """Fail closed unless the resolved adapter explicitly declares the capability."""
    caps = adapter_capabilities(adapter)
    return caps is not None and caps.direct_read_only is True


def adapter_declares_read_only_offline(adapter_key: str) -> bool:
    """Only a registered built-in can explicitly guarantee offline read-only execution."""
    factory = _BUILTIN_ADAPTERS.get(adapter_key)
    caps = adapter_capabilities(factory()) if factory is not None else None
    return caps is not None and caps.read_only_offline_enforced is True


def agent_adapter_supports_read_only_offline(agent_id: str, adapter: str | None = None) -> bool:
    if not agent_id or agent_id != agent_id.strip() or agent_id.startswith("native:") or agent_id == "generic_cli":
        return False
    return adapter_declares_read_only_offline(agent_id if adapter is None else adapter)


def adapter_declares_resume(adapter: Any) -> bool | None:
    caps = adapter_capabilities(adapter)
    return caps.resume if caps is not None and isinstance(caps.resume, bool) else None


def adapter_uses_text_stdout(adapter: Any) -> bool:
    caps = adapter_capabilities(adapter)
    return caps is not None and caps.text_stdout is True


def adapter_retained_access_label(adapter: Any) -> str | None:
    caps = adapter_capabilities(adapter)
    if caps is None or not isinstance(caps.retained_access_label, str) or not caps.retained_access_label:
        return None
    return caps.retained_access_label


def get_adapter(
    agent_id: str, paths: OhBrosPaths | None = None, adapter_kind: str | None = None,
) -> SessionStreamAdapter:
    if adapter_kind is None and agent_id in _BUILTIN_ADAPTERS:
        return _BUILTIN_ADAPTERS[agent_id]()
    config = _custom_config(agent_id, paths)
    kind = adapter_kind or (config or {}).get("adapter") or agent_id
    if isinstance(kind, str) and kind in _BUILTIN_ADAPTERS:
        return _BUILTIN_ADAPTERS[kind]()
    if config is not None:
        return GenericCLIAdapter(agent_id, {key: value for key, value in config.items() if key != "env"})
    raise KeyError(f"No CLI adapter registered for agent '{agent_id}'")


def resolve_custom_env_overrides(agent_id: str, paths: OhBrosPaths | None = None) -> dict[str, str]:
    """Read raw overrides at spawn time. The adapter resolves environment references."""
    env = (_custom_config(agent_id, paths) or {}).get("env")
    if not isinstance(env, dict):
        return {}
    return {key: str(value) for key, value in env.items() if isinstance(key, str) and value is not None}
