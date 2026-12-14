"""Adapter registry helper."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from oh_bros.adapters.base import SessionStreamAdapter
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


def adapter_declares_direct_read_only(adapter: SessionStreamAdapter) -> bool:
    """Fail closed unless the resolved adapter explicitly declares the capability."""
    return bool(getattr(adapter, "supports_direct_read_only", False))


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
