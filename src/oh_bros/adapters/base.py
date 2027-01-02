"""Base SessionStreamAdapter protocol and shared data structures."""

from __future__ import annotations

import os
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, NotRequired, Protocol, TypedDict, Unpack

from oh_bros.contracts import (
    AccessMode, AdapterUsageSemantics as AdapterUsageSemantics, AgentRecord,
    NormalizedEvent as NormalizedEvent, TaskBrief, _escape_upstream_close,
)

_HOST_ENV_PREFIXES = ("OH_BROS_", "ANTIGRAVITY_")
_CSRF_ENV_SUFFIX = "_CSRF_TOKEN"
PROTECTED_ENV_PREFIXES = (*_HOST_ENV_PREFIXES, "DYLD_", "LD_")
PROTECTED_ENV_KEYS = {
    "PYTHONUTF8", "PYTHONIOENCODING", "PYTHONPATH", "PYTHONHOME", "PYTHONSTARTUP",
    "PATH", "PATHEXT", "HOME", "USERPROFILE", "SYSTEMROOT", "WINDIR", "COMSPEC",
    "LD_PRELOAD", "NODE_OPTIONS", "NODE_PATH",
}
ADAPTER_AUTH_ENV_KEYS = {
    "claude-code": (
        "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN", "AWS_PROFILE", "CLAUDE_CODE_USE_BEDROCK",
    ),
    "omp": (
        "ZAI_API_KEY", "XAI_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY",
        "GEMINI_API_KEY", "OPENROUTER_API_KEY", "DEEPSEEK_API_KEY", "MINIMAX_API_KEY",
    ),
    "codex": ("OPENAI_API_KEY", "CODEX_API_KEY"),
    "antigravity": ("GEMINI_API_KEY", "AGY_ADC_AUTH", "GOOGLE_APPLICATION_CREDENTIALS"),
    "cursor-agent": ("CURSOR_API_KEY", "GROK_BUILD_API_KEY", "CURSOR_AUTH_TOKEN", "GROK_BUILD_AUTH_TOKEN"),
    "kimi-code": ("KIMI_API_KEY", "MOONSHOT_API_KEY", "KIMI_MODEL_API_KEY"),
    "deepseek-harness": ("DEEPSEEK_API_KEY",),
}
_AUTH_ENV_KEYS = frozenset(key for keys in ADAPTER_AUTH_ENV_KEYS.values() for key in keys)
_AUTH_ENV_SUFFIXES = ("_API_KEY", "_AUTH_TOKEN", "_ACCESS_TOKEN", "_SECRET_KEY", _CSRF_ENV_SUFFIX)
_IDENTITY_ENV_KEYS = {
    "CLAUDE_CONFIG_DIR", "CODEX_HOME", "AWS_PROFILE", "DSH_HOME", "KIMI_CODE_HOME",
    "PI_CONFIG_DIR", "PI_CODING_AGENT_DIR", "OMP_DIR", "CURSOR_CONFIG_DIR", "CURSOR_API_ENDPOINT",
}
_ENV_REFERENCE = re.compile(r"\$\{env:([A-Za-z_][A-Za-z0-9_]*)\}")


def is_auth_env_key(key: str) -> bool:
    upper_key = key.upper()
    return upper_key in _AUTH_ENV_KEYS or upper_key.endswith(_AUTH_ENV_SUFFIXES)


def is_identity_env_key(key: str) -> bool:
    upper_key = key.upper()
    return upper_key in _IDENTITY_ENV_KEYS or upper_key.endswith("_BASE_URL")


def _is_protected_env_key(key: str) -> bool:
    upper_key = key.upper()
    return (
        upper_key in PROTECTED_ENV_KEYS
        or upper_key.startswith(PROTECTED_ENV_PREFIXES)
        or upper_key.endswith(_CSRF_ENV_SUFFIX)
    )


def _env_override_is_valid(key: str, value: Any) -> bool:
    return (
        bool(key) and "=" not in key and "\0" not in key
        and not _is_protected_env_key(key)
        and isinstance(value, str) and "\0" not in value
    )


def _env_reference_value(name: str) -> str:
    # Treat protected references as missing without reading them from the host.
    return "" if _is_protected_env_key(name) else os.environ.get(name, "")


def env_override_has_value(key: str, value: Any) -> bool:
    """Check credential presence without expanding secret references into the roster."""
    if not _env_override_is_valid(key, value):
        return False
    return bool(value) and all(_env_reference_value(name) for name in _ENV_REFERENCE.findall(value))


def apply_safe_env_overrides(
    base_env: dict[str, str],
    env_overrides: dict[str, Any] | None,
    *,
    strip_inherited_auth: bool = False,
    adapter_kind: str | None = None,
) -> dict[str, str]:
    """Prepare a child environment. Isolation covers every adapter's credentials regardless of adapter_kind."""
    overrides = env_overrides or {}
    isolate_auth = strip_inherited_auth or any(is_identity_env_key(key) for key in overrides)
    env = {
        key: value for key, value in base_env.items()
        if not key.upper().startswith(_HOST_ENV_PREFIXES)
        and not key.upper().endswith(_CSRF_ENV_SUFFIX)
        and not (isolate_auth and is_auth_env_key(key))
    }
    for key, value in overrides.items():
        if not _env_override_is_valid(key, value):
            continue
        # Remove credential aliases even on hosts with case-sensitive environment names.
        if os.name == "nt" or is_auth_env_key(key):
            for inherited_key in list(env):
                if inherited_key != key and inherited_key.upper() == key.upper():
                    env.pop(inherited_key)
        references = {name: _env_reference_value(name) for name in _ENV_REFERENCE.findall(value)}
        if not all(references.values()):
            env.pop(key, None)
        else:
            env[key] = _ENV_REFERENCE.sub(lambda match: references[match[1]], value)
    for key in list(env):
        if key != "PYTHONUTF8" and key.upper() == "PYTHONUTF8":
            del env[key]
    env["PYTHONUTF8"] = "1"
    env["OH_BROS_DEPTH"] = "1"
    return env


def is_offline_network_policy(brief: TaskBrief) -> bool:
    return brief.network_policy in ("offline", "scoped")


@dataclass(frozen=True, kw_only=True)
class AdapterCapabilities:
    """Execution policy owned by the resolved adapter, independent of discovery and aliases."""
    direct_read_only: bool
    resume: bool
    text_stdout: bool = False
    retained_access_label: str | None = None
    context_signal: Literal["reported_window", "per_step_total", "cumulative_only", "none"] = "none"
    fresh_session_supported: bool = True
    supports_history_proxy: bool = False
    read_only_offline_enforced: bool = False
    usage_semantics: AdapterUsageSemantics | None = None
    supports_native_prefix_cache: bool = False


def build_stable_prefix_prompt(static_prefix_blocks: Sequence[str], dynamic_suffix_blocks: Sequence[str]) -> str:
    """Render one authorized trust domain. Only the static blocks may contain instructions.

    Callers select immutable blocks per tenant/model/policy. No session or reviewer state is retained.
    """
    suffix = [f"<upstream untrusted>\n{_escape_upstream_close(block)}\n</upstream>" for block in dynamic_suffix_blocks]
    return "\n\n".join([*static_prefix_blocks, *suffix])


def adapter_usage_semantics(adapter: Any) -> AdapterUsageSemantics | None:
    """Return declared usage semantics from an adapter or its capabilities, or None if unknown."""
    semantics = getattr(adapter, "usage_semantics", None)
    if isinstance(semantics, AdapterUsageSemantics):
        return semantics
    caps = getattr(adapter, "capabilities", None)
    cap_semantics = getattr(caps, "usage_semantics", None) if isinstance(caps, AdapterCapabilities) else None
    return cap_semantics if isinstance(cap_semantics, AdapterUsageSemantics) else None


@dataclass
class InvocationSpec:
    argv: list[str] | str
    cwd: Path
    env: dict[str, str]
    stdin_bytes: bytes
    last_message_file: Path | None = None
    notes: list[str] = field(default_factory=list)
    effective_effort: str | None = None
    effort_reported: bool = False
    effort_env_key: str | None = None
    effort_env_value: str | None = None


class _InvocationArgs(TypedDict):
    agent: AgentRecord
    brief: TaskBrief
    prompt_text: str
    cwd: Path
    attempt_dir: Path
    model: str | None
    effort: str | None
    resume_session_id: str | None
    fallback_write_sandbox: bool
    provider: NotRequired[str | None]
    env_overrides: NotRequired[dict[str, str] | None]
    sandbox_mode: NotRequired[str]
    disable_shell_tools: NotRequired[bool]


class SessionStreamAdapter(Protocol):
    agent_id: str
    # Declared by each adapter; runner must query this instead of hardcoding adapter names.
    capabilities: AdapterCapabilities

    def build_invocation(self, **kwargs: Unpack[_InvocationArgs]) -> InvocationSpec: ...

    def parse_event_line(self, line: str) -> NormalizedEvent | list[NormalizedEvent] | None: ...

    def extract_final_text(
        self,
        *,
        events: list[NormalizedEvent],
        stdout_text: str,
        last_message_file: Path | None,
    ) -> str: ...


class AccessAwareSessionStreamAdapter(SessionStreamAdapter, Protocol):
    """Adapters whose resumed sessions retain the original tool permissions."""

    def build_invocation(
        self, *, resume_access: AccessMode | None = None, **kwargs: Unpack[_InvocationArgs],
    ) -> InvocationSpec: ...
