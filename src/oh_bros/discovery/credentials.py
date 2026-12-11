"""Metadata-only credential fingerprinting for automatic AUTH_EXPIRED recovery.

SECURITY INVARIANT: This module NEVER reads or hashes secret token contents.
It inspects only filesystem metadata (path, mtime_ns, size) to detect when a user
has re-authenticated or refreshed local login files.
"""

from __future__ import annotations

import hashlib
import os
import sys
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from oh_bros.adapters.base import (
    ADAPTER_AUTH_ENV_KEYS,
    apply_safe_env_overrides,
    env_override_has_value,
    is_auth_env_key,
    is_identity_env_key,
)
from oh_bros.contracts import AgentRecord, CredentialFingerprint, utc_now_iso

EMPTY_CREDENTIAL_DIGEST = hashlib.sha256(b"").hexdigest()[:24]

_IDENTITY_DIRECTORIES = {
    "CLAUDE_CONFIG_DIR": (".credentials.json", "settings.json", ".claude.json"),
    "KIMI_CODE_HOME": ("config.toml",),
    "CODEX_HOME": ("auth.json", "config.toml"),
    "CURSOR_CONFIG_DIR": ("cli-config.json",),
    "PI_CODING_AGENT_DIR": ("agent.db", "config.yml", "models.yml", "models.db"),
    "PI_CONFIG_DIR": ("agent/agent.db", "agent/config.yml", "agent/models.yml"),
    "OMP_DIR": ("agent/agent.db", "agent/config.yml", "agent/models.yml"),
    "DSH_HOME": ("llm-deepseek", "profiles/desktop/cordis.patch.yml", "profiles/headless/cordis.yml"),
}
_DEFAULT_IDENTITY_ENV_KEYS = {
    "claude-code": ("CLAUDE_CONFIG_DIR", "AWS_PROFILE", "ANTHROPIC_BASE_URL"),
    "kimi-code": ("KIMI_CODE_HOME",),
    "omp": ("PI_CODING_AGENT_DIR", "PI_CONFIG_DIR", "OMP_DIR"),
    "codex": ("CODEX_HOME", "OPENAI_BASE_URL", "CODEX_BASE_URL"),
    "cursor-agent": ("CURSOR_CONFIG_DIR", "CURSOR_API_ENDPOINT"),
    "deepseek-harness": ("DSH_HOME", "DEEPSEEK_BASE_URL", "DSH_BASE_URL"),
}
_MODEL_ENV_KEYS = {
    "CLAUDE_CODE_USE_BEDROCK", "ANTHROPIC_DEFAULT_OPUS_MODEL", "ANTHROPIC_DEFAULT_SONNET_MODEL",
    "ANTHROPIC_DEFAULT_HAIKU_MODEL", "ANTHROPIC_BASE_URL",
}


def _identity_keys(env_overrides: dict[str, Any] | None) -> list[str]:
    return sorted(key for key in (env_overrides or {}) if is_identity_env_key(key))


def _real_path(path: str | Path) -> str:
    return os.path.normcase(os.path.realpath(Path(path).expanduser()))


def _identity_directory(key: str, value: str) -> Path:
    path = Path(value).expanduser()
    return Path.home() / path if key.upper() == "PI_CONFIG_DIR" and not path.is_absolute() else path


def credential_metadata_env(
    adapter: str, env_overrides: dict[str, Any] | None = None, *, include_defaults: bool = True,
) -> dict[str, str]:
    """Expose non-secret model and identity settings plus markers for credential presence."""
    overrides = {key.upper(): value for key, value in (env_overrides or {}).items()}
    settings = _MODEL_ENV_KEYS | set(_IDENTITY_DIRECTORIES)
    if adapter == "cursor-agent":
        settings.update(("APPDATA", "XDG_CONFIG_HOME"))
    env = apply_safe_env_overrides(
        {key: os.environ[key] for key in settings if include_defaults and key in os.environ},
        {key: value for key, value in overrides.items() if key in settings},
    )
    for key in set(ADAPTER_AUTH_ENV_KEYS.get(adapter, ())) - settings:
        present = env_override_has_value(key, overrides[key]) if key in overrides else include_defaults and bool(os.environ.get(key))
        if present:
            env[key] = "1"
    return env


def credential_binding_missing(
    credential_paths: list[str] | None, env_overrides: dict[str, Any] | None,
) -> bool:
    """Fail closed when a declared credential path or configuration directory is unavailable."""
    overrides = env_overrides or {}
    keys = [key for key in _identity_keys(overrides) if key.upper() in _IDENTITY_DIRECTORIES]
    env = apply_safe_env_overrides({}, {key: overrides[key] for key in keys})
    return any(not Path(path).expanduser().exists() for path in credential_paths or []) or any(
        not env.get(key) or not _identity_directory(key, env[key]).is_dir()
        for key in keys
    )


def derive_account_fingerprint(
    adapter: str,
    provider: str,
    *,
    credential_paths: list[str] | None = None,
    env_overrides: dict[str, Any] | None = None,
) -> str:
    overrides = env_overrides or {}
    keys = _identity_keys(overrides)
    if not credential_paths and not keys:
        return "default"
    env = apply_safe_env_overrides({}, {key: overrides[key] for key in keys})
    identity = [adapter, provider.strip().lower()]
    identity.extend(sorted({_real_path(path) for path in credential_paths or []}))
    for key in keys:
        value = env.get(key, "")
        if value and key.upper() in _IDENTITY_DIRECTORIES:
            value = _real_path(_identity_directory(key, value))
        identity.append(f"{key.upper()}={value}")
    return hashlib.sha256(repr(identity).encode("utf-8")).hexdigest()[:10]


def kimi_credential_files(root: Path) -> list[Path]:
    return sorted(path for path in (root / "credentials").glob("*.json") if path.is_file())


def resolve_omp_agent_dir(env: Mapping[str, str] | None = None, *, allow_default_paths: bool = True) -> Path | None:
    settings = os.environ if env is None else env
    if directory := settings.get("PI_CODING_AGENT_DIR"):
        return Path(directory).expanduser()
    if root := settings.get("OMP_DIR"):
        return Path(root).expanduser() / "agent"
    if config := settings.get("PI_CONFIG_DIR"):
        return _identity_directory("PI_CONFIG_DIR", config) / "agent"
    return Path.home() / ".omp" / "agent" if allow_default_paths else None


def resolve_cursor_config_dir(env: Mapping[str, str] | None = None) -> Path:
    settings = os.environ if env is None else env
    if directory := settings.get("CURSOR_CONFIG_DIR"):
        return Path(directory).expanduser()
    if root := settings.get("XDG_CONFIG_HOME"):
        return Path(root).expanduser() / "cursor"
    return Path.home() / ".cursor"


def cursor_auth_file(env: Mapping[str, str] | None = None) -> Path:
    settings = os.environ if env is None else env
    if sys.platform == "win32":
        roaming = settings.get("APPDATA") or Path.home() / "AppData" / "Roaming"
        return Path(roaming) / "Cursor" / "auth.json"
    if sys.platform == "darwin":
        return Path.home() / ".cursor" / "auth.json"
    root = settings.get("XDG_CONFIG_HOME") or Path.home() / ".config"
    return Path(root).expanduser() / "cursor" / "auth.json"


def _candidate_auth_files(agent_id: str) -> list[Path]:
    if agent_id == "cursor-agent":
        return [cursor_auth_file(), resolve_cursor_config_dir() / "cli-config.json"]
    if agent_id == "omp":
        directory = resolve_omp_agent_dir()
        return [directory / name for name in ("agent.db", "config.yml", "models.yml")] if directory else []
    home = Path.home()
    if agent_id == "kimi-code":
        root = Path(os.environ.get("KIMI_CODE_HOME") or home / ".kimi-code").expanduser()
        return [root / "config.toml", *kimi_credential_files(root)]
    if agent_id == "claude-code":
        return [
            Path(os.environ.get("CLAUDE_CONFIG_DIR") or home / ".claude") / ".credentials.json",
            Path(os.environ.get("CLAUDE_CONFIG_DIR") or home / ".claude") / "settings.json",
            home / ".claude.json",
            home / ".aws" / "credentials",
            home / ".aws" / "config",
        ]
    if agent_id == "codex":
        codex_home = Path(os.environ.get("CODEX_HOME", str(home / ".codex")))
        return [
            codex_home / "auth.json",
            codex_home / "config.toml",
        ]
    if agent_id == "deepseek-harness":
        dsh_home = Path(os.environ.get("DSH_HOME", str(home / ".dsh")))
        return [
            dsh_home / "llm-deepseek",
            dsh_home / "profiles" / "headless" / "cordis.yml",
            dsh_home / "profiles" / "desktop" / "cordis.yml",
            dsh_home / "profiles" / "desktop" / "cordis.patch.yml",
        ]
    return []


def capture_credential_fingerprint(
    agent_id: str,
    *,
    adapter_kind: str | None = None,
    credential_paths: list[str] | None = None,
    env_overrides: dict[str, Any] | None = None,
) -> CredentialFingerprint:
    """Fingerprint bound metadata, or use the adapter's default credential locations."""
    hasher = hashlib.sha256()
    existing_paths: list[str] = []
    kind = adapter_kind or agent_id
    overrides = {key.upper(): value for key, value in (env_overrides or {}).items()}
    identity_keys = _identity_keys(overrides)
    bound = bool(credential_paths or identity_keys)
    identity_env: Mapping[str, str]
    if bound:
        identity_env = apply_safe_env_overrides({}, {key: overrides[key] for key in identity_keys})
        candidates = [Path(path) for path in credential_paths or []]
        for key in identity_keys:
            if identity_env.get(key) and key in _IDENTITY_DIRECTORIES:
                directory = _identity_directory(key, identity_env[key])
                candidates.extend(directory / name for name in _IDENTITY_DIRECTORIES[key])
                if key == "KIMI_CODE_HOME":
                    candidates.extend(kimi_credential_files(directory.expanduser()))
    else:
        identity_keys = sorted(key for key in _DEFAULT_IDENTITY_ENV_KEYS.get(kind, ()) if os.environ.get(key))
        identity_env = os.environ
        candidates = _candidate_auth_files(kind)
    for key in identity_keys:
        value = identity_env.get(key, "")
        if value and key in _IDENTITY_DIRECTORIES:
            value = _real_path(_identity_directory(key, value))
        identity_digest = hashlib.sha256(value.encode("utf-8")).hexdigest()
        hasher.update(f"identity:{key}={identity_digest}\n".encode("utf-8"))

    for path in sorted({_real_path(path) for path in candidates}):
        try:
            st = Path(path).stat()
            existing_paths.append(path)
            hasher.update(f"{path}|{st.st_mtime_ns}|{st.st_size}\n".encode("utf-8"))
        except OSError:
            continue

    env_keys = {key for key in overrides if is_auth_env_key(key) or key.endswith("_PASSWORD")}
    default_auth_keys = set() if bound else set(ADAPTER_AUTH_ENV_KEYS.get(kind, ()))
    for key in sorted((env_keys | default_auth_keys) - set(identity_keys)):
        present = env_override_has_value(key, overrides[key]) if key in overrides else bool(os.environ.get(key))
        # Keep existing default digests when optional credentials are absent.
        if not present and (key not in default_auth_keys or key in ("AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")):
            continue
        hasher.update(f"env:{key}={int(present)}\n".encode("utf-8"))

    return CredentialFingerprint(
        paths=existing_paths,
        digest=hasher.hexdigest()[:24],
        captured_at=utc_now_iso(),
    )


def capture_default_channel_fingerprint(
    channel: str, records: Iterable[AgentRecord | None],
) -> CredentialFingerprint | None:
    if not channel.endswith(":default"):
        return None
    for record in records:
        if record and record.agent_id in ADAPTER_AUTH_ENV_KEYS and record.account_fingerprint == "default" and (
            record.provider_channel == channel
            or any(option.provider_channel == channel for option in record.model_options)
        ):
            return capture_credential_fingerprint(record.agent_id)
    return None
