"""Dynamic discovery engine with <200ms incremental L0 scan and L0-L3 probe matrix."""

from __future__ import annotations

import json
import os
import re
import subprocess
import tempfile
import threading
import time
import tomllib
from collections.abc import Mapping
from contextlib import nullcontext
from importlib import resources
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import yaml

from oh_bros.adapters.base import (
    ADAPTER_AUTH_ENV_KEYS,
    SessionStreamAdapter,
    apply_safe_env_overrides,
    env_override_has_value,
    is_auth_env_key,
)
from oh_bros.adapters.deepseek_harness import (
    DeepSeekHarnessAdapter,
    build_dsh_launcher,
    infer_model_family,
    inspect_dsh_all_model_options,
    inspect_dsh_desktop_model_config,
)
from oh_bros.adapters.registry import get_adapter, resolve_custom_env_overrides
from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AuthState,
    BinaryCandidate,
    BreakerState,
    CredentialStatus,
    ExecutorKind,
    FailureKind,
    HealthLevel,
    ModeProbeResult,
    ModelOption,
    ModelTier,
    TaskBrief,
)
from oh_bros.discovery.credentials import (
    capture_credential_fingerprint,
    capture_default_channel_fingerprint,
    credential_binding_missing,
    credential_metadata_env,
    derive_account_fingerprint,
)
from oh_bros.discovery.locators import (
    IS_WINDOWS,
    locate_claude_code,
    locate_codex,
    locate_custom_cli,
    locate_deepseek_harness,
)
from oh_bros.execution.process_tree import spawn_managed_process
from oh_bros.paths import OhBrosPaths, load_yaml_file, resolve_paths
from oh_bros.routing.circuit_breaker import (
    CircuitBreakerManager,
    account_breaker_key,
    channel_breaker_key,
    classify_failure,
    is_model_catalog_error,
    mode_breaker_key,
    model_breaker_key,
    resolve_channel_key,
)
from oh_bros.storage.sqlite_ledger import Ledger

_SEMVER_RE = re.compile(r"(\d+\.\d+\.\d+(?:[-+][A-Za-z0-9.\-]+)?)")
_CREATE_NO_WINDOW = 0x08000000 if IS_WINDOWS else 0
_TOOL_DEGRADED_RE = re.compile(r"<\s*(?:invoke|function_calls|antml:invoke)\b", re.IGNORECASE)
_DSH_PROBE_LOCK = threading.Lock()
_CREDENTIAL_RANK = {
    CredentialStatus.VERIFIED: 4, CredentialStatus.PRESENT: 3, CredentialStatus.UNKNOWN: 2,
    CredentialStatus.MISSING: 1, CredentialStatus.INVALID: 0,
}


def load_priors() -> dict[str, Any]:
    text = resources.files("oh_bros.assets").joinpath("priors.yaml").read_text(encoding="utf-8")
    data = yaml.safe_load(text)
    return data if isinstance(data, dict) else {}


def classify_model_tier(
    slug: str, *, preferences: dict | None = None, priors: dict | None = None,
) -> tuple[ModelTier, str]:
    preferences = preferences or {}
    explicit = preferences.get("model_tiers")
    if isinstance(explicit, dict):
        for name, tier in explicit.items():
            if isinstance(name, str) and name.casefold() == slug.casefold():
                try:
                    return ModelTier(tier), "explicit"
                except ValueError:
                    break
    default_rules = (load_priors() if priors is None else priors).get("tier_rules")
    override_rules = preferences.get("tier_rules")
    rules = dict(default_rules) if isinstance(default_rules, dict) else {}
    if isinstance(override_rules, dict):
        rules.update(override_rules)
    for tier in ModelTier:
        rule = rules.get(tier.value)
        if isinstance(rule, str) and rule:
            try:
                if re.search(rule, slug, re.IGNORECASE):
                    return tier, "rule"
            except re.error:
                continue
    return ModelTier.WORKHORSE, "inferred"


def summarize_models_by_tier(options: list[ModelOption]) -> dict[str, dict[str, Any]]:
    source_rank = {"explicit": 3, "rule": 2, "metadata": 1, "inferred": 0}
    summary: dict[str, dict[str, Any]] = {}
    for tier in ModelTier:
        matches = [option for option in options if option.tier == tier]
        if matches:
            best = max(matches, key=lambda option: (_CREDENTIAL_RANK[option.credential], source_rank.get(option.tier_src, 0)))
            summary[tier.value] = {
                "rep": best.slug, "count": len(matches), "channel": best.provider_channel, "family": best.family,
            }
    return summary


def _parse_version_tuple(ver: str | None) -> tuple[int, int, int, int]:
    """Return comparable tuple `(major, minor, patch, is_stable)` so stable > prerelease."""
    if not ver:
        return (0, 0, 0, 0)
    m = _SEMVER_RE.search(ver)
    if not m:
        return (0, 0, 0, 0)
    raw = m.group(1)
    core = raw.split("-", 1)[0].split("+", 1)[0]
    parts = [int(x) for x in core.split(".")[:3]]
    while len(parts) < 3:
        parts.append(0)
    is_stable = 0 if "-" in raw else 1
    return (parts[0], parts[1], parts[2], is_stable)


def _run_quick_version(
    agent_id: str, cand: BinaryCandidate, env_overrides: dict[str, Any] | None = None,
    *, strip_inherited_auth: bool = False,
) -> str | None:
    if not cand.accessible:
        return None
    env = apply_safe_env_overrides(
        os.environ.copy(), env_overrides,
        strip_inherited_auth=strip_inherited_auth, adapter_kind=agent_id,
    )
    try:
        if agent_id == "deepseek-harness":
            argv, launcher_env, _ = build_dsh_launcher(cand.path, cand.entry_type, ["--version"])
            env.update(launcher_env)
        else:
            argv = [cand.path, "--version"]
        kwargs: dict[str, Any] = {
            "capture_output": True,
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
            "timeout": 4.0,
            "env": env,
        }
        if IS_WINDOWS:
            kwargs["creationflags"] = _CREATE_NO_WINDOW
        res = subprocess.run(argv, **kwargs)
        combined = f"{res.stdout}\n{res.stderr}".strip()
        m = _SEMVER_RE.search(combined)
        return m.group(1) if m else (combined.splitlines()[0][:64] if combined else None)
    except Exception:
        return None


def _read_json_dict(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError, RecursionError):
        return {}
    return data if isinstance(data, dict) else {}


def _inspect_local_models(
    adapter: str,
    efforts: list[str],
    env: Mapping[str, str],
    *,
    allow_default_paths: bool = True,
) -> tuple[list[ModelOption], str, str, str | None]:
    """Return the option catalog, active provider and catalog source for a harness."""
    home = Path.home()
    if adapter == "claude-code":
        config_dir = env.get("CLAUDE_CONFIG_DIR") or (home / ".claude" if allow_default_paths else None)
        config = _read_json_dict(Path(config_dir) / "settings.json") if config_dir else {}
        config_env = config.get("env")
        settings_env = {**(config_env if isinstance(config_env, dict) else {}), **env}
        aliases = {
            tier: str(settings_env.get(f"ANTHROPIC_DEFAULT_{tier.upper()}_MODEL") or tier)
            for tier in ("opus", "sonnet", "haiku")
        }
        discovered = list(aliases.values())
        default = config.get("model")
        if isinstance(default, str) and default:
            discovered.insert(0, aliases.get(default, default))
        bedrock = str(settings_env.get("CLAUDE_CODE_USE_BEDROCK", "")).lower() not in ("", "0", "false")
        provider = "bedrock" if bedrock else "anthropic"
        base_url = settings_env.get("ANTHROPIC_BASE_URL")
        if not bedrock and isinstance(base_url, str) and base_url.strip():
            try:
                host = (urlsplit(base_url).hostname or "").rstrip(".")
            except ValueError:
                host = ""
            if host != "anthropic.com" and not host.endswith(".anthropic.com"):
                provider = "anthropic-custom"
        has_auth = bool(
            (config_dir and (Path(config_dir) / ".credentials.json").exists())
            or settings_env.get("ANTHROPIC_API_KEY")
            or settings_env.get("ANTHROPIC_AUTH_TOKEN")
            or (bedrock and (
                settings_env.get("AWS_ACCESS_KEY_ID") or settings_env.get("AWS_PROFILE")
                or (allow_default_paths and (home / ".aws" / "credentials").exists())
            ))
        )
        options = [
            ModelOption(
                slug=slug, provider=provider,
                family=infer_model_family(slug, fallback="unknown" if provider == "anthropic-custom" else "anthropic"),
                efforts=efforts,
                credential=CredentialStatus.PRESENT if has_auth else CredentialStatus.UNKNOWN,
            )
            for slug in dict.fromkeys(discovered)
        ]
        return options, provider, "local_settings", options[0].slug

    if adapter == "codex":
        config_dir = env.get("CODEX_HOME") or (home / ".codex" if allow_default_paths else None)
        config = Path(config_dir) if config_dir else None
        cache = _read_json_dict(config / "models_cache.json") if config else {}
        cached_models = cache.get("models")
        models: dict[str, list[str]] = {}
        for item in cached_models if isinstance(cached_models, list) else []:
            if not isinstance(item, dict) or not isinstance(item.get("slug"), str) or not item["slug"]:
                continue
            levels = item.get("supported_reasoning_levels")
            model_efforts = []
            for level in levels if isinstance(levels, list) else []:
                effort = level.get("effort") if isinstance(level, dict) else level
                if isinstance(effort, str) and effort:
                    model_efforts.append(effort)
            models[item["slug"]] = model_efforts or efforts
        settings = {}
        if config:
            try:
                settings = tomllib.loads((config / "config.toml").read_text(encoding="utf-8"))
            except (OSError, ValueError):
                pass
        default = settings.get("model")
        configured_provider = settings.get("model_provider")
        provider = configured_provider.strip().lower() if isinstance(configured_provider, str) else ""
        provider = provider or "openai"
        has_auth = bool(
            (config and (config / "auth.json").exists()) or env.get("OPENAI_API_KEY") or env.get("CODEX_API_KEY")
        )
        source = "models_cache" if models else "unknown"
        slugs = dict.fromkeys([*models, *([default] if isinstance(default, str) and default else [])] or ["default"])
        options = [
            ModelOption(
                slug=slug, provider=provider,
                family=infer_model_family(slug, fallback="openai" if provider == "openai" else "unknown"),
                efforts=models.get(slug, efforts),
                credential=CredentialStatus.PRESENT if has_auth else CredentialStatus.UNKNOWN,
            )
            for slug in slugs
        ]
        return options, provider, source, default if isinstance(default, str) and default else options[0].slug

    if adapter == "deepseek-harness":
        if not allow_default_paths and not env.get("DSH_HOME"):
            return [], "", "unknown", None
        options = inspect_dsh_all_model_options(env=env)
        default_entry, _ = inspect_dsh_desktop_model_config(env=env)
        return options, options[0].provider, "desktop_patch" if default_entry else "profile_scan", options[0].slug

    return [], "", "unknown", None


def _credential_paths(config: dict[str, Any]) -> list[str]:
    paths = config.get("credential_paths")
    return [path for path in paths if isinstance(path, str) and path] if isinstance(paths, list) else []


def _configured_env(config: dict[str, Any]) -> dict[str, str]:
    env = config.get("env")
    return {key: str(value) for key, value in env.items() if isinstance(key, str) and value is not None} if isinstance(env, dict) else {}


def _active_option(record: AgentRecord) -> ModelOption | None:
    options = [option for option in record.model_options if option.provider_channel == record.provider_channel]
    return next((option for option in options if option.slug == record.default_model), options[0] if options else None)


def _select_best_candidate(
    agent_id: str,
    candidates: list[BinaryCandidate],
    *,
    fetch_versions: bool,
    preferred_path: str | None = None,
    env_overrides: dict[str, Any] | None = None,
    strip_inherited_auth: bool = False,
) -> BinaryCandidate | None:
    accessible = [c for c in candidates if c.accessible]
    if not accessible:
        return candidates[0] if candidates else None

    # User config override wins first if accessible
    for c in accessible:
        if c.source == "user_config":
            if fetch_versions and not c.version:
                c.version = _run_quick_version(agent_id, c, env_overrides, strip_inherited_auth=strip_inherited_auth)
            return c

    # In quick mode (no --version re-ranking), keep previously selected candidate if still accessible
    if not fetch_versions and preferred_path:
        for c in accessible:
            if c.path == preferred_path:
                return c

    if fetch_versions:
        for c in accessible:
            if not c.version:
                c.version = _run_quick_version(agent_id, c, env_overrides, strip_inherited_auth=strip_inherited_auth)
        # Prefer highest semantic version (with stable > prerelease); tie-break by source priority
        source_rank = {"path": 4, "msix": 3, "localappdata": 2, "registry": 2, "known": 1}
        accessible.sort(
            key=lambda c: (_parse_version_tuple(c.version), source_rank.get(c.source, 0)),
            reverse=True,
        )
    return accessible[0]


class DiscoveryEngine:
    """Discovers available agents (<200ms L0 incremental) and manages L0-L3 probes."""

    def __init__(
        self,
        ledger: Ledger,
        paths: OhBrosPaths | None = None,
    ) -> None:
        self.ledger = ledger
        self.paths = paths or resolve_paths()
        self.breakers = CircuitBreakerManager(ledger)
        self.priors = load_priors()


    def discover(
        self,
        *,
        mode: str = "quick",
        reset_breaker: str | None = None,
        probe_agents: list[str] | None = None,
        cwd: Path | None = None,
    ) -> list[AgentRecord]:
        if reset_breaker:
            self.breakers.reset(reset_breaker)

        machine = load_yaml_file(self.paths.config_dir / "machine.yaml")
        preferences = load_yaml_file(self.paths.config_dir / "preferences.yaml")
        custom = load_yaml_file(self.paths.config_dir / "custom_agents.yaml").get("agents")
        prior_agents = self.priors.get("agents", {})
        locators = {
            "claude-code": locate_claude_code,
            "codex": locate_codex,
            "deepseek-harness": locate_deepseek_harness,
        }
        records: list[AgentRecord] = []

        def discover_cli(agent_id: str, adapter: str, config: dict[str, Any] | None = None) -> None:
            builtin = config is None
            config = config or {}
            if config.get("command"):
                candidates = locate_custom_cli(str(config["command"]))
            elif adapter in locators:
                candidates = locators[adapter](machine)
            else:
                return

            cached = self.ledger.get_agent_record(agent_id)
            cached_binary = cached.selected_binary if cached else None
            env = _configured_env(config)
            credential_paths = _credential_paths(config)
            metadata = prior_agents.get(adapter, {})
            vendor = str(config.get("vendor") or metadata.get("vendor") or agent_id)
            family = str(config.get("family") or metadata.get("family") or vendor)
            efforts = list(config.get("efforts") or metadata.get("efforts") or ["default"])
            shared = next((record for record in records if record.agent_id == adapter), None)
            account = derive_account_fingerprint(
                adapter, str(config.get("provider") or (shared.provider_channel.split(":", 1)[0] if shared else vendor)),
                credential_paths=credential_paths, env_overrides=env,
            )
            missing_binding = credential_binding_missing(credential_paths, env)
            bound = account != "default"
            selected = _select_best_candidate(
                adapter,
                candidates,
                fetch_versions=mode != "quick" or cached_binary not in {c.path for c in candidates if c.accessible},
                preferred_path=cached_binary,
                env_overrides=env,
                strip_inherited_auth=bound,
            )
            local_env = credential_metadata_env(adapter, env, include_defaults=not bound)
            options, discovered_provider, source, discovered_default = _inspect_local_models(
                adapter, efforts, local_env, allow_default_paths=not bound,
            )
            provider = str(config.get("provider") or discovered_provider or vendor).strip().lower()
            if not config.get("vendor") and provider == discovered_provider and (
                provider == "anthropic-custom" or adapter == "codex"
            ):
                vendor = provider
            shared_channel = (
                shared.provider_channel
                if shared and not shared.provider_channel.startswith(f"{provider}:") and not bound
                else resolve_channel_key(provider, account)
            )
            if shared and provider in {option.provider for option in shared.model_options}:
                shared_channel = resolve_channel_key(provider, account)
            requested_channel = config.get("provider_channel")
            channel = resolve_channel_key(provider, account, requested_channel if isinstance(requested_channel, str) else None)
            notes = [] if builtin else ["Declarative custom CLI agent (custom_agents.yaml)"]
            if not bound and channel != shared_channel:
                notes.append(f"Custom channel '{channel}' has no distinct credential binding. Sharing '{shared_channel}'.")
                channel = shared_channel

            configured_models = config.get("models")
            listed_slugs = (
                [slug for slug in configured_models if isinstance(slug, str) and slug]
                if isinstance(configured_models, list) else []
            )
            configured_default = config.get("model") or config.get("default_model")
            from_provider = [option for option in options if option.provider == provider]
            default_model = str(
                configured_default or (listed_slugs[0] if listed_slugs else None)
                or (discovered_default if discovered_provider == provider else None)
                or (from_provider[0].slug if from_provider else None) or "default"
            )
            inherited = max(
                (option.credential for option in from_provider), key=_CREDENTIAL_RANK.get,
                default=CredentialStatus.UNKNOWN,
            )
            explicit_credentials = bool(credential_paths) or any(
                env_override_has_value(key, value) for key, value in env.items()
                if is_auth_env_key(key) or key.upper().endswith("_PASSWORD")
            )
            if explicit_credentials and inherited == CredentialStatus.UNKNOWN:
                inherited = CredentialStatus.PRESENT
            available = {option.slug.casefold(): option for option in from_provider}
            if listed_slugs:
                options = []
            elif config.get("provider"):
                options = from_provider.copy()
            for slug in dict.fromkeys([default_model, *listed_slugs]):
                if not any(option.provider == provider and option.slug.casefold() == slug.casefold() for option in options):
                    options.append(available.get(slug.casefold()) or ModelOption(
                        slug=slug, provider=provider,
                        family=infer_model_family(slug, fallback=family if provider == vendor or config.get("family") else "unknown"),
                        efforts=efforts, credential=inherited,
                    ))

            for option in options:
                option.account_fingerprint = account
                option.provider_channel = channel if option.provider == provider else resolve_channel_key(option.provider, account)
                if missing_binding:
                    option.credential = CredentialStatus.MISSING
                elif option.provider == provider and explicit_credentials and option.credential == CredentialStatus.UNKNOWN:
                    option.credential = CredentialStatus.PRESENT
            if missing_binding:
                notes.append("Declared credential path or configuration directory is unavailable.")

            binary = selected.path if selected and selected.accessible else None
            same_binary = bool(cached and binary and cached.selected_binary == binary)
            version = (selected.version or (cached.version if same_binary else None)) if binary else None
            version_changed = bool(same_binary and cached.version and version and cached.version != version)
            if version_changed:
                notes.append(f"Version changed ({cached.version} -> {version}). L3 probes invalidated.")
            if not binary:
                notes.append("Not installed or inaccessible on this machine.")

            modes = dict(cached.mode_probes) if same_binary and not version_changed else {}
            health = HealthLevel.ABSENT
            if binary:
                health = HealthLevel.L2 if version or not builtin else HealthLevel.L0
                if any(probe.passed for probe in modes.values()):
                    health = HealthLevel.L3
            default_option = next(
                (option for option in options if option.provider_channel == channel and option.slug == default_model), None
            )
            shared_fingerprint = capture_default_channel_fingerprint(channel, records) if not builtin and not bound else None
            rec = AgentRecord(
                agent_id=agent_id,
                adapter=adapter if builtin or config.get("adapter") else None,
                display_name=str(config.get("display_name") or (metadata.get("display_name") if builtin else None) or agent_id),
                vendor=vendor,
                family=default_option.family if default_option else family,
                provider_channel=channel,
                account_fingerprint=account,
                max_concurrency=config.get("max_concurrency"),
                env_keys=sorted(env),
                capabilities=list(config.get("capabilities", metadata.get("capabilities", ["code_read"]))),
                candidates=candidates,
                selected_binary=binary,
                selected_entry_type=selected.entry_type if binary else "exe",
                version=version,
                health=health,
                models_source=source if builtin else "custom_agents.yaml",
                default_model=default_model,
                model_options=options,
                efforts=efforts,
                mode_probes=modes,
                credential_fingerprint=shared_fingerprint or capture_credential_fingerprint(
                    agent_id, adapter_kind=adapter, credential_paths=credential_paths, env_overrides=env,
                ),
                scorecard=self.ledger.get_scorecard(agent_id),
                notes=notes,
            )
            self._supplement_catalog(rec, preferences, missing_binding)
            if same_binary and not version_changed and cached.credential_fingerprint.digest == rec.credential_fingerprint.digest:
                verified_channels = {
                    option.provider_channel for option in cached.model_options if option.credential == CredentialStatus.VERIFIED
                }
                for option in rec.model_options:
                    if option.provider_channel in verified_channels and not missing_binding:
                        option.credential = CredentialStatus.VERIFIED
            self._refresh_channel_states(rec)
            if mode == "probe" and binary and not missing_binding and (probe_agents is None or agent_id in probe_agents):
                self._run_l3_probes(rec, cwd=cwd or Path.cwd())

            self._summarize(rec, preferences)
            if builtin and adapter == "codex":
                rec.models = rec.models[:12]
            self.ledger.save_agent_record(rec)
            records.append(rec)

        for agent_id in locators:
            discover_cli(agent_id, agent_id)
        if isinstance(custom, dict):
            for agent_id, config in custom.items():
                if isinstance(agent_id, str) and isinstance(config, dict) and agent_id not in locators:
                    discover_cli(agent_id, str(config.get("adapter") or "generic_cli"), config)

        for agent_id in ("native:research", "native:browser", "native:self"):
            metadata = prior_agents.get(agent_id, {})
            channel = resolve_channel_key("google")
            rec = AgentRecord(
                agent_id=agent_id,
                display_name=str(metadata.get("display_name", agent_id)),
                vendor="google",
                family="google",
                executor=ExecutorKind.NATIVE,
                provider_channel=channel,
                capabilities=list(metadata.get("capabilities", [])),
                selected_binary="native",
                selected_entry_type="native",
                version="host-builtin",
                health=HealthLevel.L3,
                auth_state=AuthState.VERIFIED,
                models_source="antigravity_host",
                default_model="host-default",
                model_options=[
                    ModelOption(
                        slug="host-default", provider="google", provider_channel=channel, family="google",
                        efforts=["default"], credential=CredentialStatus.VERIFIED,
                    )
                ],
                efforts=["default"],
                mode_probes={"read_only": ModeProbeResult(mode="read_only", passed=True, reason="native host")},
                scorecard=self.ledger.get_scorecard(agent_id),
            )
            self._supplement_catalog(rec, preferences, False)
            self._summarize(rec, preferences)
            self.ledger.save_agent_record(rec)
            records.append(rec)

        return records

    def _supplement_catalog(
        self, rec: AgentRecord, preferences: dict[str, Any], missing_binding: bool,
    ) -> None:
        catalog = preferences.get("model_catalog")
        entries = catalog.get(rec.agent_id) if isinstance(catalog, dict) else None
        if not isinstance(entries, dict):
            return
        seen = {(option.provider, option.slug.casefold()) for option in rec.model_options}
        for name, slugs in entries.items():
            if not isinstance(name, str) or not name.strip() or not isinstance(slugs, list):
                continue
            name = name.strip().lower()
            template = max(
                (option for option in rec.model_options if option.provider == name),
                key=lambda option: _CREDENTIAL_RANK[option.credential],
                default=None,
            )
            for slug in slugs:
                if not isinstance(slug, str) or not slug.strip():
                    continue
                slug = slug.strip()
                key = (name, slug.casefold())
                if key in seen:
                    continue
                seen.add(key)
                rec.model_options.append(ModelOption(
                    slug=slug,
                    provider=name,
                    provider_channel=template.provider_channel if template else resolve_channel_key(name, rec.account_fingerprint),
                    account_fingerprint=template.account_fingerprint if template else rec.account_fingerprint,
                    family=infer_model_family(slug, fallback=rec.family if name == rec.vendor else "unknown"),
                    credential=(
                        CredentialStatus.MISSING if missing_binding else
                        template.credential if template else CredentialStatus.UNKNOWN
                    ),
                    efforts=rec.efforts,
                    catalog_src="user",
                ))

    def _summarize(self, rec: AgentRecord, preferences: dict[str, Any]) -> None:
        for option in rec.model_options:
            option.tier, option.tier_src = classify_model_tier(option.slug, preferences=preferences, priors=self.priors)
        rec.models = [option.slug for option in rec.model_options]
        rec.models_by_tier = summarize_models_by_tier(rec.model_options)

    def _refresh_channel_states(self, rec: AgentRecord) -> None:
        fp = rec.credential_fingerprint
        channel_breakers = {
            channel: self.breakers.evaluate(channel_breaker_key(channel), current_cred_fingerprint=fp)
            for channel in {option.provider_channel for option in rec.model_options}
        }
        for option in rec.model_options:
            breaker = channel_breakers[option.provider_channel]
            if breaker.state == BreakerState.OPEN and breaker.failure_kind == FailureKind.AUTH_EXPIRED:
                option.credential = CredentialStatus.INVALID
        rec.breaker = channel_breakers.get(rec.provider_channel)
        if len(channel_breakers) <= 1 and (rec.breaker is None or rec.breaker.state == BreakerState.CLOSED):
            rec.breaker = self.breakers.evaluate(
                account_breaker_key(rec.vendor, rec.account_fingerprint), current_cred_fingerprint=fp,
            )
        statuses = {option.credential for option in rec.model_options}
        if statuses & {CredentialStatus.VERIFIED, CredentialStatus.PRESENT}:
            rec.auth_state = AuthState.VERIFIED
        elif CredentialStatus.UNKNOWN in statuses or not statuses:
            rec.auth_state = AuthState.UNKNOWN
        else:
            rec.auth_state = AuthState.REQUIRED


    def _run_l3_probes(self, rec: AgentRecord, *, cwd: Path) -> None:
        """Probe the active channel through the same adapter used to execute tasks."""
        adapter = get_adapter(rec.agent_id, self.paths, adapter_kind=rec.adapter)
        env_overrides = resolve_custom_env_overrides(rec.agent_id, self.paths)
        active = _active_option(rec)
        modes = (AccessMode.READ_ONLY, AccessMode.WRITE) if rec.adapter == "codex" else (AccessMode.READ_ONLY,)
        prompt = "Reply with exactly the single token: OH_BROS_PROBE_OK. Do not edit any files."
        self.paths.cache_dir.mkdir(parents=True, exist_ok=True)
        is_dsh = isinstance(adapter, DeepSeekHarnessAdapter)
        overlay_path = self.paths.cache_dir / f"dsh_probe_{os.getpid()}.yml" if is_dsh else None
        with tempfile.TemporaryDirectory(prefix="probe_", dir=self.paths.cache_dir) as directory:
            for mode in modes:
                with _DSH_PROBE_LOCK if is_dsh else nullcontext():
                    try:
                        result = self._probe_mode(
                            adapter, rec, mode, prompt, cwd, Path(directory), active, env_overrides, overlay_path,
                        )
                    finally:
                        if overlay_path:
                            overlay_path.unlink(missing_ok=True)
                rec.mode_probes[mode.value] = result
                self._apply_probe_outcome(rec, rec.version or "unknown", mode.value, result)

        if any(result.passed for result in rec.mode_probes.values()):
            rec.health = HealthLevel.L3

    def _probe_mode(
        self,
        adapter: SessionStreamAdapter,
        rec: AgentRecord,
        mode: AccessMode,
        prompt: str,
        cwd: Path,
        attempt_dir: Path,
        active: ModelOption | None,
        env_overrides: dict[str, str],
        overlay_path: Path | None = None,
    ) -> ModeProbeResult:
        probe_options = {"overlay_path": overlay_path} if overlay_path else {}
        efforts = (active.efforts if active else None) or rec.efforts
        spec = adapter.build_invocation(
            agent=rec,
            brief=TaskBrief(goal=prompt, access=mode),
            prompt_text=prompt,
            cwd=cwd,
            attempt_dir=attempt_dir,
            model=rec.default_model if rec.default_model != "default" else None,
            effort="low" if "low" in efforts else None,
            resume_session_id=None,
            fallback_write_sandbox=False,
            provider=active.provider if active else None,
            env_overrides=env_overrides,
            **probe_options,
        )
        timeout = 35.0
        if rec.adapter == "codex":
            timeout = 30.0
            if isinstance(spec.argv, list):
                spec.argv.insert(-1, "--ephemeral")
        elif overlay_path:
            timeout = 45.0
        return self._exec_probe(
            argv=spec.argv, cwd=spec.cwd, stdin_bytes=spec.stdin_bytes,
            timeout_s=timeout, env=spec.env, adapter=adapter,
        )

    def _exec_probe(
        self,
        *,
        argv: list[str] | str,
        cwd: Path,
        stdin_bytes: bytes,
        timeout_s: float,
        env: dict[str, str],
        adapter: SessionStreamAdapter,
    ) -> ModeProbeResult:
        start = time.monotonic()
        try:
            mp = spawn_managed_process(argv, cwd=cwd, env=env, stdin_bytes=stdin_bytes)
        except OSError as error:
            return ModeProbeResult(mode="", passed=False, reason=f"Could not start probe: {error}")
        try:
            try:
                stdout_bytes, stderr_bytes = mp.popen.communicate(timeout=timeout_s)
            except subprocess.TimeoutExpired:
                mp.terminate_tree()
                try:
                    mp.popen.communicate(timeout=2.0)
                except subprocess.TimeoutExpired:
                    pass
                return ModeProbeResult(
                    mode="", passed=False,
                    reason=f"Probe timed out after {timeout_s:.0f}s (possible sandbox/approval hang).",
                    duration_s=round(time.monotonic() - start, 2),
                )
        finally:
            mp.close()

        duration = round(time.monotonic() - start, 2)
        stdout_text = stdout_bytes.decode("utf-8", errors="replace")
        stderr_text = stderr_bytes.decode("utf-8", errors="replace")
        tool_degraded = bool(_TOOL_DEGRADED_RE.search(stdout_text))
        errors = [
            event.text or ""
            for line in stdout_text.splitlines()
            if (event := adapter.parse_event_line(line)) is not None and event.kind == "error"
        ]
        kind, detail = classify_failure(
            exit_code=mp.popen.returncode if mp.popen.returncode is not None else 1,
            stdout_text=stdout_text,
            stderr_text=stderr_text,
            tool_degraded=tool_degraded,
            event_errors=errors,
        )
        return ModeProbeResult(
            mode="", passed=kind == FailureKind.NONE,
            reason="ok" if kind == FailureKind.NONE else f"{kind.value}: {detail}",
            tool_degraded=tool_degraded, duration_s=duration,
        )

    def _apply_probe_outcome(
        self,
        rec: AgentRecord,
        version: str,
        mode_name: str,
        res: ModeProbeResult,
    ) -> None:
        res.mode = mode_name
        mode_key = mode_breaker_key(rec.agent_id, version, mode_name)
        channel = resolve_channel_key(
            rec.vendor, rec.account_fingerprint, rec.provider_channel if rec.provider_channel != "default" else None,
        )
        keys = [channel_breaker_key(channel)]
        if len({option.provider_channel for option in rec.model_options}) <= 1:
            keys.append(account_breaker_key(rec.vendor, rec.account_fingerprint))
        active_options = [option for option in rec.model_options if option.provider_channel == channel]
        reason = res.reason or "probe failed"
        if res.passed or reason.startswith(f"{FailureKind.AUTH_EXPIRED.value}:"):
            # A probe can refresh credential metadata while it runs.
            custom = load_yaml_file(self.paths.config_dir / "custom_agents.yaml").get("agents")
            config = custom.get(rec.agent_id) if isinstance(custom, dict) else None
            config = config if isinstance(config, dict) else {}
            shared_fingerprint = None
            if rec.account_fingerprint == "default" and rec.agent_id not in ADAPTER_AUTH_ENV_KEYS:
                shared_fingerprint = capture_default_channel_fingerprint(
                    channel, (self.ledger.get_agent_record(adapter) for adapter in ADAPTER_AUTH_ENV_KEYS),
                )
            rec.credential_fingerprint = shared_fingerprint or capture_credential_fingerprint(
                rec.agent_id, adapter_kind=rec.adapter, credential_paths=_credential_paths(config),
                env_overrides=_configured_env(config),
            )

        if res.passed:
            self.breakers.record_success(mode_key)
            for key in keys:
                self.breakers.record_success(key)
            if rec.default_model:
                self.breakers.record_success(model_breaker_key(channel, rec.default_model))
            for option in active_options:
                option.credential = CredentialStatus.VERIFIED
            rec.auth_state = AuthState.VERIFIED
        else:
            channel_failures = {
                FailureKind.AUTH_EXPIRED, FailureKind.QUOTA_EXHAUSTED, FailureKind.RATE_LIMITED,
            }
            kind = next((kind for kind in channel_failures if reason.startswith(f"{kind.value}:")), None)
            if rec.default_model and is_model_catalog_error(reason):
                self.breakers.record_failure(
                    key=model_breaker_key(channel, rec.default_model), failure_kind=FailureKind.CRASH, reason=reason,
                )
            elif kind:
                if kind == FailureKind.AUTH_EXPIRED:
                    for option in active_options:
                        option.credential = CredentialStatus.INVALID
                metadata = self.priors.get("agents", {}).get(rec.adapter or rec.agent_id, {})
                for key in keys:
                    self.breakers.record_failure(
                        key=key, failure_kind=kind, reason=reason,
                        remediation=str(metadata.get("remediation_auth", "")) if kind == FailureKind.AUTH_EXPIRED else "",
                        cred_fingerprint=rec.credential_fingerprint,
                    )
                if kind == FailureKind.AUTH_EXPIRED and not rec.model_options:
                    rec.auth_state = AuthState.REQUIRED
            elif res.tool_degraded:
                self.breakers.record_failure(key=mode_key, failure_kind=FailureKind.TOOL_DEGRADED, reason=reason)
            elif not reason.startswith(f"{FailureKind.TRANSIENT_ERROR.value}:"):
                self.breakers.record_failure(key=mode_key, failure_kind=FailureKind.SANDBOX_BROKEN, reason=reason)
                rec.notes.append(f"Mode '{mode_name}' circuit-broken: {reason[:120]}")
        if rec.model_options:
            self._refresh_channel_states(rec)
        else:
            rec.breaker = self.breakers.evaluate(keys[0], current_cred_fingerprint=rec.credential_fingerprint)
        rec.models_by_tier = summarize_models_by_tier(rec.model_options)
