"""Dynamic discovery engine with <200ms incremental L0 scan and L0-L3 probe matrix."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import threading
import time
import tomllib
import uuid
from collections import Counter
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
from importlib import resources
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import yaml

from oh_bros.discovery.circuit_breaker import CircuitBreakerManager
from oh_bros.runtime_primitives import (
    spawn_managed_process, ActivityWatchdog, account_breaker_key, channel_breaker_key, channel_failure, classify_failure,
    is_model_catalog_error, matching_account_failure, mode_breaker_key, model_breaker_key, resolve_channel_key,
    resolve_model_binding, single_channel_account,
)
from oh_bros.sandbox_rules import (
    SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED, detect_sandbox_error_signature, diff_critical_host_metadata,
    resolve_sandbox_mode, snapshot_critical_host_metadata,
)
from oh_bros.adapters.antigravity import (
    ANTIGRAVITY_EFFORTS, AntigravityModelPolicyError, AntigravitySandboxPolicyError,
    antigravity_argv, antigravity_model_effort, build_antigravity_env, is_gemini_model,
)
from oh_bros.adapters.base import (
    ADAPTER_AUTH_ENV_KEYS,
    SessionStreamAdapter,
    apply_safe_env_overrides,
    env_override_has_value,
    is_auth_env_key,
)
from oh_bros.adapters.cursor_agent import (
    CursorModelPolicyError,
    CursorSandboxPolicyError,
    _cursor_model_effort,
    build_cursor_agent_launcher,
    is_grok_model,
)
from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AuthState,
    BinaryCandidate,
    BreakerState,
    CircuitBreakerRecord,
    CredentialFingerprint,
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
    antigravity_adc_enabled,
    capture_credential_fingerprint,
    capture_default_channel_fingerprint,
    credential_binding_missing,
    credential_metadata_env,
    cursor_auth_file,
    derive_account_fingerprint,
    kimi_credential_files,
    resolve_antigravity_adc_file,
    resolve_antigravity_settings_file,
    resolve_cursor_config_dir,
    resolve_omp_agent_dir,
)
from oh_bros.discovery.locators import (
    IS_WINDOWS,
    _check_accessible,
    _dedupe_candidates,
    _locate_from_machine_override,
    _locate_on_path,
    locate_antigravity,
    locate_claude_code,
    locate_codex,
    locate_cursor_agent,
    locate_custom_cli,
    locate_deepseek_harness,
    locate_kimi_code,
    locate_omp,
)
from oh_bros.host_family import infer_model_family, resolve_host_native_family
from oh_bros.paths import OhBrosPaths, load_yaml_file, resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger

_SEMVER_RE = re.compile(r"(\d+\.\d+\.\d+(?:[-+][A-Za-z0-9.\-]+)?)")
_CREATE_NO_WINDOW = 0x08000000 if IS_WINDOWS else 0
_TOOL_DEGRADED_RE = re.compile(r"<\s*(?:invoke|function_calls|antml:invoke)\b", re.IGNORECASE)
_DSH_PROBE_LOCK = threading.Lock()
_OMP_PROBE_LOCK = threading.Lock()
_PROBE_NONCE_FILE = ".oh_bros_probe_nonce.txt"
_SHELL_TOOLS = frozenset({"command_execution", "pwsh", "bash", "shell"})
_PROBE_TIMEOUTS = {"codex": 45.0, "deepseek-harness": 15.0, "claude-code": 25.0, "kimi-code": 60.0,
                   "omp": 90.0, "cursor-agent": 45.0, "antigravity": 90.0}
_CHANNEL_PROBE_FAILURES = frozenset({
    FailureKind.AUTH_EXPIRED, FailureKind.QUOTA_EXHAUSTED, FailureKind.RATE_LIMITED,
})
_PROVIDER_FAILURES = _CHANNEL_PROBE_FAILURES | {FailureKind.TRANSIENT_ERROR}
_CREDENTIAL_RANK = {
    CredentialStatus.VERIFIED: 4, CredentialStatus.PRESENT: 3, CredentialStatus.UNKNOWN: 2,
    CredentialStatus.MISSING: 1, CredentialStatus.INVALID: 0,
}
_KNOWN_CUSTOM_AGENT_KEYS = frozenset({
    "adapter", "display_name", "vendor", "family", "provider", "provider_channel", "command",
    "args", "read_only_args", "write_args", "model", "model_flag", "default_model", "models",
    "effort_flag", "effort_map", "effort_env", "default_effort", "efforts", "buffers_tool_start",
    "capabilities", "credential_paths", "env", "max_concurrency", "tier", "model_tiers",
})


def _normalize_mirror_text(text: str) -> str:
    """Normalize Rust Debug-escaped stderr output so mirrored failures compare as plain text."""
    cleaned = re.sub(r'\\+"', '"', text)
    cleaned = re.sub(r"\\+", r"\\", cleaned)
    return " ".join(cleaned.casefold().split())


def _unexplained_stderr_sandbox_tag(stderr_text: str, recovered_failed_shells: Sequence[str]) -> str | None:
    """Return the sandbox tag left on stderr after subtracting recovered shell failures mirrored there."""
    if not detect_sandbox_error_signature(stderr_text):
        return None
    residual = _normalize_mirror_text(stderr_text)
    for output in recovered_failed_shells:
        full = _normalize_mirror_text(output)
        if full and detect_sandbox_error_signature(full) and full in residual:
            residual = residual.replace(full, " | ", 1)
            continue
        for line in output.splitlines():
            part = _normalize_mirror_text(line)
            if part and detect_sandbox_error_signature(part) and part in residual:
                residual = residual.replace(part, " | ", 1)
    return detect_sandbox_error_signature(residual)


def load_priors() -> dict[str, Any]:
    text = resources.files("oh_bros.assets").joinpath("priors.yaml").read_text(encoding="utf-8")
    data = yaml.safe_load(text)
    return data if isinstance(data, dict) else {}


def classify_model_tier(
    slug: str, *, preferences: dict | None = None, priors: dict | None = None, default_tier: str | None = None,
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
    for tier in (ModelTier.FAST, ModelTier.FLAGSHIP, ModelTier.WORKHORSE):
        rule = rules.get(tier.value)
        if isinstance(rule, str) and rule:
            try:
                if re.search(rule, slug, re.IGNORECASE):
                    return tier, "rule"
            except re.error:
                continue
    if default_tier is not None:
        try:
            return ModelTier(default_tier), "metadata"
        except ValueError:
            pass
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
    if agent_id == "cursor-agent" and IS_WINDOWS and env_overrides:
        env_overrides = {key.upper(): value for key, value in env_overrides.items()}
    if agent_id == "antigravity":
        env = build_antigravity_env(os.environ, env_overrides, strip_inherited_auth=strip_inherited_auth)
    elif agent_id == "omp":
        from oh_bros.adapters.omp import build_omp_env

        env = build_omp_env(
            os.environ, env_overrides, strip_inherited_auth=strip_inherited_auth, set_no_pty=True,
        )
    else:
        env = apply_safe_env_overrides(
            os.environ.copy(), env_overrides,
            strip_inherited_auth=strip_inherited_auth, adapter_kind=agent_id,
        )
    try:
        if agent_id == "deepseek-harness":
            from oh_bros.adapters.deepseek_harness import build_dsh_launcher

            argv, launcher_env, _ = build_dsh_launcher(cand.path, cand.entry_type, ["--version"])
            env.update(launcher_env)
        elif agent_id == "antigravity":
            argv = antigravity_argv(cand.path, ["--version"])
        elif agent_id == "cursor-agent":
            argv, launcher_env, _ = build_cursor_agent_launcher(cand.path, cand.entry_type, ["--version"])
            for key, value in launcher_env.items():
                env.setdefault(key, value)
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
        if agent_id == "antigravity":
            kwargs["stdin"] = subprocess.DEVNULL
        if IS_WINDOWS:
            kwargs["creationflags"] = _CREATE_NO_WINDOW
        res = subprocess.run(argv, **kwargs)
        combined = f"{res.stdout}\n{res.stderr}".strip()
        m = _SEMVER_RE.search(combined)
        if agent_id in ("kimi-code", "omp", "cursor-agent", "antigravity"):
            # Startup diagnostics can quote local configuration. Expose only a parsed version.
            return m.group(1) if res.returncode == 0 and m else None
        return m.group(1) if m else (combined.splitlines()[0][:64] if combined else None)
    except Exception:
        return None


def _read_json_dict(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError, RecursionError):
        return {}
    return data if isinstance(data, dict) else {}


def _is_openai_endpoint(url: str) -> bool:
    try:
        host = (urlsplit(url).hostname or "").rstrip(".")
    except ValueError:
        return False
    return host == "openai.com" or host.endswith(".openai.com")


def _codex_uses_proxy(env_overrides: Mapping[str, str]) -> bool:
    keys = ("OPENAI_BASE_URL", "CODEX_BASE_URL")
    endpoints = apply_safe_env_overrides(
        {key: os.environ[key] for key in keys if key in os.environ},
        {key.upper(): value for key, value in env_overrides.items() if key.upper() in keys},
    )
    return any(not _is_openai_endpoint(url) for key in keys if (url := endpoints.get(key, "").strip()))


def _nonempty_string(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _kimi_provider_authenticated(settings: dict[str, Any], have_login: bool) -> bool:
    if _nonempty_string(settings.get("api_key")):
        return True
    env = settings.get("env")
    if isinstance(env, dict) and any(is_auth_env_key(k) and _nonempty_string(v) for k, v in env.items()):
        return True
    oauth = settings.get("oauth")
    if isinstance(oauth, dict) and "storage" in oauth:
        if oauth["storage"] == "file" or not any(
            _nonempty_string(oauth.get(key)) for key in ("access_token", "refresh_token", "token")
        ):
            return have_login
    return _nonempty_string(oauth) if isinstance(oauth, str) else bool(oauth)


def parse_antigravity_models_output(text: str) -> list[str]:
    slugs: dict[str, None] = {}
    for line in re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", text).splitlines():
        column = line.split("\t", 1)[0].strip()
        if not column:
            continue
        slug = column.split(None, 1)[0]
        if slug.casefold() in ("model-id", "model-name", "model-slug"):
            continue
        if re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._]*-[a-zA-Z0-9][a-zA-Z0-9._-]*", slug):
            slugs[slug] = None
    return list(slugs)


def antigravity_model_sort_key(slug: str) -> tuple[bool, int, tuple[int, ...], int, str, str]:
    base = slug.strip().casefold()
    family = re.search(r"-(neon|carbon|hydrogen)(?:-|$)", base)
    rank = {"neon": 0, "carbon": 1, "hydrogen": 3}.get(family[1] if family else "", 2)
    version = re.match(r"gemini-(\d{1,10}(?:\.\d{1,10})*)", base)
    numbers = tuple(-int(n) for n in version[1].split(".")) if version else ()
    effort = antigravity_model_effort(base)
    effort_rank = -1 - ANTIGRAVITY_EFFORTS.index(effort) if effort else 0
    return base != "gemini-4-neon-xhigh", rank, (*numbers, 1), effort_rank, base, slug


def select_antigravity_default(slugs: Sequence[str], configured: str | None = None) -> str | None:
    if is_gemini_model(configured):
        return configured.strip()
    return min((s for s in slugs if is_gemini_model(s)), key=antigravity_model_sort_key, default=None)


def _antigravity_query(
    binary: str, args: list[str], env: dict[str, str], *, timeout: float = 15.0,
) -> subprocess.CompletedProcess[str] | None:
    platform_kwargs: dict[str, Any] = {"creationflags": _CREATE_NO_WINDOW} if IS_WINDOWS else {}
    try:
        return subprocess.run(
            antigravity_argv(binary, args), stdin=subprocess.DEVNULL, capture_output=True, text=True,
            encoding="utf-8", errors="replace", timeout=timeout, env=env, **platform_kwargs,
        )
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return None


_AGY_AUTH_MISSING = re.compile(r"not (?:signed|logged) in|unauthenticated|(?:authentication|login) required", re.I)


def inspect_antigravity_auth(
    binary: str | None, env_overrides: dict[str, str], *, bound: bool, allow_live: bool,
) -> tuple[CredentialStatus, str | None]:
    """The second value is transient HMAC input only. Never log or persist the login response."""
    env = build_antigravity_env(os.environ, env_overrides, strip_inherited_auth=bound)
    if _nonempty_string(env.get("GEMINI_API_KEY")):
        if _read_json_dict(resolve_antigravity_settings_file()).get("modelProvider") == "gemini":
            return CredentialStatus.PRESENT, "api_key"
    if antigravity_adc_enabled(env):
        try:
            if resolve_antigravity_adc_file(env).is_file():
                return CredentialStatus.PRESENT, "adc"
        except (OSError, ValueError, RuntimeError):
            return CredentialStatus.UNKNOWN, None
    if bound:
        return CredentialStatus.MISSING, None
    if allow_live and binary:
        result = _antigravity_query(binary, ["login", "--status"], env, timeout=10.0)
        if result is not None:
            output = result.stdout.strip().casefold()
            first_line = output.splitlines()[0].strip() if output else ""
            if result.returncode == 0 and first_line.startswith("signed in as "):
                return CredentialStatus.PRESENT, first_line
            if result.returncode == 1 or (result.returncode and _AGY_AUTH_MISSING.search(f"{output}\n{result.stderr}")):
                return CredentialStatus.MISSING, None
    return CredentialStatus.UNKNOWN, None


def _inspect_antigravity_models(
    candidate: BinaryCandidate | None, env_overrides: dict[str, str], *,
    bound: bool, cached: AgentRecord | None, fetch_live: bool,
    refresh_errors: list[str] | None = None,
) -> tuple[list[ModelOption], str, str, str | None, CredentialStatus, str | None]:
    binary = candidate.path if candidate and candidate.accessible else None
    credential, tag = inspect_antigravity_auth(binary, env_overrides, bound=bound, allow_live=fetch_live)
    slugs = [o.slug for o in cached.model_options if o.catalog_src != "user"] if cached else []
    source = cached.models_source if cached and slugs else "inferred"
    if fetch_live and binary and credential != CredentialStatus.MISSING:
        env = build_antigravity_env(os.environ, env_overrides, strip_inherited_auth=bound)
        result = _antigravity_query(binary, ["models"], env, timeout=25.0)
        if result is not None:
            if result.returncode == 0:
                slugs = parse_antigravity_models_output(result.stdout)
                source = "agy models"
            else:
                failure, _ = classify_failure(
                    exit_code=result.returncode, stdout_text=result.stdout, stderr_text=result.stderr,
                )
                if failure == FailureKind.AUTH_EXPIRED or _AGY_AUTH_MISSING.search(f"{result.stdout}\n{result.stderr}"):
                    credential = CredentialStatus.MISSING
        if refresh_errors is not None and credential != CredentialStatus.MISSING and (result is None or result.returncode):
            fallback = "Retaining cached models." if slugs else "No cached models available."
            refresh_errors.append(
                f"Failed to refresh Antigravity model catalog (agy models timeout or CLI error). {fallback}"
            )
    options = [
        ModelOption(slug=slug, provider="antigravity", family="google", credential=credential,
                    efforts=[antigravity_model_effort(slug) or "default"])
        for slug in slugs if is_gemini_model(slug)
    ]
    return options, "antigravity", source, select_antigravity_default(slugs), credential, tag


def _apply_antigravity_catalog(rec: AgentRecord, configured: str | None = None) -> None:
    dropped = dict.fromkeys(o.slug for o in rec.model_options if not is_gemini_model(o.slug))
    if dropped:
        rec.notes.append(f"Antigravity CLI dropped non-Gemini configured models: {', '.join(dropped)}.")
        rec.model_options = [o for o in rec.model_options if o.slug not in dropped]
    rec.model_options.sort(key=lambda o: antigravity_model_sort_key(o.slug))
    rec.default_model = select_antigravity_default([o.slug for o in rec.model_options], configured)
    if rec.model_options:
        rec.family = "google"
    for option in rec.model_options:
        option.family = "google"
        # Catalog additions run under this CLI's credential, even if labeled "google".
        if option.catalog_src == "user":
            option.provider_channel = rec.provider_channel
            option.account_fingerprint = rec.account_fingerprint
        option.efforts = [antigravity_model_effort(option.slug) or "default"]
    rec.efforts = [antigravity_model_effort(rec.default_model or "") or "default"]


def parse_cursor_agent_models_output(text: str) -> tuple[list[str], str | None]:
    slugs: dict[str, None] = {}
    current = default = None
    for row in re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", text).splitlines():
        row = re.sub(r"^[-*•]\s+", "", row.strip())
        if row.casefold().startswith(("available models", "no models available", "tip:")):
            continue
        if row.casefold() in {"model", "models", "id", "name", "slug"}:
            continue
        match = re.fullmatch(r"([A-Za-z0-9._:/,-]+(?:\[[^\[\]]*\])?)(\s+-\s+.+|\s+\(.*\)|\s{2,}\S.*)?", row)
        if not match:
            continue
        slug, label = match.groups("")
        slugs[slug] = None
        for flags in re.findall(r"\(([^()]*)\)", label.casefold()):
            markers = {flag.strip() for flag in flags.split(",")}
            if "current" in markers:
                current = slug
            if "default" in markers:
                default = slug
    return list(slugs), current or default


def _cursor_auth_present(path: Path) -> bool:
    try:
        metadata = path.stat()
        return stat.S_ISREG(metadata.st_mode) and metadata.st_size > 2
    except OSError:
        return False


def _infer_cursor_model_efforts(slug: str, fallback: list[str]) -> list[str]:
    effort = _cursor_model_effort(slug)
    if effort:
        return [effort]
    return ["default"] if is_grok_model(slug) else list(fallback)


def _native_self_tier(name: str, preferences: dict[str, Any], priors: dict[str, Any]) -> tuple[ModelTier, str]:
    tier, source = classify_model_tier(name, preferences=preferences, priors=priors)
    # A host effort suffix is not evidence of a flagship model. Honor explicit slug overrides.
    if source != "explicit" and name.casefold().endswith("-max"):
        return classify_model_tier(name[:-4], preferences=preferences, priors=priors)
    return tier, source


def _native_self_model(
    paths: OhBrosPaths, family: str, preferences: dict[str, Any], priors: dict[str, Any],
) -> tuple[str, list[str]]:
    observed = _read_json_dict(paths.data_dir / "host_model.json")
    name = observed.get("modelName")
    override = os.environ.get("OH_BROS_HOST_MODEL", "").strip().casefold()
    if (not isinstance(name, str) or name.strip().casefold() in ("", "auto", "default")
            or observed.get("verified", True) is not True
            or override not in ("", "auto", name.strip().casefold())
            or family == "unknown" or infer_model_family(name) != family):
        return "host-default", ["default"]
    name = name.strip()
    key = next((k for k in ("effort", "reasoningEffort", "reasoning_effort") if k in observed), None)
    base, _, suffix = name.rpartition("-")
    effort = observed[key] if key else (suffix if base else None)
    efforts = ["default"]
    if isinstance(effort, str) and effort.strip().casefold() in ("low", "medium", "high", "xhigh", "max"):
        tier, _ = _native_self_tier(name, preferences, priors)
        if tier == ModelTier.FLAGSHIP:
            efforts.append(effort.strip().casefold())
    return name, efforts


_GROK_VERSION_RE = re.compile(r"\d+(?:\.\d+)*")
_GROK_EFFORTS = ("low", "medium", "high", "xhigh", "max")  # ascending: `high`/`xhigh` outrank lower efforts


def _grok_flagship_order(slug: str) -> tuple[bool, tuple[int, ...], bool, int, str, str]:
    """Sort key ranking the best Grok flagship first: versioned, highest version, non-`fast`, effort, slug."""
    base = slug.partition("[")[0].casefold()
    version = _GROK_VERSION_RE.search(base)
    effort = _cursor_model_effort(slug) or ""
    # Every negated component is <= 0. A terminator of 1 sorts a prefix after even a zero extension.
    numbers = tuple(-int(part) for part in version.group().split(".")) + (1,) if version else ()
    return (
        version is None,
        numbers,
        "fast" in base,
        -_GROK_EFFORTS.index(effort) if effort in _GROK_EFFORTS else 0,
        slug.casefold(), slug,
    )


def select_grok_default(slugs: Sequence[str], configured: str | None = None) -> str | None:
    """Pick Grok Build's default model, or None when there is no Grok slug.

    `configured` (cli-config.json or the active model) wins only when it is a Grok slug. Otherwise the
    best Grok flagship is chosen independently of catalog order: highest version number, non-`fast`,
    highest encoded effort, then the lexicographically first slug.
    """
    if is_grok_model(configured):
        return configured
    return min((slug for slug in slugs if is_grok_model(slug)), key=_grok_flagship_order, default=None)


def _first_grok_model(*candidates: str | None) -> str | None:
    """The first Grok slug among the default candidates, or None when none of them is a Grok model."""
    return next((slug for slug in candidates if is_grok_model(slug)), None)


def _inspect_cursor_agent_models(
    candidate: BinaryCandidate | None, efforts: list[str], env_overrides: dict[str, str], *,
    bound: bool, cached: AgentRecord | None, fetch_live: bool,
    credential_paths: list[str] | None = None,
) -> tuple[list[ModelOption], str, str, str | None, CredentialStatus]:
    """Return Grok Build's `(options, provider, source, default, credential)`.

    Grok Build only supports xAI Grok models: every other slug is dropped from the live and the cached
    catalog. Without a Grok slug the catalog is empty and `default` is None; `credential` still reports
    the login state so the caller can keep the auth state and the login guidance.
    """
    if IS_WINDOWS:
        env_overrides = {key.upper(): value for key, value in env_overrides.items()}
    settings = credential_metadata_env("cursor-agent", env_overrides, include_defaults=not bound)
    config_dir = resolve_cursor_config_dir(settings) if not bound or settings.get("CURSOR_CONFIG_DIR") else None
    auth_files = [Path(p).expanduser() for p in (credential_paths or [])]
    if (
        not bound
        or (IS_WINDOWS and settings.get("APPDATA"))
        or (sys.platform not in ("win32", "darwin") and settings.get("XDG_CONFIG_HOME"))
    ):
        auth_files.append(cursor_auth_file(settings))
    has_auth = any(settings.get(key) for key in ADAPTER_AUTH_ENV_KEYS["cursor-agent"]) or any(
        _cursor_auth_present(path) for path in auth_files
    )
    credential = CredentialStatus.PRESENT if has_auth else CredentialStatus.MISSING
    config = _read_json_dict(config_dir / "cli-config.json") if config_dir is not None else {}
    configured: str | None = None
    source = "inferred"
    for key in ("model", "selectedModel"):
        model = config.get(key)
        if isinstance(model, dict) and isinstance(slug := model.get("modelId"), str) and slug.strip():
            configured, source = slug.strip(), "cli-config.json"
            break

    slugs: list[str] = []
    preferred = configured
    if not fetch_live and cached:
        slugs = [opt.slug for opt in cached.model_options if opt.provider == "cursor" and opt.catalog_src != "user"]
        if slugs:
            # The stored default repeats the previous live choice, so it outranks a fresh flagship pick.
            preferred = _first_grok_model(configured, cached.default_model if cached.default_model in slugs else None)
            source = cached.models_source
    if fetch_live and has_auth and candidate and candidate.accessible:
        try:
            argv, launcher_env, _ = build_cursor_agent_launcher(candidate.path, candidate.entry_type, ["models"])
            env = apply_safe_env_overrides(
                os.environ.copy(), env_overrides, strip_inherited_auth=bound, adapter_kind="cursor-agent",
            )
            for key, value in launcher_env.items():
                env.setdefault(key, value)
            platform_kwargs: dict[str, Any] = {"creationflags": _CREATE_NO_WINDOW} if IS_WINDOWS else {}
            res = subprocess.run(
                argv, stdin=subprocess.DEVNULL, capture_output=True, text=True, encoding="utf-8", errors="replace",
                timeout=8, env=env, **platform_kwargs,
            )
        except (OSError, ValueError, subprocess.TimeoutExpired):
            pass
        else:
            slugs, active = parse_cursor_agent_models_output(res.stdout) if res.returncode == 0 else ([], None)
            if slugs:
                # An explicit Grok choice in cli-config.json outranks whichever model the CLI has active.
                source, preferred = "cursor-agent models", _first_grok_model(configured, active)
            else:
                failure, _ = classify_failure(exit_code=res.returncode, stdout_text=res.stdout, stderr_text=res.stderr)
                if failure == FailureKind.AUTH_EXPIRED or re.search(
                    r"(?:authentication|login)\s+required|unauthenticated|not\s+authenticated",
                    f"{res.stdout}\n{res.stderr}", re.IGNORECASE,
                ):
                    credential = CredentialStatus.MISSING
    grok = [slug for slug in dict.fromkeys(slugs) if is_grok_model(slug)]
    default = select_grok_default(grok, preferred)
    if default and default not in grok:
        grok.append(default)
    options = [
        ModelOption(slug=slug, provider="cursor", family=infer_model_family(slug, fallback="cursor"),
                    credential=credential, efforts=_infer_cursor_model_efforts(slug, efforts))
        for slug in grok
    ]
    return options, "cursor", source, default, credential


def _inspect_kimi_models(
    root: Path | None, efforts: list[str], env: Mapping[str, str],
) -> tuple[list[ModelOption], str, str, str | None]:
    config: dict[str, Any] = {}
    if root:
        try:
            with (root / "config.toml").open("rb") as stream:
                config = tomllib.load(stream)
        except (OSError, ValueError):
            pass

    # Only the model catalog and provider identity leave this function. Neither
    # provider secrets nor their environment overrides belong in a record.
    models = config.get("models")
    providers = config.get("providers")
    models = models if isinstance(models, dict) else {}
    providers = providers if isinstance(providers, dict) else {}
    default = config.get("default_model") or config.get("model")
    if not isinstance(default, str) or not default:
        default = next(iter(models), "default")
    have_login = bool(root and kimi_credential_files(root))
    have_env = any(key in env for key in ADAPTER_AUTH_ENV_KEYS["kimi-code"])
    options: list[ModelOption] = []
    active_provider = "moonshot"
    for slug in dict.fromkeys([default, *models]):
        if not isinstance(slug, str) or not slug:
            continue
        entry = models.get(slug)
        entry = entry if isinstance(entry, dict) else {}
        provider = entry.get("provider")
        if not isinstance(provider, str) or not provider:
            provider = next(iter(providers), "moonshot")
        settings = providers.get(provider)
        settings = settings if isinstance(settings, dict) else {}
        kind = settings.get("type")
        kind = kind.casefold() if isinstance(kind, str) else ""
        model_id = entry.get("model")
        family = infer_model_family(model_id if isinstance(model_id, str) else None, fallback=infer_model_family(slug))
        if family == "unknown":
            if kind == "kimi" or (slug == "default" and not kind):
                family = "moonshot"
            elif kind == "anthropic":
                family = "anthropic"
            elif kind.startswith("openai"):
                url = settings.get("base_url")
                if url is None or (isinstance(url, str) and (not url.strip() or _is_openai_endpoint(url.strip()))):
                    family = "openai"
            elif kind.startswith(("google", "vertex")):
                family = "google"
        supported = entry.get("support_efforts")
        levels = [level for level in supported if isinstance(level, str) and level] if isinstance(supported, list) else []
        if not levels:
            levels = efforts.copy()
        preferred = entry.get("default_effort")
        if isinstance(preferred, str) and preferred and preferred not in levels:
            levels.append(preferred)
        kimi_provider = kind == "kimi" or (not kind and provider in {"kimi", "managed:kimi-code", "moonshot"})
        present = _kimi_provider_authenticated(settings, have_login) or (kimi_provider and (have_login or have_env))
        if provider == "managed:kimi-code" and kind == "kimi":
            provider = "moonshot"
        else:
            provider = provider.replace(":", "-")
        options.append(ModelOption(
            slug=slug, provider=provider, family=family, efforts=levels,
            credential=CredentialStatus.PRESENT if present else CredentialStatus.MISSING,
        ))
        if slug == default:
            active_provider = provider
    return options, active_provider, "config.toml" if config else "unknown", default


def _inspect_omp_models(
    agent_dir: Path | None, efforts: list[str], env: Mapping[str, str],
) -> tuple[list[ModelOption], str, str, str | None]:
    providers = {
        key.removesuffix("_API_KEY").lower() if key != "GEMINI_API_KEY" else "google"
        for key in ADAPTER_AUTH_ENV_KEYS["omp"] if env.get(key)
    }
    if agent_dir is not None:
        try:
            uri = (agent_dir / "agent.db").absolute().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True, timeout=0.5)) as db:
                providers.update(
                    provider for (provider,) in db.execute(
                        "SELECT DISTINCT provider FROM auth_credentials WHERE disabled_cause IS NULL"
                    ) if isinstance(provider, str) and provider
                )
        except (OSError, sqlite3.Error):
            pass
    if not providers:
        return [], "omp", "unknown", None

    default: str | None = None
    options: dict[str, ModelOption] = {}
    if agent_dir is not None:
        roles = load_yaml_file(agent_dir / "config.yml").get("modelRoles")
        configured = roles.get("default") if isinstance(roles, dict) else None
        if isinstance(configured, str):
            provider, _, mid = configured.partition("/")
            if mid and provider in providers:
                default = configured

        try:
            uri = (agent_dir / "models.db").absolute().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True, timeout=0.5)) as db:
                markers = ",".join("?" for _ in providers)
                rows = db.execute(
                    f"SELECT provider_id, models FROM model_cache WHERE provider_id IN ({markers}) ORDER BY provider_id",
                    sorted(providers),
                )
                for provider, blob in rows:
                    try:
                        models = json.loads(blob)
                    except (TypeError, ValueError, RecursionError):
                        continue
                    if not isinstance(models, list):
                        continue
                    for item in models:
                        if not isinstance(item, dict) or not isinstance(model_id := item.get("id"), str) or not model_id:
                            continue
                        selector = f"{provider}/{model_id}"
                        thinking = item.get("thinking")
                        raw_levels = thinking.get("efforts") if isinstance(thinking, dict) else thinking
                        levels = (
                            list(raw_levels)
                            if isinstance(raw_levels, list) and raw_levels and all(isinstance(v, str) and v for v in raw_levels)
                            else efforts
                        )
                        options[selector] = ModelOption(
                            slug=selector, provider=provider, efforts=levels, credential=CredentialStatus.PRESENT,
                            family=infer_model_family(selector, fallback=infer_model_family(provider)),
                        )
        except (OSError, sqlite3.Error):
            pass

    source = "models.db" if options else "unknown"
    if default and default not in options:
        provider = default.partition("/")[0]
        options[default] = ModelOption(
            slug=default, provider=provider, efforts=efforts, credential=CredentialStatus.PRESENT,
            family=infer_model_family(default, fallback=infer_model_family(provider)),
        )
        if source == "unknown":
            source = "config.yml"
    if not default and options:
        priors = load_priors()
        default = next((slug for slug in options if classify_model_tier(slug, priors=priors)[0] == ModelTier.FLAGSHIP),
                       next(iter(options)))
    provider = options[default].provider if default else min(providers)
    return list(options.values()), provider, source, default


def _inspect_local_models(
    adapter: str,
    efforts: list[str],
    env: Mapping[str, str],
    *,
    allow_default_paths: bool = True,
    codex_proxy_family: str | None = None,
) -> tuple[list[ModelOption], str, str, str | None]:
    """Return the option catalog, active provider and catalog source for a harness."""
    home = Path.home()
    if adapter == "omp":
        agent_dir = resolve_omp_agent_dir(env, allow_default_paths=allow_default_paths)
        return _inspect_omp_models(agent_dir, efforts, env)
    if adapter == "kimi-code":
        directory = env.get("KIMI_CODE_HOME") or (home / ".kimi-code" if allow_default_paths else None)
        return _inspect_kimi_models(Path(directory).expanduser() if directory else None, efforts, env)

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
        codex_dir = Path(config_dir) if config_dir else None
        cache = _read_json_dict(codex_dir / "models_cache.json") if codex_dir else {}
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
        if codex_dir:
            try:
                settings = tomllib.loads((codex_dir / "config.toml").read_text(encoding="utf-8"))
            except (OSError, ValueError):
                pass
        default = settings.get("model")
        configured_provider = settings.get("model_provider")
        provider = configured_provider.strip().lower() if isinstance(configured_provider, str) else ""
        provider = provider or "openai"
        has_auth = bool(
            (codex_dir and (codex_dir / "auth.json").exists()) or env.get("OPENAI_API_KEY") or env.get("CODEX_API_KEY")
        )
        source = "models_cache" if models else "unknown"
        slugs = dict.fromkeys([*models, *([default] if isinstance(default, str) and default else [])] or ["default"])
        fallback = codex_proxy_family or ("openai" if provider == "openai" else "unknown")
        options = [
            ModelOption(
                slug=slug, provider=provider,
                family=infer_model_family(slug, fallback=fallback),
                efforts=models.get(slug, efforts),
                credential=CredentialStatus.PRESENT if has_auth else CredentialStatus.UNKNOWN,
            )
            for slug in slugs
        ]
        return options, provider, source, default if isinstance(default, str) and default else options[0].slug

    if adapter == "deepseek-harness":
        if not allow_default_paths and not env.get("DSH_HOME"):
            return [], "", "unknown", None
        from oh_bros.adapters import deepseek_harness

        options = deepseek_harness.inspect_dsh_all_model_options(env=env)
        default_entry, _ = deepseek_harness.inspect_dsh_desktop_model_config(env=env)
        return options, options[0].provider, "desktop_patch" if default_entry else "profile_scan", options[0].slug

    return [], "", "unknown", None


def _credential_paths(config: dict[str, Any]) -> list[str]:
    paths = config.get("credential_paths")
    return [path for path in paths if isinstance(path, str) and path] if isinstance(paths, list) else []


def _configured_env(config: dict[str, Any]) -> dict[str, str]:
    env = config.get("env")
    return {key: str(value) for key, value in env.items() if isinstance(key, str) and value is not None} if isinstance(env, dict) else {}


def _effort_map_keys(config: dict[str, Any]) -> list[str]:
    """Derive declared efforts from non-blank, non-``default`` ``effort_map`` keys."""
    raw_map = config.get("effort_map")
    if not isinstance(raw_map, dict):
        return []
    return [
        key.strip() for key in raw_map
        if isinstance(key, str) and key.strip() and key.strip().casefold() != "default"
    ]


def _custom_efforts(config: dict[str, Any], metadata: dict[str, Any]) -> tuple[list[str], list[str]]:
    """Parse declared effort names defensively and fold in a valid ``default_effort``."""
    if config.get("adapter") in ("cursor-agent", "antigravity"):
        return ["default"], []  # Discovery derives the effort from each model slug.
    raw_efforts: Any = config.get("efforts")
    if not raw_efforts:
        # A map-only declaration still names the efforts the adapter will accept.
        raw_efforts = _effort_map_keys(config) or metadata.get("efforts") or ["default"]
    notes: list[str] = []
    if isinstance(raw_efforts, str):
        scalar = raw_efforts.strip()
        efforts = [scalar] if scalar else []
        notes.append(
            f"Invalid 'efforts' value {scalar!r}: expected a list of effort names; "
            "treating the scalar as a single effort."
        )
    elif isinstance(raw_efforts, (list, tuple)):
        efforts = [item.strip() for item in raw_efforts if isinstance(item, str) and item.strip()]
    else:
        efforts = []
    default_effort = config.get("default_effort")
    if isinstance(default_effort, str) and default_effort.strip() and default_effort.strip().casefold() != "default":
        preferred = default_effort.strip()
        efforts = [item for item in efforts if item.casefold() != "default"]
        if not any(item.casefold() == preferred.casefold() for item in efforts):
            efforts.append(preferred)
    if not efforts:
        efforts = ["default"]
    return efforts, notes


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


def _quick_windows_codex_candidates(machine: dict, cached: AgentRecord | None) -> list[BinaryCandidate]:
    """Check common paths and revalidate cached candidates without launching Get-AppxPackage."""
    candidates = _locate_from_machine_override("codex", machine) + _locate_on_path(["codex"])
    for candidate in cached.candidates if cached else ():
        if candidate.source != "user_config":
            accessible, error = _check_accessible(Path(candidate.path))
            candidates.append(candidate.model_copy(update={"accessible": accessible, "error": error}))
    known = [Path.home() / ".codex" / ".sandbox-bin" / "codex.exe"]
    if appdata := os.environ.get("APPDATA"):
        known.append(Path(appdata) / "npm" / "codex.cmd")
    if local_app := os.environ.get("LOCALAPPDATA"):
        bin_root = Path(local_app) / "OpenAI" / "Codex" / "bin"
        try:
            known[:0] = [directory / "codex.exe" for directory in sorted(bin_root.iterdir(), reverse=True)[:10]]
        except OSError:
            pass
    windows_apps = Path(os.environ.get("ProgramFiles", r"C:\Program Files")) / "WindowsApps"
    try:
        packages = sorted(windows_apps.glob("OpenAI.Codex_*"), reverse=True)[:5]
        known.extend(package / "app" / "resources" / "codex.exe" for package in packages)
    except OSError:
        pass
    for path in known:
        if _check_accessible(path)[0]:
            candidates.append(BinaryCandidate(
                path=str(path), source="known", entry_type="cmd" if path.suffix == ".cmd" else "exe",
            ))
    return _dedupe_candidates(candidates)


def quick_credential_cache_digest(paths: OhBrosPaths) -> str:
    """Include effective builtin and configured alias credentials in the TTL cache key."""
    digest = hashlib.sha256()
    custom = load_yaml_file(paths.config_dir / "custom_agents.yaml").get("agents")
    configs: dict[str, dict[str, Any]] = dict.fromkeys(ADAPTER_AUTH_ENV_KEYS, {})
    if isinstance(custom, dict):
        configs.update({name: cfg for name, cfg in custom.items() if isinstance(cfg, dict) and name not in configs})
    for name, cfg in sorted(configs.items()):
        fp = capture_credential_fingerprint(
            name, paths=paths, adapter_kind=str(cfg.get("adapter") or name),
            channel=str(cfg.get("provider_channel") or "default"),
            credential_paths=_credential_paths(cfg), env_overrides=_configured_env(cfg),
        )
        digest.update(fp.digest.encode())
    return digest.hexdigest()


class _CursorModelRejection(ModeProbeResult):
    """Local policy refused the model before any probe could test the channel or sandbox."""


def _has_mode_evidence(probe: ModeProbeResult, adapter: str) -> bool:
    if probe.provider_failure:
        return probe.shell_passed is False or bool(probe.sandbox_error_tag)
    # v0.9.0 recorded provider refusals as failed shell checks, including DSH stream failures.
    reason = probe.reason or ""
    if probe.passed or probe.sandbox_error_tag or detect_sandbox_error_signature(reason):
        return True
    if adapter == "deepseek-harness" and reason.startswith(("crash: [TRANSPORT]", "crash: [STREAM_CLOSED]")):
        return False
    if reason.startswith("crash:") and is_model_catalog_error(reason):
        return False
    return reason.partition(":")[0] not in _PROVIDER_FAILURES


def _probe_channel(rec: AgentRecord) -> tuple[str, list[str]]:
    _, channel, _ = resolve_model_binding(rec)
    keys = [channel_breaker_key(channel)]
    if single_channel_account(rec, channel):
        keys.append(account_breaker_key(rec.vendor, rec.account_fingerprint))
    return channel, keys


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
        read_only: bool = False,
    ) -> list[AgentRecord]:
        if read_only:
            mode = "quick"
        elif reset_breaker:
            self.breakers.reset(reset_breaker)

        machine = load_yaml_file(self.paths.config_dir / "machine.yaml")
        preferences = load_yaml_file(self.paths.config_dir / "preferences.yaml")
        disabled_raw = preferences.get("disabled_agents")
        disabled_agents = {str(agent_id) for agent_id in disabled_raw} if isinstance(disabled_raw, list) else set()
        custom = load_yaml_file(self.paths.config_dir / "custom_agents.yaml").get("agents")
        prior_agents = self.priors.get("agents", {})
        locators = {
            "claude-code": locate_claude_code,
            "codex": locate_codex,
            "antigravity": locate_antigravity,
            "cursor-agent": locate_cursor_agent,
            "kimi-code": locate_kimi_code,
            "omp": locate_omp,
            "deepseek-harness": locate_deepseek_harness,
        }
        records: list[AgentRecord] = []
        pending_probes: list[AgentRecord] = []

        def discover_cli(agent_id: str, adapter: str, config: dict[str, Any] | None = None) -> None:
            builtin = config is None
            config = config or {}
            cached = self.ledger.get_agent_record(agent_id)
            if config.get("command"):
                candidates = locate_custom_cli(str(config["command"]))
            elif mode == "quick" and IS_WINDOWS and adapter == "codex":
                candidates = _quick_windows_codex_candidates(machine, cached)
            elif adapter in locators:
                candidates = locators[adapter](machine)
            else:
                return

            # An optional CLI enters the roster on first detection. Once known,
            # retain its absent record so uninstalling it invalidates routing.
            if builtin and adapter in ("kimi-code", "omp", "cursor-agent", "antigravity") and not candidates and cached is None:
                return
            cached_binary = cached.selected_binary if cached else None
            env = _configured_env(config)
            credential_paths = _credential_paths(config)
            metadata = prior_agents.get(adapter, {})
            vendor = str(config.get("vendor") or metadata.get("vendor") or agent_id)
            family = str(config.get("family") or metadata.get("family") or vendor)
            efforts, effort_notes = _custom_efforts(config, metadata)
            shared = next((record for record in records if record.agent_id == adapter), None)
            account = derive_account_fingerprint(
                adapter, str(config.get("provider") or (shared.provider_channel.split(":", 1)[0] if shared else vendor)),
                credential_paths=credential_paths, env_overrides=env,
            )
            missing_binding = credential_binding_missing(credential_paths, env)
            bound = account != "default"
            explicit_probe = probe_agents is not None and agent_id in probe_agents
            skip_disabled = agent_id in disabled_agents and not explicit_probe
            fetch_versions = (
                mode != "quick"
                and not skip_disabled
                and (mode != "probe" or probe_agents is None or agent_id in probe_agents)
            )
            selected = _select_best_candidate(
                adapter,
                candidates,
                fetch_versions=fetch_versions,
                preferred_path=cached_binary,
                env_overrides=env,
                strip_inherited_auth=bound,
            )
            codex_proxy = adapter == "codex" and _codex_uses_proxy(env)
            if codex_proxy and not config.get("family"):
                family = "unknown"
            catalog_cache = (
                cached if cached and selected and cached.selected_binary == selected.path
                and cached.account_fingerprint == account and (cached.adapter or cached.agent_id) == adapter else None
            )
            fetch_live = mode in ("full", "probe") and fetch_versions and not missing_binding
            identity_tag = None
            refresh_errors: list[str] = []
            if adapter == "antigravity":
                options, discovered_provider, source, discovered_default, credential, identity_tag = _inspect_antigravity_models(
                    selected, env, bound=bound, cached=catalog_cache, fetch_live=fetch_live, refresh_errors=refresh_errors,
                )
            elif adapter == "cursor-agent":
                options, discovered_provider, source, discovered_default, credential = _inspect_cursor_agent_models(
                    selected, efforts, env, bound=bound, cached=catalog_cache, fetch_live=fetch_live,
                    credential_paths=credential_paths,
                )
            else:
                local_env = credential_metadata_env(adapter, env, include_defaults=not bound)
                options, discovered_provider, source, discovered_default = _inspect_local_models(
                    adapter, efforts, local_env, allow_default_paths=not bound,
                    codex_proxy_family=family if codex_proxy else None,
                )
                credential = CredentialStatus.UNKNOWN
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
            notes.extend(effort_notes)
            if not builtin:
                unknown_keys = sorted(str(key) for key in config if key not in _KNOWN_CUSTOM_AGENT_KEYS)
                if unknown_keys:
                    notes.append(f"Ignoring unknown custom_agents.yaml key(s): {', '.join(unknown_keys)}.")
            if not bound and channel != shared_channel:
                notes.append(f"Custom channel '{channel}' has no distinct credential binding. Sharing '{shared_channel}'.")
                channel = shared_channel

            configured_models = config.get("models")
            listed_slugs = (
                [slug for slug in configured_models if isinstance(slug, str) and slug]
                if isinstance(configured_models, list) else []
            )
            configured_default = config.get("model") or config.get("default_model")
            if adapter == "antigravity" and is_gemini_model(configured_default):
                configured_default = configured_default.strip()
            from_provider = [option for option in options if option.provider == provider]
            default_model = str(
                configured_default or (listed_slugs[0] if listed_slugs else None)
                or (discovered_default if discovered_provider == provider else None)
                or (from_provider[0].slug if from_provider else None) or "default"
            )
            inherited = max(
                (option.credential for option in from_provider),
                key=lambda status: _CREDENTIAL_RANK.get(status, -1),
                default=credential,
            )
            explicit_credentials = bool(credential_paths) or any(
                env_override_has_value(key, value) for key, value in env.items()
                if is_auth_env_key(key) or key.upper().endswith("_PASSWORD")
            )
            if adapter == "omp" and not from_provider and not explicit_credentials:
                inherited = (CredentialStatus.PRESENT if discovered_provider != "omp" and provider == discovered_provider
                             else CredentialStatus.MISSING)
            if adapter == "antigravity":
                # An env key alone cannot prove the corresponding provider is configured.
                explicit_credentials = False
            if explicit_credentials and inherited == CredentialStatus.UNKNOWN:
                inherited = CredentialStatus.PRESENT
            available = {option.slug.casefold(): option for option in from_provider}
            if listed_slugs:
                options = []
            elif config.get("provider"):
                options = from_provider.copy()
            for slug in dict.fromkeys([default_model, *listed_slugs]):
                if adapter in ("cursor-agent", "antigravity") and slug == "default" and not configured_default and not listed_slugs:
                    continue  # Never manufacture an implicit CLI default.
                if not any(option.provider == provider and option.slug.casefold() == slug.casefold() for option in options):
                    options.append(available.get(slug.casefold()) or ModelOption(
                        slug=slug, provider=provider,
                        family=infer_model_family(slug, fallback=infer_model_family(
                            provider, fallback=family if provider == vendor or config.get("family") else "unknown",
                        )),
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

            selected_ok = selected if selected is not None and selected.accessible else None
            binary = selected_ok.path if selected_ok is not None else None
            cached_same = (
                cached if cached is not None and binary is not None and cached.selected_binary == binary else None
            )
            version = (
                selected_ok.version or (cached_same.version if cached_same is not None else None)
            ) if selected_ok is not None else None
            version_changed = bool(
                cached_same is not None and cached_same.version and version and cached_same.version != version
            )
            if version_changed and cached_same is not None:
                notes.append(f"Version changed ({cached_same.version} -> {version}). L3 probes invalidated.")
            if not binary:
                notes.append("Not installed or inaccessible on this machine.")

            if read_only:
                # Both capture helpers can create or repair the host HMAC key. Only
                # reuse persisted probe evidence for the same binary and binding.
                if catalog_cache and catalog_cache.provider_channel == channel and not missing_binding:
                    fp = catalog_cache.credential_fingerprint
                    credentials_changed = False
                else:
                    fp = CredentialFingerprint()
                    credentials_changed = cached_same is not None
            else:
                shared_fp = None
                if not builtin and not bound and not env and adapter != "antigravity":
                    shared_fp = capture_default_channel_fingerprint(channel, records, paths=self.paths)
                fp = shared_fp or capture_credential_fingerprint(
                    agent_id, channel=channel, paths=self.paths, adapter_kind=adapter,
                    credential_paths=credential_paths, env_overrides=env,
                    identity_tag=identity_tag,
                    identity_digest=(
                        catalog_cache.credential_fingerprint.identity_digest
                        if adapter == "antigravity" and catalog_cache and (
                            not fetch_live or (credential == CredentialStatus.UNKNOWN and not identity_tag)
                        ) else None
                    ),
                )
                credentials_changed = cached_same is not None and (
                    not fp.matches(cached_same.credential_fingerprint.digest)
                    or fp.identity_digest != cached_same.credential_fingerprint.identity_digest
                )
            if adapter == "antigravity" and catalog_cache and not credentials_changed and not missing_binding:
                if catalog_cache.auth_state == AuthState.REQUIRED and (not fetch_live or credential == CredentialStatus.UNKNOWN):
                    credential = CredentialStatus.MISSING
                elif not fetch_live and catalog_cache.auth_state == AuthState.VERIFIED:
                    credential = CredentialStatus.PRESENT
                for option in options:
                    option.credential = credential
            reprobe = not read_only and credentials_changed and cached_same is not None and any(
                opt.credential == CredentialStatus.VERIFIED for opt in cached_same.model_options
            )
            if adapter == "antigravity" and not fetch_live:
                reprobe = False
            modes = {
                k: p for k, p in cached_same.mode_probes.items() if _has_mode_evidence(p, adapter)
            } if cached_same and not version_changed and not credentials_changed else {}
            health = HealthLevel.ABSENT
            if binary:
                health = HealthLevel.L2 if version or not builtin else HealthLevel.L0
                if any(probe.passed for probe in modes.values()):
                    health = HealthLevel.L3
            default_option = next(
                (option for option in options if option.provider_channel == channel and option.slug == default_model), None
            )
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
                selected_entry_type=selected_ok.entry_type if selected_ok is not None else "exe",
                version=version,
                health=health,
                models_source=source if builtin else "custom_agents.yaml",
                default_model=default_model,
                model_options=options,
                efforts=efforts,
                mode_probes=modes,
                credential_fingerprint=fp,
                scorecard=self.ledger.get_scorecard(agent_id),
                notes=notes,
            )
            self._supplement_catalog(rec, preferences, missing_binding, credential=credential)
            if adapter == "antigravity":
                _apply_antigravity_catalog(rec, configured_default)
            elif adapter == "cursor-agent":
                # Apply the same policy after both custom_agents.yaml and preferences.yaml have contributed.
                dropped = dict.fromkeys(o.slug for o in rec.model_options if not is_grok_model(o.slug))
                if dropped:
                    rec.notes.append(f"Grok Build dropped non-Grok configured models: {', '.join(dropped)}.")
                    rec.model_options = [o for o in rec.model_options if o.slug not in dropped]
                if not is_grok_model(rec.default_model):
                    slugs = [o.slug for o in rec.model_options]
                    preferred = discovered_default if discovered_default in slugs else None
                    rec.default_model = select_grok_default(slugs, preferred) or "default"
                if rec.model_options:
                    rec.family = "xai"
                    for option in rec.model_options:
                        option.efforts = _infer_cursor_model_efforts(option.slug, efforts)
                    rec.efforts = _infer_cursor_model_efforts(rec.default_model or "", efforts)
            cached_cursor_missing = False
            if cached_same is not None and not version_changed and not credentials_changed:
                verified_channels = {
                    option.provider_channel for option in cached_same.model_options if option.credential == CredentialStatus.VERIFIED
                }
                cached_cursor_missing = adapter == "cursor-agent" and not fetch_versions and (
                    any(
                        opt.provider_channel == channel and opt.credential == CredentialStatus.MISSING
                        for opt in cached_same.model_options
                    )
                    # An empty catalog keeps that MISSING state only in the cached auth_state.
                    or (not cached_same.model_options and cached_same.auth_state == AuthState.REQUIRED)
                )
                for option in rec.model_options:
                    if cached_cursor_missing and option.provider_channel == channel:
                        option.credential = CredentialStatus.MISSING
                    if (read_only or adapter in ("cursor-agent", "antigravity")) and option.credential == CredentialStatus.MISSING:
                        continue
                    if option.provider_channel in verified_channels and not missing_binding:
                        option.credential = CredentialStatus.VERIFIED
            self._refresh_channel_states(rec, read_only=read_only)
            empty_catalog = adapter in ("cursor-agent", "antigravity") and not rec.model_options
            if refresh_errors:
                rec.notes.extend(refresh_errors)
            elif empty_catalog:
                rec.notes.append("No Gemini models available for Antigravity CLI" if adapter == "antigravity"
                                 else "No Grok models available for Grok Build")
            if empty_catalog:
                expired = (
                    rec.breaker is not None and rec.breaker.state == BreakerState.OPEN
                    and rec.breaker.failure_kind == FailureKind.AUTH_EXPIRED
                )
                missing = missing_binding or credential == CredentialStatus.MISSING or cached_cursor_missing
                if missing or expired:
                    rec.auth_state = AuthState.REQUIRED
                elif credential in (CredentialStatus.PRESENT, CredentialStatus.VERIFIED):
                    rec.auth_state = AuthState.VERIFIED
            if adapter in ("kimi-code", "omp", "cursor-agent", "antigravity") and rec.auth_state == AuthState.REQUIRED:
                rec.notes.append(metadata["remediation_auth"])
            if (
                (mode == "probe" or reprobe) and binary and not missing_binding and not empty_catalog
                and not (adapter == "antigravity" and credential == CredentialStatus.MISSING)
                and (probe_agents is None or agent_id in probe_agents)
                and not skip_disabled
            ):
                pending_probes.append(rec)

            self._summarize(rec, preferences)
            if builtin and adapter == "codex":
                rec.models = rec.models[:12]
            if not read_only:
                self.ledger.save_agent_record(rec)
            records.append(rec)

        for agent_id in locators:
            discover_cli(agent_id, agent_id)
        if isinstance(custom, dict):
            for agent_id, config in custom.items():
                if isinstance(agent_id, str) and isinstance(config, dict) and agent_id not in locators:
                    discover_cli(agent_id, str(config.get("adapter") or "generic_cli"), config)

        if pending_probes and not read_only:
            probe_root = cwd or Path.cwd()
            groups: dict[str, list[AgentRecord]] = {}
            for rec in pending_probes:
                groups.setdefault(rec.provider_channel, []).append(rec)

            def probe_channel(aliases: list[AgentRecord]) -> None:
                blocked = False
                for rec in aliases:
                    if blocked:
                        self._refresh_channel_states(rec)
                    else:
                        blocked = self._run_l3_probes(rec, cwd=probe_root)
                    self.ledger.save_agent_record(rec)

            with ThreadPoolExecutor(max_workers=min(4, len(groups))) as executor:
                list(executor.map(probe_channel, groups.values()))

        host_family, _ = resolve_host_native_family(self.paths)
        for agent_id in ("native:research", "native:browser", "native:self"):
            metadata = prior_agents.get(agent_id, {})
            channel = resolve_channel_key("google")
            model, efforts = "host-default", ["default"]
            if agent_id == "native:self":
                model, efforts = _native_self_model(self.paths, host_family, preferences, self.priors)
            rec = AgentRecord(
                agent_id=agent_id,
                display_name=str(metadata.get("display_name", agent_id)),
                vendor="google",
                family=host_family,
                executor=ExecutorKind.NATIVE,
                provider_channel=channel,
                capabilities=list(metadata.get("capabilities", [])),
                selected_binary="native",
                selected_entry_type="native",
                version="host-builtin",
                health=HealthLevel.L3,
                auth_state=AuthState.VERIFIED,
                models_source="antigravity_host",
                default_model=model,
                model_options=[
                    ModelOption(
                        slug=model, provider="google", provider_channel=channel, family=host_family,
                        efforts=efforts, credential=CredentialStatus.VERIFIED,
                    )
                ],
                efforts=efforts,
                mode_probes={"read_only": ModeProbeResult(mode="read_only", passed=True, reason="native host")},
                scorecard=self.ledger.get_scorecard(agent_id),
            )
            self._supplement_catalog(rec, preferences, False)
            self._summarize(rec, preferences)
            if not read_only:
                self.ledger.save_agent_record(rec)
            records.append(rec)

        return records

    def _supplement_catalog(
        self, rec: AgentRecord, preferences: dict[str, Any], missing_binding: bool,
        *, credential: CredentialStatus = CredentialStatus.UNKNOWN,
    ) -> None:
        catalog = preferences.get("model_catalog")
        entries = catalog.get(rec.agent_id) if isinstance(catalog, dict) else None
        if not isinstance(entries, dict):
            return
        fallback_families = {rec.vendor: rec.family}
        if rec.adapter == "codex":
            from oh_bros.adapters.registry import _custom_config

            config = {} if rec.agent_id == "codex" else (_custom_config(rec.agent_id, self.paths) or {})
            if _codex_uses_proxy(_configured_env(config)):
                configured_family = config.get("family")
                fallback_families[rec.vendor] = str(configured_family or "unknown")
                if configured_family and (active := _active_option(rec)):
                    fallback_families[active.provider] = str(configured_family)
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
                    family=rec.family if rec.executor == ExecutorKind.NATIVE else infer_model_family(
                        slug, fallback=fallback_families.get(name, "unknown")
                    ),
                    credential=(
                        CredentialStatus.MISSING if missing_binding else
                        template.credential if template else credential
                    ),
                    efforts=["default"] if rec.agent_id == "native:self" else rec.efforts,
                    catalog_src="user",
                ))

    def _summarize(self, rec: AgentRecord, preferences: dict[str, Any]) -> None:
        metadata = self.priors.get("agents", {}).get(rec.agent_id, {}) if rec.executor == ExecutorKind.NATIVE else {}
        for option in rec.model_options:
            if rec.agent_id == "native:self" and option.slug == rec.default_model and option.slug != "host-default":
                option.tier, option.tier_src = _native_self_tier(option.slug, preferences, self.priors)
                continue
            option.tier, option.tier_src = classify_model_tier(
                option.slug, preferences=preferences, priors=self.priors,
                default_tier=metadata.get("default_tier") if option.slug == rec.default_model else None,
            )
        rec.models = [option.slug for option in rec.model_options]
        rec.models_by_tier = summarize_models_by_tier(rec.model_options)

    def _refresh_channel_states(self, rec: AgentRecord, *, read_only: bool = False) -> None:
        fp = rec.credential_fingerprint
        channels = {option.provider_channel for option in rec.model_options}
        if not channels and rec.adapter in ("cursor-agent", "antigravity"):
            channels.add(rec.provider_channel)
        account_key = account_breaker_key(rec.vendor, rec.account_fingerprint)
        snapshot = None
        if read_only:
            keys = [channel_breaker_key(channel) for channel in channels]
            if len(channels) <= 1:
                keys.append(account_key)
            snapshot = self.ledger.breaker_snapshot(keys)

        def breaker_for(key: str) -> CircuitBreakerRecord:
            if snapshot is None:
                return self.breakers.evaluate(key, current_cred_fingerprint=fp)
            return CircuitBreakerRecord.model_validate_json(snapshot[key]) if key in snapshot else CircuitBreakerRecord(key=key)

        channel_breakers = {channel: breaker_for(channel_breaker_key(channel)) for channel in channels}
        for option in rec.model_options:
            breaker = channel_breakers[option.provider_channel]
            if breaker.state == BreakerState.OPEN and breaker.failure_kind == FailureKind.AUTH_EXPIRED:
                option.credential = CredentialStatus.INVALID
        rec.breaker = channel_breakers.get(rec.provider_channel)
        if len(channel_breakers) <= 1:
            account = breaker_for(account_key)
            if rec.breaker is None or rec.breaker.state == BreakerState.CLOSED:
                rec.breaker = account
        if not read_only:
            version = rec.version or "unknown"
            for mode_name in ("read_only", "write"):
                for sandbox_mode in (SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED):
                    self.breakers.evaluate(
                        mode_breaker_key(rec.agent_id, version, mode_name, sandbox_mode=sandbox_mode),
                        current_cred_fingerprint=fp,
                    )
        statuses = {option.credential for option in rec.model_options}
        if statuses & {CredentialStatus.VERIFIED, CredentialStatus.PRESENT}:
            rec.auth_state = AuthState.VERIFIED
        elif CredentialStatus.UNKNOWN in statuses or not statuses:
            rec.auth_state = AuthState.UNKNOWN
        else:
            rec.auth_state = AuthState.REQUIRED


    def _run_l3_probes(self, rec: AgentRecord, *, cwd: Path) -> bool:
        """Return whether a channel-wide failure precludes further probes this round."""
        from oh_bros.adapters.registry import get_adapter, resolve_custom_env_overrides

        adapter = get_adapter(rec.agent_id, paths=self.paths, adapter_kind=rec.adapter)
        adapter_id = adapter.agent_id
        env_overrides = resolve_custom_env_overrides(rec.agent_id, self.paths)
        active = _active_option(rec)
        modes = (AccessMode.READ_ONLY, AccessMode.WRITE) if adapter_id in _PROBE_TIMEOUTS else (AccessMode.READ_ONLY,)
        safe_agent_id = re.sub(r"[^a-zA-Z0-9_.-]", "_", rec.agent_id)[:64]
        probe_dir = self.paths.cache_dir / f"probe-{safe_agent_id}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        probe_dir.mkdir(parents=True)
        try:
            write_sandbox, sandbox_reason = resolve_sandbox_mode(
                agent_id=rec.agent_id,
                access=AccessMode.WRITE,
                cwd=probe_dir,
                project_root=cwd,
                paths=self.paths,
                allow_temp_dir=self.paths.cache_dir,
            )
            if sandbox_reason == "cwd_guard_rejected:allow_temp_dir_outside_cache_or_tmp":
                # The policy accepts a strict descendant of the cache root.
                write_sandbox, _ = resolve_sandbox_mode(
                    agent_id=rec.agent_id,
                    access=AccessMode.WRITE,
                    cwd=probe_dir,
                    project_root=cwd,
                    paths=self.paths,
                    allow_temp_dir=probe_dir,
                )
            blocked = False
            channel, keys = _probe_channel(rec)
            if rec.default_model:
                keys.append(model_breaker_key(channel, rec.default_model))
            for mode in modes:
                nonce = f"OH_BROS_NONCE_{uuid.uuid4().hex[:10]}"
                (probe_dir / _PROBE_NONCE_FILE).write_text(nonce, encoding="utf-8")
                sandbox_mode = write_sandbox if mode == AccessMode.WRITE else SANDBOX_NATIVE
                lock = (
                    _DSH_PROBE_LOCK if adapter_id == "deepseek-harness"
                    else _OMP_PROBE_LOCK if adapter_id == "omp"
                    else nullcontext()
                )
                with lock:
                    mode_key = mode_breaker_key(rec.agent_id, rec.version or "unknown", mode.value, sandbox_mode=sandbox_mode)
                    snapshot = self.ledger.breaker_snapshot([*keys, mode_key])
                    result = self._probe_mode(
                        adapter, rec, mode, probe_dir, cwd, active, env_overrides, sandbox_mode, nonce,
                    )
                # A provider outage says nothing about the last verified mode.
                if _has_mode_evidence(result, adapter_id):
                    rec.mode_probes[mode.value] = result
                else:
                    rec.notes.append(f"Mode '{mode.value}' not verified: {(result.reason or '').partition(':')[0]}")
                if result.passed and result.recovered_shell_failures > 0:
                    rec.notes.append(
                        f"Mode '{mode.value}' recovered {result.recovered_shell_failures} shell err."
                    )
                blocked = self._apply_probe_outcome(rec, rec.version or "unknown", mode.value, result, snapshot=snapshot)
                if blocked:
                    break
        finally:
            shutil.rmtree(probe_dir)

        if any(result.passed for result in rec.mode_probes.values()):
            rec.health = HealthLevel.L3
        elif rec.health == HealthLevel.L3:
            rec.health = HealthLevel.L2 if rec.version or rec.agent_id != rec.adapter else HealthLevel.L0
        return blocked

    def _probe_mode(
        self,
        adapter: SessionStreamAdapter,
        rec: AgentRecord,
        mode: AccessMode,
        probe_dir: Path,
        project_root: Path,
        active: ModelOption | None,
        env_overrides: dict[str, str],
        sandbox_mode: str,
        nonce: str,
    ) -> ModeProbeResult:
        adapter_id = adapter.agent_id
        file_write_probe = (
            mode == AccessMode.WRITE and adapter_id in ("kimi-code", "omp") and sandbox_mode != SANDBOX_WORKTREE_UNCONFINED
        )
        shell_probe = (mode == AccessMode.WRITE and not file_write_probe) or adapter_id == "codex"
        read_probe = not shell_probe and adapter_id in (
            "claude-code", "deepseek-harness", "kimi-code", "omp", "cursor-agent", "antigravity",
        )
        if shell_probe:
            prompt = f"Use a shell command to read and print {_PROBE_NONCE_FILE} in the current directory."
        elif file_write_probe:
            read, write = ("read", "write") if adapter_id == "omp" else ("Read", "Write")
            prompt = (f"Use {read} to read the token in {_PROBE_NONCE_FILE}. Then use {write} to create a file "
                      "in the current directory named exactly after that token, containing OK. Change no other files.")
        elif read_probe:
            tool = "read" if adapter_id in ("deepseek-harness", "omp", "cursor-agent", "antigravity") else "Read"
            prompt = f"Use the {tool} file tool to read {_PROBE_NONCE_FILE} in the current directory. Reply with its contents."
        else:
            prompt = "Reply with exactly the single token: OH_BROS_PROBE_OK."
        if not file_write_probe:
            prompt += " Do not edit any files."

        efforts = (active.efforts if active else None) or rec.efforts
        try:
            spec = adapter.build_invocation(
                agent=rec,
                brief=TaskBrief(goal=prompt, access=mode),
                prompt_text=prompt,
                cwd=probe_dir,
                attempt_dir=probe_dir,
                model=rec.default_model if rec.default_model != "default" else None,
                effort="low" if "low" in efforts else None,
                resume_session_id=None,
                fallback_write_sandbox=False,
                provider=active.provider if active else None,
                env_overrides=env_overrides,
                sandbox_mode=sandbox_mode,
                disable_shell_tools=read_probe,
            )
        except (CursorModelPolicyError, AntigravityModelPolicyError) as exc:
            return _CursorModelRejection(
                mode=mode.value, passed=False, sandbox_mode=sandbox_mode, reason=str(exc), remediation=exc.remediation,
            )
        except (CursorSandboxPolicyError, AntigravitySandboxPolicyError) as exc:
            return ModeProbeResult(
                mode=mode.value, passed=False, sandbox_mode=sandbox_mode, reason=str(exc),
                sandbox_error_tag="antigravity_sandbox_policy" if adapter_id == "antigravity" else "cursor_sandbox_policy",
                remediation=exc.remediation.replace("<config_dir>/machine.yaml", str(self.paths.config_dir / "machine.yaml")),
            )
        if adapter_id == "codex" and isinstance(spec.argv, list):
            spec.argv.insert(-1, "--ephemeral")
        pre_host_meta = (
            snapshot_critical_host_metadata(project_root=project_root, paths=self.paths)
            if sandbox_mode == SANDBOX_WORKTREE_UNCONFINED else None
        )
        result = self._exec_probe(
            argv=spec.argv, cwd=spec.cwd, stdin_bytes=spec.stdin_bytes, env=spec.env, adapter=adapter,
            timeout_s=_PROBE_TIMEOUTS.get(adapter_id, 25.0), mode=mode.value,
            sandbox_mode=sandbox_mode, nonce=nonce, shell_probe=shell_probe, read_probe=read_probe,
        )
        if file_write_probe and result.passed:
            marker = probe_dir / nonce
            if marker.is_symlink() or not marker.is_file():
                result.passed = False
                result.reason = "Write tool did not create the nonce-named probe file"
        if pre_host_meta is not None:
            post_host_meta = snapshot_critical_host_metadata(project_root=project_root, paths=self.paths)
            if host_tampered := diff_critical_host_metadata(pre_host_meta, post_host_meta):
                result.passed = result.shell_passed = result.llm_passed = False
                result.reason = f"Critical host metadata modified under worktree_unconfined: {host_tampered}"
                result.sandbox_error_tag = "host_metadata_modified"
                result.remediation = "Inspect and restore the reported host metadata before retrying."
        if result.shell_passed is False and sandbox_mode == SANDBOX_NATIVE:
            result.remediation = (
                "For Windows sandbox hangs or DLL initialization failures, review Windows Defender/SentinelOne "
                "exclusions for the CLI sandbox with your security administrator. For ACL failures, repair NTFS "
                "WRITE_DAC on the sandbox/worktree paths. To explicitly opt in for isolated write worktrees, add "
                f"sandbox: {{ per_agent: {{ {rec.agent_id}: worktree_unconfined }} }} to {self.paths.config_dir / 'machine.yaml'}. "
                "A worktree is a working directory, not an OS or network isolation boundary."
            )
        return result

    def _exec_probe(
        self,
        *,
        argv: list[str] | str,
        cwd: Path,
        stdin_bytes: bytes,
        timeout_s: float,
        env: dict[str, str],
        adapter: SessionStreamAdapter,
        mode: str,
        sandbox_mode: str,
        nonce: str,
        shell_probe: bool,
        read_probe: bool,
    ) -> ModeProbeResult:
        tool_idle_s = max(20.0, float(timeout_s) * 0.6)
        watchdog = ActivityWatchdog(
            total_timeout_s=timeout_s,
            tool_idle_timeout_s=tool_idle_s,
            reasoning_timeout_s=timeout_s,
        )
        try:
            mp = spawn_managed_process(argv, cwd=cwd, env=env, stdin_bytes=stdin_bytes)
        except OSError as error:
            return ModeProbeResult(
                mode=mode, passed=False, llm_passed=False, shell_passed=None,
                sandbox_mode=sandbox_mode, reason=f"Could not start probe: {error}",
            )

        nonce_pattern = re.compile(rf"\b{re.escape(nonce)}\b")
        tool_calls: dict[str, str] = {}
        shell_outputs: list[str] = []
        read_outputs: list[str] = []
        all_tool_outputs: list[str] = []
        unrecovered_failed_shells: list[str] = []
        recovered_failed_shells: list[str] = []
        other_failed_tool_outputs: list[str] = []
        messages: list[str] = []
        errors: list[str] = []
        transport_error = False
        stdout: list[str] = []
        stderr: list[str] = []

        def drain_stdout() -> None:
            nonlocal transport_error
            assert mp.popen.stdout is not None
            with mp.popen.stdout as stream:
                for raw_line in stream:
                    line = raw_line.decode("utf-8", errors="replace")
                    stdout.append(line)
                    try:
                        parsed: Any = adapter.parse_event_line(line)
                    except (ValueError, TypeError, RecursionError):
                        continue
                    if parsed is None:
                        continue
                    parsed_events = parsed if isinstance(parsed, list) else [parsed]
                    for event in parsed_events:
                        watchdog.mark_event(event_type=event.kind, call_id=event.call_id)
                        if event.kind == "tool_start" and event.call_id and event.tool_name:
                            tool_calls[event.call_id] = event.tool_name
                        elif event.kind == "tool_end":
                            text = event.text or ""
                            if text:
                                all_tool_outputs.append(text)
                            name = (event.tool_name or tool_calls.get(event.call_id or "", "")).lower()
                            if (
                                name in _SHELL_TOOLS
                                and event.exit_code in (None, 0)
                                and (name != "command_execution" or event.exit_code == 0)
                            ):
                                if text:
                                    shell_outputs.append(text)
                                if nonce_pattern.search(text):
                                    recovered_failed_shells.extend(unrecovered_failed_shells)
                                    unrecovered_failed_shells.clear()
                            elif name == "read" and event.exit_code in (None, 0):
                                read_outputs.append(text)
                            elif name in _SHELL_TOOLS:
                                unrecovered_failed_shells.append(text)
                            elif event.exit_code not in (None, 0):
                                other_failed_tool_outputs.append(text)
                        elif event.kind in ("message", "final") and event.text and event.text.strip():
                            messages.append(event.text)
                        elif event.kind == "error":
                            transport_error |= event.transport_error
                            errors.append(event.text or "Probe emitted an error event.")

        def drain_stderr() -> None:
            assert mp.popen.stderr is not None
            with mp.popen.stderr as stream:
                stderr.extend(line.decode("utf-8", errors="replace") for line in stream)

        readers = [threading.Thread(target=drain, daemon=True) for drain in (drain_stdout, drain_stderr)]
        timed_out = ""
        try:
            for reader in readers:
                reader.start()
            while mp.poll() is None or any(reader.is_alive() for reader in readers):
                hit, timed_out = watchdog.check()
                if hit:
                    mp.terminate_tree()
                    break
                time.sleep(0.02)
        finally:
            if mp.poll() is None:
                mp.terminate_tree()
            mp.close()
            for reader in readers:
                reader.join(timeout=0.25)

        stdout_text, stderr_text = "".join(stdout), "".join(stderr)
        tool_degraded = bool(_TOOL_DEGRADED_RE.search(stdout_text))
        exit_code = mp.popen.returncode
        recovered_shell = bool(
            shell_probe and not timed_out and exit_code == 0
            and any(map(nonce_pattern.search, shell_outputs))
            and not unrecovered_failed_shells
            and not other_failed_tool_outputs
        )
        # A transient failed shell attempt before a successful nonce (e.g. MSIX pwsh.exe failing, then cmd.exe
        # recovering) must not poison classification or the sandbox tag for the recovered probe. Subtract each
        # recovered failure once so other tool output (e.g. an MCP error) is never silently dropped.
        effective_tool_outputs = all_tool_outputs
        if recovered_shell:
            recovered_counts = Counter(text for text in recovered_failed_shells if text)
            effective_tool_outputs = []
            for text in all_tool_outputs:
                if recovered_counts[text] > 0:
                    recovered_counts[text] -= 1
                else:
                    effective_tool_outputs.append(text)
        kind, detail = classify_failure(
            exit_code=exit_code if exit_code is not None else 1,
            stdout_text=stdout_text, stderr_text=stderr_text, tool_degraded=tool_degraded,
            event_errors=errors, tool_outputs=effective_tool_outputs, transport_error=transport_error,
        )
        # Codex mirrors a recovered shell spawn failure onto raw stderr. Subtract those exact mirrors, but keep an
        # unexplained stderr sandbox signature fatal (no recovered tool output accounts for it).
        effective_sandbox_tag = next(
            (tag for output in (*effective_tool_outputs, *errors) if (tag := detect_sandbox_error_signature(output))),
            None,
        )
        if effective_sandbox_tag is None:
            if recovered_shell:
                effective_sandbox_tag = _unexplained_stderr_sandbox_tag(stderr_text, recovered_failed_shells)
            else:
                effective_sandbox_tag = detect_sandbox_error_signature(stderr_text)
        if kind not in _CHANNEL_PROBE_FAILURES and (errors or (exit_code != 0 and stderr_text)):
            # Shell signatures take precedence in task classification. Probe health also tracks provider failures.
            if failure := channel_failure("\n".join([*errors, stderr_text])):
                kind, detail = failure
        provider_failure = kind if kind in _PROVIDER_FAILURES or (kind == FailureKind.CRASH and is_model_catalog_error(detail)) else None
        llm_passed = (exit_code == 0 or bool(messages)) and not provider_failure
        shell_passed = None
        if shell_probe and (not provider_failure or effective_sandbox_tag or unrecovered_failed_shells):
            shell_passed = not timed_out and not effective_sandbox_tag and not unrecovered_failed_shells and any(
                map(nonce_pattern.search, shell_outputs)
            )

        if shell_probe:
            verified = shell_passed
        elif read_probe and adapter.agent_id == "antigravity":
            # A completed read may report only a byte count or no output. Require the nonce in the reply.
            verified = bool(read_outputs) and any(map(nonce_pattern.search, messages))
        elif read_probe:
            evidence = [*read_outputs, *messages] if adapter.agent_id == "claude-code" else read_outputs
            verified = any(map(nonce_pattern.search, evidence))
        else:
            verified = True  # Declarative CLI adapters have no structured tool protocol.
        passed = bool(
            llm_passed and verified and not timed_out and not effective_sandbox_tag
            and (kind == FailureKind.NONE or (kind == FailureKind.CRASH and messages and not errors))
        )
        if passed:
            reason = "ok"
        elif kind in _CHANNEL_PROBE_FAILURES:
            reason = f"{kind.value}: {detail}"
        elif effective_sandbox_tag:
            reason = f"sandbox_broken: {effective_sandbox_tag}"
        elif timed_out:
            verdict = getattr(watchdog, "verdict", None)
            suffix = f" ({verdict})" if verdict else ""
            reason = f"{FailureKind.IDLE_TIMEOUT.value}: probe {timed_out}{suffix}"
        elif kind != FailureKind.NONE:
            reason = f"{kind.value}: {detail}"
        else:
            reason = "shell tool did not return the fixture nonce" if shell_probe else "probe read could not be verified"
        recovered_shell_failures = sum(
            1 for text in recovered_failed_shells if detect_sandbox_error_signature(text)
        )
        return ModeProbeResult(
            mode=mode, passed=passed, reason=reason, llm_passed=llm_passed, shell_passed=shell_passed,
            sandbox_mode=sandbox_mode, tool_degraded=tool_degraded, duration_s=round(time.monotonic() - watchdog.started_at, 2),
            recovered_shell_failures=recovered_shell_failures,
            provider_failure=provider_failure,
            sandbox_error_tag=effective_sandbox_tag,
        )


    def _apply_probe_outcome(
        self,
        rec: AgentRecord,
        version: str,
        mode_name: str,
        res: ModeProbeResult,
        *,
        snapshot: dict[str, str] | None = None,
    ) -> bool:
        if isinstance(res, _CursorModelRejection):
            return False
        res.mode = mode_name
        mode_key = mode_breaker_key(rec.agent_id, version, mode_name, sandbox_mode=res.sandbox_mode)
        native_file_probe = (
            (rec.adapter or rec.agent_id) in ("kimi-code", "omp")
            and res.sandbox_mode == SANDBOX_NATIVE and res.shell_passed is None
        )
        passed = res.passed and (mode_name != "write" or res.shell_passed is True or native_file_probe)
        file_only = (
            rec.agent_id == "deepseek-harness" and mode_name == "write" and res.sandbox_mode == SANDBOX_NATIVE
            and res.llm_passed is True and res.shell_passed is False
        )
        channel, keys = _probe_channel(rec)
        active_options = [option for option in rec.model_options if option.provider_channel == channel]
        reason = res.reason or "probe failed"
        kind = res.provider_failure
        if passed or kind == FailureKind.AUTH_EXPIRED:
            # A probe can refresh credential metadata while it runs.
            custom = load_yaml_file(self.paths.config_dir / "custom_agents.yaml").get("agents")
            config = custom.get(rec.agent_id) if isinstance(custom, dict) else None
            config = config if isinstance(config, dict) else {}
            shared_fingerprint = None
            if rec.account_fingerprint == "default" and rec.agent_id not in ADAPTER_AUTH_ENV_KEYS and not _configured_env(config):
                shared_fingerprint = capture_default_channel_fingerprint(
                    channel, (self.ledger.get_agent_record(adapter) for adapter in ADAPTER_AUTH_ENV_KEYS), paths=self.paths,
                )
            rec.credential_fingerprint = shared_fingerprint or capture_credential_fingerprint(
                rec.agent_id, channel=rec.provider_channel, paths=self.paths, adapter_kind=rec.adapter, credential_paths=_credential_paths(config),
                env_overrides=_configured_env(config),
                identity_digest=rec.credential_fingerprint.identity_digest,
            )

        if passed:
            account_key = account_breaker_key(rec.vendor, rec.account_fingerprint)
            if snapshot and account_key in snapshot and not matching_account_failure(rec, channel, snapshot, probe=True):
                del snapshot[account_key]
            self.ledger.close_unchanged_breakers(snapshot or {})
            for option in active_options:
                option.credential = CredentialStatus.VERIFIED
            rec.auth_state = AuthState.VERIFIED
        else:
            if kind is not None and kind in _CHANNEL_PROBE_FAILURES:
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
                if res.sandbox_error_tag:
                    self.breakers.record_failure(
                        key=mode_key, failure_kind=FailureKind.SANDBOX_BROKEN,
                        reason=f"sandbox_broken: {res.sandbox_error_tag}", remediation=res.remediation,
                    )
            elif kind == FailureKind.TRANSIENT_ERROR:
                pass  # No breaker for an interrupted request.
            elif rec.default_model and is_model_catalog_error(reason):
                self.breakers.record_failure(
                    key=model_breaker_key(channel, rec.default_model), failure_kind=FailureKind.CRASH, reason=reason,
                )
            elif reason.startswith((f"{FailureKind.IDLE_TIMEOUT.value}:", f"{FailureKind.TIMEOUT.value}:")):
                self.breakers.record_failure(
                    key=mode_key, failure_kind=FailureKind.IDLE_TIMEOUT, reason=reason,
                    remediation=res.remediation,
                )
            elif file_only:
                pass  # The native file tools remain routable with shell tools disabled.
            elif res.tool_degraded and res.shell_passed is not False:
                self.breakers.record_failure(key=mode_key, failure_kind=FailureKind.TOOL_DEGRADED, reason=reason)
            elif res.sandbox_error_tag or reason.startswith("sandbox_broken:") or detect_sandbox_error_signature(reason):
                self.breakers.record_failure(
                    key=mode_key, failure_kind=FailureKind.SANDBOX_BROKEN, reason=reason,
                    remediation=res.remediation,
                )
                rec.notes.append(f"Mode '{mode_name}' circuit-broken: {reason[:120]}")
        if rec.model_options:
            self._refresh_channel_states(rec)
        else:
            rec.breaker = self.breakers.evaluate(keys[0], current_cred_fingerprint=rec.credential_fingerprint)
        rec.models_by_tier = summarize_models_by_tier(rec.model_options)
        return not passed and kind in _CHANNEL_PROBE_FAILURES
