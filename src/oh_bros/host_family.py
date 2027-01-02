"""Pure-stdlib host-native model-family inference; no Pydantic/contracts/discovery-engine imports."""

from __future__ import annotations

import json
import os
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any, NamedTuple

from oh_bros.paths import OhBrosPaths, load_yaml_file, resolve_paths

_UNIDENTIFIED_FAMILIES: frozenset[str] = frozenset({"", "unknown", "none", "null", "default"})


def infer_model_family(model_name: str | None, fallback: str = "unknown") -> str:
    """Identify the model behind a provider or proxy from its name.

    Model-name markers are evaluated before provider markers so a provider or proxy
    prefix (for example ``vertexai/`` or ``zai/``) can never shadow the model family.
    """
    name = (model_name or "").strip().casefold()
    if name in {"openai", "anthropic", "google", "deepseek", "zhipu", "xai", "qwen", "minimax", "moonshot", "cursor"}:
        return name
    # Model-name markers first.
    if "kimi" in name or re.match(r"^k[23](?:\.\d+)?(?:-|$)", name):
        return "moonshot"
    if "deepseek-" in name:
        return "deepseek"
    if "claude" in name or re.search(r"(?<![a-z0-9])(?:opus|sonnet|haiku)(?![a-z0-9])", name):
        return "anthropic"
    if name == "gpt" or "gpt-" in name or "codex" in name or re.search(
        r"(?<![a-z0-9])(?:o[134]|astra|sol|terra|luna)(?![a-z0-9])", name
    ):
        return "openai"
    if "gemini" in name:
        return "google"
    if "glm-" in name or re.search(r"(?<![a-z0-9])glm(?![a-z0-9])", name):
        return "zhipu"
    if "grok" in name:
        return "xai"
    if "qwen" in name:
        return "qwen"
    if "minimax" in name:
        return "minimax"
    if re.search(r"(?<![a-z0-9])composer(?:-[a-z0-9._-]+)?(?![a-z0-9])", name):
        return "cursor"
    # Provider markers second, only when no model-name marker matched.
    if "moonshot" in name:
        return "moonshot"
    if "deepseek" in name:
        return "deepseek"
    if "zhipu" in name or "bigmodel" in name or re.search(r"(?<![a-z0-9])z-?ai(?![a-z0-9])", name):
        return "zhipu"
    if re.search(r"(?<![a-z0-9])x-?ai(?![a-z0-9])", name):
        return "xai"
    if "dashscope" in name or "alibaba-coding-plan" in name:
        return "qwen"
    if "cursor" in name:
        return "cursor"
    return fallback


def _read_json_dict(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError, RecursionError):
        return {}
    return data if isinstance(data, dict) else {}


class HostFamilyStatus(NamedTuple):
    family: str
    source: str
    verified: bool
    conflicts: tuple[str, ...]


def _host_sources(paths: OhBrosPaths) -> Iterator[tuple[str, str, bool]]:
    """Yield configured families in precedence order, with the fallback last."""
    configured = load_yaml_file(paths.config_dir / "machine.yaml").get("host_model_family")
    if isinstance(configured, str):
        family = configured.strip().casefold()
        if family and family != "auto":
            yield infer_model_family(family, fallback=family), "machine.yaml", True
    model = os.environ.get("OH_BROS_HOST_MODEL", "").strip()
    if model and model.casefold() != "auto":
        yield infer_model_family(model), "env", True
    observed = _read_json_dict(paths.data_dir / "host_model.json")
    name = observed.get("modelName")
    if isinstance(name, str) and name.strip() and name.strip().casefold() != "auto":
        yield infer_model_family(name), "host_model.json", observed.get("verified", True) is True
    yield "google", "default", False


def resolve_host_native_family(paths: OhBrosPaths | None = None) -> tuple[str, str]:
    """Return the native model family and the source that identified it."""
    family, source, _ = next(_host_sources(paths or resolve_paths()))
    return family, source


def resolve_host_native_family_status(paths: OhBrosPaths | None = None) -> HostFamilyStatus:
    """Keep the winning source but withhold verification when known sources disagree."""
    sources = list(_host_sources(paths or resolve_paths()))
    family, source, verified = sources[0]
    known = {src: fam for fam, src, _ in sources if src != "default" and fam not in _UNIDENTIFIED_FAMILIES}
    conflicts: tuple[str, ...] = ()
    if len(set(known.values())) > 1:
        conflicts = tuple(sorted(f"{src}={fam}" for src, fam in known.items()))
    return HostFamilyStatus(family, source, verified and family not in _UNIDENTIFIED_FAMILIES and not conflicts, conflicts)
