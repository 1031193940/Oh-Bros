"""Pure-stdlib host-native model-family inference; no Pydantic/contracts/discovery-engine imports."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

from oh_bros.paths import OhBrosPaths, load_yaml_file, resolve_paths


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


def resolve_host_native_family(paths: OhBrosPaths | None = None) -> tuple[str, str]:
    """Return the native model family and the source that identified it."""
    paths = paths or resolve_paths()
    configured = load_yaml_file(paths.config_dir / "machine.yaml").get("host_model_family")
    if isinstance(configured, str):
        family = configured.strip().casefold()
        if family and family != "auto":
            return infer_model_family(family, fallback=family), "machine.yaml"
    model = os.environ.get("OH_BROS_HOST_MODEL", "").strip()
    if model and model.casefold() != "auto":
        return infer_model_family(model), "env"
    observed = _read_json_dict(paths.data_dir / "host_model.json").get("modelName")
    if isinstance(observed, str) and observed.strip() and observed.strip().casefold() != "auto":
        return infer_model_family(observed), "host_model.json"
    return "google", "default"
