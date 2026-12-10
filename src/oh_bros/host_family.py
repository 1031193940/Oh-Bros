"""Pure-stdlib host-native model-family inference; no Pydantic/contracts/discovery-engine imports."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

from oh_bros.paths import OhBrosPaths, load_yaml_file, resolve_paths


def infer_model_family(model_name: str | None, fallback: str = "unknown") -> str:
    """Identify the model behind a provider or proxy from its name."""
    name = (model_name or "").strip().casefold()
    if name in {"openai", "anthropic", "google", "deepseek"}:
        return name
    if "kimi" in name or "moonshot" in name or re.match(r"^k[23](?:\.\d+)?(?:-|$)", name):
        return "moonshot"
    if "deepseek" in name:
        return "deepseek"
    if "claude" in name or re.search(r"(?<![a-z0-9])(?:opus|sonnet|haiku)(?![a-z0-9])", name):
        return "anthropic"
    if name == "gpt" or "gpt-" in name or "codex" in name or re.search(
        r"(?<![a-z0-9])(?:o[134]|astra|sol|terra|luna)(?![a-z0-9])", name
    ):
        return "openai"
    if "gemini" in name:
        return "google"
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
