"""Project contract (`.oh-bros.yaml`) loader with zero-config lockfile auto-detection."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field

from oh_bros.contracts import CheckKind, CheckMode
from oh_bros.paths import load_yaml_file

DEFAULT_PROTECTED_PATHS = [
    "uv.lock",
    "pnpm-lock.yaml",
    "package-lock.json",
    "yarn.lock",
    "Cargo.lock",
    "poetry.lock",
    ".github/workflows/**",
]


class PythonHydrationConfig(BaseModel):
    strategy: Literal["auto", "uv_sync", "none"] = "auto"
    extra_args: list[str] = Field(default_factory=lambda: ["--frozen"])
    verify_editable_root: bool = True
    package_import_name: str | None = None


class NodeHydrationConfig(BaseModel):
    strategy: Literal["auto", "pnpm_offline", "npm_ci", "none"] = "auto"
    readonly_junction: bool = True


class RustHydrationConfig(BaseModel):
    isolated_target_dir: bool = True


class HydrationConfig(BaseModel):
    mode: Literal["auto", "custom", "none"] = "auto"
    python: PythonHydrationConfig = Field(default_factory=PythonHydrationConfig)
    node: NodeHydrationConfig = Field(default_factory=NodeHydrationConfig)
    rust: RustHydrationConfig = Field(default_factory=RustHydrationConfig)
    custom_commands: list[str] = Field(default_factory=list)


class FrozenCheckSpec(BaseModel):
    id: str
    cmd: str
    frozen_paths: list[str] = Field(default_factory=list)
    mode: CheckMode | None = None
    kind: CheckKind | None = None


class PathGateSpec(BaseModel):
    id: str
    paths: list[str] = Field(default_factory=list)
    cmd: str
    frozen_paths: list[str] = Field(default_factory=list)
    mode: CheckMode | None = None
    kind: CheckKind | None = None


class VerificationConfig(BaseModel):
    baseline_required: bool = True
    frozen_checks: list[FrozenCheckSpec] = Field(default_factory=list)
    path_gates: list[PathGateSpec] = Field(default_factory=list)
    env_allowlist: list[str] = Field(default_factory=list)
    require_checks: Literal["medium_high", "all", "none"] = "medium_high"
    regression_test_paths: list[str] = Field(
        default_factory=lambda: [
            "tests/**",
            "test/**",
            "**/*_test.py",
            "**/test_*.py",
            "**/*.test.*",
            "**/*.spec.*",
        ]
    )
    max_parallel_writers: int | None = None


class ProjectContract(BaseModel):
    version: int = 1
    hydration: HydrationConfig = Field(default_factory=HydrationConfig)
    verification: VerificationConfig = Field(default_factory=VerificationConfig)
    env_files_copy_allowlist: list[str] = Field(default_factory=list)
    protected_paths: list[str] = Field(default_factory=lambda: list(DEFAULT_PROTECTED_PATHS))
    snapshot_exclude: list[str] = Field(default_factory=list)
    max_snapshot_bytes: int | None = None
    max_snapshot_files: int | None = None
    source_path: str | None = None


def load_project_contract(project_root: Path) -> ProjectContract:
    """Load `<project_root>/.oh-bros.yaml` if present, else return sensible auto-detected defaults."""
    for fname in (".oh-bros.yaml", ".oh-bros.yml"):
        p = project_root / fname
        if p.exists() and p.is_file():
            raw = load_yaml_file(p)
            contract = ProjectContract.model_validate(raw)
            contract.source_path = str(p)
            return contract
    return ProjectContract()
