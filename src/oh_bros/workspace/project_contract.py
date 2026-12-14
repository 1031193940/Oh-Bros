"""Project contract (`.oh-bros.yaml`) loader with zero-config lockfile auto-detection."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator

from oh_bros.contracts import CheckKind, CheckMode, TaskRole
from oh_bros.paths import load_yaml_file

ThreatModel = Literal["local_trusted_host", "shared_host", "multi_tenant_untrusted"]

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


class ReviewContractConfig(BaseModel):
    threat_model: ThreatModel = "local_trusted_host"
    out_of_scope_assumptions: list[str] = Field(default_factory=list)


class ToolBudgetConfig(BaseModel):
    mode: Literal["adaptive", "shadow", "legacy"] = "adaptive"
    repo_scale: Literal["auto", "small", "large"] = "auto"
    max_tool_calls: int | None = None
    by_role: dict[TaskRole, int] = Field(default_factory=dict)

    @field_validator("max_tool_calls", mode="before")
    @classmethod
    def _reject_bool_max_tool_calls(cls, value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError("max_tool_calls must be an integer, not a boolean")
        return value

    @field_validator("max_tool_calls")
    @classmethod
    def _reject_negative_max_tool_calls(cls, value: int | None) -> int | None:
        if value is not None and value < 0:
            raise ValueError("max_tool_calls must be >= 0")
        return value

    @field_validator("by_role", mode="before")
    @classmethod
    def _validate_by_role(cls, value: Any) -> Any:
        if value is None:
            return {}
        if not isinstance(value, Mapping):
            raise ValueError("by_role must be a mapping of task roles to call limits")
        validated: dict[TaskRole, int] = {}
        for raw_key, raw_count in value.items():
            key_text = str(getattr(raw_key, "value", raw_key)).strip()
            try:
                role = TaskRole(key_text)
            except ValueError as exc:
                raise ValueError(f"invalid tool_budget.by_role role: {raw_key!r}") from exc
            if (
                isinstance(raw_count, bool)
                or not isinstance(raw_count, int)
                or raw_count < 0
            ):
                raise ValueError(
                    "tool_budget.by_role counts must be non-negative integers"
                )
            validated[role] = raw_count
        return validated


class ProjectContract(BaseModel):
    version: int = 1
    hydration: HydrationConfig = Field(default_factory=HydrationConfig)
    verification: VerificationConfig = Field(default_factory=VerificationConfig)
    review: ReviewContractConfig = Field(default_factory=ReviewContractConfig)
    tool_budget: ToolBudgetConfig = Field(default_factory=ToolBudgetConfig)
    env_files_copy_allowlist: list[str] = Field(default_factory=list)
    protected_paths: list[str] = Field(default_factory=lambda: list(DEFAULT_PROTECTED_PATHS))
    snapshot_exclude: list[str] = Field(default_factory=list)
    max_snapshot_bytes: int | None = None
    max_snapshot_files: int | None = None
    source_path: str | None = None


def compute_review_policy_digest(
    contract: ProjectContract,
    adjudications: Sequence[Mapping[str, Any]] = (),
) -> str:
    """Return a stable digest binding the review threat model and adjudications.

    An untouched local-trust contract intentionally hashes to the empty string so
    existing projects keep their legacy ``spec_digest`` values byte-for-byte.
    """
    out_of_scope = sorted(
        {
            str(assumption).strip()
            for assumption in contract.review.out_of_scope_assumptions
            if str(assumption).strip()
        }
    )
    adj_items = sorted(
        (
            str(adjudication.get("finding_key") or "").strip(),
            str(adjudication.get("disposition") or "").strip().casefold(),
            str(adjudication.get("rationale") or "").strip(),
        )
        for adjudication in adjudications
        if isinstance(adjudication, Mapping)
        and str(adjudication.get("finding_key") or "").strip()
    )
    if contract.review.threat_model == "local_trusted_host" and not out_of_scope and not adj_items:
        return ""
    payload = {
        "threat_model": contract.review.threat_model,
        "out_of_scope_assumptions": out_of_scope,
        "adjudications": adj_items,
    }
    encoded = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:12]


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
