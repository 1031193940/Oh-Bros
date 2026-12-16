"""Validated preferences shared by routing and policy inspection."""

from __future__ import annotations

from fnmatch import fnmatchcase
from typing import Any, Literal, get_args

import yaml
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError, field_validator, model_validator

from oh_bros.runtime_primitives import (
    EFFORT_RANK as EFFORT_RANK, RoutingPolicyError, resolve_effort_for_option as resolve_effort_for_option,
)
from oh_bros.contracts import ExecutorKind, ModelTier, RiskLevel, TaskRole
from oh_bros.paths import OhBrosPaths, resolve_paths

ROUTING_PRESETS: dict[str, dict[str, Any]] = {
    "default": {"min_tier": "fast", "min_effort": None},
    "no_fast": {"min_tier": "workhorse", "min_effort": None},
    "flagship": {"min_tier": "flagship", "min_effort": "high"},
}
EffortFloor = Literal["low", "medium", "high", "xhigh", "max"]
TierAction = Literal["fail", "fallback"]
EffortAction = Literal["clamp_max", "strict"]
EffortTarget = Literal["none", "minimal", "low", "medium", "high", "xhigh", "max", "default"]


class RoleRoutingOverride(BaseModel):
    model_config = ConfigDict(extra="forbid")
    min_tier: ModelTier | None = None
    min_effort: EffortFloor | None = None
    on_tier_floor_unmet: TierAction | None = None
    on_effort_floor_unmet: EffortAction | None = None

    @field_validator("min_tier", mode="before")
    @classmethod
    def _check_axis(cls, value: Any) -> Any:
        if value in get_args(EffortFloor):
            raise ValueError(f"min_tier expects fast, workhorse or flagship. For effort use min_effort: {value}")
        return value


class RoutingPolicy(RoleRoutingOverride):
    preset: Literal["default", "no_fast", "flagship"] = "default"
    min_lane: Literal["fast", "standard", "deep"] | None = None
    min_tier: ModelTier = ModelTier.FAST
    on_tier_floor_unmet: TierAction = "fail"
    on_effort_floor_unmet: EffortAction = "clamp_max"
    native_policy: Literal["exempt_specialized", "exempt_all", "enforce"] = "exempt_specialized"
    native_critical_eligible: bool = Field(default=False, strict=True, exclude_if=lambda value: not value)
    per_role: dict[TaskRole, RoleRoutingOverride] = Field(default_factory=dict)
    denied_models: list[str] = Field(default_factory=list)
    role_risk_tier_matrix: dict[str, dict[str, str]] = Field(default_factory=dict)
    tier_effort_map: dict[str, str] = Field(default_factory=dict)
    effort_ladder: dict[str, dict[str, str]] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def _expand_preset(cls, data: Any) -> Any:
        if isinstance(data, dict) and isinstance(preset := data.get("preset"), str):
            return {**ROUTING_PRESETS.get(preset, {}), **data}
        return data

    @field_validator("role_risk_tier_matrix", "tier_effort_map", "effort_ladder")
    @classmethod
    def _validate_matrix(cls, value, info):
        schemas = {
            "role_risk_tier_matrix": dict[TaskRole, dict[RiskLevel, ModelTier]],
            "tier_effort_map": dict[ModelTier, EffortTarget],
            "effort_ladder": dict[TaskRole, dict[RiskLevel, EffortTarget]],
        }
        TypeAdapter(schemas[info.field_name]).validate_python(value)
        return value

    def is_default(self) -> bool:
        return self == RoutingPolicy()

    def effective_min_tier(self, role: TaskRole) -> ModelTier:
        return self.per_role.get(role, self).min_tier or self.min_tier

    def effective_min_effort(self, role: TaskRole) -> str | None:
        return self.per_role.get(role, self).min_effort or self.min_effort

    def effective_on_tier_floor_unmet(self, role: TaskRole) -> TierAction:
        return self.per_role.get(role, self).on_tier_floor_unmet or self.on_tier_floor_unmet

    def effective_on_effort_floor_unmet(self, role: TaskRole) -> EffortAction:
        return self.per_role.get(role, self).on_effort_floor_unmet or self.on_effort_floor_unmet

    def is_native_tier_exempt(self, agent_id: str, executor: str) -> bool:
        return executor == ExecutorKind.NATIVE and (
            self.native_policy == "exempt_all" or
            self.native_policy == "exempt_specialized" and agent_id in {"native:research", "native:browser"}
        )

    def is_native_effort_exempt(self, agent_id: str, executor: str) -> bool:
        return executor == ExecutorKind.NATIVE and self.native_policy != "enforce"

    def is_model_denied(self, slug: str) -> bool:
        name = slug.casefold()
        return any(name == pattern or fnmatchcase(name, pattern) for pattern in map(str.casefold, self.denied_models))

    def compact_dict(self) -> dict[str, Any]:
        summary = self.model_dump(
            mode="json", include={"min_tier", "min_effort", "on_tier_floor_unmet", "on_effort_floor_unmet",
                                  "native_policy", "native_critical_eligible"},
            exclude_defaults=True, exclude_none=True,
        )
        roles = {}
        for role, override in self.per_role.items():
            fields = override.model_dump(mode="json", exclude_none=True)
            if fields:
                roles[role.value] = fields
        if roles:
            summary["roles"] = roles
        if self.denied_models:
            summary["denied"] = len(self.denied_models)
        return summary


class _PreferencesLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        keys = set()
        for key_node, _ in node.value:
            if key_node.tag == "tag:yaml.org,2002:merge":
                continue
            key = self.construct_object(key_node)
            if key in keys:
                raise RoutingPolicyError(f"duplicate YAML key {key!r} on line {key_node.start_mark.line + 1}")
            keys.add(key)
        return super().construct_mapping(node, deep)


def load_routing_policy(paths: OhBrosPaths | None = None) -> tuple[RoutingPolicy, dict[str, Any]]:
    path = (paths or resolve_paths()).config_dir / "preferences.yaml"
    try:
        content = path.read_text(encoding="utf-8-sig")
        preferences = yaml.load(content, Loader=_PreferencesLoader)
        if preferences is None and all(not line.partition("#")[0].strip() for line in content.splitlines()):
            preferences = {}
        if not isinstance(preferences, dict):
            raise RoutingPolicyError("expected a YAML mapping at the document root")
        routing = preferences.get("routing")
        return RoutingPolicy.model_validate({} if routing is None else routing), preferences
    except FileNotFoundError:
        return RoutingPolicy(), {}
    except (OSError, ValueError, TypeError, RecursionError, yaml.YAMLError) as error:
        if isinstance(error, ValidationError):
            first = error.errors(include_input=False)[0]
            detail = ".".join(str(key) for key in ("routing", *first["loc"])) + ": " + first["msg"]
        else:
            detail = str(error)
        raise RoutingPolicyError(f"Invalid routing preferences in {path}: {detail}") from error


def load_routing_policy_safe(paths: OhBrosPaths | None = None) -> tuple[RoutingPolicy, dict[str, Any], str | None]:
    try:
        policy, preferences = load_routing_policy(paths)
        return policy, preferences, None
    except RoutingPolicyError as error:
        return RoutingPolicy(), {}, str(error)


