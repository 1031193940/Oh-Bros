"""Contract-first feature partitioner: validate a module-slice DAG into executable waves.

`validate_and_partition_feature` is pure (no filesystem writes): it validates slice ids, dependency
references, DAG acyclicity and non-overlapping write scopes across slices that are NOT transitively
ordered, optionally prepends a Stage 0 contract node, and derives exact wave/parallelism counts.
"""

from __future__ import annotations

import posixpath
import re
from collections import Counter, deque
from collections.abc import Mapping, Sequence
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from oh_bros.contracts import AcceptanceCriterion, AccessMode, RiskLevel, TaskRole, normalize_task_summary
from oh_bros.workspace.scope_lock import scopes_overlap

_WINDOWS_DRIVE_RE = re.compile(r"^[A-Za-z]:")
_GLOB_CHARS = ("*", "?", "[")


def _reject_bool(value: Any, field_name: str) -> None:
    if isinstance(value, bool):
        raise ValueError(f"{field_name} must be an integer, not a bool")


def _coerce_optional_int(value: Any, *, field_name: str, allow_zero: bool) -> int | None:
    """Normalize an optional integer knob, rejecting bools and out-of-range values."""
    if value is None:
        return None
    _reject_bool(value, field_name)
    if isinstance(value, int):
        parsed = value
    elif isinstance(value, float) and value.is_integer():
        parsed = int(value)
    elif isinstance(value, str) and value.strip().lstrip("+-").isdigit():
        parsed = int(value.strip())
    else:
        raise ValueError(f"{field_name} must be an integer")
    if allow_zero and parsed < 0:
        raise ValueError(f"{field_name} must be >= 0")
    if not allow_zero and parsed <= 0:
        raise ValueError(f"{field_name} must be > 0")
    return parsed


class ModuleSlice(BaseModel):
    """One independently executable Stage 1 module slice."""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    slice_id: str
    goal: str
    summary: str = ""
    write_scope: list[str]
    risk: RiskLevel = RiskLevel.MEDIUM
    depends_on: list[str] = Field(default_factory=list)
    acceptance_criteria: list[AcceptanceCriterion] = Field(default_factory=list)
    frozen_paths: list[str] = Field(default_factory=list)
    role: TaskRole = TaskRole.IMPLEMENT
    access: AccessMode = AccessMode.WRITE
    estimated_lines: int | None = None
    # P5 optional tool-budget knobs (`None` inherits the DAG-level default).
    max_tool_calls: int | None = None  # 0 disables the guard.
    timeout_s: int | None = None
    tool_idle_timeout_s: int | None = None
    reasoning_timeout_s: int | None = None
    task_profile: str | None = None
    salvage_on_timeout: bool | None = None

    @field_validator("summary", mode="before")
    @classmethod
    def _normalize_summary(cls, value: Any) -> str:
        return normalize_task_summary(value)

    @field_validator("estimated_lines", mode="before")
    @classmethod
    def _validate_estimated_lines(cls, value: Any) -> int | None:
        return _coerce_optional_int(value, field_name="estimated_lines", allow_zero=False)

    @field_validator("max_tool_calls", mode="before")
    @classmethod
    def _validate_max_tool_calls(cls, value: Any) -> int | None:
        return _coerce_optional_int(value, field_name="max_tool_calls", allow_zero=True)

    @field_validator("timeout_s", "tool_idle_timeout_s", "reasoning_timeout_s", mode="before")
    @classmethod
    def _validate_timeouts(cls, value: Any) -> int | None:
        return _coerce_optional_int(value, field_name="timeout", allow_zero=False)


class _CoalescedSlice(ModuleSlice):
    # Original criterion IDs remain the evidence keys, including for command-less checks.
    originals: dict[str, ModuleSlice]


class ContractStageSpec(BaseModel):
    """Stage 0 contract slice every Stage 1 slice depends on."""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    slice_id: str = "stage0-contract"
    goal: str
    summary: str = ""
    contract_paths: list[str]
    acceptance_criteria: list[AcceptanceCriterion] = Field(default_factory=list)
    risk: RiskLevel = RiskLevel.HIGH
    # P5 optional tool-budget knobs (`None` inherits the DAG-level default).
    max_tool_calls: int | None = None  # 0 disables the guard.
    timeout_s: int | None = None
    tool_idle_timeout_s: int | None = None
    reasoning_timeout_s: int | None = None
    task_profile: str | None = None
    salvage_on_timeout: bool | None = None

    @field_validator("summary", mode="before")
    @classmethod
    def _normalize_summary(cls, value: Any) -> str:
        return normalize_task_summary(value)

    @field_validator("max_tool_calls", mode="before")
    @classmethod
    def _validate_max_tool_calls(cls, value: Any) -> int | None:
        return _coerce_optional_int(value, field_name="max_tool_calls", allow_zero=True)

    @field_validator("timeout_s", "tool_idle_timeout_s", "reasoning_timeout_s", mode="before")
    @classmethod
    def _validate_timeouts(cls, value: Any) -> int | None:
        return _coerce_optional_int(value, field_name="timeout", allow_zero=False)


class PartitionPlan(BaseModel):
    """Validated, wave-annotated feature partition plan."""

    model_config = ConfigDict(hide_input_in_errors=True)

    run_id: str
    project_root: str
    objective: str
    stage0_contract: ContractStageSpec | None = None
    stage1_slices: list[ModuleSlice]
    stage2_batch_integrate: bool = True
    stage2_parallel_review: bool = True
    wave_count: int = 0
    max_parallelism: int = 1
    warnings: list[str] = Field(default_factory=list)


def _reject_unsafe_repo_path(candidate: str, *, raw: str, field_name: str) -> None:
    """Reject UNC prefixes, absolute paths, Windows drive prefixes, drive-like segments, and trailing dot/whitespace segments."""
    if candidate.startswith("//"):
        raise ValueError(f"invalid_{field_name}: UNC path not allowed: {raw!r}")
    if candidate.startswith("/"):
        raise ValueError(f"invalid_{field_name}: absolute path not allowed: {raw!r}")
    if _WINDOWS_DRIVE_RE.match(candidate):
        raise ValueError(f"invalid_{field_name}: Windows drive prefix not allowed: {raw!r}")
    for seg in candidate.split("/"):
        if not seg:
            continue
        if _WINDOWS_DRIVE_RE.match(seg):
            raise ValueError(f"invalid_{field_name}: Windows drive prefix not allowed: {raw!r}")
        if seg not in (".", "..") and (seg.rstrip(". ") != seg or seg[-1].isspace()):
            raise ValueError(
                f"invalid_{field_name}: trailing dot or whitespace in path segment not allowed: {raw!r}"
            )


def _normalize_repo_pattern(
    raw: str, *, field_name: str, allow_dot_as_wildcard: bool
) -> str:
    """Normalize a repo-relative path/pattern using POSIX separators and reject escapes."""
    if not isinstance(raw, str):
        raise ValueError(f"invalid_{field_name}: path must be a string: {raw!r}")
    if "\x00" in raw:
        raise ValueError(f"invalid_{field_name}: NUL byte in path: {raw!r}")
    raw_posix = raw.replace("\\", "/")
    if not raw_posix.strip():
        raise ValueError(f"invalid_{field_name}: empty path")
    _reject_unsafe_repo_path(raw_posix, raw=raw, field_name=field_name)
    text = raw_posix.strip()
    _reject_unsafe_repo_path(text, raw=raw, field_name=field_name)

    raw_segments = [seg for seg in text.split("/") if seg]
    seen_glob = False
    for seg in raw_segments:
        if seg == ".." and seen_glob:
            raise ValueError(
                f"invalid_{field_name}: parent traversal after glob not allowed: {raw!r}"
            )
        if any(ch in seg for ch in _GLOB_CHARS):
            seen_glob = True

    had_trailing_slash = text.endswith("/")
    normalized = posixpath.normpath(text)
    _reject_unsafe_repo_path(normalized, raw=raw, field_name=field_name)
    if normalized == ".." or normalized.startswith("../"):
        raise ValueError(f"invalid_{field_name}: path escapes repo root: {raw!r}")
    if normalized == ".":
        if allow_dot_as_wildcard:
            return "*"
        raise ValueError(f"invalid_{field_name}: repo root '.' is not allowed: {raw!r}")
    if had_trailing_slash and not normalized.endswith("/"):
        normalized = normalized + "/"
    return normalized


def _validate_slice_ids(slices: Sequence[ModuleSlice]) -> dict[str, ModuleSlice]:
    by_id: dict[str, ModuleSlice] = {}
    for index, module_slice in enumerate(slices):
        slice_id = module_slice.slice_id.strip()
        if not slice_id:
            raise ValueError(f"empty_slice_id: index {index}")
        if slice_id in by_id:
            raise ValueError(f"duplicate_slice_id: {slice_id}")
        by_id[slice_id] = module_slice
    return by_id


def _validate_contract_stage(
    contract_stage: ContractStageSpec, by_id: dict[str, ModuleSlice]
) -> ContractStageSpec:
    contract_slice = contract_stage.slice_id.strip()
    if not contract_slice:
        raise ValueError("empty_contract_slice_id: contract_stage.slice_id must be non-empty")
    if contract_slice in by_id:
        raise ValueError(
            f"duplicate_slice_id: contract stage '{contract_slice}' collides with Stage 1 slice"
        )
    if not contract_stage.contract_paths:
        raise ValueError("empty_contract_paths: contract_stage.contract_paths must be non-empty")
    normalized_paths = [
        _normalize_repo_pattern(path, field_name="contract_path", allow_dot_as_wildcard=False)
        for path in contract_stage.contract_paths
    ]
    return contract_stage.model_copy(
        update={"slice_id": contract_slice, "contract_paths": normalized_paths}
    )


def _normalize_slice_scopes(slices: Sequence[ModuleSlice]) -> dict[str, list[str]]:
    normalized: dict[str, list[str]] = {}
    for module_slice in slices:
        slice_id = module_slice.slice_id.strip()
        normalized[slice_id] = [
            _normalize_repo_pattern(path, field_name="write_scope", allow_dot_as_wildcard=True)
            for path in module_slice.write_scope
        ]
    return normalized


def _validate_dependencies(
    by_id: dict[str, ModuleSlice], *, contract_slice: str | None
) -> dict[str, list[str]]:
    known = set(by_id)
    if contract_slice:
        known.add(contract_slice)
    dependencies: dict[str, list[str]] = {}
    for slice_id, module_slice in by_id.items():
        declared: list[str] = []
        for dep in module_slice.depends_on:
            name = str(dep).strip()
            if name not in known:
                raise ValueError(f"unknown_dependency: {slice_id} depends on {dep!r}")
            if name not in declared:
                declared.append(name)
        dependencies[slice_id] = declared
    return dependencies


def _topological_levels(
    by_id: dict[str, ModuleSlice], dependencies: dict[str, list[str]]
) -> tuple[dict[str, int], list[str]]:
    """Kahn level assignment over slice-to-slice edges; raises `dag_cycle_detected` on any cycle."""
    for slice_id, deps in dependencies.items():
        if slice_id in deps:
            raise ValueError(f"dag_cycle_detected: self-dependency on '{slice_id}'")
    children: dict[str, list[str]] = {slice_id: [] for slice_id in by_id}
    indegree: dict[str, int] = {}
    for slice_id, deps in dependencies.items():
        internal = list(dict.fromkeys(dep for dep in deps if dep in by_id))
        indegree[slice_id] = len(internal)
        for dep in internal:
            children[dep].append(slice_id)
    levels = {slice_id: 0 for slice_id in by_id}
    queue = deque(slice_id for slice_id, degree in indegree.items() if degree == 0)
    topo_order: list[str] = []
    while queue:
        slice_id = queue.popleft()
        topo_order.append(slice_id)
        for child in children[slice_id]:
            levels[child] = max(levels[child], levels[slice_id] + 1)
            indegree[child] -= 1
            if indegree[child] == 0:
                queue.append(child)
    if len(topo_order) != len(by_id):
        cyclic = sorted(slice_id for slice_id, degree in indegree.items() if degree > 0)
        raise ValueError("dag_cycle_detected: " + ", ".join(cyclic))
    return levels, topo_order


def _ancestors(
    by_id: dict[str, ModuleSlice],
    dependencies: dict[str, list[str]],
    topo_order: Sequence[str],
) -> dict[str, set[str]]:
    """Compute transitive ancestor sets iteratively in topological order (no recursion limit)."""
    anc: dict[str, set[str]] = {}
    for node in topo_order:
        internal_deps = [dep for dep in dependencies.get(node, ()) if dep in by_id]
        found: set[str] = set(internal_deps)
        for dep in internal_deps:
            found |= anc[dep]
        anc[node] = found
    return anc


def _reject_parallel_scope_overlaps(
    slices: Sequence[ModuleSlice],
    by_id: dict[str, ModuleSlice],
    ancestors: dict[str, set[str]],
    normalized_scopes: dict[str, list[str]],
) -> None:
    for index, first in enumerate(slices):
        if first.access != AccessMode.WRITE:
            continue
        for second in slices[index + 1 :]:
            if second.access != AccessMode.WRITE:
                continue
            a, b = first.slice_id.strip(), second.slice_id.strip()
            if b in ancestors.get(a, set()) or a in ancestors.get(b, set()):
                continue  # transitively ordered: writes are serialized, not parallel
            overlaps = scopes_overlap(normalized_scopes[a], normalized_scopes[b])
            if overlaps:
                raise ValueError(
                    f"overlapping_write_scope: {a} <-> {b}: {'; '.join(overlaps)}"
                )


def validate_and_partition_feature(
    *,
    run_id: str,
    project_root: str,
    objective: str,
    slices: Sequence[ModuleSlice],
    contract_stage: ContractStageSpec | None = None,
) -> PartitionPlan:
    """Validate `slices` and derive a wave-annotated, contract-first `PartitionPlan`."""
    by_id = _validate_slice_ids(slices)
    validated_contract = (
        _validate_contract_stage(contract_stage, by_id) if contract_stage is not None else None
    )
    contract_slice = validated_contract.slice_id if validated_contract is not None else None
    normalized_scopes = _normalize_slice_scopes(slices)
    dependencies = _validate_dependencies(by_id, contract_slice=contract_slice)
    levels, topo_order = _topological_levels(by_id, dependencies)
    ancestors = _ancestors(by_id, dependencies, topo_order)
    _reject_parallel_scope_overlaps(slices, by_id, ancestors, normalized_scopes)

    stage_offset = 1 if validated_contract is not None else 0
    stage1_slices: list[ModuleSlice] = []
    for module_slice in slices:
        slice_id = module_slice.slice_id.strip()
        depends_on = list(dependencies[slice_id])
        if contract_slice:
            depends_on = [contract_slice, *[dep for dep in depends_on if dep != contract_slice]]
        stage1_slices.append(
            module_slice.model_copy(
                update={
                    "slice_id": slice_id,
                    "depends_on": depends_on,
                    "write_scope": normalized_scopes[slice_id],
                }
            )
        )

    waves: Counter[int] = Counter()
    if validated_contract is not None:
        waves[0] = 1
    for slice_id in by_id:
        waves[levels[slice_id] + stage_offset] += 1
    if waves:
        wave_count = max(waves) + 1
        max_parallelism = max(waves.values())
    else:
        wave_count = 1 if validated_contract is not None else 0
        max_parallelism = 1

    return PartitionPlan(
        run_id=run_id,
        project_root=project_root,
        objective=objective,
        stage0_contract=validated_contract,
        stage1_slices=stage1_slices,
        wave_count=wave_count,
        max_parallelism=max_parallelism,
    )


def coalesce_homogeneous_micro_slices(
    slices: Sequence[ModuleSlice], *, max_changed_lines: int = 500, estimated_lines: Mapping[str, int] | None = None,
    contract_stage: ContractStageSpec | None = None,
) -> list[ModuleSlice]:
    """Coalesce explicitly marked, non-conflicting micro-doc or micro-config edits within a directory.

    The planner's profile attests segment independence. Never infer it from small estimates alone.
    """
    original = list(slices)
    suffixes = {"micro-doc": (".md", ".mdx", ".rst", ".txt", ".adoc"),
                "micro-config": (".yaml", ".yml", ".toml", ".json", ".ini", ".cfg")}
    if not estimated_lines or type(max_changed_lines) is not int or max_changed_lines <= 0:
        return original
    groups: dict[tuple[str, str], list[ModuleSlice]] = {}
    try:
        by_id = _validate_slice_ids(original)
        if contract_stage is not None:
            _validate_contract_stage(contract_stage, by_id)
        scopes = _normalize_slice_scopes(original)
        for item in original:
            profile = item.task_profile or ""
            paths = scopes[item.slice_id.strip()]
            if (profile not in suffixes or not paths or isinstance(item, _CoalescedSlice)
                    or item.role != TaskRole.IMPLEMENT or item.access != AccessMode.WRITE
                    or any(not p.lower().endswith(suffixes[profile]) or any(c in p for c in _GLOB_CHARS) for p in paths)
                    or len({posixpath.dirname(p) for p in paths}) != 1):
                continue
            groups.setdefault((profile, posixpath.dirname(paths[0])), []).append(item)
        owners: dict[str, str] = {}
        merged: dict[str, ModuleSlice] = {}
        for group in groups.values():
            if len(group) < 2:
                continue
            first = group[0]
            ids = {s.slice_id.strip() for s in group}
            sizes = [estimated_lines.get(key, 0) for key in ids]
            if any(type(n) is not int or n <= 0 for n in sizes) or sum(sizes) > max_changed_lines:
                return original
            # Matching incoming AND outgoing edges prevents introducing new ordering or hiding overlaps.
            varying = {"slice_id", "goal", "summary", "write_scope", "acceptance_criteria", "frozen_paths",
                       "estimated_lines"}
            if any(s.model_dump(exclude=varying) != first.model_dump(exclude=varying) for s in group):
                return original
            if any(0 < len(ids.intersection(d.strip() for d in peer.depends_on)) < len(ids) for peer in original):
                return original
            checks = [ac for s in group for ac in s.acceptance_criteria]
            scope = list(dict.fromkeys(p for s in group for p in scopes[s.slice_id.strip()]))
            frozen = list(dict.fromkeys(p for s in group for p in s.frozen_paths))
            requirements = [{(a.mode, a.kind, bool(a.check)) for a in s.acceptance_criteria} for s in group]
            if (len({ac.id.strip() for ac in checks if ac.id.strip()}) != len(checks)
                    or any(req != requirements[0] for req in requirements)
                    or (frozen and scopes_overlap(scope, frozen))):
                return original
            owner = first.slice_id.strip()
            owners.update(dict.fromkeys(ids, owner))
            merged[owner] = _CoalescedSlice(**first.model_dump(exclude=varying), slice_id=owner,
                goal="\n".join(f"[{s.slice_id}] {s.goal}" for s in group), summary=first.summary,
                write_scope=scope, acceptance_criteria=checks, frozen_paths=frozen,
                estimated_lines=sum(sizes) if all(s.estimated_lines is not None for s in group) else None,
                originals={s.slice_id: s.model_copy(deep=True) for s in group})
        if not merged:
            return original
        candidate = [merged.get(s.slice_id.strip(), s) for s in original
                     if s.slice_id.strip() not in owners or s.slice_id.strip() in merged]
        candidate = [s.model_copy(update={"depends_on": list(dict.fromkeys(owners.get(d.strip(), d) for d in s.depends_on))})
                     for s in candidate]
        return validate_and_partition_feature(
            run_id="", project_root=".", objective="", slices=candidate, contract_stage=contract_stage,
        ).stage1_slices
    except ValueError:
        return original


def extract_coalesced_slice_map(
    slices: Sequence[ModuleSlice],
) -> tuple[list[ModuleSlice], dict[str, list[str]]]:
    """Keep original slice IDs beside the plan so its modules round-trip through strict validation."""
    plain: list[ModuleSlice] = []
    coalesced: dict[str, list[str]] = {}
    for item in slices:
        if isinstance(item, _CoalescedSlice):
            coalesced[item.slice_id] = list(item.originals)
            item = ModuleSlice.model_validate(item.model_dump(exclude={"originals"}))
        plain.append(item)
    return plain, coalesced
