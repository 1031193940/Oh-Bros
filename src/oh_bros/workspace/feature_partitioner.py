"""Contract-first feature partitioner: validate a module-slice DAG into executable waves.

`validate_and_partition_feature` is pure (no filesystem writes): it validates slice ids, dependency
references, DAG acyclicity and non-overlapping write scopes across slices that are NOT transitively
ordered, optionally prepends a Stage 0 contract node, and derives exact wave/parallelism counts.
"""

from __future__ import annotations

from collections import Counter, deque
from collections.abc import Sequence

from pydantic import BaseModel, Field

from oh_bros.contracts import AcceptanceCriterion, AccessMode, RiskLevel, TaskRole
from oh_bros.workspace.scope_lock import scopes_overlap


class ModuleSlice(BaseModel):
    """One independently executable Stage 1 module slice."""

    slice_id: str
    goal: str
    write_scope: list[str]
    risk: RiskLevel = RiskLevel.MEDIUM
    depends_on: list[str] = Field(default_factory=list)
    acceptance_criteria: list[AcceptanceCriterion] = Field(default_factory=list)
    frozen_paths: list[str] = Field(default_factory=list)
    role: TaskRole = TaskRole.IMPLEMENT
    access: AccessMode = AccessMode.WRITE


class ContractStageSpec(BaseModel):
    """Stage 0 contract slice every Stage 1 slice depends on."""

    slice_id: str = "stage0-contract"
    goal: str
    contract_paths: list[str]
    acceptance_criteria: list[AcceptanceCriterion] = Field(default_factory=list)
    risk: RiskLevel = RiskLevel.HIGH


class PartitionPlan(BaseModel):
    """Validated, wave-annotated feature partition plan."""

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
) -> dict[str, int]:
    """Kahn level assignment over slice-to-slice edges; raises `dag_cycle_detected` on any cycle."""
    children: dict[str, list[str]] = {slice_id: [] for slice_id in by_id}
    indegree: dict[str, int] = {}
    for slice_id, deps in dependencies.items():
        internal = [dep for dep in deps if dep in by_id and dep != slice_id]
        indegree[slice_id] = len(internal)
        if slice_id in deps:
            indegree[slice_id] = max(indegree[slice_id], 1)
        for dep in internal:
            children[dep].append(slice_id)
    levels = {slice_id: 0 for slice_id in by_id}
    queue = deque(slice_id for slice_id, degree in indegree.items() if degree == 0)
    processed = 0
    while queue:
        slice_id = queue.popleft()
        processed += 1
        for child in children[slice_id]:
            levels[child] = max(levels[child], levels[slice_id] + 1)
            indegree[child] -= 1
            if indegree[child] == 0:
                queue.append(child)
    if processed != len(by_id):
        cyclic = sorted(slice_id for slice_id, degree in indegree.items() if degree > 0)
        raise ValueError("dag_cycle_detected: " + ", ".join(cyclic))
    return levels


def _ancestors(by_id: dict[str, ModuleSlice], dependencies: dict[str, list[str]]) -> dict[str, set[str]]:
    memo: dict[str, set[str]] = {}

    def collect(slice_id: str) -> set[str]:
        if slice_id in memo:
            return memo[slice_id]
        found: set[str] = set()
        for dep in dependencies.get(slice_id, []):
            if dep not in by_id:
                continue
            found.add(dep)
            found.update(collect(dep))
        memo[slice_id] = found
        return found

    for slice_id in by_id:
        collect(slice_id)
    return memo


def _reject_parallel_scope_overlaps(
    slices: Sequence[ModuleSlice], by_id: dict[str, ModuleSlice], ancestors: dict[str, set[str]]
) -> None:
    for index, first in enumerate(slices):
        for second in slices[index + 1 :]:
            a, b = first.slice_id.strip(), second.slice_id.strip()
            if b in ancestors.get(a, set()) or a in ancestors.get(b, set()):
                continue  # transitively ordered: writes are serialized, not parallel
            overlaps = scopes_overlap(first.write_scope, second.write_scope)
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
    contract_slice = contract_stage.slice_id.strip() if contract_stage is not None else None
    dependencies = _validate_dependencies(by_id, contract_slice=contract_slice)
    levels = _topological_levels(by_id, dependencies)
    ancestors = _ancestors(by_id, dependencies)
    _reject_parallel_scope_overlaps(slices, by_id, ancestors)

    stage_offset = 1 if contract_stage is not None else 0
    stage1_slices: list[ModuleSlice] = []
    for module_slice in slices:
        slice_id = module_slice.slice_id.strip()
        depends_on = list(dependencies[slice_id])
        if contract_slice:
            depends_on = [contract_slice, *[dep for dep in depends_on if dep != contract_slice]]
        stage1_slices.append(module_slice.model_copy(update={"slice_id": slice_id, "depends_on": depends_on}))

    waves: Counter[int] = Counter()
    if contract_stage is not None:
        waves[0] = 1
    for slice_id in by_id:
        waves[levels[slice_id] + stage_offset] += 1
    if waves:
        wave_count = max(waves) + 1
        max_parallelism = max(waves.values())
    else:
        wave_count = 1 if contract_stage is not None else 0
        max_parallelism = 1

    return PartitionPlan(
        run_id=run_id,
        project_root=project_root,
        objective=objective,
        stage0_contract=contract_stage,
        stage1_slices=stage1_slices,
        wave_count=wave_count,
        max_parallelism=max_parallelism,
    )
