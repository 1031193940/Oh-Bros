"""Process-lane selection decoupled from the R-IQ model floor.

Lanes decide *how much process* a task needs (review families, fan-out, verification gates);
the IQ floor decides *which model tier* executes it.  Keeping the two axes separate is the
``I-DECOUPLE`` invariant from the v0.5 speed contract.
"""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, Field

from oh_bros.contracts import RiskLevel, TaskBrief


class ProcessLane(StrEnum):
    FAST = "fast"
    STANDARD = "standard"
    DEEP = "deep"


_LANE_RANK: dict[ProcessLane, int] = {
    ProcessLane.FAST: 0,
    ProcessLane.STANDARD: 1,
    ProcessLane.DEEP: 2,
}


class FrictionRemoval(BaseModel):
    activity: str
    subsumed_by: str
    proof: str


class LanePlan(BaseModel):
    lane: ProcessLane
    risk_effective: RiskLevel
    min_review_families: int
    blocking_review_families: int
    hedged_second_family: bool
    allow_explore_fanout: int
    require_full_verify_before_apply: bool = True
    require_cross_family_review: bool = True
    friction_removed: list[FrictionRemoval] = Field(default_factory=list)
    iq_floor: dict[str, str]


_LANE_RESOURCES: dict[ProcessLane, tuple[int, int, bool, int]] = {
    ProcessLane.FAST: (1, 1, False, 0),
    ProcessLane.STANDARD: (1, 1, True, 2),
    ProcessLane.DEEP: (2, 2, False, 3),
}

_FAST_FRICTION = [
    FrictionRemoval(
        activity="full-repo rebaseline",
        subsumed_by="localized write_scope diff",
        proof="write_scope has at most 3 concrete files and no '**' wildcard",
    ),
    FrictionRemoval(
        activity="multi-family review panel",
        subsumed_by="single blocking cross-family review",
        proof="verified acceptance checks present and lane budget min_review_families == 1",
    ),
]


def _computed_lane(risk_effective: RiskLevel, brief: TaskBrief, has_checks: bool) -> ProcessLane:
    if risk_effective in (RiskLevel.HIGH, RiskLevel.CRITICAL):
        return ProcessLane.DEEP
    if risk_effective == RiskLevel.MEDIUM:
        return ProcessLane.STANDARD
    localized = len(brief.write_scope) <= 3 and not any("**" in path for path in brief.write_scope)
    return ProcessLane.FAST if has_checks and localized else ProcessLane.STANDARD


def select_lane(
    *,
    risk_effective: RiskLevel,
    brief: TaskBrief,
    has_checks: bool = True,
    min_lane: ProcessLane | str | None = None,
) -> LanePlan:
    """Select the process lane, honouring ``min_lane`` as an upward-only floor."""
    lane = _computed_lane(risk_effective, brief, has_checks)
    if min_lane is not None:
        requested = min_lane if isinstance(min_lane, ProcessLane) else ProcessLane(min_lane)
        if _LANE_RANK[requested] > _LANE_RANK[lane]:
            lane = requested
    min_families, blocking_families, hedged, fanout = _LANE_RESOURCES[lane]
    return LanePlan(
        lane=lane,
        risk_effective=risk_effective,
        min_review_families=min_families,
        blocking_review_families=blocking_families,
        hedged_second_family=hedged,
        allow_explore_fanout=fanout,
        friction_removed=list(_FAST_FRICTION) if lane is ProcessLane.FAST else [],
        iq_floor={
            "tier": "flagship",
            "effort": "xhigh" if risk_effective == RiskLevel.CRITICAL else "high",
        },
    )
