"""Render a compact, human-centric MISSION.md view for a workflow run."""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from oh_bros import ports
from oh_bros.check_rules import (
    max_disjoint_review_families, normalize_family, reviewer_family_union, validate_delivery_unions,
    validate_reviewer_families,
)
from oh_bros.contracts import AccessMode, HostStateSnapshot, RiskLevel, TaskBrief, TaskState
from oh_bros.paths import load_yaml_file, resolve_paths
from oh_bros.quality.report_parser import _ASSUMPTION_RE, normalize_open_question
from oh_bros.quality.review_pack_meta import has_delta_pack
from oh_bros.quality.verifier import merge_effective_checks
from oh_bros.routing.circuit_breaker import project_breakers_for_display
from oh_bros.routing.lanes import ProcessLane, select_lane
from oh_bros.routing.triage import triage_task_brief
from oh_bros.storage.checkpoint import load_runtime_checkpoint_readonly
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.host_context import _is_link, read_intent_log, resolve_active_intent_amendments
from oh_bros.storage.host_state import format_host_state_anchor, inspect_host_state
from oh_bros.storage.human_view import (
    assign_unique_refs, canonical_sha256, compute_view_id, derive_finding_key, parse_current_result,
    render_inline_code, render_literal_block, sanitize_inline_text, summarize_run_state,
)
from oh_bros.storage.live_state import redact_sensitive_text
from oh_bros.workspace.project_contract import ProjectContract, load_project_contract

_RISK_ORDER: tuple[RiskLevel, ...] = (
    RiskLevel.LOW,
    RiskLevel.MEDIUM,
    RiskLevel.HIGH,
    RiskLevel.CRITICAL,
)
_RISK_RANK: dict[RiskLevel, int] = {r: idx for idx, r in enumerate(_RISK_ORDER)}
_LANE_ORDER: tuple[ProcessLane, ...] = (
    ProcessLane.FAST,
    ProcessLane.STANDARD,
    ProcessLane.DEEP,
)
_LANE_RANK: dict[ProcessLane, int] = {lane: idx for idx, lane in enumerate(_LANE_ORDER)}
_WHITEBOX_KEYS: tuple[str, ...] = (
    "lane",
    "risk_static",
    "risk_effective",
    "ratchet_events",
    "friction_removed",
)
# Task states that mean a decision was already resolved interactively: a stale persisted
# `runtime_interrupt` for such a task must never resurface as a blocking one-way door.
_RESOLVED_INTERRUPT_TASK_STATES: frozenset[str] = frozenset(
    {"accepted", "cancelled", "findings_logged", "prepared", "queued", "running", "superseded"}
)
# Terminal states whose `claimed.status` may still legitimately be a live `needs_decision`.
_CLAIMED_BLOCKING_STATES: frozenset[str] = frozenset({"succeeded", "failed", "interrupted"})
_SCOPE_PAYLOAD_KEYS: tuple[str, ...] = (
    "affected_files",
    "affected_paths",
    "scope",
    "write_scope",
    "scope_violations",
    "tampered_files",
    "reverted_violations",
    "reparse_violations",
    "observed_paths",
    "observed_files",
    "diff_files",
    "untracked_files",
    "uncontracted_paths",
    "uncovered_paths",
    "uninspectable_binary_paths",
    "files",
    "paths",
    "target",
    "targets",
    "conflicts",
)
_ONE_WAY_DOOR_OPTIONS: dict[str, tuple[tuple[str, str], ...]] = {
    "needs_decision": (
        ("continue", "send explicit guidance and re-run the same task"),
        ("reroute", "start a fresh attempt (clean_base by default) with a revised brief or agent"),
        ("cancel", "abandon the task without integrating its work"),
    ),
    "uncontracted_api_or_security": (
        ("accept", "explicitly accept the API/schema/security boundary change and integrate the verified work"),
        ("reroute", "revise the contract/scope and retry before any integration"),
        ("cancel", "reject the boundary change and abandon the task"),
    ),
    "merge_conflict": (
        ("continue", "resolve the conflict and re-verify the merged tree"),
        ("reroute", "start a clean-base attempt against the latest integration head"),
        ("cancel", "abandon the conflicting task"),
    ),
    "scope_or_tampering_violation": (
        ("reroute", "retry from a clean base with the contracted scope enforced"),
        ("cancel", "discard the evidence and abandon the task"),
    ),
    "same_cause_halt": (
        ("reroute", "retry with a new agent/tier or revised instructions"),
        ("cancel", "stop retrying and abandon the task"),
    ),
    "delivery_gate_unmet": (
        ("continue", "provide the missing verification evidence and re-run the gate"),
        ("reroute", "retry with the required checks explicitly in scope"),
        ("cancel", "abandon the run without applying"),
    ),
    "apply_confirmation_required": (
        ("apply", "operator explicitly applies the verified run to the main workspace"),
        ("cancel", "keep the main workspace untouched and abandon the run"),
    ),
    "execution_failed": (
        ("continue", "retry the same task with explicit guidance"),
        ("reroute", "start a fresh attempt with a different agent or tier"),
        ("cancel", "abandon the failed task"),
    ),
}
_DEFAULT_DECISION_OPTIONS: tuple[tuple[str, str], ...] = (
    ("continue", "send explicit guidance and re-run the same task"),
    ("reroute", "start a fresh attempt with a revised brief or agent"),
    ("cancel", "abandon the task without integrating its work"),
)


def _safe_task_triage_path(run_dir: Path, task_id: str) -> Path | None:
    if not task_id or task_id in (".", "..") or "/" in task_id or "\\" in task_id or "\x00" in task_id:
        return None
    return run_dir / "tasks" / task_id / "triage.json"


def write_task_triage_snapshot(run_dir: Path, task_id: str, snapshot: dict[str, Any]) -> Path | None:
    """Persist the initial static triage snapshot atomically under `tasks/<task_id>/triage.json`."""
    target = _safe_task_triage_path(run_dir, task_id)
    if target is None:
        return None
    return write_text_atomic(target, json.dumps(snapshot, ensure_ascii=False, indent=2))


def read_task_triage_snapshot(run_dir: Path | None, task_id: str) -> dict[str, Any] | None:
    """Read a persisted static triage snapshot if present and valid; return `None` otherwise."""
    if run_dir is None:
        return None
    target = _safe_task_triage_path(run_dir, task_id)
    if target is None or not target.is_file():
        return None
    try:
        parsed = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError, RecursionError):
        return None
    if not isinstance(parsed, dict):
        return None
    raw_rs = parsed.get("risk_static")
    if not isinstance(raw_rs, str):
        return None
    try:
        RiskLevel(raw_rs.strip().lower())
    except ValueError:
        return None
    return parsed


def _infer_run_dir(
    task: dict[str, Any], *, ledger: Any | None, run_dir: Path | None,
) -> Path | None:
    if run_dir is not None:
        return run_dir
    run_id = str(task.get("run_id") or "")
    if not run_id or run_id in (".", "..") or "/" in run_id or "\\" in run_id or "\x00" in run_id:
        return None
    db_path = getattr(ledger, "db_path", None) if ledger is not None else None
    if db_path is not None:
        candidate = Path(db_path).parent / "runs" / run_id
        if candidate.is_dir():
            return candidate
    return None


def _parse_lane_or_none(value: ProcessLane | str | None) -> ProcessLane | None:
    if value is None:
        return None
    if isinstance(value, ProcessLane):
        return value
    raw = str(value).strip().lower()
    if not raw:
        return None
    try:
        return ProcessLane(raw)
    except ValueError:
        return None


def compact_ratchet_events(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Project ledger ratchet rows into compact white-box dicts."""
    return [
        {
            "trigger_id": str(r.get("trigger_id") or ""),
            "old_risk": str(r.get("old_risk") or ""),
            "new_risk": str(r.get("new_risk") or ""),
            "evidence_ref": str(r.get("evidence_ref") or "")[:160],
            "detail": str(r.get("detail") or "")[:160],
        }
        for r in rows
    ]


def compute_task_risk_meta(
    task: dict[str, Any],
    *,
    ledger: Any | None = None,
    project_root: Path | None = None,
    contract: ProjectContract | None = None,
    min_lane: ProcessLane | str | None = None,
    run_dir: Path | None = None,
) -> dict[str, Any]:
    """Compute white-box lane & risk metadata for a ledger task row."""
    raw_brief = task.get("brief_json")
    brief: TaskBrief | None = None
    if isinstance(raw_brief, (str, bytes, bytearray)) and raw_brief:
        try:
            brief = TaskBrief.model_validate_json(raw_brief)
        except Exception:
            brief = None

    task_id = str(task.get("task_id") or "")
    eff_run_dir = _infer_run_dir(task, ledger=ledger, run_dir=run_dir)
    triage_snapshot = read_task_triage_snapshot(eff_run_dir, task_id)

    raw_events: list[dict[str, Any]] = []
    if ledger is not None and task_id and hasattr(ledger, "get_risk_ratchet"):
        try:
            raw_events = list(ledger.get_risk_ratchet(task_id))
        except Exception:
            raw_events = []
    elif task.get("result_json"):
        try:
            obs, _, _ = parse_current_result(task)
            if isinstance(obs, dict) and isinstance(obs.get("ratchet_events"), list):
                raw_events = [e for e in obs["ratchet_events"] if isinstance(e, dict)]
        except Exception:
            pass

    if brief is None:
        fallback_risk = (
            RiskLevel(str(triage_snapshot["risk_static"]).strip().lower())
            if triage_snapshot is not None
            else RiskLevel.MEDIUM
        )
        eff_str = fallback_risk.value
        if ledger is not None and task_id and hasattr(ledger, "get_effective_risk"):
            try:
                eff_str = str(ledger.get_effective_risk(task_id, default_risk=fallback_risk.value))
            except Exception:
                eff_str = fallback_risk.value
        snap_lane = (
            str(triage_snapshot.get("lane"))
            if triage_snapshot is not None and _parse_lane_or_none(triage_snapshot.get("lane")) is not None
            else ProcessLane.STANDARD.value
        )
        snap_fric = (
            list(triage_snapshot["friction_removed"])
            if triage_snapshot is not None and isinstance(triage_snapshot.get("friction_removed"), list)
            else []
        )
        return {
            "lane": snap_lane,
            "risk_static": fallback_risk.value,
            "risk_effective": eff_str,
            "ratchet_events": compact_ratchet_events(raw_events),
            "friction_removed": snap_fric,
        }

    eff_root = project_root if (project_root is not None and project_root.is_dir()) else None
    eff_contract = contract
    if eff_contract is None:
        if eff_root is not None:
            try:
                eff_contract = load_project_contract(eff_root)
            except Exception:
                eff_contract = ProjectContract()
        else:
            eff_contract = ProjectContract()

    if triage_snapshot is not None:
        risk_static = RiskLevel(str(triage_snapshot["risk_static"]).strip().lower())
    else:
        triage = triage_task_brief(brief, project_root=eff_root, contract=eff_contract)
        risk_static = triage.risk_static
    for ev in raw_events:
        trig = str(ev.get("trigger_id") or "")
        if trig.startswith(("S", "U")):
            try:
                ev_risk = RiskLevel(str(ev.get("new_risk") or "").strip().lower())
                if _RISK_RANK[ev_risk] > _RISK_RANK[risk_static]:
                    risk_static = ev_risk
            except ValueError:
                pass

    risk_effective = risk_static
    if ledger is not None and task_id and hasattr(ledger, "get_effective_risk"):
        try:
            eff_val = RiskLevel(
                str(ledger.get_effective_risk(task_id, default_risk=risk_static.value)).strip().lower()
            )
            if _RISK_RANK[eff_val] > _RISK_RANK[risk_effective]:
                risk_effective = eff_val
        except Exception:
            pass
    elif task.get("result_json"):
        try:
            obs, _, _ = parse_current_result(task)
            if isinstance(obs, dict) and obs.get("risk_effective"):
                eff_val = RiskLevel(str(obs["risk_effective"]).strip().lower())
                if _RISK_RANK[eff_val] > _RISK_RANK[risk_effective]:
                    risk_effective = eff_val
        except Exception:
            pass

    req_min_lane = _parse_lane_or_none(min_lane)
    snap_min_lane = _parse_lane_or_none(triage_snapshot.get("min_lane")) if triage_snapshot is not None else None
    if req_min_lane is not None and snap_min_lane is not None:
        eff_min_lane: ProcessLane | None = (
            req_min_lane if _LANE_RANK[req_min_lane] >= _LANE_RANK[snap_min_lane] else snap_min_lane
        )
    else:
        eff_min_lane = req_min_lane or snap_min_lane

    snap_lane_enum = _parse_lane_or_none(triage_snapshot.get("lane")) if triage_snapshot is not None else None
    if (
        triage_snapshot is not None
        and snap_lane_enum is not None
        and risk_effective == risk_static
        and (eff_min_lane is None or _LANE_RANK[snap_lane_enum] >= _LANE_RANK[eff_min_lane])
    ):
        snap_fric = (
            list(triage_snapshot["friction_removed"])
            if isinstance(triage_snapshot.get("friction_removed"), list)
            else []
        )
        return {
            "lane": snap_lane_enum.value,
            "risk_static": risk_static.value,
            "risk_effective": risk_effective.value,
            "ratchet_events": compact_ratchet_events(raw_events),
            "friction_removed": snap_fric,
        }

    if triage_snapshot is not None and isinstance(triage_snapshot.get("has_checks"), bool):
        has_checks = bool(triage_snapshot["has_checks"])
    else:
        has_checks = False
        try:
            merged, _ = merge_effective_checks(
                brief.acceptance_criteria,
                eff_contract,
                scope_paths=brief.write_scope,
                include_project_checks=(brief.access == AccessMode.WRITE),
            )
            has_checks = any((ac.check or "").strip() for ac in merged)
        except ValueError:
            has_checks = any((ac.check or "").strip() for ac in brief.acceptance_criteria) or bool(
                eff_contract.verification.frozen_checks
            )

    lane_plan = select_lane(
        risk_effective=risk_effective,
        brief=brief.model_copy(update={"risk": risk_effective}),
        has_checks=has_checks,
        min_lane=eff_min_lane,
    )
    return {
        "lane": lane_plan.lane.value,
        "risk_static": risk_static.value,
        "risk_effective": risk_effective.value,
        "ratchet_events": compact_ratchet_events(raw_events),
        "friction_removed": [f.model_dump(mode="json") for f in lane_plan.friction_removed],
    }


def build_run_task_risk_meta(
    tasks: list[dict[str, Any]],
    *,
    ledger: Any | None = None,
    project_root: Path | None = None,
    contract: ProjectContract | None = None,
    min_lane: ProcessLane | str | None = None,
    run_dir: Path | None = None,
) -> dict[str, dict[str, Any]]:
    """Build `{task_id: whitebox_meta}` for all tasks in a run."""
    eff_root = project_root if (project_root is not None and project_root.is_dir()) else None
    eff_contract = contract
    if eff_contract is None:
        if eff_root is not None:
            try:
                eff_contract = load_project_contract(eff_root)
            except Exception:
                eff_contract = ProjectContract()
        else:
            eff_contract = ProjectContract()
    return {
        str(t["task_id"]): compute_task_risk_meta(
            t,
            ledger=ledger,
            project_root=eff_root,
            contract=eff_contract,
            min_lane=min_lane,
            run_dir=run_dir,
        )
        for t in tasks
        if t.get("task_id")
    }


def _clean_cell(value: str, limit: int | None = 120) -> str:
    # Markdown TABLE cells only: a literal `|` would break column alignment, so replace it.
    # Collapse whitespace; `limit=None` keeps full text (MISSION.md is the unclipped source).
    text = " ".join(value.replace("|", "/").split())
    return text if limit is None else text[:limit]


def _clean_prose(value: str, limit: int | None = None) -> str:
    # Bullet-list/prose rendering: flatten ONLY line breaks (a literal `|`, internal spaces, and
    # double spaces are meaningful shell text and must survive verbatim into MISSION.md).
    text = re.sub(r"[\r\n]+", " ", value).strip()
    return text if limit is None else text[:limit]


def _format_ratchet_events(events: Any) -> str:
    if not isinstance(events, list) or not events:
        return "*(none)*"
    parts: list[str] = []
    for ev in events:
        if not isinstance(ev, dict):
            continue
        trig = _clean_cell(str(ev.get("trigger_id") or "?"), 32)
        old_r = _clean_cell(str(ev.get("old_risk") or ""), 16)
        new_r = _clean_cell(str(ev.get("new_risk") or ""), 16)
        detail = _clean_cell(str(ev.get("detail") or ""), 80)
        transition = f"{old_r}->{new_r}" if old_r or new_r else ""
        if detail and transition:
            parts.append(f"`{trig}` ({transition}: {detail})")
        elif transition:
            parts.append(f"`{trig}` ({transition})")
        elif detail:
            parts.append(f"`{trig}` ({detail})")
        else:
            parts.append(f"`{trig}`")
    return "; ".join(parts) if parts else "*(none)*"


def _format_friction_removed(items: Any) -> str:
    if not isinstance(items, list) or not items:
        return "*(none)*"
    parts: list[str] = []
    for item in items:
        if isinstance(item, dict):
            act = _clean_cell(str(item.get("activity") or ""), 64)
            sub = _clean_cell(str(item.get("subsumed_by") or ""), 64)
            if act and sub:
                parts.append(f"{act} (subsumed by {sub})")
            elif act:
                parts.append(act)
        elif isinstance(item, str) and item.strip():
            parts.append(_clean_cell(item, 80))
    return "; ".join(parts) if parts else "*(none)*"


def split_open_questions(raw: Any) -> tuple[list[str], list[str]]:
    """Split reported open questions into real questions and ``assumption:`` entries."""
    if raw is None:
        return [], []
    items: list[Any]
    if isinstance(raw, (list, tuple)):
        items = list(raw)
    else:
        items = [raw]
    questions: list[str] = []
    assumptions: list[str] = []
    for item in items:
        text = normalize_open_question(item)
        if not text:
            continue
        if _ASSUMPTION_RE.match(text):
            assumptions.append(text)
        else:
            questions.append(text)
    return questions, assumptions


_APPLIED_INTEGRATION_STATES: frozenset[str] = frozenset(
    {"applying", "applied", "rolling_back", "rolled_back"}
)
_REVIEW_EVIDENCE_STATES: frozenset[str] = frozenset(
    {"succeeded", "accepted", "findings_logged"}
)


def _task_is_writable_for_integration(task: Mapping[str, Any]) -> bool:
    access = str(task.get("access") or "").strip().lower()
    if access == "read_only":
        return False
    if access:
        return True
    brief_access = str(_load_task_json(task, "brief_json").get("access") or "").strip().lower()
    if brief_access:
        return brief_access != "read_only"
    return True


def _has_integration_context(run: Mapping[str, Any], tasks: Sequence[Mapping[str, Any]]) -> bool:
    """Return True when a run has performed or is performing integration work."""
    if str(run.get("integration_worktree") or "").strip():
        return True
    if str(run.get("integration_branch") or "").strip():
        return True
    verify_gen = run.get("integration_verify_gen")
    if isinstance(verify_gen, int) and not isinstance(verify_gen, bool) and verify_gen > 0:
        return True
    for task in tasks:
        if (
            isinstance(task, Mapping)
            and bool(task.get("integrated"))
            and _task_is_writable_for_integration(task)
        ):
            return True
    if str(run.get("applied_state") or "").strip().lower() in _APPLIED_INTEGRATION_STATES:
        return True
    return str(run.get("status") or "").strip().lower() == "applied"


def current_integration_verified(gate: Mapping[str, Any] | None) -> bool:
    """Whether the integration gate holds current verification proof for its state."""
    return (
        isinstance(gate, Mapping)
        and isinstance(gate.get("state_id"), str)
        and bool(gate["state_id"].strip())
        and gate.get("proof_ok") is True
        and gate.get("proof_passed") is True
        and gate.get("verification_deferred") is False
        and gate.get("active_failures") == []
    )


def _required_review_families(gate: Mapping[str, Any] | None) -> int | None:
    if not isinstance(gate, Mapping):
        return None
    value = gate.get("required_review_families")
    if value is None:
        return 1
    if isinstance(value, bool):
        return None
    try:
        count = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return max(1, count)


def _review_order_key(row: Mapping[str, Any]) -> tuple[str, int, str]:
    raw_attempt = row.get("attempt")
    if isinstance(raw_attempt, bool):
        attempt_num = 0
    else:
        try:
            attempt_num = int(raw_attempt or 0)
        except (TypeError, ValueError, OverflowError):
            attempt_num = 0
    return (str(row.get("created_at") or ""), attempt_num, str(row.get("task_id") or ""))


def _latest_reviews_by_family(
    gate: Mapping[str, Any] | None,
    tasks: Sequence[Mapping[str, Any]],
    *,
    strict_contract: bool = True,
) -> dict[str, dict[str, Any]]:
    """Return the latest valid independent integration review per reviewer family, fail closed."""
    return _latest_reviews_with_unions(gate, tasks, strict_contract=strict_contract)[0]


def _latest_reviews_with_unions(
    gate: Mapping[str, Any] | None,
    tasks: Sequence[Mapping[str, Any]],
    *,
    strict_contract: bool = True,
) -> tuple[dict[str, dict[str, Any]], dict[str, frozenset[str]]]:
    latest, unions, _ = _latest_reviews_with_meta(gate, tasks, strict_contract=strict_contract)
    return latest, unions


def _latest_reviews_with_meta(
    gate: Mapping[str, Any] | None,
    tasks: Sequence[Mapping[str, Any]],
    *,
    strict_contract: bool = False,
) -> tuple[dict[str, dict[str, Any]], dict[str, frozenset[str]], dict[str, dict[str, bool]]]:
    if not isinstance(gate, Mapping):
        return {}, {}, {}
    state_id = gate.get("state_id")
    if not isinstance(state_id, str) or not state_id.strip():
        return {}, {}, {}
    spec_digest = gate.get("spec_digest")
    if not isinstance(spec_digest, str) or not spec_digest.strip():
        return {}, {}, {}
    policy_digest = gate.get("review_policy_digest")
    contract_sha = gate.get("contract_sha256")
    if (
        not isinstance(policy_digest, str)
        or not isinstance(contract_sha, str)
        or not contract_sha.strip()
    ):
        return {}, {}, {}
    raw_authors = gate.get("author_families")
    if isinstance(raw_authors, (str, bytes, bytearray)) or not isinstance(raw_authors, Iterable):
        return {}, {}, {}
    author_families: set[str] = set()
    for author in raw_authors:
        if not isinstance(author, str):
            return {}, {}, {}
        author_families.add(author.strip().casefold())

    ordered = sorted(
        (task for task in tasks if isinstance(task, Mapping)),
        key=_review_order_key,
        reverse=True,
    )
    latest: dict[str, dict[str, Any]] = {}
    unions: dict[str, frozenset[str]] = {}
    seen_families: set[str] = set()
    meta: dict[str, dict[str, bool]] = {}
    for task in ordered:
        if str(task.get("state")) not in _REVIEW_EVIDENCE_STATES:
            continue
        if str(task.get("role")) != "verify_review" or not task.get("result_json"):
            continue
        raw_brief = task.get("brief_json")
        if strict_contract:
            if not isinstance(raw_brief, (str, bytes, bytearray)) or not raw_brief:
                continue
            try:
                brief_data = json.loads(raw_brief)
            except (TypeError, ValueError, RecursionError):
                continue
            if not isinstance(brief_data, dict):
                continue
            if brief_data.get("review_target") != "integration" or brief_data.get("review_paths"):
                continue
        elif raw_brief:
            if not isinstance(raw_brief, (str, bytes, bytearray)):
                continue
            try:
                brief_data = json.loads(raw_brief)
            except (TypeError, ValueError, RecursionError):
                continue
            if not isinstance(brief_data, dict) or brief_data.get("review_paths"):
                continue
        observed, _claimed, missing_attempt = parse_current_result(task)
        if not observed or (strict_contract and missing_attempt is True):
            continue
        if observed.get("review_target") != "integration":
            continue
        if observed.get("integration_state_id") != state_id:
            continue
        if observed.get("spec_digest") != spec_digest:
            continue
        if str(observed.get("review_policy_digest") or "") != policy_digest:
            continue
        obs_contract_sha = observed.get("contract_sha256")
        if strict_contract:
            if obs_contract_sha != contract_sha:
                continue
        else:
            obs_contract_str = str(obs_contract_sha or "")
            if obs_contract_str and obs_contract_str != contract_sha:
                continue
        task_fam = normalize_family(task.get("family"))
        extra = observed.get("author_families")
        valid_extra, _ = validate_reviewer_families(extra)
        raw_union = valid_extra | ({task_fam, normalize_family(observed.get("family"))} - {""})
        if raw_union & author_families or task_fam in seen_families:
            continue
        verdict = str(observed.get("review_verdict") or "").strip().casefold() or "unknown"
        if verdict == "pass" and raw_brief and has_delta_pack(brief_data.get("upstream_refs") or []):
            continue
        if raw_brief and str(brief_data.get("review_target") or "").startswith("competing_group:"):
            continue
        degraded = observed.get("review_independence") == "degraded"
        if strict_contract:
            if degraded:
                if task_fam:
                    seen_families.add(task_fam)
                continue
            union, reason = reviewer_family_union(
                task_family=task_fam, observed_family=observed.get("family"), reviewer_families=extra,
            )
            if reason or observed.get("review_independence", "independent") != "independent":
                continue
        else:
            # Keep malformed legacy rows visible so a newer veto cannot disappear.
            union = raw_union
        seen_families.add(task_fam)
        meta[task_fam] = {
            "degraded_clean_pass": verdict == "pass" and degraded and observed.get("review_coverage_ok") is not False,
        }
        coverage_ok = observed.get("review_coverage_ok") is True
        if raw_brief:
            # Older integration projections contain only the gate, without a run row.
            run_row = gate.get("run_row")
            if isinstance(run_row, Mapping):
                from oh_bros.quality.review_orchestrator import review_evidence_trusted

                try:
                    review_brief = TaskBrief.model_validate(brief_data)
                except ValueError:
                    pass
                else:
                    coverage_ok, _ = review_evidence_trusted(
                        brief=review_brief, task_row=task, observed=observed, run_row=run_row,
                    )
        unions[task_fam] = union
        latest[task_fam] = {
            "task_id": str(task.get("task_id") or ""),
            "verdict": verdict,
            "coverage_ok": coverage_ok,
            "passed": verdict == "pass" and coverage_ok,
        }
    return latest, unions, meta


def same_open_round(
    gate: Mapping[str, Any] | None, raw_rounds: Sequence[Sequence[Any]] | None
) -> bool:
    if not isinstance(gate, Mapping) or not raw_rounds:
        return False
    state_id = str(gate.get("state_id") or "").strip()
    if not state_id:
        return False
    try:
        rows = list(raw_rounds[-1])
    except (TypeError, IndexError):
        return False
    for row in rows:
        try:
            if (
                len(row) >= 4
                and isinstance(row[3], Mapping)
                and str(row[3].get("integration_state_id") or "").strip() == state_id
            ):
                return True
        except TypeError:
            continue
    return False


def _gate_review_lists_consistent(
    gate: Mapping[str, Any], latest: Mapping[str, Mapping[str, Any]],
    unions: Mapping[str, frozenset[str]] | None = None,
) -> bool:
    """Reject explicitly supplied but malformed, asymmetric, or mismatched gate review lists."""
    if "review_verdicts" not in gate and "delivered_review_families" not in gate:
        return "delivered_review_family_unions" not in gate
    raw_verdicts = gate.get("review_verdicts")
    raw_delivered = gate.get("delivered_review_families")
    if (
        isinstance(raw_verdicts, (str, bytes, bytearray))
        or not isinstance(raw_verdicts, Sequence)
        or isinstance(raw_delivered, (str, bytes, bytearray))
        or not isinstance(raw_delivered, Sequence)
    ):
        return False
    if len(raw_verdicts) != len(latest) or len(raw_delivered) != len(latest):
        return False
    if any(not isinstance(v, str) or v.strip().casefold() != "pass" for v in raw_verdicts):
        return False
    delivered: set[str] = set()
    for fam in raw_delivered:
        if not isinstance(fam, str):
            return False
        norm = fam.strip().casefold()
        if not norm or norm not in latest or norm in delivered:
            return False
        delivered.add(norm)
    if delivered != set(latest):
        return False
    if "delivered_review_family_unions" not in gate:
        return True
    explicit = validate_delivery_unions(raw_delivered, gate["delivered_review_family_unions"])
    return explicit is not None and (
        unions is None or all(unions.get(normalize_family(fam)) == explicit[i] for i, fam in enumerate(raw_delivered))
    )


def _compat_reviews_consistent(
    gate: Mapping[str, Any],
    tasks: Sequence[Mapping[str, Any]],
    latest: Mapping[str, Mapping[str, Any]],
    unions: Mapping[str, frozenset[str]],
) -> bool:
    if not _gate_review_lists_consistent(gate, latest, unions):
        return False
    compat_latest, _, compat_meta = _latest_reviews_with_meta(gate, tasks)
    return all(compat_latest.get(fam) == item and item["passed"] for fam, item in latest.items()) and all(
        compat_meta[fam]["degraded_clean_pass"] for fam in compat_latest.keys() - latest.keys()
    )


def _strict_independent_review_ok(
    gate: Mapping[str, Any] | None,
    tasks: Sequence[Mapping[str, Any]],
    *,
    raw_rounds: Sequence[Sequence[Any]] | None = None,
) -> bool:
    del raw_rounds
    if not isinstance(gate, Mapping):
        return False
    if gate.get("integration_verified") is not True:
        return False
    if not current_integration_verified(gate):
        return False
    if gate.get("review_ok") is not True or gate.get("review_pending") is not None:
        return False
    required = _required_review_families(gate)
    if required is None:
        return False
    latest, unions = _latest_reviews_with_unions(gate, tasks)
    return (
        max_disjoint_review_families(list(unions.values())) >= required
        and all(item["passed"] for item in latest.values())
        and _compat_reviews_consistent(gate, tasks, latest, unions)
    )


def _latest_round_passed(
    gate: Mapping[str, Any] | None,
    tasks: Sequence[Mapping[str, Any]],
    *,
    raw_rounds: Sequence[Sequence[Any]],
) -> bool:
    if not isinstance(gate, Mapping):
        return False
    return (
        gate.get("integration_verified") is True
        and current_integration_verified(gate)
        and same_open_round(gate, raw_rounds)
        and _strict_independent_review_ok(gate, tasks, raw_rounds=raw_rounds)
    )


def project_review_convergence(
    decision: Any,
    gate: Mapping[str, Any] | None,
    tasks: Sequence[Mapping[str, Any]],
    *,
    raw_rounds: Sequence[Sequence[Any]],
) -> dict[str, Any] | None:
    """Hide stale round-cap halts only when the current open round is fully verified."""
    if isinstance(decision, Mapping):
        data: Mapping[str, Any] = decision
    elif hasattr(decision, "model_dump"):
        dump = getattr(decision, "model_dump", None)
        if not callable(dump):
            return None
        try:
            dumped = dump()
        except (TypeError, ValueError):
            return None
        if not isinstance(dumped, Mapping):
            return None
        data = dumped
    else:
        return None
    if data.get("should_halt") is not True:
        return None
    trigger = data.get("trigger")
    round_count = data.get("round_count")
    round_limit = data.get("round_limit")
    raw_oscillating = data.get("oscillating_files")
    if raw_oscillating is None:
        oscillating_files: list[Any] = []
    elif isinstance(raw_oscillating, (list, tuple, set, frozenset)):
        oscillating_files = list(raw_oscillating)
    else:
        oscillating_files = [raw_oscillating]

    def halt_payload() -> dict[str, Any]:
        return {
            "should_halt": True,
            "trigger": trigger,
            "round_count": round_count,
            "round_limit": round_limit,
            "oscillating_files": list(oscillating_files),
        }

    if oscillating_files or trigger == "file_growth_oscillation":
        return halt_payload()
    if not (isinstance(trigger, str) and trigger.startswith("round_cap")):
        return halt_payload()
    if not (
        isinstance(gate, Mapping)
        and gate.get("integration_verified") is True
        and current_integration_verified(gate)
        and raw_rounds
    ):
        return halt_payload()
    if not same_open_round(gate, raw_rounds):
        return halt_payload()
    if _latest_round_passed(gate, tasks, raw_rounds=raw_rounds):
        return None
    required = _required_review_families(gate)
    latest, unions = _latest_reviews_with_unions(gate, tasks)
    if (
        required is not None
        and 0 < max_disjoint_review_families(list(unions.values())) < required
        and all(item["passed"] for item in latest.values())
        and _compat_reviews_consistent(gate, tasks, latest, unions)
    ):
        return None
    return halt_payload()


def _task_claimed(task: Mapping[str, Any]) -> dict[str, Any]:
    return parse_current_result(task)[1]


def _task_questions(task: Mapping[str, Any]) -> tuple[list[str], list[str]]:
    claimed = _task_claimed(task)
    raw = claimed.get("open_questions")
    if not isinstance(raw, list):
        alt = task.get("open_questions") if not task.get("result_json") else None
        raw = alt if isinstance(alt, list) else []
    return split_open_questions(raw)


def _task_state(task: Mapping[str, Any]) -> str:
    return str(task.get("state") or "").strip().lower()


def _claimed_status(task: Mapping[str, Any]) -> str:
    return str(_task_claimed(task).get("status") or "").strip().lower()


def _is_blocking_task_row(task: Mapping[str, Any]) -> bool:
    """A task blocks only while it is actively waiting for a decision.

    Active/resolved states (`prepared`, `queued`, `running`, `accepted`, `cancelled`) must never
    resurrect a stale ``claimed.needs_decision`` left in `result_json` after `oh_bros_decide`.
    """
    state = _task_state(task)
    return state == "needs_decision" or (
        state in _CLAIMED_BLOCKING_STATES and _claimed_status(task) == "needs_decision"
    )


_APPLY_RESOLVED_STATES: frozenset[str] = frozenset({"applied", "applying"})
_APPLY_STATUSES: frozenset[str] = frozenset({"applied", "cancelled"})
_MERGE_CONFLICT_RESOLVED_STATES: frozenset[str] = frozenset(
    {"prepared", "queued", "running", "cancelled", "superseded", "findings_logged"}
)


def _apply_confirmation_resolved(run: Mapping[str, Any]) -> bool:
    """True once the run is applied/applying (or already terminated)."""
    applied_state = str(run.get("applied_state") or "").strip().lower()
    return applied_state in _APPLY_RESOLVED_STATES or str(run.get("status") or "").strip().lower() in _APPLY_STATUSES


def _conflicting_task_ids(interrupt: Mapping[str, Any]) -> list[str] | None:
    """Conflicting task IDs (`task_id` + `conflicts` entries); `None` when malformed."""
    tid = str(interrupt.get("task_id") or "").strip()
    conflict_tids = [tid] if tid else []
    payload = interrupt.get("escalation_payload")
    if not isinstance(payload, Mapping) or "conflicts" not in payload:
        return conflict_tids
    raw_conflicts = payload.get("conflicts")
    if raw_conflicts is None:
        return conflict_tids
    if not isinstance(raw_conflicts, list):
        return None
    for entry in raw_conflicts:
        raw_ctid = entry.get("task_id") if isinstance(entry, Mapping) else entry
        ctid = raw_ctid.strip() if isinstance(raw_ctid, str) else ""
        if not ctid:
            return None
        if ctid not in conflict_tids:
            conflict_tids.append(ctid)
    return conflict_tids


def _merge_conflict_resolved(
    interrupt: Mapping[str, Any], tasks_by_id: Mapping[str, Mapping[str, Any]]
) -> bool:
    """Run-level merge conflict resolves once every conflicting task is active/resolved+integrated."""
    conflict_tids = _conflicting_task_ids(interrupt)
    if not conflict_tids:
        return False
    return all(
        (row := tasks_by_id.get(ctid)) is not None
        and (
            _task_state(row) in _MERGE_CONFLICT_RESOLVED_STATES
            or (_task_state(row) == "accepted" and bool(row.get("integrated")))
        )
        for ctid in conflict_tids
    )


def _collect_scope_values(raw: Any, out: list[str]) -> None:
    if isinstance(raw, str):
        # Flatten line breaks ONLY: internal, leading and trailing spaces are part of the real path.
        text = re.sub(r"[\r\n]+", " ", raw)
        if text.strip() and text not in out:
            out.append(text)
        return
    if isinstance(raw, Mapping):
        # Task/slice IDs are diagnostics, never file scope: never lift `task_id` into the scope.
        for key in ("path", "file", "target", "overlaps"):
            if key in raw:
                _collect_scope_values(raw[key], out)
        return
    if isinstance(raw, (set, frozenset)):
        sequence: list[Any] = sorted(raw, key=str)
    elif isinstance(raw, (list, tuple)):
        sequence = list(raw)
    else:
        return
    for item in sequence:
        _collect_scope_values(item, out)


def _compact_scope(values: list[str]) -> list[str]:
    """Deduplicate + flatten line breaks only: MISSION.md carries the full, unclipped scope."""
    compact: list[str] = []
    for value in values:
        text = re.sub(r"[\r\n]+", " ", str(value))
        if text.strip() and text not in compact:
            compact.append(text)
    return compact


def _load_task_json(task: Mapping[str, Any], key: str) -> dict[str, Any]:
    raw = task.get(key)
    if not isinstance(raw, (str, bytes, bytearray)) or not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError, RecursionError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _task_concrete_scope(task: Mapping[str, Any]) -> list[str]:
    """Concrete file paths/inspection targets declared by a task (never coarse review metadata)."""
    values: list[str] = []
    brief = _load_task_json(task, "brief_json")
    observed, _, _ = parse_current_result(task)
    # Concrete write/observed paths outrank coarse `review_target`: an integration reviewer that
    # reported `diff_files` must show those files, never the literal "integration" target.
    for key in ("write_scope", "files"):
        _collect_scope_values(brief.get(key), values)
    for key in ("write_scope", "files"):
        _collect_scope_values(task.get(key), values)
    if isinstance(observed, Mapping):
        for key in ("diff_files", "untracked_files"):
            _collect_scope_values(observed.get(key), values)
    if not values:
        # Reviewer-declared/observed concrete paths: `review_paths` outranks the coarse target.
        _collect_scope_values(brief.get("review_paths"), values)
        _collect_scope_values(task.get("review_paths"), values)
        if isinstance(observed, Mapping):
            for key in ("scope_violations", "reverted_violations"):
                _collect_scope_values(observed.get(key), values)
    return _compact_scope(values)


def _task_coarse_scope(task: Mapping[str, Any]) -> list[str]:
    """Coarse review metadata (`review_target`: "integration" / a task ID), the last resort."""
    values: list[str] = []
    _collect_scope_values(_load_task_json(task, "brief_json").get("review_target"), values)
    _collect_scope_values(task.get("review_target"), values)
    return _compact_scope(values)


def _task_scope(task: Mapping[str, Any]) -> list[str]:
    concrete = _task_concrete_scope(task)
    return concrete if concrete else _task_coarse_scope(task)


def _collect_conflict_scope(
    raw: Any,
    out: list[str],
    *,
    tasks_by_id: Mapping[str, Mapping[str, Any]] | None,
    task_ids_only: bool,
) -> None:
    """Resolve conflict entries: concrete paths win, conflicting task IDs expand to their scope.

    `merge_conflict` payloads carry conflicting TASK IDs (never file paths) in `conflicts`; a raw
    task ID must therefore never leak into the projected file scope, even when its row is absent.
    """
    if isinstance(raw, Mapping):
        for key in ("path", "file", "target", "overlaps", "files", "affected_files"):
            if key in raw:
                _collect_scope_values(raw[key], out)
        ctid = raw.get("task_id")
        if isinstance(ctid, str) and tasks_by_id is not None:
            conflicted = tasks_by_id.get(ctid.strip())
            if conflicted is not None:
                out.extend(_task_concrete_scope(conflicted))
        return
    if isinstance(raw, str):
        conflicted = tasks_by_id.get(raw.strip()) if tasks_by_id is not None else None
        if conflicted is not None:
            out.extend(_task_concrete_scope(conflicted))
        elif not task_ids_only:
            _collect_scope_values(raw, out)
        return
    if isinstance(raw, (set, frozenset)):
        sequence: list[Any] = sorted(raw, key=str)
    elif isinstance(raw, (list, tuple)):
        sequence = list(raw)
    else:
        _collect_scope_values(raw, out)
        return
    for item in sequence:
        _collect_conflict_scope(item, out, tasks_by_id=tasks_by_id, task_ids_only=task_ids_only)


def _interrupt_scope(
    interrupt: Mapping[str, Any],
    task: Mapping[str, Any] | None,
    *,
    tasks_by_id: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[str]:
    values: list[str] = []
    payload = interrupt.get("escalation_payload")
    task_ids_only = str(interrupt.get("reason") or "").strip().lower() == "merge_conflict"
    if isinstance(payload, Mapping):
        # Only explicit path-bearing keys are scope. Arbitrary list payloads (`violations`,
        # `trigger_ids`, `contract_paths`, task/slice IDs, ...) are diagnostics, never file scope.
        for key in _SCOPE_PAYLOAD_KEYS:
            if key not in payload:
                continue
            if key == "conflicts":
                _collect_conflict_scope(
                    payload[key], values, tasks_by_id=tasks_by_id, task_ids_only=task_ids_only
                )
            else:
                _collect_scope_values(payload[key], values)
    if task is not None:
        # Union interrupt paths with the task's CONCRETE scope first. Coarse `review_target`
        # ("integration" / a task ID) is only used when nothing concrete exists anywhere.
        values.extend(_task_concrete_scope(task))
    compact = _compact_scope(values)
    if not compact and task is not None:
        compact = _task_coarse_scope(task)
    return compact


def _decision_options(reason: str) -> list[dict[str, str]]:
    effects = _ONE_WAY_DOOR_OPTIONS.get(reason, _DEFAULT_DECISION_OPTIONS)
    return [{"action": action, "effect": effect} for action, effect in effects]


def _task_revision(task: Mapping[str, Any] | None) -> int:
    if task is None:
        return 0
    try:
        return int(task.get("revision") or 0)
    except (TypeError, ValueError):
        return 0


def build_human_decisions_projection(
    *,
    run: dict[str, Any],
    tasks: list[dict[str, Any]],
    runtime_checkpoint: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a deterministic, read-only view of human-blocking doors and worker assumptions.

    Only ``needs_decision`` states (and the persisted runtime interrupt) become blocking entries.
    ``assumption:`` questions are always segregated and never enter ``pending_human_decisions``.
    The ``run`` argument is accepted for a stable public signature; this projection performs no I/O.
    """
    task_rows = [task for task in tasks if isinstance(task, dict)]
    by_id: dict[str, dict[str, Any]] = {}
    for row in task_rows:
        tid = str(row.get("task_id") or "").strip()
        if tid and tid not in by_id:
            by_id[tid] = row

    pending: list[dict[str, Any]] = []
    assumptions: list[dict[str, Any]] = []
    non_blocking: list[dict[str, Any]] = []
    needs_decision_interrupt_tids: set[str] = set()

    # A checkpoint from a different run must be ignored entirely (never cross-project a door).
    # Validate BOTH the top-level and nested `state.run_id`: either may be present, and they must
    # both agree with the run (and each other) before any interrupt is trusted.
    expected_run_id = str(run.get("run_id") or "")
    if isinstance(runtime_checkpoint, dict):
        declared_run_ids: list[str] = []
        top_level_run_id = runtime_checkpoint.get("run_id")
        if top_level_run_id is not None and str(top_level_run_id).strip():
            declared_run_ids.append(str(top_level_run_id).strip())
        checkpoint_state = runtime_checkpoint.get("state")
        if isinstance(checkpoint_state, Mapping):
            nested_run_id = checkpoint_state.get("run_id")
            if nested_run_id is not None and str(nested_run_id).strip():
                declared_run_ids.append(str(nested_run_id).strip())
        mismatched = any(candidate != expected_run_id for candidate in declared_run_ids)
        if mismatched or len(set(declared_run_ids)) > 1:
            runtime_checkpoint = None

    raw_state = runtime_checkpoint.get("state") if isinstance(runtime_checkpoint, dict) else None
    if isinstance(raw_state, Mapping) and raw_state.get("status") == "interrupted_one_way_door":
        interrupt = raw_state.get("interrupt")
        if isinstance(interrupt, Mapping):
            reason = str(interrupt.get("reason") or "").strip()
            if reason:
                tid = str(interrupt.get("task_id") or "").strip()
                task_row = by_id.get(tid)
                task_state = _task_state(task_row) if task_row is not None else ""
                # Cancellation resolves the task's question, but the DAG remains halted.
                cancelled_failure = reason == "execution_failed" and task_state == "cancelled"
                # Dispatch run-level reasons FIRST: the generic task-state shortcut would hide an
                # apply door once the run was applied and a merge door on ONE resolved task.
                if reason == "apply_confirmation_required":
                    resolved = _apply_confirmation_resolved(run)
                elif reason == "merge_conflict":
                    resolved = _merge_conflict_resolved(interrupt, by_id)
                else:
                    # A task-level interrupt is stale once the task moved on to an active/resolved
                    # state (continue/reroute/accept/cancel already happened). A `needs_decision`
                    # interrupt is additionally resolved by a successful finish whose claim no longer
                    # asks for a decision; other reasons (`uncontracted_api_or_security`, ...) stay
                    # visible on `succeeded` until the operator explicitly resolves them.
                    resolved = bool(tid) and task_row is not None and not cancelled_failure and (
                        task_state in _RESOLVED_INTERRUPT_TASK_STATES
                        or (
                            reason == "needs_decision"
                            and task_state == "succeeded"
                            and _claimed_status(task_row) != "needs_decision"
                        )
                    )
                if not resolved:
                    entry: dict[str, Any] = {
                        "source": "runtime_interrupt",
                        "reason": reason,
                        "task_id": tid,
                        "detail": str(interrupt.get("detail") or ""),
                        "scope": _interrupt_scope(interrupt, task_row, tasks_by_id=by_id),
                        "options": [] if cancelled_failure else _decision_options(reason),
                        "revision": _task_revision(task_row),
                    }
                    if (
                        reason == "needs_decision"
                        and tid
                        and task_row is not None
                        and _is_blocking_task_row(task_row)
                    ):
                        # Dedup below drops the duplicate task entry: carry its questions here so
                        # the human still sees every non-assumption question before deciding.
                        needs_decision_interrupt_tids.add(tid)
                        merged_questions, _ = _task_questions(task_row)
                        if merged_questions:
                            entry["questions"] = merged_questions
                    pending.append(entry)

    seen_task_ids: set[str] = set()
    for row in task_rows:
        tid = str(row.get("task_id") or "").strip()
        if not tid or tid in seen_task_ids:
            continue
        seen_task_ids.add(tid)
        questions, task_assumptions = _task_questions(row)
        for text in task_assumptions:
            assumptions.append({"task_id": tid, "text": text})
        if _is_blocking_task_row(row):
            if tid in needs_decision_interrupt_tids:
                continue
            pending.append(
                {
                    "source": "task_needs_decision",
                    "reason": "needs_decision",
                    "task_id": tid,
                    "revision": _task_revision(row),
                    "scope": _task_scope(row),
                    "questions": questions,
                    "options": _decision_options("needs_decision"),
                }
            )
        else:
            for text in questions:
                non_blocking.append({"task_id": tid, "text": text})

    return {
        "pending_human_decisions": pending,
        "assumptions": assumptions,
        "non_blocking_questions": non_blocking,
    }


def _format_projection_scope(scope: Any) -> str:
    if not isinstance(scope, list) or not scope:
        return "*(unspecified)*"
    parts: list[str] = []
    for item in scope:
        # Preserve leading/trailing spaces: `"  notes.md"` and `"notes.md"` are distinct files.
        text = re.sub(r"[\r\n]+", " ", str(item))
        if text.strip():
            parts.append(render_inline_code(text) if "`" in text else f"`{text}`")
    return ", ".join(parts) if parts else "*(unspecified)*"


def _format_projection_options(options: Any) -> str:
    if not isinstance(options, list) or not options:
        return "*(none)*"
    parts: list[str] = []
    for option in options:
        if not isinstance(option, Mapping):
            continue
        action = _clean_prose(str(option.get("action") or "?"), 32)
        effect = _clean_prose(str(option.get("effect") or ""), 200)
        parts.append(f"`{action}` — {effect}" if effect else f"`{action}`")
    return "; ".join(parts) if parts else "*(none)*"


def _format_projection_task(question: Mapping[str, Any]) -> str:
    tid = _clean_prose(str(question.get("task_id") or ""), 80)
    block = render_literal_block(str(question.get("text") or ""), indent="  ")
    return f"- [{render_inline_code(tid)}]\n{block}"


def _preference_disabled_agents() -> list[str]:
    try:
        raw = load_yaml_file(resolve_paths().config_dir / "preferences.yaml").get("disabled_agents")
    except Exception:
        return []
    if not isinstance(raw, list):
        return []
    return [str(agent_id) for agent_id in raw]


def _format_breaker_alert(breaker: Mapping[str, Any]) -> str:
    rem = f" — Action: `{breaker['remediation']}`" if breaker.get("remediation") else ""
    return (
        f"- **`{breaker['key']}`**: `{breaker['state']}` (`{breaker.get('failure_kind')}`): "
        f"{breaker.get('reason')}{rem}"
    )


def render_session_relay_template(
    run_id: str, *, project_root: str, intent_revision: int = 0,
    command: str = "/bros-orchestrate", recovery_ref: str | None = None, active_native_tasks: int = 0,
) -> str:
    """Render a first message for a user-initiated conversation handoff."""
    def clean(value: str, field: str) -> str:
        if not isinstance(value, str):
            raise ValueError(f"{field} must be a string.")
        text = sanitize_inline_text(redact_sensitive_text(value.strip()))
        return "".join(char if char.isprintable() else " " for char in text).strip()

    run_id = clean(run_id, "run_id")
    project_root = clean(project_root, "project_root")
    if not run_id or not project_root:
        raise ValueError("run_id and project_root must be non-empty.")
    if not isinstance(command, str) or not command.strip().startswith("/bros-"):
        raise ValueError("command must start with /bros-.")
    command = clean(command, "command")
    if not command.startswith("/bros-") or any(char.isspace() for char in command):
        raise ValueError("command must be a single /bros-* command.")
    if type(intent_revision) is not int or intent_revision < 0:
        raise ValueError("intent_revision must be a non-negative integer.")
    if type(active_native_tasks) is not int or active_native_tasks < 0:
        raise ValueError("active_native_tasks must be a non-negative integer.")

    lines = []
    if active_native_tasks:
        lines.append(
            f"WARNING: {active_native_tasks} active native:* task(s) are still running. "
            "Wait for them to finish or cancel them before switching conversations."
        )
    lines.extend([
        command,
        f"run_id: {run_id}",
        f"project_root: {project_root}",
        f"intent_revision: v{intent_revision}",
    ])
    if recovery_ref is not None and (reference := clean(recovery_ref, "recovery_ref")):
        lines.append(f"recovery_ref: {reference}")
    quoted_run_id = run_id.replace("\\", "\\\\").replace("'", "\\'")
    lines.append(f"Call oh_bros_status(run_id='{quoted_run_id}', view='recovery') before resuming.")
    lines.append(
        "Check ownership in run_leases before dispatching concurrent writes. "
        "Ask the current owner to release the lease or explicitly take it over."
    )
    return "\n".join(lines)


def recovery_view_path(run_dir: Path) -> Path:
    return run_dir / "context" / "recovery.v1.md"


def _load_active_amendments(
    run_dir: Path | None, run: Mapping[str, Any], active_amendments: Sequence[Mapping[str, Any]] | None,
) -> list[dict[str, Any]]:
    if active_amendments is not None:
        return [dict(item) for item in active_amendments]
    if run_dir is None:
        return []
    revision = int(run.get("intent_revision") or 0)
    if revision <= 0:
        return []
    return resolve_active_intent_amendments(read_intent_log(run_dir, max_rev=revision))


def _recovery_preview(value: Any, limit: int = 100) -> str:
    if not isinstance(value, str):
        return ""
    if re.search(r"\b(lease_token|result_json|transcript|credentials|env)\b", value, re.I):
        return "[redacted]"
    return _clean_prose(redact_sensitive_text(value), limit)


def _amendment_lines(active: Sequence[Mapping[str, Any]]) -> list[str]:
    lines = ["## Active Intent Amendments"]
    for amendment in active:
        revision = amendment.get("rev")
        lines.append(
            f"- v{revision if type(revision) is int else '?'} "
            f"[{_recovery_preview(amendment.get('action'), 16)}/"
            f"{_recovery_preview(amendment.get('target') or 'run', 32)}]: "
            f"{_recovery_preview(amendment.get('text'), 200)}"
        )
    return lines


def render_recovery_view(
    run: Mapping[str, Any],
    tasks: Sequence[Mapping[str, Any]],
    *,
    runtime_checkpoint: Mapping[str, Any] | None = None,
    decisions: Mapping[str, Any] | None = None,
    max_chars: int = 4000,
    active_amendments: Sequence[Mapping[str, Any]] | None = None,
    spec_digest: str | None = None,
    run_dir: Path | None = None,
    host_state: HostStateSnapshot | None = None,
    host_state_error: str | None = None,
) -> str:
    """Render only recovery anchors, never serialize a task, report or checkpoint."""
    if decisions is None:
        decisions = build_human_decisions_projection(
            run=dict(run), tasks=[dict(task) for task in tasks],
            runtime_checkpoint=dict(runtime_checkpoint) if runtime_checkpoint else None,
        )

    preview = _recovery_preview
    run_id = str(run.get("run_id") or "")
    if host_state is None and host_state_error is None and run_dir is not None:
        host_state, host_state_error = inspect_host_state(run_dir)
        if host_state is not None and run_id and host_state.run_id != run_id:
            host_state, host_state_error = None, "host state run_id mismatch"
    objective = run.get("objective") or ""
    goal_hash = hashlib.sha256(objective.encode("utf-8", errors="replace")).hexdigest()[:16]
    if host_state is not None and len(objective) > 200 and objective in (host_state.direction, host_state.summary):
        objective = "See host_state.json"
    intent_rev = int(run.get("intent_revision") or 0)
    effective_hash = str(run.get("effective_objective_sha256") or "") or goal_hash
    active = _load_active_amendments(run_dir, run, active_amendments)
    counts = Counter(task.get("state") for task in tasks)
    lines = [
        f"# Recovery · run_id={preview(run.get('run_id'), 128) or '-'}",
        f"status={run.get('status')} applied_state={run.get('applied_state', 'unapplied')}",
        f"integration_branch={preview(run.get('integration_branch'))} base_commit={preview(run.get('base_commit'))}",
        f"goal_sha256={goal_hash}",
        f"intent_revision: v{intent_rev}",
        f"effective_objective_sha256: {preview(effective_hash, 16)}",
        *([f"spec_digest: {preview(spec_digest, 32)}"] if spec_digest else []),
        f"objective: {preview(objective, 600)}",
        "See MISSION.md and task evidence. Verify Ledger revision before deciding or applying.",
        "task_counts: " + " ".join(f"{state}={counts[state]}" for state in TaskState if counts[state]),
        *(_amendment_lines(active) if active else []),
    ]
    if host_state_error is not None:
        lines.extend(["## host_state", f"error: {preview(host_state_error, 200)}"])
    elif host_state is not None:
        anchor = format_host_state_anchor(host_state.model_copy(update={"skill": preview(host_state.skill)}))
        lines.extend(["## host_state", anchor])
    lines.append("## pending_human_decisions")
    for decision in decisions.get("pending_human_decisions", []):
        raw_rev = decision.get("revision", 0)
        rev = raw_rev if type(raw_rev) is int else 0
        lines.append(
            f"- {preview(decision.get('reason'))} task_id={preview(decision.get('task_id'), 64) or '-'} "
            f"revision={rev} {preview(decision.get('detail'))}".rstrip()
        )
    lines.append("## Active, blocked and failed tasks")
    for task in tasks:
        if task.get("state") in ("accepted", "findings_logged", "cancelled", "superseded"):
            continue
        lines.append(
            f"- {task.get('task_id')} state={task.get('state')} rev={_task_revision(task)} "
            f"att={task.get('attempt')} {preview(task.get('digest'))}".rstrip()
        )
    if counts["findings_logged"]:
        lines.extend(["## Closed read-only tasks", f"count={counts['findings_logged']}"])
        closed = (task for task in tasks if task.get("state") == "findings_logged")
        for task in sorted(closed, key=lambda t: t.get("updated_at") or "", reverse=True)[:6]:
            tid, attempt = task.get("task_id"), task.get("attempt")
            lines.append(
                f"- {tid} role={task.get('role')} att={attempt} ref={run_id}/tasks/{tid}/a{attempt}/report.md"
            )
    markdown = "\n".join(lines)
    if len(markdown) <= max_chars:
        return markdown
    marker = "\n...[truncated]"
    if max_chars <= len(marker):
        return marker[:max(0, max_chars)]
    return markdown[:max_chars - len(marker) + 1].rpartition("\n")[0] + marker


def write_recovery_view_file(
    run_dir: Path,
    *,
    run: Mapping[str, Any],
    tasks: Sequence[Mapping[str, Any]],
    runtime_checkpoint: dict[str, Any] | None = None,
    decisions: Mapping[str, Any] | None = None,
    active_amendments: Sequence[Mapping[str, Any]] | None = None,
    spec_digest: str | None = None,
    max_chars: int = 4000,
) -> Path | None:
    path = recovery_view_path(run_dir)
    components = (run_dir, path.parent, path)
    if any(_is_link(component) for component in components):
        return None
    path.parent.mkdir(parents=True, exist_ok=True)
    content = render_recovery_view(
        run, tasks, runtime_checkpoint=runtime_checkpoint, decisions=decisions,
        active_amendments=active_amendments, spec_digest=spec_digest, run_dir=run_dir, max_chars=max_chars,
    )
    if any(_is_link(component) for component in components):
        return None
    try:
        if path.is_file() and path.read_bytes() == content.encode("utf-8", errors="replace"):
            return path
    except OSError:
        pass
    return write_text_atomic(path, content)


def _evidence_index(
    run_id: str, tasks: list[dict[str, Any]], pending: list[dict[str, Any]],
    convergence: Mapping[str, Any] | None,
) -> list[str]:
    identities: list[tuple[str, Mapping[str, Any]]] = []
    rows: list[tuple[Any, ...]] = []
    by_id = {t["task_id"]: t for t in tasks}

    def add(kind: str, identity: dict[str, Any], status: Any, detail: Any, key: str = "-") -> None:
        identities.append((kind, {"run_id": run_id, **identity}))
        tid = identity.get("task_id") or "-"
        task = by_id.get(tid, {})
        rows.append((kind, tid, task.get("attempt", "-"), identity.get("revision", task.get("revision", "-")),
                     key, status, detail))

    for decision in pending:
        identity = {k: decision.get(k) for k in ("task_id", "revision", "reason")}
        identity["detail_sha256"] = canonical_sha256(decision.get("detail") or "")
        add("D", identity, "pending", decision.get("reason"))
    if convergence and convergence.get("should_halt"):
        identity = {k: convergence.get(k) for k in ("trigger", "round_count")}
        add("D", identity, "review_convergence", f"{identity['trigger']} (round {identity['round_count']})")

    for task in tasks:
        observed, claimed, _ = parse_current_result(task)
        tid = task["task_id"]
        base = {"task_id": tid, "attempt": task["attempt"]}
        artifacts = [observed.get(k) for k in ("report_artifact_ref", "diff_artifact_ref")]
        if any(artifacts):
            add("T", {**base, "evidence_kind": "report"}, task["state"], " / ".join(str(a) for a in artifacts if a))

        # Count only identical findings so unrelated insertions never renumber a finding key.
        occurrences: Counter[str] = Counter()
        findings = claimed.get("findings")
        for finding in findings if isinstance(findings, list) else []:
            if not isinstance(finding, dict):
                continue
            fields = {k: str(finding.get(k) or "").strip()
                      for k in ("severity", "kind", "location", "detail", "criterion_id")}
            fields["severity"] = fields["severity"].lower()
            fields["kind"] = fields["kind"].lower()
            fields["detail"] = " ".join(fields["detail"].split())
            digest = canonical_sha256(fields)
            index = occurrences[digest]
            occurrences[digest] += 1
            key = derive_finding_key(tid, finding, occurrence_index=index)
            add("F", {**base, **fields, "occurrence_index": index}, fields["severity"],
                f"{fields['location']} {fields['detail']}", key)
        checks = observed.get("checks")
        for check in checks if isinstance(checks, list) else []:
            if isinstance(check, dict):
                identity = {k: check.get(k) for k in ("id", "passed", "exit_code")}
                add("V", {**base, **identity}, "passed" if check.get("passed") is True else "failed",
                    f"{check.get('id')} (exit {check.get('exit_code')})")

    if not rows:
        lines = ["- *(none)*"]
    else:
        lines = ["| Ref | Kind | Task | Attempt | Rev | Finding Key | Status | Detail |", "| --- " * 8 + "|"]
        for ref, row in zip(assign_unique_refs(identities), rows):
            cells = [sanitize_inline_text(_clean_cell(str(value))) for value in row]
            lines.append(f"| {ref} | " + " | ".join(cells) + " |")
    if isinstance(convergence, Mapping):
        raw_oscillating = convergence.get("oscillating_files")
        if isinstance(raw_oscillating, (list, tuple, set, frozenset)):
            oscillating = [str(path) for path in raw_oscillating if str(path).strip()]
            if oscillating:
                rendered = ", ".join(
                    render_inline_code(sanitize_inline_text(_clean_prose(path)))
                    for path in oscillating
                )
                lines.append(f"- **Oscillating files**: {rendered}")
    return lines


def render_mission_markdown(
    *,
    run: dict[str, Any],
    tasks: list[dict[str, Any]],
    breakers: list[dict[str, Any]] | None = None,
    task_risk_meta: dict[str, dict[str, Any]] | None = None,
    runtime_checkpoint: dict[str, Any] | None = None,
    review_convergence: Mapping[str, Any] | None = None,
    disabled_agents: Iterable[str] | None = None,
    active_amendments: Sequence[Mapping[str, Any]] | None = None,
    integration_verified: bool | None = None,
    delivery_ready: bool | None = None,
) -> str:
    projection = build_human_decisions_projection(run=run, tasks=tasks, runtime_checkpoint=runtime_checkpoint)
    pending_decisions = projection["pending_human_decisions"]
    summary = summarize_run_state(
        run=run, tasks=tasks, pending_decisions=pending_decisions,
        review_convergence=review_convergence, runtime_checkpoint=runtime_checkpoint,
        integration_verified=integration_verified, delivery_ready=delivery_ready,
    )
    evidence = _evidence_index(run["run_id"], tasks, pending_decisions, review_convergence)
    view_id = compute_view_id({
        "run": {k: run.get(k) for k in ("run_id", "status", "applied_state", "integration_branch", "base_commit")},
        "tasks": [(t["task_id"], t["state"], t["attempt"], t.get("revision")) for t in tasks],
        "pending_decisions": pending_decisions,
        "review_convergence": {k: review_convergence.get(k) for k in (
            "should_halt", "trigger", "round_count", "round_limit", "oscillating_files"
        )} if review_convergence else None,
        "summary": summary, "evidence": evidence,
    })
    lines: list[str] = [
        f"# Oh-Bros Mission: `{run['run_id']}`",
        "",
        "## Overview / 概览", "",
        f"- 进度：{summary['progress']}",
        f"- 验证：{summary['verification']}",
        f"- 待决策：{summary['pending']}",
        f"- 交付：{summary['delivery']}",
        "",
        f"快照 `{view_id}` · 更新于 `{run.get('updated_at')}` · status / runner / report_submit 会覆盖 MISSION.md。",
        "", "---", "",
        f"- **Objective**: {sanitize_inline_text(redact_sensitive_text(str(run.get('objective') or '(unspecified)')))}",
        f"- **Project**: `{run.get('project_root')}`",
        f"- **Base Commit**: `{run.get('base_commit') or 'non-git'}`",
    ]
    if run.get("integration_branch"):
        lines.append(f"- **Integration Branch**: `{_clean_prose(str(run['integration_branch']))}`")
    lines.append(f"- **Status**: `{run.get('status')}` (Updated: `{run.get('updated_at')}`)")
    intent_rev = int(run.get("intent_revision") or 0)
    if intent_rev > 0 or active_amendments:
        lines.append(f"- **Intent Revision**: `v{intent_rev}`")
        if effective_hash := _recovery_preview(run.get("effective_objective_sha256"), 16):
            lines.append(f"- **effective_objective_sha256**: `{effective_hash}`")
        lines.extend(["", *_amendment_lines(active_amendments or ())])
    lines.extend(
        [
            "",
            "## 1. Tasks & Verification",
            "",
            "| Task | Role | Agent (Family) | State | Attempt | Digest |",
            "| :--- | :--- | :--- | :--- | :---: | :--- |",
        ]
    )

    changed_files: set[str] = set()
    risk_rows: list[tuple[str, dict[str, Any]]] = []

    for t in tasks:
        digest = (t.get("digest") or "").replace("\n", " ").replace("|", "/")[:120]
        lines.append(
            f"| `{t['task_id']}` | `{t['role']}` | `{t['agent_id']}` (`{t['family']}`) | `{t['state']}` | {t['attempt']} | {digest} |"
        )
        res_observed, _, _ = parse_current_result(t)
        for field in ("diff_files", "untracked_files"):
            files = res_observed.get(field)
            if isinstance(files, list):
                changed_files.update(f for f in files if isinstance(f, str))

        tid = str(t["task_id"])
        meta: dict[str, Any] = {}
        if task_risk_meta and tid in task_risk_meta:
            meta.update(task_risk_meta[tid])
        for key in _WHITEBOX_KEYS:
            if key in t and t[key] is not None:
                meta[key] = t[key]
        if res_observed:
            if "risk_effective" not in meta and res_observed.get("risk_effective"):
                meta["risk_effective"] = res_observed["risk_effective"]
            if (
                "ratchet_events" not in meta
                and isinstance(res_observed.get("ratchet_events"), list)
                and res_observed["ratchet_events"]
            ):
                meta["ratchet_events"] = res_observed["ratchet_events"]
        if meta:
            risk_rows.append((tid, meta))

    if risk_rows:
        lines.extend(
            [
                "",
                "### Risk & Lane Transparency",
                "",
                "| Task | `lane` | `risk_static` | `risk_effective` | `ratchet_events` | `friction_removed` |",
                "| :--- | :--- | :--- | :--- | :--- | :--- |",
            ]
        )
        for tid, meta in risk_rows:
            lane_s = _clean_cell(str(meta.get("lane") or "-"), 32)
            rs_s = _clean_cell(str(meta.get("risk_static") or "-"), 32)
            re_s = _clean_cell(str(meta.get("risk_effective") or "-"), 32)
            revs_s = _format_ratchet_events(meta.get("ratchet_events"))
            fric_s = _format_friction_removed(meta.get("friction_removed"))
            lines.append(
                f"| `{tid}` | `{lane_s}` | `{rs_s}` | `{re_s}` | {revs_s} | {fric_s} |"
            )

    lines.extend(["", "## 2. Changed Files (Observed)", ""])
    if changed_files:
        for f in sorted(changed_files):
            lines.append(f"- `{f}`")
    else:
        lines.append("- *(none yet)*")

    assumptions = projection["assumptions"]
    non_blocking_questions = projection["non_blocking_questions"]

    lines.extend(
        [
            "",
            "## 3. Open Questions / Decisions Needed",
            "",
            "### Pending Human Decisions (One-Way Doors)",
            "",
        ]
    )
    if not pending_decisions:
        lines.append("- *(none)*")
    else:
        for decision in pending_decisions:
            reason = _clean_prose(str(decision.get("reason") or "unknown"), 64)
            tid = str(decision.get("task_id") or "")
            revision = decision.get("revision")
            header = f"- **`{reason}`**"
            if tid:
                header += f" — task `{tid}` (revision {revision})"
            lines.append(header)
            detail = str(decision.get("detail") or "")
            if detail:
                # MISSION.md is the full-text source behind `mission_ref`: never clip the door.
                lines.extend(["  - Detail:", render_literal_block(detail, indent="    ")])
            if decision.get("scope"):
                lines.append(f"  - Scope: {_format_projection_scope(decision.get('scope'))}")
            questions = decision.get("questions")
            if isinstance(questions, list) and questions:
                lines.append("  - Questions:")
                for question in questions:
                    lines.append(render_literal_block(str(question), indent="    "))
            lines.append(f"  - Options: {_format_projection_options(decision.get('options'))}")

    lines.extend(["", "### Worker Assumptions (Reversible / Non-Blocking)", ""])
    if assumptions:
        for assumption in assumptions:
            # MISSION.md is the full-text source: never clip worker assumptions here.
            lines.append(_format_projection_task(assumption))
    else:
        lines.append("- *(none)*")

    if non_blocking_questions:
        lines.extend(["", "### Other Open Questions", ""])
        for question in non_blocking_questions:
            # Non-blocking questions are likewise preserved in full (status only previews them).
            lines.append(_format_projection_task(question))

    if breakers:
        active_b, disabled_b = project_breakers_for_display(
            breakers, disabled_agents=disabled_agents or (),
        )
        if active_b or disabled_b:
            lines.extend(["", "## 4. Active Agent Alerts / Circuit Breakers", ""])
            if active_b:
                for breaker in active_b:
                    lines.append(_format_breaker_alert(breaker))
            else:
                lines.append("- *(none)*")
            if disabled_b:
                lines.extend(["", "### Disabled Agents (Informational)", ""])
                for breaker in disabled_b:
                    lines.append(_format_breaker_alert(breaker))

    lines.extend(["", "## 5. Evidence Index / 证据索引", "", *evidence])
    return "\n".join(lines) + "\n"


_UNSET: Any = object()


def update_mission_file(
    run_dir: Path,
    *,
    run: dict[str, Any],
    tasks: list[dict[str, Any]],
    breakers: list[dict[str, Any]] | None = None,
    task_risk_meta: dict[str, dict[str, Any]] | None = None,
    runtime_checkpoint: Any = _UNSET,
    review_convergence: Mapping[str, Any] | None = None,
    disabled_agents: Iterable[str] | None = None,
    write_recovery: bool = False,
    decisions: Mapping[str, Any] | None = None,
    active_amendments: Sequence[Mapping[str, Any]] | None = None,
    spec_digest: str | None = None,
    recovery_max_chars: int = 4000,
    integration_verified: bool | None = None,
    delivery_ready: bool | None = None,
    written_sha256_out: list[str] | None = None,
) -> Path:
    """Write MISSION.md, reading `runtime_state.json` only when the caller did not supply it.

    Passing ``runtime_checkpoint=None`` means the caller already checked the disk and found no
    checkpoint, so this helper must not perform a second (racy) read.
    """
    checkpoint = (
        load_runtime_checkpoint_readonly(run_dir) if runtime_checkpoint is _UNSET else runtime_checkpoint
    )
    amendments = _load_active_amendments(run_dir, run, active_amendments)
    if integration_verified is None and _has_integration_context(run, tasks):
        integration_verified = False
        delivery_ready = False
    elif integration_verified is not None and delivery_ready is None:
        delivery_ready = False
    content = render_mission_markdown(
        run=run,
        tasks=tasks,
        breakers=breakers,
        task_risk_meta=task_risk_meta,
        runtime_checkpoint=checkpoint if isinstance(checkpoint, dict) else None,
        review_convergence=review_convergence,
        disabled_agents=disabled_agents,
        active_amendments=amendments,
        integration_verified=integration_verified,
        delivery_ready=delivery_ready,
    )
    mission_path = run_dir / "MISSION.md"
    content_bytes = content.encode("utf-8", errors="replace")
    needs_write = True
    try:
        if mission_path.is_file() and mission_path.read_bytes() == content_bytes:
            needs_write = False
    except OSError:
        pass
    if needs_write:
        mission_path = write_text_atomic(mission_path, content)
    if written_sha256_out is not None:
        written_sha256_out.clear()
        written_sha256_out.append(hashlib.sha256(content_bytes).hexdigest())
    if write_recovery:
        try:
            write_recovery_view_file(
                run_dir, run=run, tasks=tasks, runtime_checkpoint=checkpoint if isinstance(checkpoint, dict) else None,
                decisions=decisions, active_amendments=amendments, spec_digest=spec_digest, max_chars=recovery_max_chars,
            )
        except OSError:
            pass
    return mission_path

def _refresh_mission_view(
    run_dir: Path, *, run: dict[str, Any], tasks: list[dict[str, Any]],
    breakers: list[dict[str, Any]], ledger: Any, project_root: Path | None,
    contract: ProjectContract, min_lane: str | None,
) -> None:
    get_run = getattr(ledger, "get_run", None)
    fresh_run = get_run(run["run_id"]) if callable(get_run) else None
    if isinstance(fresh_run, dict):
        run = fresh_run
    meta = build_run_task_risk_meta(
        tasks, ledger=ledger, project_root=project_root, contract=contract,
        min_lane=min_lane, run_dir=run_dir,
    )
    update_mission_file(
        run_dir, run=run, tasks=tasks, breakers=breakers, task_risk_meta=meta,
        disabled_agents=_preference_disabled_agents(), write_recovery=True,
    )


ports.refresh_mission_view = _refresh_mission_view


if __name__ == "__main__":
    # A standalone runner has no composition root. Refresh its snapshot in a helper.
    import sys
    from oh_bros.storage.sqlite_ledger import Ledger

    snapshot = json.load(sys.stdin.buffer)
    _refresh_mission_view(
        Path(snapshot["run_dir"]), run=snapshot["run"], tasks=snapshot["tasks"],
        breakers=snapshot["breakers"], ledger=Ledger(Path(snapshot["db_path"])),
        project_root=Path(snapshot["project_root"]) if snapshot["project_root"] else None,
        contract=ProjectContract.model_validate(snapshot["contract"]), min_lane=snapshot["min_lane"],
    )
