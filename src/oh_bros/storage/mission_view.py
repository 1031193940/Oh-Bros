"""Render a compact, human-centric MISSION.md view for a workflow run."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from oh_bros.contracts import AccessMode, RiskLevel, TaskBrief
from oh_bros.quality.verifier import merge_effective_checks
from oh_bros.routing.lanes import ProcessLane, select_lane
from oh_bros.routing.triage import triage_task_brief
from oh_bros.storage.artifacts import write_text_atomic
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
            obs = json.loads(task["result_json"]).get("observed", {})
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
            obs = json.loads(task["result_json"]).get("observed", {})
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


def _clean_cell(value: str, limit: int = 120) -> str:
    return value.replace("\n", " ").replace("|", "/").strip()[:limit]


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


def render_mission_markdown(
    *,
    run: dict[str, Any],
    tasks: list[dict[str, Any]],
    breakers: list[dict[str, Any]] | None = None,
    task_risk_meta: dict[str, dict[str, Any]] | None = None,
) -> str:
    lines: list[str] = [
        f"# Oh-Bros Mission: `{run['run_id']}`",
        "",
        f"- **Objective**: {run.get('objective') or '(unspecified)'}",
        f"- **Project**: `{run.get('project_root')}`",
        f"- **Base Commit**: `{run.get('base_commit') or 'non-git'}`",
        f"- **Status**: `{run.get('status')}` (Updated: `{run.get('updated_at')}`)",
        "",
        "## 1. Tasks & Verification",
        "",
        "| Task | Role | Agent (Family) | State | Attempt | Digest |",
        "| :--- | :--- | :--- | :--- | :---: | :--- |",
    ]

    open_questions: list[str] = []
    changed_files: set[str] = set()
    risk_rows: list[tuple[str, dict[str, Any]]] = []

    for t in tasks:
        digest = (t.get("digest") or "").replace("\n", " ").replace("|", "/")[:120]
        lines.append(
            f"| `{t['task_id']}` | `{t['role']}` | `{t['agent_id']}` (`{t['family']}`) | `{t['state']}` | {t['attempt']} | {digest} |"
        )
        res_observed: dict[str, Any] | None = None
        if t.get("result_json"):
            try:
                res = json.loads(t["result_json"])
                for q in res.get("claimed", {}).get("open_questions", []):
                    open_questions.append(f"- [`{t['task_id']}`] {q}")
                obs = res.get("observed", {})
                if isinstance(obs, dict):
                    res_observed = obs
                    for f in obs.get("diff_files", []):
                        changed_files.add(f)
                    for f in obs.get("untracked_files", []):
                        changed_files.add(f)
            except Exception:
                pass

        tid = str(t["task_id"])
        meta: dict[str, Any] = {}
        if task_risk_meta and tid in task_risk_meta:
            meta.update(task_risk_meta[tid])
        for key in _WHITEBOX_KEYS:
            if key in t and t[key] is not None:
                meta[key] = t[key]
        if res_observed is not None:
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

    lines.extend(["", "## 3. Open Questions / Decisions Needed", ""])
    if open_questions:
        lines.extend(open_questions)
    else:
        lines.append("- *(none)*")

    if breakers:
        open_b = [b for b in breakers if b.get("state") != "closed"]
        if open_b:
            lines.extend(["", "## 4. Active Agent Alerts / Circuit Breakers", ""])
            for b in open_b:
                rem = f" — Action: `{b['remediation']}`" if b.get("remediation") else ""
                lines.append(
                    f"- **`{b['key']}`**: `{b['state']}` (`{b.get('failure_kind')}`): {b.get('reason')}{rem}"
                )

    return "\n".join(lines) + "\n"


def update_mission_file(
    run_dir: Path,
    *,
    run: dict[str, Any],
    tasks: list[dict[str, Any]],
    breakers: list[dict[str, Any]] | None = None,
    task_risk_meta: dict[str, dict[str, Any]] | None = None,
) -> Path:
    content = render_mission_markdown(
        run=run,
        tasks=tasks,
        breakers=breakers,
        task_risk_meta=task_risk_meta,
    )
    return write_text_atomic(run_dir / "MISSION.md", content)
