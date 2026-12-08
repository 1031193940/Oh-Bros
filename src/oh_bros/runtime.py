"""Autonomous, crash-recoverable DAG runtime with hard One-Way-Door boundaries.

`AutonomousDagRuntime` advances a validated `PartitionPlan` wave by wave, executing ready
tasks concurrently, accepting only clean reversible evidence, and merging with deferred
verification until the whole tree is verified exactly once. It never mutates the main
workspace: applying a completed run always requires an explicit operator action.
"""

from __future__ import annotations

import json
import posixpath
import re
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from pathlib import Path
from time import perf_counter
from typing import Any, Literal

from pydantic import BaseModel, Field

from oh_bros.contracts import (
    AccessMode,
    DecisionKind,
    ObservedReport,
    RiskLevel,
    TaskBrief,
    TaskExecutionResult,
    TaskState,
)
from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.quality.blind_review import compute_spec_digest
from oh_bros.routing.ratchet import evaluate_diff_ast_ratchet
from oh_bros.routing.triage import triage_task_brief
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.feature_partitioner import PartitionPlan
from oh_bros.workspace.integrator import (
    IntegrationOutcome,
    _git,
    _integrated_write_tasks,
    _integration_state_id,
    integrate_accepted_tasks,
    integrate_batch,
)
from oh_bros.workspace.scope_lock import path_matches_pattern

OneWayDoorReason = Literal[
    "needs_decision",
    "uncontracted_api_or_security",
    "merge_conflict",
    "scope_or_tampering_violation",
    "same_cause_halt",
    "apply_confirmation_required",
    "delivery_gate_unmet",
    "execution_failed",
]

ONE_WAY_DOOR_TRIGGERS: frozenset[str] = frozenset(
    {
        "needs_decision",
        "uncontracted_api_or_security",
        "merge_conflict",
        "scope_or_tampering_violation",
        "same_cause_halt",
        "apply_confirmation_required",
        "delivery_gate_unmet",
        "execution_failed",
    }
)

# Ratchet triggers that represent API/schema/security boundary movement.
_CONTRACT_RATCHET_TRIGGERS = frozenset({"S7", "A1", "A3"})
_CHECKPOINT_NAME = "runtime_state.json"
_SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_INTERRUPT_PRIORITY: dict[str, int] = {
    "needs_decision": 0,
    "scope_or_tampering_violation": 1,
    "same_cause_halt": 2,
    "uncontracted_api_or_security": 3,
    "merge_conflict": 4,
    "delivery_gate_unmet": 5,
    "apply_confirmation_required": 6,
    "execution_failed": 7,
}
_A3_FALLBACK_RE = re.compile(
    r"(\bsubprocess\b"
    r"|\bshell\s*=\s*True\b"
    r"|\beval\s*\("
    r"|\bexec\s*\("
    r"|\bos\.remove\b"
    r"|\bos\.unlink\b"
    r"|\bshutil\.rmtree\b"
    r"|\bgit\s+clean\b"
    r"|\bgit\s+reset\s+--hard\b"
    r"|\bchmod\b"
    r"|\bO_NOFOLLOW\b"
    r"|\bsandbox_mode\b"
    r"|\bevaluate_acp_permission\b"
    r"|\bdisable_shell_tools\b)"
)
_A3_KWARG_FALLBACK_RE = re.compile(
    r"(?<![A-Za-z0-9_.])(?:cwd|executable|shell|preexec_fn|creationflags|startupinfo)\s*=(?!=)"
)
_DIFF_GIT_PATH_RE = re.compile(r"^diff --git a/(?P<path>.+) b/(?P=path)$")


class OneWayDoorInterrupt(BaseModel):
    """A hard stop that requires an explicit human/orchestrator decision."""

    reason: OneWayDoorReason
    task_id: str = ""
    detail: str = ""
    escalation_payload: dict[str, Any] = Field(default_factory=dict)


class DagRunState(BaseModel):
    """Persisted runtime state for one DAG run (`runtime_state.json`)."""

    run_id: str
    status: Literal["running", "completed_ready_for_apply", "interrupted_one_way_door", "failed"]
    completed_tasks: list[str] = Field(default_factory=list)
    merged_tasks: list[str] = Field(default_factory=list)
    review_tasks: list[str] = Field(default_factory=list)
    interrupt: OneWayDoorInterrupt | None = None
    batch_verified: bool = False
    wall_clock_s: float = 0.0
    active_worker_s: float = 0.0
    dead_air_s: float = 0.0
    dead_air_ratio: float = 0.0
    applied_to_main: bool = False


def _validate_run_id(run_id: Any) -> str:
    """Validate `run_id` strictly before joining it into any filesystem path."""
    if (
        not isinstance(run_id, str)
        or not _SAFE_RUN_ID_RE.fullmatch(run_id)
        or ".." in run_id
        or "/" in run_id
        or "\\" in run_id
        or ":" in run_id
    ):
        raise ValueError(f"invalid_run_id: {run_id!r}")
    return run_id


def _checkpoint_path(paths: OhBrosPaths, run_id: str) -> Path:
    """Resolve and confine `<runs_dir>/<run_id>/runtime_state.json` inside `paths.runs_dir`."""
    safe_run_id = _validate_run_id(run_id)
    runs_root = paths.runs_dir.resolve()
    run_dir = (runs_root / safe_run_id).resolve()
    if not run_dir.is_relative_to(runs_root) or run_dir == runs_root:
        raise ValueError(f"invalid_run_id: run directory escapes runs_dir: {run_id!r}")
    checkpoint = (run_dir / _CHECKPOINT_NAME).resolve()
    if not checkpoint.is_relative_to(runs_root):
        raise ValueError(f"invalid_run_id: checkpoint escapes runs_dir: {run_id!r}")
    return checkpoint


def _normalize_rel(path: Any) -> str:
    text = str(path or "").replace("\\", "/").strip()
    if not text:
        return ""
    had_trailing_slash = text.endswith("/")
    while text.startswith("./"):
        text = text[2:]
    if not text:
        return ""
    if not text.startswith("/"):
        norm = posixpath.normpath(text)
        if norm == ".":
            return ""
        if had_trailing_slash and not norm.endswith("/") and norm != ".." and not norm.startswith("../"):
            return norm + "/"
        return norm
    return text.strip("/")


def _path_is_contracted(rel_path: str, contract_paths: Sequence[str]) -> bool:
    if not rel_path:
        return True
    normalized = _normalize_rel(rel_path)
    if not normalized:
        return True
    return any(
        path_matches_pattern(normalized, _normalize_rel(pattern) or str(pattern))
        for pattern in contract_paths
    )


def _observed_paths(observed: ObservedReport) -> list[str]:
    paths: list[str] = []
    for raw in (*observed.diff_files, *observed.untracked_files):
        norm = _normalize_rel(raw)
        if norm and norm not in paths:
            paths.append(norm)
    return paths


def _strip_inline_comment(line: str) -> str:
    quote: str | None = None
    escaped = False
    for index, char in enumerate(line):
        if quote is not None:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                quote = None
        elif char in ("'", '"'):
            quote = char
        elif char == "#":
            return line[:index]
    return line


def _diff_files_from_text(diff_text: str) -> list[str]:
    files: list[str] = []
    for raw in diff_text.splitlines():
        if raw.startswith("diff --git "):
            match = _DIFF_GIT_PATH_RE.match(raw)
            if match is not None:
                cand = _normalize_rel(match.group("path"))
            elif " b/" in raw:
                cand = _normalize_rel(raw.rsplit(" b/", 1)[1])
            else:
                cand = ""
            if cand and cand not in files:
                files.append(cand)
        elif raw.startswith("+++ "):
            cand = raw[4:].split("\t", 1)[0].strip()
            if cand.startswith("b/"):
                cand = cand[2:]
            if cand and cand != "/dev/null":
                norm = _normalize_rel(cand)
                if norm and norm not in files:
                    files.append(norm)
    return files


def _diff_has_unmasked_a3(diff_text: str) -> bool:
    for raw in diff_text.splitlines():
        if not raw or raw.startswith(("+++ ", "--- ", "diff --git ", "@@", "\\")):
            continue
        if raw[0] not in "+-":
            continue
        body = raw[1:]
        if _A3_FALLBACK_RE.search(body) or _A3_KWARG_FALLBACK_RE.search(_strip_inline_comment(body)):
            return True
    return False


def _extract_outcome_triggers(ast_outcome: Any) -> tuple[list[str], list[str]]:
    """Read triggers from BOTH `ast_outcome.events` and `ast_outcome.matched_triggers`."""
    trigger_ids: list[str] = []
    evidence_paths: list[str] = []
    for event in getattr(ast_outcome, "events", ()) or ():
        if isinstance(event, Mapping):
            tid = str(event.get("trigger_id") or "")
            ev_ref = event.get("evidence_ref") or event.get("evidence") or ""
        else:
            tid = str(getattr(event, "trigger_id", "") or "")
            ev_ref = getattr(event, "evidence_ref", "") or getattr(event, "evidence", "") or ""
        if tid and tid not in trigger_ids:
            trigger_ids.append(tid)
        norm_ev = _normalize_rel(ev_ref)
        if norm_ev and norm_ev not in evidence_paths:
            evidence_paths.append(norm_ev)
    for item in getattr(ast_outcome, "matched_triggers", ()) or ():
        if isinstance(item, str):
            tid = item
        elif isinstance(item, Mapping):
            tid = str(item.get("trigger_id") or "")
        else:
            tid = str(getattr(item, "trigger_id", "") or "")
        if tid and tid not in trigger_ids:
            trigger_ids.append(tid)
    return trigger_ids, evidence_paths


def _is_same_cause_halt(task_row: Mapping[str, Any], observed: ObservedReport | None) -> bool:
    """Detect whether a task hit the deterministic same-root-cause halt condition."""
    try:
        if int(task_row.get("failure_streak") or 0) >= 2:
            return True
    except (TypeError, ValueError):
        pass
    if str(task_row.get("halt") or "").strip().lower() == "same_cause":
        return True
    if observed is not None and bool(getattr(observed, "same_cause_triggered", False)):
        return True
    raw_res = task_row.get("result_json")
    if isinstance(raw_res, str) and raw_res.strip():
        try:
            parsed = json.loads(raw_res)
        except ValueError:
            parsed = None
        if isinstance(parsed, dict):
            if str(parsed.get("halt") or "").strip().lower() == "same_cause":
                return True
            obs_raw = parsed.get("observed")
            if isinstance(obs_raw, dict) and bool(obs_raw.get("same_cause_triggered")):
                return True
    return False


def _read_diff_artifact(observed: ObservedReport | None) -> str:
    if observed is None or not observed.diff_artifact_ref:
        return ""
    try:
        path = Path(observed.diff_artifact_ref)
        if path.is_file():
            return path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""
    return ""


def _parse_stored_result(
    row: Mapping[str, Any],
) -> tuple[TaskExecutionResult | None, ObservedReport | None]:
    raw = row.get("result_json")
    if not isinstance(raw, str) or not raw.strip():
        return None, None
    try:
        parsed_result = TaskExecutionResult.model_validate_json(raw)
        return parsed_result, parsed_result.observed
    except ValueError:
        pass
    try:
        data = json.loads(raw)
    except ValueError:
        return None, None
    if isinstance(data, dict) and isinstance(data.get("observed"), dict):
        obs_dict: dict[str, Any] = {
            "agent_id": str(row.get("agent_id") or "unknown"),
            "family": str(row.get("family") or "unknown"),
            "cwd": ".",
            "exit_code": 0,
            "duration_s": 0.0,
            **data["observed"],
        }
        try:
            return None, ObservedReport.model_validate(obs_dict)
        except ValueError:
            return None, None
    return None, None


def detect_one_way_door(
    *,
    task_row: Mapping[str, Any],
    observed: ObservedReport | None,
    brief: TaskBrief,
    same_cause_halt: bool = False,
    contract_paths: Sequence[str] = (),
    diff_text: str | None = None,
    ast_outcome: Any = None,
) -> OneWayDoorInterrupt | None:
    """Deterministically classify a hard interrupt from ledger truth.

    Priority order matches the contract: explicit `needs_decision`, then scope/tampering,
    then a repeated root cause, and finally uncontracted API/schema/security movement.
    """

    task_id = str(task_row.get("task_id") or "")
    state = str(task_row.get("state") or "")
    if state == TaskState.NEEDS_DECISION.value:
        return OneWayDoorInterrupt(
            reason="needs_decision",
            task_id=task_id,
            detail="Task reported needs_decision; explicit operator input is required.",
            escalation_payload={"state": state},
        )

    if observed is not None:
        violations: list[str] = []
        if observed.test_tampering_detected:
            violations.append("test_tampering_detected")
        if observed.scope_violations:
            violations.append("scope_violations")
        if observed.reverted_violations:
            violations.append("reverted_violations")
        if observed.reparse_violations:
            violations.append("reparse_violations")
        if observed.head_moved:
            violations.append("head_moved")
        if observed.revert_failures:
            violations.append("revert_failures")
        if violations:
            return OneWayDoorInterrupt(
                reason="scope_or_tampering_violation",
                task_id=task_id,
                detail="Observed scope/tampering violation: " + ", ".join(violations),
                escalation_payload={
                    "violations": violations,
                    "scope_violations": list(observed.scope_violations),
                    "reverted_violations": list(observed.reverted_violations),
                    "tampered_files": list(observed.tampered_files),
                    "reparse_violations": list(observed.reparse_violations),
                    "revert_failures": list(observed.revert_failures),
                    "head_moved": observed.head_moved,
                },
            )

    if same_cause_halt or _is_same_cause_halt(task_row, observed):
        return OneWayDoorInterrupt(
            reason="same_cause_halt",
            task_id=task_id,
            detail="Same deterministic root cause repeated; automatic retries halted.",
        )

    if brief.risk == RiskLevel.LOW and not brief.allow_dependency_changes:
        trigger_ids: list[str] = []
        evidence_paths: list[str] = []
        if observed is not None:
            for event in observed.ratchet_events:
                tid = str(event.get("trigger_id") or "")
                if tid in _CONTRACT_RATCHET_TRIGGERS:
                    if tid not in trigger_ids:
                        trigger_ids.append(tid)
                    ev_ref = _normalize_rel(event.get("evidence_ref") or event.get("evidence") or "")
                    if ev_ref and ev_ref not in evidence_paths:
                        evidence_paths.append(ev_ref)

        observed_files = _observed_paths(observed) if observed is not None else []
        effective_diff = diff_text if diff_text is not None else _read_diff_artifact(observed)
        resolved_ast = ast_outcome
        if resolved_ast is None and effective_diff:
            cwd_path: Path | None = None
            if observed is not None and observed.cwd:
                cand_cwd = Path(observed.cwd)
                if cand_cwd.is_dir():
                    cwd_path = cand_cwd
            resolved_ast = evaluate_diff_ast_ratchet(
                current_risk=RiskLevel.LOW,
                diff_text=effective_diff,
                project_root=cwd_path,
                changed_files=observed_files or None,
            )
        if resolved_ast is not None:
            outcome_triggers, outcome_evidence = _extract_outcome_triggers(resolved_ast)
            if (
                effective_diff
                and not hasattr(resolved_ast, "matched_triggers")
                and "A3" not in outcome_triggers
                and _diff_has_unmasked_a3(effective_diff)
            ):
                outcome_triggers.append("A3")
            for tid in outcome_triggers:
                if tid in _CONTRACT_RATCHET_TRIGGERS and tid not in trigger_ids:
                    trigger_ids.append(tid)
            for ev_ref in outcome_evidence:
                if ev_ref and ev_ref not in evidence_paths:
                    evidence_paths.append(ev_ref)

        triage = triage_task_brief(brief)
        if trigger_ids or triage.requires_needs_decision:
            affected: list[str] = []
            for path in (*evidence_paths, *observed_files):
                if path and path not in affected:
                    affected.append(path)
            if effective_diff:
                for path in _diff_files_from_text(effective_diff):
                    if path and path not in affected:
                        affected.append(path)
            # Fall back to declared write_scope ONLY when no actual changed/evidence files exist.
            if not affected:
                for raw_scope in brief.write_scope:
                    norm_scope = _normalize_rel(raw_scope)
                    if norm_scope and norm_scope not in affected:
                        affected.append(norm_scope)
            outside = [path for path in affected if path and not _path_is_contracted(path, contract_paths)]
            if not affected or outside:
                return OneWayDoorInterrupt(
                    reason="uncontracted_api_or_security",
                    task_id=task_id,
                    detail="Low-risk task moved an uncontracted API/schema/security boundary.",
                    escalation_payload={
                        "trigger_ids": trigger_ids,
                        "affected_paths": affected,
                        "uncontracted_paths": outside,
                        "contract_paths": list(contract_paths),
                        "requires_needs_decision": triage.requires_needs_decision,
                    },
                )
    return None


class _RuntimeClock:
    """Cumulative wall-clock and active-work accounting (checkpoint/orchestration overhead is dead air)."""

    def __init__(self, *, prior_wall_s: float = 0.0, prior_active_s: float = 0.0) -> None:
        self.prior_wall_s = max(0.0, float(prior_wall_s))
        self.prior_active_s = max(0.0, min(float(prior_active_s), self.prior_wall_s))
        self.started = perf_counter()
        self.active_s = self.prior_active_s

    def mark(self) -> float:
        return perf_counter()

    def add(self, mark: float) -> None:
        self.active_s += max(0.0, perf_counter() - mark)

    def stamp(self, state: DagRunState) -> None:
        wall = max(1e-6, self.prior_wall_s + max(0.0, perf_counter() - self.started))
        active = max(0.0, min(self.active_s, wall))
        state.wall_clock_s = wall
        state.active_worker_s = active
        state.dead_air_s = max(0.0, wall - active)
        state.dead_air_ratio = min(1.0, state.dead_air_s / wall)


class AutonomousDagRuntime:
    """Execute a validated partition plan without ever applying it to the main workspace."""

    def run_plan(
        self,
        plan: PartitionPlan,
        *,
        ledger: Ledger,
        paths: OhBrosPaths | None = None,
        executor_fn: Callable[[str], TaskExecutionResult] | None = None,
        max_workers: int = 4,
        auto_apply: bool = False,
        parallel_review_hook: Callable[[Path, str, str], Any] | None = None,
    ) -> DagRunState:
        if auto_apply:
            raise ValueError("one_way_door_forbidden: main apply requires explicit user confirmation")

        paths = paths or resolve_paths()
        # Validate run_id and checkpoint containment BEFORE touching ledger or filesystem.
        _checkpoint_path(paths, plan.run_id)

        clock = _RuntimeClock()
        initial_rows = ledger.list_tasks(plan.run_id)
        task_map = self._resolve_task_map(plan, ledger, prefetched_rows=initial_rows)
        state = DagRunState(run_id=plan.run_id, status="running")
        self._sync_completed(plan, task_map, state, ledger, prefetched_rows=initial_rows)
        self._stamp_and_save(state, plan, task_map, paths, clock)
        return self._advance(
            plan,
            task_map,
            state,
            ledger=ledger,
            paths=paths,
            executor_fn=executor_fn,
            max_workers=max_workers,
            parallel_review_hook=parallel_review_hook,
            clock=clock,
            initial_rows=initial_rows,
        )

    def resume_run(
        self,
        run_id: str,
        *,
        ledger: Ledger,
        paths: OhBrosPaths | None = None,
        executor_fn: Callable[[str], TaskExecutionResult] | None = None,
        max_workers: int = 4,
        parallel_review_hook: Callable[[Path, str, str], Any] | None = None,
    ) -> DagRunState:
        paths = paths or resolve_paths()
        checkpoint = _checkpoint_path(paths, run_id)
        try:
            payload = json.loads(checkpoint.read_text(encoding="utf-8"))
        except FileNotFoundError as exc:
            raise ValueError(f"runtime checkpoint not found: {checkpoint}") from exc
        except (OSError, ValueError) as exc:
            raise ValueError(f"runtime checkpoint is unreadable: {checkpoint}: {exc}") from exc
        if not isinstance(payload, dict):
            raise ValueError(f"runtime checkpoint is invalid: {checkpoint}")
        try:
            plan = PartitionPlan.model_validate(payload["plan"])
            state = DagRunState.model_validate(payload["state"])
        except (KeyError, ValueError) as exc:
            raise ValueError(f"runtime checkpoint is invalid: {checkpoint}: {exc}") from exc

        if payload.get("run_id") != run_id or plan.run_id != run_id or state.run_id != run_id:
            raise ValueError(
                f"runtime checkpoint run_id mismatch: expected {run_id!r}, "
                f"got payload={payload.get('run_id')!r}, plan={plan.run_id!r}, state={state.run_id!r}"
            )

        raw_task_map = payload.get("task_map")
        persisted_task_map: dict[str, str] = (
            {str(k): str(v) for k, v in raw_task_map.items()}
            if isinstance(raw_task_map, dict)
            else {}
        )
        prior_wall_s = max(0.0, float(state.wall_clock_s))
        raw_active = payload.get("active_worker_s")
        if isinstance(raw_active, (int, float)) and not isinstance(raw_active, bool):
            prior_active_s = max(0.0, float(raw_active))
        elif state.active_worker_s > 0.0:
            prior_active_s = max(0.0, float(state.active_worker_s))
        else:
            prior_active_s = max(0.0, prior_wall_s - max(0.0, float(state.dead_air_s)))

        if state.status == "completed_ready_for_apply":
            order = self._ordered_slices(plan)
            has_write_tasks = self._plan_has_write_tasks(plan)
            if not order:
                clock = _RuntimeClock(prior_wall_s=prior_wall_s, prior_active_s=prior_active_s)
                return self._interrupt(
                    state,
                    plan,
                    persisted_task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="delivery_gate_unmet",
                        detail="Completed checkpoint has no executable slices.",
                    ),
                )
            if state.batch_verified or has_write_tasks:
                expected_head = payload.get("integration_head")
                expected_state_id = payload.get("integration_state_id")
                expected_spec_digest = payload.get("spec_digest")
                proof_valid, _proof_meta, proof_reason = self._verify_integration_proof(
                    run_id,
                    ledger=ledger,
                    paths=paths,
                    expected_head=str(expected_head) if isinstance(expected_head, str) and expected_head else None,
                    expected_state_id=(
                        str(expected_state_id)
                        if isinstance(expected_state_id, str) and expected_state_id
                        else None
                    ),
                    expected_spec_digest=(
                        str(expected_spec_digest)
                        if isinstance(expected_spec_digest, str) and expected_spec_digest
                        else None
                    ),
                    require_writers=has_write_tasks,
                )
                if not state.batch_verified or not proof_valid:
                    clock = _RuntimeClock(prior_wall_s=prior_wall_s, prior_active_s=prior_active_s)
                    return self._interrupt(
                        state,
                        plan,
                        persisted_task_map,
                        paths,
                        clock,
                        OneWayDoorInterrupt(
                            reason="delivery_gate_unmet",
                            detail=f"Recorded integration proof is stale or invalid: {proof_reason or 'unverified'}",
                            escalation_payload={
                                "proof_valid": proof_valid,
                                "proof_reason": proof_reason,
                            },
                        ),
                    )
            return state

        # An open One-Way-Door or failure requires an explicit human decision.
        if state.status in ("interrupted_one_way_door", "failed"):
            return state

        clock = _RuntimeClock(prior_wall_s=prior_wall_s, prior_active_s=prior_active_s)
        initial_rows = ledger.list_tasks(plan.run_id)
        if any(str(row.get("state") or "") == TaskState.RUNNING.value for row in initial_rows):
            ledger.recover_zombie_tasks()
            initial_rows = ledger.list_tasks(plan.run_id)
        task_map = self._resolve_task_map(
            plan, ledger, persisted_task_map=persisted_task_map, prefetched_rows=initial_rows
        )
        state.status = "running"
        state.interrupt = None
        self._sync_completed(plan, task_map, state, ledger, prefetched_rows=initial_rows)
        return self._advance(
            plan,
            task_map,
            state,
            ledger=ledger,
            paths=paths,
            executor_fn=executor_fn,
            max_workers=max_workers,
            parallel_review_hook=parallel_review_hook,
            clock=clock,
            initial_rows=initial_rows,
        )

    # ── task preparation / mapping ──────────────────────────────────────────

    @staticmethod
    def _ordered_slices(plan: PartitionPlan) -> list[tuple[str, str]]:
        """Return `(slice_id, task_goal)` in deterministic execution order (stage 0 first)."""

        order: list[tuple[str, str]] = []
        if plan.stage0_contract is not None:
            order.append((plan.stage0_contract.slice_id.strip(), plan.stage0_contract.goal))
        by_id = {module.slice_id.strip(): module for module in plan.stage1_slices}
        visiting: set[str] = set()
        emitted: set[str] = set()

        def visit(slice_id: str) -> None:
            if slice_id in emitted or slice_id not in by_id:
                return
            if slice_id in visiting:
                raise ValueError(f"dag_cycle_detected: {slice_id}")
            visiting.add(slice_id)
            for dep in by_id[slice_id].depends_on:
                visit(str(dep).strip())
            visiting.discard(slice_id)
            emitted.add(slice_id)
            order.append((slice_id, by_id[slice_id].goal))

        for module in plan.stage1_slices:
            visit(module.slice_id.strip())
        return order

    @staticmethod
    def _dependencies(plan: PartitionPlan) -> dict[str, list[str]]:
        deps: dict[str, list[str]] = {}
        if plan.stage0_contract is not None:
            deps[plan.stage0_contract.slice_id.strip()] = []
        for module in plan.stage1_slices:
            deps[module.slice_id.strip()] = [str(dep).strip() for dep in module.depends_on]
        return deps

    @staticmethod
    def _plan_has_write_tasks(plan: PartitionPlan) -> bool:
        if plan.stage0_contract is not None:
            return True
        return any(module.access == AccessMode.WRITE for module in plan.stage1_slices)

    @staticmethod
    def _slice_expectations(plan: PartitionPlan) -> dict[str, tuple[AccessMode, list[str]]]:
        specs: dict[str, tuple[AccessMode, list[str]]] = {}
        if plan.stage0_contract is not None:
            specs[plan.stage0_contract.slice_id.strip()] = (
                AccessMode.WRITE,
                list(plan.stage0_contract.contract_paths),
            )
        for module in plan.stage1_slices:
            specs[module.slice_id.strip()] = (module.access, list(module.write_scope))
        return specs

    @staticmethod
    def _normalized_scope_signature(patterns: Sequence[str]) -> list[str]:
        normalized = {_normalize_rel(pat) for pat in patterns if _normalize_rel(pat)}
        return sorted(normalized)

    @classmethod
    def _task_matches_slice(
        cls,
        row: Mapping[str, Any],
        *,
        run_id: str,
        expected_access: AccessMode,
        expected_write_scope: Sequence[str],
    ) -> bool:
        if str(row.get("run_id") or "") != run_id:
            return False
        raw_brief = row.get("brief_json")
        if not isinstance(raw_brief, str) or not raw_brief.strip():
            return False
        try:
            brief = TaskBrief.model_validate_json(raw_brief)
        except ValueError:
            return False
        if brief.access != expected_access:
            return False
        expected_sig = cls._normalized_scope_signature(expected_write_scope)
        actual_sig = cls._normalized_scope_signature(brief.write_scope)
        if expected_access == AccessMode.WRITE or expected_sig:
            return actual_sig == expected_sig
        return True

    def _prepare_plan(self, plan: PartitionPlan) -> dict[str, Any]:
        # Imported lazily so `runtime` stays importable without the MCP server stack.
        from oh_bros.mcp_server import oh_bros_prepare_dag

        slices = [module.model_dump(mode="json") for module in plan.stage1_slices]
        contract_stage = (
            plan.stage0_contract.model_dump(mode="json") if plan.stage0_contract is not None else None
        )
        raw = oh_bros_prepare_dag(
            plan.run_id,
            plan.project_root,
            plan.objective,
            slices,
            contract_stage,
        )
        result = json.loads(raw)
        if not isinstance(result, dict) or not result.get("ok"):
            error = result.get("error") if isinstance(result, dict) else "prepare_dag_failed"
            raise RuntimeError(f"prepare_dag_failed: {error}")
        return result

    def _resolve_task_map(
        self,
        plan: PartitionPlan,
        ledger: Ledger,
        *,
        persisted_task_map: Mapping[str, str] | None = None,
        prefetched_rows: Sequence[Mapping[str, Any]] | None = None,
    ) -> dict[str, str]:
        rows = list(prefetched_rows) if prefetched_rows is not None else ledger.list_tasks(plan.run_id)
        by_task_id = {str(row["task_id"]): row for row in rows}
        by_request = {str(row.get("request_id") or ""): row for row in rows}
        expectations = self._slice_expectations(plan)

        mapping: dict[str, str] = {}
        used_task_ids: set[str] = set()
        missing: list[str] = []

        for slice_id, _goal in self._ordered_slices(plan):
            expected_access, expected_scope = expectations[slice_id]
            candidate: Mapping[str, Any] | None = None

            if persisted_task_map and slice_id in persisted_task_map:
                persisted_tid = str(persisted_task_map[slice_id])
                candidate = by_task_id.get(persisted_tid)
                if candidate is not None and not self._task_matches_slice(
                    candidate,
                    run_id=plan.run_id,
                    expected_access=expected_access,
                    expected_write_scope=expected_scope,
                ):
                    raise ValueError(
                        f"task_binding_mismatch: persisted task {persisted_tid!r} for slice {slice_id!r} "
                        "does not match access/write_scope"
                    )

            if candidate is None:
                for req_key in (f"dag:{plan.run_id}:{slice_id}", slice_id):
                    found = by_request.get(req_key)
                    if found is not None:
                        if not self._task_matches_slice(
                            found,
                            run_id=plan.run_id,
                            expected_access=expected_access,
                            expected_write_scope=expected_scope,
                        ):
                            raise ValueError(
                                f"task_binding_mismatch: request_id {req_key!r} task {found['task_id']!r} "
                                f"for slice {slice_id!r} does not match access/write_scope"
                            )
                        candidate = found
                        break

            if candidate is not None:
                task_id = str(candidate["task_id"])
                if task_id in used_task_ids:
                    raise ValueError(
                        f"task_binding_mismatch: duplicate binding of task {task_id!r} for slice {slice_id!r}"
                    )
                mapping[slice_id] = task_id
                used_task_ids.add(task_id)
                continue

            missing.append(slice_id)

        if missing:
            prepared = self._prepare_plan(plan)
            slice_map = prepared.get("slice_task_map") or {}
            refreshed = {str(row["task_id"]): row for row in ledger.list_tasks(plan.run_id)}
            for slice_id in missing:
                task_id_raw = slice_map.get(slice_id)
                if not task_id_raw:
                    raise RuntimeError(f"prepare_dag_failed: missing task for slice {slice_id!r}")
                task_id = str(task_id_raw)
                row = refreshed.get(task_id)
                expected_access, expected_scope = expectations[slice_id]
                if row is None or not self._task_matches_slice(
                    row,
                    run_id=plan.run_id,
                    expected_access=expected_access,
                    expected_write_scope=expected_scope,
                ):
                    raise ValueError(
                        f"task_binding_mismatch: prepared task {task_id!r} for slice {slice_id!r} "
                        "does not match access/write_scope"
                    )
                if task_id in used_task_ids:
                    raise ValueError(
                        f"task_binding_mismatch: duplicate binding of task {task_id!r} for slice {slice_id!r}"
                    )
                mapping[slice_id] = task_id
                used_task_ids.add(task_id)

        for slice_id, _ in self._ordered_slices(plan):
            if slice_id not in mapping:
                raise RuntimeError(f"prepare_dag_failed: missing task for slice {slice_id!r}")
        return mapping

    @classmethod
    def _sync_completed(
        cls,
        plan: PartitionPlan,
        task_map: Mapping[str, str],
        state: DagRunState,
        ledger: Ledger,
        *,
        prefetched_rows: Sequence[Mapping[str, Any]] | None = None,
    ) -> None:
        by_id = (
            {str(r["task_id"]): r for r in prefetched_rows}
            if prefetched_rows is not None
            else {str(r["task_id"]): r for r in ledger.list_tasks(plan.run_id)}
        )
        for slice_id, _ in cls._ordered_slices(plan):
            task_id = task_map.get(slice_id)
            if task_id is None:
                continue
            row = by_id.get(task_id) or ledger.get_task(task_id)
            if row is not None and cls._is_done(row):
                if task_id not in state.completed_tasks:
                    state.completed_tasks.append(task_id)
                if bool(row.get("integrated")) and task_id not in state.merged_tasks:
                    state.merged_tasks.append(task_id)

    # ── wave advancement ────────────────────────────────────────────────────

    def _advance(
        self,
        plan: PartitionPlan,
        task_map: dict[str, str],
        state: DagRunState,
        *,
        ledger: Ledger,
        paths: OhBrosPaths,
        executor_fn: Callable[[str], TaskExecutionResult] | None,
        max_workers: int,
        parallel_review_hook: Callable[[Path, str, str], Any] | None,
        clock: _RuntimeClock,
        initial_rows: Sequence[Mapping[str, Any]] | None = None,
    ) -> DagRunState:
        run_id = plan.run_id
        order = [slice_id for slice_id, _ in self._ordered_slices(plan)]
        dependencies = self._dependencies(plan)
        contract_paths = plan.stage0_contract.contract_paths if plan.stage0_contract is not None else ()
        executor = executor_fn or (lambda task_id: self._default_executor(task_id, paths))
        workers = max(1, int(max_workers))
        has_write_tasks = self._plan_has_write_tasks(plan)

        if not order:
            return self._interrupt(
                state,
                plan,
                task_map,
                paths,
                clock,
                OneWayDoorInterrupt(
                    reason="delivery_gate_unmet",
                    detail="Plan has no executable slices; refusing to claim verified batch.",
                    escalation_payload={"verification_runs_count": 0},
                ),
            )

        rows: dict[str, dict[str, Any]] = (
            {str(row["task_id"]): dict(row) for row in initial_rows}
            if initial_rows is not None and len(initial_rows) >= len(task_map)
            else {str(row["task_id"]): row for row in ledger.list_tasks(run_id)}
        )

        while True:
            unfinished = [sid for sid in order if not self._is_done(rows.get(task_map[sid]))]
            if not unfinished:
                break
            if all(self._is_accepted(rows.get(task_map[sid])) for sid in unfinished):
                break

            # A crash may leave accepted-but-not-integrated write tasks: merge them before scheduling.
            pending_merge = [
                sid
                for sid in unfinished
                if self._is_accepted(rows.get(task_map[sid]))
                and self._requires_integration(rows.get(task_map[sid]))
                and not bool(rows[task_map[sid]].get("integrated"))
            ]
            if pending_merge:
                phase = clock.mark()
                outcome = integrate_accepted_tasks(run_id, ledger=ledger, paths=paths, defer_verification=True)
                clock.add(phase)
                self._record_merged(state, outcome)
                if outcome.conflicts:
                    return self._interrupt(
                        state,
                        plan,
                        task_map,
                        paths,
                        clock,
                        OneWayDoorInterrupt(
                            reason="merge_conflict",
                            detail="Conflicts blocked automatic integration.",
                            escalation_payload={"conflicts": outcome.conflicts},
                        ),
                    )
                for tid in outcome.merged_tasks:
                    if tid in rows:
                        rows[tid] = {**rows[tid], "integrated": 1}
                self._stamp_and_save(state, plan, task_map, paths, clock)
                continue

            ready = [sid for sid in unfinished if self._is_ready(sid, dependencies, rows, task_map)]
            if not ready:
                blocked = [
                    sid for sid in unfinished if not self._is_done(rows.get(task_map[sid], {}))
                ]
                return self._interrupt(
                    state,
                    plan,
                    task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="execution_failed",
                        detail="DAG is blocked: no ready task can satisfy its dependencies.",
                        escalation_payload={"blocked_slices": blocked},
                    ),
                )

            # Inspect pre-existing ledger state before executing: never re-dispatch succeeded/needs_decision/terminal tasks.
            pre_interrupts: list[tuple[int, OneWayDoorInterrupt]] = []
            pre_terminal_failures: list[tuple[int, str, str]] = []
            pre_succeeded: list[str] = []
            to_execute: list[str] = []

            for idx, sid in enumerate(ready):
                tid = task_map[sid]
                row = rows.get(tid) or {}
                task_state = str(row.get("state") or "")
                stored_res, stored_obs = _parse_stored_result(row)
                if task_state == TaskState.NEEDS_DECISION.value:
                    owd = self._inspect_row_for_interrupt(
                        task_id=tid,
                        row=row,
                        observed=stored_obs,
                        contract_paths=contract_paths,
                    )
                    pre_interrupts.append(
                        (
                            idx,
                            owd
                            or OneWayDoorInterrupt(
                                reason="needs_decision",
                                task_id=tid,
                                detail="Task reported needs_decision; explicit operator input is required.",
                                escalation_payload={"state": task_state},
                            ),
                        )
                    )
                elif task_state == TaskState.SUCCEEDED.value:
                    owd = self._inspect_row_for_interrupt(
                        task_id=tid,
                        row=row,
                        observed=stored_obs,
                        contract_paths=contract_paths,
                    )
                    if owd is not None:
                        pre_interrupts.append((idx, owd))
                    else:
                        pre_succeeded.append(sid)
                elif task_state in (
                    TaskState.FAILED.value,
                    TaskState.CANCELLED.value,
                    TaskState.RUNNING.value,
                    "blocked",
                ):
                    owd = self._inspect_row_for_interrupt(
                        task_id=tid,
                        row=row,
                        observed=stored_obs,
                        contract_paths=contract_paths,
                    )
                    if owd is not None:
                        pre_interrupts.append((idx, owd))
                    else:
                        pre_terminal_failures.append(
                            (idx, tid, f"Task is already in state {task_state!r} and cannot be re-executed.")
                        )
                elif task_state == TaskState.INTERRUPTED.value and (
                    stored_res is not None or stored_obs is not None or _is_same_cause_halt(row, stored_obs)
                ):
                    owd = self._inspect_row_for_interrupt(
                        task_id=tid,
                        row=row,
                        observed=stored_obs,
                        contract_paths=contract_paths,
                    )
                    if owd is not None:
                        pre_interrupts.append((idx, owd))
                    else:
                        to_execute.append(sid)
                else:
                    to_execute.append(sid)

            if pre_interrupts:
                best = min(
                    pre_interrupts,
                    key=lambda item: (_INTERRUPT_PRIORITY.get(item[1].reason, 99), item[0]),
                )[1]
                return self._interrupt(state, plan, task_map, paths, clock, best)

            if pre_terminal_failures:
                _idx, bad_tid, bad_detail = pre_terminal_failures[0]
                return self._interrupt(
                    state,
                    plan,
                    task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="execution_failed",
                        task_id=bad_tid,
                        detail=bad_detail,
                    ),
                )

            if pre_succeeded:
                phase = clock.mark()
                for sid in pre_succeeded:
                    tid = task_map[sid]
                    updated_row, accept_err = self._accept_task(
                        run_id, tid, ledger, state, prefetched_row=rows.get(tid)
                    )
                    if accept_err is not None:
                        clock.add(phase)
                        return self._interrupt(state, plan, task_map, paths, clock, accept_err)
                    if updated_row is not None:
                        rows[tid] = updated_row
                clock.add(phase)

            if to_execute:
                phase = clock.mark()
                wave_results, wave_rows, wave_interrupt = self._run_wave_bounded(
                    to_execute,
                    task_map,
                    executor,
                    workers,
                    ledger=ledger,
                    contract_paths=contract_paths,
                )
                for tid, wrow in wave_rows.items():
                    if wrow:
                        rows[tid] = wrow
                if wave_interrupt is not None:
                    clock.add(phase)
                    return self._interrupt(state, plan, task_map, paths, clock, wave_interrupt)

                for sid in to_execute:
                    tid = task_map[sid]
                    result = wave_results.get(tid)
                    if result is None or result.state != TaskState.SUCCEEDED:
                        clock.add(phase)
                        return self._interrupt(
                            state,
                            plan,
                            task_map,
                            paths,
                            clock,
                            OneWayDoorInterrupt(
                                reason="execution_failed",
                                task_id=tid,
                                detail=f"Task finished in state {getattr(result, 'state', 'unknown')!r}.",
                            ),
                        )
                    updated_row, accept_err = self._accept_task(
                        run_id, tid, ledger, state, prefetched_row=wave_rows.get(tid)
                    )
                    if accept_err is not None:
                        clock.add(phase)
                        return self._interrupt(state, plan, task_map, paths, clock, accept_err)
                    if updated_row is not None:
                        rows[tid] = updated_row
                clock.add(phase)

            unaccepted_remaining = [sid for sid in order if not self._is_accepted(rows.get(task_map[sid]))]
            if not unaccepted_remaining:
                break
            has_unmerged_writes = any(
                self._is_accepted(rows.get(task_map[sid]))
                and self._requires_integration(rows.get(task_map[sid]))
                and not bool(rows[task_map[sid]].get("integrated"))
                for sid in order
            )
            if has_unmerged_writes:
                phase = clock.mark()
                outcome = integrate_accepted_tasks(run_id, ledger=ledger, paths=paths, defer_verification=True)
                clock.add(phase)
                self._record_merged(state, outcome)
                if outcome.conflicts:
                    return self._interrupt(
                        state,
                        plan,
                        task_map,
                        paths,
                        clock,
                        OneWayDoorInterrupt(
                            reason="merge_conflict",
                            detail="Conflicts blocked automatic integration.",
                            escalation_payload={"conflicts": outcome.conflicts},
                        ),
                    )
                for tid in outcome.merged_tasks:
                    if tid in rows:
                        rows[tid] = {**rows[tid], "integrated": 1}
            self._stamp_and_save(state, plan, task_map, paths, clock)

        if not has_write_tasks:
            outcome = IntegrationOutcome(verification_passed=True, verification_runs_count=0)
            if ledger.get_run(run_id) is not None:
                phase = clock.mark()
                outcome = integrate_batch(
                    run_id,
                    ledger=ledger,
                    paths=paths,
                    max_parallel_checks=workers,
                    parallel_hook=parallel_review_hook,
                )
                clock.add(phase)
                self._record_merged(state, outcome)
            if outcome.conflicts:
                return self._interrupt(
                    state,
                    plan,
                    task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="merge_conflict",
                        detail="Batch integration reported conflicts.",
                        escalation_payload={"conflicts": outcome.conflicts},
                    ),
                )
            if not outcome.verification_passed:
                return self._interrupt(
                    state,
                    plan,
                    task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="delivery_gate_unmet",
                        detail=str(outcome.verification_detail or "Batch verification did not pass."),
                        escalation_payload={
                            "verification_runs_count": outcome.verification_runs_count,
                            "verification_detail": outcome.verification_detail,
                        },
                    ),
                )
            state.status = "completed_ready_for_apply"
            state.batch_verified = bool(outcome.verification_passed and outcome.verification_runs_count >= 1)
            state.interrupt = None
            state.applied_to_main = False
            self._stamp_and_save(state, plan, task_map, paths, clock)
            return state

        phase = clock.mark()
        outcome = integrate_batch(
            run_id,
            ledger=ledger,
            paths=paths,
            max_parallel_checks=workers,
            parallel_hook=parallel_review_hook,
        )
        self._record_merged(state, outcome)
        if outcome.conflicts:
            clock.add(phase)
            return self._interrupt(
                state,
                plan,
                task_map,
                paths,
                clock,
                OneWayDoorInterrupt(
                    reason="merge_conflict",
                    detail="Batch integration reported conflicts.",
                    escalation_payload={"conflicts": outcome.conflicts},
                ),
            )
        proof_valid, proof_meta, proof_reason = self._verify_integration_proof(
            run_id,
            ledger=ledger,
            paths=paths,
            integration_worktree=outcome.integration_worktree,
            require_writers=True,
        )
        clock.add(phase)
        if not outcome.verification_passed or outcome.verification_runs_count < 1 or not proof_valid:
            detail = str(outcome.verification_detail or "")
            if outcome.verification_runs_count < 1:
                detail = detail or "Batch verification did not execute (verification_runs_count == 0)."
            elif not proof_valid:
                detail = detail or f"Integration verification proof is missing or invalid: {proof_reason}"
            else:
                detail = detail or "Batch verification did not pass."
            return self._interrupt(
                state,
                plan,
                task_map,
                paths,
                clock,
                OneWayDoorInterrupt(
                    reason="delivery_gate_unmet",
                    detail=detail,
                    escalation_payload={
                        "verification_runs_count": outcome.verification_runs_count,
                        "verification_detail": outcome.verification_detail,
                        "proof_valid": proof_valid,
                        "proof_reason": proof_reason,
                    },
                ),
            )
        state.status = "completed_ready_for_apply"
        state.batch_verified = True
        state.interrupt = None
        state.applied_to_main = False
        self._stamp_and_save(state, plan, task_map, paths, clock, proof_meta=proof_meta)
        return state

    @staticmethod
    def _default_executor(task_id: str, paths: OhBrosPaths) -> TaskExecutionResult:
        from oh_bros.runner import execute_task

        return execute_task(task_id, paths=paths)

    @staticmethod
    def _is_accepted(row: Mapping[str, Any] | None) -> bool:
        return row is not None and str(row.get("state") or "") == TaskState.ACCEPTED.value

    @staticmethod
    def _requires_integration(row: Mapping[str, Any] | None) -> bool:
        if row is None:
            return False
        raw_brief = row.get("brief_json")
        if isinstance(raw_brief, str) and raw_brief.strip():
            try:
                return TaskBrief.model_validate_json(raw_brief).access == AccessMode.WRITE
            except ValueError:
                pass
        raw_access = str(row.get("access") or "").strip().lower()
        return raw_access != AccessMode.READ_ONLY.value

    @classmethod
    def _is_done(cls, row: Mapping[str, Any] | None) -> bool:
        if not cls._is_accepted(row):
            return False
        if not cls._requires_integration(row):
            return True
        return bool(row.get("integrated")) if row is not None else False

    def _is_ready(
        self,
        slice_id: str,
        dependencies: Mapping[str, list[str]],
        rows: Mapping[str, Mapping[str, Any]],
        task_map: Mapping[str, str],
    ) -> bool:
        row = rows.get(task_map[slice_id])
        if self._is_accepted(row):
            return False
        for dependency in dependencies.get(slice_id, []):
            if dependency not in task_map:
                return False
            if not self._is_done(rows.get(task_map[dependency])):
                return False
        return True

    @staticmethod
    def _accept_task(
        run_id: str,
        task_id: str,
        ledger: Ledger,
        state: DagRunState,
        *,
        prefetched_row: Mapping[str, Any] | None = None,
    ) -> tuple[dict[str, Any] | None, OneWayDoorInterrupt | None]:
        row: dict[str, Any] = dict(prefetched_row) if prefetched_row is not None else (ledger.get_task(task_id) or {})
        if not AutonomousDagRuntime._is_accepted(row):
            try:
                row = ledger.record_decision(
                    run_id=run_id,
                    task_id=task_id,
                    expected_revision=int(row.get("revision") or 0),
                    decision=DecisionKind.ACCEPT,
                )
            except Exception as exc:
                return None, OneWayDoorInterrupt(
                    reason="execution_failed",
                    task_id=task_id,
                    detail=f"Accept failed: {type(exc).__name__}: {exc}",
                )
        if task_id not in state.completed_tasks:
            state.completed_tasks.append(task_id)
        return row, None

    @staticmethod
    def _inspect_row_for_interrupt(
        *,
        task_id: str,
        row: Mapping[str, Any],
        observed: ObservedReport | None,
        contract_paths: Sequence[str],
        result_state: TaskState | None = None,
    ) -> OneWayDoorInterrupt | None:
        try:
            brief = TaskBrief.model_validate_json(str(row.get("brief_json") or "{}"))
        except (TypeError, ValueError):
            return OneWayDoorInterrupt(
                reason="execution_failed",
                task_id=task_id,
                detail="Ledger task has an unreadable brief.",
            )
        effective_row = dict(row)
        if result_state == TaskState.NEEDS_DECISION:
            effective_row["state"] = TaskState.NEEDS_DECISION.value
        same_cause = _is_same_cause_halt(effective_row, observed)
        interrupt = detect_one_way_door(
            task_row=effective_row,
            observed=observed,
            brief=brief,
            same_cause_halt=same_cause,
            contract_paths=contract_paths,
        )
        if interrupt is not None and not interrupt.task_id:
            interrupt.task_id = task_id
        return interrupt

    @classmethod
    def _run_wave_bounded(
        cls,
        ready: Sequence[str],
        task_map: Mapping[str, str],
        executor: Callable[[str], TaskExecutionResult],
        max_workers: int,
        *,
        ledger: Ledger,
        contract_paths: Sequence[str],
    ) -> tuple[dict[str, TaskExecutionResult], dict[str, dict[str, Any]], OneWayDoorInterrupt | None]:
        """Dispatch at most `max_workers` tasks concurrently and halt submission on first interrupt."""
        workers = max(1, min(max_workers, len(ready)))
        pending = deque(ready)
        order_index = {sid: idx for idx, sid in enumerate(ready)}
        in_flight: dict[Future[TaskExecutionResult], str] = {}
        results: dict[str, TaskExecutionResult] = {}
        rows_by_tid: dict[str, dict[str, Any]] = {}
        interrupts: list[tuple[int, OneWayDoorInterrupt]] = []
        non_succeeded: list[tuple[int, str, str]] = []
        errors: list[tuple[int, str, Exception]] = []
        stop_dispatch = False

        pool = ThreadPoolExecutor(max_workers=workers)
        try:
            while in_flight or (pending and not stop_dispatch):
                while not stop_dispatch and pending and len(in_flight) < workers:
                    sid = pending.popleft()
                    in_flight[pool.submit(executor, task_map[sid])] = sid
                if not in_flight:
                    break
                done, _ = wait(in_flight, return_when=FIRST_COMPLETED)
                for future in done:
                    sid = in_flight.pop(future)
                    tid = task_map[sid]
                    idx = order_index[sid]
                    try:
                        res = future.result()
                    except Exception as exc:
                        errors.append((idx, tid, exc))
                        stop_dispatch = True
                        for pending_fut in list(in_flight):
                            if pending_fut.cancel():
                                in_flight.pop(pending_fut, None)
                        continue

                    results[tid] = res
                    row = ledger.get_task(tid) or {}
                    rows_by_tid[tid] = row
                    owd = cls._inspect_row_for_interrupt(
                        task_id=tid,
                        row=row,
                        observed=res.observed,
                        contract_paths=contract_paths,
                        result_state=res.state,
                    )
                    if owd is not None:
                        interrupts.append((idx, owd))
                        stop_dispatch = True
                        for pending_fut in list(in_flight):
                            if pending_fut.cancel():
                                in_flight.pop(pending_fut, None)
                    elif res.state != TaskState.SUCCEEDED:
                        non_succeeded.append((idx, tid, f"Task finished in state {res.state!r}."))
                        stop_dispatch = True
                        for pending_fut in list(in_flight):
                            if pending_fut.cancel():
                                in_flight.pop(pending_fut, None)
        finally:
            pool.shutdown(wait=True, cancel_futures=True)

        if interrupts:
            best_owd = min(
                interrupts,
                key=lambda item: (_INTERRUPT_PRIORITY.get(item[1].reason, 99), item[0]),
            )[1]
            return results, rows_by_tid, best_owd
        if non_succeeded:
            _idx, tid, detail = min(non_succeeded, key=lambda item: item[0])
            return results, rows_by_tid, OneWayDoorInterrupt(reason="execution_failed", task_id=tid, detail=detail)
        if errors:
            _idx, tid, err = min(errors, key=lambda item: item[0])
            return results, rows_by_tid, OneWayDoorInterrupt(
                reason="execution_failed",
                task_id=tid,
                detail=f"Wave execution failed: {type(err).__name__}: {err}",
                escalation_payload={"slices": list(ready)},
            )
        return results, rows_by_tid, None

    @staticmethod
    def _verify_integration_proof(
        run_id: str,
        *,
        ledger: Ledger,
        paths: OhBrosPaths,
        integration_worktree: str | None = None,
        expected_head: str | None = None,
        expected_state_id: str | None = None,
        expected_spec_digest: str | None = None,
        require_writers: bool = True,
    ) -> tuple[bool, dict[str, Any], str]:
        """Verify that the live integration tree matches a passing ledger proof (and checkpoint HEAD)."""
        run_row = ledger.get_run(run_id)
        if run_row is None:
            return False, {}, f"run {run_id!r} not found in ledger"
        int_wt_str = integration_worktree or run_row.get("integration_worktree")
        if not int_wt_str:
            return False, {}, "missing integration worktree"
        int_wt = Path(str(int_wt_str))
        if not int_wt.is_dir():
            return False, {}, f"integration worktree directory does not exist: {int_wt}"

        is_git = bool(run_row.get("base_commit"))
        run_dir = paths.runs_dir / run_id
        current_state_id = _integration_state_id(run_dir, int_wt, git=is_git)
        if current_state_id == "unknown" or current_state_id.endswith(":missing"):
            return False, {}, f"unreadable integration state: {current_state_id}"

        current_head: str | None = current_state_id.removeprefix("git:") if is_git else None
        if is_git:
            if expected_head is not None and current_head != expected_head:
                return (
                    False,
                    {},
                    f"integration_head changed: expected {expected_head}, got {current_head}",
                )
            try:
                dirty = _git(int_wt, "status", "--porcelain=v1", "--untracked-files=no")
            except (OSError, RuntimeError) as exc:
                return False, {}, f"unable to inspect integration worktree status: {exc}"
            if dirty:
                return False, {}, "integration worktree has uncommitted tracked modifications"

        if expected_state_id is not None and current_state_id != expected_state_id:
            return (
                False,
                {},
                f"integration_state_id changed: expected {expected_state_id}, got {current_state_id}",
            )

        integrated_writers = _integrated_write_tasks(ledger.list_tasks(run_id))
        if require_writers and not integrated_writers:
            return False, {}, "no integrated write tasks found"
        spec_digest = compute_spec_digest([brief for _, brief in integrated_writers])
        if expected_spec_digest is not None and spec_digest != expected_spec_digest:
            return (
                False,
                {},
                f"spec_digest changed: expected {expected_spec_digest}, got {spec_digest}",
            )

        proof_row = ledger.get_integration_verification(
            run_id,
            integration_state_id=current_state_id,
            spec_digest=spec_digest,
        )
        if proof_row is None:
            return False, {}, f"missing integration verification proof for {current_state_id}"
        if not bool(proof_row.get("passed")):
            return False, {}, "integration verification proof recorded failure"

        return (
            True,
            {
                "integration_head": current_head,
                "integration_state_id": current_state_id,
                "spec_digest": spec_digest,
            },
            "",
        )

    @staticmethod
    def _record_merged(state: DagRunState, outcome: IntegrationOutcome) -> None:
        for task_id in outcome.merged_tasks:
            if task_id not in state.merged_tasks:
                state.merged_tasks.append(task_id)

    def _stamp_and_save(
        self,
        state: DagRunState,
        plan: PartitionPlan,
        task_map: Mapping[str, str],
        paths: OhBrosPaths,
        clock: _RuntimeClock,
        *,
        proof_meta: Mapping[str, Any] | None = None,
    ) -> None:
        checkpoint = _checkpoint_path(paths, plan.run_id)
        clock.stamp(state)
        payload: dict[str, Any] = {
            "run_id": plan.run_id,
            "plan": plan.model_dump(mode="json"),
            "task_map": dict(task_map),
            "state": state.model_dump(mode="json"),
            "active_worker_s": state.active_worker_s,
        }
        if proof_meta:
            payload["integration_head"] = proof_meta.get("integration_head")
            payload["integration_state_id"] = proof_meta.get("integration_state_id")
            payload["spec_digest"] = proof_meta.get("spec_digest")
        write_text_atomic(checkpoint, json.dumps(payload, ensure_ascii=False, indent=2))

    def _interrupt(
        self,
        state: DagRunState,
        plan: PartitionPlan,
        task_map: Mapping[str, str],
        paths: OhBrosPaths,
        clock: _RuntimeClock,
        interrupt: OneWayDoorInterrupt,
    ) -> DagRunState:
        state.status = "interrupted_one_way_door"
        state.interrupt = interrupt
        state.batch_verified = False
        state.applied_to_main = False
        self._stamp_and_save(state, plan, task_map, paths, clock)
        return state


__all__ = [
    "AutonomousDagRuntime",
    "DagRunState",
    "ONE_WAY_DOOR_TRIGGERS",
    "OneWayDoorInterrupt",
    "detect_one_way_door",
]
