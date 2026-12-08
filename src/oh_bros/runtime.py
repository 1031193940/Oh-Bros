"""Autonomous, crash-recoverable DAG runtime with hard One-Way-Door boundaries.

`AutonomousDagRuntime` advances a validated `PartitionPlan` wave by wave, executing ready
tasks concurrently, accepting only clean reversible evidence, and merging with deferred
verification until the whole tree is verified exactly once. It never mutates the main
workspace: applying a completed run always requires an explicit operator action.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from time import perf_counter
from typing import Any, Literal

from pydantic import BaseModel, Field

from oh_bros.contracts import (
    DecisionKind,
    ObservedReport,
    RiskLevel,
    TaskBrief,
    TaskExecutionResult,
    TaskState,
)
from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.routing.triage import triage_task_brief
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.feature_partitioner import PartitionPlan
from oh_bros.workspace.integrator import IntegrationOutcome, integrate_accepted_tasks, integrate_batch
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
    dead_air_s: float = 0.0
    dead_air_ratio: float = 0.0
    applied_to_main: bool = False


def _normalize_rel(path: Any) -> str:
    text = str(path or "").replace("\\", "/").strip()
    while text.startswith("./"):
        text = text[2:]
    return text.strip("/")


def _path_is_contracted(rel_path: str, contract_paths: Sequence[str]) -> bool:
    if not rel_path:
        return True
    normalized = _normalize_rel(rel_path)
    return any(path_matches_pattern(normalized, pattern) for pattern in contract_paths)


def _observed_paths(observed: ObservedReport) -> list[str]:
    return [str(path) for path in observed.diff_files if str(path or "").strip()]


def detect_one_way_door(
    *,
    task_row: Mapping[str, Any],
    observed: ObservedReport | None,
    brief: TaskBrief,
    same_cause_halt: bool = False,
    contract_paths: Sequence[str] = (),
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
                    "tampered_files": list(observed.tampered_files),
                    "reparse_violations": list(observed.reparse_violations),
                    "revert_failures": list(observed.revert_failures),
                    "head_moved": observed.head_moved,
                },
            )

    if same_cause_halt:
        return OneWayDoorInterrupt(
            reason="same_cause_halt",
            task_id=task_id,
            detail="Same deterministic root cause repeated; automatic retries halted.",
        )

    if brief.risk == RiskLevel.LOW and not brief.allow_dependency_changes:
        triggered_events = [
            event
            for event in (observed.ratchet_events if observed is not None else [])
            if str(event.get("trigger_id") or "") in _CONTRACT_RATCHET_TRIGGERS
        ]
        triage = triage_task_brief(brief)
        if triggered_events or triage.requires_needs_decision:
            affected: list[str] = []
            for event in triggered_events:
                evidence = _normalize_rel(event.get("evidence_ref") or event.get("evidence") or "")
                if evidence:
                    affected.append(evidence)
            if observed is not None:
                affected.extend(_observed_paths(observed))
            affected.extend(_normalize_rel(path) for path in brief.write_scope)
            outside = [path for path in affected if path and not _path_is_contracted(path, contract_paths)]
            if not affected or outside:
                return OneWayDoorInterrupt(
                    reason="uncontracted_api_or_security",
                    task_id=task_id,
                    detail="Low-risk task moved an uncontracted API/schema/security boundary.",
                    escalation_payload={
                        "trigger_ids": [str(event.get("trigger_id")) for event in triggered_events],
                        "affected_paths": affected,
                        "uncontracted_paths": outside,
                        "contract_paths": list(contract_paths),
                        "requires_needs_decision": triage.requires_needs_decision,
                    },
                )
    return None


class _RuntimeClock:
    """Wall-clock and *active* time accounting (idle time is dead air)."""

    def __init__(self) -> None:
        self.started = perf_counter()
        self.active_s = 0.0

    def mark(self) -> float:
        return perf_counter()

    def add(self, mark: float) -> None:
        self.active_s += max(0.0, perf_counter() - mark)

    def stamp(self, state: DagRunState) -> None:
        wall = max(1e-6, perf_counter() - self.started)
        state.wall_clock_s = wall
        state.dead_air_s = max(0.0, wall - min(self.active_s, wall))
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
        clock = _RuntimeClock()
        setup = clock.mark()
        task_map = self._resolve_task_map(plan, ledger)
        state = DagRunState(run_id=plan.run_id, status="running")
        self._sync_completed(plan, task_map, state, ledger)
        self._stamp_and_save(state, plan, task_map, paths, clock)
        clock.add(setup)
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
        checkpoint = paths.runs_dir / run_id / _CHECKPOINT_NAME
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

        # A completed run is idempotently returned; an open One-Way-Door needs a human decision.
        if state.status in ("completed_ready_for_apply", "interrupted_one_way_door", "failed"):
            return state

        clock = _RuntimeClock()
        setup = clock.mark()
        task_map = self._resolve_task_map(plan, ledger)
        state.status = "running"
        state.interrupt = None
        self._sync_completed(plan, task_map, state, ledger)
        self._stamp_and_save(state, plan, task_map, paths, clock)
        clock.add(setup)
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

    def _resolve_task_map(self, plan: PartitionPlan, ledger: Ledger) -> dict[str, str]:
        rows = ledger.list_tasks(plan.run_id)
        by_request = {str(row.get("request_id") or ""): row for row in rows}
        by_goal: dict[str, list[str]] = {}
        for row in rows:
            try:
                goal = TaskBrief.model_validate_json(row["brief_json"]).goal
            except (KeyError, TypeError, ValueError):
                continue
            by_goal.setdefault(goal, []).append(str(row["task_id"]))

        mapping: dict[str, str] = {}
        missing: list[str] = []
        for slice_id, goal in self._ordered_slices(plan):
            existing = by_request.get(slice_id)
            if existing is not None:
                mapping[slice_id] = str(existing["task_id"])
                continue
            candidates = by_goal.get(goal, [])
            if len(candidates) == 1:
                mapping[slice_id] = candidates[0]
                continue
            missing.append(slice_id)

        if missing:
            prepared = self._prepare_plan(plan)
            slice_map = prepared.get("slice_task_map") or {}
            for slice_id, _ in self._ordered_slices(plan):
                if slice_id in mapping:
                    continue
                task_id = slice_map.get(slice_id)
                if not task_id:
                    raise RuntimeError(f"prepare_dag_failed: missing task for slice {slice_id!r}")
                mapping[slice_id] = str(task_id)
        for slice_id, _ in self._ordered_slices(plan):
            if slice_id not in mapping:
                raise RuntimeError(f"prepare_dag_failed: missing task for slice {slice_id!r}")
        return mapping

    @staticmethod
    def _sync_completed(
        plan: PartitionPlan, task_map: Mapping[str, str], state: DagRunState, ledger: Ledger
    ) -> None:
        for slice_id, _ in AutonomousDagRuntime._ordered_slices(plan):
            task_id = task_map.get(slice_id)
            if task_id is None:
                continue
            row = ledger.get_task(task_id)
            if row is not None and str(row["state"]) == TaskState.ACCEPTED.value and row["integrated"]:
                if task_id not in state.completed_tasks:
                    state.completed_tasks.append(task_id)
                if task_id not in state.merged_tasks:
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
    ) -> DagRunState:
        run_id = plan.run_id
        order = [slice_id for slice_id, _ in self._ordered_slices(plan)]
        dependencies = self._dependencies(plan)
        contract_paths = plan.stage0_contract.contract_paths if plan.stage0_contract is not None else ()
        executor = executor_fn or (lambda task_id: self._default_executor(task_id, paths))
        workers = max(1, int(max_workers))

        while True:
            phase = clock.mark()
            rows = {str(row["task_id"]): row for row in ledger.list_tasks(run_id)}
            unfinished = [sid for sid in order if not self._is_done(rows.get(task_map[sid]))]
            if not unfinished:
                clock.add(phase)
                break
            clock.add(phase)

            # A crash may leave accepted-but-not-integrated tasks: merge them before scheduling.
            pending_merge = [
                sid
                for sid in unfinished
                if self._is_accepted(rows.get(task_map[sid]))
                and not bool(rows[task_map[sid]]["integrated"])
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

            phase = clock.mark()
            try:
                results = self._run_wave(ready, task_map, executor, workers)
            except Exception as exc:  # executor failures become recoverable one-way-door state
                clock.add(phase)
                return self._interrupt(
                    state,
                    plan,
                    task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="execution_failed",
                        detail=f"Wave execution failed: {type(exc).__name__}: {exc}",
                        escalation_payload={"slices": ready},
                    ),
                )
            clock.add(phase)

            phase = clock.mark()
            for slice_id in ready:
                task_id = task_map[slice_id]
                result = results.get(task_id)
                row = ledger.get_task(task_id) or {}
                try:
                    brief = TaskBrief.model_validate_json(str(row.get("brief_json") or "{}"))
                except (TypeError, ValueError):
                    clock.add(phase)
                    return self._interrupt(
                        state,
                        plan,
                        task_map,
                        paths,
                        clock,
                        OneWayDoorInterrupt(
                            reason="execution_failed",
                            task_id=task_id,
                            detail="Ledger task has an unreadable brief.",
                        ),
                    )
                observed = result.observed if result is not None else None
                interrupt = detect_one_way_door(
                    task_row=row,
                    observed=observed,
                    brief=brief,
                    contract_paths=contract_paths,
                )
                if interrupt is not None:
                    if not interrupt.task_id:
                        interrupt.task_id = task_id
                    clock.add(phase)
                    return self._interrupt(state, plan, task_map, paths, clock, interrupt)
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
                            task_id=task_id,
                            detail=f"Task finished in state {getattr(result, 'state', 'unknown')!r}.",
                        ),
                    )
                if not self._is_accepted(row):
                    try:
                        ledger.record_decision(
                            run_id=run_id,
                            task_id=task_id,
                            expected_revision=int(row.get("revision") or 0),
                            decision=DecisionKind.ACCEPT,
                        )
                    except Exception as exc:
                        clock.add(phase)
                        return self._interrupt(
                            state,
                            plan,
                            task_map,
                            paths,
                            clock,
                            OneWayDoorInterrupt(
                                reason="execution_failed",
                                task_id=task_id,
                                detail=f"Accept failed: {type(exc).__name__}: {exc}",
                            ),
                        )
                if task_id not in state.completed_tasks:
                    state.completed_tasks.append(task_id)
            clock.add(phase)
            self._stamp_and_save(state, plan, task_map, paths, clock)

            rows = {str(row["task_id"]): row for row in ledger.list_tasks(run_id)}
            phase = clock.mark()
            remaining = [sid for sid in order if not self._is_done(rows.get(task_map[sid]))]
            clock.add(phase)
            if remaining:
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
                self._stamp_and_save(state, plan, task_map, paths, clock)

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
        state.batch_verified = True
        state.interrupt = None
        state.applied_to_main = False
        self._stamp_and_save(state, plan, task_map, paths, clock)
        return state

    @staticmethod
    def _default_executor(task_id: str, paths: OhBrosPaths) -> TaskExecutionResult:
        from oh_bros.runner import execute_task

        return execute_task(task_id, paths=paths)

    @staticmethod
    def _is_accepted(row: Mapping[str, Any] | None) -> bool:
        return row is not None and str(row.get("state") or "") == TaskState.ACCEPTED.value

    @classmethod
    def _is_done(cls, row: Mapping[str, Any] | None) -> bool:
        if not cls._is_accepted(row):
            return False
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
    def _run_wave(
        ready: Sequence[str],
        task_map: Mapping[str, str],
        executor: Callable[[str], TaskExecutionResult],
        max_workers: int,
    ) -> dict[str, TaskExecutionResult]:
        workers = max(1, min(max_workers, len(ready)))
        results: dict[str, TaskExecutionResult] = {}
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(executor, task_map[slice_id]): slice_id for slice_id in ready}
            for future in as_completed(futures):
                results[task_map[futures[future]]] = future.result()
        return results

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
    ) -> None:
        clock.stamp(state)
        payload = {
            "run_id": plan.run_id,
            "plan": plan.model_dump(mode="json"),
            "task_map": dict(task_map),
            "state": state.model_dump(mode="json"),
        }
        checkpoint = paths.runs_dir / plan.run_id / _CHECKPOINT_NAME
        phase = clock.mark()
        write_text_atomic(checkpoint, json.dumps(payload, ensure_ascii=False, indent=2))
        clock.add(phase)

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
