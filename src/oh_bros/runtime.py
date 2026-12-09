"""Autonomous, crash-recoverable DAG runtime with hard One-Way-Door boundaries.

`AutonomousDagRuntime` advances a validated `PartitionPlan` wave by wave, executing ready
tasks concurrently, accepting only clean reversible evidence, and merging with deferred
verification until the whole tree is verified exactly once. It never mutates the main
workspace: applying a completed run always requires an explicit operator action.
"""

from __future__ import annotations

import json
import os
import posixpath
import re
from collections import deque
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager
from pathlib import Path
from threading import RLock
from time import perf_counter
from typing import Any, Literal

from pydantic import BaseModel, Field

from oh_bros.contracts import (
    AcceptanceCriterion,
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
from oh_bros.workspace.feature_partitioner import PartitionPlan, validate_and_partition_feature
from oh_bros.workspace.integrator import (
    _DEFERRED_MARKER,
    IntegrationOutcome,
    _collect_integration_checks,
    _git,
    _integrated_changed_files,
    _integrated_write_tasks,
    _integration_state_id,
    _read_verification_failure_marker,
    _verification_deferred,
    integrate_accepted_tasks,
    integrate_batch,
)
from oh_bros.workspace.project_contract import load_project_contract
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
_HUNK_COUNT_RE = re.compile(
    r"^@@ -(?P<old_start>\d+)(?:,(?P<old_count>\d+))? "
    r"\+(?P<new_start>\d+)(?:,(?P<new_count>\d+))? @@"
)
_DOC_ONLY_SUFFIXES = frozenset({".md", ".markdown", ".rst", ".txt", ".adoc"})
_CODE_FILE_SUFFIXES = frozenset(
    {
        ".py",
        ".pyi",
        ".ts",
        ".tsx",
        ".js",
        ".jsx",
        ".mjs",
        ".cjs",
        ".go",
        ".rs",
        ".java",
        ".kt",
        ".c",
        ".cc",
        ".cpp",
        ".h",
        ".hpp",
        ".cs",
        ".rb",
        ".php",
        ".swift",
        ".scala",
        ".sh",
        ".bash",
        ".zsh",
        ".ps1",
        ".psm1",
        ".bat",
        ".cmd",
        ".sql",
    }
)
_PREPARE_ENV_LOCK = RLock()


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


def _assert_no_checkpoint_collision(
    paths: OhBrosPaths, run_id: str, checkpoint: Path | None = None
) -> Path:
    """Refuse to overwrite another run's checkpoint on case-insensitive FS or symlink aliases."""
    resolved_cp = checkpoint if checkpoint is not None else _checkpoint_path(paths, run_id)
    safe_run_id = _validate_run_id(run_id)
    run_dir = resolved_cp.parent
    if run_dir.exists() and run_dir.name != safe_run_id:
        raise ValueError(
            f"run_id_checkpoint_collision: directory {run_dir.name!r} collides with run_id {safe_run_id!r}"
        )
    if resolved_cp.is_file():
        try:
            existing = json.loads(resolved_cp.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            existing = None
        if isinstance(existing, dict):
            stored_candidates: list[Any] = [existing.get("run_id")]
            if isinstance(existing.get("plan"), dict):
                stored_candidates.append(existing["plan"].get("run_id"))
            if isinstance(existing.get("state"), dict):
                stored_candidates.append(existing["state"].get("run_id"))
            for stored_id in stored_candidates:
                if isinstance(stored_id, str) and stored_id.strip() and stored_id != safe_run_id:
                    raise ValueError(
                        f"run_id_checkpoint_collision: checkpoint {resolved_cp} belongs to "
                        f"run_id {stored_id!r}, refusing to overwrite for {safe_run_id!r}"
                    )
    return resolved_cp


@contextmanager
def _override_paths_env(paths: OhBrosPaths | None) -> Iterator[None]:
    """Temporarily point `OH_BROS_*` path env vars to `paths` while calling `oh_bros_prepare_dag`."""
    if paths is None:
        yield
        return
    overrides = {
        "OH_BROS_DATA_DIR": str(paths.data_dir),
        "OH_BROS_CONFIG_DIR": str(paths.config_dir),
        "OH_BROS_CACHE_DIR": str(paths.cache_dir),
        "OH_BROS_WORKTREE_ROOT": str(paths.default_worktree_root),
    }
    with _PREPARE_ENV_LOCK:
        saved = {key: os.environ.get(key) for key in overrides}
        try:
            for key, value in overrides.items():
                os.environ[key] = value
            yield
        finally:
            for key, old in saved.items():
                if old is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = old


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


def _is_doc_only_path(rel: str) -> bool:
    norm = _normalize_rel(rel).lower()
    if not norm:
        return False
    return Path(norm).suffix in _DOC_ONLY_SUFFIXES


def _is_code_path(rel: str) -> bool:
    norm = _normalize_rel(rel).lower()
    if not norm:
        return False
    return Path(norm).suffix in _CODE_FILE_SUFFIXES


def _split_diff_sections(diff_text: str) -> dict[str, str]:
    """Split a unified/git diff into per-file sections (hunk-length aware)."""
    if not diff_text:
        return {}
    lines = diff_text[:-1].split("\n") if diff_text.endswith("\n") else diff_text.split("\n")
    lines = [line[:-1] if line.endswith("\r") else line for line in lines]

    sections: dict[str, list[str]] = {}
    current = ""
    pending_header: list[str] = []
    pending_old = ""
    in_hunk = False
    old_rem = 0
    new_rem = 0

    for raw in lines:
        if in_hunk and (old_rem > 0 or new_rem > 0):
            if current:
                sections.setdefault(current, []).append(raw)
            if raw.startswith("\\"):
                continue
            prefix = raw[:1]
            if prefix == "+":
                new_rem -= 1
            elif prefix == "-":
                old_rem -= 1
            elif prefix in (" ", ""):
                old_rem -= 1
                new_rem -= 1
            else:
                in_hunk = False
                old_rem = new_rem = 0
            if prefix in ("+", "-", " ", ""):
                if old_rem <= 0 and new_rem <= 0:
                    in_hunk = False
                continue

        if raw.startswith("diff --git "):
            match = _DIFF_GIT_PATH_RE.match(raw)
            if match is not None:
                current = _normalize_rel(match.group("path"))
            elif " b/" in raw:
                current = _normalize_rel(raw.rsplit(" b/", 1)[1])
            else:
                current = ""
            pending_header = []
            pending_old = ""
            in_hunk = False
            old_rem = new_rem = 0
            if current:
                sections.setdefault(current, []).append(raw)
            continue

        if raw.startswith("--- "):
            cand = raw[4:].split("\t", 1)[0].strip()
            if cand.startswith("a/"):
                cand = cand[2:]
            pending_old = "" if cand in ("", "/dev/null") else _normalize_rel(cand)
            in_hunk = False
            old_rem = new_rem = 0
            if (
                current
                and current in sections
                and sections[current][-1].startswith(
                    (
                        "diff --git ",
                        "index ",
                        "new file ",
                        "deleted file ",
                        "old mode ",
                        "new mode ",
                        "similarity ",
                        "rename ",
                    )
                )
            ):
                sections[current].append(raw)
            else:
                current = ""
                pending_header = [raw]
            continue

        if raw.startswith("+++ "):
            cand = raw[4:].split("\t", 1)[0].strip()
            if cand.startswith("b/"):
                cand = cand[2:]
            resolved = pending_old if cand in ("", "/dev/null") else _normalize_rel(cand)
            if resolved:
                current = resolved
                bucket = sections.setdefault(current, [])
                if pending_header:
                    bucket.extend(pending_header)
                    pending_header = []
                bucket.append(raw)
            else:
                pending_header = []
            in_hunk = False
            old_rem = new_rem = 0
            continue

        hunk_m = _HUNK_COUNT_RE.match(raw)
        if hunk_m is not None:
            old_rem = int(hunk_m.group("old_count") or 1)
            new_rem = int(hunk_m.group("new_count") or 1)
            in_hunk = True
            if current:
                sections.setdefault(current, []).append(raw)
            continue

        if current:
            sections.setdefault(current, []).append(raw)

    return {path: "\n".join(buf) + "\n" for path, buf in sections.items() if buf}


def _diff_files_from_text(diff_text: str) -> list[str]:
    sections = _split_diff_sections(diff_text)
    if sections:
        return list(sections.keys())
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


def _read_diff_artifact_checked(observed: ObservedReport | None) -> tuple[str, bool]:
    """Read `observed.diff_artifact_ref`; return `(text, missing_or_unreadable)`."""
    if observed is None or not observed.diff_artifact_ref:
        return "", False
    try:
        path = Path(observed.diff_artifact_ref)
        if not path.is_file():
            return "", True
        return path.read_text(encoding="utf-8", errors="replace"), False
    except OSError:
        return "", True


def _read_diff_artifact(observed: ObservedReport | None) -> str:
    text, _unreadable = _read_diff_artifact_checked(observed)
    return text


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
        evidence_by_trigger: dict[str, list[str]] = {}
        all_observed_ratchet_ids: set[str] = set()
        if observed is not None:
            for event in observed.ratchet_events:
                tid = str(event.get("trigger_id") or "")
                if tid:
                    all_observed_ratchet_ids.add(tid)
                if tid in _CONTRACT_RATCHET_TRIGGERS:
                    if tid not in trigger_ids:
                        trigger_ids.append(tid)
                    ev_ref = _normalize_rel(event.get("evidence_ref") or event.get("evidence") or "")
                    if ev_ref:
                        if ev_ref not in evidence_paths:
                            evidence_paths.append(ev_ref)
                        bucket = evidence_by_trigger.setdefault(tid, [])
                        if ev_ref not in bucket:
                            bucket.append(ev_ref)

        observed_files = _observed_paths(observed) if observed is not None else []
        diff_artifact_unreadable = False
        if diff_text is not None:
            effective_diff = diff_text
        else:
            effective_diff, diff_artifact_unreadable = _read_diff_artifact_checked(observed)

        cwd_path: Path | None = None
        if observed is not None and observed.cwd:
            cand_cwd = Path(observed.cwd)
            if cand_cwd.is_dir():
                cwd_path = cand_cwd

        per_file_diffs = _split_diff_sections(effective_diff) if effective_diff else {}
        a1_diff_files: list[str] = []
        a3_diff_files: list[str] = []
        s7_diff_files: list[str] = []

        if per_file_diffs:
            for fpath, fsection in per_file_diffs.items():
                sec_outcome = evaluate_diff_ast_ratchet(
                    current_risk=RiskLevel.LOW,
                    diff_text=fsection,
                    project_root=cwd_path,
                    changed_files=[fpath],
                )
                sec_triggers, _sec_ev = _extract_outcome_triggers(sec_outcome)
                if "A3" not in sec_triggers and _diff_has_unmasked_a3(fsection):
                    sec_triggers.append("A3")
                if "A1" in sec_triggers and not _is_doc_only_path(fpath):
                    if fpath not in a1_diff_files:
                        a1_diff_files.append(fpath)
                if "A3" in sec_triggers:
                    if fpath not in a3_diff_files:
                        a3_diff_files.append(fpath)
                if "S7" in sec_triggers:
                    if fpath not in s7_diff_files:
                        s7_diff_files.append(fpath)

        resolved_ast = ast_outcome
        if resolved_ast is None and effective_diff:
            if per_file_diffs:
                if a1_diff_files and "A1" not in trigger_ids:
                    trigger_ids.append("A1")
                if a3_diff_files and "A3" not in trigger_ids:
                    trigger_ids.append("A3")
                if s7_diff_files and "S7" not in trigger_ids:
                    trigger_ids.append("S7")
            else:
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

        # Fail closed when diff evidence is missing/unreadable for a write task reporting changed files
        # so an uninspected A1/A3 edit can never silently slip past the One-Way-Door gate.
        uncontracted_observed = [p for p in observed_files if not _path_is_contracted(p, contract_paths)]
        uncontracted_code_observed = [p for p in uncontracted_observed if _is_code_path(p)]
        has_unverified_ast_event = any(
            tid.startswith("A") and tid not in _CONTRACT_RATCHET_TRIGGERS
            for tid in all_observed_ratchet_ids
        )
        missing_diff_evidence = (
            brief.access == AccessMode.WRITE
            and bool(observed_files)
            and resolved_ast is None
            and not effective_diff.strip()
            and (
                diff_artifact_unreadable
                or (observed is not None and bool(observed.diff_artifact_ref))
                or (has_unverified_ast_event and bool(uncontracted_observed))
                or (bool(uncontracted_code_observed) and not trigger_ids)
            )
        )
        if missing_diff_evidence:
            return OneWayDoorInterrupt(
                reason="uncontracted_api_or_security",
                task_id=task_id,
                detail="Missing or unreadable diff evidence for write task; cannot verify A1/A3 boundaries.",
                escalation_payload={
                    "missing_diff_evidence": True,
                    "diff_artifact_unreadable": diff_artifact_unreadable,
                    "observed_paths": observed_files,
                    "uncontracted_paths": uncontracted_observed,
                    "contract_paths": list(contract_paths),
                },
            )

        triage = triage_task_brief(brief)
        if trigger_ids or triage.requires_needs_decision:
            affected: list[str] = []

            def _add_affected(paths_seq: Sequence[str]) -> None:
                for p in paths_seq:
                    if p and p not in affected:
                        affected.append(p)

            has_s7_or_triage = ("S7" in trigger_ids) or triage.requires_needs_decision
            has_a3 = "A3" in trigger_ids
            has_a1 = "A1" in trigger_ids

            if has_a1:
                a1_candidates = [
                    p
                    for p in (*a1_diff_files, *evidence_by_trigger.get("A1", ()))
                    if not _is_doc_only_path(p)
                ]
                if not a1_candidates and not per_file_diffs:
                    code_obs = [p for p in observed_files if _is_code_path(p)]
                    non_doc_obs = [p for p in observed_files if not _is_doc_only_path(p)]
                    a1_candidates = code_obs or non_doc_obs
                _add_affected(a1_candidates)

            if has_a3:
                a3_candidates = list(a3_diff_files) or list(evidence_by_trigger.get("A3", ()))
                if not a3_candidates:
                    a3_candidates = list(observed_files)
                    if effective_diff:
                        a3_candidates.extend(_diff_files_from_text(effective_diff))
                _add_affected(a3_candidates)

            if has_s7_or_triage:
                _add_affected(list(s7_diff_files))
                _add_affected(list(evidence_by_trigger.get("S7", ())))
                _add_affected(evidence_paths)
                _add_affected(observed_files)
                if effective_diff:
                    _add_affected(_diff_files_from_text(effective_diff))

            # Fall back to declared write_scope ONLY when no actual changed/evidence files exist.
            if not affected and (has_s7_or_triage or has_a3 or not observed_files):
                for raw_scope in brief.write_scope:
                    norm_scope = _normalize_rel(raw_scope)
                    if norm_scope and norm_scope not in affected:
                        affected.append(norm_scope)

            outside = [path for path in affected if path and not _path_is_contracted(path, contract_paths)]
            if (not affected and (has_s7_or_triage or has_a3)) or outside:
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

    @staticmethod
    def _validate_plan(plan: PartitionPlan) -> PartitionPlan:
        """Always validate & normalize input plans (Stage 0 deps, cycles, overlaps, paths)."""
        validated = validate_and_partition_feature(
            run_id=plan.run_id,
            project_root=plan.project_root,
            objective=plan.objective,
            slices=plan.stage1_slices,
            contract_stage=plan.stage0_contract,
        )
        return validated.model_copy(
            update={
                "stage2_batch_integrate": plan.stage2_batch_integrate,
                "stage2_parallel_review": plan.stage2_parallel_review,
                "warnings": list(plan.warnings),
            }
        )

    @staticmethod
    def _one_way_door_resolved(
        state: DagRunState,
        rows: Sequence[Mapping[str, Any]],
        persisted_task_map: Mapping[str, str],
    ) -> bool:
        """Return True iff the ledger shows an operator decision resolved the recorded One-Way-Door."""
        if state.status != "interrupted_one_way_door" or state.interrupt is None:
            return False
        interrupt = state.interrupt
        by_tid = {str(r["task_id"]): r for r in rows}
        tid = (interrupt.task_id or "").strip()

        if interrupt.reason == "needs_decision":
            resolved_states = {
                TaskState.PREPARED.value,
                TaskState.QUEUED.value,
                TaskState.RUNNING.value,
                TaskState.SUCCEEDED.value,
                TaskState.ACCEPTED.value,
            }
            if tid:
                row = by_tid.get(tid)
                return row is not None and str(row.get("state") or "") in resolved_states
            mapped_tids = [str(v) for v in persisted_task_map.values() if v]
            if not mapped_tids:
                return False
            return all(
                (row := by_tid.get(mtid)) is not None
                and str(row.get("state") or "") != TaskState.NEEDS_DECISION.value
                for mtid in mapped_tids
            ) and any(
                str((by_tid.get(mtid) or {}).get("state") or "") in resolved_states
                for mtid in mapped_tids
            )

        if interrupt.reason in (
            "scope_or_tampering_violation",
            "uncontracted_api_or_security",
            "same_cause_halt",
            "execution_failed",
        ):
            if not tid:
                return False
            row = by_tid.get(tid)
            if row is None:
                return False
            return str(row.get("state") or "") in (
                TaskState.PREPARED.value,
                TaskState.QUEUED.value,
                TaskState.RUNNING.value,
                TaskState.ACCEPTED.value,
            )

        if interrupt.reason == "merge_conflict":
            conflict_tids: list[str] = []
            if tid:
                conflict_tids.append(tid)
            raw_conflicts = interrupt.escalation_payload.get("conflicts")
            if isinstance(raw_conflicts, list):
                for entry in raw_conflicts:
                    if isinstance(entry, Mapping) and entry.get("task_id"):
                        ctid = str(entry["task_id"])
                        if ctid not in conflict_tids:
                            conflict_tids.append(ctid)
            if not conflict_tids:
                return False
            return any(
                (row := by_tid.get(ctid)) is not None
                and str(row.get("state") or "")
                in (TaskState.PREPARED.value, TaskState.QUEUED.value, TaskState.RUNNING.value)
                for ctid in conflict_tids
            )

        return False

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
        # Validate run_id, checkpoint containment, and case/symlink collisions BEFORE touching ledger or disk.
        verified_cp = _assert_no_checkpoint_collision(paths, plan.run_id)
        # Always validate & normalize raw plans (duplicates, cycles, overlaps, Stage 0 -> Stage 1 deps).
        plan = self._validate_plan(plan)

        initial_rows = ledger.list_tasks(plan.run_id)
        task_map = self._resolve_task_map(plan, ledger, paths=paths, prefetched_rows=initial_rows)
        state = DagRunState(run_id=plan.run_id, status="running")
        self._sync_completed(plan, task_map, state, ledger, prefetched_rows=initial_rows)
        clock = _RuntimeClock()
        self._stamp_and_save(state, plan, task_map, paths, clock, verified_checkpoint=verified_cp)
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
            verified_checkpoint=verified_cp,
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

        plan = self._validate_plan(plan)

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

        initial_rows = ledger.list_tasks(plan.run_id)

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
            mapped_rows, missing_slices = self._resolve_existing_task_map(
                plan,
                ledger,
                persisted_task_map=persisted_task_map,
                prefetched_rows=initial_rows,
            )
            if missing_slices:
                clock = _RuntimeClock(prior_wall_s=prior_wall_s, prior_active_s=prior_active_s)
                return self._interrupt(
                    state,
                    plan,
                    persisted_task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="delivery_gate_unmet",
                        detail=f"Completed checkpoint is missing ledger task(s) for slice(s): {', '.join(missing_slices)}",
                        escalation_payload={"missing_slices": missing_slices},
                    ),
                )
            all_still_accepted = all(self._is_accepted(mapped_rows[sid][1]) for sid, _ in order)
            if all_still_accepted:
                if state.batch_verified or has_write_tasks:
                    expected_head = payload.get("integration_head")
                    expected_state_id = payload.get("integration_state_id")
                    expected_spec_digest = payload.get("spec_digest")
                    expected_effective_spec_digest = payload.get("effective_spec_digest")
                    expected_write_tids = [
                        tid
                        for sid, _ in order
                        for tid, row in (mapped_rows[sid],)
                        if self._requires_integration(row)
                    ]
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
                        expected_effective_spec_digest=(
                            str(expected_effective_spec_digest)
                            if isinstance(expected_effective_spec_digest, str) and expected_effective_spec_digest
                            else None
                        ),
                        expected_write_task_ids=expected_write_tids,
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
            # At least one mapped task was reset out of `accepted` (e.g. prepared/running/needs_decision):
            # invalidate stale completion and fall through to resume/re-evaluate.
            state.batch_verified = False
            state.status = "running"
            state.interrupt = None

        # An open One-Way-Door or failure requires an explicit human decision unless resolved in ledger.
        if state.status in ("interrupted_one_way_door", "failed"):
            if not self._one_way_door_resolved(state, initial_rows, persisted_task_map):
                return state
            state.status = "running"
            state.interrupt = None
            state.batch_verified = False

        verified_cp = _assert_no_checkpoint_collision(paths, run_id, checkpoint=checkpoint)
        if any(str(row.get("state") or "") == TaskState.RUNNING.value for row in initial_rows):
            ledger.recover_zombie_tasks()
            initial_rows = ledger.list_tasks(plan.run_id)
        task_map = self._resolve_task_map(
            plan,
            ledger,
            paths=paths,
            persisted_task_map=persisted_task_map,
            prefetched_rows=initial_rows,
        )
        state.status = "running"
        state.interrupt = None
        self._sync_completed(plan, task_map, state, ledger, prefetched_rows=initial_rows)
        clock = _RuntimeClock(prior_wall_s=prior_wall_s, prior_active_s=prior_active_s)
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
            verified_checkpoint=verified_cp,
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
    def _slice_expectations(
        plan: PartitionPlan,
    ) -> dict[str, tuple[AccessMode, list[str], str, list[AcceptanceCriterion], list[str]]]:
        specs: dict[str, tuple[AccessMode, list[str], str, list[AcceptanceCriterion], list[str]]] = {}
        if plan.stage0_contract is not None:
            specs[plan.stage0_contract.slice_id.strip()] = (
                AccessMode.WRITE,
                list(plan.stage0_contract.contract_paths),
                plan.stage0_contract.goal,
                list(plan.stage0_contract.acceptance_criteria),
                [],
            )
        for module in plan.stage1_slices:
            specs[module.slice_id.strip()] = (
                module.access,
                list(module.write_scope),
                module.goal,
                list(module.acceptance_criteria),
                [str(dep).strip() for dep in module.depends_on if str(dep).strip()],
            )
        return specs

    @staticmethod
    def _normalized_scope_signature(patterns: Sequence[str]) -> list[str]:
        normalized = {_normalize_rel(pat) for pat in patterns if _normalize_rel(pat)}
        return sorted(normalized)

    @staticmethod
    def _normalized_ac_signature(
        criteria: Sequence[AcceptanceCriterion],
    ) -> list[tuple[str, str, str, str]]:
        return sorted(
            (
                str(ac.id).strip(),
                (ac.check or "").strip(),
                str(ac.mode or "").strip().lower(),
                str(ac.text).strip(),
            )
            for ac in criteria
        )

    @classmethod
    def _bind_existing_task(
        cls,
        row: Mapping[str, Any],
        *,
        run_id: str,
        slice_id: str,
        expected_access: AccessMode,
        expected_write_scope: Sequence[str],
        expected_goal: str,
        expected_acceptance_criteria: Sequence[AcceptanceCriterion],
        expected_depends_on: Sequence[str],
    ) -> tuple[bool, str]:
        """Verify that an existing ledger task row strictly matches the slice's contract."""
        if str(row.get("run_id") or "") != run_id:
            return False, "run_id mismatch"
        actual_req = str(row.get("request_id") or "").strip()
        if actual_req not in (f"dag:{run_id}:{slice_id}", slice_id):
            return False, f"request_id {actual_req!r} does not match slice {slice_id!r}"
        raw_brief = row.get("brief_json")
        if not isinstance(raw_brief, str) or not raw_brief.strip():
            return False, "missing brief_json"
        try:
            brief = TaskBrief.model_validate_json(raw_brief)
        except ValueError:
            return False, "unreadable brief_json"
        if brief.access != expected_access:
            return False, f"access mismatch ({brief.access.value!r} != {expected_access.value!r})"
        expected_sig = cls._normalized_scope_signature(expected_write_scope)
        actual_sig = cls._normalized_scope_signature(brief.write_scope)
        if expected_access == AccessMode.WRITE or expected_sig or actual_sig:
            if actual_sig != expected_sig:
                return False, f"write_scope mismatch ({actual_sig!r} != {expected_sig!r})"
        if brief.goal != expected_goal:
            return False, f"goal mismatch ({brief.goal!r} != {expected_goal!r})"
        expected_ac_sig = cls._normalized_ac_signature(expected_acceptance_criteria)
        actual_ac_sig = cls._normalized_ac_signature(brief.acceptance_criteria)
        if actual_ac_sig != expected_ac_sig:
            return False, "acceptance_criteria mismatch"
        expected_deps = sorted({str(d).strip() for d in expected_depends_on if str(d).strip()})
        actual_brief_deps = sorted({str(d).strip() for d in brief.depends_on if str(d).strip()})
        if actual_brief_deps != expected_deps:
            return False, f"depends_on mismatch ({actual_brief_deps!r} != {expected_deps!r})"
        if "depends_on_json" in row and row.get("depends_on_json") is not None:
            raw_deps = row.get("depends_on_json")
            if not isinstance(raw_deps, str):
                return False, "invalid depends_on_json"
            try:
                parsed_deps = json.loads(raw_deps)
            except ValueError:
                return False, "unreadable depends_on_json"
            if not isinstance(parsed_deps, list):
                return False, "non-list depends_on_json"
            actual_row_deps = sorted({str(d).strip() for d in parsed_deps if str(d).strip()})
            if actual_row_deps != expected_deps:
                return False, f"depends_on_json mismatch ({actual_row_deps!r} != {expected_deps!r})"
        return True, ""

    @classmethod
    def _task_matches_slice(
        cls,
        row: Mapping[str, Any],
        *,
        run_id: str,
        slice_id: str | None = None,
        expected_access: AccessMode,
        expected_write_scope: Sequence[str],
        expected_goal: str | None = None,
        expected_acceptance_criteria: Sequence[AcceptanceCriterion] | None = None,
        expected_depends_on: Sequence[str] | None = None,
    ) -> bool:
        if (
            slice_id is not None
            and expected_goal is not None
            and expected_acceptance_criteria is not None
            and expected_depends_on is not None
        ):
            ok, _reason = cls._bind_existing_task(
                row,
                run_id=run_id,
                slice_id=slice_id,
                expected_access=expected_access,
                expected_write_scope=expected_write_scope,
                expected_goal=expected_goal,
                expected_acceptance_criteria=expected_acceptance_criteria,
                expected_depends_on=expected_depends_on,
            )
            return ok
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
        if expected_access == AccessMode.WRITE or expected_sig or actual_sig:
            return actual_sig == expected_sig
        return True

    def _prepare_plan(
        self, plan: PartitionPlan, *, paths: OhBrosPaths | None = None
    ) -> dict[str, Any]:
        # Imported lazily so `runtime` stays importable without the MCP server stack.
        from oh_bros.mcp_server import oh_bros_prepare_dag

        slices = [module.model_dump(mode="json") for module in plan.stage1_slices]
        contract_stage = (
            plan.stage0_contract.model_dump(mode="json") if plan.stage0_contract is not None else None
        )
        with _override_paths_env(paths):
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

    def _resolve_existing_task_map(
        self,
        plan: PartitionPlan,
        ledger: Ledger,
        *,
        persisted_task_map: Mapping[str, str] | None = None,
        prefetched_rows: Sequence[Mapping[str, Any]] | None = None,
    ) -> tuple[dict[str, tuple[str, Mapping[str, Any]]], list[str]]:
        """Bind existing ledger tasks without preparing new ones; returns `(bound_rows, missing_slices)`."""
        rows = list(prefetched_rows) if prefetched_rows is not None else ledger.list_tasks(plan.run_id)
        by_task_id = {str(row["task_id"]): row for row in rows}
        by_request = {str(row.get("request_id") or ""): row for row in rows}
        expectations = self._slice_expectations(plan)

        mapping: dict[str, str] = {}
        bound_rows: dict[str, tuple[str, Mapping[str, Any]]] = {}
        used_task_ids: set[str] = set()
        missing: list[str] = []

        for slice_id, _goal in self._ordered_slices(plan):
            (
                expected_access,
                expected_scope,
                expected_goal,
                expected_acs,
                dep_slices,
            ) = expectations[slice_id]
            candidate: Mapping[str, Any] | None = None
            source_label = ""

            if persisted_task_map and slice_id in persisted_task_map:
                persisted_tid = str(persisted_task_map[slice_id])
                candidate = by_task_id.get(persisted_tid)
                if candidate is None:
                    foreign = ledger.get_task(persisted_tid)
                    if foreign is not None:
                        candidate = foreign
                if candidate is not None:
                    source_label = f"persisted task {persisted_tid!r}"

            if candidate is None:
                for req_key in (f"dag:{plan.run_id}:{slice_id}", slice_id):
                    found = by_request.get(req_key)
                    if found is not None:
                        candidate = found
                        source_label = f"request_id {req_key!r} task {found['task_id']!r}"
                        break

            if candidate is not None:
                unresolved_deps = [dep for dep in dep_slices if dep not in mapping]
                if unresolved_deps:
                    raise ValueError(
                        f"task_binding_mismatch: {source_label} for slice {slice_id!r} "
                        f"cannot bind before missing dependencies {unresolved_deps!r}"
                    )
                expected_dep_tids = [mapping[dep] for dep in dep_slices]
                ok, reason = self._bind_existing_task(
                    candidate,
                    run_id=plan.run_id,
                    slice_id=slice_id,
                    expected_access=expected_access,
                    expected_write_scope=expected_scope,
                    expected_goal=expected_goal,
                    expected_acceptance_criteria=expected_acs,
                    expected_depends_on=expected_dep_tids,
                )
                if not ok:
                    raise ValueError(
                        f"task_binding_mismatch: {source_label} for slice {slice_id!r}: {reason}"
                    )
                task_id = str(candidate["task_id"])
                if task_id in used_task_ids:
                    raise ValueError(
                        f"task_binding_mismatch: duplicate binding of task {task_id!r} for slice {slice_id!r}"
                    )
                mapping[slice_id] = task_id
                bound_rows[slice_id] = (task_id, candidate)
                used_task_ids.add(task_id)
                continue

            missing.append(slice_id)

        return bound_rows, missing

    @staticmethod
    def _recover_slice_map_from_plan_ref(
        prepared: Mapping[str, Any],
        plan: PartitionPlan,
        paths: OhBrosPaths | None,
    ) -> dict[str, str]:
        recovered: dict[str, str] = {}
        raw_map = prepared.get("slice_task_map")
        if isinstance(raw_map, Mapping):
            for k, v in raw_map.items():
                if v:
                    recovered[str(k)] = str(v)

        candidates: list[Path] = []
        raw_plan_ref = prepared.get("plan_ref")
        if isinstance(raw_plan_ref, str) and raw_plan_ref.strip():
            candidates.append(Path(raw_plan_ref))
        if paths is not None:
            candidates.append(paths.runs_dir / plan.run_id / "dag_plan.json")

        for ref_path in candidates:
            try:
                resolved_ref = ref_path.resolve()
                if paths is not None:
                    runs_root = paths.runs_dir.resolve()
                    if not resolved_ref.is_relative_to(runs_root):
                        continue
                if not resolved_ref.is_file():
                    continue
                doc = json.loads(resolved_ref.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if (
                isinstance(doc, dict)
                and doc.get("run_id") == plan.run_id
                and isinstance(doc.get("slice_task_map"), Mapping)
            ):
                for k, v in doc["slice_task_map"].items():
                    if v and str(k) not in recovered:
                        recovered[str(k)] = str(v)
                break
        return recovered

    def _resolve_task_map(
        self,
        plan: PartitionPlan,
        ledger: Ledger,
        *,
        paths: OhBrosPaths | None = None,
        persisted_task_map: Mapping[str, str] | None = None,
        prefetched_rows: Sequence[Mapping[str, Any]] | None = None,
    ) -> dict[str, str]:
        expectations = self._slice_expectations(plan)
        bound_rows, missing = self._resolve_existing_task_map(
            plan,
            ledger,
            persisted_task_map=persisted_task_map,
            prefetched_rows=prefetched_rows,
        )
        mapping: dict[str, str] = {sid: tid for sid, (tid, _row) in bound_rows.items()}
        used_task_ids: set[str] = set(mapping.values())

        if missing:
            prepared = self._prepare_plan(plan, paths=paths)
            slice_map = self._recover_slice_map_from_plan_ref(prepared, plan, paths)
            refreshed_rows = ledger.list_tasks(plan.run_id)
            refreshed = {str(row["task_id"]): row for row in refreshed_rows}
            refreshed_by_req = {str(row.get("request_id") or ""): row for row in refreshed_rows}
            for slice_id in missing:
                task_id_raw = slice_map.get(slice_id)
                if not task_id_raw:
                    for req_key in (f"dag:{plan.run_id}:{slice_id}", slice_id):
                        found = refreshed_by_req.get(req_key)
                        if found is not None:
                            task_id_raw = str(found["task_id"])
                            break
                if not task_id_raw:
                    raise RuntimeError(f"prepare_dag_failed: missing task for slice {slice_id!r}")
                task_id = str(task_id_raw)
                row = refreshed.get(task_id)
                (
                    expected_access,
                    expected_scope,
                    expected_goal,
                    expected_acs,
                    dep_slices,
                ) = expectations[slice_id]
                unresolved_deps = [dep for dep in dep_slices if dep not in mapping]
                if unresolved_deps:
                    raise ValueError(
                        f"task_binding_mismatch: prepared task {task_id!r} for slice {slice_id!r} "
                        f"has unresolved dependencies {unresolved_deps!r}"
                    )
                expected_dep_tids = [mapping[dep] for dep in dep_slices]
                if row is None:
                    raise ValueError(
                        f"task_binding_mismatch: prepared task {task_id!r} for slice {slice_id!r} "
                        "not found in ledger"
                    )
                ok, reason = self._bind_existing_task(
                    row,
                    run_id=plan.run_id,
                    slice_id=slice_id,
                    expected_access=expected_access,
                    expected_write_scope=expected_scope,
                    expected_goal=expected_goal,
                    expected_acceptance_criteria=expected_acs,
                    expected_depends_on=expected_dep_tids,
                )
                if not ok:
                    raise ValueError(
                        f"task_binding_mismatch: prepared task {task_id!r} for slice {slice_id!r}: {reason}"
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
        completed: list[str] = []
        merged: list[str] = []
        for slice_id, _ in cls._ordered_slices(plan):
            task_id = task_map.get(slice_id)
            if task_id is None:
                continue
            row = by_id.get(task_id) or ledger.get_task(task_id)
            if row is None:
                continue
            if cls._is_done(row) and task_id not in completed:
                completed.append(task_id)
            if bool(row.get("integrated")) and task_id not in merged:
                merged.append(task_id)
        state.completed_tasks = completed
        state.merged_tasks = merged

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
        verified_checkpoint: Path | None = None,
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
        planned_tids = set(task_map.values())

        while True:
            unfinished = [sid for sid in order if not self._is_done(rows.get(task_map[sid]))]
            if not unfinished:
                break
            if all(self._is_accepted(rows.get(task_map[sid])) for sid in unfinished):
                break

            progressed = False

            # A crash may leave accepted-but-not-integrated write tasks: merge them before scheduling.
            pending_merge = [
                sid
                for sid in unfinished
                if self._is_accepted(rows.get(task_map[sid]))
                and self._requires_integration(rows.get(task_map[sid]))
                and not bool((rows.get(task_map[sid]) or {}).get("integrated"))
                and all(
                    self._is_accepted(rows.get(task_map[dep]))
                    for dep in dependencies.get(sid, [])
                    if dep in task_map
                )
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
                merged_planned = [tid for tid in outcome.merged_tasks if tid in planned_tids]
                pending_dep_planned = [tid for tid in outcome.pending_deps_tasks if tid in planned_tids]
                if not merged_planned:
                    return self._interrupt(
                        state,
                        plan,
                        task_map,
                        paths,
                        clock,
                        OneWayDoorInterrupt(
                            reason="delivery_gate_unmet",
                            detail=(
                                "Integration made zero merge progress while planned accepted task(s) remain unmerged"
                                + (
                                    f" (pending_deps_tasks={pending_dep_planned})"
                                    if pending_dep_planned
                                    else ""
                                )
                                + "."
                            ),
                            escalation_payload={
                                "pending_merge_slices": pending_merge,
                                "pending_deps_tasks": list(outcome.pending_deps_tasks),
                            },
                        ),
                    )
                self._stamp_and_save(
                    state, plan, task_map, paths, clock, verified_checkpoint=verified_checkpoint
                )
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
                progressed = True

            if to_execute:
                wave_results, wave_rows, wave_interrupt = self._run_wave_bounded(
                    to_execute,
                    task_map,
                    executor,
                    workers,
                    ledger=ledger,
                    contract_paths=contract_paths,
                    clock=clock,
                    on_task_complete=lambda: self._stamp_and_save(
                        state, plan, task_map, paths, clock, verified_checkpoint=verified_checkpoint
                    ),
                )
                for tid, wrow in wave_rows.items():
                    if wrow:
                        rows[tid] = wrow
                if wave_interrupt is not None:
                    return self._interrupt(state, plan, task_map, paths, clock, wave_interrupt)

                phase = clock.mark()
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
                progressed = True

            unaccepted_remaining = [sid for sid in order if not self._is_accepted(rows.get(task_map[sid]))]
            if not unaccepted_remaining:
                break
            has_unmerged_writes = any(
                self._is_accepted(rows.get(task_map[sid]))
                and self._requires_integration(rows.get(task_map[sid]))
                and not bool((rows.get(task_map[sid]) or {}).get("integrated"))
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
                if any(tid in planned_tids for tid in outcome.merged_tasks):
                    progressed = True
                elif any(tid in planned_tids for tid in outcome.pending_deps_tasks):
                    blocked_deps = [tid for tid in outcome.pending_deps_tasks if tid in planned_tids]
                    return self._interrupt(
                        state,
                        plan,
                        task_map,
                        paths,
                        clock,
                        OneWayDoorInterrupt(
                            reason="delivery_gate_unmet",
                            detail=(
                                f"Accepted task(s) could not be integrated due to pending dependencies: {blocked_deps}"
                            ),
                            escalation_payload={"pending_deps_tasks": list(outcome.pending_deps_tasks)},
                        ),
                    )
            if not progressed:
                return self._interrupt(
                    state,
                    plan,
                    task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="execution_failed",
                        detail="DAG scheduler made zero progress while planned tasks remain unfinished.",
                        escalation_payload={"unfinished_slices": unfinished},
                    ),
                )
            self._stamp_and_save(
                state, plan, task_map, paths, clock, verified_checkpoint=verified_checkpoint
            )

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
            if outcome.pending_deps_tasks:
                return self._interrupt(
                    state,
                    plan,
                    task_map,
                    paths,
                    clock,
                    OneWayDoorInterrupt(
                        reason="delivery_gate_unmet",
                        detail=(
                            f"Batch integration left task(s) with pending dependencies: {outcome.pending_deps_tasks}"
                        ),
                        escalation_payload={"pending_deps_tasks": list(outcome.pending_deps_tasks)},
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
            self._stamp_and_save(
                state, plan, task_map, paths, clock, verified_checkpoint=verified_checkpoint
            )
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
        final_rows = {str(r["task_id"]): r for r in ledger.list_tasks(run_id)}
        expected_write_tids = [
            task_map[sid]
            for sid in order
            if self._requires_integration(final_rows.get(task_map[sid]))
        ]
        unmerged_planned = [
            tid
            for tid in expected_write_tids
            if not bool((final_rows.get(tid) or {}).get("integrated"))
        ]
        unaccepted_planned = [
            task_map[sid]
            for sid in order
            if not self._is_accepted(final_rows.get(task_map[sid]))
        ]
        if outcome.pending_deps_tasks or unmerged_planned or unaccepted_planned:
            clock.add(phase)
            return self._interrupt(
                state,
                plan,
                task_map,
                paths,
                clock,
                OneWayDoorInterrupt(
                    reason="delivery_gate_unmet",
                    detail="Batch integration left planned task(s) unmerged or blocked on dependencies.",
                    escalation_payload={
                        "pending_deps_tasks": list(outcome.pending_deps_tasks),
                        "unmerged_tasks": unmerged_planned,
                        "unaccepted_tasks": unaccepted_planned,
                    },
                ),
            )
        proof_valid, proof_meta, proof_reason = self._verify_integration_proof(
            run_id,
            ledger=ledger,
            paths=paths,
            integration_worktree=outcome.integration_worktree,
            expected_write_task_ids=expected_write_tids,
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
        self._stamp_and_save(
            state,
            plan,
            task_map,
            paths,
            clock,
            proof_meta=proof_meta,
            verified_checkpoint=verified_checkpoint,
        )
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
        clock: _RuntimeClock | None = None,
        on_task_complete: Callable[[], None] | None = None,
    ) -> tuple[dict[str, TaskExecutionResult], dict[str, dict[str, Any]], OneWayDoorInterrupt | None]:
        """Dispatch at most `max_workers` tasks concurrently and halt immediately on One-Way-Door."""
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
        immediate_owd = False
        wave_mark = clock.mark() if clock is not None else 0.0

        pool = ThreadPoolExecutor(max_workers=workers)
        try:
            while in_flight or (pending and not stop_dispatch):
                while not stop_dispatch and pending and len(in_flight) < workers:
                    sid = pending.popleft()
                    in_flight[pool.submit(executor, task_map[sid])] = sid
                if not in_flight:
                    break
                done, _ = wait(in_flight, return_when=FIRST_COMPLETED)
                completed_cleanly = False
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
                    except BaseException:
                        if clock is not None:
                            clock.add(wave_mark)
                            wave_mark = clock.mark()
                        if on_task_complete is not None:
                            on_task_complete()
                        raise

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
                        immediate_owd = True
                        for pending_fut in list(in_flight):
                            if pending_fut.cancel():
                                in_flight.pop(pending_fut, None)
                    elif res.state != TaskState.SUCCEEDED:
                        non_succeeded.append((idx, tid, f"Task finished in state {res.state!r}."))
                        stop_dispatch = True
                        for pending_fut in list(in_flight):
                            if pending_fut.cancel():
                                in_flight.pop(pending_fut, None)
                    else:
                        completed_cleanly = True

                if immediate_owd:
                    # Cancel unstarted futures and exit without waiting on stalled peers so
                    # One-Way-Door decisions reach the operator immediately.
                    pending.clear()
                    for pending_fut in list(in_flight):
                        pending_fut.cancel()
                    break

                if completed_cleanly and (in_flight or (pending and not stop_dispatch)):
                    if clock is not None:
                        clock.add(wave_mark)
                        wave_mark = clock.mark()
                    if on_task_complete is not None:
                        on_task_complete()
                    # While peers are still running in `in_flight`, worker execution overlaps this
                    # save (zero dead air); only reset `wave_mark` after the save when no worker runs.
                    if clock is not None and not in_flight:
                        wave_mark = clock.mark()
        finally:
            pool.shutdown(wait=not immediate_owd, cancel_futures=True)
            if clock is not None:
                clock.add(wave_mark)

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
        expected_effective_spec_digest: str | None = None,
        expected_write_task_ids: Sequence[str] | None = None,
        require_writers: bool = True,
    ) -> tuple[bool, dict[str, Any], str]:
        """Verify that the live integration tree matches a passing ledger proof and current project checks."""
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
        # Pending deferred-verification marker MUST invalidate any claimed batch_verified proof.
        if (
            _verification_deferred(run_dir)
            or (run_dir / _DEFERRED_MARKER).is_file()
            or (int_wt / _DEFERRED_MARKER).is_file()
        ):
            return False, {}, "deferred verification marker is still pending"

        current_state_id = _integration_state_id(run_dir, int_wt, git=is_git)
        if current_state_id == "unknown" or current_state_id.endswith(":missing"):
            return False, {}, f"unreadable integration state: {current_state_id}"

        failure_marker = _read_verification_failure_marker(run_dir)
        if failure_marker is not None and (
            failure_marker[1] is None or failure_marker[1] == current_state_id
        ):
            return False, {}, f"verification failure marker present: {failure_marker[0]}"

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
        if expected_write_task_ids is not None:
            integrated_ids = {str(task["task_id"]) for task, _ in integrated_writers}
            missing_writers = [tid for tid in expected_write_task_ids if tid not in integrated_ids]
            if missing_writers:
                return (
                    False,
                    {},
                    f"planned write task(s) not integrated: {', '.join(missing_writers)}",
                )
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

        # Re-compute current required project checks from `.oh-bros.yaml` so newly added or changed
        # frozen_checks / path_gates invalidate stale verification proofs.
        project_root = Path(str(run_row["project_root"]))
        try:
            contract = load_project_contract(project_root)
        except Exception as exc:
            return False, {}, f"failed to load project contract: {exc}"
        changed_files = _integrated_changed_files(
            run_dir, int_wt, base_commit=run_row.get("base_commit")
        )
        try:
            effective_checks, merged_frozen = _collect_integration_checks(
                integrated_writers, contract, changed_files=changed_files
            )
        except ValueError as exc:
            return False, {}, f"integration check conflict: {exc}"
        effective_spec_digest = compute_spec_digest(
            [
                TaskBrief(
                    goal="effective_integration_spec",
                    acceptance_criteria=effective_checks,
                    frozen_paths=merged_frozen,
                )
            ]
        )
        if (
            expected_effective_spec_digest is not None
            and effective_spec_digest != expected_effective_spec_digest
        ):
            return (
                False,
                {},
                f"effective_spec_digest changed: expected {expected_effective_spec_digest}, got {effective_spec_digest}",
            )
        if effective_checks:
            required_pairs = {
                (ac.id, (ac.check or "").strip())
                for ac in effective_checks
                if (ac.check or "").strip()
            }
            try:
                raw_checks = json.loads(proof_row.get("checks_json") or "[]")
            except (TypeError, ValueError):
                return False, {}, "unreadable checks_json in integration verification proof"
            if not isinstance(raw_checks, list):
                return False, {}, "invalid checks_json in integration verification proof"
            passed_pairs: set[tuple[str, str]] = set()
            for chk in raw_checks:
                if not isinstance(chk, dict):
                    continue
                if chk.get("passed") is not True:
                    return (
                        False,
                        {},
                        f"integration verification proof contains failed check {chk.get('id')!r}",
                    )
                cmd_raw = chk.get("cmd")
                if isinstance(cmd_raw, str) and cmd_raw.strip():
                    passed_pairs.add((str(chk.get("id") or ""), cmd_raw.strip()))
            missing_pairs = sorted(required_pairs - passed_pairs)
            if missing_pairs:
                missing_ids = ", ".join(cid for cid, _ in missing_pairs)
                return (
                    False,
                    {},
                    f"required project/task check(s) missing from integration proof: {missing_ids}",
                )

        return (
            True,
            {
                "integration_head": current_head,
                "integration_state_id": current_state_id,
                "spec_digest": spec_digest,
                "effective_spec_digest": effective_spec_digest,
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
        verified_checkpoint: Path | None = None,
    ) -> None:
        checkpoint = (
            verified_checkpoint
            if verified_checkpoint is not None
            else _assert_no_checkpoint_collision(paths, plan.run_id)
        )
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
            if proof_meta.get("effective_spec_digest"):
                payload["effective_spec_digest"] = proof_meta.get("effective_spec_digest")
        write_text_atomic(checkpoint, json.dumps(payload, ensure_ascii=False, indent=2))
        # Re-stamp in-memory state after checkpoint write so returned wall_clock_s includes final I/O.
        clock.stamp(state)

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
